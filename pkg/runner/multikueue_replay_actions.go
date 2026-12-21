// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package runner

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func (s *multiKueueReplaySession) resolveInitWLKey(key string, wlKey [2]string) [2]string {
	if key == ManagementClusterKey {
		if direct, ok := s.mgrT0LiveWorkloadBySynthetic[wlKey]; ok {
			return direct
		}
		for _, sibKey := range s.initialWLSiblingsByKey[key][wlKey] {
			if mapped, ok := s.mgrT0LiveWorkloadBySynthetic[sibKey]; ok {
				return mapped
			}
		}
	}
	return wlKey
}

func (s *multiKueueReplaySession) offlineSnapshot() map[string]bool {
	return s.health.OfflineSnapshot()
}

func (s *multiKueueReplaySession) downSnapshot() map[string]bool {
	return s.health.DownSnapshot()
}

func (s *multiKueueReplaySession) hasInFlightOutages() bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.inFlightOutages > 0
}

func (s *multiKueueReplaySession) popOutageError() error {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if len(s.outageErrors) == 0 {
		return nil
	}
	err := s.outageErrors[0]
	s.outageErrors = s.outageErrors[1:]
	return err
}

func (s *multiKueueReplaySession) isStopRequested() bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.stopRequested
}

func (s *multiKueueReplaySession) isStoppedOrExited() bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.stopRequested || s.loopExited
}

func (s *multiKueueReplaySession) recordNodeCapacitySnapshot(key string, epoch float64) {
	snap := buildNodeCapacitySnapshot(s.liveNodeAlloc[key], epoch)
	s.stateMu.Lock()
	s.nodeTimelines[key] = append(s.nodeTimelines[key], snap)
	s.stateMu.Unlock()
}

func (s *multiKueueReplaySession) nodeTimelineSnapshot(key string) []k8sclient.NodeCapacityPoint {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return append([]k8sclient.NodeCapacityPoint(nil), s.nodeTimelines[key]...)
}

func (s *multiKueueReplaySession) launchWorkerOutageAsync(ctx context.Context, clusterName string, down bool, wallElapsed float64) {
	runCtx := s.outageCtx
	if runCtx == nil {
		runCtx = ctx
	}
	ost := &outageState{
		health:           s.health,
		nodeTimelineOf:   s.nodeTimelineSnapshot,
		isStopRequested:  s.isStoppedOrExited,
		enableWatchCache: s.enableWatchCache,
		out:              s.out,
		errOut:           s.errOut,
	}
	if _, ok := s.federation.Workers[clusterName]; !ok {
		_ = simulateWorkerClusterOutage(runCtx, s.federation, clusterName, down, wallElapsed, ost)
		return
	}

	s.stateMu.Lock()
	prevDone := s.workerOutageCh[clusterName]
	myDone := make(chan struct{})
	s.workerOutageCh[clusterName] = myDone
	s.inFlightOutages++
	s.stateMu.Unlock()
	if down {
		s.health.MarkPendingDown(clusterName)
	}

	s.outageWG.Add(1)
	go func() {
		defer s.outageWG.Done()
		defer close(myDone)
		defer func() {
			if down {
				s.health.DonePendingDown(clusterName)
			}
			s.stateMu.Lock()
			s.inFlightOutages--
			s.stateMu.Unlock()
		}()
		if prevDone != nil {
			select {
			case <-prevDone:
			case <-runCtx.Done():
				return
			}
		}
		if s.isStoppedOrExited() || runCtx.Err() != nil {
			return
		}
		if err := simulateWorkerClusterOutage(runCtx, s.federation, clusterName, down, wallElapsed, ost); err != nil {
			if runCtx.Err() != nil || s.isStoppedOrExited() {
				return
			}
			s.stateMu.Lock()
			s.outageErrors = append(s.outageErrors, err)
			s.stateMu.Unlock()
		}
	}()
}

func (s *multiKueueReplaySession) executeInfraEvent(ctx context.Context, key string, ie ScheduledInfraEvent, wallElapsed float64) (*ScheduledInfraEvent, error) {
	if key == ManagementClusterKey && ie.ObjectKind == "MultiKueueCluster" && ie.EventType != "Deleted" {
		var anns map[string]string
		if ie.Manifest != nil {
			anns = ie.Manifest.GetAnnotations()
		}
		outage := strings.ToLower(strings.TrimSpace(anns[ClusterOutageAnnotation]))
		switch outage {
		case "true", "1", "yes", "false", "0", "no":
			s.launchWorkerOutageAsync(ctx, ie.Name, outage == "true" || outage == "1" || outage == "yes", wallElapsed)
			return nil, nil
		}
		if wb, ok := s.mkBundle.Workers[ie.Name]; ok && ie.Manifest != nil {
			ensureUnstructuredMKCKubeconfig(ie.Manifest, wb.SecretName(), true)
		}
	}

	if s.offlineSnapshot()[key] {
		if s.out != nil {
			fmt.Fprintf(s.out, "  ! [t=%.2fs wall / %s] Skipped %s %s '%s' (worker cluster is down)\n", wallElapsed, key, ie.EventType, ie.ObjectKind, ie.Name)
		}
		return nil, nil
	}

	qt := s.queueTracker[key]
	prog := s.progress[key]
	pendingItems := append([]ScheduledWorkflow(nil), s.createHeaps[key].Items()...)
	var activeInit []InitialWorkloadPodGroup
	for _, w := range s.activeInitialWLs[key] {
		rawK := [2]string{w.Namespace, w.WorkloadName}
		resK := s.resolveInitWLKey(key, rawK)
		if !prog.Finished[resK] && !prog.CancelledInit[resK] && !prog.ResubmittedInit[resK] &&
			!prog.Finished[rawK] && !prog.CancelledInit[rawK] && !prog.ResubmittedInit[rawK] {
			activeInit = append(activeInit, w)
		}
	}
	subNonCancel := make([][3]string, 0, len(s.submittedNonCancelled[key]))
	for _, v := range s.submittedNonCancelled[key] {
		subNonCancel = append(subNonCancel, v)
	}
	deferred, reason, err := ExecuteScheduledInfraEvent(ctx, s.chambers[key].ChamberClient(), s.bundles[key], ie, wallElapsed, &InfraEventDeps{
		EventHeap:                pendingItems,
		CancelledUnsubmittedKeys: s.cancelledUnsubmitted[key],
		ActiveInitialWLs:         activeInit,
		LQToCQ:                   qt.LQToCQ,
		CQToCohort:               qt.CQToCohort,
		CohortParent:             qt.CohortParent,
		CQToFlavors:              qt.CQToFlavors,
		SubmittedNonCancelled:    subNonCancel,
		Out:                      s.out,
	})
	if err != nil {
		return nil, err
	}
	if deferred {
		logKey := deferredInfraKey{cluster: key, seq: ie.Seq}
		if !s.deferredInfraLogged[logKey] {
			s.deferredInfraLogged[logKey] = true
			targetLbl := ie.Name
			if ie.Namespace != "" {
				targetLbl = ie.Namespace + "/" + ie.Name
			}
			if s.out != nil {
				fmt.Fprintf(s.out, "  ~ [t=%.2fs wall / %s] Deferring %s '%s' deletion (%s); will retry once dependent workloads finish\n", wallElapsed, key, ie.ObjectKind, targetLbl, reason)
			}
		}
		resched := ie
		resched.TargetWallOffsetSec = wallElapsed + math.Max(1.0, s.pollIntervalSec)
		return &resched, nil
	}

	if applyNodeInfraCapacityUpdate(s.liveNodeAlloc[key], s.initialNodeAlloc[key], ie, reason, false) {
		s.recordNodeCapacitySnapshot(key, float64(time.Now().UnixNano())/1e9)
	}
	return nil, nil
}

func (s *multiKueueReplaySession) executeInfraBatch(
	ctx context.Context,
	entries []mkHeapEntry[ScheduledInfraEvent],
	wallElapsed float64,
	checkSig func() bool,
) ([]mkHeapEntry[ScheduledInfraEvent], bool, error) {
	var deferred []mkHeapEntry[ScheduledInfraEvent]
	ranAny := false

	for i := 0; i < len(entries); {
		if checkSig != nil && checkSig() {
			break
		}
		offline := s.offlineSnapshot()
		cur := entries[i]
		// Batch contiguous same-timestamp Node events targeting distinct (cluster, node) pairs in parallel.
		if cur.Event.ObjectKind == "Node" && !offline[cur.ClusterKey] {
			runEnd := i + 1
			seen := map[[2]string]bool{{cur.ClusterKey, cur.Event.Name}: true}
			for runEnd < len(entries) {
				cand := entries[runEnd]
				pk := [2]string{cand.ClusterKey, cand.Event.Name}
				if cand.Event.ObjectKind != "Node" || offline[cand.ClusterKey] ||
					math.Abs(cand.TargetWallOffsetSec-cur.TargetWallOffsetSec) > 1e-6 || seen[pk] {
					break
				}
				seen[pk] = true
				runEnd++
			}
			if runEnd-i > 1 {
				run := entries[i:runEnd]
				type mkNodeExecResult struct {
					ent    mkHeapEntry[ScheduledInfraEvent]
					reason string
				}
				results := make([]mkNodeExecResult, len(run))
				syncOut := schema.NewSyncWriter(s.out)
				idxs := make([]int, len(run))
				for k := range run {
					idxs[k] = k
				}
				if err := schema.RunBounded(ctx, idxs, min(16, len(idxs)), func(c context.Context, k int) error {
					ent := run[k]
					_, reason, err := ExecuteScheduledInfraEvent(c, s.chambers[ent.ClusterKey].ChamberClient(), s.bundles[ent.ClusterKey], ent.Event, wallElapsed, &InfraEventDeps{
						Out: syncOut,
					})
					results[k] = mkNodeExecResult{ent: ent, reason: reason}
					return err
				}); err != nil {
					return deferred, ranAny, err
				}
				changedClusters := make(map[string]bool)
				for _, r := range results {
					if applyNodeInfraCapacityUpdate(s.liveNodeAlloc[r.ent.ClusterKey], s.initialNodeAlloc[r.ent.ClusterKey], r.ent.Event, r.reason, false) {
						changedClusters[r.ent.ClusterKey] = true
					}
				}
				if len(changedClusters) > 0 {
					epoch := float64(time.Now().UnixNano()) / 1e9
					for ck := range changedClusters {
						s.recordNodeCapacitySnapshot(ck, epoch)
					}
				}
				ranAny = true
				i = runEnd
				continue
			}
		}

		resched, err := s.executeInfraEvent(ctx, cur.ClusterKey, cur.Event, wallElapsed)
		if err != nil {
			return deferred, ranAny, err
		}
		if resched != nil {
			deferred = append(deferred, mkHeapEntry[ScheduledInfraEvent]{
				TargetWallOffsetSec: resched.TargetWallOffsetSec,
				ClusterKey:          cur.ClusterKey,
				Seq:                 cur.Seq,
				Event:               *resched,
			})
		} else {
			ranAny = true
		}
		i++
	}
	return deferred, ranAny, nil
}

func (s *multiKueueReplaySession) executeDelete(ctx context.Context, key string, delEv ScheduledWorkflowDeletion, wallElapsed float64, pendingCreateNames map[string]bool) error {
	if !isInitialWorkloadDeletion(delEv) {
		incKey := OwnerKey{Namespace: delEv.Namespace, Kind: delEv.ObjectKind, Name: delEv.Name, IncarnationIndex: delEv.IncarnationIndex}
		if s.skippedOfflineKeys[key][incKey] {
			delete(s.skippedOfflineKeys[key], incKey)
			if s.out != nil {
				fmt.Fprintf(s.out, "  - [t=%.2fs wall / %s] Skipped delete for never-created offline %s '%s/%s' (incarnation=%d)\n", wallElapsed, key, delEv.ObjectKind, delEv.Namespace, delEv.Name, delEv.IncarnationIndex)
			}
			return nil
		}
		if s.cancelledUnsubmitted[key][incKey] {
			return nil
		}
		matchedUnsubmitted := 0
		for _, item := range s.createHeaps[key].Items() {
			if item.Namespace == delEv.Namespace && item.ObjectKind == delEv.ObjectKind && item.Name == delEv.Name && item.IncarnationIndex == delEv.IncarnationIndex {
				matchedUnsubmitted++
			}
		}
		if matchedUnsubmitted > 0 {
			s.cancelledUnsubmitted[key][incKey] = true
			s.totalPlanned = max(0, s.totalPlanned-matchedUnsubmitted)
			if s.out != nil {
				fmt.Fprintf(s.out, "  - [t=%.2fs wall / %s] Cancelled %d pending unsubmitted %s '%s/%s' (incarnation=%d, reason=%s)\n", wallElapsed, key, matchedUnsubmitted, delEv.ObjectKind, delEv.Namespace, delEv.Name, delEv.IncarnationIndex, delEv.DeleteReason)
			}
			return nil
		}
	}

	if s.downSnapshot()[key] {
		s.deferredOfflineDeletes[key] = append(s.deferredOfflineDeletes[key], delEv)
		if s.out != nil {
			fmt.Fprintf(s.out, "  ~ [t=%.2fs wall / %s] Deferred deleting %s '%s/%s' until worker recovers\n", wallElapsed, key, delEv.ObjectKind, delEv.Namespace, delEv.AppliedName)
		}
		return nil
	}

	client := s.chambers[key].ChamberClient()
	initNames := delEv.InitialWorkloadNames
	if len(initNames) == 0 && delEv.InitialWorkloadName != "" {
		initNames = []string{delEv.InitialWorkloadName}
	}
	if len(initNames) > 0 {
		seenSynth := make(map[[2]string]bool, len(initNames))
		var sibSynthKeys [][2]string
		addSynth := func(sk [2]string) {
			if sk[1] == "" || seenSynth[sk] {
				return
			}
			seenSynth[sk] = true
			sibSynthKeys = append(sibSynthKeys, sk)
		}
		for _, initWLName := range initNames {
			sk := [2]string{delEv.Namespace, initWLName}
			addSynth(sk)
			for _, sib := range s.initialWLSiblingsByKey[key][sk] {
				addSynth(sib)
			}
		}
		prog := s.progress[key]
		keysToRemove := make(map[[2]string]bool, len(sibSynthKeys)*2)
		var liveKeysToDelete [][2]string
		seenLive := make(map[[2]string]bool, len(sibSynthKeys))
		for _, sk := range sibSynthKeys {
			lk := s.resolveInitWLKey(key, sk)
			for _, wlK := range [][2]string{lk, sk} {
				prog.CancelledInit[wlK] = true
				prog.ResubmittedInit[wlK] = true
				delete(prog.Finished, wlK)
				delete(prog.VanishedAssumedFinished, wlK)
				delete(prog.Seen, wlK)
				delete(prog.AbsentSince, wlK)
				keysToRemove[wlK] = true
			}
			if !seenLive[lk] {
				seenLive[lk] = true
				liveKeysToDelete = append(liveKeysToDelete, lk)
			}
		}

		type parentDeleteTarget struct {
			kind   string
			name   string
			apiVer string
		}
		var parentTargets []parentDeleteTarget
		if key == ManagementClusterKey {
			seenParent := make(map[[2]string]bool)
			for _, sk := range sibSynthKeys {
				if pi, ok := s.mgrT0ParentBySynthetic[sk]; ok && !seenParent[pi] {
					seenParent[pi] = true
					pAPIVer := ""
					if iwl, ok := s.initialWLByKey[key][sk]; ok && iwl.RawParentManifest != nil {
						pAPIVer = iwl.RawParentManifest.GetAPIVersion()
					}
					parentTargets = append(parentTargets, parentDeleteTarget{
						kind:   pi[0],
						name:   pi[1],
						apiVer: pAPIVer,
					})
				}
			}
		}
		if len(parentTargets) > 0 {
			for _, pt := range parentTargets {
				hasFutureParent := pendingCreateNames[pt.name] || hasFutureSameNameCreate(s.createHeaps[key].Items(), delEv.Namespace, pt.name)
				pDelEv := delEv
				pDelEv.ObjectKind = pt.kind
				pDelEv.ManifestKind = pt.kind
				pDelEv.ManifestAPIVersion = pt.apiVer
				pDelEv.AppliedName = pt.name
				pDelEv.Name = pt.name
				if err := DeleteWorkflowAndChildren(ctx, client, pDelEv, delEv.DeleteReason == "before_recreate" || hasFutureParent); err != nil {
					return err
				}
			}
			for _, lk := range liveKeysToDelete {
				_ = client.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "Workload", lk[0], lk[1], true)
			}
		} else {
			for _, sk := range sibSynthKeys {
				if iwl, ok := s.initialWLByKey[key][sk]; ok {
					if err := deleteT0WorkloadPods(ctx, client, delEv.Namespace, iwl.Pods); err != nil {
						return err
					}
				}
			}
			for _, lk := range liveKeysToDelete {
				_ = client.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "Workload", lk[0], lk[1], true)
			}
		}
		var keptInit []InitialWorkloadPodGroup
		for _, w := range s.activeInitialWLs[key] {
			if !keysToRemove[[2]string{w.Namespace, w.WorkloadName}] {
				keptInit = append(keptInit, w)
			}
		}
		s.activeInitialWLs[key] = keptInit
		if s.out != nil && len(liveKeysToDelete) > 0 {
			extraSuffix := ""
			if len(liveKeysToDelete) > 1 {
				extraSuffix = fmt.Sprintf(" (+%d replica/chunk(s))", len(liveKeysToDelete)-1)
			}
			fmt.Fprintf(s.out, "  - [t=%.2fs wall / %s] Deleted t0 initial Workload '%s/%s'%s\n", wallElapsed, key, liveKeysToDelete[0][0], liveKeysToDelete[0][1], extraSuffix)
		}
		return nil
	}

	hasFutureSame := pendingCreateNames[delEv.AppliedName] || hasFutureSameNameCreate(s.createHeaps[key].Items(), delEv.Namespace, delEv.AppliedName)
	if err := DeleteWorkflowAndChildren(ctx, client, delEv, delEv.DeleteReason == "before_recreate" || hasFutureSame); err != nil {
		return err
	}
	delKind := delEv.ManifestKind
	if delKind == "" {
		delKind = delEv.ObjectKind
	}
	s.progress[key].Cancelled[OwnerKey{Namespace: delEv.Namespace, Kind: delKind, Name: delEv.AppliedName, IncarnationIndex: delEv.IncarnationIndex}] = true
	delete(s.submittedNonCancelled[key], [2]string{delEv.Namespace, delEv.AppliedName})
	if s.out != nil {
		fmt.Fprintf(s.out, "  - [t=%.2fs wall / %s] Deleted %s '%s/%s' (incarnation=%d, reason=%s)\n", wallElapsed, key, delEv.ObjectKind, delEv.Namespace, delEv.AppliedName, delEv.IncarnationIndex, delEv.DeleteReason)
	}
	return nil
}

func (s *multiKueueReplaySession) createBatch(ctx context.Context, key string, batch []ScheduledWorkflow, wallElapsed float64) error {
	recordSkipped := func() {
		s.skippedCount += len(batch)
		for _, x := range batch {
			s.skippedOfflineKeys[key][OwnerKey{Namespace: x.Namespace, Kind: x.ObjectKind, Name: x.Name, IncarnationIndex: x.IncarnationIndex}] = true
		}
		if s.out != nil {
			fmt.Fprintf(s.out, "  ! [t=%.2fs wall / %s] Skipped creating %d workflow(s) (worker cluster is down)\n", wallElapsed, key, len(batch))
		}
	}
	if s.offlineSnapshot()[key] {
		recordSkipped()
		return nil
	}
	if len(s.deferredOfflineDeletes[key]) > 0 {
		pendingNames := make(map[string]bool, len(batch))
		for _, x := range batch {
			n := ""
			if x.Manifest != nil {
				n = x.Manifest.GetName()
			}
			if n == "" {
				n = x.Name
			}
			pendingNames[n] = true
		}
		if _, err := s.drainDeferredOfflineDeletes(ctx, wallElapsed, key, pendingNames); err != nil {
			return err
		}
		if s.offlineSnapshot()[key] {
			recordSkipped()
			return nil
		}
	}

	plan := PlanCreationBatch(batch, s.maxRunSeconds, wallElapsed)
	client := s.chambers[key].ChamberClient()
	created, err := applyWorkflowsInChunks(ctx, client, plan.CreateNow, plan.MaxWorkers, maxApplyBatchChunk, s.isStopRequested)
	if err != nil {
		return err
	}
	if !s.isStopRequested() {
		for _, x := range plan.Deferred {
			s.createHeaps[key].PushItem(x)
		}
		if plan.WaitNextSecond {
			s.fifoGateByCluster[key] = time.Since(s.t0Start).Seconds() + SecondsUntilNextCreationSecond(time.Now())
		}
	}
	if len(created) == 0 {
		return nil
	}
	nowSub := time.Now()
	s.submittedCount += len(created)
	podSum := 0
	prog := s.progress[key]
	for _, x := range created {
		podSum += x.PodCount
		appliedName, appliedKind := appliedNameAndKind(x.Manifest, x.Name, x.ObjectKind)
		s.submittedNonCancelled[key][[2]string{x.Namespace, appliedName}] = [3]string{x.Namespace, x.LocalQueueName, appliedName}
		ok := OwnerKey{Namespace: x.Namespace, Kind: appliedKind, Name: appliedName, IncarnationIndex: x.IncarnationIndex}
		if appliedKind == "Deployment" || x.ObjectKind == "Deployment" {
			prog.SubmittedDeployments = append(prog.SubmittedDeployments, ok)
		} else {
			prog.Submitted = append(prog.Submitted, ok)
			prog.SubmittedAt[ok] = nowSub
			if x.Manifest != nil {
				prog.OwnerAPIVersion[ok] = x.Manifest.GetAPIVersion()
			}
		}
	}
	s.totalPodsSubmitted += podSum
	if s.out != nil {
		prefix := fmt.Sprintf("  + [t=%.2fs wall / %s]", time.Since(s.t0Start).Seconds(), key)
		if len(created) == 1 {
			first := created[0]
			lq := first.LocalQueueName
			if lq == "" {
				lq = "-"
			}
			fmt.Fprintf(s.out, "%s Created %s '%s/%s' (queue=%s, pods=%d, pod_exec=%.2fs)\n", prefix, first.ObjectKind, first.Namespace, first.Name, lq, first.PodCount, first.CompressedDurationSec)
		} else {
			fmt.Fprintf(s.out, "%s Created batch of %d workflow(s) ('%s' .. '%s', pods=%d)\n", prefix, len(created), created[0].Name, created[len(created)-1].Name, podSum)
		}
	}
	return nil
}

func (s *multiKueueReplaySession) printStatus(ctx context.Context, note string) {
	if s.out == nil {
		return
	}
	wallElapsed := time.Since(s.t0Start).Seconds()
	offlineSet := s.offlineSnapshot()
	downSet := s.downSnapshot()
	downSlice := schema.SortedKeys(downSet)
	var preMgrWLs []*kueuev1beta2.Workload
	var preWrkWLs map[string][]*kueuev1beta2.Workload
	if !s.lastPollAt.IsZero() && time.Since(s.lastPollAt) < 2*time.Second {
		preMgrWLs = s.lastPolledWorkloads[ManagementClusterKey]
		preWrkWLs = make(map[string][]*kueuev1beta2.Workload)
		for k, v := range s.lastPolledWorkloads {
			if k != ManagementClusterKey && !downSet[k] {
				preWrkWLs[k] = v
			}
		}
	}
	snap := chamber.QueryMultiKueueStatus(ctx, s.federation, chamber.QueryMultiKueueStatusOptions{
		IncludeKueueWorkloads:     true,
		OfflineWorkers:            downSlice,
		WorkloadNamespaces:        s.allWorkloadNamespaces,
		FastFail:                  true,
		RequestTimeout:            3 * time.Second,
		IncludeClusterQueues:      false,
		IncludeJobSets:            false,
		PreloadedManagerWorkloads: preMgrWLs,
		PreloadedWorkerWorkloads:  preWrkWLs,
	})
	wParts := make([]string, 0, len(s.mkBundle.WorkerOrder))
	for _, wName := range s.mkBundle.WorkerOrder {
		detail := fmt.Sprintf("disp=%d", snap.DispatchedByWorker[wName])
		if ws, ok := snap.WorkerStatuses[wName]; ok {
			detail += fmt.Sprintf(",adm=%d,pods=%dr", ws.WorkloadsAdmitted, ws.PodsRunning)
		}
		tag := ""
		if offlineSet[wName] {
			tag = "[DOWN]"
		} else if downSet[wName] {
			tag = "[UNREACH]"
		}
		wParts = append(wParts, fmt.Sprintf("%s%s(%s)", wName, tag, detail))
	}
	ms := snap.ManagerStatus
	noteSuffix := ""
	if note != "" {
		noteSuffix = " | " + note
	}
	fmt.Fprintf(
		s.out,
		"  [t=%6.1fs] Sub %d/%d | Mgr adm=%d pend=%d fin=%d | %s%s\n",
		wallElapsed, s.submittedCount, s.totalPlanned,
		ms.WorkloadsAdmitted, ms.WorkloadsPending, ms.WorkloadsFinished,
		strings.Join(wParts, " "), noteSuffix,
	)
}
