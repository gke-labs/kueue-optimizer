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
	"container/heap"
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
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
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	out := make(map[string]bool, len(s.offlineWorkers)+len(s.pendingDownCounts))
	for w := range s.offlineWorkers {
		out[w] = true
	}
	for w, cnt := range s.pendingDownCounts {
		if cnt > 0 {
			out[w] = true
		}
	}
	return out
}

func (s *multiKueueReplaySession) downSnapshot() map[string]bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	out := make(map[string]bool, len(s.offlineWorkers)+len(s.unreachableWorkers)+len(s.pendingDownCounts))
	for w := range s.offlineWorkers {
		out[w] = true
	}
	for w := range s.unreachableWorkers {
		out[w] = true
	}
	for w, cnt := range s.pendingDownCounts {
		if cnt > 0 {
			out[w] = true
		}
	}
	return out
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

func (s *multiKueueReplaySession) isStoppedOrExited() bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.stopRequested || s.loopExited
}

func (s *multiKueueReplaySession) recordNodeCapacitySnapshot(key string, epoch float64) {
	totals := make(map[string]float64)
	for _, allocMap := range s.liveNodeAlloc[key] {
		for rk, rv := range allocMap {
			if rv > 0 {
				totals[rk] += rv
			}
		}
	}
	capAny := make(map[string]any, len(totals))
	for rk, rv := range totals {
		capAny[rk] = rv
	}
	s.stateMu.Lock()
	s.nodeTimelines[key] = append(s.nodeTimelines[key], map[string]any{"epoch": epoch, "capacity": capAny})
	s.stateMu.Unlock()
}

func (s *multiKueueReplaySession) launchWorkerOutageAsync(ctx context.Context, clusterName string, down bool, wallElapsed float64) {
	ost := &outageState{
		mu:                    &s.stateMu,
		cachedSnapshots:       s.cachedSnapshots,
		offlineWorkers:        s.offlineWorkers,
		unreachableWorkers:    s.unreachableWorkers,
		workerOutageEpochs:    s.workerOutageEpochs,
		workerOutageIntervals: s.workerOutageIntervals,
		nodeTimelines:         s.nodeTimelines,
		isStopRequested:       s.isStoppedOrExited,
		out:                   s.out,
		errOut:                s.errOut,
	}
	if _, ok := s.federation.Workers[clusterName]; !ok {
		_ = simulateWorkerClusterOutage(ctx, s.federation, clusterName, down, wallElapsed, ost)
		return
	}

	s.stateMu.Lock()
	prevDone := s.workerOutageCh[clusterName]
	myDone := make(chan struct{})
	s.workerOutageCh[clusterName] = myDone
	if down {
		s.pendingDownCounts[clusterName]++
	}
	s.inFlightOutages++
	s.stateMu.Unlock()

	s.outageWG.Add(1)
	go func() {
		defer s.outageWG.Done()
		defer close(myDone)
		defer func() {
			s.stateMu.Lock()
			if down {
				s.pendingDownCounts[clusterName]--
				if s.pendingDownCounts[clusterName] <= 0 {
					delete(s.pendingDownCounts, clusterName)
				}
			}
			s.inFlightOutages--
			s.stateMu.Unlock()
		}()
		if prevDone != nil {
			<-prevDone
		}
		if s.isStoppedOrExited() {
			return
		}
		if err := simulateWorkerClusterOutage(ctx, s.federation, clusterName, down, wallElapsed, ost); err != nil {
			s.stateMu.Lock()
			s.outageErrors = append(s.outageErrors, err)
			s.stateMu.Unlock()
		}
	}()
}

func (s *multiKueueReplaySession) executeInfraEvent(ctx context.Context, key string, ie ScheduledInfraEvent, wallElapsed float64) (*ScheduledInfraEvent, error) {
	if key == ManagementClusterKey && ie.ObjectKind == "MultiKueueCluster" && ie.EventType != "Deleted" {
		anns := asMap(asMap(ie.Manifest["metadata"])["annotations"])
		outage := strings.ToLower(strings.TrimSpace(asString(anns[ClusterOutageAnnotation])))
		switch outage {
		case "true", "1", "yes", "false", "0", "no":
			s.launchWorkerOutageAsync(ctx, ie.Name, outage == "true" || outage == "1" || outage == "yes", wallElapsed)
			return nil, nil
		}
		if wb, ok := s.mkBundle.Workers[ie.Name]; ok && ie.Manifest != nil {
			EnsureMultiKueueClusterKubeconfig(ie.Manifest, wb.SecretName(), true)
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
	pendingItems := append([]ScheduledWorkflow(nil), (*s.createHeaps[key])...)
	var activeInit []InitialWorkloadPodGroup
	for _, w := range s.activeInitialWLs[key] {
		rawK := [2]string{w.Namespace, w.WorkloadName}
		resK := s.resolveInitWLKey(key, rawK)
		if !prog.Finished[resK] && !prog.CancelledInit[resK] && !prog.Finished[rawK] && !prog.CancelledInit[rawK] {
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
		CQToFlavors:              qt.CQToFlavors,
		SubmittedNonCancelled:    subNonCancel,
		Out:                      s.out,
	})
	if err != nil {
		return nil, err
	}
	if deferred {
		logKey := [2]any{key, ie.Seq}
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

	if ie.ObjectKind == "Node" && ie.Name != "" {
		liveAlloc := s.liveNodeAlloc[key]
		if reason == "not_found" {
			delete(liveAlloc, ie.Name)
		} else if ie.EventType == "Deleted" {
			if _, ok := liveAlloc[ie.Name]; ok {
				delete(liveAlloc, ie.Name)
				s.recordNodeCapacitySnapshot(key, float64(time.Now().UnixNano())/1e9)
			}
		} else if ie.EventType == "New" && ie.Manifest != nil {
			if newAlloc := ExtractNodeAlloc(ie.Manifest); len(newAlloc) > 0 && !floatMapEqual(newAlloc, liveAlloc[ie.Name]) {
				liveAlloc[ie.Name] = newAlloc
				s.recordNodeCapacitySnapshot(key, float64(time.Now().UnixNano())/1e9)
			}
		} else if ie.EventType == "Update" {
			if ie.HasExplicitCapacity && ie.Manifest != nil {
				if newAlloc := ExtractNodeAlloc(ie.Manifest); len(newAlloc) > 0 && !floatMapEqual(newAlloc, liveAlloc[ie.Name]) {
					liveAlloc[ie.Name] = newAlloc
					s.recordNodeCapacitySnapshot(key, float64(time.Now().UnixNano())/1e9)
				}
			} else if _, exists := liveAlloc[ie.Name]; !exists {
				if orig, ok := s.initialNodeAlloc[key][ie.Name]; ok {
					cp := make(map[string]float64, len(orig))
					for rk, rv := range orig {
						cp[rk] = rv
					}
					liveAlloc[ie.Name] = cp
					s.recordNodeCapacitySnapshot(key, float64(time.Now().UnixNano())/1e9)
				}
			}
		}
	}
	return nil, nil
}

func (s *multiKueueReplaySession) executeDelete(ctx context.Context, key string, delEv ScheduledWorkflowDeletion, wallElapsed float64, pendingCreateNames map[string]bool) error {
	if delEv.InitialWorkloadName == "" {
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
		for _, item := range *s.createHeaps[key] {
			if item.Namespace == delEv.Namespace && item.ObjectKind == delEv.ObjectKind && item.Name == delEv.Name && item.IncarnationIndex == delEv.IncarnationIndex {
				s.cancelledUnsubmitted[key][incKey] = true
				s.totalPlanned = max(0, s.totalPlanned-1)
				if s.out != nil {
					fmt.Fprintf(s.out, "  - [t=%.2fs wall / %s] Cancelled pending unsubmitted %s '%s/%s' (incarnation=%d, reason=%s)\n", wallElapsed, key, delEv.ObjectKind, delEv.Namespace, delEv.Name, delEv.IncarnationIndex, delEv.DeleteReason)
				}
				return nil
			}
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
	if delEv.InitialWorkloadName != "" {
		synthKey := [2]string{delEv.Namespace, delEv.InitialWorkloadName}
		sibSynthKeys := s.initialWLSiblingsByKey[key][synthKey]
		if len(sibSynthKeys) == 0 {
			sibSynthKeys = [][2]string{synthKey}
		}
		liveKey := s.resolveInitWLKey(key, synthKey)
		prog := s.progress[key]
		keysToRemove := map[[2]string]bool{synthKey: true, liveKey: true}
		var liveKeysToDelete [][2]string
		seenLive := make(map[[2]string]bool)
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

		var parentInfo *[2]string
		if key == ManagementClusterKey {
			for _, sk := range sibSynthKeys {
				if pi, ok := s.mgrT0ParentBySynthetic[sk]; ok {
					cp := pi
					parentInfo = &cp
					break
				}
			}
		}
		if parentInfo != nil {
			parentKind, parentName := parentInfo[0], parentInfo[1]
			parentAPIVer := ""
			if iwlPrimary, ok := s.initialWLByKey[key][synthKey]; ok && iwlPrimary.RawParentManifest != nil {
				parentAPIVer = asString(iwlPrimary.RawParentManifest["apiVersion"])
			}
			hasFutureParent := pendingCreateNames[parentName]
			if !hasFutureParent {
				for _, item := range *s.createHeaps[key] {
					n := metaName(item.Manifest)
					if n == "" {
						n = item.Name
					}
					if item.Namespace == delEv.Namespace && n == parentName {
						hasFutureParent = true
						break
					}
				}
			}
			pDelEv := delEv
			pDelEv.ObjectKind = parentKind
			pDelEv.ManifestKind = parentKind
			pDelEv.ManifestAPIVersion = parentAPIVer
			pDelEv.AppliedName = parentName
			pDelEv.Name = parentName
			if err := DeleteWorkflowAndChildren(ctx, client, pDelEv, delEv.DeleteReason == "before_recreate" || hasFutureParent); err != nil {
				return err
			}
			_ = client.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "Workload", liveKey[0], liveKey[1], true)
		} else {
			for _, sk := range sibSynthKeys {
				if iwl, ok := s.initialWLByKey[key][sk]; ok {
					for _, pSpec := range iwl.Pods {
						pmName := metaName(pSpec.Manifest)
						if pmName == "" {
							pmName = pSpec.Name
						}
						if _, _, err := CheckedAPIRequest(
							ctx, client, "DELETE",
							fmt.Sprintf("/api/v1/namespaces/%s/pods/%s?gracePeriodSeconds=0", delEv.Namespace, pmName),
							nil, "", true, fmt.Sprintf("Delete t0 Pod '%s/%s'", delEv.Namespace, pmName),
						); err != nil {
							return err
						}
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
		if s.out != nil {
			fmt.Fprintf(s.out, "  - [t=%.2fs wall / %s] Deleted t0 initial Workload '%s/%s'\n", wallElapsed, key, liveKey[0], liveKey[1])
		}
		return nil
	}

	hasFutureSame := pendingCreateNames[delEv.AppliedName]
	if !hasFutureSame {
		for _, item := range *s.createHeaps[key] {
			n := metaName(item.Manifest)
			if n == "" {
				n = item.Name
			}
			if item.Namespace == delEv.Namespace && n == delEv.AppliedName {
				hasFutureSame = true
				break
			}
		}
	}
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
			n := metaName(x.Manifest)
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
	var created []ScheduledWorkflow
	for idx := 0; idx < len(plan.CreateNow); idx += maxApplyBatchChunk {
		if s.stopRequested {
			break
		}
		end := min(len(plan.CreateNow), idx+maxApplyBatchChunk)
		chunk := plan.CreateNow[idx:end]
		docs := make([]map[string]any, len(chunk))
		for i, x := range chunk {
			docs[i] = x.Manifest
		}
		if err := client.ApplyManifestsParallel(ctx, docs, plan.MaxWorkers, ""); err != nil {
			return err
		}
		created = append(created, chunk...)
	}
	if !s.stopRequested {
		for _, x := range plan.Deferred {
			heap.Push(s.createHeaps[key], x)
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
		appliedKind := asString(x.Manifest["kind"])
		if appliedKind == "" {
			appliedKind = x.ObjectKind
		}
		appliedName := metaName(x.Manifest)
		if appliedName == "" {
			appliedName = x.Name
		}
		s.submittedNonCancelled[key][[2]string{x.Namespace, appliedName}] = [3]string{x.Namespace, x.LocalQueueName, appliedName}
		ok := OwnerKey{Namespace: x.Namespace, Kind: appliedKind, Name: appliedName, IncarnationIndex: x.IncarnationIndex}
		if appliedKind == "Deployment" || x.ObjectKind == "Deployment" {
			prog.SubmittedDeployments = append(prog.SubmittedDeployments, ok)
		} else {
			prog.Submitted = append(prog.Submitted, ok)
			prog.SubmittedAt[ok] = nowSub
			prog.OwnerAPIVersion[ok] = asString(x.Manifest["apiVersion"])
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
	downSlice := sortedMapKeys(downSet)
	var preMgrWLs []map[string]any
	var preWrkWLs map[string][]map[string]any
	if !s.lastPollAt.IsZero() && time.Since(s.lastPollAt) < 2*time.Second {
		preMgrWLs = s.lastPolledWorkloads[ManagementClusterKey]
		preWrkWLs = make(map[string][]map[string]any)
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
