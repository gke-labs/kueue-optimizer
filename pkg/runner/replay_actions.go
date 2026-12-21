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
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func (s *singleClusterReplayState) listNamespaceWorkloads(ctx context.Context, namespace string) []*kueuev1beta2.Workload {
	if s.mgr != nil {
		if wc := s.mgr.WatchCache(); wc != nil && wc.IsHealthy() {
			if items, err := wc.ListWorkloads(namespace); err == nil {
				return items
			}
		}
	}
	if s.client == nil || s.client.Kueue() == nil {
		return nil
	}
	wlList, err := s.client.Kueue().KueueV1beta2().Workloads(namespace).List(ensureContext(ctx), metav1.ListOptions{})
	if err != nil {
		if s.out != nil {
			fmt.Fprintf(s.out, "  ! [warn] failed listing Workloads in '%s' before delete: %v\n", namespace, err)
		}
		return nil
	}
	if wlList == nil {
		return nil
	}
	out := make([]*kueuev1beta2.Workload, len(wlList.Items))
	for i := range wlList.Items {
		out[i] = &wlList.Items[i]
	}
	return out
}

func (s *singleClusterReplayState) recordNamespaceWLProgress(ns string, nsWLItems []*kueuev1beta2.Workload) {
	if len(nsWLItems) == 0 {
		return
	}
	presentMinusInit := make(map[[2]string]bool)
	finishedMinusInit := make(map[[2]string]bool)
	for _, wl := range nsWLItems {
		if wl == nil || wl.Name == "" {
			continue
		}
		wNS := wl.Namespace
		if wNS == "" {
			wNS = ns
		}
		wk := [2]string{wNS, wl.Name}
		isFin := schema.HasMetaConditionTrue(wl.Status.Conditions, kueuev1beta2.WorkloadFinished)
		if s.initialWLKeys[wk] {
			if isFin {
				s.everFinishedInitWLs[wk] = true
			}
			continue
		}
		presentMinusInit[wk] = true
		if isFin {
			finishedMinusInit[wk] = true
		}
	}
	for wk := range s.nonServingFinishedKeys(presentMinusInit) {
		if !s.isCancelledSchedWLKey(wk) {
			s.everSeenSchedWLKeys[wk] = true
		}
	}
	for wk := range s.nonServingFinishedKeys(finishedMinusInit) {
		if !s.isCancelledSchedWLKey(wk) {
			s.everFinishedSchedWLs[wk] = true
			delete(s.vanishedAssumedFin, wk)
		}
	}
	for wk := range s.cancelledSchedWLKeys {
		delete(s.everFinishedSchedWLs, wk)
	}
}

func (s *singleClusterReplayState) executeWorkflowDeletion(ctx context.Context, delEv ScheduledWorkflowDeletion, wallElapsed float64) error {
	return s.executeWorkflowDeletionBatch(ctx, []ScheduledWorkflowDeletion{delEv}, wallElapsed)
}

func (s *singleClusterReplayState) executeWorkflowDeletionBatch(ctx context.Context, batch []ScheduledWorkflowDeletion, wallElapsed float64) error {
	if len(batch) == 0 {
		return nil
	}

	type deleteWorkItem struct {
		delEv           ScheduledWorkflowDeletion
		isT0            bool
		initNames       []string
		logicalIncKey   OwnerKey
		delOwnerKind    string
		delOwnerName    string
		preExisting     map[[2]string]bool
		alreadyFinished bool
		matchedWLKeys   map[[2]string]bool
		waitGone        bool
	}

	nsWLsCache := make(map[string][]*kueuev1beta2.Workload)
	var workItems []deleteWorkItem

	// Phase A (serial, in-memory + at most one namespace-scoped Workload LIST per namespace).
	for _, delEv := range batch {
		initNames := delEv.InitialWorkloadNames
		if len(initNames) == 0 && delEv.InitialWorkloadName != "" {
			initNames = []string{delEv.InitialWorkloadName}
		}
		if len(initNames) > 0 {
			for _, initWLN := range initNames {
				s.resubmittedInitialWLs[[2]string{delEv.Namespace, initWLN}] = true
			}
			workItems = append(workItems, deleteWorkItem{
				delEv:     delEv,
				isT0:      true,
				initNames: append([]string(nil), initNames...),
			})
			continue
		}

		incKey := OwnerKey{Namespace: delEv.Namespace, Kind: delEv.ObjectKind, Name: delEv.Name, IncarnationIndex: delEv.IncarnationIndex}
		logicalIncKey := incKey
		if lk, ok := s.pgLogicalByMemberInc[incKey]; ok {
			logicalIncKey = lk
		} else if lk, ok := s.pgLogicalByMemberInc[OwnerKey{Namespace: delEv.Namespace, Kind: delEv.ObjectKind, Name: delEv.AppliedName, IncarnationIndex: delEv.IncarnationIndex}]; ok {
			logicalIncKey = lk
		}
		isPGMemberDel := logicalIncKey != incKey

		// Cancel pending unsubmitted workflows in memory before issuing any API calls.
		var matchingUnsub []ScheduledWorkflow
		for _, w := range s.evHeap.Items() {
			wKey := OwnerKey{Namespace: w.Namespace, Kind: w.ObjectKind, Name: w.Name, IncarnationIndex: w.IncarnationIndex}
			if wKey == incKey || logicalWLKey(w) == incKey {
				matchingUnsub = append(matchingUnsub, w)
			}
		}
		s.terminatedIncarnations[incKey] = true
		if len(matchingUnsub) > 0 {
			s.cancelledUnsubmitted[incKey] = true
			removedSeqs := make(map[int]bool, len(matchingUnsub))
			for _, w := range matchingUnsub {
				removedSeqs[w.Seq] = true
				delete(s.fifoDeferredSeqs, w.Seq)
			}
			s.evHeap.Filter(func(w ScheduledWorkflow) bool { return !removedSeqs[w.Seq] })
			s.totalPlanned = max(0, s.totalPlanned-len(matchingUnsub))
			if !s.submittedLogicalWLs[logicalIncKey] {
				stillInHeap := false
				for _, w := range s.evHeap.Items() {
					if logicalWLKey(w) == logicalIncKey {
						stillInHeap = true
						break
					}
				}
				if !stillInHeap {
					delete(s.plannedLogicalWLs, logicalIncKey)
				}
			}
			if s.out != nil {
				fmt.Fprintf(
					s.out,
					"  - [t=%.2fs wall / +%.2fs] Cancelled pending unsubmitted %s '%s/%s' (incarnation=%d, reason=%s)\n",
					wallElapsed, delEv.RawOffsetSec, delEv.ObjectKind, delEv.Namespace, delEv.Name, delEv.IncarnationIndex, delEv.DeleteReason,
				)
			}
			continue
		}

		nsWLItems, cached := nsWLsCache[delEv.Namespace]
		if !cached {
			nsWLItems = s.listNamespaceWorkloads(ctx, delEv.Namespace)
			nsWLsCache[delEv.Namespace] = nsWLItems
			s.recordNamespaceWLProgress(delEv.Namespace, nsWLItems)
		}

		preExisting := s.preExistingWLByInc[logicalIncKey]
		if !isPGMemberDel {
			delete(s.preExistingWLByInc, logicalIncKey)
		}
		delKind := delEv.ManifestKind
		if delKind == "" {
			delKind = delEv.ObjectKind
		}
		delOwnerKind, delOwnerName := delKind, delEv.AppliedName
		if isPGMemberDel {
			delOwnerKind, delOwnerName = "PodGroup", logicalIncKey.Name
		}

		alreadyFinished := false
		matchedWLKeys := make(map[[2]string]bool)
		for _, wlIt := range nsWLItems {
			if wlIt == nil {
				continue
			}
			wlN := wlIt.Name
			wlKey := [2]string{delEv.Namespace, wlN}
			if wlN != "" && (preExisting[wlKey] || s.initialWLKeys[wlKey]) {
				continue
			}
			ownerHit := hasOwnerRef(wlIt.OwnerReferences, "", delEv.AppliedName)
			if ownerHit || (wlN != "" && (wlN == delOwnerName || WorkloadNameMatchesOwner(wlN, delOwnerKind, delOwnerName))) {
				if wlN != "" && !s.initialWLKeys[wlKey] {
					matchedWLKeys[wlKey] = true
				}
				if schema.HasMetaConditionTrue(wlIt.Status.Conditions, kueuev1beta2.WorkloadFinished) {
					alreadyFinished = true
					if wlN != "" && !s.initialWLKeys[wlKey] {
						s.everFinishedSchedWLs[wlKey] = true
					}
					break
				}
			}
		}
		if !alreadyFinished {
			for wkFin := range s.everFinishedSchedWLs {
				if !preExisting[wkFin] && wkFin[0] == delEv.Namespace && WorkloadNameMatchesOwner(wkFin[1], delOwnerKind, delOwnerName) {
					alreadyFinished = true
					break
				}
			}
		}

		if delEv.ObjectKind == "Deployment" || delEv.ManifestKind == "Deployment" {
			depDelKey := [2]string{delEv.Namespace, delEv.AppliedName}
			s.syncServingWorkloads(ctx, &depDelKey, nsWLItems, []string{delEv.Namespace})
			delete(s.activeDeploymentReplicas, depDelKey)
			delete(s.deploymentPausedState, depDelKey)
			delete(s.deferredPausedUpgrade, depDelKey)
			delete(s.expectedCleanRetirements, depDelKey)
			delete(s.retireEligibleWLs, depDelKey)
			delete(s.upgradeActiveDeps, depDelKey)
		}

		hasFutureSameName := hasFutureSameNameCreate(s.evHeap.Items(), delEv.Namespace, delEv.AppliedName)
		workItems = append(workItems, deleteWorkItem{
			delEv:           delEv,
			logicalIncKey:   logicalIncKey,
			delOwnerKind:    delOwnerKind,
			delOwnerName:    delOwnerName,
			preExisting:     preExisting,
			alreadyFinished: alreadyFinished,
			matchedWLKeys:   matchedWLKeys,
			waitGone:        delEv.DeleteReason == "before_recreate" || hasFutureSameName,
		})
	}

	if len(workItems) == 0 {
		return nil
	}

	// Phase B (parallel network I/O).
	if err := schema.RunBounded(ctx, workItems, min(16, len(workItems)), func(c context.Context, wi deleteWorkItem) error {
		if wi.isT0 {
			for _, initWLN := range wi.initNames {
				wlKey := [2]string{wi.delEv.Namespace, initWLN}
				if iwl, ok := s.initialWLByKey[wlKey]; ok {
					if err := deleteT0WorkloadPods(c, s.client, wi.delEv.Namespace, iwl.Pods); err != nil {
						return err
					}
				}
				_ = s.client.DeleteObj(c, "kueue.x-k8s.io/v1beta2", "Workload", wi.delEv.Namespace, initWLN, true)
			}
			return nil
		}
		return DeleteWorkflowAndChildren(c, s.client, wi.delEv, wi.waitGone)
	}); err != nil {
		return err
	}

	// Phase C (serial, in-memory state updates and logging).
	for _, wi := range workItems {
		delEv := wi.delEv
		if wi.isT0 {
			if s.out != nil {
				chunkSuffix := ""
				if len(wi.initNames) > 1 {
					chunkSuffix = fmt.Sprintf(" (+%d chunk(s))", len(wi.initNames)-1)
				}
				fmt.Fprintf(
					s.out,
					"  - [t=%.2fs wall / +%.2fs] Deleted t0 initial Workload '%s/%s'%s\n",
					wallElapsed, delEv.RawOffsetSec, delEv.Namespace, wi.initNames[0], chunkSuffix,
				)
			}
			continue
		}
		incKey := OwnerKey{Namespace: delEv.Namespace, Kind: delEv.ObjectKind, Name: delEv.Name, IncarnationIndex: delEv.IncarnationIndex}
		delete(s.submittedNonCancelled, [2]string{delEv.Namespace, delEv.AppliedName})
		delete(s.submittedBatchRecords, wi.logicalIncKey)

		if !wi.alreadyFinished && !s.initialDepIncKeys[incKey] {
			if !s.cancelledLogicalWLs[wi.logicalIncKey] {
				s.cancelledLogicalWLs[wi.logicalIncKey] = true
				s.cancelledWorkflowCount++
				if delEv.ObjectKind != "Deployment" && delEv.ManifestKind != "Deployment" {
					s.finiteBatchCancelled++
				}
				s.cancelledOwnerSpecs = append(s.cancelledOwnerSpecs, cancelledOwnerSpec{
					Namespace: delEv.Namespace, Kind: wi.delOwnerKind, Name: wi.delOwnerName, PreExistingWLKeys: wi.preExisting,
				})
			}
			for wk := range wi.matchedWLKeys {
				s.cancelledSchedWLKeys[wk] = true
			}
			for wkSeen := range s.everSeenSchedWLKeys {
				if !s.everFinishedSchedWLs[wkSeen] && !wi.preExisting[wkSeen] && wkSeen[0] == delEv.Namespace && WorkloadNameMatchesOwner(wkSeen[1], wi.delOwnerKind, wi.delOwnerName) {
					s.cancelledSchedWLKeys[wkSeen] = true
				}
			}
			for wk := range s.cancelledSchedWLKeys {
				delete(s.everFinishedSchedWLs, wk)
			}
		}
		if s.out != nil {
			fmt.Fprintf(
				s.out,
				"  - [t=%.2fs wall / +%.2fs] Deleted %s '%s/%s' (incarnation=%d, reason=%s)\n",
				wallElapsed, delEv.RawOffsetSec, delEv.ObjectKind, delEv.Namespace, delEv.Name, delEv.IncarnationIndex, delEv.DeleteReason,
			)
		}
	}
	return nil
}

func (s *singleClusterReplayState) executeWorkflowUpdate(ctx context.Context, upd ScheduledWorkflowUpdate, wallElapsed float64) error {
	incKey := OwnerKey{Namespace: upd.Namespace, Kind: upd.ObjectKind, Name: upd.Name, IncarnationIndex: upd.IncarnationIndex}
	if s.terminatedIncarnations[incKey] {
		return nil
	}
	s.syncServingWorkloads(ctx, nil, nil, []string{upd.Namespace})
	depKey := [2]string{upd.Namespace, upd.AppliedName}
	addStringSet(s.knownDeployNamesByNS, upd.Namespace, upd.AppliedName)
	prevRep, hadPrev := s.activeDeploymentReplicas[depKey]
	if !hadPrev {
		prevRep = upd.Replicas
	}

	preAdmittedWLs := make(map[[2]string]bool)
	for wk, entry := range s.liveServingWLs {
		if [2]string{wk[0], entry.DeploymentName} == depKey && isCurrentlyAdmittedServingWL(entry.Doc) {
			preAdmittedWLs[wk] = true
		}
	}
	liveAdmitted := len(preAdmittedWLs)

	hasUpgrade := false
	for _, ut := range upd.UpdateTypes {
		if ut == "Upgrade" {
			hasUpgrade = true
			break
		}
	}
	if hasUpgrade && upd.Paused {
		s.deferredPausedUpgrade[depKey] = true
	}
	effectiveUpgrade := !upd.Paused && (hasUpgrade || s.deferredPausedUpgrade[depKey])
	if effectiveUpgrade {
		delete(s.deferredPausedUpgrade, depKey)
	}

	scaleDownBudget := 0
	if upd.Replicas < prevRep {
		scaleDownBudget = max(0, liveAdmitted-upd.Replicas)
	}
	if effectiveUpgrade {
		if liveAdmitted > 0 {
			s.expectedCleanRetirements[depKey] = liveAdmitted
			if s.retireEligibleWLs[depKey] == nil {
				s.retireEligibleWLs[depKey] = make(map[[2]string]bool)
			}
			for wk := range preAdmittedWLs {
				s.retireEligibleWLs[depKey][wk] = true
			}
			s.upgradeActiveDeps[depKey] = true
		}
	} else if scaleDownBudget > 0 {
		prevBudget := s.expectedCleanRetirements[depKey]
		if s.upgradeActiveDeps[depKey] {
			s.expectedCleanRetirements[depKey] = min(liveAdmitted, max(prevBudget, scaleDownBudget))
		} else {
			s.expectedCleanRetirements[depKey] = scaleDownBudget
		}
		if s.retireEligibleWLs[depKey] == nil {
			s.retireEligibleWLs[depKey] = make(map[[2]string]bool)
		}
		for wk := range preAdmittedWLs {
			s.retireEligibleWLs[depKey][wk] = true
		}
	} else if upd.Replicas < prevRep && s.expectedCleanRetirements[depKey] == 0 {
		delete(s.expectedCleanRetirements, depKey)
	}

	if upd.Replicas > prevRep {
		s.totalPodsSubmitted += upd.Replicas - prevRep
	}
	s.activeDeploymentReplicas[depKey] = upd.Replicas
	s.deploymentPausedState[depKey] = upd.Paused
	if upd.Replicas > 0 {
		s.submittedNonCancelled[depKey] = [3]string{upd.Namespace, upd.LocalQueueName, upd.AppliedName}
	} else {
		delete(s.submittedNonCancelled, depKey)
	}

	if err := s.client.SSAApply(ctx, upd.Manifest, ""); err != nil {
		return err
	}
	if s.out != nil {
		typesDesc := "SpecUpdate"
		if len(upd.UpdateTypes) > 0 {
			typesDesc = strings.Join(upd.UpdateTypes, ",")
		}
		tplDesc := ""
		if upd.TemplateHash != "" {
			tplDesc = ", tpl=" + upd.TemplateHash
		}
		fmt.Fprintf(
			s.out,
			"  ~ [t=%.2fs wall / +%.2fs (t0+%.2fs)] Updated %s '%s/%s' (types=[%s], replicas=%d->%d, paused=%v%s)\n",
			wallElapsed, upd.RawOffsetSec, upd.RawOffsetFromT0Sec, upd.ObjectKind, upd.Namespace, upd.Name,
			typesDesc, prevRep, upd.Replicas, upd.Paused, tplDesc,
		)
	}
	return nil
}

func (s *singleClusterReplayState) submitDueCreateBatch(
	ctx context.Context,
	dueBatch []ScheduledWorkflow,
	nowElEv float64,
	maxRunSeconds *float64,
) error {
	clusters := clusterByTargetWallOffset(dueBatch)
	leading := clusters[0]
	laterClusters := clusters[1:]
	leadTiers := splitCreationTiers(leading)
	leadIsColliding := len(leadTiers) > 1
	leadIsDraining := false
	for _, itC := range leading {
		if s.fifoDeferredSeqs[itC.Seq] {
			leadIsDraining = true
			break
		}
	}

	var submitted []ScheduledWorkflow
	if leadIsColliding || leadIsDraining {
		if canSpaceFIFOTiers(len(leadTiers), len(leading), maxRunSeconds, nowElEv) {
			firstGrp := leadTiers[0]
			if _, err := applyWorkflowsInChunks(ctx, s.client, firstGrp, min(24, max(1, len(firstGrp))), 0, nil); err != nil {
				return err
			}
			for _, it := range firstGrp {
				delete(s.fifoDeferredSeqs, it.Seq)
			}
			for _, grp := range leadTiers[1:] {
				for _, it := range grp {
					s.evHeap.PushItem(it)
					s.fifoDeferredSeqs[it.Seq] = true
				}
			}
			for _, cl := range laterClusters {
				for _, it := range cl {
					s.evHeap.PushItem(it)
				}
			}
			afterNow := time.Now()
			afterWall := float64(afterNow.UnixNano()) / 1e9
			tierUnix := int64(math.Floor(afterWall))
			s.lastFIFOTierUnixSec = &tierUnix
			nextSecWait := math.Max(0.02, float64(tierUnix)+1.02-afterWall)
			s.fifoGateWallSec = afterNow.Sub(s.t0Start).Seconds() + nextSecWait
			submitted = firstGrp
		} else {
			var orderedLead []ScheduledWorkflow
			for _, grp := range leadTiers {
				orderedLead = append(orderedLead, grp...)
			}
			leadWorkers := 24
			if leadIsColliding && len(orderedLead) <= 24 {
				leadWorkers = 1
			}
			if _, err := applyWorkflowsInChunks(ctx, s.client, orderedLead, leadWorkers, 0, nil); err != nil {
				return err
			}
			for _, it := range orderedLead {
				delete(s.fifoDeferredSeqs, it.Seq)
			}
			for _, cl := range laterClusters {
				for _, it := range cl {
					s.evHeap.PushItem(it)
				}
			}
			submitted = orderedLead
		}
	} else {
		var prefix []ScheduledWorkflow
		suffixStart := len(clusters)
		for idx, cl := range clusters {
			clTiers := splitCreationTiers(cl)
			hasDef := false
			for _, itC := range cl {
				if s.fifoDeferredSeqs[itC.Seq] {
					hasDef = true
					break
				}
			}
			if len(clTiers) > 1 || hasDef {
				suffixStart = idx
				break
			}
			prefix = append(prefix, cl...)
		}
		for _, cl := range clusters[suffixStart:] {
			for _, itS := range cl {
				s.evHeap.PushItem(itS)
			}
		}
		prefixTiers := splitCreationTiers(prefix)
		prefixWorkers := 24
		if len(prefix) == 1 || (len(prefixTiers) > 1 && len(prefix) <= 24) {
			prefixWorkers = 1
		}
		if _, err := applyWorkflowsInChunks(ctx, s.client, prefix, prefixWorkers, 0, nil); err != nil {
			return err
		}
		for _, it := range prefix {
			delete(s.fifoDeferredSeqs, it.Seq)
		}
		submitted = prefix
	}

	nowOff := time.Since(s.t0Start).Seconds()
	for _, item := range submitted {
		itApplied, itKind := appliedNameAndKind(item.Manifest, item.Name, item.ObjectKind)
		itLKey := logicalWLKey(item)
		s.submittedLogicalWLs[itLKey] = true
		if item.ObjectKind == "Deployment" {
			s.clearCancelledOwnerSpecsFor(item.Namespace, itKind, itApplied)
			itRep := 1
			itPaused := false
			if item.Manifest != nil && item.Manifest.Object != nil {
				if rawRep, found, _ := unstructured.NestedFieldNoCopy(item.Manifest.Object, "spec", "replicas"); found {
					if v, ok := schema.AsIntExact(rawRep); ok {
						itRep = v
					}
				}
				itPaused, _, _ = unstructured.NestedBool(item.Manifest.Object, "spec", "paused")
			}
			depK := [2]string{item.Namespace, itApplied}
			addStringSet(s.knownDeployNamesByNS, item.Namespace, itApplied)
			s.activeDeploymentReplicas[depK] = itRep
			s.deploymentPausedState[depK] = itPaused
			delete(s.deferredPausedUpgrade, depK)
			delete(s.expectedCleanRetirements, depK)
			delete(s.retireEligibleWLs, depK)
			delete(s.upgradeActiveDeps, depK)
			if itRep > 0 {
				s.submittedNonCancelled[depK] = [3]string{item.Namespace, item.LocalQueueName, itApplied}
			}
		} else {
			itPGName := itemPodGroupName(item)
			s.submittedNonCancelled[[2]string{item.Namespace, itApplied}] = [3]string{item.Namespace, item.LocalQueueName, itApplied}
			if itPGName != "" {
				if !s.submittedFiniteLogicalWLs[itLKey] {
					s.submittedFiniteLogicalWLs[itLKey] = true
					s.finiteBatchSubmitted++
					s.clearCancelledOwnerSpecsFor(item.Namespace, "PodGroup", itPGName)
					pgPre := s.snapshotMatchingWLKeys(item.Namespace, "PodGroup", itPGName)
					s.preExistingWLByInc[itLKey] = pgPre
					s.submittedBatchRecords[itLKey] = &submittedBatchRecord{
						APIVersion: "v1", Kind: "PodGroup", Namespace: item.Namespace, AppliedName: itPGName,
						SubmittedAt:       s.t0Start.Add(time.Duration(nowOff * float64(time.Second))),
						PreExistingWLKeys: pgPre, MemberPodNames: []string{itApplied},
					}
				} else if rec := s.submittedBatchRecords[itLKey]; rec != nil {
					if !slices.Contains(rec.MemberPodNames, itApplied) {
						rec.MemberPodNames = append(rec.MemberPodNames, itApplied)
					}
				}
			} else {
				s.submittedFiniteLogicalWLs[itLKey] = true
				s.finiteBatchSubmitted++
				s.clearCancelledOwnerSpecsFor(item.Namespace, itKind, itApplied)
				itIncKey := OwnerKey{Namespace: item.Namespace, Kind: item.ObjectKind, Name: item.Name, IncarnationIndex: item.IncarnationIndex}
				itPre := s.snapshotMatchingWLKeys(item.Namespace, itKind, itApplied)
				s.preExistingWLByInc[itIncKey] = itPre
				apiVersion := ""
				if item.Manifest != nil {
					apiVersion = item.Manifest.GetAPIVersion()
				}
				s.submittedBatchRecords[itIncKey] = &submittedBatchRecord{
					APIVersion: apiVersion, Kind: itKind,
					Namespace: item.Namespace, AppliedName: itApplied,
					SubmittedAt:       s.t0Start.Add(time.Duration(nowOff * float64(time.Second))),
					PreExistingWLKeys: itPre,
				}
			}
		}
		s.submittedCount++
		s.totalPodsSubmitted += item.PodCount
	}

	if s.out != nil && len(submitted) > 0 {
		if len(submitted) == 1 {
			it := submitted[0]
			srcTag := "fallback/imputed"
			if it.IndexedFromExecutionTime {
				srcTag = "exec-time.json"
			}
			lq := it.LocalQueueName
			if lq == "" {
				lq = "-"
			}
			fmt.Fprintf(
				s.out,
				"  + [t=%.2fs wall / +%.2fs from start (t0+%.2fs)] Created %s '%s/%s' (state=%s, reason=%s, queue=%s, pods=%d, pod_exec=%.2fs [raw=%.1fs, %s])\n",
				nowOff, it.RawOffsetSec, it.RawOffsetFromT0Sec, it.ObjectKind, it.Namespace, it.Name,
				it.WorkloadState, it.TriggerReason, lq, it.PodCount, it.CompressedDurationSec, it.ExecutionDurationSec, srcTag,
			)
		} else {
			firstIt, lastIt := submitted[0], submitted[len(submitted)-1]
			podSum := 0
			for _, x := range submitted {
				podSum += x.PodCount
			}
			fmt.Fprintf(
				s.out,
				"  + [t=%.2fs wall / +%.2fs..+%.2fs from start (t0+%.2fs..+%.2fs)] Created batch of %d workflows ('%s' .. '%s', pods=%d, pod_exec=%.2fs..%.2fs)\n",
				nowOff, firstIt.RawOffsetSec, lastIt.RawOffsetSec, firstIt.RawOffsetFromT0Sec, lastIt.RawOffsetFromT0Sec,
				len(submitted), firstIt.Name, lastIt.Name, podSum, firstIt.CompressedDurationSec, lastIt.CompressedDurationSec,
			)
		}
	}
	return nil
}
