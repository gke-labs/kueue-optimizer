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
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

func (s *singleClusterReplayState) executeWorkflowDeletion(ctx context.Context, delEv ScheduledWorkflowDeletion, wallElapsed float64) error {
	initNames := delEv.InitialWorkloadNames
	if len(initNames) == 0 && delEv.InitialWorkloadName != "" {
		initNames = []string{delEv.InitialWorkloadName}
	}
	if len(initNames) > 0 {
		for _, initWLN := range initNames {
			wlKey := [2]string{delEv.Namespace, initWLN}
			s.resubmittedInitialWLs[wlKey] = true
			if iwl, ok := s.initialWLByKey[wlKey]; ok {
				for _, pSpec := range iwl.Pods {
					pmName := asString(asMap(pSpec.Manifest["metadata"])["name"])
					if pmName == "" {
						pmName = pSpec.Name
					}
					if _, _, err := CheckedAPIRequest(
						ctx, s.client, "DELETE",
						fmt.Sprintf("/api/v1/namespaces/%s/pods/%s?gracePeriodSeconds=0", delEv.Namespace, pmName),
						nil, "", true, fmt.Sprintf("Delete t0 Pod '%s/%s'", delEv.Namespace, pmName),
					); err != nil {
						return err
					}
				}
			}
			_ = s.client.DeleteObj(ctx, "kueue.x-k8s.io/v1beta2", "Workload", delEv.Namespace, initWLN, true)
		}
		if s.out != nil {
			chunkSuffix := ""
			if len(initNames) > 1 {
				chunkSuffix = fmt.Sprintf(" (+%d chunk(s))", len(initNames)-1)
			}
			fmt.Fprintf(
				s.out,
				"  - [t=%.2fs wall / +%.2fs] Deleted t0 initial Workload '%s/%s'%s\n",
				wallElapsed, delEv.RawOffsetSec, delEv.Namespace, initNames[0], chunkSuffix,
			)
		}
		return nil
	}

	preSnap := chamber.QueryClusterStatus(ctx, s.mgr, chamber.QueryClusterStatusOptions{
		WorkloadNamespaces:    s.bundle.WorkloadNamespaces,
		IncludeKueueWorkloads: true,
	})
	s.recordSchedWLProgress(preSnap, false)
	for wk := range preSnap.FinishedWorkloadKeys {
		if s.initialWLKeys[wk] {
			s.everFinishedInitWLs[wk] = true
		}
	}

	incKey := OwnerKey{Namespace: delEv.Namespace, Kind: delEv.ObjectKind, Name: delEv.Name, IncarnationIndex: delEv.IncarnationIndex}
	logicalIncKey := incKey
	if lk, ok := s.pgLogicalByMemberInc[incKey]; ok {
		logicalIncKey = lk
	} else if lk, ok := s.pgLogicalByMemberInc[OwnerKey{Namespace: delEv.Namespace, Kind: delEv.ObjectKind, Name: delEv.AppliedName, IncarnationIndex: delEv.IncarnationIndex}]; ok {
		logicalIncKey = lk
	}
	isPGMemberDel := logicalIncKey != incKey

	var matchingUnsub []ScheduledWorkflow
	for _, w := range s.evHeap {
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
		nextHeap := make(workflowHeap, 0, len(s.evHeap)-len(matchingUnsub))
		for _, w := range s.evHeap {
			if !removedSeqs[w.Seq] {
				nextHeap = append(nextHeap, w)
			}
		}
		s.evHeap = nextHeap
		heap.Init(&s.evHeap)
		s.totalPlanned = max(0, s.totalPlanned-len(matchingUnsub))
		if !s.submittedLogicalWLs[logicalIncKey] {
			stillInHeap := false
			for _, w := range s.evHeap {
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
		return nil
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
	var reusableRawWLs []map[string]any
	if canReuseSnapRawWorkloads(preSnap) {
		reusableRawWLs = preSnap.RawWorkloads
	}
	var nsWLItems []map[string]any
	if reusableRawWLs != nil {
		for _, w := range reusableRawWLs {
			wNS := asString(asMap(w["metadata"])["namespace"])
			if wNS == "" {
				wNS = "default"
			}
			if wNS == delEv.Namespace {
				nsWLItems = append(nsWLItems, w)
			}
		}
	} else {
		nsWLItems, _ = s.client.ListItems(ctx, fmt.Sprintf("/apis/kueue.x-k8s.io/v1beta2/namespaces/%s/workloads", delEv.Namespace), k8sclient.DefaultRequestOptions())
	}

	for _, wlIt := range nsWLItems {
		wM := asMap(wlIt["metadata"])
		wlN := asString(wM["name"])
		wlKey := [2]string{delEv.Namespace, wlN}
		if wlN != "" && (preExisting[wlKey] || s.initialWLKeys[wlKey]) {
			continue
		}
		ownerHit := false
		for _, rawO := range asSlice(wM["ownerReferences"]) {
			if asString(asMap(rawO)["name"]) == delEv.AppliedName {
				ownerHit = true
				break
			}
		}
		if ownerHit || (wlN != "" && (wlN == delOwnerName || WorkloadNameMatchesOwner(wlN, delOwnerKind, delOwnerName))) {
			if wlN != "" && !s.initialWLKeys[wlKey] {
				matchedWLKeys[wlKey] = true
			}
			if hasConditionTrue(wlIt, "Finished") {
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
		s.syncServingWorkloads(ctx, &depDelKey, reusableRawWLs, []string{delEv.Namespace})
		delete(s.activeDeploymentReplicas, depDelKey)
		delete(s.deploymentPausedState, depDelKey)
		delete(s.deferredPausedUpgrade, depDelKey)
		delete(s.expectedCleanRetirements, depDelKey)
		delete(s.retireEligibleWLs, depDelKey)
		delete(s.upgradeActiveDeps, depDelKey)
	}

	hasFutureSameName := false
	for _, w := range s.evHeap {
		wApp := asString(asMap(w.Manifest["metadata"])["name"])
		if wApp == "" {
			wApp = w.Name
		}
		if w.Namespace == delEv.Namespace && wApp == delEv.AppliedName {
			hasFutureSameName = true
			break
		}
	}
	if err := DeleteWorkflowAndChildren(ctx, s.client, delEv, delEv.DeleteReason == "before_recreate" || hasFutureSameName); err != nil {
		return err
	}
	delete(s.submittedNonCancelled, [2]string{delEv.Namespace, delEv.AppliedName})
	delete(s.submittedBatchRecords, logicalIncKey)

	if !alreadyFinished && !s.initialDepIncKeys[incKey] {
		if !s.cancelledLogicalWLs[logicalIncKey] {
			s.cancelledLogicalWLs[logicalIncKey] = true
			s.cancelledWorkflowCount++
			if delEv.ObjectKind != "Deployment" && delEv.ManifestKind != "Deployment" {
				s.finiteBatchCancelled++
			}
			s.cancelledOwnerSpecs = append(s.cancelledOwnerSpecs, cancelledOwnerSpec{
				Namespace: delEv.Namespace, Kind: delOwnerKind, Name: delOwnerName, PreExistingWLKeys: preExisting,
			})
		}
		for wk := range matchedWLKeys {
			s.cancelledSchedWLKeys[wk] = true
		}
		for wkSeen := range s.everSeenSchedWLKeys {
			if !s.everFinishedSchedWLs[wkSeen] && !preExisting[wkSeen] && wkSeen[0] == delEv.Namespace && WorkloadNameMatchesOwner(wkSeen[1], delOwnerKind, delOwnerName) {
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

	if err := s.client.SSAApplyDoc(ctx, upd.Manifest, ""); err != nil {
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

	hasWallCap := maxRunSeconds != nil && *maxRunSeconds > 0
	var submitted []ScheduledWorkflow
	if leadIsColliding || leadIsDraining {
		var remRun *float64
		if hasWallCap {
			rem := math.Max(0, *maxRunSeconds-math.Max(0, nowElEv))
			remRun = &rem
		}
		canSpace := len(leadTiers) <= 12 && len(leading) <= 24 && (remRun == nil || *remRun >= float64(len(leadTiers))*2.5)
		if canSpace {
			firstGrp := leadTiers[0]
			docs := make([]map[string]any, len(firstGrp))
			for i, it := range firstGrp {
				docs[i] = it.Manifest
			}
			if err := s.client.ApplyManifestsParallel(ctx, docs, min(24, max(1, len(firstGrp))), ""); err != nil {
				return err
			}
			for _, it := range firstGrp {
				delete(s.fifoDeferredSeqs, it.Seq)
			}
			for _, grp := range leadTiers[1:] {
				for _, it := range grp {
					heap.Push(&s.evHeap, it)
					s.fifoDeferredSeqs[it.Seq] = true
				}
			}
			for _, cl := range laterClusters {
				for _, it := range cl {
					heap.Push(&s.evHeap, it)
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
			docs := make([]map[string]any, len(orderedLead))
			for i, it := range orderedLead {
				docs[i] = it.Manifest
			}
			if err := s.client.ApplyManifestsParallel(ctx, docs, leadWorkers, ""); err != nil {
				return err
			}
			for _, it := range orderedLead {
				delete(s.fifoDeferredSeqs, it.Seq)
			}
			for _, cl := range laterClusters {
				for _, it := range cl {
					heap.Push(&s.evHeap, it)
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
				heap.Push(&s.evHeap, itS)
			}
		}
		prefixTiers := splitCreationTiers(prefix)
		prefixWorkers := 24
		if len(prefix) == 1 || (len(prefixTiers) > 1 && len(prefix) <= 24) {
			prefixWorkers = 1
		}
		docs := make([]map[string]any, len(prefix))
		for i, it := range prefix {
			docs[i] = it.Manifest
		}
		if err := s.client.ApplyManifestsParallel(ctx, docs, prefixWorkers, ""); err != nil {
			return err
		}
		for _, it := range prefix {
			delete(s.fifoDeferredSeqs, it.Seq)
		}
		submitted = prefix
	}

	nowOff := time.Since(s.t0Start).Seconds()
	for _, item := range submitted {
		itApplied := asString(asMap(item.Manifest["metadata"])["name"])
		if itApplied == "" {
			itApplied = item.Name
		}
		itLKey := logicalWLKey(item)
		s.submittedLogicalWLs[itLKey] = true
		if item.ObjectKind == "Deployment" {
			itKind := asString(item.Manifest["kind"])
			if itKind == "" {
				itKind = item.ObjectKind
			}
			s.clearCancelledOwnerSpecsFor(item.Namespace, itKind, itApplied)
			itSpec := asMap(item.Manifest["spec"])
			itRep := 1
			if v, ok := asIntExact(itSpec["replicas"]); ok {
				itRep = v
			}
			depK := [2]string{item.Namespace, itApplied}
			addStringSet(s.knownDeployNamesByNS, item.Namespace, itApplied)
			s.activeDeploymentReplicas[depK] = itRep
			s.deploymentPausedState[depK] = asBool(itSpec["paused"])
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
					found := false
					for _, mp := range rec.MemberPodNames {
						if mp == itApplied {
							found = true
							break
						}
					}
					if !found {
						rec.MemberPodNames = append(rec.MemberPodNames, itApplied)
					}
				}
			} else {
				s.submittedFiniteLogicalWLs[itLKey] = true
				s.finiteBatchSubmitted++
				itKind := asString(item.Manifest["kind"])
				if itKind == "" {
					itKind = item.ObjectKind
				}
				s.clearCancelledOwnerSpecsFor(item.Namespace, itKind, itApplied)
				itIncKey := OwnerKey{Namespace: item.Namespace, Kind: item.ObjectKind, Name: item.Name, IncarnationIndex: item.IncarnationIndex}
				itPre := s.snapshotMatchingWLKeys(item.Namespace, itKind, itApplied)
				s.preExistingWLByInc[itIncKey] = itPre
				s.submittedBatchRecords[itIncKey] = &submittedBatchRecord{
					APIVersion: asString(item.Manifest["apiVersion"]), Kind: itKind,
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
