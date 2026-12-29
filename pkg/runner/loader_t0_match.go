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
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type candidateIdentityKeys struct {
	workloadKeys      map[schema.NamespaceNameKey]bool
	ownerKeys         map[schema.NamespaceNameKey]bool
	ownerAnyWLKeys    map[schema.NamespaceNameKey]bool
	multiWLOwnerEndEp map[schema.NamespaceNameKey]float64
}

func (k *candidateIdentityKeys) recordMultiWLOwnerEnd(ns string, ownerNames []string, endEp float64) {
	if k == nil {
		return
	}
	for _, n := range ownerNames {
		if n == "" {
			continue
		}
		key := schema.NamespaceNameKey{Namespace: ns, Name: n}
		if k.multiWLOwnerEndEp == nil {
			k.multiWLOwnerEndEp = map[schema.NamespaceNameKey]float64{}
		}
		if prev, exists := k.multiWLOwnerEndEp[key]; !exists || endEp > prev {
			k.multiWLOwnerEndEp[key] = endEp
		}
	}
}

func (k *candidateIdentityKeys) record(ns string, wlNames, ownerNames []string) {
	if k == nil {
		return
	}
	hasWL := false
	for _, n := range wlNames {
		if n == "" {
			continue
		}
		hasWL = true
		if k.workloadKeys == nil {
			k.workloadKeys = map[schema.NamespaceNameKey]bool{}
		}
		k.workloadKeys[schema.NamespaceNameKey{Namespace: ns, Name: n}] = true
	}
	for _, n := range ownerNames {
		if n == "" {
			continue
		}
		key := schema.NamespaceNameKey{Namespace: ns, Name: n}
		if k.ownerKeys == nil {
			k.ownerKeys = map[schema.NamespaceNameKey]bool{}
		}
		k.ownerKeys[key] = true
		if !hasWL {
			if k.ownerAnyWLKeys == nil {
				k.ownerAnyWLKeys = map[schema.NamespaceNameKey]bool{}
			}
			k.ownerAnyWLKeys[key] = true
		}
	}
}

func recordCandidateIdentityKeys(dst *candidateIdentityKeys, c *admittedInitialCandidate) {
	if dst == nil || c == nil {
		return
	}
	var execWL, execOwner string
	if c.ExecInfo != nil {
		execWL = c.ExecInfo.WorkloadName
		execOwner = c.ExecInfo.OwnerName
	}
	dst.record(c.Namespace, []string{execWL, c.ScrapedWorkloadName, c.PrebuiltWorkloadName}, []string{c.Name, execOwner})
}

func recordExcludedCandidateIdentityKeys(dst *candidateIdentityKeys, c *admittedInitialCandidate, endEp *float64) {
	recordCandidateIdentityKeys(dst, c)
	if dst == nil || c == nil || endEp == nil || c.Kind != "LeaderWorkerSet" {
		return
	}
	var execOwner string
	if c.ExecInfo != nil {
		execOwner = c.ExecInfo.OwnerName
	}
	dst.recordMultiWLOwnerEnd(c.Namespace, []string{c.Name, execOwner, c.SplitLWSOwnerName}, *endEp)
}

func isExecInfoInactiveAtStart(wInfo *schema.WorkloadExecutionInfo, effectiveStartEpoch float64) bool {
	if wInfo == nil {
		return false
	}
	if wInfo.FullEndEpoch != nil && *wInfo.FullEndEpoch <= effectiveStartEpoch+1e-6 {
		return true
	}
	if wInfo.TerminalEndEpoch != nil &&
		*wInfo.TerminalEndEpoch <= effectiveStartEpoch+1e-6 &&
		!(len(wInfo.AdmittedEpochs) > 0 && slices.Max(wInfo.AdmittedEpochs) > *wInfo.TerminalEndEpoch+1e-6) {
		return true
	}
	return !wasReadmittedAfterPreStartInterruptions(wInfo, effectiveStartEpoch, nil)
}

func isExecInfoNewerThan(wInfo *schema.WorkloadExecutionInfo, endEp float64) bool {
	if wInfo == nil {
		return false
	}
	if wInfo.CreationEpoch != nil {
		return *wInfo.CreationEpoch > endEp+1e-6
	}
	return len(wInfo.AdmittedEpochs) > 0 && slices.Min(wInfo.AdmittedEpochs) > endEp+1e-6
}

func partitionAdmittedCandidates(
	admittedCandidates []*admittedInitialCandidate,
	scheduledNotAdmittedOwners map[schema.NamespaceNameKey]bool,
	execIndex *schema.ExecutionTimeIndex,
	nextPostT0Seq int,
	opts initialBuildOptions,
	suppressedWorkerMKKeys map[schema.NamespaceNameKey]bool,
	suppressedWorkerMKNamesOut map[string]map[string]bool,
	suppressedWorkerMKKeysOut map[schema.NamespaceNameKey]bool,
	preemptEpochOverridesOut map[int]float64,
	excludedKeysOut *candidateIdentityKeys,
) ([]*admittedInitialCandidate, []ScheduledWorkflow, map[int]bool, error) {
	var activeCandidates []*admittedInitialCandidate
	var postT0Items []ScheduledWorkflow
	knownWLKeys := map[schema.NamespaceNameKey]bool{}
	knownOwnerKeys := map[schema.NamespaceNameKey]bool{}
	suppressedMKKeys := map[schema.NamespaceNameKey]bool{}
	maps.Copy(suppressedMKKeys, suppressedWorkerMKKeys)
	supersededPreemptSeqs := map[int]bool{}

	recordKnown := func(c *admittedInitialCandidate) {
		knownOwnerKeys[schema.NamespaceNameKey{Namespace: c.Namespace, Name: c.Name}] = true
		if c.ExecInfo != nil {
			if c.ExecInfo.WorkloadName != "" {
				knownWLKeys[schema.NamespaceNameKey{Namespace: c.Namespace, Name: c.ExecInfo.WorkloadName}] = true
			}
			if c.ExecInfo.OwnerName != "" {
				knownOwnerKeys[schema.NamespaceNameKey{Namespace: c.Namespace, Name: c.ExecInfo.OwnerName}] = true
			}
		}
		if c.ScrapedWorkloadName != "" {
			knownWLKeys[schema.NamespaceNameKey{Namespace: c.Namespace, Name: c.ScrapedWorkloadName}] = true
		}
		if c.PrebuiltWorkloadName != "" {
			knownWLKeys[schema.NamespaceNameKey{Namespace: c.Namespace, Name: c.PrebuiltWorkloadName}] = true
		}
	}

	jumpedPastT0 := opts.EffectiveStartEpoch > (opts.windowAnchorEpoch() + 1e-6)
	localAnchor := max(opts.EffectiveStartEpoch, opts.windowAnchorEpoch())

	for _, cand := range admittedCandidates {
		var admittedByT0 bool
		if jumpedPastT0 {
			createdAfterEffStart := cand.CreationEpoch != nil && *cand.CreationEpoch >= (opts.EffectiveStartEpoch-1e-6)
			admittedBeforeEffStart := cand.IncarnationIndex == 0 &&
				cand.ExecInfo != nil &&
				len(cand.ExecInfo.AdmittedEpochs) > 0 &&
				slices.Min(cand.ExecInfo.AdmittedEpochs) < (opts.EffectiveStartEpoch-1e-6)
			admittedByT0 = !createdAfterEffStart && (cand.FirstSeenEpoch < (opts.EffectiveStartEpoch-1e-6) ||
				admittedBeforeEffStart ||
				(cand.CreationEpoch != nil && *cand.CreationEpoch < (opts.EffectiveStartEpoch-1e-6) &&
					cand.FirstSeenEpoch <= (localAnchor+opts.InitialWindowSec+1e-6)))
		} else {
			createdAfterEffStart := cand.CreationEpoch != nil && *cand.CreationEpoch > (localAnchor+1e-6)
			admittedByT0 = !createdAfterEffStart && (cand.FirstSeenEpoch <= (localAnchor+opts.InitialWindowSec+1e-6) ||
				(cand.IncarnationIndex == 0 &&
					cand.ExecInfo != nil &&
					len(cand.ExecInfo.AdmittedEpochs) > 0 &&
					slices.Min(cand.ExecInfo.AdmittedEpochs) <= (localAnchor+opts.InitialWindowSec+1e-6)))
		}

		if !admittedByT0 {
			isWorkerMKCopy := isWorkerMultiKueueCopy(cand.MultiKueueOrigin, cand.PrebuiltWorkloadName, cand.MultiKueueOriginUID, cand.ExecInfo, opts.IsMultiKueueWorker)
			if isWorkerMKCopy {
				mkNames := map[string]bool{cand.Name: true}
				if cand.ExecInfo != nil && cand.ExecInfo.OwnerName != "" {
					mkNames[cand.ExecInfo.OwnerName] = true
				}
				if suppressedWorkerMKNamesOut != nil {
					if suppressedWorkerMKNamesOut[cand.Namespace] == nil {
						suppressedWorkerMKNamesOut[cand.Namespace] = map[string]bool{}
					}
					maps.Copy(suppressedWorkerMKNamesOut[cand.Namespace], mkNames)
				}
				mkIDs := map[string]bool{}
				maps.Copy(mkIDs, mkNames)
				for _, n := range []string{cand.ScrapedWorkloadName, cand.PrebuiltWorkloadName} {
					if n != "" {
						mkIDs[n] = true
					}
				}
				if cand.ExecInfo != nil && cand.ExecInfo.WorkloadName != "" {
					mkIDs[cand.ExecInfo.WorkloadName] = true
				}
				for n := range mkIDs {
					if n != "" {
						k := schema.NamespaceNameKey{Namespace: cand.Namespace, Name: n}
						suppressedMKKeys[k] = true
						if suppressedWorkerMKKeysOut != nil {
							suppressedWorkerMKKeysOut[k] = true
						}
					}
				}
			}

			if !isWorkerMKCopy &&
				cand.FromWorkflowsJSON &&
				t0HasObject(cand.RawObj) &&
				cand.Kind != "PodGroup" &&
				(schema.HasKueueQueueOrDomain(cand.RawObj.Object, cand.LocalQueueName, false) ||
					cand.ExecInfo != nil ||
					(opts.ManageJobsWithoutQueueName && !schema.SystemNamespaces[cand.OrigNamespace])) {
				for _, pSeq := range cand.preemptSeqs() {
					supersededPreemptSeqs[pSeq] = true
				}
				arrEp := cand.FirstSeenEpoch
				if cand.CreationEpoch != nil && *cand.CreationEpoch >= opts.T0Epoch {
					arrEp = *cand.CreationEpoch
				}
				// creationTimestamp has a resolution of one second, so a workflow recreated right after its
				// previous incarnation was deleted would otherwise be created before that deletion.
				if cand.PriorDeletedEpoch != nil && arrEp < *cand.PriorDeletedEpoch {
					arrEp = max(cand.FirstSeenEpoch, *cand.PriorDeletedEpoch)
				}
				rawDurLate, foundLate, hasExplicitAnn, err := resolveWorkflowExecDuration(
					cand.RawObj, execIndex, cand.OrigNamespace, cand.Kind, cand.Name,
					opts.DefaultExecSec, opts.InterruptedDurationMultiplier, opts.InterruptedDurationOverride,
					cand.CreationEpoch, cand.IncarnationIndex, "", "",
				)
				if err != nil {
					return nil, nil, nil, err
				}
				rawOffLate := max(0.0, arrEp-opts.T0Epoch)
				arrISO := schema.FormatEpochISO(&arrEp, true)
				lqLate := cand.LocalQueueName
				if lqLate == "" && cand.ExecInfo != nil {
					lqLate = cand.ExecInfo.LocalQueueName
				}
				creEp := arrEp
				if cand.CreationEpoch != nil {
					creEp = *cand.CreationEpoch
				}
				baseSeq := nextPostT0Seq
				nextPostT0Seq++
				lateSW := buildScheduledWorkflowItem(buildScheduledWorkflowParams{
					RawObj:                       cand.RawObj,
					Kind:                         cand.Kind,
					Name:                         cand.Name,
					Namespace:                    cand.Namespace,
					LocalQueueName:               lqLate,
					WorkloadState:                "NotAdmitted",
					TriggerReason:                "post_t0_fast_admitted",
					EventTimestamp:               arrISO,
					RawOffsetSec:                 rawOffLate,
					RawOffsetFromT0Sec:           rawOffLate,
					Seq:                          baseSeq,
					RawDurationSec:               rawDurLate,
					IndexedFromExecutionTime:     foundLate,
					CreationEpoch:                creEp,
					IncarnationIndex:             cand.IncarnationIndex,
					HasExplicitPodExecAnnotation: hasExplicitAnn,
					Speedup:                      opts.Speedup,
					MinPodDurationSec:            opts.MinPodDurationSec,
					PauseImageOverride:           opts.PauseImageOverride,
					OverrideWorkloadNamespace:    opts.OverrideWorkloadNamespace,
					PreserveMultiKueue:           opts.PreserveMultiKueue,
					ScaleByWaves:                 foundLate || !hasExplicitAnn,
				})
				if cand.Kind == "LeaderWorkerSet" {
					expanded, err := expandLeaderWorkerSetScheduledItems(lateSW, cand.RawObj, &nextPostT0Seq)
					if err != nil {
						return nil, nil, nil, err
					}
					postT0Items = append(postT0Items, expanded...)
				} else {
					postT0Items = append(postT0Items, lateSW)
				}
			}
			recordKnown(cand)
			continue
		}

		if cand.DeletedEpoch != nil && *cand.DeletedEpoch <= opts.EffectiveStartEpoch+1e-6 {
			for _, pSeq := range cand.preemptSeqs() {
				supersededPreemptSeqs[pSeq] = true
			}
			recordExcludedCandidateIdentityKeys(excludedKeysOut, cand, cand.DeletedEpoch)
			recordKnown(cand)
			continue
		}
		if cand.ExecInfo != nil && cand.ExecInfo.FullEndEpoch != nil && *cand.ExecInfo.FullEndEpoch <= opts.EffectiveStartEpoch+1e-6 {
			for _, pSeq := range cand.preemptSeqs() {
				supersededPreemptSeqs[pSeq] = true
			}
			recordExcludedCandidateIdentityKeys(excludedKeysOut, cand, cand.ExecInfo.FullEndEpoch)
			recordKnown(cand)
			continue
		}
		if cand.ExecInfo != nil &&
			cand.ExecInfo.TerminalEndEpoch != nil &&
			*cand.ExecInfo.TerminalEndEpoch <= opts.EffectiveStartEpoch+1e-6 &&
			!(len(cand.ExecInfo.AdmittedEpochs) > 0 && slices.Max(cand.ExecInfo.AdmittedEpochs) > *cand.ExecInfo.TerminalEndEpoch+1e-6) {
			for _, pSeq := range cand.preemptSeqs() {
				supersededPreemptSeqs[pSeq] = true
			}
			recordExcludedCandidateIdentityKeys(excludedKeysOut, cand, cand.ExecInfo.TerminalEndEpoch)
			recordKnown(cand)
			continue
		}

		var preemptAbsEp *float64
		if cand.PreemptItem != nil {
			v := opts.T0Epoch + cand.PreemptItem.RawOffsetFromT0Sec
			preemptAbsEp = &v
		}
		extraIntEp := cand.NotAdmittedEpoch
		if !cand.PreemptItemFromExecIndex && preemptAbsEp != nil {
			extraIntEp = preemptAbsEp
		}
		activeIntEp := resolveActivePreStartInterruptionEpoch(cand.ExecInfo, opts.EffectiveStartEpoch, extraIntEp)
		if (cand.Kind != "Deployment" || (preemptAbsEp != nil && *preemptAbsEp <= opts.EffectiveStartEpoch+1e-6)) && activeIntEp != nil {
			if preemptEpochOverridesOut != nil && cand.PreemptItemFromExecIndex {
				for _, pSeq := range cand.preemptSeqs() {
					preemptEpochOverridesOut[pSeq] = *activeIntEp
				}
			}
			recordCandidateIdentityKeys(excludedKeysOut, cand)
			recordKnown(cand)
			continue
		}

		activeCandidates = append(activeCandidates, cand)
		recordKnown(cand)
	}

	activeOwnerKeys := make(map[schema.NamespaceNameKey]bool, len(activeCandidates))
	for _, ac := range activeCandidates {
		activeOwnerKeys[schema.NamespaceNameKey{Namespace: ac.Namespace, Name: ac.Name}] = true
		if ac.ExecInfo != nil && ac.ExecInfo.OwnerName != "" {
			activeOwnerKeys[schema.NamespaceNameKey{Namespace: ac.Namespace, Name: ac.ExecInfo.OwnerName}] = true
		}
	}

	// Loop 2: discover t0-admitted Workloads in execution-time.json whose parent wasn't in workflows.json.
	if execIndex != nil {
		for _, wk := range sortedNSNameKeys(execIndex.ByWorkloadName) {
			wInfo := execIndex.ByWorkloadName[wk]
			origNS, wlName := wk.Namespace, wk.Name
			effNS := origNS
			if opts.OverrideWorkloadNamespace != "" {
				effNS = opts.OverrideWorkloadNamespace
			}
			effWLKey := schema.NamespaceNameKey{Namespace: effNS, Name: wlName}
			effPrebuiltKey := schema.NamespaceNameKey{Namespace: effNS, Name: wInfo.PrebuiltWorkloadName}
			effOwnerKey := schema.NamespaceNameKey{Namespace: effNS, Name: wInfo.OwnerName}

			if knownWLKeys[effWLKey] ||
				scheduledNotAdmittedOwners[effWLKey] ||
				suppressedMKKeys[effWLKey] ||
				(wInfo.PrebuiltWorkloadName != "" && suppressedMKKeys[effPrebuiltKey]) ||
				(wInfo.OwnerName != "" && (scheduledNotAdmittedOwners[effOwnerKey] || suppressedMKKeys[effOwnerKey])) {
				continue
			}
			if wInfo.OwnerName != "" && knownOwnerKeys[effOwnerKey] {
				if isExecInfoInactiveAtStart(wInfo, opts.EffectiveStartEpoch) {
					excludedKeysOut.record(effNS, []string{wlName, wInfo.PrebuiltWorkloadName}, []string{wInfo.OwnerName})
				} else if excludedKeysOut != nil && !activeOwnerKeys[effOwnerKey] &&
					(wInfo.OwnerKind == "" || wInfo.OwnerKind == "LeaderWorkerSet") {
					if endEp, ok := excludedKeysOut.multiWLOwnerEndEp[effOwnerKey]; ok && !isExecInfoNewerThan(wInfo, endEp) {
						excludedKeysOut.record(effNS, []string{wlName, wInfo.PrebuiltWorkloadName}, []string{wInfo.OwnerName})
					}
				}
				continue
			}
			if isWorkerMultiKueueCopy("", "", "", wInfo, opts.IsMultiKueueWorker) &&
				wInfo.CreationEpoch != nil && *wInfo.CreationEpoch > localAnchor+1e-6 {
				continue
			}
			if jumpedPastT0 {
				if wInfo.CreationEpoch != nil && *wInfo.CreationEpoch >= (opts.EffectiveStartEpoch-1e-6) {
					continue
				}
				if len(wInfo.AdmittedEpochs) == 0 || slices.Min(wInfo.AdmittedEpochs) >= (opts.EffectiveStartEpoch-1e-6) {
					continue
				}
			} else {
				if wInfo.CreationEpoch != nil && *wInfo.CreationEpoch > (localAnchor+1e-6) {
					continue
				}
				if len(wInfo.AdmittedEpochs) == 0 || slices.Min(wInfo.AdmittedEpochs) > localAnchor+opts.InitialWindowSec {
					continue
				}
			}
			if isExecInfoInactiveAtStart(wInfo, opts.EffectiveStartEpoch) {
				excludedKeysOut.record(effNS, []string{wlName, wInfo.PrebuiltWorkloadName}, []string{wInfo.OwnerName})
				continue
			}
			ownerKind := wInfo.OwnerKind
			if ownerKind == "" {
				ownerKind = "PodGroup"
			}
			ownerName := wInfo.OwnerName
			if ownerName == "" {
				ownerName = wlName
			}
			activeCandidates = append(activeCandidates, &admittedInitialCandidate{
				Namespace:         effNS,
				OrigNamespace:     origNS,
				Kind:              ownerKind,
				Name:              ownerName,
				LocalQueueName:    wInfo.LocalQueueName,
				ExecInfo:          wInfo,
				FromWorkflowsJSON: false,
			})
			knownWLKeys[effWLKey] = true
		}
	}

	return activeCandidates, postT0Items, supersededPreemptSeqs, nil
}

func matchInitialPodsToCandidates(
	activeCandidates []*admittedInitialCandidate,
	qualifyingInitialPods []schema.ScrapedPodEntry,
	pi *parsedInfra,
	execIndex *schema.ExecutionTimeIndex,
	scheduledNotAdmittedOwners map[schema.NamespaceNameKey]bool,
	opts initialBuildOptions,
) ([]*admittedInitialCandidate, map[int][]schema.ScrapedPodEntry, map[int]bool) {
	candidates := append([]*admittedInitialCandidate(nil), activeCandidates...)
	hasEnrichedLinkage := false
	for _, pe := range qualifyingInitialPods {
		if pe.Payload != nil && (pe.Payload.WorkloadName != "" || pe.Payload.OwnerName != "") {
			hasEnrichedLinkage = true
			break
		}
	}

	candByWL := map[schema.NamespaceNameKey]int{}
	candByOwnerKind := map[schema.OwnerKindNameKey]int{}
	candByOwner := map[schema.NamespaceNameKey]int{}
	for cIdx, cand := range candidates {
		if cand.ExecInfo != nil && cand.ExecInfo.WorkloadName != "" {
			candByWL[schema.NamespaceNameKey{Namespace: cand.Namespace, Name: cand.ExecInfo.WorkloadName}] = cIdx
		}
		if cand.Kind != "" && cand.Name != "" {
			candByOwnerKind[schema.OwnerKindNameKey{Namespace: cand.Namespace, Kind: cand.Kind, Name: cand.Name}] = cIdx
		}
		if cand.Name != "" {
			k := schema.NamespaceNameKey{Namespace: cand.Namespace, Name: cand.Name}
			if _, exists := candByOwner[k]; !exists {
				candByOwner[k] = cIdx
			}
		}
	}

	matchedPodsByCand := make(map[int][]schema.ScrapedPodEntry, len(candidates))
	claimedPodIndices := map[int]bool{}
	rejectedTier1WLs := map[schema.NamespaceNameKey]bool{}

	// Tier 1: exact enriched linkage (workloadName / ownerKind+ownerName / ownerName).
	for pIdx, pe := range qualifyingInitialPods {
		if pe.Payload == nil || isAggregatedUnmanagedPodPayload(pe.Payload) {
			continue
		}
		pWL := pe.Payload.WorkloadName
		pOKind := pe.Payload.OwnerKind
		pOName := pe.Payload.OwnerName
		if pWL == "" && pOName == "" {
			continue
		}
		targetIdx := -1
		wlKey := schema.NamespaceNameKey{Namespace: pe.Namespace, Name: pWL}
		if pWL != "" {
			if idx, ok := candByWL[wlKey]; ok {
				targetIdx = idx
			}
		}
		if targetIdx < 0 && pOKind != "" && pOName != "" {
			if idx, ok := candByOwnerKind[schema.OwnerKindNameKey{Namespace: pe.Namespace, Kind: pOKind, Name: pOName}]; ok {
				targetIdx = idx
			}
		}
		if targetIdx < 0 && pOName != "" {
			if idx, ok := candByOwner[schema.NamespaceNameKey{Namespace: pe.Namespace, Name: pOName}]; ok {
				targetIdx = idx
			}
		}
		if targetIdx < 0 && pWL != "" && rejectedTier1WLs[wlKey] {
			claimedPodIndices[pIdx] = true
			continue
		}
		if targetIdx < 0 && pWL != "" &&
			!scheduledNotAdmittedOwners[wlKey] &&
			(pOName == "" || !scheduledNotAdmittedOwners[schema.NamespaceNameKey{Namespace: pe.Namespace, Name: pOName}]) {
			origPNS := t0PodOrigNamespace(pe.Payload)
			if origPNS == "" {
				origPNS = "default"
			}
			var wInfo *schema.WorkloadExecutionInfo
			if execIndex != nil {
				wInfo = execIndex.ByWorkloadName[schema.NamespaceNameKey{Namespace: origPNS, Name: pWL}]
				if wInfo == nil && origPNS != pe.Namespace {
					wInfo = execIndex.ByWorkloadName[wlKey]
				}
			}
			rejectTier1 := isExecInfoInactiveAtStart(wInfo, opts.EffectiveStartEpoch)
			if !rejectTier1 && len(opts.excludedMultiWLOwnerEndEp) > 0 {
				ownerNameForCheck := pOName
				if ownerNameForCheck == "" && wInfo != nil {
					ownerNameForCheck = wInfo.OwnerName
				}
				ownerKindForCheck := pOKind
				if wInfo != nil && wInfo.OwnerKind != "" {
					ownerKindForCheck = wInfo.OwnerKind
				}
				if ownerNameForCheck != "" && (ownerKindForCheck == "" || ownerKindForCheck == "LeaderWorkerSet") {
					if endEp, ok := opts.excludedMultiWLOwnerEndEp[schema.NamespaceNameKey{Namespace: pe.Namespace, Name: ownerNameForCheck}]; ok && !isExecInfoNewerThan(wInfo, endEp) {
						rejectTier1 = true
					}
				}
			}
			if rejectTier1 {
				rejectedTier1WLs[wlKey] = true
				claimedPodIndices[pIdx] = true
				continue
			}
			newIdx := len(candidates)
			kind := pOKind
			if kind == "" {
				kind = "PodGroup"
			}
			name := pOName
			if name == "" {
				name = pWL
			}
			lq := ""
			if wInfo != nil {
				lq = wInfo.LocalQueueName
			}
			candidates = append(candidates, &admittedInitialCandidate{
				Namespace:         pe.Namespace,
				OrigNamespace:     origPNS,
				Kind:              kind,
				Name:              name,
				LocalQueueName:    lq,
				ExecInfo:          wInfo,
				FromWorkflowsJSON: false,
			})
			candByWL[schema.NamespaceNameKey{Namespace: pe.Namespace, Name: pWL}] = newIdx
			targetIdx = newIdx
		}
		if targetIdx >= 0 {
			matchedPodsByCand[targetIdx] = append(matchedPodsByCand[targetIdx], pe)
			claimedPodIndices[pIdx] = true
		}
	}

	// Tiers 2 & 3: legacy unenriched traces.
	if !hasEnrichedLinkage && len(candidates) > 0 && len(qualifyingInitialPods) > 0 {
		type podNameIdx struct {
			name string
			idx  int
		}
		tier2ByNS := map[string][]podNameIdx{}
		for pIdx, pe := range qualifyingInitialPods {
			if claimedPodIndices[pIdx] || isAggregatedUnmanagedPodPayload(pe.Payload) {
				continue
			}
			tier2ByNS[pe.Namespace] = append(tier2ByNS[pe.Namespace], podNameIdx{name: pe.PodName, idx: pIdx})
		}
		for ns := range tier2ByNS {
			sort.Slice(tier2ByNS[ns], func(i, j int) bool {
				if tier2ByNS[ns][i].name != tier2ByNS[ns][j].name {
					return tier2ByNS[ns][i].name < tier2ByNS[ns][j].name
				}
				return tier2ByNS[ns][i].idx < tier2ByNS[ns][j].idx
			})
		}

		// Tier 2: exact/prefix match (`<wf_name>-*`, skipping 34-char h-* hashes).
		for cIdx, cand := range candidates {
			if len(matchedPodsByCand[cIdx]) > 0 || cand.Name == "" {
				continue
			}
			if strings.HasPrefix(cand.Name, "h-") && len(cand.Name) == 34 {
				continue
			}
			entries := tier2ByNS[cand.Namespace]
			if len(entries) == 0 {
				continue
			}
			maxPods := 1000000
			if t0HasObject(cand.RawObj) || len(cand.MemberObjs) > 0 {
				psGroups := extractCandidatePodSetTemplates(cand)
				if len(psGroups) > 0 {
					maxPods = 0
					for _, g := range psGroups {
						maxPods += g.Count
					}
				}
			}
			prefix := cand.Name + "-"
			var candHits []int
			exactPos := sort.Search(len(entries), func(i int) bool { return entries[i].name >= cand.Name })
			for exactPos < len(entries) && entries[exactPos].name == cand.Name {
				if !claimedPodIndices[entries[exactPos].idx] {
					candHits = append(candHits, entries[exactPos].idx)
				}
				exactPos++
			}
			prefPos := sort.Search(len(entries), func(i int) bool { return entries[i].name >= prefix })
			for prefPos < len(entries) && strings.HasPrefix(entries[prefPos].name, prefix) {
				if !claimedPodIndices[entries[prefPos].idx] {
					candHits = append(candHits, entries[prefPos].idx)
				}
				prefPos++
			}
			if len(candHits) > 0 {
				sort.Ints(candHits)
				if len(candHits) > maxPods {
					candHits = candHits[:maxPods]
				}
				for _, pIdx := range candHits {
					matchedPodsByCand[cIdx] = append(matchedPodsByCand[cIdx], qualifyingInitialPods[pIdx])
					claimedPodIndices[pIdx] = true
				}
			}
		}

		// Tier 3: topology-contiguous resource-profile matching with per-bucket cursors & full rollback.
		var allTopoKeys []string
		seenTopoKey := map[string]bool{}
		for _, tDoc := range sortedMapValues(pi.Topologies) {
			for _, nl := range extractTopologyLevels(tDoc) {
				if !seenTopoKey[nl] {
					seenTopoKey[nl] = true
					allTopoKeys = append(allTopoKeys, nl)
				}
			}
		}

		var unclaimed []int
		for pIdx, pe := range qualifyingInitialPods {
			if !claimedPodIndices[pIdx] && !isAggregatedUnmanagedPodPayload(pe.Payload) {
				unclaimed = append(unclaimed, pIdx)
			}
		}
		sort.SliceStable(unclaimed, func(i, j int) bool {
			piEntry := qualifyingInitialPods[unclaimed[i]]
			pjEntry := qualifyingInitialPods[unclaimed[j]]
			ni := t0PodPlacement(piEntry.Payload)
			nj := t0PodPlacement(pjEntry.Payload)
			var li, lj map[string]string
			if nodeI := pi.Nodes[ni]; nodeI != nil {
				li = nodeI.Labels
			}
			if nodeJ := pi.Nodes[nj]; nodeJ != nil {
				lj = nodeJ.Labels
			}
			for _, k := range allTopoKeys {
				vi, vj := li[k], lj[k]
				if vi != vj {
					return vi < vj
				}
			}
			if ni != nj {
				return ni < nj
			}
			return piEntry.PodName < pjEntry.PodName
		})

		type nsProfileKey struct {
			ns      string
			profile string
		}
		unclaimedFull := map[nsProfileKey][]int{}
		unclaimedAccel := map[nsProfileKey][]int{}
		for _, pIdx := range unclaimed {
			pe := qualifyingInitialPods[pIdx]
			var reqs map[string]string
			if pe.Payload != nil {
				reqs = pe.Payload.ResourceRequest
			}
			fk := nsProfileKey{ns: pe.Namespace, profile: canonicalResourceProfileKeyStr(reqs)}
			unclaimedFull[fk] = append(unclaimedFull[fk], pIdx)
			if ap := canonicalAccelProfileKeyStr(reqs); ap != "" {
				ak := nsProfileKey{ns: pe.Namespace, profile: ap}
				unclaimedAccel[ak] = append(unclaimedAccel[ak], pIdx)
			}
		}

		fullCursor := map[nsProfileKey]int{}
		accelCursor := map[nsProfileKey]int{}

		for cIdx, cand := range candidates {
			if len(matchedPodsByCand[cIdx]) > 0 || (!t0HasObject(cand.RawObj) && len(cand.MemberObjs) == 0) {
				continue
			}
			lqChk, cqChk := resolveCQAndLQForCandidate(cand, pi, opts.ManageJobsWithoutQueueName)
			if lqChk == "" || cqChk == "" {
				continue
			}
			psGroups := extractCandidatePodSetTemplates(cand)
			if len(psGroups) == 0 {
				continue
			}
			var tentative []int
			tentativeSet := map[int]bool{}
			allMatched := true
			for _, grp := range psGroups {
				wantFull := canonicalResourceProfileKeyStr(grp.Reqs)
				wantAccel := canonicalAccelProfileKeyStr(grp.Reqs)
				var chosen []int
				fk := nsProfileKey{ns: cand.Namespace, profile: wantFull}
				if fBucket := unclaimedFull[fk]; len(fBucket) > 0 {
					cur := fullCursor[fk]
					for cur < len(fBucket) && claimedPodIndices[fBucket[cur]] {
						cur++
					}
					fullCursor[fk] = cur
					for scan := cur; scan < len(fBucket) && len(chosen) < grp.Count; scan++ {
						pIdx := fBucket[scan]
						if !claimedPodIndices[pIdx] && !tentativeSet[pIdx] {
							chosen = append(chosen, pIdx)
						}
					}
				}
				if len(chosen) < grp.Count && wantAccel != "" {
					ak := nsProfileKey{ns: cand.Namespace, profile: wantAccel}
					if aBucket := unclaimedAccel[ak]; len(aBucket) > 0 {
						chosenSet := map[int]bool{}
						for _, x := range chosen {
							chosenSet[x] = true
						}
						cur := accelCursor[ak]
						for cur < len(aBucket) && claimedPodIndices[aBucket[cur]] {
							cur++
						}
						accelCursor[ak] = cur
						for scan := cur; scan < len(aBucket) && len(chosen) < grp.Count; scan++ {
							pIdx := aBucket[scan]
							if !claimedPodIndices[pIdx] && !tentativeSet[pIdx] && !chosenSet[pIdx] {
								chosen = append(chosen, pIdx)
								chosenSet[pIdx] = true
							}
						}
					}
				}
				if len(chosen) == 0 {
					allMatched = false
					break
				}
				for _, pIdx := range chosen {
					tentative = append(tentative, pIdx)
					tentativeSet[pIdx] = true
				}
			}
			if allMatched && len(tentative) > 0 {
				for _, pIdx := range tentative {
					matchedPodsByCand[cIdx] = append(matchedPodsByCand[cIdx], qualifyingInitialPods[pIdx])
					claimedPodIndices[pIdx] = true
				}
			}
		}
	}

	return candidates, matchedPodsByCand, claimedPodIndices
}
