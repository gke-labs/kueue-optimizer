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
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func buildInitialInfraPods(
	qualifyingInitialPods []schema.InitialPodEntry,
	claimedPodIndices map[int]bool,
	opts initialBuildOptions,
	nodesByName map[string]map[string]any,
) []InitialPodSpec {
	var initialInfraPods []InitialPodSpec
	usedNames := map[string]bool{}
	for pIdx, pe := range qualifyingInitialPods {
		if claimedPodIndices[pIdx] {
			continue
		}
		remCompressed, isInf, execStr := computeCompressedPodDuration(opts.EffectiveStartEpoch, pe.DeleteEpoch, opts)
		placement := asString(pe.Payload["placement"])
		reqs := extractPodResourceRequests(pe.Payload)
		isAgg := isAggregatedUnmanagedPodPayload(pe.Payload)
		aggCount := 1
		if isAgg {
			aggCount = max(1, asInt(pe.Payload["aggregatedPodCount"], 1))
		}
		k8sPodName := allocateK8sName(pe.PodName, usedNames, "p", true)
		pAnns := map[string]string{
			"kueue-optimizer.gke.io/pod-execution-time-seconds": execStr,
			"kueue-optimizer.gke.io/original-name":              pe.PodName,
			"kueue-optimizer.gke.io/original-namespace":         pe.Namespace,
		}
		if isInf {
			pAnns["kueue-optimizer.gke.io/infinite-duration"] = "true"
		}
		if isAgg {
			pAnns["kueue-optimizer.gke.io/aggregated-pod-count"] = strconv.Itoa(aggCount)
		}
		nodeTols := tolerationsFromNodeTaints(nodesByName[placement])
		podManifest := buildKWOKPausePodManifest(
			k8sPodName,
			opts.InfraPodsNamespace,
			map[string]string{
				"kueue-optimizer.gke.io/initial-pod": "true",
				"kueue-optimizer.gke.io/testrunner":  "true",
			},
			pAnns,
			opts.pauseImg(),
			reqs,
			placement,
			nodeTols,
		)
		initialInfraPods = append(initialInfraPods, InitialPodSpec{
			Name:                 k8sPodName,
			Namespace:            opts.InfraPodsNamespace,
			Placement:            placement,
			ResourceRequest:      reqs,
			RemainingDurationSec: remCompressed,
			IsInfinite:           isInf,
			Manifest:             podManifest,
			AggregatedPodCount:   aggCount,
		})
	}
	return initialInfraPods
}

func buildInitialWorkloadsAndPods(
	pi *parsedInfra,
	admittedCandidates []*admittedInitialCandidate,
	scheduledWorkflows []ScheduledWorkflow,
	scheduledDeletions []ScheduledWorkflowDeletion,
	earliestAdmitByNS map[string]float64,
	execIndex *schema.ExecutionTimeIndex,
	opts initialBuildOptions,
	suppressedWorkerMKKeys map[schema.NamespaceNameKey]bool,
	suppressedWorkerMKNamesByNS map[string]map[string]bool,
) ([]InitialWorkloadPodGroup, []InitialDeploymentBootstrap, []InitialPodSpec, []ScheduledWorkflow, int, error) {
	var notAdmittedWFNames []schema.NamespaceNameKey
	scheduledNotAdmittedOwners := map[schema.NamespaceNameKey]bool{}
	for k := range suppressedWorkerMKKeys {
		scheduledNotAdmittedOwners[k] = true
	}
	for _, sw := range scheduledWorkflows {
		if sw.TriggerReason == "initial_not_admitted" {
			k := schema.NamespaceNameKey{Namespace: sw.Namespace, Name: sw.Name}
			notAdmittedWFNames = append(notAdmittedWFNames, k)
			scheduledNotAdmittedOwners[k] = true
			if orig := sw.OwnerName(); orig != sw.Name {
				okKey := schema.NamespaceNameKey{Namespace: sw.Namespace, Name: orig}
				notAdmittedWFNames = append(notAdmittedWFNames, okKey)
				scheduledNotAdmittedOwners[okKey] = true
			}
			if sw.ObjectKind == "Pod" {
				if pgN := getPodMetaAnnotationOrLabel(asMap(sw.Manifest["metadata"]), "kueue.x-k8s.io/pod-group-name"); pgN != "" {
					scheduledNotAdmittedOwners[schema.NamespaceNameKey{Namespace: sw.Namespace, Name: pgN}] = true
				}
			}
		}
	}

	if suppressedWorkerMKNamesByNS == nil {
		suppressedWorkerMKNamesByNS = map[string]map[string]bool{}
	}
	postT0SuppressedMKKeys := map[schema.NamespaceNameKey]bool{}
	var excludedCandidateKeys candidateIdentityKeys
	preemptEpochOverrides := map[int]float64{}
	nextPostT0Seq := 1
	for _, sw := range scheduledWorkflows {
		if sw.Seq >= nextPostT0Seq {
			nextPostT0Seq = sw.Seq + 1
		}
	}

	activeCandidates, postT0Items, supersededPreemptSeqs, err := partitionAdmittedCandidates(
		admittedCandidates, scheduledNotAdmittedOwners, execIndex, nextPostT0Seq, opts,
		suppressedWorkerMKKeys, suppressedWorkerMKNamesByNS, postT0SuppressedMKKeys, preemptEpochOverrides,
		&excludedCandidateKeys,
	)
	if err != nil {
		return nil, nil, nil, nil, 0, err
	}
	if len(preemptEpochOverrides) > 0 {
		for i := range scheduledWorkflows {
			if overrideEp, ok := preemptEpochOverrides[scheduledWorkflows[i].Seq]; ok {
				rawOff := max(0.0, overrideEp-opts.T0Epoch)
				scheduledWorkflows[i].RawOffsetFromT0Sec = rawOff
				scheduledWorkflows[i].RawOffsetSec = rawOff
				scheduledWorkflows[i].TargetWallOffsetSec = rawOff / opts.Speedup
				scheduledWorkflows[i].EventTimestamp = schema.FormatEpochISO(&overrideEp, true)
			}
		}
	}
	if len(postT0Items) > 0 {
		scheduledWorkflows = append(scheduledWorkflows, postT0Items...)
	}
	for k := range postT0SuppressedMKKeys {
		scheduledNotAdmittedOwners[k] = true
	}
	var activeCandidateKeys candidateIdentityKeys
	for _, ac := range activeCandidates {
		recordCandidateIdentityKeys(&activeCandidateKeys, ac)
	}
	var excludedWLNames, excludedOwnerNames, excludedOwnerAnyWLNames []schema.NamespaceNameKey
	for _, k := range sortedNSNameKeys(excludedCandidateKeys.workloadKeys) {
		if !activeCandidateKeys.workloadKeys[k] && !activeCandidateKeys.ownerKeys[k] {
			scheduledNotAdmittedOwners[k] = true
			excludedWLNames = append(excludedWLNames, k)
		}
	}
	for _, k := range sortedNSNameKeys(excludedCandidateKeys.ownerAnyWLKeys) {
		if !activeCandidateKeys.ownerKeys[k] && !activeCandidateKeys.workloadKeys[k] {
			scheduledNotAdmittedOwners[k] = true
			excludedOwnerAnyWLNames = append(excludedOwnerAnyWLNames, k)
		}
	}
	for _, k := range sortedNSNameKeys(excludedCandidateKeys.ownerKeys) {
		if !activeCandidateKeys.ownerKeys[k] && !activeCandidateKeys.workloadKeys[k] && !excludedCandidateKeys.ownerAnyWLKeys[k] {
			excludedOwnerNames = append(excludedOwnerNames, k)
		}
	}

	seenNotAdmitted := map[schema.NamespaceNameKey]bool{}
	for _, k := range notAdmittedWFNames {
		seenNotAdmitted[k] = true
	}
	appendUnique := func(k schema.NamespaceNameKey) {
		if !seenNotAdmitted[k] {
			seenNotAdmitted[k] = true
			notAdmittedWFNames = append(notAdmittedWFNames, k)
		}
	}
	for sNS, sNames := range suppressedWorkerMKNamesByNS {
		for sName := range sNames {
			appendUnique(schema.NamespaceNameKey{Namespace: sNS, Name: sName})
		}
	}
	for k := range suppressedWorkerMKKeys {
		appendUnique(k)
	}
	for k := range postT0SuppressedMKKeys {
		appendUnique(k)
	}

	// Resolve latest pre-start Pod Update payloads before filtering qualifying initial running pods.
	var resolvedPodIncs []schema.InitialPodEntry
	if len(pi.PodIncarnations) > 0 {
		if len(pi.PodUpdateHistory) > 0 {
			podUpdCutoff := max(opts.EffectiveStartEpoch, opts.windowAnchorEpoch()+opts.InitialWindowSec) + 1e-6
			resolvedPodIncs = make([]schema.InitialPodEntry, 0, len(pi.PodIncarnations))
			for _, inc := range pi.PodIncarnations {
				effPl := inc.Payload
				if hist := pi.PodUpdateHistory[podUpdateKey{Namespace: inc.Namespace, PodName: inc.PodName, StartEpoch: inc.EvEpoch}]; len(hist) > 0 {
					var latestPl map[string]any
					for _, sample := range hist {
						if sample.Epoch <= podUpdCutoff {
							latestPl = sample.Payload
						}
					}
					if latestPl != nil {
						merged := copyStringAnyMap(latestPl)
						if asString(merged["schedulingTime"]) == "" && inc.Payload["schedulingTime"] != nil {
							merged["schedulingTime"] = inc.Payload["schedulingTime"]
						}
						if asString(merged["firstNoticeTime"]) == "" && inc.Payload["firstNoticeTime"] != nil {
							merged["firstNoticeTime"] = inc.Payload["firstNoticeTime"]
						}
						if strings.TrimSpace(asString(merged["namespace"])) == "" &&
							strings.TrimSpace(asString(asMap(merged["metadata"])["namespace"])) == "" {
							if origNS := firstNonEmpty(
								strings.TrimSpace(asString(inc.Payload["namespace"])),
								strings.TrimSpace(asString(asMap(inc.Payload["metadata"])["namespace"])),
							); origNS != "" {
								merged["namespace"] = origNS
							}
						}
						effPl = merged
					}
				}
				resolvedPodIncs = append(resolvedPodIncs, schema.InitialPodEntry{
					Namespace:   inc.Namespace,
					PodName:     inc.PodName,
					EvEpoch:     inc.EvEpoch,
					Payload:     effPl,
					DeleteEpoch: inc.DeleteEpoch,
				})
			}
		} else {
			resolvedPodIncs = pi.PodIncarnations
		}
	}

	iwCopy := opts.InitialWindowSec
	qualifyingInitialPods, expiredInitialPodsCount, err := schema.FilterInitialRunningPods(
		pi.PodNewEvents,
		pi.PodDeleteEpochs,
		schema.FilterInitialRunningPodsOptions{
			T0Epoch:                       opts.windowAnchorEpoch(),
			EffectiveStartEpoch:           opts.EffectiveStartEpoch,
			InitialWindowSec:              &iwCopy,
			NotAdmittedWorkflowNames:      notAdmittedWFNames,
			ExcludedWorkloadNames:         excludedWLNames,
			ExcludedOwnerNames:            excludedOwnerNames,
			ExcludedOwnerNamesAnyWorkload: excludedOwnerAnyWLNames,
			EarliestAdmitByNS:             earliestAdmitByNS,
			StrictTimestamps:              true,
			PodIncarnations:               resolvedPodIncs,
		},
	)
	if err != nil {
		return nil, nil, nil, nil, 0, err
	}

	matchOpts := opts
	if len(excludedCandidateKeys.multiWLOwnerEndEp) > 0 {
		filtered := make(map[schema.NamespaceNameKey]float64, len(excludedCandidateKeys.multiWLOwnerEndEp))
		for k, endEp := range excludedCandidateKeys.multiWLOwnerEndEp {
			if !activeCandidateKeys.ownerKeys[k] && !activeCandidateKeys.workloadKeys[k] {
				filtered[k] = endEp
			}
		}
		matchOpts.excludedMultiWLOwnerEndEp = filtered
	}
	activeCandidates, matchedPodsByCand, claimedPodIndices := matchInitialPodsToCandidates(
		activeCandidates, qualifyingInitialPods, pi, execIndex, scheduledNotAdmittedOwners, matchOpts,
	)

	remNodeAlloc := make(map[string]map[string]float64, len(pi.Nodes))
	for _, nName := range sortedMapKeys(pi.Nodes) {
		nDoc := pi.Nodes[nName]
		alloc := asMap(asMap(nDoc["status"])["allocatable"])
		rem := make(map[string]float64, len(alloc))
		for rk, rv := range alloc {
			rem[rk] = schema.ParseK8sQuantity(rv, rk)
		}
		remNodeAlloc[nName] = rem
	}
	for _, pe := range qualifyingInitialPods {
		plc := asString(pe.Payload["placement"])
		if nodeRem, ok := remNodeAlloc[plc]; ok {
			for rk, rv := range asMap(pe.Payload["resourceRequest"]) {
				nodeRem[rk] -= schema.ParseK8sQuantity(rv, rk)
			}
		}
	}

	var initialWorkloads []InitialWorkloadPodGroup
	var initialDeployments []InitialDeploymentBootstrap
	usedWLNamesByNS := map[string]map[string]bool{}
	usedPodNamesByNS := map[string]map[string]bool{}
	admitISO := time.Now().UTC().Format("2006-01-02T15:04:05Z")

	podIndicesByKey := map[podUpdateKey][]int{}
	for pIdx, pe := range qualifyingInitialPods {
		k := podUpdateKey{Namespace: pe.Namespace, PodName: pe.PodName, StartEpoch: pe.EvEpoch}
		podIndicesByKey[k] = append(podIndicesByKey[k], pIdx)
	}
	deletionsByCandKey := map[OwnerKey][]int{}
	for dIdx, delEv := range scheduledDeletions {
		dk := OwnerKey{Namespace: delEv.Namespace, Kind: delEv.ObjectKind, Name: delEv.Name, IncarnationIndex: delEv.IncarnationIndex}
		deletionsByCandKey[dk] = append(deletionsByCandKey[dk], dIdx)
		if ownerName := delEv.OwnerName(); ownerName != delEv.Name {
			ok := OwnerKey{Namespace: delEv.Namespace, Kind: delEv.ObjectKind, Name: ownerName, IncarnationIndex: delEv.IncarnationIndex}
			deletionsByCandKey[ok] = append(deletionsByCandKey[ok], dIdx)
		}
	}

	nextResubSeq := 100000
	for cIdx, cand := range activeCandidates {
		lqName, cqName := resolveCQAndLQForCandidate(cand, pi, opts.ManageJobsWithoutQueueName)
		candPods := append([]schema.InitialPodEntry(nil), matchedPodsByCand[cIdx]...)

		if cand.Kind == "Deployment" && cand.FromWorkflowsJSON && len(cand.RawObj) > 0 && lqName != "" && cqName != "" {
			idep, err := bootstrapInitialDeployment(cand, candPods, lqName, cqName, pi, remNodeAlloc, opts)
			if err != nil {
				return nil, nil, nil, nil, 0, err
			}
			initialDeployments = append(initialDeployments, idep)
			for _, pSeq := range cand.preemptSeqs() {
				supersededPreemptSeqs[pSeq] = true
			}
			continue
		}

		if cand.Kind == "LeaderWorkerSet" && len(cand.RawObj) > 0 {
			if lwsSpec := asMap(cand.RawObj["spec"]); lwsSpec != nil && lwsSpec["replicas"] != nil {
				if _, err := parseBoundedLWSReplicas(lwsSpec["replicas"], cand.Namespace, cand.Name, 1); err != nil {
					return nil, nil, nil, nil, 0, err
				}
			}
		}

		candPods, err = synthesizeMissingT0Pods(cand, candPods, lqName, cqName, pi, remNodeAlloc, opts)
		if err != nil {
			return nil, nil, nil, nil, 0, err
		}
		if len(candPods) == 0 || lqName == "" || cqName == "" {
			for _, p := range candPods {
				for _, pIdx := range podIndicesByKey[podUpdateKey{Namespace: p.Namespace, PodName: p.PodName, StartEpoch: p.EvEpoch}] {
					delete(claimedPodIndices, pIdx)
				}
			}
			continue
		}

		resubItem, err := buildT0ResubmitItem(cand, cIdx, &nextResubSeq, lqName, admitISO, execIndex, opts)
		if err != nil {
			return nil, nil, nil, nil, 0, err
		}
		chunkWLs, err := materializeInitialWorkloadsForCandidate(
			cand, candPods, cIdx, &nextResubSeq, lqName, cqName, pi,
			usedWLNamesByNS, usedPodNamesByNS, admitISO, resubItem, opts,
		)
		if err != nil {
			return nil, nil, nil, nil, 0, err
		}
		if cand.DeletedEpoch != nil && *cand.DeletedEpoch > opts.EffectiveStartEpoch+1e-6 && len(chunkWLs) > 0 {
			chunkNames := make([]string, len(chunkWLs))
			for i, cw := range chunkWLs {
				chunkNames[i] = cw.WorkloadName
			}
			dk := OwnerKey{Namespace: cand.Namespace, Kind: cand.Kind, Name: cand.Name, IncarnationIndex: cand.IncarnationIndex}
			// Stamp InitialWorkloadNames once per candidate incarnation (e.g., if an LWS also had a
			// preempted post-T0 deletion expanded across replicas, attach all T0 chunk workload names
			// to the first matching deletion; the superseded replica deletions stay empty and are pruned).
			stampedDelForCand := false
			for _, dIdx := range deletionsByCandKey[dk] {
				if stampedDelForCand && scheduledDeletions[dIdx].CanonicalOwnerName == cand.Name {
					continue
				}
				if scheduledDeletions[dIdx].InitialWorkloadName == "" {
					scheduledDeletions[dIdx].InitialWorkloadName = chunkNames[0]
				}
				if len(scheduledDeletions[dIdx].InitialWorkloadNames) == 0 {
					scheduledDeletions[dIdx].InitialWorkloadNames = chunkNames
				}
				if scheduledDeletions[dIdx].CanonicalOwnerName == cand.Name {
					stampedDelForCand = true
				}
			}
		}
		initialWorkloads = append(initialWorkloads, chunkWLs...)
		for _, pSeq := range cand.preemptSeqs() {
			supersededPreemptSeqs[pSeq] = true
		}
	}

	sort.SliceStable(initialWorkloads, func(i, j int) bool {
		if initialWorkloads[i].OriginalAgeSec != initialWorkloads[j].OriginalAgeSec {
			return initialWorkloads[i].OriginalAgeSec > initialWorkloads[j].OriginalAgeSec
		}
		return initialWorkloads[i].WorkloadName < initialWorkloads[j].WorkloadName
	})
	sort.SliceStable(initialDeployments, func(i, j int) bool {
		if initialDeployments[i].OriginalAgeSec != initialDeployments[j].OriginalAgeSec {
			return initialDeployments[i].OriginalAgeSec > initialDeployments[j].OriginalAgeSec
		}
		return initialDeployments[i].AppliedName < initialDeployments[j].AppliedName
	})

	if len(supersededPreemptSeqs) > 0 {
		filtered := make([]ScheduledWorkflow, 0, len(scheduledWorkflows))
		for _, w := range scheduledWorkflows {
			if !supersededPreemptSeqs[w.Seq] {
				filtered = append(filtered, w)
			}
		}
		scheduledWorkflows = filtered
	}
	sortScheduledWorkflows(scheduledWorkflows)

	initialInfraPods := buildInitialInfraPods(qualifyingInitialPods, claimedPodIndices, opts, pi.Nodes)

	return initialWorkloads, initialDeployments, initialInfraPods, scheduledWorkflows, expiredInitialPodsCount, nil
}
