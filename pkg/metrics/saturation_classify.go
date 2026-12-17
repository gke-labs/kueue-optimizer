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

package metrics

import (
	"fmt"
	"math"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// effective and full-duration resource-seconds over [startEpoch, endEpoch].
func ClassifyWorkloadForSaturation(
	wl map[string]any,
	assocPods []map[string]any,
	startEpoch, endEpoch float64,
) WorkloadSaturationClassification {
	meta := asMap(wl["metadata"])
	pods := assocPods
	evalEndWithTol := endEpoch + 2.0

	slices := ExtractWorkloadPodSetSlices(wl, pods)
	wlPodCount := 0
	for _, s := range slices {
		wlPodCount += s.PodCount
	}

	podPhases := make([]string, len(pods))
	hasFailedPods := false
	hasPendingPods := false
	succeededPods := 0
	activePodCnt := 0
	for i, p := range pods {
		ph := asString(asMap(p["status"])["phase"])
		podPhases[i] = ph
		switch ph {
		case "Failed":
			hasFailedPods = true
		case "Pending":
			hasPendingPods = true
		case "Succeeded":
			succeededPods++
			activePodCnt++
		case "Running":
			activePodCnt++
		}
	}
	allPodsSucceeded := len(podPhases) > 0 && succeededPods == len(podPhases)
	isSinglePS := len(slices) == 1
	var podsByPS map[string][]map[string]any

	st := asMap(wl["status"])
	conds := make(map[string]map[string]any)
	for _, c := range asMapSlice(st["conditions"]) {
		if t := asString(c["type"]); t != "" {
			conds[t] = c
		}
	}
	cFinished := conds["Finished"]
	cAdmitted := conds["Admitted"]
	cQuota := conds["QuotaReserved"]
	cEvicted := conds["Evicted"]
	cPreempted := conds["Preempted"]

	isFinishedTrue := cFinished != nil && asString(cFinished["status"]) == "True"
	finReason := strings.ToLower(asString(cFinished["reason"]))
	finMsg := strings.ToLower(asString(cFinished["message"]))
	isFailedFinish := IsFailedFinishCondition(finReason, finMsg)

	hasSuccessMsg := false
	for _, tok := range succeededFinishMsgTokens {
		if strings.Contains(finMsg, tok) {
			hasSuccessMsg = true
			break
		}
	}
	isSucceededFinish := isFinishedTrue && !isFailedFinish &&
		(succeededFinishReasons[finReason] || (finReason == "jobfinished" && (hasSuccessMsg || allPodsSucceeded)))
	if !isSucceededFinish && isFinishedTrue && !isFailedFinish && finReason == "jobfinished" && hasFailedPods && succeededPods >= 1 {
		if len(pods) > 0 && !isSinglePS {
			podsByPS = partitionPodsByPodSet(pods, slices)
		}
		if allPodSetsRecovered(slices, pods, podsByPS) {
			isSucceededFinish = true
		}
	}

	isEvictedTrue := cEvicted != nil && asString(cEvicted["status"]) == "True"
	isPreemptedTrue := cPreempted != nil && asString(cPreempted["status"]) == "True"
	isAdmittedTrue := cAdmitted != nil && asString(cAdmitted["status"]) == "True"
	requeueCnt, _ := asIntVal(asMap(st["requeueState"])["count"])

	var tAdmit float64
	if isAdmittedTrue {
		if t, ok := parseRFC3339Opt(cAdmitted["lastTransitionTime"]); ok {
			tAdmit = t
		} else {
			tAdmit = resolveFallbackAdmitEpoch(pods, podPhases, cQuota, true, meta, startEpoch)
		}
	} else {
		tAdmit = resolveFallbackAdmitEpoch(pods, podPhases, cQuota, false, meta, startEpoch)
	}
	if requeueCnt > 0 {
		if tEv, ok := parseRFC3339Opt(cEvicted["lastTransitionTime"]); ok && tEv > tAdmit {
			tAdmit = tEv
		}
	}

	tFinish := endEpoch
	if t, ok := parseRFC3339Opt(cFinished["lastTransitionTime"]); ok {
		tFinish = t
	} else if allPodsSucceeded {
		var maxPodFin float64
		hasPodFin := false
		for _, p := range pods {
			if tf, ok := podTerminatedFinishEpoch(p); ok {
				if !hasPodFin || tf > maxPodFin {
					maxPodFin = tf
					hasPodFin = true
				}
			}
		}
		if hasPodFin {
			tFinish = maxPodFin
		}
	}

	if isFinishedTrue && (tFinish <= startEpoch || tAdmit >= endEpoch) {
		return WorkloadSaturationClassification{Outcome: "out_of_window", PodCount: wlPodCount}
	}

	allPodsRecovered := false
	if !isFinishedTrue && allPodsSucceeded && !isEvictedTrue && !isPreemptedTrue && !isFailedFinish && tFinish <= evalEndWithTol {
		if len(pods) > 0 && !isSinglePS && podsByPS == nil {
			podsByPS = partitionPodsByPodSet(pods, slices)
		}
		allPodsRecovered = allPodSetsRecovered(slices, pods, podsByPS)
	}

	// Case 1: Fully completed (succeeded) during the evaluation window.
	if (isFinishedTrue &&
		!isEvictedTrue &&
		!isPreemptedTrue &&
		!isFailedFinish &&
		(isSucceededFinish || !hasFailedPods) &&
		(len(pods) == 0 || succeededPods >= 1) &&
		tFinish <= evalEndWithTol) || allPodsRecovered {
		if tFinish <= startEpoch || tAdmit >= endEpoch {
			return WorkloadSaturationClassification{Outcome: "out_of_window", PodCount: wlPodCount}
		}
		effResSec := make(map[string]float64)
		fullResSec := make(map[string]float64)
		if len(pods) > 0 && !isSinglePS && podsByPS == nil {
			podsByPS = partitionPodsByPodSet(pods, slices)
		}
		hasMatches := isSinglePS || hasAnyMappedPods(podsByPS)
		unmatchedSuccScale := 1.0
		if len(pods) > 0 && !hasMatches && hasFailedPods && wlPodCount > 0 {
			unmatchedSuccScale = math.Min(1.0, float64(succeededPods)/float64(wlPodCount))
		}
		for _, ps := range slices {
			if len(ps.Resources) == 0 {
				continue
			}
			psPods := pods
			if !isSinglePS {
				psPods = podsByPS[ps.Name]
			}
			needPerPod := false
			var distinctSucc []map[string]any
			if ps.PodCount > 0 && len(pods) > 0 && hasMatches && (hasFailedPods || len(psPods) > ps.PodCount) {
				distinctSucc = distinctPodSetPods(psPods, ps.Name, true, phaseSucceededOnly)
				needPerPod = hasFailedPods || len(distinctSucc) > ps.PodCount
			}
			if needPerPod {
				creditPodSetPerPod(ps, distinctSucc, tAdmit, requeueCnt, startEpoch, endEpoch, tFinish, effResSec, fullResSec)
			} else {
				psCfgDur := ps.CfgDurSec
				if len(pods) == 0 && psCfgDur != nil && *psCfgDur > 0.0 && ps.RequestedPodCount != nil && *ps.RequestedPodCount > ps.PodCount && ps.PodCount > 0 {
					wallDur := math.Max(0.0, tFinish-tAdmit)
					if wallDur >= *psCfgDur*1.5 {
						maxWave := float64(*ps.RequestedPodCount) / float64(ps.PodCount)
						estWave := math.Min(maxWave, math.Max(1.0, math.RoundToEven(wallDur / *psCfgDur)))
						scaled := *psCfgDur * estWave
						psCfgDur = &scaled
					}
				}
				dEff, dFull := CompletedEffectiveDuration(tAdmit, tFinish, startEpoch, endEpoch, psCfgDur)
				for rk, rAmt := range ps.Resources {
					effResSec[rk] += rAmt * dEff * unmatchedSuccScale
					fullResSec[rk] += rAmt * dFull * unmatchedSuccScale
				}
			}
		}
		return WorkloadSaturationClassification{
			Outcome:    "completed",
			PodCount:   wlPodCount,
			EffResSec:  effResSec,
			FullResSec: fullResSec,
		}
	}

	// Case 2: Actively running uninterrupted at endEpoch.
	hasActivePods := len(podPhases) == 0 || activePodCnt > 0
	if isAdmittedTrue &&
		!isEvictedTrue &&
		!isPreemptedTrue &&
		!isFailedFinish &&
		(!isFinishedTrue || tFinish > evalEndWithTol) &&
		hasActivePods &&
		tAdmit < endEpoch {
		effResSec := make(map[string]float64)
		fullResSec := make(map[string]float64)
		if len(pods) > 0 && !isSinglePS && podsByPS == nil {
			podsByPS = partitionPodsByPodSet(pods, slices)
		}
		hasMatches := isSinglePS || hasAnyMappedPods(podsByPS)
		unmatchedActiveScale := 1.0
		if len(pods) > 0 && !hasMatches && wlPodCount > 0 {
			unmatchedActiveScale = math.Min(1.0, float64(activePodCnt)/float64(wlPodCount))
		}
		for _, ps := range slices {
			if len(ps.Resources) == 0 {
				continue
			}
			psPods := pods
			if !isSinglePS {
				psPods = podsByPS[ps.Name]
			}
			var distinctActive []map[string]any
			if ps.PodCount > 0 && len(pods) > 0 && hasMatches {
				distinctActive = distinctPodSetPods(psPods, ps.Name, true, phaseRunningOrSucceeded)
			}
			onlyStalePreRequeue := false
			if requeueCnt > 0 && !hasFailedPods && !hasPendingPods && len(distinctActive) > 0 && len(distinctActive) < ps.PodCount {
				onlyStalePreRequeue = true
				for _, p := range distinctActive {
					pStatus := asMap(p["status"])
					rs, ok := parseRFC3339Opt(pStatus["startTime"])
					if !ok {
						rs, ok = podContainerStartEpoch(pStatus)
					}
					if !ok || rs >= tAdmit {
						onlyStalePreRequeue = false
						break
					}
				}
			}
			if ps.PodCount > 0 && len(pods) > 0 && hasMatches && !onlyStalePreRequeue {
				creditPodSetPerPod(ps, distinctActive, tAdmit, requeueCnt, startEpoch, endEpoch, endEpoch, effResSec, fullResSec)
			} else {
				dEff, dFull := RunningEffectiveDuration(tAdmit, startEpoch, endEpoch, ps.CfgDurSec)
				for rk, rAmt := range ps.Resources {
					effResSec[rk] += rAmt * dEff * unmatchedActiveScale
					fullResSec[rk] += rAmt * dFull * unmatchedActiveScale
				}
			}
		}
		return WorkloadSaturationClassification{
			Outcome:    "active_at_end",
			PodCount:   wlPodCount,
			EffResSec:  effResSec,
			FullResSec: fullResSec,
		}
	}

	// Case 3: Excluded (interrupted) vs admitted-with-pending-pods vs unadmitted.
	wasInterrupted := isEvictedTrue || isPreemptedTrue || isFailedFinish || hasFailedPods || requeueCnt > 0 || isResubmittedT0Preemption(wl, meta)
	outcome := "pending"
	if wasInterrupted {
		outcome = "excluded_interrupted"
	} else if isAdmittedTrue && !hasActivePods {
		outcome = "admitted_pending_pods"
	}
	return WorkloadSaturationClassification{Outcome: outcome, PodCount: wlPodCount}
}

func resolveFallbackAdmitEpoch(
	pods []map[string]any,
	podPhases []string,
	cQuota map[string]any,
	isAdmittedTrue bool,
	meta map[string]any,
	startEpoch float64,
) float64 {
	var minPodStart float64
	hasPodStart := false
	for i, p := range pods {
		if podPhases[i] == "Failed" {
			continue
		}
		if t, ok := parseRFC3339Opt(asMap(p["status"])["startTime"]); ok {
			if !hasPodStart || t < minPodStart {
				minPodStart = t
				hasPodStart = true
			}
		}
	}
	if hasPodStart {
		return minPodStart
	}
	if isAdmittedTrue {
		if t, ok := parseRFC3339Opt(cQuota["lastTransitionTime"]); ok {
			return t
		}
	}
	if t, ok := parseRFC3339Opt(meta["creationTimestamp"]); ok {
		return t
	}
	return startEpoch
}

func accumulateKueueWorkloads(
	acc *SaturationAccumulator,
	workloads []map[string]any,
	podsByWLKey map[NamespacedKey][]map[string]any,
	podsByPodName map[NamespacedKey][]map[string]any,
	startEpoch, endEpoch float64,
) {
	for _, wl := range IterDeduplicatedKueueWorkloads(workloads) {
		meta := asMap(wl["metadata"])
		wlNS := defaultNamespace(asString(meta["namespace"]))
		wlName := asString(meta["name"])
		orefs := asMapSlice(meta["ownerReferences"])

		var rawAssoc []map[string]any
		rawAssoc = append(rawAssoc, podsByWLKey[NamespacedKey{Namespace: wlNS, Name: wlName}]...)
		for _, oref := range orefs {
			oName := asString(oref["name"])
			if oName == "" {
				continue
			}
			oKind := asString(oref["kind"])
			key := NamespacedKey{Namespace: wlNS, Name: oName}
			if oKind == "Pod" {
				if podsByPodName != nil {
					rawAssoc = append(rawAssoc, podsByPodName[key]...)
				} else {
					rawAssoc = append(rawAssoc, podsByWLKey[key]...)
				}
			} else {
				rawAssoc = append(rawAssoc, podsByWLKey[key]...)
			}
		}
		if len(orefs) == 0 && len(rawAssoc) == 0 && podsByPodName != nil {
			rawAssoc = append(rawAssoc, podsByPodName[NamespacedKey{Namespace: wlNS, Name: wlName}]...)
		}

		seenPodIDs := make(map[string]struct{}, len(rawAssoc))
		assocPods := make([]map[string]any, 0, len(rawAssoc))
		for idx, p := range rawAssoc {
			pm := asMap(p["metadata"])
			pid := asString(pm["uid"])
			if pid == "" {
				pid = asString(pm["name"])
			}
			if pid == "" {
				pid = fmt.Sprintf("anon-%d", idx)
			}
			if _, dup := seenPodIDs[pid]; !dup {
				seenPodIDs[pid] = struct{}{}
				assocPods = append(assocPods, p)
			}
		}

		res := ClassifyWorkloadForSaturation(wl, assocPods, startEpoch, endEpoch)
		switch res.Outcome {
		case "out_of_window":
			continue
		case "completed":
			acc.CntCompleted++
			acc.PodsCompleted += res.PodCount
			for rk, v := range res.EffResSec {
				acc.EffResSecCompleted[rk] += v
			}
			for rk, v := range res.FullResSec {
				acc.FullDurResSecQual[rk] += v
			}
		case "active_at_end":
			acc.CntActiveEnd++
			acc.PodsActiveEnd += res.PodCount
			for rk, v := range res.EffResSec {
				acc.EffResSecActive[rk] += v
			}
			for rk, v := range res.FullResSec {
				acc.FullDurResSecQual[rk] += v
			}
		case "excluded_interrupted":
			acc.CntExcludedInterrupted++
			acc.PodsExcludedInterrupted += res.PodCount
		case "admitted_pending_pods":
			acc.CntAdmittedPendingPods++
			acc.PodsAdmittedPendingPods += res.PodCount
		default:
			acc.CntPending++
			acc.PodsPending += res.PodCount
		}
	}
}

func accumulateInfraPods(acc *SaturationAccumulator, infraPods []map[string]any, startEpoch, endEpoch float64) {
	for _, pod := range infraPods {
		if pod == nil {
			continue
		}
		pMeta := asMap(pod["metadata"])
		if defaultNamespace(asString(pMeta["namespace"])) != schema.ChamberInfraNamespace {
			continue
		}
		perPodRes := schema.ExtractPodSpecResources(asMap(pod["spec"]), false)
		if len(perPodRes) == 0 {
			continue
		}
		perPodRes["pods"] = 1.0
		pAnns := asMap(pMeta["annotations"])
		var cfgDur *float64
		if !isTrueString(pAnns[AnnInfiniteDuration]) {
			if d, ok := schema.ParsePositiveDurationAnnotation(pAnns, AnnPodExecTime); ok {
				cfgDur = &d
			}
		}
		pStatus := asMap(pod["status"])
		phase := asString(pStatus["phase"])
		tStart := startEpoch
		if t, ok := parseRFC3339Opt(pStatus["startTime"]); ok {
			tStart = t
		} else if t, ok := parseRFC3339Opt(pMeta["creationTimestamp"]); ok {
			tStart = t
		}
		tPodFin, hasPodFin := podTerminatedFinishEpoch(pod)

		switch phase {
		case "Succeeded":
			if (hasPodFin && tPodFin <= startEpoch) || tStart >= endEpoch {
				continue
			}
			acc.CntInfraCompleted++
			tPFin := endEpoch
			if hasPodFin {
				tPFin = tPodFin
			}
			dEff, dFull := CompletedEffectiveDuration(tStart, tPFin, startEpoch, endEpoch, cfgDur)
			for rk, rAmt := range perPodRes {
				acc.EffResSecCompleted[rk] += rAmt * dEff
				acc.FullDurResSecQual[rk] += rAmt * dFull
			}
		case "Running":
			if tStart >= endEpoch {
				continue
			}
			acc.CntInfraActive++
			dEff, dFull := RunningEffectiveDuration(tStart, startEpoch, endEpoch, cfgDur)
			for rk, rAmt := range perPodRes {
				acc.EffResSecActive[rk] += rAmt * dEff
				acc.FullDurResSecQual[rk] += rAmt * dFull
			}
		}
	}
}

// --- Shared unstructured map/value extraction helpers ---
