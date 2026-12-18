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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func addScaledResSec(effResSec, fullResSec, res map[string]float64, dEff, dFull, scale float64) {
	for rk, rAmt := range res {
		effResSec[rk] += rAmt * dEff * scale
		fullResSec[rk] += rAmt * dFull * scale
	}
}

func classifyTypedWorkloadForSaturation(
	wl *kueuev1beta2.Workload,
	assocPods []*corev1.Pod,
	startEpoch, endEpoch float64,
) WorkloadSaturationClassification {
	if wl == nil {
		return WorkloadSaturationClassification{Outcome: "out_of_window"}
	}
	pods := assocPods
	evalEndWithTol := endEpoch + 2.0

	psSlices := extractTypedWorkloadPodSetSlices(wl, pods)
	wlPodCount := 0
	for _, s := range psSlices {
		wlPodCount += s.PodCount
	}
	if _, ok := validEvalWindow(startEpoch, endEpoch); !ok {
		return WorkloadSaturationClassification{Outcome: "out_of_window", PodCount: wlPodCount}
	}
	if tCreated, okCreated := timeToEpoch(wl.CreationTimestamp.Time); okCreated && tCreated > endEpoch+1e-6 {
		return WorkloadSaturationClassification{Outcome: "out_of_window", PodCount: wlPodCount}
	}

	hasFailedPods := false
	hasPendingPods := false
	succeededPods := 0
	activePodCnt := 0
	for _, p := range pods {
		if p == nil {
			continue
		}
		switch p.Status.Phase {
		case corev1.PodFailed:
			hasFailedPods = true
		case corev1.PodPending:
			hasPendingPods = true
		case corev1.PodSucceeded:
			succeededPods++
			activePodCnt++
		case corev1.PodRunning:
			activePodCnt++
		}
	}
	allPodsSucceeded := len(pods) > 0 && succeededPods == len(pods)
	isSinglePS := len(psSlices) == 1
	var podsByPS map[string][]*corev1.Pod
	ensurePodsByPS := func() {
		if len(pods) > 0 && !isSinglePS && podsByPS == nil {
			podsByPS = partitionTypedPodsByPodSet(pods, psSlices)
		}
	}
	psPodsFor := func(psName string) []*corev1.Pod {
		if isSinglePS {
			return pods
		}
		return podsByPS[psName]
	}

	conds := wl.Status.Conditions
	cFinished := getTypedCondition(conds, "Finished")
	cAdmitted := getTypedCondition(conds, "Admitted")
	cQuota := getTypedCondition(conds, "QuotaReserved")
	cEvicted := getTypedCondition(conds, "Evicted")

	isFinishedTrue := cFinished != nil && cFinished.Status == metav1.ConditionTrue
	finReason := ""
	finMsg := ""
	if cFinished != nil {
		finReason = strings.ToLower(cFinished.Reason)
		finMsg = strings.ToLower(cFinished.Message)
	}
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
		ensurePodsByPS()
		if allTypedPodSetsRecovered(psSlices, pods, podsByPS) {
			isSucceededFinish = true
		}
	}

	isEvictedTrue := cEvicted != nil && cEvicted.Status == metav1.ConditionTrue
	isPreemptedTrue := hasTypedConditionTrue(conds, "Preempted")
	isAdmittedTrue := cAdmitted != nil && cAdmitted.Status == metav1.ConditionTrue
	requeueCnt := 0
	if wl.Status.RequeueState != nil && wl.Status.RequeueState.Count != nil {
		requeueCnt = int(*wl.Status.RequeueState.Count)
	}

	var tAdmit float64
	if isAdmittedTrue {
		if t, ok := timeToEpoch(cAdmitted.LastTransitionTime.Time); ok {
			tAdmit = t
		} else {
			tAdmit = resolveTypedFallbackAdmitEpoch(pods, cQuota, true, wl, startEpoch)
		}
	} else {
		tAdmit = resolveTypedFallbackAdmitEpoch(pods, cQuota, false, wl, startEpoch)
	}
	if requeueCnt > 0 && cEvicted != nil {
		if tEv, ok := timeToEpoch(cEvicted.LastTransitionTime.Time); ok && tEv > tAdmit {
			tAdmit = tEv
		}
	}

	tFinish := endEpoch
	if cFinished != nil {
		if t, ok := timeToEpoch(cFinished.LastTransitionTime.Time); ok {
			tFinish = t
		} else if allPodsSucceeded {
			tFinish = resolveTypedPodsFinishEpoch(pods, endEpoch)
		}
	} else if allPodsSucceeded {
		tFinish = resolveTypedPodsFinishEpoch(pods, endEpoch)
	}

	if isFinishedTrue && (tFinish <= startEpoch || tAdmit >= endEpoch) {
		return WorkloadSaturationClassification{Outcome: "out_of_window", PodCount: wlPodCount}
	}

	allPodsRecovered := false
	if !isFinishedTrue && allPodsSucceeded && !isEvictedTrue && !isPreemptedTrue && !isFailedFinish && tFinish <= evalEndWithTol {
		ensurePodsByPS()
		allPodsRecovered = allTypedPodSetsRecovered(psSlices, pods, podsByPS)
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
		ensurePodsByPS()
		hasMatches := isSinglePS || hasAnyMappedTypedPods(podsByPS)
		unmatchedSuccScale := 1.0
		if len(pods) > 0 && !hasMatches && hasFailedPods && wlPodCount > 0 {
			unmatchedSuccScale = math.Min(1.0, float64(succeededPods)/float64(wlPodCount))
		}
		for _, ps := range psSlices {
			if len(ps.Resources) == 0 {
				continue
			}
			psPods := psPodsFor(ps.Name)
			needPerPod := false
			var distinctSucc []*corev1.Pod
			if ps.PodCount > 0 && len(pods) > 0 && hasMatches && (hasFailedPods || len(psPods) > ps.PodCount) {
				distinctSucc = distinctTypedPodSetPods(psPods, ps.Name, true, phaseSucceededOnly)
				needPerPod = hasFailedPods || len(distinctSucc) > ps.PodCount
			}
			if needPerPod {
				creditTypedPodSetPerPod(ps, distinctSucc, tAdmit, requeueCnt, startEpoch, endEpoch, tFinish, effResSec, fullResSec)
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
				addScaledResSec(effResSec, fullResSec, ps.Resources, dEff, dFull, unmatchedSuccScale)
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
	hasActivePods := len(pods) == 0 || activePodCnt > 0
	if isAdmittedTrue &&
		!isEvictedTrue &&
		!isPreemptedTrue &&
		!isFailedFinish &&
		(!isFinishedTrue || tFinish > evalEndWithTol) &&
		hasActivePods &&
		tAdmit < endEpoch {
		effResSec := make(map[string]float64)
		fullResSec := make(map[string]float64)
		ensurePodsByPS()
		hasMatches := isSinglePS || hasAnyMappedTypedPods(podsByPS)
		unmatchedActiveScale := 1.0
		if len(pods) > 0 && !hasMatches && wlPodCount > 0 {
			unmatchedActiveScale = math.Min(1.0, float64(activePodCnt)/float64(wlPodCount))
		}
		for _, ps := range psSlices {
			if len(ps.Resources) == 0 {
				continue
			}
			psPods := psPodsFor(ps.Name)
			var distinctActive []*corev1.Pod
			if ps.PodCount > 0 && len(pods) > 0 && hasMatches {
				distinctActive = distinctTypedPodSetPods(psPods, ps.Name, true, phaseRunningOrSucceeded)
			}
			onlyStalePreRequeue := false
			if requeueCnt > 0 && !hasFailedPods && !hasPendingPods && len(distinctActive) > 0 && len(distinctActive) < ps.PodCount {
				onlyStalePreRequeue = true
				for _, p := range distinctActive {
					var rs float64
					ok := false
					if p.Status.StartTime != nil {
						rs, ok = timeToEpoch(p.Status.StartTime.Time)
					}
					if !ok {
						rs, ok = podContainerStartEpochTyped(p)
					}
					if !ok || rs >= tAdmit {
						onlyStalePreRequeue = false
						break
					}
				}
			}
			if ps.PodCount > 0 && len(pods) > 0 && hasMatches && !onlyStalePreRequeue {
				creditTypedPodSetPerPod(ps, distinctActive, tAdmit, requeueCnt, startEpoch, endEpoch, endEpoch, effResSec, fullResSec)
			} else {
				dEff, dFull := RunningEffectiveDuration(tAdmit, startEpoch, endEpoch, ps.CfgDurSec)
				addScaledResSec(effResSec, fullResSec, ps.Resources, dEff, dFull, unmatchedActiveScale)
			}
		}
		return WorkloadSaturationClassification{
			Outcome:    "active_at_end",
			PodCount:   wlPodCount,
			EffResSec:  effResSec,
			FullResSec: fullResSec,
		}
	}

	// Case 3: Excluded (interrupted) vs admitted-with-pending-pods vs deactivated vs unadmitted.
	wasInterrupted := isEvictedTrue || isPreemptedTrue || isFailedFinish || hasFailedPods || requeueCnt > 0 ||
		workloadWasPreemptedOrRequeued(wl) || isResubmittedT0PreemptionTyped(wl)
	if !wasInterrupted && !isAdmittedTrue && wl.Spec.Active != nil && !*wl.Spec.Active {
		return WorkloadSaturationClassification{Outcome: "out_of_window", PodCount: wlPodCount}
	}
	outcome := "pending"
	if wasInterrupted {
		outcome = "excluded_interrupted"
	} else if isAdmittedTrue && tAdmit <= endEpoch+1e-6 && !hasActivePods {
		outcome = "admitted_pending_pods"
	}
	return WorkloadSaturationClassification{Outcome: outcome, PodCount: wlPodCount}
}

// ClassifyWorkloadForSaturation classifies one Kueue Workload and computes its per-PodSet
// effective and full-duration resource-seconds over [startEpoch, endEpoch].
func ClassifyWorkloadForSaturation(
	wl map[string]any,
	assocPods []map[string]any,
	startEpoch, endEpoch float64,
) WorkloadSaturationClassification {
	return classifyTypedWorkloadForSaturation(decodeTypedWorkload(wl), decodeTypedPodSlice(assocPods), startEpoch, endEpoch)
}

func resolveTypedPodsFinishEpoch(pods []*corev1.Pod, fallback float64) float64 {
	var maxPodFin float64
	hasPodFin := false
	for _, p := range pods {
		if tf, ok := podTerminatedFinishEpochTyped(p); ok {
			if !hasPodFin || tf > maxPodFin {
				maxPodFin = tf
				hasPodFin = true
			}
		}
	}
	if hasPodFin {
		return maxPodFin
	}
	return fallback
}

func resolveTypedFallbackAdmitEpoch(
	pods []*corev1.Pod,
	cQuota *metav1.Condition,
	isAdmittedTrue bool,
	wl *kueuev1beta2.Workload,
	startEpoch float64,
) float64 {
	var minPodStart float64
	hasPodStart := false
	for _, p := range pods {
		if p == nil || p.Status.Phase == corev1.PodFailed || p.Status.StartTime == nil {
			continue
		}
		if t, ok := timeToEpoch(p.Status.StartTime.Time); ok {
			if !hasPodStart || t < minPodStart {
				minPodStart = t
				hasPodStart = true
			}
		}
	}
	if hasPodStart {
		return minPodStart
	}
	if isAdmittedTrue && cQuota != nil {
		if t, ok := timeToEpoch(cQuota.LastTransitionTime.Time); ok {
			return t
		}
	}
	if wl != nil {
		if t, ok := timeToEpoch(wl.CreationTimestamp.Time); ok {
			return t
		}
	}
	return startEpoch
}

func accumulateTypedKueueWorkloads(
	acc *SaturationAccumulator,
	workloads []kueuev1beta2.Workload,
	podsByWLKey map[NamespacedKey][]*corev1.Pod,
	podsByPodName map[NamespacedKey][]*corev1.Pod,
	startEpoch, endEpoch float64,
) {
	for _, wl := range iterDeduplicatedTypedWorkloads(workloads) {
		wlNS := defaultNamespace(wl.Namespace)
		wlName := wl.Name

		var rawAssoc []*corev1.Pod
		rawAssoc = append(rawAssoc, podsByWLKey[NamespacedKey{Namespace: wlNS, Name: wlName}]...)
		for _, oref := range wl.OwnerReferences {
			if oref.Name == "" {
				continue
			}
			key := NamespacedKey{Namespace: wlNS, Name: oref.Name}
			if oref.Kind == "Pod" && podsByPodName != nil {
				rawAssoc = append(rawAssoc, podsByPodName[key]...)
			} else {
				rawAssoc = append(rawAssoc, podsByWLKey[key]...)
			}
		}
		if len(wl.OwnerReferences) == 0 && len(rawAssoc) == 0 && podsByPodName != nil {
			rawAssoc = append(rawAssoc, podsByPodName[NamespacedKey{Namespace: wlNS, Name: wlName}]...)
		}

		seenPodIDs := make(map[string]struct{}, len(rawAssoc))
		assocPods := make([]*corev1.Pod, 0, len(rawAssoc))
		for _, p := range rawAssoc {
			if p == nil {
				continue
			}
			pid := string(p.UID)
			if pid == "" {
				pid = p.Name
			}
			if pid == "" {
				pid = fmt.Sprintf("__ptr_%p", p)
			}
			if _, dup := seenPodIDs[pid]; !dup {
				seenPodIDs[pid] = struct{}{}
				assocPods = append(assocPods, p)
			}
		}

		res := classifyTypedWorkloadForSaturation(wl, assocPods, startEpoch, endEpoch)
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

func accumulateTypedInfraPods(acc *SaturationAccumulator, infraPods []*corev1.Pod, startEpoch, endEpoch float64) {
	if _, ok := validEvalWindow(startEpoch, endEpoch); !ok {
		return
	}
	for _, pod := range infraPods {
		if pod == nil {
			continue
		}
		if defaultNamespace(pod.Namespace) != schema.ChamberInfraNamespace {
			continue
		}
		perPodRes := schema.ExtractTypedPodResources(pod, false)
		if len(perPodRes) == 0 {
			continue
		}
		perPodRes["pods"] = 1.0
		var cfgDur *float64
		if !isTrueStr(pod.Annotations[AnnInfiniteDuration]) {
			if d, ok := parsePositiveDurationAnnotationStr(pod.Annotations, AnnPodExecTime); ok {
				cfgDur = &d
			}
		}
		tStart := startEpoch
		if pod.Status.StartTime != nil {
			if t, ok := timeToEpoch(pod.Status.StartTime.Time); ok {
				tStart = t
			}
		} else if t, ok := timeToEpoch(pod.CreationTimestamp.Time); ok {
			tStart = t
		}
		tPodFin, hasPodFin := podTerminatedFinishEpochTyped(pod)

		switch pod.Status.Phase {
		case corev1.PodSucceeded:
			if (hasPodFin && tPodFin <= startEpoch) || tStart >= endEpoch {
				continue
			}
			acc.CntInfraCompleted++
			tPFin := endEpoch
			if hasPodFin {
				tPFin = tPodFin
			}
			dEff, dFull := CompletedEffectiveDuration(tStart, tPFin, startEpoch, endEpoch, cfgDur)
			addScaledResSec(acc.EffResSecCompleted, acc.FullDurResSecQual, perPodRes, dEff, dFull, 1.0)
		case corev1.PodRunning:
			if tStart >= endEpoch {
				continue
			}
			acc.CntInfraActive++
			dEff, dFull := RunningEffectiveDuration(tStart, startEpoch, endEpoch, cfgDur)
			addScaledResSec(acc.EffResSecActive, acc.FullDurResSecQual, perPodRes, dEff, dFull, 1.0)
		}
	}
}
