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
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var (
	succeededFinishReasons = map[string]bool{
		"succeeded": true,
	}
	succeededFinishMsgTokens = []string{
		"successfully",
		"succeeded",
		"completed",
	}
	phaseSucceededOnly = map[corev1.PodPhase]bool{
		corev1.PodSucceeded: true,
	}
	phaseRunningOrSucceeded = map[corev1.PodPhase]bool{
		corev1.PodRunning:   true,
		corev1.PodSucceeded: true,
	}
)

// IsFailedFinishCondition returns true when a Kueue Finished=True condition indicates failure rather than success.
func IsFailedFinishCondition(finReason, finMsg string) bool {
	return schema.IsFailedFinishCondition(finReason, finMsg)
}

func podMatchesPodSetTyped(pod *corev1.Pod, psName string) bool {
	if psName == "" || pod == nil {
		return false
	}
	pLabels := pod.Labels
	pAnns := pod.Annotations

	for _, cand := range []string{
		pAnns["kueue.x-k8s.io/role-hash"],
		pLabels["jobset.sigs.k8s.io/replicatedjob-name"],
		pAnns["jobset.sigs.k8s.io/replicatedjob-name"],
		pLabels["kueue.x-k8s.io/podset"],
		pAnns["kueue.x-k8s.io/podset"],
		pLabels["ray.io/group"],
	} {
		if psName == cand {
			return true
		}
	}
	if psName == "head" &&
		(pLabels["ray.io/node-type"] == "head" || pLabels["ray.io/group"] == "headgroup") {
		return true
	}
	if rawIdx, exists := pLabels["leaderworkerset.sigs.k8s.io/worker-index"]; exists {
		idxStr := strings.TrimSpace(rawIdx)
		if psName == "leader" && idxStr == "0" {
			return true
		}
		if psName == "worker" && idxStr != "" && idxStr != "0" {
			return true
		}
	}
	kfReplica := strings.TrimSpace(pLabels["training.kubeflow.org/replica-type"])
	if kfReplica == "" {
		kfReplica = strings.TrimSpace(pLabels["kubeflow.org/replica-type"])
	}
	if kfReplica == "" {
		kfReplica = strings.TrimSpace(pAnns["training.kubeflow.org/replica-type"])
	}
	return kfReplica != "" && strings.EqualFold(kfReplica, psName)
}

type podPrefKey struct {
	isSucceeded      int
	isNotTerminating int
	startEpoch       float64
	createdEpoch     float64
	uidOrName        string
}

func (a podPrefKey) compare(b podPrefKey) int {
	return cmp.Or(
		cmp.Compare(a.isSucceeded, b.isSucceeded),
		cmp.Compare(a.isNotTerminating, b.isNotTerminating),
		cmp.Compare(a.startEpoch, b.startEpoch),
		cmp.Compare(a.createdEpoch, b.createdEpoch),
		cmp.Compare(a.uidOrName, b.uidOrName),
	)
}

func podDedupPreferenceKeyTyped(pod *corev1.Pod) podPrefKey {
	isSucceeded := 0
	if pod.Status.Phase == corev1.PodSucceeded {
		isSucceeded = 1
	}
	isNotTerminating := 1
	if pod.DeletionTimestamp != nil && !pod.DeletionTimestamp.IsZero() {
		isNotTerminating = 0
	}
	startEp := -1.0
	if pod.Status.StartTime != nil {
		if t, ok := timeToEpoch(pod.Status.StartTime.Time); ok {
			startEp = t
		}
	}
	createdEp := -1.0
	if t, ok := timeToEpoch(pod.CreationTimestamp.Time); ok {
		createdEp = t
	}
	uidOrName := string(pod.UID)
	if uidOrName == "" {
		uidOrName = pod.Name
	}
	return podPrefKey{
		isSucceeded:      isSucceeded,
		isNotTerminating: isNotTerminating,
		startEpoch:       startEp,
		createdEpoch:     createdEp,
		uidOrName:        uidOrName,
	}
}

func distinctTypedPodSetPods(
	assocPods []*corev1.Pod,
	psName string,
	isSinglePodSet bool,
	allowedPhases map[corev1.PodPhase]bool,
) []*corev1.Pod {
	type dedupEntry struct {
		hasRank bool
		rank    podPrefKey
		pod     *corev1.Pod
	}
	byKey := make(map[string]dedupEntry)
	var keyOrder []string

	for _, pod := range assocPods {
		if pod == nil {
			continue
		}
		if !allowedPhases[pod.Status.Phase] {
			continue
		}
		if !isSinglePodSet && !podMatchesPodSetTyped(pod, psName) {
			continue
		}
		pLabels := pod.Labels
		pAnns := pod.Annotations

		compIdx, hasComp := pLabels[LabelJobCompletionIndex]
		if !hasComp && pAnns != nil {
			compIdx, hasComp = pAnns[LabelJobCompletionIndex]
		}
		pgIdx, hasPG := pLabels[LabelPodGroupPodIndex]
		if !hasPG && pAnns != nil {
			pgIdx, hasPG = pAnns[LabelPodGroupPodIndex]
		}

		var key string
		if hasComp {
			rjName := pLabels["jobset.sigs.k8s.io/replicatedjob-name"]
			if rjName == "" {
				rjName = pAnns["jobset.sigs.k8s.io/replicatedjob-name"]
			}
			jobKey := pLabels["jobset.sigs.k8s.io/job-index"]
			if jobKey == "" {
				jobKey = pLabels["batch.kubernetes.io/job-name"]
			}
			key = "idx\x00" + rjName + "\x00" + jobKey + "\x00" + compIdx
		} else if hasPG {
			roleHash := pAnns["kueue.x-k8s.io/role-hash"]
			if roleHash == "" {
				roleHash = psName
			}
			key = "pg_idx\x00" + roleHash + "\x00" + pgIdx
		} else {
			pid := string(pod.UID)
			if pid == "" {
				pid = pod.Name
			}
			if pid == "" {
				pid = fmt.Sprintf("__ptr_%p", pod)
			}
			key = "pod\x00" + pid
		}

		prev, exists := byKey[key]
		if !exists {
			byKey[key] = dedupEntry{pod: pod}
			keyOrder = append(keyOrder, key)
			continue
		}
		prevRank := prev.rank
		if !prev.hasRank {
			prevRank = podDedupPreferenceKeyTyped(prev.pod)
		}
		candRank := podDedupPreferenceKeyTyped(pod)
		if candRank.compare(prevRank) > 0 {
			byKey[key] = dedupEntry{hasRank: true, rank: candRank, pod: pod}
		} else if !prev.hasRank {
			byKey[key] = dedupEntry{hasRank: true, rank: prevRank, pod: prev.pod}
		}
	}

	out := make([]*corev1.Pod, 0, len(keyOrder))
	for _, k := range keyOrder {
		out = append(out, byKey[k].pod)
	}
	return out
}

func podTerminatedFinishEpochTyped(pod *corev1.Pod) (float64, bool) {
	if pod == nil {
		return 0, false
	}
	var maxFin float64
	hasFin := false
	for i := range pod.Status.ContainerStatuses {
		term := pod.Status.ContainerStatuses[i].State.Terminated
		if term == nil {
			continue
		}
		if t, ok := timeToEpoch(term.FinishedAt.Time); ok {
			if !hasFin || t > maxFin {
				maxFin = t
				hasFin = true
			}
		}
	}
	if hasFin {
		return maxFin, true
	}
	if pod.DeletionTimestamp != nil {
		return timeToEpoch(pod.DeletionTimestamp.Time)
	}
	return 0, false
}

func podContainerStartEpochTyped(pod *corev1.Pod) (float64, bool) {
	if pod == nil {
		return 0, false
	}
	var minStart float64
	hasStart := false
	for i := range pod.Status.ContainerStatuses {
		st := pod.Status.ContainerStatuses[i].State
		if st.Running != nil {
			if t, ok := timeToEpoch(st.Running.StartedAt.Time); ok {
				if !hasStart || t < minStart {
					minStart = t
					hasStart = true
				}
			}
		}
		if st.Terminated != nil {
			if t, ok := timeToEpoch(st.Terminated.StartedAt.Time); ok {
				if !hasStart || t < minStart {
					minStart = t
					hasStart = true
				}
			}
		}
	}
	return minStart, hasStart
}

func resolveTypedPodStartEpoch(pod *corev1.Pod, tAdmit float64, requeueCnt int) float64 {
	var podStartRaw float64
	ok := false
	if pod != nil && pod.Status.StartTime != nil {
		podStartRaw, ok = timeToEpoch(pod.Status.StartTime.Time)
	}
	if !ok {
		podStartRaw, ok = podContainerStartEpochTyped(pod)
	}
	var podStart float64
	if ok {
		podStart = podStartRaw
	} else {
		// Never fall back to pre-admission creationTimestamp (which includes scheduling-gate queue wait).
		if pod != nil {
			if podCreated, hasCreated := timeToEpoch(pod.CreationTimestamp.Time); hasCreated {
				podStart = math.Max(tAdmit, podCreated)
			} else {
				podStart = tAdmit
			}
		} else {
			podStart = tAdmit
		}
	}
	if requeueCnt > 0 && podStart < tAdmit {
		podStart = tAdmit
	}
	return podStart
}

func capTypedPodSetPodsForCredit(ps PodSetSlice, distinctPods []*corev1.Pod) []*corev1.Pod {
	if ps.PodCount <= 0 || len(distinctPods) <= ps.PodCount {
		return distinctPods
	}
	var runningPods []*corev1.Pod
	var succPods []*corev1.Pod
	for _, pod := range distinctPods {
		switch pod.Status.Phase {
		case corev1.PodRunning:
			runningPods = append(runningPods, pod)
		case corev1.PodSucceeded:
			succPods = append(succPods, pod)
		}
	}
	if len(runningPods) > ps.PodCount {
		slices.SortStableFunc(runningPods, func(a, b *corev1.Pod) int {
			return podDedupPreferenceKeyTyped(b).compare(podDedupPreferenceKeyTyped(a))
		})
		runningPods = runningPods[:ps.PodCount]
	}
	return append(succPods, runningPods...)
}

func creditTypedPodSetPerPod(
	ps PodSetSlice,
	distinctPods []*corev1.Pod,
	tAdmit float64,
	requeueCnt int,
	startEpoch, endEpoch, defaultFinishEpoch float64,
	effResSec, fullResSec map[string]float64,
) {
	if ps.PodCount <= 0 || len(ps.Resources) == 0 || len(distinctPods) == 0 {
		return
	}
	bounded := capTypedPodSetPodsForCredit(ps, distinctPods)
	perPodRes := make(map[string]float64, len(ps.Resources))
	for rk, rv := range ps.Resources {
		perPodRes[rk] = rv / float64(ps.PodCount)
	}
	for _, pod := range bounded {
		podStart := resolveTypedPodStartEpoch(pod, tAdmit, requeueCnt)
		var dEffPod, dFullPod float64
		switch pod.Status.Phase {
		case corev1.PodSucceeded:
			tPFin := defaultFinishEpoch
			if podFin, ok := podTerminatedFinishEpochTyped(pod); ok {
				tPFin = podFin
			}
			if tPFin <= startEpoch || podStart >= endEpoch || podStart > tPFin || (requeueCnt > 0 && tPFin <= tAdmit) {
				continue
			}
			dEffPod, dFullPod = CompletedEffectiveDuration(podStart, tPFin, startEpoch, endEpoch, ps.CfgDurSec)
		case corev1.PodRunning:
			if podStart >= endEpoch {
				continue
			}
			dEffPod, dFullPod = RunningEffectiveDuration(podStart, startEpoch, endEpoch, ps.CfgDurSec)
		default:
			continue
		}
		for rk, rAmt := range perPodRes {
			effResSec[rk] += rAmt * dEffPod
			fullResSec[rk] += rAmt * dFullPod
		}
	}
}

func partitionTypedPodsByPodSet(pods []*corev1.Pod, psSlices []PodSetSlice) map[string][]*corev1.Pod {
	byPS := make(map[string][]*corev1.Pod, len(psSlices))
	for _, ps := range psSlices {
		byPS[ps.Name] = nil
	}
	for _, pod := range pods {
		if pod == nil {
			continue
		}
		for _, ps := range psSlices {
			if podMatchesPodSetTyped(pod, ps.Name) {
				byPS[ps.Name] = append(byPS[ps.Name], pod)
				break
			}
		}
	}
	return byPS
}

func hasAnyMappedTypedPods(m map[string][]*corev1.Pod) bool {
	for _, v := range m {
		if len(v) > 0 {
			return true
		}
	}
	return false
}

func isResubmittedT0PreemptionTyped(wl *kueuev1beta2.Workload) bool {
	if wl == nil {
		return false
	}
	if isTrueStr(wl.Annotations[AnnPreemptedT0Resubmit]) {
		return true
	}
	for i := range wl.Spec.PodSets {
		if isTrueStr(wl.Spec.PodSets[i].Template.Annotations[AnnPreemptedT0Resubmit]) {
			return true
		}
	}
	return false
}

func allTypedPodSetsRecovered(psSlices []PodSetSlice, pods []*corev1.Pod, podsByPS map[string][]*corev1.Pod) bool {
	isSinglePS := len(psSlices) == 1
	hasMatches := isSinglePS || hasAnyMappedTypedPods(podsByPS)
	if !hasMatches {
		totalReq := 0
		for _, s := range psSlices {
			totalReq += s.PodCount
		}
		totalSucc := 0
		for _, p := range pods {
			if p != nil && p.Status.Phase == corev1.PodSucceeded {
				totalSucc++
			}
		}
		return totalReq > 0 && totalSucc >= totalReq
	}
	anyNonEmpty := false
	for _, ps := range psSlices {
		if ps.PodCount <= 0 {
			continue
		}
		anyNonEmpty = true
		psPods := pods
		if !isSinglePS {
			psPods = podsByPS[ps.Name]
		}
		distinctSucc := distinctTypedPodSetPods(psPods, ps.Name, true, phaseSucceededOnly)
		if len(distinctSucc) < ps.PodCount {
			return false
		}
	}
	return anyNonEmpty
}
