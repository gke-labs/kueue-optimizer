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
)

// IsFailedFinishCondition returns true when a Kueue Finished=True condition indicates failure rather than success.
func IsFailedFinishCondition(finReason, finMsg string) bool {
	return schema.IsFailedFinishCondition(finReason, finMsg)
}

func podMatchesPodSet(pod map[string]any, psName string) bool {
	if psName == "" || pod == nil {
		return false
	}
	pLabels := schema.MetaLabels(pod)
	pAnns := schema.MetaAnnotations(pod)

	for _, cand := range []string{
		schema.AnyToString(pAnns["kueue.x-k8s.io/role-hash"]),
		schema.AnyToString(pLabels["jobset.sigs.k8s.io/replicatedjob-name"]),
		schema.AnyToString(pAnns["jobset.sigs.k8s.io/replicatedjob-name"]),
		schema.AnyToString(pLabels["kueue.x-k8s.io/podset"]),
		schema.AnyToString(pAnns["kueue.x-k8s.io/podset"]),
		schema.AnyToString(pLabels["ray.io/group"]),
	} {
		if psName == cand {
			return true
		}
	}
	if psName == "head" &&
		(schema.AnyToString(pLabels["ray.io/node-type"]) == "head" || schema.AnyToString(pLabels["ray.io/group"]) == "headgroup") {
		return true
	}
	if rawIdx, exists := pLabels["leaderworkerset.sigs.k8s.io/worker-index"]; exists && rawIdx != nil {
		idxStr := strings.TrimSpace(schema.AnyToString(rawIdx))
		if psName == "leader" && idxStr == "0" {
			return true
		}
		if psName == "worker" && idxStr != "" && idxStr != "0" {
			return true
		}
	}
	kfReplica := strings.TrimSpace(schema.AnyToString(pLabels["training.kubeflow.org/replica-type"]))
	if kfReplica == "" {
		kfReplica = strings.TrimSpace(schema.AnyToString(pLabels["kubeflow.org/replica-type"]))
	}
	if kfReplica == "" {
		kfReplica = strings.TrimSpace(schema.AnyToString(pAnns["training.kubeflow.org/replica-type"]))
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

func podDedupPreferenceKey(pod map[string]any) podPrefKey {
	pMeta := schema.AsMap(pod["metadata"])
	pStatus := schema.AsMap(pod["status"])
	isSucceeded := 0
	if schema.AnyToString(pStatus["phase"]) == "Succeeded" {
		isSucceeded = 1
	}
	isNotTerminating := 1
	if pMeta["deletionTimestamp"] != nil && schema.AnyToString(pMeta["deletionTimestamp"]) != "" {
		isNotTerminating = 0
	}
	startEp := -1.0
	if t, ok := parseRFC3339Opt(pStatus["startTime"]); ok {
		startEp = t
	}
	createdEp := -1.0
	if t, ok := parseRFC3339Opt(pMeta["creationTimestamp"]); ok {
		createdEp = t
	}
	uidOrName := schema.AnyToString(pMeta["uid"])
	if uidOrName == "" {
		uidOrName = schema.AnyToString(pMeta["name"])
	}
	return podPrefKey{
		isSucceeded:      isSucceeded,
		isNotTerminating: isNotTerminating,
		startEpoch:       startEp,
		createdEpoch:     createdEp,
		uidOrName:        uidOrName,
	}
}

func distinctPodSetPods(
	assocPods []map[string]any,
	psName string,
	isSinglePodSet bool,
	allowedPhases map[string]bool,
) []map[string]any {
	type dedupEntry struct {
		hasRank bool
		rank    podPrefKey
		pod     map[string]any
	}
	byKey := make(map[string]dedupEntry)
	var keyOrder []string

	for idx, pod := range assocPods {
		if pod == nil {
			continue
		}
		phase := schema.AnyToString(schema.AsMap(pod["status"])["phase"])
		if !allowedPhases[phase] {
			continue
		}
		if !isSinglePodSet && !podMatchesPodSet(pod, psName) {
			continue
		}
		pMeta := schema.AsMap(pod["metadata"])
		pLabels := schema.AsMap(pMeta["labels"])
		pAnns := schema.AsMap(pMeta["annotations"])

		compIdx, hasComp := nonNilVal(pLabels, LabelJobCompletionIndex)
		if !hasComp {
			compIdx, hasComp = nonNilVal(pAnns, LabelJobCompletionIndex)
		}
		pgIdx, hasPG := nonNilVal(pLabels, LabelPodGroupPodIndex)
		if !hasPG {
			pgIdx, hasPG = nonNilVal(pAnns, LabelPodGroupPodIndex)
		}

		var key string
		if hasComp {
			rjName := schema.AnyToString(pLabels["jobset.sigs.k8s.io/replicatedjob-name"])
			if rjName == "" {
				rjName = schema.AnyToString(pAnns["jobset.sigs.k8s.io/replicatedjob-name"])
			}
			jobKey := schema.AnyToString(pLabels["jobset.sigs.k8s.io/job-index"])
			if jobKey == "" {
				jobKey = schema.AnyToString(pLabels["batch.kubernetes.io/job-name"])
			}
			key = "idx\x00" + rjName + "\x00" + jobKey + "\x00" + schema.AnyToString(compIdx)
		} else if hasPG {
			roleHash := schema.AnyToString(pAnns["kueue.x-k8s.io/role-hash"])
			if roleHash == "" {
				roleHash = psName
			}
			key = "pg_idx\x00" + roleHash + "\x00" + schema.AnyToString(pgIdx)
		} else {
			pid := schema.AnyToString(pMeta["uid"])
			if pid == "" {
				pid = schema.AnyToString(pMeta["name"])
			}
			if pid == "" {
				pid = fmt.Sprintf("anon-%d", idx)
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
			prevRank = podDedupPreferenceKey(prev.pod)
		}
		candRank := podDedupPreferenceKey(pod)
		if candRank.compare(prevRank) > 0 {
			byKey[key] = dedupEntry{hasRank: true, rank: candRank, pod: pod}
		} else if !prev.hasRank {
			byKey[key] = dedupEntry{hasRank: true, rank: prevRank, pod: prev.pod}
		}
	}

	out := make([]map[string]any, 0, len(keyOrder))
	for _, k := range keyOrder {
		out = append(out, byKey[k].pod)
	}
	return out
}

func podTerminatedFinishEpoch(pod map[string]any) (float64, bool) {
	pMeta := schema.AsMap(pod["metadata"])
	pStatus := schema.AsMap(pod["status"])
	var maxFin float64
	hasFin := false
	for _, cs := range schema.SliceOfMaps(pStatus["containerStatuses"]) {
		term := schema.AsMap(schema.AsMap(cs["state"])["terminated"])
		if t, ok := parseRFC3339Opt(term["finishedAt"]); ok {
			if !hasFin || t > maxFin {
				maxFin = t
				hasFin = true
			}
		}
	}
	if hasFin {
		return maxFin, true
	}
	return parseRFC3339Opt(pMeta["deletionTimestamp"])
}

func podContainerStartEpoch(pStatus map[string]any) (float64, bool) {
	var minStart float64
	hasStart := false
	for _, cs := range schema.SliceOfMaps(pStatus["containerStatuses"]) {
		state := schema.AsMap(cs["state"])
		for _, phaseKey := range []string{"running", "terminated"} {
			if t, ok := parseRFC3339Opt(schema.AsMap(state[phaseKey])["startedAt"]); ok {
				if !hasStart || t < minStart {
					minStart = t
					hasStart = true
				}
			}
		}
	}
	return minStart, hasStart
}

func resolvePodStartEpoch(pod map[string]any, tAdmit float64, requeueCnt int) float64 {
	pMeta := schema.AsMap(pod["metadata"])
	pStatus := schema.AsMap(pod["status"])
	podStartRaw, ok := parseRFC3339Opt(pStatus["startTime"])
	if !ok {
		podStartRaw, ok = podContainerStartEpoch(pStatus)
	}
	var podStart float64
	if ok {
		podStart = podStartRaw
	} else {
		// Never fall back to pre-admission creationTimestamp (which includes scheduling-gate queue wait).
		if podCreated, hasCreated := parseRFC3339Opt(pMeta["creationTimestamp"]); hasCreated {
			podStart = math.Max(tAdmit, podCreated)
		} else {
			podStart = tAdmit
		}
	}
	if requeueCnt > 0 && podStart < tAdmit {
		podStart = tAdmit
	}
	return podStart
}

func capPodSetPodsForCredit(ps PodSetSlice, distinctPods []map[string]any) []map[string]any {
	if ps.PodCount <= 0 || len(distinctPods) <= ps.PodCount {
		return distinctPods
	}
	var runningPods []map[string]any
	var succPods []map[string]any
	for _, pod := range distinctPods {
		switch schema.AnyToString(schema.AsMap(pod["status"])["phase"]) {
		case "Running":
			runningPods = append(runningPods, pod)
		case "Succeeded":
			succPods = append(succPods, pod)
		}
	}
	if len(runningPods) > ps.PodCount {
		slices.SortStableFunc(runningPods, func(a, b map[string]any) int {
			return podDedupPreferenceKey(b).compare(podDedupPreferenceKey(a))
		})
		runningPods = runningPods[:ps.PodCount]
	}
	return append(succPods, runningPods...)
}

func creditPodSetPerPod(
	ps PodSetSlice,
	distinctPods []map[string]any,
	tAdmit float64,
	requeueCnt int,
	startEpoch, endEpoch, defaultFinishEpoch float64,
	effResSec, fullResSec map[string]float64,
) {
	if ps.PodCount <= 0 || len(ps.Resources) == 0 || len(distinctPods) == 0 {
		return
	}
	bounded := capPodSetPodsForCredit(ps, distinctPods)
	perPodRes := make(map[string]float64, len(ps.Resources))
	for rk, rv := range ps.Resources {
		perPodRes[rk] = rv / float64(ps.PodCount)
	}
	for _, pod := range bounded {
		phase := schema.AnyToString(schema.AsMap(pod["status"])["phase"])
		podStart := resolvePodStartEpoch(pod, tAdmit, requeueCnt)
		var dEffPod, dFullPod float64
		switch phase {
		case "Succeeded":
			tPFin := defaultFinishEpoch
			if podFin, ok := podTerminatedFinishEpoch(pod); ok {
				tPFin = podFin
			}
			if tPFin <= startEpoch || podStart >= endEpoch || podStart > tPFin || (requeueCnt > 0 && tPFin <= tAdmit) {
				continue
			}
			dEffPod, dFullPod = CompletedEffectiveDuration(podStart, tPFin, startEpoch, endEpoch, ps.CfgDurSec)
		case "Running":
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

func partitionPodsByPodSet(pods []map[string]any, psSlices []PodSetSlice) map[string][]map[string]any {
	byPS := make(map[string][]map[string]any, len(psSlices))
	for _, ps := range psSlices {
		byPS[ps.Name] = nil
	}
	for _, pod := range pods {
		if pod == nil {
			continue
		}
		for _, ps := range psSlices {
			if podMatchesPodSet(pod, ps.Name) {
				byPS[ps.Name] = append(byPS[ps.Name], pod)
				break
			}
		}
	}
	return byPS
}

func hasAnyMappedPods(m map[string][]map[string]any) bool {
	for _, v := range m {
		if len(v) > 0 {
			return true
		}
	}
	return false
}

func isResubmittedT0Preemption(wl, meta map[string]any) bool {
	if isTrueString(schema.AsMap(meta["annotations"])[AnnPreemptedT0Resubmit]) {
		return true
	}
	for _, ps := range schema.SliceOfMaps(schema.AsMap(wl["spec"])["podSets"]) {
		tplAnns := schema.MetaAnnotations(schema.AsMap(ps["template"]))
		if isTrueString(tplAnns[AnnPreemptedT0Resubmit]) {
			return true
		}
	}
	return false
}

var (
	phaseSucceededOnly      = map[string]bool{"Succeeded": true}
	phaseRunningOrSucceeded = map[string]bool{"Running": true, "Succeeded": true}
)

func allPodSetsRecovered(psSlices []PodSetSlice, pods []map[string]any, podsByPS map[string][]map[string]any) bool {
	isSinglePS := len(psSlices) == 1
	hasMatches := isSinglePS || hasAnyMappedPods(podsByPS)
	if !hasMatches {
		totalReq := 0
		for _, s := range psSlices {
			totalReq += s.PodCount
		}
		totalSucc := 0
		for _, p := range pods {
			if schema.AnyToString(schema.AsMap(p["status"])["phase"]) == "Succeeded" {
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
		distinctSucc := distinctPodSetPods(psPods, ps.Name, true, phaseSucceededOnly)
		if len(distinctSucc) < ps.PodCount {
			return false
		}
	}
	return anyNonEmpty
}
