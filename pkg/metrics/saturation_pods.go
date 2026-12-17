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
	"regexp"
	"sort"
	"strings"
)

var (
	failedFinishTokens = []string{
		"failed",
		"failure",
		"error",
		"timeout",
		"ownernotfound",
		"outofsync",
		"backofflimitexceeded",
		"backoff limit",
		"deadlineexceeded",
		"deadline",
		"exceeded",
		"cancel",
		"abort",
		"podfailurepolicy",
		"pods succeeded: 0/",
	}
	succeededFinishReasons = map[string]bool{
		"succeeded": true,
	}
	succeededFinishMsgTokens = []string{
		"successfully",
		"succeeded",
		"completed",
	}
	zeroFailedMsgRe   = regexp.MustCompile(`\b0\s+failed\b|\bfailed\s*[:=]\s*0\b`)
	failedFinishMsgRe = []*regexp.Regexp{
		regexp.MustCompile(`\bfailed\b`),
		regexp.MustCompile(`\bfailure\b`),
		regexp.MustCompile(`\berror(?:s|ed)?\b`),
		regexp.MustCompile(`\btimeout\b`),
		regexp.MustCompile(`\bownernotfound\b`),
		regexp.MustCompile(`\boutofsync\b`),
		regexp.MustCompile(`\bbackofflimitexceeded\b`),
		regexp.MustCompile(`\bbackoff\s+limit\b`),
		regexp.MustCompile(`\bdeadlineexceeded\b`),
		regexp.MustCompile(`\bdeadline\b`),
		regexp.MustCompile(`\bexceeded\b`),
		regexp.MustCompile(`\bcancel`),
		regexp.MustCompile(`\babort`),
		regexp.MustCompile(`\bpodfailurepolicy\b`),
	}
)

// IsFailedFinishCondition returns true when a Kueue Finished=True condition indicates failure rather than success.
func IsFailedFinishCondition(finReason, finMsg string) bool {
	reason := strings.ToLower(strings.TrimSpace(finReason))
	msg := strings.ToLower(strings.TrimSpace(finMsg))
	if succeededFinishReasons[reason] {
		return strings.Contains(msg, "pods succeeded: 0/")
	}
	for _, tok := range failedFinishTokens {
		if strings.Contains(reason, tok) {
			return true
		}
	}
	if msg == "" {
		return false
	}
	cleanMsg := zeroFailedMsgRe.ReplaceAllString(msg, "")
	if strings.Contains(cleanMsg, "pods succeeded: 0/") {
		return true
	}
	for _, rx := range failedFinishMsgRe {
		if rx.MatchString(cleanMsg) {
			return true
		}
	}
	return false
}

func podMatchesPodSet(pod map[string]any, psName string) bool {
	if psName == "" || pod == nil {
		return false
	}
	pMeta := asMap(pod["metadata"])
	pLabels := asMap(pMeta["labels"])
	pAnns := asMap(pMeta["annotations"])

	for _, cand := range []string{
		asString(pAnns["kueue.x-k8s.io/role-hash"]),
		asString(pLabels["jobset.sigs.k8s.io/replicatedjob-name"]),
		asString(pAnns["jobset.sigs.k8s.io/replicatedjob-name"]),
		asString(pLabels["kueue.x-k8s.io/podset"]),
		asString(pAnns["kueue.x-k8s.io/podset"]),
		asString(pLabels["ray.io/group"]),
	} {
		if psName == cand {
			return true
		}
	}
	if psName == "head" &&
		(asString(pLabels["ray.io/node-type"]) == "head" || asString(pLabels["ray.io/group"]) == "headgroup") {
		return true
	}
	if rawIdx, exists := pLabels["leaderworkerset.sigs.k8s.io/worker-index"]; exists && rawIdx != nil {
		idxStr := strings.TrimSpace(asString(rawIdx))
		if psName == "leader" && idxStr == "0" {
			return true
		}
		if psName == "worker" && idxStr != "" && idxStr != "0" {
			return true
		}
	}
	kfReplica := strings.TrimSpace(asString(pLabels["training.kubeflow.org/replica-type"]))
	if kfReplica == "" {
		kfReplica = strings.TrimSpace(asString(pLabels["kubeflow.org/replica-type"]))
	}
	if kfReplica == "" {
		kfReplica = strings.TrimSpace(asString(pAnns["training.kubeflow.org/replica-type"]))
	}
	if kfReplica != "" && strings.EqualFold(kfReplica, psName) {
		return true
	}
	return false
}

type podPrefKey struct {
	isSucceeded      int
	isNotTerminating int
	startEpoch       float64
	createdEpoch     float64
	uidOrName        string
}

func (a podPrefKey) greaterThan(b podPrefKey) bool {
	if a.isSucceeded != b.isSucceeded {
		return a.isSucceeded > b.isSucceeded
	}
	if a.isNotTerminating != b.isNotTerminating {
		return a.isNotTerminating > b.isNotTerminating
	}
	if a.startEpoch != b.startEpoch {
		return a.startEpoch > b.startEpoch
	}
	if a.createdEpoch != b.createdEpoch {
		return a.createdEpoch > b.createdEpoch
	}
	return a.uidOrName > b.uidOrName
}

func podDedupPreferenceKey(pod map[string]any) podPrefKey {
	pMeta := asMap(pod["metadata"])
	pStatus := asMap(pod["status"])
	isSucceeded := 0
	if asString(pStatus["phase"]) == "Succeeded" {
		isSucceeded = 1
	}
	isNotTerminating := 1
	if pMeta["deletionTimestamp"] != nil && asString(pMeta["deletionTimestamp"]) != "" {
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
	uidOrName := asString(pMeta["uid"])
	if uidOrName == "" {
		uidOrName = asString(pMeta["name"])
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
		phase := asString(asMap(pod["status"])["phase"])
		if !allowedPhases[phase] {
			continue
		}
		if !isSinglePodSet && !podMatchesPodSet(pod, psName) {
			continue
		}
		pMeta := asMap(pod["metadata"])
		pLabels := asMap(pMeta["labels"])
		pAnns := asMap(pMeta["annotations"])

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
			rjName := asString(pLabels["jobset.sigs.k8s.io/replicatedjob-name"])
			if rjName == "" {
				rjName = asString(pAnns["jobset.sigs.k8s.io/replicatedjob-name"])
			}
			jobKey := asString(pLabels["jobset.sigs.k8s.io/job-index"])
			if jobKey == "" {
				jobKey = asString(pLabels["batch.kubernetes.io/job-name"])
			}
			key = "idx\x00" + rjName + "\x00" + jobKey + "\x00" + asString(compIdx)
		} else if hasPG {
			roleHash := asString(pAnns["kueue.x-k8s.io/role-hash"])
			if roleHash == "" {
				roleHash = psName
			}
			key = "pg_idx\x00" + roleHash + "\x00" + asString(pgIdx)
		} else {
			pid := asString(pMeta["uid"])
			if pid == "" {
				pid = asString(pMeta["name"])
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
		if candRank.greaterThan(prevRank) {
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
	pMeta := asMap(pod["metadata"])
	pStatus := asMap(pod["status"])
	var maxFin float64
	hasFin := false
	for _, cs := range asMapSlice(pStatus["containerStatuses"]) {
		term := asMap(asMap(cs["state"])["terminated"])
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
	for _, cs := range asMapSlice(pStatus["containerStatuses"]) {
		state := asMap(cs["state"])
		for _, phaseKey := range []string{"running", "terminated"} {
			if t, ok := parseRFC3339Opt(asMap(state[phaseKey])["startedAt"]); ok {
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
	pMeta := asMap(pod["metadata"])
	pStatus := asMap(pod["status"])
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
		switch asString(asMap(pod["status"])["phase"]) {
		case "Running":
			runningPods = append(runningPods, pod)
		case "Succeeded":
			succPods = append(succPods, pod)
		}
	}
	if len(runningPods) > ps.PodCount {
		sort.SliceStable(runningPods, func(i, j int) bool {
			return podDedupPreferenceKey(runningPods[i]).greaterThan(podDedupPreferenceKey(runningPods[j]))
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
		phase := asString(asMap(pod["status"])["phase"])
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

func partitionPodsByPodSet(pods []map[string]any, slices []PodSetSlice) map[string][]map[string]any {
	byPS := make(map[string][]map[string]any, len(slices))
	for _, ps := range slices {
		byPS[ps.Name] = nil
	}
	for _, pod := range pods {
		if pod == nil {
			continue
		}
		for _, ps := range slices {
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
	if isTrueString(asMap(meta["annotations"])[AnnPreemptedT0Resubmit]) {
		return true
	}
	for _, ps := range asMapSlice(asMap(wl["spec"])["podSets"]) {
		tplAnns := asMap(asMap(asMap(ps["template"])["metadata"])["annotations"])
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

func allPodSetsRecovered(slices []PodSetSlice, pods []map[string]any, podsByPS map[string][]map[string]any) bool {
	isSinglePS := len(slices) == 1
	hasMatches := isSinglePS || hasAnyMappedPods(podsByPS)
	if !hasMatches {
		totalReq := 0
		for _, s := range slices {
			totalReq += s.PodCount
		}
		totalSucc := 0
		for _, p := range pods {
			if asString(asMap(p["status"])["phase"]) == "Succeeded" {
				totalSucc++
			}
		}
		return totalReq > 0 && totalSucc >= totalReq
	}
	anyNonEmpty := false
	for _, ps := range slices {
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

// ClassifyWorkloadForSaturation classifies one Kueue Workload and computes its per-PodSet
