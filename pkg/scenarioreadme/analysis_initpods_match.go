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

package scenarioreadme

import (
	"slices"
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type matchedPodItem struct {
	payload map[string]any
	reqs    map[string]float64
}

func matchT0PodsLegacyPrefix(
	qualifying []schema.InitialPodEntry,
	podParsedReqs []map[string]float64,
	admittedAtStart []*ParsedWorkload,
	activeT0Indices []int,
	matchedPodsByWF map[int][]matchedPodItem,
	claimedPodIndices map[int]bool,
) {
	for _, wIdx := range activeT0Indices {
		if len(matchedPodsByWF[wIdx]) > 0 {
			continue
		}
		wf := admittedAtStart[wIdx]
		if wf.Name == "" || (strings.HasPrefix(wf.Name, "h-") && len(wf.Name) == 34) {
			continue
		}
		maxPods := maxMatchPods(wf)
		if maxPods <= 0 {
			continue
		}
		prefix := wf.Name + "-"
		for pIdx, entry := range qualifying {
			if claimedPodIndices[pIdx] || parseAggregatedPodCount(entry.Payload) > 0 {
				continue
			}
			if entry.Namespace == wf.Namespace && (entry.PodName == wf.Name || strings.HasPrefix(entry.PodName, prefix)) {
				matchedPodsByWF[wIdx] = append(matchedPodsByWF[wIdx], matchedPodItem{payload: entry.Payload, reqs: podParsedReqs[pIdx]})
				claimedPodIndices[pIdx] = true
				if len(matchedPodsByWF[wIdx]) >= maxPods {
					break
				}
			}
		}
	}
}

func matchT0PodsLegacyProfile(
	qualifying []schema.InitialPodEntry,
	podParsedReqs []map[string]float64,
	admittedAtStart []*ParsedWorkload,
	activeT0Indices []int,
	wfLQCQ map[int][2]string,
	matchedPodsByWF map[int][]matchedPodItem,
	claimedPodIndices map[int]bool,
) {
	for _, wIdx := range activeT0Indices {
		if len(matchedPodsByWF[wIdx]) > 0 {
			continue
		}
		lqcq := wfLQCQ[wIdx]
		if lqcq[0] == "" || lqcq[1] == "" {
			continue
		}
		wf := admittedAtStart[wIdx]
		psGroups := effectiveT0PodSetShapes(wf)
		if len(psGroups) == 0 {
			continue
		}
		var tentative []int
		tentativeSet := make(map[int]bool)
		allMatched := true
		for _, grp := range psGroups {
			wantFull := canonicalProfileFromReqs(grp.PerPodRequests)
			wantAccel := canonicalAccelProfileFromReqs(grp.PerPodRequests)
			var chosen []int
			chosenSet := make(map[int]bool)
			if len(wantFull) > 0 {
				for pIdx := range qualifying {
					if len(chosen) >= grp.PodCount {
						break
					}
					if claimedPodIndices[pIdx] || tentativeSet[pIdx] ||
						parseAggregatedPodCount(qualifying[pIdx].Payload) != 0 ||
						qualifying[pIdx].Namespace != wf.Namespace {
						continue
					}
					if canonicalProfilesEqual(canonicalProfileFromReqs(podParsedReqs[pIdx]), wantFull) {
						chosen = append(chosen, pIdx)
						chosenSet[pIdx] = true
					}
				}
			}
			if len(chosen) < grp.PodCount && len(wantAccel) > 0 {
				for pIdx := range qualifying {
					if len(chosen) >= grp.PodCount {
						break
					}
					if claimedPodIndices[pIdx] || tentativeSet[pIdx] || chosenSet[pIdx] ||
						parseAggregatedPodCount(qualifying[pIdx].Payload) != 0 ||
						qualifying[pIdx].Namespace != wf.Namespace {
						continue
					}
					if canonicalProfilesEqual(canonicalAccelProfileFromReqs(podParsedReqs[pIdx]), wantAccel) {
						chosen = append(chosen, pIdx)
						chosenSet[pIdx] = true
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
				matchedPodsByWF[wIdx] = append(matchedPodsByWF[wIdx], matchedPodItem{
					payload: qualifying[pIdx].Payload,
					reqs:    podParsedReqs[pIdx],
				})
				claimedPodIndices[pIdx] = true
			}
		}
	}
}

func matchT0PodsToWorkloads(
	qualifying []schema.InitialPodEntry,
	podParsedReqs []map[string]float64,
	admittedAtStart []*ParsedWorkload,
	activeT0Indices []int,
	wfLQCQ map[int][2]string,
) map[int][]matchedPodItem {
	hasEnrichedLinkage := false
	for _, entry := range qualifying {
		if isTruthy(entry.Payload["workloadName"]) || isTruthy(entry.Payload["ownerName"]) {
			hasEnrichedLinkage = true
			break
		}
	}

	matchedPodsByWF := make(map[int][]matchedPodItem, len(admittedAtStart))
	claimedPodIndices := make(map[int]bool)

	wfsByWL := make(map[schema.NamespaceNameKey][]int)
	wfsByOwnerKind := make(map[schema.OwnerKindNameKey][]int)
	wfsByOwner := make(map[schema.NamespaceNameKey][]int)
	for _, wIdx := range activeT0Indices {
		wf := admittedAtStart[wIdx]
		if wf.ExecInfo != nil && wf.ExecInfo.WorkloadName != "" {
			k := schema.NamespaceNameKey{Namespace: wf.Namespace, Name: wf.ExecInfo.WorkloadName}
			wfsByWL[k] = append(wfsByWL[k], wIdx)
		}
		if wf.Kind != "" && wf.Name != "" {
			k := schema.OwnerKindNameKey{Namespace: wf.Namespace, Kind: wf.Kind, Name: wf.Name}
			wfsByOwnerKind[k] = append(wfsByOwnerKind[k], wIdx)
		}
		if wf.Name != "" {
			k := schema.NamespaceNameKey{Namespace: wf.Namespace, Name: wf.Name}
			wfsByOwner[k] = append(wfsByOwner[k], wIdx)
		}
	}

	pickTargetWF := func(cands []int) int {
		for _, ci := range cands {
			if len(matchedPodsByWF[ci]) < maxMatchPods(admittedAtStart[ci]) {
				return ci
			}
		}
		return cands[0]
	}

	for pIdx, entry := range qualifying {
		pl := entry.Payload
		if parseAggregatedPodCount(pl) > 0 {
			continue
		}
		pWL := pyStrOrEmpty(pl["workloadName"])
		pOKind := pyStrOrEmpty(pl["ownerKind"])
		pOwner := pyStrOrEmpty(pl["ownerName"])
		if pWL == "" && pOwner == "" {
			continue
		}
		matchedIdx := -1
		if pWL != "" {
			if cands := wfsByWL[schema.NamespaceNameKey{Namespace: entry.Namespace, Name: pWL}]; len(cands) > 0 {
				matchedIdx = pickTargetWF(cands)
			}
		}
		if matchedIdx < 0 && pOKind != "" && pOwner != "" {
			if cands := wfsByOwnerKind[schema.OwnerKindNameKey{Namespace: entry.Namespace, Kind: pOKind, Name: pOwner}]; len(cands) > 0 {
				matchedIdx = pickTargetWF(cands)
			}
		}
		if matchedIdx < 0 && pOwner != "" {
			if cands := wfsByOwner[schema.NamespaceNameKey{Namespace: entry.Namespace, Name: pOwner}]; len(cands) > 0 {
				matchedIdx = pickTargetWF(cands)
			}
		}
		if matchedIdx < 0 && pWL != "" {
			if cands := wfsByOwner[schema.NamespaceNameKey{Namespace: entry.Namespace, Name: pWL}]; len(cands) > 0 {
				matchedIdx = pickTargetWF(cands)
			}
		}
		if matchedIdx >= 0 {
			matchedPodsByWF[matchedIdx] = append(matchedPodsByWF[matchedIdx], matchedPodItem{payload: pl, reqs: podParsedReqs[pIdx]})
			claimedPodIndices[pIdx] = true
		}
	}

	if !hasEnrichedLinkage && len(activeT0Indices) > 0 && len(qualifying) > 0 {
		matchT0PodsLegacyPrefix(qualifying, podParsedReqs, admittedAtStart, activeT0Indices, matchedPodsByWF, claimedPodIndices)
		matchT0PodsLegacyProfile(qualifying, podParsedReqs, admittedAtStart, activeT0Indices, wfLQCQ, matchedPodsByWF, claimedPodIndices)
	}
	return matchedPodsByWF
}

func allocateMatchedPodsToPodSets(psGroups []schema.PodSetShape, matchedPods []matchedPodItem) ([]int, []map[string]float64) {
	unmatched := slices.Clone(matchedPods)
	groupHave := make([]int, len(psGroups))
	groupMatchedReqs := make([]map[string]float64, len(psGroups))

	for gI, grp := range psGroups {
		profGrp := canonicalProfileFromReqs(grp.PerPodRequests)
		var still []matchedPodItem
		for _, item := range unmatched {
			if groupHave[gI] < grp.PodCount && canonicalProfilesEqual(canonicalProfileFromReqs(item.reqs), profGrp) {
				groupHave[gI]++
			} else {
				still = append(still, item)
			}
		}
		unmatched = still
	}
	for gI, grp := range psGroups {
		if len(unmatched) == 0 || groupHave[gI] >= grp.PodCount {
			continue
		}
		accelGrp := canonicalAccelProfileFromReqs(grp.PerPodRequests)
		psName := grp.PodSetName
		sort.SliceStable(unmatched, func(i, j int) bool {
			ki0, kj0 := 1, 1
			if pyStrOrEmpty(unmatched[i].payload["podSetName"]) == psName {
				ki0 = 0
			}
			if pyStrOrEmpty(unmatched[j].payload["podSetName"]) == psName {
				kj0 = 0
			}
			if ki0 != kj0 {
				return ki0 < kj0
			}
			ki1, kj1 := 1, 1
			if len(accelGrp) > 0 && canonicalProfilesEqual(canonicalAccelProfileFromReqs(unmatched[i].reqs), accelGrp) {
				ki1 = 0
			}
			if len(accelGrp) > 0 && canonicalProfilesEqual(canonicalAccelProfileFromReqs(unmatched[j].reqs), accelGrp) {
				kj1 = 0
			}
			return ki1 < kj1
		})
		takeCnt := grp.PodCount - groupHave[gI]
		if takeCnt > len(unmatched) {
			takeCnt = len(unmatched)
		}
		if takeCnt > 0 {
			if len(unmatched[0].reqs) > 0 {
				groupMatchedReqs[gI] = unmatched[0].reqs
			}
			groupHave[gI] += takeCnt
			unmatched = unmatched[takeCnt:]
		}
	}
	return groupHave, groupMatchedReqs
}

func accountSynthesizedT0Pods(
	stats *initialPodStats,
	admittedAtStart []*ParsedWorkload,
	activeT0Indices []int,
	wfLQCQ map[int][2]string,
	matchedPodsByWF map[int][]matchedPodItem,
	effectiveStartEp float64,
) {
	for _, wIdx := range activeT0Indices {
		wf := admittedAtStart[wIdx]
		lqcq := wfLQCQ[wIdx]
		if lqcq[0] == "" || lqcq[1] == "" {
			continue
		}
		matchedPods := matchedPodsByWF[wIdx]

		if wf.Kind == "Deployment" {
			desired := wf.TotalPods
			if wf.DesiredReplicas != nil {
				desired = *wf.DesiredReplicas
			}
			matchedCnt := len(matchedPods)
			var kAdmitted int
			if wf.ReadyReplicas != nil {
				r := *wf.ReadyReplicas
				if r < 0 {
					r = 0
				}
				kAdmitted = min(desired, r)
				if kAdmitted == 0 && matchedCnt > 0 {
					kAdmitted = min(desired, matchedCnt)
				}
			} else if matchedCnt > 0 {
				kAdmitted = min(desired, matchedCnt)
			} else {
				kAdmitted = desired
			}
			missing := kAdmitted - matchedCnt
			if missing > 0 {
				stats.recordSynthesized(wf.Namespace, missing, wf.PerPodRequests, nil, effectiveStartEp)
			}
			continue
		}

		psGroups := effectiveT0PodSetShapes(wf)
		expectedTotalPods := 0
		for _, grp := range psGroups {
			expectedTotalPods += grp.PodCount
		}
		if len(psGroups) == 0 || len(matchedPods) >= expectedTotalPods {
			continue
		}

		synthEndEp := resolveSynthesizedT0EndEpoch(wf, effectiveStartEp, effectiveStartEp)
		groupHave, groupMatchedReqs := allocateMatchedPodsToPodSets(psGroups, matchedPods)
		for gI, grp := range psGroups {
			missingCnt := grp.PodCount - groupHave[gI]
			if missingCnt <= 0 {
				continue
			}
			effReqs := grp.PerPodRequests
			if groupMatchedReqs[gI] != nil {
				effReqs = groupMatchedReqs[gI]
			}
			stats.recordSynthesized(wf.Namespace, missingCnt, effReqs, synthEndEp, effectiveStartEp)
		}
	}
}
