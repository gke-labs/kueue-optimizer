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
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type canonResItem struct {
	key string
	val float64
}

func canonicalProfileFromReqs(reqs map[string]float64) []canonResItem {
	keys := make([]string, 0, len(reqs))
	for rk := range reqs {
		if rk == "pods" || rk == "ephemeral-storage" {
			continue
		}
		keys = append(keys, rk)
	}
	sort.Strings(keys)
	var items []canonResItem
	for _, rk := range keys {
		val := math.RoundToEven(reqs[rk]*1e6) / 1e6
		if val > 0.0 {
			items = append(items, canonResItem{key: rk, val: val})
		}
	}
	return items
}

func canonicalAccelProfileFromReqs(reqs map[string]float64) []canonResItem {
	keys := make([]string, 0, len(reqs))
	for rk := range reqs {
		if isNonAccelResource(rk) {
			continue
		}
		keys = append(keys, rk)
	}
	sort.Strings(keys)
	var items []canonResItem
	for _, rk := range keys {
		val := math.RoundToEven(reqs[rk]*1e6) / 1e6
		if val > 0.0 {
			items = append(items, canonResItem{key: rk, val: val})
		}
	}
	return items
}

func canonicalProfileKey(items []canonResItem) string {
	var b strings.Builder
	for _, it := range items {
		fmt.Fprintf(&b, "%d:%s=%.6f;", len(it.key), it.key, it.val)
	}
	return b.String()
}

func canonicalProfilesEqual(a, b []canonResItem) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].key != b[i].key || a[i].val != b[i].val {
			return false
		}
	}
	return true
}

func formatProfileValue(rk string, val float64) string {
	if rk == "memory" {
		if math.Abs(val-math.RoundToEven(val)) < 1e-6 {
			return fmt.Sprintf("%dGi", int64(math.RoundToEven(val)))
		}
		return fmt.Sprintf("%dMi", int64(math.RoundToEven(val*1024)))
	}
	if math.Abs(val-math.RoundToEven(val)) < 1e-6 {
		return strconv.FormatInt(int64(math.RoundToEven(val)), 10)
	}
	return strconv.FormatFloat(val, 'g', 6, 64)
}

func effectiveT0PodSetShapes(wf *ParsedWorkload) []schema.PodSetShape {
	shapes := slices.Clone(wf.PodSetShapes)
	if len(shapes) == 0 && wf.Kind != "Deployment" && wf.TotalPods > 0 {
		shapes = []schema.PodSetShape{
			{PodSetName: "main", PodCount: wf.TotalPods, PerPodRequests: maps.Clone(wf.PerPodRequests)},
		}
	}
	if wf.Kind == "PodGroup" && len(shapes) == 1 && wf.PGTotalCount != nil && *wf.PGTotalCount > shapes[0].PodCount {
		shapes = []schema.PodSetShape{
			{PodSetName: shapes[0].PodSetName, PodCount: *wf.PGTotalCount, PerPodRequests: shapes[0].PerPodRequests},
		}
	}
	return shapes
}

func maxMatchPods(wf *ParsedWorkload) int {
	if wf.Kind == "Deployment" {
		if wf.DesiredReplicas != nil {
			return *wf.DesiredReplicas
		}
		return wf.TotalPods
	}
	shapes := effectiveT0PodSetShapes(wf)
	if len(shapes) == 0 {
		return wf.TotalPods
	}
	sum := 0
	for _, s := range shapes {
		sum += s.PodCount
	}
	return sum
}

func resolveT0LQCQ(
	wf *ParsedWorkload,
	lqsByKey map[schema.NamespaceNameKey]map[string]any,
	cqsByName map[string]map[string]any,
	manageJobsWithoutQueueName bool,
	namespacesByName map[string]map[string]any,
	kueueConfig map[string]any,
) (string, string) {
	ns := wf.Namespace
	lqName := ""
	if wf.LocalQueue != "" && wf.LocalQueue != "<none>" {
		lqName = wf.LocalQueue
	}
	if lqName == "" && wf.ExecInfo != nil && wf.ExecInfo.LocalQueueName != "" {
		lqName = wf.ExecInfo.LocalQueueName
	}
	if lqName == "" {
		lqName = firstTruthyStr(wf.Labels["kueue.x-k8s.io/queue-name"], wf.Annotations["kueue.x-k8s.io/queue-name"])
	}
	cqName := ""
	if wf.ExecInfo != nil {
		cqName = wf.ExecInfo.ClusterQueueName
	}

	hasSignal := lqName != "" || cqName != "" || wf.ExecInfo != nil || wf.HasKueueSignal
	if !hasSignal {
		if !manageJobsWithoutQueueName || !isNamespaceKueueManaged(ns, namespacesByName, kueueConfig) {
			return "", ""
		}
	}

	if lqName != "" && cqName == "" {
		if lqDoc := lqsByKey[schema.NamespaceNameKey{Namespace: ns, Name: lqName}]; lqDoc != nil {
			cqName = pyStrOrEmpty(asMap(lqDoc["spec"])["clusterQueue"])
		}
	}

	sortedLQKeys := make([]schema.NamespaceNameKey, 0, len(lqsByKey))
	for k := range lqsByKey {
		sortedLQKeys = append(sortedLQKeys, k)
	}
	sort.Slice(sortedLQKeys, func(i, j int) bool {
		if sortedLQKeys[i].Namespace != sortedLQKeys[j].Namespace {
			return sortedLQKeys[i].Namespace < sortedLQKeys[j].Namespace
		}
		return sortedLQKeys[i].Name < sortedLQKeys[j].Name
	})

	if lqName == "" && cqName != "" {
		for _, k := range sortedLQKeys {
			if k.Namespace == ns && pyStrOrEmpty(asMap(lqsByKey[k]["spec"])["clusterQueue"]) == cqName {
				lqName = k.Name
				break
			}
		}
	}

	if lqName == "" {
		var nsLQs []schema.NamespaceNameKey
		for _, k := range sortedLQKeys {
			if k.Namespace == ns {
				nsLQs = append(nsLQs, k)
			}
		}
		if len(nsLQs) == 1 {
			lqName = nsLQs[0].Name
			if cqName == "" {
				cqName = pyStrOrEmpty(asMap(lqsByKey[nsLQs[0]]["spec"])["clusterQueue"])
			}
		}
	}

	if cqName == "" && len(cqsByName) == 1 {
		for k := range cqsByName {
			cqName = k
		}
	}

	if cqName != "" {
		if _, exists := cqsByName[cqName]; !exists {
			return "", ""
		}
	}

	if cqName != "" && lqName == "" {
		if _, exists := cqsByName[cqName]; exists {
			lqName = schema.SanitizeK8sName(cqName+"-init-lq", MaxK8sNameLen)
		}
	}

	if lqName == "" || cqName == "" {
		return "", ""
	}
	if _, exists := cqsByName[cqName]; !exists {
		return "", ""
	}
	return lqName, cqName
}

func resolveSynthesizedT0EndEpoch(wf *ParsedWorkload, t0Epoch, effectiveStartEp float64) *float64 {
	if wf.Kind == "Deployment" {
		return nil
	}
	var effDelEp *float64
	execInfo := wf.ExecInfo
	if execInfo != nil {
		hadInterruption := len(execInfo.PreemptedEpochs) > 0 || len(execInfo.InterruptedEpochs) > 0
		if execInfo.FullDurationSec != nil && *execInfo.FullDurationSec > 0 && hadInterruption {
			admEp := t0Epoch
			if len(execInfo.AdmittedEpochs) > 0 {
				admEp = slices.Min(execInfo.AdmittedEpochs)
			}
			endFromFull := admEp + *execInfo.FullDurationSec
			if endFromFull <= effectiveStartEp {
				endFromFull = effectiveStartEp + *execInfo.FullDurationSec
			}
			effDelEp = &endFromFull
		} else if execInfo.FullEndEpoch != nil && *execInfo.FullEndEpoch > effectiveStartEp {
			v := *execInfo.FullEndEpoch
			effDelEp = &v
		} else if execInfo.FullDurationSec != nil && *execInfo.FullDurationSec > 0 {
			admEp := t0Epoch
			if len(execInfo.AdmittedEpochs) > 0 {
				admEp = slices.Min(execInfo.AdmittedEpochs)
			}
			endFromFull := admEp + *execInfo.FullDurationSec
			if endFromFull > effectiveStartEp {
				effDelEp = &endFromFull
			}
		} else if execInfo.IsInterruptedOnly() {
			admEp := t0Epoch
			if len(execInfo.AdmittedEpochs) > 0 {
				admEp = slices.Min(execInfo.AdmittedEpochs)
			}
			v := admEp + wf.DurationSec
			effDelEp = &v
		}
	}
	if effDelEp == nil && wf.ExplicitAnnDurationSec != nil && *wf.ExplicitAnnDurationSec > 0.0 {
		v := effectiveStartEp + *wf.ExplicitAnnDurationSec
		effDelEp = &v
	}
	if effDelEp != nil && *effDelEp <= effectiveStartEp+1e-6 {
		return nil
	}
	return effDelEp
}

func isActiveT0Workload(wf *ParsedWorkload, effectiveStartEp float64) bool {
	if wf.DeletedEpoch != nil && *wf.DeletedEpoch <= effectiveStartEp+1e-6 {
		return false
	}
	if wf.ExecInfo != nil {
		if wf.ExecInfo.FullEndEpoch != nil && *wf.ExecInfo.FullEndEpoch <= effectiveStartEp+1e-6 {
			return false
		}
		if wf.ExecInfo.TerminalEndEpoch != nil && *wf.ExecInfo.TerminalEndEpoch <= effectiveStartEp+1e-6 {
			reAdmitted := len(wf.ExecInfo.AdmittedEpochs) > 0 && slices.Max(wf.ExecInfo.AdmittedEpochs) > *wf.ExecInfo.TerminalEndEpoch+1e-6
			if !reAdmitted {
				return false
			}
		}
	}
	return true
}

func parseAggregatedPodCount(pl map[string]any) int {
	raw := pl["aggregatedPodCount"]
	if raw == nil {
		return 0
	}
	cnt, ok := asInt(raw)
	if !ok || cnt <= 0 {
		return 0
	}
	return cnt
}

type initialPodStats struct {
	requestsSum           map[string]float64
	lifetimes             []float64
	infiniteCount         int
	nodesUsed             map[string]int
	nsCounts              map[string]int
	podProfiles           OrderedProfileCounter
	podParsedReqs         []map[string]float64
	synthesizedCount      int
	observedRealPods      int
	aggregatedNodeRecords int
	aggregatedRealPods    int
	aggregatedRequestsSum map[string]float64
}

func newInitialPodStats() *initialPodStats {
	return &initialPodStats{
		requestsSum:           make(map[string]float64),
		nodesUsed:             make(map[string]int),
		nsCounts:              make(map[string]int),
		aggregatedRequestsSum: make(map[string]float64),
	}
}

func sortedFormattedProfile(reqs map[string]float64) []KVStr {
	keys := make([]string, 0, len(reqs))
	for rk, rv := range reqs {
		if rk != "pods" && rv > 0.0 {
			keys = append(keys, rk)
		}
	}
	sort.Strings(keys)
	prof := make([]KVStr, 0, len(keys))
	for _, rk := range keys {
		prof = append(prof, KVStr{Key: rk, Value: formatProfileValue(rk, reqs[rk])})
	}
	return prof
}

func (s *initialPodStats) recordSynthesized(wfNS string, count int, reqs map[string]float64, endEp *float64, effectiveStartEp float64) {
	if count <= 0 {
		return
	}
	s.synthesizedCount += count
	s.nsCounts[wfNS] += count
	s.requestsSum["pods"] += float64(count)
	for rk, rv := range reqs {
		if rk != "pods" {
			s.requestsSum[rk] += rv * float64(count)
		}
	}
	s.podProfiles.Add(sortedFormattedProfile(reqs), count)
	if endEp != nil {
		remLife := math.Max(0.0, *endEp-effectiveStartEp)
		for i := 0; i < count; i++ {
			s.lifetimes = append(s.lifetimes, remLife)
		}
	} else {
		s.infiniteCount += count
	}
}

func collectInitialPodStats(qualifying []schema.InitialPodEntry, effectiveStartEp float64) *initialPodStats {
	stats := newInitialPodStats()
	for _, entry := range qualifying {
		pl := entry.Payload
		aggCnt := parseAggregatedPodCount(pl)
		isAggregate := aggCnt > 0
		podWeight := 1
		if isAggregate {
			podWeight = aggCnt
			stats.aggregatedNodeRecords++
			stats.aggregatedRealPods += aggCnt
		}
		stats.observedRealPods += podWeight
		stats.nsCounts[entry.Namespace] += podWeight

		placement := firstTruthyStr(pl["placement"], asMap(pl["spec"])["nodeName"])
		if placement != "" {
			stats.nodesUsed[placement] += podWeight
		}

		rawReq := asMap(pl["resourceRequest"])
		parsedSingle := make(map[string]float64)
		if len(rawReq) > 0 {
			if !isAggregate {
				keys := make([]string, 0, len(rawReq))
				for k := range rawReq {
					keys = append(keys, k)
				}
				sort.Strings(keys)
				prof := make([]KVStr, 0, len(keys))
				for _, k := range keys {
					prof = append(prof, KVStr{Key: k, Value: pyStr(rawReq[k])})
				}
				stats.podProfiles.Add(prof, 1)
			}
			for rk, rv := range rawReq {
				qVal := schema.ParseK8sQuantity(rv, rk)
				parsedSingle[rk] = qVal
				stats.requestsSum[rk] += qVal
				if isAggregate {
					stats.aggregatedRequestsSum[rk] += qVal
				}
			}
		} else {
			pReqs := schema.ExtractPodSpecResources(asMap(pl["spec"]), false)
			if !isAggregate {
				stats.podProfiles.Add(sortedFormattedProfile(pReqs), 1)
			}
			for rk, rv := range pReqs {
				parsedSingle[rk] = rv
				stats.requestsSum[rk] += rv
				if isAggregate {
					stats.aggregatedRequestsSum[rk] += rv
				}
			}
		}
		stats.podParsedReqs = append(stats.podParsedReqs, parsedSingle)
		stats.requestsSum["pods"] += float64(podWeight)
		if isAggregate {
			stats.aggregatedRequestsSum["pods"] += float64(podWeight)
		}

		if entry.DeleteEpoch != nil {
			rem := math.Max(0.0, *entry.DeleteEpoch-effectiveStartEp)
			for i := 0; i < podWeight; i++ {
				stats.lifetimes = append(stats.lifetimes, rem)
			}
		} else {
			stats.infiniteCount += podWeight
		}
	}
	return stats
}

type initialPodSummary struct {
	totalInitialPods             int
	synthesizedInitialPods       int
	aggregatedInitialNodeRecords int
	aggregatedInitialPods        int
	aggregatedInitialRequestsSum map[string]float64
	initPodRequestsSum           map[string]float64
	initPodLifetimes             []float64
	initPodInfiniteCount         int
	initNodesUsed                map[string]int
	initNSCounts                 map[string]int
	initPodProfiles              OrderedProfileCounter
}

func summarizeInitialPods(
	podNewEvents map[schema.NamespaceNameKey]schema.InitialPodEvent,
	podDeleteEpochs map[schema.NamespaceNameKey]float64,
	podIncarnations []schema.InitialPodEntry,
	t0Epoch, tFirstUnadmitted *float64,
	admittedAtStart, unadmitted []*ParsedWorkload,
	earliestAdmitByNS map[string]float64,
	lqsByKey map[schema.NamespaceNameKey]map[string]any,
	cqsByName map[string]map[string]any,
	kueueConfig map[string]any,
	namespacesByName map[string]map[string]any,
	totalNodeCount int,
) (*initialPodSummary, error) {
	effectiveStartEp := 0.0
	if t0Epoch != nil {
		effectiveStartEp = *t0Epoch
	} else if tFirstUnadmitted != nil {
		effectiveStartEp = *tFirstUnadmitted
	}

	manageWithoutQueue := false
	if kueueConfig != nil {
		if b, ok := kueueConfig["manageJobsWithoutQueueName"].(bool); ok && b {
			manageWithoutQueue = true
		}
	}

	var activeT0Indices []int
	for i, wf := range admittedAtStart {
		if isActiveT0Workload(wf, effectiveStartEp) {
			activeT0Indices = append(activeT0Indices, i)
		}
	}

	admittedOwners := make(map[schema.NamespaceNameKey]bool)
	for _, wIdx := range activeT0Indices {
		w := admittedAtStart[wIdx]
		admittedOwners[schema.NamespaceNameKey{Namespace: w.Namespace, Name: w.Name}] = true
		if w.ExecInfo != nil && w.ExecInfo.WorkloadName != "" {
			admittedOwners[schema.NamespaceNameKey{Namespace: w.Namespace, Name: w.ExecInfo.WorkloadName}] = true
		}
	}

	var notAdmittedWFNames []schema.NamespaceNameKey
	for _, w := range unadmitted {
		k := schema.NamespaceNameKey{Namespace: w.Namespace, Name: w.Name}
		if !admittedOwners[k] {
			notAdmittedWFNames = append(notAdmittedWFNames, k)
		}
	}

	initWin := 1.0
	var incsArg []schema.InitialPodEntry
	if len(podIncarnations) > 0 {
		incsArg = podIncarnations
	}
	qualifying, _, err := schema.FilterInitialRunningPods(
		podNewEvents,
		podDeleteEpochs,
		schema.FilterInitialRunningPodsOptions{
			T0Epoch:                  effectiveStartEp,
			EffectiveStartEpoch:      effectiveStartEp,
			InitialWindowSec:         &initWin,
			NotAdmittedWorkflowNames: notAdmittedWFNames,
			EarliestAdmitByNS:        earliestAdmitByNS,
			PodIncarnations:          incsArg,
		},
	)
	if err != nil {
		return nil, err
	}

	stats := collectInitialPodStats(qualifying, effectiveStartEp)
	wfLQCQ := make(map[int][2]string, len(activeT0Indices))
	for _, wIdx := range activeT0Indices {
		lq, cq := resolveT0LQCQ(admittedAtStart[wIdx], lqsByKey, cqsByName, manageWithoutQueue, namespacesByName, kueueConfig)
		wfLQCQ[wIdx] = [2]string{lq, cq}
	}

	matchedPodsByWF := matchT0PodsToWorkloads(qualifying, stats.podParsedReqs, admittedAtStart, activeT0Indices, wfLQCQ)
	if totalNodeCount > 0 {
		accountSynthesizedT0Pods(stats, admittedAtStart, activeT0Indices, wfLQCQ, matchedPodsByWF, effectiveStartEp)
	}

	return &initialPodSummary{
		totalInitialPods:             stats.observedRealPods + stats.synthesizedCount,
		synthesizedInitialPods:       stats.synthesizedCount,
		aggregatedInitialNodeRecords: stats.aggregatedNodeRecords,
		aggregatedInitialPods:        stats.aggregatedRealPods,
		aggregatedInitialRequestsSum: stats.aggregatedRequestsSum,
		initPodRequestsSum:           stats.requestsSum,
		initPodLifetimes:             stats.lifetimes,
		initPodInfiniteCount:         stats.infiniteCount,
		initNodesUsed:                stats.nodesUsed,
		initNSCounts:                 stats.nsCounts,
		initPodProfiles:              stats.podProfiles,
	}, nil
}
