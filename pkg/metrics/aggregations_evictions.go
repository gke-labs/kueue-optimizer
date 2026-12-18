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
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
)

// Exact canonical Kueue preemption/eviction reason labels for cohort reclaims and fair sharing.
var (
	reclaimReasons = map[string]bool{
		"InCohortReclamation":               true,
		"InCohortReclaimWhileBorrowing":     true,
		"PreemptedDueToClusterQueueReclaim": true,
	}
	fairSharingReasons = map[string]bool{
		"InCohortFairSharing": true,
		"FairSharing":         true,
	}
)

// EvictionReasonKey identifies a unique (reason, underlying_cause, priority_class) eviction bucket.
type EvictionReasonKey struct {
	Reason          string
	UnderlyingCause string
	PriorityClass   string
}

func compareEvictionReasonKey(a, b EvictionReasonKey) int {
	return cmp.Or(
		cmp.Compare(a.Reason, b.Reason),
		cmp.Compare(a.UnderlyingCause, b.UnderlyingCause),
		cmp.Compare(a.PriorityClass, b.PriorityClass),
	)
}

// EvictionsAndReclaimsStats holds structured single-cluster or summed fleet eviction, reclaim, and preemption counters.
type EvictionsAndReclaimsStats struct {
	TotalEvictions          float64
	TotalUniqueEvictions    float64
	TotalPreemptions        float64
	ReclaimsFromPreempted   float64
	InCQPreemptions         float64
	FairSharingPreemptions  float64
	ConfigurablePreemptions float64
	OtherPreemptions        map[string]float64
	PreemptionsByReason     map[string]float64
	EvictionsByReasonCause  map[EvictionReasonKey]float64
	InCohortReclamation     float64
	ReclaimWhileBorrowing   float64
	ClusterQueueReclaim     float64
	TotalReclaims           float64
}

// ComputeEvictionsAndReclaimsStatsInWindow computes structured eviction, reclaim, and preemption
// counters for one cluster bounded to [start, end] (Section 5.3).
func ComputeEvictionsAndReclaimsStatsInWindow(rangeByName map[string][]Series, start, end float64) EvictionsAndReclaimsStats {
	evictedSeries := rangeByName["kueue_evicted_workloads_total"]
	evictedOnceSeries := rangeByName["kueue_evicted_workloads_once_total"]
	preemptedSeries := rangeByName["kueue_preempted_workloads_total"]

	stats := EvictionsAndReclaimsStats{
		OtherPreemptions:       make(map[string]float64),
		PreemptionsByReason:    make(map[string]float64),
		EvictionsByReasonCause: make(map[EvictionReasonKey]float64),
	}

	for _, s := range evictedSeries {
		inc := CounterSeriesTotalIncreaseInWindow(s, start, end)
		if inc <= 0 {
			continue
		}
		stats.TotalEvictions += inc
		reason := strings.TrimSpace(s.Metric["reason"])
		if reason == "" {
			reason = "<none>"
		}
		cause := strings.TrimSpace(s.Metric["underlying_cause"])
		if cause == "" {
			cause = "<none>"
		}
		prio := strings.TrimSpace(s.Metric["priority_class"])
		if prio == "" {
			prio = "<none>"
		}
		key := EvictionReasonKey{Reason: reason, UnderlyingCause: cause, PriorityClass: prio}
		stats.EvictionsByReasonCause[key] += inc
	}

	for _, s := range evictedOnceSeries {
		if inc := CounterSeriesTotalIncreaseInWindow(s, start, end); inc > 0 {
			stats.TotalUniqueEvictions += inc
		}
	}

	for _, s := range preemptedSeries {
		inc := CounterSeriesTotalIncreaseInWindow(s, start, end)
		if inc <= 0 {
			continue
		}
		stats.TotalPreemptions += inc
		reason := strings.TrimSpace(s.Metric["reason"])
		if reason == "" {
			reason = "<none>"
		}
		stats.PreemptionsByReason[reason] += inc
		switch {
		case reclaimReasons[reason]:
			stats.ReclaimsFromPreempted += inc
		case reason == "InClusterQueue":
			stats.InCQPreemptions += inc
		case fairSharingReasons[reason]:
			stats.FairSharingPreemptions += inc
		case reason == "ConfigurablePreemption":
			stats.ConfigurablePreemptions += inc
		default:
			stats.OtherPreemptions[reason] += inc
		}
	}

	evictedInCohortReclam := 0.0
	evictedReclaimWhileBorrowing := 0.0
	evictedCQReclaim := 0.0
	for _, k := range slices.SortedFunc(maps.Keys(stats.EvictionsByReasonCause), compareEvictionReasonKey) {
		cnt := stats.EvictionsByReasonCause[k]
		if k.Reason == "InCohortReclamation" || k.UnderlyingCause == "InCohortReclamation" {
			evictedInCohortReclam += cnt
		}
		if k.Reason == "InCohortReclaimWhileBorrowing" || k.UnderlyingCause == "InCohortReclaimWhileBorrowing" {
			evictedReclaimWhileBorrowing += cnt
		}
		if k.Reason == "PreemptedDueToClusterQueueReclaim" || k.UnderlyingCause == "PreemptedDueToClusterQueueReclaim" {
			evictedCQReclaim += cnt
		}
	}
	stats.InCohortReclamation = math.Max(stats.PreemptionsByReason["InCohortReclamation"], evictedInCohortReclam)
	stats.ReclaimWhileBorrowing = math.Max(stats.PreemptionsByReason["InCohortReclaimWhileBorrowing"], evictedReclaimWhileBorrowing)
	stats.ClusterQueueReclaim = math.Max(stats.PreemptionsByReason["PreemptedDueToClusterQueueReclaim"], evictedCQReclaim)
	stats.TotalReclaims = stats.InCohortReclamation + stats.ReclaimWhileBorrowing + stats.ClusterQueueReclaim
	return stats
}

// ComputeEvictionsAndReclaimsStats computes structured eviction, reclaim, and preemption counters
// for one cluster from start onward (Section 5.3).
func ComputeEvictionsAndReclaimsStats(rangeByName map[string][]Series, start float64) EvictionsAndReclaimsStats {
	return ComputeEvictionsAndReclaimsStatsInWindow(rangeByName, start, math.Inf(1))
}

// MergeEvictionsAndReclaimsStats additively sums per-cluster eviction, reclaim, and preemption stats
// across independent clusters.
func MergeEvictionsAndReclaimsStats(clusterStats []EvictionsAndReclaimsStats) EvictionsAndReclaimsStats {
	merged := EvictionsAndReclaimsStats{
		OtherPreemptions:       make(map[string]float64),
		PreemptionsByReason:    make(map[string]float64),
		EvictionsByReasonCause: make(map[EvictionReasonKey]float64),
	}
	for _, st := range clusterStats {
		merged.TotalEvictions += st.TotalEvictions
		merged.TotalUniqueEvictions += st.TotalUniqueEvictions
		merged.TotalPreemptions += st.TotalPreemptions
		merged.ReclaimsFromPreempted += st.ReclaimsFromPreempted
		merged.InCQPreemptions += st.InCQPreemptions
		merged.FairSharingPreemptions += st.FairSharingPreemptions
		merged.ConfigurablePreemptions += st.ConfigurablePreemptions
		merged.InCohortReclamation += st.InCohortReclamation
		merged.ReclaimWhileBorrowing += st.ReclaimWhileBorrowing
		merged.ClusterQueueReclaim += st.ClusterQueueReclaim
		merged.TotalReclaims += st.TotalReclaims
		for reason, cnt := range st.OtherPreemptions {
			merged.OtherPreemptions[reason] += cnt
		}
		for reason, cnt := range st.PreemptionsByReason {
			merged.PreemptionsByReason[reason] += cnt
		}
		for key, cnt := range st.EvictionsByReasonCause {
			merged.EvictionsByReasonCause[key] += cnt
		}
	}
	return merged
}

// FormatEvictionsAndReclaimsRows formats structured eviction/reclaim/preemption stats
// into Section 5.3 summary and breakdown table rows.
func FormatEvictionsAndReclaimsRows(stats EvictionsAndReclaimsStats) (summaryRows [][]string, breakdownRows [][]string) {
	preemptionDetailParts := []string{
		fmt.Sprintf("InClusterQueue=%d", int(math.RoundToEven(stats.InCQPreemptions))),
		fmt.Sprintf("Reclaims=%d", int(math.RoundToEven(stats.ReclaimsFromPreempted))),
		fmt.Sprintf("FairSharing=%d", int(math.RoundToEven(stats.FairSharingPreemptions))),
	}
	if stats.ConfigurablePreemptions > 0 {
		preemptionDetailParts = append(preemptionDetailParts, fmt.Sprintf("ConfigurablePreemption=%d", int(math.RoundToEven(stats.ConfigurablePreemptions))))
	}
	for _, r := range slices.Sorted(maps.Keys(stats.OtherPreemptions)) {
		preemptionDetailParts = append(preemptionDetailParts, fmt.Sprintf("%s=%d", r, int(math.RoundToEven(stats.OtherPreemptions[r]))))
	}

	reclaimDetailParts := []string{
		fmt.Sprintf("InCohortReclamation=%d", int(math.RoundToEven(stats.InCohortReclamation))),
		fmt.Sprintf("InCohortReclaimWhileBorrowing=%d", int(math.RoundToEven(stats.ReclaimWhileBorrowing))),
	}
	if stats.ClusterQueueReclaim > 0 {
		reclaimDetailParts = append(reclaimDetailParts, fmt.Sprintf("PreemptedDueToClusterQueueReclaim=%d", int(math.RoundToEven(stats.ClusterQueueReclaim))))
	}

	summaryRows = [][]string{
		{
			"Total Evictions",
			"kueue_evicted_workloads_total",
			strconv.Itoa(int(math.RoundToEven(stats.TotalEvictions))),
			fmt.Sprintf("Unique workloads evicted once: %d", int(math.RoundToEven(stats.TotalUniqueEvictions))),
		},
		{
			"Total Reclaims",
			"kueue_preempted_workloads_total",
			strconv.Itoa(int(math.RoundToEven(stats.TotalReclaims))),
			strings.Join(reclaimDetailParts, ", "),
		},
		{
			"Total Preemptions",
			"kueue_preempted_workloads_total",
			strconv.Itoa(int(math.RoundToEven(stats.TotalPreemptions))),
			strings.Join(preemptionDetailParts, ", "),
		},
	}

	evKeys := slices.SortedFunc(maps.Keys(stats.EvictionsByReasonCause), compareEvictionReasonKey)

	breakdownRows = make([][]string, 0, len(evKeys)+len(stats.PreemptionsByReason))
	for _, k := range evKeys {
		breakdownRows = append(breakdownRows, []string{
			"Eviction (by reason/priority)",
			fmt.Sprintf("reason=%s, underlying_cause=%s, priority_class=%s", k.Reason, k.UnderlyingCause, k.PriorityClass),
			strconv.Itoa(int(math.RoundToEven(stats.EvictionsByReasonCause[k]))),
		})
	}

	for _, r := range slices.Sorted(maps.Keys(stats.PreemptionsByReason)) {
		brkType := "Preemption (by reason)"
		if reclaimReasons[r] {
			brkType = "Reclaim (by reason)"
		}
		breakdownRows = append(breakdownRows, []string{
			brkType,
			fmt.Sprintf("reason=%s", r),
			strconv.Itoa(int(math.RoundToEven(stats.PreemptionsByReason[r]))),
		})
	}

	return summaryRows, breakdownRows
}

// ReportAggregatedEvictionsAndReclaimsInWindow computes and formats Section 5.3 eviction and
// reclaim tables bounded to [start, end].
func ReportAggregatedEvictionsAndReclaimsInWindow(rangeByName map[string][]Series, start, end float64) (summaryRows [][]string, breakdownRows [][]string) {
	return FormatEvictionsAndReclaimsRows(ComputeEvictionsAndReclaimsStatsInWindow(rangeByName, start, end))
}

// ReportAggregatedEvictionsAndReclaims computes and formats Section 5.3 eviction and reclaim tables.
func ReportAggregatedEvictionsAndReclaims(rangeByName map[string][]Series, start float64) (summaryRows [][]string, breakdownRows [][]string) {
	return ReportAggregatedEvictionsAndReclaimsInWindow(rangeByName, start, math.Inf(1))
}
