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
	"sort"
	"strconv"
	"strings"
)

// Exact canonical Kueue preemption/eviction reason labels for cohort reclaims and fair sharing.
var (
	reclaimReasons = map[string]bool{
		"InCohortReclamation":           true,
		"InCohortReclaimWhileBorrowing": true,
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
	TotalReclaims           float64
}

// ComputeEvictionsAndReclaimsStats computes structured eviction, reclaim, and preemption counters
// for one cluster over [start, end] (Section 5.3).
func ComputeEvictionsAndReclaimsStats(rangeByName map[string][]Series, start float64) EvictionsAndReclaimsStats {
	evictedSeries := rangeByName["kueue_evicted_workloads_total"]
	evictedOnceSeries := rangeByName["kueue_evicted_workloads_once_total"]
	preemptedSeries := rangeByName["kueue_preempted_workloads_total"]

	stats := EvictionsAndReclaimsStats{
		OtherPreemptions:       make(map[string]float64),
		PreemptionsByReason:    make(map[string]float64),
		EvictionsByReasonCause: make(map[EvictionReasonKey]float64),
	}

	for _, s := range evictedSeries {
		inc := CounterSeriesTotalIncrease(s, start)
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
		if inc := CounterSeriesTotalIncrease(s, start); inc > 0 {
			stats.TotalUniqueEvictions += inc
		}
	}

	for _, s := range preemptedSeries {
		inc := CounterSeriesTotalIncrease(s, start)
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
	for k, cnt := range stats.EvictionsByReasonCause {
		if k.Reason == "InCohortReclamation" || k.UnderlyingCause == "InCohortReclamation" {
			evictedInCohortReclam += cnt
		}
		if k.Reason == "InCohortReclaimWhileBorrowing" || k.UnderlyingCause == "InCohortReclaimWhileBorrowing" {
			evictedReclaimWhileBorrowing += cnt
		}
	}
	stats.InCohortReclamation = math.Max(stats.PreemptionsByReason["InCohortReclamation"], evictedInCohortReclam)
	stats.ReclaimWhileBorrowing = math.Max(stats.PreemptionsByReason["InCohortReclaimWhileBorrowing"], evictedReclaimWhileBorrowing)
	stats.TotalReclaims = stats.InCohortReclamation + stats.ReclaimWhileBorrowing
	return stats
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
	otherReasons := make([]string, 0, len(stats.OtherPreemptions))
	for r := range stats.OtherPreemptions {
		otherReasons = append(otherReasons, r)
	}
	sort.Strings(otherReasons)
	for _, r := range otherReasons {
		preemptionDetailParts = append(preemptionDetailParts, fmt.Sprintf("%s=%d", r, int(math.RoundToEven(stats.OtherPreemptions[r]))))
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
			fmt.Sprintf(
				"InCohortReclamation=%d, InCohortReclaimWhileBorrowing=%d",
				int(math.RoundToEven(stats.InCohortReclamation)),
				int(math.RoundToEven(stats.ReclaimWhileBorrowing)),
			),
		},
		{
			"Total Preemptions",
			"kueue_preempted_workloads_total",
			strconv.Itoa(int(math.RoundToEven(stats.TotalPreemptions))),
			strings.Join(preemptionDetailParts, ", "),
		},
	}

	evKeys := make([]EvictionReasonKey, 0, len(stats.EvictionsByReasonCause))
	for k := range stats.EvictionsByReasonCause {
		evKeys = append(evKeys, k)
	}
	sort.Slice(evKeys, func(i, j int) bool {
		if evKeys[i].Reason != evKeys[j].Reason {
			return evKeys[i].Reason < evKeys[j].Reason
		}
		if evKeys[i].UnderlyingCause != evKeys[j].UnderlyingCause {
			return evKeys[i].UnderlyingCause < evKeys[j].UnderlyingCause
		}
		return evKeys[i].PriorityClass < evKeys[j].PriorityClass
	})

	breakdownRows = make([][]string, 0, len(evKeys)+len(stats.PreemptionsByReason))
	for _, k := range evKeys {
		breakdownRows = append(breakdownRows, []string{
			"Eviction (by reason/priority)",
			fmt.Sprintf("reason=%s, underlying_cause=%s, priority_class=%s", k.Reason, k.UnderlyingCause, k.PriorityClass),
			strconv.Itoa(int(math.RoundToEven(stats.EvictionsByReasonCause[k]))),
		})
	}

	preemptReasons := make([]string, 0, len(stats.PreemptionsByReason))
	for r := range stats.PreemptionsByReason {
		preemptReasons = append(preemptReasons, r)
	}
	sort.Strings(preemptReasons)
	for _, r := range preemptReasons {
		breakdownRows = append(breakdownRows, []string{
			"Preemption / Reclaim (by reason)",
			fmt.Sprintf("reason=%s", r),
			strconv.Itoa(int(math.RoundToEven(stats.PreemptionsByReason[r]))),
		})
	}

	return summaryRows, breakdownRows
}

// ReportAggregatedEvictionsAndReclaims computes and formats Section 5.3 eviction and reclaim tables.
func ReportAggregatedEvictionsAndReclaims(rangeByName map[string][]Series, start float64) (summaryRows [][]string, breakdownRows [][]string) {
	return FormatEvictionsAndReclaimsRows(ComputeEvictionsAndReclaimsStats(rangeByName, start))
}
