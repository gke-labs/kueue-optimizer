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
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// WaitTimeDistribution holds exact summary statistics for a group of Workload admission wait times.
type WaitTimeDistribution struct {
	PriorityClass string  `json:"priorityClass"`
	Count         int     `json:"count"`
	P50Sec        float64 `json:"p50Sec"`
	P90Sec        float64 `json:"p90Sec"`
	P99Sec        float64 `json:"p99Sec"`
	AvgSec        float64 `json:"avgSec"`
	MaxSec        float64 `json:"maxSec"`
}

// ExactWorkloadWaitSummary holds first-admission wait times computed from typed unpreempted
// Workloads in ClusterSnapshot (1-second RFC3339 granularity).
type ExactWorkloadWaitSummary struct {
	ByPriority               []WaitTimeDistribution `json:"byPriority"`
	Overall                  *WaitTimeDistribution  `json:"overall,omitempty"`
	ExcludedPreemptedCount   int                    `json:"excludedPreemptedCount"`
	ExcludedNotAdmittedCount int                    `json:"excludedNotAdmittedCount"`
}

// StarvationSummary captures end-of-window workload starvation metrics from ClusterSnapshot.
type StarvationSummary struct {
	UnadmittedCount      int     `json:"unadmittedCount"`
	MaxUnadmittedWaitSec float64 `json:"maxUnadmittedWaitSec"`
}

func extractLegacyPriorityClassNames(snapshot map[string]any) map[NamespacedKey]string {
	if snapshot == nil {
		return nil
	}
	var out map[NamespacedKey]string
	for _, rawWL := range schema.SliceOfMaps(snapshot["workloads"]) {
		spec := schema.AsMap(rawWL["spec"])
		if pcName := strings.TrimSpace(schema.AsString(spec["priorityClassName"])); pcName != "" {
			if out == nil {
				out = make(map[NamespacedKey]string)
			}
			out[NamespacedKey{
				Namespace: defaultNamespace(schema.MetaNamespace(rawWL)),
				Name:      schema.MetaName(rawWL),
			}] = pcName
		}
	}
	return out
}

func workloadPriorityClassName(wl *kueuev1beta2.Workload, legacyNames map[NamespacedKey]string) string {
	if wl == nil {
		return "<none>"
	}
	if wl.Spec.PriorityClassRef != nil {
		if name := strings.TrimSpace(wl.Spec.PriorityClassRef.Name); name != "" {
			return name
		}
	}
	if legacyNames != nil {
		key := NamespacedKey{Namespace: defaultNamespace(wl.Namespace), Name: wl.Name}
		if name := strings.TrimSpace(legacyNames[key]); name != "" {
			return name
		}
	}
	if name := strings.TrimSpace(wl.Labels["kueue.x-k8s.io/priority-class"]); name != "" {
		return name
	}
	for i := range wl.Spec.PodSets {
		if name := strings.TrimSpace(wl.Spec.PodSets[i].Template.Spec.PriorityClassName); name != "" {
			return name
		}
	}
	return "<none>"
}

// ExtractPriorityClassValues extracts WorkloadPriorityClass numeric values from a typed
// ClusterSnapshot, supplemented by any observed spec.priority values on decoded Workloads.
func ExtractPriorityClassValues(snap *k8sclient.TypedClusterSnapshot, legacyNames map[NamespacedKey]string) map[string]int32 {
	if snap == nil {
		return nil
	}
	out := make(map[string]int32, len(snap.PriorityClasses))
	for k, v := range snap.PriorityClasses {
		if name := strings.TrimSpace(k); name != "" {
			out[name] = v
		}
	}
	for i := range snap.Workloads {
		wl := &snap.Workloads[i]
		if wl.Spec.Priority == nil {
			continue
		}
		pcName := workloadPriorityClassName(wl, legacyNames)
		if pcName != "" && pcName != "<none>" {
			if _, exists := out[pcName]; !exists {
				out[pcName] = *wl.Spec.Priority
			}
		}
	}
	return out
}

func workloadWasPreemptedOrRequeued(wl *kueuev1beta2.Workload) bool {
	if wl == nil {
		return false
	}
	if wl.Status.AccumulatedPastExecutionTimeSeconds != nil && *wl.Status.AccumulatedPastExecutionTimeSeconds > 0 {
		return true
	}
	if wl.Status.RequeueState != nil && wl.Status.RequeueState.Count != nil && *wl.Status.RequeueState.Count > 0 {
		return true
	}
	if wl.Status.SchedulingStats != nil && len(wl.Status.SchedulingStats.Evictions) > 0 {
		return true
	}
	if getTypedCondition(wl.Status.Conditions, "Evicted") != nil || getTypedCondition(wl.Status.Conditions, "Preempted") != nil {
		return true
	}
	return false
}

// ComputeExactWorkloadWaitTimes computes first-admission wait time distributions
// (P50 / P90 / P99 / AVG / MAX, overall and per priority class) directly from typed
// unpreempted kueuev1beta2.Workload objects (CreationTimestamp -> Admitted LastTransitionTime).
// Preempted/re-admitted workloads are excluded (and counted in ExcludedPreemptedCount) because
// Kueue overwrites Admitted.LastTransitionTime on re-admission, which would contaminate wait
// time with prior execution time.
func ComputeExactWorkloadWaitTimes(
	snap *k8sclient.TypedClusterSnapshot,
	startEpoch, endEpoch float64,
	legacyNames map[NamespacedKey]string,
) *ExactWorkloadWaitSummary {
	if snap == nil || len(snap.Workloads) == 0 {
		return nil
	}
	hasWindow := endEpoch > startEpoch && isFiniteFloat(startEpoch) && isFiniteFloat(endEpoch)
	priorityValues := ExtractPriorityClassValues(snap, legacyNames)

	waitsByPrio := make(map[string][]float64)
	var allWaits []float64
	excludedPreempted := 0
	excludedNotAdmitted := 0

	for _, wl := range iterDeduplicatedTypedWorkloads(snap.Workloads) {
		if wl.Spec.Active != nil && !*wl.Spec.Active {
			continue
		}
		tCreated, okCreated := timeToEpoch(wl.CreationTimestamp.Time)
		cAdmitted := getTypedCondition(wl.Status.Conditions, "Admitted")
		if cAdmitted == nil || cAdmitted.Status != metav1.ConditionTrue {
			if !hasWindow || !okCreated || tCreated <= endEpoch+1e-6 {
				cFin := getTypedCondition(wl.Status.Conditions, "Finished")
				finTrue := cFin != nil && cFin.Status == metav1.ConditionTrue
				finBeforeStart := false
				if finTrue && hasWindow {
					if tFin, okFin := timeToEpoch(cFin.LastTransitionTime.Time); okFin && tFin <= startEpoch {
						finBeforeStart = true
					}
				}
				if !finBeforeStart {
					if workloadWasPreemptedOrRequeued(wl) {
						excludedPreempted++
					} else if !finTrue {
						excludedNotAdmitted++
					}
				}
			}
			continue
		}
		tAdmit, okAdmit := timeToEpoch(cAdmitted.LastTransitionTime.Time)
		if !okCreated || !okAdmit {
			continue
		}
		if hasWindow {
			if cFin := getTypedCondition(wl.Status.Conditions, "Finished"); cFin != nil && cFin.Status == metav1.ConditionTrue {
				if tFin, okFin := timeToEpoch(cFin.LastTransitionTime.Time); okFin && tFin <= startEpoch {
					continue
				}
			}
			if tAdmit < math.Floor(startEpoch)-1e-6 {
				continue
			}
			if tAdmit > endEpoch+1e-6 {
				if tCreated <= endEpoch+1e-6 {
					if workloadWasPreemptedOrRequeued(wl) {
						excludedPreempted++
					} else {
						excludedNotAdmitted++
					}
				}
				continue
			}
		}
		if workloadWasPreemptedOrRequeued(wl) {
			excludedPreempted++
			continue
		}
		waitSec := math.Max(0.0, tAdmit-tCreated)
		pc := workloadPriorityClassName(wl, legacyNames)
		waitsByPrio[pc] = append(waitsByPrio[pc], waitSec)
		allWaits = append(allWaits, waitSec)
	}

	if len(allWaits) == 0 {
		if excludedPreempted == 0 && excludedNotAdmitted == 0 {
			return nil
		}
		return &ExactWorkloadWaitSummary{
			ByPriority:               []WaitTimeDistribution{},
			ExcludedPreemptedCount:   excludedPreempted,
			ExcludedNotAdmittedCount: excludedNotAdmitted,
		}
	}

	buildDist := func(prio string, samples []float64) WaitTimeDistribution {
		st := schema.CalcSummaryStats(samples)
		return WaitTimeDistribution{
			PriorityClass: prio,
			Count:         len(samples),
			P50Sec:        st.P50,
			P90Sec:        st.P90,
			P99Sec:        st.P99,
			AvgSec:        st.Avg,
			MaxSec:        st.Max,
		}
	}

	prios := slices.SortedFunc(maps.Keys(waitsByPrio), func(a, b string) int {
		return ComparePriorityClassWithValues(a, b, priorityValues)
	})
	byPrio := make([]WaitTimeDistribution, 0, len(prios))
	for _, p := range prios {
		byPrio = append(byPrio, buildDist(p, waitsByPrio[p]))
	}
	overall := buildDist("ALL (Across All Priorities)", allWaits)
	return &ExactWorkloadWaitSummary{
		ByPriority:               byPrio,
		Overall:                  &overall,
		ExcludedPreemptedCount:   excludedPreempted,
		ExcludedNotAdmittedCount: excludedNotAdmitted,
	}
}

// ComputeExactWorkloadWaitTimesFromSnapshot decodes a raw cluster snapshot map and computes
// exact workload admission wait time distributions.
func ComputeExactWorkloadWaitTimesFromSnapshot(snapshot map[string]any, startEpoch, endEpoch float64) *ExactWorkloadWaitSummary {
	if snapshot == nil {
		return nil
	}
	return ComputeExactWorkloadWaitTimes(
		k8sclient.DecodeTypedClusterSnapshot(snapshot),
		startEpoch,
		endEpoch,
		extractLegacyPriorityClassNames(snapshot),
	)
}

// FormatExactWaitTimeRows formats an ExactWorkloadWaitSummary into Section 5.2b table rows.
func FormatExactWaitTimeRows(summary *ExactWorkloadWaitSummary) [][]string {
	if summary == nil || len(summary.ByPriority) == 0 {
		return [][]string{}
	}
	formatDist := func(d WaitTimeDistribution) []string {
		return []string{
			d.PriorityClass,
			schema.FormatNum(d.P50Sec, "s", false),
			schema.FormatNum(d.P90Sec, "s", false),
			schema.FormatNum(d.P99Sec, "s", false),
			schema.FormatNum(d.AvgSec, "s", false),
			schema.FormatNum(d.MaxSec, "s", false),
			strconv.Itoa(d.Count),
		}
	}
	rows := make([][]string, 0, len(summary.ByPriority)+1)
	for _, d := range summary.ByPriority {
		rows = append(rows, formatDist(d))
	}
	if len(summary.ByPriority) > 1 && summary.Overall != nil {
		rows = append(rows, formatDist(*summary.Overall))
	}
	return rows
}

// ComputeStarvationSummary computes end-of-window workload starvation metrics
// (UnadmittedCount and MaxUnadmittedWaitSec) from typed Workloads in ClusterSnapshot.
func ComputeStarvationSummary(snap *k8sclient.TypedClusterSnapshot, startEpoch, endEpoch float64) *StarvationSummary {
	if snap == nil {
		return nil
	}
	if _, ok := validEvalWindow(startEpoch, endEpoch); !ok {
		return nil
	}
	summary := &StarvationSummary{}
	for _, wl := range iterDeduplicatedTypedWorkloads(snap.Workloads) {
		if cAdm := getTypedCondition(wl.Status.Conditions, "Admitted"); cAdm != nil && cAdm.Status == metav1.ConditionTrue {
			if tAdm, okAdm := timeToEpoch(cAdm.LastTransitionTime.Time); !okAdm || tAdm <= endEpoch+1e-6 {
				continue
			}
		}
		if cFin := getTypedCondition(wl.Status.Conditions, "Finished"); cFin != nil && cFin.Status == metav1.ConditionTrue {
			if tFin, okFin := timeToEpoch(cFin.LastTransitionTime.Time); !okFin || tFin <= endEpoch+1e-6 {
				continue
			}
		}
		if wl.Spec.Active != nil && !*wl.Spec.Active {
			continue
		}
		tCreated, hasCreated := timeToEpoch(wl.CreationTimestamp.Time)
		if hasCreated && tCreated > endEpoch+1e-6 {
			continue
		}
		summary.UnadmittedCount++
		waitStart := 0.0
		hasWaitStart := false
		if hasCreated {
			waitStart = tCreated
			hasWaitStart = true
		}
		if cEv := getTypedCondition(wl.Status.Conditions, "Evicted"); cEv != nil && cEv.Status == metav1.ConditionTrue {
			if tEv, okEv := timeToEpoch(cEv.LastTransitionTime.Time); okEv && tEv <= endEpoch && (!hasWaitStart || tEv > waitStart) {
				waitStart = tEv
				hasWaitStart = true
			}
		}
		if hasWaitStart {
			waitSec := math.Max(0.0, endEpoch-waitStart)
			if waitSec > summary.MaxUnadmittedWaitSec {
				summary.MaxUnadmittedWaitSec = waitSec
			}
		}
	}
	return summary
}

// ComputeStarvationSummaryFromSnapshot decodes a raw cluster snapshot map and computes
// end-of-window workload starvation metrics.
func ComputeStarvationSummaryFromSnapshot(snapshot map[string]any, startEpoch, endEpoch float64) *StarvationSummary {
	if snapshot == nil {
		return nil
	}
	return ComputeStarvationSummary(k8sclient.DecodeTypedClusterSnapshot(snapshot), startEpoch, endEpoch)
}
