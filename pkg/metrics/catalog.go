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

// Package metrics provides Kueue Prometheus catalog querying, statistical aggregations,
// physical cluster saturation accounting (Section 5.4), and MultiKueue fleet reporting.
package metrics

import (
	"cmp"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// MetricType represents Prometheus metric types exported by Kueue.
type MetricType string

const (
	// MetricTypeGauge is an instantaneous value that can go up or down (P50, P90, P99, AVG).
	MetricTypeGauge MetricType = "GAUGE"
	// MetricTypeCounter is a monotonically increasing cumulative counter (sliding-window increase).
	MetricTypeCounter MetricType = "COUNTER"
	// MetricTypeHistogram is a cumulative bucketed observation set (_bucket, _sum, _count).
	MetricTypeHistogram MetricType = "HISTOGRAM"
)

// MetricSpec is the declarative specification of a single Kueue Prometheus metric.
type MetricSpec struct {
	Section    string
	Name       string
	MetricType MetricType
}

// KueueMetricsCatalog holds all 68 canonical Kueue Prometheus metrics grouped by
// documentation section and ordered alphabetically by metric name within each section.
// Source of truth: https://kueue.sigs.k8s.io/docs/reference/metrics/
var KueueMetricsCatalog = []MetricSpec{
	// Section 1: Kueue Health (8 metrics)
	{Section: "Kueue Health", Name: "kueue_admission_attempt_duration_seconds", MetricType: MetricTypeHistogram},
	{Section: "Kueue Health", Name: "kueue_admission_attempts_total", MetricType: MetricTypeCounter},
	{Section: "Kueue Health", Name: "kueue_pod_scheduling_gate_removal_seconds", MetricType: MetricTypeHistogram},
	{Section: "Kueue Health", Name: "kueue_workload_creation_latency_seconds", MetricType: MetricTypeHistogram},
	{Section: "Kueue Health", Name: "multikueue_cluster_status", MetricType: MetricTypeGauge},
	{Section: "Kueue Health", Name: "multikueue_workloads_admitted_total", MetricType: MetricTypeCounter},
	{Section: "Kueue Health", Name: "multikueue_workloads_dispatched_total", MetricType: MetricTypeCounter},
	{Section: "Kueue Health", Name: "multikueue_workloads_evicted_total", MetricType: MetricTypeCounter},

	// Section 2: ClusterQueue Status (25 metrics)
	{Section: "ClusterQueue Status", Name: "kueue_admission_checks_wait_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "ClusterQueue Status", Name: "kueue_admission_cycle_preemption_skips", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Status", Name: "kueue_admission_wait_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "ClusterQueue Status", Name: "kueue_admitted_active_workloads", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Status", Name: "kueue_admitted_workloads_total", MetricType: MetricTypeCounter},
	{Section: "ClusterQueue Status", Name: "kueue_build_info", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Status", Name: "kueue_cluster_queue_info", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Status", Name: "kueue_cluster_queue_resource_pending", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Status", Name: "kueue_cluster_queue_status", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Status", Name: "kueue_evicted_workloads_once_total", MetricType: MetricTypeCounter},
	{Section: "ClusterQueue Status", Name: "kueue_evicted_workloads_total", MetricType: MetricTypeCounter},
	{Section: "ClusterQueue Status", Name: "kueue_execution_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "ClusterQueue Status", Name: "kueue_finished_workloads", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Status", Name: "kueue_finished_workloads_total", MetricType: MetricTypeCounter},
	{Section: "ClusterQueue Status", Name: "kueue_pending_scheduling_hashes", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Status", Name: "kueue_pending_workloads", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Status", Name: "kueue_pods_ready_to_evicted_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "ClusterQueue Status", Name: "kueue_preempted_workloads_total", MetricType: MetricTypeCounter},
	{Section: "ClusterQueue Status", Name: "kueue_preemption_target_recomputations_total", MetricType: MetricTypeCounter},
	{Section: "ClusterQueue Status", Name: "kueue_quota_reserved_wait_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "ClusterQueue Status", Name: "kueue_quota_reserved_workloads_total", MetricType: MetricTypeCounter},
	{Section: "ClusterQueue Status", Name: "kueue_replaced_workload_slices_total", MetricType: MetricTypeCounter},
	{Section: "ClusterQueue Status", Name: "kueue_reserving_active_workloads", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Status", Name: "kueue_unadmitted_workloads", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Status", Name: "kueue_workload_eviction_latency_seconds", MetricType: MetricTypeHistogram},

	// Section 3: LocalQueue Status (17 metrics)
	{Section: "LocalQueue Status", Name: "kueue_local_queue_admission_checks_wait_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_admission_fair_sharing_usage", MetricType: MetricTypeGauge},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_admission_wait_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_admitted_active_workloads", MetricType: MetricTypeGauge},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_admitted_workloads_total", MetricType: MetricTypeCounter},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_evicted_workloads_total", MetricType: MetricTypeCounter},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_execution_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_finished_workloads", MetricType: MetricTypeGauge},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_finished_workloads_total", MetricType: MetricTypeCounter},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_pending_workloads", MetricType: MetricTypeGauge},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_quota_reserved_wait_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_quota_reserved_workloads_total", MetricType: MetricTypeCounter},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_reserving_active_workloads", MetricType: MetricTypeGauge},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_resource_reservation", MetricType: MetricTypeGauge},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_resource_usage", MetricType: MetricTypeGauge},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_status", MetricType: MetricTypeGauge},
	{Section: "LocalQueue Status", Name: "kueue_local_queue_unadmitted_workloads", MetricType: MetricTypeGauge},

	// Section 4: Cohort Status (6 metrics)
	{Section: "Cohort Status", Name: "kueue_cohort_info", MetricType: MetricTypeGauge},
	{Section: "Cohort Status", Name: "kueue_cohort_subtree_admitted_active_workloads", MetricType: MetricTypeGauge},
	{Section: "Cohort Status", Name: "kueue_cohort_subtree_admitted_workloads_total", MetricType: MetricTypeCounter},
	{Section: "Cohort Status", Name: "kueue_cohort_subtree_quota", MetricType: MetricTypeGauge},
	{Section: "Cohort Status", Name: "kueue_cohort_subtree_resource_reservations", MetricType: MetricTypeGauge},
	{Section: "Cohort Status", Name: "kueue_cohort_weighted_share", MetricType: MetricTypeGauge},

	// Section 5: ClusterQueue Resources (Optional) (6 metrics)
	{Section: "ClusterQueue Resources (Optional)", Name: "kueue_cluster_queue_borrowing_limit", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Resources (Optional)", Name: "kueue_cluster_queue_lending_limit", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Resources (Optional)", Name: "kueue_cluster_queue_nominal_quota", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Resources (Optional)", Name: "kueue_cluster_queue_resource_reservation", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Resources (Optional)", Name: "kueue_cluster_queue_resource_usage", MetricType: MetricTypeGauge},
	{Section: "ClusterQueue Resources (Optional)", Name: "kueue_cluster_queue_weighted_share", MetricType: MetricTypeGauge},

	// Section 6: WaitForPodsReady (Optional) (6 metrics)
	{Section: "WaitForPodsReady (Optional)", Name: "kueue_admitted_until_ready_wait_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "WaitForPodsReady (Optional)", Name: "kueue_local_queue_admitted_until_ready_wait_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "WaitForPodsReady (Optional)", Name: "kueue_local_queue_ready_wait_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "WaitForPodsReady (Optional)", Name: "kueue_local_queue_workload_recovery_wait_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "WaitForPodsReady (Optional)", Name: "kueue_ready_wait_time_seconds", MetricType: MetricTypeHistogram},
	{Section: "WaitForPodsReady (Optional)", Name: "kueue_workload_recovery_wait_time_seconds", MetricType: MetricTypeHistogram},
}

// IgnoredLabels lists Prometheus metadata labels stripped by FormatLabels.
var IgnoredLabels = map[string]bool{
	"__name__":     true,
	"instance":     true,
	"job":          true,
	"component":    true,
	"replica_role": true,
}

// FormatLabels formats metric labels into sorted newline-separated `k=v` pairs,
// stripping IgnoredLabels, extraExclude, and empty-string values. Returns "default" when empty.
func FormatLabels(metric map[string]string, extraExclude map[string]bool) string {
	if len(metric) == 0 {
		return "default"
	}
	keys := make([]string, 0, len(metric))
	for k, v := range metric {
		if IgnoredLabels[k] || extraExclude[k] || v == "" {
			continue
		}
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return "default"
	}
	slices.Sort(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(metric[k])
	}
	return b.String()
}

// RawSeriesIdentity returns a canonical collision-free string key representing ALL raw
// Prometheus labels except `__name__` (and extraExclude), preserving pod/instance/replica_role
// so per-replica counter and histogram deltas never collide or overwrite each other.
func RawSeriesIdentity(metric map[string]string, extraExclude map[string]bool) string {
	if len(metric) == 0 {
		return ""
	}
	keys := make([]string, 0, len(metric))
	for k := range metric {
		if k == "__name__" || extraExclude[k] {
			continue
		}
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return ""
	}
	slices.Sort(keys)
	var b strings.Builder
	for _, k := range keys {
		v := metric[k]
		b.WriteString(strconv.Itoa(len(k)))
		b.WriteByte(':')
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(strconv.Itoa(len(v)))
		b.WriteByte(':')
		b.WriteString(v)
		b.WriteByte(';')
	}
	return b.String()
}

func isPriorityTokenSep(r rune) bool {
	return r == '-' || r == '_' || r == '.' || r == '/' || unicode.IsSpace(r)
}

func isPriorityNegationToken(tok string) bool {
	switch tok {
	case "non", "not", "un", "no":
		return true
	default:
		return false
	}
}

func priorityTokenTier(tok string) int {
	switch tok {
	case "hero", "urgent", "critical":
		return 0
	case "high":
		return 1
	case "med", "medium", "mid", "normal":
		return 2
	case "low", "bg", "background":
		return 3
	default:
		return 4
	}
}

// PrioritySortKey returns (tier, priorityClass) ordering workload priority classes
// from highest to lowest tier, then lexicographically, using word/token boundary matching
// (splitting on [-_./\s]+ and ignoring tokens preceded by negation prefixes like "non-").
func PrioritySortKey(priorityClass string) (int, string) {
	tokens := strings.FieldsFunc(strings.ToLower(priorityClass), isPriorityTokenSep)
	bestTier := 4
	for i, tok := range tokens {
		if i > 0 && isPriorityNegationToken(tokens[i-1]) {
			continue
		}
		if tier := priorityTokenTier(tok); tier < bestTier {
			bestTier = tier
		}
	}
	return bestTier, priorityClass
}

// ComparePriorityClass compares two priority class names using PrioritySortKey.
func ComparePriorityClass(a, b string) int {
	ta, sa := PrioritySortKey(a)
	tb, sb := PrioritySortKey(b)
	return cmp.Or(cmp.Compare(ta, tb), cmp.Compare(sa, sb))
}

// ComparePriorityClassWithValues compares two priority class names using actual
// WorkloadPriorityClass numeric values (descending) when present in priorityValues,
// falling back to ComparePriorityClass when neither has a known numeric value.
func ComparePriorityClassWithValues(a, b string, priorityValues map[string]int32) int {
	va, okA := priorityValues[a]
	vb, okB := priorityValues[b]
	switch {
	case okA && okB:
		if va != vb {
			return cmp.Compare(vb, va)
		}
		return cmp.Compare(a, b)
	case okA:
		return -1
	case okB:
		return 1
	default:
		return ComparePriorityClass(a, b)
	}
}

// BuildCatalogRangeChunkSelectors groups non-histogram catalog metrics by section into
// smaller PromQL selectors for HTTP 422 sample-cap fallback chunking.
func BuildCatalogRangeChunkSelectors(catalog []MetricSpec) []struct {
	Section string
	Metrics []string
	Expr    string
} {
	if len(catalog) == 0 {
		catalog = KueueMetricsCatalog
	}
	var order []string
	bySection := make(map[string][]string)
	for _, spec := range catalog {
		if spec.MetricType == MetricTypeHistogram {
			continue
		}
		if _, seen := bySection[spec.Section]; !seen {
			order = append(order, spec.Section)
		}
		bySection[spec.Section] = append(bySection[spec.Section], spec.Name)
	}
	out := make([]struct {
		Section string
		Metrics []string
		Expr    string
	}, 0, len(order))
	for _, sec := range order {
		names := bySection[sec]
		escaped := make([]string, len(names))
		for i, n := range names {
			escaped[i] = regexp.QuoteMeta(n)
		}
		out = append(out, struct {
			Section string
			Metrics []string
			Expr    string
		}{
			Section: sec,
			Metrics: names,
			Expr:    fmt.Sprintf(`{__name__=~"%s"}`, strings.Join(escaped, "|")),
		})
	}
	return out
}

// BuildCatalogPromQLSelectors derives batch PromQL range, end-instant, and start-histogram
// selectors dynamically from catalog (defaults to KueueMetricsCatalog when nil/empty).
func BuildCatalogPromQLSelectors(catalog []MetricSpec) (rangeExpr, endInstantExpr, startHistExpr string) {
	if len(catalog) == 0 {
		catalog = KueueMetricsCatalog
	}
	prefixSet := make(map[string]struct{})
	for _, spec := range catalog {
		if idx := strings.IndexByte(spec.Name, '_'); idx > 0 {
			prefixSet[spec.Name[:idx]] = struct{}{}
		}
	}
	prefixes := slices.Sorted(maps.Keys(prefixSet))
	if len(prefixes) == 0 {
		prefixes = []string{"kueue", "multikueue"}
	}
	escaped := make([]string, len(prefixes))
	for i, p := range prefixes {
		escaped[i] = regexp.QuoteMeta(p)
	}
	prefixGroup := "(?:" + strings.Join(escaped, "|") + ")"
	rangeExpr = fmt.Sprintf(`{__name__=~"%s_.*",__name__!~".*_(bucket|sum|count)"}`, prefixGroup)
	endInstantExpr = fmt.Sprintf(`{__name__=~"%s_.*_(bucket|sum|count)|%s_.*_total"}`, prefixGroup, prefixGroup)
	startHistExpr = fmt.Sprintf(`{__name__=~"%s_.*_(bucket|sum|count)"}`, prefixGroup)
	return rangeExpr, endInstantExpr, startHistExpr
}
