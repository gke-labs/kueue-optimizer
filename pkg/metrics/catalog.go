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
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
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
	Section     string
	Name        string
	MetricType  MetricType
	Labels      []string
	Description string
}

// KueueMetricsCatalog holds all 68 canonical Kueue Prometheus metrics grouped by
// documentation section and ordered alphabetically by metric name within each section.
// Source of truth: https://kueue.sigs.k8s.io/docs/reference/metrics/
var KueueMetricsCatalog = []MetricSpec{
	// Section 1: Kueue Health (8 metrics)
	{
		Section:     "Kueue Health",
		Name:        "kueue_admission_attempt_duration_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"result", "replica_role"},
		Description: "Latency of an admission attempt (result: success | inadmissible)",
	},
	{
		Section:     "Kueue Health",
		Name:        "kueue_admission_attempts_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"result", "replica_role"},
		Description: "Total number of attempts to admit workloads",
	},
	{
		Section:     "Kueue Health",
		Name:        "kueue_pod_scheduling_gate_removal_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"name", "cluster_queue", "is_group", "replica_role"},
		Description: "Duration from Workload admission to removal of a Pod scheduling gate",
	},
	{
		Section:     "Kueue Health",
		Name:        "kueue_workload_creation_latency_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"job_kind", "replica_role"},
		Description: "Time between job creation and Workload creation per job_kind",
	},
	{
		Section:     "Kueue Health",
		Name:        "multikueue_cluster_status",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cluster_queue", "cluster", "active", "replica_role"},
		Description: "MultiKueue worker cluster active status per manager cluster_queue",
	},
	{
		Section:     "Kueue Health",
		Name:        "multikueue_workloads_admitted_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"cluster_queue", "cluster", "replica_role"},
		Description: "Total remote workload admissions on a MultiKueue worker cluster",
	},
	{
		Section:     "Kueue Health",
		Name:        "multikueue_workloads_dispatched_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"cluster_queue", "cluster", "replica_role"},
		Description: "Total remote workloads created by MultiKueue manager on a worker cluster",
	},
	{
		Section:     "Kueue Health",
		Name:        "multikueue_workloads_evicted_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"cluster_queue", "cluster", "reason", "replica_role"},
		Description: "Total remote workload evictions on a MultiKueue worker cluster",
	},

	// Section 2: ClusterQueue Status (25 metrics)
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_admission_checks_wait_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"cluster_queue", "priority_class", "replica_role"},
		Description: "Time from workload quota reservation until admission per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_admission_cycle_preemption_skips",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cluster_queue", "replica_role"},
		Description: "Workloads in ClusterQueue that had preemption candidates but were skipped",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_admission_wait_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"cluster_queue", "priority_class", "replica_role"},
		Description: "Time between workload creation/requeue and admission per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_admitted_active_workloads",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cluster_queue", "replica_role"},
		Description: "Number of admitted Workloads that are currently active per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_admitted_workloads_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"cluster_queue", "priority_class", "replica_role"},
		Description: "Total number of admitted workloads per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_build_info",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"git_version", "git_commit", "build_date", "go_version", "compiler", "platform"},
		Description: "Kueue build information (constant 1 labeled with version metadata)",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_cluster_queue_info",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cluster_queue", "parent_cohort", "root_cohort", "dynamic_quota_orchestrator", "replica_role"},
		Description: "ClusterQueue hierarchy information (constant 1)",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_cluster_queue_resource_pending",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cluster_queue", "resource", "replica_role"},
		Description: "ClusterQueue total pending resource requests per resource",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_cluster_queue_status",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cluster_queue", "status", "replica_role"},
		Description: "ClusterQueue status indicator (1 for current status)",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_evicted_workloads_once_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"cluster_queue", "reason", "underlying_cause", "priority_class", "replica_role"},
		Description: "Number of unique workload evictions per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_evicted_workloads_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"cluster_queue", "reason", "underlying_cause", "priority_class", "replica_role"},
		Description: "Total number of evicted workloads per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_execution_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"cluster_queue", "priority_class", "replica_role"},
		Description: "Total execution time of a finished admitted workload per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_finished_workloads",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cluster_queue", "replica_role"},
		Description: "Number of finished workloads currently present per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_finished_workloads_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"cluster_queue", "priority_class", "replica_role"},
		Description: "Total number of finished workloads per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_pending_scheduling_hashes",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cluster_queue", "status", "replica_role"},
		Description: "Number of unique pending scheduling equivalence hashes per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_pending_workloads",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cluster_queue", "status", "replica_role"},
		Description: "Number of pending workloads per cluster_queue and status",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_pods_ready_to_evicted_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"cluster_queue", "reason", "underlying_cause", "replica_role"},
		Description: "Seconds between a workload's pods being ready and eviction per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_preempted_workloads_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"preempting_cluster_queue", "reason", "replica_role"},
		Description: "Number of preempted workloads per preempting_cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_preemption_target_recomputations_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"cluster_queue", "result", "replica_role"},
		Description: "Total preemption target recomputations on overlapping targets",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_quota_reserved_wait_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"cluster_queue", "priority_class", "replica_role"},
		Description: "Time between workload creation/requeue and quota reservation per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_quota_reserved_workloads_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"cluster_queue", "priority_class", "replica_role"},
		Description: "Total number of quota-reserved workloads per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_replaced_workload_slices_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"cluster_queue", "replica_role"},
		Description: "Number of replaced workload slices per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_reserving_active_workloads",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cluster_queue", "replica_role"},
		Description: "Number of Workloads currently reserving quota per cluster_queue",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_unadmitted_workloads",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cluster_queue", "reason", "underlying_cause", "replica_role"},
		Description: "Number of unadmitted workloads per cluster_queue, reason, and cause",
	},
	{
		Section:     "ClusterQueue Status",
		Name:        "kueue_workload_eviction_latency_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"cluster_queue", "reason", "replica_role"},
		Description: "Time from workload eviction until workload returns to Pending",
	},

	// Section 3: LocalQueue Status (17 metrics)
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_admission_checks_wait_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"name", "namespace", "priority_class", "replica_role"},
		Description: "Time from quota reservation until admission per local_queue",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_admission_fair_sharing_usage",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"name", "namespace", "cluster_queue", "replica_role"},
		Description: "LocalQueue Admission Fair Sharing resource-weighted usage",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_admission_wait_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"name", "namespace", "priority_class", "replica_role"},
		Description: "Time between workload creation/requeue and admission per local_queue",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_admitted_active_workloads",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"name", "namespace", "replica_role"},
		Description: "Number of admitted Workloads that are active per localQueue",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_admitted_workloads_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"name", "namespace", "priority_class", "replica_role"},
		Description: "Total number of admitted workloads per local_queue",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_evicted_workloads_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"name", "namespace", "reason", "underlying_cause", "priority_class", "replica_role"},
		Description: "Number of evicted workloads per local_queue",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_execution_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"name", "namespace", "priority_class", "replica_role"},
		Description: "Total execution time of a finished admitted workload per local_queue",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_finished_workloads",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"name", "namespace", "replica_role"},
		Description: "Number of finished workloads currently present per local_queue",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_finished_workloads_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"name", "namespace", "priority_class", "replica_role"},
		Description: "Total number of finished workloads per local_queue",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_pending_workloads",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"name", "namespace", "status", "replica_role"},
		Description: "Number of pending workloads per local_queue and status",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_quota_reserved_wait_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"name", "namespace", "priority_class", "replica_role"},
		Description: "Time between workload creation/requeue and quota reservation per local_queue",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_quota_reserved_workloads_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"name", "namespace", "priority_class", "replica_role"},
		Description: "Total number of quota-reserved workloads per local_queue",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_reserving_active_workloads",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"name", "namespace", "replica_role"},
		Description: "Number of Workloads that are reserving quota per localQueue",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_resource_reservation",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"name", "namespace", "flavor", "resource", "replica_role"},
		Description: "LocalQueue total resource reservation across flavors",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_resource_usage",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"name", "namespace", "flavor", "resource", "replica_role"},
		Description: "LocalQueue total resource usage across flavors",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_status",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"name", "namespace", "active", "replica_role"},
		Description: "LocalQueue active status indicator",
	},
	{
		Section:     "LocalQueue Status",
		Name:        "kueue_local_queue_unadmitted_workloads",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"name", "namespace", "cluster_queue", "reason", "underlying_cause", "replica_role"},
		Description: "Number of unadmitted workloads per local_queue, reason, and cause",
	},

	// Section 4: Cohort Status (6 metrics)
	{
		Section:     "Cohort Status",
		Name:        "kueue_cohort_info",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cohort", "parent_cohort", "root_cohort", "dynamic_quota_orchestrator", "replica_role"},
		Description: "Cohort hierarchy information (constant 1)",
	},
	{
		Section:     "Cohort Status",
		Name:        "kueue_cohort_subtree_admitted_active_workloads",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cohort", "replica_role"},
		Description: "Number of admitted Workloads that are active per cohort subtree",
	},
	{
		Section:     "Cohort Status",
		Name:        "kueue_cohort_subtree_admitted_workloads_total",
		MetricType:  MetricTypeCounter,
		Labels:      []string{"cohort", "priority_class", "replica_role"},
		Description: "Total number of admitted workloads per cohort subtree",
	},
	{
		Section:     "Cohort Status",
		Name:        "kueue_cohort_subtree_quota",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cohort", "flavor", "resource", "replica_role"},
		Description: "Cohort nominal quota aggregated within the cohort subtree",
	},
	{
		Section:     "Cohort Status",
		Name:        "kueue_cohort_subtree_resource_reservations",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cohort", "flavor", "resource", "replica_role"},
		Description: "Cohort resource reservations aggregated within the cohort subtree",
	},
	{
		Section:     "Cohort Status",
		Name:        "kueue_cohort_weighted_share",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cohort", "replica_role"},
		Description: "Maximum ratio of usage above nominal quota to lendable resources in Cohort",
	},

	// Section 5: ClusterQueue Resources (Optional) (6 metrics)
	{
		Section:     "ClusterQueue Resources (Optional)",
		Name:        "kueue_cluster_queue_borrowing_limit",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cohort", "cluster_queue", "flavor", "resource", "replica_role"},
		Description: "ClusterQueue resource borrowing limit across flavors",
	},
	{
		Section:     "ClusterQueue Resources (Optional)",
		Name:        "kueue_cluster_queue_lending_limit",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cohort", "cluster_queue", "flavor", "resource", "replica_role"},
		Description: "ClusterQueue resource lending limit across flavors",
	},
	{
		Section:     "ClusterQueue Resources (Optional)",
		Name:        "kueue_cluster_queue_nominal_quota",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cohort", "cluster_queue", "flavor", "resource", "replica_role"},
		Description: "ClusterQueue resource nominal quota across flavors",
	},
	{
		Section:     "ClusterQueue Resources (Optional)",
		Name:        "kueue_cluster_queue_resource_reservation",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cohort", "cluster_queue", "flavor", "resource", "replica_role"},
		Description: "ClusterQueue total resource reservation across flavors",
	},
	{
		Section:     "ClusterQueue Resources (Optional)",
		Name:        "kueue_cluster_queue_resource_usage",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cohort", "cluster_queue", "flavor", "resource", "replica_role"},
		Description: "ClusterQueue total resource usage across flavors",
	},
	{
		Section:     "ClusterQueue Resources (Optional)",
		Name:        "kueue_cluster_queue_weighted_share",
		MetricType:  MetricTypeGauge,
		Labels:      []string{"cluster_queue", "cohort", "replica_role"},
		Description: "ClusterQueue maximum ratio of usage above nominal quota to lendable resources",
	},

	// Section 6: WaitForPodsReady (Optional) (6 metrics)
	{
		Section:     "WaitForPodsReady (Optional)",
		Name:        "kueue_admitted_until_ready_wait_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"cluster_queue", "priority_class", "replica_role"},
		Description: "Time between workload admission and ready condition per cluster_queue",
	},
	{
		Section:     "WaitForPodsReady (Optional)",
		Name:        "kueue_local_queue_admitted_until_ready_wait_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"name", "namespace", "priority_class", "replica_role"},
		Description: "Time between workload admission and ready condition per local_queue",
	},
	{
		Section:     "WaitForPodsReady (Optional)",
		Name:        "kueue_local_queue_ready_wait_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"name", "namespace", "priority_class", "replica_role"},
		Description: "Time between workload creation/requeue and ready condition per local_queue",
	},
	{
		Section:     "WaitForPodsReady (Optional)",
		Name:        "kueue_local_queue_workload_recovery_wait_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"name", "namespace", "priority_class", "replica_role"},
		Description: "Time between workload entering recovery and ready condition per local_queue",
	},
	{
		Section:     "WaitForPodsReady (Optional)",
		Name:        "kueue_ready_wait_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"cluster_queue", "priority_class", "replica_role"},
		Description: "Time between workload creation/requeue and ready condition per cluster_queue",
	},
	{
		Section:     "WaitForPodsReady (Optional)",
		Name:        "kueue_workload_recovery_wait_time_seconds",
		MetricType:  MetricTypeHistogram,
		Labels:      []string{"cluster_queue", "priority_class", "replica_role"},
		Description: "Time between workload entering recovery and ready condition per cluster_queue",
	},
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
		if IgnoredLabels[k] || (extraExclude != nil && extraExclude[k]) || v == "" {
			continue
		}
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return "default"
	}
	sort.Strings(keys)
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
		if k == "__name__" || (extraExclude != nil && extraExclude[k]) {
			continue
		}
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return ""
	}
	sort.Strings(keys)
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

// PrioritySortKey returns (tier, priorityClass) ordering workload priority classes
// from highest to lowest tier, then lexicographically.
func PrioritySortKey(priorityClass string) (int, string) {
	lower := strings.ToLower(priorityClass)
	if strings.Contains(lower, "hero") || strings.Contains(lower, "urgent") || strings.Contains(lower, "critical") {
		return 0, priorityClass
	}
	if strings.Contains(lower, "high") {
		return 1, priorityClass
	}
	if strings.Contains(lower, "med") || strings.Contains(lower, "mid") || strings.Contains(lower, "normal") {
		return 2, priorityClass
	}
	if strings.Contains(lower, "low") || strings.Contains(lower, "bg") || strings.Contains(lower, "background") {
		return 3, priorityClass
	}
	return 4, priorityClass
}

// ComparePriorityClass compares two priority class names using PrioritySortKey.
func ComparePriorityClass(a, b string) int {
	ta, sa := PrioritySortKey(a)
	tb, sb := PrioritySortKey(b)
	if ta != tb {
		if ta < tb {
			return -1
		}
		return 1
	}
	return strings.Compare(sa, sb)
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
	prefixes := make([]string, 0, len(prefixSet))
	for p := range prefixSet {
		prefixes = append(prefixes, p)
	}
	if len(prefixes) == 0 {
		prefixes = []string{"kueue", "multikueue"}
	} else {
		sort.Strings(prefixes)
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
