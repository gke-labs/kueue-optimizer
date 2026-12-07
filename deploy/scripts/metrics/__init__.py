# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Modular Kueue Prometheus & saturation metrics reporting package."""

from metrics.aggregations import (
    EvictionsAndReclaimsStats,
    compute_evictions_and_reclaims_stats,
    compute_histogram_deltas_by_group,
    extract_observed_gauge_timestamps,
    format_evictions_and_reclaims_rows,
    merge_evictions_and_reclaims_stats,
    report_aggregated_evictions_and_reclaims,
    report_aggregated_quota_utilization,
    report_aggregated_wait_time_by_priority,
    report_counter,
    report_gauge,
    report_histogram,
)
from metrics.catalog import (
    IGNORED_LABELS,
    KUEUE_METRICS_CATALOG,
    MetricSpec,
    MetricType,
    format_labels,
    priority_sort_key,
    raw_series_identity,
)
from metrics.formatting import (
    MAX_TERMINAL_WIDTH,
    format_histogram_reset_warning,
    print_table,
    wrap_cell,
)
from metrics.multikueue import (
    ChamberMetricsPayload,
    MultiKueueMetricsBundle,
    WorkerTarget,
    aggregate_fleet_saturation,
    aggregate_manager_quota_and_evictions,
    aggregate_multikueue_dispatch_and_load_balance,
    aggregate_worker_and_manager_latencies,
    aggregate_worker_evictions_and_reclaims,
    aggregate_worker_quota_utilization,
    build_worker_targets_from_args,
    collect_multikueue_metrics,
    compute_multikueue_report,
    print_multikueue_report,
    synthesize_multikueue_worker_snapshots,
)
from metrics.prometheus import (
    DEFAULT_MAX_QUERY_RANGE_POINTS,
    PrometheusClient,
    build_monotonic_counter_points,
    compute_effective_step,
    counter_series_total_increase,
    histogram_quantile_from_buckets,
    index_series_by_name,
    merge_instant_counter_samples,
)
from metrics.saturation import (
    PodSetSlice,
    SAT_SYSTEM_NAMESPACES,
    SATURATION_TABLE_HEADERS,
    WorkloadSaturationClassification,
    classify_workload_for_saturation,
    completed_effective_duration,
    extract_workload_podset_slices,
    extract_workload_resource_size_and_cfg_duration,
    load_or_fetch_cluster_snapshot,
    report_effective_uninterrupted_saturation,
)

__all__ = [
    "ChamberMetricsPayload",
    "DEFAULT_MAX_QUERY_RANGE_POINTS",
    "EvictionsAndReclaimsStats",
    "IGNORED_LABELS",
    "KUEUE_METRICS_CATALOG",
    "MAX_TERMINAL_WIDTH",
    "MetricSpec",
    "MetricType",
    "MultiKueueMetricsBundle",
    "PodSetSlice",
    "PrometheusClient",
    "SATURATION_TABLE_HEADERS",
    "SAT_SYSTEM_NAMESPACES",
    "WorkerTarget",
    "WorkloadSaturationClassification",
    "aggregate_fleet_saturation",
    "aggregate_manager_quota_and_evictions",
    "aggregate_multikueue_dispatch_and_load_balance",
    "aggregate_worker_and_manager_latencies",
    "aggregate_worker_evictions_and_reclaims",
    "aggregate_worker_quota_utilization",
    "build_monotonic_counter_points",
    "build_worker_targets_from_args",
    "classify_workload_for_saturation",
    "collect_multikueue_metrics",
    "completed_effective_duration",
    "compute_effective_step",
    "compute_evictions_and_reclaims_stats",
    "compute_histogram_deltas_by_group",
    "compute_multikueue_report",
    "counter_series_total_increase",
    "extract_observed_gauge_timestamps",
    "extract_workload_podset_slices",
    "extract_workload_resource_size_and_cfg_duration",
    "format_evictions_and_reclaims_rows",
    "format_histogram_reset_warning",
    "format_labels",
    "histogram_quantile_from_buckets",
    "index_series_by_name",
    "load_or_fetch_cluster_snapshot",
    "merge_evictions_and_reclaims_stats",
    "merge_instant_counter_samples",
    "print_multikueue_report",
    "print_table",
    "priority_sort_key",
    "raw_series_identity",
    "report_aggregated_evictions_and_reclaims",
    "report_aggregated_quota_utilization",
    "report_aggregated_wait_time_by_priority",
    "report_counter",
    "report_effective_uninterrupted_saturation",
    "report_gauge",
    "report_histogram",
    "synthesize_multikueue_worker_snapshots",
    "wrap_cell",
]
