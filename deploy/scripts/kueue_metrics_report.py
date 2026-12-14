#!/usr/bin/env python3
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

"""Kueue Prometheus Metrics Catalog & Demo Summary Reporter CLI.

Reference documentation:
  https://kueue.sigs.k8s.io/docs/reference/metrics/
  (Local source in repo: kueue/site/content/en/docs/reference/metrics.md)

Core implementation lives in the `metrics` package (`deploy/scripts/metrics/`).
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import math
import re
import sys

from chamber.parsers import (  # noqa: F401
    compute_percentile,
    format_compact_si as _fmt_compact_si,
    format_num,
    format_pct,
    format_resource_quantity as _fmt_cap_qty,
    parse_k8s_quantity as _parse_k8s_qty,
    parse_positive_duration_annotation,
    parse_rfc3339_epoch as _parse_rfc3339_ts,
    summarize_samples,
)
from chamber.scenario import extract_pod_spec_resources as _extract_pod_spec_resources  # noqa: F401
from metrics import (  # noqa: F401
    DEFAULT_MAX_QUERY_RANGE_POINTS,
    IGNORED_LABELS,
    KUEUE_METRICS_CATALOG,
    MAX_TERMINAL_WIDTH,
    MetricSpec,
    MetricType,
    PodSetSlice,
    PrometheusClient,
    SAT_SYSTEM_NAMESPACES as _SAT_SYSTEM_NAMESPACES,
    SATURATION_TABLE_HEADERS,
    WorkloadSaturationClassification,
    build_monotonic_counter_points as _build_monotonic_counter_points,
    classify_workload_for_saturation,
    completed_effective_duration as _completed_effective_duration,
    compute_effective_step,
    compute_histogram_deltas_by_group,
    counter_series_total_increase,
    extract_observed_gauge_timestamps,
    extract_workload_podset_slices,
    extract_workload_resource_size_and_cfg_duration as _extract_workload_resource_size_and_cfg_duration,
    format_histogram_reset_warning,
    format_labels,
    histogram_quantile_from_buckets,
    index_series_by_name,
    load_or_fetch_cluster_snapshot,
    merge_instant_counter_samples,
    print_table,
    priority_sort_key as _priority_sort_key,
    raw_series_identity as _raw_series_identity,
    report_aggregated_evictions_and_reclaims,
    report_aggregated_quota_utilization,
    report_aggregated_wait_time_by_priority,
    report_counter,
    report_effective_uninterrupted_saturation,
    report_gauge,
    report_histogram,
    wrap_cell,
)


def _parse_pos_float_ann(anns: dict | None, key: str) -> float | None:
    return parse_positive_duration_annotation(anns, key)


def _resolve_query_end_epoch(end_epoch: float, query_end_epoch: float) -> float:
    """Resolve Prometheus query upper bound, padding integer-truncated or omitted epochs to cover fractional scrapes."""
    if not math.isfinite(query_end_epoch):
        raise ValueError(f"query_end_epoch ({query_end_epoch}) must be finite.")
    end_f = float(end_epoch)
    if query_end_epoch <= 0.0:
        return end_f + 1.0
    q_f = float(query_end_epoch)
    # Pad integer-second scrape timestamps by +1.0s so a scrape at t.850s is never excluded after int() truncation.
    padded = q_f + 1.0 if q_f.is_integer() else q_f + 0.005
    return max(end_f, padded)


def _build_catalog_promql_selectors(
    catalog: tuple[MetricSpec, ...] = KUEUE_METRICS_CATALOG,
) -> tuple[str, str, str]:
    """Derive batch PromQL range, end-instant, and start-histogram selectors from `KUEUE_METRICS_CATALOG`."""
    prefixes = sorted({spec.name.split("_", 1)[0] for spec in catalog if "_" in spec.name})
    prefix_group = "(?:" + "|".join(re.escape(p) for p in (prefixes or ["kueue", "multikueue"])) + ")"
    range_expr = f'{{__name__=~"{prefix_group}_.*",__name__!~".*_(bucket|sum|count)"}}'
    end_instant_expr = f'{{__name__=~"{prefix_group}_.*_(bucket|sum|count)|{prefix_group}_.*_total"}}'
    start_hist_expr = f'{{__name__=~"{prefix_group}_.*_(bucket|sum|count)"}}'
    return range_expr, end_instant_expr, start_hist_expr


def main() -> int:
    parser = argparse.ArgumentParser(description="Print Demo Summary and Kueue Prometheus Metrics Report")
    parser.add_argument("--namespace", required=True, help="Host cluster namespace for the chamber")
    parser.add_argument("--workload-namespace", default="ai-lab", help="Workload namespace in KWOK cluster")
    parser.add_argument(
        "--queueing-strategy",
        default="StrictFIFO",
        help="ClusterQueue queueingStrategy (StrictFIFO or BestEffortFIFO)",
    )
    parser.add_argument("--prometheus-url", default="", help="Optional local Prometheus HTTP URL (e.g. http://127.0.0.1:19090)")
    parser.add_argument("--start-epoch", type=float, required=True, help="Demo start timestamp (epoch seconds when JobSets were created)")
    parser.add_argument("--end-epoch", type=float, required=True, help="Demo end timestamp (epoch seconds when all JobSets completed)")
    parser.add_argument("--query-end-epoch", type=float, default=0.0, help="Timestamp for final Prometheus query (after final scrape)")
    parser.add_argument("--jobset-count", type=int, required=True, help="Total number of JobSets / Kueue Workloads")
    parser.add_argument("--total-pods", type=int, required=True, help="Total number of Pods across all JobSets")
    parser.add_argument(
        "--step",
        type=float,
        default=1.0,
        help=(
            "Query range resolution step in seconds (default: 1.0; auto-scaled upward for long "
            "windows to stay within Prometheus's 11,000-point limit)"
        ),
    )
    parser.add_argument(
        "--cluster-snapshot-json",
        default="",
        help="Optional path to test-end cluster snapshot JSON (nodes, Kueue workloads, pods) for Section 5.4",
    )
    parser.add_argument(
        "--kubeconfig",
        default="",
        help=(
            "Optional path to chamber kubeconfig for live cluster snapshot fallback "
            "(defaults to ./kwok-<namespace>.kubeconfig when omitted)"
        ),
    )
    args = parser.parse_args()

    if not math.isfinite(args.start_epoch) or not math.isfinite(args.end_epoch):
        raise ValueError(
            f"start_epoch ({args.start_epoch}) and end_epoch ({args.end_epoch}) must be finite."
        )
    if args.end_epoch < args.start_epoch:
        raise ValueError(
            f"end_epoch ({args.end_epoch}) must be >= start_epoch ({args.start_epoch})."
        )
    if not math.isfinite(args.step) or args.step <= 0.0:
        raise ValueError(f"step ({args.step}) must be > 0.")

    start_dt = datetime.fromtimestamp(args.start_epoch, tz=timezone.utc)
    end_dt = datetime.fromtimestamp(args.end_epoch, tz=timezone.utc)
    duration_sec = max(0.0, args.end_epoch - args.start_epoch)
    mins, secs = divmod(int(round(duration_sec)), 60)
    query_end = _resolve_query_end_epoch(args.end_epoch, args.query_end_epoch)

    print("")
    print("================================================================================")
    print("                        KUEUE-OPTIMIZER CHAMBER SUMMARY                         ")
    print("================================================================================")
    print(f"  Chamber Namespace       : {args.namespace}")
    print(f"  Workload Namespace      : {args.workload_namespace}")
    print(f"  Queueing Strategy       : {args.queueing_strategy}")
    print(f"  Start Time (JobSets)    : {start_dt.strftime('%Y-%m-%dT%H:%M:%SZ')} (epoch: {int(args.start_epoch)})")
    print(f"  End Time (Completed)    : {end_dt.strftime('%Y-%m-%dT%H:%M:%SZ')} (epoch: {int(args.end_epoch)})")
    print(f"  Total Duration          : {duration_sec:.1f}s ({mins}m {secs:02d}s)")
    print(f"  Total Workloads/JobSets : {args.jobset_count}")
    print(f"  Total Pods Executed     : {args.total_pods}")
    print("================================================================================", flush=True)

    print("  [1/4] Connecting to Prometheus in namespace " f"'{args.namespace}'...", flush=True)
    client = PrometheusClient(
        prometheus_url=args.prometheus_url if args.prometheus_url else None,
        namespace=args.namespace,
        probe_default_ports=not bool(args.namespace.strip()),
    )

    try:
        # Batch-fetch all Kueue & MultiKueue Gauge/Counter range series and Histogram
        # instant series in just 3 Prometheus API requests instead of 150+ requests.
        window_sec = 30.0
        range_start = max(0.0, args.start_epoch - window_sec)
        baseline_time = max(0.0, args.start_epoch - 1.0)
        effective_step = compute_effective_step(range_start, query_end, args.step)
        counter_window_sec = max(window_sec, effective_step)
        if counter_window_sec > window_sec:
            range_start = max(0.0, args.start_epoch - counter_window_sec)
            effective_step = compute_effective_step(range_start, query_end, args.step)
            counter_window_sec = max(window_sec, effective_step)
        if effective_step > args.step:
            print(
                f"  Note: Auto-scaled query step from {args.step:g}s to {effective_step:g}s "
                f"for {query_end - range_start:.0f}s window (Prometheus 11,000-point limit).",
                flush=True,
            )

        range_expr, end_instant_expr, start_hist_expr = _build_catalog_promql_selectors()
        print("  [2/4] Fetching Gauge & Counter time-series from Prometheus...", flush=True)
        all_range_series = client.query_range(
            range_expr,
            range_start,
            query_end,
            step=effective_step,
        )
        range_by_name = index_series_by_name(all_range_series)

        print("  [3/4] Fetching Histogram buckets & counts from Prometheus...", flush=True)
        end_instant_series = client.query_instant(
            end_instant_expr,
            query_end,
        )
        end_hist_series: list[dict] = []
        end_counter_series: list[dict] = []
        for s in end_instant_series:
            mname = str((s.get("metric") or {}).get("__name__") or "")
            if mname.endswith(("_bucket", "_sum", "_count")):
                end_hist_series.append(s)
            elif mname.endswith("_total"):
                end_counter_series.append(s)
        end_hist_by_name = index_series_by_name(end_hist_series)
        merge_instant_counter_samples(range_by_name, end_counter_series)

        start_hist_series = client.query_instant(
            start_hist_expr,
            baseline_time,
        )
        start_hist_by_name = index_series_by_name(start_hist_series)
    finally:
        client.close()

    print(
        f"  [4/4] Computing P50 / P90 / P99 / AVG / MAX across {len(KUEUE_METRICS_CATALOG)} catalog metrics...",
        flush=True,
    )

    observed_gauge_ts = extract_observed_gauge_timestamps(range_by_name, args.start_epoch, end=args.end_epoch)
    gauge_rows: list[list[str]] = []
    counter_rows: list[list[str]] = []
    histogram_rows: list[list[str]] = []
    histogram_reset_warnings: list[str] = []
    unrecorded_metrics: list[tuple[str, str, str]] = []

    for spec in KUEUE_METRICS_CATALOG:
        if spec.metric_type == MetricType.GAUGE:
            res = report_gauge(
                range_by_name.get(spec.name, []),
                args.start_epoch,
                end=args.end_epoch,
                step=effective_step,
                metric_name=spec.name,
                observed_timestamps=observed_gauge_ts,
            )
            if not res:
                unrecorded_metrics.append((spec.section, spec.name, spec.metric_type.value))
            for lbl_str, p50, p90, p99, avg in res:
                gauge_rows.append([spec.section, spec.name, lbl_str, p50, p90, p99, avg])

        elif spec.metric_type == MetricType.COUNTER:
            res = report_counter(
                range_by_name.get(spec.name, []),
                args.start_epoch,
                query_end,
                step=effective_step,
                window_sec=counter_window_sec,
            )
            if not res:
                unrecorded_metrics.append((spec.section, spec.name, spec.metric_type.value))
            for lbl_str, p50, p90, p99, avg, total_inc in res:
                counter_rows.append([spec.section, spec.name, lbl_str, p50, p90, p99, avg, total_inc])

        elif spec.metric_type == MetricType.HISTOGRAM:
            res = report_histogram(
                end_hist_by_name,
                start_hist_by_name,
                spec,
                reset_warnings=histogram_reset_warnings,
            )
            if not res:
                unrecorded_metrics.append((spec.section, spec.name, spec.metric_type.value))
            for lbl_str, p50, p90, hmax, avg, cnt, buckets in res:
                histogram_rows.append([spec.section, spec.name, lbl_str, p50, p90, hmax, avg, cnt, buckets])

    print("")
    print("=== 1. Kueue Gauge Metrics (P50, P90, P99, AVG over demo run) ===")
    print("    Ref: https://kueue.sigs.k8s.io/docs/reference/metrics/")
    print("")
    if gauge_rows:
        print_table(
            ["SECTION", "METRIC (GAUGE)", "LABELS", "P50", "P90", "P99", "AVG"],
            gauge_rows,
        )
    else:
        print("  (No gauge samples recorded)")

    counter_win_lbl = f"{counter_window_sec:g}s"
    print("")
    print(f"=== 2. Kueue Counter Metrics (P50, P90, P99, AVG of {counter_win_lbl}-window increase) ===")
    print("    Ref: https://kueue.sigs.k8s.io/docs/reference/metrics/")
    print("")
    if counter_rows:
        print_table(
            [
                "SECTION",
                "METRIC (COUNTER)",
                "LABELS",
                f"P50({counter_win_lbl})",
                f"P90({counter_win_lbl})",
                f"P99({counter_win_lbl})",
                f"AVG({counter_win_lbl})",
                "TOTAL_INC",
            ],
            counter_rows,
        )
    else:
        print("  (No counter samples recorded)")

    print("")
    print("=== 3. Kueue Histogram Metrics (P50, P90, MAX, AVG, COUNT, Bucket Distribution) ===")
    print("    Ref: https://kueue.sigs.k8s.io/docs/reference/metrics/")
    if histogram_reset_warnings:
        print(format_histogram_reset_warning(histogram_reset_warnings, "histogram series"))
    print("")
    if histogram_rows:
        print_table(
            ["SECTION", "METRIC (HISTOGRAM)", "LABELS", "P50", "P90", "MAX", "AVG", "COUNT", "POPULATED_BUCKETS"],
            histogram_rows,
        )
    else:
        print("  (No histogram observations recorded)")

    if unrecorded_metrics:
        print("")
        print("=== 4. Catalog Metrics Not Emitted in This Run (Inactive Features / Zero Events) ===")
        print_table(
            ["SECTION", "METRIC", "TYPE"],
            [[sec, name, mtype] for sec, name, mtype in unrecorded_metrics],
        )

    quota_util_rows = report_aggregated_quota_utilization(range_by_name, args.start_epoch, end=args.end_epoch)
    wait_time_reset_warnings: list[str] = []
    wait_time_prio_rows = report_aggregated_wait_time_by_priority(
        end_hist_by_name,
        start_hist_by_name,
        reset_warnings=wait_time_reset_warnings,
    )
    evict_summary_rows, evict_breakdown_rows = report_aggregated_evictions_and_reclaims(
        range_by_name,
        args.start_epoch,
    )
    cluster_snapshot = load_or_fetch_cluster_snapshot(
        args.cluster_snapshot_json,
        args.namespace,
        kubeconfig_path=args.kubeconfig,
    )
    eff_sat_rows, eff_sat_subtitle = report_effective_uninterrupted_saturation(
        cluster_snapshot,
        args.start_epoch,
        args.end_epoch,
    )

    print("")
    print("================================================================================")
    print("                        AGGREGATED KUEUE METRICS SUMMARY                        ")
    print("================================================================================")

    print("")
    print("=== 5.1 ClusterQueue & Cohort Quota Utilization per Resource Type (P50, P90, P99, AVG) ===")
    print("")
    if quota_util_rows:
        print_table(
            ["QUOTA SCOPE", "RESOURCE", "P50", "P90", "P99", "AVG", "AVG USED / QUOTA"],
            quota_util_rows,
        )
    else:
        print("  (No ClusterQueue or Cohort quota series recorded)")

    print("")
    print("=== 5.2 Wait Time Across All ClusterQueues per Workload Priority (P50, P90, P99, AVG) ===")
    print("    Note: ADMISSIONS counts every admission observation (including re-admissions after preemption/eviction), not unique workloads.")
    if wait_time_reset_warnings:
        print(format_histogram_reset_warning(wait_time_reset_warnings, "priority series"))
    print("")
    if wait_time_prio_rows:
        print_table(
            ["PRIORITY CLASS", "P50", "P90", "P99", "AVG", "ADMISSIONS"],
            wait_time_prio_rows,
        )
    else:
        print("  (No admission wait time observations recorded)")

    print("")
    print("=== 5.3 Total Evictions and Reclaims ===")
    print("")
    print_table(
        ["CATEGORY", "METRIC", "TOTAL", "DETAILS"],
        evict_summary_rows,
    )
    if evict_breakdown_rows:
        print("")
        print_table(
            ["BREAKDOWN TYPE", "LABELS", "COUNT"],
            evict_breakdown_rows,
        )

    print("")
    print("=== 5.4 Effective Uninterrupted Cluster Saturation ===")
    if eff_sat_subtitle:
        print(eff_sat_subtitle)
    print("")
    if eff_sat_rows:
        print_table(
            list(SATURATION_TABLE_HEADERS),
            eff_sat_rows,
        )
    else:
        print("  (No live cluster Node/Workload snapshot available to compute effective saturation)")

    print("================================================================================")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (RuntimeError, ValueError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
