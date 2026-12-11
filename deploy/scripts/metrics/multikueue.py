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

"""MultiKueue worker fleet and management Prometheus + saturation metrics aggregation."""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
import math
import re
import sys
import time
from typing import Any

from chamber.constants import CHAMBER_INFRA_NAMESPACE, validate_dns_label, validate_dns_subdomain
from chamber.multikueue import RESERVED_WORKER_CLUSTER_NAMES
from chamber.parsers import format_num, parse_rfc3339_epoch
from metrics.aggregations import (
    EvictionsAndReclaimsStats,
    compute_evictions_and_reclaims_stats,
    detect_histogram_resets,
    format_evictions_and_reclaims_rows,
    merge_evictions_and_reclaims_stats,
    report_aggregated_evictions_and_reclaims,
    report_aggregated_quota_utilization,
    report_aggregated_wait_time_by_priority,
)
from metrics.formatting import format_histogram_reset_warning, print_table
from metrics.prometheus import (
    PrometheusClient,
    compute_effective_step,
    counter_series_total_increase,
    index_series_by_name,
    merge_instant_counter_samples,
)
from metrics.saturation import (
    _FAILED_FINISH_TOKENS,
    SAT_SYSTEM_NAMESPACES,
    SATURATION_TABLE_HEADERS,
    _SaturationAccumulator,
    _accumulate_kueue_workloads,
    _format_saturation_report,
    _is_failed_finish_condition,
    _merge_saturation_accumulators,
    _parse_capacity_mapping,
    _partition_and_index_pods,
    classify_workload_for_saturation,
    compute_saturation_components,
    iter_deduplicated_kueue_workloads,
    load_or_fetch_cluster_snapshot,
)


# Exact metric subsets read by MultiKueue aggregation (avoids pulling high-cardinality
# `kueue_local_queue_*` series and ~30 unused metrics/histograms).
_MULTIKUEUE_QUOTA_STATIC_METRICS: frozenset[str] = frozenset(
    {
        "kueue_cluster_queue_nominal_quota",
        "kueue_cohort_subtree_quota",
    }
)
_MULTIKUEUE_QUOTA_USAGE_METRICS: frozenset[str] = frozenset(
    {
        "kueue_cluster_queue_resource_usage",
        "kueue_cluster_queue_resource_reservation",
        "kueue_cohort_subtree_resource_reservations",
    }
)
_MULTIKUEUE_QUOTA_ALL_METRICS: frozenset[str] = (
    _MULTIKUEUE_QUOTA_STATIC_METRICS
    | _MULTIKUEUE_QUOTA_USAGE_METRICS
    | frozenset({"kueue_cohort_info"})
)
_MULTIKUEUE_RANGE_METRICS: tuple[str, ...] = (
    "up",
    "multikueue_cluster_status",
    "multikueue_workloads_dispatched_total",
    "multikueue_workloads_admitted_total",
    "multikueue_workloads_evicted_total",
    "kueue_admitted_workloads_total",
    "kueue_finished_workloads_total",
    "kueue_evicted_workloads_total",
    "kueue_evicted_workloads_once_total",
    "kueue_preempted_workloads_total",
    "kueue_cluster_queue_nominal_quota",
    "kueue_cluster_queue_resource_usage",
    "kueue_cluster_queue_resource_reservation",
    "kueue_cohort_subtree_quota",
    "kueue_cohort_subtree_resource_reservations",
    "kueue_cohort_info",
)
_MULTIKUEUE_COUNTER_METRICS: tuple[str, ...] = (
    "multikueue_workloads_dispatched_total",
    "multikueue_workloads_admitted_total",
    "multikueue_workloads_evicted_total",
    "kueue_admitted_workloads_total",
    "kueue_finished_workloads_total",
    "kueue_evicted_workloads_total",
    "kueue_evicted_workloads_once_total",
    "kueue_preempted_workloads_total",
)
_MULTIKUEUE_HIST_METRICS: tuple[str, ...] = (
    "kueue_admission_wait_time_seconds",
    "kueue_quota_reserved_wait_time_seconds",
    "kueue_execution_time_seconds",
    "kueue_admission_checks_wait_time_seconds",
)
_MULTIKUEUE_HIST_SERIES_NAMES: frozenset[str] = frozenset(
    f"{m}_{suffix}" for m in _MULTIKUEUE_HIST_METRICS for suffix in ("bucket", "sum", "count")
)

PROM_RANGE_EXPR = '{__name__=~"' + "|".join(_MULTIKUEUE_RANGE_METRICS) + '"}'
PROM_HIST_EXPR = '{__name__=~"(' + "|".join(_MULTIKUEUE_HIST_METRICS) + ')_(bucket|sum|count)"}'
PROM_COUNTER_INSTANT_EXPR = '{__name__=~"' + "|".join(_MULTIKUEUE_COUNTER_METRICS) + '"}'

_MAX_COLLECTION_WORKERS = 16
_RESERVED_WORKER_NAMES: frozenset[str] = RESERVED_WORKER_CLUSTER_NAMES | frozenset({"__manager__"})
_EMPTY_WORKER_SAT_PLACEHOLDER = "  (No Node/Workload snapshot available for this worker)"


# ==============================================================================
# Data structures & collection
# ==============================================================================


@dataclass(frozen=True)
class WorkerTarget:
    """Prometheus and cluster snapshot coordinates for a MultiKueue worker (or manager) chamber."""

    cluster_name: str
    chamber_namespace: str
    prometheus_url: str | None = None
    snapshot_json_path: str = ""
    kubeconfig_path: str = ""
    snapshot: dict[str, Any] | None = field(default=None, hash=False)
    prometheus_error: str = ""


@dataclass
class ChamberMetricsPayload:
    """Raw Prometheus series and Kubernetes snapshot captured for one chamber."""

    name: str
    namespace: str
    range_by_name: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    end_hist_by_name: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    start_hist_by_name: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    snapshot: dict[str, Any] | None = None
    # Why Prometheus data is missing or partial for this chamber ("" when every query succeeded).
    prometheus_error: str = ""
    # True when `snapshot` was adopted from a pre-outage fallback rather than captured live at end_epoch.
    snapshot_is_stale: bool = False


@dataclass
class MultiKueueMetricsBundle:
    """Collection of Prometheus and snapshot payloads across 1 manager and N workers."""

    workers: dict[str, ChamberMetricsPayload]
    manager: ChamberMetricsPayload | None = None
    start_epoch: float = 0.0
    end_epoch: float = 0.0
    query_end_epoch: float = 0.0
    step: float = 1.0
    offline_workers: frozenset[str] = field(default_factory=frozenset)
    worker_outage_epochs: dict[str, Any] = field(default_factory=dict)
    worker_outage_intervals: dict[str, list[tuple[float, float | None]]] = field(default_factory=dict)


def _sanitize_error_summary(err: str, *, max_len: int = 180) -> str:
    """Produce a concise single-line summary without raw `kubectl get --raw` proxy paths or multiline stderr."""
    text = " ".join(str(err or "").split())
    if not text:
        return ""
    text = re.sub(r"/api/v1/[^\s\)\"']+", "<k8s-proxy-path>", text)
    if len(text) > max_len:
        text = text[: max_len - 3].rstrip() + "..."
    return text


def _fetch_single_chamber_payload(
    target: WorkerTarget,
    *,
    baseline_time: float,
    query_end: float,
    step: float,
    is_offline: bool = False,
    hist_query_end: float | None = None,
) -> ChamberMetricsPayload:
    range_by_name: dict[str, list[dict[str, Any]]] = {}
    end_hist_by_name: dict[str, list[dict[str, Any]]] = {}
    start_hist_by_name: dict[str, list[dict[str, Any]]] = {}
    prometheus_error = ""
    eff_hist_end = float(hist_query_end) if hist_query_end is not None else float(query_end)

    if is_offline and not target.prometheus_url:
        prometheus_error = "worker chamber offline"
    elif target.prometheus_error:
        # Caller already determined this chamber's Prometheus is unreachable: record the gap without retrying.
        prometheus_error = target.prometheus_error
    elif target.prometheus_url or target.chamber_namespace:
        client: PrometheusClient | None = None
        try:
            # Never fall back to a shared localhost port: each chamber must be read from its own Prometheus.
            # For offline workers with an explicit Prometheus URL (host-side Prometheus still running while
            # kwok-kube-apiserver is scaled to 0), pass namespace="" so dead URLs fail fast without 30s
            # port-forward/proxy hangs.
            prom_ns = "" if is_offline else target.chamber_namespace
            client = PrometheusClient(target.prometheus_url, prom_ns, probe_default_ports=False)
            # query_range starts at exact baseline_time, so a separate instant baseline query is redundant.
            fetched_range = index_series_by_name(
                client.query_range(PROM_RANGE_EXPR, baseline_time, query_end, step=step)
            )
            merge_instant_counter_samples(
                fetched_range,
                client.query_instant(PROM_COUNTER_INSTANT_EXPR, eff_hist_end),
            )
            raw_end_hist = client.query_instant(PROM_HIST_EXPR, eff_hist_end)
            if is_offline and not raw_end_hist and query_end > baseline_time:
                # Offline workers past Prometheus's 5m lookback-delta (or without an explicit outage epoch)
                # return empty instant samples; fall back to query_range so `__name__` is preserved without
                # PromQL range-function labelset collisions across `*_bucket`/`*_sum`/`*_count`.
                range_hist = client.query_range(PROM_HIST_EXPR, baseline_time, query_end, step=step)
                recovered_hist: list[dict[str, Any]] = []
                for series in range_hist:
                    if not isinstance(series, dict):
                        continue
                    metric = series.get("metric")
                    vals = series.get("values") or []
                    last_sample = next(
                        (
                            pair
                            for pair in reversed(vals)
                            if isinstance(pair, (list, tuple)) and len(pair) >= 2
                        ),
                        None,
                    )
                    if isinstance(metric, dict) and last_sample is not None:
                        recovered_hist.append(
                            {"metric": metric, "value": [last_sample[0], str(last_sample[1])]}
                        )
                raw_end_hist = recovered_hist
            fetched_end_hist = index_series_by_name(raw_end_hist)
            fetched_start_hist = index_series_by_name(client.query_instant(PROM_HIST_EXPR, baseline_time))
            # Assign atomically so partial failures never leak partial range series or unsubtracted histograms.
            range_by_name = fetched_range
            end_hist_by_name = fetched_end_hist
            start_hist_by_name = fetched_start_hist
        except Exception as exc:
            # Best effort: an unreachable chamber (for example a worker in a simulated outage) must not abort
            # the fleet report, but the gap is recorded so missing data is never mistaken for measured zeros.
            prometheus_error = f"{type(exc).__name__}: {exc}"
            print(
                f"WARNING: Prometheus metrics unavailable or partial for chamber '{target.chamber_namespace}' "
                f"({target.cluster_name}): {_sanitize_error_summary(prometheus_error)}",
                file=sys.stderr,
                flush=True,
            )
        finally:
            if client is not None:
                client.close()

    snapshot: dict[str, Any] | None = None
    if target.snapshot is not None:
        snapshot = target.snapshot
    elif not is_offline or target.snapshot_json_path:
        snapshot = load_or_fetch_cluster_snapshot(
            target.snapshot_json_path,
            "" if is_offline else target.chamber_namespace,
            kubeconfig_path="" if is_offline else target.kubeconfig_path,
        )
    return ChamberMetricsPayload(
        name=target.cluster_name,
        namespace=target.chamber_namespace,
        range_by_name=range_by_name,
        end_hist_by_name=end_hist_by_name,
        start_hist_by_name=start_hist_by_name,
        snapshot=snapshot,
        prometheus_error=prometheus_error,
    )


def _parse_outage_intervals_entry(raw: Any) -> list[tuple[float, float | None]]:
    """Normalize a float outage epoch, `(down, up)` pair, or list of pairs into outage intervals."""
    if raw is None:
        return []
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        return [(float(raw), None)]
    if isinstance(raw, (tuple, list)):
        if (
            len(raw) == 2
            and isinstance(raw[0], (int, float))
            and not isinstance(raw[0], bool)
            and (raw[1] is None or (isinstance(raw[1], (int, float)) and not isinstance(raw[1], bool)))
        ):
            return [(float(raw[0]), float(raw[1]) if raw[1] is not None else None)]
        out: list[tuple[float, float | None]] = []
        for elem in raw:
            out.extend(_parse_outage_intervals_entry(elem))
        return out
    return []


def _collect_worker_outage_intervals(bundle: MultiKueueMetricsBundle) -> dict[str, list[tuple[float, float | None]]]:
    intervals: dict[str, list[tuple[float, float | None]]] = {}
    for w_name, raw in (bundle.worker_outage_epochs or {}).items():
        parsed = _parse_outage_intervals_entry(raw)
        if parsed:
            intervals.setdefault(str(w_name), []).extend(parsed)
    for w_name, raw in (bundle.worker_outage_intervals or {}).items():
        parsed = _parse_outage_intervals_entry(raw)
        if parsed:
            intervals.setdefault(str(w_name), []).extend(parsed)
    return intervals


def collect_multikueue_metrics(
    *,
    worker_targets: list[WorkerTarget],
    manager_target: WorkerTarget | None = None,
    start_epoch: float,
    end_epoch: float,
    query_end_epoch: float | None = None,
    step: float = 1.0,
    pre_collected_snapshots: dict[str, dict[str, Any] | None] | None = None,
    offline_workers: set[str] | frozenset[str] | None = None,
    worker_outage_epochs: Mapping[str, Any] | None = None,
    worker_outage_intervals: Mapping[str, list[tuple[float, float | None]]] | None = None,
) -> MultiKueueMetricsBundle:
    """Concurrently query Prometheus and snapshots from all worker chambers (and optional manager)."""
    start_f = float(start_epoch)
    end_f = float(end_epoch)
    if not math.isfinite(start_f) or not math.isfinite(end_f):
        raise ValueError(f"start_epoch ({start_epoch}) and end_epoch ({end_epoch}) must be finite.")
    if end_f < start_f:
        raise ValueError(f"end_epoch ({end_f}) must be >= start_epoch ({start_f}).")
    eff_query_end = float(query_end_epoch) if query_end_epoch is not None else end_f
    if not math.isfinite(eff_query_end):
        raise ValueError(f"query_end_epoch ({query_end_epoch}) must be finite.")
    if eff_query_end < end_f:
        raise ValueError(f"query_end_epoch ({eff_query_end}) must be >= end_epoch ({end_f}).")
    if isinstance(step, bool) or not math.isfinite(float(step)) or float(step) <= 0.0:
        raise ValueError(f"step ({step}) must be finite and > 0.")

    seen_workers: set[str] = set()
    for wt in worker_targets:
        if wt.cluster_name.strip().lower() in _RESERVED_WORKER_NAMES:
            raise ValueError(
                f"Worker cluster name '{wt.cluster_name}' is reserved "
                f"(reserved: {', '.join(sorted(_RESERVED_WORKER_NAMES))})."
            )
        if wt.cluster_name in seen_workers:
            raise ValueError(f"Duplicate worker cluster name '{wt.cluster_name}'.")
        seen_workers.add(wt.cluster_name)

    offline_set = frozenset(str(w) for w in (offline_workers or ()))
    outage_epochs: dict[str, Any] = {}
    for k, v in (worker_outage_epochs or {}).items():
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            outage_epochs[str(k)] = float(v)
        else:
            parsed_iv = _parse_outage_intervals_entry(v)
            if parsed_iv:
                outage_epochs[str(k)] = parsed_iv
    outage_intervals = {
        str(k): _parse_outage_intervals_entry(v)
        for k, v in (worker_outage_intervals or {}).items()
        if _parse_outage_intervals_entry(v)
    }

    baseline_time = max(0.0, start_f - 1.0)
    effective_step = compute_effective_step(baseline_time, eff_query_end, step)
    if effective_step > float(step):
        print(
            f"  Note: Auto-scaled MultiKueue query step from {step:g}s to {effective_step:g}s "
            f"for {eff_query_end - baseline_time:.0f}s window (Prometheus point limit).",
            flush=True,
        )
    def _offline_hist_end(w_name: str) -> float:
        ivs: list[tuple[float, float | None]] = []
        if w_name in outage_epochs:
            ivs.extend(_parse_outage_intervals_entry(outage_epochs[w_name]))
        if w_name in outage_intervals:
            ivs.extend(outage_intervals[w_name])
        open_downs = [d for d, u in ivs if u is None and math.isfinite(d)]
        if open_downs:
            return max(baseline_time, min(eff_query_end, max(open_downs)))
        all_downs = [d for d, _u in ivs if math.isfinite(d)]
        if all_downs:
            return max(baseline_time, min(eff_query_end, max(all_downs)))
        return eff_query_end

    targets: list[tuple[str, WorkerTarget, bool, float]] = []
    if manager_target is not None:
        targets.append(("__manager__", manager_target, False, eff_query_end))
    for wt in worker_targets:
        is_off = wt.cluster_name in offline_set
        h_end = _offline_hist_end(wt.cluster_name) if is_off else eff_query_end
        targets.append((wt.cluster_name, wt, is_off, h_end))

    results: dict[str, ChamberMetricsPayload] = {}
    if targets:
        pool_size = max(1, min(len(targets), _MAX_COLLECTION_WORKERS))
        with ThreadPoolExecutor(max_workers=pool_size) as pool:
            futs = {
                pool.submit(
                    _fetch_single_chamber_payload,
                    tgt,
                    baseline_time=baseline_time,
                    query_end=eff_query_end,
                    step=effective_step,
                    is_offline=is_off,
                    hist_query_end=h_end,
                ): key
                for key, tgt, is_off, h_end in targets
            }
            for fut, key in futs.items():
                results[key] = fut.result()

    pre_snaps = pre_collected_snapshots or {}
    mgr_payload = results.get("__manager__")
    if mgr_payload is not None and mgr_payload.snapshot is None and pre_snaps.get("__manager__") is not None:
        mgr_payload.snapshot = pre_snaps["__manager__"]
        mgr_payload.snapshot_is_stale = True

    workers_map: dict[str, ChamberMetricsPayload] = {}
    for wt in worker_targets:
        payload = results[wt.cluster_name]
        pre_snap = pre_snaps.get(wt.cluster_name)
        # Only fall back to pre-collected snapshots when the live snapshot fetch actually failed (None),
        # so healthy scale-to-zero workers (nodes=[]) are never overwritten with stale pre-outage state.
        if pre_snap is not None and payload.snapshot is None:
            payload.snapshot = pre_snap
            payload.snapshot_is_stale = True
        workers_map[wt.cluster_name] = payload

    return MultiKueueMetricsBundle(
        workers=workers_map,
        manager=mgr_payload,
        start_epoch=start_f,
        end_epoch=end_f,
        query_end_epoch=eff_query_end,
        step=float(effective_step),
        offline_workers=offline_set,
        worker_outage_epochs=outage_epochs,
        worker_outage_intervals=outage_intervals,
    )


# ==============================================================================
# Grid alignment & Section 2 quota aggregation
# ==============================================================================


def _snap_ts_to_grid(ts: float, start_epoch: float, step: float) -> float:
    """Snap `ts` onto the canonical `start_epoch + k * step` grid without rounding below `start_epoch`."""
    start_f = float(start_epoch)
    ts_f = float(ts)
    if step <= 0.0:
        snapped = start_f + round(ts_f - start_f, 3)
        return start_f if (ts_f >= start_f - 0.001 and snapped < start_f) else snapped
    step_f = float(step)
    # Round half up: Python's banker's rounding would merge neighbouring half-step samples.
    bucket = math.floor((ts_f - start_f) / step_f + 0.5)
    return start_f + bucket * step_f


def _parse_in_window_grid_ts(
    raw_ts: Any,
    start_epoch: float,
    end_epoch: float,
    step: float,
) -> float | None:
    """Filter raw sample timestamps strictly to `[start_epoch - 0.001, end_epoch + 0.001]` before snapping."""
    try:
        ts_val = float(raw_ts)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(ts_val):
        return None
    start_f = float(start_epoch)
    end_f = float(end_epoch)
    if ts_val < start_f - 0.001 or ts_val > end_f + 0.001:
        return None
    snapped = _snap_ts_to_grid(ts_val, start_f, step)
    if snapped < start_f:
        snapped = start_f
    elif snapped > end_f:
        snapped = end_f
    return snapped


def _extract_worker_outage_state(
    bundle: MultiKueueMetricsBundle,
    outage_intervals_by_worker: dict[str, list[tuple[float, float | None]]],
) -> tuple[dict[str, dict[float, float]], dict[str, bool], dict[str, float | None]]:
    """Build per-worker `up` maps, post-outage recovery flags, and last live timestamp for Section 2 gating."""
    up_by_worker: dict[str, dict[float, float]] = {}
    recovered_after_outage: dict[str, bool] = {}
    last_live_ts_by_worker: dict[str, float | None] = {}

    for w_name, payload in bundle.workers.items():
        if payload.prometheus_error:
            up_by_worker[w_name] = {}
            recovered_after_outage[w_name] = False
            last_live_ts_by_worker[w_name] = None
            continue
        up_map: dict[float, float] = {}
        raw_up = payload.range_by_name.get("up", [])
        # Prefer the kueue-metrics scrape target when present so adding other Prometheus targets
        # (e.g. self-scrape or kwok-controller) cannot mask kueue outage via max(1, 0) == 1.
        kueue_up = [
            s for s in raw_up
            if str((s.get("metric") or {}).get("job") or "").strip() == "kueue-metrics"
        ]
        selected_up = kueue_up if kueue_up else raw_up
        for s in selected_up:
            for pt in s.get("values") or []:
                if len(pt) < 2:
                    continue
                g_ts = _parse_in_window_grid_ts(pt[0], bundle.start_epoch, bundle.end_epoch, bundle.step)
                if g_ts is None:
                    continue
                try:
                    val = float(pt[1])
                except (TypeError, ValueError):
                    continue
                if math.isnan(val):
                    continue
                prev = up_map.get(g_ts)
                up_map[g_ts] = val if prev is None else max(prev, val)
        up_by_worker[w_name] = up_map

        open_outages = [down_at for down_at, rec_at in outage_intervals_by_worker.get(w_name, ()) if rec_at is None]
        open_outage_ep = min(open_outages) if open_outages else None
        live_up_ts = [ts for ts, v in up_map.items() if v >= 0.5]
        recovered_after_outage[w_name] = bool(
            open_outage_ep is not None and any(ts > open_outage_ep + 1e-6 for ts in live_up_ts)
        )
        if live_up_ts:
            last_live_ts_by_worker[w_name] = max(live_up_ts)
        else:
            last_live_ts_by_worker[w_name] = None

    return up_by_worker, recovered_after_outage, last_live_ts_by_worker


def _merge_worker_quota_series(
    bundle: MultiKueueMetricsBundle,
) -> dict[str, list[dict[str, Any]]]:
    """Combine worker quota Prometheus range series onto an aligned grid with outage gating & quota alignment."""
    start_f = bundle.start_epoch
    end_f = bundle.end_epoch
    step_f = bundle.step

    outage_intervals_by_worker = _collect_worker_outage_intervals(bundle)
    up_by_worker, recovered_after_outage, last_live_ts_by_worker = _extract_worker_outage_state(
        bundle, outage_intervals_by_worker
    )

    # Fallback last_live_ts from observed nominal quota when `up` metric was not supplied (e.g. unit tests).
    for w_name, payload in bundle.workers.items():
        if payload.prometheus_error or w_name not in bundle.offline_workers or last_live_ts_by_worker.get(w_name) is not None:
            continue
        quota_ts_seen: list[float] = []
        for mname in _MULTIKUEUE_QUOTA_STATIC_METRICS:
            for raw_s in payload.range_by_name.get(mname, []):
                for pt in raw_s.get("values") or []:
                    if len(pt) < 2:
                        continue
                    g_ts = _parse_in_window_grid_ts(pt[0], start_f, end_f, step_f)
                    if g_ts is not None:
                        quota_ts_seen.append(g_ts)
        if quota_ts_seen:
            last_live_ts_by_worker[w_name] = max(quota_ts_seen)

    def _is_worker_down_at(w_name: str, g_ts: float) -> bool:
        up_val = up_by_worker.get(w_name, {}).get(g_ts)
        if up_val is not None and up_val < 0.5:
            return True
        is_offline = w_name in bundle.offline_workers
        for down_at, rec_at in outage_intervals_by_worker.get(w_name, ()):
            if rec_at is not None:
                if down_at - 1e-6 <= g_ts < rec_at - 1e-6:
                    return True
            elif g_ts >= down_at - 1e-6:
                if is_offline or not recovered_after_outage.get(w_name, False):
                    return True
        if is_offline:
            last_live = last_live_ts_by_worker.get(w_name)
            if last_live is None or g_ts > last_live + 1e-6:
                return True
        return False

    # Pass 1: filter & snap in-window points for quota metrics, collect per-worker scrape bounds & fleet grid.
    parsed_static: list[tuple[str, str, dict[str, Any], dict[float, str], str | None]] = []
    parsed_usage: list[tuple[str, str, dict[str, Any], dict[float, str], str | None]] = []
    merged: dict[str, list[dict[str, Any]]] = {}
    worker_live_scrape_ts: dict[str, set[float]] = {}
    fleet_grid_set: set[float] = set()

    for w_name, payload in bundle.workers.items():
        if payload.prometheus_error:
            continue
        for mname in _MULTIKUEUE_QUOTA_ALL_METRICS:
            for raw_s in payload.range_by_name.get(mname, []):
                metric_copy = dict(raw_s.get("metric") or {})
                metric_copy["kueue_optimizer_worker"] = w_name
                for scoped_label in ("cluster_queue", "cohort", "parent_cohort", "root_cohort"):
                    orig_val = str(metric_copy.get(scoped_label) or "").strip()
                    if orig_val:
                        metric_copy[scoped_label] = f"{w_name}/{orig_val}"

                if mname in _MULTIKUEUE_QUOTA_STATIC_METRICS:
                    pts_by_ts: dict[float, str] = {}
                    pre_start_ts = float("-inf")
                    pre_start_val: str | None = None
                    for pt in raw_s.get("values") or []:
                        if len(pt) < 2:
                            continue
                        try:
                            raw_t = float(pt[0])
                        except (TypeError, ValueError):
                            continue
                        if raw_t < start_f - 0.001:
                            if raw_t >= pre_start_ts:
                                pre_start_ts = raw_t
                                pre_start_val = str(pt[1])
                            continue
                        g_ts = _parse_in_window_grid_ts(raw_t, start_f, end_f, step_f)
                        if g_ts is None:
                            continue
                        fleet_grid_set.add(g_ts)
                        if not _is_worker_down_at(w_name, g_ts):
                            pts_by_ts[g_ts] = str(pt[1])
                            worker_live_scrape_ts.setdefault(w_name, set()).add(g_ts)
                        elif g_ts not in pts_by_ts and pre_start_val is None:
                            # Retain the value as fallback nominal quota if worker went down immediately.
                            pre_start_val = str(pt[1])
                    parsed_static.append((w_name, mname, metric_copy, pts_by_ts, pre_start_val))
                elif mname in _MULTIKUEUE_QUOTA_USAGE_METRICS:
                    pts_by_ts = {}
                    pre_start_ts = float("-inf")
                    pre_start_val = None
                    for pt in raw_s.get("values") or []:
                        if len(pt) < 2:
                            continue
                        try:
                            raw_t = float(pt[0])
                        except (TypeError, ValueError):
                            continue
                        if raw_t < start_f - 0.001:
                            if raw_t >= pre_start_ts:
                                pre_start_ts = raw_t
                                pre_start_val = str(pt[1])
                            continue
                        g_ts = _parse_in_window_grid_ts(raw_t, start_f, end_f, step_f)
                        if g_ts is None:
                            continue
                        if not _is_worker_down_at(w_name, g_ts):
                            pts_by_ts[g_ts] = str(pt[1])
                    parsed_usage.append((w_name, mname, metric_copy, pts_by_ts, pre_start_val))
                else:
                    aligned_vals: list[list[Any]] = []
                    for pt in raw_s.get("values") or []:
                        if len(pt) < 2:
                            continue
                        g_ts = _parse_in_window_grid_ts(pt[0], start_f, end_f, step_f)
                        if g_ts is None:
                            continue
                        aligned_vals.append([g_ts, pt[1]])
                    merged.setdefault(mname, []).append({"metric": metric_copy, "values": aligned_vals})

    # Pass 2: align BOTH static nominal/cohort quota AND online worker usage/reservation onto fleet_grid
    # so async scrape phase offsets never deflate utilization, while keeping offline workers at 0 usage and
    # never resurrecting CQs deleted before an outage.
    for up_map in up_by_worker.values():
        fleet_grid_set.update(up_map.keys())
    fleet_grid = sorted(fleet_grid_set)
    worker_live_sorted: dict[str, list[float]] = {
        w_name: sorted(ts_set) for w_name, ts_set in worker_live_scrape_ts.items()
    }
    worker_down_ts_sorted: dict[str, list[float]] = {
        w_name: sorted(ts for ts, up_val in up_map.items() if up_val < 0.5)
        for w_name, up_map in up_by_worker.items()
    }

    def _outage_between(w_name: str, ts_a: float, ts_b: float) -> bool:
        """Return True when `w_name` had an outage between the two grid timestamps."""
        lo, hi = min(ts_a, ts_b), max(ts_a, ts_b)
        if hi - lo <= 1e-6:
            return False
        for down_at, rec_at in outage_intervals_by_worker.get(w_name, ()):
            if rec_at is None:
                # Open-ended outage: only its start is known. A worker that is still down never reaches this
                # check, and for a recovered one the `up < 0.5` samples below bound the outage, so block only
                # a carry that crosses the outage start.
                if lo - 1e-6 <= down_at < hi - 1e-6:
                    return True
            elif down_at < hi - 1e-6 and rec_at > lo + 1e-6:
                return True
        down_list = worker_down_ts_sorted.get(w_name, ())
        if down_list:
            idx = bisect_right(down_list, lo - 1e-6)
            if idx < len(down_list) and down_list[idx] < hi - 1e-6:
                return True
        return False

    for w_name, mname, metric_copy, pts_by_ts, pre_start_val in parsed_static:
        obs_ts_sorted = sorted(pts_by_ts.keys())
        if not obs_ts_sorted and pre_start_val is None:
            continue
        w_live_set = worker_live_scrape_ts.get(w_name, set())
        w_live_list = worker_live_sorted.get(w_name, [])
        w_first = w_live_list[0] if w_live_list else None
        series_first = obs_ts_sorted[0] if obs_ts_sorted else None

        filled_vals: list[list[Any]] = []
        for g_ts in fleet_grid:
            if g_ts in pts_by_ts:
                filled_vals.append([g_ts, pts_by_ts[g_ts]])
                continue
            if _is_worker_down_at(w_name, g_ts):
                # Carry forward nominal quota ONLY for CQs that were still alive at the worker's last live
                # scrape before the outage (never resurrect CQs deleted prior to the outage).
                prev_w_idx = bisect_right(w_live_list, g_ts) - 1
                if prev_w_idx >= 0:
                    carry = pts_by_ts.get(w_live_list[prev_w_idx])
                    if carry is None:
                        continue
                elif pre_start_val is not None:
                    carry = pre_start_val
                elif series_first is not None and series_first == w_first:
                    carry = pts_by_ts[series_first]
                else:
                    continue
                filled_vals.append([g_ts, carry])
                continue
            if not obs_ts_sorted:
                if pre_start_val is not None and not w_live_list:
                    filled_vals.append([g_ts, pre_start_val])
                continue
            if g_ts in w_live_set:
                # Worker had a live scrape at g_ts and this CQ was not present (created later or deleted earlier).
                continue
            # Online worker missing a sample at g_ts due to async scrape phase:
            if w_first is not None and g_ts < w_first:
                if series_first == w_first:
                    filled_vals.append([g_ts, pre_start_val if pre_start_val is not None else pts_by_ts[series_first]])
            else:
                prev_w_idx = bisect_right(w_live_list, g_ts) - 1
                if prev_w_idx >= 0:
                    carry = pts_by_ts.get(w_live_list[prev_w_idx])
                    if carry is not None:
                        filled_vals.append([g_ts, carry])

        merged.setdefault(mname, []).append({"metric": metric_copy, "values": filled_vals})

    for w_name, mname, metric_copy, pts_by_ts, pre_start_val in parsed_usage:
        w_live_set = worker_live_scrape_ts.get(w_name, set())
        w_live_list = worker_live_sorted.get(w_name, [])
        if not w_live_list or not fleet_grid:
            aligned_vals = [[ts, val] for ts, val in sorted(pts_by_ts.items())]
            merged.setdefault(mname, []).append({"metric": metric_copy, "values": aligned_vals})
            continue
        w_first = w_live_list[0]
        filled_vals = []
        for g_ts in fleet_grid:
            if _is_worker_down_at(w_name, g_ts):
                continue
            if g_ts in pts_by_ts:
                filled_vals.append([g_ts, pts_by_ts[g_ts]])
                continue
            if g_ts in w_live_set:
                # Worker had a live scrape at g_ts with no usage gauge for this series (0 usage).
                continue
            # Online worker was not scraped at g_ts (async phase offset): align identically to nominal quota,
            # unless an outage occurred between the source timestamp and g_ts.
            if g_ts < w_first:
                if pre_start_val is not None:
                    if not _outage_between(w_name, start_f, g_ts):
                        filled_vals.append([g_ts, pre_start_val])
                elif w_first in pts_by_ts:
                    if not _outage_between(w_name, g_ts, w_first):
                        filled_vals.append([g_ts, pts_by_ts[w_first]])
            else:
                prev_w_idx = bisect_right(w_live_list, g_ts) - 1
                if prev_w_idx >= 0:
                    src_ts = w_live_list[prev_w_idx]
                    carry = pts_by_ts.get(src_ts)
                    if carry is not None and not _outage_between(w_name, src_ts, g_ts):
                        filled_vals.append([g_ts, carry])
        merged.setdefault(mname, []).append({"metric": metric_copy, "values": filled_vals})

    return merged


def _merge_worker_hist_series(
    workers: dict[str, ChamberMetricsPayload],
    *,
    use_end: bool,
) -> dict[str, list[dict[str, Any]]]:
    """Merge only the latency histograms read by Section 3 across all workers, aligning 3a/3c fallback."""
    merged: dict[str, list[dict[str, Any]]] = {}
    for w_name, payload in workers.items():
        # Match per-worker Section 3c fallback: if a worker lacks kueue_admission_wait_time_seconds_bucket,
        # fold its kueue_quota_reserved_wait_time_seconds series into admission_wait so 3a == sum(3c).
        use_quota_reserved_for_adm = (
            not payload.end_hist_by_name.get("kueue_admission_wait_time_seconds_bucket")
            and bool(payload.end_hist_by_name.get("kueue_quota_reserved_wait_time_seconds_bucket"))
        )
        src = payload.end_hist_by_name if use_end else payload.start_hist_by_name
        for mname, series_list in src.items():
            if mname not in _MULTIKUEUE_HIST_SERIES_NAMES:
                continue
            target_name = mname
            if use_quota_reserved_for_adm and mname.startswith("kueue_quota_reserved_wait_time_seconds_"):
                target_name = mname.replace(
                    "kueue_quota_reserved_wait_time_seconds_",
                    "kueue_admission_wait_time_seconds_",
                    1,
                )
            elif use_quota_reserved_for_adm and mname.startswith("kueue_admission_wait_time_seconds_"):
                # Skip stale start_hist admission_wait series so they never collide with renamed quota_reserved.
                continue
            elif not use_quota_reserved_for_adm and mname.startswith("kueue_quota_reserved_wait_time_seconds_"):
                continue
            for raw_s in series_list:
                metric = dict(raw_s.get("metric") or {})
                metric["kueue_optimizer_worker"] = w_name
                if target_name != mname and "__name__" in metric:
                    metric["__name__"] = target_name
                merged.setdefault(target_name, []).append({"metric": metric, "value": raw_s.get("value")})
    return merged


# ==============================================================================
# Section 1: Dispatch & load balance
# ==============================================================================


def _sum_counter_by_cluster(
    series_list: list[dict[str, Any]],
    start_epoch: float,
    *,
    cluster_label: str = "cluster",
) -> dict[str, float]:
    totals: dict[str, float] = {}
    for s in series_list:
        c_name = str((s.get("metric") or {}).get(cluster_label) or "").strip()
        if not c_name:
            continue
        inc = counter_series_total_increase(s, start_epoch)
        if inc > 0.0:
            totals[c_name] = totals.get(c_name, 0.0) + inc
    return totals


def _sum_counter_total(series_list: list[dict[str, Any]], start_epoch: float) -> float:
    return sum(max(0.0, counter_series_total_increase(s, start_epoch)) for s in series_list)


def _count_snapshot_workloads_by_cluster(
    manager_snapshot: dict[str, Any] | None,
    *,
    start_epoch: float | None = None,
    end_epoch: float | None = None,
) -> tuple[dict[str, int], dict[str, int]]:
    """Time-filtered fallback per-worker workload counts derived from manager Workload status.clusterName."""
    admitted: dict[str, int] = {}
    finished: dict[str, int] = {}
    if not manager_snapshot:
        return admitted, finished

    for wl in iter_deduplicated_kueue_workloads(manager_snapshot.get("workloads") or []):
        meta = wl.get("metadata") or {}
        st = wl.get("status") or {}
        c_name = str(st.get("clusterName") or "").strip()
        if not c_name:
            continue
        conds = {
            str(c.get("type")): c
            for c in (st.get("conditions") or [])
            if isinstance(c, dict) and c.get("type")
        }
        c_adm = conds.get("Admitted")
        c_fin = conds.get("Finished")
        is_admitted = bool(c_adm and str(c_adm.get("status") or "") == "True")
        is_finished = bool(c_fin and str(c_fin.get("status") or "") == "True")
        if not is_admitted and not is_finished:
            continue

        fin_reason = str((c_fin or {}).get("reason") or "").lower()
        fin_msg = str((c_fin or {}).get("message") or "").lower()
        is_failed_finish = is_finished and any(
            tok in fin_reason or tok in fin_msg for tok in _FAILED_FINISH_TOKENS
        )
        was_admitted = is_admitted or (
            is_finished
            and not is_failed_finish
            and (bool(st.get("admission")) or fin_reason == "succeeded")
        )

        t_adm = (
            parse_rfc3339_epoch((c_adm or {}).get("lastTransitionTime"))
            if is_admitted
            else None
        )
        if t_adm is None:
            t_adm = parse_rfc3339_epoch(meta.get("creationTimestamp"))
        t_fin = parse_rfc3339_epoch((c_fin or {}).get("lastTransitionTime")) if is_finished else None

        if start_epoch is not None and is_finished and t_fin is not None and t_fin <= float(start_epoch):
            continue
        if end_epoch is not None and t_adm is not None and t_adm >= float(end_epoch):
            continue

        # Tolerate 1-second RFC3339 truncation on lastTransitionTime so first-second admissions are not dropped.
        start_floor = float(math.floor(float(start_epoch))) if start_epoch is not None else None
        if was_admitted:
            in_window_adm = True
            if start_floor is not None and t_adm is not None and t_adm < start_floor - 1e-6:
                in_window_adm = False
            if in_window_adm:
                admitted[c_name] = admitted.get(c_name, 0) + 1

        if is_finished:
            in_window_fin = True
            if start_epoch is not None and t_fin is not None and t_fin <= float(start_epoch):
                in_window_fin = False
            if end_epoch is not None and t_fin is not None and t_fin > float(end_epoch) + 2.0:
                in_window_fin = False
            if in_window_fin:
                finished[c_name] = finished.get(c_name, 0) + 1
    return admitted, finished


def aggregate_multikueue_dispatch_and_load_balance(
    bundle: MultiKueueMetricsBundle,
) -> tuple[list[list[str]], dict[str, Any]]:
    """Aggregate dispatch, admission, completion, and eviction distribution across workers."""
    mgr_prom_ok = bundle.manager is not None and not bundle.manager.prometheus_error
    mgr_range = bundle.manager.range_by_name if mgr_prom_ok and bundle.manager is not None else {}
    has_mgr_mk_disp_series = mgr_prom_ok and "multikueue_workloads_dispatched_total" in mgr_range
    has_mgr_mk_adm_series = mgr_prom_ok and "multikueue_workloads_admitted_total" in mgr_range

    mgr_disp = _sum_counter_by_cluster(
        mgr_range.get("multikueue_workloads_dispatched_total", []),
        bundle.start_epoch,
    )
    mgr_adm = _sum_counter_by_cluster(
        mgr_range.get("multikueue_workloads_admitted_total", []),
        bundle.start_epoch,
    )
    snap_adm, _snap_fin = _count_snapshot_workloads_by_cluster(
        bundle.manager.snapshot if bundle.manager else None,
        start_epoch=bundle.start_epoch,
        end_epoch=bundle.end_epoch,
    )
    has_mgr_snap = bundle.manager is not None and bundle.manager.snapshot is not None

    per_worker_stats: list[dict[str, Any]] = []
    tot_nodes = 0
    tot_mgr_disp = 0
    tot_mgr_adm = 0
    tot_wrk_adm = 0
    tot_wrk_fin = 0
    tot_evict = 0
    any_mgr_disp = False
    any_mgr_adm = False
    any_wrk_prom = False

    for w_name in sorted(bundle.workers.keys()):
        payload = bundle.workers[w_name]
        is_offline = w_name in bundle.offline_workers
        w_nodes = len((payload.snapshot or {}).get("nodes") or [])
        w_prom_ok = not payload.prometheus_error and not (is_offline and not payload.range_by_name)

        if w_prom_ok:
            any_wrk_prom = True
            w_adm: int | None = int(
                round(_sum_counter_total(payload.range_by_name.get("kueue_admitted_workloads_total", []), bundle.start_epoch))
            )
            w_fin: int | None = int(
                round(_sum_counter_total(payload.range_by_name.get("kueue_finished_workloads_total", []), bundle.start_epoch))
            )
            # Align Section 1 EVICTED strictly with Section 4 (`kueue_evicted_workloads_total`).
            w_evict: int | None = int(
                round(_sum_counter_total(payload.range_by_name.get("kueue_evicted_workloads_total", []), bundle.start_epoch))
            )
            tot_wrk_adm += w_adm
            tot_wrk_fin += w_fin
            tot_evict += w_evict
        else:
            w_adm = None
            w_fin = None
            w_evict = None

        m_disp: int | None
        m_adm: int | None
        if has_mgr_mk_disp_series:
            m_disp = int(round(mgr_disp.get(w_name, 0.0)))
            any_mgr_disp = True
        else:
            m_disp = None

        if has_mgr_mk_adm_series:
            m_adm = int(round(mgr_adm.get(w_name, 0.0)))
            any_mgr_adm = True
        elif has_mgr_snap:
            m_adm = snap_adm.get(w_name, 0)
            any_mgr_adm = True
        else:
            m_adm = None

        tot_nodes += w_nodes
        if m_disp is not None:
            tot_mgr_disp += m_disp
        if m_adm is not None:
            tot_mgr_adm += m_adm

        per_worker_stats.append(
            {
                "worker": w_name,
                "namespace": payload.namespace,
                "nodes": w_nodes,
                "offline": is_offline,
                "prometheusAvailable": w_prom_ok,
                "dispatched": m_disp,
                "mgrAdmitted": m_adm,
                "workerAdmitted": w_adm,
                "workerFinished": w_fin,
                "evicted": w_evict,
            }
        )

    # Compute SHARE and headline min/avg/max from manager-confirmed admissions (`mgrAdmitted`) when
    # available, falling back to `workerFinished` then `workerAdmitted` only when manager metrics are unavailable.
    if any_mgr_adm and tot_mgr_adm > 0:
        share_basis = "mgrAdmitted"
        denom_share = tot_mgr_adm
    elif tot_wrk_fin > 0:
        share_basis = "workerFinished"
        denom_share = tot_wrk_fin
    elif tot_wrk_adm > 0:
        share_basis = "workerAdmitted"
        denom_share = tot_wrk_adm
    else:
        share_basis = "mgrAdmitted" if any_mgr_adm else "workerAdmitted"
        denom_share = 0

    rows: list[list[str]] = []
    basis_counts: list[int] = []
    for st in per_worker_stats:
        raw_basis = st.get(share_basis)
        basis_val = int(raw_basis) if raw_basis is not None else 0
        if raw_basis is not None or share_basis == "mgrAdmitted":
            basis_counts.append(basis_val)
        share_pct = (basis_val / denom_share) * 100.0 if denom_share > 0 else 0.0
        st["sharePct"] = share_pct

        if st["offline"]:
            nodes_cell = f"{st['nodes']} (offline)" if st["nodes"] > 0 else "offline"
        else:
            nodes_cell = str(st["nodes"]) if st["nodes"] > 0 else "-"
        disp_str = str(st["dispatched"]) if st["dispatched"] is not None else "N/A"
        madm_str = str(st["mgrAdmitted"]) if st["mgrAdmitted"] is not None else "N/A"
        wadm_str = str(st["workerAdmitted"]) if st["workerAdmitted"] is not None else "N/A"
        wfin_str = str(st["workerFinished"]) if st["workerFinished"] is not None else "N/A"
        ev_str = str(st["evicted"]) if st["evicted"] is not None else "N/A"
        rows.append(
            [
                st["worker"],
                st["namespace"],
                nodes_cell,
                f"{disp_str} / {madm_str}",
                wadm_str,
                wfin_str,
                ev_str,
                f"{share_pct:.1f}%",
            ]
        )

    tot_disp_str = str(tot_mgr_disp) if any_mgr_disp else "N/A"
    tot_madm_str = str(tot_mgr_adm) if any_mgr_adm else "N/A"
    rows.append(
        [
            f"FLEET TOTAL ({len(per_worker_stats)} workers)",
            "-",
            str(tot_nodes) if tot_nodes > 0 else "-",
            f"{tot_disp_str} / {tot_madm_str}",
            str(tot_wrk_adm) if any_wrk_prom else "N/A",
            str(tot_wrk_fin) if any_wrk_prom else "N/A",
            str(tot_evict) if any_wrk_prom else "N/A",
            "100.0%" if denom_share > 0 else "0.0%",
        ]
    )

    skew = {
        "workerCount": len(per_worker_stats),
        "totalNodes": tot_nodes,
        "totalDispatched": tot_mgr_disp,
        "totalManagerAdmitted": tot_mgr_adm,
        "totalWorkerAdmitted": tot_wrk_adm,
        "totalWorkerFinished": tot_wrk_fin,
        "totalEvicted": tot_evict,
        "shareBasis": share_basis,
        "minWorkerAdmitted": min(basis_counts) if basis_counts else 0,
        "maxWorkerAdmitted": max(basis_counts) if basis_counts else 0,
        "avgWorkerAdmitted": (sum(basis_counts) / len(basis_counts)) if basis_counts else 0.0,
        "workers": per_worker_stats,
    }
    return rows, skew


# ==============================================================================
# Section 2, 3 & 4: Quota, Latencies, Evictions & Reclaims
# ==============================================================================


def aggregate_worker_quota_utilization(bundle: MultiKueueMetricsBundle) -> list[list[str]]:
    """Aggregate worker ClusterQueue & Cohort quota utilization across all worker clusters."""
    combined = _merge_worker_quota_series(bundle)
    raw_rows = report_aggregated_quota_utilization(
        combined,
        bundle.start_epoch,
        end=bundle.end_epoch,
    )
    renamed: list[list[str]] = []
    for row in raw_rows:
        scope = row[0]
        if scope == "ClusterQueue Quotas (All)":
            scope = "Worker Fleet Total (All)"
        elif scope.startswith("ClusterQueue Quotas (Per-CQ"):
            scope = scope.replace("ClusterQueue Quotas", "Worker ClusterQueues", 1)
        elif scope.startswith("ClusterQueue: "):
            scope = "Worker: " + scope[len("ClusterQueue: "):]
        renamed.append([scope, *row[1:]])
    return renamed


def aggregate_worker_and_manager_latencies(
    bundle: MultiKueueMetricsBundle,
) -> dict[str, Any]:
    """Compute aggregated wait and execution histograms across workers and manager."""
    merged_end = _merge_worker_hist_series(bundle.workers, use_end=True)
    merged_start = _merge_worker_hist_series(bundle.workers, use_end=False)
    reset_warnings: list[str] = []

    worker_wait_rows = report_aggregated_wait_time_by_priority(
        merged_end,
        merged_start,
        metric_name="kueue_admission_wait_time_seconds",
    )
    worker_exec_rows = report_aggregated_wait_time_by_priority(
        merged_end,
        merged_start,
        metric_name="kueue_execution_time_seconds",
    )

    # Preserve per-worker reset warnings (attributed by worker name) rather than collapsing across workers.
    per_worker_wait_rows: list[list[str]] = []
    for w_name in sorted(bundle.workers.keys()):
        payload = bundle.workers[w_name]
        w_resets: list[str] = []
        w_rows = report_aggregated_wait_time_by_priority(
            payload.end_hist_by_name,
            payload.start_hist_by_name,
            metric_name="kueue_admission_wait_time_seconds",
            reset_warnings=w_resets,
        )
        # Also detect execution_time resets on this worker without recomputing quantiles/rows.
        detect_histogram_resets(
            payload.end_hist_by_name,
            payload.start_hist_by_name,
            "kueue_execution_time_seconds",
            lambda m: m.get("priority_class", "").strip() or "<none>",
            reset_warnings=w_resets,
        )
        for wr in w_rows:
            per_worker_wait_rows.append([w_name, *wr])
        for warn in w_resets:
            tagged = f"{w_name}: {warn}"
            if tagged not in reset_warnings:
                reset_warnings.append(tagged)

    mgr_adm_rows: list[list[str]] = []
    mgr_check_rows: list[list[str]] = []
    if bundle.manager is not None:
        mgr_resets: list[str] = []
        mgr_adm_rows = report_aggregated_wait_time_by_priority(
            bundle.manager.end_hist_by_name,
            bundle.manager.start_hist_by_name,
            metric_name="kueue_admission_wait_time_seconds",
            reset_warnings=mgr_resets,
        )
        mgr_check_rows = report_aggregated_wait_time_by_priority(
            bundle.manager.end_hist_by_name,
            bundle.manager.start_hist_by_name,
            metric_name="kueue_admission_checks_wait_time_seconds",
            reset_warnings=mgr_resets,
        )
        for warn in mgr_resets:
            tagged = f"manager: {warn}"
            if tagged not in reset_warnings:
                reset_warnings.append(tagged)

    return {
        "workerAdmissionWait": worker_wait_rows,
        "workerExecutionTime": worker_exec_rows,
        "perWorkerAdmissionWait": per_worker_wait_rows,
        "managerAdmissionWait": mgr_adm_rows,
        "managerAdmissionCheckWait": mgr_check_rows,
        "resetWarnings": reset_warnings,
    }


def aggregate_worker_evictions_and_reclaims(
    bundle: MultiKueueMetricsBundle,
) -> tuple[list[list[str]], list[list[str]], list[list[str]]]:
    """Sum eviction, reclaim, and preemption counters additively across all worker clusters."""
    per_worker_stats: list[EvictionsAndReclaimsStats] = []
    per_worker_rows: list[list[str]] = []

    for w_name in sorted(bundle.workers.keys()):
        payload = bundle.workers[w_name]
        is_offline = w_name in bundle.offline_workers
        w_prom_ok = not payload.prometheus_error and not (is_offline and not payload.range_by_name)
        if not w_prom_ok:
            per_worker_rows.append([w_name, payload.namespace, "N/A", "N/A", "N/A", "N/A"])
            continue
        w_stats = compute_evictions_and_reclaims_stats(payload.range_by_name, bundle.start_epoch)
        per_worker_stats.append(w_stats)
        per_worker_rows.append(
            [
                w_name,
                payload.namespace,
                str(int(round(w_stats.total_evictions))),
                str(int(round(w_stats.total_unique_evictions))),
                str(int(round(w_stats.total_reclaims))),
                str(int(round(w_stats.total_preemptions))),
            ]
        )

    fleet_stats = merge_evictions_and_reclaims_stats(per_worker_stats)
    fleet_summary, fleet_breakdown = format_evictions_and_reclaims_rows(fleet_stats)
    return fleet_summary, fleet_breakdown, per_worker_rows


# ==============================================================================
# Section 5: Snapshot synthesis & fleet saturation
# ==============================================================================


def _workload_cluster_target(wl: dict[str, Any]) -> str:
    """Return the authoritative MultiKueue target cluster from `status.clusterName` only."""
    st = wl.get("status") or {}
    return str(st.get("clusterName") or "").strip()


def _with_scoped_namespace(obj: dict[str, Any], prefix: str) -> dict[str, Any]:
    """Return a shallow copy of a K8s object with non-system `metadata.namespace` prefixed by `prefix__`."""
    raw_meta = obj.get("metadata")
    meta = dict(raw_meta) if isinstance(raw_meta, dict) else {}
    ns = str(meta.get("namespace") or "default")
    if ns not in SAT_SYSTEM_NAMESPACES:
        meta["namespace"] = f"{prefix}__{ns}"
    return {**obj, "metadata": meta}


def _scope_snapshot_workloads_and_pods(
    worker_name: str,
    snap: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Prefix non-system workload/pod namespaces with worker_name using shallow metadata copies."""
    scoped_wls = [
        _with_scoped_namespace(wl, worker_name)
        for wl in (snap.get("workloads") or [])
        if isinstance(wl, dict)
    ]
    scoped_pods = [
        _with_scoped_namespace(pod, worker_name)
        for pod in (snap.get("pods") or [])
        if isinstance(pod, dict)
    ]
    return scoped_wls, scoped_pods


def _workload_has_true_condition(wl: dict[str, Any], cond_type: str) -> bool:
    for c in ((wl.get("status") or {}).get("conditions") or []):
        if isinstance(c, dict) and str(c.get("type") or "") == cond_type and str(c.get("status") or "") == "True":
            return True
    return False


def _mark_workload_stale_interrupted(wl: dict[str, Any]) -> dict[str, Any]:
    """Mark an unfinished workload from an offline/stale snapshot as evicted so it never scores active_at_end."""
    st = dict(wl.get("status") or {})
    existing_conds = [c for c in (st.get("conditions") or []) if isinstance(c, dict)]
    updated_conds = [
        c for c in existing_conds if str(c.get("type") or "") not in ("Admitted", "Evicted")
    ]
    updated_conds.append({"type": "Admitted", "status": "False", "reason": "WorkerOfflineStaleSnapshot"})
    updated_conds.append({"type": "Evicted", "status": "True", "reason": "WorkerOfflineStaleSnapshot"})
    st["conditions"] = updated_conds
    return {**wl, "status": st}


def _reconcile_worker_workload_with_manager(
    w_wl: dict[str, Any],
    m_wl: dict[str, Any],
    *,
    is_worker_stale: bool,
) -> dict[str, Any]:
    """Prefer authoritative manager conditions when manager is terminal/interrupted or worker snapshot is stale."""
    mgr_terminal = (
        _workload_has_true_condition(m_wl, "Finished")
        or _workload_has_true_condition(m_wl, "Evicted")
        or _workload_has_true_condition(m_wl, "Preempted")
    )
    if mgr_terminal:
        return m_wl
    if is_worker_stale:
        if _workload_has_true_condition(m_wl, "Admitted") or _workload_has_true_condition(w_wl, "Admitted"):
            return _mark_workload_stale_interrupted(m_wl)
        return m_wl
    return w_wl


def _worker_capacity_steps(
    w_snap: dict[str, Any],
    start_epoch: float,
) -> list[tuple[float, dict[str, float]]]:
    """Convert one worker snapshot's `nodeCapacityTimeline` or `nodes` into sorted `(epoch, capacity)` steps."""
    timeline = w_snap.get("nodeCapacityTimeline")
    if timeline:
        by_epoch: dict[float, dict[str, float]] = {}
        for entry in timeline:
            if not isinstance(entry, dict) or entry.get("epoch") is None or isinstance(entry.get("epoch"), bool):
                continue
            try:
                ep = float(entry["epoch"])
            except (TypeError, ValueError):
                continue
            if not math.isfinite(ep):
                continue
            raw_cap = entry.get("capacity") if entry.get("capacity") is not None else entry.get("allocatable")
            by_epoch[ep] = _parse_capacity_mapping(raw_cap)
        if by_epoch:
            return sorted(by_epoch.items(), key=lambda item: item[0])

    nodes = w_snap.get("nodes") or []
    if not nodes:
        return []
    start_f = float(start_epoch)
    initial_cap: dict[str, float] = {}
    deltas_by_ts: dict[float, dict[str, float]] = {}
    for node in nodes:
        if not isinstance(node, dict):
            continue
        meta = node.get("metadata") or {}
        st = node.get("status") or {}
        alloc = _parse_capacity_mapping(st.get("allocatable") or st.get("capacity") or {})
        if not alloc:
            continue
        t_created = parse_rfc3339_epoch(meta.get("creationTimestamp"))
        t_deleted = parse_rfc3339_epoch(meta.get("deletionTimestamp"))
        if t_deleted is not None and t_deleted <= start_f:
            continue
        if t_created is None or t_created <= start_f:
            for rk, rv in alloc.items():
                initial_cap[rk] = initial_cap.get(rk, 0.0) + rv
        else:
            d = deltas_by_ts.setdefault(t_created, {})
            for rk, rv in alloc.items():
                d[rk] = d.get(rk, 0.0) + rv
        if t_deleted is not None:
            d = deltas_by_ts.setdefault(t_deleted, {})
            for rk, rv in alloc.items():
                d[rk] = d.get(rk, 0.0) - rv

    steps: list[tuple[float, dict[str, float]]] = [(start_f, dict(initial_cap))]
    running = dict(initial_cap)
    for ts in sorted(deltas_by_ts.keys()):
        for rk, dv in deltas_by_ts[ts].items():
            nxt = running.get(rk, 0.0) + dv
            if nxt > 1e-9:
                running[rk] = nxt
            else:
                running.pop(rk, None)
        steps.append((ts, dict(running)))
    return steps


def _synthesize_fleet_node_capacity_timeline(
    worker_snaps: dict[str, dict[str, Any]],
    start_epoch: float,
) -> list[dict[str, Any]] | None:
    """Synthesize a piecewise-constant fleet `nodeCapacityTimeline` when any worker has a timeline."""
    if not any(snap.get("nodeCapacityTimeline") for snap in worker_snaps.values()):
        return None
    start_f = float(start_epoch)
    per_worker_steps: list[list[tuple[float, dict[str, float]]]] = []
    transition_epochs: set[float] = {start_f}
    for snap in worker_snaps.values():
        steps = _worker_capacity_steps(snap, start_f)
        if not steps:
            continue
        per_worker_steps.append(steps)
        for ep, _ in steps:
            if ep >= start_f - 1e-3:
                transition_epochs.add(max(start_f, ep))
    if not per_worker_steps:
        return None

    def _cap_at(steps: list[tuple[float, dict[str, float]]], t: float) -> dict[str, float]:
        cur: dict[str, float] = {}
        matched = False
        for ep, cap in steps:
            if ep <= t + (1e-3 if t == start_f else 1e-9):
                cur = cap
                matched = True
            else:
                break
        return cur if matched else {}

    fleet_timeline: list[dict[str, Any]] = []
    prev_cap: dict[str, float] | None = None
    for t in sorted(transition_epochs):
        tot: dict[str, float] = {}
        for steps in per_worker_steps:
            for rk, rv in _cap_at(steps, t).items():
                if rv > 0.0:
                    tot[rk] = tot.get(rk, 0.0) + rv
        if prev_cap is None or tot != prev_cap:
            fleet_timeline.append({"epoch": t, "capacity": tot})
            prev_cap = tot
    return fleet_timeline or None


def _worker_snapshot_staleness(
    bundle: MultiKueueMetricsBundle,
    w_name: str,
    outage_intervals_by_worker: Mapping[str, tuple[tuple[float, float | None], ...]],
) -> tuple[bool, float | None]:
    """Return `(is_worker_stale, captured_at_epoch)` for `w_name`."""
    payload = bundle.workers[w_name]
    raw_snap = payload.snapshot or {}
    captured_raw = raw_snap.get("capturedAtEpoch")
    captured_at: float | None = None
    if captured_raw is not None and not isinstance(captured_raw, bool):
        try:
            cand_cap = float(captured_raw)
            if math.isfinite(cand_cap):
                captured_at = cand_cap
        except (TypeError, ValueError):
            captured_at = None
    outage_iv_list = outage_intervals_by_worker.get(w_name, ())
    captured_pre_or_in_outage = any(
        (rec_at is None and (captured_at is None or captured_at <= down_at + 2.0))
        or (
            rec_at is not None
            and captured_at is not None
            and down_at - 1e-6 <= captured_at < rec_at - 1e-6
        )
        for down_at, rec_at in outage_iv_list
    )
    is_worker_stale = bool(
        w_name in bundle.offline_workers
        or payload.snapshot_is_stale
        or raw_snap.get("snapshotIsStale")
        or captured_pre_or_in_outage
        or (captured_at is not None and captured_at < bundle.end_epoch - 2.0)
    )
    return is_worker_stale, captured_at


def _mk_origin_copy_rank(w_wl: dict[str, Any], *, is_worker_stale: bool) -> int:
    """Rank remote worker copies for managerless `multikueue-origin` deduplication (higher wins)."""
    finished_ok = False
    evicted = (
        _workload_has_true_condition(w_wl, "Evicted")
        or _workload_has_true_condition(w_wl, "Preempted")
    )
    for cond in (w_wl.get("status") or {}).get("conditions") or []:
        if not isinstance(cond, dict):
            continue
        if cond.get("type") == "Finished" and str(cond.get("status") or "").lower() == "true":
            reason = str(cond.get("reason") or "")
            msg = str(cond.get("message") or "")
            if not _is_failed_finish_condition(reason, msg):
                finished_ok = True
                break
    if finished_ok and not evicted:
        return 3
    if (
        not is_worker_stale
        and _workload_has_true_condition(w_wl, "Admitted")
        and not _workload_has_true_condition(w_wl, "Finished")
        and not evicted
    ):
        return 2
    return 0 if is_worker_stale else 1


def _is_management_local_running_or_completed(wl: dict[str, Any]) -> bool:
    """Return True when a management Workload with no `status.clusterName` ran locally on management."""
    if _workload_has_true_condition(wl, "Evicted") or _workload_has_true_condition(wl, "Preempted"):
        return False
    if _workload_has_true_condition(wl, "Admitted"):
        return True
    for cond in ((wl.get("status") or {}).get("conditions") or []):
        if (
            isinstance(cond, dict)
            and str(cond.get("type") or "") == "Finished"
            and str(cond.get("status") or "") == "True"
        ):
            return not _is_failed_finish_condition(
                str(cond.get("reason") or ""),
                str(cond.get("message") or ""),
            )
    return False


def _worker_snapshot_missing_capacity(
    bundle: MultiKueueMetricsBundle,
    w_name: str,
    payload: ChamberMetricsPayload,
) -> tuple[bool, str]:
    """Return `(is_missing, warning_message)` when a worker lacks usable capacity snapshot data."""
    if payload.snapshot is None:
        return (
            True,
            f"Cluster snapshot missing for worker '{w_name}' ({payload.namespace}); "
            f"excluding '{w_name}' workloads from worker fleet saturation to avoid inflating utilization without node capacity.",
        )
    if (
        w_name in bundle.offline_workers
        and not (payload.snapshot.get("nodes") or [])
        and not payload.snapshot.get("nodeCapacityTimeline")
    ):
        return (
            True,
            f"Offline worker '{w_name}' ({payload.namespace}) snapshot has no nodes or nodeCapacityTimeline; "
            f"excluding '{w_name}' workloads from worker fleet saturation.",
        )
    return False, ""


def _synthesize_multikueue_worker_snapshots_detailed(
    bundle: MultiKueueMetricsBundle,
    *,
    build_fleet_snapshot: bool = True,
) -> tuple[
    dict[str, dict[str, Any]],
    dict[str, Any] | None,
    dict[str, dict[str, int]],
    list[dict[str, Any]],
    list[str],
]:
    """Internal snapshot synthesis returning `(worker_snaps, fleet_snap, provenance, mgr_unassigned, warnings)`."""
    mgr_snap = bundle.manager.snapshot if bundle.manager else None
    mgr_by_worker: dict[str, list[dict[str, Any]]] = {w: [] for w in bundle.workers}
    mgr_wl_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    mgr_unassigned: list[dict[str, Any]] = []
    synthesis_warnings: list[str] = []

    if mgr_snap:
        for wl in mgr_snap.get("workloads") or []:
            if not isinstance(wl, dict):
                continue
            meta = wl.get("metadata")
            meta_d = meta if isinstance(meta, dict) else {}
            ns = str(meta_d.get("namespace") or "default")
            if ns in SAT_SYSTEM_NAMESPACES:
                continue
            name = str(meta_d.get("name") or "")
            if name:
                mgr_wl_by_key[(ns, name)] = wl
            target = _workload_cluster_target(wl)
            if target in mgr_by_worker:
                mgr_by_worker[target].append(wl)
            elif not target:
                # Never route management-local admitted/completed workloads (running on management's own
                # non-MultiKueue ClusterQueue) into worker fleet saturation whose denominator omits manager nodes.
                if not _is_management_local_running_or_completed(wl):
                    mgr_unassigned.append(wl)
            else:
                if _is_management_local_running_or_completed(wl):
                    synthesis_warnings.append(
                        f"Manager workload '{ns}/{name}' references unrecognized clusterName '{target}'; "
                        "skipped as management-local."
                    )
                else:
                    mgr_unassigned.append(wl)
                    synthesis_warnings.append(
                        f"Manager workload '{ns}/{name}' references unrecognized clusterName '{target}'; "
                        "routed to fleet-level unassigned."
                    )

    outage_intervals_by_worker = _collect_worker_outage_intervals(bundle)

    # When manager.snapshot is absent, deduplicate speculative AllAtOnce remote copies across workers
    # carrying `kueue.x-k8s.io/multikueue-origin` using outcome/staleness rank (higher rank wins).
    mk_origin_owner: dict[tuple[str, str, str], tuple[int, str]] = {}
    if mgr_snap is None:
        for w_name in sorted(bundle.workers.keys()):
            w_is_stale, _ = _worker_snapshot_staleness(bundle, w_name, outage_intervals_by_worker)
            raw_snap = bundle.workers[w_name].snapshot or {}
            for w_wl in raw_snap.get("workloads") or []:
                if not isinstance(w_wl, dict):
                    continue
                w_meta_d = w_wl.get("metadata") if isinstance(w_wl.get("metadata"), dict) else {}
                origin = str((w_meta_d.get("labels") or {}).get("kueue.x-k8s.io/multikueue-origin") or "").strip()
                w_wl_name = str(w_meta_d.get("name") or "")
                if not origin or not w_wl_name:
                    continue
                w_ns = str(w_meta_d.get("namespace") or "default")
                okey = (origin, w_ns, w_wl_name)
                rank = _mk_origin_copy_rank(w_wl, is_worker_stale=w_is_stale)
                prev = mk_origin_owner.get(okey)
                if prev is None or rank > prev[0]:
                    mk_origin_owner[okey] = (rank, w_name)

    worker_snaps: dict[str, dict[str, Any]] = {}
    provenance: dict[str, dict[str, int]] = {}
    fleet_nodes: list[dict[str, Any]] = []
    fleet_workloads: list[dict[str, Any]] = []
    fleet_pods: list[dict[str, Any]] = []

    for w_name in sorted(bundle.workers.keys()):
        payload = bundle.workers[w_name]
        missing_cap, missing_warn = _worker_snapshot_missing_capacity(bundle, w_name, payload)
        if missing_warn:
            synthesis_warnings.append(missing_warn)
        raw_snap = payload.snapshot or {}
        nodes = list(raw_snap.get("nodes") or [])
        raw_live_wls = [wl for wl in (raw_snap.get("workloads") or []) if isinstance(wl, dict)]
        raw_pods = [p for p in (raw_snap.get("pods") or []) if isinstance(p, dict)]

        is_worker_stale, captured_at = _worker_snapshot_staleness(
            bundle, w_name, outage_intervals_by_worker
        )

        # Never credit stale pre-outage `infra-pods` from an offline worker's snapshot.
        pods = (
            [
                p
                for p in raw_pods
                if str((p.get("metadata") or {}).get("namespace") or "default") != CHAMBER_INFRA_NAMESPACE
            ]
            if is_worker_stale
            else raw_pods
        )

        reconciled_wls: list[dict[str, Any]] = []
        live_keys: set[tuple[str, str]] = set()
        for w_wl in raw_live_wls:
            w_meta = w_wl.get("metadata")
            w_meta_d = w_meta if isinstance(w_meta, dict) else {}
            w_ns = str(w_meta_d.get("namespace") or "default")
            w_wl_name = str(w_meta_d.get("name") or "")
            w_key = (w_ns, w_wl_name)

            m_wl = mgr_wl_by_key.get(w_key) if w_wl_name else None
            if m_wl is not None:
                # Reconcile MultiKueue-origin remote copy against authoritative manager status.clusterName:
                # drops failover copies left on a dead worker AND drops N speculative AllAtOnce copies.
                m_target = _workload_cluster_target(m_wl)
                if m_target != w_name:
                    continue
                eff_wl = _reconcile_worker_workload_with_manager(w_wl, m_wl, is_worker_stale=is_worker_stale)
            else:
                if mgr_snap is None and w_wl_name:
                    origin = str((w_meta_d.get("labels") or {}).get("kueue.x-k8s.io/multikueue-origin") or "").strip()
                    if origin:
                        owner_entry = mk_origin_owner.get((origin, w_ns, w_wl_name))
                        if owner_entry is not None and owner_entry[1] != w_name:
                            continue
                if is_worker_stale:
                    # Stale pre-outage snapshot: never credit unfinished admitted workloads as active_at_end.
                    eff_wl = (
                        _mark_workload_stale_interrupted(w_wl)
                        if _workload_has_true_condition(w_wl, "Admitted")
                        and not _workload_has_true_condition(w_wl, "Finished")
                        else w_wl
                    )
                else:
                    eff_wl = w_wl

            reconciled_wls.append(eff_wl)
            if w_wl_name:
                live_keys.add(w_key)

        supplemented = 0
        for m_wl in mgr_by_worker.get(w_name, []):
            m_meta = m_wl.get("metadata")
            m_meta_d = m_meta if isinstance(m_meta, dict) else {}
            m_key = (str(m_meta_d.get("namespace") or "default"), str(m_meta_d.get("name") or ""))
            if m_key not in live_keys:
                eff_m_wl = (
                    _mark_workload_stale_interrupted(m_wl)
                    if is_worker_stale
                    and _workload_has_true_condition(m_wl, "Admitted")
                    and not _workload_has_true_condition(m_wl, "Finished")
                    else m_wl
                )
                reconciled_wls.append(eff_m_wl)
                live_keys.add(m_key)
                supplemented += 1

        provenance[w_name] = {
            "nodes": len(nodes),
            "liveWorkerWorkloads": len(reconciled_wls) - supplemented,
            "managerRecoveredAfterGc": supplemented,
            "liveWorkerPods": len(pods),
        }
        w_snap: dict[str, Any] = {
            "nodes": nodes,
            "workloads": reconciled_wls,
            "pods": pods,
        }
        if captured_at is not None:
            w_snap["capturedAtEpoch"] = captured_at
        elif not is_worker_stale:
            w_snap["capturedAtEpoch"] = bundle.end_epoch
        if is_worker_stale:
            w_snap["snapshotIsStale"] = True
        if raw_snap.get("nodeCapacityTimeline"):
            w_snap["nodeCapacityTimeline"] = raw_snap["nodeCapacityTimeline"]
        worker_snaps[w_name] = w_snap

        if build_fleet_snapshot and not missing_cap:
            fleet_nodes.extend(nodes)
            s_wls, s_pods = _scope_snapshot_workloads_and_pods(w_name, w_snap)
            fleet_workloads.extend(s_wls)
            fleet_pods.extend(s_pods)

    fleet_snap: dict[str, Any] | None = None
    if build_fleet_snapshot:
        for u_wl in mgr_unassigned:
            fleet_workloads.append(_with_scoped_namespace(u_wl, "manager"))

        fleet_timeline = _synthesize_fleet_node_capacity_timeline(worker_snaps, bundle.start_epoch)
        if fleet_nodes or fleet_timeline:
            fleet_snap = {
                "capturedAtEpoch": bundle.end_epoch,
                "nodes": fleet_nodes,
                "workloads": fleet_workloads,
                "pods": fleet_pods,
            }
            if fleet_timeline:
                fleet_snap["nodeCapacityTimeline"] = fleet_timeline
    return worker_snaps, fleet_snap, provenance, mgr_unassigned, synthesis_warnings


def synthesize_multikueue_worker_snapshots(
    bundle: MultiKueueMetricsBundle,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any] | None, dict[str, dict[str, int]]]:
    """Build per-worker and fleet snapshots combining live worker state with manager Workload records.

    MultiKueue deletes remote Workload/JobSet/Pod objects on a worker immediately once a remote
    Workload finishes. Merging manager Workloads matching `status.clusterName` (for any key not
    still present on the worker) recovers complete finished-workload saturation per worker without
    double-counting live worker objects, failed-over copies, or speculative `AllAtOnce` probes.
    """
    worker_snaps, fleet_snap, provenance, _mgr_unassigned, _warnings = (
        _synthesize_multikueue_worker_snapshots_detailed(bundle, build_fleet_snapshot=True)
    )
    return worker_snaps, fleet_snap, provenance


def aggregate_fleet_saturation(
    bundle: MultiKueueMetricsBundle,
) -> dict[str, Any]:
    """Compute fleet and per-worker effective uninterrupted saturation in a single pass (Section 5)."""
    worker_snaps, _fleet_snap, provenance, mgr_unassigned, synthesis_warnings = (
        _synthesize_multikueue_worker_snapshots_detailed(bundle, build_fleet_snapshot=False)
    )
    eval_duration = max(0.0, float(bundle.end_epoch) - float(bundle.start_epoch))

    per_worker: dict[str, dict[str, Any]] = {}
    fleet_cap_res_sec: dict[str, float] = {}
    accumulators: list[_SaturationAccumulator] = []

    for w_name in sorted(worker_snaps.keys()):
        w_snap = worker_snaps[w_name]
        comp = compute_saturation_components(
            w_snap,
            bundle.start_epoch,
            bundle.end_epoch,
        )
        if comp is not None:
            w_cap, w_avg_cap, w_acc = comp
            w_rows, w_sub = _format_saturation_report(w_cap, w_avg_cap, w_acc, eval_duration)
            for rk, val in w_cap.items():
                fleet_cap_res_sec[rk] = fleet_cap_res_sec.get(rk, 0.0) + val
            accumulators.append(w_acc)
        else:
            w_rows, w_sub = [], ""
            payload = bundle.workers[w_name]
            missing_cap, _ = _worker_snapshot_missing_capacity(bundle, w_name, payload)
            # Match fleet_snap semantics for valid 0-node snapshots, but never add workloads of a worker
            # with a missing/unusable capacity snapshot into a fleet numerator whose denominator omits it.
            if not missing_cap and eval_duration > 0.0 and w_snap.get("workloads"):
                nodeless_acc = _SaturationAccumulator()
                p_by_wl, p_by_name, _ = _partition_and_index_pods(w_snap.get("pods") or [])
                _accumulate_kueue_workloads(
                    nodeless_acc,
                    w_snap["workloads"],
                    p_by_wl,
                    bundle.start_epoch,
                    bundle.end_epoch,
                    pods_by_pod_name=p_by_name,
                )
                accumulators.append(nodeless_acc)
        per_worker[w_name] = {
            "rows": w_rows,
            "subtitle": w_sub,
            "provenance": provenance.get(w_name, {}),
        }

    if mgr_unassigned and eval_duration > 0.0:
        unassigned_acc = _SaturationAccumulator()
        # Only unadmitted/evicted/admitted-pending workloads belong in fleet-level mgr_unassigned; never
        # credit completed/active_at_end resource-seconds without matching worker node capacity.
        for u_wl in iter_deduplicated_kueue_workloads(mgr_unassigned):
            cls_res = classify_workload_for_saturation(u_wl, [], bundle.start_epoch, bundle.end_epoch)
            if cls_res.outcome == "excluded_interrupted":
                unassigned_acc.cnt_excluded_interrupted += 1
                unassigned_acc.pods_excluded_interrupted += cls_res.pod_count
            elif cls_res.outcome == "admitted_pending_pods":
                unassigned_acc.cnt_admitted_pending_pods += 1
                unassigned_acc.pods_admitted_pending_pods += cls_res.pod_count
            elif cls_res.outcome == "pending":
                unassigned_acc.cnt_pending += 1
                unassigned_acc.pods_pending += cls_res.pod_count
        accumulators.append(unassigned_acc)

    fleet_rows: list[list[str]] = []
    fleet_subtitle = ""
    if fleet_cap_res_sec and eval_duration > 0.0:
        fleet_avg_cap = {rk: val / eval_duration for rk, val in fleet_cap_res_sec.items() if val > 0.0}
        fleet_acc = _merge_saturation_accumulators(accumulators)
        fleet_rows, fleet_subtitle = _format_saturation_report(
            fleet_cap_res_sec, fleet_avg_cap, fleet_acc, eval_duration
        )

    return {
        "fleetRows": fleet_rows,
        "fleetSubtitle": fleet_subtitle,
        "perWorker": per_worker,
        "provenance": provenance,
        "warnings": synthesis_warnings,
    }


def aggregate_manager_quota_and_evictions(
    bundle: MultiKueueMetricsBundle,
) -> tuple[list[list[str]], list[list[str]], list[list[str]]]:
    """Compute management cluster quota utilization and eviction/reclaim/preemption summaries."""
    if bundle.manager is None or bundle.manager.prometheus_error:
        return [], [], []
    mgr_quota = report_aggregated_quota_utilization(
        bundle.manager.range_by_name,
        bundle.start_epoch,
        end=bundle.end_epoch,
    )
    mgr_ev_sum, mgr_ev_brk = report_aggregated_evictions_and_reclaims(
        bundle.manager.range_by_name,
        bundle.start_epoch,
    )
    return mgr_quota, mgr_ev_sum, mgr_ev_brk


# ==============================================================================
# Report assembly & rendering
# ==============================================================================


def compute_multikueue_report(
    bundle: MultiKueueMetricsBundle,
    *,
    manager_namespace: str = "",
    workload_namespace: str = "ai-lab",
    queueing_strategy: str = "",
    jobset_count: int = 0,
    total_pods: int = 0,
) -> dict[str, Any]:
    """Compute all MultiKueue fleet & per-worker statistics into a structured dictionary."""
    dispatch_rows, dispatch_summary = aggregate_multikueue_dispatch_and_load_balance(bundle)
    quota_rows = aggregate_worker_quota_utilization(bundle)
    latencies = aggregate_worker_and_manager_latencies(bundle)
    evict_summary, evict_breakdown, per_worker_evict = aggregate_worker_evictions_and_reclaims(bundle)
    mgr_quota_rows, mgr_evict_summary, mgr_evict_breakdown = aggregate_manager_quota_and_evictions(bundle)
    saturation = aggregate_fleet_saturation(bundle)

    collection_warnings = [
        f"Prometheus data for '{payload.name}' ({payload.namespace}) is missing or partial: "
        f"{_sanitize_error_summary(payload.prometheus_error)}"
        for payload in [bundle.manager, *(w for _name, w in sorted(bundle.workers.items()))]
        if payload is not None and payload.prometheus_error
    ]
    collection_warnings.extend(saturation.get("warnings") or [])

    return {
        "metadata": {
            "managerNamespace": manager_namespace or (bundle.manager.namespace if bundle.manager else ""),
            "workerNamespaces": {k: v.namespace for k, v in sorted(bundle.workers.items())},
            "workloadNamespace": workload_namespace,
            "queueingStrategy": queueing_strategy,
            "workerCount": len(bundle.workers),
            "jobsetCount": int(jobset_count),
            "totalPods": int(total_pods),
            "startEpoch": bundle.start_epoch,
            "endEpoch": bundle.end_epoch,
            "queryEndEpoch": bundle.query_end_epoch,
            "durationSec": max(0.0, bundle.end_epoch - bundle.start_epoch),
            "stepSec": bundle.step,
            "collectionWarnings": collection_warnings,
        },
        "dispatchRows": dispatch_rows,
        "dispatchSummary": dispatch_summary,
        "quotaRows": quota_rows,
        "managerQuotaRows": mgr_quota_rows,
        "latencies": latencies,
        "evictionsSummary": evict_summary,
        "evictionsBreakdown": evict_breakdown,
        "perWorkerEvictions": per_worker_evict,
        "managerEvictionsSummary": mgr_evict_summary,
        "managerEvictionsBreakdown": mgr_evict_breakdown,
        "saturation": saturation,
    }


def print_multikueue_report(report: dict[str, Any]) -> None:
    """Print human-readable tables for aggregated MultiKueue worker & management statistics."""
    meta = report["metadata"]
    dispatch_summary = report["dispatchSummary"]
    latencies = report["latencies"]
    sat = report["saturation"]

    start_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(meta["startEpoch"]))
    end_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(meta["endEpoch"]))
    q_end_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(meta["queryEndEpoch"]))
    worker_desc = ", ".join(f"{k}={v}" for k, v in sorted(meta["workerNamespaces"].items()))

    print("")
    print("================================================================================")
    print("                MULTIKUEUE FLEET & WORKER STATISTICS REPORT                     ")
    print("================================================================================")
    print(f"Manager Chamber:      {meta['managerNamespace'] or 'N/A'}")
    print(f"Worker Chambers ({meta['workerCount']}):  {worker_desc}")
    if meta["workloadNamespace"]:
        print(f"Workload Namespace:   {meta['workloadNamespace']}")
    if meta["queueingStrategy"]:
        print(f"Queueing Strategy:    {meta['queueingStrategy']}")
    if meta["jobsetCount"] or meta["totalPods"]:
        print(f"Workloads Submitted:  {meta['jobsetCount']} JobSets ({meta['totalPods']} total pods)")
    print(f"Eval Window:          {start_iso} -> {end_iso} ({meta['durationSec']:.1f}s)")
    print(f"Prometheus Query End: {q_end_iso} (step={meta['stepSec']:g}s)")
    for warning in meta.get("collectionWarnings") or []:
        print(f"WARNING: {warning}")
    print("================================================================================")

    basis_label = {
        "mgrAdmitted": "Manager-confirmed admissions per worker",
        "workerFinished": "Worker finished workloads per worker",
        "workerAdmitted": "Worker admissions per worker",
    }.get(dispatch_summary.get("shareBasis", "mgrAdmitted"), "Admissions per worker")
    print("")
    print("=== 1. MultiKueue Dispatch & Per-Worker Load Balance ===")
    print(
        f"    {basis_label}: min={dispatch_summary['minWorkerAdmitted']}, "
        f"avg={format_num(dispatch_summary['avgWorkerAdmitted'])}, "
        f"max={dispatch_summary['maxWorkerAdmitted']}"
    )
    print(
        "    Note: WRK ADMITTED includes speculative AllAtOnce worker admissions later deleted by MultiKueue; "
        "SHARE uses MGR ADM when available."
    )
    print("")
    print_table(
        [
            "WORKER CLUSTER",
            "CHAMBER NS",
            "NODES",
            "MGR DISP / ADM",
            "WRK ADMITTED",
            "WRK FINISHED",
            "EVICTED",
            "SHARE",
        ],
        report["dispatchRows"],
    )

    print("")
    print("=== 2. Aggregated Worker ClusterQueue & Cohort Quota Utilization ===")
    print("")
    if report["quotaRows"]:
        print_table(
            ["QUOTA SCOPE", "RESOURCE", "P50", "P90", "P99", "AVG", "AVG USED / QUOTA"],
            report["quotaRows"],
        )
    else:
        print("  (No worker ClusterQueue or Cohort quota series recorded)")
    if report.get("managerQuotaRows"):
        print("")
        print("  -- 2b. Management Cluster ClusterQueue & Cohort Quota Utilization --")
        print_table(
            ["QUOTA SCOPE", "RESOURCE", "P50", "P90", "P99", "AVG", "AVG USED / QUOTA"],
            report["managerQuotaRows"],
        )

    print("")
    print("=== 3. Aggregated Wait & Execution Latency Across Workers & Manager ===")
    reset_warnings = latencies.get("resetWarnings") or []
    if reset_warnings:
        print(format_histogram_reset_warning(reset_warnings, "priority series"))
    print("")
    if latencies["workerAdmissionWait"]:
        print("  -- 3a. Worker Cluster Admission Wait Time (kueue_admission_wait_time_seconds across all workers) --")
        print_table(
            ["PRIORITY CLASS", "P50", "P90", "P99", "AVG", "ADMISSIONS"],
            latencies["workerAdmissionWait"],
        )
    else:
        print("  (No worker admission wait time observations recorded)")

    if latencies["workerExecutionTime"]:
        print("")
        print("  -- 3b. Worker Execution Time (kueue_execution_time_seconds across all workers) --")
        print_table(
            ["PRIORITY CLASS", "P50", "P90", "P99", "AVG", "OBSERVATIONS"],
            latencies["workerExecutionTime"],
        )

    if latencies["perWorkerAdmissionWait"]:
        print("")
        print("  -- 3c. Per-Worker Admission Wait Time --")
        print_table(
            ["WORKER CLUSTER", "PRIORITY CLASS", "P50", "P90", "P99", "AVG", "ADMISSIONS"],
            latencies["perWorkerAdmissionWait"],
        )

    if latencies["managerAdmissionCheckWait"] or latencies["managerAdmissionWait"]:
        print("")
        print("  -- 3d. Management Cluster MultiKueue Dispatch & End-to-End Wait --")
        if latencies["managerAdmissionCheckWait"]:
            print("  (Manager MultiKueue AdmissionCheck wait: kueue_admission_checks_wait_time_seconds)")
            print_table(
                ["PRIORITY CLASS", "P50", "P90", "P99", "AVG", "ADMISSIONS"],
                latencies["managerAdmissionCheckWait"],
            )
        if latencies["managerAdmissionWait"]:
            print("  (Manager total admission wait: kueue_admission_wait_time_seconds)")
            print_table(
                ["PRIORITY CLASS", "P50", "P90", "P99", "AVG", "ADMISSIONS"],
                latencies["managerAdmissionWait"],
            )

    print("")
    print("=== 4. Aggregated Worker Evictions, Reclaims & Preemptions ===")
    print("")
    print_table(
        ["CATEGORY", "METRIC", "TOTAL", "DETAILS"],
        report["evictionsSummary"],
    )
    if report["perWorkerEvictions"]:
        print("")
        print_table(
            ["WORKER CLUSTER", "CHAMBER NS", "EVICTIONS", "UNIQUE EVICTED", "RECLAIMS", "PREEMPTIONS"],
            report["perWorkerEvictions"],
        )
    if report["evictionsBreakdown"]:
        print("")
        print_table(
            ["BREAKDOWN TYPE", "LABELS", "COUNT"],
            report["evictionsBreakdown"],
        )
    if report.get("managerEvictionsSummary"):
        print("")
        print("  -- 4b. Management Cluster Evictions, Reclaims & Preemptions --")
        print_table(
            ["CATEGORY", "METRIC", "TOTAL", "DETAILS"],
            report["managerEvictionsSummary"],
        )
        if report.get("managerEvictionsBreakdown"):
            print("")
            print_table(
                ["BREAKDOWN TYPE", "LABELS", "COUNT"],
                report["managerEvictionsBreakdown"],
            )

    sat_headers = list(SATURATION_TABLE_HEADERS)
    print("")
    print("=== 5. Fleet & Per-Worker Effective Uninterrupted Physical Saturation ===")
    if sat["fleetSubtitle"]:
        print(sat["fleetSubtitle"])
    print("")
    if sat["fleetRows"]:
        print("  -- 5a. Worker Fleet Total Saturation --")
        print_table(sat_headers, sat["fleetRows"])
    else:
        print("  (No worker Node/Workload snapshots available to compute fleet saturation)")

    for w_name in sorted(sat["perWorker"].keys()):
        w_sat = sat["perWorker"][w_name]
        w_prov = w_sat.get("provenance") or {}
        prov_note = (
            f"live_wl={w_prov.get('liveWorkerWorkloads', 0)}, "
            f"mgr_gc_recovered={w_prov.get('managerRecoveredAfterGc', 0)}"
        )
        print("")
        print(f"  -- 5b. Worker Cluster '{w_name}' Saturation ({prov_note}) --")
        if w_sat["subtitle"]:
            print(w_sat["subtitle"])
        if w_sat["rows"]:
            print_table(sat_headers, w_sat["rows"])
        else:
            print(_EMPTY_WORKER_SAT_PLACEHOLDER)
    print("================================================================================")


# ==============================================================================
# CLI target builder & validation
# ==============================================================================


def build_worker_targets_from_args(
    *,
    worker_namespaces: list[str],
    worker_cluster_names: list[str] | None = None,
    worker_prometheus_urls: list[str] | None = None,
    worker_snapshot_jsons: list[str] | None = None,
    worker_kubeconfigs: list[str] | None = None,
    base_worker_prometheus_port: int | None = None,
) -> list[WorkerTarget]:
    """Construct validated WorkerTarget objects from CLI arguments."""
    if not worker_namespaces:
        raise ValueError("At least one worker chamber namespace is required.")
    n = len(worker_namespaces)
    if worker_cluster_names is not None and len(worker_cluster_names) != n:
        raise ValueError(
            f"--worker-cluster-names count ({len(worker_cluster_names)}) must match "
            f"--worker-namespaces count ({n})."
        )
    if worker_prometheus_urls is not None and len(worker_prometheus_urls) != n:
        raise ValueError(
            f"--worker-prometheus-urls count ({len(worker_prometheus_urls)}) must match "
            f"--worker-namespaces count ({n})."
        )
    if worker_snapshot_jsons is not None and len(worker_snapshot_jsons) != n:
        raise ValueError(
            f"--worker-snapshot-jsons count ({len(worker_snapshot_jsons)}) must match "
            f"--worker-namespaces count ({n})."
        )
    if worker_kubeconfigs is not None and len(worker_kubeconfigs) != n:
        raise ValueError(
            f"--worker-kubeconfigs count ({len(worker_kubeconfigs)}) must match "
            f"--worker-namespaces count ({n})."
        )

    clean_namespaces: list[str] = []
    for raw_ns in worker_namespaces:
        clean_namespaces.append(validate_dns_label(raw_ns, "worker namespace"))
    if len(set(clean_namespaces)) != n:
        raise ValueError(f"--worker-namespaces must be unique, got {clean_namespaces}.")

    pad_width = 3 if n >= 100 else 2
    clean_cluster_names: list[str] = []
    for idx in range(n):
        raw_name = (
            worker_cluster_names[idx]
            if worker_cluster_names is not None
            else f"worker-{idx + 1:0{pad_width}d}"
        )
        stripped = str(raw_name).strip()
        if stripped.lower() in _RESERVED_WORKER_NAMES:
            raise ValueError(
                f"Worker cluster name '{raw_name}' is reserved "
                f"(reserved: {', '.join(sorted(_RESERVED_WORKER_NAMES))})."
            )
        clean_cluster_names.append(validate_dns_subdomain(stripped, "worker cluster name"))
    if len(set(clean_cluster_names)) != n:
        raise ValueError(f"--worker-cluster-names must be unique, got {clean_cluster_names}.")

    targets: list[WorkerTarget] = []
    for idx, w_ns in enumerate(clean_namespaces):
        c_name = clean_cluster_names[idx]
        raw_url = worker_prometheus_urls[idx].strip() if worker_prometheus_urls is not None else ""
        p_url: str | None = raw_url or None
        if not p_url and base_worker_prometheus_port is not None:
            p_url = f"http://127.0.0.1:{int(base_worker_prometheus_port) + idx}"
        snap_json = worker_snapshot_jsons[idx].strip() if worker_snapshot_jsons is not None else ""
        kc_path = worker_kubeconfigs[idx].strip() if worker_kubeconfigs is not None else ""
        targets.append(
            WorkerTarget(
                cluster_name=c_name,
                chamber_namespace=w_ns,
                prometheus_url=p_url,
                snapshot_json_path=snap_json,
                kubeconfig_path=kc_path,
            )
        )
    return targets
