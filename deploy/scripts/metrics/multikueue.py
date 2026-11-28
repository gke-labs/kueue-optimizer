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

from concurrent.futures import ThreadPoolExecutor
import copy
from dataclasses import dataclass, field
import math
import sys
import time
from typing import Any

from chamber.parsers import format_num
from metrics.aggregations import (
    report_aggregated_evictions_and_reclaims,
    report_aggregated_quota_utilization,
    report_aggregated_wait_time_by_priority,
)
from metrics.catalog import raw_series_identity
from metrics.formatting import print_table
from metrics.prometheus import PrometheusClient, compute_effective_step, counter_series_total_increase
from metrics.saturation import (
    SAT_SYSTEM_NAMESPACES,
    load_or_fetch_cluster_snapshot,
    report_effective_uninterrupted_saturation,
)


PROM_RANGE_EXPR = '{__name__=~"kueue_.*|multikueue_.*",__name__!~".*_(bucket|sum|count)"}'
PROM_HIST_EXPR = '{__name__=~"kueue_.*_(bucket|sum|count)"}'
PROM_COUNTER_INSTANT_EXPR = '{__name__=~"(kueue|multikueue)_.*_total"}'


@dataclass(frozen=True)
class WorkerTarget:
    """Prometheus and cluster snapshot coordinates for a MultiKueue worker (or manager) chamber."""

    cluster_name: str
    chamber_namespace: str
    prometheus_url: str | None = None
    snapshot_json_path: str = ""
    kubeconfig_path: str = ""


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


@dataclass
class MultiKueueMetricsBundle:
    """Collection of Prometheus and snapshot payloads across 1 manager and N workers."""

    workers: dict[str, ChamberMetricsPayload]
    manager: ChamberMetricsPayload | None = None
    start_epoch: float = 0.0
    end_epoch: float = 0.0
    query_end_epoch: float = 0.0
    step: float = 10.0


def _index_series_by_name(series: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    by_name: dict[str, list[dict[str, Any]]] = {}
    for item in series:
        mname = str((item.get("metric") or {}).get("__name__") or "")
        if mname:
            by_name.setdefault(mname, []).append(item)
    return by_name


def _merge_instant_counter_samples(
    range_by_name: dict[str, list[dict[str, Any]]],
    instant_series: list[dict[str, Any]],
    *,
    append: bool,
) -> None:
    """Attach instant boundary counter samples onto range series so step-aligned grid tails never clip totals."""
    if not instant_series:
        return
    by_key: dict[tuple[str, tuple[tuple[str, str], ...]], dict[str, Any]] = {}
    for mname, s_list in range_by_name.items():
        for s in s_list:
            by_key[(mname, raw_series_identity(s.get("metric") or {}))] = s

    for item in instant_series:
        metric = item.get("metric") or {}
        mname = str(metric.get("__name__") or "")
        val_pair = item.get("value")
        if not mname or not isinstance(val_pair, (list, tuple)) or len(val_pair) < 2:
            continue
        try:
            ts = float(val_pair[0])
        except (TypeError, ValueError):
            continue
        pt = [ts, str(val_pair[1])]
        key = (mname, raw_series_identity(metric))
        existing = by_key.get(key)
        if existing is None:
            if append:
                new_s = {"metric": dict(metric), "values": [pt]}
                range_by_name.setdefault(mname, []).append(new_s)
                by_key[key] = new_s
            continue
        vals = existing.setdefault("values", [])
        if not vals:
            vals.append(pt)
            continue
        if append:
            try:
                last_ts = float(vals[-1][0])
            except (TypeError, ValueError):
                last_ts = float("-inf")
            if ts > last_ts + 1e-6:
                vals.append(pt)
        else:
            try:
                first_ts = float(vals[0][0])
            except (TypeError, ValueError):
                first_ts = float("inf")
            if ts < first_ts - 1e-6:
                vals.insert(0, pt)


def _fetch_single_chamber_payload(
    target: WorkerTarget,
    *,
    baseline_time: float,
    query_end: float,
    step: float,
) -> ChamberMetricsPayload:
    range_by_name: dict[str, list[dict[str, Any]]] = {}
    end_hist_by_name: dict[str, list[dict[str, Any]]] = {}
    start_hist_by_name: dict[str, list[dict[str, Any]]] = {}
    prometheus_error = ""

    if target.prometheus_url or target.chamber_namespace:
        client: PrometheusClient | None = None
        try:
            # Never fall back to a shared localhost port: each chamber must be read from its own Prometheus.
            client = PrometheusClient(target.prometheus_url, target.chamber_namespace, probe_default_ports=False)
            range_by_name = _index_series_by_name(
                client.query_range(PROM_RANGE_EXPR, baseline_time, query_end, step=step)
            )
            _merge_instant_counter_samples(
                range_by_name,
                client.query_instant(PROM_COUNTER_INSTANT_EXPR, query_end),
                append=True,
            )
            _merge_instant_counter_samples(
                range_by_name,
                client.query_instant(PROM_COUNTER_INSTANT_EXPR, baseline_time),
                append=False,
            )
            end_hist_by_name = _index_series_by_name(client.query_instant(PROM_HIST_EXPR, query_end))
            start_hist_by_name = _index_series_by_name(client.query_instant(PROM_HIST_EXPR, baseline_time))
        except Exception as exc:
            # Best effort: an unreachable chamber (for example a worker in a simulated outage) must not abort
            # the fleet report, but the gap is recorded so missing data is never mistaken for measured zeros.
            prometheus_error = f"{type(exc).__name__}: {exc}"
            print(
                f"WARNING: Prometheus metrics unavailable or partial for chamber '{target.chamber_namespace}' "
                f"({target.cluster_name}): {prometheus_error}",
                file=sys.stderr,
                flush=True,
            )
        finally:
            if client is not None:
                client.close()

    snapshot = load_or_fetch_cluster_snapshot(
        target.snapshot_json_path,
        target.chamber_namespace,
        kubeconfig_path=target.kubeconfig_path,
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


def collect_multikueue_metrics(
    *,
    worker_targets: list[WorkerTarget],
    manager_target: WorkerTarget | None = None,
    start_epoch: float,
    end_epoch: float,
    query_end_epoch: float | None = None,
    step: float = 1.0,
    pre_collected_snapshots: dict[str, dict[str, Any] | None] | None = None,
) -> MultiKueueMetricsBundle:
    """Concurrently query Prometheus and snapshots from all worker chambers (and optional manager)."""
    eff_query_end = float(query_end_epoch if query_end_epoch is not None else max(end_epoch, time.time()))
    baseline_time = max(0.0, float(start_epoch) - 1.0)
    effective_step = compute_effective_step(baseline_time, eff_query_end, step)
    if effective_step > float(step):
        print(
            f"  Note: Auto-scaled MultiKueue query step from {step:g}s to {effective_step:g}s "
            f"for {eff_query_end - baseline_time:.0f}s window (Prometheus point limit).",
            flush=True,
        )
    targets: list[tuple[str, WorkerTarget]] = []
    if manager_target is not None:
        targets.append(("__manager__", manager_target))
    for wt in worker_targets:
        targets.append((wt.cluster_name, wt))

    results: dict[str, ChamberMetricsPayload] = {}
    if targets:
        with ThreadPoolExecutor(max_workers=len(targets)) as pool:
            futs = {
                pool.submit(
                    _fetch_single_chamber_payload,
                    tgt,
                    baseline_time=baseline_time,
                    query_end=eff_query_end,
                    step=effective_step,
                ): key
                for key, tgt in targets
            }
            for fut, key in futs.items():
                results[key] = fut.result()

    pre_snaps = pre_collected_snapshots or {}
    mgr_payload = results.get("__manager__")
    if mgr_payload is not None and "__manager__" in pre_snaps and pre_snaps["__manager__"] is not None:
        mgr_payload.snapshot = pre_snaps["__manager__"]

    workers_map: dict[str, ChamberMetricsPayload] = {}
    for wt in worker_targets:
        payload = results[wt.cluster_name]
        pre_snap = pre_snaps.get(wt.cluster_name)
        # A worker that cannot be listed at report time (for example during an outage) falls back to the
        # last snapshot captured while it was reachable.
        if pre_snap is not None and not (payload.snapshot or {}).get("nodes"):
            payload.snapshot = pre_snap
        workers_map[wt.cluster_name] = payload

    return MultiKueueMetricsBundle(
        workers=workers_map,
        manager=mgr_payload,
        start_epoch=float(start_epoch),
        end_epoch=float(end_epoch),
        query_end_epoch=eff_query_end,
        step=float(effective_step),
    )


def _snap_ts_to_grid(ts: float, start_epoch: float, step: float) -> float:
    if step <= 0.0:
        return round(float(ts), 3)
    # Round half up: Python's banker's rounding would merge two neighbouring samples that sit exactly
    # half a step off the grid (query ranges start one second before `start_epoch`, so step=2 does).
    bucket = math.floor((float(ts) - float(start_epoch)) / float(step) + 0.5)
    return round(float(start_epoch) + bucket * float(step), 3)


def _merge_worker_range_series(
    workers: dict[str, ChamberMetricsPayload],
    *,
    start_epoch: float,
    step: float,
    scope_quota_labels: bool = False,
) -> dict[str, list[dict[str, Any]]]:
    """Combine worker Prometheus range series without cross-worker label collisions.

    When `scope_quota_labels=True`, aligns timestamps to the canonical `(start_epoch, step)`
    grid and prefixes `cluster_queue` and `cohort` labels with `<worker>/` so fleet-wide
    aggregation sums across every worker's ClusterQueues and preserves per-worker rows.
    """
    merged: dict[str, list[dict[str, Any]]] = {}
    for w_name, payload in workers.items():
        for mname, series_list in payload.range_by_name.items():
            for raw_s in series_list:
                s_copy: dict[str, Any] = {
                    "metric": dict(raw_s.get("metric") or {}),
                    "values": [],
                }
                s_copy["metric"]["kueue_optimizer_worker"] = w_name
                if scope_quota_labels:
                    # Scope every queue and cohort reference, including the hierarchy labels, so parent
                    # cohorts still resolve and nested cohort quota is not counted once per level.
                    for scoped_label in ("cluster_queue", "cohort", "parent_cohort", "root_cohort"):
                        orig_val = str(s_copy["metric"].get(scoped_label) or "").strip()
                        if orig_val:
                            s_copy["metric"][scoped_label] = f"{w_name}/{orig_val}"
                    aligned_vals: list[list[Any]] = []
                    for pt in raw_s.get("values") or []:
                        if len(pt) < 2:
                            continue
                        try:
                            snapped = _snap_ts_to_grid(float(pt[0]), start_epoch, step)
                        except (TypeError, ValueError):
                            continue
                        aligned_vals.append([snapped, pt[1]])
                    s_copy["values"] = aligned_vals
                else:
                    s_copy["values"] = list(raw_s.get("values") or [])
                merged.setdefault(mname, []).append(s_copy)
    return merged


def _merge_worker_hist_series(
    workers: dict[str, ChamberMetricsPayload],
    *,
    use_end: bool,
) -> dict[str, list[dict[str, Any]]]:
    """Merge instant histogram series across all workers while isolating identities by worker."""
    merged: dict[str, list[dict[str, Any]]] = {}
    for w_name, payload in workers.items():
        src = payload.end_hist_by_name if use_end else payload.start_hist_by_name
        for mname, series_list in src.items():
            for raw_s in series_list:
                metric = dict(raw_s.get("metric") or {})
                metric["kueue_optimizer_worker"] = w_name
                merged.setdefault(mname, []).append({"metric": metric, "value": raw_s.get("value")})
    return merged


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


def _count_snapshot_workloads_by_cluster(manager_snapshot: dict[str, Any] | None) -> tuple[dict[str, int], dict[str, int]]:
    """Fallback per-worker workload counts derived from manager Workload status.clusterName."""
    admitted: dict[str, int] = {}
    finished: dict[str, int] = {}
    if not manager_snapshot:
        return admitted, finished
    for wl in manager_snapshot.get("workloads") or []:
        if not isinstance(wl, dict):
            continue
        meta = wl.get("metadata") or {}
        ns = str(meta.get("namespace") or "default")
        if ns in SAT_SYSTEM_NAMESPACES:
            continue
        st = wl.get("status") or {}
        c_name = str(st.get("clusterName") or "").strip()
        if not c_name:
            continue
        conds = {
            str(c.get("type")): str(c.get("status") or "")
            for c in (st.get("conditions") or [])
            if isinstance(c, dict) and c.get("type")
        }
        if conds.get("Admitted") == "True" or conds.get("QuotaReserved") == "True" or conds.get("Finished") == "True":
            admitted[c_name] = admitted.get(c_name, 0) + 1
        if conds.get("Finished") == "True":
            finished[c_name] = finished.get(c_name, 0) + 1
    return admitted, finished


def aggregate_multikueue_dispatch_and_load_balance(
    bundle: MultiKueueMetricsBundle,
) -> tuple[list[list[str]], dict[str, Any]]:
    """Aggregate dispatch, admission, completion, and eviction distribution across workers."""
    mgr_range = bundle.manager.range_by_name if bundle.manager else {}
    mgr_disp = _sum_counter_by_cluster(
        mgr_range.get("multikueue_workloads_dispatched_total", []),
        bundle.start_epoch,
    )
    mgr_adm = _sum_counter_by_cluster(
        mgr_range.get("multikueue_workloads_admitted_total", []),
        bundle.start_epoch,
    )
    mgr_evict = _sum_counter_by_cluster(
        mgr_range.get("multikueue_workloads_evicted_total", []),
        bundle.start_epoch,
    )
    snap_adm, snap_fin = _count_snapshot_workloads_by_cluster(
        bundle.manager.snapshot if bundle.manager else None
    )

    per_worker_stats: list[dict[str, Any]] = []
    tot_nodes = 0
    tot_mgr_disp = 0
    tot_mgr_adm = 0
    tot_wrk_adm = 0
    tot_wrk_fin = 0
    tot_evict = 0

    for w_name in sorted(bundle.workers.keys()):
        payload = bundle.workers[w_name]
        w_nodes = len((payload.snapshot or {}).get("nodes") or [])
        w_adm_prom = int(round(_sum_counter_total(payload.range_by_name.get("kueue_admitted_workloads_total", []), bundle.start_epoch)))
        w_fin_prom = int(round(_sum_counter_total(payload.range_by_name.get("kueue_finished_workloads_total", []), bundle.start_epoch)))
        w_evict_prom = int(round(_sum_counter_total(payload.range_by_name.get("kueue_evicted_workloads_total", []), bundle.start_epoch)))

        m_disp = int(round(mgr_disp.get(w_name, 0.0)))
        m_adm = int(round(mgr_adm.get(w_name, 0.0))) or snap_adm.get(w_name, 0)
        m_evict = int(round(mgr_evict.get(w_name, 0.0)))

        eff_adm = w_adm_prom if w_adm_prom > 0 else m_adm
        eff_fin = w_fin_prom if w_fin_prom > 0 else snap_fin.get(w_name, 0)
        eff_disp = m_disp if m_disp > 0 else max(eff_adm, m_adm)
        eff_evict = max(w_evict_prom, m_evict)

        tot_nodes += w_nodes
        tot_mgr_disp += eff_disp
        tot_mgr_adm += m_adm
        tot_wrk_adm += eff_adm
        tot_wrk_fin += eff_fin
        tot_evict += eff_evict

        per_worker_stats.append(
            {
                "worker": w_name,
                "namespace": payload.namespace,
                "nodes": w_nodes,
                "dispatched": eff_disp,
                "mgrAdmitted": m_adm,
                "workerAdmitted": eff_adm,
                "workerFinished": eff_fin,
                "evicted": eff_evict,
            }
        )

    rows: list[list[str]] = []
    denom_share = tot_wrk_adm if tot_wrk_adm > 0 else max(1, tot_mgr_adm)
    for st in per_worker_stats:
        basis = st["workerAdmitted"] if tot_wrk_adm > 0 else st["mgrAdmitted"]
        share_pct = (basis / denom_share) * 100.0 if denom_share > 0 else 0.0
        st["sharePct"] = share_pct
        rows.append(
            [
                st["worker"],
                st["namespace"],
                str(st["nodes"]) if st["nodes"] > 0 else "-",
                f"{st['dispatched']} / {st['mgrAdmitted']}",
                str(st["workerAdmitted"]),
                str(st["workerFinished"]),
                str(st["evicted"]),
                f"{share_pct:.1f}%",
            ]
        )

    rows.append(
        [
            f"FLEET TOTAL ({len(per_worker_stats)} workers)",
            "-",
            str(tot_nodes) if tot_nodes > 0 else "-",
            f"{tot_mgr_disp} / {tot_mgr_adm}",
            str(tot_wrk_adm),
            str(tot_wrk_fin),
            str(tot_evict),
            "100.0%" if (tot_wrk_adm or tot_mgr_adm) else "0.0%",
        ]
    )

    adm_counts = [st["workerAdmitted"] for st in per_worker_stats]
    skew = {
        "workerCount": len(per_worker_stats),
        "totalNodes": tot_nodes,
        "totalDispatched": tot_mgr_disp,
        "totalManagerAdmitted": tot_mgr_adm,
        "totalWorkerAdmitted": tot_wrk_adm,
        "totalWorkerFinished": tot_wrk_fin,
        "totalEvicted": tot_evict,
        "minWorkerAdmitted": min(adm_counts) if adm_counts else 0,
        "maxWorkerAdmitted": max(adm_counts) if adm_counts else 0,
        "avgWorkerAdmitted": (sum(adm_counts) / len(adm_counts)) if adm_counts else 0.0,
        "workers": per_worker_stats,
    }
    return rows, skew


def aggregate_worker_quota_utilization(bundle: MultiKueueMetricsBundle) -> list[list[str]]:
    """Aggregate worker ClusterQueue & Cohort quota utilization across all worker clusters."""
    combined = _merge_worker_range_series(
        bundle.workers,
        start_epoch=bundle.start_epoch,
        step=bundle.step,
        scope_quota_labels=True,
    )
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
        reset_warnings=reset_warnings,
    )
    worker_exec_rows = report_aggregated_wait_time_by_priority(
        merged_end,
        merged_start,
        metric_name="kueue_execution_time_seconds",
        reset_warnings=reset_warnings,
    )

    per_worker_wait_rows: list[list[str]] = []
    for w_name in sorted(bundle.workers.keys()):
        payload = bundle.workers[w_name]
        w_rows = report_aggregated_wait_time_by_priority(
            payload.end_hist_by_name,
            payload.start_hist_by_name,
            metric_name="kueue_admission_wait_time_seconds",
        )
        for wr in w_rows:
            per_worker_wait_rows.append([w_name, *wr])

    mgr_adm_rows: list[list[str]] = []
    mgr_check_rows: list[list[str]] = []
    if bundle.manager is not None:
        mgr_adm_rows = report_aggregated_wait_time_by_priority(
            bundle.manager.end_hist_by_name,
            bundle.manager.start_hist_by_name,
            metric_name="kueue_admission_wait_time_seconds",
            reset_warnings=reset_warnings,
        )
        mgr_check_rows = report_aggregated_wait_time_by_priority(
            bundle.manager.end_hist_by_name,
            bundle.manager.start_hist_by_name,
            metric_name="kueue_admission_checks_wait_time_seconds",
            reset_warnings=reset_warnings,
        )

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
    """Sum eviction, reclaim, and preemption counters across all worker clusters."""
    merged = _merge_worker_range_series(
        bundle.workers,
        start_epoch=bundle.start_epoch,
        step=bundle.step,
        scope_quota_labels=False,
    )
    fleet_summary, fleet_breakdown = report_aggregated_evictions_and_reclaims(
        merged,
        bundle.start_epoch,
    )

    per_worker_rows: list[list[str]] = []
    for w_name in sorted(bundle.workers.keys()):
        payload = bundle.workers[w_name]
        w_sum, _ = report_aggregated_evictions_and_reclaims(payload.range_by_name, bundle.start_epoch)
        totals = {r[0]: r[2] for r in w_sum}
        evicted_unique = w_sum[0][3].split(":")[-1].strip() if w_sum else "0"
        per_worker_rows.append(
            [
                w_name,
                payload.namespace,
                totals.get("Total Evictions", "0"),
                evicted_unique,
                totals.get("Total Reclaims", "0"),
                totals.get("Total Preemptions", "0"),
            ]
        )
    return fleet_summary, fleet_breakdown, per_worker_rows


def _workload_cluster_target(wl: dict[str, Any]) -> str:
    st = wl.get("status") or {}
    cluster = str(st.get("clusterName") or "").strip()
    if cluster:
        return cluster
    nom = st.get("nominatedClusterNames") or []
    if nom:
        return str(nom[0]).strip()
    return ""


def _scope_snapshot_workloads_and_pods(
    worker_name: str,
    snap: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Prefix non-system workload/pod namespaces with worker_name so fleet merging never collides."""
    scoped_wls: list[dict[str, Any]] = []
    for wl in snap.get("workloads") or []:
        if not isinstance(wl, dict):
            continue
        wl_copy = copy.deepcopy(wl)
        meta = wl_copy.setdefault("metadata", {})
        ns = str(meta.get("namespace") or "default")
        if ns not in SAT_SYSTEM_NAMESPACES:
            meta["namespace"] = f"{worker_name}__{ns}"
        scoped_wls.append(wl_copy)

    scoped_pods: list[dict[str, Any]] = []
    for pod in snap.get("pods") or []:
        if not isinstance(pod, dict):
            continue
        pod_copy = copy.deepcopy(pod)
        meta = pod_copy.setdefault("metadata", {})
        ns = str(meta.get("namespace") or "default")
        if ns not in SAT_SYSTEM_NAMESPACES:
            meta["namespace"] = f"{worker_name}__{ns}"
        scoped_pods.append(pod_copy)

    return scoped_wls, scoped_pods


def synthesize_multikueue_worker_snapshots(
    bundle: MultiKueueMetricsBundle,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any] | None, dict[str, dict[str, int]]]:
    """Build per-worker and fleet snapshots combining live worker state with manager Workload records.

    MultiKueue deletes remote Workload/JobSet/Pod objects on a worker immediately once a remote
    Workload finishes. Merging manager Workloads matching `status.clusterName` (for any key not
    still present on the worker) recovers complete finished-workload saturation per worker without
    double-counting live worker objects.
    """
    mgr_snap = bundle.manager.snapshot if bundle.manager else None
    mgr_by_worker: dict[str, list[dict[str, Any]]] = {w: [] for w in bundle.workers}
    mgr_unassigned: list[dict[str, Any]] = []

    if mgr_snap:
        for wl in mgr_snap.get("workloads") or []:
            if not isinstance(wl, dict):
                continue
            ns = str((wl.get("metadata") or {}).get("namespace") or "default")
            if ns in SAT_SYSTEM_NAMESPACES:
                continue
            target = _workload_cluster_target(wl)
            if target in mgr_by_worker:
                mgr_by_worker[target].append(wl)
            elif not target:
                mgr_unassigned.append(wl)

    worker_snaps: dict[str, dict[str, Any]] = {}
    provenance: dict[str, dict[str, int]] = {}
    fleet_nodes: list[dict[str, Any]] = []
    fleet_workloads: list[dict[str, Any]] = []
    fleet_pods: list[dict[str, Any]] = []

    for w_name in sorted(bundle.workers.keys()):
        raw_snap = bundle.workers[w_name].snapshot or {}
        nodes = list(raw_snap.get("nodes") or [])
        live_wls = list(raw_snap.get("workloads") or [])
        pods = list(raw_snap.get("pods") or [])

        live_keys: set[tuple[str, str]] = {
            (
                str((wl.get("metadata") or {}).get("namespace") or "default"),
                str((wl.get("metadata") or {}).get("name") or ""),
            )
            for wl in live_wls
            if isinstance(wl, dict)
        }
        supplemented = 0
        merged_wls = list(live_wls)
        for m_wl in mgr_by_worker.get(w_name, []):
            m_meta = m_wl.get("metadata") or {}
            m_key = (str(m_meta.get("namespace") or "default"), str(m_meta.get("name") or ""))
            if m_key not in live_keys:
                merged_wls.append(copy.deepcopy(m_wl))
                live_keys.add(m_key)
                supplemented += 1

        provenance[w_name] = {
            "nodes": len(nodes),
            "liveWorkerWorkloads": len(live_wls),
            "managerRecoveredAfterGc": supplemented,
            "liveWorkerPods": len(pods),
        }
        w_snap: dict[str, Any] = {
            "capturedAtEpoch": raw_snap.get("capturedAtEpoch") or bundle.end_epoch,
            "nodes": nodes,
            "workloads": merged_wls,
            "pods": pods,
        }
        if raw_snap.get("nodeCapacityTimeline"):
            w_snap["nodeCapacityTimeline"] = raw_snap["nodeCapacityTimeline"]
        worker_snaps[w_name] = w_snap

        fleet_nodes.extend(nodes)
        s_wls, s_pods = _scope_snapshot_workloads_and_pods(w_name, w_snap)
        fleet_workloads.extend(s_wls)
        fleet_pods.extend(s_pods)

    for u_wl in mgr_unassigned:
        u_copy = copy.deepcopy(u_wl)
        u_meta = u_copy.setdefault("metadata", {})
        u_ns = str(u_meta.get("namespace") or "default")
        if u_ns not in SAT_SYSTEM_NAMESPACES:
            u_meta["namespace"] = f"manager__{u_ns}"
        fleet_workloads.append(u_copy)

    fleet_snap: dict[str, Any] | None = None
    if fleet_nodes:
        fleet_snap = {
            "capturedAtEpoch": bundle.end_epoch,
            "nodes": fleet_nodes,
            "workloads": fleet_workloads,
            "pods": fleet_pods,
        }
    return worker_snaps, fleet_snap, provenance


def aggregate_fleet_saturation(
    bundle: MultiKueueMetricsBundle,
) -> dict[str, Any]:
    """Compute fleet and per-worker effective uninterrupted saturation (report Section 5)."""
    worker_snaps, fleet_snap, provenance = synthesize_multikueue_worker_snapshots(bundle)
    fleet_rows, fleet_subtitle = report_effective_uninterrupted_saturation(
        fleet_snap,
        bundle.start_epoch,
        bundle.end_epoch,
    )
    per_worker: dict[str, dict[str, Any]] = {}
    for w_name in sorted(worker_snaps.keys()):
        w_rows, w_sub = report_effective_uninterrupted_saturation(
            worker_snaps[w_name],
            bundle.start_epoch,
            bundle.end_epoch,
        )
        per_worker[w_name] = {
            "rows": w_rows,
            "subtitle": w_sub,
            "provenance": provenance.get(w_name, {}),
        }
    return {
        "fleetRows": fleet_rows,
        "fleetSubtitle": fleet_subtitle,
        "perWorker": per_worker,
        "provenance": provenance,
    }


def aggregate_manager_quota_and_evictions(
    bundle: MultiKueueMetricsBundle,
) -> tuple[list[list[str]], list[list[str]], list[list[str]]]:
    """Compute management cluster quota utilization and eviction/reclaim/preemption summaries."""
    if bundle.manager is None:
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
            "collectionWarnings": [
                f"Prometheus data for '{payload.name}' ({payload.namespace}) is missing or partial: "
                f"{payload.prometheus_error}"
                for payload in [bundle.manager, *(w for _name, w in sorted(bundle.workers.items()))]
                if payload is not None and payload.prometheus_error
            ],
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

    print("")
    print("=== 1. MultiKueue Dispatch & Per-Worker Load Balance ===")
    print(
        f"    Admissions per worker: min={dispatch_summary['minWorkerAdmitted']}, "
        f"avg={format_num(dispatch_summary['avgWorkerAdmitted'])}, "
        f"max={dispatch_summary['maxWorkerAdmitted']}"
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

    print("")
    print("=== 3. Aggregated Wait & Execution Latency Across Workers & Manager ===")
    reset_warnings = latencies.get("resetWarnings") or []
    if reset_warnings:
        preview = ", ".join(reset_warnings[:3])
        more = ", ..." if len(reset_warnings) > 3 else ""
        print(
            f"    WARNING: Counter reset detected between baseline and end snapshots for "
            f"{len(reset_warnings)} priority series ({preview}{more}); "
            "pre-restart observations after start_epoch are omitted (2-snapshot instant query)."
        )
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

    print("")
    print("=== 5. Fleet & Per-Worker Effective Uninterrupted Physical Saturation ===")
    if sat["fleetSubtitle"]:
        print(sat["fleetSubtitle"])
    print("")
    if sat["fleetRows"]:
        print("  -- 5a. Worker Fleet Total Saturation --")
        print_table(
            [
                "RESOURCE",
                "CLUSTER CAP",
                "EFFECTIVE SAT",
                "COMPLETED ONLY",
                "ACTIVE AT END",
                "FULL-DUR SAT",
                "EFFECTIVE / EVAL CAP",
            ],
            sat["fleetRows"],
        )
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
            print_table(
                [
                    "RESOURCE",
                    "CLUSTER CAP",
                    "EFFECTIVE SAT",
                    "COMPLETED ONLY",
                    "ACTIVE AT END",
                    "FULL-DUR SAT",
                    "EFFECTIVE / EVAL CAP",
                ],
                w_sat["rows"],
            )
    print("================================================================================")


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
    if worker_cluster_names and len(worker_cluster_names) != n:
        raise ValueError(
            f"--worker-cluster-names count ({len(worker_cluster_names)}) must match "
            f"--worker-namespaces count ({n})."
        )
    if worker_prometheus_urls and len(worker_prometheus_urls) != n:
        raise ValueError(
            f"--worker-prometheus-urls count ({len(worker_prometheus_urls)}) must match "
            f"--worker-namespaces count ({n})."
        )
    if worker_snapshot_jsons and len(worker_snapshot_jsons) != n:
        raise ValueError(
            f"--worker-snapshot-jsons count ({len(worker_snapshot_jsons)}) must match "
            f"--worker-namespaces count ({n})."
        )
    if worker_kubeconfigs and len(worker_kubeconfigs) != n:
        raise ValueError(
            f"--worker-kubeconfigs count ({len(worker_kubeconfigs)}) must match "
            f"--worker-namespaces count ({n})."
        )

    if worker_cluster_names and len(set(worker_cluster_names)) != n:
        raise ValueError(f"--worker-cluster-names must be unique, got {worker_cluster_names}.")

    pad_width = 3 if n >= 100 else 2
    targets: list[WorkerTarget] = []
    for idx, w_ns in enumerate(worker_namespaces):
        c_name = (
            worker_cluster_names[idx]
            if worker_cluster_names
            else f"worker-{idx + 1:0{pad_width}d}"
        )
        p_url = worker_prometheus_urls[idx] if worker_prometheus_urls else None
        if not p_url and base_worker_prometheus_port is not None:
            p_url = f"http://127.0.0.1:{int(base_worker_prometheus_port) + idx}"
        snap_json = worker_snapshot_jsons[idx] if worker_snapshot_jsons else ""
        kc_path = worker_kubeconfigs[idx] if worker_kubeconfigs else ""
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
