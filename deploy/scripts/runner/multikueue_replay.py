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

"""Synchronized MultiKueue replay loop, dry-run outline, metrics reporting, and the testrunner entrypoint."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
import heapq
import json
from pathlib import Path
import signal
import sys
import time
from typing import Any

from chamber.constants import (
    DEFAULT_CHAMBER_NAMESPACE,
    DEFAULT_FALLBACK_EXEC_SEC,
    DEFAULT_INFRA_PODS_NAMESPACE,
    DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX,
    validate_dns_label,
)
from chamber.lifecycle import ChamberManager
from chamber.multikueue import (
    MultiKueueFederation,
    create_multikueue_federation,
    managed_multikueue_chambers,
    query_multikueue_status,
)
from chamber.parsers import normalize_queueing_strategy, parse_duration_seconds
from chamber.yaml_utils import docs_to_pretty_yaml
from metrics.multikueue import (
    WorkerTarget,
    collect_multikueue_metrics,
    compute_multikueue_report,
    print_multikueue_report,
)
from metrics.saturation import load_or_fetch_cluster_snapshot
from runner.controller_config import (
    ChamberControllerConfig,
    has_cli_controller_override,
    resolve_chamber_controller_config,
)
from runner.loader import (
    DEFAULT_INFINITE_POD_DURATION_SEC,
    ScenarioBundle,
    ScheduledInfraEvent,
    ScheduledWorkflowDeletion,
    ScheduledWorkflowItem,
)
from runner.multikueue_bootstrap import (
    KUEUE_API,
    has_true_condition,
    release_t0_pod_completion_hold,
    restore_pod_complete_stages,
    setup_and_activate_federation,
)
from runner.multikueue_loader import (
    MANAGEMENT_CLUSTER_KEY,
    ChamberAddress,
    MultiKueueScenarioBundle,
    load_multikueue_scenario_bundle,
    plan_multikueue_chambers,
)
from runner.replay import (
    ReplayResult,
    _delete_rest_path,
    _execute_scheduled_infra_event,
    _extract_cq_flavors_and_cohort,
    _workload_name_matches_owner,
    plan_creation_batch,
    seconds_until_next_creation_second,
)
from runner.scraper_proc import (
    ClusterScraper,
    resolve_scraper_binary,
    shared_hash_salt_env,
    start_cluster_scraper,
    stop_cluster_scrapers,
    wait_for_scraper_t0_barrier,
)

CLUSTER_OUTAGE_ANNOTATION = "kueue-optimizer.gke.io/cluster-outage"
# A tracked Workload that stays absent this long is terminal (its parent was deleted). Shorter gaps occur
# when Kueue deletes and re-creates a Workload under the same name and must not end the replay early.
VANISHED_WORKLOAD_GRACE_SEC = 10.0

_OwnerKey = tuple[str, str, str]  # (namespace, kind, applied name) of a created workflow object
_WorkloadKey = tuple[str, str]  # (namespace, Workload name)
_QueueTrackers = tuple[dict[tuple[str, str], str], dict[str, str], dict[str, set[str]]]


@dataclass
class _ClusterProgress:
    """Completion bookkeeping for one chamber (management or a worker) during replay."""

    namespaces: list[str]
    finite_init: set[_WorkloadKey]  # finite t0 Workloads that must finish
    submitted: list[_OwnerKey] = field(default_factory=list)
    cancelled: set[_OwnerKey] = field(default_factory=set)
    workload_of: dict[_OwnerKey, str] = field(default_factory=dict)
    finished: set[_WorkloadKey] = field(default_factory=set)
    seen: set[_WorkloadKey] = field(default_factory=set, repr=False)
    absent_since: dict[_WorkloadKey, float] = field(default_factory=dict, repr=False)

    def observe(
        self,
        finished_now: set[_WorkloadKey],
        workload_by_owner: dict[tuple[str, str], str],
        present: set[_WorkloadKey],
        now: float,
    ) -> None:
        """Fold one Workload listing of this chamber into the bookkeeping."""
        self.finished |= finished_now
        for owner in self.submitted:
            if owner in self.workload_of:
                continue
            ns, kind, name = owner
            wl_name = workload_by_owner.get((ns, name)) or next(
                (
                    wn
                    for f_ns, wn in finished_now - self.finite_init
                    if f_ns == ns and _workload_name_matches_owner(wn, kind, name)
                ),
                None,
            )
            if wl_name:
                self.workload_of[owner] = wl_name

        tracked = self.finite_init | {(owner[0], wl_name) for owner, wl_name in self.workload_of.items()}
        for key in tracked - self.finished:
            if key in present:
                self.seen.add(key)
                self.absent_since.pop(key, None)
            elif key in self.seen and now - self.absent_since.setdefault(key, now) >= VANISHED_WORKLOAD_GRACE_SEC:
                self.finished.add(key)

    def all_done(self) -> bool:
        return self.finite_init <= self.finished and all(
            owner in self.cancelled or (owner[0], self.workload_of.get(owner, "")) in self.finished
            for owner in self.submitted
        )


def _poll_workloads(
    c_mgr: ChamberManager,
    namespaces: list[str],
) -> tuple[set[_WorkloadKey], dict[tuple[str, str], str], set[_WorkloadKey]] | None:
    """List a chamber's Workloads as `(finished, workload_by_owner, present)`; None when the list failed."""
    workloads = c_mgr.list_items(f"{KUEUE_API}/workloads")
    if workloads is None:
        return None
    ns_filter = set(namespaces)
    finished: set[_WorkloadKey] = set()
    by_owner: dict[tuple[str, str], str] = {}
    present: set[_WorkloadKey] = set()
    for wl in workloads:
        meta = wl.get("metadata") or {}
        ns = str(meta.get("namespace") or "default")
        name = str(meta.get("name") or "")
        if not name or (ns_filter and ns not in ns_filter):
            continue
        present.add((ns, name))
        for ref in meta.get("ownerReferences") or []:
            if isinstance(ref, dict) and ref.get("name"):
                by_owner[(ns, str(ref["name"]))] = name
        deactivated = (wl.get("spec") or {}).get("active") is False and not has_true_condition(wl, "Admitted")
        if deactivated or has_true_condition(wl, "Finished"):
            finished.add((ns, name))
    return finished, by_owner, present


def _build_queue_trackers(bundle: ScenarioBundle) -> _QueueTrackers:
    """Index a bundle's queues as `(lq -> cq, cq -> cohort, cq -> flavors)` for infra-event replay."""
    lq_to_cq: dict[tuple[str, str], str] = {}
    cq_to_cohort: dict[str, str] = {}
    cq_to_flavors: dict[str, set[str]] = {}
    for doc in bundle.prereq_and_queue_docs:
        meta = doc.get("metadata") or {}
        name = str(meta.get("name") or "")
        if not name:
            continue
        if doc.get("kind") == "LocalQueue":
            lq_to_cq[(str(meta.get("namespace") or "default"), name)] = str(
                (doc.get("spec") or {}).get("clusterQueue") or ""
            )
        elif doc.get("kind") == "ClusterQueue":
            cq_to_cohort[name], cq_to_flavors[name] = _extract_cq_flavors_and_cohort(doc)
    return lq_to_cq, cq_to_cohort, cq_to_flavors


def _simulate_worker_cluster_outage(
    federation: MultiKueueFederation,
    cluster_name: str,
    *,
    down: bool,
    wall_elapsed: float,
    cached_snapshots: dict[str, dict[str, Any] | None],
    offline_workers: set[str],
) -> None:
    """Scale a worker's `kwok-kube-apiserver` to 0 (total cluster outage) or back to 1 (recovery)."""
    w_mgr = federation.workers.get(cluster_name)
    if w_mgr is None:
        print(
            f"  ! [t={wall_elapsed:.2f}s wall] Ignoring cluster-outage event for unknown worker '{cluster_name}'",
            flush=True,
        )
        return
    ns = w_mgr.chamber_namespace
    if not down:
        w_mgr.host_kubectl(["-n", ns, "scale", "deployment/kwok-kube-apiserver", "--replicas=1"], timeout=30.0)
        w_mgr.host_kubectl(
            ["-n", ns, "rollout", "status", "--timeout=90s", "deployment/kwok-kube-apiserver"], timeout=95.0
        )
        w_mgr.ensure_kwok_connection()
        offline_workers.discard(cluster_name)
        print(
            f"  * [t={wall_elapsed:.2f}s wall] Recovered worker cluster '{cluster_name}' "
            f"(scaled {ns}/deployment/kwok-kube-apiserver back to 1 replica)",
            flush=True,
        )
        return

    if cluster_name not in offline_workers:
        # Keep the last reachable view of the worker for the saturation report.
        snap = load_or_fetch_cluster_snapshot("", ns, kubeconfig_path=str(w_mgr.kubeconfig_path))
        if snap is not None:
            cached_snapshots[cluster_name] = snap
    w_mgr.host_kubectl(["-n", ns, "scale", "deployment/kwok-kube-apiserver", "--replicas=0"], timeout=30.0)
    # Wait briefly for the kwok-kube-apiserver Pod to terminate so remote watches close.
    deadline = time.monotonic() + 25.0
    while time.monotonic() < deadline:
        proc = w_mgr.host_kubectl(
            ["-n", ns, "get", "pods", "-l", "app=kwok-kube-apiserver", "-o", "json"], check=False, timeout=15.0
        )
        if proc.returncode == 0 and proc.stdout and not json.loads(proc.stdout).get("items"):
            break
        time.sleep(0.3)
    offline_workers.add(cluster_name)
    print(
        f"  ! [t={wall_elapsed:.2f}s wall] Simulated TOTAL WORKER CLUSTER FAILURE on '{cluster_name}' "
        f"(scaled {ns}/deployment/kwok-kube-apiserver to 0 replicas)",
        flush=True,
    )


def run_multikueue_scenario_replay(
    federation: MultiKueueFederation,
    mk_bundle: MultiKueueScenarioBundle,
    *,
    max_run_seconds: float | None,
    status_interval_sec: float,
    wait_for_completion: bool,
    finite_initial_workload_keys: dict[str, set[_WorkloadKey]],
    cached_snapshots: dict[str, dict[str, Any] | None],
    offline_workers: set[str],
) -> ReplayResult:
    """Execute synchronized MultiKueue arrivals, failures, and completion polling across 1+N chambers.

    `offline_workers` and `cached_snapshots` are updated in place as worker outages are simulated.
    """
    bundles = dict(mk_bundle.cluster_bundles())
    chambers: dict[str, ChamberManager] = {MANAGEMENT_CLUSTER_KEY: federation.manager, **federation.workers}

    def _merged_heap(attr: str) -> list[tuple[float, str, int, Any]]:
        """Heap of `(target_wall_offset_sec, cluster_key, seq, event)` across every chamber."""
        heap = [
            (ev.target_wall_offset_sec, key, ev.seq, ev)
            for key, bundle in bundles.items()
            for ev in getattr(bundle, attr)
        ]
        heapq.heapify(heap)
        return heap

    create_heap: list[tuple[float, str, int, ScheduledWorkflowItem]] = _merged_heap("scheduled_workflows")
    infra_heap: list[tuple[float, str, int, ScheduledInfraEvent]] = _merged_heap("scheduled_infra_events")
    delete_heap: list[tuple[float, str, int, ScheduledWorkflowDeletion]] = _merged_heap("scheduled_workflow_deletions")
    queue_trackers = {key: _build_queue_trackers(bundle) for key, bundle in bundles.items()}
    progress = {
        key: _ClusterProgress(
            namespaces=list(bundle.workload_namespaces),
            finite_init=set(finite_initial_workload_keys.get(key, ())),
        )
        for key, bundle in bundles.items()
    }
    any_finite_init = any(prog.finite_init for prog in progress.values())
    unreachable_workers: set[str] = set()

    total_planned = len(create_heap)
    submitted_count = 0
    skipped_count = 0
    total_pods_submitted = 0
    fifo_gate_by_cluster: dict[str, float] = {}

    stop_requested = False
    received_signal: int | None = None
    stop_reason = "completed"

    def _handle_signal(signum: int, _frame: Any) -> None:
        nonlocal stop_requested, received_signal
        stop_requested = True
        received_signal = signum

    old_sigint = signal.signal(signal.SIGINT, _handle_signal)
    old_sigterm = signal.signal(signal.SIGTERM, _handle_signal)

    start_epoch = time.time()
    t0_mono = time.monotonic()
    poll_interval_sec = 0.5 if total_planned <= 120 else 1.5
    next_poll_mono = t0_mono
    next_status_mono = t0_mono

    def _elapsed() -> float:
        return time.monotonic() - t0_mono

    def _observe_progress() -> None:
        now = time.monotonic()
        for key, prog in progress.items():
            is_worker = key != MANAGEMENT_CLUSTER_KEY
            if key in offline_workers or (is_worker and not prog.submitted and not prog.finite_init):
                continue
            try:
                observed = _poll_workloads(chambers[key], prog.namespaces)
            except Exception as exc:
                if not is_worker:
                    raise
                # A worker can become unreachable between an outage event and this poll; keep replaying.
                if key not in unreachable_workers:
                    print(f"  ! Worker '{key}' is unreachable for progress polling: {exc}", flush=True)
                    unreachable_workers.add(key)
                continue
            unreachable_workers.discard(key)
            if observed is not None:
                prog.observe(*observed, now)

    def _all_workloads_finished() -> bool:
        return all(prog.all_done() for key, prog in progress.items() if key not in offline_workers)

    def _print_status(note: str = "") -> None:
        wall_elapsed = _elapsed()
        try:
            snap = query_multikueue_status(federation, include_kueue_workloads=True, offline_workers=offline_workers)
        except Exception:
            print(f"  [t={wall_elapsed:6.1f}s] Polling MultiKueue federation ({note or 'in progress'})...", flush=True)
            return
        w_parts = []
        for w_name in mk_bundle.worker_order:
            ws = snap.worker_statuses.get(w_name)
            detail = f"disp={snap.dispatched_by_worker.get(w_name, 0)}"
            if ws is not None:
                detail += f",adm={ws.workloads_admitted},pods={ws.pods_running}r"
            w_parts.append(f"{w_name}{'[DOWN]' if w_name in offline_workers else ''}({detail})")
        ms = snap.manager_status
        print(
            f"  [t={wall_elapsed:6.1f}s] Sub {submitted_count}/{total_planned} | "
            f"Mgr adm={ms.workloads_admitted} pend={ms.workloads_pending} fin={ms.workloads_finished} | "
            f"{' '.join(w_parts)}{f' | {note}' if note else ''}",
            flush=True,
        )

    def _execute_infra_event(key: str, ie: ScheduledInfraEvent) -> None:
        wall_elapsed = _elapsed()
        if key == MANAGEMENT_CLUSTER_KEY and ie.object_kind == "MultiKueueCluster":
            annotations = (ie.manifest.get("metadata") or {}).get("annotations") or {}
            outage = str(annotations.get(CLUSTER_OUTAGE_ANNOTATION) or "").strip().lower()
            if outage in ("true", "1", "yes", "false", "0", "no"):
                _simulate_worker_cluster_outage(
                    federation,
                    ie.name,
                    down=outage in ("true", "1", "yes"),
                    wall_elapsed=wall_elapsed,
                    cached_snapshots=cached_snapshots,
                    offline_workers=offline_workers,
                )
                return
        if key in offline_workers:
            print(
                f"  ! [t={wall_elapsed:.2f}s wall / {key}] Skipped {ie.event_type} {ie.object_kind} "
                f"'{ie.name}' (worker cluster is down)",
                flush=True,
            )
            return
        lq_to_cq, cq_to_cohort, cq_to_flavors = queue_trackers[key]
        _execute_scheduled_infra_event(
            chambers[key],
            bundles[key],
            ie,
            wall_elapsed,
            lq_to_cq=lq_to_cq,
            cq_to_cohort=cq_to_cohort,
            cq_to_flavors=cq_to_flavors,
        )

    def _execute_delete(key: str, del_ev: ScheduledWorkflowDeletion) -> None:
        if key in offline_workers:
            return
        chambers[key].api_delete(
            _delete_rest_path(del_ev.manifest_api_version, del_ev.manifest_kind, del_ev.namespace, del_ev.applied_name),
            ignore_not_found=True,
        )
        progress[key].cancelled.add(
            (del_ev.namespace, del_ev.manifest_kind or del_ev.object_kind, del_ev.applied_name)
        )
        print(
            f"  - [t={_elapsed():.2f}s wall / {key}] Deleted {del_ev.object_kind} "
            f"'{del_ev.namespace}/{del_ev.applied_name}'",
            flush=True,
        )

    def _create_batch(key: str, batch: list[ScheduledWorkflowItem]) -> None:
        nonlocal submitted_count, skipped_count, total_pods_submitted
        if key in offline_workers:
            skipped_count += len(batch)
            print(
                f"  ! [t={_elapsed():.2f}s wall / {key}] Skipped creating {len(batch)} workflow(s) "
                "(worker cluster is down)",
                flush=True,
            )
            return
        plan = plan_creation_batch(batch, max_run_seconds)
        created = plan.create_now
        chambers[key].apply_manifests_parallel([x.manifest for x in created], max_workers=plan.max_workers)
        for x in plan.deferred:
            heapq.heappush(create_heap, (x.target_wall_offset_sec, key, x.seq, x))
        if plan.wait_next_second:
            fifo_gate_by_cluster[key] = _elapsed() + seconds_until_next_creation_second()
        submitted_count += len(created)
        total_pods_submitted += sum(x.pod_count for x in created)
        progress[key].submitted.extend(
            (
                x.namespace,
                str(x.manifest.get("kind") or x.object_kind),
                str((x.manifest.get("metadata") or {}).get("name") or x.name),
            )
            for x in created
        )
        prefix = f"  + [t={_elapsed():.2f}s wall / {key}]"
        if len(created) == 1:
            first = created[0]
            print(
                f"{prefix} Created {first.object_kind} '{first.namespace}/{first.name}' "
                f"(queue={first.local_queue_name or '-'}, pods={first.pod_count}, "
                f"pod_exec={first.compressed_duration_sec:.2f}s)",
                flush=True,
            )
        else:
            print(
                f"{prefix} Created batch of {len(created)} workflow(s) "
                f"('{created[0].name}' .. '{created[-1].name}', pods={sum(x.pod_count for x in created)})",
                flush=True,
            )

    try:
        while not stop_requested:
            wall_elapsed = _elapsed()
            if max_run_seconds is not None and max_run_seconds > 0 and wall_elapsed >= max_run_seconds:
                _observe_progress()
                _print_status(note="run duration reached")
                stop_reason = "duration_reached"
                break

            if infra_heap and infra_heap[0][0] <= wall_elapsed:
                while infra_heap and infra_heap[0][0] <= _elapsed():
                    _, key, _, ie = heapq.heappop(infra_heap)
                    _execute_infra_event(key, ie)
                continue

            if delete_heap and delete_heap[0][0] <= wall_elapsed:
                _, key, _, del_ev = heapq.heappop(delete_heap)
                _execute_delete(key, del_ev)
                continue

            due_by_cluster: dict[str, list[ScheduledWorkflowItem]] = {}
            gated: list[tuple[float, str, int, ScheduledWorkflowItem]] = []
            while create_heap and create_heap[0][0] <= wall_elapsed + 1e-9:
                entry = heapq.heappop(create_heap)
                if wall_elapsed < fifo_gate_by_cluster.get(entry[1], 0.0):
                    gated.append(entry)
                else:
                    due_by_cluster.setdefault(entry[1], []).append(entry[3])
            for entry in gated:
                heapq.heappush(create_heap, entry)
            if due_by_cluster:
                for key, batch in sorted(due_by_cluster.items()):
                    _create_batch(key, batch)
                continue

            now_mono = time.monotonic()
            all_submitted = not create_heap and not delete_heap
            due_status = now_mono >= next_status_mono
            due_poll = (all_submitted or any_finite_init) and now_mono >= next_poll_mono
            if due_status or due_poll:
                _observe_progress()
                if due_status:
                    _print_status()
                    while next_status_mono <= now_mono:
                        next_status_mono += status_interval_sec
                while next_poll_mono <= now_mono:
                    next_poll_mono += poll_interval_sec

                if all_submitted and (not wait_for_completion or (not infra_heap and _all_workloads_finished())):
                    if not due_status:
                        _print_status()
                    if wait_for_completion:
                        finite_t0 = sum(len(prog.finite_init) for prog in progress.values())
                        print(
                            f"==> All MultiKueue federation workloads completed ({submitted_count} submitted, "
                            f"{finite_t0} finite t0).",
                            flush=True,
                        )
                    else:
                        print("==> All MultiKueue scenario workflows submitted (--no-wait-for-completion).", flush=True)
                    break

            now_mono = time.monotonic()
            wall_elapsed = now_mono - t0_mono
            wake_candidates = [next_status_mono - now_mono]
            if all_submitted or any_finite_init:
                wake_candidates.append(next_poll_mono - now_mono)
            if create_heap:
                wake_candidates.append(
                    max(create_heap[0][0], fifo_gate_by_cluster.get(create_heap[0][1], 0.0)) - wall_elapsed
                )
            wake_candidates.extend(heap[0][0] - wall_elapsed for heap in (infra_heap, delete_heap) if heap)
            if max_run_seconds is not None and max_run_seconds > 0:
                wake_candidates.append(max_run_seconds - wall_elapsed)
            time.sleep(min(max(0.01, min(wake_candidates)), 1.0))
    finally:
        signal.signal(signal.SIGINT, old_sigint)
        signal.signal(signal.SIGTERM, old_sigterm)

    if skipped_count:
        print(f"  ! {skipped_count} workflow(s) were not created because their worker cluster was down.", flush=True)
    return ReplayResult(
        start_epoch=start_epoch,
        end_epoch=time.time(),
        submitted_count=submitted_count,
        total_pods=total_pods_submitted,
        stop_reason="interrupted" if stop_requested else stop_reason,
        signal_num=received_signal if stop_requested else None,
    )


# --------------------------------------------------------------------------------------------------
# testrunner entrypoint
# --------------------------------------------------------------------------------------------------


@dataclass
class _RunPlan:
    """Everything resolved from CLI flags and scenario files before any chamber is touched."""

    mk_bundle: MultiKueueScenarioBundle
    max_run_seconds: float | None
    status_interval_sec: float
    controller_configs: dict[str, ChamberControllerConfig]  # keyed by cluster key


def _chamber_address_args(args: argparse.Namespace) -> dict[str, Any]:
    """Namespace prefix and base ports selecting the federation's chambers (shared by run and cleanup)."""
    prefix = args.namespace_prefix or (
        args.namespace if args.namespace != DEFAULT_CHAMBER_NAMESPACE else DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX
    )
    return {
        "namespace_prefix": validate_dns_label(prefix, "namespace prefix"),
        "base_port": int(args.base_port or args.port),
        "base_prometheus_port": args.prometheus_port,
        "base_registry_port": args.registry_port,
    }


def _plan_run(args: argparse.Namespace, parser: argparse.ArgumentParser) -> _RunPlan:
    """Parse flags, load the scenario, and resolve per-chamber controller settings (raises ValueError)."""
    max_run_seconds = parse_duration_seconds(args.duration)
    mk_bundle = load_multikueue_scenario_bundle(
        scenario_dir=args.scenario_dir,
        **_chamber_address_args(args),
        speedup=args.speedup,
        min_pod_duration_sec=parse_duration_seconds(args.min_pod_duration) or 0.1,
        infinite_pod_duration_sec=parse_duration_seconds(args.infinite_pod_duration)
        or DEFAULT_INFINITE_POD_DURATION_SEC,
        default_exec_sec=parse_duration_seconds(args.default_exec_seconds) or DEFAULT_FALLBACK_EXEC_SEC,
        initial_window_sec=parse_duration_seconds(args.initial_window) or 1.0,
        skip_initial_offset=args.skip_initial_offset,
        pause_image_override=args.pause_image,
        override_workload_namespace=args.workload_namespace.strip() if args.workload_namespace else None,
        override_queueing_strategy=normalize_queueing_strategy(args.queueing_mode) if args.queueing_mode else None,
        override_cq_fair_sharing_preemption=args.cq_fair_sharing_preemption,
        infra_pods_namespace=args.infra_pods_namespace.strip() or DEFAULT_INFRA_PODS_NAMESPACE,
        interrupted_duration_multiplier=args.interrupted_duration_multiplier,
        interrupted_duration_override=args.interrupted_duration_override,
        missing_duration_policy=args.missing_duration_policy,
    )
    if args.skip_chamber_deploy and (
        has_cli_controller_override(args, include_multikueue=True)
        or any(bundle.kueue_configuration is not None for _key, bundle in mk_bundle.cluster_bundles())
    ):
        raise ValueError(
            "Scenario Kueue Configuration statements and controller config CLI flags (--fair-sharing-strategies, "
            "--admission-fair-sharing*, --wait-for-pods-ready*, --kueue-feature-gates, --worker-lost-timeout, "
            "--multikueue-gc-interval) cannot be combined with --skip-chamber-deploy because Kueue's controller "
            "configuration is only applied when deploying a chamber."
        )
    return _RunPlan(
        mk_bundle=mk_bundle,
        max_run_seconds=max_run_seconds,
        status_interval_sec=parse_duration_seconds(args.status_interval) or 3.0,
        controller_configs={
            key: resolve_chamber_controller_config(
                args,
                bundle.kueue_configuration,
                parser=parser,
                max_run_seconds=max_run_seconds,
                multikueue_manager=key == MANAGEMENT_CLUSTER_KEY,
            )
            for key, bundle in mk_bundle.cluster_bundles()
        },
    )


def print_multikueue_dry_run(mk_bundle: MultiKueueScenarioBundle, args: argparse.Namespace, plan: _RunPlan) -> None:
    """Print the MultiKueue federation plan without touching the host cluster."""
    topo = mk_bundle.topology
    mgr_b = mk_bundle.management
    rule = "=" * 80
    print(rule)
    print("  KUEUE-OPTIMIZER MULTIKUEUE TESTRUNNER — DRY RUN")
    print(rule)
    print(f"  Scenario Directory      : {mk_bundle.scenario_dir}")
    print(f"  Manager Chamber         : {topo.manager_namespace} (port {topo.manager_apiserver_port})")
    print(f"  Worker Chambers ({topo.worker_count})   :")
    for w_spec in topo.workers:
        wb = mk_bundle.workers[w_spec.cluster_name]
        print(
            f"    - {w_spec.cluster_name} ({w_spec.chamber_namespace}, port {w_spec.apiserver_port}, "
            f"nodes={len(wb.bundle.nodes)}, local_t0={len(wb.local_initial_workloads)}, "
            f"sched={len(wb.bundle.scheduled_workflows)}, infra_events={len(wb.bundle.scheduled_infra_events)})"
        )
    print(f"  Queueing Strategy       : {topo.queueing_strategy}")
    print(f"  Speedup / Duration      : {args.speedup:g}x / {plan.max_run_seconds or 'until complete'}")
    print(
        f"  t0 MultiKueue Links     : {len(mk_bundle.initial_links)} "
        f"(worker-local t0: {mk_bundle.total_initial_worker_local_workloads})"
    )
    print(
        f"  Scheduled Workflows     : {mk_bundle.total_scheduled_workflows} "
        f"(mgr={len(mgr_b.scheduled_workflows)}, infra_events_mgr={len(mgr_b.scheduled_infra_events)})"
    )
    mk_cfg = plan.controller_configs[MANAGEMENT_CLUSTER_KEY].multi_kueue_config
    if mk_cfg is not None:
        print(f"  Manager MultiKueue Cfg  : {mk_cfg.summary_str()}")
    print(rule)
    limit = args.dry_run_limit
    sample_docs = mgr_b.prereq_and_queue_docs[:limit] if limit > 0 else mgr_b.prereq_and_queue_docs
    print(
        "# === Management prerequisite & queue objects "
        f"(showing {len(sample_docs)} of {len(mgr_b.prereq_and_queue_docs)}) ==="
    )
    print(docs_to_pretty_yaml(sample_docs), end="")


def cleanup_multikueue_chambers(args: argparse.Namespace) -> int:
    """Tear down the management chamber and every worker chamber of a MultiKueue scenario directory."""
    address_args = _chamber_address_args(args)
    addresses = plan_multikueue_chambers(args.scenario_dir, **address_args)
    namespaces = [addr.chamber_namespace for addr in addresses]
    if args.dry_run:
        print(
            f"[dry-run] Would tear down MultiKueue chambers prefixed '{address_args['namespace_prefix']}-*': "
            f"{', '.join(namespaces)}."
        )
        return 0

    def _cleanup(addr: ChamberAddress) -> str:
        """Tear down one chamber; returns an error description instead of raising so every chamber is tried."""
        try:
            ChamberManager(
                chamber_namespace=addr.chamber_namespace,
                apiserver_port=addr.apiserver_port,
                prometheus_port=addr.prometheus_port,
                registry_port=addr.registry_port,
            ).cleanup_chamber()
        except Exception as exc:
            return f"{addr.chamber_namespace}: {exc}"
        return ""

    with ThreadPoolExecutor(max_workers=len(addresses)) as pool:
        errors = [err for err in pool.map(_cleanup, addresses) if err]
    if errors:
        raise RuntimeError("Failed cleaning up MultiKueue chambers:\n  - " + "\n  - ".join(errors))
    return 0


def _start_scrapers(
    args: argparse.Namespace,
    federation: MultiKueueFederation,
    mk_bundle: MultiKueueScenarioBundle,
) -> list[ClusterScraper]:
    """Start one cluster-scraper per chamber under `--scrape-output-dir` and wait for each t0 barrier."""
    scrape_root_raw = str(args.scrape_output_dir or "").strip()
    if not scrape_root_raw:
        return []
    scrape_root = Path(scrape_root_raw).resolve()
    scraper_bin = resolve_scraper_binary(args.scraper_bin)
    # Every chamber of one run hashes names with the same salt so worker workloads link back to management.
    env = shared_hash_salt_env() if args.scrape_hash_names else None
    scrapers: list[ClusterScraper] = []
    try:
        for key, _bundle in mk_bundle.cluster_bundles():
            c_mgr = federation.manager if key == MANAGEMENT_CLUSTER_KEY else federation.workers[key]
            scrapers.append(
                start_cluster_scraper(
                    scraper_bin,
                    c_mgr.kubeconfig_path,
                    scrape_root / key,
                    interval_sec=args.scrape_interval_sec,
                    hash_names=args.scrape_hash_names,
                    cluster_name=key,
                    env=env,
                )
            )
        for scraper, (_key, bundle) in zip(scrapers, mk_bundle.cluster_bundles()):
            wait_for_scraper_t0_barrier(
                scraper.output_dir,
                scraper.proc,
                expected_nodes=len(bundle.nodes),
                expected_cqs=len(bundle.cluster_queue_names),
                expected_multikueue_clusters=len(bundle.multikueue_clusters),
            )
    except BaseException:
        stop_cluster_scrapers(scrapers)
        raise
    print(f"==> Started {len(scrapers)} cluster-scraper instance(s) under {scrape_root} at t0.", flush=True)
    return scrapers


def _report_metrics(
    args: argparse.Namespace,
    federation: MultiKueueFederation,
    mk_bundle: MultiKueueScenarioBundle,
    replay_result: ReplayResult,
    cached_snapshots: dict[str, dict[str, Any] | None],
) -> None:
    """Collect, print, and optionally save the aggregated MultiKueue fleet and worker metrics report."""
    # Wait briefly for trailing Prometheus scrapes across healthy chambers before reporting.
    scrape_wait = parse_duration_seconds(args.scrape_interval) or 10.0
    time.sleep(min(max(2.0, scrape_wait * 0.35), 4.0))
    query_end_epoch = time.time()

    def _target(cluster_name: str, c_mgr: ChamberManager) -> WorkerTarget:
        try:
            c_mgr.ensure_prometheus_connection()
            prometheus_url: str | None = f"http://127.0.0.1:{c_mgr.prometheus_port}"
        except Exception as exc:
            print(
                f"WARNING: Prometheus of chamber '{c_mgr.chamber_namespace}' is unreachable: {exc}",
                file=sys.stderr,
                flush=True,
            )
            prometheus_url = None
        return WorkerTarget(
            cluster_name=cluster_name,
            chamber_namespace=c_mgr.chamber_namespace,
            prometheus_url=prometheus_url,
            kubeconfig_path=str(c_mgr.kubeconfig_path),
        )

    metrics = collect_multikueue_metrics(
        worker_targets=[_target(w_spec.cluster_name, w_mgr) for w_spec, w_mgr in federation.ordered_workers],
        manager_target=_target("manager", federation.manager),
        start_epoch=replay_result.start_epoch,
        end_epoch=replay_result.end_epoch,
        query_end_epoch=query_end_epoch,
        step=1.0,
        pre_collected_snapshots=cached_snapshots,
    )
    report = compute_multikueue_report(
        metrics,
        manager_namespace=federation.topology.manager_namespace,
        workload_namespace=mk_bundle.management.primary_workload_namespace,
        queueing_strategy=mk_bundle.topology.queueing_strategy,
        jobset_count=replay_result.submitted_count,
        total_pods=replay_result.total_pods,
    )
    print_multikueue_report(report)
    json_out = str(args.metrics_json_out or "").strip()
    if json_out:
        out_path = Path(json_out).resolve()
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(f"Wrote MultiKueue metrics JSON to {out_path}", flush=True)


def _execute_run(args: argparse.Namespace, plan: _RunPlan) -> int:
    """Deploy the federation, replay the scenario, report metrics, and tear the chambers down."""
    mk_bundle = plan.mk_bundle
    configs = plan.controller_configs
    federation = create_multikueue_federation(
        mk_bundle.topology,
        scrape_interval=args.scrape_interval,
        registry_memory_limit=args.registry_memory_limit,
        kueue_image=args.kueue_image,
        kueue_build_dir=args.kueue_build_dir,
        manager_chamber_kwargs=configs[MANAGEMENT_CLUSTER_KEY].chamber_kwargs(),
        worker_chamber_kwargs={w: configs[w].chamber_kwargs() for w in mk_bundle.worker_order},
    )
    cached_snapshots: dict[str, dict[str, Any] | None] = {}
    offline_workers: set[str] = set()

    with managed_multikueue_chambers(
        federation,
        skip_deploy=args.skip_chamber_deploy,
        should_cleanup=not args.no_cleanup,
        worker_initial_nodes={w: mk_bundle.workers[w].bundle.nodes for w in mk_bundle.worker_order},
    ):
        t0_state = setup_and_activate_federation(federation, mk_bundle)
        for w_name in mk_bundle.worker_order:
            w_mgr = federation.workers[w_name]
            cached_snapshots[w_name] = load_or_fetch_cluster_snapshot(
                "", w_mgr.chamber_namespace, kubeconfig_path=str(w_mgr.kubeconfig_path)
            )

        scrapers: list[ClusterScraper] = []
        replay_started = False
        try:
            scrapers = _start_scrapers(args, federation, mk_bundle)
            release_t0_pod_completion_hold(federation, t0_state)
            replay_started = True
            replay_result = run_multikueue_scenario_replay(
                federation,
                mk_bundle,
                max_run_seconds=plan.max_run_seconds,
                status_interval_sec=plan.status_interval_sec,
                wait_for_completion=args.wait_for_completion,
                finite_initial_workload_keys=t0_state.finite_workload_keys,
                cached_snapshots=cached_snapshots,
                offline_workers=offline_workers,
            )
        finally:
            try:
                restore_pod_complete_stages(federation, t0_state)  # No-op unless startup failed before t0.
            except Exception as exc:
                print(f"WARNING: could not restore Stage/pod-complete: {exc}", file=sys.stderr, flush=True)
            if scrapers:
                stop_cluster_scrapers(scrapers, settle_sec=1.5 if replay_started else 0.0)
                print(f"==> Stopped and flushed {len(scrapers)} cluster-scraper instance(s).", flush=True)

        if args.metrics_report and not replay_result.interrupted:
            _report_metrics(args, federation, mk_bundle, replay_result, cached_snapshots)

    if args.no_cleanup:
        address_args = _chamber_address_args(args)
        topo = federation.topology
        namespaces = [topo.manager_namespace, *(w.chamber_namespace for w in topo.workers)]
        print(f"\nMultiKueue chambers left running (--no-cleanup): {', '.join(namespaces)}")
        print(f"  export KUBECONFIG={federation.manager.kubeconfig_path}  # management cluster")
        print(
            "To tear down every chamber    : python3 deploy/scripts/testrunner.py --cleanup "
            f"{args.scenario_dir} --namespace-prefix {address_args['namespace_prefix']} "
            f"--base-port {address_args['base_port']}"
        )
    return replay_result.exit_code


def run_multikueue_testrunner(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    """Entrypoint for a MultiKueue scenario directory: replay it, print a `--dry-run` plan, or `--cleanup`.

    Invalid flags and scenario files are reported as usage errors; failures while chambers are running
    propagate as exceptions so they are never mistaken for a bad command line.
    """
    if args.cleanup_workloads:
        parser.error(
            "--cleanup-workloads is not supported for MultiKueue scenario directories; "
            "use --cleanup to tear down the management and worker chambers."
        )
    try:
        if args.cleanup:
            return cleanup_multikueue_chambers(args)
        plan = _plan_run(args, parser)
    except ValueError as exc:
        parser.error(str(exc))

    skipped_updates = plan.mk_bundle.total_scheduled_workflow_updates
    if skipped_updates:
        print(
            f"WARNING: {skipped_updates} scheduled workflow Update event(s) (Deployment scale, upgrade, pause) "
            "are not replayed in MultiKueue mode.",
            file=sys.stderr,
            flush=True,
        )
    if args.dry_run:
        print_multikueue_dry_run(plan.mk_bundle, args, plan)
        return 0
    return _execute_run(args, plan)
