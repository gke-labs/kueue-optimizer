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
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace as dc_replace
import heapq
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
from typing import Any

from chamber.constants import (
    DEFAULT_CHAMBER_NAMESPACE,
    DEFAULT_FALLBACK_EXEC_SEC,
    DEFAULT_INFRA_PODS_NAMESPACE,
    DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX,
    validate_dns_label,
)
from chamber.lifecycle import ChamberManager, termination_signal_handlers
from chamber.multikueue import (
    MultiKueueFederation,
    build_shared_kueue_local_image,
    capture_federation_end_snapshots,
    cleanup_chamber_targets,
    collect_and_report_multikueue_metrics,
    create_multikueue_federation,
    managed_multikueue_chambers,
    query_multikueue_status,
    remove_local_docker_tags,
    validate_tcp_port,
)
from chamber.parsers import normalize_queueing_strategy, parse_duration_seconds
from chamber.yaml_utils import docs_to_pretty_yaml
from metrics.multikueue import (
    WorkerTarget,
    collect_multikueue_metrics,
    compute_multikueue_report,
    print_multikueue_report,
)
from runner.controller_config import (
    ChamberControllerConfig,
    has_cli_controller_override,
    resolve_chamber_controller_config,
)
from runner.loader import (
    DEFAULT_INFINITE_POD_DURATION_SEC,
    InitialWorkloadPodGroup,
    ScenarioBundle,
    ScheduledInfraEvent,
    ScheduledWorkflowDeletion,
    ScheduledWorkflowItem,
)
from runner.multikueue_bootstrap import (
    KUEUE_API,
    FederationT0State,
    ensure_worker_apiserver_running_if_scaled_down,
    has_true_condition,
    release_t0_pod_completion_hold,
    restore_pod_complete_stages,
    setup_and_activate_federation,
)
from runner.multikueue_loader import (
    MANAGEMENT_CLUSTER_KEY,
    MultiKueueScenarioBundle,
    ensure_multikueue_cluster_kubeconfig,
    load_multikueue_scenario_bundle,
    plan_multikueue_chambers,
)
from runner.replay import (
    T0_COMPLETION_HOLD_ANNOTATION,
    ReplayResult,
    checked_api_request,
    delete_rest_path,
    delete_workflow_and_children,
    execute_scheduled_infra_event,
    extract_cq_flavors_and_cohort,
    extract_node_alloc,
    plan_creation_batch,
    seconds_until_next_creation_second,
    workload_name_matches_owner,
)
from runner.scrape_interval import (
    SHORT_RUN_MAX_PLANNED_SEC,
    default_scrape_interval,
    normalize_scrape_interval,
    planned_multikueue_replay_seconds,
    scrape_interval_explicitly_set,
)
from runner.scraper_proc import (
    ClusterScraper,
    check_scraper_exit_codes,
    multikueue_cluster_dictionary_path,
    resolve_and_validate_dictionary_path,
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
_MAX_APPLY_BATCH_CHUNK = 200
# Worst-case recovery transition: scale (30s) + rollout status (95s) + ensure_kwok_connection (60s) + margin.
_OUTAGE_EXIT_JOIN_TIMEOUT_SEC = 190.0

# (namespace, kind, applied name, incarnation_index); legacy 3-tuples without incarnation are also accepted.
_OwnerKey = tuple[str, str, str, int] | tuple[str, str, str]
_WorkloadKey = tuple[str, str]  # (namespace, Workload name)
_ByOwnerKey = tuple[str, str, str] | tuple[str, str]
_QueueTrackers = tuple[dict[tuple[str, str], str], dict[str, str], dict[str, set[str]]]


@dataclass
class _ClusterProgress:
    """Completion bookkeeping for one chamber (management or a worker) during replay."""

    namespaces: list[str]
    finite_init: set[_WorkloadKey]  # finite t0 Workloads that must finish
    cancelled_init: set[_WorkloadKey] = field(default_factory=set)
    resubmitted_init: set[_WorkloadKey] = field(default_factory=set)
    submitted: list[_OwnerKey] = field(default_factory=list)
    submitted_deployments: list[_OwnerKey] = field(default_factory=list)
    cancelled: set[_OwnerKey] = field(default_factory=set)
    workload_of: dict[_OwnerKey, str] = field(default_factory=dict)
    finished: set[_WorkloadKey] = field(default_factory=set)
    seen: set[_WorkloadKey] = field(default_factory=set, repr=False)
    absent_since: dict[_WorkloadKey, float] = field(default_factory=dict, repr=False)
    vanished_assumed_finished: set[_WorkloadKey] = field(default_factory=set, repr=False)
    submitted_mono: dict[_OwnerKey, float] = field(default_factory=dict, repr=False)
    last_probe_mono: dict[_OwnerKey, float] = field(default_factory=dict, repr=False)
    owner_api_version: dict[_OwnerKey, str] = field(default_factory=dict, repr=False)

    def __post_init__(self) -> None:
        # Finite t0 Workloads already existed before replay started, so if one finishes/GCs or is
        # deleted before the first progress poll, VANISHED_WORKLOAD_GRACE_SEC must still apply.
        self.seen |= set(self.finite_init)

    def observe(
        self,
        finished_now: set[_WorkloadKey],
        workload_by_owner: dict[_ByOwnerKey, str],
        present: set[_WorkloadKey],
        now: float,
    ) -> None:
        """Fold one Workload listing of this chamber into the bookkeeping."""
        # A Workload assumed finished only because it vanished, but now present and unfinished again
        # (for example recreated under the same name), is active again.
        reappeared = (self.vanished_assumed_finished & present) - finished_now
        if reappeared:
            self.finished.difference_update(reappeared)
            self.vanished_assumed_finished.difference_update(reappeared)

        self.finished |= finished_now
        self.vanished_assumed_finished.difference_update(finished_now)

        active_init = self.finite_init - self.cancelled_init - self.resubmitted_init
        used_wl_keys: set[_WorkloadKey] = {
            (o[0], wn) for o, wn in self.workload_of.items() if wn
        } | active_init

        for owner in self.submitted:
            if owner in self.workload_of or owner in self.cancelled:
                continue
            ns, kind, name = owner[0], owner[1], owner[2]
            wl_name = workload_by_owner.get((ns, kind, name)) or workload_by_owner.get((ns, name))
            if wl_name and (ns, wl_name) in used_wl_keys:
                wl_name = None
            if not wl_name:
                wl_name = next(
                    (
                        wn
                        for f_ns, wn in finished_now - used_wl_keys
                        if f_ns == ns and workload_name_matches_owner(wn, kind, name)
                    ),
                    None,
                )
            if wl_name:
                self.workload_of[owner] = wl_name
                bound_key = (ns, wl_name)
                used_wl_keys.add(bound_key)
                if bound_key in present and bound_key not in finished_now:
                    self.finished.discard(bound_key)
                    self.vanished_assumed_finished.discard(bound_key)

        tracked = active_init | {
            (owner[0], wl_name)
            for owner, wl_name in self.workload_of.items()
            if owner not in self.cancelled
        }
        for key in tracked - self.finished:
            if key in present:
                self.seen.add(key)
                self.absent_since.pop(key, None)
            elif key in self.seen and now - self.absent_since.setdefault(key, now) >= VANISHED_WORKLOAD_GRACE_SEC:
                self.finished.add(key)
                self.vanished_assumed_finished.add(key)
                self.absent_since.pop(key, None)

    def all_done(self) -> bool:
        remaining_init = self.finite_init - self.cancelled_init - self.resubmitted_init
        return remaining_init <= self.finished and all(
            owner in self.cancelled or (owner[0], self.workload_of.get(owner, "")) in self.finished
            for owner in self.submitted
        )


def _poll_workloads_detailed(
    c_mgr: ChamberManager,
    namespaces: list[str],
    *,
    fast_fail: bool = False,
    timeout: float = 5.0,
    raw_workloads_out: list[list[dict[str, Any]]] | None = None,
) -> tuple[set[_WorkloadKey], dict[tuple[str, str, str], str], set[_WorkloadKey], set[_WorkloadKey]] | None:
    """List a chamber's Workloads as `(finished, workload_by_owner, present, evicted)`; None on failure."""
    wl_list_path = (
        f"{KUEUE_API}/namespaces/{namespaces[0]}/workloads"
        if len(namespaces) == 1
        else f"{KUEUE_API}/workloads"
    )
    if fast_fail:
        workloads = c_mgr.list_items(
            wl_list_path,
            max_attempts=1,
            timeout=timeout,
            allow_reconnect=False,
        )
    else:
        workloads = c_mgr.list_items(wl_list_path)
    if workloads is None:
        return None
    if raw_workloads_out is not None:
        raw_workloads_out.append(workloads)
    ns_filter = set(namespaces)
    finished: set[_WorkloadKey] = set()
    evicted: set[_WorkloadKey] = set()
    # Map (ns, owner_kind, owner_name) -> (is_active_non_deleting, creation_ts, wl_name) so a newer
    # incarnation's Workload takes precedence over an older terminating/finished Workload.
    by_owner_ranked: dict[tuple[str, str, str], tuple[int, str, str]] = {}
    present: set[_WorkloadKey] = set()
    for wl in workloads:
        meta = wl.get("metadata") or {}
        ns = str(meta.get("namespace") or "default")
        name = str(meta.get("name") or "")
        if not name or (ns_filter and ns not in ns_filter):
            continue
        present.add((ns, name))
        raw_conds = (wl.get("status") or {}).get("conditions") or []
        fin_cond = next(
            (c for c in raw_conds if isinstance(c, dict) and c.get("type") == "Finished"),
            None,
        )
        fin_true = bool(fin_cond and fin_cond.get("status") == "True")
        fin_succeeded = bool(fin_true and str(fin_cond.get("reason") or "") == "Succeeded")
        is_deactivated = (wl.get("spec") or {}).get("active") is False and not has_true_condition(wl, "Admitted")
        is_group_wl = str((meta.get("annotations") or {}).get("kueue.x-k8s.io/is-group-workload") or "") == "true"
        is_evicted_or_preempted = has_true_condition(wl, "Evicted") or has_true_condition(wl, "Preempted")

        if is_evicted_or_preempted and not fin_succeeded:
            evicted.add((ns, name))
        is_terminal = is_deactivated or (fin_true and (fin_succeeded or not (is_group_wl and is_evicted_or_preempted)))
        if is_terminal:
            finished.add((ns, name))

        not_deleting = 0 if meta.get("deletionTimestamp") else 1
        cts = str(meta.get("creationTimestamp") or "")
        rank = (not_deleting, cts, name)
        for ref in meta.get("ownerReferences") or []:
            if isinstance(ref, dict) and ref.get("name"):
                okey = (ns, str(ref.get("kind") or ""), str(ref["name"]))
                prev = by_owner_ranked.get(okey)
                if prev is None or rank > prev:
                    by_owner_ranked[okey] = rank
    by_owner = {okey: tup[2] for okey, tup in by_owner_ranked.items()}
    return finished, by_owner, present, evicted


def _poll_workloads(
    c_mgr: ChamberManager,
    namespaces: list[str],
    *,
    fast_fail: bool = False,
    timeout: float = 5.0,
) -> tuple[set[_WorkloadKey], dict[tuple[str, str, str], str], set[_WorkloadKey]] | None:
    """List a chamber's Workloads as `(finished, workload_by_owner, present)`; None when the list failed."""
    res = _poll_workloads_detailed(c_mgr, namespaces, fast_fail=fast_fail, timeout=timeout)
    if res is None:
        return None
    finished, by_owner, present, _evicted = res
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
            cq_to_cohort[name], cq_to_flavors[name] = extract_cq_flavors_and_cohort(doc)
    return lq_to_cq, cq_to_cohort, cq_to_flavors


def _close_apiserver_pf(w_mgr: ChamberManager) -> None:
    """Close any open localhost port-forward and tracked keep-alive sockets on `w_mgr`."""
    lock = getattr(w_mgr, "_pf_lock", None)
    if lock is not None:
        lock.acquire()
    try:
        proc = getattr(w_mgr, "_apiserver_pf_proc", None)
        if proc is not None:
            reap_fn = getattr(w_mgr, "_terminate_and_reap_proc", None)
            if callable(reap_fn):
                reap_fn(proc)
            elif proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=2)
                except Exception:
                    try:
                        proc.kill()
                        proc.wait(timeout=2)
                    except Exception:
                        pass
            for pipe_name in ("stdout", "stderr"):
                pipe = getattr(proc, pipe_name, None)
                if pipe is not None:
                    try:
                        pipe.close()
                    except Exception:
                        pass
        if hasattr(w_mgr, "_apiserver_pf_proc"):
            w_mgr._apiserver_pf_proc = None
        close_conns = getattr(w_mgr, "_close_https_conns", None)
        if callable(close_conns):
            close_conns()
        else:
            tls_local = getattr(w_mgr, "_tls_local", None)
            if tls_local is not None:
                conn = getattr(tls_local, "conn", None)
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
                    tls_local.conn = None
    finally:
        if lock is not None:
            lock.release()


def _run_interruptible_kubectl(
    cmd: list[str],
    *,
    timeout_sec: float,
    is_stop_requested: Callable[[], bool] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run a kubectl command while remaining interruptible by replay SIGINT/SIGTERM flags."""
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    deadline = time.monotonic() + max(1.0, float(timeout_sec))
    try:
        while proc.poll() is None:
            if is_stop_requested is not None and is_stop_requested():
                proc.terminate()
                try:
                    out, err = proc.communicate(timeout=2.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    out, err = proc.communicate()
                return subprocess.CompletedProcess(cmd, proc.returncode or -1, out, err)
            if time.monotonic() >= deadline:
                proc.terminate()
                try:
                    out, err = proc.communicate(timeout=2.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    out, err = proc.communicate()
                return subprocess.CompletedProcess(cmd, proc.returncode or 124, out, err)
            time.sleep(0.15)
        out, err = proc.communicate()
        return subprocess.CompletedProcess(cmd, proc.returncode, out, err)
    except BaseException:
        if proc.poll() is None:
            try:
                proc.kill()
                proc.wait(timeout=2.0)
            except Exception:
                pass
        raise


def _simulate_worker_cluster_outage(
    federation: MultiKueueFederation,
    cluster_name: str,
    *,
    down: bool,
    wall_elapsed: float,
    cached_snapshots: dict[str, dict[str, Any] | None],
    offline_workers: set[str],
    worker_outage_epochs: dict[str, float] | None = None,
    worker_outage_intervals: dict[str, list[tuple[float, float | None]]] | None = None,
    unreachable_workers: set[str] | None = None,
    is_stop_requested: Callable[[], bool] | None = None,
    state_lock: threading.Lock | None = None,
) -> None:
    """Scale a worker's `kwok-kube-apiserver` to 0 (total cluster outage) or back to 1 (recovery)."""
    w_mgr = federation.workers.get(cluster_name)
    if w_mgr is None:
        print(
            f"  ! [t={wall_elapsed:.2f}s wall] Ignoring cluster-outage event for unknown worker '{cluster_name}'",
            flush=True,
        )
        return

    def _with_lock(fn: Callable[[], None]) -> None:
        if state_lock is not None:
            with state_lock:
                fn()
        else:
            fn()

    ns = w_mgr.chamber_namespace
    if is_stop_requested is not None and is_stop_requested():
        return
    if not down:
        w_mgr.host_kubectl(["-n", ns, "scale", "deployment/kwok-kube-apiserver", "--replicas=1"], timeout=30.0)
        if is_stop_requested is not None and is_stop_requested():
            return
        rollout_proc = _run_interruptible_kubectl(
            ["kubectl", "-n", ns, "rollout", "status", "--timeout=90s", "deployment/kwok-kube-apiserver"],
            timeout_sec=95.0,
            is_stop_requested=is_stop_requested,
        )
        if is_stop_requested is not None and is_stop_requested():
            return
        if rollout_proc.returncode != 0:
            raise RuntimeError(
                f"Failed waiting for recovery of {ns}/deployment/kwok-kube-apiserver: "
                f"{(rollout_proc.stderr or rollout_proc.stdout or '').strip()}"
            )
        w_mgr.ensure_kwok_connection()
        recovery_epoch = time.time()

        def _mark_recovered() -> None:
            offline_workers.discard(cluster_name)
            if unreachable_workers is not None:
                unreachable_workers.discard(cluster_name)
            start_ep = worker_outage_epochs.pop(cluster_name, None) if worker_outage_epochs is not None else None
            if worker_outage_intervals is not None:
                ivs = worker_outage_intervals.setdefault(cluster_name, [])
                if ivs and ivs[-1][1] is None:
                    ivs[-1] = (ivs[-1][0], recovery_epoch)
                elif start_ep is not None:
                    ivs.append((start_ep, recovery_epoch))

        _with_lock(_mark_recovered)
        print(
            f"  * [t={wall_elapsed:.2f}s wall] Recovered worker cluster '{cluster_name}' "
            f"(scaled {ns}/deployment/kwok-kube-apiserver back to 1 replica)",
            flush=True,
        )
        return

    outage_epoch = time.time()
    was_offline = False
    had_prev_snapshot = False
    prev_snapshot: dict[str, Any] | None = None
    wrote_snapshot = False

    def _begin_outage() -> None:
        nonlocal was_offline, had_prev_snapshot, prev_snapshot
        was_offline = cluster_name in offline_workers
        had_prev_snapshot = cluster_name in cached_snapshots
        prev_snapshot = cached_snapshots.get(cluster_name)
        if not was_offline:
            # Mark offline BEFORE snapshot capture so the main replay loop immediately stops issuing
            # reconnecting writes against this worker while it is draining into an outage.
            offline_workers.add(cluster_name)
            if worker_outage_epochs is not None:
                worker_outage_epochs[cluster_name] = outage_epoch
            if worker_outage_intervals is not None:
                ivs = worker_outage_intervals.setdefault(cluster_name, [])
                if not ivs or ivs[-1][1] is not None:
                    ivs.append((outage_epoch, None))

    def _abort_outage() -> None:
        if was_offline:
            return
        offline_workers.discard(cluster_name)
        if worker_outage_epochs is not None and worker_outage_epochs.get(cluster_name) == outage_epoch:
            worker_outage_epochs.pop(cluster_name, None)
        if worker_outage_intervals is not None:
            ivs = worker_outage_intervals.get(cluster_name) or []
            if ivs and ivs[-1] == (outage_epoch, None):
                ivs.pop()
            if not ivs:
                worker_outage_intervals.pop(cluster_name, None)
        if wrote_snapshot:
            if had_prev_snapshot:
                cached_snapshots[cluster_name] = prev_snapshot
            else:
                cached_snapshots.pop(cluster_name, None)

    _with_lock(_begin_outage)

    try:
        if not was_offline:
            # Capture the last reachable in-process view of the worker (including capturedAtEpoch and
            # nodeCapacityTimeline) before terminating its API server.
            snap = w_mgr.capture_cluster_saturation_snapshot(eval_epoch=outage_epoch, fast_fail=True, timeout=10.0)
            if snap is not None:
                snap.setdefault("capturedAtEpoch", outage_epoch)

                def _store_snapshot() -> None:
                    nonlocal wrote_snapshot
                    cached_snapshots[cluster_name] = snap
                    wrote_snapshot = True

                _with_lock(_store_snapshot)
        if is_stop_requested is not None and is_stop_requested():
            _with_lock(_abort_outage)
            return
        w_mgr.host_kubectl(["-n", ns, "scale", "deployment/kwok-kube-apiserver", "--replicas=0"], timeout=30.0)
    except BaseException:
        _with_lock(_abort_outage)
        raise
    _close_apiserver_pf(w_mgr)
    # Wait for the kwok-kube-apiserver Pod to terminate so remote watches close cleanly.
    wait_proc = _run_interruptible_kubectl(
        ["kubectl", "-n", ns, "wait", "--for=delete", "pod", "-l", "app=kwok-kube-apiserver", "--timeout=25s"],
        timeout_sec=28.0,
        is_stop_requested=is_stop_requested,
    )
    if (
        wait_proc.returncode != 0
        and not (is_stop_requested is not None and is_stop_requested())
        and "no matching resources found" not in (wait_proc.stderr or "").lower()
    ):
        print(
            f"  ! [t={wall_elapsed:.2f}s wall] WARNING: waiting for {ns}/kwok-kube-apiserver pod termination "
            f"exited with rc={wait_proc.returncode}: {(wait_proc.stderr or wait_proc.stdout or '').strip()}",
            file=sys.stderr,
            flush=True,
        )
    print(
        f"  ! [t={wall_elapsed:.2f}s wall] Simulated TOTAL WORKER CLUSTER FAILURE on '{cluster_name}' "
        f"(scaled {ns}/deployment/kwok-kube-apiserver to 0 replicas)",
        flush=True,
    )


def _strip_post_t0_template_holds_on_worker(
    w_mgr: ChamberManager,
    namespaces: list[str],
    *,
    timeout: float = 5.0,
) -> int:
    """Clear `t0-completion-hold` from replacement/next-wave Pods spawned by finite t0 templates."""
    ns_filter = set(namespaces)
    path = f"/api/v1/namespaces/{namespaces[0]}/pods" if len(namespaces) == 1 else "/api/v1/pods"
    try:
        pods = w_mgr.list_items(path, max_attempts=1, timeout=timeout, allow_reconnect=False)
    except Exception:
        # An unreachable worker is skipped this round, matching the PATCH loop below.
        return 0
    if not pods:
        return 0
    to_release: list[tuple[str, str]] = []
    for pod in pods:
        if not isinstance(pod, dict):
            continue
        meta = pod.get("metadata") or {}
        ns = str(meta.get("namespace") or "default")
        name = str(meta.get("name") or "")
        if not name or (ns_filter and ns not in ns_filter) or meta.get("deletionTimestamp"):
            continue
        phase = str((pod.get("status") or {}).get("phase") or "")
        if phase in ("Succeeded", "Failed"):
            continue
        anns = meta.get("annotations") or {}
        if str(anns.get(T0_COMPLETION_HOLD_ANNOTATION) or "").lower() == "true":
            to_release.append((ns, name))
    if not to_release:
        return 0
    patch_bytes = json.dumps({"metadata": {"annotations": {T0_COMPLETION_HOLD_ANNOTATION: None}}}).encode("utf-8")
    released = 0
    for ns, name in to_release:
        try:
            st, _ = w_mgr.api_request(
                "PATCH",
                f"/api/v1/namespaces/{ns}/pods/{name}",
                body=patch_bytes,
                content_type="application/merge-patch+json",
                max_attempts=1,
                timeout=timeout,
                allow_reconnect=False,
            )
            if 200 <= st < 300:
                released += 1
        except Exception:
            continue
    return released


def _replayed_initial_deployments(key: str, bundle: ScenarioBundle) -> list[Any]:
    """Initial Deployments that are actually bootstrapped for a chamber (none on a 0-node management cluster)."""
    if key == MANAGEMENT_CLUSTER_KEY and not bundle.nodes:
        return []
    return list(bundle.initial_deployments)


def _count_t0_workloads_and_pods(
    mk_bundle: MultiKueueScenarioBundle,
    t0_state: FederationT0State | None,
) -> tuple[int, int]:
    """Compute `(t0_workload_count, t0_pod_count)` across management and all workers."""
    if t0_state is not None and (t0_state.t0_workload_count > 0 or t0_state.t0_pod_count > 0):
        return t0_state.t0_workload_count, t0_state.t0_pod_count
    has_mgr_nodes = bool(mk_bundle.management.nodes)
    mgr_local_iwls = mk_bundle.management_local_initial_workloads if has_mgr_nodes else []
    wl_count = (
        len(mk_bundle.initial_links)
        + len(mgr_local_iwls)
        + (len(mk_bundle.management.initial_deployments) if has_mgr_nodes else 0)
    )
    pod_count = (
        sum(len(lk.source_iwl.pods) for lk in mk_bundle.initial_links)
        + sum(len(w.pods) for w in mgr_local_iwls)
        + (sum(d.admitted_replicas for d in mk_bundle.management.initial_deployments) if has_mgr_nodes else 0)
        + (len(mk_bundle.management.initial_pods) if has_mgr_nodes else 0)
    )
    for wb in mk_bundle.workers.values():
        wl_count += len(wb.local_initial_workloads) + len(wb.bundle.initial_deployments)
        pod_count += (
            sum(len(w.pods) for w in wb.local_initial_workloads)
            + sum(d.admitted_replicas for d in wb.bundle.initial_deployments)
            + len(wb.bundle.initial_pods)
        )
    return wl_count, pod_count


class _MultiKueueReplaySession:
    """Stateful synchronized replay across 1 management + N worker kueue-optimizer chambers."""

    def __init__(
        self,
        federation: MultiKueueFederation,
        mk_bundle: MultiKueueScenarioBundle,
        *,
        max_run_seconds: float | None,
        status_interval_sec: float,
        wait_for_completion: bool,
        finite_initial_workload_keys: dict[str, set[_WorkloadKey]],
        cached_snapshots: dict[str, dict[str, Any] | None],
        offline_workers: set[str],
        t0_state: FederationT0State | None = None,
        worker_outage_epochs: dict[str, float] | None = None,
        worker_outage_intervals: dict[str, list[tuple[float, float | None]]] | None = None,
        unreachable_workers: set[str] | None = None,
        speedup: float = 1.0,
    ) -> None:
        self.federation = federation
        self.mk_bundle = mk_bundle
        self.max_run_seconds = max_run_seconds
        if not math.isfinite(float(status_interval_sec)) or float(status_interval_sec) <= 0.0:
            raise ValueError(f"status_interval_sec must be finite and > 0 (got {status_interval_sec!r})")
        self.status_interval_sec = float(status_interval_sec)
        self.wait_for_completion = wait_for_completion
        self.cached_snapshots = cached_snapshots
        self.offline_workers = offline_workers
        self.worker_outage_epochs = worker_outage_epochs if worker_outage_epochs is not None else {}
        self.worker_outage_intervals = worker_outage_intervals if worker_outage_intervals is not None else {}
        self.unreachable_workers = unreachable_workers if unreachable_workers is not None else set()
        self.t0_held_template_workers: set[str] = (
            set(t0_state.t0_held_template_workers) if t0_state is not None else set()
        )
        self.t0_held_template_workloads_by_worker: dict[str, set[_WorkloadKey]] = (
            {w: set(keys) for w, keys in t0_state.t0_held_template_workloads_by_worker.items() if keys}
            if t0_state is not None
            else {}
        )
        self.t0_held_template_workers |= set(self.t0_held_template_workloads_by_worker)
        self.mgr_t0_live_workload_by_synthetic: dict[_WorkloadKey, _WorkloadKey] = (
            dict(t0_state.mgr_t0_live_workload_by_synthetic) if t0_state is not None else {}
        )
        self.mgr_t0_parent_by_synthetic: dict[_WorkloadKey, tuple[str, str]] = (
            dict(t0_state.mgr_t0_parent_by_synthetic) if t0_state is not None else {}
        )

        self.bundles: dict[str, ScenarioBundle] = dict(mk_bundle.cluster_bundles())
        self.chambers: dict[str, ChamberManager] = {MANAGEMENT_CLUSTER_KEY: federation.manager, **federation.workers}
        self.all_workload_namespaces: list[str] = sorted(
            {ns for b in self.bundles.values() for ns in b.workload_namespaces}
        )

        # Per-cluster creation heaps eliminate cross-cluster FIFO head-of-line blocking and repush churn.
        self.create_heaps: dict[str, list[tuple[float, int, ScheduledWorkflowItem]]] = {}
        for key, bundle in self.bundles.items():
            h = [(ev.target_wall_offset_sec, ev.seq, ev) for ev in bundle.scheduled_workflows]
            heapq.heapify(h)
            self.create_heaps[key] = h

        self.infra_heap: list[tuple[float, str, int, ScheduledInfraEvent]] = self._merged_heap(
            "scheduled_infra_events"
        )
        self.delete_heap: list[tuple[float, str, int, ScheduledWorkflowDeletion]] = self._merged_heap(
            "scheduled_workflow_deletions"
        )

        self.queue_trackers = {key: _build_queue_trackers(bundle) for key, bundle in self.bundles.items()}
        self.progress = {
            key: _ClusterProgress(
                namespaces=list(bundle.workload_namespaces),
                finite_init=set(finite_initial_workload_keys.get(key, ())),
            )
            for key, bundle in self.bundles.items()
        }
        self.any_finite_init = any(prog.finite_init for prog in self.progress.values())

        # Index initial workloads (plus multi-chunk sibling groups) for explicit t0 deletion and eviction resubmission.
        self.initial_wl_by_key: dict[str, dict[_WorkloadKey, InitialWorkloadPodGroup]] = {}
        self.initial_wl_siblings_by_key: dict[str, dict[_WorkloadKey, list[_WorkloadKey]]] = {}
        self.local_resubmit_wl_by_key: dict[str, dict[_WorkloadKey, InitialWorkloadPodGroup]] = {}
        self.active_initial_wls: dict[str, list[InitialWorkloadPodGroup]] = {}
        for key, bundle in self.bundles.items():
            self.initial_wl_by_key[key] = {(w.namespace, w.workload_name): w for w in bundle.initial_workloads}
            chunk_groups: dict[tuple[str, str, str, str], list[InitialWorkloadPodGroup]] = {}
            for w in bundle.initial_workloads:
                if w.chunk_count > 1:
                    g_key = (w.namespace, w.owner_kind, w.owner_name, w.scraped_workload_name)
                    chunk_groups.setdefault(g_key, []).append(w)
            siblings_map: dict[_WorkloadKey, list[_WorkloadKey]] = {}
            for group in chunk_groups.values():
                ordered = sorted(group, key=lambda c: c.chunk_index)
                sib_keys = [(c.namespace, c.workload_name) for c in ordered]
                for sk in sib_keys:
                    siblings_map[sk] = sib_keys
            self.initial_wl_siblings_by_key[key] = siblings_map

            if key == MANAGEMENT_CLUSTER_KEY:
                dropped_mgr_local = (
                    set()
                    if bundle.nodes
                    else {(w.namespace, w.workload_name) for w in mk_bundle.management_local_initial_workloads}
                )
                self.active_initial_wls[key] = [
                    w
                    for w in bundle.initial_workloads
                    if (w.namespace, w.workload_name) not in dropped_mgr_local
                ]
                self.local_resubmit_wl_by_key[key] = {}
            else:
                self.active_initial_wls[key] = list(bundle.initial_workloads)
                wb = mk_bundle.workers[key]
                self.local_resubmit_wl_by_key[key] = {
                    (w.namespace, w.workload_name): w
                    for w in wb.local_initial_workloads
                    if w.resubmit_item is not None
                }

        self.cancelled_unsubmitted_keys: dict[str, set[tuple[str, str, str, int]]] = {
            key: set() for key in self.bundles
        }
        self.submitted_non_cancelled: dict[str, dict[tuple[str, str], tuple[str, str, str]]] = {
            key: {
                (idep.namespace, idep.applied_name): (idep.namespace, idep.local_queue_name, idep.applied_name)
                for idep in _replayed_initial_deployments(key, bundle)
                if idep.desired_replicas > 0
            }
            for key, bundle in self.bundles.items()
        }
        self.deferred_infra_logged: set[tuple[str, int]] = set()

        # Live node allocatable map per chamber for accurate Section 5.4 dynamic capacity timelines.
        self.initial_node_alloc_by_cluster: dict[str, dict[str, dict[str, float]]] = {}
        self.live_node_alloc_by_cluster: dict[str, dict[str, dict[str, float]]] = {}
        for key, bundle in self.bundles.items():
            alloc_map: dict[str, dict[str, float]] = {}
            for n_doc in bundle.nodes:
                if not isinstance(n_doc, dict):
                    continue
                n_name = str((n_doc.get("metadata") or {}).get("name") or "")
                n_alloc = extract_node_alloc(n_doc)
                if n_name and n_alloc:
                    alloc_map[n_name] = n_alloc
            self.initial_node_alloc_by_cluster[key] = dict(alloc_map)
            self.live_node_alloc_by_cluster[key] = dict(alloc_map)
            self.chambers[key]._node_capacity_timeline = []

        self.total_planned = sum(len(h) for h in self.create_heaps.values())
        self.submitted_count = 0
        self.skipped_count = 0
        _t0_wls, t0_pods = _count_t0_workloads_and_pods(mk_bundle, t0_state)
        self.total_pods_submitted = t0_pods
        self.fifo_gate_by_cluster: dict[str, float] = {}

        self.stop_requested = False
        self.received_signal: int | None = None
        self.stop_reason = "completed"
        self.start_epoch = 0.0
        self.t0_mono = 0.0
        self.poll_interval_sec = 0.5 if self.total_planned <= 120 else 1.5

        self.has_serving_deployments = any(
            bool(_replayed_initial_deployments(k, b))
            or any(
                str((w.manifest.get("kind") or w.object_kind)) == "Deployment"
                for w in b.scheduled_workflows
            )
            for k, b in self.bundles.items()
        )
        raw_span = max(0.0, float(mk_bundle.global_t_end_epoch) - float(mk_bundle.global_effective_start_epoch))
        self.default_serving_settle_wall_sec = max(5.0, raw_span / max(1e-6, float(speedup)) + 5.0)

        self._poll_pool: ThreadPoolExecutor | None = None
        self._last_polled_workloads: dict[str, list[dict[str, Any]]] = {}
        self._last_poll_mono: float = 0.0
        self._state_lock = threading.Lock()
        self._pending_down_counts: dict[str, int] = {}
        self._worker_outage_locks: dict[str, threading.Lock] = {}
        self._last_outage_thread_by_worker: dict[str, threading.Thread] = {}
        self._outage_threads: list[threading.Thread] = []
        self._outage_errors: list[BaseException] = []
        self._loop_exited = False
        self.deferred_offline_deletes: dict[str, list[ScheduledWorkflowDeletion]] = {key: [] for key in self.bundles}
        self.skipped_offline_keys: dict[str, set[tuple[str, str, str, int]]] = {key: set() for key in self.bundles}

    def _get_poll_pool(self) -> ThreadPoolExecutor:
        if self._poll_pool is None:
            self._poll_pool = ThreadPoolExecutor(max_workers=max(2, len(self.chambers)))
        return self._poll_pool

    def close(self) -> None:
        pool = self._poll_pool
        self._poll_pool = None
        if pool is not None:
            pool.shutdown(wait=True)

    def _resolve_init_wl_key(self, key: str, wl_key: _WorkloadKey) -> _WorkloadKey:
        if key == MANAGEMENT_CLUSTER_KEY:
            direct = self.mgr_t0_live_workload_by_synthetic.get(wl_key)
            if direct is not None:
                return direct
            for sib_key in self.initial_wl_siblings_by_key.get(key, {}).get(wl_key, ()):
                mapped = self.mgr_t0_live_workload_by_synthetic.get(sib_key)
                if mapped is not None:
                    return mapped
        return wl_key

    def _offline_snapshot(self) -> set[str]:
        with self._state_lock:
            return set(self.offline_workers) | {
                w for w, cnt in self._pending_down_counts.items() if cnt > 0
            }

    def _down_snapshot(self) -> set[str]:
        with self._state_lock:
            return (
                set(self.offline_workers)
                | set(self.unreachable_workers)
                | {w for w, cnt in self._pending_down_counts.items() if cnt > 0}
            )

    def _has_in_flight_outages(self) -> bool:
        self._outage_threads = [t for t in self._outage_threads if t.is_alive()]
        return bool(self._outage_threads)

    def _raise_if_outage_error(self) -> None:
        with self._state_lock:
            err = self._outage_errors.pop(0) if self._outage_errors else None
        if err is not None:
            raise err

    def _has_wall_cap(self) -> bool:
        """True when --duration sets a positive wall-clock cap (None and 0 both mean uncapped)."""
        return self.max_run_seconds is not None and self.max_run_seconds > 0

    def _has_active_serving_deployments(self) -> bool:
        if not self.has_serving_deployments:
            return False
        for key, bundle in self.bundles.items():
            prog = self.progress[key]
            if any(
                (idep.namespace, idep.applied_name) in self.submitted_non_cancelled[key]
                for idep in _replayed_initial_deployments(key, bundle)
                if idep.desired_replicas > 0
            ):
                return True
            if any(owner not in prog.cancelled for owner in prog.submitted_deployments):
                return True
        return False

    def _merged_heap(self, attr: str) -> list[tuple[float, str, int, Any]]:
        heap = [
            (ev.target_wall_offset_sec, key, ev.seq, ev)
            for key, bundle in self.bundles.items()
            for ev in getattr(bundle, attr)
        ]
        heapq.heapify(heap)
        return heap

    def _elapsed(self) -> float:
        return time.monotonic() - self.t0_mono

    def _has_pending_creates(self) -> bool:
        return any(bool(h) for h in self.create_heaps.values())

    def _record_node_capacity_snapshot(self, key: str, ep: float) -> None:
        totals: dict[str, float] = {}
        for alloc_map in self.live_node_alloc_by_cluster[key].values():
            for rk, rv in alloc_map.items():
                if rv > 0.0:
                    totals[rk] = totals.get(rk, 0.0) + rv
        self.chambers[key]._node_capacity_timeline.append({"epoch": float(ep), "capacity": totals})

    def _overdue_create_ts_by_key(
        self, wall_elapsed: float
    ) -> dict[tuple[str, str, str, str, int], float]:
        out: dict[tuple[str, str, str, str, int], float] = {}
        for key, heap in self.create_heaps.items():
            cancelled = self.cancelled_unsubmitted_keys[key]
            for off, _seq, item in heap:
                if off > wall_elapsed + 1e-9:
                    continue
                inc_k = (item.namespace, item.object_kind, item.name, item.incarnation_index)
                if inc_k in cancelled:
                    continue
                full_k = (key, *inc_k)
                prev = out.get(full_k)
                if prev is None or off < prev:
                    out[full_k] = off
        return out

    @staticmethod
    def _delete_held_behind_create(
        key: str,
        del_ev: ScheduledWorkflowDeletion,
        overdue_creates: dict[tuple[str, str, str, str, int], float],
    ) -> bool:
        if del_ev.initial_workload_name:
            return False
        full_k = (key, del_ev.namespace, del_ev.object_kind, del_ev.name, del_ev.incarnation_index)
        create_ts = overdue_creates.get(full_k)
        return create_ts is not None and create_ts < del_ev.target_wall_offset_sec - 1e-9

    def _resubmit_evicted_local_t0(
        self,
        key: str,
        present: set[_WorkloadKey],
        finished: set[_WorkloadKey],
        evicted: set[_WorkloadKey],
        wall_elapsed: float,
    ) -> None:
        resubmit_map = self.local_resubmit_wl_by_key.get(key)
        if not resubmit_map:
            return
        prog = self.progress[key]
        local_keys = set(resubmit_map.keys())
        already_done = prog.finished | prog.cancelled_init | prog.resubmitted_init
        detected = (evicted & local_keys) - already_done
        # PodGroup preemption can GC the Workload between polls before Finished=True is ever observed.
        detected |= (local_keys - present - finished - already_done)
        for wl_key in sorted(detected):
            iwl = resubmit_map[wl_key]
            it = iwl.resubmit_item
            if it is None:
                prog.resubmitted_init.add(wl_key)
                continue
            self.chambers[key].ssa_apply_doc(it.manifest)
            prog.resubmitted_init.add(wl_key)
            applied_name = str((it.manifest.get("metadata") or {}).get("name") or it.name)
            applied_kind = str(it.manifest.get("kind") or it.object_kind)
            self.submitted_non_cancelled[key][(it.namespace, applied_name)] = (
                it.namespace,
                it.local_queue_name,
                applied_name,
            )
            self.total_planned += 1
            self.submitted_count += 1
            self.total_pods_submitted += it.pod_count
            owner_key: _OwnerKey = (it.namespace, applied_kind, applied_name, it.incarnation_index)
            if applied_kind == "Deployment":
                prog.submitted_deployments.append(owner_key)
            else:
                prog.submitted.append(owner_key)
                prog.submitted_mono[owner_key] = time.monotonic()
                prog.owner_api_version[owner_key] = str(it.manifest.get("apiVersion") or "")
            print(
                f"  ~ [t={wall_elapsed:.2f}s wall / {key}] Initial worker-local t0 PodGroup "
                f"'{iwl.namespace}/{iwl.workload_name}' evicted -> dynamically re-submitted "
                f"{it.object_kind} '{it.namespace}/{it.name}' (queue={it.local_queue_name or '-'}, "
                f"pods={it.pod_count}, pod_exec={it.compressed_duration_sec:.2f}s)",
                flush=True,
            )

    def _probe_vanished_unseen_workflows(
        self,
        key: str,
        prog: _ClusterProgress,
        now: float,
        *,
        is_worker: bool,
    ) -> None:
        """Detect submitted batch workflows (e.g. ttlSecondsAfterFinished=0) whose parent & Workload vanished pre-poll."""
        grace_sec = max(2.0, self.poll_interval_sec * 2.0)
        probe_cooldown_sec = max(5.0, self.poll_interval_sec * 4.0)
        candidates: list[tuple[float, _OwnerKey]] = []
        for owner in prog.submitted:
            if owner in prog.workload_of or owner in prog.cancelled:
                continue
            sub_t = prog.submitted_mono.setdefault(owner, now)
            if (now - sub_t) < grace_sec:
                continue
            last_p = prog.last_probe_mono.get(owner, 0.0)
            if last_p > 0.0 and (now - last_p) < probe_cooldown_sec:
                continue
            candidates.append((last_p, owner))
        if not candidates:
            return
        candidates.sort(key=lambda item: item[0])
        c_mgr = self.chambers[key]
        for _last_p, owner in candidates[:16]:
            prog.last_probe_mono[owner] = now
            api_ver = prog.owner_api_version.get(owner, "")
            parent_path = delete_rest_path(api_ver, owner[1], owner[0], owner[2])
            try:
                st_parent, _ = c_mgr.api_request(
                    "GET",
                    parent_path,
                    max_attempts=1,
                    timeout=5.0,
                    allow_reconnect=not is_worker,
                )
            except Exception:
                continue
            if st_parent == 404:
                inc = owner[3] if len(owner) > 3 else 0
                vanished_wl = f"__vanished__/{owner[1]}/{owner[2]}#{inc}"
                prog.workload_of[owner] = vanished_wl
                prog.finished.add((owner[0], vanished_wl))
                name_key = (owner[0], owner[2])
                still_live = any(
                    other != owner
                    and (other[0], other[2]) == name_key
                    and other not in prog.cancelled
                    and not (other in prog.workload_of and (other[0], prog.workload_of[other]) in prog.finished)
                    for other in (*prog.submitted, *prog.submitted_deployments)
                )
                if not still_live:
                    self.submitted_non_cancelled[key].pop(name_key, None)

    def _observe_progress(self) -> None:
        now = time.monotonic()
        wall_elapsed = now - self.t0_mono
        offline_now = self._offline_snapshot()
        targets: list[tuple[str, _ClusterProgress, bool]] = []
        for key, prog in self.progress.items():
            is_worker = key != MANAGEMENT_CLUSTER_KEY
            if key in offline_now:
                continue
            has_local_resubmit = bool(self.local_resubmit_wl_by_key.get(key))
            has_deferred_deletes = bool(self.deferred_offline_deletes.get(key))
            if is_worker and not prog.submitted and not prog.finite_init and not has_local_resubmit and not has_deferred_deletes:
                continue
            targets.append((key, prog, is_worker))

        def _poll_one(
            entry: tuple[str, _ClusterProgress, bool],
        ) -> tuple[
            str,
            bool,
            tuple[set[_WorkloadKey], dict[tuple[str, str, str], str], set[_WorkloadKey], set[_WorkloadKey]] | None,
            list[dict[str, Any]] | None,
            Exception | None,
        ]:
            key, prog, is_worker = entry
            raw_box: list[list[dict[str, Any]]] = []
            try:
                observed = _poll_workloads_detailed(
                    self.chambers[key],
                    prog.namespaces,
                    fast_fail=is_worker,
                    timeout=5.0,
                    raw_workloads_out=raw_box,
                )
            except Exception as exc:
                return key, is_worker, None, None, exc
            return key, is_worker, observed, (raw_box[0] if raw_box else None), None

        if len(targets) > 1:
            results = list(self._get_poll_pool().map(_poll_one, targets))
        else:
            results = [_poll_one(t) for t in targets]

        polled_raw: dict[str, list[dict[str, Any]]] = {}
        for key, is_worker, observed, raw_wls, exc in results:
            if exc is not None:
                if not is_worker:
                    raise exc
                with self._state_lock:
                    first_unreach = key not in self.unreachable_workers
                    self.unreachable_workers.add(key)
                if first_unreach:
                    print(f"  ! Worker '{key}' is unreachable for progress polling: {exc}", flush=True)
                continue
            if observed is None:
                if is_worker:
                    with self._state_lock:
                        first_unreach = key not in self.unreachable_workers
                        self.unreachable_workers.add(key)
                    if first_unreach:
                        print(f"  ! Worker '{key}' is unreachable for progress polling (empty/error response)", flush=True)
                continue
            with self._state_lock:
                self.unreachable_workers.discard(key)
            if raw_wls is not None:
                polled_raw[key] = raw_wls
            finished, by_owner, present, evicted = observed
            prog = self.progress[key]
            prog.observe(finished, by_owner, present, now)
            self._probe_vanished_unseen_workflows(key, prog, now, is_worker=is_worker)
            if is_worker:
                self._resubmit_evicted_local_t0(key, present, finished, evicted, wall_elapsed)
            self._drain_deferred_offline_deletes(wall_elapsed, only_key=key)

        self._last_polled_workloads = polled_raw
        self._last_poll_mono = now

        # Strip t0-completion-hold from any replacement or next-wave Pod spawned after t0 by a
        # finite paired t0 Job/JobSet template (e.g., mk28/mk30 TAS hot-swap replacement pods).
        down_now = self._down_snapshot()
        mgr_prog = self.progress[MANAGEMENT_CLUSTER_KEY]
        mgr_done_init = mgr_prog.finished | mgr_prog.cancelled_init | mgr_prog.resubmitted_init
        active_template_workers: list[str] = []
        for w in sorted(self.t0_held_template_workers):
            if w in down_now or w not in self.progress:
                continue
            w_prog = self.progress[w]
            local_active = not (w_prog.finite_init - w_prog.cancelled_init - w_prog.resubmitted_init <= w_prog.finished)
            paired_keys = self.t0_held_template_workloads_by_worker.get(w)
            if paired_keys:
                paired_active = not (paired_keys <= mgr_done_init)
            elif not local_active:
                paired_active = not (
                    mgr_prog.finite_init - mgr_prog.cancelled_init - mgr_prog.resubmitted_init <= mgr_prog.finished
                )
            else:
                paired_active = False
            if local_active or paired_active:
                active_template_workers.append(w)
        if active_template_workers:
            def _unhold_one(w_name: str) -> None:
                _strip_post_t0_template_holds_on_worker(
                    self.chambers[w_name],
                    self.progress[w_name].namespaces,
                )

            if len(active_template_workers) > 1:
                list(self._get_poll_pool().map(_unhold_one, active_template_workers))
            else:
                _unhold_one(active_template_workers[0])

    def _has_online_deferred_deletes(self) -> bool:
        down_now = self._down_snapshot()
        return any(
            bool(deletes) and key not in down_now
            for key, deletes in self.deferred_offline_deletes.items()
        )

    def _drain_deferred_offline_deletes(
        self,
        wall_elapsed: float,
        *,
        only_key: str | None = None,
        pending_create_names: set[str] | None = None,
    ) -> bool:
        keys = [only_key] if only_key is not None else sorted(self.deferred_offline_deletes)
        drained_any = False
        for key in keys:
            if key in self._down_snapshot():
                continue
            pending_deletes = self.deferred_offline_deletes.get(key)
            if not pending_deletes:
                continue
            self.deferred_offline_deletes[key] = []
            for idx_d, d_ev in enumerate(pending_deletes):
                if key in self._down_snapshot():
                    self.deferred_offline_deletes.setdefault(key, []).extend(pending_deletes[idx_d:])
                    break
                if pending_create_names is None:
                    self._execute_delete(key, d_ev, wall_elapsed)
                else:
                    self._execute_delete(key, d_ev, wall_elapsed, pending_create_names=pending_create_names)
                if key not in self._down_snapshot():
                    drained_any = True
        return drained_any

    def _all_workloads_finished(self) -> bool:
        if self._has_online_deferred_deletes():
            return False
        down_set = self._down_snapshot()
        return all(prog.all_done() for key, prog in self.progress.items() if key not in down_set)

    def _print_status(self, note: str = "") -> None:
        wall_elapsed = self._elapsed()
        offline_set = self._offline_snapshot()
        down_set = self._down_snapshot()
        fresh_polled = (
            self._last_polled_workloads
            if (self._last_poll_mono > 0.0 and (time.monotonic() - self._last_poll_mono) < 2.0)
            else {}
        )
        pre_mgr_wls = fresh_polled.get(MANAGEMENT_CLUSTER_KEY)
        pre_wrk_wls = {
            k: v for k, v in fresh_polled.items() if k != MANAGEMENT_CLUSTER_KEY and k not in down_set
        }
        try:
            snap = query_multikueue_status(
                self.federation,
                include_kueue_workloads=True,
                offline_workers=down_set,
                workload_namespaces=self.all_workload_namespaces,
                fast_fail=True,
                request_timeout=3.0,
                include_clusterqueues=False,
                include_jobsets=False,
                preloaded_manager_workloads=pre_mgr_wls,
                preloaded_worker_workloads=pre_wrk_wls or None,
                executor=self._get_poll_pool(),
            )
        except Exception:
            print(f"  [t={wall_elapsed:6.1f}s] Polling MultiKueue federation ({note or 'in progress'})...", flush=True)
            return
        w_parts = []
        for w_name in self.mk_bundle.worker_order:
            ws = snap.worker_statuses.get(w_name)
            detail = f"disp={snap.dispatched_by_worker.get(w_name, 0)}"
            if ws is not None:
                detail += f",adm={ws.workloads_admitted},pods={ws.pods_running}r"
            tag = "[DOWN]" if w_name in offline_set else ("[UNREACH]" if w_name in down_set else "")
            w_parts.append(f"{w_name}{tag}({detail})")
        ms = snap.manager_status
        print(
            f"  [t={wall_elapsed:6.1f}s] Sub {self.submitted_count}/{self.total_planned} | "
            f"Mgr adm={ms.workloads_admitted} pend={ms.workloads_pending} fin={ms.workloads_finished} | "
            f"{' '.join(w_parts)}{f' | {note}' if note else ''}",
            flush=True,
        )

    def _launch_worker_outage_async(self, cluster_name: str, *, down: bool, wall_elapsed: float) -> None:
        """Run simulated worker outage/recovery on a per-worker serialized background thread."""
        if cluster_name not in self.federation.workers:
            _simulate_worker_cluster_outage(
                self.federation,
                cluster_name,
                down=down,
                wall_elapsed=wall_elapsed,
                cached_snapshots=self.cached_snapshots,
                offline_workers=self.offline_workers,
                worker_outage_epochs=self.worker_outage_epochs,
                worker_outage_intervals=self.worker_outage_intervals,
                unreachable_workers=self.unreachable_workers,
                is_stop_requested=lambda: self.stop_requested or self._loop_exited,
                state_lock=self._state_lock,
            )
            return
        w_lock = self._worker_outage_locks.setdefault(cluster_name, threading.Lock())
        prev_thread = self._last_outage_thread_by_worker.get(cluster_name)
        if down:
            # Mark pending-down synchronously on the main thread before spawning so zero main-thread
            # writes can race with the background outage transition before `_begin_outage` runs.
            with self._state_lock:
                self._pending_down_counts[cluster_name] = self._pending_down_counts.get(cluster_name, 0) + 1

        def _worker_task() -> None:
            try:
                if prev_thread is not None:
                    # threading.Lock gives no acquisition order, so each transition waits for the
                    # previously launched one of the same worker.
                    prev_thread.join()
                if self.stop_requested or self._loop_exited:
                    return
                with w_lock:
                    if self.stop_requested or self._loop_exited:
                        return
                    _simulate_worker_cluster_outage(
                        self.federation,
                        cluster_name,
                        down=down,
                        wall_elapsed=wall_elapsed,
                        cached_snapshots=self.cached_snapshots,
                        offline_workers=self.offline_workers,
                        worker_outage_epochs=self.worker_outage_epochs,
                        worker_outage_intervals=self.worker_outage_intervals,
                        unreachable_workers=self.unreachable_workers,
                        is_stop_requested=lambda: self.stop_requested or self._loop_exited,
                        state_lock=self._state_lock,
                    )
            except BaseException as exc:
                with self._state_lock:
                    self._outage_errors.append(exc)
            finally:
                if down:
                    with self._state_lock:
                        rem = self._pending_down_counts.get(cluster_name, 0) - 1
                        if rem > 0:
                            self._pending_down_counts[cluster_name] = rem
                        else:
                            self._pending_down_counts.pop(cluster_name, None)

        t = threading.Thread(
            target=_worker_task,
            name=f"mk-outage-{cluster_name}-{'down' if down else 'up'}",
            daemon=True,
        )
        self._last_outage_thread_by_worker[cluster_name] = t
        t.start()
        self._outage_threads.append(t)

    def _execute_infra_event(
        self,
        key: str,
        ie: ScheduledInfraEvent,
        wall_elapsed: float,
    ) -> ScheduledInfraEvent | None:
        """Apply one infra event; returns a rescheduled event if deletion must be deferred."""
        if key == MANAGEMENT_CLUSTER_KEY and ie.object_kind == "MultiKueueCluster":
            if ie.event_type != "Deleted":
                annotations = ((ie.manifest or {}).get("metadata") or {}).get("annotations") or {}
                outage = str(annotations.get(CLUSTER_OUTAGE_ANNOTATION) or "").strip().lower()
                if outage in ("true", "1", "yes", "false", "0", "no"):
                    self._launch_worker_outage_async(
                        ie.name,
                        down=outage in ("true", "1", "yes"),
                        wall_elapsed=wall_elapsed,
                    )
                    return None
                wb = self.mk_bundle.workers.get(ie.name)
                if wb is not None and ie.manifest:
                    ensure_multikueue_cluster_kubeconfig(ie.manifest, wb.secret_name, force_secret_name=True)

        if key in self._offline_snapshot():
            print(
                f"  ! [t={wall_elapsed:.2f}s wall / {key}] Skipped {ie.event_type} {ie.object_kind} "
                f"'{ie.name}' (worker cluster is down)",
                flush=True,
            )
            return None

        lq_to_cq, cq_to_cohort, cq_to_flavors = self.queue_trackers[key]
        prog = self.progress[key]
        pending_items = [item for _off, _seq, item in self.create_heaps[key]]
        active_init = [
            w
            for w in self.active_initial_wls[key]
            if self._resolve_init_wl_key(key, (w.namespace, w.workload_name)) not in prog.finished
            and self._resolve_init_wl_key(key, (w.namespace, w.workload_name)) not in prog.cancelled_init
            and (w.namespace, w.workload_name) not in prog.finished
            and (w.namespace, w.workload_name) not in prog.cancelled_init
        ]
        deferred, defer_reason = execute_scheduled_infra_event(
            self.chambers[key],
            self.bundles[key],
            ie,
            wall_elapsed,
            event_heap=pending_items,
            cancelled_unsubmitted_keys=self.cancelled_unsubmitted_keys[key],
            active_initial_wls=active_init,
            lq_to_cq=lq_to_cq,
            cq_to_cohort=cq_to_cohort,
            cq_to_flavors=cq_to_flavors,
            submitted_non_cancelled=list(self.submitted_non_cancelled[key].values()),
        )
        if deferred:
            log_key = (key, ie.seq)
            if log_key not in self.deferred_infra_logged:
                self.deferred_infra_logged.add(log_key)
                target_lbl = f"{ie.namespace}/{ie.name}" if ie.namespace else ie.name
                print(
                    f"  ~ [t={wall_elapsed:.2f}s wall / {key}] Deferring {ie.object_kind} '{target_lbl}' deletion "
                    f"({defer_reason}); will retry once dependent workloads finish",
                    flush=True,
                )
            return dc_replace(ie, target_wall_offset_sec=wall_elapsed + max(1.0, self.poll_interval_sec))

        # Keep live_node_alloc_by_cluster and _node_capacity_timeline updated for Section 5.4
        # (matches replay.py:2790-2812: physical installed capacity never drops on NotReady/taint updates).
        if ie.object_kind == "Node" and ie.name:
            live_alloc = self.live_node_alloc_by_cluster[key]
            if defer_reason == "not_found":
                live_alloc.pop(ie.name, None)
            elif ie.event_type == "Deleted":
                if live_alloc.pop(ie.name, None) is not None:
                    self._record_node_capacity_snapshot(key, time.time())
            elif ie.event_type == "New" and isinstance(ie.manifest, dict):
                new_alloc = extract_node_alloc(ie.manifest)
                if new_alloc and new_alloc != live_alloc.get(ie.name):
                    live_alloc[ie.name] = new_alloc
                    self._record_node_capacity_snapshot(key, time.time())
            elif ie.event_type == "Update":
                if getattr(ie, "has_explicit_capacity", False) and isinstance(ie.manifest, dict):
                    new_alloc = extract_node_alloc(ie.manifest)
                    if new_alloc and new_alloc != live_alloc.get(ie.name):
                        live_alloc[ie.name] = new_alloc
                        self._record_node_capacity_snapshot(key, time.time())
                elif ie.name not in live_alloc and ie.name in self.initial_node_alloc_by_cluster[key]:
                    live_alloc[ie.name] = dict(self.initial_node_alloc_by_cluster[key][ie.name])
                    self._record_node_capacity_snapshot(key, time.time())
        return None

    def _execute_delete(
        self,
        key: str,
        del_ev: ScheduledWorkflowDeletion,
        wall_elapsed: float,
        *,
        pending_create_names: set[str] | None = None,
    ) -> None:
        if not del_ev.initial_workload_name:
            inc_key = (del_ev.namespace, del_ev.object_kind, del_ev.name, del_ev.incarnation_index)
            skipped_set = self.skipped_offline_keys.get(key)
            if skipped_set and inc_key in skipped_set:
                skipped_set.discard(inc_key)
                print(
                    f"  - [t={wall_elapsed:.2f}s wall / {key}] Skipped delete for never-created offline {del_ev.object_kind} "
                    f"'{del_ev.namespace}/{del_ev.name}' (incarnation={del_ev.incarnation_index})",
                    flush=True,
                )
                return
            if inc_key in self.cancelled_unsubmitted_keys[key]:
                return
            unsubmitted_match = any(
                item.namespace == del_ev.namespace
                and item.object_kind == del_ev.object_kind
                and item.name == del_ev.name
                and item.incarnation_index == del_ev.incarnation_index
                for _off, _seq, item in self.create_heaps[key]
            )
            if unsubmitted_match:
                self.cancelled_unsubmitted_keys[key].add(inc_key)
                self.total_planned = max(0, self.total_planned - 1)
                print(
                    f"  - [t={wall_elapsed:.2f}s wall / {key}] Cancelled pending unsubmitted {del_ev.object_kind} "
                    f"'{del_ev.namespace}/{del_ev.name}' (incarnation={del_ev.incarnation_index}, "
                    f"reason={del_ev.delete_reason})",
                    flush=True,
                )
                return

        if key in self._down_snapshot():
            self.deferred_offline_deletes.setdefault(key, []).append(del_ev)
            print(
                f"  ~ [t={wall_elapsed:.2f}s wall / {key}] Deferred deleting {del_ev.object_kind} "
                f"'{del_ev.namespace}/{del_ev.applied_name}' until worker recovers",
                flush=True,
            )
            return

        if del_ev.initial_workload_name:
            synth_key = (del_ev.namespace, del_ev.initial_workload_name)
            sibling_synth_keys = self.initial_wl_siblings_by_key.get(key, {}).get(synth_key) or [synth_key]
            live_key = self._resolve_init_wl_key(key, synth_key)
            prog = self.progress[key]
            keys_to_remove: set[_WorkloadKey] = {synth_key, live_key}
            live_keys_to_delete: list[_WorkloadKey] = []
            for sk in sibling_synth_keys:
                lk = self._resolve_init_wl_key(key, sk)
                for wl_key in (lk, sk):
                    prog.cancelled_init.add(wl_key)
                    prog.resubmitted_init.add(wl_key)
                    prog.finished.discard(wl_key)
                    prog.vanished_assumed_finished.discard(wl_key)
                    prog.seen.discard(wl_key)
                    prog.absent_since.pop(wl_key, None)
                keys_to_remove.add(sk)
                keys_to_remove.add(lk)
                if lk not in live_keys_to_delete:
                    live_keys_to_delete.append(lk)

            parent_info = None
            if key == MANAGEMENT_CLUSTER_KEY:
                for sk in sibling_synth_keys:
                    parent_info = self.mgr_t0_parent_by_synthetic.get(sk)
                    if parent_info is not None:
                        break
            if parent_info is not None:
                parent_kind, parent_name = parent_info
                iwl_primary = self.initial_wl_by_key[key].get(synth_key)
                parent_api_ver = (
                    str((iwl_primary.raw_parent_manifest or {}).get("apiVersion") or "")
                    if iwl_primary is not None
                    else ""
                )
                has_future_parent = any(
                    item.namespace == del_ev.namespace
                    and str((item.manifest.get("metadata") or {}).get("name") or item.name) == parent_name
                    for _off, _seq, item in self.create_heaps[key]
                ) or bool(pending_create_names and parent_name in pending_create_names)
                parent_del_ev = dc_replace(
                    del_ev,
                    object_kind=parent_kind,
                    manifest_kind=parent_kind,
                    manifest_api_version=parent_api_ver,
                    applied_name=parent_name,
                    name=parent_name,
                )
                delete_workflow_and_children(
                    self.chambers[key],
                    parent_del_ev,
                    wait_gone=(del_ev.delete_reason == "before_recreate" or has_future_parent),
                )
                self.chambers[key].api_delete(
                    f"{KUEUE_API}/namespaces/{live_key[0]}/workloads/{live_key[1]}",
                    ignore_not_found=True,
                )
            else:
                for sk in sibling_synth_keys:
                    iwl = self.initial_wl_by_key[key].get(sk)
                    if iwl is not None:
                        for p_spec in iwl.pods:
                            pm_name = str((p_spec.manifest.get("metadata") or {}).get("name") or p_spec.name)
                            checked_api_request(
                                self.chambers[key],
                                "DELETE",
                                f"/api/v1/namespaces/{del_ev.namespace}/pods/{pm_name}?gracePeriodSeconds=0",
                                ignore_not_found=True,
                                context=f"Delete t0 Pod '{del_ev.namespace}/{pm_name}'",
                            )
                for lk in live_keys_to_delete:
                    self.chambers[key].api_delete(
                        f"{KUEUE_API}/namespaces/{lk[0]}/workloads/{lk[1]}",
                        ignore_not_found=True,
                    )
            self.active_initial_wls[key] = [
                w
                for w in self.active_initial_wls[key]
                if (w.namespace, w.workload_name) not in keys_to_remove
            ]
            print(
                f"  - [t={wall_elapsed:.2f}s wall / {key}] Deleted t0 initial Workload "
                f"'{live_key[0]}/{live_key[1]}'",
                flush=True,
            )
            return

        has_future_same_name = any(
            item.namespace == del_ev.namespace
            and str((item.manifest.get("metadata") or {}).get("name") or item.name) == del_ev.applied_name
            for _off, _seq, item in self.create_heaps[key]
        ) or bool(pending_create_names and del_ev.applied_name in pending_create_names)
        delete_workflow_and_children(
            self.chambers[key],
            del_ev,
            wait_gone=(del_ev.delete_reason == "before_recreate" or has_future_same_name),
        )
        del_kind = del_ev.manifest_kind or del_ev.object_kind
        self.progress[key].cancelled.add(
            (del_ev.namespace, del_kind, del_ev.applied_name, del_ev.incarnation_index)
        )
        self.submitted_non_cancelled[key].pop((del_ev.namespace, del_ev.applied_name), None)
        print(
            f"  - [t={wall_elapsed:.2f}s wall / {key}] Deleted {del_ev.object_kind} "
            f"'{del_ev.namespace}/{del_ev.applied_name}' "
            f"(incarnation={del_ev.incarnation_index}, reason={del_ev.delete_reason})",
            flush=True,
        )

    def _create_batch(self, key: str, batch: list[ScheduledWorkflowItem], wall_elapsed: float) -> None:
        def _record_skipped() -> None:
            self.skipped_count += len(batch)
            skipped_set = self.skipped_offline_keys.setdefault(key, set())
            for x in batch:
                skipped_set.add((x.namespace, x.object_kind, x.name, x.incarnation_index))
            print(
                f"  ! [t={wall_elapsed:.2f}s wall / {key}] Skipped creating {len(batch)} workflow(s) "
                "(worker cluster is down)",
                flush=True,
            )

        if key in self._offline_snapshot():
            _record_skipped()
            return
        if self.deferred_offline_deletes.get(key):
            pending_names = {str((x.manifest.get("metadata") or {}).get("name") or x.name) for x in batch}
            self._drain_deferred_offline_deletes(wall_elapsed, only_key=key, pending_create_names=pending_names)
            if key in self._offline_snapshot():
                _record_skipped()
                return
        plan = plan_creation_batch(batch, self.max_run_seconds, elapsed_wall_sec=wall_elapsed)
        created: list[ScheduledWorkflowItem] = []
        for idx in range(0, len(plan.create_now), _MAX_APPLY_BATCH_CHUNK):
            if self.stop_requested:
                break
            chunk = plan.create_now[idx : idx + _MAX_APPLY_BATCH_CHUNK]
            self.chambers[key].apply_manifests_parallel(
                [x.manifest for x in chunk],
                max_workers=plan.max_workers,
            )
            created.extend(chunk)
        if not self.stop_requested:
            for x in plan.deferred:
                heapq.heappush(self.create_heaps[key], (x.target_wall_offset_sec, x.seq, x))
            if plan.wait_next_second:
                self.fifo_gate_by_cluster[key] = self._elapsed() + seconds_until_next_creation_second()
        if not created:
            return
        now_sub_mono = time.monotonic()
        self.submitted_count += len(created)
        self.total_pods_submitted += sum(x.pod_count for x in created)
        prog = self.progress[key]
        for x in created:
            applied_kind = str(x.manifest.get("kind") or x.object_kind)
            applied_name = str((x.manifest.get("metadata") or {}).get("name") or x.name)
            self.submitted_non_cancelled[key][(x.namespace, applied_name)] = (
                x.namespace,
                x.local_queue_name,
                applied_name,
            )
            owner_key: _OwnerKey = (x.namespace, applied_kind, applied_name, x.incarnation_index)
            if applied_kind == "Deployment" or x.object_kind == "Deployment":
                prog.submitted_deployments.append(owner_key)
            else:
                prog.submitted.append(owner_key)
                prog.submitted_mono[owner_key] = now_sub_mono
                prog.owner_api_version[owner_key] = str(x.manifest.get("apiVersion") or "")
        prefix = f"  + [t={self._elapsed():.2f}s wall / {key}]"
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

    def run(self) -> ReplayResult:
        def _handle_signal(signum: int, _frame: Any) -> None:
            self.stop_requested = True
            self.received_signal = signum

        is_main = threading.current_thread() is threading.main_thread()
        old_sigint: Any = None
        old_sigterm: Any = None
        old_sighup: Any = None
        installed_sigint = False
        installed_sigterm = False
        installed_sighup = False
        sighup_sig = getattr(signal, "SIGHUP", None)
        if is_main:
            old_sigint = signal.signal(signal.SIGINT, _handle_signal)
            installed_sigint = True
            try:
                old_sigterm = signal.signal(signal.SIGTERM, _handle_signal)
                installed_sigterm = True
                if sighup_sig is not None:
                    old_sighup = signal.signal(sighup_sig, _handle_signal)
                    installed_sighup = True
            except BaseException:
                if installed_sigterm:
                    signal.signal(signal.SIGTERM, old_sigterm)
                signal.signal(signal.SIGINT, old_sigint)
                raise

        try:
            self.start_epoch = time.time()
            self.t0_mono = time.monotonic()
            for key in self.bundles:
                self._record_node_capacity_snapshot(key, self.start_epoch)
            next_poll_mono = self.t0_mono
            next_status_mono = self.t0_mono

            while not self.stop_requested:
                self._raise_if_outage_error()
                wall_elapsed = self._elapsed()
                if self._has_wall_cap() and wall_elapsed >= self.max_run_seconds:  # type: ignore[operator]
                    self._observe_progress()
                    self._print_status(note="run duration reached")
                    self.stop_reason = "duration_reached"
                    break

                # Snapshot wall_elapsed once per tick so infra drain cannot spin unboundedly.
                if self.infra_heap and self.infra_heap[0][0] <= wall_elapsed:
                    deferred_infra: list[tuple[float, str, int, ScheduledInfraEvent]] = []
                    ran_any_infra = False
                    while not self.stop_requested and self.infra_heap and self.infra_heap[0][0] <= wall_elapsed:
                        _, key, seq, ie = heapq.heappop(self.infra_heap)
                        rescheduled = self._execute_infra_event(key, ie, wall_elapsed)
                        if rescheduled is not None:
                            deferred_infra.append((rescheduled.target_wall_offset_sec, key, seq, rescheduled))
                        else:
                            ran_any_infra = True
                    for item in deferred_infra:
                        heapq.heappush(self.infra_heap, item)
                    if ran_any_infra:
                        continue

                if self._drain_deferred_offline_deletes(wall_elapsed):
                    continue

                # Execute due deletes that are not held behind a strictly-earlier due/overdue create.
                if self.delete_heap and self.delete_heap[0][0] <= wall_elapsed + 1e-9:
                    overdue_creates = self._overdue_create_ts_by_key(wall_elapsed) if self._has_pending_creates() else {}
                    held_deletes: list[tuple[float, str, int, ScheduledWorkflowDeletion]] = []
                    ran_delete = False
                    while not self.stop_requested and self.delete_heap and self.delete_heap[0][0] <= wall_elapsed + 1e-9:
                        entry = heapq.heappop(self.delete_heap)
                        if self._delete_held_behind_create(entry[1], entry[3], overdue_creates):
                            held_deletes.append(entry)
                            continue
                        self._execute_delete(entry[1], entry[3], wall_elapsed)
                        ran_delete = True
                        break
                    for entry in held_deletes:
                        heapq.heappush(self.delete_heap, entry)
                    if ran_delete:
                        continue

                # Cap each cluster's create-batch drain at its earliest due delete_heap timestamp so wall
                # lag spanning create(inc=0) -> delete(inc=0, before_recreate) -> create(inc=1) never merges
                # both incarnations into one batch.
                earliest_del_by_cluster: dict[str, float] = {}
                for d_off, d_key, _d_seq, _d_ev in self.delete_heap:
                    if d_off <= wall_elapsed + 1e-9:
                        prev_d = earliest_del_by_cluster.get(d_key)
                        if prev_d is None or d_off < prev_d:
                            earliest_del_by_cluster[d_key] = d_off

                # Drain due, non-FIFO-gated creates per cluster without repushing gated clusters.
                due_by_cluster: dict[str, list[ScheduledWorkflowItem]] = {}
                for key in sorted(self.create_heaps):
                    heap = self.create_heaps[key]
                    if not heap or wall_elapsed < self.fifo_gate_by_cluster.get(key, 0.0):
                        continue
                    del_cutoff = earliest_del_by_cluster.get(key)
                    cancelled = self.cancelled_unsubmitted_keys[key]
                    batch: list[ScheduledWorkflowItem] = []
                    while heap and (
                        heap[0][0] < del_cutoff - 1e-9
                        if del_cutoff is not None
                        else heap[0][0] <= wall_elapsed + 1e-9
                    ):
                        _off, _seq, item = heapq.heappop(heap)
                        inc_k = (item.namespace, item.object_kind, item.name, item.incarnation_index)
                        if inc_k in cancelled:
                            continue
                        batch.append(item)
                    if batch:
                        due_by_cluster[key] = batch
                if due_by_cluster:
                    for key, batch in due_by_cluster.items():
                        if self.stop_requested:
                            break
                        self._create_batch(key, batch, wall_elapsed)
                    continue

                now_mono = time.monotonic()
                has_online_deferred_deletes = self._has_online_deferred_deletes()
                all_submitted = not self._has_pending_creates() and not self.delete_heap and not has_online_deferred_deletes
                has_active_work = (
                    all_submitted
                    or self.any_finite_init
                    or has_online_deferred_deletes
                    or any(bool(prog.submitted) for prog in self.progress.values())
                )
                due_status = now_mono >= next_status_mono
                due_poll = has_active_work and now_mono >= next_poll_mono
                if due_status or due_poll:
                    self._observe_progress()
                    if due_status:
                        self._print_status()
                        while next_status_mono <= now_mono:
                            next_status_mono += self.status_interval_sec
                    while next_poll_mono <= now_mono:
                        next_poll_mono += self.poll_interval_sec

                    if (
                        all_submitted
                        and not self._has_in_flight_outages()
                        and not self._has_online_deferred_deletes()
                        and (not self.wait_for_completion or (not self.infra_heap and self._all_workloads_finished()))
                    ):
                        if not self.wait_for_completion:
                            if not due_status:
                                self._print_status()
                            print(
                                "==> All MultiKueue scenario workflows submitted (--no-wait-for-completion).",
                                flush=True,
                            )
                            break
                        has_active_serving = self._has_active_serving_deployments()
                        if has_active_serving and not self._has_wall_cap():
                            if (now_mono - self.t0_mono) >= self.default_serving_settle_wall_sec:
                                if not due_status:
                                    self._print_status()
                                print(
                                    f"==> All MultiKueue scheduled events replayed and serving Deployments settled "
                                    f"({self.default_serving_settle_wall_sec:.1f}s window reached).",
                                    flush=True,
                                )
                                break
                        elif not has_active_serving:
                            if not due_status:
                                self._print_status()
                            finite_t0 = sum(len(prog.finite_init) for prog in self.progress.values())
                            print(
                                f"==> All MultiKueue federation workloads completed ({self.submitted_count} submitted, "
                                f"{finite_t0} finite t0).",
                                flush=True,
                            )
                            break

                if self._has_online_deferred_deletes():
                    continue

                now_mono = time.monotonic()
                wall_elapsed = now_mono - self.t0_mono
                wake_candidates = [next_status_mono - now_mono]
                if has_active_work:
                    wake_candidates.append(next_poll_mono - now_mono)
                for key, heap in self.create_heaps.items():
                    if heap:
                        wake_candidates.append(
                            max(heap[0][0], self.fifo_gate_by_cluster.get(key, 0.0)) - wall_elapsed
                        )
                if self.infra_heap:
                    wake_candidates.append(self.infra_heap[0][0] - wall_elapsed)
                if self.delete_heap:
                    overdue_wake = (
                        self._overdue_create_ts_by_key(wall_elapsed) if self._has_pending_creates() else {}
                    )
                    free_del_ts = [
                        off
                        for off, key, _seq, del_ev in self.delete_heap
                        if not self._delete_held_behind_create(key, del_ev, overdue_wake)
                    ]
                    if free_del_ts:
                        wake_candidates.append(min(free_del_ts) - wall_elapsed)
                if self._has_wall_cap():
                    wake_candidates.append(self.max_run_seconds - wall_elapsed)  # type: ignore[operator]
                elif self.wait_for_completion and self._has_active_serving_deployments():
                    settle_remaining = self.default_serving_settle_wall_sec - wall_elapsed
                    if settle_remaining > 0:
                        wake_candidates.append(settle_remaining)
                time.sleep(min(max(0.01, min(wake_candidates)), 1.0))
        finally:
            self._loop_exited = True
            join_deadline = time.monotonic() + _OUTAGE_EXIT_JOIN_TIMEOUT_SEC
            for t in list(self._outage_threads):
                t.join(timeout=max(0.0, join_deadline - time.monotonic()))
            still_running = [t.name for t in self._outage_threads if t.is_alive()]
            if still_running:
                print(
                    f"  ! WARNING: {len(still_running)} worker outage transition(s) still running at replay exit: "
                    f"{', '.join(still_running)}",
                    file=sys.stderr,
                    flush=True,
                )
            self._outage_threads.clear()
            self.close()
            if installed_sigint:
                signal.signal(signal.SIGINT, old_sigint)
            if installed_sigterm:
                signal.signal(signal.SIGTERM, old_sigterm)
            if installed_sighup and sighup_sig is not None:
                signal.signal(sighup_sig, old_sighup)

        if self.skipped_count:
            print(
                f"  ! {self.skipped_count} workflow(s) were not created because their worker cluster was down.",
                flush=True,
            )
        return ReplayResult(
            start_epoch=self.start_epoch,
            end_epoch=time.time(),
            submitted_count=self.submitted_count,
            total_pods=self.total_pods_submitted,
            stop_reason="interrupted" if self.stop_requested else self.stop_reason,
            signal_num=self.received_signal if self.stop_requested else None,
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
    t0_state: FederationT0State | None = None,
    worker_outage_epochs: dict[str, float] | None = None,
    worker_outage_intervals: dict[str, list[tuple[float, float | None]]] | None = None,
    unreachable_workers: set[str] | None = None,
    speedup: float = 1.0,
) -> ReplayResult:
    """Execute synchronized MultiKueue arrivals, failures, and completion polling across 1+N chambers.

    `offline_workers`, `unreachable_workers`, `worker_outage_epochs`, `worker_outage_intervals`,
    and `cached_snapshots` are updated in place as worker outages or reachability failures occur.
    """
    session = _MultiKueueReplaySession(
        federation,
        mk_bundle,
        max_run_seconds=max_run_seconds,
        status_interval_sec=status_interval_sec,
        wait_for_completion=wait_for_completion,
        finite_initial_workload_keys=finite_initial_workload_keys,
        cached_snapshots=cached_snapshots,
        offline_workers=offline_workers,
        t0_state=t0_state,
        worker_outage_epochs=worker_outage_epochs,
        worker_outage_intervals=worker_outage_intervals,
        unreachable_workers=unreachable_workers,
        speedup=speedup,
    )
    return session.run()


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
    auto_scrape_planned_sec: float | None = None


def _namespace_explicitly_set(raw_argv: list[str] | None) -> bool:
    if os.environ.get("NAMESPACE", "").strip():
        return True
    if not raw_argv:
        return False
    for tok in raw_argv:
        if tok == "--":
            break
        if tok in ("--namespace", "-n") or tok.startswith("--namespace="):
            return True
    return False


def _chamber_address_args(
    args: argparse.Namespace,
    *,
    raw_argv: list[str] | None = None,
) -> dict[str, Any]:
    """Namespace prefix and base ports selecting the federation's chambers (shared by run and cleanup)."""
    ns_prefix_arg = str(args.namespace_prefix or "").strip()
    if ns_prefix_arg:
        prefix = ns_prefix_arg
    elif _namespace_explicitly_set(raw_argv) or args.namespace != DEFAULT_CHAMBER_NAMESPACE:
        prefix = args.namespace
    else:
        prefix = DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX

    raw_base_port = args.base_port if args.base_port is not None else args.port
    base_port = validate_tcp_port(int(raw_base_port), "--base-port / --port")

    base_prom_alias = getattr(args, "base_prometheus_port", None)
    if base_prom_alias is not None and args.prometheus_port is not None and int(base_prom_alias) != int(args.prometheus_port):
        raise ValueError(
            f"Conflicting --base-prometheus-port ({base_prom_alias}) and --prometheus-port ({args.prometheus_port})."
        )
    eff_prom = base_prom_alias if base_prom_alias is not None else args.prometheus_port
    if eff_prom is not None:
        eff_prom = validate_tcp_port(int(eff_prom), "--base-prometheus-port / --prometheus-port")

    base_reg_alias = getattr(args, "base_registry_port", None)
    if base_reg_alias is not None and args.registry_port is not None and int(base_reg_alias) != int(args.registry_port):
        raise ValueError(
            f"Conflicting --base-registry-port ({base_reg_alias}) and --registry-port ({args.registry_port})."
        )
    eff_reg = base_reg_alias if base_reg_alias is not None else args.registry_port
    if eff_reg is not None:
        eff_reg = validate_tcp_port(int(eff_reg), "--base-registry-port / --registry-port")

    return {
        "namespace_prefix": validate_dns_label(prefix, "namespace prefix"),
        "base_port": base_port,
        "base_prometheus_port": eff_prom,
        "base_registry_port": eff_reg,
    }


def _parse_duration_flag(
    raw: Any,
    flag_name: str,
    *,
    default: float,
    allow_zero: bool = False,
) -> float:
    """Parse a duration CLI flag without coercing `0s` to `default`; validate positive bounds."""
    parsed = parse_duration_seconds(raw)
    if parsed is None:
        return default
    if parsed < 0.0 or (not allow_zero and parsed <= 0.0):
        op = ">= 0" if allow_zero else "> 0"
        raise ValueError(f"{flag_name} must be {op} (got {raw!r})")
    return parsed


def _plan_run(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
    *,
    raw_argv: list[str] | None = None,
) -> _RunPlan:
    """Parse flags, load the scenario, and resolve per-chamber controller settings (raises ValueError)."""
    max_run_seconds = parse_duration_seconds(args.duration)
    status_interval_sec = _parse_duration_flag(args.status_interval, "--status-interval", default=3.0)
    mk_bundle = load_multikueue_scenario_bundle(
        scenario_dir=args.scenario_dir,
        **_chamber_address_args(args, raw_argv=raw_argv),
        speedup=args.speedup,
        min_pod_duration_sec=_parse_duration_flag(args.min_pod_duration, "--min-pod-duration", default=0.1),
        infinite_pod_duration_sec=_parse_duration_flag(
            args.infinite_pod_duration, "--infinite-pod-duration", default=DEFAULT_INFINITE_POD_DURATION_SEC
        ),
        default_exec_sec=_parse_duration_flag(
            args.default_exec_seconds, "--default-exec-seconds", default=DEFAULT_FALLBACK_EXEC_SEC
        ),
        initial_window_sec=_parse_duration_flag(
            args.initial_window, "--initial-window", default=1.0, allow_zero=True
        ),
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

    args.scrape_interval = normalize_scrape_interval(args.scrape_interval)
    auto_scrape_planned_sec: float | None = None
    eff_argv = raw_argv if raw_argv is not None else sys.argv[1:]
    if not args.skip_chamber_deploy and not scrape_interval_explicitly_set(eff_argv, os.environ):
        planned_sec = planned_multikueue_replay_seconds(
            [b for _k, b in mk_bundle.cluster_bundles()],
            args.speedup,
            max_run_seconds,
        )
        chosen_scrape_interval = default_scrape_interval(planned_sec, args.scrape_interval)
        if chosen_scrape_interval != args.scrape_interval:
            args.scrape_interval = chosen_scrape_interval
            auto_scrape_planned_sec = planned_sec

    return _RunPlan(
        mk_bundle=mk_bundle,
        max_run_seconds=max_run_seconds,
        status_interval_sec=status_interval_sec,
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
        auto_scrape_planned_sec=auto_scrape_planned_sec,
    )


def print_multikueue_dry_run(mk_bundle: MultiKueueScenarioBundle, args: argparse.Namespace, plan: _RunPlan) -> None:
    """Print the MultiKueue federation plan without touching the host cluster."""
    topo = mk_bundle.topology
    mgr_b = mk_bundle.management
    rule = "=" * 80
    dur_label = f"{plan.max_run_seconds:g}s" if plan.max_run_seconds is not None else "until complete"
    scrape_note = (
        f" (auto-selected: planned {plan.auto_scrape_planned_sec:.0f}s <= {SHORT_RUN_MAX_PLANNED_SEC:.0f}s)"
        if plan.auto_scrape_planned_sec is not None
        else ""
    )
    total_deletions = sum(len(b.scheduled_workflow_deletions) for _k, b in mk_bundle.cluster_bundles())
    total_infra_events = sum(len(b.scheduled_infra_events) for _k, b in mk_bundle.cluster_bundles())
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
            f"sched={len(wb.bundle.scheduled_workflows)}, del={len(wb.bundle.scheduled_workflow_deletions)}, "
            f"infra_events={len(wb.bundle.scheduled_infra_events)})"
        )
    print(f"  Queueing Strategy       : {topo.queueing_strategy}")
    print(f"  Speedup / Duration      : {args.speedup:g}x / {dur_label}")
    print(f"  Prometheus Scrape       : {args.scrape_interval}{scrape_note}")
    print(
        f"  t0 MultiKueue Links     : {len(mk_bundle.initial_links)} "
        f"(worker-local t0: {mk_bundle.total_initial_worker_local_workloads})"
    )
    print(
        f"  Scheduled Events        : workflows={mk_bundle.total_scheduled_workflows} "
        f"(mgr={len(mgr_b.scheduled_workflows)}), deletions={total_deletions}, "
        f"infra_events={total_infra_events}"
    )
    if mk_bundle.total_scheduled_workflow_updates:
        print(
            f"  Warnings                : {mk_bundle.total_scheduled_workflow_updates} scheduled workflow "
            "Update event(s) are not replayed in MultiKueue mode"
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
    if mgr_b.scheduled_workflows:
        sample_wfs = mgr_b.scheduled_workflows[:limit] if limit > 0 else mgr_b.scheduled_workflows
        print(
            "---\n# === Management scheduled workflows "
            f"(showing {len(sample_wfs)} of {len(mgr_b.scheduled_workflows)}) ==="
        )
        print(docs_to_pretty_yaml([w.manifest for w in sample_wfs]), end="")
    for w_spec in topo.workers:
        wb = mk_bundle.workers[w_spec.cluster_name]
        w_docs = wb.bundle.prereq_and_queue_docs
        sample_w_docs = w_docs[:limit] if limit > 0 else w_docs
        print(
            f"---\n# === Worker '{w_spec.cluster_name}' prerequisite & queue objects "
            f"(showing {len(sample_w_docs)} of {len(w_docs)}; {len(wb.bundle.nodes)} KWOK Node(s)) ==="
        )
        print(docs_to_pretty_yaml(sample_w_docs), end="")


def cleanup_multikueue_chambers(
    args: argparse.Namespace,
    *,
    raw_argv: list[str] | None = None,
) -> int:
    """Tear down the management chamber and every worker chamber of a MultiKueue scenario directory."""
    address_args = _chamber_address_args(args, raw_argv=raw_argv)
    addresses = plan_multikueue_chambers(args.scenario_dir, **address_args)
    namespaces = [addr.chamber_namespace for addr in addresses]
    if args.dry_run:
        print(
            f"[dry-run] Would tear down MultiKueue chambers prefixed '{address_args['namespace_prefix']}-*': "
            f"{', '.join(namespaces)}."
        )
        return 0

    with termination_signal_handlers():
        managers: list[Any] = []
        try:
            for addr in addresses:
                managers.append(
                    ChamberManager(
                        chamber_namespace=addr.chamber_namespace,
                        apiserver_port=addr.apiserver_port,
                        prometheus_port=addr.prometheus_port,
                        registry_port=addr.registry_port,
                    )
                )
            errors = cleanup_chamber_targets(managers)
        except BaseException:
            for mgr in managers:
                close_fn = getattr(mgr, "close", None)
                if callable(close_fn):
                    try:
                        close_fn()
                    except Exception:
                        pass
            raise
    if errors:
        raise RuntimeError("Failed cleaning up MultiKueue chambers:\n  - " + "\n  - ".join(errors))
    return 0


def _start_scrapers(
    args: argparse.Namespace,
    federation: MultiKueueFederation,
    mk_bundle: MultiKueueScenarioBundle,
) -> list[ClusterScraper]:
    """Start one cluster-scraper per chamber under `--scrape-output-dir` and wait concurrently for t0 barriers."""
    scrape_root_raw = str(args.scrape_output_dir or "").strip()
    if not scrape_root_raw:
        return []
    scrape_root = Path(scrape_root_raw).resolve()
    scraper_bin = resolve_scraper_binary(args.scraper_bin)
    hash_names = bool(getattr(args, "scrape_hash_names", False))
    full_anon = bool(getattr(args, "scrape_full_anonymization", False))
    hash_all_labels = bool(getattr(args, "scrape_hash_all_labels", False))
    hash_label_keys = bool(getattr(args, "scrape_hash_label_keys", False))
    allow_plain_labels = list(getattr(args, "scrape_allow_plain_labels", None) or [])
    raw_dict = str(getattr(args, "scrape_dictionary_file", "") or "").strip()
    # Every chamber of one run hashes names with the same salt so worker workloads link back to management.
    env = shared_hash_salt_env() if (hash_names or full_anon) else None
    scrapers: list[ClusterScraper] = []
    cluster_items = list(mk_bundle.cluster_bundles())
    try:
        for key, _bundle in cluster_items:
            c_mgr = federation.manager if key == MANAGEMENT_CLUSTER_KEY else federation.workers[key]
            dict_for_cluster: Path | None = None
            if raw_dict:
                dict_for_cluster = resolve_and_validate_dictionary_path(
                    multikueue_cluster_dictionary_path(raw_dict, key),
                    scrape_root,
                )
            scrapers.append(
                start_cluster_scraper(
                    scraper_bin,
                    c_mgr.kubeconfig_path,
                    scrape_root / key,
                    interval_sec=args.scrape_interval_sec,
                    hash_names=hash_names,
                    full_anonymization=full_anon,
                    hash_all_labels=hash_all_labels,
                    hash_label_keys=hash_label_keys,
                    allow_plain_labels=allow_plain_labels,
                    dictionary_file=dict_for_cluster,
                    cluster_name=key,
                    env=env,
                )
            )

        def _wait_one(pair: tuple[ClusterScraper, tuple[str, ScenarioBundle]]) -> None:
            scraper, (_key, bundle) = pair
            t0_cq_count = sum(1 for d in bundle.prereq_and_queue_docs if d.get("kind") == "ClusterQueue")
            wait_for_scraper_t0_barrier(
                scraper.output_dir,
                scraper.proc,
                expected_nodes=len(bundle.nodes),
                expected_cqs=t0_cq_count,
                expected_multikueue_clusters=len(bundle.multikueue_clusters),
                ready_file=getattr(scraper, "ready_file", None),
            )

        pairs = list(zip(scrapers, cluster_items))
        if len(pairs) > 1:
            with ThreadPoolExecutor(max_workers=len(pairs)) as pool:
                list(pool.map(_wait_one, pairs))
        elif pairs:
            _wait_one(pairs[0])
    except BaseException:
        stop_cluster_scrapers(scrapers)
        raise
    print(f"==> Started {len(scrapers)} cluster-scraper instance(s) under {scrape_root} at t0.", flush=True)
    return scrapers


def _hot_swap_reused_chambers_kueue_image(
    args: argparse.Namespace,
    federation: MultiKueueFederation,
) -> None:
    """Push and hot-swap an ad-hoc `--kueue-build-dir` / `--kueue-image` across reused kueue-optimizer chambers."""
    managers = list(federation.all_managers)
    kueue_build_dir = str(getattr(args, "kueue_build_dir", "") or "").strip()
    kueue_image = str(getattr(args, "kueue_image", "") or "").strip()
    built_local_tags: list[str] = []
    if kueue_build_dir:
        local_tag = f"kueue-optimizer-multikueue-local:{federation.topology.manager_namespace}"
        build_shared_kueue_local_image(
            kueue_build_dir,
            local_tag,
            context_desc=f"for {len(managers)} reused chamber(s)",
        )
        image_to_push = local_tag
        target_tag: str | None = "adhoc"
        built_local_tags.append(local_tag)
    elif kueue_image:
        image_to_push = kueue_image
        target_tag = None
    else:
        return

    try:
        # Ensure any worker apiserver left scaled to 0 by a prior `--no-cleanup` outage run is restored
        # BEFORE restarting Kueue, otherwise `kueue-controller-manager` rollout times out after 180s.
        worker_mgrs = list(federation.workers.values())
        if worker_mgrs:
            with ThreadPoolExecutor(max_workers=len(worker_mgrs)) as pool:
                futs_up = [pool.submit(ensure_worker_apiserver_running_if_scaled_down, wm) for wm in worker_mgrs]
                for fut in futs_up:
                    fut.result()

        with ThreadPoolExecutor(max_workers=max(1, len(managers))) as pool:
            futs = [
                pool.submit(c_mgr.update_kueue_image, image_to_push, tag=target_tag, push_if_local=True)
                for c_mgr in managers
            ]
            for fut in futs:
                fut.result()
    finally:
        remove_local_docker_tags(built_local_tags)


def _capture_end_snapshots(
    federation: MultiKueueFederation,
    *,
    eval_epoch: float,
    offline_workers: set[str],
    unreachable_workers: set[str],
) -> dict[str, dict[str, Any] | None]:
    """Capture immediate end-of-replay snapshots concurrently across management and online workers."""
    return capture_federation_end_snapshots(
        federation,
        eval_epoch=eval_epoch,
        offline_workers=offline_workers,
        unreachable_workers=unreachable_workers,
        timeout=15.0,
    )


def _report_metrics(
    args: argparse.Namespace,
    federation: MultiKueueFederation,
    mk_bundle: MultiKueueScenarioBundle,
    replay_result: ReplayResult,
    cached_snapshots: dict[str, dict[str, Any] | None],
    *,
    end_snapshots: dict[str, dict[str, Any] | None] | None = None,
    offline_workers: set[str] | frozenset[str] | None = None,
    worker_outage_epochs: dict[str, float] | None = None,
    worker_outage_intervals: dict[str, list[tuple[float, float | None]]] | None = None,
    t0_workload_count: int = 0,
) -> None:
    """Wait concurrently for final Prometheus scrapes, then collect, print, and save the MultiKueue report."""
    collect_and_report_multikueue_metrics(
        federation,
        start_epoch=replay_result.start_epoch,
        end_epoch=replay_result.end_epoch,
        workload_namespace=mk_bundle.management.primary_workload_namespace,
        queueing_strategy=mk_bundle.topology.queueing_strategy,
        jobset_count=replay_result.submitted_count + t0_workload_count,
        total_pods=replay_result.total_pods,
        json_out=str(args.metrics_json_out or ""),
        end_snapshots=end_snapshots,
        cached_snapshots=cached_snapshots,
        offline_workers=offline_workers or (),
        worker_outage_epochs=worker_outage_epochs,
        worker_outage_intervals=worker_outage_intervals,
        worker_target_cls=WorkerTarget,
        collect_fn=collect_multikueue_metrics,
        compute_fn=compute_multikueue_report,
        print_fn=print_multikueue_report,
    )


def _restore_simulated_outage_workers(
    federation: MultiKueueFederation,
    offline_workers: set[str],
) -> None:
    """Scale any worker left at replicas=0 back to 1 before leaving chambers running (--no-cleanup)."""
    to_restore = [w for w in sorted(offline_workers) if w in federation.workers]
    if not to_restore:
        return
    restored: list[str] = []
    for w_name in to_restore:
        w_mgr = federation.workers[w_name]
        try:
            proc = w_mgr.host_kubectl(
                ["-n", w_mgr.chamber_namespace, "scale", "deployment/kwok-kube-apiserver", "--replicas=1"],
                check=False,
                timeout=30.0,
            )
            if proc.returncode != 0:
                detail = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()
                print(
                    f"WARNING: could not restore {w_mgr.chamber_namespace}/deployment/kwok-kube-apiserver "
                    f"to 1 replica: {detail}",
                    file=sys.stderr,
                    flush=True,
                )
                continue
            restored.append(w_name)
        except Exception as exc:
            print(
                f"WARNING: could not restore {w_mgr.chamber_namespace}/deployment/kwok-kube-apiserver to 1 replica: {exc}",
                file=sys.stderr,
                flush=True,
            )
    if restored:
        print(
            f"==> Scaled simulated-outage worker(s) {', '.join(restored)} back to 1 replica before exit (--no-cleanup).",
            flush=True,
        )


def _execute_run(
    args: argparse.Namespace,
    plan: _RunPlan,
    *,
    raw_argv: list[str] | None = None,
) -> int:
    """Deploy the federation, replay the scenario, report metrics, and tear the chambers down."""
    if str(args.scrape_output_dir or "").strip():
        resolve_scraper_binary(args.scraper_bin)

    if plan.auto_scrape_planned_sec is not None:
        print(
            f"==> Prometheus scrape interval: {args.scrape_interval} (auto-selected: the MultiKueue replay is "
            f"planned to last {plan.auto_scrape_planned_sec:.0f}s, which is at most {SHORT_RUN_MAX_PLANNED_SEC:.0f}s; "
            "pass --scrape-interval to override)",
            flush=True,
        )

    mk_bundle = plan.mk_bundle
    configs = plan.controller_configs
    federation = create_multikueue_federation(
        mk_bundle.topology,
        scrape_interval=args.scrape_interval,
        registry_memory_limit=args.registry_memory_limit,
        resource_profile=args.resource_profile,
        kueue_image=args.kueue_image,
        kueue_build_dir=args.kueue_build_dir,
        manager_chamber_kwargs=configs[MANAGEMENT_CLUSTER_KEY].chamber_kwargs(),
        worker_chamber_kwargs={w: configs[w].chamber_kwargs() for w in mk_bundle.worker_order},
    )
    cached_snapshots: dict[str, dict[str, Any] | None] = {}
    end_snapshots: dict[str, dict[str, Any] | None] = {}
    offline_workers: set[str] = set()
    unreachable_workers: set[str] = set()
    worker_outage_epochs: dict[str, float] = {}
    worker_outage_intervals: dict[str, list[tuple[float, float | None]]] = {}

    # Convert SIGTERM/SIGHUP outside the replay loop into SystemExit(128+sig) so finally blocks run
    # cleanly and exit codes match standard POSIX signal conventions (143 for SIGTERM, 129 for SIGHUP).
    with termination_signal_handlers():
        with managed_multikueue_chambers(
            federation,
            skip_deploy=args.skip_chamber_deploy,
            should_cleanup=not args.no_cleanup,
            worker_initial_nodes={w: mk_bundle.workers[w].bundle.nodes for w in mk_bundle.worker_order},
        ):
            try:
                if args.skip_chamber_deploy and (
                    str(getattr(args, "kueue_build_dir", "") or "").strip()
                    or str(getattr(args, "kueue_image", "") or "").strip()
                ):
                    _hot_swap_reused_chambers_kueue_image(args, federation)

                t0_state: FederationT0State | None = None
                scrapers: list[ClusterScraper] = []
                replay_started = False
                try:
                    t0_state = setup_and_activate_federation(
                        federation,
                        mk_bundle,
                        skip_deploy=args.skip_chamber_deploy,
                    )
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
                        t0_state=t0_state,
                        worker_outage_epochs=worker_outage_epochs,
                        worker_outage_intervals=worker_outage_intervals,
                        unreachable_workers=unreachable_workers,
                        speedup=args.speedup,
                    )
                    if args.metrics_report and not replay_result.interrupted:
                        # Capture live end_epoch snapshots immediately before waiting for trailing scrapes.
                        end_snapshots = _capture_end_snapshots(
                            federation,
                            eval_epoch=replay_result.end_epoch,
                            offline_workers=offline_workers,
                            unreachable_workers=unreachable_workers,
                        )
                finally:
                    try:
                        if t0_state is not None:
                            try:
                                restore_pod_complete_stages(federation, t0_state)
                            except Exception as exc:
                                print(
                                    f"WARNING: could not release t0 holds / restore stages: {exc}",
                                    file=sys.stderr,
                                    flush=True,
                                )
                    finally:
                        if scrapers:
                            stop_cluster_scrapers(scrapers, settle_sec=1.5 if replay_started else 0.0)
                            print(f"==> Stopped and flushed {len(scrapers)} cluster-scraper instance(s).", flush=True)

                if scrapers and not replay_result.interrupted:
                    check_scraper_exit_codes(scrapers)

                if args.metrics_report and not replay_result.interrupted:
                    t0_wls, _t0_pods = _count_t0_workloads_and_pods(mk_bundle, t0_state)
                    _report_metrics(
                        args,
                        federation,
                        mk_bundle,
                        replay_result,
                        cached_snapshots,
                        end_snapshots=end_snapshots,
                        offline_workers=offline_workers | unreachable_workers,
                        worker_outage_epochs=worker_outage_epochs,
                        worker_outage_intervals=worker_outage_intervals,
                        t0_workload_count=t0_wls,
                    )
            finally:
                if args.no_cleanup and offline_workers:
                    _restore_simulated_outage_workers(federation, offline_workers)

    if args.no_cleanup:
        address_args = _chamber_address_args(args, raw_argv=raw_argv)
        topo = federation.topology
        namespaces = [topo.manager_namespace, *(w.chamber_namespace for w in topo.workers)]
        print(f"\nMultiKueue chambers left running (--no-cleanup): {', '.join(namespaces)}")
        print("  Note: background port-forwards stopped on exit; restart port-forwarding before running kubectl.")
        print(f"  export KUBECONFIG={federation.manager.kubeconfig_path}  # management cluster")
        print(
            f"  make port-forward NAMESPACE={topo.manager_namespace} "
            f"LOCAL_APISERVER_PORT={topo.manager_apiserver_port}"
        )
        print(
            f"  make port-forward-prometheus NAMESPACE={topo.manager_namespace} "
            f"LOCAL_PROMETHEUS_PORT={topo.manager_prometheus_port}"
        )
        for w_spec, w_mgr in federation.ordered_workers:
            print(
                f"  Worker '{w_spec.cluster_name}': KUBECONFIG={w_mgr.kubeconfig_path} | "
                f"make port-forward NAMESPACE={w_spec.chamber_namespace} "
                f"LOCAL_APISERVER_PORT={w_spec.apiserver_port} | "
                f"make port-forward-prometheus NAMESPACE={w_spec.chamber_namespace} "
                f"LOCAL_PROMETHEUS_PORT={w_spec.prometheus_port}"
            )
        print(
            "To tear down every chamber    : python3 deploy/scripts/testrunner.py --cleanup "
            f"{args.scenario_dir} --namespace-prefix {address_args['namespace_prefix']} "
            f"--base-port {address_args['base_port']}"
        )
    return replay_result.exit_code


def run_multikueue_testrunner(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
    *,
    raw_argv: list[str] | None = None,
) -> int:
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
            return cleanup_multikueue_chambers(args, raw_argv=raw_argv)
        plan = _plan_run(args, parser, raw_argv=raw_argv)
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
    return _execute_run(args, plan, raw_argv=raw_argv)
