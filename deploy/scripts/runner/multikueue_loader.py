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

"""Loader for MultiKueue multi-cluster scenarios (1 management + N worker subdirectories)."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field, replace as dc_replace
import hashlib
import json
import math
from pathlib import Path
import sys
from typing import Any

from chamber.constants import (
    DEFAULT_APISERVER_PORT,
    DEFAULT_FALLBACK_EXEC_SEC,
    DEFAULT_FLAVOR_NAME,
    DEFAULT_INFRA_PODS_NAMESPACE,
    DEFAULT_MULTIKUEUE_ADMISSION_CHECK_NAME,
    DEFAULT_MULTIKUEUE_CONFIG_NAME,
    DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX,
    DEFAULT_MULTIKUEUE_ORIGIN,
    validate_dns_label,
    validate_dns_subdomain,
)
from chamber.multikueue import RESERVED_WORKER_CLUSTER_NAMES, MultiKueueTopology, MultiKueueWorkerSpec
from chamber.parsers import (
    compute_prometheus_port,
    compute_registry_port,
    parse_k8s_quantity,
    sanitize_k8s_name,
)
from chamber.scenario import InterruptedDurationOverride
from chamber.yaml_utils import load_jsonl_events
from runner.loader import (
    DEFAULT_INFINITE_POD_DURATION_SEC,
    InitialWorkloadPodGroup,
    PreloadedScenarioInputs,
    ScenarioBundle,
    load_scenario_bundle,
    preload_scenario_inputs,
)
from runner.validation import MULTIKUEUE_CONTROLLER_NAME

# Cluster key (and scenario subdirectory name) of the MultiKueue management cluster.
MANAGEMENT_CLUSTER_KEY = "management"


def is_multikueue_scenario_dir(scenario_dir: Path | str) -> bool:
    """Return True when `scenario_dir` contains a MultiKueue federation (`management/infra.json` + worker dirs)."""
    root = Path(scenario_dir)
    if not (root / MANAGEMENT_CLUSTER_KEY / "infra.json").is_file():
        return False
    return any(
        child.is_dir()
        and not child.name.startswith(".")
        and child.name != MANAGEMENT_CLUSTER_KEY
        and (child / "infra.json").is_file()
        for child in root.iterdir()
    )


def ensure_multikueue_cluster_kubeconfig(
    doc: dict[str, Any],
    secret_name: str,
    *,
    force_secret_name: bool = False,
) -> dict[str, Any]:
    """Ensure a `MultiKueueCluster` manifest specifies `spec.clusterSource.kubeConfig` pointing to `secret_name`.

    `cluster-scraper` strips `MultiKueueCluster.spec` (which may hold a kubeconfig path or custom secret name)
    so scraped traces are credential-free. Synthesizing `locationType: Secret` with the chamber's worker
    kubeconfig Secret name makes live-scraped traces round-trip cleanly into kueue-optimizer chambers.
    Always strips `spec.clusterSource.clusterProfileRef` to satisfy Kueue's `ExactlyOneOf` CEL rule.
    When `force_secret_name=True`, always rewrites `location` to `secret_name` so `t0` and post-`t0`
    updates stay aligned with the single Secret created in the management chamber.
    """
    if not isinstance(doc, dict) or doc.get("kind") != "MultiKueueCluster" or not secret_name:
        return doc
    spec = doc.get("spec")
    if not isinstance(spec, dict):
        spec = {}
        doc["spec"] = spec
    cs = spec.get("clusterSource")
    if not isinstance(cs, dict):
        cs = {}
        spec["clusterSource"] = cs
    cs.pop("clusterProfileRef", None)
    kc = cs.get("kubeConfig")
    if (
        force_secret_name
        or not isinstance(kc, dict)
        or kc.get("locationType") != "Secret"
        or not str(kc.get("location") or "").strip()
    ):
        cs["kubeConfig"] = {"locationType": "Secret", "location": secret_name}
    return doc


def _default_worker_secret_name(cluster_name: str) -> str:
    """Return a valid <= 63-char DNS-label Secret name for a worker cluster."""
    candidate = f"multikueue-{cluster_name}-kubeconfig"
    if len(candidate) <= 63 and "." not in candidate:
        return validate_dns_label(candidate, f"worker '{cluster_name}' secret name")
    digest = hashlib.sha256(cluster_name.encode("utf-8")).hexdigest()[:8]
    short_base = sanitize_k8s_name(cluster_name, max_len=44)
    return validate_dns_label(f"mk-{short_base}-{digest}-kc", f"worker '{cluster_name}' secret name")


def _manager_chamber_namespace(prefix: str) -> str:
    """Return a valid <= 63-char DNS-label chamber namespace for the management cluster."""
    raw = f"{prefix}-mgr"
    if len(raw) <= 63:
        return validate_dns_label(raw, "manager namespace")
    digest = hashlib.sha256(prefix.encode("utf-8")).hexdigest()[:8]
    # Reserve `-<8-char-digest>-mgr` (13 chars) -> max 50 chars for truncated prefix.
    short_p = sanitize_k8s_name(prefix, max_len=63 - 1 - len(digest) - 4)
    return validate_dns_label(f"{short_p}-{digest}-mgr", "manager namespace")


def _worker_chamber_namespace(prefix: str, cluster_name: str) -> str:
    """Return a valid <= 63-char DNS-label chamber namespace for `cluster_name`."""
    raw = f"{prefix}-{cluster_name}"
    if len(raw) <= 63 and "." not in raw:
        return validate_dns_label(raw, f"worker '{cluster_name}' chamber namespace")
    if len(prefix) > 52:
        # `len(prefix) > 52` leaves < 1 char for cluster_name alongside `-<c>-<8-char-digest>`.
        # Hash `(prefix, cluster_name)` and shorten `prefix` so the result is always <= 63 chars.
        digest = hashlib.sha256(f"{prefix}/{cluster_name}".encode("utf-8")).hexdigest()[:8]
        eff_prefix = sanitize_k8s_name(prefix, max_len=40)
    else:
        digest = hashlib.sha256(cluster_name.encode("utf-8")).hexdigest()[:8]
        eff_prefix = prefix
    max_cluster_part = max(1, 63 - len(eff_prefix) - 1 - 1 - len(digest))
    short_c = sanitize_k8s_name(cluster_name, max_len=max_cluster_part)
    return validate_dns_label(f"{eff_prefix}-{short_c}-{digest}", f"worker '{cluster_name}' chamber namespace")


def _validate_tcp_port(port: int, desc: str) -> int:
    if not (1 <= port <= 65535):
        raise ValueError(f"{desc} must be within 1..65535 (got {port}).")
    return port


@dataclass(frozen=True)
class ChamberAddress:
    """Where one cluster of a MultiKueue scenario lives: trace directory, host namespace, and localhost ports."""

    cluster_key: str  # MANAGEMENT_CLUSTER_KEY or the worker cluster name
    directory: Path
    chamber_namespace: str
    apiserver_port: int
    prometheus_port: int
    registry_port: int
    secret_name: str = ""  # management-side kubeconfig Secret name (workers only)


@dataclass
class InitialMultiKueueWorkloadLink:
    """Pairs one t0 MultiKueue Workload on management with its running counterpart on a worker."""

    manager_iwl: InitialWorkloadPodGroup
    worker_cluster_name: str
    worker_iwl: InitialWorkloadPodGroup | None = None
    origin: str = DEFAULT_MULTIKUEUE_ORIGIN

    @property
    def source_iwl(self) -> InitialWorkloadPodGroup:
        """The record describing the pods as they run on the worker (falls back to the management record)."""
        return self.worker_iwl or self.manager_iwl


@dataclass
class MultiKueueWorkerBundle:
    """Loaded trace bundle and chamber placement parameters for one MultiKueue worker."""

    cluster_name: str
    bundle: ScenarioBundle
    worker_spec: MultiKueueWorkerSpec
    # t0 Kueue workloads that exist only on this worker (not dispatched by the management cluster).
    local_initial_workloads: list[InitialWorkloadPodGroup] = field(default_factory=list)

    @property
    def secret_name(self) -> str:
        return self.worker_spec.secret_name


@dataclass
class MultiKueueScenarioBundle:
    """Unified aligned scenario bundle for 1 management chamber + N worker chambers."""

    scenario_dir: Path
    management: ScenarioBundle
    workers: dict[str, MultiKueueWorkerBundle]
    worker_order: list[str]
    topology: MultiKueueTopology
    initial_links: list[InitialMultiKueueWorkloadLink] = field(default_factory=list)
    global_t0_epoch: float = 0.0
    global_effective_start_epoch: float = 0.0
    global_t_end_epoch: float = 0.0

    def cluster_bundles(self) -> list[tuple[str, ScenarioBundle]]:
        """`(cluster_key, bundle)` for management followed by every worker in deterministic order."""
        return [(MANAGEMENT_CLUSTER_KEY, self.management)] + [
            (w_name, self.workers[w_name].bundle) for w_name in self.worker_order
        ]

    @property
    def total_initial_worker_local_workloads(self) -> int:
        return sum(len(self.workers[w].local_initial_workloads) for w in self.worker_order)

    @property
    def total_scheduled_workflows(self) -> int:
        return sum(len(b.scheduled_workflows) for _key, b in self.cluster_bundles())

    @property
    def total_scheduled_workflow_updates(self) -> int:
        return sum(len(b.scheduled_workflow_updates) for _key, b in self.cluster_bundles())


def _iter_multikueue_cluster_infra_events(infra_path: Path) -> Iterator[dict[str, Any]]:
    """Stream only `MultiKueueCluster` events from `infra.json` without loading the entire file into memory."""
    with infra_path.open("r", encoding="utf-8") as fh:
        checked_first = False
        for line in fh:
            stripped = line.strip()
            if not stripped:
                continue
            if not checked_first:
                checked_first = True
                if stripped.startswith("["):
                    for ev in load_jsonl_events(infra_path):
                        if isinstance(ev, dict):
                            pl = ev.get("payload")
                            if isinstance(pl, dict) and pl.get("kind") == "MultiKueueCluster":
                                yield ev
                    return
            if "MultiKueueCluster" not in stripped:
                continue
            ev = json.loads(stripped)
            if isinstance(ev, dict):
                yield ev


def _discover_cluster_dirs(
    scenario_dir: Path,
    *,
    mgr_infra_events: list[dict[str, Any]] | None = None,
) -> tuple[Path, list[tuple[str, Path, str]]]:
    """Return `(manager_dir, [(cluster_name, worker_dir, secret_name), ...])` in deterministic order."""
    resolved = scenario_dir.resolve()
    mgr_dir = resolved / MANAGEMENT_CLUSTER_KEY
    if not (mgr_dir / "infra.json").is_file():
        raise ValueError(f"MultiKueue scenario directory '{resolved}' is missing 'management/infra.json'.")

    worker_dirs_by_name: dict[str, Path] = {}
    for child in sorted(resolved.iterdir(), key=lambda p: p.name):
        if (
            child.is_dir()
            and not child.name.startswith(".")
            and child.name != MANAGEMENT_CLUSTER_KEY
            and (child / "infra.json").is_file()
        ):
            c_name = validate_dns_subdomain(child.name, f"MultiKueue worker directory '{child.name}'")
            if c_name in RESERVED_WORKER_CLUSTER_NAMES:
                raise ValueError(
                    f"MultiKueue worker directory '{child.name}' uses a name reserved for the management cluster."
                )
            worker_dirs_by_name[c_name] = child
    if not worker_dirs_by_name:
        raise ValueError(
            f"MultiKueue scenario directory '{resolved}' must contain at least one worker subdirectory with infra.json."
        )

    # Read MultiKueueCluster definitions from management/infra.json so secret names & ordering match exact manifests.
    secret_by_cluster: dict[str, str] = {}
    ordered_names: list[str] = []
    events = (
        mgr_infra_events
        if mgr_infra_events is not None
        else _iter_multikueue_cluster_infra_events(mgr_dir / "infra.json")
    )
    for ev in events:
        if str(ev.get("eventType") or "") == "Deleted":
            continue
        pl = ev.get("payload") or {}
        if not isinstance(pl, dict) or pl.get("kind") != "MultiKueueCluster":
            continue
        raw_name = str((pl.get("metadata") or {}).get("name") or "").strip()
        if not raw_name:
            continue
        c_name = validate_dns_subdomain(raw_name, "MultiKueueCluster metadata.name")
        if c_name not in ordered_names:
            ordered_names.append(c_name)
        kc_blk = ((pl.get("spec") or {}).get("clusterSource") or {}).get("kubeConfig") or {}
        loc_type = str(kc_blk.get("locationType") or "").strip()
        loc = str(kc_blk.get("location") or "").strip()
        if loc and loc_type in ("", "Secret"):
            secret_by_cluster[c_name] = validate_dns_subdomain(
                loc, f"MultiKueueCluster '{c_name}' kubeConfig.location"
            )

    missing_worker_dirs = [c for c in ordered_names if c not in worker_dirs_by_name]
    if missing_worker_dirs:
        raise ValueError(
            f"management/infra.json references MultiKueueCluster(s) {missing_worker_dirs} without matching "
            f"worker subdirectories in '{resolved}'."
        )
    ordered_names.extend(c for c in sorted(worker_dirs_by_name) if c not in ordered_names)

    return mgr_dir, [
        (
            c_name,
            worker_dirs_by_name[c_name],
            secret_by_cluster.get(c_name) or _default_worker_secret_name(c_name),
        )
        for c_name in ordered_names
    ]


def plan_multikueue_chambers(
    scenario_dir: Path | str,
    *,
    namespace_prefix: str = DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX,
    base_port: int = DEFAULT_APISERVER_PORT,
    base_prometheus_port: int | None = None,
    base_registry_port: int | None = None,
    mgr_infra_events: list[dict[str, Any]] | None = None,
) -> list[ChamberAddress]:
    """Derive chamber namespaces and ports for management (first) and every worker of a scenario directory.

    Reads only directory names and `MultiKueueCluster` definitions, so chamber teardown never depends on the
    rest of the scenario still being loadable.
    """
    mgr_dir, worker_entries = _discover_cluster_dirs(Path(scenario_dir), mgr_infra_events=mgr_infra_events)
    prefix = validate_dns_label(namespace_prefix, "namespace prefix")
    mgr_ns = _manager_chamber_namespace(prefix)
    mgr_api_port = _validate_tcp_port(int(base_port), "--base-port")
    mgr_prom_port = _validate_tcp_port(
        compute_prometheus_port(mgr_api_port, base_prometheus_port), "manager prometheus port"
    )
    mgr_reg_port = compute_registry_port(mgr_api_port, base_registry_port)

    seen_ports: dict[int, str] = {}

    def _claim_port(port: int, owner: str) -> None:
        if port in seen_ports:
            raise ValueError(
                f"Port collision across MultiKueue federation: port {port} is assigned to both "
                f"'{seen_ports[port]}' and '{owner}'. Adjust --base-port / --base-prometheus-port / --base-registry-port."
            )
        seen_ports[port] = owner

    _claim_port(mgr_api_port, f"{mgr_ns} apiserver")
    _claim_port(mgr_prom_port, f"{mgr_ns} prometheus")
    _claim_port(mgr_reg_port, f"{mgr_ns} registry")

    seen_ns: set[str] = {mgr_ns}
    addresses = [
        ChamberAddress(
            cluster_key=MANAGEMENT_CLUSTER_KEY,
            directory=mgr_dir,
            chamber_namespace=mgr_ns,
            apiserver_port=mgr_api_port,
            prometheus_port=mgr_prom_port,
            registry_port=mgr_reg_port,
        )
    ]
    for idx, (c_name, w_dir, secret_name) in enumerate(worker_entries, start=1):
        w_ns = _worker_chamber_namespace(prefix, c_name)
        if w_ns in seen_ns:
            raise ValueError(f"Duplicate chamber namespace across federation: '{w_ns}'")
        seen_ns.add(w_ns)
        w_api_port = _validate_tcp_port(mgr_api_port + idx, f"worker '{c_name}' API server port")
        w_prom_port = _validate_tcp_port(
            compute_prometheus_port(w_api_port, mgr_prom_port + idx), f"worker '{c_name}' prometheus port"
        )
        w_reg_port = compute_registry_port(w_api_port, mgr_reg_port + idx)
        _claim_port(w_api_port, f"{w_ns} apiserver")
        _claim_port(w_prom_port, f"{w_ns} prometheus")
        _claim_port(w_reg_port, f"{w_ns} registry")
        addresses.append(
            ChamberAddress(
                cluster_key=c_name,
                directory=w_dir,
                chamber_namespace=w_ns,
                apiserver_port=w_api_port,
                prometheus_port=w_prom_port,
                registry_port=w_reg_port,
                secret_name=secret_name,
            )
        )
    return addresses


def _summarize_worker_node_geometry(nodes: list[dict[str, Any]]) -> tuple[int, int, int, int]:
    """Derive representative `(node_count, node_cpu, node_memory_gb, node_pods)` for display."""
    if not nodes:
        return 1, 4, 16, 110
    cpus: list[int] = []
    mems: list[int] = []
    pods_l: list[int] = []
    for nd in nodes:
        st = (nd.get("status") or {}) if isinstance(nd, dict) else {}
        alloc = st.get("allocatable") or st.get("capacity") or {}
        cpus.append(max(1, int(math.ceil(parse_k8s_quantity(alloc.get("cpu", "4"), "cpu")))))
        mems.append(max(1, int(math.ceil(parse_k8s_quantity(alloc.get("memory", "16Gi"), "memory")))))
        pods_l.append(max(1, int(round(parse_k8s_quantity(alloc.get("pods", "110"), "pods")))))
    return len(nodes), max(cpus), max(mems), max(pods_l)


def _earliest_post_t0_epoch(bundle: ScenarioBundle) -> float | None:
    """Return the earliest scheduled post-t0 event epoch (anchored to `bundle.t0_epoch`), or None."""
    offsets: list[float] = []
    for ev_list in (
        bundle.scheduled_workflows,
        bundle.scheduled_infra_events,
        bundle.scheduled_workflow_updates,
        bundle.scheduled_workflow_deletions,
    ):
        if ev_list:
            offsets.append(min(max(0.0, float(ev.raw_offset_from_t0_sec)) for ev in ev_list))
    if not offsets:
        return None
    return bundle.t0_epoch + min(offsets)


def _is_synthetic_t0_workload_name(name: str) -> bool:
    """True when `name` is a loader-synthesized `t0pg-*` placeholder rather than a real Kueue Workload name."""
    return name.startswith("t0pg-")


def _cq_has_multikueue_admission_check(cq_doc: dict[str, Any], mk_ac_names: set[str]) -> bool:
    spec = cq_doc.get("spec") or {}
    raw_ac = spec.get("admissionChecks") or []
    if any(str(name) in mk_ac_names for name in raw_ac):
        return True
    for key in ("admissionChecksStrategy", "admissionCheckStrategy"):
        acs = spec.get(key)
        if isinstance(acs, dict):
            for entry in acs.get("admissionChecks") or []:
                if isinstance(entry, dict) and str(entry.get("name") or "") in mk_ac_names:
                    return True
    return False


def _merge_chunked_iwls(chunks: list[InitialWorkloadPodGroup]) -> InitialWorkloadPodGroup:
    """Combine chunked `InitialWorkloadPodGroup` entries of one logical workload into a single link record."""
    if len(chunks) == 1:
        return chunks[0]
    ordered = sorted(chunks, key=lambda c: c.chunk_index)
    primary = ordered[0]
    merged_pods = [p for c in ordered for p in c.pods]
    return dc_replace(primary, pods=merged_pods)


def _match_initial_links(
    mgmt_bundle: ScenarioBundle,
    worker_bundles: dict[str, ScenarioBundle],
    worker_order: list[str],
    default_origin: str,
) -> tuple[list[InitialMultiKueueWorkloadLink], dict[str, set[tuple[str, str]]]]:
    """Link each MultiKueue management t0 workload to its worker counterpart.

    Returns `(links, linked_worker_workload_keys_by_worker)`. Handles chunked (>8-PodSet) workloads
    without dropping earlier chunks or emitting duplicate links, prefers exact `scraped_workload_name`
    / `prebuilt_workload_name` matches across all workers before falling back to owner matching, and
    avoids linking management-local or unrelated worker-local workloads.
    """
    by_workload: dict[tuple[str, str, str], list[InitialWorkloadPodGroup]] = {}
    by_origin_uid: dict[tuple[str, str, str], list[InitialWorkloadPodGroup]] = {}
    by_owner: dict[tuple[str, str, str, str], list[InitialWorkloadPodGroup]] = {}
    for w_name in worker_order:
        for w_iwl in worker_bundles[w_name].initial_workloads:
            # Never index synthetic `t0pg-*` names in unchecked `by_workload` — only real
            # prebuilt/scraped Workload names (or non-synthetic custom workload names) belong here.
            real_wl_candidates = (
                w_iwl.prebuilt_workload_name,
                w_iwl.scraped_workload_name,
                "" if _is_synthetic_t0_workload_name(w_iwl.workload_name) else w_iwl.workload_name,
            )
            for wl_candidate in real_wl_candidates:
                if wl_candidate:
                    bucket = by_workload.setdefault((w_name, w_iwl.namespace, wl_candidate), [])
                    if w_iwl not in bucket:
                        bucket.append(w_iwl)
            if w_iwl.multi_kueue_origin_uid:
                u_bucket = by_origin_uid.setdefault((w_name, w_iwl.namespace, w_iwl.multi_kueue_origin_uid), [])
                if w_iwl not in u_bucket:
                    u_bucket.append(w_iwl)
            if w_iwl.owner_name:
                o_bucket = by_owner.setdefault((w_name, w_iwl.namespace, w_iwl.owner_kind, w_iwl.owner_name), [])
                if w_iwl not in o_bucket:
                    o_bucket.append(w_iwl)

    def _find_exact_chunks(w_name: str, m_iwl: InitialWorkloadPodGroup) -> list[InitialWorkloadPodGroup]:
        exact_keys = (
            m_iwl.scraped_workload_name,
            "" if _is_synthetic_t0_workload_name(m_iwl.workload_name) else m_iwl.workload_name,
        )
        for wl_key in exact_keys:
            if wl_key:
                found = by_workload.get((w_name, m_iwl.namespace, wl_key))
                if found:
                    return found
        if m_iwl.multi_kueue_origin_uid:
            found_uid = by_origin_uid.get((w_name, m_iwl.namespace, m_iwl.multi_kueue_origin_uid))
            if found_uid:
                return found_uid
        return []

    def _find_owner_chunks(
        w_name: str,
        m_iwl: InitialWorkloadPodGroup,
        *,
        require_mk_marker_for_owner_match: bool,
    ) -> list[InitialWorkloadPodGroup]:
        if m_iwl.owner_name:
            found = by_owner.get((w_name, m_iwl.namespace, m_iwl.owner_kind, m_iwl.owner_name))
            if found:
                if not require_mk_marker_for_owner_match:
                    return found
                mk_only = [
                    c
                    for c in found
                    if c.multi_kueue_origin or c.prebuilt_workload_name or c.multi_kueue_origin_uid
                ]
                if mk_only:
                    return mk_only
        return []

    mk_ac_names = {
        name
        for name, doc in mgmt_bundle.admission_checks.items()
        if str(((doc.get("spec") or {}).get("controllerName")) or "") == MULTIKUEUE_CONTROLLER_NAME
    }
    mk_cq_names = {
        str((doc.get("metadata") or {}).get("name") or "")
        for doc in mgmt_bundle.prereq_and_queue_docs
        if doc.get("kind") == "ClusterQueue" and _cq_has_multikueue_admission_check(doc, mk_ac_names)
    }

    # Group management chunks belonging to the same logical t0 workload so we emit one link per workload.
    grouped_mgmt: list[list[InitialWorkloadPodGroup]] = []
    mgmt_group_idx: dict[tuple[str, str, str, str], int] = {}
    for m_iwl in mgmt_bundle.initial_workloads:
        if m_iwl.chunk_count > 1:
            g_key = (m_iwl.namespace, m_iwl.owner_kind, m_iwl.owner_name, m_iwl.scraped_workload_name)
            if g_key in mgmt_group_idx:
                grouped_mgmt[mgmt_group_idx[g_key]].append(m_iwl)
            else:
                mgmt_group_idx[g_key] = len(grouped_mgmt)
                grouped_mgmt.append([m_iwl])
        else:
            grouped_mgmt.append([m_iwl])

    links: list[InitialMultiKueueWorkloadLink] = []
    linked_keys: dict[str, set[tuple[str, str]]] = {w: set() for w in worker_order}
    rr_idx = 0
    for m_chunks in grouped_mgmt:
        m_iwl = _merge_chunked_iwls(m_chunks)
        raw_assigned = m_iwl.assigned_cluster_name
        # Evaluate MultiKueue eligibility BEFORE scanning workers so management-local t0 workloads
        # (targeting a non-MultiKueue ClusterQueue with no MultiKueue metadata) never steal same-named
        # worker-local workloads.
        is_mk_managed = bool(
            raw_assigned
            or m_iwl.multi_kueue_origin
            or m_iwl.multi_kueue_origin_uid
            or m_iwl.prebuilt_workload_name
            or (m_iwl.cluster_queue_name and m_iwl.cluster_queue_name in mk_cq_names)
            or str(((m_iwl.raw_parent_manifest or {}).get("spec") or {}).get("managedBy") or "")
            == MULTIKUEUE_CONTROLLER_NAME
        )
        if not is_mk_managed:
            continue

        target_worker = raw_assigned if raw_assigned in worker_bundles else ""
        matched_chunks: list[InitialWorkloadPodGroup] = []
        if raw_assigned and not target_worker:
            print(
                f"WARNING: Management t0 workload '{m_iwl.namespace}/{m_iwl.owner_name or m_iwl.workload_name}' "
                f"references unknown assignedClusterName '{raw_assigned}' (available workers: {worker_order}).",
                file=sys.stderr,
                flush=True,
            )
        if target_worker:
            matched_chunks = _find_exact_chunks(target_worker, m_iwl) or _find_owner_chunks(
                target_worker, m_iwl, require_mk_marker_for_owner_match=False
            )
        else:
            # Pass 1: try exact Workload name / origin-UID match across ALL workers first.
            for w_name in worker_order:
                cands = _find_exact_chunks(w_name, m_iwl)
                if cands:
                    target_worker, matched_chunks = w_name, cands
                    break
            # Pass 2: fall back to owner matching across workers (requiring MultiKueue markers when >1 worker).
            if not target_worker:
                for w_name in worker_order:
                    cands = _find_owner_chunks(
                        w_name,
                        m_iwl,
                        require_mk_marker_for_owner_match=(len(worker_order) > 1),
                    )
                    if cands:
                        target_worker, matched_chunks = w_name, cands
                        break

        if not target_worker:
            target_worker = worker_order[rr_idx % len(worker_order)]
            rr_idx += 1

        matched = _merge_chunked_iwls(matched_chunks) if matched_chunks else None
        for mc in matched_chunks:
            linked_keys[target_worker].add((mc.namespace, mc.workload_name))
        links.append(
            InitialMultiKueueWorkloadLink(
                manager_iwl=m_iwl,
                worker_cluster_name=target_worker,
                worker_iwl=matched,
                origin=(matched.multi_kueue_origin if matched else "") or m_iwl.multi_kueue_origin or default_origin,
            )
        )
    return links, linked_keys


def load_multikueue_scenario_bundle(
    scenario_dir: Path,
    *,
    namespace_prefix: str = DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX,
    base_port: int = DEFAULT_APISERVER_PORT,
    base_prometheus_port: int | None = None,
    base_registry_port: int | None = None,
    speedup: float = 1.0,
    min_pod_duration_sec: float = 0.1,
    infinite_pod_duration_sec: float = DEFAULT_INFINITE_POD_DURATION_SEC,
    default_exec_sec: float = DEFAULT_FALLBACK_EXEC_SEC,
    initial_window_sec: float = 1.0,
    skip_initial_offset: bool = True,
    pause_image_override: str | None = None,
    override_workload_namespace: str | None = None,
    override_queueing_strategy: str | None = None,
    override_cq_fair_sharing_preemption: bool = False,
    infra_pods_namespace: str = DEFAULT_INFRA_PODS_NAMESPACE,
    interrupted_duration_multiplier: float | None = None,
    interrupted_duration_override: str | float | dict[str, Any] | InterruptedDurationOverride | None = None,
    missing_duration_policy: str = "impute",
) -> MultiKueueScenarioBundle:
    """Load and synchronize 1 management chamber + N worker chambers from a MultiKueue scenario directory."""
    resolved_dir = Path(scenario_dir).resolve()
    mgr_dir = resolved_dir / MANAGEMENT_CLUSTER_KEY
    if not (mgr_dir / "infra.json").is_file():
        raise ValueError(f"MultiKueue scenario directory '{resolved_dir}' is missing 'management/infra.json'.")

    # Parse every cluster's JSONL trace files once from disk and reuse across discovery,
    # global t0 alignment, and any effective-start convergence pass.
    mgr_preloaded = preload_scenario_inputs(mgr_dir)
    addresses = plan_multikueue_chambers(
        resolved_dir,
        namespace_prefix=namespace_prefix,
        base_port=base_port,
        base_prometheus_port=base_prometheus_port,
        base_registry_port=base_registry_port,
        mgr_infra_events=mgr_preloaded.infra_events,
    )
    mgr_addr, worker_addrs = addresses[0], addresses[1:]
    worker_order = [a.cluster_key for a in worker_addrs]
    secret_by_worker = {a.cluster_key: a.secret_name for a in worker_addrs}

    preloaded: dict[str, PreloadedScenarioInputs] = {MANAGEMENT_CLUSTER_KEY: mgr_preloaded}
    for addr in worker_addrs:
        preloaded[addr.cluster_key] = preload_scenario_inputs(addr.directory)

    first_epochs = [pre.first_epoch for pre in preloaded.values() if pre.first_epoch is not None]
    global_t0_override: float | None = min(first_epochs) if first_epochs else None

    def _load(addr: ChamberAddress, **extra: Any) -> ScenarioBundle:
        return load_scenario_bundle(
            addr.directory,
            speedup=speedup,
            min_pod_duration_sec=min_pod_duration_sec,
            infinite_pod_duration_sec=infinite_pod_duration_sec,
            default_exec_sec=default_exec_sec,
            initial_window_sec=initial_window_sec,
            skip_initial_offset=skip_initial_offset,
            pause_image_override=pause_image_override,
            override_workload_namespace=override_workload_namespace,
            override_queueing_strategy=override_queueing_strategy,
            override_cq_fair_sharing_preemption=override_cq_fair_sharing_preemption,
            infra_pods_namespace=infra_pods_namespace,
            interrupted_duration_multiplier=interrupted_duration_multiplier,
            interrupted_duration_override=interrupted_duration_override,
            missing_duration_policy=missing_duration_policy,
            preserve_multikueue=True,
            global_t0_epoch_override=global_t0_override,
            is_multikueue_worker=(addr.cluster_key != MANAGEMENT_CLUSTER_KEY),
            preloaded_inputs=preloaded[addr.cluster_key],
            **extra,
        )

    bundles: dict[str, ScenarioBundle] = {a.cluster_key: _load(a) for a in addresses}
    global_t0_epoch = (
        global_t0_override
        if global_t0_override is not None
        else min((b.t0_epoch for b in bundles.values()), default=0.0)
    )

    # Every chamber must jump over the same idle prefix. Converge iteratively using each bundle's
    # actual earliest scheduled post-t0 event (rather than its pinned `effective_start_epoch`) so
    # reloading a cluster that reveals an earlier post-t0 arrival re-anchors every chamber.
    global_eff_start = bundles[MANAGEMENT_CLUSTER_KEY].t0_epoch
    if skip_initial_offset:
        for _pass in range(3):
            eff_candidates = [
                earliest
                for b in bundles.values()
                if (earliest := _earliest_post_t0_epoch(b)) is not None
            ]
            target_eff_start = max(global_t0_epoch, min(eff_candidates)) if eff_candidates else global_t0_epoch
            reloaded_any = False
            for addr in addresses:
                if abs(bundles[addr.cluster_key].effective_start_epoch - target_eff_start) > 1e-6:
                    bundles[addr.cluster_key] = _load(addr, global_effective_start_override=target_eff_start)
                    reloaded_any = True
            global_eff_start = target_eff_start
            if not reloaded_any:
                break

    mgr_bundle = bundles[MANAGEMENT_CLUSTER_KEY]
    # Synthesize credential-free MultiKueueCluster kubeConfig Secret references onto t0 and post-t0 docs,
    # forcing location = secret_by_worker[name] so t0 and post-t0 updates always match the created Secret.
    for mkc_name, mkc_doc in mgr_bundle.multikueue_clusters.items():
        if mkc_name in secret_by_worker:
            ensure_multikueue_cluster_kubeconfig(mkc_doc, secret_by_worker[mkc_name], force_secret_name=True)
    for doc in mgr_bundle.prereq_and_queue_docs:
        if doc.get("kind") == "MultiKueueCluster":
            mkc_name = str((doc.get("metadata") or {}).get("name") or "")
            if mkc_name in secret_by_worker:
                ensure_multikueue_cluster_kubeconfig(doc, secret_by_worker[mkc_name], force_secret_name=True)
    for ie in mgr_bundle.scheduled_infra_events:
        if ie.object_kind == "MultiKueueCluster" and ie.manifest and ie.name in secret_by_worker:
            ensure_multikueue_cluster_kubeconfig(ie.manifest, secret_by_worker[ie.name], force_secret_name=True)

    wrk_bundles = {w_name: bundles[w_name] for w_name in worker_order}

    mk_raw_cfg = mgr_bundle.kueue_configuration.multikueue_raw if mgr_bundle.kueue_configuration else None
    mgr_origin = str((mk_raw_cfg or {}).get("origin") or "").strip() or DEFAULT_MULTIKUEUE_ORIGIN
    initial_links, linked_worker_keys = _match_initial_links(
        mgr_bundle, wrk_bundles, worker_order, default_origin=mgr_origin
    )

    worker_specs: list[MultiKueueWorkerSpec] = []
    worker_bundle_map: dict[str, MultiKueueWorkerBundle] = {}
    for addr in worker_addrs:
        wb = wrk_bundles[addr.cluster_key]
        n_cnt, n_cpu, n_mem, n_pods = _summarize_worker_node_geometry(wb.nodes)
        w_spec = MultiKueueWorkerSpec(
            cluster_name=addr.cluster_key,
            chamber_namespace=addr.chamber_namespace,
            apiserver_port=addr.apiserver_port,
            prometheus_port=addr.prometheus_port,
            registry_port=addr.registry_port,
            secret_name=addr.secret_name,
            node_count=n_cnt,
            node_cpu=n_cpu,
            node_memory_gb=n_mem,
            node_pods=n_pods,
        )
        worker_specs.append(w_spec)
        linked = linked_worker_keys[addr.cluster_key]
        local_iwls: list[InitialWorkloadPodGroup] = []
        for iwl in wb.initial_workloads:
            if (iwl.namespace, iwl.workload_name) in linked:
                continue
            if iwl.multi_kueue_origin or iwl.prebuilt_workload_name or iwl.multi_kueue_origin_uid:
                # Never bootstrap an unlinked MultiKueue-originated worker copy as a worker-local
                # PodGroup (for example after a hash-salt mismatch between clusters).
                print(
                    f"WARNING: Worker '{addr.cluster_key}' t0 workload "
                    f"'{iwl.namespace}/{iwl.owner_name or iwl.workload_name}' carries MultiKueue metadata "
                    f"(origin={iwl.multi_kueue_origin!r}, prebuilt={iwl.prebuilt_workload_name!r}, "
                    f"origin_uid={iwl.multi_kueue_origin_uid!r}) but "
                    "matched no management t0 workload; skipping local bootstrap to avoid duplication.",
                    file=sys.stderr,
                    flush=True,
                )
                continue
            local_iwls.append(iwl)
        worker_bundle_map[addr.cluster_key] = MultiKueueWorkerBundle(
            cluster_name=addr.cluster_key,
            bundle=wb,
            worker_spec=w_spec,
            local_initial_workloads=local_iwls,
        )

    primary_lq = next(
        (
            str((doc.get("metadata") or {}).get("name") or "")
            for doc in mgr_bundle.prereq_and_queue_docs
            if doc.get("kind") == "LocalQueue"
            and str((doc.get("metadata") or {}).get("namespace") or "default")
            == mgr_bundle.primary_workload_namespace
        ),
        "",
    ) or next(
        (
            str((doc.get("metadata") or {}).get("name") or "")
            for doc in mgr_bundle.prereq_and_queue_docs
            if doc.get("kind") == "LocalQueue"
        ),
        "",
    )
    primary_rf = next(
        (
            str((doc.get("metadata") or {}).get("name") or "")
            for doc in mgr_bundle.prereq_and_queue_docs
            if doc.get("kind") == "ResourceFlavor" and (doc.get("metadata") or {}).get("name")
        ),
        "",
    )
    mk_ac_candidates = [
        name
        for name, doc in mgr_bundle.admission_checks.items()
        if str(((doc.get("spec") or {}).get("controllerName")) or "") == MULTIKUEUE_CONTROLLER_NAME
    ]
    topology = MultiKueueTopology(
        manager_namespace=mgr_addr.chamber_namespace,
        manager_apiserver_port=mgr_addr.apiserver_port,
        manager_prometheus_port=mgr_addr.prometheus_port,
        manager_registry_port=mgr_addr.registry_port,
        workers=worker_specs,
        workload_namespace=mgr_bundle.primary_workload_namespace,
        resource_flavor_name=primary_rf or DEFAULT_FLAVOR_NAME,
        cluster_queue_name=mgr_bundle.cluster_queue_names[0] if mgr_bundle.cluster_queue_names else "default-cq",
        local_queue_name=primary_lq or "default-lq",
        admission_check_name=min(mk_ac_candidates, default=DEFAULT_MULTIKUEUE_ADMISSION_CHECK_NAME),
        multikueue_config_name=min(mgr_bundle.multikueue_configs, default=DEFAULT_MULTIKUEUE_CONFIG_NAME),
        queueing_strategy=mgr_bundle.queueing_strategy,
        registry_port_explicit=(base_registry_port is not None),
    )

    return MultiKueueScenarioBundle(
        scenario_dir=resolved_dir,
        management=mgr_bundle,
        workers=worker_bundle_map,
        worker_order=worker_order,
        topology=topology,
        initial_links=initial_links,
        global_t0_epoch=global_t0_epoch,
        global_effective_start_epoch=global_eff_start,
        global_t_end_epoch=max((b.t_end_epoch for b in bundles.values()), default=global_t0_epoch),
    )
