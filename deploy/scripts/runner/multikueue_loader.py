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

from dataclasses import dataclass, field
import math
from pathlib import Path
from typing import Any

from chamber.constants import (
    DEFAULT_APISERVER_PORT,
    DEFAULT_FALLBACK_EXEC_SEC,
    DEFAULT_FLAVOR_NAME,
    DEFAULT_INFRA_PODS_NAMESPACE,
    DEFAULT_MULTIKUEUE_ADMISSION_CHECK_NAME,
    DEFAULT_MULTIKUEUE_CONFIG_NAME,
    DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX,
    NODEPORT_MAX,
    NODEPORT_MIN,
    validate_dns_label,
)
from chamber.manifests import DEFAULT_MULTIKUEUE_ORIGIN
from chamber.multikueue import RESERVED_WORKER_CLUSTER_NAMES, MultiKueueTopology, MultiKueueWorkerSpec
from chamber.parsers import (
    compute_prometheus_port,
    compute_registry_port,
    parse_k8s_quantity,
    parse_rfc3339_epoch,
)
from chamber.scenario import InterruptedDurationOverride, index_execution_times
from chamber.yaml_utils import load_jsonl_events
from runner.loader import (
    DEFAULT_INFINITE_POD_DURATION_SEC,
    InitialWorkloadPodGroup,
    ScenarioBundle,
    load_scenario_bundle,
)

# Cluster key (and scenario subdirectory name) of the MultiKueue management cluster.
MANAGEMENT_CLUSTER_KEY = "management"


def is_multikueue_scenario_dir(scenario_dir: Path | str) -> bool:
    """Return True when `scenario_dir` contains a MultiKueue federation (`management/infra.json` + worker dirs)."""
    root = Path(scenario_dir)
    if not (root / MANAGEMENT_CLUSTER_KEY / "infra.json").is_file():
        return False
    return any(
        child.is_dir() and child.name != MANAGEMENT_CLUSTER_KEY and (child / "infra.json").is_file()
        for child in root.iterdir()
    )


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


def _discover_cluster_dirs(scenario_dir: Path) -> tuple[Path, list[tuple[str, Path, str]]]:
    """Return `(manager_dir, [(cluster_name, worker_dir, secret_name), ...])` in deterministic order."""
    resolved = scenario_dir.resolve()
    mgr_dir = resolved / MANAGEMENT_CLUSTER_KEY
    if not (mgr_dir / "infra.json").is_file():
        raise ValueError(f"MultiKueue scenario directory '{resolved}' is missing 'management/infra.json'.")

    worker_dirs_by_name: dict[str, Path] = {}
    for child in sorted(resolved.iterdir(), key=lambda p: p.name):
        if child.is_dir() and child.name != MANAGEMENT_CLUSTER_KEY and (child / "infra.json").is_file():
            c_name = validate_dns_label(child.name, f"MultiKueue worker directory '{child.name}'")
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
    for ev in load_jsonl_events(mgr_dir / "infra.json"):
        pl = ev.get("payload") or {}
        if not isinstance(pl, dict) or pl.get("kind") != "MultiKueueCluster":
            continue
        raw_name = str((pl.get("metadata") or {}).get("name") or "").strip()
        if not raw_name:
            continue
        c_name = validate_dns_label(raw_name, "MultiKueueCluster metadata.name")
        if c_name not in ordered_names:
            ordered_names.append(c_name)
        kc_blk = ((pl.get("spec") or {}).get("clusterSource") or {}).get("kubeConfig") or {}
        loc = str(kc_blk.get("location") or "").strip()
        if loc:
            secret_by_cluster[c_name] = validate_dns_label(loc, f"MultiKueueCluster '{c_name}' kubeConfig.location")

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
            secret_by_cluster.get(c_name)
            or validate_dns_label(f"multikueue-{c_name}-kubeconfig", f"worker '{c_name}' secret name"),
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
) -> list[ChamberAddress]:
    """Derive chamber namespaces and ports for management (first) and every worker of a scenario directory.

    Reads only directory names and `MultiKueueCluster` definitions, so chamber teardown never depends on the
    rest of the scenario still being loadable.
    """
    mgr_dir, worker_entries = _discover_cluster_dirs(Path(scenario_dir))
    prefix = validate_dns_label(namespace_prefix, "namespace prefix")
    mgr_prom_port = compute_prometheus_port(base_port, base_prometheus_port)
    mgr_reg_port = compute_registry_port(base_port, base_registry_port)
    addresses = [
        ChamberAddress(
            cluster_key=MANAGEMENT_CLUSTER_KEY,
            directory=mgr_dir,
            chamber_namespace=validate_dns_label(f"{prefix}-mgr", "manager namespace"),
            apiserver_port=int(base_port),
            prometheus_port=mgr_prom_port,
            registry_port=mgr_reg_port,
        )
    ]
    for idx, (c_name, w_dir, secret_name) in enumerate(worker_entries, start=1):
        w_api_port = int(base_port) + idx
        w_reg_port = compute_registry_port(w_api_port, mgr_reg_port + idx)
        if not (NODEPORT_MIN <= w_reg_port <= NODEPORT_MAX):
            raise ValueError(
                f"Worker '{c_name}' registry port {w_reg_port} falls outside {NODEPORT_MIN}..{NODEPORT_MAX}; "
                "adjust --base-port."
            )
        addresses.append(
            ChamberAddress(
                cluster_key=c_name,
                directory=w_dir,
                chamber_namespace=validate_dns_label(f"{prefix}-{c_name}", f"worker '{c_name}' chamber namespace"),
                apiserver_port=w_api_port,
                prometheus_port=compute_prometheus_port(w_api_port, mgr_prom_port + idx),
                registry_port=w_reg_port,
                secret_name=secret_name,
            )
        )
    return addresses


def _scan_dir_first_epoch(cluster_dir: Path) -> float | None:
    epochs: list[float] = []
    for fname in ("infra.json", "workflows.json"):
        fpath = cluster_dir / fname
        if fpath.is_file():
            for ev in load_jsonl_events(fpath):
                ep = parse_rfc3339_epoch(ev.get("timestamp"))
                if ep is not None:
                    epochs.append(ep)
    ex_file = cluster_dir / "execution-time.json"
    if ex_file.is_file():
        idx = index_execution_times(ex_file, missing_ok=True)
        if idx.first_event_epoch is not None:
            epochs.append(idx.first_event_epoch)
    return min(epochs) if epochs else None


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


def _has_post_t0_events(bundle: ScenarioBundle) -> bool:
    return bool(
        bundle.scheduled_workflows
        or bundle.scheduled_infra_events
        or bundle.scheduled_workflow_updates
        or bundle.scheduled_workflow_deletions
    )


def _match_initial_links(
    mgmt_bundle: ScenarioBundle,
    worker_bundles: dict[str, ScenarioBundle],
    worker_order: list[str],
    default_origin: str,
) -> tuple[list[InitialMultiKueueWorkloadLink], dict[str, set[tuple[str, str]]]]:
    """Link each management t0 workload to its worker counterpart.

    Returns `(links, linked_worker_workload_keys_by_worker)`. A management workload whose trace names no
    assigned cluster and matches no worker workload is placed round-robin across workers.
    """
    by_workload: dict[tuple[str, str, str], InitialWorkloadPodGroup] = {}
    by_owner: dict[tuple[str, str, str, str], InitialWorkloadPodGroup] = {}
    for w_name in worker_order:
        for w_iwl in worker_bundles[w_name].initial_workloads:
            wl_name = w_iwl.prebuilt_workload_name or w_iwl.workload_name
            if wl_name:
                by_workload[(w_name, w_iwl.namespace, wl_name)] = w_iwl
            if w_iwl.owner_name:
                by_owner[(w_name, w_iwl.namespace, w_iwl.owner_kind, w_iwl.owner_name)] = w_iwl

    def _find(w_name: str, m_iwl: InitialWorkloadPodGroup) -> InitialWorkloadPodGroup | None:
        found = by_workload.get((w_name, m_iwl.namespace, m_iwl.workload_name)) if m_iwl.workload_name else None
        if found is None and m_iwl.owner_name:
            found = by_owner.get((w_name, m_iwl.namespace, m_iwl.owner_kind, m_iwl.owner_name))
        return found

    links: list[InitialMultiKueueWorkloadLink] = []
    linked_keys: dict[str, set[tuple[str, str]]] = {w: set() for w in worker_order}
    for m_idx, m_iwl in enumerate(mgmt_bundle.initial_workloads):
        target_worker = m_iwl.assigned_cluster_name if m_iwl.assigned_cluster_name in worker_bundles else ""
        matched: InitialWorkloadPodGroup | None = None
        if target_worker:
            matched = _find(target_worker, m_iwl)
        else:
            for w_name in worker_order:
                cand = _find(w_name, m_iwl)
                if cand is not None and (cand.multi_kueue_origin or len(worker_order) == 1 or m_iwl.owner_name):
                    target_worker, matched = w_name, cand
                    break
        if not target_worker:
            target_worker = worker_order[m_idx % len(worker_order)]
        if matched is not None:
            linked_keys[target_worker].add((matched.namespace, matched.workload_name))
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
    addresses = plan_multikueue_chambers(
        resolved_dir,
        namespace_prefix=namespace_prefix,
        base_port=base_port,
        base_prometheus_port=base_prometheus_port,
        base_registry_port=base_registry_port,
    )
    mgr_addr, worker_addrs = addresses[0], addresses[1:]
    worker_order = [a.cluster_key for a in worker_addrs]

    first_epochs = [ep for ep in (_scan_dir_first_epoch(a.directory) for a in addresses) if ep is not None]
    global_t0_epoch = min(first_epochs) if first_epochs else 0.0

    def _load(cluster_dir: Path, **extra: Any) -> ScenarioBundle:
        return load_scenario_bundle(
            cluster_dir,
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
            global_t0_epoch_override=global_t0_epoch if first_epochs else None,
            **extra,
        )

    bundles: dict[str, ScenarioBundle] = {a.cluster_key: _load(a.directory) for a in addresses}

    # Every chamber must jump over the same idle prefix, so re-load any cluster whose own first post-t0
    # event is later than the earliest one across the federation.
    global_eff_start = bundles[MANAGEMENT_CLUSTER_KEY].t0_epoch
    if skip_initial_offset:
        eff_candidates = [b.effective_start_epoch for b in bundles.values() if _has_post_t0_events(b)]
        if eff_candidates:
            global_eff_start = min(eff_candidates)
        for addr in addresses:
            if abs(bundles[addr.cluster_key].effective_start_epoch - global_eff_start) > 1e-6:
                bundles[addr.cluster_key] = _load(addr.directory, global_effective_start_override=global_eff_start)

    mgr_bundle = bundles[MANAGEMENT_CLUSTER_KEY]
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
        worker_bundle_map[addr.cluster_key] = MultiKueueWorkerBundle(
            cluster_name=addr.cluster_key,
            bundle=wb,
            worker_spec=w_spec,
            local_initial_workloads=[
                iwl for iwl in wb.initial_workloads if (iwl.namespace, iwl.workload_name) not in linked
            ],
        )

    primary_lq = next(
        (
            str((doc.get("metadata") or {}).get("name") or "")
            for doc in mgr_bundle.prereq_and_queue_docs
            if doc.get("kind") == "LocalQueue"
        ),
        "",
    )
    topology = MultiKueueTopology(
        manager_namespace=mgr_addr.chamber_namespace,
        manager_apiserver_port=mgr_addr.apiserver_port,
        manager_prometheus_port=mgr_addr.prometheus_port,
        manager_registry_port=mgr_addr.registry_port,
        workers=worker_specs,
        workload_namespace=mgr_bundle.primary_workload_namespace,
        resource_flavor_name=DEFAULT_FLAVOR_NAME,
        cluster_queue_name=mgr_bundle.cluster_queue_names[0] if mgr_bundle.cluster_queue_names else "default-cq",
        local_queue_name=primary_lq or "default-lq",
        admission_check_name=min(mgr_bundle.admission_checks, default=DEFAULT_MULTIKUEUE_ADMISSION_CHECK_NAME),
        multikueue_config_name=min(mgr_bundle.multikueue_configs, default=DEFAULT_MULTIKUEUE_CONFIG_NAME),
        queueing_strategy=mgr_bundle.queueing_strategy,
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
