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
from chamber.multikueue import MultiKueueTopology, MultiKueueWorkerSpec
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


def is_multikueue_scenario_dir(scenario_dir: Path | str) -> bool:
    """Return True when `scenario_dir` contains a MultiKueue federation (`management/infra.json` + worker dirs)."""
    root = Path(scenario_dir)
    if not (root / "management" / "infra.json").is_file():
        return False
    return any(
        child.is_dir() and child.name != "management" and (child / "infra.json").is_file()
        for child in root.iterdir()
    )


@dataclass
class InitialMultiKueueWorkloadLink:
    """Pairs one t0 MultiKueue Workload on management with its running counterpart on a worker."""

    manager_iwl: InitialWorkloadPodGroup
    worker_cluster_name: str
    worker_iwl: InitialWorkloadPodGroup | None = None
    origin: str = "multikueue"


@dataclass
class MultiKueueWorkerBundle:
    """Loaded trace bundle and chamber placement parameters for one MultiKueue worker."""

    cluster_name: str
    secret_name: str
    chamber_namespace: str
    bundle: ScenarioBundle
    worker_spec: MultiKueueWorkerSpec
    multikueue_initial_workload_keys: set[tuple[str, str]] = field(default_factory=set)
    local_initial_workloads: list[InitialWorkloadPodGroup] = field(default_factory=list)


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

    @property
    def total_worker_nodes(self) -> int:
        return sum(len(self.workers[w].bundle.nodes) for w in self.worker_order)

    @property
    def total_initial_multikueue_workloads(self) -> int:
        return len(self.initial_links)

    @property
    def total_initial_worker_local_workloads(self) -> int:
        return sum(len(self.workers[w].local_initial_workloads) for w in self.worker_order)

    @property
    def total_scheduled_workflows(self) -> int:
        return len(self.management.scheduled_workflows) + sum(
            len(self.workers[w].bundle.scheduled_workflows) for w in self.worker_order
        )


def _discover_cluster_dirs(scenario_dir: Path) -> tuple[Path, list[tuple[str, Path, str]]]:
    """Return `(manager_dir, [(cluster_name, worker_dir, secret_name), ...])` in deterministic order."""
    resolved = scenario_dir.resolve()
    mgr_dir = resolved / "management"
    if not (mgr_dir / "infra.json").is_file():
        raise ValueError(f"MultiKueue scenario directory '{resolved}' is missing 'management/infra.json'.")

    worker_dirs_by_name: dict[str, Path] = {}
    for child in sorted(resolved.iterdir(), key=lambda p: p.name):
        if child.is_dir() and child.name != "management" and (child / "infra.json").is_file():
            c_name = validate_dns_label(child.name, f"MultiKueue worker directory '{child.name}'")
            worker_dirs_by_name[c_name] = child
    if not worker_dirs_by_name:
        raise ValueError(
            f"MultiKueue scenario directory '{resolved}' must contain at least one worker subdirectory with infra.json."
        )

    # Read MultiKueueCluster definitions from management/infra.json so secret names & ordering match exact manifests.
    secret_by_cluster: dict[str, str] = {}
    ordered_from_mgr: list[str] = []
    for ev in load_jsonl_events(mgr_dir / "infra.json"):
        pl = ev.get("payload") or {}
        if not isinstance(pl, dict) or pl.get("kind") != "MultiKueueCluster":
            continue
        c_name = str((pl.get("metadata") or {}).get("name") or "").strip()
        if not c_name:
            continue
        c_clean = validate_dns_label(c_name, "MultiKueueCluster metadata.name")
        if c_clean not in ordered_from_mgr:
            ordered_from_mgr.append(c_clean)
        kc_blk = ((pl.get("spec") or {}).get("clusterSource") or {}).get("kubeConfig") or {}
        loc = str(kc_blk.get("location") or "").strip()
        if loc:
            secret_by_cluster[c_clean] = validate_dns_label(
                loc, f"MultiKueueCluster '{c_clean}' kubeConfig.location"
            )

    missing_worker_dirs = [c for c in ordered_from_mgr if c not in worker_dirs_by_name]
    if missing_worker_dirs:
        raise ValueError(
            f"management/infra.json references MultiKueueCluster(s) {missing_worker_dirs} without matching "
            f"worker subdirectories in '{resolved}'."
        )

    ordered_names = list(ordered_from_mgr)
    for c_name in sorted(worker_dirs_by_name):
        if c_name not in ordered_names:
            ordered_names.append(c_name)

    workers_out: list[tuple[str, Path, str]] = []
    for c_name in ordered_names:
        sec_name = secret_by_cluster.get(c_name) or validate_dns_label(
            f"multikueue-{c_name}-kubeconfig", f"worker '{c_name}' secret name"
        )
        workers_out.append((c_name, worker_dirs_by_name[c_name], sec_name))
    return mgr_dir, workers_out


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


def _match_initial_links(
    mgmt_bundle: ScenarioBundle,
    worker_bundles: dict[str, ScenarioBundle],
    worker_order: list[str],
    default_origin: str,
) -> tuple[list[InitialMultiKueueWorkloadLink], dict[str, set[tuple[str, str]]]]:
    """Link each management t0 workload to its corresponding worker t0 workload."""
    links: list[InitialMultiKueueWorkloadLink] = []
    handled_worker_keys: dict[str, set[tuple[str, str]]] = {w: set() for w in worker_order}

    worker_by_prebuilt: dict[tuple[str, str, str], InitialWorkloadPodGroup] = {}
    worker_by_owner: dict[tuple[str, str, str, str], InitialWorkloadPodGroup] = {}
    for w_name in worker_order:
        wb = worker_bundles[w_name]
        for w_iwl in wb.initial_workloads:
            pb_name = w_iwl.prebuilt_workload_name or w_iwl.workload_name
            if pb_name:
                worker_by_prebuilt[(w_name, w_iwl.namespace, pb_name)] = w_iwl
            if w_iwl.owner_name:
                worker_by_owner[(w_name, w_iwl.namespace, w_iwl.owner_kind, w_iwl.owner_name)] = w_iwl

    for m_idx, m_iwl in enumerate(mgmt_bundle.initial_workloads):
        target_worker = m_iwl.assigned_cluster_name
        matched_w_iwl: InitialWorkloadPodGroup | None = None

        if target_worker and target_worker in worker_bundles:
            if m_iwl.workload_name:
                matched_w_iwl = worker_by_prebuilt.get((target_worker, m_iwl.namespace, m_iwl.workload_name))
            if matched_w_iwl is None and m_iwl.owner_name:
                matched_w_iwl = worker_by_owner.get(
                    (target_worker, m_iwl.namespace, m_iwl.owner_kind, m_iwl.owner_name)
                )
        else:
            for w_name in worker_order:
                cand_w = None
                if m_iwl.workload_name:
                    cand_w = worker_by_prebuilt.get((w_name, m_iwl.namespace, m_iwl.workload_name))
                if cand_w is None and m_iwl.owner_name:
                    cand_w = worker_by_owner.get((w_name, m_iwl.namespace, m_iwl.owner_kind, m_iwl.owner_name))
                if cand_w is not None and (
                    cand_w.multi_kueue_origin or len(worker_order) == 1 or m_iwl.owner_name
                ):
                    target_worker = w_name
                    matched_w_iwl = cand_w
                    break

        if not target_worker or target_worker not in worker_bundles:
            target_worker = worker_order[m_idx % len(worker_order)]

        if matched_w_iwl is not None:
            handled_worker_keys[target_worker].add((matched_w_iwl.namespace, matched_w_iwl.workload_name))

        eff_origin = (
            (matched_w_iwl.multi_kueue_origin if matched_w_iwl else "")
            or m_iwl.multi_kueue_origin
            or default_origin
        )
        links.append(
            InitialMultiKueueWorkloadLink(
                manager_iwl=m_iwl,
                worker_cluster_name=target_worker,
                worker_iwl=matched_w_iwl,
                origin=eff_origin,
            )
        )

    return links, handled_worker_keys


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
    resolved_dir = scenario_dir.resolve()
    mgr_dir, worker_entries = _discover_cluster_dirs(resolved_dir)

    all_first_epochs = [
        ep
        for ep in (_scan_dir_first_epoch(mgr_dir), *(_scan_dir_first_epoch(wd) for _, wd, _ in worker_entries))
        if ep is not None
    ]
    global_t0_epoch = min(all_first_epochs) if all_first_epochs else 0.0

    common_kwargs: dict[str, Any] = {
        "speedup": speedup,
        "min_pod_duration_sec": min_pod_duration_sec,
        "infinite_pod_duration_sec": infinite_pod_duration_sec,
        "default_exec_sec": default_exec_sec,
        "initial_window_sec": initial_window_sec,
        "skip_initial_offset": skip_initial_offset,
        "pause_image_override": pause_image_override,
        "override_workload_namespace": override_workload_namespace,
        "override_queueing_strategy": override_queueing_strategy,
        "override_cq_fair_sharing_preemption": override_cq_fair_sharing_preemption,
        "infra_pods_namespace": infra_pods_namespace,
        "interrupted_duration_multiplier": interrupted_duration_multiplier,
        "interrupted_duration_override": interrupted_duration_override,
        "missing_duration_policy": missing_duration_policy,
        "preserve_multikueue": True,
        "global_t0_epoch_override": global_t0_epoch if all_first_epochs else None,
    }

    mgr_bundle = load_scenario_bundle(mgr_dir, **common_kwargs)
    wrk_bundles: dict[str, ScenarioBundle] = {
        c_name: load_scenario_bundle(w_dir, **common_kwargs)
        for c_name, w_dir, _ in worker_entries
    }

    # Align effective_start_epoch globally across manager and all workers when skip_initial_offset=True.
    if skip_initial_offset:
        post_t0_eff_candidates: list[float] = []
        for b_chk in (mgr_bundle, *wrk_bundles.values()):
            if (
                b_chk.scheduled_workflows
                or b_chk.scheduled_infra_events
                or b_chk.scheduled_workflow_updates
                or b_chk.scheduled_workflow_deletions
            ):
                post_t0_eff_candidates.append(b_chk.effective_start_epoch)
        global_eff_start = min(post_t0_eff_candidates) if post_t0_eff_candidates else mgr_bundle.t0_epoch
        if abs(mgr_bundle.effective_start_epoch - global_eff_start) > 1e-6:
            mgr_bundle = load_scenario_bundle(
                mgr_dir,
                **{**common_kwargs, "global_effective_start_override": global_eff_start},
            )
        for c_name, w_dir, _ in worker_entries:
            wb = wrk_bundles[c_name]
            if abs(wb.effective_start_epoch - global_eff_start) > 1e-6:
                wrk_bundles[c_name] = load_scenario_bundle(
                    w_dir,
                    **{**common_kwargs, "global_effective_start_override": global_eff_start},
                )
    else:
        global_eff_start = mgr_bundle.t0_epoch

    clean_prefix = validate_dns_label(namespace_prefix, "namespace prefix")
    mgr_ns = validate_dns_label(f"{clean_prefix}-mgr", "manager namespace")
    mgr_prom_port = compute_prometheus_port(base_port, base_prometheus_port)
    mgr_reg_port = compute_registry_port(base_port, base_registry_port)

    worker_specs: list[MultiKueueWorkerSpec] = []
    worker_bundle_map: dict[str, MultiKueueWorkerBundle] = {}
    worker_order = [c_name for c_name, _, _ in worker_entries]

    mgr_origin = "multikueue"
    if mgr_bundle.kueue_configuration and mgr_bundle.kueue_configuration.multikueue_raw:
        raw_orig = str(mgr_bundle.kueue_configuration.multikueue_raw.get("origin") or "").strip()
        if raw_orig:
            mgr_origin = raw_orig

    initial_links, handled_worker_keys = _match_initial_links(
        mgr_bundle, wrk_bundles, worker_order, default_origin=mgr_origin
    )

    for idx, (c_name, _w_dir, sec_name) in enumerate(worker_entries, start=1):
        wb = wrk_bundles[c_name]
        w_ns = validate_dns_label(f"{clean_prefix}-{c_name}", f"worker '{c_name}' chamber namespace")
        w_api_port = int(base_port) + idx
        w_prom_port = compute_prometheus_port(w_api_port, mgr_prom_port + idx)
        w_reg_port = compute_registry_port(w_api_port, mgr_reg_port + idx)
        if not (NODEPORT_MIN <= w_reg_port <= NODEPORT_MAX):
            raise ValueError(
                f"Worker '{c_name}' registry port {w_reg_port} falls outside {NODEPORT_MIN}..{NODEPORT_MAX}; adjust --base-port."
            )
        n_cnt, n_cpu, n_mem, n_pods = _summarize_worker_node_geometry(wb.nodes)
        w_spec = MultiKueueWorkerSpec(
            cluster_name=c_name,
            chamber_namespace=w_ns,
            apiserver_port=w_api_port,
            prometheus_port=w_prom_port,
            registry_port=w_reg_port,
            secret_name=sec_name,
            node_count=n_cnt,
            node_cpu=n_cpu,
            node_memory_gb=n_mem,
            node_pods=n_pods,
        )
        worker_specs.append(w_spec)
        h_keys = handled_worker_keys.get(c_name, set())
        local_iwls = [
            iwl
            for iwl in wb.initial_workloads
            if (iwl.namespace, iwl.workload_name) not in h_keys
        ]
        worker_bundle_map[c_name] = MultiKueueWorkerBundle(
            cluster_name=c_name,
            secret_name=sec_name,
            chamber_namespace=w_ns,
            bundle=wb,
            worker_spec=w_spec,
            multikueue_initial_workload_keys=h_keys,
            local_initial_workloads=local_iwls,
        )

    ac_names = sorted(mgr_bundle.admission_checks.keys())
    mk_cfg_names = sorted(mgr_bundle.multikueue_configs.keys())
    primary_cq = mgr_bundle.cluster_queue_names[0] if mgr_bundle.cluster_queue_names else "default-cq"
    primary_lq = "default-lq"
    for doc in mgr_bundle.prereq_and_queue_docs:
        if doc.get("kind") == "LocalQueue":
            primary_lq = str((doc.get("metadata") or {}).get("name") or primary_lq)
            break

    topology = MultiKueueTopology(
        manager_namespace=mgr_ns,
        manager_apiserver_port=int(base_port),
        manager_prometheus_port=mgr_prom_port,
        manager_registry_port=mgr_reg_port,
        workers=worker_specs,
        workload_namespace=mgr_bundle.primary_workload_namespace,
        resource_flavor_name=DEFAULT_FLAVOR_NAME,
        cluster_queue_name=primary_cq,
        local_queue_name=primary_lq,
        admission_check_name=ac_names[0] if ac_names else DEFAULT_MULTIKUEUE_ADMISSION_CHECK_NAME,
        multikueue_config_name=mk_cfg_names[0] if mk_cfg_names else DEFAULT_MULTIKUEUE_CONFIG_NAME,
        queueing_strategy=mgr_bundle.queueing_strategy,
    )

    global_t_end = max(
        [mgr_bundle.t_end_epoch, *(b.t_end_epoch for b in wrk_bundles.values())],
        default=global_t0_epoch,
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
        global_t_end_epoch=global_t_end,
    )
