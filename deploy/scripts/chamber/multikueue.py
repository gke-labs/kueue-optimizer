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

"""MultiKueue multi-chamber topology, provisioning, federation wiring, and live status helpers."""

from __future__ import annotations

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass, field
import json
from pathlib import Path
import subprocess
import sys
import time
from typing import Any

from chamber.constants import (
    CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS,
    DEFAULT_APISERVER_PORT,
    DEFAULT_FLAVOR_NAME,
    DEFAULT_MULTIKUEUE_ADMISSION_CHECK_NAME,
    DEFAULT_MULTIKUEUE_CONFIG_NAME,
    DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX,
    DEFAULT_REGISTRY_MEMORY_LIMIT,
    DEFAULT_SCRAPE_INTERVAL,
    MULTIKUEUE_CRDS,
    NODEPORT_MAX,
    NODEPORT_MIN,
    REQUIRED_KWOK_CRDS,
    validate_dns_label,
)
from chamber.lifecycle import ChamberManager, ClusterStatusSnapshot, query_cluster_status
from chamber.manifests import (
    build_cluster_queue_manifest,
    build_kwok_node_manifest,
    build_local_queue_manifest,
    build_multikueue_admission_check_manifest,
    build_multikueue_cluster_manifest,
    build_multikueue_config_manifest,
    build_multikueue_kubeconfig_secret_manifest,
    build_namespace_manifest,
    build_resource_flavor_manifest,
)
from chamber.parsers import (
    compute_prometheus_port,
    compute_registry_port,
    normalize_queueing_strategy,
)


PLACEHOLDER_WORKER_KUBECONFIG_TEMPLATE = (
    "apiVersion: v1\n"
    "kind: Config\n"
    "clusters:\n"
    "- cluster:\n"
    "    certificate-authority-data: <worker-ca-cert-populated-at-runtime>\n"
    "    server: https://kwok-kube-apiserver.{chamber_namespace}.svc:6443\n"
    "  name: kwok-{chamber_namespace}\n"
    "contexts:\n"
    "- context:\n"
    "    cluster: kwok-{chamber_namespace}\n"
    "    user: kwok-{chamber_namespace}-admin\n"
    "  name: kwok-{chamber_namespace}\n"
    "current-context: kwok-{chamber_namespace}\n"
    "users:\n"
    "- name: kwok-{chamber_namespace}-admin\n"
    "  user:\n"
    "    client-certificate-data: <worker-admin-cert-populated-at-runtime>\n"
    "    client-key-data: <worker-admin-key-populated-at-runtime>\n"
)


@dataclass(frozen=True)
class MultiKueueWorkerSpec:
    """Topology & simulated node capacity definition for one MultiKueue worker chamber."""

    cluster_name: str
    chamber_namespace: str
    apiserver_port: int
    prometheus_port: int
    registry_port: int
    secret_name: str
    node_count: int = 8
    node_cpu: int = 4
    node_memory_gb: int = 16
    node_pods: int = 110

    @property
    def total_cpu(self) -> int:
        return int(self.node_count) * int(self.node_cpu)

    @property
    def total_memory_gb(self) -> int:
        return int(self.node_count) * int(self.node_memory_gb)

    @property
    def total_pods(self) -> int:
        return int(self.node_count) * int(self.node_pods)


@dataclass(frozen=True)
class MultiKueueTopology:
    """Complete specification for 1 management chamber + N connected worker chambers."""

    manager_namespace: str
    manager_apiserver_port: int
    manager_prometheus_port: int
    manager_registry_port: int
    workers: list[MultiKueueWorkerSpec]
    workload_namespace: str = "ai-lab"
    resource_flavor_name: str = DEFAULT_FLAVOR_NAME
    cluster_queue_name: str = "ai-lab-cq"
    local_queue_name: str = "ai-lab-lq"
    admission_check_name: str = DEFAULT_MULTIKUEUE_ADMISSION_CHECK_NAME
    multikueue_config_name: str = DEFAULT_MULTIKUEUE_CONFIG_NAME
    queueing_strategy: str = "StrictFIFO"

    @property
    def worker_count(self) -> int:
        return len(self.workers)

    @property
    def total_cpu(self) -> int:
        return sum(w.total_cpu for w in self.workers)

    @property
    def total_memory_gb(self) -> int:
        return sum(w.total_memory_gb for w in self.workers)

    @property
    def total_pods(self) -> int:
        return sum(w.total_pods for w in self.workers)

    @property
    def min_worker_cpu(self) -> int:
        return min((w.total_cpu for w in self.workers), default=0)

    @property
    def min_worker_memory_gb(self) -> int:
        return min((w.total_memory_gb for w in self.workers), default=0)

    @property
    def min_worker_pods(self) -> int:
        return min((w.total_pods for w in self.workers), default=0)

    @property
    def all_chamber_namespaces(self) -> list[str]:
        return [self.manager_namespace, *[w.chamber_namespace for w in self.workers]]


@dataclass
class MultiKueueFederation:
    """Runtime handles for 1 MultiKueue management chamber and N worker chambers."""

    topology: MultiKueueTopology
    manager: ChamberManager
    workers: dict[str, ChamberManager]
    worker_kubeconfigs: dict[str, str] = field(default_factory=dict)

    @property
    def ordered_workers(self) -> list[tuple[MultiKueueWorkerSpec, ChamberManager]]:
        return [(spec, self.workers[spec.cluster_name]) for spec in self.topology.workers]

    @property
    def all_managers(self) -> list[ChamberManager]:
        return [self.manager, *(self.workers[w.cluster_name] for w in self.topology.workers)]

    def close(self) -> None:
        for mgr in self.all_managers:
            try:
                mgr.close()
            except Exception:
                pass

    def cleanup_chambers(
        self,
        *,
        only_created: bool = False,
        max_workers: int | None = None,
    ) -> list[str]:
        """Tear down federation chambers concurrently; returns any cleanup error messages."""
        targets = [
            mgr
            for mgr in self.all_managers
            if not only_created or mgr.created_namespace_in_this_run
        ]
        if not targets:
            self.close()
            return []

        errors: list[str] = []
        pool_size = max(1, min(len(targets), max_workers or len(targets)))
        with ThreadPoolExecutor(max_workers=pool_size) as pool:
            futs = {pool.submit(mgr.cleanup_chamber): mgr for mgr in targets}
            for fut in as_completed(futs):
                mgr = futs[fut]
                try:
                    fut.result()
                except Exception as exc:
                    errors.append(f"{mgr.chamber_namespace}: {exc}")

        if only_created:
            self.close()
        return errors


def build_multikueue_topology(
    *,
    worker_count: int = 3,
    namespace_prefix: str = DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX,
    manager_namespace: str | None = None,
    worker_namespaces: list[str] | tuple[str, ...] | None = None,
    worker_cluster_names: list[str] | tuple[str, ...] | None = None,
    base_port: int = DEFAULT_APISERVER_PORT,
    base_prometheus_port: int | None = None,
    base_registry_port: int | None = None,
    nodes_per_worker: int = 8,
    node_cpu: int = 4,
    node_memory_gb: int = 16,
    node_pods: int = 110,
    workload_namespace: str = "ai-lab",
    resource_flavor_name: str = DEFAULT_FLAVOR_NAME,
    cluster_queue_name: str = "ai-lab-cq",
    local_queue_name: str = "ai-lab-lq",
    admission_check_name: str = DEFAULT_MULTIKUEUE_ADMISSION_CHECK_NAME,
    multikueue_config_name: str = DEFAULT_MULTIKUEUE_CONFIG_NAME,
    queueing_strategy: str = "StrictFIFO",
) -> MultiKueueTopology:
    """Build and validate a MultiKueue topology (1 management chamber + N worker chambers)."""
    if worker_count < 1:
        raise ValueError(f"worker_count must be >= 1, got {worker_count}")
    if nodes_per_worker < 1 or node_cpu < 1 or node_memory_gb < 1 or node_pods < 1:
        raise ValueError(
            "Worker node geometry must have positive nodes_per_worker, node_cpu, node_memory_gb, and node_pods."
        )

    clean_prefix = validate_dns_label(namespace_prefix, "namespace prefix")
    mgr_ns = validate_dns_label(
        manager_namespace if manager_namespace else f"{clean_prefix}-mgr",
        "manager namespace",
    )
    wl_ns = validate_dns_label(workload_namespace, "workload namespace")
    rf_name = validate_dns_label(resource_flavor_name, "resource flavor name")
    cq_name = validate_dns_label(cluster_queue_name, "cluster queue name")
    lq_name = validate_dns_label(local_queue_name, "local queue name")
    ac_name = validate_dns_label(admission_check_name, "admission check name")
    cfg_name = validate_dns_label(multikueue_config_name, "MultiKueueConfig name")
    norm_strategy = normalize_queueing_strategy(queueing_strategy)

    if worker_namespaces is not None and len(worker_namespaces) != worker_count:
        raise ValueError(
            f"Expected {worker_count} worker namespace(s), got {len(worker_namespaces)}: {list(worker_namespaces)}"
        )
    if worker_cluster_names is not None and len(worker_cluster_names) != worker_count:
        raise ValueError(
            f"Expected {worker_count} worker cluster name(s), got {len(worker_cluster_names)}: {list(worker_cluster_names)}"
        )

    mgr_prom_port = compute_prometheus_port(base_port, base_prometheus_port)
    mgr_reg_port = compute_registry_port(base_port, base_registry_port)

    pad_width = 3 if worker_count >= 100 else 2
    workers: list[MultiKueueWorkerSpec] = []
    seen_ns: set[str] = {mgr_ns}
    seen_clusters: set[str] = set()
    for idx in range(1, worker_count + 1):
        c_raw = worker_cluster_names[idx - 1] if worker_cluster_names else f"worker-{idx:0{pad_width}d}"
        c_name = validate_dns_label(c_raw, f"worker-{idx} cluster name")
        if c_name in seen_clusters:
            raise ValueError(f"Duplicate worker cluster name: '{c_name}'")
        seen_clusters.add(c_name)

        ns_raw = (
            worker_namespaces[idx - 1]
            if worker_namespaces
            else f"{clean_prefix}-worker-{idx:0{pad_width}d}"
        )
        w_ns = validate_dns_label(ns_raw, f"worker-{idx} chamber namespace")
        if w_ns in seen_ns:
            raise ValueError(f"Duplicate chamber namespace across federation: '{w_ns}'")
        seen_ns.add(w_ns)

        w_api_port = int(base_port) + idx
        w_prom_port = compute_prometheus_port(w_api_port, mgr_prom_port + idx)
        w_reg_port = compute_registry_port(w_api_port, mgr_reg_port + idx)
        if not (NODEPORT_MIN <= w_reg_port <= NODEPORT_MAX):
            raise ValueError(
                f"Worker {idx} registry port {w_reg_port} falls outside Kubernetes NodePort range "
                f"({NODEPORT_MIN}..{NODEPORT_MAX}); adjust --base-port."
            )
        sec_name = validate_dns_label(f"multikueue-{c_name}-kubeconfig", f"worker-{idx} secret name")
        workers.append(
            MultiKueueWorkerSpec(
                cluster_name=c_name,
                chamber_namespace=w_ns,
                apiserver_port=w_api_port,
                prometheus_port=w_prom_port,
                registry_port=w_reg_port,
                secret_name=sec_name,
                node_count=int(nodes_per_worker),
                node_cpu=int(node_cpu),
                node_memory_gb=int(node_memory_gb),
                node_pods=int(node_pods),
            )
        )

    return MultiKueueTopology(
        manager_namespace=mgr_ns,
        manager_apiserver_port=int(base_port),
        manager_prometheus_port=mgr_prom_port,
        manager_registry_port=mgr_reg_port,
        workers=workers,
        workload_namespace=wl_ns,
        resource_flavor_name=rf_name,
        cluster_queue_name=cq_name,
        local_queue_name=lq_name,
        admission_check_name=ac_name,
        multikueue_config_name=cfg_name,
        queueing_strategy=norm_strategy,
    )


def build_worker_chamber_manifests(
    topology: MultiKueueTopology,
    worker: MultiKueueWorkerSpec,
    *,
    enable_fair_sharing: bool = True,
    fair_sharing_weight: int | str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Build (node_docs, queue_docs) for a single MultiKueue worker chamber."""
    node_docs = [
        build_kwok_node_manifest(
            name=f"kwok-node-{i}",
            node_idx=i,
            cpu=worker.node_cpu,
            mem_gi=worker.node_memory_gb,
            pods=worker.node_pods,
            role="agent",
            use_legacy_cidr=True,
        )
        for i in range(worker.node_count)
    ]

    queue_docs: list[dict[str, Any]] = []
    if topology.workload_namespace != "default":
        queue_docs.append(
            build_namespace_manifest(
                topology.workload_namespace,
                part_of="kueue-optimizer-multikueue",
            )
        )
    queue_docs.append(build_resource_flavor_manifest(name=topology.resource_flavor_name))
    queue_docs.append(
        build_cluster_queue_manifest(
            name=topology.cluster_queue_name,
            flavor_name=topology.resource_flavor_name,
            resources=[
                {"name": "cpu", "nominalQuota": str(worker.total_cpu)},
                {"name": "memory", "nominalQuota": f"{worker.total_memory_gb}Gi"},
                {"name": "pods", "nominalQuota": str(worker.total_pods)},
            ],
            queueing_strategy=topology.queueing_strategy,
            enable_preemption=True,
            enable_fair_sharing=enable_fair_sharing,
            fair_sharing_weight=fair_sharing_weight,
        )
    )
    queue_docs.append(
        build_local_queue_manifest(
            name=topology.local_queue_name,
            namespace=topology.workload_namespace,
            cluster_queue=topology.cluster_queue_name,
        )
    )
    return node_docs, queue_docs


def build_manager_chamber_manifests(
    topology: MultiKueueTopology,
    worker_kubeconfigs: dict[str, str] | None = None,
    *,
    enable_fair_sharing: bool = True,
    fair_sharing_weight: int | str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Build (multikueue_docs, queue_docs) for the MultiKueue management chamber."""
    kconfigs = worker_kubeconfigs or {}
    multikueue_docs: list[dict[str, Any]] = []
    cluster_names: list[str] = []

    for worker in topology.workers:
        cluster_names.append(worker.cluster_name)
        kc_text = kconfigs.get(worker.cluster_name) or PLACEHOLDER_WORKER_KUBECONFIG_TEMPLATE.format(
            chamber_namespace=worker.chamber_namespace
        )
        multikueue_docs.append(
            build_multikueue_kubeconfig_secret_manifest(
                name=worker.secret_name,
                kubeconfig_yaml=kc_text,
                namespace="kueue-system",
            )
        )
        multikueue_docs.append(
            build_multikueue_cluster_manifest(
                name=worker.cluster_name,
                secret_name=worker.secret_name,
            )
        )

    multikueue_docs.append(
        build_multikueue_config_manifest(
            name=topology.multikueue_config_name,
            clusters=cluster_names,
        )
    )
    multikueue_docs.append(
        build_multikueue_admission_check_manifest(
            name=topology.admission_check_name,
            config_name=topology.multikueue_config_name,
        )
    )

    queue_docs: list[dict[str, Any]] = []
    if topology.workload_namespace != "default":
        queue_docs.append(
            build_namespace_manifest(
                topology.workload_namespace,
                part_of="kueue-optimizer-multikueue",
            )
        )
    queue_docs.append(build_resource_flavor_manifest(name=topology.resource_flavor_name))
    queue_docs.append(
        build_cluster_queue_manifest(
            name=topology.cluster_queue_name,
            flavor_name=topology.resource_flavor_name,
            resources=[
                {"name": "cpu", "nominalQuota": str(topology.total_cpu)},
                {"name": "memory", "nominalQuota": f"{topology.total_memory_gb}Gi"},
                {"name": "pods", "nominalQuota": str(topology.total_pods)},
            ],
            queueing_strategy=topology.queueing_strategy,
            enable_preemption=True,
            enable_fair_sharing=enable_fair_sharing,
            fair_sharing_weight=fair_sharing_weight,
            admission_checks=[topology.admission_check_name],
        )
    )
    queue_docs.append(
        build_local_queue_manifest(
            name=topology.local_queue_name,
            namespace=topology.workload_namespace,
            cluster_queue=topology.cluster_queue_name,
        )
    )
    return multikueue_docs, queue_docs


def create_multikueue_federation(
    topology: MultiKueueTopology,
    *,
    scrape_interval: str = DEFAULT_SCRAPE_INTERVAL,
    registry_memory_limit: str = DEFAULT_REGISTRY_MEMORY_LIMIT,
    kueue_image: str | None = None,
    kueue_build_dir: Path | str | None = None,
    manager_kueue_image: str | None = None,
    worker_kueue_image: str | None = None,
    enable_fair_sharing: bool = True,
    fair_sharing_strategies: tuple[str, ...] | list[str] | str | None = None,
    kueue_feature_gates: dict[str, bool] | str | None = None,
    kueue_integrations_frameworks: list[str] | tuple[str, ...] | None = CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS,
    manager_chamber_kwargs: dict[str, Any] | None = None,
    worker_chamber_kwargs: dict[str, dict[str, Any]] | None = None,
) -> MultiKueueFederation:
    """Instantiate ChamberManager objects for the management chamber and all workers."""
    mgr_img = (manager_kueue_image or "").strip() or kueue_image
    wrk_img = (worker_kueue_image or "").strip() or kueue_image
    mgr_extra = dict(manager_chamber_kwargs or {})

    manager = ChamberManager(
        chamber_namespace=topology.manager_namespace,
        workload_namespace=topology.workload_namespace,
        apiserver_port=topology.manager_apiserver_port,
        prometheus_port=topology.manager_prometheus_port,
        scrape_interval=scrape_interval,
        registry_port=topology.manager_registry_port,
        registry_memory_limit=registry_memory_limit,
        kueue_image=mgr_img,
        kueue_build_dir=kueue_build_dir if not mgr_img else None,
        enable_fair_sharing=bool(mgr_extra.pop("enable_fair_sharing", enable_fair_sharing)),
        fair_sharing_strategies=mgr_extra.pop("fair_sharing_strategies", fair_sharing_strategies),
        admission_fair_sharing=mgr_extra.pop("admission_fair_sharing", None),
        wait_for_pods_ready=mgr_extra.pop("wait_for_pods_ready", None),
        multi_kueue_config=mgr_extra.pop("multi_kueue_config", None),
        kueue_feature_gates=mgr_extra.pop("kueue_feature_gates", kueue_feature_gates),
        kueue_resources_config=mgr_extra.pop("kueue_resources_config", None),
        manage_jobs_without_queue_name=mgr_extra.pop("manage_jobs_without_queue_name", None),
        kueue_integrations_frameworks=mgr_extra.pop(
            "kueue_integrations_frameworks", kueue_integrations_frameworks
        ),
    )
    workers: dict[str, ChamberManager] = {}
    w_extras_map = worker_chamber_kwargs or {}
    for w_spec in topology.workers:
        w_extra = dict(w_extras_map.get(w_spec.cluster_name) or {})
        workers[w_spec.cluster_name] = ChamberManager(
            chamber_namespace=w_spec.chamber_namespace,
            workload_namespace=topology.workload_namespace,
            apiserver_port=w_spec.apiserver_port,
            prometheus_port=w_spec.prometheus_port,
            scrape_interval=scrape_interval,
            registry_port=w_spec.registry_port,
            registry_memory_limit=registry_memory_limit,
            kueue_image=wrk_img,
            kueue_build_dir=kueue_build_dir if not wrk_img else None,
            enable_fair_sharing=bool(w_extra.pop("enable_fair_sharing", enable_fair_sharing)),
            fair_sharing_strategies=w_extra.pop("fair_sharing_strategies", fair_sharing_strategies),
            admission_fair_sharing=w_extra.pop("admission_fair_sharing", None),
            wait_for_pods_ready=w_extra.pop("wait_for_pods_ready", None),
            multi_kueue_config=w_extra.pop("multi_kueue_config", None),
            kueue_feature_gates=w_extra.pop("kueue_feature_gates", kueue_feature_gates),
            kueue_resources_config=w_extra.pop("kueue_resources_config", None),
            manage_jobs_without_queue_name=w_extra.pop("manage_jobs_without_queue_name", None),
            kueue_integrations_frameworks=w_extra.pop(
                "kueue_integrations_frameworks", kueue_integrations_frameworks
            ),
        )
    return MultiKueueFederation(topology=topology, manager=manager, workers=workers)


def _assign_free_registry_ports(federation: MultiKueueFederation) -> None:
    """Avoid NodePort races across concurrent parallel chamber deployments."""
    all_mgrs = federation.all_managers
    all_ns = {m.chamber_namespace for m in all_mgrs}
    proc = all_mgrs[0].host_kubectl(["get", "svc", "-A", "-o", "json"], check=False, timeout=20.0)
    if proc.returncode != 0 or not proc.stdout:
        return
    try:
        items = json.loads(proc.stdout).get("items", [])
    except json.JSONDecodeError:
        return

    occupied_ports: set[int] = set()
    own_ports: dict[str, int] = {}
    for svc in items:
        meta = svc.get("metadata") or {}
        ns = str(meta.get("namespace") or "")
        name = str(meta.get("name") or "")
        for p in ((svc.get("spec") or {}).get("ports") or []):
            np = p.get("nodePort")
            if isinstance(np, int):
                if ns in all_ns and name == "kwok-registry":
                    own_ports[ns] = np
                elif ns not in all_ns:
                    occupied_ports.add(np)

    reserved: set[int] = set(occupied_ports) | set(own_ports.values())
    for mgr in all_mgrs:
        if mgr.chamber_namespace in own_ports:
            chosen = own_ports[mgr.chamber_namespace]
        else:
            cand = mgr.registry_port
            if cand in reserved:
                cand = NODEPORT_MIN
                while cand in reserved and cand <= NODEPORT_MAX:
                    cand += 1
            if cand > NODEPORT_MAX:
                raise RuntimeError(
                    f"No free Kubernetes NodePort available in {NODEPORT_MIN}..{NODEPORT_MAX} "
                    f"for chamber '{mgr.chamber_namespace}'."
                )
            chosen = cand
            reserved.add(chosen)
        mgr.registry_port = chosen
        mgr._explicit_registry_port = chosen


def _ensure_shared_kueue_build_tag(federation: MultiKueueFederation) -> None:
    """When multiple chambers use --kueue-build-dir without an existing image tag, build once up front."""
    build_mgrs = [
        m
        for m in federation.all_managers
        if getattr(m, "kueue_build_dir", None) is not None and not getattr(m, "kueue_image", None)
    ]
    if len(build_mgrs) <= 1:
        return
    by_dir: dict[Path, list[ChamberManager]] = {}
    for m in build_mgrs:
        assert m.kueue_build_dir is not None
        by_dir.setdefault(m.kueue_build_dir, []).append(m)
    for src_dir, mgrs in by_dir.items():
        if len(mgrs) <= 1:
            continue
        local_tag = "kueue-optimizer-multikueue-local:adhoc"
        cmd = ["docker", "build", "-t", local_tag]
        if (src_dir / "Dockerfile").is_file():
            cmd.extend(["-f", str(src_dir / "Dockerfile")])
        cmd.append(str(src_dir))
        print(
            f"==> Pre-building shared Kueue image '{local_tag}' from '{src_dir}' for {len(mgrs)} chambers...",
            flush=True,
        )
        subprocess.run(cmd, check=True, timeout=900.0)
        for m in mgrs:
            m.kueue_image = local_tag
            m.kueue_build_dir = None


@contextmanager
def managed_multikueue_chambers(
    federation: MultiKueueFederation,
    *,
    skip_deploy: bool,
    should_cleanup: bool,
    worker_initial_nodes: dict[str, list[dict[str, Any]]] | None = None,
    max_workers: int | None = None,
) -> Iterator[MultiKueueFederation]:
    """Deploy (unless skip_deploy) and guarantee safe concurrent teardown for 1 manager + N worker chambers.

    Mirrors `managed_chamber` safety invariants:
      - Normal exit: cleans up all chambers when `should_cleanup` is True, otherwise calls `close()`.
      - Exception exit: cleans up only chambers where `created_namespace_in_this_run` is True
        when `should_cleanup` is True, preserving any pre-existing namespaces.
    """
    run_succeeded = False
    try:
        if not skip_deploy:
            _assign_free_registry_ports(federation)
            _ensure_shared_kueue_build_tag(federation)

            deploy_targets: list[tuple[ChamberManager, list[dict[str, Any]] | None]] = [
                (federation.manager, None)
            ]
            w_nodes_map = worker_initial_nodes or {}
            for w_spec, w_mgr in federation.ordered_workers:
                deploy_targets.append((w_mgr, w_nodes_map.get(w_spec.cluster_name)))

            pool_size = max(1, min(len(deploy_targets), max_workers or len(deploy_targets)))
            print(
                f"==> Deploying MultiKueue federation ({1 + federation.topology.worker_count} chambers in parallel: "
                f"manager='{federation.topology.manager_namespace}', "
                f"workers={[w.chamber_namespace for w in federation.topology.workers]})...",
                flush=True,
            )
            with ThreadPoolExecutor(max_workers=pool_size) as pool:
                futs = {
                    pool.submit(mgr.deploy_chamber, initial_nodes=init_nodes): mgr
                    for mgr, init_nodes in deploy_targets
                }
                for fut in as_completed(futs):
                    fut.result()

        yield federation
        run_succeeded = True
    finally:
        if should_cleanup and run_succeeded:
            print("", flush=True)
            errs = federation.cleanup_chambers(only_created=False, max_workers=max_workers)
            if errs:
                raise RuntimeError(
                    "MultiKueue chamber cleanup failed:\n  - " + "\n  - ".join(errs)
                )
        elif should_cleanup:
            print("", flush=True)
            errs = federation.cleanup_chambers(only_created=True, max_workers=max_workers)
            if errs:
                print(
                    "WARNING: Partial MultiKueue chamber cleanup after error failed:\n  - "
                    + "\n  - ".join(errs),
                    file=sys.stderr,
                    flush=True,
                )
        else:
            federation.close()


def extract_worker_external_kubeconfig(worker_mgr: ChamberManager, *, prefer_cluster: bool = True) -> str:
    """Read a worker chamber's in-cluster external-kubeconfig (https://kwok-kube-apiserver.<ns>.svc:6443)."""
    pki_dir = worker_mgr.ensure_pki(prefer_cluster=prefer_cluster)
    ext_kc = pki_dir / "external-kubeconfig"
    if not ext_kc.is_file():
        raise RuntimeError(
            f"Missing external-kubeconfig in PKI directory for worker chamber '{worker_mgr.chamber_namespace}'"
        )
    text = ext_kc.read_text(encoding="utf-8")
    if "server: https://kwok-kube-apiserver." not in text:
        raise RuntimeError(
            f"Unexpected server URL in external-kubeconfig for worker chamber '{worker_mgr.chamber_namespace}'"
        )
    return text


def _summarize_condition(obj: dict[str, Any], cond_type: str = "Active") -> tuple[bool, str]:
    conds = (obj.get("status") or {}).get("conditions") or []
    for c in conds:
        if isinstance(c, dict) and c.get("type") == cond_type:
            is_true = str(c.get("status") or "") == "True"
            reason = str(c.get("reason") or "")
            msg = str(c.get("message") or "")
            detail = f"status={c.get('status')}, reason={reason}" + (f", message={msg}" if msg else "")
            return is_true, detail
    return False, f"{cond_type} condition not yet reported"


def verify_multikueue_connectivity(
    federation: MultiKueueFederation,
) -> dict[str, Any]:
    """Query MultiKueueCluster, AdmissionCheck, ClusterQueue, and LocalQueue conditions on manager."""
    topo = federation.topology
    mgr = federation.manager
    wl_ns = topo.workload_namespace

    report: dict[str, Any] = {
        "clusters": {},
        "admissionCheck": {},
        "clusterQueue": {},
        "localQueue": {},
        "allReady": False,
    }

    st_mc, raw_mc = mgr.api_request("GET", "/apis/kueue.x-k8s.io/v1beta2/multikueueclusters")
    mc_by_name: dict[str, dict[str, Any]] = {}
    if st_mc == 200 and raw_mc:
        for it in json.loads(raw_mc.decode("utf-8")).get("items", []):
            name = str((it.get("metadata") or {}).get("name") or "")
            if name:
                mc_by_name[name] = it

    clusters_ok = True
    for w_spec in topo.workers:
        item = mc_by_name.get(w_spec.cluster_name)
        if item is None:
            report["clusters"][w_spec.cluster_name] = {"active": False, "detail": "MultiKueueCluster missing"}
            clusters_ok = False
        else:
            ok, detail = _summarize_condition(item, "Active")
            report["clusters"][w_spec.cluster_name] = {"active": ok, "detail": detail}
            clusters_ok = clusters_ok and ok

    st_ac, raw_ac = mgr.api_request(
        "GET", f"/apis/kueue.x-k8s.io/v1beta2/admissionchecks/{topo.admission_check_name}"
    )
    if st_ac == 200 and raw_ac:
        ac_ok, ac_detail = _summarize_condition(json.loads(raw_ac.decode("utf-8")), "Active")
    else:
        ac_ok, ac_detail = False, f"GET HTTP {st_ac}"
    report["admissionCheck"] = {"name": topo.admission_check_name, "active": ac_ok, "detail": ac_detail}

    st_cq, raw_cq = mgr.api_request(
        "GET", f"/apis/kueue.x-k8s.io/v1beta2/clusterqueues/{topo.cluster_queue_name}"
    )
    if st_cq == 200 and raw_cq:
        cq_ok, cq_detail = _summarize_condition(json.loads(raw_cq.decode("utf-8")), "Active")
    else:
        cq_ok, cq_detail = False, f"GET HTTP {st_cq}"
    report["clusterQueue"] = {"name": topo.cluster_queue_name, "active": cq_ok, "detail": cq_detail}

    st_lq, raw_lq = mgr.api_request(
        "GET", f"/apis/kueue.x-k8s.io/v1beta2/namespaces/{wl_ns}/localqueues/{topo.local_queue_name}"
    )
    if st_lq == 200 and raw_lq:
        lq_ok, lq_detail = _summarize_condition(json.loads(raw_lq.decode("utf-8")), "Active")
    else:
        lq_ok, lq_detail = False, f"GET HTTP {st_lq}"
    report["localQueue"] = {"name": topo.local_queue_name, "active": lq_ok, "detail": lq_detail}

    report["allReady"] = bool(clusters_ok and ac_ok and cq_ok and lq_ok)
    return report


def wait_for_multikueue_ready(
    federation: MultiKueueFederation,
    *,
    timeout_sec: float = 120.0,
) -> dict[str, Any]:
    """Wait until all MultiKueueClusters, AdmissionCheck, ClusterQueue, and LocalQueue are Active=True."""
    deadline = time.monotonic() + timeout_sec
    last_status: dict[str, Any] = {}
    while time.monotonic() < deadline:
        last_status = verify_multikueue_connectivity(federation)
        if last_status.get("allReady"):
            return last_status
        time.sleep(0.5)
    raise RuntimeError(
        "Timed out waiting for MultiKueue federation connectivity on manager "
        f"'{federation.topology.manager_namespace}': {json.dumps(last_status, indent=2)}"
    )


def configure_multikueue_federation(
    federation: MultiKueueFederation,
    *,
    enable_fair_sharing: bool = True,
    fair_sharing_weight: int | str | None = None,
    cleanup_existing_workloads: bool = True,
    readiness_timeout_sec: float = 120.0,
) -> dict[str, Any]:
    """Connect, initialize CRDs/stages, configure workers + manager, and verify MultiKueue connectivity."""
    topo = federation.topology
    mgr = federation.manager

    def _init_chamber(chamber_mgr: ChamberManager, *, is_manager: bool) -> None:
        chamber_mgr.ensure_kwok_connection()
        crds = REQUIRED_KWOK_CRDS + MULTIKUEUE_CRDS if is_manager else REQUIRED_KWOK_CRDS
        chamber_mgr.wait_for_crds(required_crds=crds, timeout_sec=readiness_timeout_sec)
        chamber_mgr.apply_kwok_stages()
        if cleanup_existing_workloads:
            chamber_mgr.clear_workload_namespace(delete_sample_cq=True)

    print(
        f"==> Connecting to {1 + topo.worker_count} chamber API servers, waiting for CRDs, and applying KWOK stages...",
        flush=True,
    )
    all_init = [(mgr, True), *((w_mgr, False) for _, w_mgr in federation.ordered_workers)]
    with ThreadPoolExecutor(max_workers=len(all_init)) as pool:
        futs = [pool.submit(_init_chamber, cm, is_manager=is_m) for cm, is_m in all_init]
        for fut in as_completed(futs):
            fut.result()

    def _configure_worker(w_spec: MultiKueueWorkerSpec, w_mgr: ChamberManager) -> tuple[str, str]:
        node_docs, queue_docs = build_worker_chamber_manifests(
            topo,
            w_spec,
            enable_fair_sharing=enable_fair_sharing,
            fair_sharing_weight=fair_sharing_weight,
        )
        w_mgr.sync_kwok_nodes(node_docs, remove_stale=True)
        w_mgr.apply_and_wait_queues(queue_docs)
        kc_text = extract_worker_external_kubeconfig(w_mgr, prefer_cluster=True)
        return w_spec.cluster_name, kc_text

    print(
        f"==> Configuring {topo.worker_count} worker chamber(s) "
        f"({topo.workers[0].node_count}x {topo.workers[0].node_cpu} CPU / {topo.workers[0].node_memory_gb}Gi each) "
        f"and extracting cross-chamber kubeconfigs...",
        flush=True,
    )
    worker_kconfigs: dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=len(topo.workers)) as pool:
        futs = [
            pool.submit(_configure_worker, w_spec, w_mgr)
            for w_spec, w_mgr in federation.ordered_workers
        ]
        for fut in as_completed(futs):
            c_name, kc_text = fut.result()
            worker_kconfigs[c_name] = kc_text

    federation.worker_kubeconfigs = worker_kconfigs

    mk_docs, mgr_queue_docs = build_manager_chamber_manifests(
        topo,
        worker_kubeconfigs=worker_kconfigs,
        enable_fair_sharing=enable_fair_sharing,
        fair_sharing_weight=fair_sharing_weight,
    )

    print(
        f"==> Wiring MultiKueue Secrets, MultiKueueClusters, MultiKueueConfig, AdmissionCheck, and queues "
        f"(total quota: {topo.total_cpu} CPU / {topo.total_memory_gb}Gi) on manager '{topo.manager_namespace}'...",
        flush=True,
    )
    # Apply secrets first, then MultiKueueClusters, MultiKueueConfig, AdmissionCheck, and queues.
    secret_docs = [d for d in mk_docs if d.get("kind") == "Secret"]
    cluster_docs = [d for d in mk_docs if d.get("kind") == "MultiKueueCluster"]
    cfg_ac_docs = [d for d in mk_docs if d.get("kind") in ("MultiKueueConfig", "AdmissionCheck")]
    mgr.apply_manifests_parallel(secret_docs, max_workers=8)
    mgr.apply_manifests_parallel(cluster_docs, max_workers=8)
    mgr.apply_manifests_parallel(cfg_ac_docs, max_workers=8)
    try:
        mgr.apply_and_wait_queues(mgr_queue_docs, timeout_sec=readiness_timeout_sec)
    except RuntimeError as exc:
        diag = verify_multikueue_connectivity(federation)
        raise RuntimeError(
            f"{exc}\nMultiKueue diagnostics on '{topo.manager_namespace}': {json.dumps(diag, indent=2)}"
        ) from exc

    conn_status = wait_for_multikueue_ready(federation, timeout_sec=readiness_timeout_sec)
    print(
        f"==> MultiKueue federation connected cleanly: all {topo.worker_count} MultiKueueCluster(s) Active=True.",
        flush=True,
    )
    return conn_status


@dataclass
class MultiKueueStatusSnapshot:
    """Combined live status across management chamber and all connected worker chambers."""

    manager_status: ClusterStatusSnapshot
    worker_statuses: dict[str, ClusterStatusSnapshot]
    dispatched_by_worker: dict[str, int]
    finished_by_worker: dict[str, int]
    active_by_worker: dict[str, int]
    failed_by_worker: dict[str, int]
    unassigned_workloads: int = 0


def query_multikueue_status(
    federation: MultiKueueFederation,
    *,
    include_kueue_workloads: bool = True,
    offline_workers: set[str] | frozenset[str] | tuple[str, ...] = (),
) -> MultiKueueStatusSnapshot:
    """Concurrently inspect JobSets, Workloads, ClusterQueues, and Pods on manager and all workers."""
    offline_set = set(offline_workers or ())
    wl_ns = federation.topology.workload_namespace
    dispatched_by_worker: dict[str, int] = {w.cluster_name: 0 for w in federation.topology.workers}
    finished_by_worker: dict[str, int] = {w.cluster_name: 0 for w in federation.topology.workers}
    active_by_worker: dict[str, int] = {w.cluster_name: 0 for w in federation.topology.workers}
    failed_by_worker: dict[str, int] = {w.cluster_name: 0 for w in federation.topology.workers}
    unassigned = 0

    def _query_manager_with_dispatch() -> ClusterStatusSnapshot:
        nonlocal unassigned
        snap = query_cluster_status(
            federation.manager,
            workload_namespaces=[wl_ns],
            include_kueue_workloads=include_kueue_workloads,
        )
        st_wl, raw_wl = federation.manager.api_request(
            "GET", f"/apis/kueue.x-k8s.io/v1beta2/namespaces/{wl_ns}/workloads"
        )
        if st_wl == 200 and raw_wl:
            for wl in json.loads(raw_wl.decode("utf-8")).get("items", []):
                st = wl.get("status") or {}
                cluster = str(st.get("clusterName") or "").strip()
                if not cluster:
                    nom = st.get("nominatedClusterNames") or []
                    if nom:
                        cluster = str(nom[0]).strip()
                if not cluster:
                    unassigned += 1
                    continue
                dispatched_by_worker[cluster] = dispatched_by_worker.get(cluster, 0) + 1
                conds = {
                    str(c.get("type")): c
                    for c in (st.get("conditions") or [])
                    if isinstance(c, dict) and c.get("type")
                }
                fin = conds.get("Finished")
                if fin and str(fin.get("status")) == "True":
                    reason = str(fin.get("reason") or "").lower()
                    if any(tok in reason for tok in ("fail", "error", "timeout")):
                        failed_by_worker[cluster] = failed_by_worker.get(cluster, 0) + 1
                    else:
                        finished_by_worker[cluster] = finished_by_worker.get(cluster, 0) + 1
                elif str((conds.get("Admitted") or {}).get("status")) == "True":
                    active_by_worker[cluster] = active_by_worker.get(cluster, 0) + 1
        return snap

    worker_statuses: dict[str, ClusterStatusSnapshot] = {}
    online_workers = [
        (w_spec, w_mgr) for w_spec, w_mgr in federation.ordered_workers if w_spec.cluster_name not in offline_set
    ]
    pool_size = 1 + len(online_workers)
    with ThreadPoolExecutor(max_workers=pool_size) as pool:
        mgr_fut = pool.submit(_query_manager_with_dispatch)
        worker_futs = {
            pool.submit(
                query_cluster_status,
                w_mgr,
                workload_namespaces=[wl_ns],
                include_kueue_workloads=include_kueue_workloads,
            ): w_spec.cluster_name
            for w_spec, w_mgr in online_workers
        }
        mgr_status = mgr_fut.result()
        for fut, c_name in worker_futs.items():
            try:
                worker_statuses[c_name] = fut.result()
            except Exception:
                pass

    return MultiKueueStatusSnapshot(
        manager_status=mgr_status,
        worker_statuses=worker_statuses,
        dispatched_by_worker=dispatched_by_worker,
        finished_by_worker=finished_by_worker,
        active_by_worker=active_by_worker,
        failed_by_worker=failed_by_worker,
        unassigned_workloads=unassigned,
    )
