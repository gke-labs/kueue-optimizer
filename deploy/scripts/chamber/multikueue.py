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

from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from contextlib import contextmanager
from dataclasses import dataclass, fields as dc_fields
import hashlib
import inspect
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from typing import Any
from urllib.parse import quote

from chamber.constants import (
    CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS,
    CORE_SYSTEM_NAMESPACES,
    DEFAULT_APISERVER_PORT,
    DEFAULT_FLAVOR_NAME,
    DEFAULT_MULTIKUEUE_ADMISSION_CHECK_NAME,
    DEFAULT_MULTIKUEUE_CONFIG_NAME,
    DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX,
    DEFAULT_REGISTRY_MEMORY_LIMIT,
    DEFAULT_RESOURCE_PROFILE,
    DEFAULT_SCRAPE_INTERVAL,
    MULTIKUEUE_CRDS,
    MULTIKUEUE_PART_OF_LABEL_VALUE,
    NODEPORT_MAX,
    NODEPORT_MIN,
    REQUIRED_KWOK_CRDS,
    RESERVED_WORKER_CLUSTER_NAMES,
    SYSTEM_NAMESPACES,
    validate_dns_label,
    validate_dns_subdomain,
)
from chamber.lifecycle import (
    ChamberDeployCancelledError,
    ChamberManager,
    ClusterStatusSnapshot,
    query_cluster_status,
)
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
    ensure_docker_available,
    normalize_queueing_strategy,
    resolve_kubeconfig_path,
    sanitize_k8s_name,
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

_MAX_FEDERATION_POOL_WORKERS = 8


def validate_tcp_port(port: int, desc: str) -> int:
    """Validate that `port` is a valid TCP port (1..65535) and return it as an int."""
    p = int(port)
    if not (1 <= p <= 65535):
        raise ValueError(f"{desc} port {p} is outside valid TCP range (1..65535).")
    return p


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


def allocate_federation_ports(
    *,
    manager_namespace: str,
    worker_namespaces: list[str] | tuple[str, ...],
    base_port: int = DEFAULT_APISERVER_PORT,
    base_prometheus_port: int | None = None,
    base_registry_port: int | None = None,
) -> tuple[tuple[int, int, int], list[tuple[int, int, int]]]:
    """Derive and collision-check `(apiserver_port, prometheus_port, registry_port)` for manager and workers."""
    mgr_api_port = validate_tcp_port(base_port, "Manager apiserver")
    mgr_prom_port = validate_tcp_port(
        compute_prometheus_port(mgr_api_port, base_prometheus_port),
        "Manager Prometheus",
    )
    mgr_reg_port = compute_registry_port(mgr_api_port, base_registry_port)

    prom_explicit = base_prometheus_port is not None or (
        mgr_api_port == DEFAULT_APISERVER_PORT and bool(os.environ.get("LOCAL_PROMETHEUS_PORT", "").strip())
    )
    reg_explicit = base_registry_port is not None or (
        mgr_api_port == DEFAULT_APISERVER_PORT and bool(os.environ.get("LOCAL_REGISTRY_PORT", "").strip())
    )
    prom_span = 65535 - 1024 + 1
    reg_span = NODEPORT_MAX - NODEPORT_MIN + 1

    seen_ports: dict[int, str] = {}

    def _claim_port(port: int, owner: str) -> None:
        if port in seen_ports:
            raise ValueError(
                f"Port collision across MultiKueue federation: port {port} is assigned to both "
                f"'{seen_ports[port]}' and '{owner}'. Adjust --base-port / --base-prometheus-port / --base-registry-port."
            )
        seen_ports[port] = owner

    _claim_port(mgr_api_port, f"{manager_namespace} apiserver")
    _claim_port(mgr_prom_port, f"{manager_namespace} prometheus")
    _claim_port(mgr_reg_port, f"{manager_namespace} registry")

    worker_ports: list[tuple[int, int, int]] = []
    for idx, w_ns in enumerate(worker_namespaces, start=1):
        w_api_port = validate_tcp_port(mgr_api_port + idx, f"Worker {idx} apiserver")
        if prom_explicit:
            w_prom_port = validate_tcp_port(
                compute_prometheus_port(w_api_port, mgr_prom_port + idx),
                f"Worker {idx} Prometheus",
            )
        else:
            w_prom_port = 1024 + ((mgr_prom_port - 1024 + idx) % prom_span)
        if reg_explicit:
            w_reg_port = compute_registry_port(w_api_port, mgr_reg_port + idx)
        else:
            w_reg_port = NODEPORT_MIN + ((mgr_reg_port - NODEPORT_MIN + idx) % reg_span)
        _claim_port(w_api_port, f"{w_ns} apiserver")
        _claim_port(w_prom_port, f"{w_ns} prometheus")
        _claim_port(w_reg_port, f"{w_ns} registry")
        worker_ports.append((w_api_port, w_prom_port, w_reg_port))

    return (mgr_api_port, mgr_prom_port, mgr_reg_port), worker_ports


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
    registry_port_explicit: bool = False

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


def cleanup_chamber_targets(
    targets: Iterable[Any],
    *,
    max_workers: int | None = None,
) -> list[str]:
    """Tear down `targets` concurrently, closing every handle even on failure or interrupt."""
    target_list = list(targets)
    if not target_list:
        return []
    errors: list[str] = []
    print_lock = threading.Lock()
    default_limit = min(len(target_list), _MAX_FEDERATION_POOL_WORKERS)
    pool_size = max(1, min(len(target_list), max_workers or default_limit))

    def _cleanup_one(mgr: Any) -> None:
        if isinstance(mgr, ChamberManager):
            mgr.cleanup_chamber(print_lock=print_lock)
        else:
            with print_lock:
                mgr.cleanup_chamber()

    try:
        with ThreadPoolExecutor(max_workers=pool_size) as pool:
            futs = {pool.submit(_cleanup_one, mgr): mgr for mgr in target_list}
            for fut in as_completed(futs):
                mgr = futs[fut]
                try:
                    fut.result()
                except Exception as exc:
                    errors.append(f"{mgr.chamber_namespace}: {exc}")
    finally:
        for mgr in target_list:
            close_fn = getattr(mgr, "close", None)
            if callable(close_fn):
                try:
                    close_fn()
                except Exception:
                    pass
    return errors


@dataclass
class MultiKueueFederation:
    """Runtime handles for 1 MultiKueue management chamber and N worker chambers."""

    topology: MultiKueueTopology
    manager: ChamberManager
    workers: dict[str, ChamberManager]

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
        try:
            return cleanup_chamber_targets(targets, max_workers=max_workers)
        finally:
            self.close()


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
    mgr_ns = (
        validate_dns_label(manager_namespace, "manager namespace")
        if manager_namespace
        else _manager_chamber_namespace(clean_prefix)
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

    pad_width = 3 if worker_count >= 100 else 2
    worker_meta: list[tuple[str, str, str]] = []
    seen_ns: set[str] = {mgr_ns}
    seen_clusters: set[str] = set()
    for idx in range(1, worker_count + 1):
        c_raw = worker_cluster_names[idx - 1] if worker_cluster_names else f"worker-{idx:0{pad_width}d}"
        c_name = validate_dns_subdomain(c_raw, f"worker-{idx} cluster name")
        if c_name in RESERVED_WORKER_CLUSTER_NAMES:
            raise ValueError(f"Worker cluster name '{c_name}' is reserved for the management cluster.")
        if c_name in seen_clusters:
            raise ValueError(f"Duplicate worker cluster name: '{c_name}'")
        seen_clusters.add(c_name)

        if worker_namespaces:
            w_ns = validate_dns_label(worker_namespaces[idx - 1], f"worker-{idx} chamber namespace")
        else:
            w_ns = _worker_chamber_namespace(clean_prefix, f"worker-{idx:0{pad_width}d}")
        if w_ns in seen_ns:
            raise ValueError(f"Duplicate chamber namespace across federation: '{w_ns}'")
        seen_ns.add(w_ns)
        sec_name = _default_worker_secret_name(c_name)
        worker_meta.append((c_name, w_ns, sec_name))

    (mgr_api_port, mgr_prom_port, mgr_reg_port), worker_ports = allocate_federation_ports(
        manager_namespace=mgr_ns,
        worker_namespaces=[w_ns for _c, w_ns, _sec in worker_meta],
        base_port=base_port,
        base_prometheus_port=base_prometheus_port,
        base_registry_port=base_registry_port,
    )
    workers = [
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
        for (c_name, w_ns, sec_name), (w_api_port, w_prom_port, w_reg_port) in zip(worker_meta, worker_ports)
    ]

    return MultiKueueTopology(
        manager_namespace=mgr_ns,
        manager_apiserver_port=mgr_api_port,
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
        registry_port_explicit=base_registry_port is not None,
    )


def _build_chamber_queue_bundle_docs(
    topology: MultiKueueTopology,
    *,
    total_cpu: int,
    total_memory_gb: int,
    total_pods: int,
    enable_fair_sharing: bool = True,
    fair_sharing_weight: int | str | None = None,
    admission_checks: list[str] | tuple[str, ...] | None = None,
) -> list[dict[str, Any]]:
    """Build Namespace + ResourceFlavor + ClusterQueue + LocalQueue manifests for a chamber."""
    queue_docs: list[dict[str, Any]] = []
    if topology.workload_namespace != "default":
        queue_docs.append(
            build_namespace_manifest(
                topology.workload_namespace,
                part_of=MULTIKUEUE_PART_OF_LABEL_VALUE,
            )
        )
    queue_docs.append(build_resource_flavor_manifest(name=topology.resource_flavor_name))
    queue_docs.append(
        build_cluster_queue_manifest(
            name=topology.cluster_queue_name,
            flavor_name=topology.resource_flavor_name,
            resources=[
                {"name": "cpu", "nominalQuota": str(total_cpu)},
                {"name": "memory", "nominalQuota": f"{total_memory_gb}Gi"},
                {"name": "pods", "nominalQuota": str(total_pods)},
            ],
            queueing_strategy=topology.queueing_strategy,
            enable_preemption=True,
            enable_fair_sharing=enable_fair_sharing,
            fair_sharing_weight=fair_sharing_weight,
            admission_checks=admission_checks,
        )
    )
    queue_docs.append(
        build_local_queue_manifest(
            name=topology.local_queue_name,
            namespace=topology.workload_namespace,
            cluster_queue=topology.cluster_queue_name,
        )
    )
    return queue_docs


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
    queue_docs = _build_chamber_queue_bundle_docs(
        topology,
        total_cpu=worker.total_cpu,
        total_memory_gb=worker.total_memory_gb,
        total_pods=worker.total_pods,
        enable_fair_sharing=enable_fair_sharing,
        fair_sharing_weight=fair_sharing_weight,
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

    queue_docs = _build_chamber_queue_bundle_docs(
        topology,
        total_cpu=topology.total_cpu,
        total_memory_gb=topology.total_memory_gb,
        total_pods=topology.total_pods,
        enable_fair_sharing=enable_fair_sharing,
        fair_sharing_weight=fair_sharing_weight,
        admission_checks=[topology.admission_check_name],
    )
    return multikueue_docs, queue_docs


def create_multikueue_federation(
    topology: MultiKueueTopology,
    *,
    scrape_interval: str = DEFAULT_SCRAPE_INTERVAL,
    registry_memory_limit: str = DEFAULT_REGISTRY_MEMORY_LIMIT,
    resource_profile: str = DEFAULT_RESOURCE_PROFILE,
    kueue_image: str | None = None,
    kueue_build_dir: Path | str | None = None,
    manager_kueue_image: str | None = None,
    worker_kueue_image: str | None = None,
    enable_fair_sharing: bool = True,
    fair_sharing_strategies: tuple[str, ...] | list[str] | str | None = None,
    kueue_feature_gates: dict[str, bool] | str | None = None,
    kueue_integrations_frameworks: list[str] | tuple[str, ...] | str | None = CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS,
    manager_chamber_kwargs: dict[str, Any] | None = None,
    worker_chamber_kwargs: dict[str, dict[str, Any]] | None = None,
) -> MultiKueueFederation:
    """Instantiate ChamberManager objects for the management chamber and all workers.

    `manager_chamber_kwargs` and `worker_chamber_kwargs[<cluster name>]` override the shared controller
    settings per chamber with any `ChamberManager(...)` keyword; unknown keywords raise `TypeError`,
    and unknown worker cluster names in `worker_chamber_kwargs` raise `ValueError`.
    """
    worker_overrides = dict(worker_chamber_kwargs or {})
    known_worker_names = {w.cluster_name for w in topology.workers}
    unknown_workers = sorted(set(worker_overrides.keys()) - known_worker_names)
    if unknown_workers:
        raise ValueError(
            f"Unknown worker cluster name(s) in worker_chamber_kwargs: {unknown_workers} "
            f"(known workers: {sorted(known_worker_names)})"
        )

    clean_shared_img = (kueue_image or "").strip() or None
    clean_mgr_img = (manager_kueue_image or "").strip() or None
    clean_wrk_img = (worker_kueue_image or "").strip() or None
    clean_build_dir: Path | str | None = (
        (str(kueue_build_dir).strip() or None)
        if isinstance(kueue_build_dir, str)
        else (kueue_build_dir if (kueue_build_dir is not None and str(kueue_build_dir).strip()) else None)
    )

    # Precedence matches single-chamber (registry.py / testrunner.py): kueue_build_dir beats shared kueue_image,
    # while explicit role-specific images (--manager-kueue-image / --worker-kueue-image) override kueue_build_dir.
    if clean_build_dir is not None:
        mgr_img = clean_mgr_img
        mgr_build_dir = None if clean_mgr_img else clean_build_dir
        wrk_img = clean_wrk_img
        wrk_build_dir = None if clean_wrk_img else clean_build_dir
    else:
        mgr_img = clean_mgr_img or clean_shared_img
        mgr_build_dir = None
        wrk_img = clean_wrk_img or clean_shared_img
        wrk_build_dir = None

    shared_kwargs: dict[str, Any] = {
        "enable_fair_sharing": enable_fair_sharing,
        "fair_sharing_strategies": fair_sharing_strategies,
        "kueue_feature_gates": kueue_feature_gates,
        "kueue_integrations_frameworks": kueue_integrations_frameworks,
    }

    def _chamber(
        namespace: str,
        apiserver_port: int,
        prometheus_port: int,
        registry_port: int,
        image: str | None,
        build_dir: Path | str | None,
        overrides: dict[str, Any] | None,
    ) -> ChamberManager:
        ovr = dict(overrides or {})
        eff_ns = str(ovr.get("chamber_namespace") or namespace)
        kwargs: dict[str, Any] = {
            "chamber_namespace": namespace,
            "workload_namespace": topology.workload_namespace,
            "apiserver_port": apiserver_port,
            "prometheus_port": prometheus_port,
            "scrape_interval": scrape_interval,
            "kubeconfig_out": resolve_kubeconfig_path(eff_ns, scope_env_by_namespace=True),
            "registry_port": registry_port,
            "registry_memory_limit": registry_memory_limit,
            "resource_profile": resource_profile,
            "kueue_image": image,
            "kueue_build_dir": build_dir,
            **shared_kwargs,
        }
        kwargs.update(ovr)
        if "kueue_image" in ovr and "kueue_build_dir" not in ovr:
            clean_ovr_img = (str(ovr["kueue_image"]).strip() if ovr["kueue_image"] is not None else "") or None
            kwargs["kueue_image"] = clean_ovr_img
            if clean_ovr_img:
                kwargs["kueue_build_dir"] = None
        elif "kueue_build_dir" in ovr and "kueue_image" not in ovr:
            raw_ovr_dir = ovr["kueue_build_dir"]
            clean_ovr_dir = (
                (str(raw_ovr_dir).strip() or None)
                if isinstance(raw_ovr_dir, str)
                else (raw_ovr_dir if (raw_ovr_dir is not None and str(raw_ovr_dir).strip()) else None)
            )
            kwargs["kueue_build_dir"] = clean_ovr_dir
            if clean_ovr_dir is not None:
                kwargs["kueue_image"] = None
        mgr_obj = ChamberManager(**kwargs)
        if not topology.registry_port_explicit and "registry_port" not in ovr:
            mgr_obj._explicit_registry_port = None
        return mgr_obj

    created: list[ChamberManager] = []
    try:
        manager = _chamber(
            topology.manager_namespace,
            topology.manager_apiserver_port,
            topology.manager_prometheus_port,
            topology.manager_registry_port,
            mgr_img,
            mgr_build_dir,
            manager_chamber_kwargs,
        )
        created.append(manager)
        workers: dict[str, ChamberManager] = {}
        for w_spec in topology.workers:
            w_mgr = _chamber(
                w_spec.chamber_namespace,
                w_spec.apiserver_port,
                w_spec.prometheus_port,
                w_spec.registry_port,
                wrk_img,
                wrk_build_dir,
                worker_overrides.get(w_spec.cluster_name),
            )
            created.append(w_mgr)
            workers[w_spec.cluster_name] = w_mgr
    except Exception:
        for cm in created:
            try:
                cm.close()
            except Exception:
                pass
        raise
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

    occupied_ports: dict[int, str] = {}
    own_ports: dict[str, int] = {}
    for svc in items:
        meta = svc.get("metadata") or {}
        ns = str(meta.get("namespace") or "")
        name = str(meta.get("name") or "")
        for p in ((svc.get("spec") or {}).get("ports") or []):
            np = p.get("nodePort")
            if isinstance(np, int) and not isinstance(np, bool):
                if ns in all_ns and name == "kwok-registry":
                    own_ports[ns] = np
                else:
                    occupied_ports[np] = f"{ns}/{name}"

    span = NODEPORT_MAX - NODEPORT_MIN + 1
    reserved: set[int] = set(occupied_ports.keys()) | set(own_ports.values())
    for mgr in all_mgrs:
        if mgr.chamber_namespace in own_ports:
            chosen = own_ports[mgr.chamber_namespace]
        else:
            cand = mgr.registry_port
            if cand in reserved:
                if getattr(mgr, "_explicit_registry_port", None) is not None:
                    holder = occupied_ports.get(cand, "another federation chamber")
                    raise RuntimeError(
                        f"Requested registry NodePort {cand} for chamber '{mgr.chamber_namespace}' "
                        f"is already in use by '{holder}'."
                    )
                chosen = -1
                for offset in range(1, span):
                    probe = NODEPORT_MIN + ((cand - NODEPORT_MIN + offset) % span)
                    if probe not in reserved:
                        chosen = probe
                        break
                if chosen < 0:
                    raise RuntimeError(
                        f"No free Kubernetes NodePort available in {NODEPORT_MIN}..{NODEPORT_MAX} "
                        f"for chamber '{mgr.chamber_namespace}'."
                    )
            else:
                chosen = cand
            reserved.add(chosen)
        mgr.registry_port = chosen
        mgr._registry_port_resolved = True


def build_shared_kueue_local_image(
    src_dir: Path | str,
    local_tag: str,
    *,
    context_desc: str = "",
) -> str:
    """Build a shared local Kueue image once after verifying Docker CLI/daemon availability."""
    resolved_src = Path(src_dir).resolve()
    if not resolved_src.is_dir():
        raise RuntimeError(f"Kueue build directory does not exist: {resolved_src}")
    ensure_docker_available(f"build Kueue image from {resolved_src}")
    cmd = ["docker", "build", "-t", local_tag]
    if (resolved_src / "Dockerfile").is_file():
        cmd.extend(["-f", str(resolved_src / "Dockerfile")])
    cmd.append(str(resolved_src))
    desc = f" {context_desc}" if context_desc else ""
    print(f"==> Building shared Kueue image '{local_tag}' from '{resolved_src}'{desc}...", flush=True)
    subprocess.run(cmd, check=True, timeout=900.0)
    return local_tag


def remove_local_docker_tags(tags: Iterable[str]) -> None:
    """Best-effort removal of temporary local Docker image tags (never masks primary errors)."""
    for tag in tags:
        try:
            subprocess.run(
                ["docker", "rmi", tag],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=30.0,
            )
        except Exception:
            pass


def _ensure_shared_kueue_build_tag(federation: MultiKueueFederation) -> list[str]:
    """When multiple chambers use --kueue-build-dir without an existing image tag, build once up front."""
    build_mgrs = [
        m
        for m in federation.all_managers
        if getattr(m, "kueue_build_dir", None) is not None and not getattr(m, "kueue_image", None)
    ]
    if len(build_mgrs) <= 1:
        return []
    by_dir: dict[Path, list[ChamberManager]] = {}
    for m in build_mgrs:
        assert m.kueue_build_dir is not None
        by_dir.setdefault(m.kueue_build_dir, []).append(m)
    # Tag per federation (and per source directory) so concurrent federations built from different
    # checkouts (for example A/B arms) never push each other's image.
    built_tags: list[str] = []
    shared_dirs = [(src_dir, mgrs) for src_dir, mgrs in by_dir.items() if len(mgrs) > 1]
    try:
        for dir_idx, (src_dir, mgrs) in enumerate(shared_dirs):
            suffix = f"-{dir_idx}" if len(shared_dirs) > 1 else ""
            local_tag = f"kueue-optimizer-multikueue-local:{federation.topology.manager_namespace}{suffix}"
            build_shared_kueue_local_image(src_dir, local_tag, context_desc=f"for {len(mgrs)} chambers")
            built_tags.append(local_tag)
            for m in mgrs:
                m.kueue_image = local_tag
                # Keep m.kueue_build_dir intact so prepare_tmp_deploy_dir still discovers source-tree feature gates.
                m._skip_kueue_build = True
    except BaseException:
        remove_local_docker_tags(built_tags)
        raise
    return built_tags


def _deploy_chamber_accepts_cancel_event(mgr: Any) -> bool:
    try:
        sig = inspect.signature(mgr.deploy_chamber)
    except (TypeError, ValueError):
        return False
    return "cancel_event" in sig.parameters or any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
    )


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
    built_local_tags: list[str] = []
    try:
        if not skip_deploy:
            # Fail fast on foreign namespace collisions before spending time on a docker build.
            for mgr in federation.all_managers:
                if hasattr(mgr, "_ensure_namespace_safe_for_apply"):
                    mgr._ensure_namespace_safe_for_apply(record_creation=False)

            built_local_tags = _ensure_shared_kueue_build_tag(federation) or []
            # Assign registry NodePorts after any build finishes to avoid a multi-minute TOCTOU window.
            _assign_free_registry_ports(federation)

            # Management chamber hosts no simulated worker KWOK nodes (`[]` skips default kwok-node-0..9).
            deploy_targets: list[tuple[ChamberManager, list[dict[str, Any]] | None]] = [
                (federation.manager, [])
            ]
            w_nodes_map = worker_initial_nodes or {}
            for w_spec, w_mgr in federation.ordered_workers:
                deploy_targets.append((w_mgr, w_nodes_map.get(w_spec.cluster_name)))

            default_limit = min(len(deploy_targets), _MAX_FEDERATION_POOL_WORKERS)
            pool_size = max(1, min(len(deploy_targets), max_workers or default_limit))
            print(
                f"==> Deploying MultiKueue federation ({1 + federation.topology.worker_count} chambers in parallel: "
                f"manager='{federation.topology.manager_namespace}', "
                f"workers={[w.chamber_namespace for w in federation.topology.workers]})...",
                flush=True,
            )
            cancel_event = threading.Event()
            pool = ThreadPoolExecutor(max_workers=pool_size)
            pending = {
                (
                    pool.submit(mgr.deploy_chamber, initial_nodes=init_nodes, cancel_event=cancel_event)
                    if _deploy_chamber_accepts_cancel_event(mgr)
                    else pool.submit(mgr.deploy_chamber, initial_nodes=init_nodes)
                ): mgr
                for mgr, init_nodes in deploy_targets
            }
            deploy_errors: list[tuple[str, BaseException]] = []
            try:
                while pending:
                    done, _ = wait(pending.keys(), return_when=FIRST_COMPLETED)
                    for fut in done:
                        mgr_obj = pending.pop(fut)
                        if fut.cancelled():
                            continue
                        exc = fut.exception()
                        if exc is not None and not isinstance(exc, ChamberDeployCancelledError):
                            deploy_errors.append((mgr_obj.chamber_namespace, exc))
                    if deploy_errors and not cancel_event.is_set():
                        cancel_event.set()
                        for rem_fut in list(pending.keys()):
                            rem_fut.cancel()
            finally:
                # Signal cooperative abort to any still-running siblings and ALWAYS wait for every
                # deploy thread to finish BEFORE entering cleanup_chambers(only_created=True).
                if pending or deploy_errors:
                    cancel_event.set()
                pool.shutdown(wait=True, cancel_futures=True)
                for rem_fut, mgr_obj in list(pending.items()):
                    if rem_fut.done() and not rem_fut.cancelled():
                        rem_exc = rem_fut.exception()
                        if rem_exc is not None and not isinstance(rem_exc, ChamberDeployCancelledError):
                            deploy_errors.append((mgr_obj.chamber_namespace, rem_exc))

            if deploy_errors:
                if len(deploy_errors) == 1:
                    raise deploy_errors[0][1]
                primary_exc = deploy_errors[0][1]
                details = "; ".join(f"{ns}: {err}" for ns, err in deploy_errors)
                raise RuntimeError(
                    f"MultiKueue chamber deployment failed across {len(deploy_errors)} chambers ({details})"
                ) from primary_exc

        yield federation
        run_succeeded = True
    finally:
        try:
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
        finally:
            remove_local_docker_tags(built_local_tags)


def extract_worker_external_kubeconfig(
    worker_mgr: ChamberManager,
    *,
    prefer_cluster: bool = True,
    allow_adhoc_fallback: bool = False,
) -> str:
    """Read a worker chamber's in-cluster external-kubeconfig (https://kwok-kube-apiserver.<ns>.svc:6443)."""
    if isinstance(worker_mgr, ChamberManager):
        pki_dir = worker_mgr.ensure_pki(
            prefer_cluster=prefer_cluster,
            allow_adhoc_fallback=allow_adhoc_fallback,
        )
    else:
        pki_dir = worker_mgr.ensure_pki(prefer_cluster=prefer_cluster)
    ext_kc = pki_dir / "external-kubeconfig"
    if not ext_kc.is_file():
        raise RuntimeError(
            f"Missing external-kubeconfig in PKI directory for worker chamber '{worker_mgr.chamber_namespace}'"
        )
    text = ext_kc.read_text(encoding="utf-8")
    expected_server = f"server: https://kwok-kube-apiserver.{worker_mgr.chamber_namespace}.svc:6443"
    if expected_server not in text:
        raise RuntimeError(
            f"Unexpected server URL in external-kubeconfig for worker chamber '{worker_mgr.chamber_namespace}' "
            f"(expected '{expected_server}')"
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


def _get_object(mgr: ChamberManager, path: str) -> tuple[dict[str, Any] | None, str]:
    """GET one object; returns `(object, "")` on success or `(None, "GET HTTP <status>")`."""
    st_code, raw = mgr.api_request("GET", path)
    if st_code == 200 and raw:
        return json.loads(raw.decode("utf-8")), ""
    return None, f"GET HTTP {st_code}"


def verify_multikueue_connectivity(
    federation: MultiKueueFederation,
) -> dict[str, Any]:
    """Query MultiKueueCluster, AdmissionCheck, ClusterQueue, and LocalQueue conditions on manager."""
    topo = federation.topology
    mgr = federation.manager
    api = "/apis/kueue.x-k8s.io/v1beta2"

    listed_clusters = mgr.list_items(f"{api}/multikueueclusters")
    mc_by_name = {str((it.get("metadata") or {}).get("name") or ""): it for it in listed_clusters or []}
    missing_detail = "MultiKueueCluster missing" if listed_clusters is not None else "MultiKueueCluster list failed"
    clusters: dict[str, dict[str, Any]] = {}
    for w_spec in topo.workers:
        item = mc_by_name.get(w_spec.cluster_name)
        ok, detail = _summarize_condition(item, "Active") if item is not None else (False, missing_detail)
        clusters[w_spec.cluster_name] = {"active": ok, "detail": detail}

    report: dict[str, Any] = {"clusters": clusters}
    singletons = (
        ("admissionCheck", topo.admission_check_name, f"{api}/admissionchecks/{topo.admission_check_name}"),
        ("clusterQueue", topo.cluster_queue_name, f"{api}/clusterqueues/{topo.cluster_queue_name}"),
        (
            "localQueue",
            topo.local_queue_name,
            f"{api}/namespaces/{topo.workload_namespace}/localqueues/{topo.local_queue_name}",
        ),
    )
    for key, name, path in singletons:
        obj, error = _get_object(mgr, path)
        ok, detail = _summarize_condition(obj, "Active") if obj is not None else (False, error)
        report[key] = {"name": name, "active": ok, "detail": detail}

    report["allReady"] = (
        bool(clusters)
        and all(c["active"] for c in clusters.values())
        and all(report[key]["active"] for key, _name, _path in singletons)
    )
    return report


def wait_for_multikueue_ready(
    federation: MultiKueueFederation,
    *,
    timeout_sec: float = 120.0,
) -> dict[str, Any]:
    """Wait until all MultiKueueClusters, AdmissionCheck, ClusterQueue, and LocalQueue are Active=True."""
    deadline = time.monotonic() + max(0.0, float(timeout_sec))
    last_status: dict[str, Any] = {}
    while True:
        try:
            last_status = verify_multikueue_connectivity(federation)
        except Exception as exc:
            last_status = {"allReady": False, "error": str(exc)}
        if last_status.get("allReady"):
            return last_status
        if time.monotonic() >= deadline:
            break
        time.sleep(0.5)
    raise RuntimeError(
        "Timed out waiting for MultiKueue federation connectivity on manager "
        f"'{federation.topology.manager_namespace}': {json.dumps(last_status, indent=2)}"
    )


def _meta_name(doc: dict[str, Any]) -> str:
    return str((doc.get("metadata") or {}).get("name") or "")


def _run_parallel(fn: Callable[[Any], Any], items: Iterable[Any]) -> list[Any]:
    """Run `fn` concurrently over `items`; preserves input order and propagates the first exception."""
    todo = list(items)
    if not todo:
        return []
    if len(todo) == 1:
        return [fn(todo[0])]
    with ThreadPoolExecutor(max_workers=min(24, len(todo))) as pool:
        return list(pool.map(fn, todo))


def _delete_collection_by_path(
    mgr: ChamberManager,
    list_path: str,
    delete_path_fn: Callable[[dict[str, Any]], str | None],
) -> int:
    """List items at `list_path` and delete each matching object over HTTPS; returns deleted count."""
    items = mgr.list_items(list_path)
    if not items:
        return 0
    paths = [p for obj in items if (p := delete_path_fn(obj))]
    if not paths:
        return 0
    _run_parallel(lambda p: mgr.api_delete(p, ignore_not_found=True), paths)
    return len(paths)


def wait_collection_empty(
    mgr: ChamberManager,
    list_path: str,
    *,
    predicate: Callable[[dict[str, Any]], bool] | None = None,
    timeout_sec: float = 15.0,
    warn_label: str | None = None,
) -> bool:
    """Poll until `list_path` has no items matching `predicate` (or `timeout_sec` expires)."""
    deadline = time.monotonic() + max(0.0, float(timeout_sec))
    while True:
        items = mgr.list_items(list_path)
        if items is not None:
            matched = [it for it in items if (predicate(it) if predicate is not None else True)]
            if not matched:
                return True
        if time.monotonic() >= deadline:
            if warn_label:
                print(
                    f"    WARNING: Timed out after {timeout_sec:.0f}s waiting for {warn_label} to clear in chamber "
                    f"'{mgr.chamber_namespace}'; remaining objects may block downstream deletion.",
                    file=sys.stderr,
                    flush=True,
                )
            return False
        time.sleep(0.25)


_CLEANUP_EXCLUDED_SYSTEM_NAMESPACES: frozenset[str] = CORE_SYSTEM_NAMESPACES


def clear_manager_multikueue_crs(
    mgr: ChamberManager,
    *,
    known_secret_names: Iterable[str] = (),
    delete_all_queues: bool = True,
    admission_check_name: str | None = None,
    multikueue_config_name: str | None = None,
    worker_cluster_names: Iterable[str] = (),
    wait_timeout_sec: float = 15.0,
    delete_cluster_queues_first: bool = False,
) -> None:
    """Delete MultiKueue CRs and worker kubeconfig Secrets on a management chamber via HTTPS."""
    api = "/apis/kueue.x-k8s.io/v1beta2"
    if delete_all_queues:
        if delete_cluster_queues_first:
            cq_path = f"{api}/clusterqueues"
            if _delete_collection_by_path(
                mgr,
                cq_path,
                lambda o: f"{cq_path}/{_meta_name(o)}" if _meta_name(o) else None,
            ):
                wait_collection_empty(
                    mgr,
                    cq_path,
                    timeout_sec=min(wait_timeout_sec, 15.0),
                    warn_label="ClusterQueues",
                )
        for col in ("admissionchecks", "multikueueconfigs", "multikueueclusters"):
            list_path = f"{api}/{col}"
            if _delete_collection_by_path(
                mgr,
                list_path,
                lambda o, lp=list_path: f"{lp}/{_meta_name(o)}" if _meta_name(o) else None,
            ):
                wait_collection_empty(
                    mgr,
                    list_path,
                    timeout_sec=min(wait_timeout_sec, 10.0),
                    warn_label=col,
                )

        secret_names: set[str] = {str(s) for s in known_secret_names if s}
        for secret in mgr.list_items("/api/v1/namespaces/kueue-system/secrets") or []:
            meta = secret.get("metadata") or {}
            name = str(meta.get("name") or "")
            if not name:
                continue
            part_of = (meta.get("labels") or {}).get("app.kubernetes.io/part-of")
            if (
                name in secret_names
                or part_of in (MULTIKUEUE_PART_OF_LABEL_VALUE, "kueue-optimizer-testrunner")
                or name.startswith("multikueue-")
                or name.endswith("-kubeconfig")
                or (name.startswith("mk-") and name.endswith("-kc"))
            ):
                secret_names.add(name)
        for sn in sorted(secret_names):
            mgr.api_delete(f"/api/v1/namespaces/kueue-system/secrets/{sn}", ignore_not_found=True)
        return

    if admission_check_name:
        mgr.api_delete(f"{api}/admissionchecks/{admission_check_name}", ignore_not_found=True)
        wait_collection_empty(
            mgr,
            f"{api}/admissionchecks",
            predicate=lambda o, target=admission_check_name: _meta_name(o) == target,
            timeout_sec=min(wait_timeout_sec, 10.0),
            warn_label=f"AdmissionCheck '{admission_check_name}'",
        )
    if multikueue_config_name:
        mgr.api_delete(f"{api}/multikueueconfigs/{multikueue_config_name}", ignore_not_found=True)
        wait_collection_empty(
            mgr,
            f"{api}/multikueueconfigs",
            predicate=lambda o, target=multikueue_config_name: _meta_name(o) == target,
            timeout_sec=min(wait_timeout_sec, 10.0),
            warn_label=f"MultiKueueConfig '{multikueue_config_name}'",
        )
    cluster_names = [str(c) for c in worker_cluster_names if str(c)]
    if cluster_names:
        for cname in cluster_names:
            mgr.api_delete(f"{api}/multikueueclusters/{cname}", ignore_not_found=True)
        target_clusters = set(cluster_names)
        wait_collection_empty(
            mgr,
            f"{api}/multikueueclusters",
            predicate=lambda o, targets=target_clusters: _meta_name(o) in targets,
            timeout_sec=min(wait_timeout_sec, 10.0),
            warn_label="MultiKueueClusters",
        )

    scoped_secrets: set[str] = {str(s) for s in known_secret_names if s}
    lbl_sel = quote(f"app.kubernetes.io/part-of={MULTIKUEUE_PART_OF_LABEL_VALUE}", safe="")
    for sec in mgr.list_items(f"/api/v1/namespaces/kueue-system/secrets?labelSelector={lbl_sel}") or []:
        sn = _meta_name(sec)
        if sn:
            scoped_secrets.add(sn)
    for sn in sorted(scoped_secrets):
        mgr.api_delete(f"/api/v1/namespaces/kueue-system/secrets/{sn}", ignore_not_found=True)


def cleanup_chamber_kueue_resources_via_api(
    mgr: ChamberManager,
    *,
    workload_namespace: str,
    extra_namespaces: Iterable[str] = (),
    is_manager: bool = False,
    delete_all_queues: bool = False,
    cluster_queue_name: str | None = None,
    local_queue_name: str | None = None,
    resource_flavor_name: str | None = None,
    admission_check_name: str | None = None,
    multikueue_config_name: str | None = None,
    worker_cluster_names: tuple[str, ...] | list[str] = (),
    worker_secret_names: tuple[str, ...] | list[str] = (),
    delete_namespace: bool = False,
    background_propagation: bool = False,
    include_default_namespace: bool = False,
    wait_timeout_sec: float = 30.0,
) -> None:
    """Dependency-ordered HTTPS API cleanup of workloads, queues, and MultiKueue CRs (avoids finalizer deadlocks)."""
    api = "/apis/kueue.x-k8s.io/v1beta2"
    wl_ns = workload_namespace

    # When delete_all_queues=True, discover every non-system namespace in the chamber as well as any
    # namespaces holding Kueue Workloads/LocalQueues so stale objects from prior reused-chamber runs
    # cannot hold ClusterQueue or Topology finalizers.
    target_namespaces: set[str] = set()
    if wl_ns and wl_ns not in _CLEANUP_EXCLUDED_SYSTEM_NAMESPACES:
        target_namespaces.add(wl_ns)
    for ns in extra_namespaces:
        if ns and ns not in _CLEANUP_EXCLUDED_SYSTEM_NAMESPACES:
            target_namespaces.add(ns)
    if delete_all_queues:
        for ns_obj in mgr.list_items("/api/v1/namespaces") or []:
            ns_name = _meta_name(ns_obj)
            if ns_name and ns_name not in SYSTEM_NAMESPACES:
                target_namespaces.add(ns_name)
        for col in ("workloads", "localqueues"):
            for item in mgr.list_items(f"{api}/{col}") or []:
                ns_val = str(((item.get("metadata") or {}).get("namespace")) or "").strip()
                if ns_val and ns_val not in _CLEANUP_EXCLUDED_SYSTEM_NAMESPACES:
                    target_namespaces.add(ns_val)
        if include_default_namespace:
            target_namespaces.add("default")
    sorted_nss = sorted(target_namespaces)

    # 1. Delete workload objects in parent-before-child waves so controllers cannot recreate Jobs/Pods,
    # then wait briefly for Pods to clear so Kueue drops Workload finalizers promptly.
    bg = "?propagationPolicy=Background" if background_propagation else ""
    delete_waves: tuple[tuple[str, ...], ...] = (
        (
            "/apis/jobset.x-k8s.io/v1alpha2/namespaces/{ns}/jobsets" + bg,
            "/apis/apps/v1/namespaces/{ns}/deployments" + bg,
            "/apis/apps/v1/namespaces/{ns}/statefulsets" + bg,
        ),
        (
            "/apis/batch/v1/namespaces/{ns}/jobs" + bg,
            "/apis/apps/v1/namespaces/{ns}/replicasets" + bg,
        ),
        ("/api/v1/namespaces/{ns}/pods",),
    )
    for wave in delete_waves:
        _run_parallel(
            lambda p: mgr.api_delete(p, ignore_not_found=True),
            [tmpl.format(ns=ns) for ns in sorted_nss for tmpl in wave],
        )
    if delete_all_queues:
        wait_collection_empty(
            mgr,
            "/api/v1/pods",
            predicate=lambda p: str((p.get("metadata") or {}).get("namespace") or "default") in target_namespaces,
            timeout_sec=min(wait_timeout_sec, 10.0),
            warn_label="workload Pods",
        )
    elif wl_ns:
        wait_collection_empty(mgr, f"/api/v1/namespaces/{wl_ns}/pods", timeout_sec=min(wait_timeout_sec, 10.0))

    # 2. Delete Workloads and wait briefly so Kueue removes resource-in-use finalizers on queues/checks.
    _run_parallel(
        lambda ns: mgr.api_delete(f"{api}/namespaces/{ns}/workloads", ignore_not_found=True),
        sorted_nss,
    )
    if delete_all_queues:
        wait_collection_empty(
            mgr,
            f"{api}/workloads",
            predicate=lambda w: str((w.get("metadata") or {}).get("namespace") or "default") in target_namespaces,
            timeout_sec=min(wait_timeout_sec, 15.0),
            warn_label="Workloads",
        )
    elif wl_ns:
        wait_collection_empty(
            mgr,
            f"{api}/namespaces/{wl_ns}/workloads",
            timeout_sec=min(wait_timeout_sec, 15.0),
        )

    # 3. Delete LocalQueues -> ClusterQueues -> wait for ClusterQueues to drain before AdmissionChecks/RFs.
    if delete_all_queues:
        _run_parallel(
            lambda ns: mgr.api_delete(f"{api}/namespaces/{ns}/localqueues", ignore_not_found=True),
            sorted_nss,
        )
        if background_propagation:
            wait_collection_empty(
                mgr,
                f"{api}/localqueues",
                predicate=lambda lq: str((lq.get("metadata") or {}).get("namespace") or "default") in target_namespaces,
                timeout_sec=min(wait_timeout_sec, 10.0),
                warn_label="LocalQueues",
            )
        if _delete_collection_by_path(
            mgr,
            f"{api}/clusterqueues",
            lambda o: f"{api}/clusterqueues/{_meta_name(o)}" if _meta_name(o) else None,
        ):
            wait_collection_empty(
                mgr,
                f"{api}/clusterqueues",
                timeout_sec=min(wait_timeout_sec, 15.0),
                warn_label="ClusterQueues",
            )
    else:
        if local_queue_name:
            mgr.api_delete(f"{api}/namespaces/{wl_ns}/localqueues/{local_queue_name}", ignore_not_found=True)
        if cluster_queue_name:
            mgr.api_delete(f"{api}/clusterqueues/{cluster_queue_name}", ignore_not_found=True)
            deadline = time.monotonic() + min(wait_timeout_sec, 15.0)
            while time.monotonic() < deadline:
                st_cq, _ = mgr.api_request("GET", f"{api}/clusterqueues/{cluster_queue_name}")
                if st_cq == 404:
                    break
                time.sleep(0.25)

    # 4. On manager: delete MultiKueue AdmissionCheck -> MultiKueueConfig -> MultiKueueCluster -> kubeconfig Secrets.
    if is_manager:
        clear_manager_multikueue_crs(
            mgr,
            known_secret_names=worker_secret_names,
            delete_all_queues=delete_all_queues,
            admission_check_name=admission_check_name,
            multikueue_config_name=multikueue_config_name,
            worker_cluster_names=worker_cluster_names,
            wait_timeout_sec=wait_timeout_sec,
            delete_cluster_queues_first=False,
        )

    # 5. Delete ResourceFlavor(s), cluster-scoped scheduling/TAS prerequisites, and optional workload Namespace.
    if delete_all_queues:
        rf_path = f"{api}/resourceflavors"
        if _delete_collection_by_path(
            mgr,
            rf_path,
            lambda o: f"{rf_path}/{_meta_name(o)}" if _meta_name(o) else None,
        ):
            wait_collection_empty(
                mgr,
                rf_path,
                timeout_sec=min(wait_timeout_sec, 10.0),
                warn_label="ResourceFlavors",
            )
        for list_path in (
            f"{api}/topologies",
            f"{api}/cohorts",
            f"{api}/workloadpriorityclasses",
            "/apis/node.k8s.io/v1/runtimeclasses",
        ):
            _delete_collection_by_path(
                mgr,
                list_path,
                lambda o, lp=list_path: f"{lp}/{_meta_name(o)}" if _meta_name(o) else None,
            )
        pc_path = "/apis/scheduling.k8s.io/v1/priorityclasses"
        _delete_collection_by_path(
            mgr,
            pc_path,
            lambda o: (
                f"{pc_path}/{_meta_name(o)}"
                if _meta_name(o) and not _meta_name(o).startswith("system-")
                else None
            ),
        )
    elif resource_flavor_name:
        mgr.api_delete(f"{api}/resourceflavors/{resource_flavor_name}", ignore_not_found=True)

    if delete_namespace and wl_ns and wl_ns != "default":
        mgr.api_delete(f"/api/v1/namespaces/{wl_ns}", ignore_not_found=True)


def cleanup_multikueue_workloads_via_api(
    federation: MultiKueueFederation,
    *,
    delete_namespace: bool = True,
    wait_timeout_sec: float = 30.0,
) -> list[str]:
    """Clean workloads, queues, and MultiKueue CRs across all federation chambers via HTTPS API.

    Collects per-chamber errors rather than aborting on the first unreachable chamber.
    """
    topo = federation.topology
    targets = [(federation.manager, True), *((w_mgr, False) for _, w_mgr in federation.ordered_workers)]
    errors: list[str] = []

    def _clean_one(chamber_mgr: ChamberManager, is_mgr: bool) -> None:
        if isinstance(chamber_mgr, ChamberManager):
            chamber_mgr.ensure_kwok_connection(allow_adhoc_fallback=False)
        else:
            chamber_mgr.ensure_kwok_connection()
        cleanup_chamber_kueue_resources_via_api(
            chamber_mgr,
            workload_namespace=topo.workload_namespace,
            is_manager=is_mgr,
            delete_all_queues=False,
            cluster_queue_name=topo.cluster_queue_name,
            local_queue_name=topo.local_queue_name,
            resource_flavor_name=topo.resource_flavor_name,
            admission_check_name=topo.admission_check_name if is_mgr else None,
            multikueue_config_name=topo.multikueue_config_name if is_mgr else None,
            worker_cluster_names=[w.cluster_name for w in topo.workers] if is_mgr else (),
            worker_secret_names=[w.secret_name for w in topo.workers] if is_mgr else (),
            delete_namespace=delete_namespace,
            wait_timeout_sec=wait_timeout_sec,
        )

    pool_size = max(1, min(len(targets), _MAX_FEDERATION_POOL_WORKERS))
    with ThreadPoolExecutor(max_workers=pool_size) as pool:
        futs = {pool.submit(_clean_one, cm, is_m): cm for cm, is_m in targets}
        for fut in as_completed(futs):
            cm = futs[fut]
            try:
                fut.result()
            except Exception as exc:
                errors.append(f"{cm.chamber_namespace}: {exc}")
    return errors


def configure_multikueue_federation(
    federation: MultiKueueFederation,
    *,
    enable_fair_sharing: bool = True,
    fair_sharing_weight: int | str | None = None,
    cleanup_existing_workloads: bool = True,
    readiness_timeout_sec: float = 120.0,
    worker_manifests_by_cluster: dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]] | None = None,
    allow_adhoc_fallback: bool = False,
) -> dict[str, Any]:
    """Connect, initialize CRDs/stages, configure workers + manager, and verify MultiKueue connectivity."""
    topo = federation.topology
    mgr = federation.manager

    def _init_chamber(chamber_mgr: ChamberManager, *, is_manager: bool) -> None:
        if isinstance(chamber_mgr, ChamberManager):
            chamber_mgr.ensure_kwok_connection(allow_adhoc_fallback=allow_adhoc_fallback)
        else:
            chamber_mgr.ensure_kwok_connection()
        crds = REQUIRED_KWOK_CRDS + MULTIKUEUE_CRDS if is_manager else REQUIRED_KWOK_CRDS
        chamber_mgr.wait_for_crds(required_crds=crds, timeout_sec=readiness_timeout_sec)
        chamber_mgr.apply_kwok_stages()
        if hasattr(chamber_mgr, "sync_kueue_configuration_to_kwok_apiserver"):
            chamber_mgr.sync_kueue_configuration_to_kwok_apiserver()
        if cleanup_existing_workloads:
            if isinstance(chamber_mgr, ChamberManager):
                cleanup_chamber_kueue_resources_via_api(
                    chamber_mgr,
                    workload_namespace=topo.workload_namespace,
                    is_manager=is_manager,
                    delete_all_queues=True,
                    worker_secret_names=[w.secret_name for w in topo.workers] if is_manager else (),
                    delete_namespace=False,
                    background_propagation=True,
                    wait_timeout_sec=min(readiness_timeout_sec, 30.0),
                )
            else:
                chamber_mgr.clear_workload_namespace(delete_sample_cq=True)

    print(
        f"==> Connecting to {1 + topo.worker_count} chamber API servers, waiting for CRDs, and applying KWOK stages...",
        flush=True,
    )
    all_init = [(mgr, True), *((w_mgr, False) for _, w_mgr in federation.ordered_workers)]
    init_pool_size = max(1, min(len(all_init), _MAX_FEDERATION_POOL_WORKERS))
    with ThreadPoolExecutor(max_workers=init_pool_size) as pool:
        futs = [pool.submit(_init_chamber, cm, is_manager=is_m) for cm, is_m in all_init]
        for fut in as_completed(futs):
            fut.result()

    prebuilt = worker_manifests_by_cluster or {}

    def _configure_worker(w_spec: MultiKueueWorkerSpec, w_mgr: ChamberManager) -> tuple[str, str]:
        if w_spec.cluster_name in prebuilt:
            node_docs, queue_docs = prebuilt[w_spec.cluster_name]
        else:
            node_docs, queue_docs = build_worker_chamber_manifests(
                topo,
                w_spec,
                enable_fair_sharing=enable_fair_sharing,
                fair_sharing_weight=fair_sharing_weight,
            )
        w_mgr.sync_kwok_nodes(node_docs, remove_stale=True)
        w_mgr.apply_and_wait_queues(queue_docs, timeout_sec=readiness_timeout_sec)
        kc_text = extract_worker_external_kubeconfig(
            w_mgr,
            prefer_cluster=True,
            allow_adhoc_fallback=allow_adhoc_fallback,
        )
        return w_spec.cluster_name, kc_text

    geom_set = {(w.node_count, w.node_cpu, w.node_memory_gb) for w in topo.workers}
    if len(geom_set) == 1:
        w0 = topo.workers[0]
        geom_desc = f"{w0.node_count}x {w0.node_cpu} CPU / {w0.node_memory_gb}Gi each"
    else:
        geom_desc = f"total {topo.total_cpu} CPU / {topo.total_memory_gb}Gi across heterogeneous workers"
    print(
        f"==> Configuring {topo.worker_count} worker chamber(s) ({geom_desc}) "
        f"and extracting cross-chamber kubeconfigs...",
        flush=True,
    )
    worker_kconfigs: dict[str, str] = {}
    worker_pool_size = max(1, min(len(topo.workers), _MAX_FEDERATION_POOL_WORKERS))
    with ThreadPoolExecutor(max_workers=worker_pool_size) as pool:
        futs = [
            pool.submit(_configure_worker, w_spec, w_mgr)
            for w_spec, w_mgr in federation.ordered_workers
        ]
        for fut in as_completed(futs):
            c_name, kc_text = fut.result()
            worker_kconfigs[c_name] = kc_text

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
        try:
            diag_str = json.dumps(verify_multikueue_connectivity(federation), indent=2)
        except Exception as diag_exc:
            diag_str = f"<diagnostics failed: {diag_exc}>"
        raise RuntimeError(
            f"{exc}\nMultiKueue diagnostics on '{topo.manager_namespace}': {diag_str}"
        ) from exc

    conn_status = wait_for_multikueue_ready(federation, timeout_sec=readiness_timeout_sec)
    print(
        f"==> MultiKueue federation connected cleanly: all {topo.worker_count} MultiKueueCluster(s) Active=True.",
        flush=True,
    )
    return conn_status


@dataclass
class MultiKueueStatusSnapshot:
    """Combined live status across management chamber and all reachable worker chambers."""

    manager_status: ClusterStatusSnapshot
    # Workers listed in `offline_workers` or whose status query failed are absent from this mapping.
    worker_statuses: dict[str, ClusterStatusSnapshot]
    dispatched_by_worker: dict[str, int]
    finished_by_worker: dict[str, int]


_WORKLOAD_FAILED_FINISH_TOKENS: tuple[str, ...] = (
    "failed",
    "failure",
    "error",
    "timeout",
    "ownernotfound",
    "outofsync",
    "backofflimitexceeded",
    "backoff limit",
    "deadlineexceeded",
    "deadline",
    "exceeded",
    "cancel",
    "abort",
    "podfailurepolicy",
    "pods succeeded: 0/",
)


def _summarize_workloads_into_snapshot(
    snap: ClusterStatusSnapshot,
    items: list[dict[str, Any]],
    ns_filter: set[str] | None,
) -> None:
    """Fold listed Kueue Workload dicts into `snap` (mirrors `query_cluster_status` Workload classification)."""
    snap.workloads_query_ok = True
    scoped_items = [
        it
        for it in items
        if isinstance(it, dict)
        and (not ns_filter or str((it.get("metadata") or {}).get("namespace") or "default") in ns_filter)
    ]
    js_wl_owners = {
        (
            str((it.get("metadata") or {}).get("namespace") or "default"),
            str(oref.get("name")),
        )
        for it in scoped_items
        for oref in ((it.get("metadata") or {}).get("ownerReferences") or [])
        if isinstance(oref, dict) and str(oref.get("kind") or "") == "JobSet" and oref.get("name")
    }
    adm_cnt = quota_res_cnt = pend_cnt = finished_cnt = evicted_cnt = 0
    top_level_workloads: list[dict[str, Any]] = []
    for it in scoped_items:
        meta = it.get("metadata") or {}
        ns = str(meta.get("namespace") or "default")
        wl_key = (ns, str(meta.get("name") or ""))
        if wl_key[1]:
            snap.present_workload_keys.add(wl_key)
        orefs = [o for o in (meta.get("ownerReferences") or []) if isinstance(o, dict)]
        if js_wl_owners and not any(str(o.get("kind") or "") == "JobSet" for o in orefs):
            parent_js = (meta.get("labels") or {}).get("jobset.sigs.k8s.io/jobset-name")
            if parent_js and (ns, str(parent_js)) in js_wl_owners:
                continue
        top_level_workloads.append(it)
        raw_conds = (it.get("status") or {}).get("conditions") or []
        conds = {c.get("type"): c.get("status") for c in raw_conds if isinstance(c, dict)}
        fin_cond = next((c for c in raw_conds if isinstance(c, dict) and c.get("type") == "Finished"), None)
        fin_true = bool(fin_cond and fin_cond.get("status") == "True")
        fin_succeeded = bool(fin_true and str(fin_cond.get("reason") or "") == "Succeeded")
        is_deactivated = (it.get("spec") or {}).get("active") is False and conds.get("Admitted") != "True"
        is_group_wl = str((meta.get("annotations") or {}).get("kueue.x-k8s.io/is-group-workload") or "") == "true"
        is_evicted_or_preempted = conds.get("Evicted") == "True" or conds.get("Preempted") == "True"
        if is_evicted_or_preempted and wl_key[1] and not fin_succeeded:
            snap.evicted_workload_keys.add(wl_key)
        if fin_true or is_deactivated:
            finished_cnt += 1
            if wl_key[1] and (fin_succeeded or is_deactivated or not (is_group_wl and is_evicted_or_preempted)):
                snap.finished_workload_keys.add(wl_key)
        elif is_evicted_or_preempted:
            evicted_cnt += 1
            pend_cnt += 1
        elif conds.get("Admitted") == "True":
            adm_cnt += 1
        elif conds.get("QuotaReserved") == "True":
            quota_res_cnt += 1
        else:
            pend_cnt += 1
    snap.raw_workloads = top_level_workloads
    snap.workloads_admitted = adm_cnt
    snap.workloads_quota_reserved = quota_res_cnt
    snap.workloads_pending = pend_cnt
    snap.workloads_finished = max(snap.workloads_finished, finished_cnt)
    snap.workloads_evicted = evicted_cnt


def _query_lightweight_cluster_status(
    mgr: ChamberManager,
    *,
    ns_scope: list[str] | None,
    include_kueue_workloads: bool,
    include_pods: bool,
    preloaded_workloads: list[dict[str, Any]] | None,
    fast_fail: bool,
    request_timeout: float,
) -> ClusterStatusSnapshot:
    """Query only Workloads (unless preloaded) and/or Pods, skipping unused ClusterQueue/JobSet lists."""
    snap = ClusterStatusSnapshot()
    ns_filter = set(ns_scope) if ns_scope else None
    req_kwargs: dict[str, Any] = (
        {"max_attempts": 1, "timeout": request_timeout, "allow_reconnect": False}
        if fast_fail
        else {}
    )
    any_ok = False

    if include_kueue_workloads:
        if preloaded_workloads is not None:
            any_ok = True
            _summarize_workloads_into_snapshot(snap, preloaded_workloads, ns_filter)
        else:
            try:
                wl_path = (
                    f"/apis/kueue.x-k8s.io/v1beta2/namespaces/{ns_scope[0]}/workloads"
                    if ns_scope and len(ns_scope) == 1
                    else "/apis/kueue.x-k8s.io/v1beta2/workloads"
                )
                st_wl, raw_wl = mgr.api_request("GET", wl_path, **req_kwargs)
                if st_wl == 200 and raw_wl:
                    any_ok = True
                    items = json.loads(raw_wl.decode("utf-8")).get("items", [])
                    _summarize_workloads_into_snapshot(snap, items, ns_filter)
            except Exception:
                if fast_fail and not any_ok:
                    snap.reachable = False
                    return snap

    if include_pods:
        try:
            if ns_filter and (len(ns_filter) > 1 or mgr.workload_namespace not in ns_filter):
                pod_path = "/api/v1/pods"
            else:
                pod_path = f"/api/v1/namespaces/{mgr.workload_namespace}/pods"
            st_code, pod_raw = mgr.api_request("GET", pod_path, **req_kwargs)
            if st_code == 200 and pod_raw:
                any_ok = True
                pod_data = json.loads(pod_raw.decode("utf-8"))
                for p in pod_data.get("items", []):
                    if ns_filter and str((p.get("metadata") or {}).get("namespace") or "default") not in ns_filter:
                        continue
                    phase = (p.get("status") or {}).get("phase", "")
                    if phase == "Running":
                        snap.pods_running += 1
                    elif phase == "Pending":
                        snap.pods_pending += 1
                    elif phase == "Succeeded":
                        snap.pods_succeeded += 1
                    elif phase == "Failed":
                        snap.pods_failed += 1
        except Exception:
            if fast_fail and not any_ok:
                snap.reachable = False
                return snap

    if fast_fail and not any_ok:
        snap.reachable = False
    return snap


def query_multikueue_status(
    federation: MultiKueueFederation,
    *,
    include_kueue_workloads: bool = True,
    offline_workers: set[str] | frozenset[str] | tuple[str, ...] = (),
    workload_namespaces: list[str] | tuple[str, ...] | set[str] | None = None,
    fast_fail: bool = True,
    request_timeout: float = 3.0,
    include_clusterqueues: bool = True,
    include_jobsets: bool = True,
    preloaded_manager_workloads: list[dict[str, Any]] | None = None,
    preloaded_worker_workloads: dict[str, list[dict[str, Any]]] | None = None,
    executor: ThreadPoolExecutor | None = None,
) -> MultiKueueStatusSnapshot:
    """Concurrently inspect JobSets, Workloads, ClusterQueues, and Pods on manager and all workers."""
    # Lazy import breaks the module cycle with metrics.saturation (which imports chamber.*).
    from metrics.saturation import _is_failed_finish_condition

    offline_set = set(offline_workers or ())
    if workload_namespaces is None:
        ns_scope: list[str] | None = [federation.topology.workload_namespace]
    else:
        ns_list = [str(ns) for ns in workload_namespaces if str(ns).strip()]
        ns_scope = ns_list or None
    dispatched_by_worker: dict[str, int] = {w.cluster_name: 0 for w in federation.topology.workers}
    finished_by_worker: dict[str, int] = {w.cluster_name: 0 for w in federation.topology.workers}
    lightweight = not include_clusterqueues and not include_jobsets

    def _query_manager_with_dispatch() -> ClusterStatusSnapshot:
        if lightweight:
            snap = _query_lightweight_cluster_status(
                federation.manager,
                ns_scope=ns_scope,
                include_kueue_workloads=True,
                include_pods=False,
                preloaded_workloads=preloaded_manager_workloads,
                fast_fail=fast_fail,
                request_timeout=request_timeout,
            )
        else:
            # Always include Kueue Workloads once so we avoid listing manager Workloads twice per poll.
            snap = query_cluster_status(
                federation.manager,
                workload_namespaces=ns_scope,
                include_kueue_workloads=True,
                fast_fail=fast_fail,
                request_timeout=request_timeout,
            )
        for wl in snap.raw_workloads:
            st = wl.get("status") or {}
            # Count only confirmed status.clusterName dispatches (never speculative nominatedClusterNames[0]).
            cluster = str(st.get("clusterName") or "").strip()
            if not cluster:
                continue
            dispatched_by_worker[cluster] = dispatched_by_worker.get(cluster, 0) + 1
            finished = next(
                (
                    c
                    for c in (st.get("conditions") or [])
                    if isinstance(c, dict) and c.get("type") == "Finished" and str(c.get("status")) == "True"
                ),
                None,
            )
            if finished is not None:
                fin_reason = str(finished.get("reason") or "")
                fin_msg = str(finished.get("message") or "")
                if not _is_failed_finish_condition(fin_reason, fin_msg):
                    finished_by_worker[cluster] = finished_by_worker.get(cluster, 0) + 1
        return snap

    def _query_worker(w_name: str, w_mgr: ChamberManager) -> ClusterStatusSnapshot:
        if lightweight:
            pre_wls = preloaded_worker_workloads.get(w_name) if preloaded_worker_workloads is not None else None
            return _query_lightweight_cluster_status(
                w_mgr,
                ns_scope=ns_scope,
                include_kueue_workloads=include_kueue_workloads,
                include_pods=True,
                preloaded_workloads=pre_wls,
                fast_fail=fast_fail,
                request_timeout=request_timeout,
            )
        return query_cluster_status(
            w_mgr,
            workload_namespaces=ns_scope,
            include_kueue_workloads=include_kueue_workloads,
            fast_fail=fast_fail,
            request_timeout=request_timeout,
        )

    worker_statuses: dict[str, ClusterStatusSnapshot] = {}
    online_workers = [
        (w_spec, w_mgr) for w_spec, w_mgr in federation.ordered_workers if w_spec.cluster_name not in offline_set
    ]

    def _run_with_pool(pool: ThreadPoolExecutor) -> ClusterStatusSnapshot:
        mgr_fut = pool.submit(_query_manager_with_dispatch)
        worker_futs = {
            pool.submit(_query_worker, w_spec.cluster_name, w_mgr): w_spec.cluster_name
            for w_spec, w_mgr in online_workers
        }
        try:
            mgr_st = mgr_fut.result()
        except Exception:
            mgr_st = ClusterStatusSnapshot(reachable=False)
        for fut, c_name in worker_futs.items():
            try:
                w_snap = fut.result()
                if w_snap.reachable:
                    worker_statuses[c_name] = w_snap
            except Exception:  # A worker whose API server just went away is reported as absent.
                continue
        return mgr_st

    if executor is not None:
        mgr_status = _run_with_pool(executor)
    else:
        pool_size = max(1, min(1 + len(online_workers), _MAX_FEDERATION_POOL_WORKERS))
        with ThreadPoolExecutor(max_workers=pool_size) as pool:
            mgr_status = _run_with_pool(pool)

    return MultiKueueStatusSnapshot(
        manager_status=mgr_status,
        worker_statuses=worker_statuses,
        dispatched_by_worker=dispatched_by_worker,
        finished_by_worker=finished_by_worker,
    )


def capture_federation_end_snapshots(
    federation: MultiKueueFederation,
    *,
    eval_epoch: float,
    offline_workers: Iterable[str] = (),
    unreachable_workers: Iterable[str] = (),
    timeout: float = 15.0,
) -> dict[str, dict[str, Any] | None]:
    """Capture immediate end-of-run snapshots concurrently across management and online workers."""
    down_set = set(offline_workers) | set(unreachable_workers)
    targets: list[tuple[str, ChamberManager, bool]] = [("__manager__", federation.manager, False)]
    for w_spec, w_mgr in federation.ordered_workers:
        if w_spec.cluster_name not in down_set:
            targets.append((w_spec.cluster_name, w_mgr, True))

    def _cap(entry: tuple[str, ChamberManager, bool]) -> tuple[str, dict[str, Any] | None]:
        key, c_mgr, is_worker = entry
        try:
            snap = c_mgr.capture_cluster_saturation_snapshot(
                eval_epoch=eval_epoch,
                fast_fail=is_worker,
                timeout=timeout,
            )
        except Exception:
            snap = None
        if snap is not None:
            snap.setdefault("capturedAtEpoch", eval_epoch)
        return key, snap

    if len(targets) > 1:
        pool_size = max(1, min(len(targets), _MAX_FEDERATION_POOL_WORKERS))
        with ThreadPoolExecutor(max_workers=pool_size) as pool:
            return dict(pool.map(_cap, targets))
    return dict([_cap(t) for t in targets])


def collect_and_report_multikueue_metrics(
    federation: MultiKueueFederation,
    *,
    start_epoch: float,
    end_epoch: float,
    workload_namespace: str,
    queueing_strategy: str,
    jobset_count: int,
    total_pods: int,
    json_out: str | None = None,
    end_snapshots: dict[str, dict[str, Any] | None] | None = None,
    cached_snapshots: dict[str, dict[str, Any] | None] | None = None,
    offline_workers: Iterable[str] = (),
    worker_outage_epochs: dict[str, float] | None = None,
    worker_outage_intervals: dict[str, list[tuple[float, float | None]]] | None = None,
    worker_target_cls: type[Any] | None = None,
    collect_fn: Callable[..., Any] | None = None,
    compute_fn: Callable[..., dict[str, Any]] | None = None,
    print_fn: Callable[[dict[str, Any]], Any] | None = None,
) -> dict[str, Any]:
    """Wait concurrently for final Prometheus scrapes, then collect, compute, print, and optionally save metrics."""
    if worker_target_cls is None or collect_fn is None or compute_fn is None or print_fn is None:
        # Lazy import breaks the module cycle with metrics.multikueue (which imports constants from here).
        from metrics.multikueue import (
            WorkerTarget as _DefaultWorkerTarget,
            collect_multikueue_metrics as _default_collect,
            compute_multikueue_report as _default_compute,
            print_multikueue_report as _default_print,
        )

        worker_target_cls = worker_target_cls or _DefaultWorkerTarget
        collect_fn = collect_fn or _default_collect
        compute_fn = compute_fn or _default_compute
        print_fn = print_fn or _default_print

    offline_set = frozenset(offline_workers)
    end_snaps = dict(end_snapshots or {})
    merged_pre_snapshots: dict[str, dict[str, Any] | None] = dict(cached_snapshots or {})

    ordered = federation.ordered_workers
    prep_entries: list[tuple[str, str, Any, bool]] = [
        ("__manager__", "manager", federation.manager, False),
        *((w.cluster_name, w.cluster_name, wm, w.cluster_name in offline_set) for w, wm in ordered),
    ]

    print("==> Waiting concurrently for final Prometheus scrapes across chambers...", flush=True)

    def _prepare(entry: tuple[str, str, Any, bool]) -> tuple[str, str, Any, str | None, str, float]:
        snap_key, cluster_label, c_mgr, is_offline = entry
        prom_url: str | None = None
        prom_error = ""
        scrape_epoch = float(end_epoch)
        try:
            if is_offline:
                # Host-side Prometheus stays up while kwok-kube-apiserver is scaled to 0; attach with a
                # short timeout to read pre-outage series without waiting for a new scrape.
                c_mgr.ensure_prometheus_connection(timeout_sec=5.0)
                prom_url = f"http://127.0.0.1:{c_mgr.prometheus_port}"
            else:
                scrape_epoch = float(c_mgr.wait_for_prometheus_scrape(end_epoch))
                prom_url = f"http://127.0.0.1:{c_mgr.prometheus_port}"
        except Exception as exc:
            print(
                f"WARNING: Prometheus scrape wait failed for chamber '{c_mgr.chamber_namespace}' ({snap_key}): {exc}",
                file=sys.stderr,
                flush=True,
            )
            prom_url = None
            prom_error = f"{type(exc).__name__}: {exc}"
        return snap_key, cluster_label, c_mgr, prom_url, prom_error, scrape_epoch

    pool_size = max(1, min(len(prep_entries), _MAX_FEDERATION_POOL_WORKERS))
    with ThreadPoolExecutor(max_workers=pool_size) as pool:
        prepared = list(pool.map(_prepare, prep_entries))

    query_end_epoch = max([float(end_epoch) + 1.0, *(row[5] + 1.0 for row in prepared)])

    wt_field_names = {f.name for f in dc_fields(worker_target_cls)}
    supports_inline_snapshot = "snapshot" in wt_field_names
    supports_prom_error = "prometheus_error" in wt_field_names
    supports_snap_json_path = "snapshot_json_path" in wt_field_names

    manager_target: Any = None
    worker_targets: list[Any] = []
    for snap_key, cluster_label, c_mgr, prom_url, prom_error, _ep in prepared:
        snap_obj = end_snaps.get(snap_key)
        in_mem_snap: dict[str, Any] | None = None
        if snap_obj is not None and snap_key not in offline_set and supports_inline_snapshot:
            in_mem_snap = snap_obj
        elif snap_obj is not None and snap_key not in merged_pre_snapshots:
            merged_pre_snapshots[snap_key] = snap_obj

        target_kwargs: dict[str, Any] = {
            "cluster_name": cluster_label,
            "chamber_namespace": c_mgr.chamber_namespace,
            "prometheus_url": prom_url,
            "kubeconfig_path": (
                ""
                if in_mem_snap is not None
                else (str(c_mgr.kubeconfig_path) if c_mgr.kubeconfig_path.is_file() else "")
            ),
        }
        if supports_snap_json_path:
            target_kwargs["snapshot_json_path"] = ""
        if in_mem_snap is not None:
            target_kwargs["snapshot"] = in_mem_snap
        if supports_prom_error:
            target_kwargs["prometheus_error"] = prom_error

        target = worker_target_cls(**target_kwargs)
        if snap_key == "__manager__":
            manager_target = target
        else:
            worker_targets.append(target)

    collect_params = inspect.signature(collect_fn).parameters
    has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in collect_params.values())
    collect_kwargs: dict[str, Any] = {
        "worker_targets": worker_targets,
        "manager_target": manager_target,
        "start_epoch": start_epoch,
        "end_epoch": end_epoch,
        "query_end_epoch": query_end_epoch,
        "step": 1.0,
        "pre_collected_snapshots": merged_pre_snapshots,
    }
    if "offline_workers" in collect_params or has_varkw:
        collect_kwargs["offline_workers"] = offline_set
    if worker_outage_epochs is not None and ("worker_outage_epochs" in collect_params or has_varkw):
        collect_kwargs["worker_outage_epochs"] = worker_outage_epochs
    if worker_outage_intervals is not None and ("worker_outage_intervals" in collect_params or has_varkw):
        collect_kwargs["worker_outage_intervals"] = worker_outage_intervals

    bundle = collect_fn(**collect_kwargs)

    # Preserve immediate end snapshots (with capturedAtEpoch) for manager and every online worker that
    # succeeded, clearing stale-fallback flags since these snapshots were captured live at end_epoch.
    mgr_snap = end_snaps.get("__manager__")
    if mgr_snap is not None and getattr(bundle, "manager", None) is not None:
        bundle.manager.snapshot = mgr_snap
        bundle.manager.snapshot_is_stale = False
    bundle_workers = getattr(bundle, "workers", None) or {}
    for w_spec, _ in ordered:
        pre_snap = end_snaps.get(w_spec.cluster_name)
        if pre_snap is not None and w_spec.cluster_name in bundle_workers and w_spec.cluster_name not in offline_set:
            bundle_workers[w_spec.cluster_name].snapshot = pre_snap
            bundle_workers[w_spec.cluster_name].snapshot_is_stale = False

    report = compute_fn(
        bundle,
        manager_namespace=federation.topology.manager_namespace,
        workload_namespace=workload_namespace,
        queueing_strategy=queueing_strategy,
        jobset_count=jobset_count,
        total_pods=total_pods,
    )
    print_fn(report)

    clean_json_out = str(json_out or "").strip()
    if clean_json_out:
        out_path = Path(clean_json_out).resolve()
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(f"Wrote MultiKueue metrics JSON to {out_path}", flush=True)
    return report
