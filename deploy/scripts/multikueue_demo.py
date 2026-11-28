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

"""kueue-optimizer MultiKueue Demo & Multi-Chamber Federation Orchestrator.

1. Deploys 1 MultiKueue management chamber (<prefix>-mgr) and N (default: 3) worker chambers
   (<prefix>-worker-01..NN) concurrently in the host Kubernetes cluster.
2. Configures NODES_PER_WORKER (default: 8) simulated KWOK nodes of NODE_CPU (default: 4)
   CPUs and NODE_MEMORY_GB (default: 16) GiB RAM on each worker chamber, with matching
   ResourceFlavor, ClusterQueue, and LocalQueue in WORKLOAD_NAMESPACE (default: ai-lab).
3. Wires cross-chamber connectivity using each worker's internal external-kubeconfig Secret
   (https://kwok-kube-apiserver.<worker-ns>.svc:6443), MultiKueueCluster, MultiKueueConfig,
   AdmissionCheck, and a management ClusterQueue whose quota sums across all N workers.
4. Submits JOBSET_COUNT (default: 60) JobSets to the management cluster (unless --setup-only),
   verifying dispatch and execution on the N worker clusters.
5. Captures test-end snapshots, waits for Prometheus scrapes across all chambers concurrently,
   runs deploy/scripts/multikueue_metrics_report.py to aggregate worker and management metrics,
   and tears down all 1+N chambers cleanly (unless --no-cleanup or --setup-only).
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from typing import Any

from chamber.constants import (
    DEFAULT_APISERVER_PORT,
    DEFAULT_FLAVOR_NAME,
    DEFAULT_MULTIKUEUE_ADMISSION_CHECK_NAME,
    DEFAULT_MULTIKUEUE_CONFIG_NAME,
    DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX,
    DEFAULT_PAUSE_IMAGE,
    DEFAULT_REGISTRY_MEMORY_LIMIT,
    DEFAULT_SCRAPE_INTERVAL,
    SCRIPT_DIR,
    validate_dns_label,
)
from chamber.multikueue import (
    MultiKueueFederation,
    MultiKueueTopology,
    build_manager_chamber_manifests,
    build_multikueue_topology,
    build_worker_chamber_manifests,
    configure_multikueue_federation,
    create_multikueue_federation,
    managed_multikueue_chambers,
    query_multikueue_status,
)
from chamber.parsers import (
    env_bool,
    env_int,
    env_str,
    normalize_queueing_strategy,
    parse_duration_seconds,
)
from chamber.yaml_utils import docs_to_pretty_yaml
from demo import (
    DEFAULT_DEMO_CLUSTER_QUEUE,
    DEFAULT_DEMO_LOCAL_QUEUE,
    DEFAULT_DEMO_WORKLOAD_NAMESPACE,
    build_demo_jobsets_manifests,
)


def _split_csv(val: str | None) -> list[str] | None:
    if not val:
        return None
    parts = [p.strip() for p in val.split(",") if p.strip()]
    return parts or None


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Deploy 1 MultiKueue management chamber and N worker chambers, wire them together, "
            "submit JobSets to management for worker execution, and aggregate worker statistics."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    default_prefix = env_str("MULTIKUEUE_NAMESPACE_PREFIX", DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX)
    default_workers = env_int("WORKER_COUNT", 3)
    default_nodes = env_int("NODE_COUNT", 8)
    default_node_cpu = env_int("NODE_CPU", 4)
    default_node_mem = env_int("NODE_MEMORY_GB", 16)
    default_node_pods = env_int("NODE_PODS", 110)
    default_jobsets = env_int("JOBSET_COUNT", 60)
    default_wl_ns = env_str("WORKLOAD_NAMESPACE", DEFAULT_DEMO_WORKLOAD_NAMESPACE)
    default_flavor = env_str("RESOURCE_FLAVOR_NAME", DEFAULT_FLAVOR_NAME)
    default_cq = env_str("CLUSTER_QUEUE_NAME", DEFAULT_DEMO_CLUSTER_QUEUE)
    default_lq = env_str("LOCAL_QUEUE_NAME", DEFAULT_DEMO_LOCAL_QUEUE)
    default_ac = env_str("ADMISSION_CHECK_NAME", DEFAULT_MULTIKUEUE_ADMISSION_CHECK_NAME)
    default_cfg = env_str("MULTIKUEUE_CONFIG_NAME", DEFAULT_MULTIKUEUE_CONFIG_NAME)
    default_q_mode = env_str("QUEUEING_MODE", "StrictFIFO")
    default_base_port = env_int("LOCAL_APISERVER_PORT", DEFAULT_APISERVER_PORT)
    default_scrape = env_str("PROMETHEUS_SCRAPE_INTERVAL", DEFAULT_SCRAPE_INTERVAL)
    default_min_pods = env_int("MIN_PODS", 5)
    default_max_pods = env_int("MAX_PODS", 10)
    default_min_cpu = env_int("MIN_CPU", 1)
    default_max_cpu = env_int("MAX_CPU", 4)
    default_min_mem = env_int("MIN_MEM_GB", 4)
    default_max_mem = env_int("MAX_MEM_GB", 12)
    default_exec_sec = env_str("POD_EXECUTION_SECONDS", "10")

    parser.add_argument(
        "--workers",
        "-w",
        type=int,
        default=default_workers,
        help=f"Number of MultiKueue worker chambers (default: {default_workers})",
    )
    parser.add_argument(
        "--namespace-prefix",
        default=default_prefix,
        help=f"Host namespace prefix for manager & worker chambers (default: {default_prefix})",
    )
    parser.add_argument(
        "--manager-namespace",
        default=os.environ.get("MANAGER_NAMESPACE"),
        help="Optional explicit host namespace for the management chamber (default: <prefix>-mgr)",
    )
    parser.add_argument(
        "--worker-namespaces",
        default=os.environ.get("WORKER_NAMESPACES"),
        help="Optional comma-separated explicit host namespaces for worker chambers",
    )
    parser.add_argument(
        "--worker-cluster-names",
        default=os.environ.get("WORKER_CLUSTER_NAMES"),
        help="Optional comma-separated MultiKueueCluster names (default: worker-01..NN)",
    )
    parser.add_argument(
        "--workload-namespace",
        default=default_wl_ns,
        help=f"Mirrored workload namespace across manager and worker clusters (default: {default_wl_ns})",
    )
    parser.add_argument(
        "--nodes",
        "--nodes-per-worker",
        dest="nodes",
        type=int,
        default=default_nodes,
        help=f"Simulated KWOK nodes per worker chamber (default: {default_nodes})",
    )
    parser.add_argument(
        "--node-cpu",
        type=int,
        default=default_node_cpu,
        help=f"CPUs per simulated KWOK worker node (default: {default_node_cpu})",
    )
    parser.add_argument(
        "--node-memory-gb",
        type=int,
        default=default_node_mem,
        help=f"Memory (GiB) per simulated KWOK worker node (default: {default_node_mem})",
    )
    parser.add_argument(
        "--node-pods",
        type=int,
        default=default_node_pods,
        help=f"Max pods per simulated KWOK worker node (default: {default_node_pods})",
    )
    parser.add_argument(
        "--resource-flavor",
        default=default_flavor,
        help=f"ResourceFlavor name (default: {default_flavor})",
    )
    parser.add_argument(
        "--cluster-queue",
        default=default_cq,
        help=f"ClusterQueue name (default: {default_cq})",
    )
    parser.add_argument(
        "--local-queue",
        default=default_lq,
        help=f"Mirrored LocalQueue name across manager and workers (default: {default_lq})",
    )
    parser.add_argument(
        "--admission-check",
        default=default_ac,
        help=f"MultiKueue AdmissionCheck name on management cluster (default: {default_ac})",
    )
    parser.add_argument(
        "--multikueue-config",
        default=default_cfg,
        help=f"MultiKueueConfig name on management cluster (default: {default_cfg})",
    )
    parser.add_argument(
        "--queueing-mode",
        "--queueing-strategy",
        default=default_q_mode,
        help=f"ClusterQueue queueing strategy: StrictFIFO or BestEffortFIFO (default: {default_q_mode})",
    )
    parser.add_argument(
        "--strict-fifo",
        action="store_const",
        const="StrictFIFO",
        dest="queueing_mode",
        help="Shorthand for --queueing-mode StrictFIFO",
    )
    parser.add_argument(
        "--best-effort",
        "--best-effort-fifo",
        action="store_const",
        const="BestEffortFIFO",
        dest="queueing_mode",
        help="Shorthand for --queueing-mode BestEffortFIFO",
    )
    parser.add_argument(
        "--fair-sharing",
        dest="fair_sharing",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Enable or disable Preemption-Based Fair Sharing across chambers (default: enabled)",
    )
    parser.add_argument(
        "--fair-sharing-strategies",
        default=os.environ.get("FAIR_SHARING_STRATEGIES"),
        help="Optional comma-separated fairSharing.preemptionStrategies override",
    )
    parser.add_argument(
        "--jobsets",
        type=int,
        default=default_jobsets,
        help=f"Number of JobSets to submit to management cluster (default: {default_jobsets})",
    )
    parser.add_argument(
        "--min-pods",
        type=int,
        default=default_min_pods,
        help=f"Minimum pods per JobSet (default: {default_min_pods})",
    )
    parser.add_argument(
        "--max-pods",
        type=int,
        default=default_max_pods,
        help=f"Maximum pods per JobSet (default: {default_max_pods})",
    )
    parser.add_argument(
        "--min-cpu",
        type=int,
        default=default_min_cpu,
        help=f"Minimum CPU request per pod (default: {default_min_cpu})",
    )
    parser.add_argument(
        "--max-cpu",
        type=int,
        default=default_max_cpu,
        help=f"Maximum CPU request per pod (default: {default_max_cpu})",
    )
    parser.add_argument(
        "--min-mem-gb",
        type=int,
        default=default_min_mem,
        help=f"Minimum memory request (GiB) per pod (default: {default_min_mem})",
    )
    parser.add_argument(
        "--max-mem-gb",
        type=int,
        default=default_max_mem,
        help=f"Maximum memory request (GiB) per pod (default: {default_max_mem})",
    )
    parser.add_argument(
        "--exec-seconds",
        default=default_exec_sec,
        help=f"Pod execution duration in seconds (default: {default_exec_sec})",
    )
    parser.add_argument(
        "--pause-image",
        default=env_str("PAUSE_IMAGE", DEFAULT_PAUSE_IMAGE),
        help="Container image for simulated KWOK pods",
    )
    parser.add_argument(
        "--base-port",
        type=int,
        default=default_base_port,
        help=(
            f"Base localhost port for management apiserver; worker i uses base-port+i "
            f"(default: {default_base_port})"
        ),
    )
    parser.add_argument(
        "--base-prometheus-port",
        type=int,
        default=None,
        help="Optional base Prometheus port for manager; worker i uses +i (default: 19090 + base-port - 16443)",
    )
    parser.add_argument(
        "--base-registry-port",
        type=int,
        default=None,
        help="Optional base NodePort for manager kwok-registry; worker i uses +i",
    )
    parser.add_argument(
        "--registry-memory-limit",
        default=env_str("REGISTRY_MEMORY_LIMIT", DEFAULT_REGISTRY_MEMORY_LIMIT),
        help=f"RAM limit for each chamber's kwok-registry (default: {DEFAULT_REGISTRY_MEMORY_LIMIT})",
    )
    parser.add_argument(
        "--scrape-interval",
        default=default_scrape,
        help=f"Prometheus scrape interval across all chambers (default: {default_scrape})",
    )
    parser.add_argument(
        "--kueue-image",
        default=os.environ.get("KUEUE_IMAGE"),
        help="Optional custom Kueue image applied to both manager and worker chambers",
    )
    parser.add_argument(
        "--manager-kueue-image",
        default=os.environ.get("MANAGER_KUEUE_IMAGE"),
        help="Optional custom Kueue image applied only to the management chamber",
    )
    parser.add_argument(
        "--worker-kueue-image",
        default=os.environ.get("WORKER_KUEUE_IMAGE"),
        help="Optional custom Kueue image applied only to worker chambers",
    )
    parser.add_argument(
        "--kueue-build-dir",
        type=Path,
        default=Path(os.environ["KUEUE_BUILD_DIR"]) if os.environ.get("KUEUE_BUILD_DIR") else None,
        help="Optional local Kueue source checkout to docker-build and push into chamber registries",
    )
    parser.add_argument(
        "--kueue-feature-gates",
        default=os.environ.get("KUEUE_FEATURE_GATES"),
        help="Optional comma-separated Kueue featureGates applied to all chambers",
    )
    parser.add_argument(
        "--setup-only",
        action="store_true",
        default=False,
        help="Deploy and wire 1 manager + N worker chambers without submitting demo JobSets (implies --no-cleanup)",
    )
    parser.add_argument(
        "--skip-chamber-deploy",
        "--reuse-chambers",
        action="store_true",
        default=False,
        help="Reuse already-running manager and worker chambers instead of deploying new namespaces",
    )
    parser.add_argument(
        "--watch",
        dest="watch",
        action="store_true",
        default=env_bool("WATCH", True),
        help="Watch JobSets until all complete on worker clusters (enabled by default)",
    )
    parser.add_argument(
        "--no-watch",
        dest="watch",
        action="store_false",
        help="Submit JobSets and return without waiting for completion (implies --no-cleanup)",
    )
    parser.add_argument(
        "--no-cleanup",
        "--keep",
        dest="no_cleanup",
        action="store_true",
        default=env_bool("NO_CLEANUP", False),
        help="Keep all 1+N chambers running after completion instead of tearing them down",
    )
    parser.add_argument(
        "--cleanup-after",
        action="store_true",
        default=False,
        help="Tear down all 1+N chambers after watching JobSets complete",
    )
    parser.add_argument(
        "--cleanup",
        "--clean",
        action="store_true",
        default=env_bool("CLEANUP", False),
        help="Tear down existing manager + N worker chambers matching topology flags and exit",
    )
    parser.add_argument(
        "--cleanup-workloads",
        "--clean-workloads",
        action="store_true",
        default=False,
        help="Delete workloads and queues inside all 1+N chambers without deleting namespaces",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=env_bool("DRY_RUN", False),
        help="Print generated topology, worker/manager manifests, and JobSets without cluster access",
    )
    parser.add_argument(
        "--metrics-json-out",
        default=None,
        help="Optional path to save the aggregated MultiKueue worker statistics JSON report",
    )
    return parser


def _build_demo_jobsets_for_topology(
    topology: MultiKueueTopology,
    args: argparse.Namespace,
) -> tuple[list[dict[str, Any]], int]:
    """Generate JobSets sized so every JobSet fits within a single worker cluster and single node."""
    min_cpu = min(args.min_cpu, args.node_cpu)
    max_cpu = min(max(min_cpu, args.max_cpu), args.node_cpu)
    min_mem = min(args.min_mem_gb, args.node_memory_gb)
    max_mem = min(max(min_mem, args.max_mem_gb), args.node_memory_gb)
    exec_seconds = parse_duration_seconds(args.exec_seconds) or 10.0

    return build_demo_jobsets_manifests(
        jobset_count=args.jobsets,
        workload_namespace=topology.workload_namespace,
        local_queue_name=topology.local_queue_name,
        min_pods=args.min_pods,
        max_pods=args.max_pods,
        min_cpu=min_cpu,
        max_cpu=max_cpu,
        min_mem_gb=min_mem,
        max_mem_gb=max_mem,
        total_cpu=max(1, topology.min_worker_cpu),
        total_memory_gb=max(1, topology.min_worker_memory_gb),
        pod_execution_seconds=exec_seconds,
        pause_image=args.pause_image or DEFAULT_PAUSE_IMAGE,
    )


def _render_dry_run(
    topology: MultiKueueTopology,
    args: argparse.Namespace,
    *,
    enable_fair_sharing: bool,
) -> int:
    mgr_mk_docs, mgr_q_docs = build_manager_chamber_manifests(
        topology,
        enable_fair_sharing=enable_fair_sharing,
    )
    print(
        f"# === MultiKueue Topology: 1 manager ('{topology.manager_namespace}', port={topology.manager_apiserver_port}) "
        f"+ {topology.worker_count} workers ==="
    )
    for w in topology.workers:
        print(
            f"# Worker '{w.cluster_name}': chamber='{w.chamber_namespace}', port={w.apiserver_port}, "
            f"prom={w.prometheus_port}, reg={w.registry_port}, "
            f"capacity={w.node_count}x({w.node_cpu}CPU/{w.node_memory_gb}Gi) = {w.total_cpu} CPU / {w.total_memory_gb}Gi"
        )
    print("# === Manager MultiKueue Resources (placeholder kubeconfigs rendered offline) ===")
    print(docs_to_pretty_yaml(mgr_mk_docs), end="")
    print("---")
    print(
        f"# === Manager Queues ({topology.queueing_strategy}, totalQuota={topology.total_cpu} CPU / "
        f"{topology.total_memory_gb}Gi RAM, AdmissionCheck='{topology.admission_check_name}') ==="
    )
    print(docs_to_pretty_yaml(mgr_q_docs), end="")

    first_w = topology.workers[0]
    w_node_docs, w_q_docs = build_worker_chamber_manifests(
        topology,
        first_w,
        enable_fair_sharing=enable_fair_sharing,
    )
    print("---")
    print(
        f"# === Sample Worker '{first_w.cluster_name}' Nodes ({first_w.node_count}x "
        f"{first_w.node_cpu} CPU / {first_w.node_memory_gb}Gi RAM) ==="
    )
    print(docs_to_pretty_yaml(w_node_docs), end="")
    print("---")
    print(f"# === Sample Worker '{first_w.cluster_name}' Queues ===")
    print(docs_to_pretty_yaml(w_q_docs), end="")

    if not args.setup_only and args.jobsets > 0:
        jobset_docs, total_pods = _build_demo_jobsets_for_topology(topology, args)
        print("---")
        print(
            f"# === {args.jobsets} JobSets submitted to Manager ({total_pods} pods total, "
            f"clamped to fit per-worker {topology.min_worker_cpu} CPU / {topology.min_worker_memory_gb}Gi) ==="
        )
        print(docs_to_pretty_yaml(jobset_docs), end="")
    return 0


def _cleanup_multikueue_workloads(federation: MultiKueueFederation) -> None:
    topo = federation.topology
    wl_ns = topo.workload_namespace
    rf_valid = validate_dns_label(topo.resource_flavor_name, "resourceFlavorName")
    cq_valid = validate_dns_label(topo.cluster_queue_name, "clusterQueueName")
    lq_valid = validate_dns_label(topo.local_queue_name, "localQueueName")

    def _clean_mgr(mgr_obj, *, is_manager: bool) -> None:
        mgr_obj.ensure_kwok_connection()
        mgr_obj.kwok_kubectl(["-n", wl_ns, "delete", "jobsets", "--all", "--ignore-not-found"], check=False)
        mgr_obj.kwok_kubectl(["-n", wl_ns, "delete", "localqueue", "--ignore-not-found", "--", lq_valid], check=False)
        mgr_obj.kwok_kubectl(["delete", "clusterqueue", "--ignore-not-found", "--", cq_valid], check=False)
        if is_manager:
            mgr_obj.kwok_kubectl(["delete", "admissioncheck", "--ignore-not-found", "--", topo.admission_check_name], check=False)
            mgr_obj.kwok_kubectl(["delete", "multikueueconfig", "--ignore-not-found", "--", topo.multikueue_config_name], check=False)
            for w in topo.workers:
                mgr_obj.kwok_kubectl(["delete", "multikueuecluster", "--ignore-not-found", "--", w.cluster_name], check=False)
                mgr_obj.kwok_kubectl(["-n", "kueue-system", "delete", "secret", "--ignore-not-found", "--", w.secret_name], check=False)
        mgr_obj.kwok_kubectl(["delete", "resourceflavor", "--ignore-not-found", "--", rf_valid], check=False)
        if wl_ns != "default":
            mgr_obj.kwok_kubectl(["delete", "namespace", "--ignore-not-found", "--", wl_ns], check=False)

    targets = [(federation.manager, True), *((w_mgr, False) for _, w_mgr in federation.ordered_workers)]
    with ThreadPoolExecutor(max_workers=len(targets)) as pool:
        futs = [pool.submit(_clean_mgr, cm, is_manager=is_m) for cm, is_m in targets]
        for fut in as_completed(futs):
            fut.result()
    print(f"==> Cleaned up workloads and MultiKueue objects across {len(targets)} chamber(s).", flush=True)


def _capture_and_run_report(
    federation: MultiKueueFederation,
    *,
    start_epoch: float,
    end_epoch: float,
    jobset_count: int,
    total_pods: int,
    json_out: str | None,
) -> int:
    """Capture immediate snapshots + wait for Prometheus scrapes concurrently, then run reporter CLI."""
    topo = federation.topology
    ordered = federation.ordered_workers
    all_mgrs = [("__manager__", federation.manager), *((w.cluster_name, wm) for w, wm in ordered)]

    snapshots: dict[str, dict[str, Any] | None] = {}
    with ThreadPoolExecutor(max_workers=len(all_mgrs)) as pool:
        futs = {
            pool.submit(cm.capture_cluster_saturation_snapshot, eval_epoch=end_epoch): key
            for key, cm in all_mgrs
        }
        for fut, key in futs.items():
            snapshots[key] = fut.result()

    print("==> Waiting for final Prometheus scrapes across manager and worker chambers...", flush=True)
    scrape_ends: list[int] = []
    with ThreadPoolExecutor(max_workers=len(all_mgrs)) as pool:
        scrape_futs = [pool.submit(cm.wait_for_prometheus_scrape, end_epoch) for _, cm in all_mgrs]
        for fut in as_completed(scrape_futs):
            scrape_ends.append(fut.result())
    query_end_epoch = max([int(end_epoch) + 1, *scrape_ends])

    temp_files: list[Path] = []
    try:
        def _write_snap(data: dict[str, Any] | None) -> str:
            if data is None:
                return ""
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                prefix="kueue-optimizer-mk-snap-",
                suffix=".json",
                delete=False,
            ) as tf:
                json.dump(data, tf)
                p = Path(tf.name)
            temp_files.append(p)
            return str(p)

        mgr_snap_path = _write_snap(snapshots.get("__manager__"))
        worker_snap_paths = [_write_snap(snapshots.get(w.cluster_name)) for w, _ in ordered]

        cmd = [
            sys.executable,
            str(SCRIPT_DIR / "multikueue_metrics_report.py"),
            "--manager-namespace",
            topo.manager_namespace,
            "--worker-namespaces",
            ",".join(w.chamber_namespace for w in topo.workers),
            "--worker-cluster-names",
            ",".join(w.cluster_name for w in topo.workers),
            "--manager-prometheus-url",
            f"http://127.0.0.1:{federation.manager.prometheus_port}",
            "--worker-prometheus-urls",
            ",".join(f"http://127.0.0.1:{wm.prometheus_port}" for _, wm in ordered),
            "--workload-namespace",
            topo.workload_namespace,
            "--queueing-strategy",
            topo.queueing_strategy,
            "--start-epoch",
            f"{start_epoch:.3f}",
            "--end-epoch",
            f"{end_epoch:.3f}",
            "--query-end-epoch",
            str(int(query_end_epoch)),
            "--jobset-count",
            str(jobset_count),
            "--total-pods",
            str(total_pods),
        ]
        if mgr_snap_path:
            cmd.extend(["--manager-snapshot-json", mgr_snap_path])
        if all(worker_snap_paths):
            cmd.extend(["--worker-snapshot-jsons", ",".join(worker_snap_paths)])
        if federation.manager.kubeconfig_path.is_file():
            cmd.extend(["--manager-kubeconfig", str(federation.manager.kubeconfig_path)])
        worker_kcs = [str(wm.kubeconfig_path) for _, wm in ordered]
        if all(Path(p).is_file() for p in worker_kcs):
            cmd.extend(["--worker-kubeconfigs", ",".join(worker_kcs)])
        if json_out:
            cmd.extend(["--json-out", json_out])

        proc = subprocess.run(cmd, check=False)
        return int(proc.returncode or 0)
    finally:
        for p in temp_files:
            try:
                p.unlink(missing_ok=True)
            except Exception:
                pass


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    enable_fair_sharing = True if args.fair_sharing is None else bool(args.fair_sharing)
    if args.skip_chamber_deploy and args.fair_sharing is not None:
        parser.error("--fair-sharing / --no-fair-sharing cannot be combined with --skip-chamber-deploy.")

    if args.setup_only and args.cleanup_after:
        parser.error("--setup-only leaves the federation running and cannot be combined with --cleanup-after.")

    if args.cleanup_after:
        args.no_cleanup = False
        args.watch = True
    elif args.setup_only or args.skip_chamber_deploy or not args.watch:
        args.no_cleanup = True

    topology = build_multikueue_topology(
        worker_count=args.workers,
        namespace_prefix=args.namespace_prefix,
        manager_namespace=args.manager_namespace,
        worker_namespaces=_split_csv(args.worker_namespaces),
        worker_cluster_names=_split_csv(args.worker_cluster_names),
        base_port=args.base_port,
        base_prometheus_port=args.base_prometheus_port,
        base_registry_port=args.base_registry_port,
        nodes_per_worker=args.nodes,
        node_cpu=args.node_cpu,
        node_memory_gb=args.node_memory_gb,
        node_pods=args.node_pods,
        workload_namespace=args.workload_namespace,
        resource_flavor_name=args.resource_flavor,
        cluster_queue_name=args.cluster_queue,
        local_queue_name=args.local_queue,
        admission_check_name=args.admission_check,
        multikueue_config_name=args.multikueue_config,
        queueing_strategy=normalize_queueing_strategy(args.queueing_mode),
    )

    if args.dry_run:
        return _render_dry_run(topology, args, enable_fair_sharing=enable_fair_sharing)

    federation = create_multikueue_federation(
        topology,
        scrape_interval=args.scrape_interval,
        registry_memory_limit=args.registry_memory_limit,
        kueue_image=args.kueue_image,
        kueue_build_dir=args.kueue_build_dir,
        manager_kueue_image=args.manager_kueue_image,
        worker_kueue_image=args.worker_kueue_image,
        enable_fair_sharing=enable_fair_sharing,
        fair_sharing_strategies=args.fair_sharing_strategies,
        kueue_feature_gates=args.kueue_feature_gates,
    )

    if args.cleanup:
        errs = federation.cleanup_chambers(only_created=False)
        if errs:
            raise RuntimeError("MultiKueue chamber cleanup failed:\n  - " + "\n  - ".join(errs))
        return 0

    if args.cleanup_workloads:
        try:
            _cleanup_multikueue_workloads(federation)
        finally:
            federation.close()
        return 0

    worker_node_docs = {
        w_spec.cluster_name: build_worker_chamber_manifests(
            topology,
            w_spec,
            enable_fair_sharing=enable_fair_sharing,
        )[0]
        for w_spec in topology.workers
    }
    should_cleanup = not args.no_cleanup
    failed_jobsets = 0
    report_exit_code = 0

    with managed_multikueue_chambers(
        federation,
        skip_deploy=args.skip_chamber_deploy,
        should_cleanup=should_cleanup,
        worker_initial_nodes=worker_node_docs,
    ):
        conn_status = configure_multikueue_federation(
            federation,
            enable_fair_sharing=enable_fair_sharing,
            cleanup_existing_workloads=True,
        )
        print("==> MultiKueue Connectivity Status:", flush=True)
        for c_name, c_info in conn_status["clusters"].items():
            print(f"    MultiKueueCluster/{c_name}: {c_info['detail']}", flush=True)
        print(
            f"    AdmissionCheck/{topology.admission_check_name}: {conn_status['admissionCheck']['detail']}",
            flush=True,
        )

        if args.setup_only:
            print("", flush=True)
            print("==> Setup complete (--setup-only). Federation chambers left running.", flush=True)
        else:
            jobset_docs, total_pods = _build_demo_jobsets_for_topology(topology, args)
            print(
                f"==> Submitting {len(jobset_docs)} JobSets ({total_pods} total pods) to management cluster "
                f"'{topology.manager_namespace}' namespace '{topology.workload_namespace}' "
                f"(LocalQueue: '{topology.local_queue_name}' -> MultiKueue -> {topology.worker_count} workers)...",
                flush=True,
            )
            demo_start_epoch = time.time()
            federation.manager.apply_manifests_parallel(jobset_docs, max_workers=16)

            if args.watch and jobset_docs:
                print(
                    f"\n==> Watching {len(jobset_docs)} JobSets across manager + {topology.worker_count} workers...",
                    flush=True,
                )
                while True:
                    st_snap = query_multikueue_status(federation)
                    m_st = st_snap.manager_status
                    m_adm = m_st.cq_admitted_by_name.get(topology.cluster_queue_name, m_st.workloads_admitted)
                    m_pend = m_st.cq_pending_by_name.get(topology.cluster_queue_name, m_st.workloads_pending)
                    worker_parts = []
                    for w in topology.workers:
                        w_st = st_snap.worker_statuses.get(w.cluster_name)
                        pods_part = f"{w_st.pods_running}r/{w_st.pods_pending}p" if w_st else "unreachable"
                        worker_parts.append(
                            f"{w.cluster_name}:"
                            f"disp={st_snap.dispatched_by_worker.get(w.cluster_name, 0)}/"
                            f"fin={st_snap.finished_by_worker.get(w.cluster_name, 0)},"
                            f"pods={pods_part}"
                        )
                    print(
                        f"  [MultiKueue] Mgr JobSets Done: "
                        f"{m_st.jobsets_completed + m_st.jobsets_failed:2d}/{len(jobset_docs):2d} "
                        f"(ok={m_st.jobsets_completed}, fail={m_st.jobsets_failed}) | "
                        f"Mgr CQ[adm={m_adm:2d},pend={m_pend:2d}] | "
                        + " | ".join(worker_parts),
                        flush=True,
                    )
                    if (m_st.jobsets_completed + m_st.jobsets_failed) >= len(jobset_docs):
                        failed_jobsets = m_st.jobsets_failed
                        print(
                            f"==> All {len(jobset_docs)} JobSets reached terminal state "
                            f"(completed={m_st.jobsets_completed}, failed={m_st.jobsets_failed})!",
                            flush=True,
                        )
                        break
                    time.sleep(3.0)

            demo_end_epoch = time.time()
            if args.watch:
                report_exit_code = _capture_and_run_report(
                    federation,
                    start_epoch=demo_start_epoch,
                    end_epoch=demo_end_epoch,
                    jobset_count=len(jobset_docs),
                    total_pods=total_pods,
                    json_out=args.metrics_json_out,
                )

    if should_cleanup:
        if failed_jobsets > 0:
            print(
                f"ERROR: {failed_jobsets} JobSet(s) failed during MultiKueue run.",
                file=sys.stderr,
                flush=True,
            )
            return 1
        return report_exit_code

    print("")
    print(f"MultiKueue chambers kept running (manager='{topology.manager_namespace}'):")
    print(f"  Manager KUBECONFIG={federation.manager.kubeconfig_path}")
    print(f"  make port-forward NAMESPACE={topology.manager_namespace} LOCAL_APISERVER_PORT={topology.manager_apiserver_port}")
    for w_spec, w_mgr in federation.ordered_workers:
        print(
            f"  Worker '{w_spec.cluster_name}': ns={w_spec.chamber_namespace}, "
            f"port={w_spec.apiserver_port}, kubeconfig={w_mgr.kubeconfig_path}"
        )
    print("")
    print("To inspect MultiKueue clusters, queues, and workloads on management:")
    print(
        f"  kubectl --kubeconfig={federation.manager.kubeconfig_path} "
        f"get multikueueclusters,admissionchecks,clusterqueues"
    )
    print(
        f"  kubectl --kubeconfig={federation.manager.kubeconfig_path} "
        f"-n {topology.workload_namespace} get jobsets,workloads"
    )
    print("")
    print("To clean up all federation chambers when done:")
    # Name every chamber explicitly so the command also works when custom namespaces were used.
    print(
        f"  python3 deploy/scripts/multikueue_demo.py --cleanup --workers {topology.worker_count} "
        f"--manager-namespace {topology.manager_namespace} "
        f"--worker-namespaces {','.join(w.chamber_namespace for w in topology.workers)}"
    )
    return 1 if failed_jobsets > 0 else report_exit_code


if __name__ == "__main__":
    try:
        sys.exit(main())
    except subprocess.CalledProcessError as exc:
        sys.exit(exc.returncode or 1)
    except (RuntimeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
