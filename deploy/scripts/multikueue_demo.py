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
2. Configures NODE_COUNT (default: 8) simulated KWOK nodes of NODE_CPU (default: 4)
   CPUs and NODE_MEMORY_GB (default: 16) GiB RAM on each worker chamber, with matching
   ResourceFlavor, ClusterQueue, and LocalQueue in WORKLOAD_NAMESPACE (default: ai-lab).
3. Wires cross-chamber connectivity using each worker's internal external-kubeconfig Secret
   (https://kwok-kube-apiserver.<worker-ns>.svc:6443), MultiKueueCluster, MultiKueueConfig,
   AdmissionCheck, and a management ClusterQueue whose quota sums across all N workers.
4. Submits JOBSET_COUNT (default: 60) JobSets to the management cluster (unless --setup-only),
   verifying dispatch and execution on the N worker clusters.
5. Captures test-end snapshots, waits for Prometheus scrapes across all chambers concurrently,
   computes and prints the aggregated MultiKueue worker and management report in-process,
   and tears down all 1+N chambers cleanly (unless --no-cleanup or --setup-only).
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
from typing import Any

from chamber.cli import add_queueing_and_fair_sharing_args, resolve_fair_sharing_arg
from chamber.constants import (
    DEFAULT_APISERVER_PORT,
    DEFAULT_FLAVOR_NAME,
    DEFAULT_MULTIKUEUE_ADMISSION_CHECK_NAME,
    DEFAULT_MULTIKUEUE_CONFIG_NAME,
    DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX,
    DEFAULT_PAUSE_IMAGE,
    DEFAULT_REGISTRY_MEMORY_LIMIT,
    DEFAULT_RESOURCE_PROFILE,
    DEFAULT_SCRAPE_INTERVAL,
    VALID_RESOURCE_PROFILES,
)
from chamber.lifecycle import termination_signal_handlers
from chamber.multikueue import (
    MultiKueueFederation,
    MultiKueueTopology,
    build_manager_chamber_manifests,
    build_multikueue_topology,
    build_worker_chamber_manifests,
    capture_federation_end_snapshots,
    cleanup_multikueue_workloads_via_api,
    collect_and_report_multikueue_metrics,
    configure_multikueue_federation,
    create_multikueue_federation,
    managed_multikueue_chambers,
    query_multikueue_status,
)
from chamber.parsers import (
    env_bool,
    env_int,
    env_str,
    format_kwok_pod_duration,
    normalize_queueing_strategy,
    parse_duration_seconds,
    split_csv_arg,
)
from chamber.yaml_utils import docs_to_pretty_yaml
from demo import (
    DEFAULT_DEMO_CLUSTER_QUEUE,
    DEFAULT_DEMO_LOCAL_QUEUE,
    DEFAULT_DEMO_WORKLOAD_NAMESPACE,
)
from metrics.multikueue import (
    WorkerTarget,
    collect_multikueue_metrics,
    compute_multikueue_report,
    print_multikueue_report,
)


class _ExplicitStoreTrueAction(argparse.Action):
    """store_true action that also records whether the flag was explicitly supplied on CLI argv."""

    def __init__(
        self,
        option_strings: list[str],
        dest: str,
        default: Any = False,
        required: bool = False,
        help: str | None = None,
    ) -> None:
        super().__init__(
            option_strings=option_strings,
            dest=dest,
            nargs=0,
            const=True,
            default=default,
            required=required,
            help=help,
        )

    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: Any,
        option_string: str | None = None,
    ) -> None:
        setattr(namespace, self.dest, True)
        setattr(namespace, f"_{self.dest}_explicit", True)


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
        default=None,
        help=(
            f"Number of MultiKueue worker chambers (default: inferred from --worker-namespaces / "
            f"--worker-cluster-names if set, else {default_workers})"
        ),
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
    add_queueing_and_fair_sharing_args(
        parser,
        default_queueing_mode="StrictFIFO",
        include_admission_fair_sharing=False,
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
        "--watch-timeout",
        default=os.environ.get("WATCH_TIMEOUT"),
        help="Optional maximum wall-clock duration to wait for JobSets to complete (e.g. '10m', '300s')",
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
        "--resource-profile",
        type=str.lower,
        choices=VALID_RESOURCE_PROFILES,
        default=env_str("CHAMBER_RESOURCE_PROFILE", DEFAULT_RESOURCE_PROFILE),
        help=(
            "Host-cluster container request profile for manager & worker chambers: "
            "'default' (6.89 vCPU / 10.12 GiB per chamber) or 'small' (0.75 vCPU / 1.19 GiB per chamber "
            f"for local kind and CI runners; default: {DEFAULT_RESOURCE_PROFILE}, or CHAMBER_RESOURCE_PROFILE env)"
        ),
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
        default=env_bool("CLEANUP_WORKLOADS", False),
        help="Delete workloads and queues inside all 1+N chambers without deleting namespaces",
    )
    parser.add_argument(
        "--dry-run",
        action=_ExplicitStoreTrueAction,
        default=env_bool("DRY_RUN", False),
        help="Print generated topology, worker/manager manifests, and JobSets without cluster access",
    )
    parser.add_argument(
        "--metrics-json-out",
        default=None,
        help="Optional path to save the aggregated MultiKueue worker statistics JSON report",
    )
    return parser


def _max_concurrent_pods_across_workers(topology: MultiKueueTopology, cpu: int, mem_gb: int) -> int:
    """Return the maximum number of identical (cpu, mem_gb) pods that fit concurrently on every worker."""
    return min(
        (
            w.node_count * min(w.node_cpu // cpu, w.node_memory_gb // mem_gb, w.node_pods)
            for w in topology.workers
        ),
        default=0,
    )


def _validate_jobset_args(args: argparse.Namespace) -> float:
    """Validate JobSet sizing and execution duration flags before dry-run rendering or chamber deploy."""
    if args.jobsets < 0:
        raise ValueError(f"--jobsets must be >= 0, got {args.jobsets}")
    for flag_name, val in (
        ("--min-pods", args.min_pods),
        ("--max-pods", args.max_pods),
        ("--min-cpu", args.min_cpu),
        ("--max-cpu", args.max_cpu),
        ("--min-mem-gb", args.min_mem_gb),
        ("--max-mem-gb", args.max_mem_gb),
    ):
        if val < 1:
            raise ValueError(f"{flag_name} must be >= 1, got {val}")
    if args.min_pods > args.max_pods:
        raise ValueError(f"--min-pods ({args.min_pods}) must be <= --max-pods ({args.max_pods})")
    if args.min_cpu > args.max_cpu:
        raise ValueError(f"--min-cpu ({args.min_cpu}) must be <= --max-cpu ({args.max_cpu})")
    if args.min_mem_gb > args.max_mem_gb:
        raise ValueError(f"--min-mem-gb ({args.min_mem_gb}) must be <= --max-mem-gb ({args.max_mem_gb})")

    exec_seconds = parse_duration_seconds(args.exec_seconds)
    if exec_seconds is None or exec_seconds <= 0.0:
        raise ValueError(f"--exec-seconds must be > 0, got {args.exec_seconds!r}")
    return exec_seconds


def _build_demo_jobsets_for_topology(
    topology: MultiKueueTopology,
    args: argparse.Namespace,
) -> tuple[list[dict[str, Any]], int]:
    """Generate JobSets sized to fit every worker's quota AND discrete node bin-packing in a single wave."""
    exec_seconds = _validate_jobset_args(args)
    exec_str = format_kwok_pod_duration(exec_seconds, min_seconds=0.1)

    if args.jobsets == 0:
        return [], 0

    min_node_cpu = min(w.node_cpu for w in topology.workers)
    min_node_mem = min(w.node_memory_gb for w in topology.workers)
    eff_min_cpu = min(args.min_cpu, min_node_cpu)
    eff_max_cpu = min(max(eff_min_cpu, args.max_cpu), min_node_cpu)
    eff_min_mem = min(args.min_mem_gb, min_node_mem)
    eff_max_mem = min(max(eff_min_mem, args.max_mem_gb), min_node_mem)

    pods_span = max(1, args.max_pods - args.min_pods + 1)
    cpu_span = max(1, eff_max_cpu - eff_min_cpu + 1)
    mem_span = max(1, eff_max_mem - eff_min_mem + 1)
    pause_image = args.pause_image or DEFAULT_PAUSE_IMAGE

    docs: list[dict[str, Any]] = []
    total_pods = 0

    for idx in range(1, args.jobsets + 1):
        name = f"jobset-{idx:02d}"
        pods = args.min_pods + ((idx * 7 + 3) % pods_span)
        cpu = eff_min_cpu + ((idx * 3 + 1) % cpu_span)
        mem_gb = eff_min_mem + ((idx * 5 + 2) % mem_span)

        # Jointly clamp (pods, cpu, mem_gb) to fit worker quota AND discrete per-node bin-packing
        # in one wave so no JobSet can stall MultiKueue admission or serialize across waves.
        max_pack = _max_concurrent_pods_across_workers(topology, cpu, mem_gb)
        while pods > max_pack:
            cpu_slots = min(w.node_cpu // cpu for w in topology.workers)
            mem_slots = min(w.node_memory_gb // mem_gb for w in topology.workers)
            if cpu_slots <= mem_slots and cpu > eff_min_cpu:
                cpu -= 1
            elif mem_gb > eff_min_mem:
                mem_gb -= 1
            elif cpu > eff_min_cpu:
                cpu -= 1
            else:
                pods = max(1, max_pack)
                break
            max_pack = _max_concurrent_pods_across_workers(topology, cpu, mem_gb)

        # Final hard safety clamp against quota & pod-count limits.
        pods = max(
            1,
            min(
                pods,
                max_pack,
                topology.min_worker_pods,
                topology.min_worker_cpu // cpu,
                topology.min_worker_memory_gb // mem_gb,
            ),
        )

        total_pods += pods
        docs.append(
            {
                "apiVersion": "jobset.x-k8s.io/v1alpha2",
                "kind": "JobSet",
                "metadata": {
                    "name": name,
                    "namespace": topology.workload_namespace,
                    "labels": {
                        "kueue.x-k8s.io/queue-name": topology.local_queue_name,
                    },
                    "annotations": {
                        "kueue-optimizer.gke.io/pod-count": str(pods),
                        "kueue-optimizer.gke.io/pod-cpu": str(cpu),
                        "kueue-optimizer.gke.io/pod-memory": f"{mem_gb}Gi",
                    },
                },
                "spec": {
                    "replicatedJobs": [
                        {
                            "name": "workers",
                            "replicas": 1,
                            "template": {
                                "spec": {
                                    "parallelism": pods,
                                    "completions": pods,
                                    "backoffLimit": 0,
                                    "template": {
                                        "metadata": {
                                            "annotations": {
                                                "kueue-optimizer.gke.io/pod-execution-time-seconds": exec_str,
                                            }
                                        },
                                        "spec": {
                                            "restartPolicy": "Never",
                                            "containers": [
                                                {
                                                    "name": "pause",
                                                    "image": pause_image,
                                                    "resources": {
                                                        "requests": {
                                                            "cpu": str(cpu),
                                                            "memory": f"{mem_gb}Gi",
                                                        },
                                                        "limits": {
                                                            "cpu": str(cpu),
                                                            "memory": f"{mem_gb}Gi",
                                                        },
                                                    },
                                                }
                                            ],
                                        },
                                    },
                                }
                            },
                        }
                    ]
                },
            }
        )

    return docs, total_pods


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
    errs = cleanup_multikueue_workloads_via_api(federation, delete_namespace=True)
    if errs:
        raise RuntimeError("MultiKueue workload cleanup failed:\n  - " + "\n  - ".join(errs))
    print(
        f"==> Cleaned up workloads and MultiKueue objects across {1 + federation.topology.worker_count} chamber(s).",
        flush=True,
    )


def _capture_and_run_report(
    federation: MultiKueueFederation,
    *,
    start_epoch: float,
    end_epoch: float,
    jobset_count: int,
    total_pods: int,
    json_out: str | None,
) -> int:
    """Capture immediate snapshots + wait for Prometheus scrapes concurrently, then run report in-process."""
    topo = federation.topology
    snapshots = capture_federation_end_snapshots(federation, eval_epoch=end_epoch, timeout=15.0)
    collect_and_report_multikueue_metrics(
        federation,
        start_epoch=start_epoch,
        end_epoch=end_epoch,
        workload_namespace=topo.workload_namespace,
        queueing_strategy=topo.queueing_strategy,
        jobset_count=jobset_count,
        total_pods=total_pods,
        json_out=json_out,
        end_snapshots=snapshots,
        worker_target_cls=WorkerTarget,
        collect_fn=collect_multikueue_metrics,
        compute_fn=compute_multikueue_report,
        print_fn=print_multikueue_report,
    )
    return 0


def _resolve_worker_count(
    args: argparse.Namespace,
    worker_namespaces: list[str] | None,
    worker_cluster_names: list[str] | None,
) -> int:
    if args.workers is not None:
        return int(args.workers)
    if worker_namespaces is not None:
        return len(worker_namespaces)
    if worker_cluster_names is not None:
        return len(worker_cluster_names)
    return env_int("WORKER_COUNT", 3)


def _manager_unreachable_error(
    now_mono: float,
    *,
    watch_start_mono: float,
    watch_timeout_sec: float | None,
    last_progress_mono: float,
    stall_timeout_sec: float,
    manager_namespace: str,
) -> str | None:
    """Return the error to raise when the manager chamber is unreachable past a watch deadline, else None."""
    if watch_timeout_sec is not None and (now_mono - watch_start_mono) >= watch_timeout_sec:
        return (
            f"Timed out after {watch_timeout_sec:.0f}s waiting for MultiKueue JobSets to finish "
            f"(manager chamber '{manager_namespace}' unreachable)."
        )
    if (now_mono - last_progress_mono) >= stall_timeout_sec:
        return (
            f"MultiKueue demo watch stalled for {now_mono - last_progress_mono:.0f}s: "
            f"manager chamber '{manager_namespace}' remains unreachable."
        )
    return None


# Tracks the most recent SIGTERM/SIGHUP handled by `main()` so CLI exit uses 143 / 129 instead of 130.
_LAST_TERM_SIGNAL: int | None = None


def _keyboard_interrupt_exit_code() -> int:
    sig = _LAST_TERM_SIGNAL
    if sig is not None and sig > 0:
        return 128 + int(sig)
    return 128 + int(signal.SIGINT)


def main(argv: list[str] | None = None) -> int:
    global _LAST_TERM_SIGNAL
    _LAST_TERM_SIGNAL = None
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    worker_namespaces = split_csv_arg(args.worker_namespaces)
    worker_cluster_names = split_csv_arg(args.worker_cluster_names)
    worker_count = _resolve_worker_count(args, worker_namespaces, worker_cluster_names)
    explicit_dry_run = bool(getattr(args, "_dry_run_explicit", False))
    is_cleanup_mode = bool(args.cleanup or args.cleanup_workloads)

    topology = build_multikueue_topology(
        worker_count=worker_count,
        namespace_prefix=args.namespace_prefix,
        manager_namespace=args.manager_namespace,
        worker_namespaces=worker_namespaces,
        worker_cluster_names=worker_cluster_names,
        base_port=args.base_port,
        base_prometheus_port=args.base_prometheus_port,
        base_registry_port=args.base_registry_port,
        nodes_per_worker=1 if is_cleanup_mode else args.nodes,
        node_cpu=1 if is_cleanup_mode else args.node_cpu,
        node_memory_gb=1 if is_cleanup_mode else args.node_memory_gb,
        node_pods=1 if is_cleanup_mode else args.node_pods,
        workload_namespace=args.workload_namespace,
        resource_flavor_name=args.resource_flavor,
        cluster_queue_name=args.cluster_queue,
        local_queue_name=args.local_queue,
        admission_check_name=args.admission_check,
        multikueue_config_name=args.multikueue_config,
        queueing_strategy="StrictFIFO" if is_cleanup_mode else normalize_queueing_strategy(args.queueing_mode),
    )

    # Evaluate --cleanup and --cleanup-workloads before deploy-only controller checks and DRY_RUN=true env var,
    # while honoring an explicit CLI --dry-run as a non-destructive cleanup preview.
    if args.cleanup:
        if explicit_dry_run:
            ns_list = [topology.manager_namespace, *(w.chamber_namespace for w in topology.workers)]
            print(f"[dry-run] Would tear down MultiKueue chambers: {', '.join(ns_list)}")
            return 0
        with termination_signal_handlers():
            federation = create_multikueue_federation(topology)
            try:
                errs = federation.cleanup_chambers(only_created=False)
            finally:
                federation.close()
            if errs:
                raise RuntimeError("MultiKueue chamber cleanup failed:\n  - " + "\n  - ".join(errs))
        return 0

    if args.cleanup_workloads:
        if explicit_dry_run:
            ns_list = [topology.manager_namespace, *(w.chamber_namespace for w in topology.workers)]
            print(
                f"[dry-run] Would delete workloads and MultiKueue objects across "
                f"{len(ns_list)} chamber(s) (workload namespace '{topology.workload_namespace}'): "
                f"{', '.join(ns_list)}"
            )
            return 0
        with termination_signal_handlers():
            federation = create_multikueue_federation(topology)
            try:
                _cleanup_multikueue_workloads(federation)
            finally:
                federation.close()
        return 0

    if args.setup_only and args.cleanup_after:
        parser.error("--setup-only leaves the federation running and cannot be combined with --cleanup-after.")

    if args.skip_chamber_deploy:
        deploy_only_set: list[str] = []
        if args.fair_sharing is not None:
            deploy_only_set.append("--fair-sharing / --no-fair-sharing")
        if args.fair_sharing_strategies and str(args.fair_sharing_strategies).strip():
            deploy_only_set.append("--fair-sharing-strategies")
        if args.kueue_feature_gates and str(args.kueue_feature_gates).strip():
            deploy_only_set.append("--kueue-feature-gates")
        if args.kueue_image and str(args.kueue_image).strip():
            deploy_only_set.append("--kueue-image")
        if args.manager_kueue_image and str(args.manager_kueue_image).strip():
            deploy_only_set.append("--manager-kueue-image")
        if args.worker_kueue_image and str(args.worker_kueue_image).strip():
            deploy_only_set.append("--worker-kueue-image")
        if args.kueue_build_dir is not None:
            deploy_only_set.append("--kueue-build-dir")
        if deploy_only_set:
            parser.error(
                f"{', '.join(deploy_only_set)} cannot be combined with --skip-chamber-deploy "
                "because Kueue controller images and configuration are only applied when deploying chambers."
            )

    enable_fair_sharing = resolve_fair_sharing_arg(
        args.fair_sharing,
        args.skip_chamber_deploy,
        parser,
    )

    if args.cleanup_after:
        args.no_cleanup = False
        args.watch = True
    elif args.setup_only or args.skip_chamber_deploy or not args.watch:
        args.no_cleanup = True

    # Validate watch-timeout and JobSet sizing/duration flags BEFORE --dry-run and BEFORE deploying chambers.
    watch_timeout_sec: float | None = None
    if args.watch_timeout is not None and str(args.watch_timeout).strip():
        watch_timeout_sec = parse_duration_seconds(args.watch_timeout)
        if watch_timeout_sec is None or watch_timeout_sec <= 0.0:
            raise ValueError(f"--watch-timeout must be > 0, got {args.watch_timeout!r}")

    exec_seconds: float | None = None
    if not args.setup_only:
        exec_seconds = _validate_jobset_args(args)

    if args.dry_run:
        return _render_dry_run(topology, args, enable_fair_sharing=enable_fair_sharing)

    federation = create_multikueue_federation(
        topology,
        scrape_interval=args.scrape_interval,
        registry_memory_limit=args.registry_memory_limit,
        resource_profile=args.resource_profile,
        kueue_image=args.kueue_image,
        kueue_build_dir=args.kueue_build_dir,
        manager_kueue_image=args.manager_kueue_image,
        worker_kueue_image=args.worker_kueue_image,
        enable_fair_sharing=enable_fair_sharing,
        fair_sharing_strategies=args.fair_sharing_strategies if (args.fair_sharing_strategies or "").strip() else None,
        kueue_feature_gates=args.kueue_feature_gates if (args.kueue_feature_gates or "").strip() else None,
    )

    worker_manifests_by_cluster: dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]] | None = None
    worker_node_docs: dict[str, list[dict[str, Any]]] | None = None
    if not args.skip_chamber_deploy:
        worker_manifests_by_cluster = {
            w_spec.cluster_name: build_worker_chamber_manifests(
                topology,
                w_spec,
                enable_fair_sharing=enable_fair_sharing,
            )
            for w_spec in topology.workers
        }
        worker_node_docs = {
            c_name: pair[0] for c_name, pair in worker_manifests_by_cluster.items()
        }

    should_cleanup = not args.no_cleanup
    failed_jobsets = 0
    report_exit_code = 0

    # Convert SIGTERM/SIGHUP into KeyboardInterrupt so managed_multikueue_chambers finally cleanup
    # always runs, while recording the signal so CLI exit uses 143 (SIGTERM) / 129 (SIGHUP).
    def _outer_sigterm(signum: int, _frame: Any) -> None:
        global _LAST_TERM_SIGNAL
        _LAST_TERM_SIGNAL = int(signum)
        sig_label = signal.Signals(signum).name if signum in signal.Signals._value2member_map_ else str(signum)
        raise KeyboardInterrupt(f"Received {sig_label}")

    is_main = threading.current_thread() is threading.main_thread()
    old_outer_signals: list[tuple[signal.Signals, Any]] = []
    if is_main:
        for sig_name in ("SIGTERM", "SIGHUP"):
            sig = getattr(signal, sig_name, None)
            if sig is None:
                continue
            try:
                prev = signal.signal(sig, _outer_sigterm)
                old_outer_signals.append((sig, prev))
            except BaseException:
                for prev_sig, prev_h in reversed(old_outer_signals):
                    signal.signal(prev_sig, prev_h)
                raise
    try:
        with managed_multikueue_chambers(
            federation,
            skip_deploy=args.skip_chamber_deploy,
            should_cleanup=should_cleanup,
            worker_initial_nodes=worker_node_docs,
        ):
            if args.skip_chamber_deploy:
                live_fs = federation.manager.detect_live_fair_sharing_enabled()
                if live_fs is not None:
                    enable_fair_sharing = live_fs
                worker_manifests_by_cluster = {
                    w_spec.cluster_name: build_worker_chamber_manifests(
                        topology,
                        w_spec,
                        enable_fair_sharing=enable_fair_sharing,
                    )
                    for w_spec in topology.workers
                }

            conn_status = configure_multikueue_federation(
                federation,
                enable_fair_sharing=enable_fair_sharing,
                cleanup_existing_workloads=True,
                worker_manifests_by_cluster=worker_manifests_by_cluster,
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
                if jobset_docs:
                    print(
                        f"==> Submitting {len(jobset_docs)} JobSets ({total_pods} total pods) to management cluster "
                        f"'{topology.manager_namespace}' namespace '{topology.workload_namespace}' "
                        f"(LocalQueue: '{topology.local_queue_name}' -> MultiKueue -> {topology.worker_count} workers)...",
                        flush=True,
                    )
                else:
                    print("==> 0 JobSets requested (--jobsets 0); skipping submission and metrics report.", flush=True)
                demo_start_epoch = time.time()
                if jobset_docs:
                    federation.manager.apply_manifests_parallel(jobset_docs, max_workers=16)

                if args.watch and jobset_docs:
                    print(
                        f"\n==> Watching {len(jobset_docs)} JobSets across manager + {topology.worker_count} workers...",
                        flush=True,
                    )
                    watch_start_mono = time.monotonic()
                    eff_exec = float(exec_seconds or 10.0)
                    stall_timeout_sec = max(120.0, eff_exec * 4.0)
                    last_progress_mono = watch_start_mono
                    last_done_count = -1
                    worker_unreachable_polls: dict[str, int] = {w.cluster_name: 0 for w in topology.workers}
                    worker_reconnect_attempts: dict[str, int] = {w.cluster_name: 0 for w in topology.workers}
                    max_worker_reconnect_attempts = 5

                    while True:
                        st_snap = query_multikueue_status(federation, include_kueue_workloads=False, fast_fail=True)
                        m_st = st_snap.manager_status
                        if not m_st.reachable:
                            now_mono = time.monotonic()
                            if watch_timeout_sec is not None and (now_mono - watch_start_mono) >= watch_timeout_sec:
                                raise RuntimeError(
                                    f"Timed out after {watch_timeout_sec:.0f}s waiting for MultiKueue JobSets to finish "
                                    f"(manager chamber '{topology.manager_namespace}' unreachable)."
                                )
                            print(
                                f"  [MultiKueue] Manager chamber '{topology.manager_namespace}' unreachable; "
                                "reconnecting port-forward...",
                                flush=True,
                            )
                            reconnect_ok = False
                            try:
                                federation.manager.ensure_kwok_connection()
                                reconnect_ok = True
                            except Exception as exc:
                                print(
                                    f"  [MultiKueue] Manager reconnect failed: {exc}",
                                    file=sys.stderr,
                                    flush=True,
                                )
                            now_mono = time.monotonic()
                            err_msg = _manager_unreachable_error(
                                now_mono,
                                watch_start_mono=watch_start_mono,
                                watch_timeout_sec=watch_timeout_sec,
                                last_progress_mono=last_progress_mono,
                                stall_timeout_sec=stall_timeout_sec,
                                manager_namespace=topology.manager_namespace,
                            )
                            if err_msg is not None:
                                raise RuntimeError(err_msg)
                            time.sleep(1.0 if reconnect_ok else 3.0)
                            continue

                        m_adm = m_st.cq_admitted_by_name.get(topology.cluster_queue_name, m_st.workloads_admitted)
                        m_pend = m_st.cq_pending_by_name.get(topology.cluster_queue_name, m_st.workloads_pending)
                        res_part = f",res={m_st.workloads_quota_reserved}" if m_st.workloads_quota_reserved else ""
                        worker_parts = []
                        total_running_pods = 0
                        workers_to_reconnect: list[str] = []
                        for w in topology.workers:
                            w_st = st_snap.worker_statuses.get(w.cluster_name)
                            if w_st is not None:
                                worker_unreachable_polls[w.cluster_name] = 0
                                worker_reconnect_attempts[w.cluster_name] = 0
                                total_running_pods += w_st.pods_running
                                pods_part = f"{w_st.pods_running}r/{w_st.pods_pending}p"
                            else:
                                worker_unreachable_polls[w.cluster_name] = (
                                    worker_unreachable_polls.get(w.cluster_name, 0) + 1
                                )
                                streak = worker_unreachable_polls[w.cluster_name]
                                attempts = worker_reconnect_attempts.get(w.cluster_name, 0)
                                if attempts < max_worker_reconnect_attempts and (streak == 1 or streak % 3 == 0):
                                    workers_to_reconnect.append(w.cluster_name)
                                pods_part = "unreachable"
                            worker_parts.append(
                                f"{w.cluster_name}:"
                                f"disp={st_snap.dispatched_by_worker.get(w.cluster_name, 0)}/"
                                f"fin={st_snap.finished_by_worker.get(w.cluster_name, 0)},"
                                f"pods={pods_part}"
                            )
                        done_count = m_st.jobsets_completed + m_st.jobsets_failed
                        print(
                            f"  [MultiKueue] Mgr JobSets Done: "
                            f"{done_count:2d}/{len(jobset_docs):2d} "
                            f"(ok={m_st.jobsets_completed}, fail={m_st.jobsets_failed}) | "
                            f"Mgr CQ[adm={m_adm:2d}{res_part},pend={m_pend:2d}] | "
                            + " | ".join(worker_parts),
                            flush=True,
                        )
                        if done_count >= len(jobset_docs):
                            failed_jobsets = m_st.jobsets_failed
                            print(
                                f"==> All {len(jobset_docs)} JobSets reached terminal state "
                                f"(completed={m_st.jobsets_completed}, failed={m_st.jobsets_failed})!",
                                flush=True,
                            )
                            break

                        reconnected_any = False
                        if workers_to_reconnect:
                            def _reconnect_worker(c_name: str) -> tuple[str, bool, Exception | None]:
                                w_mgr = federation.workers.get(c_name)
                                if w_mgr is None:
                                    return c_name, False, None
                                try:
                                    w_mgr.ensure_kwok_connection()
                                    return c_name, True, None
                                except Exception as exc:
                                    return c_name, False, exc

                            for c_name in workers_to_reconnect:
                                if c_name in federation.workers:
                                    worker_reconnect_attempts[c_name] = worker_reconnect_attempts.get(c_name, 0) + 1
                            if len(workers_to_reconnect) > 1:
                                with ThreadPoolExecutor(max_workers=len(workers_to_reconnect)) as rc_pool:
                                    rc_results = list(rc_pool.map(_reconnect_worker, workers_to_reconnect))
                            else:
                                rc_results = [_reconnect_worker(workers_to_reconnect[0])]
                            for c_name, ok, exc in rc_results:
                                if ok:
                                    reconnected_any = True
                                elif exc is not None:
                                    print(
                                        f"  [MultiKueue] Worker '{c_name}' reconnect attempt "
                                        f"{worker_reconnect_attempts[c_name]}/{max_worker_reconnect_attempts} failed: {exc}",
                                        file=sys.stderr,
                                        flush=True,
                                    )

                        now_mono = time.monotonic()
                        if (
                            reconnected_any
                            and done_count <= last_done_count
                            and total_running_pods == 0
                            and (now_mono - last_progress_mono) >= stall_timeout_sec
                        ):
                            # Re-poll once after slow reconnects so stall timeout is evaluated against a
                            # fresh post-reconnect snapshot rather than stale pre-reconnect counts.
                            fresh_snap = query_multikueue_status(
                                federation, include_kueue_workloads=False, fast_fail=True
                            )
                            if fresh_snap.manager_status.reachable:
                                st_snap = fresh_snap
                                m_st = fresh_snap.manager_status
                                done_count = m_st.jobsets_completed + m_st.jobsets_failed
                                total_running_pods = sum(
                                    ws.pods_running for ws in fresh_snap.worker_statuses.values()
                                )
                                for w_name in fresh_snap.worker_statuses:
                                    worker_unreachable_polls[w_name] = 0
                                    worker_reconnect_attempts[w_name] = 0
                                if done_count >= len(jobset_docs):
                                    failed_jobsets = m_st.jobsets_failed
                                    print(
                                        f"==> All {len(jobset_docs)} JobSets reached terminal state "
                                        f"(completed={m_st.jobsets_completed}, failed={m_st.jobsets_failed})!",
                                        flush=True,
                                    )
                                    break
                                now_mono = time.monotonic()
                        if done_count > last_done_count or total_running_pods > 0:
                            last_done_count = done_count
                            last_progress_mono = now_mono
                        elif (now_mono - last_progress_mono) >= stall_timeout_sec:
                            raise RuntimeError(
                                f"MultiKueue demo watch stalled for {now_mono - last_progress_mono:.0f}s with "
                                f"{done_count}/{len(jobset_docs)} JobSets completed, 0 running worker pods, "
                                f"and {len(st_snap.worker_statuses)}/{topology.worker_count} reachable worker(s)."
                            )

                        if watch_timeout_sec is not None and (now_mono - watch_start_mono) >= watch_timeout_sec:
                            raise RuntimeError(
                                f"Timed out after {watch_timeout_sec:.0f}s waiting for MultiKueue JobSets to finish "
                                f"({done_count}/{len(jobset_docs)} completed)."
                            )

                        time.sleep(3.0)

                demo_end_epoch = time.time()
                if args.watch and jobset_docs:
                    report_exit_code = _capture_and_run_report(
                        federation,
                        start_epoch=demo_start_epoch,
                        end_epoch=demo_end_epoch,
                        jobset_count=len(jobset_docs),
                        total_pods=total_pods,
                        json_out=args.metrics_json_out,
                    )
    finally:
        for sig, prev_h in reversed(old_outer_signals):
            signal.signal(sig, prev_h)

    if failed_jobsets > 0:
        print(
            f"ERROR: {failed_jobsets} JobSet(s) failed during MultiKueue run.",
            file=sys.stderr,
            flush=True,
        )

    if should_cleanup:
        return 1 if failed_jobsets > 0 else report_exit_code

    print("")
    print(f"MultiKueue chambers kept running (manager='{topology.manager_namespace}'):")
    print("  Note: background port-forwards stopped on exit; restart port-forwarding before running kubectl.")
    print(f"  Manager KUBECONFIG={federation.manager.kubeconfig_path}")
    print(f"  make port-forward NAMESPACE={topology.manager_namespace} LOCAL_APISERVER_PORT={topology.manager_apiserver_port}")
    for w_spec, w_mgr in federation.ordered_workers:
        print(
            f"  Worker '{w_spec.cluster_name}': ns={w_spec.chamber_namespace}, "
            f"port={w_spec.apiserver_port}, kubeconfig={w_mgr.kubeconfig_path}"
        )
        print(
            f"    make port-forward NAMESPACE={w_spec.chamber_namespace} LOCAL_APISERVER_PORT={w_spec.apiserver_port}"
        )
    print("")
    print("To inspect MultiKueue clusters, queues, and workloads on management (after restarting port-forward):")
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
    except KeyboardInterrupt:
        print("\nInterrupted.", file=sys.stderr, flush=True)
        sys.exit(_keyboard_interrupt_exit_code())
    except subprocess.TimeoutExpired as exc:
        print(f"ERROR: Subprocess timed out after {exc.timeout}s: {exc.cmd}", file=sys.stderr, flush=True)
        sys.exit(1)
    except subprocess.CalledProcessError as exc:
        sys.exit(exc.returncode or 1)
    except (RuntimeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
