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

"""Aggregate key Kueue Prometheus and physical saturation statistics across MultiKueue worker chambers."""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import sys

from chamber.constants import DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX, validate_dns_label
from chamber.multikueue import _manager_chamber_namespace, build_multikueue_topology
from metrics.multikueue import (
    WorkerTarget,
    build_worker_targets_from_args,
    collect_multikueue_metrics,
    compute_multikueue_report,
    print_multikueue_report,
)


def _split_csv_arg(val: str | None, *, preserve_empty: bool = True) -> list[str] | None:
    """Split a comma-separated CLI value, preserving positional empty slots by default."""
    if val is None or not val.strip():
        return None
    parts = [part.strip() for part in val.split(",")]
    if not preserve_empty:
        parts = [p for p in parts if p]
    return parts or None


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Aggregate key Kueue Prometheus and physical saturation statistics across multiple "
            "MultiKueue worker chambers (and optional management chamber)."
        )
    )
    parser.add_argument(
        "--namespace-prefix",
        default=DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX,
        help=(
            "Chamber namespace prefix used when --worker-namespaces / --manager-namespace are omitted "
            f"(default: {DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX})"
        ),
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=3,
        help="Number of default worker chambers when --worker-namespaces is omitted (default: 3)",
    )
    parser.add_argument(
        "--manager-namespace",
        default=None,
        help='Host namespace of the MultiKueue management chamber (default: <namespace-prefix>-mgr; pass "" to omit the management chamber)',
    )
    parser.add_argument(
        "--worker-namespaces",
        default=None,
        help="Comma-separated worker chamber host namespaces (default: <prefix>-worker-01..NN)",
    )
    parser.add_argument(
        "--worker-cluster-names",
        default=None,
        help="Comma-separated MultiKueueCluster names matching --worker-namespaces",
    )
    parser.add_argument(
        "--manager-prometheus-url",
        default=None,
        help="Optional Prometheus URL for management chamber (auto port-forwards if omitted)",
    )
    parser.add_argument(
        "--worker-prometheus-urls",
        default=None,
        help="Optional comma-separated Prometheus URLs matching --worker-namespaces",
    )
    parser.add_argument(
        "--manager-snapshot-json",
        default="",
        help="Optional test-end Cluster snapshot JSON for management chamber",
    )
    parser.add_argument(
        "--worker-snapshot-jsons",
        default=None,
        help="Optional comma-separated test-end Cluster snapshot JSON paths for worker chambers",
    )
    parser.add_argument(
        "--manager-kubeconfig",
        default="",
        help="Optional kubeconfig path for management KWOK apiserver",
    )
    parser.add_argument(
        "--worker-kubeconfigs",
        default=None,
        help="Optional comma-separated kubeconfig paths for worker KWOK apiservers",
    )
    parser.add_argument(
        "--workload-namespace",
        default="ai-lab",
        help="Workload namespace inside the MultiKueue chambers (default: ai-lab)",
    )
    parser.add_argument(
        "--queueing-strategy",
        default="",
        help="ClusterQueue queueingStrategy label for display",
    )
    parser.add_argument(
        "--start-epoch",
        type=float,
        required=True,
        help="Evaluation window start Unix epoch seconds",
    )
    parser.add_argument(
        "--end-epoch",
        type=float,
        required=True,
        help="Evaluation window end Unix epoch seconds",
    )
    parser.add_argument(
        "--query-end-epoch",
        type=float,
        default=None,
        help="Optional Prometheus query upper bound (after final scrape) to capture trailing counters",
    )
    parser.add_argument(
        "--step",
        type=float,
        default=1.0,
        help="Prometheus range query step in seconds (default: 1)",
    )
    parser.add_argument(
        "--jobset-count",
        type=int,
        default=0,
        help="Total JobSets submitted to the management cluster (display metadata)",
    )
    parser.add_argument(
        "--total-pods",
        type=int,
        default=0,
        help="Total workload pods across submitted JobSets (display metadata)",
    )
    parser.add_argument(
        "--json-out",
        default=None,
        help="Optional output path to write the full structured MultiKueue aggregation report JSON",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.worker_namespaces is not None and not args.worker_namespaces.strip():
        raise ValueError(
            "--worker-namespaces cannot be empty; omit the flag to use default worker namespaces."
        )
    explicit_worker_ns = _split_csv_arg(args.worker_namespaces, preserve_empty=True)
    explicit_cluster_names = _split_csv_arg(args.worker_cluster_names, preserve_empty=True)
    explicit_prom_urls = _split_csv_arg(args.worker_prometheus_urls, preserve_empty=True)
    explicit_snap_jsons = _split_csv_arg(args.worker_snapshot_jsons, preserve_empty=True)
    explicit_kubeconfigs = _split_csv_arg(args.worker_kubeconfigs, preserve_empty=True)

    # Distinguish omitted `--manager-namespace` (None -> default `<prefix>-mgr`) from explicit
    # `--manager-namespace ""` (intentionally omit the management chamber).
    omit_manager = args.manager_namespace is not None and not args.manager_namespace.strip()

    if explicit_worker_ns is not None:
        worker_targets = build_worker_targets_from_args(
            worker_namespaces=explicit_worker_ns,
            worker_cluster_names=explicit_cluster_names,
            worker_prometheus_urls=explicit_prom_urls,
            worker_snapshot_jsons=explicit_snap_jsons,
            worker_kubeconfigs=explicit_kubeconfigs,
        )
        if omit_manager:
            mgr_ns = ""
        elif args.manager_namespace is not None:
            mgr_ns = validate_dns_label(args.manager_namespace, "manager namespace")
        else:
            clean_prefix = validate_dns_label(args.namespace_prefix, "namespace prefix")
            mgr_ns = _manager_chamber_namespace(clean_prefix)
        if mgr_ns and mgr_ns in {wt.chamber_namespace for wt in worker_targets}:
            raise ValueError(
                f"Manager namespace '{mgr_ns}' collides with one of --worker-namespaces."
            )
    else:
        topo = build_multikueue_topology(
            worker_count=args.workers,
            namespace_prefix=args.namespace_prefix,
            manager_namespace=None if omit_manager else args.manager_namespace,
            worker_cluster_names=explicit_cluster_names,
            workload_namespace=args.workload_namespace,
        )
        mgr_ns = "" if omit_manager else topo.manager_namespace
        worker_targets = build_worker_targets_from_args(
            worker_namespaces=[w.chamber_namespace for w in topo.workers],
            worker_cluster_names=[w.cluster_name for w in topo.workers],
            worker_prometheus_urls=explicit_prom_urls,
            worker_snapshot_jsons=explicit_snap_jsons,
            worker_kubeconfigs=explicit_kubeconfigs,
        )

    manager_target = (
        WorkerTarget(
            cluster_name="manager",
            chamber_namespace=mgr_ns,
            prometheus_url=args.manager_prometheus_url,
            snapshot_json_path=args.manager_snapshot_json,
            kubeconfig_path=args.manager_kubeconfig,
        )
        if mgr_ns
        else None
    )

    if not math.isfinite(args.start_epoch) or not math.isfinite(args.end_epoch):
        raise ValueError(
            f"start_epoch ({args.start_epoch}) and end_epoch ({args.end_epoch}) must be finite."
        )
    if not math.isfinite(args.step) or args.step <= 0.0:
        raise ValueError(f"step ({args.step}) must be > 0.")
    if args.query_end_epoch is not None:
        q_end = float(args.query_end_epoch)
        if not math.isfinite(q_end):
            raise ValueError(f"query_end_epoch ({args.query_end_epoch}) must be finite.")
        if q_end >= float(args.end_epoch) and q_end.is_integer():
            # Pad integer-truncated scrape epochs by +1s so fractional scrapes in [q, q+1) are included.
            q_end = q_end + 1.0
    else:
        q_end = float(args.end_epoch) + 1.0
    if mgr_ns:
        print(
            f"==> Collecting MultiKueue Prometheus & cluster snapshot data from manager '{mgr_ns}' "
            f"and {len(worker_targets)} worker chamber(s)...",
            flush=True,
        )
    else:
        print(
            f"==> Collecting MultiKueue Prometheus & cluster snapshot data from "
            f"{len(worker_targets)} worker chamber(s) (manager omitted)...",
            flush=True,
        )
    bundle = collect_multikueue_metrics(
        worker_targets=worker_targets,
        manager_target=manager_target,
        start_epoch=args.start_epoch,
        end_epoch=args.end_epoch,
        query_end_epoch=q_end,
        step=args.step,
    )
    report = compute_multikueue_report(
        bundle,
        manager_namespace=mgr_ns,
        workload_namespace=args.workload_namespace,
        queueing_strategy=args.queueing_strategy,
        jobset_count=args.jobset_count,
        total_pods=args.total_pods,
    )
    print_multikueue_report(report)

    if args.json_out:
        out_path = Path(args.json_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(f"Wrote MultiKueue aggregation report JSON to {out_path}", flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (RuntimeError, ValueError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
