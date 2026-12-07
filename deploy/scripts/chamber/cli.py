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

"""Shared CLI flags, Fair Sharing resolution, and managed chamber lifecycle context manager."""

from __future__ import annotations

import argparse
from collections.abc import Iterator
from contextlib import contextmanager
import os
from pathlib import Path
import sys
from typing import Any

from chamber.constants import (
    DEFAULT_APISERVER_PORT,
    DEFAULT_CHAMBER_NAMESPACE,
    DEFAULT_PAUSE_IMAGE,
    DEFAULT_REGISTRY_BASE_PORT,
    DEFAULT_REGISTRY_MEMORY_LIMIT,
    DEFAULT_RESOURCE_PROFILE,
    DEFAULT_SCRAPE_INTERVAL,
    NODEPORT_MAX,
    NODEPORT_MIN,
    VALID_RESOURCE_PROFILES,
)
from chamber.lifecycle import ChamberManager, termination_signal_handlers
from chamber.parsers import env_bool, env_int, env_str, resolve_fair_sharing_setting


def add_queueing_and_fair_sharing_args(
    parser: argparse.ArgumentParser,
    default_queueing_mode: str,
    *,
    include_admission_fair_sharing: bool = True,
) -> None:
    """Register queueing strategy and Fair Sharing flags shared across single-chamber and MultiKueue CLIs."""
    default_q_mode = env_str("QUEUEING_MODE", env_str("QUEUEING_STRATEGY", default_queueing_mode))
    parser.add_argument(
        "--queueing-mode",
        "--queueing-strategy",
        "--mode",
        "--strategy",
        dest="queueing_mode",
        default=default_q_mode,
        help=f"ClusterQueue queueing strategy: StrictFIFO (strict-fifo) or BestEffortFIFO (best-effort) (default: {default_q_mode})",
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
        help=(
            "Enable Preemption-Based Fair Sharing in Kueue controller configuration "
            "(default: follows FAIR_SHARING env or scenario Configuration if present, else enabled; "
            "pass --no-fair-sharing for Classical Preemption)"
        ),
    )
    parser.add_argument(
        "--fair-sharing-strategies",
        default=os.environ.get("FAIR_SHARING_STRATEGIES"),
        help=(
            "Comma-separated Kueue fairSharing.preemptionStrategies override "
            "(e.g. 'LessThanOrEqualToFinalShare', 'LessThanInitialShare', or "
            "'LessThanOrEqualToFinalShare,LessThanInitialShare')"
        ),
    )
    if include_admission_fair_sharing:
        parser.add_argument(
            "--admission-fair-sharing",
            dest="admission_fair_sharing",
            action=argparse.BooleanOptionalAction,
            default=None,
            help=(
                "Enable or disable Kueue admissionFairSharing in controller_manager_config.yaml "
                "(auto-enabled when scenario Configuration sets admissionFairSharing or any --afs-* flag is passed)"
            ),
        )
        parser.add_argument(
            "--afs-usage-half-life",
            default=os.environ.get("AFS_USAGE_HALF_LIFE"),
            help="Kueue admissionFairSharing.usageHalfLifeTime (e.g. '20s', '5m', '0s'; scaled by 1/--speedup)",
        )
        parser.add_argument(
            "--afs-sampling-interval",
            default=os.environ.get("AFS_SAMPLING_INTERVAL"),
            help="Kueue admissionFairSharing.usageSamplingInterval (e.g. '1s', '5m'; scaled by 1/--speedup)",
        )
        parser.add_argument(
            "--afs-resource-weights",
            default=os.environ.get("AFS_RESOURCE_WEIGHTS"),
            help="Comma-separated admissionFairSharing.resourceWeights (e.g. 'google.com/tpu=1,cpu=0,memory=0')",
        )


def add_resource_profile_arg(
    parser: argparse.ArgumentParser,
    *,
    help_text: str | None = None,
) -> None:
    """Register the shared --resource-profile CLI flag backed by CHAMBER_RESOURCE_PROFILE."""
    default_profile = env_str("CHAMBER_RESOURCE_PROFILE", DEFAULT_RESOURCE_PROFILE).lower()
    parser.add_argument(
        "--resource-profile",
        type=str.lower,
        choices=VALID_RESOURCE_PROFILES,
        default=default_profile,
        help=help_text
        or (
            "Host-cluster container request profile for chamber control-plane Deployments: "
            "'default' (6.89 vCPU / 10.12 GiB per chamber for large GKE benchmarks) or "
            "'small' (0.75 vCPU / 1.19 GiB per chamber for local kind and CI runners; "
            f"default: {DEFAULT_RESOURCE_PROFILE}, or CHAMBER_RESOURCE_PROFILE env)"
        ),
    )


def add_common_chamber_args(
    parser: argparse.ArgumentParser,
    default_workload_namespace: str,
    default_queueing_mode: str,
    default_pause_image: str | None = DEFAULT_PAUSE_IMAGE,
) -> None:
    """Register CLI flags shared across chamber runner scripts (testrunner.py and demo.py)."""
    default_ns = env_str("NAMESPACE", DEFAULT_CHAMBER_NAMESPACE)
    default_wl_ns = env_str("WORKLOAD_NAMESPACE", default_workload_namespace)
    default_port = env_int("LOCAL_APISERVER_PORT", DEFAULT_APISERVER_PORT)
    default_scrape = env_str("PROMETHEUS_SCRAPE_INTERVAL", DEFAULT_SCRAPE_INTERVAL)

    parser.add_argument(
        "--namespace",
        default=default_ns,
        help=f"Host cluster namespace for the kueue-optimizer chamber (default: {default_ns})",
    )
    parser.add_argument(
        "--workload-namespace",
        default=default_wl_ns,
        help=f"Namespace inside the KWOK cluster for queues and workloads (default: {default_wl_ns})",
    )
    add_queueing_and_fair_sharing_args(
        parser,
        default_queueing_mode=default_queueing_mode,
        include_admission_fair_sharing=True,
    )
    parser.add_argument(
        "--pause-image",
        default=env_str("PAUSE_IMAGE", default_pause_image) if default_pause_image else os.environ.get("PAUSE_IMAGE"),
        help="Container image for simulated KWOK pods",
    )
    parser.add_argument(
        "--scrape-interval",
        default=default_scrape,
        help=(
            f"Prometheus scrape interval for Kueue metrics (default: {default_scrape}; testrunner.py "
            "automatically uses 2s for single-chamber and MultiKueue replays planned to last at most 120s "
            "when neither this flag nor PROMETHEUS_SCRAPE_INTERVAL is set, unless --skip-chamber-deploy "
            "reuses an existing chamber's scrape interval)"
        ),
    )
    parser.add_argument(
        "--port",
        type=int,
        default=default_port,
        help=f"Local port for port-forwarding the KWOK kube-apiserver (default: {default_port})",
    )
    parser.add_argument(
        "--prometheus-port",
        type=int,
        default=None,
        help="Local port for port-forwarding chamber Prometheus (default: 19090 + port - 16443)",
    )
    parser.add_argument(
        "--registry-port",
        type=int,
        default=None,
        help=(
            f"Kubernetes NodePort ({NODEPORT_MIN}..{NODEPORT_MAX}) & local port-forward port for the "
            f"per-chamber in-memory image registry (default: {DEFAULT_REGISTRY_BASE_PORT} + port - {DEFAULT_APISERVER_PORT})"
        ),
    )
    parser.add_argument(
        "--registry-memory-limit",
        default=env_str("REGISTRY_MEMORY_LIMIT", DEFAULT_REGISTRY_MEMORY_LIMIT),
        help=(
            "RAM limit (tmpfs sizeLimit & container memory limit, e.g. '4Gi', '8Gi') for the per-chamber "
            f"in-memory image registry (default: {DEFAULT_REGISTRY_MEMORY_LIMIT})"
        ),
    )
    add_resource_profile_arg(parser)
    parser.add_argument(
        "--kueue-image",
        default=os.environ.get("KUEUE_IMAGE"),
        help=(
            "Override image for kueue-controller-manager (accepts a local Docker image tag — automatically "
            "pushed into this chamber's in-memory registry — or a localhost:<NodePort>/... or remote registry ref)"
        ),
    )
    parser.add_argument(
        "--kueue-build-dir",
        type=Path,
        default=Path(os.environ["KUEUE_BUILD_DIR"]) if os.environ.get("KUEUE_BUILD_DIR") else None,
        help=(
            "Optional path to a local Kueue source checkout to docker-build and push into this chamber's "
            "in-memory registry before deploying kueue-controller-manager"
        ),
    )
    parser.add_argument(
        "--kueue-feature-gates",
        default=os.environ.get("KUEUE_FEATURE_GATES"),
        help=(
            "Optional comma-separated Kueue feature gate overrides rendered into controller_manager_config.yaml "
            "(e.g. 'TASReplaceMultipleFailedNodes=true')"
        ),
    )
    parser.add_argument(
        "--skip-chamber-deploy",
        "--reuse-chamber",
        action="store_true",
        default=False,
        help="Skip deploying the chamber into the host cluster and connect to an already-running chamber in --namespace",
    )
    parser.add_argument(
        "--cleanup",
        "--clean",
        action="store_true",
        default=env_bool("CLEANUP", False),
        help="Tear down an existing chamber in host namespace --namespace and exit",
    )
    parser.add_argument(
        "--cleanup-workloads",
        "--clean-workloads",
        action="store_true",
        default=env_bool("CLEANUP_WORKLOADS", False),
        help="Delete workloads and Kueue queues in the KWOK cluster and exit",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=env_bool("DRY_RUN", False),
        help="Print generated manifests and exit without applying to a cluster",
    )


def resolve_fair_sharing_arg(
    cli_fair_sharing: bool | None,
    skip_chamber_deploy: bool,
    parser: argparse.ArgumentParser,
    *,
    scenario_default: bool | None = None,
) -> bool:
    """Resolve effective --fair-sharing boolean (CLI > FAIR_SHARING env > scenario Configuration > True).

    Argparse wrapper over `chamber.parsers.resolve_fair_sharing_setting`: reports its `ValueError` through `parser.error`.
    """
    try:
        return resolve_fair_sharing_setting(
            cli_fair_sharing,
            skip_chamber_deploy=skip_chamber_deploy,
            scenario_default=scenario_default,
        )
    except ValueError as exc:
        parser.error(str(exc))


@contextmanager
def managed_chamber(
    mgr: ChamberManager,
    *,
    skip_deploy: bool,
    should_cleanup: bool,
    initial_nodes: list[dict[str, Any]] | None = None,
) -> Iterator[ChamberManager]:
    """Deploy (unless skip_deploy) and guarantee safe teardown matching testrunner/demo semantics.

    On normal exit: calls `mgr.cleanup_chamber()` if `should_cleanup` is True, otherwise `mgr.close()`.
    On exception: calls `mgr.cleanup_chamber()` only if `should_cleanup` is True AND this run created the
    namespace (`mgr.created_namespace_in_this_run`), preserving pre-existing chambers and namespaces.
    """
    with termination_signal_handlers():
        run_succeeded = False
        try:
            if not skip_deploy:
                mgr.deploy_chamber(initial_nodes=initial_nodes)
            yield mgr
            run_succeeded = True
        finally:
            if should_cleanup and run_succeeded:
                print("", flush=True)
                mgr.cleanup_chamber()
            elif should_cleanup and mgr.created_namespace_in_this_run:
                print("", flush=True)
                try:
                    mgr.cleanup_chamber()
                except Exception as cleanup_exc:
                    print(
                        f"WARNING: Chamber cleanup after error failed for '{mgr.chamber_namespace}': {cleanup_exc}",
                        file=sys.stderr,
                        flush=True,
                    )
            else:
                mgr.close()
