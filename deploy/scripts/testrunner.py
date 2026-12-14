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

"""kueue-optimizer Chamber Scraper Scenario Test Runner (`testrunner`).

Reads a scraped test case directory conforming to `SCRAPER-SCHEMA.md`
(`infra.json`, `workflows.json`, `execution-time.json` in JSON Lines format)
and replays the scenario inside a kueue-optimizer KWOK + JobSet + Kueue chamber:

1. Indexes the execution time of all workloads from `execution-time.json`
   BEFORE creating any workloads, ClusterQueues, LocalQueues, Nodes, or Pods.
2. Deploys (or reuses) a kueue-optimizer chamber and recreates the scraped cluster
   infrastructure from `infra.json` (`Node`s with exact capacity/allocatable,
   `Namespace`s, `Topology`, `ResourceFlavor`s, `Cohort`s, `ClusterQueue`s,
   and `LocalQueue`s).
3. Places any `Pod`s that were already running at the very beginning (`t0`)
   onto their recorded nodes (`spec.nodeName = payload.placement`) with their
   remaining execution time (`deletionTime - t0`, or a super-long / infinite
   duration if never deleted during the scrape).
4. Replays workflow objects (`JobSet`, `Job`, `LeaderWorkerSet`, `Deployment`,
   `RayJob`, `RayCluster`, standalone Kueue `Pod`) from `workflows.json` based
   on their timestamp offset from the beginning (`t0`):
   - Only creates top-level workflow objects that were not admitted yet
     (`workloadState == "NotAdmitted"`), or were admitted at `t0` and later
     preempted (`workloadState` transitioned to `"NotAdmitted"`).
   - Configures all pods of each created workload with the execution duration
     indexed from `execution-time.json` via the
     `kueue-optimizer.gke.io/pod-execution-time-seconds` annotation.
5. Watches workloads until completion, prints periodic status and optional
   Prometheus Kueue metrics report, and cleans up the chamber when requested.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, replace as dc_replace
import math
import os
from pathlib import Path
import subprocess
import sys
from typing import Any

import yaml

from chamber_common import (
    AdmissionFairSharingConfig,
    ChamberManager,
    ClusterStatusSnapshot,
    DEFAULT_FALLBACK_EXEC_SEC,
    DEFAULT_INFRA_PODS_NAMESPACE,
    DEFAULT_INTERRUPTED_DURATION_MULTIPLIER,
    DEFAULT_PAUSE_IMAGE,
    DEFAULT_WAIT_FOR_PODS_READY_MIN_WALL_SEC,
    InterruptedDurationOverride,
    KueueScenarioConfiguration,
    ROOT_DIR,
    WaitForPodsReadyConfig,
    add_common_chamber_args,
    docs_to_pretty_yaml,
    env_bool,
    env_str,
    format_duration_hms,
    load_chamber_extensions,
    managed_chamber,
    merge_admission_check_policies,
    normalize_queueing_strategy,
    parse_duration_seconds,
    parse_interrupted_duration_override,
    query_cluster_status,
    resolve_admission_fair_sharing_config,
    resolve_wait_for_pods_ready_config,
    termination_signal_handlers,
)
from runner.loader import (
    DEFAULT_INFINITE_POD_DURATION_SEC,
    DEFAULT_SCENARIO_DIR,
    InitialPodSpec,
    InitialWorkloadPodGroup,
    ScenarioBundle,
    ScheduledInfraEvent,
    ScheduledWorkflowDeletion,
    ScheduledWorkflowItem,
    load_scenario_bundle,
)
from runner.controller_config import (
    ChamberControllerConfig,
    has_cli_controller_override,
    resolve_chamber_controller_config,
)
from runner.multikueue_loader import is_multikueue_scenario_dir
from runner.multikueue_replay import run_multikueue_testrunner
from runner.outline import print_scenario_outline
from runner.replay import (
    ReplayResult,
    apply_scenario_queues_and_wait,
    cleanup_scenario_workloads,
    release_t0_completion_hold,
    reset_reused_chamber_workloads,
    run_scenario_replay,
)
from runner.scrape_interval import (
    SHORT_RUN_MAX_PLANNED_SEC,
    default_scrape_interval,
    normalize_scrape_interval,
    planned_replay_seconds,
    scrape_interval_explicitly_set,
)
from runner.scraper_proc import (
    ClusterScraper,
    check_scraper_exit_codes,
    resolve_and_validate_dictionary_path,
    resolve_scraper_binary,
    start_cluster_scraper,
    stop_cluster_scrapers,
    validate_hash_salt_env,
    wait_for_scraper_t0_barrier as _wait_for_scraper_t0_barrier,
)
from runner.validation import (
    ALLOWED_INFRA_GVKS,
    ALLOWED_WORKFLOW_GVKS,
    ALLOWED_WORKFLOW_KINDS,
    MAX_K8S_NAME_LEN,
    SERVER_METADATA_FIELDS,
    SYSTEM_NAMESPACES,
    validate_workflow_events,
)

__all__ = [
    "ALLOWED_INFRA_GVKS",
    "ALLOWED_WORKFLOW_GVKS",
    "ALLOWED_WORKFLOW_KINDS",
    "AdmissionFairSharingConfig",
    "DEFAULT_INFINITE_POD_DURATION_SEC",
    "DEFAULT_SCENARIO_DIR",
    "InitialPodSpec",
    "InitialWorkloadPodGroup",
    "InterruptedDurationOverride",
    "KueueScenarioConfiguration",
    "MAX_K8S_NAME_LEN",
    "ReplayResult",
    "SERVER_METADATA_FIELDS",
    "SYSTEM_NAMESPACES",
    "ScenarioBundle",
    "ScheduledInfraEvent",
    "ScheduledWorkflowDeletion",
    "ScheduledWorkflowItem",
    "WaitForPodsReadyConfig",
    "apply_scenario_queues_and_wait",
    "build_arg_parser",
    "cleanup_scenario_workloads",
    "load_scenario_bundle",
    "main",
    "parse_interrupted_duration_override",
    "print_scenario_outline",
    "reset_reused_chamber_workloads",
    "resolve_admission_fair_sharing_config",
    "resolve_wait_for_pods_ready_config",
    "run_scenario_replay",
    "validate_workflow_events",
]


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "kueue-optimizer Scenario Test Runner (`testrunner`): replays a scraped test case "
            "(`infra.json`, `workflows.json`, `execution-time.json` per SCRAPER-SCHEMA.md) in a chamber."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "scenario_pos",
        nargs="?",
        default=None,
        help="Optional positional path to the scraped scenario directory (default: testscenarios/demo)",
    )
    parser.add_argument(
        "--scenario-dir",
        "--test-dir",
        "-d",
        dest="scenario_dir",
        type=Path,
        default=Path(env_str("SCENARIO_DIR", str(DEFAULT_SCENARIO_DIR))),
        help=f"Path to scraped test scenario directory (default: {DEFAULT_SCENARIO_DIR})",
    )
    parser.add_argument(
        "--infra-file",
        type=Path,
        default=None,
        help="Explicit path to infra.json (defaults to <scenario-dir>/infra.json)",
    )
    parser.add_argument(
        "--workflows-file",
        type=Path,
        default=None,
        help="Explicit path to workflows.json (defaults to <scenario-dir>/workflows.json)",
    )
    parser.add_argument(
        "--execution-time-file",
        type=Path,
        default=None,
        help="Explicit path to execution-time.json (defaults to <scenario-dir>/execution-time.json)",
    )

    add_common_chamber_args(
        parser,
        default_workload_namespace="",
        default_queueing_mode="",
        default_pause_image=DEFAULT_PAUSE_IMAGE,
    )

    parser.add_argument(
        "--speedup",
        "--time-compression",
        "-s",
        dest="speedup",
        type=float,
        default=1.0,
        help="Time compression factor N (> 0): divides timestamp offsets and pod execution times by N (default: 1.0)",
    )
    parser.add_argument(
        "--duration",
        "--run-duration",
        "--max-run-seconds",
        dest="duration",
        default=None,
        help="Maximum wall-clock duration to run the test (e.g. '60s', '5m'; default: until all workflows complete)",
    )
    parser.add_argument(
        "--status-interval",
        default="3s",
        help="Interval for printing periodic cluster & workflow status updates (default: 3s)",
    )
    parser.add_argument(
        "--default-exec-seconds",
        default=str(DEFAULT_FALLBACK_EXEC_SEC),
        help=(
            f"Fallback pod execution time in seconds for workloads without an entry in execution-time.json "
            f"(default: {DEFAULT_FALLBACK_EXEC_SEC})"
        ),
    )
    parser.add_argument(
        "--missing-duration-policy",
        choices=("impute", "fallback", "error"),
        default="impute",
        help=(
            "How to handle never-admitted/unindexed workflows missing from execution-time.json: "
            "'impute' (default: peer median from same queue/shape with warning), "
            "'fallback' (use --default-exec-seconds with warning), or 'error' (fail fast)"
        ),
    )
    parser.add_argument(
        "--interrupted-duration-multiplier",
        "--partial-duration-multiplier",
        dest="interrupted_duration_multiplier",
        type=float,
        default=None,
        help=(
            "Multiplier (> 1.0) applied to observed PartialExecution duration for workloads interrupted by "
            "preemption, node failure, or scrape cutoff that lack a FullExecution entry "
            f"(default when neither override nor schema multiplier is set: {DEFAULT_INTERRUPTED_DURATION_MULTIPLIER:g}x)"
        ),
    )
    parser.add_argument(
        "--interrupted-duration-override",
        "--true-duration-override",
        dest="interrupted_duration_override",
        default=None,
        help=(
            "Explicit true uninterrupted execution duration (> observed partial duration) for PartialExecution-only "
            "workloads: accepts a global duration (e.g. '45s'), 'name=duration' pairs ('job-a=40s,job-b=60s'), "
            "or a JSON map file path ('@overrides.json')"
        ),
    )
    parser.add_argument(
        "--wait-for-pods-ready",
        dest="wait_for_pods_ready",
        action=argparse.BooleanOptionalAction,
        default=None,
        help=(
            "Enable or disable Kueue waitForPodsReady in controller_manager_config.yaml "
            "(--no-wait-for-pods-ready sets featureGates.DisableWaitForPodsReady=true; auto-configured when any "
            "--wait-for-pods-ready-* timeout/backoff flag is passed; scaled to --speedup and --duration)"
        ),
    )
    parser.add_argument(
        "--wait-for-pods-ready-timeout",
        default=None,
        help="Raw trace waitForPodsReady.timeout (e.g. '30s', '30m'), scaled by 1/--speedup and clamped to --duration",
    )
    parser.add_argument(
        "--wait-for-pods-ready-recovery-timeout",
        default=None,
        help="Raw trace waitForPodsReady.recoveryTimeout after pod/node failure (e.g. '15s', '0s' to disable)",
    )
    parser.add_argument(
        "--wait-for-pods-ready-unscheduled-timeout",
        default=None,
        help=(
            "Raw trace waitForPodsReady.unscheduledTimeout for unscheduled pods (e.g. '15s', '0s' to disable; "
            "automatically enables featureGates.WaitForPodsReadyUnscheduledTimeout=true)"
        ),
    )
    parser.add_argument(
        "--wait-for-pods-ready-block-admission",
        dest="wait_for_pods_ready_block_admission",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Configure waitForPodsReady.blockAdmission in Kueue controller config",
    )
    parser.add_argument(
        "--wait-for-pods-ready-requeue-timestamp",
        default=None,
        choices=["Eviction", "Creation"],
        help="Configure waitForPodsReady.requeuingStrategy.timestamp ('Eviction' or 'Creation'; default: scenario value or Eviction)",
    )
    parser.add_argument(
        "--wait-for-pods-ready-backoff-limit",
        type=int,
        default=None,
        help="Configure waitForPodsReady.requeuingStrategy.backoffLimitCount before workload deactivation",
    )
    parser.add_argument(
        "--wait-for-pods-ready-backoff-base",
        default=None,
        help="Raw trace waitForPodsReady.requeuingStrategy.backoffBaseSeconds (scaled by 1/--speedup)",
    )
    parser.add_argument(
        "--wait-for-pods-ready-backoff-max",
        default=None,
        help="Raw trace waitForPodsReady.requeuingStrategy.backoffMaxSeconds (scaled by 1/--speedup)",
    )
    parser.add_argument(
        "--wait-for-pods-ready-min-timeout",
        default=f"{DEFAULT_WAIT_FOR_PODS_READY_MIN_WALL_SEC:g}s",
        help=(
            "Minimum wall-clock waitForPodsReady timeout floor after --speedup scaling "
            f"(default: {DEFAULT_WAIT_FOR_PODS_READY_MIN_WALL_SEC:g}s)"
        ),
    )
    parser.add_argument(
        "--wait-for-pods-ready-cap-to-duration",
        dest="wait_for_pods_ready_cap_to_duration",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Clamp scaled waitForPodsReady timeout to <= 50%% of --duration when --duration is set (default: true)",
    )
    parser.add_argument(
        "--infinite-pod-duration",
        default=str(int(DEFAULT_INFINITE_POD_DURATION_SEC)),
        help=(
            "Execution duration for initial running pods present at t0 that have no deletionTime in infra.json "
            f"(default: {int(DEFAULT_INFINITE_POD_DURATION_SEC)}s = 10d)"
        ),
    )
    parser.add_argument(
        "--min-pod-duration",
        default="0.1s",
        help="Minimum KWOK pod execution duration after time compression (default: 0.1s)",
    )
    parser.add_argument(
        "--initial-window",
        default="1.0s",
        help="Window after t0 within which Pod 'New' events in infra.json are treated as initial pods (default: 1.0s)",
    )
    parser.add_argument(
        "--skip-initial-offset",
        "--zero-first-offset",
        dest="skip_initial_offset",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Immediately jump to the timestamp of the first workload to be added (default: true)",
    )
    parser.add_argument(
        "--wait-for-completion",
        "--watch",
        dest="wait_for_completion",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Wait for all submitted workflows to complete before finishing (default: true)",
    )
    parser.add_argument(
        "--metrics-report",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Run the Prometheus Kueue metrics report at the end of the scenario run (default: true)",
    )
    parser.add_argument(
        "--no-cleanup",
        "--keep",
        dest="no_cleanup",
        action="store_true",
        default=env_bool("NO_CLEANUP", False),
        help="Keep the chamber running after the test run completes instead of tearing it down",
    )
    parser.add_argument(
        "--cleanup-after",
        dest="cleanup_after",
        action="store_true",
        default=False,
        help="Tear down the chamber after watching workflows to completion (default behavior)",
    )
    parser.add_argument(
        "--infra-pods-namespace",
        default=env_str("INFRA_PODS_NAMESPACE", DEFAULT_INFRA_PODS_NAMESPACE),
        help=(
            "Dedicated namespace (explicitly excluded from Kueue webhooks/management) for initial running "
            f"Pods from infra.json (default: {DEFAULT_INFRA_PODS_NAMESPACE})"
        ),
    )
    parser.add_argument(
        "--cq-fair-sharing-preemption",
        "--override-cq-fair-sharing-preemption",
        dest="cq_fair_sharing_preemption",
        action="store_true",
        default=False,
        help=(
            "Override scraped infra.json ClusterQueues to enable Preemption-Based Fair Sharing "
            "(sets fairSharing.weight=1 when unset, withinClusterQueue=LowerPriority, and reclaimWithinCohort=Any; "
            "default: False so infra.json ClusterQueue specs are replayed verbatim)"
        ),
    )
    parser.add_argument(
        "--dry-run-limit",
        type=int,
        default=5,
        help="Number of sample Nodes, Initial Pods, and Workflows to print in --dry-run mode (0 = print all; default: 5)",
    )
    parser.add_argument(
        "--scrape-output-dir",
        default=env_str("SCRAPE_OUTPUT_DIR", ""),
        help=(
            "Optional directory where cluster-scraper captures live infra.json, workflows.json, and "
            "execution-time.json starting at exact chamber t0 through scenario replay completion"
        ),
    )
    parser.add_argument(
        "--scrape-interval-sec",
        default=env_str("CLUSTER_SCRAPER_INTERVAL", "30s"),
        help="Periodic reconciliation interval passed to cluster-scraper --interval when --scrape-output-dir is set (default: 30s)",
    )
    parser.add_argument(
        "--scrape-hash-names",
        action="store_true",
        default=False,
        help="Pass --hash-names to cluster-scraper when --scrape-output-dir is set",
    )
    parser.add_argument(
        "--scrape-full-anonymization",
        action="store_true",
        default=False,
        help=(
            "Pass --full-anonymization to cluster-scraper when --scrape-output-dir is set "
            "(anonymizes ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Nodes, Topologies, "
            "non-system Namespaces, and kubernetes.io/hostname, cloud.google.com/gke-nodepool, "
            "and cloud.google.com/reservation-name label values in addition to workloads, pods, and labels)"
        ),
    )
    parser.add_argument(
        "--scrape-hash-all-labels",
        action="store_true",
        default=False,
        help=(
            "Pass --hash-all-labels to cluster-scraper when --scrape-output-dir is set "
            "(switches label anonymization to allowlist mode across every domain including kubernetes.io, "
            "k8s.io, and x-k8s.io; requires --scrape-hash-names or --scrape-full-anonymization)"
        ),
    )
    parser.add_argument(
        "--scrape-allow-plain-labels",
        action="append",
        default=[],
        help=(
            "Pass --allow-plain-labels to cluster-scraper (implies allowlist mode; may be repeated or "
            "comma-separated; entries must be exact keys, '<domain>/*' exact-domain wildcards, or "
            "'*.<domain>/*' / '*.<domain>/<name>' explicit subdomain wildcards; requires --scrape-output-dir "
            "and --scrape-hash-names or --scrape-full-anonymization)"
        ),
    )
    parser.add_argument(
        "--scrape-hash-label-keys",
        action="store_true",
        default=False,
        help=(
            "Pass --hash-label-keys to cluster-scraper when --scrape-output-dir is set "
            "(implies allowlist mode and anonymizes both label keys 'k-<32-hex>' and values consistently "
            "across labels, selectors, affinities, taints, tolerations, ResourceFlavors, Topologies, "
            "TopologyAssignments, topologyKey, matchLabelKeys, and label-key annotations; requires "
            "--scrape-hash-names or --scrape-full-anonymization)"
        ),
    )
    parser.add_argument(
        "--scrape-dictionary-file",
        default="",
        help=(
            "Optional path passed to cluster-scraper --dictionary-file to record '<anonymized> <original>' "
            "mappings for deanonymization; resolved relative to the current working directory and must not "
            "reside inside --scrape-output-dir (in MultiKueue mode writes '<stem>.<cluster><suffix>' next "
            "to the resolved path; requires --scrape-output-dir and either --scrape-hash-names or "
            "--scrape-full-anonymization)"
        ),
    )
    parser.add_argument(
        "--scraper-bin",
        default=env_str("CLUSTER_SCRAPER_BIN", str(ROOT_DIR / "scraper" / "cluster-scraper")),
        help="Path to compiled cluster-scraper binary used when --scrape-output-dir is set",
    )
    parser.add_argument(
        "--namespace-prefix",
        default=None,
        help="Chamber namespace prefix when running a multi-cluster MultiKueue scenario directory",
    )
    parser.add_argument(
        "--base-port",
        type=int,
        default=None,
        help="Base localhost API-server port when running a multi-cluster MultiKueue scenario directory",
    )
    parser.add_argument(
        "--base-prometheus-port",
        type=int,
        default=None,
        help="Base localhost Prometheus port when running a multi-cluster MultiKueue scenario directory (alias for --prometheus-port)",
    )
    parser.add_argument(
        "--base-registry-port",
        type=int,
        default=None,
        help="Base localhost in-memory registry port when running a multi-cluster MultiKueue scenario directory (alias for --registry-port)",
    )
    parser.add_argument(
        "--worker-lost-timeout",
        default=None,
        help="Override Configuration.multiKueue.workerLostTimeout on MultiKueue manager (scaled by 1/--speedup)",
    )
    parser.add_argument(
        "--multikueue-gc-interval",
        default=None,
        help="Override Configuration.multiKueue.gcInterval on MultiKueue manager (scaled by 1/--speedup)",
    )
    parser.add_argument(
        "--metrics-json-out",
        default=None,
        help="Optional output path to save structured JSON metrics report when running a MultiKueue scenario",
    )
    parser.add_argument(
        "--extension",
        action="append",
        default=[],
        help=(
            "Repeatable path to a ChamberExtension YAML file (or directory containing extension.yaml) "
            "to deploy into the single-cluster chamber (single-cluster chambers only)"
        ),
    )
    parser.add_argument(
        "--extension-image",
        action="append",
        default=[],
        help=(
            "Repeatable TARGET=IMAGE override for an extension container image, where TARGET is "
            "[EXTENSION:]DEPLOYMENT[/CONTAINER] (local Docker images are staged into kwok-registry)"
        ),
    )
    return parser


@dataclass
class _SingleChamberPlan:
    """Validated inputs, loaded bundle, controller config, and ChamberManager for single-chamber mode."""

    bundle: ScenarioBundle
    controller_cfg: ChamberControllerConfig
    mgr: ChamberManager
    max_run_seconds: float | None
    status_interval_sec: float
    auto_scrape_planned_sec: float | None


def _argv_before_double_dash(raw_argv: list[str]) -> list[str]:
    out: list[str] = []
    for tok in raw_argv:
        if tok == "--":
            break
        out.append(tok)
    return out


def _load_default_chamber_kwok_nodes() -> list[dict[str, Any]]:
    """Load default chamber KWOK Node manifests from `deploy/base/manifests/kwok-nodes.yaml`."""
    nodes_path = ROOT_DIR / "deploy" / "base" / "manifests" / "kwok-nodes.yaml"
    if not nodes_path.is_file():
        return []
    docs = [
        d
        for d in yaml.safe_load_all(nodes_path.read_text(encoding="utf-8"))
        if isinstance(d, dict) and d.get("kind") == "Node"
    ]
    return docs


def _validate_mode_and_cleanup_flags(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
    raw_argv: list[str],
    *,
    is_multikueue: bool,
) -> None:
    """Reject contradictory cleanup flags and MultiKueue-only flags passed in single-chamber mode."""
    if args.cleanup and args.cleanup_workloads:
        parser.error("--cleanup and --cleanup-workloads cannot be combined.")
    explicit_no_cleanup = any(tok in ("--no-cleanup", "--keep") for tok in _argv_before_double_dash(raw_argv))
    if args.cleanup_after and explicit_no_cleanup:
        parser.error("--cleanup-after and --no-cleanup / --keep cannot be combined.")
    if getattr(args, "dry_run_limit", 0) < 0:
        parser.error(f"--dry-run-limit must be >= 0 (got {args.dry_run_limit}).")
    if not args.cleanup and not args.cleanup_workloads:
        raw_scrape_iv = getattr(args, "scrape_interval_sec", None)
        try:
            _parse_positive_duration(
                str(raw_scrape_iv) if raw_scrape_iv is not None else None,
                30.0,
                "--scrape-interval-sec",
            )
        except ValueError as exc:
            parser.error(str(exc))
    scrape_out_raw = str(getattr(args, "scrape_output_dir", "") or "").strip()
    scrape_hash_enabled = bool(getattr(args, "scrape_hash_names", False)) or bool(
        getattr(args, "scrape_full_anonymization", False)
    )
    if not args.cleanup and not args.cleanup_workloads and scrape_out_raw and scrape_hash_enabled:
        try:
            validate_hash_salt_env()
        except ValueError as exc:
            parser.error(str(exc))
    raw_dict = str(getattr(args, "scrape_dictionary_file", "") or "").strip()
    if raw_dict:
        if not scrape_out_raw:
            parser.error("--scrape-dictionary-file requires --scrape-output-dir to be set.")
        if not scrape_hash_enabled:
            parser.error(
                "--scrape-dictionary-file requires --scrape-hash-names or --scrape-full-anonymization to be enabled."
            )
        try:
            resolve_and_validate_dictionary_path(raw_dict, Path(scrape_out_raw))
        except ValueError as exc:
            parser.error(str(exc))

    if getattr(args, "extension_image", None) and not getattr(args, "extension", None):
        parser.error("--extension-image requires at least one --extension to be specified.")
    if getattr(args, "extension_image", None) and getattr(args, "skip_chamber_deploy", False):
        parser.error(
            "--extension-image cannot be combined with --skip-chamber-deploy because a reused chamber "
            "keeps the extension images it was deployed with; re-run without --skip-chamber-deploy."
        )

    scrape_allow_plain = list(getattr(args, "scrape_allow_plain_labels", None) or [])
    if (
        bool(getattr(args, "scrape_hash_all_labels", False))
        or bool(getattr(args, "scrape_hash_label_keys", False))
        or bool(scrape_allow_plain)
    ):
        if not scrape_out_raw:
            parser.error(
                "--scrape-hash-all-labels, --scrape-allow-plain-labels, and --scrape-hash-label-keys "
                "require --scrape-output-dir to be set."
            )
        if not scrape_hash_enabled:
            parser.error(
                "--scrape-hash-all-labels, --scrape-allow-plain-labels, and --scrape-hash-label-keys "
                "require --scrape-hash-names or --scrape-full-anonymization to be enabled."
            )

    if is_multikueue:
        if getattr(args, "extension", None) or getattr(args, "extension_image", None):
            parser.error(
                "--extension and --extension-image currently support single-cluster chambers only "
                "and cannot be used with a MultiKueue scenario directory."
            )
        return

    mk_address_flags = [
        flag
        for flag, val in (
            ("--namespace-prefix", args.namespace_prefix),
            ("--base-port", args.base_port),
            ("--base-prometheus-port", args.base_prometheus_port),
            ("--base-registry-port", args.base_registry_port),
        )
        if val is not None
    ]
    mk_other_flags = [
        flag
        for flag, val in (
            ("--worker-lost-timeout", args.worker_lost_timeout),
            ("--multikueue-gc-interval", args.multikueue_gc_interval),
            ("--metrics-json-out", args.metrics_json_out),
        )
        if val is not None
    ]
    if args.cleanup and mk_address_flags:
        parser.error(
            f"{', '.join(mk_address_flags)} requires a MultiKueue scenario directory "
            f"(resolved '{args.scenario_dir}' is not a MultiKueue scenario directory); "
            "refusing to fall back to single-chamber --cleanup. Pass the MultiKueue scenario directory "
            "explicitly, e.g. `testrunner.py --cleanup <multikueue-scenario-dir> --namespace-prefix ...`."
        )
    all_mk_flags = mk_address_flags + mk_other_flags
    if all_mk_flags:
        parser.error(
            f"{', '.join(all_mk_flags)} can only be used with a MultiKueue scenario directory "
            f"('{args.scenario_dir}' is a single-chamber scenario)."
        )


def _announce_auto_scrape(scrape_interval: str, planned_sec: float | None) -> None:
    if planned_sec is None:
        return
    print(
        f"==> Prometheus scrape interval: {scrape_interval} (auto-selected: the replay is planned to "
        f"last {planned_sec:.0f}s, which is at most {SHORT_RUN_MAX_PLANNED_SEC:.0f}s; pass "
        "--scrape-interval to override)",
        flush=True,
    )


def _plan_single_chamber_run(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
    raw_argv: list[str],
    *,
    override_q_strategy: str | None,
    override_wl_ns: str | None,
    status_interval_sec: float,
    min_pod_duration_sec: float,
    default_exec_sec: float,
    infinite_pod_sec: float,
    initial_window_sec: float,
    max_run_seconds: float | None,
) -> _SingleChamberPlan:
    infra_pods_ns = args.infra_pods_namespace.strip() or DEFAULT_INFRA_PODS_NAMESPACE
    try:
        extensions = load_chamber_extensions(
            getattr(args, "extension", ()) or (),
            image_overrides=getattr(args, "extension_image", ()) or (),
        )
        ac_policy = merge_admission_check_policies(extensions)
        bundle = load_scenario_bundle(
            scenario_dir=args.scenario_dir,
            infra_path=args.infra_file,
            workflows_path=args.workflows_file,
            execution_time_path=args.execution_time_file,
            speedup=args.speedup,
            min_pod_duration_sec=min_pod_duration_sec,
            infinite_pod_duration_sec=infinite_pod_sec,
            default_exec_sec=default_exec_sec,
            initial_window_sec=initial_window_sec,
            skip_initial_offset=args.skip_initial_offset,
            pause_image_override=args.pause_image,
            override_workload_namespace=override_wl_ns,
            override_queueing_strategy=override_q_strategy,
            override_cq_fair_sharing_preemption=args.cq_fair_sharing_preemption,
            infra_pods_namespace=infra_pods_ns,
            interrupted_duration_multiplier=args.interrupted_duration_multiplier,
            interrupted_duration_override=args.interrupted_duration_override,
            missing_duration_policy=args.missing_duration_policy,
            admission_check_policy=ac_policy if ac_policy.is_active else None,
        )
        sc_cfg = bundle.kueue_configuration
        controller_cfg = resolve_chamber_controller_config(
            args, sc_cfg, parser=parser, max_run_seconds=max_run_seconds
        )
        if (
            args.skip_chamber_deploy
            and not args.cleanup_workloads
            and (has_cli_controller_override(args) or sc_cfg is not None)
        ):
            raise ValueError(
                "Scenario Kueue Configuration statements and controller config CLI flags (--fair-sharing-strategies, "
                "--admission-fair-sharing*, --wait-for-pods-ready*, --kueue-feature-gates) cannot be combined with "
                "--skip-chamber-deploy because Kueue's controller configuration is only applied when deploying a chamber."
            )

        args.scrape_interval = normalize_scrape_interval(args.scrape_interval)
        # A short replay is scraped more often so Section 5.1 gets enough Prometheus samples. The caller's
        # explicit choice wins, and a reused chamber keeps the interval it was deployed with.
        auto_scrape_planned_sec: float | None = None
        if not args.skip_chamber_deploy and not scrape_interval_explicitly_set(raw_argv, os.environ):
            planned_sec = planned_replay_seconds(bundle, args.speedup, max_run_seconds)
            chosen_scrape_interval = default_scrape_interval(planned_sec, args.scrape_interval)
            if chosen_scrape_interval != args.scrape_interval:
                args.scrape_interval = chosen_scrape_interval
                auto_scrape_planned_sec = planned_sec

        mgr = ChamberManager(
            chamber_namespace=args.namespace,
            workload_namespace=bundle.primary_workload_namespace,
            apiserver_port=args.port,
            prometheus_port=args.prometheus_port,
            scrape_interval=args.scrape_interval,
            registry_port=args.registry_port,
            registry_memory_limit=args.registry_memory_limit,
            resource_profile=args.resource_profile,
            kueue_image=args.kueue_image,
            kueue_build_dir=args.kueue_build_dir,
            extensions=extensions,
            **controller_cfg.chamber_kwargs(),
        )
    except ValueError as exc:
        parser.error(str(exc))

    return _SingleChamberPlan(
        bundle=bundle,
        controller_cfg=controller_cfg,
        mgr=mgr,
        max_run_seconds=max_run_seconds,
        status_interval_sec=status_interval_sec,
        auto_scrape_planned_sec=auto_scrape_planned_sec,
    )


def _print_single_chamber_dry_run(args: argparse.Namespace, plan: _SingleChamberPlan) -> int:
    bundle = plan.bundle
    controller_cfg = plan.controller_cfg
    sc_cfg = bundle.kueue_configuration
    plan.mgr.close()
    outline_fs = None if args.skip_chamber_deploy else controller_cfg.enable_fair_sharing
    print_scenario_outline(
        bundle,
        speedup=args.speedup,
        enable_fair_sharing=outline_fs,
        reused_chamber=args.skip_chamber_deploy,
        wait_for_pods_ready=controller_cfg.wait_for_pods_ready,
        fair_sharing_strategies=controller_cfg.fair_sharing_strategies,
        admission_fair_sharing=controller_cfg.admission_fair_sharing,
        config_from_scenario=sc_cfg is not None,
        extensions=plan.mgr.extensions,
    )
    _announce_auto_scrape(args.scrape_interval, plan.auto_scrape_planned_sec)
    limit = args.dry_run_limit
    sample_nodes = bundle.nodes[:limit] if limit > 0 else bundle.nodes
    sample_pods = bundle.initial_pods[:limit] if limit > 0 else bundle.initial_pods
    sample_wfs = bundle.scheduled_workflows[:limit] if limit > 0 else bundle.scheduled_workflows
    if plan.mgr.extensions:
        ext_summary_docs = [
            {
                "name": ext.name,
                "source": str(ext.source_path),
                "crds": list(ext.crd_names),
                **(
                    {"bootstrapManifests": len(ext.bootstrap_manifest_docs)}
                    if ext.bootstrap_manifest_docs
                    else {}
                ),
                "admissionChecks": list(ext.admission_check_names),
                "deployments": list(ext.deployment_names),
                "attachToClusterQueues": [
                    {
                        "name": r.name,
                        **({"clusterQueues": list(r.cluster_queues)} if r.cluster_queues else {}),
                        **({"onFlavors": list(r.on_flavors)} if r.on_flavors else {}),
                    }
                    for r in ext.admission_check_policy.attach_rules
                ],
                "metricsTargets": [f"{m.service}:{m.port}{m.path}" for m in ext.metrics_targets],
            }
            for ext in plan.mgr.extensions
        ]
        print("# === Chamber Extensions ===")
        print(docs_to_pretty_yaml(ext_summary_docs), end="")
        print("---")
    if sc_cfg is not None:
        print("# === Kueue Controller Configuration (from scenario infra.json) ===")
        print(docs_to_pretty_yaml([sc_cfg.raw_doc]), end="")
        print("---")
    print(f"# === KWOK Nodes (showing {len(sample_nodes)} of {len(bundle.nodes)}) ===")
    print(docs_to_pretty_yaml(sample_nodes), end="")
    print("---\n# === Namespaces, ResourceFlavors, Topologies, ClusterQueues, LocalQueues ===")
    print(docs_to_pretty_yaml(bundle.prereq_and_queue_docs), end="")
    if bundle.initial_deployments:
        sample_ideps = bundle.initial_deployments[:limit] if limit > 0 else bundle.initial_deployments
        print(
            f"---\n# === Initial Pre-Admitted Deployments at t0 "
            f"(showing {len(sample_ideps)} of {len(bundle.initial_deployments)}) ==="
        )
        print(docs_to_pretty_yaml([d.manifest for d in sample_ideps]), end="")
    if bundle.initial_workloads:
        sample_iwls = bundle.initial_workloads[:limit] if limit > 0 else bundle.initial_workloads
        print(
            f"---\n# === Initial Pre-Admitted Kueue PodGroup Workloads at t0 "
            f"(showing {len(sample_iwls)} of {len(bundle.initial_workloads)}) ==="
        )
        print(
            docs_to_pretty_yaml(
                [{**w.workload_manifest, "status": w.workload_status} for w in sample_iwls]
            ),
            end="",
        )
    if bundle.initial_pods:
        print(
            f"---\n# === Initial Non-Kueue Running Pods at t0 (showing {len(sample_pods)} of {len(bundle.initial_pods)}) ==="
        )
        print(docs_to_pretty_yaml([p.manifest for p in sample_pods]), end="")
    print(
        f"---\n# === Scheduled Workflows (showing {len(sample_wfs)} of {len(bundle.scheduled_workflows)}) ==="
    )
    print(docs_to_pretty_yaml([w.manifest for w in sample_wfs]), end="")
    return 0


def _execute_single_chamber_run(args: argparse.Namespace, plan: _SingleChamberPlan) -> int:
    bundle = plan.bundle
    controller_cfg = plan.controller_cfg
    mgr = plan.mgr
    sc_cfg = bundle.kueue_configuration

    try:
        scraper_bin: Path | None = None
        scrape_out_raw = str(args.scrape_output_dir or "").strip()
        if scrape_out_raw:
            scraper_bin = resolve_scraper_binary(args.scraper_bin)

        banner_fs = mgr.detect_live_fair_sharing_enabled() if args.skip_chamber_deploy else controller_cfg.enable_fair_sharing
        print_scenario_outline(
            bundle,
            speedup=args.speedup,
            enable_fair_sharing=banner_fs,
            reused_chamber=args.skip_chamber_deploy,
            wait_for_pods_ready=controller_cfg.wait_for_pods_ready,
            fair_sharing_strategies=controller_cfg.fair_sharing_strategies,
            admission_fair_sharing=controller_cfg.admission_fair_sharing,
            config_from_scenario=sc_cfg is not None,
            extensions=mgr.extensions,
        )
        _announce_auto_scrape(args.scrape_interval, plan.auto_scrape_planned_sec)

        has_dynamic_node_add = any(
            ie.object_kind == "Node" and ie.event_type == "New" for ie in bundle.scheduled_infra_events
        )
        has_workloads = bool(
            bundle.scheduled_workflows or bundle.initial_workloads or bundle.initial_deployments or bundle.initial_pods
        )
        # A 0-node trace with workloads and no post-t0 Node creation (for example replaying a MultiKueue
        # management/ subdir directly in single-chamber mode) needs default KWOK nodes so pods can schedule.
        use_default_nodes_fallback = (not bundle.nodes) and (not has_dynamic_node_add) and has_workloads
        if use_default_nodes_fallback:
            print(
                "WARNING: infra.json defines 0 KWOK Nodes and no post-t0 Node creation events; "
                "keeping default chamber KWOK Nodes so local workloads can schedule.",
                file=sys.stderr,
                flush=True,
            )
        deploy_initial_nodes = None if use_default_nodes_fallback else bundle.nodes
    except BaseException:
        mgr.close()
        raise

    should_cleanup_chamber = not args.no_cleanup
    with (
        termination_signal_handlers(),
        managed_chamber(
            mgr,
            skip_deploy=args.skip_chamber_deploy,
            should_cleanup=should_cleanup_chamber,
            initial_nodes=deploy_initial_nodes,
        ),
    ):
        if args.skip_chamber_deploy and (args.kueue_build_dir or args.kueue_image):
            if args.kueue_build_dir:
                built_ref, built_dig = mgr.build_and_push_kueue_image(
                    args.kueue_build_dir,
                    tag="adhoc",
                    stage_if_needed=True,
                )
                mgr.update_kueue_image(
                    f"{built_ref}@{built_dig}" if built_dig else built_ref,
                    push_if_local=False,
                )
            elif args.kueue_image:
                mgr.update_kueue_image(args.kueue_image)

        print(
            f"==> Connecting to chamber KWOK kube-apiserver in '{args.namespace}' on localhost:{args.port}...",
            flush=True,
        )
        mgr.ensure_kwok_connection()
        mgr.wait_for_crds()
        mgr.apply_kwok_stages()
        mgr.ensure_kueue_webhook_namespace_exclusions(excluded_namespaces=(bundle.infra_pods_namespace,))
        mgr.sync_kueue_configuration_to_kwok_apiserver()
        if mgr.extensions:
            if args.skip_chamber_deploy:
                mgr.verify_extension_deployments_present()
            mgr.apply_extension_virtual_resources()

        for idx, ns in enumerate(bundle.workload_namespaces):
            mgr.workload_namespace = ns
            mgr.clear_workload_namespace(delete_sample_cq=(idx == 0))
        if args.skip_chamber_deploy:
            reset_reused_chamber_workloads(
                mgr,
                bundle.workload_namespaces,
                infra_pods_namespace=bundle.infra_pods_namespace,
            )
        mgr.workload_namespace = bundle.primary_workload_namespace

        if bundle.nodes:
            print(f"==> Syncing {len(bundle.nodes)} KWOK Node(s) from infra.json...", flush=True)
            mgr.sync_kwok_nodes(bundle.nodes, remove_stale=True)
        elif (not use_default_nodes_fallback) and args.skip_chamber_deploy:
            print("==> Clearing stale KWOK Node(s) for 0-node scenario...", flush=True)
            mgr.sync_kwok_nodes([], remove_stale=True)
        elif use_default_nodes_fallback:
            live_nodes = mgr.list_items("/api/v1/nodes")
            if isinstance(live_nodes, list) and not live_nodes:
                default_nodes = _load_default_chamber_kwok_nodes()
                if default_nodes:
                    print(
                        f"==> Restoring {len(default_nodes)} default chamber KWOK Node(s) on 0-node reused chamber...",
                        flush=True,
                    )
                    mgr.sync_kwok_nodes(default_nodes, remove_stale=False)
                    live_nodes = default_nodes
            if isinstance(live_nodes, list) and live_nodes:
                bundle = dc_replace(bundle, nodes=live_nodes)

        print(
            f"==> Applying Namespaces, ResourceFlavors, initial t0 state, ClusterQueues ({', '.join(bundle.cluster_queue_names)}), "
            f"and LocalQueues from infra.json...",
            flush=True,
        )

        scrapers: list[ClusterScraper] = []
        replay_started = False
        replay_completed_cleanly = False
        try:
            t0_pods_started_mono = apply_scenario_queues_and_wait(
                mgr,
                bundle.prereq_and_queue_docs,
                initial_workloads=bundle.initial_workloads,
                initial_deployments=bundle.initial_deployments,
                initial_pods=bundle.initial_pods,
                hold_finite_t0_pods=True,
            )

            if scrape_out_raw and scraper_bin is not None:
                scrape_out_dir = Path(scrape_out_raw).resolve()
                raw_dict = str(getattr(args, "scrape_dictionary_file", "") or "").strip()
                resolved_dict = (
                    resolve_and_validate_dictionary_path(raw_dict, scrape_out_dir) if raw_dict else None
                )
                full_anon = bool(getattr(args, "scrape_full_anonymization", False))
                hash_all_labels = bool(getattr(args, "scrape_hash_all_labels", False))
                hash_label_keys = bool(getattr(args, "scrape_hash_label_keys", False))
                allow_plain_labels = list(getattr(args, "scrape_allow_plain_labels", None) or [])
                print(
                    f"==> Starting cluster-scraper at exact chamber t0 -> {scrape_out_dir} "
                    f"(hash_names={args.scrape_hash_names}, full_anonymization={full_anon}, "
                    f"hash_all_labels={hash_all_labels}, hash_label_keys={hash_label_keys}, "
                    f"interval={args.scrape_interval_sec})...",
                    flush=True,
                )
                scrapers.append(
                    start_cluster_scraper(
                        scraper_bin,
                        mgr.kubeconfig_path,
                        scrape_out_dir,
                        interval_sec=args.scrape_interval_sec,
                        hash_names=args.scrape_hash_names,
                        full_anonymization=full_anon,
                        hash_all_labels=hash_all_labels,
                        hash_label_keys=hash_label_keys,
                        allow_plain_labels=allow_plain_labels,
                        dictionary_file=resolved_dict,
                    )
                )
                t0_cq_count = sum(1 for d in bundle.prereq_and_queue_docs if d.get("kind") == "ClusterQueue")
                _wait_for_scraper_t0_barrier(
                    scrape_out_dir,
                    scrapers[0].proc,
                    expected_nodes=len(bundle.nodes),
                    expected_cqs=t0_cq_count,
                    ready_file=getattr(scrapers[0], "ready_file", None),
                )

            replay_started = True
            t0_started = (
                float(t0_pods_started_mono)
                if isinstance(t0_pods_started_mono, (int, float)) and not isinstance(t0_pods_started_mono, bool)
                else None
            )
            replay_result = run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=args.speedup,
                max_run_seconds=plan.max_run_seconds,
                status_interval_sec=plan.status_interval_sec,
                wait_for_completion=args.wait_for_completion,
                t0_pods_started_mono=t0_started,
                hold_finite_t0_pods=True,
                check_control_plane_health=True,
            )
            replay_completed_cleanly = not replay_result.interrupted
            start_epoch, end_epoch, submitted_count, total_pods = replay_result
        finally:
            try:
                has_active_holds = bool(
                    getattr(mgr, "_t0_completion_held_pods", None)
                    or getattr(mgr, "_t0_hold_pod_completion_held", False)
                )
                if not replay_started or has_active_holds:
                    try:
                        release_t0_completion_hold(mgr)
                    except Exception as exc:
                        print(
                            f"WARNING: could not release t0 completion holds after pre-replay failure: {exc}",
                            file=sys.stderr,
                            flush=True,
                        )
            finally:
                if scrapers:
                    # Allow watch streams to deliver final Succeeded/Finished events before graceful SIGTERM flush.
                    stop_cluster_scrapers(scrapers, settle_sec=1.5 if replay_completed_cleanly else 0.0)
                    print(f"==> Flushed and stopped cluster-scraper ({scrapers[0].output_dir}).", flush=True)

        if scrapers and not replay_result.interrupted:
            check_scraper_exit_codes(scrapers)

        if replay_result.interrupted or getattr(replay_result, "control_plane_unhealthy", False):
            final_snap = ClusterStatusSnapshot()
        else:
            final_snap = query_cluster_status(
                mgr,
                workload_namespaces=bundle.workload_namespaces,
                include_kueue_workloads=True,
            )
            observed_pods = (
                final_snap.pods_running
                + final_snap.pods_pending
                + final_snap.pods_succeeded
                + final_snap.pods_failed
            )
            total_pods = max(total_pods, observed_pods)

        print("")
        print("================================================================================")
        print("  KUEUE-OPTIMIZER TESTRUNNER — EXECUTION SUMMARY")
        print("================================================================================")
        print(f"  Scenario Directory      : {bundle.scenario_dir}")
        print(
            f"  Chamber Registry        : localhost:{mgr.registry_port} (in-memory tmpfs {mgr.registry_memory_limit})"
        )
        if mgr._resolved_kueue_image or mgr.kueue_image:
            print(f"  Kueue Image             : {mgr._resolved_kueue_image or mgr.kueue_image}")
        if mgr.extensions:
            print(
                f"  Chamber Extensions      : {', '.join(ext.name for ext in mgr.extensions)}"
            )
        print(
            f"  Wall-Clock Duration     : {end_epoch - start_epoch:.1f}s ({format_duration_hms(end_epoch - start_epoch)})"
        )
        if bundle.initial_deployments:
            adm_dep_pods = sum(d.admitted_replicas for d in bundle.initial_deployments)
            des_dep_pods = sum(d.desired_replicas for d in bundle.initial_deployments)
            print(
                f"  Initial Deployments     : {len(bundle.initial_deployments)} Deployment(s) "
                f"({adm_dep_pods}/{des_dep_pods} replica(s) ready at t0)"
            )
        if bundle.initial_workloads:
            pg_pods = sum(len(w.pods) for w in bundle.initial_workloads)
            print(
                f"  Initial Kueue Workloads : {len(bundle.initial_workloads)} PodGroup(s) "
                f"({pg_pods} pod(s))"
            )
        print(f"  Initial Infra Pods      : {len(bundle.initial_pods)}")
        planned_denom = max(len(bundle.scheduled_workflows), submitted_count)
        resub_extra = max(0, submitted_count - len(bundle.scheduled_workflows))
        resub_note = f" [+{resub_extra} preempted-t0 resubmit]" if resub_extra > 0 else ""
        print(
            f"  Workflows Submitted     : {submitted_count}/{planned_denom}{resub_note} ({total_pods} total pods)"
        )
        if getattr(replay_result, "control_plane_unhealthy", False):
            print("  Workloads Status        : (skipped: control plane unhealthy)")
            print("  KWOK Pods Status        : (skipped: control plane unhealthy)")
            print("  ClusterQueues Status    : (skipped: control plane unhealthy)")
        elif not replay_result.interrupted:
            print(
                f"  Workloads Status        : admitted={final_snap.workloads_admitted}, "
                f"pending={final_snap.workloads_pending}, finished={final_snap.workloads_finished}"
            )
            print(
                f"  KWOK Pods Status        : running={final_snap.pods_running}, "
                f"pending={final_snap.pods_pending}, succeeded={final_snap.pods_succeeded}, "
                f"failed={final_snap.pods_failed}"
            )
            print(f"  ClusterQueues Status    : {' '.join(final_snap.cq_summary)}")
        if getattr(replay_result, "bootstrap_lag_sec", 0.0) >= 0.05:
            comp_cnt = int(getattr(replay_result, "compensated_t0_pods", 0) or 0)
            comp_note = f" (compensated on {comp_cnt} finite t0 pod(s))" if comp_cnt > 0 else ""
            print(f"  Bootstrap Setup Lag     : {replay_result.bootstrap_lag_sec:.2f}s{comp_note}")
        if replay_result.stop_reason != "completed":
            sig_note = f" (signal {replay_result.signal_num})" if replay_result.signal_num is not None else ""
            print(f"  Stop Reason             : {replay_result.stop_reason}{sig_note}")
        if getattr(replay_result, "health_issues", ()):
            print(f"  Control Plane Health    : {'; '.join(replay_result.health_issues)}")
        print("================================================================================", flush=True)

        if args.metrics_report and not replay_result.interrupted and not getattr(
            replay_result, "control_plane_unhealthy", False
        ):
            mgr.run_kueue_metrics_report(
                queueing_strategy=bundle.queueing_strategy,
                start_epoch=start_epoch,
                end_epoch=end_epoch,
                jobset_count=submitted_count,
                total_pods=total_pods,
                wait_for_scrape=True,
            )

    exit_code = replay_result.exit_code
    if should_cleanup_chamber:
        return exit_code

    print(f"\nChamber '{args.namespace}' left running (--no-cleanup).")
    print("  Note: background port-forwards stopped on exit; restart port-forwarding before running kubectl.")
    print(
        f"  make port-forward NAMESPACE={args.namespace} "
        f"LOCAL_APISERVER_PORT={args.port}"
    )
    print(
        f"  make port-forward-prometheus NAMESPACE={args.namespace} "
        f"LOCAL_PROMETHEUS_PORT={mgr.prometheus_port}"
    )
    print(f"  export KUBECONFIG={mgr.kubeconfig_path}")
    print(f"  kubectl -n {bundle.primary_workload_namespace} get clusterqueues,localqueues,jobsets,workloads,pods")
    print(
        f"To clean up workloads only: python3 deploy/scripts/testrunner.py --cleanup-workloads --namespace {args.namespace}"
    )
    print(f"To tear down the chamber  : python3 deploy/scripts/testrunner.py --cleanup --namespace {args.namespace}")
    return exit_code


def _parse_positive_duration(raw: str | None, default_sec: float, flag_name: str) -> float:
    parsed = parse_duration_seconds(raw)
    val = default_sec if parsed is None else parsed
    if not math.isfinite(val) or val <= 0:
        raise ValueError(f"{flag_name} must be finite and > 0 (got {raw!r}).")
    return val


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    raw_argv = list(sys.argv[1:] if argv is None else argv)

    if args.scenario_pos:
        args.scenario_dir = Path(args.scenario_pos)

    if not args.cleanup and (not math.isfinite(args.speedup) or args.speedup <= 0):
        parser.error("--speedup / --time-compression must be a finite number > 0")

    # A directory with management/ + worker subdirectories is replayed (or torn down) as a MultiKueue
    # federation, unless explicit single-cluster trace files were passed.
    explicit_trace_files = (args.infra_file, args.workflows_file, args.execution_time_file)
    is_multikueue = all(f is None for f in explicit_trace_files) and is_multikueue_scenario_dir(args.scenario_dir)
    _validate_mode_and_cleanup_flags(args, parser, raw_argv, is_multikueue=is_multikueue)

    if args.cleanup_after:
        args.no_cleanup = False
    elif args.skip_chamber_deploy:
        args.no_cleanup = True
    elif not args.wait_for_completion:
        args.no_cleanup = True

    if is_multikueue:
        return run_multikueue_testrunner(args, parser, raw_argv=raw_argv)

    override_wl_ns = args.workload_namespace.strip() if args.workload_namespace else None

    if args.cleanup:
        if args.dry_run:
            print(f"[dry-run] Would tear down chamber in host namespace '{args.namespace}'.")
            return 0
        with termination_signal_handlers():
            try:
                mgr = ChamberManager(
                    chamber_namespace=args.namespace,
                    workload_namespace=override_wl_ns or "default",
                    apiserver_port=args.port,
                    prometheus_port=args.prometheus_port,
                    registry_port=args.registry_port,
                    registry_memory_limit=args.registry_memory_limit,
                    kueue_image=args.kueue_image,
                    kueue_build_dir=args.kueue_build_dir,
                )
            except ValueError as exc:
                parser.error(str(exc))
            try:
                mgr.cleanup_chamber()
            finally:
                mgr.close()
        return 0

    try:
        override_q_strategy = normalize_queueing_strategy(args.queueing_mode) if args.queueing_mode else None
        status_interval_sec = _parse_positive_duration(args.status_interval, 3.0, "--status-interval")
        min_pod_duration_sec = _parse_positive_duration(args.min_pod_duration, 0.1, "--min-pod-duration")
        default_exec_sec = _parse_positive_duration(
            args.default_exec_seconds, DEFAULT_FALLBACK_EXEC_SEC, "--default-exec-seconds"
        )
        infinite_pod_sec = _parse_positive_duration(
            args.infinite_pod_duration, DEFAULT_INFINITE_POD_DURATION_SEC, "--infinite-pod-duration"
        )
        parsed_initial_window = parse_duration_seconds(args.initial_window)
        initial_window_sec = 1.0 if parsed_initial_window is None else parsed_initial_window
        max_run_seconds = parse_duration_seconds(args.duration)
    except ValueError as exc:
        parser.error(str(exc))

    plan = _plan_single_chamber_run(
        args,
        parser,
        raw_argv,
        override_q_strategy=override_q_strategy,
        override_wl_ns=override_wl_ns,
        status_interval_sec=status_interval_sec,
        min_pod_duration_sec=min_pod_duration_sec,
        default_exec_sec=default_exec_sec,
        infinite_pod_sec=infinite_pod_sec,
        initial_window_sec=initial_window_sec,
        max_run_seconds=max_run_seconds,
    )

    if args.cleanup_workloads:
        if args.dry_run:
            plan.mgr.close()
            print(
                f"[dry-run] Would delete workloads and queues in chamber '{args.namespace}' "
                f"(namespaces: {', '.join(plan.bundle.workload_namespaces)})."
            )
            return 0
        with termination_signal_handlers():
            try:
                cleanup_scenario_workloads(plan.mgr, plan.bundle)
            finally:
                plan.mgr.close()
        return 0

    if args.dry_run:
        return _print_single_chamber_dry_run(args, plan)

    return _execute_single_chamber_run(args, plan)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except BrokenPipeError:
        sys.exit(0)
    except subprocess.CalledProcessError as exc:
        sys.exit(exc.returncode or 1)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
