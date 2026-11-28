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

"""Per-chamber Kueue controller configuration resolved from testrunner CLI flags and a scenario `Configuration`.

Single-chamber and MultiKueue replays share this module so every chamber applies one precedence rule:
CLI flag > `FAIR_SHARING` environment variable (Fair Sharing only) > scenario `Configuration` > default.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from typing import Any

from chamber.cli import resolve_fair_sharing_arg
from chamber.constants import DEFAULT_FAIR_SHARING_PREEMPTION_STRATEGIES
from chamber.manifests import (
    AdmissionFairSharingConfig,
    KueueScenarioConfiguration,
    MultiKueueConfigSettings,
    WaitForPodsReadyConfig,
    parse_fair_sharing_strategies,
    parse_feature_gates_arg,
    reconcile_wait_for_pods_ready_feature_gates,
    resolve_admission_fair_sharing_config,
    resolve_multikueue_config,
    resolve_wait_for_pods_ready_config,
)

# (resolve_wait_for_pods_ready_config keyword, argparse dest, scenario key, key lives under `requeuingStrategy`)
_WFPR_FIELDS: tuple[tuple[str, str, str, bool], ...] = (
    ("raw_timeout", "wait_for_pods_ready_timeout", "timeout", False),
    ("raw_recovery_timeout", "wait_for_pods_ready_recovery_timeout", "recoveryTimeout", False),
    ("raw_unscheduled_timeout", "wait_for_pods_ready_unscheduled_timeout", "unscheduledTimeout", False),
    ("block_admission", "wait_for_pods_ready_block_admission", "blockAdmission", False),
    ("requeuing_timestamp", "wait_for_pods_ready_requeue_timestamp", "timestamp", True),
    ("backoff_limit_count", "wait_for_pods_ready_backoff_limit", "backoffLimitCount", True),
    ("raw_backoff_base", "wait_for_pods_ready_backoff_base", "backoffBaseSeconds", True),
    ("raw_backoff_max", "wait_for_pods_ready_backoff_max", "backoffMaxSeconds", True),
)

# argparse dests that change Kueue's controller configuration and therefore only apply when a chamber is deployed.
CONTROLLER_OVERRIDE_DESTS: tuple[str, ...] = (
    "fair_sharing_strategies",
    "admission_fair_sharing",
    "afs_usage_half_life",
    "afs_sampling_interval",
    "afs_resource_weights",
    "wait_for_pods_ready",
    *(dest for _kwarg, dest, _key, _nested in _WFPR_FIELDS),
    "kueue_feature_gates",
)
MULTIKUEUE_OVERRIDE_DESTS: tuple[str, ...] = ("worker_lost_timeout", "multikueue_gc_interval")


@dataclass
class ChamberControllerConfig:
    """Effective Kueue controller settings for one chamber."""

    enable_fair_sharing: bool
    fair_sharing_strategies: tuple[str, ...]
    admission_fair_sharing: AdmissionFairSharingConfig
    wait_for_pods_ready: WaitForPodsReadyConfig | None
    kueue_feature_gates: dict[str, bool]
    kueue_resources_config: dict[str, Any] | None = None
    manage_jobs_without_queue_name: bool | None = None
    multi_kueue_config: MultiKueueConfigSettings | None = None

    def chamber_kwargs(self) -> dict[str, Any]:
        """Keyword arguments accepted by `ChamberManager(...)`."""
        kwargs: dict[str, Any] = {
            "enable_fair_sharing": self.enable_fair_sharing,
            "fair_sharing_strategies": self.fair_sharing_strategies,
            "admission_fair_sharing": self.admission_fair_sharing,
            "wait_for_pods_ready": self.wait_for_pods_ready,
            "kueue_feature_gates": self.kueue_feature_gates,
            "kueue_resources_config": self.kueue_resources_config,
            "manage_jobs_without_queue_name": self.manage_jobs_without_queue_name,
        }
        if self.multi_kueue_config is not None:
            kwargs["multi_kueue_config"] = self.multi_kueue_config
        return kwargs


def has_cli_controller_override(args: argparse.Namespace, *, include_multikueue: bool = False) -> bool:
    """Return True when any controller-configuration flag other than `--fair-sharing` was passed explicitly."""
    dests = CONTROLLER_OVERRIDE_DESTS + (MULTIKUEUE_OVERRIDE_DESTS if include_multikueue else ())
    return any(getattr(args, dest, None) is not None for dest in dests)


def resolve_chamber_controller_config(
    args: argparse.Namespace,
    sc_cfg: KueueScenarioConfiguration | None,
    *,
    parser: argparse.ArgumentParser,
    max_run_seconds: float | None,
    multikueue_manager: bool = False,
) -> ChamberControllerConfig:
    """Resolve one chamber's controller settings from CLI flags and its scenario `Configuration`.

    Raises `ValueError` for invalid flag or scenario values. `--fair-sharing` / `--no-fair-sharing` combined
    with `--skip-chamber-deploy` is reported through `parser.error`. `multikueue_manager=True` additionally
    resolves `Configuration.multiKueue` (`--worker-lost-timeout`, `--multikueue-gc-interval`).
    """
    enable_fair_sharing = resolve_fair_sharing_arg(
        args.fair_sharing,
        args.skip_chamber_deploy and not args.cleanup_workloads,
        parser,
        scenario_default=sc_cfg.fair_sharing_enabled if sc_cfg is not None else None,
    )
    if args.fair_sharing_strategies is not None:
        fair_sharing_strategies = parse_fair_sharing_strategies(args.fair_sharing_strategies)
    elif sc_cfg is not None:
        fair_sharing_strategies = sc_cfg.fair_sharing_strategies
    else:
        fair_sharing_strategies = DEFAULT_FAIR_SHARING_PREEMPTION_STRATEGIES

    afs_cfg = resolve_admission_fair_sharing_config(
        enabled=args.admission_fair_sharing,
        raw_usage_half_life=args.afs_usage_half_life,
        raw_usage_sampling_interval=args.afs_sampling_interval,
        resource_weights=args.afs_resource_weights,
        scenario_afs=sc_cfg.afs_raw if sc_cfg is not None else None,
        speedup=args.speedup,
        max_run_seconds=max_run_seconds,
    )

    sc_wfpr = sc_cfg.wfpr_raw if sc_cfg is not None else None
    sc_wfpr_fields = sc_wfpr if isinstance(sc_wfpr, dict) else {}
    sc_requeue_fields = sc_wfpr_fields.get("requeuingStrategy") or {}
    wfpr_kwargs: dict[str, Any] = {}
    for kwarg, dest, scenario_key, nested in _WFPR_FIELDS:
        cli_value = getattr(args, dest)
        scenario_value = (sc_requeue_fields if nested else sc_wfpr_fields).get(scenario_key)
        wfpr_kwargs[kwarg] = cli_value if cli_value is not None else scenario_value
    wfpr_cfg: WaitForPodsReadyConfig | None = resolve_wait_for_pods_ready_config(
        enabled=(
            args.wait_for_pods_ready
            if args.wait_for_pods_ready is not None
            else (True if sc_wfpr is not None else None)
        ),
        speedup=args.speedup,
        max_run_seconds=max_run_seconds,
        min_wall_timeout=args.wait_for_pods_ready_min_timeout,
        cap_to_duration=args.wait_for_pods_ready_cap_to_duration,
        **wfpr_kwargs,
    )

    cli_feature_gates = parse_feature_gates_arg(args.kueue_feature_gates)
    feature_gates: dict[str, bool] = {}
    if sc_cfg is not None:
        feature_gates.update(sc_cfg.raw_feature_gates or sc_cfg.feature_gates)
    feature_gates.update(cli_feature_gates)
    wfpr_cfg, feature_gates = reconcile_wait_for_pods_ready_feature_gates(
        wfpr_cfg,
        feature_gates,
        cli_wfpr_override=args.wait_for_pods_ready,
        cli_feature_gates=cli_feature_gates,
    )

    mk_cfg: MultiKueueConfigSettings | None = None
    if multikueue_manager:
        resolved_mk = resolve_multikueue_config(
            scenario_multikueue=sc_cfg.multikueue_raw if sc_cfg is not None else None,
            raw_worker_lost_timeout=getattr(args, "worker_lost_timeout", None),
            raw_gc_interval=getattr(args, "multikueue_gc_interval", None),
            speedup=args.speedup,
        )
        mk_cfg = resolved_mk if resolved_mk.configured else None

    return ChamberControllerConfig(
        enable_fair_sharing=enable_fair_sharing,
        fair_sharing_strategies=fair_sharing_strategies,
        admission_fair_sharing=afs_cfg,
        wait_for_pods_ready=wfpr_cfg,
        kueue_feature_gates=feature_gates,
        kueue_resources_config=sc_cfg.resources_block if sc_cfg is not None else None,
        manage_jobs_without_queue_name=sc_cfg.manage_jobs_without_queue_name if sc_cfg is not None else None,
        multi_kueue_config=mk_cfg,
    )
