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
CLI flags / non-empty controller environment variables (`FAIR_SHARING_STRATEGIES`, `AFS_*`,
`KUEUE_FEATURE_GATES`) > `FAIR_SHARING` environment variable > scenario `Configuration` > default.
Blank or whitespace-only environment variable values are treated as unset, and all configuration errors
raise `ValueError` uniformly so CLI entrypoints can format them consistently.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import os
from typing import Any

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
from chamber.parsers import resolve_fair_sharing_setting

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


def _normalize_override_value(value: Any) -> Any:
    """Treat blank/whitespace-only strings (for example unset/empty env vars) as None."""
    if isinstance(value, str):
        stripped = value.strip()
        return stripped if stripped else None
    return value


def has_cli_controller_override(args: argparse.Namespace, *, include_multikueue: bool = False) -> bool:
    """Return True when any controller-configuration flag/env override other than `--fair-sharing` is set."""
    dests = CONTROLLER_OVERRIDE_DESTS + (MULTIKUEUE_OVERRIDE_DESTS if include_multikueue else ())
    if any(_normalize_override_value(getattr(args, dest, None)) is not None for dest in dests):
        return True
    return _normalize_override_value(os.environ.get("FAIR_SHARING")) is not None


def _scaled_default_wait_for_pods_ready(speedup: float, min_wall_timeout: Any) -> WaitForPodsReadyConfig:
    """Return Kueue's built-in `waitForPodsReady` defaults divided by `speedup`.

    Kueue applies `timeout=30m` and requeue backoff `60s`..`3600s` when the `waitForPodsReady` section is
    omitted. The result is not clamped to `--duration`: a timeout that would not fire within the original
    trace window must not fire within the compressed one. `recoveryTimeout` stays unset because Kueue
    defaults it to `timeout`.
    """
    cfg = resolve_wait_for_pods_ready_config(
        enabled=True,
        speedup=speedup,
        max_run_seconds=None,
        min_wall_timeout=min_wall_timeout,
        cap_to_duration=False,
    )
    cfg.implicit_default_scaled = True
    return cfg


def resolve_chamber_controller_config(
    args: argparse.Namespace,
    sc_cfg: KueueScenarioConfiguration | None,
    *,
    parser: argparse.ArgumentParser | None = None,
    max_run_seconds: float | None,
    multikueue_manager: bool = False,
) -> ChamberControllerConfig:
    """Resolve one chamber's controller settings from CLI flags and its scenario `Configuration`.

    Raises `ValueError` for invalid flag, scenario, or `--skip-chamber-deploy` combinations.
    `parser` is accepted for backward compatibility and ignored; callers format `ValueError` uniformly.
    `multikueue_manager=True` additionally resolves `Configuration.multiKueue` (`--worker-lost-timeout`,
    `--multikueue-gc-interval`).
    """
    del parser  # Kept only for backward compatibility with callers passing parser=...
    enable_fair_sharing = resolve_fair_sharing_setting(
        args.fair_sharing,
        skip_chamber_deploy=bool(args.skip_chamber_deploy and not args.cleanup_workloads),
        scenario_default=sc_cfg.fair_sharing_enabled if sc_cfg is not None else None,
    )
    raw_fs_strategies = _normalize_override_value(getattr(args, "fair_sharing_strategies", None))
    if raw_fs_strategies is not None:
        fair_sharing_strategies = parse_fair_sharing_strategies(raw_fs_strategies)
    elif sc_cfg is not None:
        fair_sharing_strategies = sc_cfg.fair_sharing_strategies
    else:
        fair_sharing_strategies = DEFAULT_FAIR_SHARING_PREEMPTION_STRATEGIES

    afs_cfg = resolve_admission_fair_sharing_config(
        enabled=args.admission_fair_sharing,
        raw_usage_half_life=_normalize_override_value(getattr(args, "afs_usage_half_life", None)),
        raw_usage_sampling_interval=_normalize_override_value(getattr(args, "afs_sampling_interval", None)),
        resource_weights=_normalize_override_value(getattr(args, "afs_resource_weights", None)),
        scenario_afs=sc_cfg.afs_raw if sc_cfg is not None else None,
        speedup=args.speedup,
        max_run_seconds=max_run_seconds,
    )

    cli_feature_gates = parse_feature_gates_arg(
        _normalize_override_value(getattr(args, "kueue_feature_gates", None))
    )

    sc_wfpr = sc_cfg.wfpr_raw if sc_cfg is not None else None
    sc_wfpr_fields = sc_wfpr if isinstance(sc_wfpr, dict) else {}
    sc_requeue_fields = sc_wfpr_fields.get("requeuingStrategy") or {}
    cli_wfpr_values = {
        kwarg: _normalize_override_value(getattr(args, dest, None))
        for kwarg, dest, _scenario_key, _nested in _WFPR_FIELDS
    }
    # Align with `chamber.manifests.resolve_wait_for_pods_ready_config`: default `requeuingStrategy.timestamp`
    # ("Eviction") is not treated as an explicit enabling/conflicting WFPR subflag.
    has_cli_wfpr_subflag = any(
        (v is not None and (kwarg != "requeuing_timestamp" or str(v).strip() not in ("", "Eviction")))
        for kwarg, v in cli_wfpr_values.items()
    )
    cli_disables_wfpr = args.wait_for_pods_ready is False or (
        args.wait_for_pods_ready is None
        and not has_cli_wfpr_subflag
        and cli_feature_gates.get("DisableWaitForPodsReady") is True
    )
    wfpr_kwargs: dict[str, Any] = {}
    for kwarg, _dest, scenario_key, nested in _WFPR_FIELDS:
        cli_value = cli_wfpr_values[kwarg]
        if cli_disables_wfpr:
            # Explicit --no-wait-for-pods-ready or --kueue-feature-gates DisableWaitForPodsReady=true
            # discards scenario waitForPodsReady fields rather than merging them and tripping the
            # disable-vs-subflag conflict check; CLI subflags still conflict.
            wfpr_kwargs[kwarg] = cli_value
        else:
            scenario_value = (sc_requeue_fields if nested else sc_wfpr_fields).get(scenario_key)
            wfpr_kwargs[kwarg] = cli_value if cli_value is not None else scenario_value
    wfpr_cfg: WaitForPodsReadyConfig | None = resolve_wait_for_pods_ready_config(
        enabled=(
            False
            if cli_disables_wfpr
            else (
                args.wait_for_pods_ready
                if args.wait_for_pods_ready is not None
                else (True if (sc_wfpr is not None or has_cli_wfpr_subflag) else None)
            )
        ),
        speedup=args.speedup,
        max_run_seconds=max_run_seconds,
        min_wall_timeout=args.wait_for_pods_ready_min_timeout,
        cap_to_duration=args.wait_for_pods_ready_cap_to_duration,
        **wfpr_kwargs,
    )

    feature_gates: dict[str, bool] = {}
    if sc_cfg is not None:
        feature_gates.update(sc_cfg.raw_feature_gates or sc_cfg.feature_gates)
    if cli_disables_wfpr and "WaitForPodsReadyUnscheduledTimeout" not in cli_feature_gates:
        feature_gates.pop("WaitForPodsReadyUnscheduledTimeout", None)
    if (
        cli_wfpr_values.get("raw_unscheduled_timeout") is not None
        and "WaitForPodsReadyUnscheduledTimeout" not in cli_feature_gates
        and feature_gates.get("WaitForPodsReadyUnscheduledTimeout") is False
    ):
        # CLI --wait-for-pods-ready-unscheduled-timeout overrides scenario featureGates=false
        # unless the operator also explicitly passed WaitForPodsReadyUnscheduledTimeout=false via CLI.
        feature_gates.pop("WaitForPodsReadyUnscheduledTimeout", None)
    feature_gates.update(cli_feature_gates)
    effective_cli_wfpr_override = (
        args.wait_for_pods_ready
        if args.wait_for_pods_ready is not None
        else (True if has_cli_wfpr_subflag else (False if cli_disables_wfpr else None))
    )
    wfpr_cfg, feature_gates = reconcile_wait_for_pods_ready_feature_gates(
        wfpr_cfg,
        feature_gates,
        cli_wfpr_override=effective_cli_wfpr_override,
        cli_feature_gates=cli_feature_gates,
    )
    if (
        wfpr_cfg is not None
        and wfpr_cfg.enabled
        and not wfpr_cfg.configured
        and float(args.speedup) > 1.0
        and not getattr(args, "skip_chamber_deploy", False)
    ):
        # Kueue's built-in waitForPodsReady defaults are wall-clock timers too. Scale them like configured
        # ones, so an unconfigured run does not keep a 30m timeout that lasts 30m x speedup of trace time.
        # A reused chamber keeps the timers it was deployed with.
        wfpr_cfg = _scaled_default_wait_for_pods_ready(float(args.speedup), args.wait_for_pods_ready_min_timeout)

    mk_cfg: MultiKueueConfigSettings | None = None
    raw_worker_lost_timeout = _normalize_override_value(getattr(args, "worker_lost_timeout", None))
    raw_gc_interval = _normalize_override_value(getattr(args, "multikueue_gc_interval", None))
    if multikueue_manager:
        resolved_mk = resolve_multikueue_config(
            scenario_multikueue=sc_cfg.multikueue_raw if sc_cfg is not None else None,
            raw_worker_lost_timeout=raw_worker_lost_timeout,
            raw_gc_interval=raw_gc_interval,
            speedup=args.speedup,
        )
        mk_cfg = resolved_mk if resolved_mk.configured else None
    elif raw_worker_lost_timeout is not None or raw_gc_interval is not None:
        # Validate CLI MultiKueue duration values consistently even on single-chamber / worker callers.
        resolve_multikueue_config(
            scenario_multikueue=None,
            raw_worker_lost_timeout=raw_worker_lost_timeout,
            raw_gc_interval=raw_gc_interval,
            speedup=args.speedup,
        )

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
