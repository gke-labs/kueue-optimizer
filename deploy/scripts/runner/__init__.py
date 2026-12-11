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

"""Modular scenario testrunner package for kueue-optimizer."""

from __future__ import annotations

import importlib
from typing import Any

from runner.controller_config import (
    ChamberControllerConfig,
    has_cli_controller_override,
    resolve_chamber_controller_config,
)
from runner.loader import (
    DEFAULT_INFINITE_POD_DURATION_SEC,
    DEFAULT_SCENARIO_DIR,
    InitialPodSpec,
    InitialWorkloadPodGroup,
    PreloadedScenarioInputs,
    ScenarioBundle,
    ScheduledInfraEvent,
    ScheduledWorkflowDeletion,
    ScheduledWorkflowItem,
    load_scenario_bundle,
    preload_scenario_inputs,
)
from runner.multikueue_loader import (
    MANAGEMENT_CLUSTER_KEY,
    ChamberAddress,
    InitialMultiKueueWorkloadLink,
    MultiKueueScenarioBundle,
    MultiKueueWorkerBundle,
    ensure_multikueue_cluster_kubeconfig,
    is_multikueue_scenario_dir,
    load_multikueue_scenario_bundle,
    plan_multikueue_chambers,
)
from runner.outline import print_scenario_outline
from runner.replay import (
    ReplayResult,
    apply_scenario_queues_and_wait,
    cleanup_scenario_workloads,
    release_t0_completion_hold,
    reset_reused_chamber_workloads,
    run_scenario_replay,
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

# Lazily loaded so `import runner` does not pull in the full MultiKueue replay + metrics stack.
_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "run_multikueue_testrunner": ("runner.multikueue_replay", "run_multikueue_testrunner"),
}

__all__ = [
    "ALLOWED_INFRA_GVKS",
    "ALLOWED_WORKFLOW_GVKS",
    "ALLOWED_WORKFLOW_KINDS",
    "ChamberAddress",
    "ChamberControllerConfig",
    "DEFAULT_INFINITE_POD_DURATION_SEC",
    "DEFAULT_SCENARIO_DIR",
    "InitialMultiKueueWorkloadLink",
    "InitialPodSpec",
    "InitialWorkloadPodGroup",
    "MANAGEMENT_CLUSTER_KEY",
    "MAX_K8S_NAME_LEN",
    "MultiKueueScenarioBundle",
    "MultiKueueWorkerBundle",
    "PreloadedScenarioInputs",
    "ReplayResult",
    "SERVER_METADATA_FIELDS",
    "SYSTEM_NAMESPACES",
    "ScenarioBundle",
    "ScheduledInfraEvent",
    "ScheduledWorkflowDeletion",
    "ScheduledWorkflowItem",
    "apply_scenario_queues_and_wait",
    "cleanup_scenario_workloads",
    "ensure_multikueue_cluster_kubeconfig",
    "has_cli_controller_override",
    "is_multikueue_scenario_dir",
    "load_multikueue_scenario_bundle",
    "load_scenario_bundle",
    "plan_multikueue_chambers",
    "preload_scenario_inputs",
    "print_scenario_outline",
    "release_t0_completion_hold",
    "reset_reused_chamber_workloads",
    "resolve_chamber_controller_config",
    "run_multikueue_testrunner",
    "run_scenario_replay",
    "validate_workflow_events",
]


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    mod_name, attr_name = target
    mod = importlib.import_module(mod_name)
    val = getattr(mod, attr_name)
    globals()[name] = val
    return val


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
