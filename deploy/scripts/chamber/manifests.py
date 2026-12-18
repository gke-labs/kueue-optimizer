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

"""Kubernetes/Kueue manifest builders and deployment manifest patch helpers."""

from __future__ import annotations

import base64
from dataclasses import dataclass, field
import math
from pathlib import Path
import re
from typing import Any

import yaml

from chamber.constants import (
    DEFAULT_FAIR_SHARING_PREEMPTION_STRATEGIES,
    DEFAULT_FLAVOR_NAME,
    DEFAULT_MULTIKUEUE_MIN_GC_INTERVAL_WALL_SEC,
    DEFAULT_MULTIKUEUE_MIN_WORKER_LOST_WALL_SEC,
    MULTIKUEUE_PART_OF_LABEL_VALUE,
    SMALL_CHAMBER_RESOURCE_REQUESTS,
    validate_dns_label,
)
from chamber.parsers import (
    normalize_resource_profile,
    normalize_scrape_interval,
    parse_duration_seconds,
    parse_k8s_quantity,
)


DEFAULT_WAIT_FOR_PODS_READY_TIMEOUT_SEC = 1800.0  # 30m default in Kueue > v0.19
DEFAULT_WAIT_FOR_PODS_READY_MIN_WALL_SEC = 2.0
DEFAULT_WAIT_FOR_PODS_READY_MAX_DURATION_FRACTION = 0.5
DEFAULT_AFS_SAMPLING_INTERVAL_SEC = 300.0
DEFAULT_AFS_MIN_SAMPLING_WALL_SEC = 0.5

_UNSET: Any = object()

VALID_FAIR_SHARING_STRATEGY_SETS: tuple[tuple[str, ...], ...] = (
    ("LessThanOrEqualToFinalShare",),
    ("LessThanInitialShare",),
    ("LessThanOrEqualToFinalShare", "LessThanInitialShare"),
)

# Known Kueue feature gates (v0.19 - v0.21+) used to strip unrecognized, graduated/removed,
# GA-locked, or deprecated sunset gates scraped from older clusters so chamber Kueue never
# fails LoadAndValidateFeatureGates on startup.
KNOWN_KUEUE_FEATURE_GATES: frozenset[str] = frozenset(
    {
        "AdmissionFairSharing",
        "AdmissionFairSharingAnchorAtQuotaReservation",
        "AdmissionGatedBy",
        "AssignQueueLabelsForPods",
        "ClassicalPreemptionCandidateOrderCache",
        "CleanupProvisioningRequestsOnEviction",
        "ConcurrentAdmission",
        "ConfigurablePreemptions",
        "CustomMetricLabels",
        "DeferRayServiceFinalizationForRedisCleanup",
        "DeploymentJobUIDLabel",
        "DisableWaitForPodsReady",
        "DynamicQuotaOrchestration",
        "ElasticJobsViaWorkloadSlices",
        "ElasticJobsViaWorkloadSlicesFlavorChangeFromZero",
        "ElasticJobsViaWorkloadSlicesForProvisioningRequests",
        "ElasticJobsViaWorkloadSlicesWithPartialReplicaScaleUp",
        "ElasticJobsViaWorkloadSlicesWithTAS",
        "EnforceProvisioningPodTemplateContents",
        "FailureRecoveryPolicy",
        "FairSharingPreemptWithinNominal",
        "FairSharingPrioritizeNonBorrowing",
        "FairSharingReevaluatePreemptionCandidates",
        "FairSharingRefill",
        "FairSharingVerifyFinalTargets",
        "FastQuotaReleaseInPodIntegration",
        "FinalizeTerminatingPodGroups",
        "FinishOrphanedWorkloads",
        "FlavorFungibility",
        "FlavorFungibilityPreserveScanProgress",
        "HighMaxParallelismWithinReconcile",
        "KubeRayEvictOnInconsistentTopologyRequest",
        "KubeRayServiceUsingTopLevelSuspend",
        "KueueDRADeviceFeasibility",
        "KueueDRAIntegration",
        "KueueDRAIntegrationConsumableCapacity",
        "KueueDRAIntegrationDeviceTaints",
        "KueueDRAIntegrationExtendedResource",
        "KueueDRAIntegrationPartitionableDevices",
        "KueueDRAIntegrationPrioritizedList",
        "KueueDRARejectWorkloadsWhenDRADisabled",
        "LWSImmutableGroupSize",
        "LocalQueueMetrics",
        "MetricForWorkloadCreationLatency",
        "MetricsAccessControl",
        "MetricsForCohorts",
        "MultiKueue",
        "MultiKueueAdaptersForCustomJobs",
        "MultiKueueBatchJobClearingTTLSecondsAfterFinishedOnWorkerCluster",
        "MultiKueueClusterProfile",
        "MultiKueueIncrementalDispatcherConfig",
        "MultiKueueIncrementalDispatcherRespectConfigOrder",
        "MultiKueueKubeConfigPathValidation",
        "MultiKueueManagerQuotaAutomation",
        "MultiKueueOrchestratedPreemption",
        "MultiKueueRayInTreeAutoscaling",
        "MultiKueueRemoteSpecSync",
        "MultiKueueReuseClientConnectionConfigForWorkers",
        "PartialAdmission",
        "PodGroupSchedulingShapeOrdering",
        "PodIntegrationCountSucceededPodsAsReady",
        "PodIntegrationValidateGroupOwner",
        "PodIntegrationVerifyRoleRequests",
        "PrioritizePreemptorWorkloads",
        "PriorityBoost",
        "PrioritySortingWithinCohort",
        "QuotaCheckStrategy",
        "RayClusterHeadPodReady",
        "RayServiceValidateUpgradeStrategy",
        "ReclaimablePods",
        "RecomputeAssignmentUponPreemptionTargetsOverlap",
        "RejectUpdatesToCQWithInvalidOnFlavors",
        "RemoveFinalizersWithStrictPatch",
        "ReservedResourceNameValidation",
        "SchedulerLibraryDeepIntegration",
        "SchedulerLibraryIntegration",
        "SchedulingEquivalenceHashing",
        "SchedulingEquivalenceHashingIgnorePodSetName",
        "ShortWorkloadNames",
        "SkipAncestorCheckForDeletedWorkloads",
        "SkipChildJobSuspension",
        "SkipReassignmentForPodOwnedWorkloads",
        "SparkApplicationIntegration",
        "TASAssignmentsEncodingByHostnamePrefix",
        "TASBalancedPlacement",
        "TASCacheNodeMatchResults",
        "TASCacheTopologyTree",
        "TASCachingRemainingResources",
        "TASFailedNodeReplacement",
        "TASFailedNodeReplacementFailFast",
        "TASGroupedPodSetSlicing",
        "TASHandleOverlappingFlavors",
        "TASLeaderPodSetFeasibility",
        "TASMultiLayerTopology",
        "TASNodeFeasibilityForAllLevels",
        "TASPartialSlices",
        "TASProfileMixed",
        "TASRecomputeAssignmentWithinSchedulingCycle",
        "TASRejectFalseUnconstrainedTopology",
        "TASReplaceMultipleFailedNodes",
        "TASReplaceNodeDueToNotReadyOverFixedTime",
        "TASReplaceNodeOnNodeTaints",
        "TASReplaceNodeOnPodTermination",
        "TASRespectNodeAffinityPreferred",
        "TASTopologySpreading",
        "TASValidateWorkloadSliceSize",
        "TLSOptions",
        "TopologyAwareScheduling",
        "UnadmittedWorkloadsExplicitStatus",
        "UnadmittedWorkloadsObservability",
        "ValidateRayAndSparkJobUpdates",
        "VectorizedResourceRequests",
        "VisibilityOnDemand",
        "WaitForPodsReadyMaxNotReady",
        "WaitForPodsReadyUnscheduledTimeout",
        "WorkloadIdentifierAnnotations",
        "WorkloadLevelWaitForPodsReady",
        "WorkloadPriorityClassDefaulting",
        "WorkloadRequestUseMergePatch",
        "WorkloadValidateResourcesAreNonNegative",
        "WorkloadValidationForPodSetMetadata",
    }
)

# GA feature gates with LockToDefault=true in Kueue: setting != default crashes startup today,
# and setting == default becomes an unrecognized-gate crash as soon as a newer Kueue removes them.
LOCKED_GA_KUEUE_FEATURE_GATES: dict[str, bool] = {
    "MetricForWorkloadCreationLatency": True,
    "TASValidateWorkloadSliceSize": True,
    "TLSOptions": True,
    "ValidateRayAndSparkJobUpdates": True,
}

# Deprecated sunset feature gates slated for removal in newer Kueue releases.
DEPRECATED_KUEUE_FEATURE_GATES: dict[str, bool] = {
    "DeferRayServiceFinalizationForRedisCleanup": False,
    "TASReplaceNodeDueToNotReadyOverFixedTime": False,
}

# Alpha default-off feature gates (used to auto-satisfy parent dependencies when a child gate is enabled).
DEFAULT_OFF_KUEUE_FEATURE_GATES: frozenset[str] = frozenset(
    {
        "ConcurrentAdmission",
        "ConfigurablePreemptions",
        "CustomMetricLabels",
        "DisableWaitForPodsReady",
        "DynamicQuotaOrchestration",
        "ElasticJobsViaWorkloadSlicesFlavorChangeFromZero",
        "ElasticJobsViaWorkloadSlicesForProvisioningRequests",
        "ElasticJobsViaWorkloadSlicesWithPartialReplicaScaleUp",
        "ElasticJobsViaWorkloadSlicesWithTAS",
        "FailureRecoveryPolicy",
        "FairSharingRefill",
        "FastQuotaReleaseInPodIntegration",
        "KubeRayEvictOnInconsistentTopologyRequest",
        "KueueDRADeviceFeasibility",
        "KueueDRAIntegrationDeviceTaints",
        "KueueDRAIntegrationPrioritizedList",
        "MetricsAccessControl",
        "MultiKueueBatchJobClearingTTLSecondsAfterFinishedOnWorkerCluster",
        "MultiKueueClusterProfile",
        "MultiKueueManagerQuotaAutomation",
        "MultiKueueRayInTreeAutoscaling",
        "PrioritizePreemptorWorkloads",
        "PriorityBoost",
        "SchedulerLibraryDeepIntegration",
        "SchedulerLibraryIntegration",
        "ShortWorkloadNames",
        "SkipChildJobSuspension",
        "SparkApplicationIntegration",
        "TASBalancedPlacement",
        "TASRejectFalseUnconstrainedTopology",
        "TASReplaceMultipleFailedNodes",
        "TASRespectNodeAffinityPreferred",
        "TASTopologySpreading",
        "UnadmittedWorkloadsExplicitStatus",
        "WaitForPodsReadyMaxNotReady",
        "WaitForPodsReadyUnscheduledTimeout",
        "WorkloadLevelWaitForPodsReady",
        "WorkloadRequestUseMergePatch",
    }
)

KUEUE_FEATURE_GATE_DEPENDENCIES: dict[str, tuple[str, ...]] = {
    "AdmissionFairSharingAnchorAtQuotaReservation": ("AdmissionFairSharing",),
    "ElasticJobsViaWorkloadSlicesFlavorChangeFromZero": ("ElasticJobsViaWorkloadSlices",),
    "ElasticJobsViaWorkloadSlicesForProvisioningRequests": ("ElasticJobsViaWorkloadSlices",),
    "ElasticJobsViaWorkloadSlicesWithTAS": ("ElasticJobsViaWorkloadSlices", "TopologyAwareScheduling"),
    "FlavorFungibilityPreserveScanProgress": ("FlavorFungibility",),
    "KueueDRADeviceFeasibility": ("KueueDRAIntegration", "TopologyAwareScheduling", "TASNodeFeasibilityForAllLevels"),
    "KueueDRAIntegrationConsumableCapacity": ("KueueDRAIntegration",),
    "KueueDRAIntegrationDeviceTaints": ("KueueDRADeviceFeasibility",),
    "KueueDRAIntegrationExtendedResource": ("KueueDRAIntegration",),
    "KueueDRAIntegrationPartitionableDevices": ("KueueDRAIntegration",),
    "KueueDRAIntegrationPrioritizedList": ("KueueDRAIntegration",),
    "MultiKueueRayInTreeAutoscaling": ("MultiKueue", "ElasticJobsViaWorkloadSlices", "SkipChildJobSuspension"),
    "MultiKueueReuseClientConnectionConfigForWorkers": ("MultiKueue",),
    "SchedulerLibraryDeepIntegration": ("SchedulerLibraryIntegration",),
    "SchedulerLibraryIntegration": ("TopologyAwareScheduling",),
    "SchedulingEquivalenceHashingIgnorePodSetName": ("SchedulingEquivalenceHashing",),
    "TASBalancedPlacement": ("TopologyAwareScheduling",),
    "TASFailedNodeReplacement": ("TopologyAwareScheduling",),
    "TASFailedNodeReplacementFailFast": ("TopologyAwareScheduling", "TASFailedNodeReplacement"),
    "TASGroupedPodSetSlicing": ("TopologyAwareScheduling",),
    "TASHandleOverlappingFlavors": ("TopologyAwareScheduling",),
    "TASLeaderPodSetFeasibility": ("TopologyAwareScheduling",),
    "TASMultiLayerTopology": ("TopologyAwareScheduling",),
    "TASNodeFeasibilityForAllLevels": ("TopologyAwareScheduling",),
    "TASPartialSlices": ("TopologyAwareScheduling",),
    "TASProfileMixed": ("TopologyAwareScheduling",),
    "TASRecomputeAssignmentWithinSchedulingCycle": ("TopologyAwareScheduling",),
    "TASRejectFalseUnconstrainedTopology": ("TopologyAwareScheduling",),
    "TASReplaceMultipleFailedNodes": ("TopologyAwareScheduling", "TASFailedNodeReplacement"),
    "TASReplaceNodeOnNodeTaints": ("TopologyAwareScheduling",),
    "TASReplaceNodeOnPodTermination": ("TopologyAwareScheduling", "TASFailedNodeReplacement"),
    "TASRespectNodeAffinityPreferred": ("TopologyAwareScheduling",),
    "TASTopologySpreading": ("TopologyAwareScheduling",),
    "UnadmittedWorkloadsExplicitStatus": ("UnadmittedWorkloadsObservability",),
}


def format_go_duration_seconds(seconds: float) -> str:
    """Format a non-negative duration in seconds as a Go time.ParseDuration string ('0s', '10s', '2500ms')."""
    if seconds <= 0:
        return "0s"
    if abs(seconds - round(seconds)) < 1e-3:
        return f"{int(round(seconds))}s"
    return f"{max(100, int(round(seconds * 1000)))}ms"


def _parse_duration_field(
    val: Any,
    field_name: str,
    *,
    allow_zero: bool = True,
    blank_as_none: bool = False,
) -> float | None:
    """Parse and validate a finite non-negative (or strictly positive) duration field in seconds."""
    if val is None:
        return None
    if isinstance(val, bool):
        raise ValueError(f"Invalid {field_name}: boolean {val!r} is not a duration")
    if isinstance(val, (int, float)):
        fval = float(val)
    else:
        s = str(val).strip()
        if not s:
            if blank_as_none:
                return None
            raise ValueError(f"Invalid {field_name}: {val!r}")
        parsed = parse_duration_seconds(s)
        if parsed is None:
            raise ValueError(f"Invalid {field_name}: {val!r}")
        fval = parsed
    if not math.isfinite(fval) or (fval < 0 if allow_zero else fval <= 0):
        cmp_str = ">= 0" if allow_zero else "> 0"
        raise ValueError(f"{field_name} must be a finite duration {cmp_str} (got {val!r})")
    return fval


def _scale_wall_duration(
    raw_sec: float | None,
    speedup: float,
    *,
    min_wall_sec: float,
    max_wall_sec: float | None = None,
    preserve_zero: bool = True,
) -> tuple[float | None, bool, bool]:
    """Scale a simulated duration by `speedup` with wall-clock floor and optional cap.

    Returns `(effective_sec, was_floored, was_clamped)`.
    """
    if raw_sec is None:
        return None, False, False
    if preserve_zero and raw_sec == 0.0:
        return 0.0, False, False
    eff = raw_sec / speedup
    floored = False
    if eff < min_wall_sec:
        eff = min_wall_sec
        floored = True
    clamped = False
    if max_wall_sec is not None and eff > max_wall_sec:
        eff = max_wall_sec
        clamped = True
        floored = False
    return eff, floored, clamped


@dataclass
class WaitForPodsReadyConfig:
    """Resolved Kueue waitForPodsReady configuration adjusted for --speedup and --duration.

    In Kueue > v0.19, `waitForPodsReady` is enabled by default (`timeout: 30m`) when the
    `waitForPodsReady` YAML section is omitted (`enabled=True, configured=False`), and can only
    be disabled globally via `featureGates.DisableWaitForPodsReady=true` (`enabled=False`).
    """

    enabled: bool = True
    configured: bool = False
    raw_timeout_sec: float = DEFAULT_WAIT_FOR_PODS_READY_TIMEOUT_SEC
    effective_timeout_sec: float = DEFAULT_WAIT_FOR_PODS_READY_TIMEOUT_SEC
    clamped_timeout_to_duration: bool = False
    floored_timeout_to_min: bool = False
    raw_recovery_timeout_sec: float | None = None
    effective_recovery_timeout_sec: float | None = None
    clamped_recovery_to_duration: bool = False
    raw_unscheduled_timeout_sec: float | None = None
    effective_unscheduled_timeout_sec: float | None = None
    clamped_unscheduled_to_duration: bool = False
    clamped_unscheduled_to_timeout: bool = False
    block_admission: bool | None = None
    requeuing_timestamp: str = "Eviction"
    backoff_limit_count: int | None = None
    raw_backoff_base_sec: float | None = None
    effective_backoff_base_sec: int | None = None
    raw_backoff_max_sec: float | None = None
    effective_backoff_max_sec: int | None = None
    # True when Kueue's built-in defaults were scaled by 1/--speedup because the run did not configure waitForPodsReady.
    implicit_default_scaled: bool = False

    def required_feature_gates(self) -> dict[str, bool]:
        """Return Kueue feature gates required to realize this waitForPodsReady configuration."""
        if not self.enabled:
            return {"DisableWaitForPodsReady": True}
        if self.configured and self.effective_unscheduled_timeout_sec is not None:
            return {"WaitForPodsReadyUnscheduledTimeout": True}
        return {}

    def summary_str(self) -> str:
        if not self.enabled:
            return "disabled (DisableWaitForPodsReady=true)"
        if not self.configured:
            return "default (enabled in Kueue, timeout=30m)"
        notes: list[str] = [
            f"timeout={format_go_duration_seconds(self.effective_timeout_sec)} "
            f"(raw {format_go_duration_seconds(self.raw_timeout_sec)})"
        ]
        if self.clamped_timeout_to_duration:
            notes.append("clamped-to-duration")
        elif self.floored_timeout_to_min:
            notes.append("floored-to-min")
        if self.effective_recovery_timeout_sec is not None:
            notes.append(
                f"recoveryTimeout={format_go_duration_seconds(self.effective_recovery_timeout_sec)}"
                + (
                    f" (raw {format_go_duration_seconds(self.raw_recovery_timeout_sec)})"
                    if self.raw_recovery_timeout_sec is not None
                    else ""
                )
            )
        if self.effective_unscheduled_timeout_sec is not None:
            unsch_note = (
                f"unscheduledTimeout={format_go_duration_seconds(self.effective_unscheduled_timeout_sec)}"
                + (
                    f" (raw {format_go_duration_seconds(self.raw_unscheduled_timeout_sec)})"
                    if self.raw_unscheduled_timeout_sec is not None
                    else ""
                )
            )
            if self.clamped_unscheduled_to_timeout:
                unsch_note += " [clamped-to-timeout]"
            elif self.clamped_unscheduled_to_duration:
                unsch_note += " [clamped-to-duration]"
            notes.append(unsch_note)
        if self.block_admission is not None:
            notes.append(f"blockAdmission={str(self.block_admission).lower()}")
        if self.effective_backoff_base_sec is not None:
            notes.append(f"backoffBase={self.effective_backoff_base_sec}s")
        if self.effective_backoff_max_sec is not None:
            notes.append(f"backoffMax={self.effective_backoff_max_sec}s")
        if self.backoff_limit_count is not None:
            notes.append(f"backoffLimit={self.backoff_limit_count}")
        summary = ", ".join(notes)
        if self.implicit_default_scaled:
            return f"Kueue defaults scaled by 1/--speedup: {summary}"
        return summary

    def to_kueue_dict(self) -> dict[str, Any] | None:
        """Render the `waitForPodsReady` Kueue Configuration mapping, or None when inactive/default."""
        if not (self.enabled and self.configured):
            return None
        wfpr_block: dict[str, Any] = {
            "timeout": format_go_duration_seconds(self.effective_timeout_sec),
        }
        if self.effective_recovery_timeout_sec is not None:
            wfpr_block["recoveryTimeout"] = format_go_duration_seconds(self.effective_recovery_timeout_sec)
        if self.effective_unscheduled_timeout_sec is not None:
            wfpr_block["unscheduledTimeout"] = format_go_duration_seconds(self.effective_unscheduled_timeout_sec)
        if self.block_admission is not None:
            wfpr_block["blockAdmission"] = bool(self.block_admission)
        has_req = (
            self.requeuing_timestamp != "Eviction"
            or self.backoff_limit_count is not None
            or self.effective_backoff_base_sec is not None
            or self.effective_backoff_max_sec is not None
        )
        if has_req:
            req_block: dict[str, Any] = {"timestamp": self.requeuing_timestamp}
            if self.backoff_limit_count is not None:
                req_block["backoffLimitCount"] = int(self.backoff_limit_count)
            if self.effective_backoff_base_sec is not None:
                req_block["backoffBaseSeconds"] = int(self.effective_backoff_base_sec)
            if self.effective_backoff_max_sec is not None:
                req_block["backoffMaxSeconds"] = int(self.effective_backoff_max_sec)
            wfpr_block["requeuingStrategy"] = req_block
        return wfpr_block


def resolve_wait_for_pods_ready_config(
    *,
    enabled: bool | None = None,
    raw_timeout: str | float | None = None,
    raw_recovery_timeout: str | float | None = None,
    raw_unscheduled_timeout: str | float | None = None,
    block_admission: bool | None = None,
    requeuing_timestamp: str | None = None,
    backoff_limit_count: int | None = None,
    raw_backoff_base: str | float | None = None,
    raw_backoff_max: str | float | None = None,
    speedup: float = 1.0,
    max_run_seconds: float | None = None,
    min_wall_timeout: str | float | None = DEFAULT_WAIT_FOR_PODS_READY_MIN_WALL_SEC,
    cap_to_duration: bool = True,
    max_duration_fraction: float = DEFAULT_WAIT_FOR_PODS_READY_MAX_DURATION_FRACTION,
) -> WaitForPodsReadyConfig:
    """Adjust Kueue waitForPodsReady timeouts and backoffs to --speedup and --duration."""
    has_explicit_subflag = any(
        x is not None
        for x in (
            raw_timeout,
            raw_recovery_timeout,
            raw_unscheduled_timeout,
            block_admission,
            backoff_limit_count,
            raw_backoff_base,
            raw_backoff_max,
        )
    ) or (requeuing_timestamp is not None and str(requeuing_timestamp).strip() not in ("", "Eviction"))

    if enabled is False:
        if has_explicit_subflag:
            raise ValueError(
                "Cannot combine --no-wait-for-pods-ready / DisableWaitForPodsReady with "
                "waitForPodsReady timeout, unscheduledTimeout, recoveryTimeout, or backoff settings"
            )
        return WaitForPodsReadyConfig(enabled=False, configured=False)

    if enabled is None and not has_explicit_subflag:
        return WaitForPodsReadyConfig(enabled=True, configured=False)

    eff_speedup = max(1e-6, float(speedup))
    parsed_floor = _parse_duration_field(
        min_wall_timeout, "min_wall_timeout", allow_zero=True, blank_as_none=True
    )
    min_floor = max(0.5, parsed_floor if parsed_floor is not None and parsed_floor > 0 else DEFAULT_WAIT_FOR_PODS_READY_MIN_WALL_SEC)

    parsed_t = _parse_duration_field(
        raw_timeout, "--wait-for-pods-ready-timeout", allow_zero=False, blank_as_none=True
    )
    raw_t = parsed_t if parsed_t is not None else DEFAULT_WAIT_FOR_PODS_READY_TIMEOUT_SEC

    duration_cap: float | None = None
    if cap_to_duration and max_run_seconds is not None and max_run_seconds > 0:
        frac = max(0.1, min(0.9, float(max_duration_fraction)))
        duration_cap = max(min(min_floor, max_run_seconds * 0.8), max_run_seconds * frac)

    scaled_t_opt, floored_t, clamped_t = _scale_wall_duration(
        raw_t, eff_speedup, min_wall_sec=min_floor, max_wall_sec=duration_cap, preserve_zero=False
    )
    assert scaled_t_opt is not None
    scaled_t = scaled_t_opt

    raw_rec_sec = _parse_duration_field(
        raw_recovery_timeout, "--wait-for-pods-ready-recovery-timeout", allow_zero=True, blank_as_none=True
    )
    eff_rec_sec, _, clamped_rec = _scale_wall_duration(
        raw_rec_sec, eff_speedup, min_wall_sec=min_floor, max_wall_sec=duration_cap
    )

    raw_unsch_sec = _parse_duration_field(
        raw_unscheduled_timeout,
        "--wait-for-pods-ready-unscheduled-timeout",
        allow_zero=True,
        blank_as_none=True,
    )
    if raw_unsch_sec is not None and raw_unsch_sec > raw_t + 1e-6:
        raise ValueError(
            f"waitForPodsReady.unscheduledTimeout ({raw_unscheduled_timeout!r}) must not exceed "
            f"waitForPodsReady.timeout ({format_go_duration_seconds(raw_t)})"
        )
    eff_unsch_sec, _, clamped_unsch_dur = _scale_wall_duration(
        raw_unsch_sec, eff_speedup, min_wall_sec=min_floor, max_wall_sec=duration_cap
    )
    clamped_unsch_timeout = False
    if eff_unsch_sec is not None and eff_unsch_sec > scaled_t:
        eff_unsch_sec = scaled_t
        clamped_unsch_timeout = True

    raw_bb_sec = _parse_duration_field(
        raw_backoff_base, "--wait-for-pods-ready-backoff-base", allow_zero=False, blank_as_none=True
    )
    eff_bb_sec: int | None = None
    if raw_bb_sec is not None:
        scaled_bb = max(1, int(round(raw_bb_sec / eff_speedup)))
        if cap_to_duration and max_run_seconds is not None and max_run_seconds > 0:
            scaled_bb = min(scaled_bb, max(1, int(max_run_seconds * 0.25)))
        eff_bb_sec = scaled_bb
    elif eff_speedup > 1.0 or (cap_to_duration and max_run_seconds is not None and max_run_seconds > 0):
        # Scale Kueue's default 60s backoffBaseSeconds under --speedup / --duration so retry delays stay
        # proportional to the scaled waitForPodsReady timeout instead of remaining 60s/3600s wall-clock.
        scaled_bb = max(1, int(round(60.0 / eff_speedup)))
        if cap_to_duration and max_run_seconds is not None and max_run_seconds > 0:
            scaled_bb = min(scaled_bb, max(1, int(max_run_seconds * 0.25)))
        eff_bb_sec = scaled_bb

    raw_bm_sec = _parse_duration_field(
        raw_backoff_max, "--wait-for-pods-ready-backoff-max", allow_zero=False, blank_as_none=True
    )
    eff_bm_sec: int | None = None
    if raw_bm_sec is not None:
        scaled_bm = max(1, int(round(raw_bm_sec / eff_speedup)))
        if cap_to_duration and max_run_seconds is not None and max_run_seconds > 0:
            scaled_bm = min(scaled_bm, max(1, int(max_run_seconds * 0.5)))
        if eff_bb_sec is not None and scaled_bm < eff_bb_sec:
            scaled_bm = eff_bb_sec
        eff_bm_sec = scaled_bm
    elif eff_bb_sec is not None:
        default_bm = max(eff_bb_sec, int(round(3600.0 / eff_speedup)))
        if cap_to_duration and max_run_seconds is not None and max_run_seconds > 0:
            default_bm = max(eff_bb_sec, min(default_bm, max(1, int(max_run_seconds * 0.5))))
        eff_bm_sec = default_bm

    req_ts = (requeuing_timestamp or "Eviction").strip()
    if req_ts not in ("Eviction", "Creation"):
        raise ValueError(
            f"--wait-for-pods-ready-requeue-timestamp must be 'Eviction' or 'Creation' (got {requeuing_timestamp!r})"
        )

    return WaitForPodsReadyConfig(
        enabled=True,
        configured=True,
        raw_timeout_sec=raw_t,
        effective_timeout_sec=scaled_t,
        clamped_timeout_to_duration=clamped_t,
        floored_timeout_to_min=floored_t,
        raw_recovery_timeout_sec=raw_rec_sec,
        effective_recovery_timeout_sec=eff_rec_sec,
        clamped_recovery_to_duration=clamped_rec,
        raw_unscheduled_timeout_sec=raw_unsch_sec,
        effective_unscheduled_timeout_sec=eff_unsch_sec,
        clamped_unscheduled_to_duration=clamped_unsch_dur,
        clamped_unscheduled_to_timeout=clamped_unsch_timeout,
        block_admission=block_admission,
        requeuing_timestamp=req_ts,
        backoff_limit_count=backoff_limit_count,
        raw_backoff_base_sec=raw_bb_sec,
        effective_backoff_base_sec=eff_bb_sec,
        raw_backoff_max_sec=raw_bm_sec,
        effective_backoff_max_sec=eff_bm_sec,
    )


def reconcile_wait_for_pods_ready_feature_gates(
    wfpr_cfg: WaitForPodsReadyConfig | None,
    feature_gates: dict[str, bool] | None,
    *,
    cli_wfpr_override: bool | None = None,
    cli_feature_gates: dict[str, bool] | None = None,
) -> tuple[WaitForPodsReadyConfig | None, dict[str, bool]]:
    """Synchronize WaitForPodsReadyConfig with DisableWaitForPodsReady / WaitForPodsReadyUnscheduledTimeout gates."""
    fg = dict(feature_gates or {})
    cli_fg = dict(cli_feature_gates or {})

    if cli_wfpr_override is True:
        if cli_fg.get("DisableWaitForPodsReady") is True:
            raise ValueError(
                "Cannot combine --wait-for-pods-ready with featureGates.DisableWaitForPodsReady=true"
            )
        if fg.get("DisableWaitForPodsReady") is True:
            fg.pop("DisableWaitForPodsReady", None)

    if fg.get("DisableWaitForPodsReady") is True:
        if wfpr_cfg is not None and wfpr_cfg.configured:
            raise ValueError(
                "Cannot combine waitForPodsReady configuration with featureGates.DisableWaitForPodsReady=true"
            )
        if fg.get("WaitForPodsReadyUnscheduledTimeout") is True:
            raise ValueError(
                "Enabling WaitForPodsReadyUnscheduledTimeout together with DisableWaitForPodsReady is rejected by Kueue"
            )
        wfpr_cfg = WaitForPodsReadyConfig(enabled=False, configured=False)

    if wfpr_cfg is not None:
        if not wfpr_cfg.enabled:
            if cli_fg.get("DisableWaitForPodsReady") is False:
                raise ValueError(
                    "Cannot combine --no-wait-for-pods-ready with featureGates.DisableWaitForPodsReady=false"
                )
            if fg.get("WaitForPodsReadyUnscheduledTimeout") is True:
                raise ValueError(
                    "Enabling WaitForPodsReadyUnscheduledTimeout together with DisableWaitForPodsReady is rejected by Kueue"
                )
            fg["DisableWaitForPodsReady"] = True
        elif wfpr_cfg.configured and wfpr_cfg.effective_unscheduled_timeout_sec is not None:
            if fg.get("WaitForPodsReadyUnscheduledTimeout") is False:
                raise ValueError(
                    "waitForPodsReady.unscheduledTimeout requires featureGates.WaitForPodsReadyUnscheduledTimeout=true"
                )
            fg["WaitForPodsReadyUnscheduledTimeout"] = True

    return wfpr_cfg, fg


def discover_kueue_feature_gates_from_source(
    kueue_build_dir: Path | str | None,
) -> tuple[frozenset[str], dict[str, bool], dict[str, bool], frozenset[str]] | None:
    """Inspect `<kueue_build_dir>/pkg/features/kube_features.go` when building a custom Kueue checkout."""
    if not kueue_build_dir:
        return None
    fg_go = Path(kueue_build_dir) / "pkg" / "features" / "kube_features.go"
    if not fg_go.is_file():
        return None
    try:
        text = fg_go.read_text(encoding="utf-8")
    except OSError:
        return None
    consts = dict(re.findall(r"^\t(\w+)\s+featuregate\.Feature\s*=\s*\"(\w+)\"", text, re.M))
    if not consts:
        return None
    known = set(consts.values())
    locked: dict[str, bool] = {}
    deprecated: dict[str, bool] = {}
    default_off: set[str] = set()
    if "var defaultVersionedFeatureGates =" in text:
        vblock = text.split("var defaultVersionedFeatureGates =", 1)[1].split("\n}\n", 1)[0]
        for cname, body in re.findall(r"^\t(\w+):\s*\{(.*?)^\t\},", vblock, re.M | re.S):
            gname = consts.get(cname, cname)
            known.add(gname)
            specs = re.findall(
                r"Default:\s*(true|false),\s*PreRelease:\s*featuregate\.(\w+)(?:,\s*LockToDefault:\s*(true|false))?",
                body,
            )
            if specs:
                last_def, last_pre, last_lock = specs[-1]
                def_bool = last_def == "true"
                if last_lock == "true" or last_pre == "GA":
                    locked[gname] = def_bool
                elif last_pre == "Deprecated":
                    deprecated[gname] = def_bool
                elif not def_bool:
                    default_off.add(gname)
    return frozenset(known), locked, deprecated, frozenset(default_off)


def sanitize_kueue_feature_gates(
    feature_gates: dict[str, bool] | None,
    *,
    kueue_build_dir: Path | str | None = None,
    allow_unknown: bool = False,
) -> tuple[dict[str, bool], list[str]]:
    """Filter unrecognized/graduated, GA-locked, deprecated, or dependency-conflicting Kueue featureGates.

    Prevents scraped `Configuration.featureGates` from older clusters (or deprecated/graduated flags)
    from crashing `kueue-controller-manager` startup in `kueue-optimizer` chambers running newer Kueue.
    """
    if not feature_gates:
        return {}, []

    discovered = discover_kueue_feature_gates_from_source(kueue_build_dir)
    if discovered is not None:
        known_gates, locked_gates, deprecated_gates, default_off_gates = discovered
    else:
        known_gates = KNOWN_KUEUE_FEATURE_GATES
        locked_gates = LOCKED_GA_KUEUE_FEATURE_GATES
        deprecated_gates = DEPRECATED_KUEUE_FEATURE_GATES
        default_off_gates = DEFAULT_OFF_KUEUE_FEATURE_GATES

    cleaned: dict[str, bool] = {}
    warnings: list[str] = []

    for raw_k in sorted(feature_gates):
        k = str(raw_k).strip()
        if not k:
            continue
        v = bool(feature_gates[raw_k])
        if k in locked_gates:
            locked_val = locked_gates[k]
            if v != locked_val:
                warnings.append(
                    f"Dropping GA-locked Kueue featureGate '{k}={str(v).lower()}' "
                    f"(locked to {str(locked_val).lower()} in Kueue)"
                )
            else:
                warnings.append(
                    f"Omitting graduated GA Kueue featureGate '{k}={str(v).lower()}' "
                    f"(already locked to {str(locked_val).lower()} by default)"
                )
            continue
        if k in deprecated_gates:
            dep_val = deprecated_gates[k]
            warnings.append(
                f"Dropping deprecated Kueue featureGate '{k}={str(v).lower()}' "
                f"(sunset default={str(dep_val).lower()}) for forward compatibility"
            )
            continue
        if not allow_unknown and k not in known_gates:
            warnings.append(
                f"Dropping unrecognized or graduated Kueue featureGate '{k}={str(v).lower()}' "
                "not supported by chamber Kueue"
            )
            continue
        cleaned[k] = v

    # Enforce parent feature-gate dependencies (matching Kueue SetFromMap / LoadAndValidateFeatureGates).
    def _all_ancestors(gate: str) -> list[str]:
        seen: list[str] = []
        stack = list(KUEUE_FEATURE_GATE_DEPENDENCIES.get(gate, ()))
        while stack:
            parent = stack.pop(0)
            if parent not in seen:
                seen.append(parent)
                stack.extend(KUEUE_FEATURE_GATE_DEPENDENCIES.get(parent, ()))
        return seen

    for gate in sorted(list(cleaned.keys())):
        if not cleaned.get(gate):
            continue
        ancestors = _all_ancestors(gate)
        disabled_anc = [anc for anc in ancestors if cleaned.get(anc) is False]
        if disabled_anc:
            cleaned.pop(gate, None)
            warnings.append(
                f"Dropping Kueue featureGate '{gate}=true' because parent dependency "
                f"{disabled_anc[0]}=false is disabled"
            )
            continue
        for anc in ancestors:
            if anc not in cleaned and anc in default_off_gates and (allow_unknown or anc in known_gates):
                cleaned[anc] = True

    return cleaned, warnings


def parse_feature_gates_arg(raw: str | dict[str, bool] | None) -> dict[str, bool]:
    """Parse comma-separated 'GateA=true,GateB=false' overrides into a dict[str, bool]."""
    if raw is None:
        return {}
    if isinstance(raw, dict):
        out_dict: dict[str, bool] = {}
        for k, v in raw.items():
            k_clean = str(k).strip()
            if not k_clean:
                raise ValueError(f"Invalid empty feature gate name in --kueue-feature-gates: {raw!r}")
            out_dict[k_clean] = bool(v)
        return out_dict
    out: dict[str, bool] = {}
    for item in str(raw).split(","):
        tok = item.strip()
        if not tok:
            continue
        if "=" not in tok:
            raise ValueError(f"Invalid --kueue-feature-gates entry {tok!r}: expected FeatureName=true|false")
        k, v = tok.split("=", 1)
        k_clean = k.strip()
        if not k_clean:
            raise ValueError(f"Invalid --kueue-feature-gates entry {tok!r}: empty feature gate name")
        v_clean = v.strip().lower()
        if v_clean in ("true", "1", "yes"):
            out[k_clean] = True
        elif v_clean in ("false", "0", "no"):
            out[k_clean] = False
        else:
            raise ValueError(f"Invalid boolean in --kueue-feature-gates entry {tok!r}: expected true|false")
    return out


def parse_fair_sharing_strategies(
    raw: str | list[str] | tuple[str, ...] | None,
    *,
    field_desc: str = "fairSharing.preemptionStrategies",
) -> tuple[str, ...]:
    """Validate and normalize Kueue FairSharing preemptionStrategies against Kueue's legal sets."""
    if raw is None:
        return DEFAULT_FAIR_SHARING_PREEMPTION_STRATEGIES
    if isinstance(raw, str):
        items = tuple(tok.strip() for tok in raw.split(",") if tok.strip())
    elif isinstance(raw, (list, tuple)):
        items = tuple(str(tok).strip() for tok in raw if str(tok).strip())
    else:
        raise ValueError(f"Invalid {field_desc} {raw!r}: expected list of strategy names")
    if not items:
        raise ValueError(f"{field_desc}: must specify at least one PreemptionStrategy when fairSharing is enabled")
    if items not in VALID_FAIR_SHARING_STRATEGY_SETS:
        allowed_str = " | ".join("[" + ", ".join(s) + "]" for s in VALID_FAIR_SHARING_STRATEGY_SETS)
        raise ValueError(f"Unsupported {field_desc} {list(items)!r}; Kueue only supports: {allowed_str}")
    return items


def parse_afs_resource_weights(
    raw: str | dict[str, Any] | None,
    *,
    field_desc: str = "admissionFairSharing.resourceWeights",
) -> dict[str, float]:
    """Parse 'resA=1,resB=0' or dict[str, float] into validated non-negative resource weights."""
    if raw is None:
        return {}
    out: dict[str, float] = {}
    if isinstance(raw, dict):
        for k, v in raw.items():
            rk = str(k).strip()
            if not rk:
                raise ValueError(f"Invalid empty resource key in {field_desc}: {raw!r}")
            if isinstance(v, bool):
                raise ValueError(f"Invalid boolean weight in {field_desc}[{rk!r}]={v!r}")
            try:
                val = float(v)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"Invalid numeric weight in {field_desc}[{rk!r}]={v!r}") from exc
            if not math.isfinite(val) or val < 0:
                raise ValueError(f"Invalid weight in {field_desc}[{rk!r}]={val}: must be a finite number >= 0")
            out[rk] = val
        return out
    for tok in str(raw).split(","):
        item = tok.strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(f"Invalid {field_desc} entry {item!r}: expected <resource>=<non-negative-float>")
        rk, rv = item.split("=", 1)
        rk_clean = rk.strip()
        if not rk_clean:
            raise ValueError(f"Invalid {field_desc} entry {item!r}: empty resource name")
        try:
            val = float(rv.strip())
        except ValueError as exc:
            raise ValueError(f"Invalid numeric weight in {field_desc} entry {item!r}") from exc
        if not math.isfinite(val) or val < 0:
            raise ValueError(f"Invalid weight in {field_desc} entry {item!r}: must be a finite number >= 0")
        out[rk_clean] = val
    return out


@dataclass
class AdmissionFairSharingConfig:
    """Resolved Kueue admissionFairSharing configuration adjusted for --speedup and --duration."""

    enabled: bool = False
    raw_usage_half_life_sec: float = 0.0
    effective_usage_half_life_sec: float = 0.0
    raw_usage_sampling_interval_sec: float = DEFAULT_AFS_SAMPLING_INTERVAL_SEC
    effective_usage_sampling_interval_sec: float = DEFAULT_AFS_SAMPLING_INTERVAL_SEC
    resource_weights: dict[str, float] = field(default_factory=dict)

    def summary_str(self) -> str:
        if not self.enabled:
            return "disabled"
        parts = [
            f"usageHalfLifeTime={format_go_duration_seconds(self.effective_usage_half_life_sec)} "
            f"(raw {format_go_duration_seconds(self.raw_usage_half_life_sec)})",
            f"usageSamplingInterval={format_go_duration_seconds(self.effective_usage_sampling_interval_sec)} "
            f"(raw {format_go_duration_seconds(self.raw_usage_sampling_interval_sec)})",
        ]
        if self.resource_weights:
            rw_str = ", ".join(f"{k}={v:g}" for k, v in sorted(self.resource_weights.items()))
            parts.append(f"resourceWeights={{{rw_str}}}")
        return ", ".join(parts)

    def to_kueue_dict(self) -> dict[str, Any] | None:
        """Render the `admissionFairSharing` Kueue Configuration mapping, or None when disabled."""
        if not self.enabled:
            return None
        afs_block: dict[str, Any] = {
            "usageHalfLifeTime": format_go_duration_seconds(self.effective_usage_half_life_sec),
            "usageSamplingInterval": format_go_duration_seconds(self.effective_usage_sampling_interval_sec),
        }
        if self.resource_weights:
            afs_block["resourceWeights"] = {
                rk: (int(round(rv)) if abs(rv - round(rv)) < 1e-9 else float(rv))
                for rk, rv in sorted(self.resource_weights.items())
            }
        return afs_block


def resolve_admission_fair_sharing_config(
    *,
    enabled: bool | None = None,
    raw_usage_half_life: str | float | None = None,
    raw_usage_sampling_interval: str | float | None = None,
    resource_weights: str | dict[str, Any] | None = None,
    scenario_afs: dict[str, Any] | None = None,
    speedup: float = 1.0,
    max_run_seconds: float | None = None,
) -> AdmissionFairSharingConfig:
    """Resolve Kueue admissionFairSharing configuration (CLI overrides > scenario Configuration > disabled)."""
    has_cli_subflag = any(
        x is not None for x in (raw_usage_half_life, raw_usage_sampling_interval, resource_weights)
    )
    if enabled is not None:
        eff_enabled = bool(enabled)
    elif has_cli_subflag:
        eff_enabled = True
    elif scenario_afs is not None:
        eff_enabled = True
    else:
        return AdmissionFairSharingConfig(enabled=False)

    if not eff_enabled:
        return AdmissionFairSharingConfig(enabled=False)

    base_afs = scenario_afs or {}
    hl_src = raw_usage_half_life if raw_usage_half_life is not None else base_afs.get("usageHalfLifeTime", "0s")
    si_src = (
        raw_usage_sampling_interval
        if raw_usage_sampling_interval is not None
        else base_afs.get("usageSamplingInterval", "5m")
    )
    rw_src = resource_weights if resource_weights is not None else base_afs.get("resourceWeights")

    parsed_hl = _parse_duration_field(
        hl_src, "admissionFairSharing.usageHalfLifeTime", allow_zero=True, blank_as_none=True
    )
    raw_hl = parsed_hl if parsed_hl is not None else 0.0

    raw_si = _parse_duration_field(
        si_src, "admissionFairSharing.usageSamplingInterval", allow_zero=False
    )
    if raw_si is None:
        raise ValueError(f"Invalid admissionFairSharing.usageSamplingInterval {si_src!r}")

    parsed_weights = parse_afs_resource_weights(rw_src)
    eff_speedup = max(1e-6, float(speedup))
    eff_hl_opt, _, _ = _scale_wall_duration(
        raw_hl, eff_speedup, min_wall_sec=DEFAULT_AFS_MIN_SAMPLING_WALL_SEC
    )
    si_cap = (
        max(DEFAULT_AFS_MIN_SAMPLING_WALL_SEC, max_run_seconds * 0.25)
        if max_run_seconds is not None and max_run_seconds > 0
        else None
    )
    eff_si_opt, _, _ = _scale_wall_duration(
        raw_si,
        eff_speedup,
        min_wall_sec=DEFAULT_AFS_MIN_SAMPLING_WALL_SEC,
        max_wall_sec=si_cap,
        preserve_zero=False,
    )
    assert eff_hl_opt is not None and eff_si_opt is not None

    return AdmissionFairSharingConfig(
        enabled=True,
        raw_usage_half_life_sec=raw_hl,
        effective_usage_half_life_sec=eff_hl_opt,
        raw_usage_sampling_interval_sec=raw_si,
        effective_usage_sampling_interval_sec=eff_si_opt,
        resource_weights=parsed_weights,
    )


@dataclass
class MultiKueueConfigSettings:
    """Resolved Kueue `multiKueue` Configuration section adjusted for --speedup."""

    configured: bool = False
    origin: str | None = None
    raw_gc_interval_sec: float | None = None
    effective_gc_interval_sec: float | None = None
    raw_worker_lost_timeout_sec: float | None = None
    effective_worker_lost_timeout_sec: float | None = None
    dispatcher_name: str | None = None
    external_frameworks: list[dict[str, Any]] | None = None
    incremental_dispatcher_config: dict[str, Any] | None = None

    def summary_str(self) -> str:
        if not self.configured:
            return "default"
        parts: list[str] = []
        if self.effective_worker_lost_timeout_sec is not None:
            parts.append(
                f"workerLostTimeout={format_go_duration_seconds(self.effective_worker_lost_timeout_sec)}"
                + (
                    f" (raw {format_go_duration_seconds(self.raw_worker_lost_timeout_sec)})"
                    if self.raw_worker_lost_timeout_sec is not None
                    else ""
                )
            )
        if self.effective_gc_interval_sec is not None:
            parts.append(
                f"gcInterval={format_go_duration_seconds(self.effective_gc_interval_sec)}"
                + (
                    f" (raw {format_go_duration_seconds(self.raw_gc_interval_sec)})"
                    if self.raw_gc_interval_sec is not None
                    else ""
                )
            )
        if self.origin:
            parts.append(f"origin={self.origin}")
        if self.dispatcher_name:
            parts.append(f"dispatcher={self.dispatcher_name}")
        if self.incremental_dispatcher_config:
            step_size = self.incremental_dispatcher_config.get("stepSize")
            if step_size is not None:
                parts.append(f"incrementalStepSize={step_size}")
        return ", ".join(parts) if parts else "default"

    def to_kueue_dict(self) -> dict[str, Any] | None:
        """Render the `multiKueue` Kueue Configuration mapping, or None when unconfigured/empty."""
        if not self.configured:
            return None
        mk_block: dict[str, Any] = {}
        if self.effective_gc_interval_sec is not None:
            mk_block["gcInterval"] = format_go_duration_seconds(self.effective_gc_interval_sec)
        if self.origin:
            mk_block["origin"] = self.origin
        if self.effective_worker_lost_timeout_sec is not None:
            mk_block["workerLostTimeout"] = format_go_duration_seconds(self.effective_worker_lost_timeout_sec)
        if self.dispatcher_name:
            mk_block["dispatcherName"] = self.dispatcher_name
        if self.external_frameworks:
            mk_block["externalFrameworks"] = [dict(x) for x in self.external_frameworks]
        if self.incremental_dispatcher_config:
            mk_block["incrementalDispatcherConfig"] = dict(self.incremental_dispatcher_config)
        return mk_block or None


def resolve_multikueue_config(
    *,
    scenario_multikueue: dict[str, Any] | None = None,
    raw_worker_lost_timeout: str | float | None = None,
    raw_gc_interval: str | float | None = None,
    origin: str | None = None,
    dispatcher_name: str | None = None,
    speedup: float = 1.0,
    min_worker_lost_wall_sec: float = DEFAULT_MULTIKUEUE_MIN_WORKER_LOST_WALL_SEC,
    min_gc_interval_wall_sec: float = DEFAULT_MULTIKUEUE_MIN_GC_INTERVAL_WALL_SEC,
) -> MultiKueueConfigSettings:
    """Resolve `Configuration.multiKueue` with --speedup scaling for timeouts/intervals."""
    base_mk = scenario_multikueue or {}
    has_any = any(
        x is not None
        for x in (raw_worker_lost_timeout, raw_gc_interval, origin, dispatcher_name)
    ) or bool(base_mk)
    if not has_any:
        return MultiKueueConfigSettings(configured=False)

    eff_speedup = max(1e-6, float(speedup))

    wlt_src = raw_worker_lost_timeout if raw_worker_lost_timeout is not None else base_mk.get("workerLostTimeout")
    raw_wlt = _parse_duration_field(wlt_src, "multiKueue.workerLostTimeout", allow_zero=True)
    eff_wlt, _, _ = _scale_wall_duration(
        raw_wlt, eff_speedup, min_wall_sec=float(min_worker_lost_wall_sec)
    )

    gc_src = raw_gc_interval if raw_gc_interval is not None else base_mk.get("gcInterval")
    raw_gc = _parse_duration_field(gc_src, "multiKueue.gcInterval", allow_zero=True)
    eff_gc, _, _ = _scale_wall_duration(
        raw_gc, eff_speedup, min_wall_sec=float(min_gc_interval_wall_sec)
    )

    eff_origin = origin if origin is not None else (str(base_mk["origin"]).strip() if base_mk.get("origin") else None)
    eff_disp = (
        dispatcher_name
        if dispatcher_name is not None
        else (str(base_mk["dispatcherName"]).strip() if base_mk.get("dispatcherName") else None)
    )
    ext_fws = base_mk.get("externalFrameworks")
    parsed_ext_fws: list[dict[str, Any]] | None = None
    if ext_fws is not None:
        if not isinstance(ext_fws, list):
            raise ValueError("multiKueue.externalFrameworks must be a list of objects")
        for idx, item in enumerate(ext_fws):
            if not isinstance(item, dict):
                raise ValueError(
                    f"multiKueue.externalFrameworks[{idx}] must be a mapping/object, got {type(item).__name__}"
                )
        parsed_ext_fws = [dict(x) for x in ext_fws] if ext_fws else None

    inc_disp_raw = base_mk.get("incrementalDispatcherConfig")
    parsed_inc_disp: dict[str, Any] | None = None
    if inc_disp_raw is not None:
        if not isinstance(inc_disp_raw, dict):
            raise ValueError(
                f"multiKueue.incrementalDispatcherConfig must be a mapping, got {type(inc_disp_raw).__name__}"
            )
        if "stepSize" in inc_disp_raw and inc_disp_raw["stepSize"] is not None:
            ss = inc_disp_raw["stepSize"]
            if isinstance(ss, bool) or not isinstance(ss, int) or ss < 1:
                raise ValueError(
                    f"multiKueue.incrementalDispatcherConfig.stepSize must be an integer >= 1, got {ss!r}"
                )
        parsed_inc_disp = dict(inc_disp_raw) if inc_disp_raw else None

    return MultiKueueConfigSettings(
        configured=True,
        origin=eff_origin,
        raw_gc_interval_sec=raw_gc,
        effective_gc_interval_sec=eff_gc,
        raw_worker_lost_timeout_sec=raw_wlt,
        effective_worker_lost_timeout_sec=eff_wlt,
        dispatcher_name=eff_disp,
        external_frameworks=parsed_ext_fws,
        incremental_dispatcher_config=parsed_inc_disp,
    )


@dataclass
class KueueScenarioConfiguration:
    """Validated Kueue `Configuration` statement extracted from a test scenario (`infra.json` or `kueue-config.json`)."""

    fair_sharing_enabled: bool = False
    fair_sharing_strategies: tuple[str, ...] = DEFAULT_FAIR_SHARING_PREEMPTION_STRATEGIES
    afs_raw: dict[str, Any] | None = None
    wfpr_raw: dict[str, Any] | None = None
    multikueue_raw: dict[str, Any] | None = None
    feature_gates: dict[str, bool] = field(default_factory=dict)
    raw_feature_gates: dict[str, bool] = field(default_factory=dict)
    feature_gate_warnings: tuple[str, ...] = ()
    resources_block: dict[str, Any] | None = None
    manage_jobs_without_queue_name: bool | None = None
    raw_doc: dict[str, Any] = field(default_factory=dict)


def parse_kueue_configuration_payload(
    doc: dict[str, Any],
    *,
    source_desc: str = "Configuration",
) -> KueueScenarioConfiguration:
    """Validate and parse a Kueue `config.kueue.x-k8s.io/v1beta2` (or `v1beta1`) `Configuration` payload."""
    if not isinstance(doc, dict):
        raise ValueError(f"{source_desc}: expected object dict for Kueue Configuration")
    api_ver = str(doc.get("apiVersion") or "")
    kind = str(doc.get("kind") or "")
    if kind != "Configuration" or api_ver not in (
        "config.kueue.x-k8s.io/v1beta2",
        "config.kueue.x-k8s.io/v1beta1",
    ):
        raise ValueError(
            f"{source_desc}: expected apiVersion 'config.kueue.x-k8s.io/v1beta2' (or v1beta1) and kind 'Configuration', "
            f"got ({api_ver!r}, {kind!r})"
        )

    fs_raw = doc.get("fairSharing")
    if fs_raw is None:
        fs_enabled = False
        fs_strategies = DEFAULT_FAIR_SHARING_PREEMPTION_STRATEGIES
    elif isinstance(fs_raw, dict):
        if fs_raw.get("enable") is False:
            fs_enabled = False
            fs_strategies = DEFAULT_FAIR_SHARING_PREEMPTION_STRATEGIES
        else:
            fs_enabled = True
            if "preemptionStrategies" in fs_raw:
                fs_strategies = parse_fair_sharing_strategies(
                    fs_raw["preemptionStrategies"],
                    field_desc=f"{source_desc} fairSharing.preemptionStrategies",
                )
            else:
                fs_strategies = DEFAULT_FAIR_SHARING_PREEMPTION_STRATEGIES
    else:
        raise ValueError(f"{source_desc}: fairSharing must be a mapping or null, got {type(fs_raw).__name__}")

    afs_raw = doc.get("admissionFairSharing")
    if afs_raw is not None:
        if not isinstance(afs_raw, dict):
            raise ValueError(
                f"{source_desc}: admissionFairSharing must be a mapping or null, got {type(afs_raw).__name__}"
            )
        # Validate values immediately via resolve_admission_fair_sharing_config.
        resolve_admission_fair_sharing_config(scenario_afs=afs_raw, speedup=1.0)

    fg_raw = doc.get("featureGates")
    fg_parsed: dict[str, bool] = {}
    if fg_raw is not None:
        if not isinstance(fg_raw, dict):
            raise ValueError(f"{source_desc}: featureGates must be a mapping of bools")
        for k, v in fg_raw.items():
            if not isinstance(v, bool):
                raise ValueError(f"{source_desc}: featureGates[{k!r}] must be a boolean, got {v!r}")
            fg_parsed[str(k)] = v

    wfpr_raw = doc.get("waitForPodsReady")
    wfpr_clean: dict[str, Any] | None = None
    if wfpr_raw is not None:
        if not isinstance(wfpr_raw, dict):
            raise ValueError(
                f"{source_desc}: waitForPodsReady must be a mapping or null, got {type(wfpr_raw).__name__}"
            )
        # Normalize legacy v1beta1 `waitForPodsReady.enable: false` into DisableWaitForPodsReady=true.
        if wfpr_raw.get("enable") is False:
            if fg_parsed.get("DisableWaitForPodsReady") is False:
                raise ValueError(
                    f"{source_desc}: waitForPodsReady.enable=false conflicts with featureGates.DisableWaitForPodsReady=false"
                )
            fg_parsed["DisableWaitForPodsReady"] = True
            wfpr_clean = None
        else:
            wfpr_clean = {k: v for k, v in wfpr_raw.items() if k != "enable"}
            req_strat = wfpr_clean.get("requeuingStrategy") or {}
            if not isinstance(req_strat, dict):
                raise ValueError(f"{source_desc}: waitForPodsReady.requeuingStrategy must be a mapping")
            validated_wfpr = resolve_wait_for_pods_ready_config(
                enabled=True,
                raw_timeout=wfpr_clean.get("timeout"),
                raw_recovery_timeout=wfpr_clean.get("recoveryTimeout"),
                raw_unscheduled_timeout=wfpr_clean.get("unscheduledTimeout"),
                block_admission=wfpr_clean.get("blockAdmission"),
                requeuing_timestamp=req_strat.get("timestamp"),
                backoff_limit_count=req_strat.get("backoffLimitCount"),
                raw_backoff_base=req_strat.get("backoffBaseSeconds"),
                raw_backoff_max=req_strat.get("backoffMaxSeconds"),
                speedup=1.0,
            )
            _, fg_parsed = reconcile_wait_for_pods_ready_feature_gates(validated_wfpr, fg_parsed)
    else:
        _, fg_parsed = reconcile_wait_for_pods_ready_feature_gates(None, fg_parsed)

    raw_fg_copy = dict(fg_parsed)
    fg_sanitized, fg_warnings = sanitize_kueue_feature_gates(fg_parsed)

    res_raw = doc.get("resources")
    if res_raw is not None and not isinstance(res_raw, dict):
        raise ValueError(f"{source_desc}: resources must be a mapping or null")

    mjwqn_raw = doc.get("manageJobsWithoutQueueName")
    if mjwqn_raw is not None and not isinstance(mjwqn_raw, bool):
        raise ValueError(f"{source_desc}: manageJobsWithoutQueueName must be a boolean")

    mk_raw = doc.get("multiKueue")
    if mk_raw is not None:
        if not isinstance(mk_raw, dict):
            raise ValueError(f"{source_desc}: multiKueue must be a mapping or null")
        resolve_multikueue_config(scenario_multikueue=mk_raw, speedup=1.0)

    return KueueScenarioConfiguration(
        fair_sharing_enabled=fs_enabled,
        fair_sharing_strategies=fs_strategies,
        afs_raw=dict(afs_raw) if isinstance(afs_raw, dict) and afs_raw else None,
        wfpr_raw=wfpr_clean,
        multikueue_raw=dict(mk_raw) if isinstance(mk_raw, dict) and mk_raw else None,
        feature_gates=fg_sanitized,
        raw_feature_gates=raw_fg_copy,
        feature_gate_warnings=tuple(fg_warnings),
        resources_block=dict(res_raw) if isinstance(res_raw, dict) and res_raw else None,
        manage_jobs_without_queue_name=mjwqn_raw,
        raw_doc=dict(doc),
    )


def build_kwok_node_manifest(
    name: str,
    node_idx: int,
    cpu: int,
    mem_gi: int,
    pods: int = 110,
    role: str = "agent",
    extra_labels: dict[str, str] | None = None,
    extra_annotations: dict[str, str] | None = None,
    accel_resource: str | None = None,
    accel_count: int | None = None,
    use_legacy_cidr: bool = False,
) -> dict[str, Any]:
    """Build a simulated KWOK Node manifest with annotations for Stage/node-initialize."""
    if use_legacy_cidr and node_idx < 256:
        cidr = f"10.244.{node_idx}.0/24"
    else:
        octet2 = 100 + (node_idx // 256)
        octet3 = node_idx % 256
        cidr = f"10.{octet2}.{octet3}.0/24"

    annotations: dict[str, str] = {
        "kwok.x-k8s.io/node": "fake",
        "node.alpha.kubernetes.io/ttl": "0",
        "kueue-optimizer.gke.io/node-cpu": str(cpu),
        "kueue-optimizer.gke.io/node-memory": f"{mem_gi}Gi",
        "kueue-optimizer.gke.io/node-pods": str(pods),
    }
    if accel_resource and accel_count:
        annotations["kueue-optimizer.gke.io/node-accel-resource"] = accel_resource
        annotations["kueue-optimizer.gke.io/node-accel-count"] = str(accel_count)
    if extra_annotations:
        annotations.update(extra_annotations)

    labels: dict[str, str] = {
        "beta.kubernetes.io/arch": "amd64",
        "beta.kubernetes.io/os": "linux",
        "kubernetes.io/arch": "amd64",
        "kubernetes.io/hostname": name,
        "kubernetes.io/os": "linux",
        "kubernetes.io/role": "agent",
        "node-role.kubernetes.io/agent": "",
        "type": "kwok",
        "kueue-optimizer.gke.io/node-role": role,
    }
    if extra_labels:
        labels.update(extra_labels)

    resources: dict[str, str] = {
        "cpu": str(cpu),
        "memory": f"{mem_gi}Gi",
        "pods": str(pods),
    }
    if accel_resource and accel_count:
        resources[accel_resource] = str(accel_count)

    return {
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {
            "name": name,
            "annotations": annotations,
            "labels": labels,
        },
        "spec": {
            "podCIDR": cidr,
            "podCIDRs": [cidr],
        },
        "status": {
            "allocatable": dict(resources),
            "capacity": dict(resources),
            "nodeInfo": {
                "architecture": "amd64",
                "kubeProxyVersion": "fake",
                "kubeletVersion": "fake",
                "operatingSystem": "linux",
            },
        },
    }


def build_namespace_manifest(
    name: str,
    part_of: str = "kueue-optimizer",
    exclude_from_kueue: bool = False,
    extra_labels: dict[str, str] | None = None,
) -> dict[str, Any]:
    labels: dict[str, str] = {
        "app.kubernetes.io/part-of": part_of,
    }
    if exclude_from_kueue:
        labels["kueue.x-k8s.io/exclude"] = "true"
        labels["kueue-optimizer.gke.io/kueue-exclude"] = "true"
    if extra_labels:
        labels.update(extra_labels)
    return {
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": {
            "name": name,
            "labels": labels,
        },
    }


def build_resource_flavor_manifest(
    name: str = DEFAULT_FLAVOR_NAME,
    node_labels: dict[str, str] | None = None,
) -> dict[str, Any]:
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "ResourceFlavor",
        "metadata": {"name": name},
        "spec": {
            "nodeLabels": node_labels if node_labels is not None else {"type": "kwok"},
        },
    }


def build_priority_class_manifest(name: str, value: int) -> dict[str, Any]:
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "WorkloadPriorityClass",
        "metadata": {"name": name},
        "value": int(value),
    }


def build_cohort_manifest(name: str) -> dict[str, Any]:
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "Cohort",
        "metadata": {"name": name},
    }


def build_cluster_queue_manifest(
    name: str,
    flavor_name: str,
    resources: list[dict[str, str]],
    queueing_strategy: str = "StrictFIFO",
    cohort_name: str | None = None,
    enable_preemption: bool = True,
    enable_fair_sharing: bool = True,
    fair_sharing_weight: int | str | None = None,
    admission_checks: list[str] | tuple[str, ...] | str | None = None,
) -> dict[str, Any]:
    covered = [r["name"] for r in resources]
    spec: dict[str, Any] = {
        "namespaceSelector": {},
        "queueingStrategy": queueing_strategy,
        "resourceGroups": [
            {
                "coveredResources": covered,
                "flavors": [
                    {
                        "name": flavor_name,
                        "resources": resources,
                    }
                ],
            }
        ],
    }
    if cohort_name:
        spec["cohortName"] = cohort_name
    if enable_fair_sharing:
        spec["fairSharing"] = {"weight": 1 if fair_sharing_weight is None else fair_sharing_weight}
    elif fair_sharing_weight is not None:
        spec["fairSharing"] = {"weight": fair_sharing_weight}
    if enable_preemption:
        preemption_spec: dict[str, Any] = {
            "withinClusterQueue": "LowerPriority",
            "reclaimWithinCohort": "Any",
        }
        if not enable_fair_sharing:
            preemption_spec["borrowWithinCohort"] = {
                "policy": "LowerPriority",
            }
        spec["preemption"] = preemption_spec
    if admission_checks:
        raw_checks = [admission_checks] if isinstance(admission_checks, str) else list(admission_checks)
        seen_checks: set[str] = set()
        checks: list[dict[str, str]] = []
        for ac in raw_checks:
            ac_name = str(ac).strip()
            if not ac_name:
                continue
            if ac_name in seen_checks:
                raise ValueError(f"Duplicate AdmissionCheck name in ClusterQueue '{name}': '{ac_name}'")
            seen_checks.add(ac_name)
            checks.append({"name": ac_name})
        if len(checks) > 64:
            raise ValueError(
                f"ClusterQueue '{name}' specifies {len(checks)} admissionChecks (Kueue CRD maximum is 64)"
            )
        if checks:
            spec["admissionChecksStrategy"] = {"admissionChecks": checks}
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "ClusterQueue",
        "metadata": {"name": name},
        "spec": spec,
    }


def build_local_queue_manifest(name: str, namespace: str, cluster_queue: str) -> dict[str, Any]:
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "LocalQueue",
        "metadata": {
            "name": name,
            "namespace": namespace,
        },
        "spec": {
            "clusterQueue": cluster_queue,
        },
    }


def build_multikueue_kubeconfig_secret_manifest(
    name: str,
    kubeconfig_yaml: str,
    namespace: str = "kueue-system",
) -> dict[str, Any]:
    """Build a Secret storing a MultiKueue worker kubeconfig under key 'kubeconfig'."""
    encoded = base64.b64encode(kubeconfig_yaml.encode("utf-8")).decode("ascii")
    return {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "labels": {
                "app.kubernetes.io/part-of": MULTIKUEUE_PART_OF_LABEL_VALUE,
            },
        },
        "type": "Opaque",
        "data": {
            "kubeconfig": encoded,
        },
    }


def build_multikueue_cluster_manifest(name: str, secret_name: str) -> dict[str, Any]:
    """Build a Kueue MultiKueueCluster manifest pointing at a kubeconfig Secret."""
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "MultiKueueCluster",
        "metadata": {
            "name": name,
        },
        "spec": {
            "clusterSource": {
                "kubeConfig": {
                    "locationType": "Secret",
                    "location": secret_name,
                }
            }
        },
    }


def build_multikueue_config_manifest(name: str, clusters: list[str] | tuple[str, ...] | str) -> dict[str, Any]:
    """Build a Kueue MultiKueueConfig manifest enumerating worker MultiKueueCluster names (1..20 unique)."""
    raw_clusters = [clusters] if isinstance(clusters, str) else list(clusters)
    clean_clusters: list[str] = []
    seen: set[str] = set()
    for c in raw_clusters:
        cname = str(c).strip()
        if not cname:
            continue
        if cname in seen:
            raise ValueError(f"Duplicate cluster name in MultiKueueConfig '{name}': '{cname}'")
        seen.add(cname)
        clean_clusters.append(cname)
    if not (1 <= len(clean_clusters) <= 20):
        raise ValueError(
            f"MultiKueueConfig '{name}' must specify between 1 and 20 unique clusters, got {len(clean_clusters)}"
        )
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "MultiKueueConfig",
        "metadata": {
            "name": name,
        },
        "spec": {
            "clusters": clean_clusters,
        },
    }


def build_multikueue_admission_check_manifest(
    name: str,
    config_name: str,
    controller_name: str = "kueue.x-k8s.io/multikueue",
) -> dict[str, Any]:
    """Build a Kueue AdmissionCheck configured for MultiKueue."""
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "AdmissionCheck",
        "metadata": {
            "name": name,
        },
        "spec": {
            "controllerName": controller_name,
            "parameters": {
                "apiGroup": "kueue.x-k8s.io",
                "kind": "MultiKueueConfig",
                "name": config_name,
            },
        },
    }


def match_yaml_section_field(yaml_text: str, section_key: str, field_key: str) -> str | None:
    """Return the scalar value of `field_key` inside an indented YAML mapping `section_key:` (or None)."""
    pattern = (
        rf"^(?P<indent>[ \t]*)(?:-[ \t]+)?{re.escape(section_key)}:[ \t]*(?:#[^\n]*)?\n"
        rf"(?:(?P=indent)[ \t]+(?![- \t]*{re.escape(field_key)}:[ \t]*)[A-Za-z0-9_./-]+:[ \t]*[^\n]*\n)*"
        rf"(?P=indent)[ \t]+{re.escape(field_key)}:[ \t]*(?P<val>['\"]?[0-9A-Za-z._+-]+['\"]?)"
    )
    m = re.search(pattern, yaml_text, flags=re.MULTILINE)
    return m.group("val") if m else None


def replace_yaml_section_field(yaml_text: str, section_key: str, field_key: str, new_value: str) -> str:
    """Replace the scalar value of `field_key` inside any `section_key:` YAML mapping without depending on its prior value."""
    pattern = (
        rf"(^(?P<indent>[ \t]*)(?:-[ \t]+)?{re.escape(section_key)}:[ \t]*(?:#[^\n]*)?\n"
        rf"(?:(?P=indent)[ \t]+(?![- \t]*{re.escape(field_key)}:[ \t]*)[A-Za-z0-9_./-]+:[ \t]*[^\n]*\n)*"
        rf"(?P=indent)[ \t]+{re.escape(field_key)}:[ \t]*)['\"]?[0-9A-Za-z._+-]+['\"]?"
    )
    return re.sub(pattern, rf"\g<1>{new_value}", yaml_text, flags=re.MULTILINE)


class _BlockStyleSafeDumper(yaml.SafeDumper):
    """SafeDumper that preserves multiline strings (such as Kustomize patches) as literal block scalars."""


def _represent_multiline_str(dumper: yaml.SafeDumper, data: str) -> yaml.ScalarNode:
    if "\n" in data:
        return dumper.represent_scalar("tag:yaml.org,2002:str", data, style="|")
    return dumper.represent_scalar("tag:yaml.org,2002:str", data)


_BlockStyleSafeDumper.add_representer(str, _represent_multiline_str)


def _dump_yaml_docs(docs: list[Any]) -> str:
    """Serialize one or more YAML documents preserving key order and multiline block scalars."""
    if not docs:
        return ""
    return (
        yaml.dump(docs[0], Dumper=_BlockStyleSafeDumper, sort_keys=False)
        if len(docs) == 1
        else yaml.dump_all(docs, Dumper=_BlockStyleSafeDumper, sort_keys=False)
    )


def _leading_yaml_header(raw_text: str) -> str:
    """Return leading comment/blank lines before the first YAML content line."""
    lines: list[str] = []
    for line in raw_text.splitlines(keepends=True):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            lines.append(line)
        else:
            break
    return "".join(lines)


def patch_namespace_manifest(ns_path: Path, namespace: str) -> None:
    """Structurally set metadata.name in a Kubernetes Namespace YAML file, preserving leading comments."""
    ns = validate_dns_label(namespace, "namespace")
    raw_text = ns_path.read_text(encoding="utf-8")
    header = _leading_yaml_header(raw_text)
    docs = [d for d in yaml.safe_load_all(raw_text) if d is not None]
    updated = False
    for doc in docs:
        if isinstance(doc, dict) and doc.get("kind") == "Namespace":
            meta = doc.get("metadata")
            if not isinstance(meta, dict):
                meta = {}
                doc["metadata"] = meta
            meta["name"] = ns
            updated = True
    if not updated:
        raise ValueError(f"No Namespace manifest found in {ns_path}")
    ns_path.write_text(header + _dump_yaml_docs(docs), encoding="utf-8")


def patch_kustomization_namespace(kust_path: Path, namespace: str) -> None:
    """Structurally set top-level namespace in a Kustomization YAML file, preserving leading comments."""
    ns = validate_dns_label(namespace, "namespace")
    raw_text = kust_path.read_text(encoding="utf-8")
    header = _leading_yaml_header(raw_text)
    doc = yaml.safe_load(raw_text)
    if not isinstance(doc, dict):
        raise ValueError(f"Expected YAML mapping in {kust_path}, got {type(doc).__name__}")
    doc["namespace"] = ns
    kust_path.write_text(header + _dump_yaml_docs([doc]), encoding="utf-8")


def patch_prometheus_scrape_interval(prom_path: Path, scrape_interval: str) -> None:
    """Structurally update Prometheus global and job scrape_interval / evaluation_interval settings."""
    interval = normalize_scrape_interval(scrape_interval)
    raw_text = prom_path.read_text(encoding="utf-8")
    header = _leading_yaml_header(raw_text)
    cfg = yaml.safe_load(raw_text)
    if not isinstance(cfg, dict):
        raise ValueError(f"Expected YAML mapping in {prom_path}, got {type(cfg).__name__}")
    global_blk = cfg.get("global")
    if not isinstance(global_blk, dict):
        global_blk = {}
        cfg["global"] = global_blk
    global_blk["scrape_interval"] = interval
    global_blk["evaluation_interval"] = interval
    scrape_cfgs = cfg.get("scrape_configs")
    if isinstance(scrape_cfgs, list):
        for sc in scrape_cfgs:
            if isinstance(sc, dict) and "scrape_interval" in sc:
                sc["scrape_interval"] = interval
    prom_path.write_text(header + _dump_yaml_docs([cfg]), encoding="utf-8")


def patch_chamber_resource_profile(base_dst: Path, resource_profile: str) -> None:
    """Apply container CPU/memory request overrides for the requested chamber resource profile.

    Under `'default'` this is a no-op so `deploy/base/*.yaml` stays verbatim. Under `'small'`,
    each chamber Deployment's container `resources.requests` are scaled to `SMALL_CHAMBER_RESOURCE_REQUESTS`
    (summing to `750m` CPU / `1,216Mi` RAM per chamber) while preserving existing limits and clamping
    requests whenever a smaller limit was configured (for example via `--registry-memory-limit`).
    """
    profile = normalize_resource_profile(resource_profile)
    if profile == "default":
        return

    for yaml_path in sorted(base_dst.glob("*.yaml")):
        if yaml_path.name in ("kustomization.yaml", "namespace.yaml"):
            continue
        docs = [d for d in yaml.safe_load_all(yaml_path.read_text(encoding="utf-8")) if d is not None]
        if not docs:
            continue
        changed = False
        for doc in docs:
            if not isinstance(doc, dict) or doc.get("kind") != "Deployment":
                continue
            dep_name = str(((doc.get("metadata") or {}).get("name")) or "")
            target_req = SMALL_CHAMBER_RESOURCE_REQUESTS.get(dep_name)
            if not target_req:
                continue
            pod_spec = (((doc.get("spec") or {}).get("template") or {}).get("spec")) or {}
            containers = pod_spec.get("containers")
            if not isinstance(containers, list):
                continue
            for container in containers:
                if not isinstance(container, dict):
                    continue
                resources = container.get("resources")
                if not isinstance(resources, dict):
                    resources = {}
                    container["resources"] = resources
                limits = resources.get("limits") if isinstance(resources.get("limits"), dict) else {}
                requests = dict(resources.get("requests")) if isinstance(resources.get("requests"), dict) else {}
                for res_key, desired_val in target_req.items():
                    eff_val = desired_val
                    lim_val = limits.get(res_key)
                    if lim_val is not None:
                        desired_num = parse_k8s_quantity(desired_val, res_key)
                        lim_num = parse_k8s_quantity(str(lim_val), res_key)
                        if lim_num > 0 and desired_num > lim_num:
                            eff_val = str(lim_val)
                    requests[res_key] = eff_val
                resources["requests"] = requests
                # Scale Go soft memory limit (GOMEMLIMIT) proportionally when memory requests are shrunk
                # (e.g. kwok-kube-apiserver 256Mi request -> 205MiB GOMEMLIMIT) so strict Autopilot/cgroup
                # classes that enforce limits == requests do not OOMKill with a 7GiB Go GC threshold.
                env_list = container.get("env")
                req_mem = requests.get("memory")
                if isinstance(env_list, list) and req_mem:
                    req_mem_gib = parse_k8s_quantity(str(req_mem), "memory")
                    if req_mem_gib > 0:
                        target_mib = max(64, int(round(req_mem_gib * 1024.0 * 0.8)))
                        for env_item in env_list:
                            if not isinstance(env_item, dict) or env_item.get("name") != "GOMEMLIMIT":
                                continue
                            cur_val = str(env_item.get("value") or "").strip()
                            cur_k8s = cur_val[:-1] if cur_val.endswith("B") else cur_val
                            cur_gib = parse_k8s_quantity(cur_k8s, "memory") if cur_k8s else 0.0
                            if cur_gib <= 0 or (cur_gib * 1024.0) > target_mib:
                                env_item["value"] = f"{target_mib}MiB"
                changed = True
        if changed:
            yaml_path.write_text(_dump_yaml_docs(docs), encoding="utf-8")


def _patch_registry_manifest_docs(docs: list[dict[str, Any]], node_port: int, mem_lim: str) -> None:
    """Apply nodePort and memory limit/request clamping to parsed Kubernetes registry manifests."""
    for doc in docs:
        kind = doc.get("kind")
        name = str(((doc.get("metadata") or {}).get("name")) or "")
        if kind == "Service" and name == "kwok-registry":
            ports = (doc.get("spec") or {}).get("ports")
            if isinstance(ports, list):
                for port_entry in ports:
                    if isinstance(port_entry, dict) and (
                        "nodePort" in port_entry or port_entry.get("port") == 5000
                    ):
                        port_entry["nodePort"] = int(node_port)
                        break
        elif kind == "Deployment" and name == "kwok-registry" and mem_lim:
            pod_spec = ((doc.get("spec") or {}).get("template") or {}).get("spec")
            if not isinstance(pod_spec, dict):
                continue
            volumes = pod_spec.get("volumes")
            if isinstance(volumes, list):
                for vol in volumes:
                    if isinstance(vol, dict) and isinstance(vol.get("emptyDir"), dict):
                        vol["emptyDir"]["sizeLimit"] = mem_lim
            containers = pod_spec.get("containers")
            if isinstance(containers, list):
                lim_gib = parse_k8s_quantity(mem_lim, "memory")
                for container in containers:
                    if not isinstance(container, dict):
                        continue
                    resources = container.get("resources")
                    if not isinstance(resources, dict):
                        resources = {}
                        container["resources"] = resources
                    limits = resources.get("limits")
                    if not isinstance(limits, dict):
                        limits = {}
                        resources["limits"] = limits
                    limits["memory"] = mem_lim
                    requests = resources.get("requests")
                    if isinstance(requests, dict) and "memory" in requests:
                        req_gib = parse_k8s_quantity(requests["memory"], "memory")
                        if lim_gib > 0 and req_gib > lim_gib:
                            requests["memory"] = mem_lim


def patch_registry_manifest(base_dst: Path, node_port: int, memory_limit: str) -> None:
    reg_yaml = base_dst / "registry.yaml"
    if not reg_yaml.exists():
        return
    reg_text = reg_yaml.read_text(encoding="utf-8")
    mem_lim = (memory_limit or "").strip()
    try:
        loaded = [d for d in yaml.safe_load_all(reg_text) if d is not None]
    except yaml.YAMLError:
        loaded = []

    if loaded and all(isinstance(d, dict) and d.get("kind") and d.get("apiVersion") for d in loaded):
        _patch_registry_manifest_docs(loaded, node_port, mem_lim)
        reg_yaml.write_text(_dump_yaml_docs(loaded), encoding="utf-8")
        return

    # Fragment fallback for partial YAML snippets lacking full Kubernetes document headers.
    reg_text = re.sub(
        r"^([ \t]*nodePort:[ \t]*)\d+",
        rf"\g<1>{node_port}",
        reg_text,
        flags=re.MULTILINE,
    )
    if mem_lim:
        reg_text = replace_yaml_section_field(reg_text, "emptyDir", "sizeLimit", mem_lim)
        reg_text = replace_yaml_section_field(reg_text, "limits", "memory", mem_lim)
        # Ensure requests.memory never exceeds limits.memory when a smaller memory limit is requested
        cur_req = match_yaml_section_field(reg_text, "requests", "memory")
        if cur_req is not None:
            req_gib = parse_k8s_quantity(cur_req, "memory")
            lim_gib = parse_k8s_quantity(mem_lim, "memory")
            if lim_gib > 0 and req_gib > lim_gib:
                reg_text = replace_yaml_section_field(reg_text, "requests", "memory", mem_lim)
    reg_yaml.write_text(reg_text, encoding="utf-8")


def render_kueue_controller_config(
    base_dst: Path,
    *,
    enable_fair_sharing: bool | Any = _UNSET,
    fair_sharing_strategies: tuple[str, ...] | list[str] | None = None,
    afs_cfg: AdmissionFairSharingConfig | None | Any = _UNSET,
    wfpr_cfg: WaitForPodsReadyConfig | None | Any = _UNSET,
    mk_cfg: MultiKueueConfigSettings | None | Any = _UNSET,
    feature_gates: dict[str, bool] | None | Any = _UNSET,
    kueue_build_dir: Path | str | None = None,
    allow_unknown_feature_gates: bool = False,
    emit_feature_gate_warnings: bool = True,
    resources_block: dict[str, Any] | None | Any = _UNSET,
    manage_jobs_without_queue_name: bool | None | Any = _UNSET,
    integrations_frameworks: list[str] | tuple[str, ...] | str | None | Any = _UNSET,
) -> tuple[str | None, dict[str, bool]]:
    """Render Kueue `controller_manager_config.yaml` in a single structured YAML pass.

    Only sections whose arguments are passed (not `_UNSET`) are modified; sibling keys
    (such as `integrations.podOptions`) and any extra YAML documents are preserved cleanly.
    Returns `(rendered_yaml_text_or_none, sanitized_feature_gates)`.
    """
    sanitized_fg: dict[str, bool] = {}
    if feature_gates is not _UNSET:
        sanitized_fg, fg_warnings = sanitize_kueue_feature_gates(
            feature_gates,
            kueue_build_dir=kueue_build_dir,
            allow_unknown=allow_unknown_feature_gates,
        )
        if emit_feature_gate_warnings:
            for warn_msg in fg_warnings:
                print(f"WARN: {warn_msg}", flush=True)

    cfg_yaml = base_dst / "config" / "controller_manager_config.yaml"
    if not cfg_yaml.exists():
        return None, sanitized_fg

    raw_text = cfg_yaml.read_text(encoding="utf-8")
    docs = [d for d in yaml.safe_load_all(raw_text) if d is not None]
    if not docs:
        docs = [{}]

    target_idx = 0
    for i, d in enumerate(docs):
        if isinstance(d, dict) and d.get("kind") == "Configuration":
            target_idx = i
            break
    cfg: dict[str, Any] = dict(docs[target_idx]) if isinstance(docs[target_idx], dict) else {}

    # Keep internalCertManagement at the bottom if present, matching the default file layout.
    has_internal_cert = "internalCertManagement" in cfg
    internal_cert_val = cfg.pop("internalCertManagement", None) if has_internal_cert else None

    if enable_fair_sharing is not _UNSET:
        cfg.pop("fairSharing", None)
        if enable_fair_sharing:
            resolved_strats = parse_fair_sharing_strategies(fair_sharing_strategies)
            cfg["fairSharing"] = {"preemptionStrategies": list(resolved_strats)}

    if afs_cfg is not _UNSET:
        cfg.pop("admissionFairSharing", None)
        afs_block = afs_cfg.to_kueue_dict() if afs_cfg is not None else None
        if afs_block:
            cfg["admissionFairSharing"] = afs_block

    if wfpr_cfg is not _UNSET:
        cfg.pop("waitForPodsReady", None)
        wfpr_block = wfpr_cfg.to_kueue_dict() if wfpr_cfg is not None else None
        if wfpr_block:
            cfg["waitForPodsReady"] = wfpr_block

    if mk_cfg is not _UNSET:
        cfg.pop("multiKueue", None)
        mk_block = mk_cfg.to_kueue_dict() if mk_cfg is not None else None
        if mk_block:
            cfg["multiKueue"] = mk_block

    if feature_gates is not _UNSET:
        cfg.pop("featureGates", None)
        if sanitized_fg:
            cfg["featureGates"] = {k: bool(sanitized_fg[k]) for k in sorted(sanitized_fg)}

    if resources_block is not _UNSET:
        cfg.pop("resources", None)
        if resources_block:
            cfg["resources"] = dict(resources_block)

    if manage_jobs_without_queue_name is not _UNSET:
        cfg.pop("manageJobsWithoutQueueName", None)
        if manage_jobs_without_queue_name is not None:
            cfg["manageJobsWithoutQueueName"] = bool(manage_jobs_without_queue_name)

    if integrations_frameworks is not _UNSET and integrations_frameworks:
        raw_fws = (
            [integrations_frameworks]
            if isinstance(integrations_frameworks, str)
            else list(integrations_frameworks)
        )
        clean_fws = [str(fw).strip() for fw in raw_fws if str(fw).strip()]
        if clean_fws:
            existing_int = cfg.get("integrations")
            int_block = dict(existing_int) if isinstance(existing_int, dict) else {}
            int_block["frameworks"] = clean_fws
            cfg["integrations"] = int_block

    if has_internal_cert:
        cfg["internalCertManagement"] = internal_cert_val

    docs[target_idx] = cfg
    rendered = _dump_yaml_docs(docs)
    cfg_yaml.write_text(rendered, encoding="utf-8")
    return rendered, sanitized_fg


def patch_kueue_fair_sharing_config(
    base_dst: Path,
    enable_fair_sharing: bool,
    strategies: tuple[str, ...] | list[str] | None = None,
) -> None:
    """Enable (with configurable preemptionStrategies) or disable global FairSharing in controller_manager_config.yaml."""
    render_kueue_controller_config(
        base_dst,
        enable_fair_sharing=enable_fair_sharing,
        fair_sharing_strategies=strategies,
    )


def patch_kueue_admission_fair_sharing_config(
    base_dst: Path,
    afs_cfg: AdmissionFairSharingConfig | None,
) -> None:
    """Configure or remove admissionFairSharing in controller_manager_config.yaml."""
    render_kueue_controller_config(base_dst, afs_cfg=afs_cfg)


def patch_kueue_extra_configuration_fields(
    base_dst: Path,
    *,
    resources_block: dict[str, Any] | None = None,
    manage_jobs_without_queue_name: bool | None = None,
) -> None:
    """Apply optional `resources` and `manageJobsWithoutQueueName` fields into controller_manager_config.yaml."""
    render_kueue_controller_config(
        base_dst,
        resources_block=resources_block,
        manage_jobs_without_queue_name=manage_jobs_without_queue_name,
    )


def patch_kueue_integrations_frameworks_config(
    base_dst: Path,
    frameworks: list[str] | tuple[str, ...] | str | None,
) -> None:
    """Replace `integrations.frameworks` in controller_manager_config.yaml when explicit frameworks are set."""
    if not frameworks:
        return
    render_kueue_controller_config(base_dst, integrations_frameworks=frameworks)


def patch_kueue_wait_for_pods_ready_config(
    base_dst: Path,
    wfpr_cfg: WaitForPodsReadyConfig | None,
) -> None:
    """Configure or remove waitForPodsReady in controller_manager_config.yaml."""
    render_kueue_controller_config(base_dst, wfpr_cfg=wfpr_cfg)


def patch_kueue_multikueue_config(
    base_dst: Path,
    mk_cfg: MultiKueueConfigSettings | None,
) -> None:
    """Configure or remove `multiKueue` block in controller_manager_config.yaml."""
    render_kueue_controller_config(base_dst, mk_cfg=mk_cfg)


def patch_kueue_feature_gates_config(
    base_dst: Path,
    feature_gates: dict[str, bool] | None,
    *,
    kueue_build_dir: Path | str | None = None,
    allow_unknown: bool = False,
    emit_warnings: bool = True,
) -> dict[str, bool]:
    """Validate, sanitize, and write (or remove) featureGates in controller_manager_config.yaml."""
    _, sanitized_fg = render_kueue_controller_config(
        base_dst,
        feature_gates=feature_gates,
        kueue_build_dir=kueue_build_dir,
        allow_unknown_feature_gates=allow_unknown,
        emit_feature_gate_warnings=emit_warnings,
    )
    return sanitized_fg


def patch_kustomize_kueue_image(base_dst: Path, image_ref: str) -> None:
    ref = image_ref.strip()
    if not ref:
        return
    kueue_yaml = base_dst / "kueue.yaml"
    if kueue_yaml.exists():
        docs = [d for d in yaml.safe_load_all(kueue_yaml.read_text(encoding="utf-8")) if d is not None]
        changed = False
        for doc in docs:
            if not isinstance(doc, dict) or doc.get("kind") != "Deployment":
                continue
            containers = (((doc.get("spec") or {}).get("template") or {}).get("spec") or {}).get("containers")
            if not isinstance(containers, list):
                continue
            for container in containers:
                if isinstance(container, dict) and container.get("name") == "manager":
                    container["image"] = ref
                    container["imagePullPolicy"] = "Always"
                    changed = True
        if changed:
            kueue_yaml.write_text(_dump_yaml_docs(docs), encoding="utf-8")

    kust_yaml = base_dst / "kustomization.yaml"
    if kust_yaml.exists():
        kust_doc = yaml.safe_load(kust_yaml.read_text(encoding="utf-8"))
        if isinstance(kust_doc, dict) and isinstance(kust_doc.get("images"), list):
            filtered_images = [
                img
                for img in kust_doc["images"]
                if not (
                    isinstance(img, dict)
                    and img.get("name") == "us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue"
                )
            ]
            if len(filtered_images) != len(kust_doc["images"]):
                if filtered_images:
                    kust_doc["images"] = filtered_images
                else:
                    kust_doc.pop("images", None)
                kust_yaml.write_text(_dump_yaml_docs([kust_doc]), encoding="utf-8")
