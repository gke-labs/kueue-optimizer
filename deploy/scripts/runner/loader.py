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

"""Scenario loading, timeline alignment, infra parsing, and object synthesis."""

from __future__ import annotations

from bisect import bisect_left
from dataclasses import dataclass, field, replace as dc_replace
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import statistics
import time
from typing import Any

from chamber.constants import (
    CONTRACT_EVENT_TYPES,
    CORE_SYSTEM_NAMESPACES,
    DEFAULT_FALLBACK_EXEC_SEC,
    DEFAULT_INFRA_PODS_NAMESPACE,
    DEFAULT_PAUSE_IMAGE,
    DNS_LABEL_RE,
    DNS_SUBDOMAIN_RE,
    ROOT_DIR,
    validate_dns_label,
    validate_dns_subdomain,
)
from chamber.extensions import ExtensionAdmissionCheckPolicy
from chamber.manifests import (
    KueueScenarioConfiguration,
    build_cohort_manifest,
    build_local_queue_manifest,
    build_namespace_manifest,
    build_priority_class_manifest,
    parse_kueue_configuration_payload,
)
from chamber.parsers import (
    format_pod_execution_seconds,
    multiply_k8s_quantity_exact,
    parse_k8s_quantity,
    sanitize_k8s_name,
)
from chamber.scenario import (
    ExecutionTimeIndex,
    InterruptedDurationOverride,
    WorkloadExecutionInfo,
    build_topology_assignment,
    collect_known_parent_workflows,
    collect_not_admitted_workflow_admit_epochs,
    extract_pod_spec_resources,
    filter_initial_running_pods,
    has_kueue_queue_or_domain,
    index_execution_times,
    is_child_workflow_owned_by_tracked_parent,
    iter_workflow_pod_templates,
    parse_interrupted_duration_override,
)
from chamber.yaml_utils import load_jsonl_events
from runner.validation import (
    ALLOWED_INFRA_GVKS,
    MAX_K8S_NAME_LEN,
    MULTIKUEUE_CONTROLLER_NAME,
    SYSTEM_NAMESPACES,
    _extract_existing_pod_exec_seconds,
    _extract_workflow_true_duration_and_multiplier,
    _filter_cq_admission_checks,
    _inject_pod_execution_time_and_sanitize_workflow,
    _parse_optional_event_epoch,
    _parse_rfc3339_epoch_cached,
    _prepare_kueue_or_ns_doc,
    _prepare_node_manifest,
    _require_event_epoch,
    attach_cq_admission_checks,
    extract_node_ready_status,
    is_node_payload_unhealthy,
    validate_workflow_events,
)


DEFAULT_SCENARIO_DIR = ROOT_DIR / "testscenarios" / "demo"
DEFAULT_INFINITE_POD_DURATION_SEC = 864000.0  # 10 days (240h) for pods with no deletionTime


@dataclass
class InitialPodSpec:
    """Representation of a Pod that was already running at the start of the scrape (t0)."""

    name: str
    namespace: str
    placement: str
    resource_request: dict[str, str]
    remaining_duration_sec: float
    is_infinite: bool
    manifest: dict[str, Any]
    aggregated_pod_count: int = 1


@dataclass(order=True)
class ScheduledWorkflowItem:
    """Workflow object scheduled for creation at a relative timestamp offset from test start."""

    target_wall_offset_sec: float
    seq: int
    raw_offset_sec: float = field(compare=False)
    raw_offset_from_t0_sec: float = field(compare=False)
    event_timestamp: str = field(compare=False)
    object_kind: str = field(compare=False)
    name: str = field(compare=False)
    namespace: str = field(compare=False)
    local_queue_name: str = field(compare=False)
    workload_state: str = field(compare=False)
    trigger_reason: str = field(compare=False)  # "initial_not_admitted" | "preempted_after_initial_admission" | "post_t0_fast_admitted"
    execution_duration_sec: float = field(compare=False)
    compressed_duration_sec: float = field(compare=False)
    indexed_from_execution_time: bool = field(compare=False)
    pod_count: int = field(compare=False)
    manifest: dict[str, Any] = field(compare=False)
    creation_epoch: float = field(compare=False, default=0.0)
    incarnation_index: int = field(compare=False, default=0)
    has_explicit_pod_exec_annotation: bool = field(compare=False, default=False)


@dataclass(order=True)
class ScheduledWorkflowUpdate:
    """Scheduled spec mutation of an active Deployment workflow recorded as Update in workflows.json."""

    target_wall_offset_sec: float
    seq: int
    raw_offset_sec: float = field(compare=False)
    raw_offset_from_t0_sec: float = field(compare=False)
    event_timestamp: str = field(compare=False)
    object_kind: str = field(compare=False)
    name: str = field(compare=False)
    applied_name: str = field(compare=False)
    namespace: str = field(compare=False)
    local_queue_name: str = field(compare=False)
    incarnation_index: int = field(compare=False, default=0)
    replicas: int = field(compare=False, default=1)
    paused: bool = field(compare=False, default=False)
    template_hash: str = field(compare=False, default="")
    update_types: tuple[str, ...] = field(compare=False, default_factory=tuple)
    manifest: dict[str, Any] = field(compare=False, default_factory=dict)


@dataclass
class InitialDeploymentBootstrap:
    """Representation of an apps/v1 Deployment running (fully or partially admitted) at t0."""

    namespace: str
    name: str
    applied_name: str
    local_queue_name: str
    cluster_queue_name: str
    desired_replicas: int
    admitted_replicas: int
    paused: bool
    original_age_sec: float
    placements: list[str]
    per_pod_requests: dict[str, str]
    priority_class_name: str
    priority: int | None
    is_tas: bool
    manifest: dict[str, Any]
    cq_doc: dict[str, Any]
    flavors_by_name: dict[str, dict[str, Any]] = field(default_factory=dict)
    topologies_by_name: dict[str, dict[str, Any]] = field(default_factory=dict)
    nodes_by_name: dict[str, dict[str, Any]] = field(default_factory=dict)
    scraped_pod_set_assignments: list[dict[str, Any]] = field(default_factory=list)
    incarnation_index: int = 0


@dataclass(order=True)
class ScheduledWorkflowDeletion:
    """Scheduled deletion of a workflow (or t0 PodGroup) recorded as Deleted in workflows.json."""

    target_wall_offset_sec: float
    seq: int
    raw_offset_sec: float = field(compare=False)
    raw_offset_from_t0_sec: float = field(compare=False)
    event_timestamp: str = field(compare=False)
    object_kind: str = field(compare=False)
    manifest_kind: str = field(compare=False)
    manifest_api_version: str = field(compare=False)
    name: str = field(compare=False)
    applied_name: str = field(compare=False)
    namespace: str = field(compare=False)
    delete_reason: str = field(compare=False, default="cancelled")  # "cancelled" | "before_recreate"
    initial_workload_name: str = field(compare=False, default="")
    incarnation_index: int = field(compare=False, default=0)
    has_later_incarnation: bool = field(compare=False, default=False)
    initial_workload_names: tuple[str, ...] = field(compare=False, default=())


@dataclass(order=True)
class ScheduledInfraEvent:
    """Post-t0 infrastructure lifecycle event (Node, Queue/Quota, Namespace, PriorityClass, or non-Kueue Pod)."""

    target_wall_offset_sec: float
    seq: int
    raw_offset_sec: float = field(compare=False)
    raw_offset_from_t0_sec: float = field(compare=False)
    event_timestamp: str = field(compare=False)
    event_type: str = field(compare=False)  # "New" | "Update" | "Deleted"
    object_kind: str = field(compare=False)
    name: str = field(compare=False)
    namespace: str = field(compare=False, default="")
    ready_status: str | None = field(compare=False, default=None)
    is_not_ready: bool = field(compare=False, default=False)
    has_no_execute_taint: bool = field(compare=False, default=False)
    manifest: dict[str, Any] = field(compare=False, default_factory=dict)
    # True only when the raw Node payload itself carried status.allocatable or status.capacity.
    # `manifest` always has them, because _prepare_node_manifest() fills a synthetic default.
    has_explicit_capacity: bool = field(compare=False, default=False)
    # True when the raw Node payload itself carried metadata.labels (default True for direct callers/tests).
    has_explicit_labels: bool = field(compare=False, default=True)


@dataclass
class InitialWorkloadPodGroup:
    """Representation of an already-admitted Kueue workload running at t0 as a pre-admitted PodGroup."""

    workload_name: str
    namespace: str
    local_queue_name: str
    cluster_queue_name: str
    owner_kind: str
    owner_name: str
    priority_class_name: str
    priority: int | None
    is_tas: bool
    pods: list[InitialPodSpec]
    workload_manifest: dict[str, Any]
    workload_status: dict[str, Any]
    resubmit_item: ScheduledWorkflowItem | None = None
    original_age_sec: float = 0.0
    assigned_cluster_name: str = ""
    multi_kueue_origin: str = ""
    multi_kueue_origin_uid: str = ""
    prebuilt_workload_name: str = ""
    scraped_workload_name: str = ""
    chunk_index: int = 0
    chunk_count: int = 1
    raw_parent_manifest: dict[str, Any] = field(default_factory=dict)
    scraped_pod_set_assignments: list[dict[str, Any]] = field(default_factory=list)
    cq_doc: dict[str, Any] = field(default_factory=dict)


@dataclass
class _AdmittedInitialCandidate:
    namespace: str
    orig_namespace: str
    kind: str
    name: str
    local_queue_name: str
    raw_obj: dict[str, Any]
    exec_info: WorkloadExecutionInfo | None
    preempt_item: ScheduledWorkflowItem | None
    from_workflows_json: bool = True
    member_objs: list[dict[str, Any]] = field(default_factory=list)
    first_seen_epoch: float = 0.0
    creation_epoch: float | None = None
    deleted_epoch: float | None = None
    deleted_ts_str: str = ""
    incarnation_index: int = 0
    ready_replicas: int | None = None
    assigned_cluster_name: str = ""
    multi_kueue_origin: str = ""
    multi_kueue_origin_uid: str = ""
    prebuilt_workload_name: str = ""
    scraped_workload_name: str = ""
    preempt_item_from_exec_index: bool = False
    not_admitted_epoch: float | None = None


@dataclass(frozen=True)
class PreloadedScenarioInputs:
    """Raw trace files parsed once from disk so multi-pass loaders never re-read JSONL files."""

    scenario_dir: Path
    infra_path: Path
    workflows_path: Path
    execution_time_path: Path
    exec_index: ExecutionTimeIndex
    infra_events: list[dict[str, Any]]
    workflow_events: list[dict[str, Any]]
    infra_event_epochs: list[float]
    workflow_event_epochs: list[float]

    @property
    def first_epoch(self) -> float | None:
        """Earliest timestamp across infra.json and workflows.json (matching `_compute_timeline_bounds`)."""
        cands: list[float] = []
        if self.infra_event_epochs:
            cands.append(min(self.infra_event_epochs))
        if self.workflow_event_epochs:
            cands.append(min(self.workflow_event_epochs))
        return min(cands) if cands else None


def preload_scenario_inputs(
    scenario_dir: Path,
    *,
    infra_path: Path | None = None,
    workflows_path: Path | None = None,
    execution_time_path: Path | None = None,
) -> PreloadedScenarioInputs:
    """Parse and validate a scenario directory's JSONL trace files once for reuse."""
    resolved_dir = scenario_dir.resolve()
    inf_file = (infra_path or (resolved_dir / "infra.json")).resolve()
    wf_file = (workflows_path or (resolved_dir / "workflows.json")).resolve()
    ex_file = (execution_time_path or (resolved_dir / "execution-time.json")).resolve()

    exec_index = index_execution_times(ex_file, strict_timestamps=True)
    infra_events = load_jsonl_events(inf_file)
    workflow_events = load_jsonl_events(wf_file)
    infra_event_epochs = [_require_event_epoch(ev, inf_file, idx) for idx, ev in enumerate(infra_events)]
    workflow_event_epochs = [_require_event_epoch(ev, wf_file, idx) for idx, ev in enumerate(workflow_events)]
    validate_workflow_events(workflow_events, wf_file)
    return PreloadedScenarioInputs(
        scenario_dir=resolved_dir,
        infra_path=inf_file,
        workflows_path=wf_file,
        execution_time_path=ex_file,
        exec_index=exec_index,
        infra_events=infra_events,
        workflow_events=workflow_events,
        infra_event_epochs=infra_event_epochs,
        workflow_event_epochs=workflow_event_epochs,
    )


@dataclass
class ScenarioBundle:
    """Parsed and prepared test scenario ready for execution in a kueue-optimizer chamber."""

    scenario_dir: Path
    infra_path: Path
    workflows_path: Path
    execution_time_path: Path
    exec_index: ExecutionTimeIndex
    t0_epoch: float
    t0_iso: str
    effective_start_epoch: float
    effective_start_iso: str
    initial_jump_raw_sec: float
    initial_jump_wall_sec: float
    expired_initial_pods_count: int
    t_end_epoch: float
    t_end_iso: str
    infra_event_count: int
    workflow_event_count: int
    nodes: list[dict[str, Any]]
    namespaces: list[dict[str, Any]]
    prereq_and_queue_docs: list[dict[str, Any]]
    initial_pods: list[InitialPodSpec]
    scheduled_workflows: list[ScheduledWorkflowItem]
    skipped_already_admitted_workflows: list[tuple[str, str, str]]
    skipped_child_workflows: int
    workload_namespaces: list[str]
    primary_workload_namespace: str
    infra_pods_namespace: str
    cluster_queue_names: list[str]
    queueing_strategy: str
    initial_workloads: list[InitialWorkloadPodGroup] = field(default_factory=list)
    initial_deployments: list[InitialDeploymentBootstrap] = field(default_factory=list)
    scheduled_infra_events: list[ScheduledInfraEvent] = field(default_factory=list)
    scheduled_workflow_updates: list[ScheduledWorkflowUpdate] = field(default_factory=list)
    scheduled_workflow_deletions: list[ScheduledWorkflowDeletion] = field(default_factory=list)
    interrupted_duration_multiplier: float | None = None
    interrupted_duration_override: InterruptedDurationOverride | None = None
    kueue_configuration: KueueScenarioConfiguration | None = None
    missing_duration_warnings: list[str] = field(default_factory=list)
    imputed_duration_count: int = 0
    admission_checks: dict[str, dict[str, Any]] = field(default_factory=dict)
    multikueue_configs: dict[str, dict[str, Any]] = field(default_factory=dict)
    multikueue_clusters: dict[str, dict[str, Any]] = field(default_factory=dict)

    @property
    def initial_workload_pods_count(self) -> int:
        return sum(len(w.pods) for w in self.initial_workloads) + sum(
            d.admitted_replicas for d in self.initial_deployments
        )


@dataclass
class _ParsedInfra:
    nodes_by_name: dict[str, dict[str, Any]]
    namespaces_by_name: dict[str, dict[str, Any]]
    runtime_classes_by_name: dict[str, dict[str, Any]]
    topologies_by_name: dict[str, dict[str, Any]]
    flavors_by_name: dict[str, dict[str, Any]]
    cohorts_by_name: dict[str, dict[str, Any]]
    priority_classes_by_name: dict[str, dict[str, Any]]
    cqs_by_name: dict[str, dict[str, Any]]
    lqs_by_key: dict[tuple[str, str], dict[str, Any]]
    pod_new_events: dict[tuple[str, str], tuple[float, dict[str, Any]]]
    pod_delete_epochs: dict[tuple[str, str], float]
    pod_incarnations: list[tuple[str, str, float, dict[str, Any], float | None]] = field(default_factory=list)
    scheduled_infra_events: list[ScheduledInfraEvent] = field(default_factory=list)
    kueue_configuration: KueueScenarioConfiguration | None = None
    k8s_priority_classes_by_name: dict[str, dict[str, Any]] = field(default_factory=dict)
    admission_checks_by_name: dict[str, dict[str, Any]] = field(default_factory=dict)
    multikueue_configs_by_name: dict[str, dict[str, Any]] = field(default_factory=dict)
    multikueue_clusters_by_name: dict[str, dict[str, Any]] = field(default_factory=dict)
    post_t0_cq_names: set[str] = field(default_factory=set)
    post_t0_lq_keys: set[tuple[str, str]] = field(default_factory=set)
    pod_update_history: dict[tuple[str, str, float], list[tuple[float, dict[str, Any]]]] = field(
        default_factory=dict
    )


def _compute_timeline_bounds(
    infra_event_epochs: list[float],
    workflow_event_epochs: list[float],
    exec_index: ExecutionTimeIndex,
) -> tuple[float, str, float, str]:
    """Compute scenario start/end epochs and UTC ISO-8601 timestamps."""
    all_first_epochs: list[float] = []
    all_last_epochs: list[float] = []
    if infra_event_epochs:
        all_first_epochs.append(min(infra_event_epochs))
        all_last_epochs.append(max(infra_event_epochs))
    if workflow_event_epochs:
        all_first_epochs.append(min(workflow_event_epochs))
        all_last_epochs.append(max(workflow_event_epochs))
    for w_info in exec_index.by_workload_name.values():
        all_last_epochs.extend(w_info.admitted_epochs)
        all_last_epochs.extend(w_info.preempted_epochs)
        all_last_epochs.extend(w_info.interrupted_epochs)

    t0_epoch = min(all_first_epochs) if all_first_epochs else time.time()
    t_end_epoch = max(all_last_epochs) if all_last_epochs else t0_epoch
    if t_end_epoch < t0_epoch:
        t_end_epoch = t0_epoch
    t0_iso = datetime.fromtimestamp(t0_epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    t_end_iso = datetime.fromtimestamp(t_end_epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return t0_epoch, t0_iso, t_end_epoch, t_end_iso


@dataclass
class _PendingNotAdmitted:
    ev_epoch: float
    ev_ts_str: str
    raw_obj: dict[str, Any]
    lq_name: str
    creation_epoch: float | None
    trigger_reason: str
    pg_name: str
    seq: int


@dataclass
class _WorkflowIncarnation:
    inc_id: int
    ns: str
    orig_ns: str
    kind: str
    name: str
    parent_js: str | None
    first_seen_epoch: float
    first_seen_state: str
    creation_epoch: float | None
    raw_obj: dict[str, Any]
    lq_name: str
    scheduled_item: ScheduledWorkflowItem | None = None
    pending_not_admitted: _PendingNotAdmitted | None = None
    deleted_epoch: float | None = None
    deleted_ts_str: str = ""
    member_objs: dict[str, dict[str, Any]] = field(default_factory=dict)
    ready_replicas: int | None = None
    last_spec_digest: str = ""
    last_prepared_manifest: dict[str, Any] = field(default_factory=dict)
    updates: list[ScheduledWorkflowUpdate] = field(default_factory=list)
    assigned_cluster_name: str = ""
    multi_kueue_origin: str = ""
    multi_kueue_origin_uid: str = ""
    prebuilt_workload_name: str = ""
    scraped_workload_name: str = ""
    not_admitted_epoch: float | None = None


def _extract_multikueue_workflow_fields(
    pl: dict[str, Any],
    raw_obj: dict[str, Any] | None,
) -> tuple[str, str, str, str, str]:
    """Return `(assigned_cluster_name, multi_kueue_origin, prebuilt_workload_name, scraped_workload_name, multi_kueue_origin_uid)`."""
    meta = (raw_obj.get("metadata") or {}) if isinstance(raw_obj, dict) else {}
    lbls = meta.get("labels") if isinstance(meta.get("labels"), dict) else {}
    anns = meta.get("annotations") if isinstance(meta.get("annotations"), dict) else {}
    assigned = str(pl.get("assignedClusterName") or "").strip()
    origin = (
        str(pl.get("multiKueueOrigin") or "").strip()
        or str(lbls.get("kueue.x-k8s.io/multikueue-origin") or "").strip()
        or str(anns.get("kueue.x-k8s.io/multikueue-origin") or "").strip()
    )
    prebuilt = (
        str(pl.get("prebuiltWorkloadName") or "").strip()
        or str(lbls.get("kueue.x-k8s.io/prebuilt-workload-name") or "").strip()
        or str(anns.get("kueue.x-k8s.io/prebuilt-workload-name") or "").strip()
    )
    wl_name = (
        str(pl.get("workloadName") or "").strip()
        or str(anns.get("kueue.x-k8s.io/workload") or "").strip()
    )
    origin_uid = (
        str(pl.get("multiKueueOriginUID") or "").strip()
        or str(lbls.get("kueue.x-k8s.io/multikueue-origin-uid") or "").strip()
        or str(anns.get("kueue.x-k8s.io/multikueue-origin-uid") or "").strip()
    )
    return assigned, origin, prebuilt, wl_name, origin_uid


def _build_scheduled_workflow_item(
    *,
    raw_obj: dict[str, Any],
    kind: str,
    name: str,
    namespace: str,
    local_queue_name: str,
    workload_state: str,
    trigger_reason: str,
    event_timestamp: str,
    raw_offset_sec: float,
    raw_offset_from_t0_sec: float,
    seq: int,
    raw_duration_sec: float,
    indexed_from_execution_time: bool,
    creation_epoch: float,
    incarnation_index: int,
    has_explicit_pod_exec_annotation: bool,
    speedup: float,
    min_pod_duration_sec: float,
    pause_image_override: str | None,
    override_workload_namespace: str | None,
    preserve_multikueue: bool,
    scale_by_waves: bool,
    extra_pod_annotations: dict[str, str] | None = None,
) -> ScheduledWorkflowItem:
    """Sanitize a workflow manifest and construct a `ScheduledWorkflowItem` consistently."""
    comp_dur = max(min_pod_duration_sec, raw_duration_sec / speedup)
    exec_str = format_pod_execution_seconds(comp_dur, min_seconds=min_pod_duration_sec)
    manifest, pod_cnt = _inject_pod_execution_time_and_sanitize_workflow(
        raw_obj=raw_obj,
        exec_str=exec_str,
        raw_duration_sec=raw_duration_sec,
        compressed_duration_sec=comp_dur,
        pause_image_override=pause_image_override,
        override_namespace=override_workload_namespace,
        extra_pod_annotations=extra_pod_annotations,
        speedup=speedup,
        scale_by_waves=scale_by_waves,
        min_pod_duration_sec=min_pod_duration_sec,
        preserve_multikueue=preserve_multikueue,
        local_queue_name=local_queue_name,
    )
    return ScheduledWorkflowItem(
        target_wall_offset_sec=raw_offset_sec / speedup,
        seq=seq,
        raw_offset_sec=raw_offset_sec,
        raw_offset_from_t0_sec=raw_offset_from_t0_sec,
        event_timestamp=event_timestamp,
        object_kind=kind,
        name=name,
        namespace=namespace,
        local_queue_name=local_queue_name,
        workload_state=workload_state,
        trigger_reason=trigger_reason,
        execution_duration_sec=raw_duration_sec,
        compressed_duration_sec=comp_dur,
        indexed_from_execution_time=indexed_from_execution_time,
        pod_count=pod_cnt,
        manifest=manifest,
        creation_epoch=creation_epoch,
        incarnation_index=incarnation_index,
        has_explicit_pod_exec_annotation=has_explicit_pod_exec_annotation,
    )


def _has_kueue_queue_or_domain(raw_obj: dict[str, Any] | None, lq_name: str) -> bool:
    return has_kueue_queue_or_domain(raw_obj, lq_name)


def _sort_scheduled_workflows(items: list[ScheduledWorkflowItem]) -> None:
    """Sort scheduled workflow items chronologically by rounded wall offset, creation time, raw offset, and seq."""
    items.sort(
        key=lambda item: (
            round(item.target_wall_offset_sec, 6),
            item.creation_epoch,
            item.raw_offset_from_t0_sec,
            item.seq,
        )
    )


def _is_worker_multikueue_copy(
    obj_meta: Any,
    exec_info: WorkloadExecutionInfo | None,
    *,
    is_multikueue_worker: bool,
) -> bool:
    """Return True when a workflow candidate on a MultiKueue worker carries remote-copy linkage metadata."""
    return is_multikueue_worker and bool(
        getattr(obj_meta, "multi_kueue_origin", "")
        or getattr(obj_meta, "prebuilt_workload_name", "")
        or getattr(obj_meta, "multi_kueue_origin_uid", "")
        or (
            exec_info is not None
            and (
                exec_info.multi_kueue_origin
                or exec_info.prebuilt_workload_name
                or getattr(exec_info, "multi_kueue_origin_uid", "")
            )
        )
    )


def _prepare_deployment_manifest(
    raw_obj: dict[str, Any],
    *,
    lq_name: str,
    pause_image_override: str | None,
    override_workload_namespace: str | None,
    speedup: float,
    min_pod_duration_sec: float,
    preserve_multikueue: bool,
) -> dict[str, Any]:
    """Sanitize a Deployment manifest and ensure its LocalQueue label is populated."""
    dep_doc, _ = _inject_pod_execution_time_and_sanitize_workflow(
        raw_obj=raw_obj,
        exec_str="1",
        raw_duration_sec=1.0,
        compressed_duration_sec=1.0,
        pause_image_override=pause_image_override,
        override_namespace=override_workload_namespace,
        speedup=speedup,
        min_pod_duration_sec=min_pod_duration_sec,
        preserve_multikueue=preserve_multikueue,
    )
    if lq_name:
        dep_meta = dep_doc.setdefault("metadata", {})
        dep_labels = dict(dep_meta.get("labels") or {})
        if not dep_labels.get("kueue.x-k8s.io/queue-name"):
            dep_labels["kueue.x-k8s.io/queue-name"] = lq_name
            dep_meta["labels"] = dep_labels
    return dep_doc


def _resolve_workflow_exec_duration(
    raw_obj: dict[str, Any],
    exec_index: ExecutionTimeIndex,
    *,
    orig_namespace: str,
    kind: str,
    name: str,
    default_exec_sec: float,
    interrupted_duration_multiplier: float | None,
    interrupted_duration_override: InterruptedDurationOverride | None,
    creation_epoch: float | None,
    incarnation_index: int,
    parent_jobset_name: str | None = None,
    pg_name: str = "",
) -> tuple[float, bool, bool]:
    """Resolve `(raw_duration_sec, indexed_from_execution_time, has_explicit_pod_ann)` for a workflow."""
    existing_pod_ann = _extract_existing_pod_exec_seconds(raw_obj)
    has_explicit_pod_ann = existing_pod_ann is not None
    fallback_dur = existing_pod_ann or default_exec_sec
    wf_true_dur, wf_mult = _extract_workflow_true_duration_and_multiplier(raw_obj)
    found_in_idx = False
    raw_dur = fallback_dur
    if pg_name:
        raw_dur, found_in_idx = exec_index.resolve_duration_sec(
            namespace=orig_namespace,
            object_kind="PodGroup",
            name=pg_name,
            fallback_sec=fallback_dur,
            interrupted_duration_multiplier=interrupted_duration_multiplier,
            interrupted_duration_override=interrupted_duration_override,
            workflow_true_duration_sec=wf_true_dur,
            workflow_missing_multiplier=wf_mult,
            creation_epoch=creation_epoch,
            incarnation_index=incarnation_index,
        )
    if not found_in_idx:
        raw_dur, found_in_idx = exec_index.resolve_duration_sec(
            namespace=orig_namespace,
            object_kind=kind,
            name=name,
            fallback_sec=fallback_dur,
            parent_jobset_name=parent_jobset_name,
            interrupted_duration_multiplier=interrupted_duration_multiplier,
            interrupted_duration_override=interrupted_duration_override,
            workflow_true_duration_sec=wf_true_dur,
            workflow_missing_multiplier=wf_mult,
            creation_epoch=creation_epoch,
            incarnation_index=incarnation_index,
        )
    return raw_dur, found_in_idx, has_explicit_pod_ann


def _compute_compressed_pod_duration(
    start_epoch: float,
    end_epoch: float | None,
    *,
    opts: _InitialBuildOptions,
) -> tuple[float, bool, str]:
    """Return `(compressed_duration_sec, is_infinite, exec_str)` for a pod relative to `start_epoch`."""
    if end_epoch is not None and end_epoch > start_epoch:
        rem_raw = end_epoch - start_epoch
        rem_compressed = max(opts.min_pod_duration_sec, rem_raw / opts.speedup)
        is_inf = False
    else:
        rem_compressed = max(opts.min_pod_duration_sec, opts.infinite_pod_duration_sec / opts.speedup)
        is_inf = True
    exec_str = format_pod_execution_seconds(rem_compressed, min_seconds=opts.min_pod_duration_sec)
    return rem_compressed, is_inf, exec_str


def _default_manifest_gvk_for_kind(kind: str) -> tuple[str, str]:
    if kind in ("JobSet", "LeaderWorkerSet", "RayJob", "RayCluster"):
        return ("jobset.x-k8s.io/v1alpha2", "JobSet")
    if kind == "Job":
        return ("batch/v1", "Job")
    if kind == "Deployment":
        return ("apps/v1", "Deployment")
    return ("v1", "Pod")


def _extract_deployment_template_hash(manifest: dict[str, Any]) -> str:
    spec = manifest.get("spec") or {}
    tpl = spec.get("template") or {}
    t_meta = tpl.get("metadata") or {}
    t_ann = t_meta.get("annotations") or {}
    return str(t_ann.get("kueue-optimizer.gke.io/template-hash") or "")


def _deployment_spec_digest(manifest: dict[str, Any]) -> str:
    meta = manifest.get("metadata") or {}
    labels = {
        str(k): str(v)
        for k, v in (meta.get("labels") or {}).items()
        if str(k) != "kueue-optimizer.gke.io/testrunner"
    }
    anns = {
        str(k): str(v)
        for k, v in (meta.get("annotations") or {}).items()
        if not str(k).startswith("deployment.kubernetes.io/")
        and str(k)
        not in (
            "kueue-optimizer.gke.io/pod-execution-time-seconds",
            "kueue-optimizer.gke.io/real-duration-sec",
            "kueue-optimizer.gke.io/compressed-duration-sec",
        )
    }
    return json.dumps(
        {
            "spec": manifest.get("spec") or {},
            "labels": labels,
            "annotations": anns,
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def _classify_deployment_spec_update(
    prev_manifest: dict[str, Any],
    new_manifest: dict[str, Any],
    explicit_types: Any = None,
) -> tuple[str, ...]:
    prev_spec = prev_manifest.get("spec") or {}
    new_spec = new_manifest.get("spec") or {}
    prev_rep = int(prev_spec["replicas"]) if prev_spec.get("replicas") is not None else 1
    new_rep = int(new_spec["replicas"]) if new_spec.get("replicas") is not None else 1
    prev_paused = bool(prev_spec.get("paused", False))
    new_paused = bool(new_spec.get("paused", False))
    tpl_changed = (prev_spec.get("template") or {}) != (new_spec.get("template") or {})
    strat_changed = (prev_spec.get("strategy") or {}) != (new_spec.get("strategy") or {})

    inferred: list[str] = []
    if new_rep > prev_rep:
        inferred.append("ScaleUp")
    elif new_rep < prev_rep:
        inferred.append("ScaleDown")
    if tpl_changed:
        inferred.append("Upgrade")
    if not prev_paused and new_paused:
        inferred.append("Paused")
    elif prev_paused and not new_paused:
        inferred.append("Resumed")
    if strat_changed:
        inferred.append("StrategyChange")

    if isinstance(explicit_types, list):
        explicit_clean = [
            str(x)
            for x in explicit_types
            if str(x) and str(x) != "StateTransition"
        ]
        for inf in inferred:
            if inf not in explicit_clean:
                explicit_clean.append(inf)
        if explicit_clean:
            return tuple(explicit_clean)
    return tuple(inferred) if inferred else ("SpecUpdate",)


def _schedule_workflows(
    workflow_events: list[dict[str, Any]],
    workflow_event_epochs: list[float],
    known_parents: set[tuple[str, str, str]],
    exec_index: ExecutionTimeIndex,
    *,
    t0_epoch: float,
    local_t0_epoch: float | None = None,
    speedup: float,
    min_pod_duration_sec: float,
    default_exec_sec: float,
    pause_image_override: str | None,
    override_workload_namespace: str | None,
    interrupted_duration_multiplier: float | None = None,
    interrupted_duration_override: InterruptedDurationOverride | None = None,
    manage_jobs_without_queue_name: bool = False,
    preserve_multikueue: bool = False,
    is_multikueue_worker: bool = False,
) -> tuple[
    list[ScheduledWorkflowItem],
    list[ScheduledWorkflowUpdate],
    list[ScheduledWorkflowDeletion],
    list[_AdmittedInitialCandidate],
    list[tuple[str, str, str]],
    int,
    set[tuple[str, str]],
    dict[str, set[str]],
]:
    """Track workflow lifecycles (including Deployment updates, deletions, and re-creations) chronologically."""
    local_t0_anchor = local_t0_epoch if local_t0_epoch is not None else t0_epoch
    incarnations_by_key: dict[tuple[str, str, str], list[_WorkflowIncarnation]] = {}
    active_inc_by_key: dict[tuple[str, str, str], _WorkflowIncarnation] = {}
    not_admitted_pg_members: dict[tuple[str, str], set[str]] = {}
    pod_to_pg_name: dict[tuple[str, str], str] = {}
    skipped_child_count = 0
    seq = 0
    upd_seq = 0

    def _merge_mk_fields(
        inc_obj: _WorkflowIncarnation,
        assigned: str,
        origin: str,
        prebuilt: str,
        wl_n: str,
        origin_uid: str,
    ) -> None:
        if assigned and not inc_obj.assigned_cluster_name:
            inc_obj.assigned_cluster_name = assigned
        if origin and not inc_obj.multi_kueue_origin:
            inc_obj.multi_kueue_origin = origin
        if prebuilt and not inc_obj.prebuilt_workload_name:
            inc_obj.prebuilt_workload_name = prebuilt
        if wl_n and not inc_obj.scraped_workload_name:
            inc_obj.scraped_workload_name = wl_n
        if origin_uid and not inc_obj.multi_kueue_origin_uid:
            inc_obj.multi_kueue_origin_uid = origin_uid

    for idx_wf, ev in enumerate(workflow_events):
        ev_type = str(ev.get("eventType") or "")
        ev_ts_str = str(ev.get("timestamp") or "")
        ev_epoch = workflow_event_epochs[idx_wf]
        wl_state = str(ev.get("workloadState") or "")
        pl = ev.get("payload") or {}
        kind = str(pl.get("objectKind") or "")
        name = str(pl.get("name") or "")
        orig_ns = str(pl.get("namespace") or "default")
        ns = override_workload_namespace or orig_ns
        lq_name = str(pl.get("localQueueName") or "")
        raw_obj = dict(pl.get("object") or {})
        raw_meta = dict(raw_obj.get("metadata") or {})
        raw_meta.setdefault("name", name)
        raw_meta.setdefault("namespace", orig_ns)
        raw_obj["metadata"] = raw_meta
        ev_assigned, ev_mk_origin, ev_prebuilt, ev_scraped_wl, ev_mk_origin_uid = _extract_multikueue_workflow_fields(
            pl, raw_obj
        )

        raw_creation = pl.get("creationTime") or raw_meta.get("creationTimestamp")
        ev_creation_ep = (
            _parse_rfc3339_epoch_cached(str(raw_creation), False)
            if raw_creation is not None and str(raw_creation).strip()
            else None
        )

        is_child, parent_js = is_child_workflow_owned_by_tracked_parent(raw_obj, kind, ns, known_parents)
        if is_child:
            if ev_type == "New":
                skipped_child_count += 1
            continue

        pg_name = (
            _get_pod_meta_annotation_or_label(raw_meta, "kueue.x-k8s.io/pod-group-name")
            if kind == "Pod"
            else ""
        )

        if ev_type == "Deleted":
            if kind == "Pod":
                if not pg_name:
                    pg_name = pod_to_pg_name.pop((ns, name), "")
                else:
                    pod_to_pg_name.pop((ns, name), None)
            if pg_name:
                pg_ns_key = (ns, pg_name)
                if pg_ns_key in not_admitted_pg_members:
                    not_admitted_pg_members[pg_ns_key].discard(name)
                    if not not_admitted_pg_members[pg_ns_key]:
                        not_admitted_pg_members.pop(pg_ns_key, None)
                pg_key = (ns, "PodGroup", pg_name)
                cur_pg = active_inc_by_key.get(pg_key)
                if cur_pg is not None:
                    cur_pg.member_objs.pop(name, None)
                    if not cur_pg.member_objs:
                        cur_pg.deleted_epoch = ev_epoch
                        cur_pg.deleted_ts_str = ev_ts_str
                        active_inc_by_key.pop(pg_key, None)
                        continue
            base_key_del = (ns, kind, name)
            cur_del = active_inc_by_key.get(base_key_del)
            if cur_del is not None:
                _merge_mk_fields(cur_del, ev_assigned, ev_mk_origin, ev_prebuilt, ev_scraped_wl, ev_mk_origin_uid)
                cur_del.deleted_epoch = ev_epoch
                cur_del.deleted_ts_str = ev_ts_str
                active_inc_by_key.pop(base_key_del, None)
            continue

        # Infer workloadState if reading an older trace without workloadState field
        if not wl_state:
            suspend_val = (raw_obj.get("spec") or {}).get("suspend")
            wl_state = "NotAdmitted" if suspend_val is True else "Admitted"

        # Filter non-Kueue / system-namespace workflows that carry no queue, Kueue metadata, or execution-time record
        if not _has_kueue_queue_or_domain(raw_obj, lq_name) and not pg_name:
            info_chk = exec_index.lookup(
                orig_ns,
                kind,
                name,
                parent_jobset_name=parent_js,
                creation_epoch=ev_creation_ep,
            )
            if info_chk is None and (orig_ns in SYSTEM_NAMESPACES or not manage_jobs_without_queue_name):
                continue

        if pg_name:
            pod_to_pg_name[(ns, name)] = pg_name
            pg_ns_key = (ns, pg_name)
            if wl_state == "NotAdmitted":
                not_admitted_pg_members.setdefault(pg_ns_key, set()).add(name)
            pg_key = (ns, "PodGroup", pg_name)
            cur_pg = active_inc_by_key.get(pg_key)
            existing_pod_inc = active_inc_by_key.get((ns, kind, name))
            pod_already_not_admitted = (
                existing_pod_inc is not None and existing_pod_inc.first_seen_state == "NotAdmitted"
            )
            if (cur_pg is not None and cur_pg.first_seen_state != "NotAdmitted") or (
                cur_pg is None
                and wl_state != "NotAdmitted"
                and pg_ns_key not in not_admitted_pg_members
                and not pod_already_not_admitted
            ):
                if cur_pg is None:
                    pg_list = incarnations_by_key.setdefault(pg_key, [])
                    cur_pg = _WorkflowIncarnation(
                        inc_id=len(pg_list),
                        ns=ns,
                        orig_ns=orig_ns,
                        kind="PodGroup",
                        name=pg_name,
                        parent_js=None,
                        first_seen_epoch=ev_epoch,
                        first_seen_state=wl_state,
                        creation_epoch=ev_creation_ep,
                        raw_obj=raw_obj,
                        lq_name=lq_name,
                    )
                    pg_list.append(cur_pg)
                    active_inc_by_key[pg_key] = cur_pg
                cur_pg.raw_obj = raw_obj
                cur_pg.lq_name = lq_name or cur_pg.lq_name
                _merge_mk_fields(cur_pg, ev_assigned, ev_mk_origin, ev_prebuilt, ev_scraped_wl, ev_mk_origin_uid)
                cur_pg.member_objs[name] = raw_obj
                if wl_state == "NotAdmitted" and cur_pg.first_seen_state != "NotAdmitted":
                    if cur_pg.not_admitted_epoch is None or ev_epoch < cur_pg.not_admitted_epoch:
                        cur_pg.not_admitted_epoch = ev_epoch
                continue

        key = (ns, kind, name)
        cur_inc = active_inc_by_key.get(key)
        if cur_inc is not None and ev_type == "New":
            if (
                cur_inc.creation_epoch is not None
                and ev_creation_ep is not None
                and ev_creation_ep > cur_inc.creation_epoch + 0.5
            ):
                active_inc_by_key.pop(key, None)
                cur_inc = None

        if cur_inc is None:
            inc_list = incarnations_by_key.setdefault(key, [])
            init_rr: int | None = None
            if kind == "Deployment" and pl.get("readyReplicas") is not None:
                try:
                    init_rr = max(0, int(pl["readyReplicas"]))
                except (TypeError, ValueError):
                    init_rr = None
            cur_inc = _WorkflowIncarnation(
                inc_id=len(inc_list),
                ns=ns,
                orig_ns=orig_ns,
                kind=kind,
                name=name,
                parent_js=parent_js,
                first_seen_epoch=ev_epoch,
                first_seen_state=wl_state,
                creation_epoch=ev_creation_ep,
                raw_obj=raw_obj,
                lq_name=lq_name,
                ready_replicas=init_rr,
                assigned_cluster_name=ev_assigned,
                multi_kueue_origin=ev_mk_origin,
                multi_kueue_origin_uid=ev_mk_origin_uid,
                prebuilt_workload_name=ev_prebuilt,
                scraped_workload_name=ev_scraped_wl,
            )
            if kind == "Deployment":
                init_dep_doc = _prepare_deployment_manifest(
                    raw_obj,
                    lq_name=cur_inc.lq_name,
                    pause_image_override=pause_image_override,
                    override_workload_namespace=override_workload_namespace,
                    speedup=speedup,
                    min_pod_duration_sec=min_pod_duration_sec,
                    preserve_multikueue=preserve_multikueue,
                )
                cur_inc.last_prepared_manifest = init_dep_doc
                cur_inc.last_spec_digest = _deployment_spec_digest(init_dep_doc)
            inc_list.append(cur_inc)
            active_inc_by_key[key] = cur_inc
        else:
            if cur_inc.creation_epoch is None and ev_creation_ep is not None:
                cur_inc.creation_epoch = ev_creation_ep
            cur_inc.lq_name = lq_name or cur_inc.lq_name
            _merge_mk_fields(cur_inc, ev_assigned, ev_mk_origin, ev_prebuilt, ev_scraped_wl, ev_mk_origin_uid)
            if kind == "Deployment":
                upd_doc = _prepare_deployment_manifest(
                    raw_obj,
                    lq_name=cur_inc.lq_name,
                    pause_image_override=pause_image_override,
                    override_workload_namespace=override_workload_namespace,
                    speedup=speedup,
                    min_pod_duration_sec=min_pod_duration_sec,
                    preserve_multikueue=preserve_multikueue,
                )
                upd_digest = _deployment_spec_digest(upd_doc)
                if ev_epoch <= local_t0_anchor + 1e-6 and cur_inc.pending_not_admitted is None:
                    cur_inc.raw_obj = raw_obj
                    cur_inc.last_prepared_manifest = upd_doc
                    cur_inc.last_spec_digest = upd_digest
                    if pl.get("readyReplicas") is not None:
                        try:
                            cur_inc.ready_replicas = max(0, int(pl["readyReplicas"]))
                        except (TypeError, ValueError):
                            pass
                elif upd_digest != cur_inc.last_spec_digest:
                    upd_types = _classify_deployment_spec_update(
                        cur_inc.last_prepared_manifest,
                        upd_doc,
                        pl.get("updateTypes"),
                    )
                    cur_inc.last_prepared_manifest = upd_doc
                    cur_inc.last_spec_digest = upd_digest
                    upd_spec = upd_doc.get("spec") or {}
                    upd_rep = int(upd_spec["replicas"]) if upd_spec.get("replicas") is not None else 1
                    upd_paused = bool(upd_spec.get("paused", False))
                    upd_tpl_hash = str(pl.get("templateHash") or _extract_deployment_template_hash(upd_doc))
                    applied_upd_name = str((upd_doc.get("metadata") or {}).get("name") or name)
                    raw_upd_off = max(0.0, ev_epoch - t0_epoch)
                    wall_upd_off = raw_upd_off / speedup
                    cur_inc.updates.append(
                        ScheduledWorkflowUpdate(
                            target_wall_offset_sec=wall_upd_off,
                            seq=upd_seq,
                            raw_offset_sec=raw_upd_off,
                            raw_offset_from_t0_sec=raw_upd_off,
                            event_timestamp=ev_ts_str,
                            object_kind=kind,
                            name=name,
                            applied_name=applied_upd_name,
                            namespace=ns,
                            local_queue_name=cur_inc.lq_name,
                            incarnation_index=cur_inc.inc_id,
                            replicas=upd_rep,
                            paused=upd_paused,
                            template_hash=upd_tpl_hash,
                            update_types=upd_types,
                            manifest=upd_doc,
                        )
                    )
                    upd_seq += 1
            else:
                cur_inc.raw_obj = raw_obj

        if cur_inc.pending_not_admitted is not None:
            continue

        if wl_state == "NotAdmitted":
            trigger_reason = (
                "initial_not_admitted"
                if cur_inc.first_seen_state == "NotAdmitted"
                else "preempted_after_initial_admission"
            )
            # Defer duration lookup & manifest sanitization until the lifecycle pass so discarded
            # post-t0 MultiKueue worker remote copies and pre-t0-deleted incarnations skip that work.
            cur_inc.pending_not_admitted = _PendingNotAdmitted(
                ev_epoch=ev_epoch,
                ev_ts_str=ev_ts_str,
                raw_obj=raw_obj,
                lq_name=cur_inc.lq_name,
                creation_epoch=cur_inc.creation_epoch,
                trigger_reason=trigger_reason,
                pg_name=pg_name,
                seq=seq,
            )
            seq += 1

    all_scheduled_items: list[ScheduledWorkflowItem] = []
    scheduled_updates: list[ScheduledWorkflowUpdate] = []
    scheduled_deletions: list[ScheduledWorkflowDeletion] = []
    admitted_candidates: list[_AdmittedInitialCandidate] = []
    skipped_admitted: list[tuple[str, str, str]] = []
    suppressed_worker_mk_keys: set[tuple[str, str]] = set()
    suppressed_worker_mk_names_by_ns: dict[str, set[str]] = {}
    del_seq = 0

    for key, incs in incarnations_by_key.items():
        for inc in incs:
            # Drop any incarnation that was both created and deleted at or before local t0.
            if inc.deleted_epoch is not None and inc.deleted_epoch <= local_t0_anchor + 1e-6:
                continue

            info = exec_index.lookup(
                inc.orig_ns,
                inc.kind,
                inc.name,
                parent_jobset_name=inc.parent_js,
                creation_epoch=inc.creation_epoch,
                incarnation_index=inc.inc_id,
            )

            # On MultiKueue worker clusters, mirrored remote copies (`multiKueueOrigin`,
            # `prebuiltWorkloadName`, or `multiKueueOriginUID`) are dispatched and managed by the
            # management cluster during replay. Keep t0-admitted copies in `admitted_candidates` so
            # `_match_initial_links` can pair them with management, but never replay post-t0 arrivals,
            # updates, or deletions directly against the worker.
            is_worker_mk_copy = _is_worker_multikueue_copy(
                inc, info, is_multikueue_worker=is_multikueue_worker
            )
            if is_worker_mk_copy:
                if inc.first_seen_state != "NotAdmitted":
                    admitted_candidates.append(
                        _AdmittedInitialCandidate(
                            namespace=inc.ns,
                            orig_namespace=inc.orig_ns,
                            kind=inc.kind,
                            name=inc.name,
                            local_queue_name=inc.lq_name,
                            raw_obj=inc.raw_obj,
                            exec_info=info,
                            preempt_item=None,
                            from_workflows_json=True,
                            member_objs=list(inc.member_objs.values()),
                            first_seen_epoch=inc.first_seen_epoch,
                            creation_epoch=inc.creation_epoch,
                            deleted_epoch=inc.deleted_epoch,
                            deleted_ts_str=inc.deleted_ts_str,
                            incarnation_index=inc.inc_id,
                            ready_replicas=inc.ready_replicas,
                            assigned_cluster_name=inc.assigned_cluster_name,
                            multi_kueue_origin=inc.multi_kueue_origin,
                            multi_kueue_origin_uid=inc.multi_kueue_origin_uid,
                            prebuilt_workload_name=inc.prebuilt_workload_name,
                            scraped_workload_name=inc.scraped_workload_name,
                        )
                    )
                else:
                    suppressed_worker_mk_keys.add((inc.ns, inc.name))
                    suppressed_worker_mk_names_by_ns.setdefault(inc.ns, set()).add(inc.name)
                    if inc.scraped_workload_name:
                        suppressed_worker_mk_keys.add((inc.ns, inc.scraped_workload_name))
                    if inc.prebuilt_workload_name:
                        suppressed_worker_mk_keys.add((inc.ns, inc.prebuilt_workload_name))
                    if inc.pending_not_admitted and inc.pending_not_admitted.pg_name:
                        suppressed_worker_mk_keys.add((inc.ns, inc.pending_not_admitted.pg_name))
                        suppressed_worker_mk_names_by_ns.setdefault(inc.ns, set()).add(
                            inc.pending_not_admitted.pg_name
                        )
                    if info is not None:
                        if info.workload_name:
                            suppressed_worker_mk_keys.add((inc.ns, info.workload_name))
                        if info.owner_name:
                            suppressed_worker_mk_keys.add((inc.ns, info.owner_name))
                            suppressed_worker_mk_names_by_ns.setdefault(inc.ns, set()).add(info.owner_name)
                continue

            if inc.pending_not_admitted is not None:
                pna = inc.pending_not_admitted
                raw_dur, found_in_idx, has_explicit_pod_ann = _resolve_workflow_exec_duration(
                    pna.raw_obj,
                    exec_index,
                    orig_namespace=inc.orig_ns,
                    kind=inc.kind,
                    name=inc.name,
                    default_exec_sec=default_exec_sec,
                    interrupted_duration_multiplier=interrupted_duration_multiplier,
                    interrupted_duration_override=interrupted_duration_override,
                    creation_epoch=pna.creation_epoch,
                    incarnation_index=inc.inc_id,
                    parent_jobset_name=inc.parent_js,
                    pg_name=pna.pg_name,
                )
                raw_off = max(0.0, pna.ev_epoch - t0_epoch)
                eff_creation_ep = pna.creation_epoch if pna.creation_epoch is not None else pna.ev_epoch
                inc.scheduled_item = _build_scheduled_workflow_item(
                    raw_obj=pna.raw_obj,
                    kind=inc.kind,
                    name=inc.name,
                    namespace=inc.ns,
                    local_queue_name=pna.lq_name,
                    workload_state="NotAdmitted",
                    trigger_reason=pna.trigger_reason,
                    event_timestamp=pna.ev_ts_str,
                    raw_offset_sec=raw_off,
                    raw_offset_from_t0_sec=raw_off,
                    seq=pna.seq,
                    raw_duration_sec=raw_dur,
                    indexed_from_execution_time=found_in_idx,
                    creation_epoch=eff_creation_ep,
                    incarnation_index=inc.inc_id,
                    has_explicit_pod_exec_annotation=has_explicit_pod_ann,
                    speedup=speedup,
                    min_pod_duration_sec=min_pod_duration_sec,
                    pause_image_override=pause_image_override,
                    override_workload_namespace=override_workload_namespace,
                    preserve_multikueue=preserve_multikueue,
                    scale_by_waves=bool(found_in_idx or not has_explicit_pod_ann),
                )

            if inc.updates:
                scheduled_updates.extend(inc.updates)

            # Check if a workload first seen Admitted was recorded as preempted/interrupted in execution-time.json
            # even if workflows.json lacked a separate Update(NotAdmitted) event.
            # Deployments running at t0 are bootstrapped as real apps/v1 Deployments, so ReplicaSet handles pod replacement.
            preempt_from_exec_index = False
            if inc.scheduled_item is None and inc.first_seen_state != "NotAdmitted" and inc.kind not in ("PodGroup", "Deployment"):
                cand_int_epochs = (
                    sorted((*info.preempted_epochs, *info.requeueable_interrupted_epochs))
                    if info
                    else []
                )
                if info and cand_int_epochs:
                    preempt_epoch = cand_int_epochs[0]
                    preempt_from_exec_index = True
                    existing_pod_ann = _extract_existing_pod_exec_seconds(inc.raw_obj)
                    has_explicit_pod_ann = existing_pod_ann is not None
                    fallback_dur = existing_pod_ann or default_exec_sec
                    wf_true_dur, wf_mult = _extract_workflow_true_duration_and_multiplier(inc.raw_obj)
                    raw_dur = info.resolved_duration_sec(
                        default_sec=fallback_dur,
                        interrupted_duration_multiplier=interrupted_duration_multiplier,
                        interrupted_duration_override=interrupted_duration_override,
                        workflow_true_duration_sec=wf_true_dur,
                        workflow_missing_multiplier=wf_mult,
                    )
                    raw_off = max(0.0, preempt_epoch - t0_epoch)
                    preempt_iso = datetime.fromtimestamp(preempt_epoch, tz=timezone.utc).strftime(
                        "%Y-%m-%dT%H:%M:%S.%fZ"
                    )
                    eff_creation_ep = inc.creation_epoch if inc.creation_epoch is not None else inc.first_seen_epoch
                    inc.scheduled_item = _build_scheduled_workflow_item(
                        raw_obj=inc.raw_obj,
                        kind=inc.kind,
                        name=inc.name,
                        namespace=inc.ns,
                        local_queue_name=inc.lq_name,
                        workload_state="NotAdmitted",
                        trigger_reason="preempted_after_initial_admission",
                        event_timestamp=preempt_iso,
                        raw_offset_sec=raw_off,
                        raw_offset_from_t0_sec=raw_off,
                        seq=seq,
                        raw_duration_sec=raw_dur,
                        indexed_from_execution_time=True,
                        creation_epoch=eff_creation_ep,
                        incarnation_index=inc.inc_id,
                        has_explicit_pod_exec_annotation=has_explicit_pod_ann,
                        speedup=speedup,
                        min_pod_duration_sec=min_pod_duration_sec,
                        pause_image_override=pause_image_override,
                        override_workload_namespace=override_workload_namespace,
                        preserve_multikueue=preserve_multikueue,
                        scale_by_waves=True,
                    )
                    seq += 1

            if inc.scheduled_item is not None:
                all_scheduled_items.append(inc.scheduled_item)
            else:
                skipped_admitted.append(key)

            if inc.first_seen_state != "NotAdmitted":
                admitted_candidates.append(
                    _AdmittedInitialCandidate(
                        namespace=inc.ns,
                        orig_namespace=inc.orig_ns,
                        kind=inc.kind,
                        name=inc.name,
                        local_queue_name=inc.lq_name,
                        raw_obj=inc.raw_obj,
                        exec_info=info,
                        preempt_item=inc.scheduled_item,
                        from_workflows_json=True,
                        member_objs=list(inc.member_objs.values()),
                        first_seen_epoch=inc.first_seen_epoch,
                        creation_epoch=inc.creation_epoch,
                        deleted_epoch=inc.deleted_epoch,
                        deleted_ts_str=inc.deleted_ts_str,
                        incarnation_index=inc.inc_id,
                        ready_replicas=inc.ready_replicas,
                        assigned_cluster_name=inc.assigned_cluster_name,
                        multi_kueue_origin=inc.multi_kueue_origin,
                        multi_kueue_origin_uid=inc.multi_kueue_origin_uid,
                        prebuilt_workload_name=inc.prebuilt_workload_name,
                        scraped_workload_name=inc.scraped_workload_name,
                        preempt_item_from_exec_index=preempt_from_exec_index,
                        not_admitted_epoch=inc.not_admitted_epoch,
                    )
                )

            has_later_incarnation = (inc.inc_id + 1) < len(incs)
            eff_del_epoch = inc.deleted_epoch
            eff_del_ts_str = inc.deleted_ts_str
            if eff_del_epoch is None and has_later_incarnation:
                next_ep = incs[inc.inc_id + 1].first_seen_epoch
                eff_del_epoch = max(local_t0_anchor + 0.01, next_ep - 0.05)
                eff_del_ts_str = datetime.fromtimestamp(eff_del_epoch, tz=timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%S.%fZ"
                )

            if eff_del_epoch is not None and eff_del_epoch > local_t0_anchor + 1e-6:
                completed_cleanly = bool(
                    info is not None
                    and info.full_duration_sec is not None
                    and info.full_duration_sec > 0
                    and not any(r == "Deleted" for r in info.interruption_reasons)
                    and (info.full_end_epoch is None or info.full_end_epoch <= eff_del_epoch + 1.0)
                )
                # Replay workflow deletions when the workflow was cancelled/killed before completing OR
                # when a subsequent incarnation with the same (namespace, kind, name) is created later.
                # Normal TTL garbage-collection after clean completion (with no re-creation) is skipped so
                # chamber timing differences never prematurely kill a job that completed in the source cluster.
                if (not completed_cleanly) or has_later_incarnation:
                    if inc.scheduled_item is not None:
                        m_api = str(inc.scheduled_item.manifest.get("apiVersion") or "")
                        m_kind = str(inc.scheduled_item.manifest.get("kind") or "")
                        applied_name = str(
                            (inc.scheduled_item.manifest.get("metadata") or {}).get("name") or inc.name
                        )
                    else:
                        m_api, m_kind = _default_manifest_gvk_for_kind(inc.kind)
                        tmp_doc, _ = _inject_pod_execution_time_and_sanitize_workflow(
                            raw_obj=inc.raw_obj,
                            exec_str="1",
                            raw_duration_sec=1.0,
                            compressed_duration_sec=1.0,
                            pause_image_override=pause_image_override,
                            override_namespace=override_workload_namespace,
                            speedup=speedup,
                            preserve_multikueue=preserve_multikueue,
                            local_queue_name=inc.lq_name,
                        ) if inc.raw_obj and inc.kind != "PodGroup" else ({}, 1)
                        if tmp_doc:
                            m_api = str(tmp_doc.get("apiVersion") or m_api)
                            m_kind = str(tmp_doc.get("kind") or m_kind)
                            applied_name = str((tmp_doc.get("metadata") or {}).get("name") or inc.name)
                        else:
                            applied_name = inc.name
                    raw_del_off = max(0.0, eff_del_epoch - t0_epoch)
                    wall_del_off = raw_del_off / speedup
                    scheduled_deletions.append(
                        ScheduledWorkflowDeletion(
                            target_wall_offset_sec=wall_del_off,
                            seq=del_seq,
                            raw_offset_sec=raw_del_off,
                            raw_offset_from_t0_sec=raw_del_off,
                            event_timestamp=eff_del_ts_str,
                            object_kind=inc.kind,
                            manifest_kind=m_kind,
                            manifest_api_version=m_api,
                            name=inc.name,
                            applied_name=applied_name,
                            namespace=inc.ns,
                            delete_reason="before_recreate" if (completed_cleanly and has_later_incarnation) else "cancelled",
                            incarnation_index=inc.inc_id,
                            has_later_incarnation=has_later_incarnation,
                        )
                    )
                    del_seq += 1

    scheduled_workflows = list(all_scheduled_items)
    _sort_scheduled_workflows(scheduled_workflows)
    scheduled_updates.sort(key=lambda u: (u.target_wall_offset_sec, u.seq))
    scheduled_deletions.sort(key=lambda d: (d.target_wall_offset_sec, d.seq))
    return (
        scheduled_workflows,
        scheduled_updates,
        scheduled_deletions,
        admitted_candidates,
        skipped_admitted,
        skipped_child_count,
        suppressed_worker_mk_keys,
        suppressed_worker_mk_names_by_ns,
    )


def _parse_infra_resources(
    infra_events: list[dict[str, Any]],
    infra_event_epochs: list[float],
    inf_file: Path,
    *,
    t0_epoch: float,
    initial_window_sec: float,
    speedup: float,
    override_workload_namespace: str | None,
    override_queueing_strategy: str | None,
    override_cq_fair_sharing_preemption: bool,
    preserve_multikueue: bool = False,
    initial_window_anchor_epoch: float | None = None,
    is_multikueue_worker: bool = False,
    infra_pods_namespace: str = DEFAULT_INFRA_PODS_NAMESPACE,
    admission_check_policy: ExtensionAdmissionCheckPolicy | None = None,
) -> _ParsedInfra:
    """Validate and parse infra.json into t0 state, post-t0 infra/queue/pod events, and raw Pod events."""
    nodes_by_name: dict[str, dict[str, Any]] = {}
    node_idx_by_name: dict[str, int] = {}
    scheduled_infra_events: list[ScheduledInfraEvent] = []
    infra_seq = 0
    namespaces_by_name: dict[str, dict[str, Any]] = {}
    runtime_classes_by_name: dict[str, dict[str, Any]] = {}
    k8s_priority_classes_by_name: dict[str, dict[str, Any]] = {}
    topologies_by_name: dict[str, dict[str, Any]] = {}
    flavors_by_name: dict[str, dict[str, Any]] = {}
    cohorts_by_name: dict[str, dict[str, Any]] = {}
    priority_classes_by_name: dict[str, dict[str, Any]] = {}
    cqs_by_name: dict[str, dict[str, Any]] = {}
    lqs_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    admission_checks_by_name: dict[str, dict[str, Any]] = {}
    multikueue_configs_by_name: dict[str, dict[str, Any]] = {}
    multikueue_clusters_by_name: dict[str, dict[str, Any]] = {}
    multikueue_ac_names: set[str] = set()
    preserved_ext_ac_names: set[str] = set()
    ext_policy = admission_check_policy or ExtensionAdmissionCheckPolicy()
    post_t0_cq_names: set[str] = set()
    post_t0_lq_keys: set[tuple[str, str]] = set()
    pod_new_events: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
    pod_delete_epochs: dict[tuple[str, str], float] = {}
    pod_incarnations_mut: list[list[Any]] = []
    active_pod_inc_by_key: dict[tuple[str, str], list[Any]] = {}
    pod_update_history: dict[tuple[str, str, float], list[tuple[float, dict[str, Any]]]] = {}
    kueue_configuration: KueueScenarioConfiguration | None = None
    window_anchor = float(initial_window_anchor_epoch) if initial_window_anchor_epoch is not None else t0_epoch
    keep_mk_crs = preserve_multikueue and not is_multikueue_worker
    preserve_cq_checks_pass1 = keep_mk_crs or ext_policy.is_active
    simple_cluster_scoped_maps: dict[str, dict[str, dict[str, Any]]] = {
        "RuntimeClass": runtime_classes_by_name,
        "Topology": topologies_by_name,
        "ResourceFlavor": flavors_by_name,
        "Cohort": cohorts_by_name,
        "WorkloadPriorityClass": priority_classes_by_name,
    }

    def _enqueue_post_t0_infra(
        ev_epoch_val: float,
        ev_ts_val: str,
        ev_type_val: str,
        obj_kind_val: str,
        obj_name_val: str,
        obj_ns_val: str = "",
        doc_val: dict[str, Any] | None = None,
        ready_st: str | None = None,
        not_ready: bool = False,
        no_exec: bool = False,
        explicit_cap: bool = False,
        explicit_labels: bool = True,
    ) -> None:
        nonlocal infra_seq
        raw_off = max(0.0, ev_epoch_val - t0_epoch)
        wall_off = raw_off / max(1e-6, speedup)
        scheduled_infra_events.append(
            ScheduledInfraEvent(
                target_wall_offset_sec=wall_off,
                seq=infra_seq,
                raw_offset_sec=raw_off,
                raw_offset_from_t0_sec=raw_off,
                event_timestamp=ev_ts_val,
                event_type=ev_type_val,
                object_kind=obj_kind_val,
                name=obj_name_val,
                namespace=obj_ns_val,
                ready_status=ready_st,
                is_not_ready=not_ready,
                has_no_execute_taint=no_exec,
                manifest=doc_val or {},
                has_explicit_capacity=explicit_cap,
                has_explicit_labels=explicit_labels,
            )
        )
        infra_seq += 1

    for idx_inf, ev in enumerate(infra_events):
        ev_type = str(ev.get("eventType") or "")
        if ev_type not in CONTRACT_EVENT_TYPES:
            raise ValueError(
                f"{inf_file} event #{idx_inf}: disallowed infra eventType {ev_type!r}; "
                f"allowed: {sorted(CONTRACT_EVENT_TYPES)}."
            )
        ev_epoch = infra_event_epochs[idx_inf]
        ev_ts_str = str(ev.get("timestamp") or "")
        in_initial_window = ev_epoch <= (window_anchor + initial_window_sec + 1e-6)
        pl = ev.get("payload")
        if not isinstance(pl, dict):
            raise ValueError(f"{inf_file} event #{idx_inf}: missing or non-object 'payload'.")
        api_ver = str(pl.get("apiVersion") or "")
        kind = str(pl.get("kind") or "")
        if (api_ver, kind) not in ALLOWED_INFRA_GVKS:
            raise ValueError(
                f"{inf_file} event #{idx_inf}: disallowed infra (apiVersion, kind)=({api_ver!r}, {kind!r}); "
                f"allowed: {sorted(ALLOWED_INFRA_GVKS)}."
            )

        if kind == "Node":
            n_name = validate_dns_subdomain(
                (pl.get("metadata") or {}).get("name"), f"{inf_file} event #{idx_inf} Node metadata.name"
            )
            if n_name not in node_idx_by_name:
                node_idx_by_name[n_name] = len(node_idx_by_name)
            n_idx = node_idx_by_name[n_name]
            if in_initial_window:
                if ev_type == "Deleted":
                    nodes_by_name.pop(n_name, None)
                else:
                    nodes_by_name[n_name] = _prepare_node_manifest(pl, n_idx)
            else:
                ready_st = extract_node_ready_status(pl)
                not_ready, no_exec = is_node_payload_unhealthy(pl)
                prep_node = _prepare_node_manifest(pl, n_idx) if ev_type != "Deleted" else {}
                raw_st = pl.get("status") if isinstance(pl.get("status"), dict) else {}
                explicit_cap = ev_type != "Deleted" and bool(raw_st.get("allocatable") or raw_st.get("capacity"))
                raw_n_meta = pl.get("metadata") if isinstance(pl.get("metadata"), dict) else {}
                explicit_labels = ev_type != "Deleted" and isinstance(raw_n_meta.get("labels"), dict)
                _enqueue_post_t0_infra(
                    ev_epoch,
                    ev_ts_str,
                    ev_type,
                    "Node",
                    n_name,
                    doc_val=prep_node,
                    ready_st=ready_st,
                    not_ready=not_ready,
                    no_exec=no_exec,
                    explicit_cap=explicit_cap,
                    explicit_labels=explicit_labels,
                )

        elif kind == "Namespace":
            ns_name = validate_dns_label(
                (pl.get("metadata") or {}).get("name"), f"{inf_file} event #{idx_inf} Namespace metadata.name"
            )
            if ns_name not in SYSTEM_NAMESPACES:
                if in_initial_window:
                    if ev_type == "Deleted":
                        namespaces_by_name.pop(ns_name, None)
                    else:
                        namespaces_by_name[ns_name] = _prepare_kueue_or_ns_doc(pl)
                else:
                    doc = _prepare_kueue_or_ns_doc(pl) if ev_type != "Deleted" else {}
                    _enqueue_post_t0_infra(ev_epoch, ev_ts_str, ev_type, "Namespace", ns_name, doc_val=doc)

        elif kind == "PriorityClass":
            pc_k8s_name = validate_dns_subdomain(
                (pl.get("metadata") or {}).get("name"), f"{inf_file} event #{idx_inf} PriorityClass metadata.name"
            )
            if pc_k8s_name not in ("system-cluster-critical", "system-node-critical"):
                if in_initial_window:
                    if ev_type == "Deleted":
                        k8s_priority_classes_by_name.pop(pc_k8s_name, None)
                    else:
                        k8s_priority_classes_by_name[pc_k8s_name] = _prepare_kueue_or_ns_doc(pl)
                else:
                    doc = _prepare_kueue_or_ns_doc(pl) if ev_type != "Deleted" else {}
                    _enqueue_post_t0_infra(ev_epoch, ev_ts_str, ev_type, "PriorityClass", pc_k8s_name, doc_val=doc)

        elif kind == "Configuration":
            if in_initial_window:
                if ev_type == "Deleted":
                    kueue_configuration = None
                else:
                    kueue_configuration = parse_kueue_configuration_payload(
                        pl,
                        source_desc=f"{inf_file} event #{idx_inf} Configuration",
                    )
            elif ev_type != "Deleted":
                # Validate post-t0 Configuration events without wiping or overwriting the t0 deploy config.
                parsed_late_cfg = parse_kueue_configuration_payload(
                    pl,
                    source_desc=f"{inf_file} event #{idx_inf} Configuration",
                )
                if kueue_configuration is None:
                    kueue_configuration = parsed_late_cfg

        elif kind in simple_cluster_scoped_maps:
            obj_name = validate_dns_subdomain(
                (pl.get("metadata") or {}).get("name"), f"{inf_file} event #{idx_inf} {kind} metadata.name"
            )
            target_simple = simple_cluster_scoped_maps[kind]
            if in_initial_window:
                if ev_type == "Deleted":
                    target_simple.pop(obj_name, None)
                else:
                    target_simple[obj_name] = _prepare_kueue_or_ns_doc(pl)
            else:
                doc = _prepare_kueue_or_ns_doc(pl) if ev_type != "Deleted" else {}
                _enqueue_post_t0_infra(ev_epoch, ev_ts_str, ev_type, kind, obj_name, doc_val=doc)

        elif kind == "ClusterQueue":
            cq_name = validate_dns_subdomain(
                (pl.get("metadata") or {}).get("name"), f"{inf_file} event #{idx_inf} ClusterQueue metadata.name"
            )
            if in_initial_window:
                if ev_type == "Deleted":
                    cqs_by_name.pop(cq_name, None)
                else:
                    cqs_by_name[cq_name] = _prepare_kueue_or_ns_doc(
                        pl,
                        override_queueing_strategy=override_queueing_strategy,
                        override_cq_fair_sharing_preemption=override_cq_fair_sharing_preemption,
                        preserve_multikueue=preserve_cq_checks_pass1,
                    )
            else:
                post_t0_cq_names.add(cq_name)
                doc = (
                    _prepare_kueue_or_ns_doc(
                        pl,
                        override_queueing_strategy=override_queueing_strategy,
                        override_cq_fair_sharing_preemption=override_cq_fair_sharing_preemption,
                        preserve_multikueue=preserve_cq_checks_pass1,
                    )
                    if ev_type != "Deleted"
                    else {}
                )
                _enqueue_post_t0_infra(ev_epoch, ev_ts_str, ev_type, "ClusterQueue", cq_name, doc_val=doc)

        elif kind == "LocalQueue":
            meta = pl.get("metadata") or {}
            lq_name = validate_dns_subdomain(meta.get("name"), f"{inf_file} event #{idx_inf} LocalQueue metadata.name")
            raw_lq_ns = validate_dns_label(
                meta.get("namespace") or "default", f"{inf_file} event #{idx_inf} LocalQueue metadata.namespace"
            )
            lq_ns = override_workload_namespace or raw_lq_ns
            if in_initial_window:
                if ev_type == "Deleted":
                    lqs_by_key.pop((lq_ns, lq_name), None)
                else:
                    lqs_by_key[(lq_ns, lq_name)] = _prepare_kueue_or_ns_doc(
                        pl, override_namespace=override_workload_namespace
                    )
            else:
                post_t0_lq_keys.add((lq_ns, lq_name))
                doc = (
                    _prepare_kueue_or_ns_doc(pl, override_namespace=override_workload_namespace)
                    if ev_type != "Deleted"
                    else {}
                )
                _enqueue_post_t0_infra(
                    ev_epoch, ev_ts_str, ev_type, "LocalQueue", lq_name, obj_ns_val=lq_ns, doc_val=doc
                )

        elif kind in ("AdmissionCheck", "MultiKueueConfig", "MultiKueueCluster"):
            if kind == "AdmissionCheck" and (keep_mk_crs or ext_policy.is_active):
                ac_name = validate_dns_subdomain(
                    (pl.get("metadata") or {}).get("name"), f"{inf_file} event #{idx_inf} {kind} metadata.name"
                )
                ctrl_name = str(((pl.get("spec") or {}).get("controllerName")) or "").strip()
                is_mk_ac = keep_mk_crs and (
                    ctrl_name == MULTIKUEUE_CONTROLLER_NAME if ev_type != "Deleted" else ac_name in multikueue_ac_names
                )
                is_ext_ac = (
                    (
                        ctrl_name in ext_policy.preserve_controllers
                        or ac_name in ext_policy.preserve_names
                    )
                    if ev_type != "Deleted"
                    else ac_name in preserved_ext_ac_names
                )
                if not (is_mk_ac or is_ext_ac):
                    continue
                if ev_type != "Deleted":
                    if is_mk_ac:
                        multikueue_ac_names.add(ac_name)
                    if is_ext_ac:
                        preserved_ext_ac_names.add(ac_name)
                if in_initial_window:
                    if ev_type == "Deleted":
                        admission_checks_by_name.pop(ac_name, None)
                        multikueue_ac_names.discard(ac_name)
                        preserved_ext_ac_names.discard(ac_name)
                    else:
                        admission_checks_by_name[ac_name] = _prepare_kueue_or_ns_doc(pl, preserve_multikueue=True)
                else:
                    doc = _prepare_kueue_or_ns_doc(pl, preserve_multikueue=True) if ev_type != "Deleted" else {}
                    _enqueue_post_t0_infra(ev_epoch, ev_ts_str, ev_type, kind, ac_name, doc_val=doc)
            elif kind in ("MultiKueueConfig", "MultiKueueCluster") and keep_mk_crs:
                mk_name = validate_dns_subdomain(
                    (pl.get("metadata") or {}).get("name"), f"{inf_file} event #{idx_inf} {kind} metadata.name"
                )
                target_map = multikueue_configs_by_name if kind == "MultiKueueConfig" else multikueue_clusters_by_name
                if in_initial_window:
                    if ev_type == "Deleted":
                        target_map.pop(mk_name, None)
                    else:
                        target_map[mk_name] = _prepare_kueue_or_ns_doc(pl, preserve_multikueue=True)
                else:
                    doc = _prepare_kueue_or_ns_doc(pl, preserve_multikueue=True) if ev_type != "Deleted" else {}
                    _enqueue_post_t0_infra(ev_epoch, ev_ts_str, ev_type, kind, mk_name, doc_val=doc)

        elif kind == "Pod":
            p_meta = pl.get("metadata") or {}
            p_name = validate_dns_subdomain(pl.get("name") or p_meta.get("name"), f"{inf_file} event #{idx_inf} Pod name")
            raw_p_ns = validate_dns_label(
                pl.get("namespace") or p_meta.get("namespace") or "default",
                f"{inf_file} event #{idx_inf} Pod namespace",
            )
            if pl.get("placement"):
                validate_dns_subdomain(pl.get("placement"), f"{inf_file} event #{idx_inf} Pod placement")
            sched_ts = _parse_optional_event_epoch(pl.get("schedulingTime"), inf_file, idx_inf, "Pod schedulingTime")
            _parse_optional_event_epoch(pl.get("firstNoticeTime"), inf_file, idx_inf, "Pod firstNoticeTime")
            del_ts = _parse_optional_event_epoch(pl.get("deletionTime"), inf_file, idx_inf, "Pod deletionTime")
            raw_agg = pl.get("aggregatedPodCount")
            is_aggregated_pod = (
                isinstance(raw_agg, (int, float))
                and not isinstance(raw_agg, bool)
                and int(raw_agg) > 0
            )
            preserve_raw_pod_ns = (
                is_aggregated_pod
                or raw_p_ns in CORE_SYSTEM_NAMESPACES
                or raw_p_ns == infra_pods_namespace
                or raw_p_ns == DEFAULT_INFRA_PODS_NAMESPACE
            )
            p_ns = raw_p_ns if preserve_raw_pod_ns else (override_workload_namespace or raw_p_ns)
            p_key = (p_ns, p_name)
            if ev_type == "New":
                if p_key not in pod_new_events:
                    pod_new_events[p_key] = (ev_epoch, pl)
                cur_pod_inc = active_pod_inc_by_key.get(p_key)
                if cur_pod_inc is not None:
                    prev_sched_ts = cur_pod_inc[5]
                    if prev_sched_ts is not None and sched_ts is not None and sched_ts > prev_sched_ts + 0.5:
                        cur_pod_inc[4] = ev_epoch
                        cur_pod_inc = None
                if cur_pod_inc is None:
                    new_pod_inc: list[Any] = [p_ns, p_name, ev_epoch, pl, None, sched_ts]
                    pod_incarnations_mut.append(new_pod_inc)
                    active_pod_inc_by_key[p_key] = new_pod_inc
            elif ev_type == "Update":
                cur_pod_inc = active_pod_inc_by_key.get(p_key)
                if cur_pod_inc is not None:
                    pod_update_history.setdefault((p_ns, p_name, float(cur_pod_inc[2])), []).append(
                        (ev_epoch, pl)
                    )
                else:
                    if p_key not in pod_new_events:
                        pod_new_events[p_key] = (ev_epoch, pl)
                    new_pod_inc = [p_ns, p_name, ev_epoch, pl, None, sched_ts]
                    pod_incarnations_mut.append(new_pod_inc)
                    active_pod_inc_by_key[p_key] = new_pod_inc
            elif ev_type == "Deleted":
                eff_del_ts = del_ts if del_ts is not None else ev_epoch
                if p_key not in pod_delete_epochs:
                    pod_delete_epochs[p_key] = eff_del_ts
                cur_pod_inc = active_pod_inc_by_key.pop(p_key, None)
                if cur_pod_inc is not None:
                    cur_pod_inc[4] = eff_del_ts

    if keep_mk_crs or ext_policy.is_active:
        allowed_ac_names = (
            set(multikueue_ac_names)
            | set(preserved_ext_ac_names)
            | set(ext_policy.attached_check_names)
            | set(ext_policy.preserved_defined_check_names)
        )
        # Filter ClusterQueue AdmissionCheck references to only active MultiKueue / extension checks so
        # unbacked checks from the scraped cluster do not block bootstrap/admission.
        for cq_doc in cqs_by_name.values():
            _filter_cq_admission_checks(cq_doc, allowed_ac_names)
            if ext_policy.attach_rules:
                attach_cq_admission_checks(cq_doc, ext_policy.attach_rules)
        for ie in scheduled_infra_events:
            if ie.object_kind == "ClusterQueue" and ie.manifest:
                _filter_cq_admission_checks(ie.manifest, allowed_ac_names)
                if ext_policy.attach_rules:
                    attach_cq_admission_checks(ie.manifest, ext_policy.attach_rules)

    scheduled_infra_events.sort(key=lambda item: (item.target_wall_offset_sec, item.seq))
    pod_incarnations: list[tuple[str, str, float, dict[str, Any], float | None]] = [
        (inc[0], inc[1], inc[2], inc[3], inc[4]) for inc in pod_incarnations_mut
    ]
    return _ParsedInfra(
        nodes_by_name=nodes_by_name,
        namespaces_by_name=namespaces_by_name,
        runtime_classes_by_name=runtime_classes_by_name,
        k8s_priority_classes_by_name=k8s_priority_classes_by_name,
        topologies_by_name=topologies_by_name,
        flavors_by_name=flavors_by_name,
        cohorts_by_name=cohorts_by_name,
        priority_classes_by_name=priority_classes_by_name,
        cqs_by_name=cqs_by_name,
        lqs_by_key=lqs_by_key,
        post_t0_cq_names=post_t0_cq_names,
        post_t0_lq_keys=post_t0_lq_keys,
        pod_new_events=pod_new_events,
        pod_delete_epochs=pod_delete_epochs,
        pod_incarnations=pod_incarnations,
        scheduled_infra_events=scheduled_infra_events,
        kueue_configuration=kueue_configuration,
        admission_checks_by_name=admission_checks_by_name,
        multikueue_configs_by_name=multikueue_configs_by_name,
        multikueue_clusters_by_name=multikueue_clusters_by_name,
        pod_update_history=pod_update_history,
    )


def _extract_pod_resource_requests(pl: dict[str, Any]) -> dict[str, str]:
    """Extract non-ephemeral pod resource requests without inventing default CPU/memory for BestEffort pods."""
    raw = pl.get("resourceRequest")
    if not isinstance(raw, dict):
        return {}
    return {str(rk): str(rv) for rk, rv in raw.items() if rk != "ephemeral-storage"}


def _allocate_k8s_name(
    raw_name: str,
    used_names: set[str],
    *,
    prefix: str = "p",
    allow_dots: bool = True,
) -> str:
    """Sanitize and deduplicate a Kubernetes object name to <= 63 chars starting with an ASCII letter.

    Mutates `used_names` in place by adding the returned name.
    """
    valid_re = DNS_SUBDOMAIN_RE if allow_dots else DNS_LABEL_RE
    if (
        raw_name
        and len(raw_name) <= MAX_K8S_NAME_LEN
        and raw_name[0].isascii()
        and raw_name[0].isalpha()
        and valid_re.fullmatch(raw_name)
    ):
        base_k8s_name = raw_name
    else:
        sanitized = sanitize_k8s_name(raw_name, max_len=MAX_K8S_NAME_LEN)
        if not (sanitized[0].isascii() and sanitized[0].isalpha()):
            pfx = f"{prefix}-"
            sanitized = f"{pfx}{sanitize_k8s_name(sanitized, max_len=MAX_K8S_NAME_LEN - len(pfx))}"
        base_k8s_name = sanitized

    k8s_name = base_k8s_name
    dedup = 1
    while k8s_name in used_names:
        suf = f"-{dedup}"
        trunc = base_k8s_name[: MAX_K8S_NAME_LEN - len(suf)].rstrip("-.")
        if not trunc or not (trunc[0].isascii() and trunc[0].isalpha()):
            pfx = f"{prefix}-"
            trunc = f"{pfx}{sanitize_k8s_name(base_k8s_name, max_len=MAX_K8S_NAME_LEN - len(pfx) - len(suf))}"
        k8s_name = f"{trunc}{suf}"
        dedup += 1
    used_names.add(k8s_name)
    return k8s_name


_NODE_HEALTH_TAINT_KEYS: frozenset[str] = frozenset(
    {
        "node.kubernetes.io/not-ready",
        "node.kubernetes.io/unreachable",
    }
)


def _is_aggregated_unmanaged_pod_payload(pl: dict[str, Any] | None) -> bool:
    if not isinstance(pl, dict):
        return False
    raw_agg = pl.get("aggregatedPodCount")
    return isinstance(raw_agg, (int, float)) and not isinstance(raw_agg, bool) and int(raw_agg) > 0


def _tolerations_from_node_taints(node_doc: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Build NoExecute tolerations matching pre-existing non-health NoExecute taints on a t0 Node."""
    if not isinstance(node_doc, dict):
        return []
    taints = ((node_doc.get("spec") or {}).get("taints")) or []
    out: list[dict[str, Any]] = []
    for t in taints:
        if not isinstance(t, dict) or str(t.get("effect") or "") != "NoExecute":
            continue
        t_key = str(t.get("key") or "")
        if t_key in _NODE_HEALTH_TAINT_KEYS:
            continue
        if t_key:
            raw_val = t.get("value")
            if raw_val is not None and str(raw_val) != "":
                out.append({"key": t_key, "operator": "Equal", "value": str(raw_val), "effect": "NoExecute"})
            else:
                out.append({"key": t_key, "operator": "Exists", "effect": "NoExecute"})
        else:
            out.append({"operator": "Exists", "effect": "NoExecute"})
    return out


def _tolerations_from_workflow_obj(raw_obj: dict[str, Any] | None, kind: str) -> list[dict[str, Any]]:
    """Propagate non-health tolerations from a t0 workflow's pod templates."""
    if not (isinstance(raw_obj, dict) and raw_obj and kind):
        return []
    out: list[dict[str, Any]] = []
    for wf_tpl in iter_workflow_pod_templates(raw_obj, kind):
        p_spec = wf_tpl.template.get("spec") if "spec" in wf_tpl.template else wf_tpl.template
        if not isinstance(p_spec, dict):
            continue
        for tol in p_spec.get("tolerations") or []:
            if not isinstance(tol, dict):
                continue
            if str(tol.get("key") or "") in _NODE_HEALTH_TAINT_KEYS:
                continue
            out.append(dict(tol))
    return out


def _build_kwok_pause_pod_spec(
    pause_img: str,
    reqs: dict[str, str],
    placement: str = "",
    *,
    extra_tolerations: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build a KWOK-compatible pause PodSpec with matching requests and limits."""
    tolerations: list[dict[str, Any]] = [
        {
            "key": "kwok.x-k8s.io/node",
            "operator": "Equal",
            "value": "fake",
            "effect": "NoSchedule",
        }
    ]
    if extra_tolerations:
        seen_tols = {tuple(sorted((str(k), str(v)) for k, v in tolerations[0].items()))}
        for tol in extra_tolerations:
            if not isinstance(tol, dict):
                continue
            sig = tuple(sorted((str(k), str(v)) for k, v in tol.items()))
            if sig not in seen_tols:
                seen_tols.add(sig)
                tolerations.append(dict(tol))
    pod_spec: dict[str, Any] = {
        "restartPolicy": "Never",
        "tolerations": tolerations,
        "containers": [
            {
                "name": "pause",
                "image": pause_img,
                "resources": {
                    "requests": dict(reqs),
                    "limits": dict(reqs),
                },
            }
        ],
    }
    if placement:
        pod_spec["nodeName"] = placement
    return pod_spec


def _build_kwok_pause_pod_manifest(
    *,
    name: str,
    namespace: str,
    labels: dict[str, str],
    annotations: dict[str, str],
    pause_img: str,
    reqs: dict[str, str],
    placement: str = "",
    extra_tolerations: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build a complete v1/Pod manifest backed by the KWOK pause container."""
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "labels": dict(labels),
            "annotations": dict(annotations),
        },
        "spec": _build_kwok_pause_pod_spec(
            pause_img,
            reqs,
            placement=placement,
            extra_tolerations=extra_tolerations,
        ),
    }


def _compute_initial_age_sec(
    cand: _AdmittedInitialCandidate,
    effective_start_epoch: float,
    speedup: float,
) -> float:
    """Compute a t0 candidate's seniority age (in compressed seconds) relative to effective_start_epoch."""
    if speedup <= 0:
        raise ValueError(f"speedup must be > 0 (got {speedup!r}).")
    orig_ref_ep: float | None = None
    if cand.exec_info and cand.exec_info.admitted_epochs:
        orig_ref_ep = min(cand.exec_info.admitted_epochs)
    if cand.creation_epoch is not None and (orig_ref_ep is None or orig_ref_ep >= effective_start_epoch - 1e-6):
        orig_ref_ep = min(orig_ref_ep, cand.creation_epoch) if orig_ref_ep is not None else cand.creation_epoch
    if orig_ref_ep is None:
        return 0.0
    return max(0.0, (effective_start_epoch - orig_ref_ep) / speedup)


def _resolve_candidate_priority(
    cand: _AdmittedInitialCandidate,
    parsed_infra: _ParsedInfra,
    *,
    labels: dict[str, Any],
    annotations: dict[str, Any],
    fallback_when_named: int | None = None,
) -> tuple[str, int | None]:
    """Resolve `(priority_class_name, numeric_priority)` for a t0 candidate from labels, annotations, and exec_index."""
    pc_name_raw = (
        str(labels.get("kueue.x-k8s.io/priority-class") or "")
        or (cand.exec_info.priority_class_name if cand.exec_info else "")
    )
    pc_name = validate_dns_subdomain(pc_name_raw, "kueue.x-k8s.io/priority-class") if pc_name_raw else ""

    prio_val: int | None = cand.exec_info.priority if cand.exec_info else None
    if prio_val is None and annotations.get("kueue-optimizer.gke.io/priority") is not None:
        try:
            prio_val = int(annotations["kueue-optimizer.gke.io/priority"])
        except (TypeError, ValueError):
            prio_val = None
    if prio_val is None and pc_name and pc_name in parsed_infra.priority_classes_by_name:
        try:
            prio_val = int(parsed_infra.priority_classes_by_name[pc_name].get("value") or 0)
        except (TypeError, ValueError):
            prio_val = 0
    if prio_val is None and pc_name and pc_name in parsed_infra.k8s_priority_classes_by_name:
        try:
            prio_val = int(parsed_infra.k8s_priority_classes_by_name[pc_name].get("value") or 0)
        except (TypeError, ValueError):
            prio_val = 0
    if prio_val is None and isinstance(cand.raw_obj, dict) and cand.raw_obj and cand.kind:
        for wf_tpl in iter_workflow_pod_templates(cand.raw_obj, cand.kind):
            p_sp = wf_tpl.template.get("spec") if "spec" in wf_tpl.template else wf_tpl.template
            k8s_pc = str((p_sp or {}).get("priorityClassName") or "").strip() if isinstance(p_sp, dict) else ""
            if k8s_pc and k8s_pc in parsed_infra.k8s_priority_classes_by_name:
                try:
                    prio_val = int(parsed_infra.k8s_priority_classes_by_name[k8s_pc].get("value") or 0)
                except (TypeError, ValueError):
                    prio_val = 0
                break
    if pc_name and prio_val is None and fallback_when_named is not None:
        prio_val = fallback_when_named
    return pc_name, prio_val


def _canonical_resource_profile(reqs: dict[str, Any]) -> tuple[tuple[str, float], ...]:
    """Normalize a pod resource request dict into a comparable tuple of `(resource_name, rounded_amount)`."""
    items: list[tuple[str, float]] = []
    for rk, rv in sorted((reqs or {}).items()):
        if rk in ("pods", "ephemeral-storage"):
            continue
        val = round(parse_k8s_quantity(rv, rk), 6)
        if val > 0:
            items.append((str(rk), val))
    return tuple(items)


def _canonical_accel_profile(reqs: dict[str, Any]) -> tuple[tuple[str, float], ...]:
    """Normalize accelerator-only resource requests for fallback matching when CPU/memory differ."""
    items: list[tuple[str, float]] = []
    for rk, rv in sorted((reqs or {}).items()):
        if rk in ("cpu", "memory", "pods", "ephemeral-storage") or str(rk).startswith("hugepages-"):
            continue
        val = round(parse_k8s_quantity(rv, rk), 6)
        if val > 0:
            items.append((str(rk), val))
    return tuple(items)


def _extract_workflow_podset_templates(
    obj: dict[str, Any],
    kind: str,
) -> list[tuple[str, int, dict[str, str], bool]]:
    """Extract `(podset_name, count, string_requests, is_tas)` groups from a sanitized workflow object."""
    groups: list[tuple[str, int, dict[str, str], bool]] = []

    for wf_tpl in iter_workflow_pod_templates(obj, kind):
        if wf_tpl.replicas <= 0:
            continue
        tpl = wf_tpl.template
        t_meta = tpl.get("metadata") or {}
        t_anns = t_meta.get("annotations") or {}
        is_tas = any(
            str(t_anns.get(k) or "").strip()
            for k in (
                "kueue.x-k8s.io/podset-required-topology",
                "kueue.x-k8s.io/podset-preferred-topology",
                "kueue.x-k8s.io/podset-unconstrained-topology",
                "kueue.x-k8s.io/podset-slice-required-topology",
            )
        )
        p_spec = tpl.get("spec") if "spec" in tpl else tpl
        parsed = extract_pod_spec_resources(p_spec)
        raw_reqs: dict[str, str] = {}
        for c in (p_spec or {}).get("containers") or []:
            if not isinstance(c, dict):
                continue
            r_blk = c.get("resources") or {}
            eff = {**(r_blk.get("limits") or {}), **(r_blk.get("requests") or {})}
            for rk, rv in eff.items():
                if rk != "ephemeral-storage" and rk not in raw_reqs:
                    raw_reqs[str(rk)] = str(rv)
        if (
            len((p_spec or {}).get("containers") or []) > 1
            or (p_spec or {}).get("initContainers")
            or (p_spec or {}).get("overhead")
            or (p_spec or {}).get("resources")
            or any(
                isinstance(c, dict)
                and bool(((c.get("resources") or {}).get("limits") or {}))
                and set(((c.get("resources") or {}).get("limits") or {}).keys())
                != set(((c.get("resources") or {}).get("requests") or {}).keys())
                for c in ((p_spec or {}).get("containers") or [])
            )
        ):
            raw_reqs = {}
            for rk, val in parsed.items():
                if rk == "cpu":
                    mcpu = int(round(val * 1000))
                    raw_reqs[rk] = str(mcpu // 1000) if mcpu % 1000 == 0 else f"{mcpu}m"
                elif rk == "memory":
                    gib = val
                    if abs(gib - round(gib)) < 1e-6:
                        raw_reqs[rk] = f"{int(round(gib))}Gi"
                    else:
                        raw_reqs[rk] = f"{int(round(gib * 1024))}Mi"
                else:
                    raw_reqs[rk] = str(int(round(val)))
        if not raw_reqs:
            raw_reqs = {"cpu": "1", "memory": "1Gi"}
        groups.append((wf_tpl.podset_name, wf_tpl.replicas, raw_reqs, is_tas))

    return groups


def _node_Matches_flavor(node_doc: dict[str, Any] | None, flavor_doc: dict[str, Any] | None) -> bool:
    if not node_doc or not flavor_doc:
        return True
    req_labels = ((flavor_doc.get("spec") or {}).get("nodeLabels")) or {}
    if not req_labels:
        return True
    n_labels = ((node_doc.get("metadata") or {}).get("labels")) or {}
    return all(str(n_labels.get(k)) == str(v) for k, v in req_labels.items())


def _resolve_cq_and_lq_for_candidate(
    cand: _AdmittedInitialCandidate,
    parsed_infra: _ParsedInfra,
    *,
    manage_jobs_without_queue_name: bool = False,
) -> tuple[str, str]:
    """Resolve `(local_queue_name, cluster_queue_name)` for an initial admitted workload candidate."""
    ns = cand.namespace
    raw_meta = (cand.raw_obj.get("metadata") or {}) if isinstance(cand.raw_obj, dict) else {}
    raw_labels = raw_meta.get("labels") or {}
    raw_anns = raw_meta.get("annotations") or {}

    tpl_lq = ""
    if isinstance(cand.raw_obj, dict) and cand.raw_obj:
        for wf_tpl in iter_workflow_pod_templates(cand.raw_obj, cand.kind):
            t_meta = wf_tpl.template.get("metadata")
            if isinstance(t_meta, dict):
                t_lbls = t_meta.get("labels")
                t_anns = t_meta.get("annotations")
                tpl_lq = str(
                    (t_lbls.get("kueue.x-k8s.io/queue-name") if isinstance(t_lbls, dict) else "")
                    or (t_anns.get("kueue.x-k8s.io/queue-name") if isinstance(t_anns, dict) else "")
                    or ""
                ).strip()
                if tpl_lq:
                    break

    lq_name = (
        cand.local_queue_name
        or (cand.exec_info.local_queue_name if cand.exec_info else "")
        or str(raw_labels.get("kueue.x-k8s.io/queue-name") or raw_anns.get("kueue.x-k8s.io/queue-name") or "")
        or tpl_lq
    )
    cq_name = cand.exec_info.cluster_queue_name if cand.exec_info else ""

    # Never guess queues or synthesize `<cq>-init-lq` for system-namespace or unqueued non-Kueue
    # workflows from workflows.json unless manageJobsWithoutQueueName is active outside SYSTEM_NAMESPACES.
    has_kueue_signal = bool(
        lq_name
        or cq_name
        or cand.exec_info is not None
        or _has_kueue_queue_or_domain(cand.raw_obj, lq_name)
    )
    if cand.from_workflows_json and not has_kueue_signal:
        if cand.orig_namespace in SYSTEM_NAMESPACES or not manage_jobs_without_queue_name:
            return "", ""

    if lq_name and not cq_name:
        lq_doc = parsed_infra.lqs_by_key.get((ns, lq_name))
        if lq_doc:
            cq_name = str((lq_doc.get("spec") or {}).get("clusterQueue") or "")

    if not lq_name and cq_name:
        for (k_ns, k_lq), lq_doc in sorted(parsed_infra.lqs_by_key.items()):
            if k_ns == ns and str((lq_doc.get("spec") or {}).get("clusterQueue") or "") == cq_name:
                lq_name = k_lq
                break

    if not lq_name:
        ns_lqs = [(k_lq, doc) for (k_ns, k_lq), doc in sorted(parsed_infra.lqs_by_key.items()) if k_ns == ns]
        if len(ns_lqs) == 1:
            lq_name, lq_doc = ns_lqs[0]
            if not cq_name:
                cq_name = str((lq_doc.get("spec") or {}).get("clusterQueue") or "")

    if not cq_name and len(parsed_infra.cqs_by_name) == 1:
        cq_name = next(iter(parsed_infra.cqs_by_name.keys()))

    if cq_name and cq_name in parsed_infra.cqs_by_name and not lq_name:
        synth_lq = sanitize_k8s_name(f"{cq_name}-init-lq", max_len=MAX_K8S_NAME_LEN)
        if (ns, synth_lq) not in parsed_infra.lqs_by_key:
            parsed_infra.lqs_by_key[(ns, synth_lq)] = build_local_queue_manifest(
                name=synth_lq,
                namespace=ns,
                cluster_queue=cq_name,
            )
        lq_name = synth_lq

    if cq_name and cq_name not in parsed_infra.cqs_by_name:
        return "", ""
    if (
        lq_name
        and (ns, lq_name) not in parsed_infra.lqs_by_key
        and (ns, lq_name) not in parsed_infra.post_t0_lq_keys
        and cq_name
    ):
        parsed_infra.lqs_by_key[(ns, lq_name)] = build_local_queue_manifest(
            name=lq_name,
            namespace=ns,
            cluster_queue=cq_name,
        )

    return lq_name, cq_name


def _get_pod_meta_annotation_or_label(meta: dict[str, Any] | None, key: str) -> str:
    """Read a Kueue pod-group metadata key from annotations first, falling back to legacy labels."""
    if not isinstance(meta, dict):
        return ""
    anns = meta.get("annotations") or {}
    if isinstance(anns, dict):
        val = str(anns.get(key) or "").strip()
        if val:
            return val
    lbls = meta.get("labels") or {}
    if isinstance(lbls, dict):
        return str(lbls.get(key) or "").strip()
    return ""


def _resolve_podset_assignment_for_group(
    *,
    role_hash: str,
    count: int,
    reqs: dict[str, str],
    placements: list[str],
    cq_doc: dict[str, Any],
    parsed_infra: _ParsedInfra,
    scraped_psas: list[dict[str, Any]],
    ps_hint: str = "",
    group_index: int = 0,
    total_groups: int = 1,
) -> tuple[dict[str, Any], bool]:
    """Construct a valid Kueue `PodSetAssignment` and return `(psa_dict, uses_tas)`."""
    cq_rgs = ((cq_doc.get("spec") or {}).get("resourceGroups")) or []
    covered_to_flavors: dict[str, list[str]] = {}
    all_cq_flavors: list[str] = []
    for rg in cq_rgs:
        if not isinstance(rg, dict):
            continue
        flvs = [str(f.get("name") or "") for f in (rg.get("flavors") or []) if isinstance(f, dict) and f.get("name")]
        for fn in flvs:
            if fn not in all_cq_flavors:
                all_cq_flavors.append(fn)
        for cr in rg.get("coveredResources") or []:
            covered_to_flavors[str(cr)] = flvs

    first_placed = next((p for p in placements if p), "")
    sample_node = parsed_infra.nodes_by_name.get(first_placed) if first_placed else None

    def _pick_flavor(candidates: list[str]) -> str:
        for fn in candidates:
            if _node_Matches_flavor(sample_node, parsed_infra.flavors_by_name.get(fn)):
                return fn
        return candidates[0] if candidates else "default-flavor"

    target_resources = [rk for rk in reqs if rk in covered_to_flavors]
    if not target_resources:
        target_resources = [rk for rk in reqs if rk != "ephemeral-storage"]

    def _valid_psa_flavors(s_psa: dict[str, Any]) -> dict[str, str]:
        return {
            str(rk): str(fn)
            for rk, fn in (s_psa.get("flavors") or {}).items()
            if str(fn) in parsed_infra.flavors_by_name
        }

    def _psa_matches_node(s_psa: dict[str, Any]) -> bool:
        flvs = _valid_psa_flavors(s_psa)
        if not flvs:
            return False
        if sample_node is None:
            return True
        return all(_node_Matches_flavor(sample_node, parsed_infra.flavors_by_name.get(fn)) for fn in flvs.values())

    matched_psa: dict[str, Any] | None = None
    if scraped_psas:
        hint_names = {n for n in (ps_hint, role_hash) if n}
        for s_psa in scraped_psas:
            if str(s_psa.get("name") or "") in hint_names:
                matched_psa = s_psa
                break
        if matched_psa is None and len(scraped_psas) == 1:
            matched_psa = scraped_psas[0]
        if matched_psa is None:
            node_compatible = [s_psa for s_psa in scraped_psas if _psa_matches_node(s_psa)]
            if len(node_compatible) == 1:
                matched_psa = node_compatible[0]
            elif len(node_compatible) > 1:
                count_matches = [s_psa for s_psa in node_compatible if s_psa.get("count") == count]
                if len(count_matches) == 1:
                    matched_psa = count_matches[0]
        if (
            matched_psa is None
            and len(scraped_psas) == total_groups
            and 0 <= group_index < len(scraped_psas)
            and _psa_matches_node(scraped_psas[group_index])
        ):
            matched_psa = scraped_psas[group_index]

    if matched_psa is not None:
        scraped_flavors: dict[str, str] = _valid_psa_flavors(matched_psa)
    else:
        # No assignment could be tied to this pod group. Still trust Kueue's recorded flavor for every
        # resource on which all scraped assignments agree; only disputed resources fall back to the node.
        flavors_seen: dict[str, set[str]] = {}
        for s_psa in scraped_psas:
            for rk, fn in _valid_psa_flavors(s_psa).items():
                flavors_seen.setdefault(rk, set()).add(fn)
        scraped_flavors = {rk: next(iter(fns)) for rk, fns in flavors_seen.items() if len(fns) == 1}

    flavors_map: dict[str, str] = {}
    resource_usage: dict[str, str] = {}
    assigned_tas_topology: str = ""

    for rk in sorted(target_resources):
        flv_name = scraped_flavors.get(rk) or _pick_flavor(covered_to_flavors.get(rk) or all_cq_flavors)
        flavors_map[rk] = flv_name
        raw_qty = reqs.get(rk, "0")
        resource_usage[rk] = multiply_k8s_quantity_exact(raw_qty, count, rk)
        flv_doc = parsed_infra.flavors_by_name.get(flv_name) or {}
        topo_ref = str(((flv_doc.get("spec") or {}).get("topologyName")) or "")
        if topo_ref and not assigned_tas_topology:
            assigned_tas_topology = topo_ref

    psa: dict[str, Any] = {
        "name": role_hash,
        "count": count,
        "flavors": flavors_map,
        "resourceUsage": resource_usage,
    }

    uses_tas = False
    if assigned_tas_topology and assigned_tas_topology in parsed_infra.topologies_by_name:
        topo_doc = parsed_infra.topologies_by_name[assigned_tas_topology]
        topo_levels = [
            str(lv.get("nodeLabel") or "")
            for lv in ((topo_doc.get("spec") or {}).get("levels") or [])
            if isinstance(lv, dict) and lv.get("nodeLabel")
        ]
        eff_placements = [p or first_placed for p in placements] if first_placed else list(placements)
        valid_placements = [p for p in eff_placements if p]
        if len(valid_placements) == count:
            ta = build_topology_assignment(valid_placements, topo_levels, parsed_infra.nodes_by_name)
            if ta is not None:
                psa["topologyAssignment"] = ta
                uses_tas = True

    return psa, uses_tas


@dataclass(frozen=True)
class _InitialBuildOptions:
    """Read-only timing, sizing, and override options shared across initial-state builders."""

    effective_start_epoch: float
    t0_epoch: float = 0.0
    local_t0_epoch: float | None = None
    initial_window_sec: float = 1.0
    speedup: float = 1.0
    min_pod_duration_sec: float = 0.1
    infinite_pod_duration_sec: float = DEFAULT_INFINITE_POD_DURATION_SEC
    default_exec_sec: float = DEFAULT_FALLBACK_EXEC_SEC
    pause_image_override: str | None = None
    override_workload_namespace: str | None = None
    infra_pods_namespace: str = DEFAULT_INFRA_PODS_NAMESPACE
    interrupted_duration_multiplier: float | None = None
    interrupted_duration_override: InterruptedDurationOverride | None = None
    manage_jobs_without_queue_name: bool = False
    preserve_multikueue: bool = False
    is_multikueue_worker: bool = False

    def __post_init__(self) -> None:
        if not math.isfinite(self.speedup) or self.speedup <= 0:
            raise ValueError(f"speedup must be finite and > 0 (got {self.speedup!r}).")
        if not math.isfinite(self.min_pod_duration_sec) or self.min_pod_duration_sec <= 0:
            raise ValueError(
                f"min_pod_duration_sec must be finite and > 0 (got {self.min_pod_duration_sec!r})."
            )
        if not math.isfinite(self.default_exec_sec) or self.default_exec_sec <= 0:
            raise ValueError(f"default_exec_sec must be finite and > 0 (got {self.default_exec_sec!r}).")
        if not math.isfinite(self.infinite_pod_duration_sec) or self.infinite_pod_duration_sec <= 0:
            raise ValueError(
                f"infinite_pod_duration_sec must be finite and > 0 (got {self.infinite_pod_duration_sec!r})."
            )
        if not math.isfinite(self.initial_window_sec) or self.initial_window_sec < 0:
            raise ValueError(f"initial_window_sec must be finite and >= 0 (got {self.initial_window_sec!r}).")

    @property
    def pause_img(self) -> str:
        return self.pause_image_override or DEFAULT_PAUSE_IMAGE

    @property
    def window_anchor_epoch(self) -> float:
        return self.local_t0_epoch if self.local_t0_epoch is not None else self.t0_epoch


def _first_cq_flavor_doc(cq_doc: dict[str, Any], parsed_infra: _ParsedInfra) -> dict[str, Any] | None:
    """Return the first ResourceFlavor manifest referenced by `cq_doc`, if present in `parsed_infra`."""
    for rg in (cq_doc.get("spec") or {}).get("resourceGroups") or []:
        for flv in rg.get("flavors") or []:
            if isinstance(flv, dict) and flv.get("name"):
                return parsed_infra.flavors_by_name.get(str(flv["name"]))
    return None


def _resolve_candidate_flavor_doc(
    cq_doc: dict[str, Any],
    parsed_infra: _ParsedInfra,
    scraped_psas: list[dict[str, Any]] | None,
    *,
    ps_name: str = "",
) -> dict[str, Any] | None:
    """Prefer the ResourceFlavor recorded in `scraped_psas` before falling back to `_first_cq_flavor_doc`."""
    psas = [p for p in (scraped_psas or []) if isinstance(p, dict)]
    matched: dict[str, Any] | None = None
    if ps_name:
        for p in psas:
            if str(p.get("name") or "") == ps_name:
                matched = p
                break
    if matched is None and len(psas) == 1:
        matched = psas[0]
    candidate_psas = [matched] if matched is not None else psas
    for p in candidate_psas:
        flvs = p.get("flavors") or {}
        if not isinstance(flvs, dict):
            continue
        # Prefer accelerator resources first, then deterministic key order.
        ordered_keys = sorted(
            flvs.keys(),
            key=lambda rk: (
                0 if str(rk) not in ("cpu", "memory", "pods", "ephemeral-storage") else 1,
                str(rk),
            ),
        )
        for rk in ordered_keys:
            fn = str(flvs.get(rk) or "")
            if fn and fn in parsed_infra.flavors_by_name:
                return parsed_infra.flavors_by_name[fn]
    return _first_cq_flavor_doc(cq_doc, parsed_infra)


def _pick_fitting_node_for_pod(
    parsed_infra: _ParsedInfra,
    rem_node_alloc: dict[str, dict[str, float]],
    reqs: dict[str, str],
    *,
    flv_doc: dict[str, Any] | None,
    used_nodes: set[str],
    allowed_ta_domains: dict[str, set[str]] | None = None,
) -> str:
    """Pick a node matching flavor/topology constraints with sufficient remaining allocatable capacity.

    Mutates `rem_node_alloc` in place by subtracting `reqs` from the chosen node when a fitting node is found.
    Falls back to the first node in `parsed_infra.nodes_by_name` if none fits.
    """
    parsed_reqs = [(rk, parse_k8s_quantity(rv, rk)) for rk, rv in reqs.items()]
    all_nodes_used = len(used_nodes) >= len(parsed_infra.nodes_by_name)
    search_passes = (
        [(True, True), (True, False), (False, False)]
        if allowed_ta_domains
        else [(False, True), (False, False)]
    )
    for require_ta, prefer_unused in search_passes:
        if prefer_unused and all_nodes_used:
            continue
        for n_name, n_doc in parsed_infra.nodes_by_name.items():
            if prefer_unused and n_name in used_nodes:
                continue
            if not _node_Matches_flavor(n_doc, flv_doc):
                continue
            if require_ta and allowed_ta_domains:
                n_lbls = ((n_doc.get("metadata") or {}).get("labels")) or {}
                if not all(
                    str(n_lbls.get(lk) or "") in allowed_vals
                    for lk, allowed_vals in allowed_ta_domains.items()
                ):
                    continue
            node_rem = rem_node_alloc.get(n_name)
            if node_rem is None:
                continue
            fits = True
            for rk, qv in parsed_reqs:
                if rk in node_rem and node_rem[rk] + 1e-6 < qv:
                    fits = False
                    break
            if fits:
                for rk, qv in parsed_reqs:
                    if rk in node_rem:
                        node_rem[rk] -= qv
                return n_name
    if parsed_infra.nodes_by_name:
        return next(iter(parsed_infra.nodes_by_name.keys()))
    return ""


def _resolve_t0_pod_end_epoch(
    cand: _AdmittedInitialCandidate,
    pod_del_ep: float | None,
    *,
    opts: _InitialBuildOptions,
    wf_true_dur: float | None,
    wf_mult: float | None,
    past_full_fallback: str = "min_duration",
    allow_annotation_fallback: bool = False,
) -> float | None:
    """Resolve the uninterrupted end epoch for a t0 pod, accounting for interruptions and full-run records."""
    eff_del_ep = pod_del_ep
    exec_info = cand.exec_info
    if exec_info:
        pre_start_adms = [
            ep for ep in exec_info.admitted_epochs if ep <= opts.effective_start_epoch + 1e-6
        ]
        active_adm_ep = (
            max(pre_start_adms)
            if pre_start_adms
            else (min(exec_info.admitted_epochs) if exec_info.admitted_epochs else opts.t0_epoch)
        )
        had_interruption = bool(exec_info.preempted_epochs or exec_info.interrupted_epochs)
        had_post_start_interruption = any(
            ep > opts.effective_start_epoch + 1e-6
            for ep in (*exec_info.preempted_epochs, *exec_info.interrupted_epochs)
        )
        if (
            exec_info.full_end_epoch is not None
            and exec_info.full_end_epoch > opts.effective_start_epoch
            and not had_post_start_interruption
            and (eff_del_ep is None or (had_interruption and exec_info.full_end_epoch > eff_del_ep))
        ):
            eff_del_ep = exec_info.full_end_epoch
        elif exec_info.full_duration_sec is not None and exec_info.full_duration_sec > 0 and had_interruption:
            end_from_full = active_adm_ep + exec_info.full_duration_sec
            if end_from_full <= opts.effective_start_epoch:
                end_from_full = (
                    opts.effective_start_epoch + exec_info.full_duration_sec
                    if past_full_fallback == "full_duration"
                    else opts.effective_start_epoch + opts.min_pod_duration_sec
                )
            if eff_del_ep is None or end_from_full > eff_del_ep:
                eff_del_ep = end_from_full
        elif (
            eff_del_ep is None
            and exec_info.full_duration_sec is not None
            and exec_info.full_duration_sec > 0
        ):
            end_from_full = active_adm_ep + exec_info.full_duration_sec
            if end_from_full > opts.effective_start_epoch:
                eff_del_ep = end_from_full
        elif exec_info.is_interrupted_only:
            resolved_tot = exec_info.resolved_duration_sec(
                default_sec=opts.default_exec_sec,
                interrupted_duration_multiplier=opts.interrupted_duration_multiplier,
                interrupted_duration_override=opts.interrupted_duration_override,
                workflow_true_duration_sec=wf_true_dur,
                workflow_missing_multiplier=wf_mult,
            )
            unint_end_ep = active_adm_ep + resolved_tot
            if eff_del_ep is None or unint_end_ep > eff_del_ep:
                eff_del_ep = unint_end_ep
    if allow_annotation_fallback and eff_del_ep is None and cand.raw_obj:
        existing_ann_dur = _extract_existing_pod_exec_seconds(cand.raw_obj)
        if existing_ann_dur is not None and existing_ann_dur > 0:
            eff_del_ep = opts.effective_start_epoch + existing_ann_dur
    return eff_del_ep


def _resolve_active_pre_start_interruption_epoch(
    exec_info: WorkloadExecutionInfo | None,
    effective_start_epoch: float,
    *,
    extra_int_epoch: float | None = None,
) -> float | None:
    """Return the active un-readmitted pre-start interruption epoch, or None if running at effective_start_epoch."""
    pre_start_ints: list[float] = []
    if exec_info is not None:
        pre_start_ints.extend(
            ep
            for ep in (*exec_info.preempted_epochs, *exec_info.requeueable_interrupted_epochs)
            if ep <= effective_start_epoch + 1e-6
        )
    if extra_int_epoch is not None and extra_int_epoch <= effective_start_epoch + 1e-6:
        pre_start_ints.append(extra_int_epoch)
    if not pre_start_ints:
        return None
    max_pre_int = max(pre_start_ints)
    pre_start_adms = [
        ep
        for ep in (exec_info.admitted_epochs if exec_info is not None else ())
        if ep <= effective_start_epoch + 1e-6
    ]
    if pre_start_adms and max(pre_start_adms) > max_pre_int + 1e-6:
        return None
    # Pick the earliest interruption after the latest pre-start admission (before max_pre_int).
    prior_adms = [ep for ep in pre_start_adms if ep <= max_pre_int + 1e-6]
    if prior_adms:
        last_adm = max(prior_adms)
        after_last_adm = [ep for ep in pre_start_ints if ep >= last_adm - 1e-6]
        if after_last_adm:
            return min(after_last_adm)
    return min(pre_start_ints)


def _was_readmitted_after_pre_start_interruptions(
    exec_info: WorkloadExecutionInfo | None,
    effective_start_epoch: float,
    *,
    extra_int_epoch: float | None = None,
) -> bool:
    """Return True unless a pre-start interruption lacks a strictly later pre-start re-admission."""
    return (
        _resolve_active_pre_start_interruption_epoch(
            exec_info,
            effective_start_epoch,
            extra_int_epoch=extra_int_epoch,
        )
        is None
    )


def _partition_admitted_candidates(
    admitted_candidates: list[_AdmittedInitialCandidate],
    scheduled_not_admitted_owners: set[tuple[str, str]],
    exec_index: ExecutionTimeIndex,
    *,
    next_post_t0_seq: int,
    opts: _InitialBuildOptions,
    suppressed_worker_mk_keys: set[tuple[str, str]] | None = None,
    suppressed_worker_mk_names_out: dict[str, set[str]] | None = None,
    suppressed_worker_mk_keys_out: set[tuple[str, str]] | None = None,
    preempt_epoch_overrides_out: dict[int, float] | None = None,
) -> tuple[list[_AdmittedInitialCandidate], list[ScheduledWorkflowItem], set[int]]:
    """Split admitted candidates into t0-active candidates, post-t0 fast-admitted arrivals, and superseded preempt seqs."""
    active_candidates: list[_AdmittedInitialCandidate] = []
    post_t0_items: list[ScheduledWorkflowItem] = []
    known_wl_keys: set[tuple[str, str]] = set()
    known_owner_keys: set[tuple[str, str]] = set()
    suppressed_mk_keys: set[tuple[str, str]] = set(suppressed_worker_mk_keys or ())
    superseded_preempt_seqs: set[int] = set()

    def _record_known(cand_obj: _AdmittedInitialCandidate) -> None:
        known_owner_keys.add((cand_obj.namespace, cand_obj.name))
        if cand_obj.exec_info:
            if cand_obj.exec_info.workload_name:
                known_wl_keys.add((cand_obj.namespace, cand_obj.exec_info.workload_name))
            if cand_obj.exec_info.owner_name:
                known_owner_keys.add((cand_obj.namespace, cand_obj.exec_info.owner_name))
        if cand_obj.scraped_workload_name:
            known_wl_keys.add((cand_obj.namespace, cand_obj.scraped_workload_name))
        if cand_obj.prebuilt_workload_name:
            known_wl_keys.add((cand_obj.namespace, cand_obj.prebuilt_workload_name))

    jumped_past_t0 = opts.effective_start_epoch > (opts.window_anchor_epoch + 1e-6)
    local_anchor = max(opts.effective_start_epoch, opts.window_anchor_epoch)
    for cand in admitted_candidates:
        if jumped_past_t0:
            # When effective_start_epoch jumped past this cluster's local t0 anchor, a workflow created at
            # or after effective_start_epoch (or first seen at/after effective_start_epoch without an
            # earlier admission strictly before it) is a post-t0 arrival, not a pre-existing running workload.
            created_after_eff_start = (
                cand.creation_epoch is not None and cand.creation_epoch >= (opts.effective_start_epoch - 1e-6)
            )
            admitted_before_eff_start = bool(
                cand.incarnation_index == 0
                and cand.exec_info
                and cand.exec_info.admitted_epochs
                and min(cand.exec_info.admitted_epochs) < (opts.effective_start_epoch - 1e-6)
            )
            admitted_by_t0 = not created_after_eff_start and (
                cand.first_seen_epoch < (opts.effective_start_epoch - 1e-6)
                or admitted_before_eff_start
                or (
                    cand.creation_epoch is not None
                    and cand.creation_epoch < (opts.effective_start_epoch - 1e-6)
                    and cand.first_seen_epoch <= (local_anchor + opts.initial_window_sec + 1e-6)
                )
            )
        else:
            created_after_eff_start = (
                cand.creation_epoch is not None and cand.creation_epoch > (local_anchor + 1e-6)
            )
            admitted_by_t0 = not created_after_eff_start and (
                cand.first_seen_epoch <= (local_anchor + opts.initial_window_sec + 1e-6)
                or bool(
                    cand.incarnation_index == 0
                    and cand.exec_info
                    and cand.exec_info.admitted_epochs
                    and min(cand.exec_info.admitted_epochs)
                    <= (local_anchor + opts.initial_window_sec + 1e-6)
                )
            )
        if not admitted_by_t0:
            is_worker_mk_copy = _is_worker_multikueue_copy(
                cand, cand.exec_info, is_multikueue_worker=opts.is_multikueue_worker
            )
            if is_worker_mk_copy:
                mk_names = {cand.name}
                if cand.exec_info and cand.exec_info.owner_name:
                    mk_names.add(cand.exec_info.owner_name)
                if suppressed_worker_mk_names_out is not None:
                    suppressed_worker_mk_names_out.setdefault(cand.namespace, set()).update(mk_names)
                mk_ids = set(mk_names)
                mk_ids.update(
                    n
                    for n in (
                        cand.scraped_workload_name,
                        cand.prebuilt_workload_name,
                        cand.exec_info.workload_name if cand.exec_info else "",
                    )
                    if n
                )
                new_mk_keys = {(cand.namespace, n) for n in mk_ids if n}
                suppressed_mk_keys.update(new_mk_keys)
                if suppressed_worker_mk_keys_out is not None:
                    suppressed_worker_mk_keys_out.update(new_mk_keys)
            if (
                not is_worker_mk_copy
                and cand.from_workflows_json
                and cand.raw_obj
                and cand.kind != "PodGroup"
                and (
                    _has_kueue_queue_or_domain(cand.raw_obj, cand.local_queue_name)
                    or cand.exec_info is not None
                    or (opts.manage_jobs_without_queue_name and cand.orig_namespace not in SYSTEM_NAMESPACES)
                )
            ):
                if cand.preempt_item is not None:
                    superseded_preempt_seqs.add(cand.preempt_item.seq)
                arr_ep = (
                    cand.creation_epoch
                    if (cand.creation_epoch is not None and cand.creation_epoch >= opts.t0_epoch)
                    else cand.first_seen_epoch
                )
                raw_dur_late, found_late, has_explicit_ann = _resolve_workflow_exec_duration(
                    cand.raw_obj,
                    exec_index,
                    orig_namespace=cand.orig_namespace,
                    kind=cand.kind,
                    name=cand.name,
                    default_exec_sec=opts.default_exec_sec,
                    interrupted_duration_multiplier=opts.interrupted_duration_multiplier,
                    interrupted_duration_override=opts.interrupted_duration_override,
                    creation_epoch=cand.creation_epoch,
                    incarnation_index=cand.incarnation_index,
                )
                raw_off_late = max(0.0, arr_ep - opts.t0_epoch)
                arr_iso = datetime.fromtimestamp(arr_ep, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                post_t0_items.append(
                    _build_scheduled_workflow_item(
                        raw_obj=cand.raw_obj,
                        kind=cand.kind,
                        name=cand.name,
                        namespace=cand.namespace,
                        local_queue_name=cand.local_queue_name or (cand.exec_info.local_queue_name if cand.exec_info else ""),
                        workload_state="NotAdmitted",
                        trigger_reason="post_t0_fast_admitted",
                        event_timestamp=arr_iso,
                        raw_offset_sec=raw_off_late,
                        raw_offset_from_t0_sec=raw_off_late,
                        seq=next_post_t0_seq,
                        raw_duration_sec=raw_dur_late,
                        indexed_from_execution_time=found_late,
                        creation_epoch=cand.creation_epoch if cand.creation_epoch is not None else arr_ep,
                        incarnation_index=cand.incarnation_index,
                        has_explicit_pod_exec_annotation=has_explicit_ann,
                        speedup=opts.speedup,
                        min_pod_duration_sec=opts.min_pod_duration_sec,
                        pause_image_override=opts.pause_image_override,
                        override_workload_namespace=opts.override_workload_namespace,
                        preserve_multikueue=opts.preserve_multikueue,
                        scale_by_waves=bool(found_late or not has_explicit_ann),
                    )
                )
                next_post_t0_seq += 1
            _record_known(cand)
            continue
        if cand.deleted_epoch is not None and cand.deleted_epoch <= opts.effective_start_epoch + 1e-6:
            if cand.preempt_item is not None:
                superseded_preempt_seqs.add(cand.preempt_item.seq)
            _record_known(cand)
            continue
        if cand.exec_info and cand.exec_info.full_end_epoch is not None:
            if cand.exec_info.full_end_epoch <= opts.effective_start_epoch + 1e-6:
                if cand.preempt_item is not None:
                    superseded_preempt_seqs.add(cand.preempt_item.seq)
                _record_known(cand)
                continue
        if (
            cand.exec_info
            and cand.exec_info.terminal_end_epoch is not None
            and cand.exec_info.terminal_end_epoch <= opts.effective_start_epoch + 1e-6
            and not (
                cand.exec_info.admitted_epochs
                and max(cand.exec_info.admitted_epochs) > cand.exec_info.terminal_end_epoch + 1e-6
            )
        ):
            if cand.preempt_item is not None:
                superseded_preempt_seqs.add(cand.preempt_item.seq)
            _record_known(cand)
            continue
        preempt_abs_ep = (
            opts.t0_epoch + cand.preempt_item.raw_offset_from_t0_sec
            if cand.preempt_item is not None
            else None
        )
        extra_int_ep = (
            cand.not_admitted_epoch
            if cand.preempt_item_from_exec_index
            else (preempt_abs_ep if preempt_abs_ep is not None else cand.not_admitted_epoch)
        )
        active_int_ep = _resolve_active_pre_start_interruption_epoch(
            cand.exec_info,
            opts.effective_start_epoch,
            extra_int_epoch=extra_int_ep,
        )
        if (
            cand.kind != "Deployment"
            or (preempt_abs_ep is not None and preempt_abs_ep <= opts.effective_start_epoch + 1e-6)
        ) and active_int_ep is not None:
            # Already interrupted before or at `effective_start_epoch` without pre-start re-admission.
            if (
                preempt_epoch_overrides_out is not None
                and cand.preempt_item is not None
                and cand.preempt_item_from_exec_index
            ):
                preempt_epoch_overrides_out[cand.preempt_item.seq] = active_int_ep
            _record_known(cand)
            continue
        active_candidates.append(cand)
        _record_known(cand)

    # Also discover any t0-admitted Workloads in execution-time.json (or PodGroup pods in infra.json)
    # whose parent object was not recorded in workflows.json (e.g. PodGroup or custom CRDs).
    for (orig_ns, wl_name), w_info in sorted(exec_index.by_workload_name.items()):
        eff_ns = opts.override_workload_namespace or orig_ns
        if (
            (eff_ns, wl_name) in known_wl_keys
            or (eff_ns, wl_name) in scheduled_not_admitted_owners
            or (eff_ns, wl_name) in suppressed_mk_keys
            or (w_info.prebuilt_workload_name and (eff_ns, w_info.prebuilt_workload_name) in suppressed_mk_keys)
            or (w_info.owner_name and (eff_ns, w_info.owner_name) in known_owner_keys)
            or (w_info.owner_name and (eff_ns, w_info.owner_name) in scheduled_not_admitted_owners)
            or (w_info.owner_name and (eff_ns, w_info.owner_name) in suppressed_mk_keys)
        ):
            continue
        if (
            _is_worker_multikueue_copy(None, w_info, is_multikueue_worker=opts.is_multikueue_worker)
            and w_info.creation_epoch is not None
            and w_info.creation_epoch > local_anchor + 1e-6
        ):
            continue
        if jumped_past_t0:
            if w_info.creation_epoch is not None and w_info.creation_epoch >= (opts.effective_start_epoch - 1e-6):
                continue
            if not w_info.admitted_epochs or min(w_info.admitted_epochs) >= (opts.effective_start_epoch - 1e-6):
                continue
        else:
            if w_info.creation_epoch is not None and w_info.creation_epoch > (local_anchor + 1e-6):
                continue
            if not w_info.admitted_epochs or min(w_info.admitted_epochs) > local_anchor + opts.initial_window_sec:
                continue
        if w_info.full_end_epoch is not None and w_info.full_end_epoch <= opts.effective_start_epoch + 1e-6:
            continue
        if (
            w_info.terminal_end_epoch is not None
            and w_info.terminal_end_epoch <= opts.effective_start_epoch + 1e-6
            and not (w_info.admitted_epochs and max(w_info.admitted_epochs) > w_info.terminal_end_epoch + 1e-6)
        ):
            continue
        if not _was_readmitted_after_pre_start_interruptions(w_info, opts.effective_start_epoch):
            continue
        active_candidates.append(
            _AdmittedInitialCandidate(
                namespace=eff_ns,
                orig_namespace=orig_ns,
                kind=w_info.owner_kind or "PodGroup",
                name=w_info.owner_name or wl_name,
                local_queue_name=w_info.local_queue_name,
                raw_obj={},
                exec_info=w_info,
                preempt_item=None,
                from_workflows_json=False,
            )
        )
        known_wl_keys.add((eff_ns, wl_name))

    return active_candidates, post_t0_items, superseded_preempt_seqs


def _match_initial_pods_to_candidates(
    active_candidates: list[_AdmittedInitialCandidate],
    qualifying_initial_pods: list[tuple[str, str, float, dict[str, Any], float | None]],
    parsed_infra: _ParsedInfra,
    exec_index: ExecutionTimeIndex,
    scheduled_not_admitted_owners: set[tuple[str, str]],
    *,
    opts: _InitialBuildOptions,
) -> tuple[
    list[_AdmittedInitialCandidate],
    dict[int, list[tuple[str, str, float, dict[str, Any], float | None]]],
    set[int],
]:
    """Bind qualifying t0 pods to candidates via Tiers 1 (linkage), 2 (prefix), and 3 (profile/topology).

    Returns `(updated_candidates, matched_pods_by_cand, claimed_pod_indices)` without mutating
    `active_candidates`; `updated_candidates` includes any ad-hoc PodGroups discovered in Tier 1.
    """
    candidates = list(active_candidates)
    has_enriched_pod_linkage = any(
        bool(pl.get("workloadName") or pl.get("ownerName"))
        for (_p_ns, _p_name, _ev_ep, pl, _del_ep) in qualifying_initial_pods
    )

    cand_by_wl: dict[tuple[str, str], int] = {}
    cand_by_owner_kind: dict[tuple[str, str, str], int] = {}
    cand_by_owner: dict[tuple[str, str], int] = {}
    for c_idx, cand in enumerate(candidates):
        if cand.exec_info and cand.exec_info.workload_name:
            cand_by_wl[(cand.namespace, cand.exec_info.workload_name)] = c_idx
        if cand.kind and cand.name:
            cand_by_owner_kind[(cand.namespace, cand.kind, cand.name)] = c_idx
        if cand.name:
            cand_by_owner.setdefault((cand.namespace, cand.name), c_idx)

    matched_pods_by_cand: dict[int, list[tuple[str, str, float, dict[str, Any], float | None]]] = {
        i: [] for i in range(len(candidates))
    }
    claimed_pod_indices: set[int] = set()

    # Tier 1: Exact enriched scraper linkage (`workloadName` / `ownerName`).
    for p_idx, pod_tuple in enumerate(qualifying_initial_pods):
        p_ns, _p_name, _ev_ep, pl, _del_ep = pod_tuple
        if _is_aggregated_unmanaged_pod_payload(pl):
            continue
        p_wl = str(pl.get("workloadName") or "")
        p_okind = str(pl.get("ownerKind") or "")
        p_oname = str(pl.get("ownerName") or "")
        if not p_wl and not p_oname:
            continue
        target_c_idx: int | None = None
        if p_wl and (p_ns, p_wl) in cand_by_wl:
            target_c_idx = cand_by_wl[(p_ns, p_wl)]
        elif p_okind and p_oname and (p_ns, p_okind, p_oname) in cand_by_owner_kind:
            target_c_idx = cand_by_owner_kind[(p_ns, p_okind, p_oname)]
        elif p_oname and (p_ns, p_oname) in cand_by_owner:
            target_c_idx = cand_by_owner[(p_ns, p_oname)]
        elif p_wl and (p_ns, p_wl) not in scheduled_not_admitted_owners and (
            not p_oname or (p_ns, p_oname) not in scheduled_not_admitted_owners
        ):
            # Create ad-hoc PodGroup candidate when pod carries explicit workloadName without workflows.json entry.
            new_c_idx = len(candidates)
            w_info = exec_index.by_workload_name.get((p_ns, p_wl))
            candidates.append(
                _AdmittedInitialCandidate(
                    namespace=p_ns,
                    orig_namespace=p_ns,
                    kind=p_okind or "PodGroup",
                    name=p_oname or p_wl,
                    local_queue_name=w_info.local_queue_name if w_info else "",
                    raw_obj={},
                    exec_info=w_info,
                    preempt_item=None,
                    from_workflows_json=False,
                )
            )
            cand_by_wl[(p_ns, p_wl)] = new_c_idx
            matched_pods_by_cand[new_c_idx] = []
            target_c_idx = new_c_idx

        if target_c_idx is not None:
            matched_pods_by_cand[target_c_idx].append(pod_tuple)
            claimed_pod_indices.add(p_idx)

    # Tiers 2 & 3: Legacy fallback matchers when trace predates scraper pod-workload linkage.
    if not has_enriched_pod_linkage and candidates and qualifying_initial_pods:
        # Pre-index unclaimed non-aggregated pods by namespace in sorted name order so Tier 2 runs
        # in O(P log P + W log P) via bisect_left instead of O(W * P).
        tier2_pods_by_ns: dict[str, list[tuple[str, int]]] = {}
        for p_idx, pod_tuple in enumerate(qualifying_initial_pods):
            if p_idx in claimed_pod_indices or _is_aggregated_unmanaged_pod_payload(pod_tuple[3]):
                continue
            tier2_pods_by_ns.setdefault(pod_tuple[0], []).append((pod_tuple[1], p_idx))
        tier2_names_by_ns: dict[str, list[str]] = {}
        for ns_k, entries in tier2_pods_by_ns.items():
            entries.sort(key=lambda item: (item[0], item[1]))
            tier2_names_by_ns[ns_k] = [item[0] for item in entries]

        # Tier 2: Plain-name prefix matching (`<wf_name>-*` or `== <wf_name>`).
        for c_idx, cand in enumerate(candidates):
            if matched_pods_by_cand[c_idx] or not cand.name:
                continue
            if cand.name.startswith("h-") and len(cand.name) == 34:
                continue
            ns_entries = tier2_pods_by_ns.get(cand.namespace)
            if not ns_entries:
                continue
            ns_names = tier2_names_by_ns[cand.namespace]
            ps_groups = _extract_workflow_podset_templates(cand.raw_obj, cand.kind) if cand.raw_obj else []
            max_pods = sum(cnt for (_n, cnt, _r, _t) in ps_groups) if ps_groups else 1000000
            prefix = f"{cand.name}-"
            # Preserve original pod-index order across exact (`== cand.name`) and prefix (`cand.name-*`) hits.
            cand_hits: list[int] = []
            exact_pos = bisect_left(ns_names, cand.name)
            while exact_pos < len(ns_entries) and ns_names[exact_pos] == cand.name:
                p_idx = ns_entries[exact_pos][1]
                if p_idx not in claimed_pod_indices:
                    cand_hits.append(p_idx)
                exact_pos += 1
            pref_pos = bisect_left(ns_names, prefix)
            while pref_pos < len(ns_entries) and ns_names[pref_pos].startswith(prefix):
                p_idx = ns_entries[pref_pos][1]
                if p_idx not in claimed_pod_indices:
                    cand_hits.append(p_idx)
                pref_pos += 1
            if cand_hits:
                cand_hits.sort()
                for p_idx in cand_hits[:max_pods]:
                    matched_pods_by_cand[c_idx].append(qualifying_initial_pods[p_idx])
                    claimed_pod_indices.add(p_idx)

        # Build topology sort key for nodes so Tier 3 keeps pods on the same rack/block/host contiguous.
        all_topo_keys: list[str] = []
        for t_doc in parsed_infra.topologies_by_name.values():
            for lv in ((t_doc.get("spec") or {}).get("levels") or []):
                if isinstance(lv, dict) and lv.get("nodeLabel") and lv["nodeLabel"] not in all_topo_keys:
                    all_topo_keys.append(str(lv["nodeLabel"]))

        def _pod_topo_sort_key(p_idx: int) -> tuple[Any, ...]:
            _p_ns, p_name, _ev_ep, pl, _del_ep = qualifying_initial_pods[p_idx]
            node_name = str(pl.get("placement") or "")
            n_labels = (((parsed_infra.nodes_by_name.get(node_name) or {}).get("metadata") or {}).get("labels")) or {}
            return tuple(str(n_labels.get(k) or "") for k in all_topo_keys) + (node_name, p_name)

        unclaimed_sorted = sorted(
            (
                idx
                for idx in range(len(qualifying_initial_pods))
                if idx not in claimed_pod_indices
                and not _is_aggregated_unmanaged_pod_payload(qualifying_initial_pods[idx][3])
            ),
            key=_pod_topo_sort_key,
        )

        # Pre-index unclaimed pods by (namespace, full_profile) and (namespace, accel_profile)
        # once in topology-contiguous order, with per-bucket cursors so homogeneous profiles run
        # in amortized O(P log P + W*K) instead of O(W^2).
        unclaimed_by_ns_full: dict[tuple[str, tuple[tuple[str, float], ...]], list[int]] = {}
        unclaimed_by_ns_accel: dict[tuple[str, tuple[tuple[str, float], ...]], list[int]] = {}
        for p_idx in unclaimed_sorted:
            p_ns_i = qualifying_initial_pods[p_idx][0]
            p_reqs_i = qualifying_initial_pods[p_idx][3].get("resourceRequest") or {}
            full_prof = _canonical_resource_profile(p_reqs_i)
            unclaimed_by_ns_full.setdefault((p_ns_i, full_prof), []).append(p_idx)
            accel_prof = _canonical_accel_profile(p_reqs_i)
            if accel_prof:
                unclaimed_by_ns_accel.setdefault((p_ns_i, accel_prof), []).append(p_idx)

        full_cursor: dict[tuple[str, tuple[tuple[str, float], ...]], int] = {}
        accel_cursor: dict[tuple[str, tuple[tuple[str, float], ...]], int] = {}

        # Tier 3: Resource-profile + topology-contiguous matching for hashed/translated traces.
        for c_idx, cand in enumerate(candidates):
            if matched_pods_by_cand[c_idx] or not cand.raw_obj:
                continue
            lq_chk, cq_chk = _resolve_cq_and_lq_for_candidate(
                cand, parsed_infra, manage_jobs_without_queue_name=opts.manage_jobs_without_queue_name
            )
            if not lq_chk or not cq_chk:
                continue
            ps_groups = _extract_workflow_podset_templates(cand.raw_obj, cand.kind)
            if not ps_groups:
                continue

            tentative_indices: list[int] = []
            tentative_set: set[int] = set()
            all_groups_matched = True
            for _ps_name, want_cnt, want_reqs, _is_tas in ps_groups:
                want_full = _canonical_resource_profile(want_reqs)
                want_accel = _canonical_accel_profile(want_reqs)
                chosen: list[int] = []
                full_key = (cand.namespace, want_full)
                f_bucket = unclaimed_by_ns_full.get(full_key)
                if f_bucket:
                    cur = full_cursor.get(full_key, 0)
                    while cur < len(f_bucket) and f_bucket[cur] in claimed_pod_indices:
                        cur += 1
                    full_cursor[full_key] = cur
                    scan = cur
                    while scan < len(f_bucket) and len(chosen) < want_cnt:
                        p_idx = f_bucket[scan]
                        scan += 1
                        if p_idx not in claimed_pod_indices and p_idx not in tentative_set:
                            chosen.append(p_idx)
                if len(chosen) < want_cnt and want_accel:
                    accel_key = (cand.namespace, want_accel)
                    a_bucket = unclaimed_by_ns_accel.get(accel_key)
                    if a_bucket:
                        chosen_set = set(chosen)
                        cur = accel_cursor.get(accel_key, 0)
                        while cur < len(a_bucket) and a_bucket[cur] in claimed_pod_indices:
                            cur += 1
                        accel_cursor[accel_key] = cur
                        scan = cur
                        while scan < len(a_bucket) and len(chosen) < want_cnt:
                            p_idx = a_bucket[scan]
                            scan += 1
                            if (
                                p_idx not in claimed_pod_indices
                                and p_idx not in tentative_set
                                and p_idx not in chosen_set
                            ):
                                chosen.append(p_idx)
                                chosen_set.add(p_idx)
                if not chosen:
                    all_groups_matched = False
                    break
                tentative_indices.extend(chosen)
                tentative_set.update(chosen)

            if all_groups_matched and tentative_indices:
                for p_idx in tentative_indices:
                    matched_pods_by_cand[c_idx].append(qualifying_initial_pods[p_idx])
                    claimed_pod_indices.add(p_idx)

    return candidates, matched_pods_by_cand, claimed_pod_indices


def _bootstrap_initial_deployment(
    cand: _AdmittedInitialCandidate,
    cand_pods: list[tuple[str, str, float, dict[str, Any], float | None]],
    *,
    lq_name: str,
    cq_name: str,
    parsed_infra: _ParsedInfra,
    rem_node_alloc: dict[str, dict[str, float]],
    opts: _InitialBuildOptions,
) -> InitialDeploymentBootstrap:
    """Materialize a t0 apps/v1 Deployment candidate into an InitialDeploymentBootstrap.

    Mutates `rem_node_alloc` in place when picking synthetic placements for unmatched admitted replicas.
    """
    dep_spec_raw = cand.raw_obj.get("spec") or {}
    raw_rep_val = dep_spec_raw.get("replicas")
    desired_replicas = max(0, int(raw_rep_val)) if raw_rep_val is not None else 1
    if cand.ready_replicas is not None:
        k_admitted = min(desired_replicas, max(0, int(cand.ready_replicas)))
        if k_admitted == 0 and cand_pods:
            k_admitted = min(desired_replicas, len(cand_pods))
    elif cand_pods:
        k_admitted = min(desired_replicas, len(cand_pods))
    else:
        k_admitted = desired_replicas

    ps_groups_dep = _extract_workflow_podset_templates(cand.raw_obj, "Deployment")
    if not ps_groups_dep and desired_replicas == 0 and isinstance(cand.raw_obj, dict):
        raw_dep_one = dict(cand.raw_obj)
        raw_dep_one["spec"] = {**(cand.raw_obj.get("spec") or {}), "replicas": 1}
        ps_groups_dep = _extract_workflow_podset_templates(raw_dep_one, "Deployment")
    dep_per_pod_reqs: dict[str, str] = (
        dict(ps_groups_dep[0][2]) if ps_groups_dep else {"cpu": "1", "memory": "1Gi"}
    )
    dep_is_tas = bool(ps_groups_dep[0][3]) if ps_groups_dep else False

    cq_doc_dep = parsed_infra.cqs_by_name[cq_name]
    flv_doc_dep = _resolve_candidate_flavor_doc(
        cq_doc_dep,
        parsed_infra,
        cand.exec_info.pod_set_assignments if cand.exec_info else [],
    )

    dep_placements = [str(pt[3].get("placement") or "") for pt in cand_pods[:k_admitted]]
    used_dep_nodes = {plc for plc in dep_placements if plc}
    while len(dep_placements) < k_admitted:
        chosen_node_dep = _pick_fitting_node_for_pod(
            parsed_infra,
            rem_node_alloc,
            dep_per_pod_reqs,
            flv_doc=flv_doc_dep,
            used_nodes=used_dep_nodes,
        )
        if chosen_node_dep:
            used_dep_nodes.add(chosen_node_dep)
        dep_placements.append(chosen_node_dep)

    dep_manifest = _prepare_deployment_manifest(
        cand.raw_obj,
        lq_name=lq_name,
        pause_image_override=opts.pause_image_override,
        override_workload_namespace=opts.override_workload_namespace,
        speedup=opts.speedup,
        min_pod_duration_sec=opts.min_pod_duration_sec,
        preserve_multikueue=opts.preserve_multikueue,
    )
    dep_meta = dep_manifest.setdefault("metadata", {})
    dep_labels = dict(dep_meta.get("labels") or {})
    applied_dep_name = str(dep_meta.get("name") or cand.name)

    raw_anns_dep = (cand.raw_obj.get("metadata") or {}).get("annotations") or {}
    pc_name_dep, prio_val_dep = _resolve_candidate_priority(
        cand,
        parsed_infra,
        labels=dep_labels,
        annotations=raw_anns_dep,
    )
    orig_age_dep = _compute_initial_age_sec(cand, opts.effective_start_epoch, opts.speedup)

    return InitialDeploymentBootstrap(
        namespace=cand.namespace,
        name=cand.name,
        applied_name=applied_dep_name,
        local_queue_name=lq_name,
        cluster_queue_name=cq_name,
        desired_replicas=desired_replicas,
        admitted_replicas=k_admitted,
        paused=bool((dep_manifest.get("spec") or {}).get("paused", False)),
        original_age_sec=orig_age_dep,
        placements=dep_placements,
        per_pod_requests=dep_per_pod_reqs,
        priority_class_name=pc_name_dep,
        priority=prio_val_dep,
        is_tas=dep_is_tas,
        manifest=dep_manifest,
        cq_doc=cq_doc_dep,
        flavors_by_name=dict(parsed_infra.flavors_by_name),
        topologies_by_name=dict(parsed_infra.topologies_by_name),
        nodes_by_name=dict(parsed_infra.nodes_by_name),
        scraped_pod_set_assignments=list(cand.exec_info.pod_set_assignments if cand.exec_info else []),
        incarnation_index=cand.incarnation_index,
    )


def _synthesize_missing_t0_pods(
    cand: _AdmittedInitialCandidate,
    cand_pods: list[tuple[str, str, float, dict[str, Any], float | None]],
    *,
    lq_name: str,
    cq_name: str,
    parsed_infra: _ParsedInfra,
    rem_node_alloc: dict[str, dict[str, float]],
    opts: _InitialBuildOptions,
) -> list[tuple[str, str, float, dict[str, Any], float | None]]:
    """Tier 4: Return `cand_pods` plus any synthesized missing t0 pods without mutating `cand_pods`.

    Mutates `rem_node_alloc` in place as synthesized pods reserve remaining node capacity.
    """
    out_pods = list(cand_pods)
    if cand.from_workflows_json and lq_name and cq_name:
        if cand.kind == "PodGroup":
            ps_groups_raw: dict[tuple[str, tuple[tuple[str, float], ...]], tuple[str, int, dict[str, str], bool]] = {}
            for m_obj in cand.member_objs:
                for m_ps, m_cnt, m_reqs, m_tas in _extract_workflow_podset_templates(m_obj, "Pod"):
                    gk_m = (m_ps, _canonical_resource_profile(m_reqs))
                    if gk_m in ps_groups_raw:
                        prev_ps, prev_cnt, prev_reqs, prev_tas = ps_groups_raw[gk_m]
                        ps_groups_raw[gk_m] = (prev_ps, prev_cnt + m_cnt, prev_reqs, prev_tas or m_tas)
                    else:
                        ps_groups_raw[gk_m] = (m_ps, m_cnt, m_reqs, m_tas)
            ps_groups = list(ps_groups_raw.values())
            if len(ps_groups) == 1 and cand.member_objs:
                pg_tot_str = _get_pod_meta_annotation_or_label(
                    cand.member_objs[0].get("metadata"),
                    "kueue.x-k8s.io/pod-group-total-count",
                )
                try:
                    pg_tot = int(pg_tot_str)
                except ValueError:
                    pg_tot = 0
                if pg_tot > ps_groups[0][1]:
                    ps_groups = [(ps_groups[0][0], pg_tot, ps_groups[0][2], ps_groups[0][3])]
        elif cand.raw_obj:
            ps_groups = _extract_workflow_podset_templates(cand.raw_obj, cand.kind)
        else:
            ps_groups = []
    else:
        ps_groups = []

    expected_total_pods = sum(cnt for (_n, cnt, _r, _t) in ps_groups)
    if not (ps_groups and len(out_pods) < expected_total_pods):
        return out_pods

    cq_doc_tmp = parsed_infra.cqs_by_name[cq_name]
    scraped_psas_tmp = cand.exec_info.pod_set_assignments if cand.exec_info else []
    flv_doc_default = _resolve_candidate_flavor_doc(cq_doc_tmp, parsed_infra, scraped_psas_tmp)

    allowed_ta_domains: dict[str, set[str]] = {}
    for s_psa in (cand.exec_info.pod_set_assignments if cand.exec_info else []):
        ta_obj = s_psa.get("topologyAssignment") if isinstance(s_psa, dict) else None
        if not isinstance(ta_obj, dict):
            continue
        ta_levels = [str(x) for x in (ta_obj.get("levels") or [])]
        for sl_obj in ta_obj.get("slices") or []:
            if not isinstance(sl_obj, dict):
                continue
            for l_idx, lv_obj in enumerate(sl_obj.get("valuesPerLevel") or []):
                if l_idx >= len(ta_levels) or not isinstance(lv_obj, dict):
                    continue
                lvl_key = ta_levels[l_idx]
                if lv_obj.get("universal") is not None:
                    allowed_ta_domains.setdefault(lvl_key, set()).add(str(lv_obj["universal"]))
                indiv = lv_obj.get("individual")
                if isinstance(indiv, dict):
                    pfx = str(indiv.get("prefix") or "")
                    sfx = str(indiv.get("suffix") or "")
                    for rt in indiv.get("roots") or []:
                        allowed_ta_domains.setdefault(lvl_key, set()).add(f"{pfx}{rt}{sfx}")

    wf_true_cand, wf_mult_cand = _extract_workflow_true_duration_and_multiplier(cand.raw_obj)
    synth_del_ep = _resolve_t0_pod_end_epoch(
        cand,
        None,
        opts=opts,
        wf_true_dur=wf_true_cand,
        wf_mult=wf_mult_cand,
        past_full_fallback="full_duration",
        allow_annotation_fallback=True,
    )
    # Allocate already-bound pods against ps_groups in two passes:
    # 1) Exact resource profile matches first,
    # 2) Remaining unmatched existing pods (e.g., when LimitRange defaults or mutating webhooks
    #    altered scraped pod requests relative to the workflow template) against remaining deficits
    #    so Tier 4 never synthesizes more than (expected_total_pods - len(out_pods)) pods.
    unmatched_existing: list[tuple[str, str, float, dict[str, Any], float | None]] = list(out_pods)
    group_have: list[int] = [0] * len(ps_groups)
    group_matched_reqs: list[dict[str, str] | None] = [None] * len(ps_groups)
    for g_i, (ps_name, cnt, reqs, _is_tas) in enumerate(ps_groups):
        prof_grp = _canonical_resource_profile(reqs)
        still_unmatched: list[tuple[str, str, float, dict[str, Any], float | None]] = []
        for pt_ex in unmatched_existing:
            if group_have[g_i] < cnt and _canonical_resource_profile(
                pt_ex[3].get("resourceRequest") or {}
            ) == prof_grp:
                group_have[g_i] += 1
            else:
                still_unmatched.append(pt_ex)
        unmatched_existing = still_unmatched
    for g_i, (ps_name, cnt, reqs, _is_tas) in enumerate(ps_groups):
        if not unmatched_existing or group_have[g_i] >= cnt:
            continue
        accel_grp = _canonical_accel_profile(reqs)
        # Prefer pods matching podSetName hint or accelerator profile, then any remaining pod.
        unmatched_existing.sort(
            key=lambda pt_ex: (
                0 if str(pt_ex[3].get("podSetName") or "") == ps_name else 1,
                0
                if accel_grp
                and _canonical_accel_profile(pt_ex[3].get("resourceRequest") or {}) == accel_grp
                else 1,
            )
        )
        take_cnt = min(cnt - group_have[g_i], len(unmatched_existing))
        if take_cnt > 0:
            sample_reqs = _extract_pod_resource_requests(unmatched_existing[0][3])
            if sample_reqs:
                group_matched_reqs[g_i] = sample_reqs
            group_have[g_i] += take_cnt
            del unmatched_existing[:take_cnt]

    synth_idx = len(out_pods)
    used_cand_nodes = {str(pt_c[3].get("placement") or "") for pt_c in out_pods}
    for g_i, (ps_name, cnt, reqs, is_tas) in enumerate(ps_groups):
        missing_cnt = max(0, cnt - group_have[g_i])
        eff_reqs = group_matched_reqs[g_i] if group_matched_reqs[g_i] is not None else reqs
        grp_flv_doc = (
            _resolve_candidate_flavor_doc(cq_doc_tmp, parsed_infra, scraped_psas_tmp, ps_name=ps_name)
            if scraped_psas_tmp
            else flv_doc_default
        )
        for _ in range(missing_cnt):
            chosen_node = _pick_fitting_node_for_pod(
                parsed_infra,
                rem_node_alloc,
                eff_reqs,
                flv_doc=grp_flv_doc,
                used_nodes=used_cand_nodes,
                allowed_ta_domains=allowed_ta_domains or None,
            )
            used_cand_nodes.add(chosen_node)
            synth_p_name = sanitize_k8s_name(
                f"{cand.name}-{ps_name}-{synth_idx}", max_len=MAX_K8S_NAME_LEN
            )
            synth_idx += 1
            out_pods.append(
                (
                    cand.namespace,
                    synth_p_name,
                    opts.t0_epoch,
                    {
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "name": synth_p_name,
                        "namespace": cand.namespace,
                        "placement": chosen_node,
                        "resourceRequest": dict(eff_reqs),
                        "podSetName": ps_name,
                        "isTAS": is_tas,
                    },
                    synth_del_ep,
                )
            )
    return out_pods


def _build_t0_resubmit_item(
    cand: _AdmittedInitialCandidate,
    *,
    c_idx: int,
    lq_name: str,
    admit_iso: str,
    exec_index: ExecutionTimeIndex,
    opts: _InitialBuildOptions,
) -> ScheduledWorkflowItem | None:
    """Build the dynamic `spec.suspend = True` resubmission manifest for a preemptable t0 workflow."""
    if not (cand.from_workflows_json and cand.raw_obj and cand.kind != "PodGroup"):
        return None
    raw_dur_full, found_idx, has_explicit_resub_ann = _resolve_workflow_exec_duration(
        cand.raw_obj,
        exec_index,
        orig_namespace=cand.orig_namespace,
        kind=cand.kind,
        name=cand.name,
        default_exec_sec=opts.default_exec_sec,
        interrupted_duration_multiplier=opts.interrupted_duration_multiplier,
        interrupted_duration_override=opts.interrupted_duration_override,
        creation_epoch=cand.creation_epoch,
        incarnation_index=cand.incarnation_index,
    )
    return _build_scheduled_workflow_item(
        raw_obj=cand.raw_obj,
        kind=cand.kind,
        name=cand.name,
        namespace=cand.namespace,
        local_queue_name=lq_name,
        workload_state="NotAdmitted",
        trigger_reason="preempted_after_initial_admission",
        event_timestamp=admit_iso,
        raw_offset_sec=0.0,
        raw_offset_from_t0_sec=0.0,
        seq=100000 + c_idx,
        raw_duration_sec=raw_dur_full,
        indexed_from_execution_time=found_idx,
        creation_epoch=cand.creation_epoch if cand.creation_epoch is not None else opts.t0_epoch,
        incarnation_index=cand.incarnation_index,
        has_explicit_pod_exec_annotation=has_explicit_resub_ann,
        speedup=opts.speedup,
        min_pod_duration_sec=opts.min_pod_duration_sec,
        pause_image_override=opts.pause_image_override,
        override_workload_namespace=opts.override_workload_namespace,
        preserve_multikueue=opts.preserve_multikueue,
        scale_by_waves=bool(found_idx or not has_explicit_resub_ann),
        extra_pod_annotations={"kueue-optimizer.gke.io/preempted-t0-resubmit": "true"},
    )


@dataclass(frozen=True)
class _WorkloadChunkContext:
    """Shared per-chunk context passed from `_materialize_initial_workload_chunks` to `_build_podset_spec_and_members`."""

    wl_k8s_name: str
    lq_name: str
    pc_name: str
    total_group_pods: int
    total_groups: int
    cq_doc: dict[str, Any]
    parsed_infra: _ParsedInfra
    wf_true_dur: float | None
    wf_mult: float | None
    opts: _InitialBuildOptions


def _build_podset_spec_and_members(
    cand: _AdmittedInitialCandidate,
    pts: list[tuple[str, str, float, dict[str, Any], float | None]],
    *,
    role_hash: str,
    ps_hint: str,
    group_index: int,
    ns_used_pods: set[str],
    ctx: _WorkloadChunkContext,
) -> tuple[dict[str, Any], dict[str, Any], list[InitialPodSpec], bool]:
    """Build one PodSet spec, PodSetAssignment, and member InitialPodSpecs for a t0 Workload chunk.

    Mutates `ns_used_pods` in place as pod names are allocated.
    """
    ns = cand.namespace
    opts = ctx.opts
    rep_reqs = _extract_pod_resource_requests(pts[0][3])
    placements = [str(pt[3].get("placement") or "") for pt in pts]
    scraped_psas = cand.exec_info.pod_set_assignments if cand.exec_info else []
    psa, psa_uses_tas = _resolve_podset_assignment_for_group(
        role_hash=role_hash,
        count=len(pts),
        reqs=rep_reqs,
        placements=placements,
        cq_doc=ctx.cq_doc,
        parsed_infra=ctx.parsed_infra,
        scraped_psas=scraped_psas,
        ps_hint=ps_hint,
        group_index=group_index,
        total_groups=ctx.total_groups,
    )

    wf_extra_tols = _tolerations_from_workflow_obj(cand.raw_obj, cand.kind)
    first_placed_node = next((p for p in placements if p), "")
    group_extra_tols: list[dict[str, Any]] = list(wf_extra_tols)
    ps_member_specs: list[InitialPodSpec] = []
    for p_ns, p_name, _ev_ep, pl, del_ep in pts:
        eff_del_ep = _resolve_t0_pod_end_epoch(
            cand,
            del_ep,
            opts=opts,
            wf_true_dur=ctx.wf_true_dur,
            wf_mult=ctx.wf_mult,
        )
        rem_compressed, is_inf, exec_str = _compute_compressed_pod_duration(
            opts.effective_start_epoch, eff_del_ep, opts=opts
        )
        placement = str(pl.get("placement") or "")
        if psa_uses_tas and not placement and first_placed_node:
            placement = first_placed_node
        k8s_pod_name = _allocate_k8s_name(p_name, ns_used_pods)

        p_labels: dict[str, str] = {
            "kueue-optimizer.gke.io/initial-pod": "true",
            "kueue-optimizer.gke.io/testrunner": "true",
            "kueue.x-k8s.io/managed": "true",
            "kueue.x-k8s.io/pod-group-name": ctx.wl_k8s_name,
            "kueue.x-k8s.io/queue-name": ctx.lq_name,
        }
        if ctx.pc_name:
            p_labels["kueue.x-k8s.io/priority-class"] = ctx.pc_name

        p_anns: dict[str, str] = {
            "kueue.x-k8s.io/pod-group-total-count": str(ctx.total_group_pods),
            "kueue.x-k8s.io/role-hash": role_hash,
            "kueue.x-k8s.io/retriable-in-group": "false",
            "kueue.x-k8s.io/workload": ctx.wl_k8s_name,
            "kueue-optimizer.gke.io/pod-execution-time-seconds": exec_str,
            "kueue-optimizer.gke.io/original-name": p_name,
            "kueue-optimizer.gke.io/original-namespace": p_ns,
        }
        if psa_uses_tas:
            p_anns["kueue.x-k8s.io/podset-unconstrained-topology"] = "true"
        if is_inf:
            p_anns["kueue-optimizer.gke.io/infinite-duration"] = "true"

        node_tols = _tolerations_from_node_taints(ctx.parsed_infra.nodes_by_name.get(placement))
        pod_extra_tols = wf_extra_tols + node_tols
        group_extra_tols.extend(node_tols)
        pod_manifest = _build_kwok_pause_pod_manifest(
            name=k8s_pod_name,
            namespace=ns,
            labels=p_labels,
            annotations=p_anns,
            pause_img=opts.pause_img,
            reqs=rep_reqs,
            placement=placement,
            extra_tolerations=pod_extra_tols,
        )
        ps_member_specs.append(
            InitialPodSpec(
                name=k8s_pod_name,
                namespace=ns,
                placement=placement,
                resource_request=dict(rep_reqs),
                remaining_duration_sec=rem_compressed,
                is_infinite=is_inf,
                manifest=pod_manifest,
            )
        )

    rep_exec_str = format_pod_execution_seconds(
        max(p.remaining_duration_sec for p in ps_member_specs),
        min_seconds=opts.min_pod_duration_sec,
    )
    tpl_labels = {
        "kueue.x-k8s.io/managed": "true",
        "kueue.x-k8s.io/pod-group-name": ctx.wl_k8s_name,
        "kueue.x-k8s.io/queue-name": ctx.lq_name,
    }
    if ctx.pc_name:
        tpl_labels["kueue.x-k8s.io/priority-class"] = ctx.pc_name
    tpl_anns = {
        "kueue.x-k8s.io/pod-group-total-count": str(ctx.total_group_pods),
        "kueue.x-k8s.io/role-hash": role_hash,
        "kueue.x-k8s.io/retriable-in-group": "false",
        "kueue-optimizer.gke.io/pod-execution-time-seconds": rep_exec_str,
    }
    if psa_uses_tas:
        tpl_anns["kueue.x-k8s.io/podset-unconstrained-topology"] = "true"
    if all(p.is_infinite for p in ps_member_specs):
        tpl_anns["kueue-optimizer.gke.io/infinite-duration"] = "true"

    ps_spec_entry: dict[str, Any] = {
        "name": role_hash,
        "count": len(pts),
        "template": {
            "metadata": {
                "labels": tpl_labels,
                "annotations": tpl_anns,
            },
            "spec": _build_kwok_pause_pod_spec(
                opts.pause_img,
                rep_reqs,
                extra_tolerations=group_extra_tols,
            ),
        },
    }
    if psa_uses_tas:
        ps_spec_entry["topologyRequest"] = {"unconstrained": True}
    return ps_spec_entry, psa, ps_member_specs, psa_uses_tas


def _materialize_initial_workload_chunks(
    cand: _AdmittedInitialCandidate,
    cand_pods: list[tuple[str, str, float, dict[str, Any], float | None]],
    *,
    c_idx: int,
    lq_name: str,
    cq_name: str,
    parsed_infra: _ParsedInfra,
    used_wl_names_by_ns: dict[str, set[str]],
    used_pod_names_by_ns: dict[str, set[str]],
    admit_iso: str,
    resubmit_item: ScheduledWorkflowItem | None,
    opts: _InitialBuildOptions,
) -> list[InitialWorkloadPodGroup]:
    """Group a t0 candidate's pods into <=8-PodSet InitialWorkloadPodGroups.

    Mutates `used_wl_names_by_ns` and `used_pod_names_by_ns` in place as per-namespace name registries.
    """
    ns = cand.namespace
    cq_doc = parsed_infra.cqs_by_name[cq_name]

    # Group pods by `(podSetName_hint, canonical_reqs)` so every PodSet has strictly homogeneous per-pod requests,
    # guaranteeing Kueue's `WorkloadWebhook` `resourceUsage % count == 0` invariant.
    grouped_pods: dict[tuple[str, tuple[tuple[str, float], ...]], list[tuple[str, str, float, dict[str, Any], float | None]]] = {}
    for pt in cand_pods:
        pl = pt[3]
        reqs_raw = _extract_pod_resource_requests(pl)
        ps_hint = str(pl.get("podSetName") or "main")
        g_key = (ps_hint, _canonical_resource_profile(reqs_raw))
        grouped_pods.setdefault(g_key, []).append(pt)

    # Kueue's Workload CRD limits `spec.podSets` to `MaxItems=8`; chunk into <=8-PodSet PodGroups if ever needed.
    group_entries = list(grouped_pods.items())
    chunks = [group_entries[i : i + 8] for i in range(0, len(group_entries), 8)]

    raw_meta = (cand.raw_obj.get("metadata") or {}) if isinstance(cand.raw_obj, dict) else {}
    pc_name, prio_val = _resolve_candidate_priority(
        cand,
        parsed_infra,
        labels=raw_meta.get("labels") or {},
        annotations=raw_meta.get("annotations") or {},
        fallback_when_named=1000 - c_idx,
    )

    if cand.kind == "PodGroup":
        base_wl_raw = (cand.exec_info.workload_name if cand.exec_info and cand.exec_info.workload_name else "") or (
            cand.name if cand.name else f"pg-init-{c_idx}"
        )
    elif cand.from_workflows_json and cand.raw_obj:
        base_wl_raw = f"t0pg-{cand.name}" if cand.name else f"t0pg-init-{c_idx}"
    else:
        base_wl_raw = (cand.exec_info.workload_name if cand.exec_info and cand.exec_info.workload_name else "") or (
            f"pg-{cand.name}" if cand.name else f"pg-init-{c_idx}"
        )

    cand_wf_true_dur, cand_wf_mult = _extract_workflow_true_duration_and_multiplier(cand.raw_obj)
    out_workloads: list[InitialWorkloadPodGroup] = []
    orig_age_sec = _compute_initial_age_sec(cand, opts.effective_start_epoch, opts.speedup)

    for chunk_idx, chunk in enumerate(chunks):
        cand_wl_base = base_wl_raw if len(chunks) == 1 else f"{base_wl_raw}-{chunk_idx}"
        ns_used_wls = used_wl_names_by_ns.setdefault(ns, set())
        wl_k8s_name = _allocate_k8s_name(cand_wl_base, ns_used_wls, prefix="pg", allow_dots=False)

        total_group_pods = sum(len(pts) for (_gk, pts) in chunk)
        pod_sets_spec: list[dict[str, Any]] = []
        pod_set_assignments: list[dict[str, Any]] = []
        group_pod_specs: list[InitialPodSpec] = []
        any_tas_in_wl = False
        ns_used_pods = used_pod_names_by_ns.setdefault(ns, set())

        chunk_ctx = _WorkloadChunkContext(
            wl_k8s_name=wl_k8s_name,
            lq_name=lq_name,
            pc_name=pc_name,
            total_group_pods=total_group_pods,
            total_groups=len(chunk),
            cq_doc=cq_doc,
            parsed_infra=parsed_infra,
            wf_true_dur=cand_wf_true_dur,
            wf_mult=cand_wf_mult,
            opts=opts,
        )
        for g_idx, ((ps_hint, _prof), pts) in enumerate(chunk):
            role_hash = hashlib.sha256(f"{g_idx}:{ps_hint}:{_prof!r}".encode("utf-8")).hexdigest()[:8]
            ps_spec_entry, psa, ps_member_specs, psa_uses_tas = _build_podset_spec_and_members(
                cand,
                pts,
                role_hash=role_hash,
                ps_hint=ps_hint,
                group_index=g_idx,
                ns_used_pods=ns_used_pods,
                ctx=chunk_ctx,
            )
            if psa_uses_tas:
                any_tas_in_wl = True
            pod_sets_spec.append(ps_spec_entry)
            pod_set_assignments.append(psa)
            group_pod_specs.extend(ps_member_specs)

        wl_labels: dict[str, str] = {
            "kueue-optimizer.gke.io/initial-workload": "true",
            "kueue-optimizer.gke.io/testrunner": "true",
        }
        if pc_name:
            wl_labels["kueue.x-k8s.io/priority-class"] = pc_name

        wl_spec: dict[str, Any] = {
            "active": True,
            "queueName": lq_name,
            "priority": int(prio_val if prio_val is not None else 0),
            "podSets": pod_sets_spec,
        }
        if pc_name:
            wl_spec["priorityClassRef"] = {
                "group": "kueue.x-k8s.io",
                "kind": "WorkloadPriorityClass",
                "name": pc_name,
            }

        wl_manifest: dict[str, Any] = {
            "apiVersion": "kueue.x-k8s.io/v1beta2",
            "kind": "Workload",
            "metadata": {
                "name": wl_k8s_name,
                "namespace": ns,
                "labels": wl_labels,
                "annotations": {
                    "kueue.x-k8s.io/is-group-workload": "true",
                    "kueue-optimizer.gke.io/original-owner-kind": cand.kind,
                    "kueue-optimizer.gke.io/original-owner-name": cand.name,
                },
            },
            "spec": wl_spec,
        }
        wl_status: dict[str, Any] = {
            "admission": {
                "clusterQueue": cq_name,
                "podSetAssignments": pod_set_assignments,
            },
            "conditions": [
                {
                    "type": "QuotaReserved",
                    "status": "True",
                    "reason": "QuotaReserved",
                    "message": "Pre-admitted initial running workload at scenario start",
                    "lastTransitionTime": admit_iso,
                    "observedGeneration": 1,
                },
                {
                    "type": "Admitted",
                    "status": "True",
                    "reason": "Admitted",
                    "message": "Pre-admitted initial running workload at scenario start",
                    "lastTransitionTime": admit_iso,
                    "observedGeneration": 1,
                },
                {
                    "type": "PodsReady",
                    "status": "True",
                    "reason": "Started",
                    "message": "All pods reached readiness and the workload is running",
                    "lastTransitionTime": admit_iso,
                    "observedGeneration": 1,
                },
            ],
        }

        raw_parent_doc: dict[str, Any] = {}
        if chunk_idx == 0 and opts.preserve_multikueue and cand.from_workflows_json and cand.raw_obj and cand.kind != "PodGroup":
            rep_rem_sec = (
                max((p.remaining_duration_sec for p in group_pod_specs), default=opts.min_pod_duration_sec)
                if group_pod_specs
                else opts.min_pod_duration_sec
            )
            all_pods_infinite = bool(group_pod_specs) and all(p.is_infinite for p in group_pod_specs)
            rep_exec_p = format_pod_execution_seconds(rep_rem_sec, min_seconds=opts.min_pod_duration_sec)
            raw_parent_doc, _ = _inject_pod_execution_time_and_sanitize_workflow(
                raw_obj=cand.raw_obj,
                exec_str=rep_exec_p,
                raw_duration_sec=rep_rem_sec * opts.speedup,
                compressed_duration_sec=rep_rem_sec,
                pause_image_override=opts.pause_image_override,
                override_namespace=opts.override_workload_namespace,
                extra_pod_annotations={"kueue-optimizer.gke.io/infinite-duration": "true"} if all_pods_infinite else None,
                speedup=opts.speedup,
                scale_by_waves=not all_pods_infinite,
                min_pod_duration_sec=opts.min_pod_duration_sec,
                preserve_multikueue=True,
                local_queue_name=cand.local_queue_name,
            )

        exec_inf = cand.exec_info
        raw_lbls = (cand.raw_obj.get("metadata") or {}).get("labels") or {} if isinstance(cand.raw_obj, dict) else {}
        raw_anns = (cand.raw_obj.get("metadata") or {}).get("annotations") or {} if isinstance(cand.raw_obj, dict) else {}
        # Use the initial (t0) assigned cluster from assigned_cluster_history[0] rather than
        # last-write-wins assigned_cluster_name so t0 failover workloads bootstrap on their t0 worker.
        exec_initial_cluster = (
            (
                exec_inf.assigned_cluster_history[0]
                if getattr(exec_inf, "assigned_cluster_history", None)
                else exec_inf.assigned_cluster_name
            )
            if exec_inf
            else ""
        )
        assigned_cluster = exec_initial_cluster or cand.assigned_cluster_name
        mk_origin = (
            (exec_inf.multi_kueue_origin if exec_inf else "")
            or cand.multi_kueue_origin
            or str(raw_lbls.get("kueue.x-k8s.io/multikueue-origin") or "")
            or str(raw_anns.get("kueue.x-k8s.io/multikueue-origin") or "")
        )
        mk_origin_uid = (
            str(getattr(exec_inf, "multi_kueue_origin_uid", "") or "")
            or cand.multi_kueue_origin_uid
            or str(raw_lbls.get("kueue.x-k8s.io/multikueue-origin-uid") or "")
            or str(raw_anns.get("kueue.x-k8s.io/multikueue-origin-uid") or "")
        )
        prebuilt_wl = (
            (exec_inf.prebuilt_workload_name if exec_inf else "")
            or cand.prebuilt_workload_name
            or str(raw_lbls.get("kueue.x-k8s.io/prebuilt-workload-name") or raw_anns.get("kueue.x-k8s.io/prebuilt-workload-name") or "")
        )
        scraped_wl = (
            (exec_inf.workload_name if exec_inf else "")
            or cand.scraped_workload_name
            or str(raw_anns.get("kueue.x-k8s.io/workload") or "")
        )

        out_workloads.append(
            InitialWorkloadPodGroup(
                workload_name=wl_k8s_name,
                namespace=ns,
                local_queue_name=lq_name,
                cluster_queue_name=cq_name,
                owner_kind=cand.kind,
                owner_name=cand.name,
                priority_class_name=pc_name,
                priority=prio_val,
                is_tas=any_tas_in_wl,
                pods=group_pod_specs,
                workload_manifest=wl_manifest,
                workload_status=wl_status,
                resubmit_item=resubmit_item if chunk_idx == 0 else None,
                original_age_sec=orig_age_sec,
                assigned_cluster_name=assigned_cluster,
                multi_kueue_origin=mk_origin,
                multi_kueue_origin_uid=mk_origin_uid,
                prebuilt_workload_name=prebuilt_wl,
                scraped_workload_name=scraped_wl,
                chunk_index=chunk_idx,
                chunk_count=len(chunks),
                raw_parent_manifest=raw_parent_doc,
                scraped_pod_set_assignments=list(exec_inf.pod_set_assignments) if exec_inf else [],
                cq_doc=cq_doc,
            )
        )

    return out_workloads


def _build_initial_infra_pods(
    qualifying_initial_pods: list[tuple[str, str, float, dict[str, Any], float | None]],
    claimed_pod_indices: set[int],
    *,
    opts: _InitialBuildOptions,
    nodes_by_name: dict[str, dict[str, Any]] | None = None,
) -> list[InitialPodSpec]:
    """Convert unclaimed qualifying t0 pods into Class 2 non-Kueue infrastructure pods."""
    initial_infra_pods: list[InitialPodSpec] = []
    used_infra_pod_names: set[str] = set()
    node_map = nodes_by_name or {}
    for p_idx, (p_ns, p_name, _ev_epoch, pl, del_ep) in enumerate(qualifying_initial_pods):
        if p_idx in claimed_pod_indices:
            continue
        rem_compressed, is_inf, exec_str = _compute_compressed_pod_duration(
            opts.effective_start_epoch, del_ep, opts=opts
        )
        placement = str(pl.get("placement") or "")
        reqs = _extract_pod_resource_requests(pl)
        is_agg = _is_aggregated_unmanaged_pod_payload(pl)
        agg_count = max(1, int(pl["aggregatedPodCount"])) if is_agg else 1
        k8s_pod_name = _allocate_k8s_name(p_name, used_infra_pod_names)
        p_anns: dict[str, str] = {
            "kueue-optimizer.gke.io/pod-execution-time-seconds": exec_str,
            "kueue-optimizer.gke.io/original-name": p_name,
            "kueue-optimizer.gke.io/original-namespace": p_ns,
            **({"kueue-optimizer.gke.io/infinite-duration": "true"} if is_inf else {}),
            **({"kueue-optimizer.gke.io/aggregated-pod-count": str(agg_count)} if is_agg else {}),
        }
        node_tols = _tolerations_from_node_taints(node_map.get(placement))
        pod_manifest = _build_kwok_pause_pod_manifest(
            name=k8s_pod_name,
            namespace=opts.infra_pods_namespace,
            labels={
                "kueue-optimizer.gke.io/initial-pod": "true",
                "kueue-optimizer.gke.io/testrunner": "true",
            },
            annotations=p_anns,
            pause_img=opts.pause_img,
            reqs=reqs,
            placement=placement,
            extra_tolerations=node_tols,
        )
        initial_infra_pods.append(
            InitialPodSpec(
                name=k8s_pod_name,
                namespace=opts.infra_pods_namespace,
                placement=placement,
                resource_request=reqs,
                remaining_duration_sec=rem_compressed,
                is_infinite=is_inf,
                manifest=pod_manifest,
                aggregated_pod_count=agg_count,
            )
        )
    return initial_infra_pods


def _build_initial_workloads_and_pods(
    parsed_infra: _ParsedInfra,
    admitted_candidates: list[_AdmittedInitialCandidate],
    scheduled_workflows: list[ScheduledWorkflowItem],
    scheduled_deletions: list[ScheduledWorkflowDeletion],
    earliest_admit_by_ns: dict[str, float],
    exec_index: ExecutionTimeIndex,
    *,
    opts: _InitialBuildOptions,
    suppressed_worker_mk_keys: set[tuple[str, str]] | None = None,
    suppressed_worker_mk_names_by_ns: dict[str, set[str]] | None = None,
) -> tuple[
    list[InitialWorkloadPodGroup],
    list[InitialDeploymentBootstrap],
    list[InitialPodSpec],
    list[ScheduledWorkflowItem],
    int,
]:
    """Partition t0 running state into pre-admitted Kueue workloads/Deployments and non-Kueue infra-pods."""
    not_admitted_wf_names = [
        (w.namespace, w.name) for w in scheduled_workflows if w.trigger_reason == "initial_not_admitted"
    ]

    scheduled_not_admitted_owners: set[tuple[str, str]] = set()
    if suppressed_worker_mk_keys:
        scheduled_not_admitted_owners.update(suppressed_worker_mk_keys)
    for sw in scheduled_workflows:
        if sw.trigger_reason == "initial_not_admitted":
            scheduled_not_admitted_owners.add((sw.namespace, sw.name))
            if sw.object_kind == "Pod":
                pg_n = _get_pod_meta_annotation_or_label(
                    sw.manifest.get("metadata"),
                    "kueue.x-k8s.io/pod-group-name",
                )
                if pg_n:
                    scheduled_not_admitted_owners.add((sw.namespace, pg_n))

    mk_names_by_ns = suppressed_worker_mk_names_by_ns if suppressed_worker_mk_names_by_ns is not None else {}
    post_t0_suppressed_mk_keys: set[tuple[str, str]] = set()
    preempt_epoch_overrides: dict[int, float] = {}
    next_post_t0_seq = max((w.seq for w in scheduled_workflows), default=0) + 1
    active_candidates, post_t0_items, superseded_preempt_seqs = _partition_admitted_candidates(
        admitted_candidates,
        scheduled_not_admitted_owners,
        exec_index,
        next_post_t0_seq=next_post_t0_seq,
        opts=opts,
        suppressed_worker_mk_keys=suppressed_worker_mk_keys,
        suppressed_worker_mk_names_out=mk_names_by_ns,
        suppressed_worker_mk_keys_out=post_t0_suppressed_mk_keys,
        preempt_epoch_overrides_out=preempt_epoch_overrides,
    )
    if preempt_epoch_overrides:
        for sw in scheduled_workflows:
            override_ep = preempt_epoch_overrides.get(sw.seq)
            if override_ep is not None:
                raw_off = max(0.0, override_ep - opts.t0_epoch)
                sw.raw_offset_from_t0_sec = raw_off
                sw.raw_offset_sec = raw_off
                sw.target_wall_offset_sec = raw_off / opts.speedup
                sw.event_timestamp = datetime.fromtimestamp(override_ep, tz=timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%S.%fZ"
                )
    if post_t0_items:
        scheduled_workflows.extend(post_t0_items)
    scheduled_not_admitted_owners.update(post_t0_suppressed_mk_keys)

    seen_not_admitted = set(not_admitted_wf_names)
    for pair in (
        *((s_ns, s_name) for s_ns, s_names in mk_names_by_ns.items() for s_name in s_names),
        *sorted(suppressed_worker_mk_keys or ()),
        *sorted(post_t0_suppressed_mk_keys),
    ):
        if pair not in seen_not_admitted:
            not_admitted_wf_names.append(pair)
            seen_not_admitted.add(pair)

    # Resolve latest pre-start Pod Update payloads (e.g. unmanaged-pods-* updates between t0 and
    # a jumped effective_start_epoch) before selecting qualifying initial running pods.
    resolved_pod_incarnations: list[tuple[str, str, float, dict[str, Any], float | None]] | None = None
    if parsed_infra.pod_incarnations:
        if parsed_infra.pod_update_history:
            pod_upd_cutoff = max(opts.effective_start_epoch, opts.window_anchor_epoch + opts.initial_window_sec) + 1e-6
            resolved_pod_incarnations = []
            for p_ns_i, p_name_i, start_ep_i, base_pl_i, del_ep_i in parsed_infra.pod_incarnations:
                eff_pl_i = base_pl_i
                hist = parsed_infra.pod_update_history.get((p_ns_i, p_name_i, float(start_ep_i)))
                if hist:
                    latest_pl: dict[str, Any] | None = None
                    for u_ep, u_pl in hist:
                        if u_ep <= pod_upd_cutoff:
                            latest_pl = u_pl
                    if latest_pl is not None:
                        merged_pl = dict(latest_pl)
                        if not merged_pl.get("schedulingTime") and base_pl_i.get("schedulingTime"):
                            merged_pl["schedulingTime"] = base_pl_i["schedulingTime"]
                        if not merged_pl.get("firstNoticeTime") and base_pl_i.get("firstNoticeTime"):
                            merged_pl["firstNoticeTime"] = base_pl_i["firstNoticeTime"]
                        eff_pl_i = merged_pl
                resolved_pod_incarnations.append((p_ns_i, p_name_i, start_ep_i, eff_pl_i, del_ep_i))
        else:
            resolved_pod_incarnations = parsed_infra.pod_incarnations

    qualifying_initial_pods, expired_initial_pods_count = filter_initial_running_pods(
        parsed_infra.pod_new_events,
        parsed_infra.pod_delete_epochs,
        t0_epoch=opts.window_anchor_epoch,
        effective_start_epoch=opts.effective_start_epoch,
        initial_window_sec=opts.initial_window_sec,
        not_admitted_workflow_names=not_admitted_wf_names,
        earliest_admit_by_ns=earliest_admit_by_ns,
        strict_timestamps=True,
        pod_incarnations=resolved_pod_incarnations,
    )

    active_candidates, matched_pods_by_cand, claimed_pod_indices = _match_initial_pods_to_candidates(
        active_candidates,
        qualifying_initial_pods,
        parsed_infra,
        exec_index,
        scheduled_not_admitted_owners,
        opts=opts,
    )

    # Track remaining allocatable resources per node so synthetic missing-pod placement fits cleanly.
    rem_node_alloc: dict[str, dict[str, float]] = {}
    for n_name, n_doc in parsed_infra.nodes_by_name.items():
        alloc = ((n_doc.get("status") or {}).get("allocatable")) or {}
        rem_node_alloc[n_name] = {rk: parse_k8s_quantity(rv, rk) for rk, rv in alloc.items()}
    for _p_ns, _p_name, _ev_ep, pl, _del_ep in qualifying_initial_pods:
        plc = str(pl.get("placement") or "")
        if plc in rem_node_alloc:
            for rk, rv in (pl.get("resourceRequest") or {}).items():
                rem_node_alloc[plc][rk] = rem_node_alloc[plc].get(rk, 0.0) - parse_k8s_quantity(rv, rk)

    initial_workloads: list[InitialWorkloadPodGroup] = []
    initial_deployments: list[InitialDeploymentBootstrap] = []
    used_wl_names_by_ns: dict[str, set[str]] = {}
    used_pod_names_by_ns: dict[str, set[str]] = {}
    admit_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    # Pre-index qualifying pods and scheduled deletions for O(1) release and deletion wiring.
    pod_indices_by_key: dict[tuple[str, str, float], list[int]] = {}
    for p_idx_i, pt_i in enumerate(qualifying_initial_pods):
        pod_indices_by_key.setdefault((pt_i[0], pt_i[1], pt_i[2]), []).append(p_idx_i)
    deletions_by_cand_key: dict[tuple[str, str, str, int], list[ScheduledWorkflowDeletion]] = {}
    for del_ev in scheduled_deletions:
        deletions_by_cand_key.setdefault(
            (del_ev.namespace, del_ev.object_kind, del_ev.name, del_ev.incarnation_index), []
        ).append(del_ev)

    for c_idx, cand in enumerate(active_candidates):
        lq_name, cq_name = _resolve_cq_and_lq_for_candidate(
            cand, parsed_infra, manage_jobs_without_queue_name=opts.manage_jobs_without_queue_name
        )
        cand_pods = list(matched_pods_by_cand.get(c_idx) or [])

        if cand.kind == "Deployment" and cand.from_workflows_json and cand.raw_obj and lq_name and cq_name:
            initial_deployments.append(
                _bootstrap_initial_deployment(
                    cand,
                    cand_pods,
                    lq_name=lq_name,
                    cq_name=cq_name,
                    parsed_infra=parsed_infra,
                    rem_node_alloc=rem_node_alloc,
                    opts=opts,
                )
            )
            if cand.preempt_item is not None:
                superseded_preempt_seqs.add(cand.preempt_item.seq)
            continue

        cand_pods = _synthesize_missing_t0_pods(
            cand,
            cand_pods,
            lq_name=lq_name,
            cq_name=cq_name,
            parsed_infra=parsed_infra,
            rem_node_alloc=rem_node_alloc,
            opts=opts,
        )

        if not cand_pods or not lq_name or not cq_name:
            # Cannot form a valid ClusterQueue-backed PodGroup: release any claimed pods back to Class 2 infra-pods!
            if cand_pods:
                for p in cand_pods:
                    for p_idx in pod_indices_by_key.get((p[0], p[1], p[2]), ()):
                        claimed_pod_indices.discard(p_idx)
            continue

        resubmit_item = _build_t0_resubmit_item(
            cand,
            c_idx=c_idx,
            lq_name=lq_name,
            admit_iso=admit_iso,
            exec_index=exec_index,
            opts=opts,
        )
        chunk_wls = _materialize_initial_workload_chunks(
            cand,
            cand_pods,
            c_idx=c_idx,
            lq_name=lq_name,
            cq_name=cq_name,
            parsed_infra=parsed_infra,
            used_wl_names_by_ns=used_wl_names_by_ns,
            used_pod_names_by_ns=used_pod_names_by_ns,
            admit_iso=admit_iso,
            resubmit_item=resubmit_item,
            opts=opts,
        )
        if cand.deleted_epoch is not None and cand.deleted_epoch > opts.effective_start_epoch + 1e-6 and chunk_wls:
            chunk_wl_names = tuple(cw.workload_name for cw in chunk_wls)
            first_wl_name = chunk_wl_names[0]
            for del_ev in deletions_by_cand_key.get(
                (cand.namespace, cand.kind, cand.name, cand.incarnation_index), ()
            ):
                if not del_ev.initial_workload_name:
                    del_ev.initial_workload_name = first_wl_name
                if not del_ev.initial_workload_names:
                    del_ev.initial_workload_names = chunk_wl_names
        initial_workloads.extend(chunk_wls)
        if cand.preempt_item is not None:
            superseded_preempt_seqs.add(cand.preempt_item.seq)

    # Order initial running workloads oldest-first so Kueue admission/creation order matches trace seniority.
    initial_workloads.sort(key=lambda iwl: (-iwl.original_age_sec, iwl.workload_name))
    initial_deployments.sort(key=lambda idep: (-idep.original_age_sec, idep.applied_name))

    # Remove any static historical preemption resubmissions now handled dynamically on Evicted=True,
    # and keep scheduled_workflows sorted by (target_wall_offset_sec, creation_epoch, raw_offset_from_t0_sec, seq).
    if superseded_preempt_seqs:
        scheduled_workflows = [w for w in scheduled_workflows if w.seq not in superseded_preempt_seqs]
    _sort_scheduled_workflows(scheduled_workflows)

    initial_infra_pods = _build_initial_infra_pods(
        qualifying_initial_pods,
        claimed_pod_indices,
        opts=opts,
        nodes_by_name=parsed_infra.nodes_by_name,
    )

    return (
        initial_workloads,
        initial_deployments,
        initial_infra_pods,
        scheduled_workflows,
        expired_initial_pods_count,
    )


def _schedule_post_t0_non_kueue_pods(
    parsed_infra: _ParsedInfra,
    scheduled_workflows: list[ScheduledWorkflowItem],
    initial_workloads: list[InitialWorkloadPodGroup],
    initial_deployments: list[InitialDeploymentBootstrap] | None = None,
    *,
    opts: _InitialBuildOptions,
    initial_pods: list[InitialPodSpec] | None = None,
    suppressed_worker_mk_names_by_ns: dict[str, set[str]] | None = None,
) -> None:
    """Schedule post-t0 non-Kueue pods into infra_pods_namespace without duplicating Kueue workflow pods."""
    pod_entries: list[tuple[str, str, float, dict[str, Any], float | None]] = (
        list(parsed_infra.pod_incarnations)
        if parsed_infra.pod_incarnations
        else [
            (p_ns, p_name, ev_ep, pl, parsed_infra.pod_delete_epochs.get((p_ns, p_name)))
            for (p_ns, p_name), (ev_ep, pl) in parsed_infra.pod_new_events.items()
        ]
    )
    has_any_enriched_linkage = any(
        bool(pl.get("workloadName") or pl.get("ownerName"))
        for (_p_ns, _p_name, _ep, pl, _del_ep) in pod_entries
    )
    kueue_wf_names_by_ns: dict[str, set[str]] = {}
    for sw in scheduled_workflows:
        kueue_wf_names_by_ns.setdefault(sw.namespace, set()).add(sw.name)
    for iwl in initial_workloads:
        if iwl.owner_name:
            kueue_wf_names_by_ns.setdefault(iwl.namespace, set()).add(iwl.owner_name)
    for idep in initial_deployments or []:
        if idep.name:
            kueue_wf_names_by_ns.setdefault(idep.namespace, set()).add(idep.name)
        if idep.applied_name:
            kueue_wf_names_by_ns.setdefault(idep.namespace, set()).add(idep.applied_name)
    for s_ns, s_names in (suppressed_worker_mk_names_by_ns or {}).items():
        if s_names:
            kueue_wf_names_by_ns.setdefault(s_ns, set()).update(s_names)

    kueue_prefixes_by_ns: dict[str, tuple[str, ...]] = {
        ns: tuple(
            f"{nm}-"
            for nm in sorted(names)
            if nm and not (nm.startswith("h-") and len(nm) == 34)
        )
        for ns, names in kueue_wf_names_by_ns.items()
    }

    next_seq = max((ie.seq for ie in parsed_infra.scheduled_infra_events), default=-1) + 1
    used_names: set[str] = {
        str((ie.manifest.get("metadata") or {}).get("name") or ie.name)
        for ie in parsed_infra.scheduled_infra_events
        if ie.object_kind == "Pod"
    }
    for ip in initial_pods or []:
        ip_k8s_name = str((ip.manifest.get("metadata") or {}).get("name") or ip.name)
        if ip_k8s_name:
            used_names.add(ip_k8s_name)

    cutoff = max(opts.window_anchor_epoch + opts.initial_window_sec, opts.effective_start_epoch) + 1e-6
    for p_ns, p_name, ev_ep, pl, del_ep in sorted(
        pod_entries, key=lambda x: (x[2], x[0], x[1])
    ):
        if ev_ep <= cutoff:
            continue
        p_meta = pl.get("metadata") or {}
        p_labels = p_meta.get("labels") or {}
        p_owner_kind = str(pl.get("ownerKind") or "")
        p_owner_name = str(pl.get("ownerName") or "")
        is_agg_pod = _is_aggregated_unmanaged_pod_payload(pl)
        is_kueue_pod = (not is_agg_pod) and bool(
            pl.get("workloadName")
            or p_labels.get("kueue.x-k8s.io/queue-name")
            or _get_pod_meta_annotation_or_label(p_meta, "kueue.x-k8s.io/pod-group-name")
            or p_labels.get("kueue.x-k8s.io/managed") == "true"
        )
        if not is_agg_pod and not is_kueue_pod and p_owner_name and p_owner_kind not in ("DaemonSet", "StatefulSet", "Node"):
            if p_owner_name in kueue_wf_names_by_ns.get(p_ns, set()):
                is_kueue_pod = True
        if not is_agg_pod and not is_kueue_pod:
            ns_names = kueue_wf_names_by_ns.get(p_ns, set())
            ns_pfxs = kueue_prefixes_by_ns.get(p_ns, ())
            if p_name in ns_names:
                is_kueue_pod = True
            elif not p_owner_name and not has_any_enriched_linkage:
                if ns_pfxs and p_name.startswith(ns_pfxs):
                    is_kueue_pod = True
                elif ns_names and p_name.startswith("h-") and len(p_name) == 34:
                    # Legacy unenriched --hash-names trace: cannot distinguish hashed Kueue pod from unmanaged pod in same ns.
                    is_kueue_pod = True
        if is_kueue_pod:
            continue

        if del_ep is not None and del_ep <= ev_ep:
            continue
        _comp_pod_dur, is_inf, exec_str = _compute_compressed_pod_duration(ev_ep, del_ep, opts=opts)
        placement = str(pl.get("placement") or "")
        reqs = _extract_pod_resource_requests(pl)
        k8s_pod_name = _allocate_k8s_name(p_name, used_names)
        ev_ts_iso = datetime.fromtimestamp(ev_ep, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        agg_count = max(1, int(pl["aggregatedPodCount"])) if is_agg_pod else 1
        post_node_tols = _tolerations_from_node_taints(parsed_infra.nodes_by_name.get(placement))
        pod_doc = _build_kwok_pause_pod_manifest(
            name=k8s_pod_name,
            namespace=opts.infra_pods_namespace,
            labels={
                "kueue-optimizer.gke.io/post-t0-infra-pod": "true",
                "kueue-optimizer.gke.io/testrunner": "true",
            },
            annotations={
                "kueue-optimizer.gke.io/pod-execution-time-seconds": exec_str,
                "kueue-optimizer.gke.io/original-name": p_name,
                "kueue-optimizer.gke.io/original-namespace": p_ns,
                **({"kueue-optimizer.gke.io/infinite-duration": "true"} if is_inf else {}),
                **({"kueue-optimizer.gke.io/aggregated-pod-count": str(agg_count)} if is_agg_pod else {}),
            },
            pause_img=opts.pause_img,
            reqs=reqs,
            placement=placement,
            extra_tolerations=post_node_tols,
        )
        raw_off = max(0.0, ev_ep - opts.t0_epoch)
        wall_off = raw_off / opts.speedup
        parsed_infra.scheduled_infra_events.append(
            ScheduledInfraEvent(
                target_wall_offset_sec=wall_off,
                seq=next_seq,
                raw_offset_sec=raw_off,
                raw_offset_from_t0_sec=raw_off,
                event_timestamp=ev_ts_iso,
                event_type="New",
                object_kind="Pod",
                name=k8s_pod_name,
                namespace=opts.infra_pods_namespace,
                manifest=pod_doc,
            )
        )
        next_seq += 1

    parsed_infra.scheduled_infra_events.sort(key=lambda item: (item.target_wall_offset_sec, item.seq))


def _apply_missing_duration_policy(
    scheduled_workflows: list[ScheduledWorkflowItem],
    exec_index: ExecutionTimeIndex,
    *,
    policy: str,
    default_exec_sec: float,
    speedup: float,
    min_pod_duration_sec: float,
    interrupted_duration_multiplier: float | None = None,
    interrupted_duration_override: InterruptedDurationOverride | None = None,
    override_workload_namespace: str | None = None,
) -> tuple[list[str], int]:
    """Handle scheduled workflows that lack both an execution-time.json entry and a pod duration annotation.

    Policies:
      - 'impute': impute from same-(queue, shape) peer median, falling back to queue/global median, then default_exec_sec.
      - 'fallback': keep default_exec_sec and emit a warning.
      - 'error': raise ValueError listing all workflows missing recorded durations.
    """
    norm_policy = str(policy or "impute").strip().lower()
    if norm_policy not in ("impute", "fallback", "error"):
        raise ValueError(
            f"Unsupported missing_duration_policy {policy!r}; expected one of: 'impute', 'fallback', 'error'."
        )

    def _wf_shape_sig(sw: ScheduledWorkflowItem) -> tuple[tuple[str, float], ...]:
        m_kind = str(sw.manifest.get("kind") or sw.object_kind)
        groups = _extract_workflow_podset_templates(sw.manifest, m_kind)
        tot: dict[str, float] = {}
        for _ps_n, cnt, reqs, _tas in groups:
            for rk, rv in reqs.items():
                if rk not in ("pods", "ephemeral-storage"):
                    tot[rk] = round(tot.get(rk, 0.0) + cnt * parse_k8s_quantity(rv, rk), 6)
        return tuple(sorted((k, v) for k, v in tot.items() if v > 0))

    def _ensure_annotations_dict(owner: dict[str, Any]) -> dict[str, Any]:
        meta_d = owner.get("metadata")
        if not isinstance(meta_d, dict):
            meta_d = {}
            owner["metadata"] = meta_d
        ann_d = meta_d.get("annotations")
        if not isinstance(ann_d, dict):
            ann_d = {}
            meta_d["annotations"] = ann_d
        return ann_d

    def _clamp_active_deadline(target_spec: dict[str, Any], comp_dur_sec: float) -> None:
        if not isinstance(target_spec, dict) or "activeDeadlineSeconds" not in target_spec:
            return
        cur_dl = target_spec.get("activeDeadlineSeconds")
        if cur_dl is None or isinstance(cur_dl, bool) or not isinstance(cur_dl, (int, float)):
            return
        if not math.isfinite(float(cur_dl)) or float(cur_dl) <= 0:
            return
        min_healthy = int(math.ceil(comp_dur_sec - 1e-9)) + 1
        if int(cur_dl) < min_healthy:
            target_spec["activeDeadlineSeconds"] = min_healthy

    missing_items = [
        sw
        for sw in scheduled_workflows
        if sw.object_kind != "Deployment"
        and not sw.indexed_from_execution_time
        and not sw.has_explicit_pod_exec_annotation
    ]
    if not missing_items:
        return [], 0

    if norm_policy == "error":
        preview = ", ".join(f"{sw.namespace}/{sw.object_kind}/{sw.name}" for sw in missing_items[:10])
        more = f" (+{len(missing_items) - 10} more)" if len(missing_items) > 10 else ""
        raise ValueError(
            f"{len(missing_items)} workflow(s) have no recorded execution duration in execution-time.json "
            f"(missing_duration_policy='error'): {preview}{more}."
        )

    tier_exact: dict[tuple[str, str, str, int, tuple[tuple[str, float], ...]], list[float]] = {}
    tier_lq_pods: dict[tuple[str, str, int], list[float]] = {}
    tier_lq: dict[tuple[str, str], list[float]] = {}
    global_durs: list[float] = []
    seen_sw_exec_keys: set[tuple[str, str, str]] = set()

    for sw in scheduled_workflows:
        if sw.indexed_from_execution_time and sw.execution_duration_sec > 0:
            sig = _wf_shape_sig(sw)
            tier_exact.setdefault(
                (sw.namespace, sw.local_queue_name, sw.object_kind, sw.pod_count, sig), []
            ).append(sw.execution_duration_sec)
            tier_lq_pods.setdefault((sw.namespace, sw.local_queue_name, sw.pod_count), []).append(
                sw.execution_duration_sec
            )
            if sw.local_queue_name:
                tier_lq.setdefault((sw.namespace, sw.local_queue_name), []).append(sw.execution_duration_sec)
            global_durs.append(sw.execution_duration_sec)
            seen_sw_exec_keys.add((sw.namespace, sw.object_kind, sw.name))
            if sw.object_kind == "Pod":
                pg_n = _get_pod_meta_annotation_or_label(
                    sw.manifest.get("metadata"), "kueue.x-k8s.io/pod-group-name"
                )
                if pg_n:
                    seen_sw_exec_keys.add((sw.namespace, "PodGroup", pg_n))

    scheduled_lq_keys = set(tier_lq.keys())
    for w_info in exec_index.all_workloads:
        if (w_info.full_duration_sec is not None and w_info.full_duration_sec > 0) or w_info.partial_durations_sec:
            w_ns = override_workload_namespace or w_info.namespace
            if (w_ns, w_info.owner_kind, w_info.owner_name) in seen_sw_exec_keys:
                continue
            try:
                d_val = w_info.resolved_duration_sec(
                    default_sec=default_exec_sec,
                    interrupted_duration_multiplier=interrupted_duration_multiplier,
                    interrupted_duration_override=interrupted_duration_override,
                )
            except ValueError:
                d_val = max(w_info.partial_durations_sec) if w_info.partial_durations_sec else 0.0
            if d_val > 0:
                lq_key = (w_ns, w_info.local_queue_name)
                if w_info.local_queue_name and lq_key not in scheduled_lq_keys:
                    tier_lq.setdefault(lq_key, []).append(d_val)
                global_durs.append(d_val)

    imputed_count = 0
    fallback_count = 0
    for sw in missing_items:
        chosen_dur: float | None = None
        if norm_policy == "impute":
            sig = _wf_shape_sig(sw)
            cands = (
                tier_exact.get((sw.namespace, sw.local_queue_name, sw.object_kind, sw.pod_count, sig))
                or tier_lq_pods.get((sw.namespace, sw.local_queue_name, sw.pod_count))
                or (tier_lq.get((sw.namespace, sw.local_queue_name)) if sw.local_queue_name else None)
                or global_durs
            )
            if cands:
                chosen_dur = float(statistics.median(cands))
        if chosen_dur is not None and chosen_dur > 0:
            imputed_count += 1
            sw.execution_duration_sec = chosen_dur
            sw.compressed_duration_sec = max(min_pod_duration_sec, chosen_dur / max(1e-6, speedup))
            new_exec_str = format_pod_execution_seconds(sw.compressed_duration_sec, min_seconds=min_pod_duration_sec)
            # Re-stamp pod-execution-time-seconds (respecting Job/JobSet completion waves) onto sw.manifest
            # and ensure positive activeDeadlineSeconds never invert below the imputed compressed duration.
            m_kind = str(sw.manifest.get("kind") or sw.object_kind)
            m_ann = _ensure_annotations_dict(sw.manifest)
            m_ann["kueue-optimizer.gke.io/real-duration-sec"] = f"{sw.execution_duration_sec:.2f}"
            m_ann["kueue-optimizer.gke.io/compressed-duration-sec"] = f"{sw.compressed_duration_sec:.3f}"
            m_ann["kueue-optimizer.gke.io/imputed-duration"] = "true"
            m_spec = sw.manifest.get("spec")
            if not isinstance(m_spec, dict):
                m_spec = {}

            def _stamp_job_waves(job_spec: dict[str, Any]) -> tuple[int, str, float]:
                par = max(1, int(job_spec.get("parallelism") or job_spec.get("completions") or 1))
                comp = max(par, int(job_spec.get("completions") or par))
                waves = (comp + par - 1) // par
                per_wave_comp = (
                    max(min_pod_duration_sec, sw.compressed_duration_sec / waves)
                    if waves > 1
                    else sw.compressed_duration_sec
                )
                job_comp = max(sw.compressed_duration_sec, per_wave_comp * waves) if waves > 1 else sw.compressed_duration_sec
                per_wave = (
                    format_pod_execution_seconds(per_wave_comp, min_seconds=min_pod_duration_sec)
                    if waves > 1
                    else new_exec_str
                )
                tpl_d = job_spec.get("template")
                if not isinstance(tpl_d, dict):
                    tpl_d = {}
                    job_spec["template"] = tpl_d
                tpl_ann = _ensure_annotations_dict(tpl_d)
                tpl_ann["kueue-optimizer.gke.io/pod-execution-time-seconds"] = per_wave
                _clamp_active_deadline(job_spec, job_comp)
                pod_sp = tpl_d.get("spec")
                if isinstance(pod_sp, dict):
                    _clamp_active_deadline(pod_sp, per_wave_comp)
                return waves, per_wave, job_comp

            if m_kind == "Job":
                waves, per_wave, _job_comp = _stamp_job_waves(m_spec)
                m_ann["kueue-optimizer.gke.io/pod-execution-time-seconds"] = per_wave
                if waves > 1:
                    m_ann["kueue-optimizer.gke.io/pod-waves"] = str(waves)
            elif m_kind == "JobSet":
                m_ann["kueue-optimizer.gke.io/pod-execution-time-seconds"] = new_exec_str
                max_js_comp = sw.compressed_duration_sec
                for rj in m_spec.get("replicatedJobs") or []:
                    if not isinstance(rj, dict):
                        continue
                    rj_tpl = rj.get("template")
                    if not isinstance(rj_tpl, dict):
                        rj_tpl = {}
                        rj["template"] = rj_tpl
                    rj_spec = rj_tpl.get("spec")
                    if not isinstance(rj_spec, dict):
                        rj_spec = {}
                        rj_tpl["spec"] = rj_spec
                    _w, _pw, rj_comp = _stamp_job_waves(rj_spec)
                    max_js_comp = max(max_js_comp, rj_comp)
                _clamp_active_deadline(m_spec, max_js_comp)
            else:
                m_ann["kueue-optimizer.gke.io/pod-execution-time-seconds"] = new_exec_str
                _clamp_active_deadline(m_spec, sw.compressed_duration_sec)
        else:
            fallback_count += 1

    sample_names = ", ".join(f"{sw.namespace}/{sw.name}" for sw in missing_items[:5])
    more_s = f" (+{len(missing_items) - 5} more)" if len(missing_items) > 5 else ""
    warnings: list[str] = []
    if imputed_count > 0:
        warnings.append(
            f"{imputed_count} never-admitted/unindexed workflow(s) lacked execution-time.json entries and were "
            f"imputed from peer median duration ({sample_names}{more_s})."
        )
    if fallback_count > 0:
        warnings.append(
            f"{fallback_count} never-admitted/unindexed workflow(s) lacked execution-time.json entries and fell back "
            f"to default_exec_sec={default_exec_sec:g}s ({sample_names}{more_s})."
        )
    return warnings, imputed_count


def _synthesize_referenced_objects(
    parsed_infra: _ParsedInfra,
    initial_workloads: list[InitialWorkloadPodGroup],
    initial_deployments: list[InitialDeploymentBootstrap],
    initial_pods: list[InitialPodSpec],
    scheduled_workflows: list[ScheduledWorkflowItem],
    scheduled_updates: list[ScheduledWorkflowUpdate],
    infra_pods_namespace: str,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Synthesize missing Namespaces, Cohorts, WorkloadPriorityClasses, PriorityClasses, and RuntimeClasses."""
    referenced_namespaces: set[str] = set(parsed_infra.namespaces_by_name.keys())
    referenced_namespaces.add(infra_pods_namespace)
    for lq_ns, _ in parsed_infra.lqs_by_key:
        referenced_namespaces.add(lq_ns)
    for lq_ns, _ in parsed_infra.post_t0_lq_keys:
        referenced_namespaces.add(lq_ns)
    for ie in parsed_infra.scheduled_infra_events:
        if ie.namespace:
            referenced_namespaces.add(ie.namespace)
        elif ie.object_kind == "Namespace" and ie.name:
            referenced_namespaces.add(ie.name)
    for iwl in initial_workloads:
        referenced_namespaces.add(iwl.namespace)
    for idep in initial_deployments:
        referenced_namespaces.add(idep.namespace)
    for ipod in initial_pods:
        referenced_namespaces.add(ipod.namespace)
    for sw in scheduled_workflows:
        referenced_namespaces.add(sw.namespace)
    for su in scheduled_updates:
        referenced_namespaces.add(su.namespace)

    parsed_infra.namespaces_by_name[infra_pods_namespace] = build_namespace_manifest(
        infra_pods_namespace,
        part_of="kueue-optimizer-testrunner",
        exclude_from_kueue=True,
    )
    for ns_name in sorted(referenced_namespaces):
        if ns_name not in SYSTEM_NAMESPACES and ns_name not in parsed_infra.namespaces_by_name:
            parsed_infra.namespaces_by_name[ns_name] = build_namespace_manifest(
                ns_name,
                part_of="kueue-optimizer-testrunner",
                exclude_from_kueue=(ns_name == infra_pods_namespace),
            )

    # Synthesize any Cohort or WorkloadPriorityClass objects referenced by ClusterQueues or Workflows
    for cq_doc in parsed_infra.cqs_by_name.values():
        c_name = (cq_doc.get("spec") or {}).get("cohortName")
        if c_name:
            c_name_clean = validate_dns_subdomain(c_name, "ClusterQueue spec.cohortName")
            if c_name_clean not in parsed_infra.cohorts_by_name:
                parsed_infra.cohorts_by_name[c_name_clean] = build_cohort_manifest(c_name_clean)
    for ie in parsed_infra.scheduled_infra_events:
        if ie.object_kind == "ClusterQueue" and ie.manifest:
            c_name = (ie.manifest.get("spec") or {}).get("cohortName")
            if c_name:
                c_name_clean = validate_dns_subdomain(c_name, "ClusterQueue spec.cohortName")
                if c_name_clean not in parsed_infra.cohorts_by_name:
                    parsed_infra.cohorts_by_name[c_name_clean] = build_cohort_manifest(c_name_clean)

    for idx_iwl, iwl in enumerate(initial_workloads):
        if iwl.priority_class_name and iwl.priority_class_name not in parsed_infra.priority_classes_by_name:
            prio_val = int(iwl.priority if iwl.priority is not None else (1000 - idx_iwl))
            parsed_infra.priority_classes_by_name[iwl.priority_class_name] = build_priority_class_manifest(
                iwl.priority_class_name, value=prio_val
            )
        for p_init in iwl.pods:
            p_sp_init = (p_init.manifest.get("spec") or {}) if isinstance(p_init.manifest, dict) else {}
            pc_k8s_raw = str(p_sp_init.get("priorityClassName") or "").strip()
            if pc_k8s_raw and pc_k8s_raw not in ("system-cluster-critical", "system-node-critical"):
                pc_k8s = validate_dns_subdomain(pc_k8s_raw, "PodSpec priorityClassName")
                if pc_k8s not in parsed_infra.k8s_priority_classes_by_name:
                    parsed_infra.k8s_priority_classes_by_name[pc_k8s] = {
                        "apiVersion": "scheduling.k8s.io/v1",
                        "kind": "PriorityClass",
                        "metadata": {"name": pc_k8s},
                        "value": 1000,
                        "globalDefault": False,
                    }

    for idx_idep, idep in enumerate(initial_deployments):
        if idep.priority_class_name and idep.priority_class_name not in parsed_infra.priority_classes_by_name:
            prio_val_dep = int(idep.priority if idep.priority is not None else (1000 - idx_idep))
            parsed_infra.priority_classes_by_name[idep.priority_class_name] = build_priority_class_manifest(
                idep.priority_class_name, value=prio_val_dep
            )

    all_wf_manifests: list[tuple[str, dict[str, Any]]] = [
        (sw.object_kind, sw.manifest) for sw in scheduled_workflows
    ] + [
        (iwl.resubmit_item.object_kind, iwl.resubmit_item.manifest)
        for iwl in initial_workloads
        if iwl.resubmit_item is not None
    ] + [
        ("Deployment", idep.manifest) for idep in initial_deployments
    ] + [
        (su.object_kind, su.manifest) for su in scheduled_updates
    ]
    for idx_pc, (wf_obj_kind, wf_manifest) in enumerate(all_wf_manifests):
        w_meta = wf_manifest.get("metadata") or {}
        w_labels = w_meta.get("labels") or {}
        w_ann = w_meta.get("annotations") or {}
        pc_name = w_labels.get("kueue.x-k8s.io/priority-class")
        if pc_name:
            pc_name_clean = validate_dns_subdomain(pc_name, "kueue.x-k8s.io/priority-class")
            if pc_name_clean not in parsed_infra.priority_classes_by_name:
                raw_prio_ann = w_ann.get("kueue-optimizer.gke.io/priority")
                prio_val: int | None = None
                if raw_prio_ann is not None:
                    try:
                        prio_val = int(raw_prio_ann)
                    except (TypeError, ValueError):
                        prio_val = None
                if prio_val is None and pc_name_clean in parsed_infra.k8s_priority_classes_by_name:
                    try:
                        prio_val = int(parsed_infra.k8s_priority_classes_by_name[pc_name_clean].get("value") or 0)
                    except (TypeError, ValueError):
                        prio_val = 0
                if prio_val is None:
                    prio_val = 1000 - idx_pc
                parsed_infra.priority_classes_by_name[pc_name_clean] = build_priority_class_manifest(
                    pc_name_clean, value=prio_val
                )
        # Synthesize RuntimeClass and scheduling.k8s.io/v1 PriorityClass referenced by pod templates
        m_kind = str(wf_manifest.get("kind") or wf_obj_kind)
        for tpl in iter_workflow_pod_templates(wf_manifest, m_kind):
            p_sp = tpl.template.get("spec")
            if not isinstance(p_sp, dict):
                continue
            rc_raw = str(p_sp.get("runtimeClassName") or "").strip()
            ov_b = p_sp.get("overhead") if isinstance(p_sp.get("overhead"), dict) else None
            if rc_raw:
                rc_n = validate_dns_subdomain(rc_raw, "PodSpec runtimeClassName")
                if rc_n not in parsed_infra.runtime_classes_by_name:
                    rc_doc: dict[str, Any] = {
                        "apiVersion": "node.k8s.io/v1",
                        "kind": "RuntimeClass",
                        "metadata": {"name": rc_n},
                        "handler": "kwok",
                    }
                    if ov_b:
                        rc_doc["overhead"] = {"podFixed": {str(k): str(v) for k, v in ov_b.items()}}
                    parsed_infra.runtime_classes_by_name[rc_n] = rc_doc
            pc_k8s_raw = str(p_sp.get("priorityClassName") or "").strip()
            if pc_k8s_raw and pc_k8s_raw not in ("system-cluster-critical", "system-node-critical"):
                pc_k8s = validate_dns_subdomain(pc_k8s_raw, "PodSpec priorityClassName")
                if pc_k8s not in parsed_infra.k8s_priority_classes_by_name:
                    parsed_infra.k8s_priority_classes_by_name[pc_k8s] = {
                        "apiVersion": "scheduling.k8s.io/v1",
                        "kind": "PriorityClass",
                        "metadata": {"name": pc_k8s},
                        "value": 1000,
                        "globalDefault": False,
                    }

    prereq_and_queue_docs: list[dict[str, Any]] = []
    prereq_and_queue_docs.extend(parsed_infra.namespaces_by_name.values())
    prereq_and_queue_docs.extend(parsed_infra.runtime_classes_by_name.values())
    prereq_and_queue_docs.extend(parsed_infra.k8s_priority_classes_by_name.values())
    prereq_and_queue_docs.extend(parsed_infra.topologies_by_name.values())
    prereq_and_queue_docs.extend(parsed_infra.flavors_by_name.values())
    prereq_and_queue_docs.extend(parsed_infra.cohorts_by_name.values())
    prereq_and_queue_docs.extend(parsed_infra.priority_classes_by_name.values())
    prereq_and_queue_docs.extend(parsed_infra.multikueue_clusters_by_name.values())
    prereq_and_queue_docs.extend(parsed_infra.multikueue_configs_by_name.values())
    prereq_and_queue_docs.extend(parsed_infra.admission_checks_by_name.values())
    prereq_and_queue_docs.extend(parsed_infra.cqs_by_name.values())
    prereq_and_queue_docs.extend(parsed_infra.lqs_by_key.values())

    workload_namespaces = sorted(referenced_namespaces) if referenced_namespaces else ["default"]
    return prereq_and_queue_docs, workload_namespaces


def _shift_scheduled_event_offsets(
    event_lists: tuple[list[Any], ...],
    jump_raw_sec: float,
    speedup: float,
) -> None:
    """Re-normalize raw and wall offsets of scheduled events after an initial idle-prefix jump."""
    for ev_list in event_lists:
        for ev in ev_list:
            ev.raw_offset_sec = max(0.0, ev.raw_offset_from_t0_sec - jump_raw_sec)
            ev.target_wall_offset_sec = ev.raw_offset_sec / speedup


def load_scenario_bundle(
    scenario_dir: Path,
    infra_path: Path | None = None,
    workflows_path: Path | None = None,
    execution_time_path: Path | None = None,
    speedup: float = 1.0,
    min_pod_duration_sec: float = 0.1,
    infinite_pod_duration_sec: float = DEFAULT_INFINITE_POD_DURATION_SEC,
    default_exec_sec: float = DEFAULT_FALLBACK_EXEC_SEC,
    initial_window_sec: float = 1.0,
    skip_initial_offset: bool = True,
    pause_image_override: str | None = None,
    override_workload_namespace: str | None = None,
    override_queueing_strategy: str | None = None,
    override_cq_fair_sharing_preemption: bool = False,
    infra_pods_namespace: str = DEFAULT_INFRA_PODS_NAMESPACE,
    interrupted_duration_multiplier: float | None = None,
    interrupted_duration_override: str | float | dict[str, Any] | InterruptedDurationOverride | None = None,
    missing_duration_policy: str = "impute",
    preserve_multikueue: bool = False,
    global_t0_epoch_override: float | None = None,
    global_effective_start_override: float | None = None,
    *,
    is_multikueue_worker: bool = False,
    preloaded_inputs: PreloadedScenarioInputs | None = None,
    admission_check_policy: ExtensionAdmissionCheckPolicy | None = None,
) -> ScenarioBundle:
    """Index execution-time.json first, then load infra.json and workflows.json into a ScenarioBundle."""
    if not math.isfinite(speedup) or speedup <= 0:
        raise ValueError(f"speedup must be finite and > 0 (got {speedup!r}).")
    if not math.isfinite(min_pod_duration_sec) or min_pod_duration_sec <= 0:
        raise ValueError(f"min_pod_duration_sec must be finite and > 0 (got {min_pod_duration_sec!r}).")
    if not math.isfinite(default_exec_sec) or default_exec_sec <= 0:
        raise ValueError(f"default_exec_sec must be finite and > 0 (got {default_exec_sec!r}).")
    if not math.isfinite(infinite_pod_duration_sec) or infinite_pod_duration_sec <= 0:
        raise ValueError(
            f"infinite_pod_duration_sec must be finite and > 0 (got {infinite_pod_duration_sec!r})."
        )
    if not math.isfinite(initial_window_sec) or initial_window_sec < 0:
        raise ValueError(f"initial_window_sec must be finite and >= 0 (got {initial_window_sec!r}).")
    if interrupted_duration_multiplier is not None and (
        not math.isfinite(interrupted_duration_multiplier) or interrupted_duration_multiplier <= 1.0
    ):
        raise ValueError(
            f"--interrupted-duration-multiplier must be > 1.0 so interrupted workloads replay longer "
            f"than their interrupted recording (got {interrupted_duration_multiplier!r})."
        )
    parsed_override = parse_interrupted_duration_override(interrupted_duration_override)

    infra_pods_namespace = validate_dns_label(infra_pods_namespace, "infra_pods_namespace")
    if override_workload_namespace:
        override_workload_namespace = validate_dns_label(
            override_workload_namespace, "override_workload_namespace"
        )

    if preloaded_inputs is not None:
        inputs = preloaded_inputs
    else:
        inputs = preload_scenario_inputs(
            scenario_dir,
            infra_path=infra_path,
            workflows_path=workflows_path,
            execution_time_path=execution_time_path,
        )
    resolved_dir = inputs.scenario_dir
    inf_file = inputs.infra_path
    wf_file = inputs.workflows_path
    ex_file = inputs.execution_time_path
    exec_index = inputs.exec_index
    infra_events = inputs.infra_events
    workflow_events = inputs.workflow_events
    infra_event_epochs = inputs.infra_event_epochs
    workflow_event_epochs = inputs.workflow_event_epochs

    local_t0_epoch, t0_iso, t_end_epoch, t_end_iso = _compute_timeline_bounds(
        infra_event_epochs, workflow_event_epochs, exec_index
    )
    t0_epoch = local_t0_epoch
    if global_t0_epoch_override is not None:
        t0_epoch = float(global_t0_epoch_override)
        if t_end_epoch < t0_epoch:
            t_end_epoch = t0_epoch
            t_end_iso = datetime.fromtimestamp(t_end_epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        t0_iso = datetime.fromtimestamp(t0_epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    parsed_infra = _parse_infra_resources(
        infra_events,
        infra_event_epochs,
        inf_file,
        t0_epoch=t0_epoch,
        initial_window_sec=initial_window_sec,
        speedup=speedup,
        override_workload_namespace=override_workload_namespace,
        override_queueing_strategy=override_queueing_strategy,
        override_cq_fair_sharing_preemption=override_cq_fair_sharing_preemption,
        preserve_multikueue=preserve_multikueue,
        initial_window_anchor_epoch=local_t0_epoch,
        is_multikueue_worker=is_multikueue_worker,
        infra_pods_namespace=infra_pods_namespace,
        admission_check_policy=admission_check_policy,
    )

    kueue_cfg = parsed_infra.kueue_configuration
    if kueue_cfg is None:
        standalone_cfg_json = resolved_dir / "kueue-config.json"
        if standalone_cfg_json.is_file():
            kueue_cfg = parse_kueue_configuration_payload(
                json.loads(standalone_cfg_json.read_text(encoding="utf-8")),
                source_desc=str(standalone_cfg_json),
            )
    manage_without_queue = bool(kueue_cfg and kueue_cfg.manage_jobs_without_queue_name)

    # Collect all known parent workflows (JobSet, RayJob) and earliest NotAdmitted -> Admitted
    # timestamps per namespace (works with both plain names and cluster-scraper --hash-names).
    known_parents = collect_known_parent_workflows(
        workflow_events,
        override_workload_namespace=override_workload_namespace,
    )
    earliest_admit_by_ns = collect_not_admitted_workflow_admit_epochs(
        workflow_events,
        known_parents,
        override_workload_namespace=override_workload_namespace,
        strict_timestamps=True,
    )

    (
        scheduled_workflows,
        scheduled_updates,
        scheduled_deletions,
        admitted_candidates,
        skipped_admitted,
        skipped_child_count,
        suppressed_worker_mk_keys,
        base_suppressed_worker_mk_names_by_ns,
    ) = _schedule_workflows(
        workflow_events,
        workflow_event_epochs,
        known_parents,
        exec_index,
        t0_epoch=t0_epoch,
        local_t0_epoch=local_t0_epoch,
        speedup=speedup,
        min_pod_duration_sec=min_pod_duration_sec,
        default_exec_sec=default_exec_sec,
        pause_image_override=pause_image_override,
        override_workload_namespace=override_workload_namespace,
        interrupted_duration_multiplier=interrupted_duration_multiplier,
        interrupted_duration_override=parsed_override,
        manage_jobs_without_queue_name=manage_without_queue,
        preserve_multikueue=preserve_multikueue,
        is_multikueue_worker=is_multikueue_worker,
    )

    # Compute jump target from genuine NotAdmitted arrivals and post-t0 infra/update/deletion events so dynamic
    # t0 preemption items don't distort t_start and we never jump past an early Node/Queue/Update/Delete event.
    initial_jump_raw_sec = 0.0
    initial_jump_wall_sec = 0.0
    if global_effective_start_override is not None:
        initial_jump_raw_sec = max(0.0, float(global_effective_start_override) - t0_epoch)
        initial_jump_wall_sec = initial_jump_raw_sec / speedup
    elif skip_initial_offset and (
        scheduled_workflows
        or parsed_infra.scheduled_infra_events
        or scheduled_updates
        or scheduled_deletions
    ):
        cand_raw_offsets: list[float] = []
        if scheduled_workflows:
            not_adm_items = [
                w
                for w in scheduled_workflows
                if w.trigger_reason in ("initial_not_admitted", "post_t0_fast_admitted")
            ]
            if not_adm_items:
                cand_raw_offsets.append(max(0.0, not_adm_items[0].raw_offset_from_t0_sec))
            elif not admitted_candidates:
                cand_raw_offsets.append(max(0.0, scheduled_workflows[0].raw_offset_from_t0_sec))
        if parsed_infra.scheduled_infra_events:
            cand_raw_offsets.append(max(0.0, parsed_infra.scheduled_infra_events[0].raw_offset_from_t0_sec))
        if scheduled_updates:
            cand_raw_offsets.append(max(0.0, scheduled_updates[0].raw_offset_from_t0_sec))
        # Exclude t0-only workload deletions from pinning initial_jump_raw_sec: jumping onto a
        # t0 workload's own Deleted timestamp drops the workload and leaves a phantom t=0.0 delete.
        sched_wf_del_keys = {
            (w.namespace, w.object_kind, w.name, w.incarnation_index)
            for w in scheduled_workflows
        }
        for w in scheduled_workflows:
            if w.object_kind == "Pod":
                pg_n = _get_pod_meta_annotation_or_label(
                    w.manifest.get("metadata"), "kueue.x-k8s.io/pod-group-name"
                )
                if pg_n:
                    sched_wf_del_keys.add((w.namespace, "PodGroup", pg_n, w.incarnation_index))
        for d in scheduled_deletions:
            if (d.namespace, d.object_kind, d.name, d.incarnation_index) in sched_wf_del_keys:
                cand_raw_offsets.append(max(0.0, d.raw_offset_from_t0_sec))
                break
        initial_jump_raw_sec = min(cand_raw_offsets) if cand_raw_offsets else 0.0
        initial_jump_wall_sec = initial_jump_raw_sec / speedup

    effective_start_epoch = t0_epoch + initial_jump_raw_sec
    effective_start_iso = datetime.fromtimestamp(effective_start_epoch, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%S.%fZ"
    )

    base_scheduled_workflows = [dc_replace(w) for w in scheduled_workflows]
    base_scheduled_updates = [dc_replace(u) for u in scheduled_updates]
    base_scheduled_deletions = [dc_replace(d) for d in scheduled_deletions]
    base_infra_events = list(parsed_infra.scheduled_infra_events)
    base_lqs_by_key = dict(parsed_infra.lqs_by_key)

    def _build_for_effective_start(eff_start_ep: float):
        # Every build starts from the same inputs. The build steps below append post-t0 non-Kueue Pod
        # events and synthesized LocalQueues to parsed_infra, so restore both before building again.
        parsed_infra.scheduled_infra_events[:] = base_infra_events
        parsed_infra.lqs_by_key.clear()
        parsed_infra.lqs_by_key.update(base_lqs_by_key)
        sched_wfs_in = [dc_replace(w) for w in base_scheduled_workflows]
        sched_dels_in = [dc_replace(d) for d in base_scheduled_deletions]
        build_opts = _InitialBuildOptions(
            t0_epoch=t0_epoch,
            local_t0_epoch=local_t0_epoch,
            effective_start_epoch=eff_start_ep,
            initial_window_sec=initial_window_sec,
            speedup=speedup,
            min_pod_duration_sec=min_pod_duration_sec,
            infinite_pod_duration_sec=infinite_pod_duration_sec,
            default_exec_sec=default_exec_sec,
            pause_image_override=pause_image_override,
            override_workload_namespace=override_workload_namespace,
            infra_pods_namespace=infra_pods_namespace,
            interrupted_duration_multiplier=interrupted_duration_multiplier,
            interrupted_duration_override=parsed_override,
            manage_jobs_without_queue_name=manage_without_queue,
            preserve_multikueue=preserve_multikueue,
            is_multikueue_worker=is_multikueue_worker,
        )
        suppressed_mk_names_run: dict[str, set[str]] = {
            k: set(v) for k, v in base_suppressed_worker_mk_names_by_ns.items()
        }
        init_wls, init_deps, init_pods, sched_wfs_out, expired_cnt = _build_initial_workloads_and_pods(
            parsed_infra,
            admitted_candidates,
            sched_wfs_in,
            sched_dels_in,
            earliest_admit_by_ns,
            exec_index,
            opts=build_opts,
            suppressed_worker_mk_keys=suppressed_worker_mk_keys,
            suppressed_worker_mk_names_by_ns=suppressed_mk_names_run,
        )
        live_dep_incarnations = {
            (w.namespace, w.name, w.incarnation_index)
            for w in sched_wfs_out
            if w.object_kind == "Deployment"
        } | {
            (d.namespace, d.name, d.incarnation_index)
            for d in init_deps
        }
        sched_upds_out = [
            dc_replace(u)
            for u in base_scheduled_updates
            if u.object_kind != "Deployment"
            or (u.namespace, u.name, u.incarnation_index) in live_dep_incarnations
        ]
        # Prune ScheduledWorkflowDeletion entries whose target incarnation was dropped at/before
        # effective_start_epoch (not present in init_wls, init_deps, or sched_wfs_out).
        live_del_targets: set[tuple[str, str, str, int]] = {
            (w.namespace, w.object_kind, w.name, w.incarnation_index)
            for w in sched_wfs_out
        } | {
            (d.namespace, "Deployment", d.name, d.incarnation_index)
            for d in init_deps
        }
        for w in sched_wfs_out:
            if w.object_kind == "Pod":
                pg_n = _get_pod_meta_annotation_or_label(
                    w.manifest.get("metadata"), "kueue.x-k8s.io/pod-group-name"
                )
                if pg_n:
                    live_del_targets.add((w.namespace, "PodGroup", pg_n, w.incarnation_index))
        sched_dels_out = [
            d
            for d in sched_dels_in
            if bool(d.initial_workload_name)
            or (d.namespace, d.object_kind, d.name, d.incarnation_index) in live_del_targets
        ]
        miss_warns, imp_cnt = _apply_missing_duration_policy(
            sched_wfs_out,
            exec_index,
            policy=missing_duration_policy,
            default_exec_sec=default_exec_sec,
            speedup=speedup,
            min_pod_duration_sec=min_pod_duration_sec,
            interrupted_duration_multiplier=interrupted_duration_multiplier,
            interrupted_duration_override=parsed_override,
            override_workload_namespace=override_workload_namespace,
        )
        _schedule_post_t0_non_kueue_pods(
            parsed_infra,
            sched_wfs_out,
            init_wls,
            init_deps,
            opts=build_opts,
            initial_pods=init_pods,
            suppressed_worker_mk_names_by_ns=suppressed_mk_names_run,
        )
        sched_wfs_out.sort(
            key=lambda item: (
                round(item.raw_offset_from_t0_sec, 6),
                item.creation_epoch,
                item.seq,
            )
        )
        return (
            init_wls,
            init_deps,
            init_pods,
            sched_wfs_out,
            sched_upds_out,
            sched_dels_out,
            expired_cnt,
            miss_warns,
            imp_cnt,
        )

    (
        initial_workloads,
        initial_deployments,
        initial_pods,
        scheduled_workflows,
        scheduled_updates,
        scheduled_deletions,
        expired_initial_pods_count,
        missing_warnings,
        imputed_count,
    ) = _build_for_effective_start(effective_start_epoch)

    # Re-normalize scheduled workflow, update, deletion, and infra event offsets if jumping ahead.
    # If the effective start shifts (e.g., an unsuperseded early t0 PartialExecution occurs before the
    # first NotAdmitted arrival), rebuild initial workloads and pods at the converged effective_start_epoch
    # so t0 lifetimes and expired-pod filtering match the final timeline.
    if global_effective_start_override is not None and initial_jump_raw_sec > 0.0:
        _shift_scheduled_event_offsets(
            (scheduled_workflows, parsed_infra.scheduled_infra_events, scheduled_updates, scheduled_deletions),
            initial_jump_raw_sec,
            speedup,
        )
    elif global_effective_start_override is None and skip_initial_offset and (
        scheduled_workflows
        or parsed_infra.scheduled_infra_events
        or scheduled_updates
        or scheduled_deletions
    ):
        rebuild_count = 0
        max_rebuilds = max(16, len(admitted_candidates) + 2)
        seen_jumps: set[float] = {round(initial_jump_raw_sec, 6)}
        while True:
            recalc_offsets: list[float] = []
            if scheduled_workflows:
                recalc_offsets.append(max(0.0, scheduled_workflows[0].raw_offset_from_t0_sec))
            if parsed_infra.scheduled_infra_events:
                recalc_offsets.append(max(0.0, parsed_infra.scheduled_infra_events[0].raw_offset_from_t0_sec))
            if scheduled_updates:
                recalc_offsets.append(max(0.0, scheduled_updates[0].raw_offset_from_t0_sec))
            if scheduled_deletions:
                sched_wf_del_keys_r = {
                    (w.namespace, w.object_kind, w.name, w.incarnation_index)
                    for w in scheduled_workflows
                }
                for w in scheduled_workflows:
                    if w.object_kind == "Pod":
                        pg_n = _get_pod_meta_annotation_or_label(
                            w.manifest.get("metadata"), "kueue.x-k8s.io/pod-group-name"
                        )
                        if pg_n:
                            sched_wf_del_keys_r.add((w.namespace, "PodGroup", pg_n, w.incarnation_index))
                for d in scheduled_deletions:
                    if (
                        not d.initial_workload_name
                        and (d.namespace, d.object_kind, d.name, d.incarnation_index) in sched_wf_del_keys_r
                    ):
                        recalc_offsets.append(max(0.0, d.raw_offset_from_t0_sec))
                        break
            recalc_jump_raw_sec = min(recalc_offsets) if recalc_offsets else 0.0
            if abs(recalc_jump_raw_sec - initial_jump_raw_sec) <= 1e-6:
                break
            recalc_key = round(recalc_jump_raw_sec, 6)
            if recalc_key in seen_jumps or rebuild_count >= max_rebuilds:
                raise ValueError(
                    f"{resolved_dir}: initial time jump did not settle after {rebuild_count} rebuilds "
                    f"(last two candidates: +{initial_jump_raw_sec:.3f}s and +{recalc_jump_raw_sec:.3f}s); "
                    f"rerun with --no-skip-initial-offset"
                )
            seen_jumps.add(recalc_key)
            rebuild_count += 1
            initial_jump_raw_sec = recalc_jump_raw_sec
            initial_jump_wall_sec = initial_jump_raw_sec / speedup
            effective_start_epoch = t0_epoch + initial_jump_raw_sec
            effective_start_iso = datetime.fromtimestamp(effective_start_epoch, tz=timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%S.%fZ"
            )
            (
                initial_workloads,
                initial_deployments,
                initial_pods,
                scheduled_workflows,
                scheduled_updates,
                scheduled_deletions,
                expired_initial_pods_count,
                missing_warnings,
                imputed_count,
            ) = _build_for_effective_start(effective_start_epoch)
        _shift_scheduled_event_offsets(
            (scheduled_workflows, parsed_infra.scheduled_infra_events, scheduled_updates, scheduled_deletions),
            initial_jump_raw_sec,
            speedup,
        )

    _sort_scheduled_workflows(scheduled_workflows)
    promoted_fast_keys = {
        (w.namespace, w.object_kind, w.name)
        for w in scheduled_workflows
        if w.trigger_reason == "post_t0_fast_admitted"
    }
    if promoted_fast_keys:
        skipped_admitted = [k for k in skipped_admitted if k not in promoted_fast_keys]
    scheduled_updates.sort(key=lambda u: (u.target_wall_offset_sec, u.seq))
    scheduled_deletions.sort(key=lambda d: (d.target_wall_offset_sec, d.seq))

    prereq_and_queue_docs, workload_namespaces = _synthesize_referenced_objects(
        parsed_infra,
        initial_workloads,
        initial_deployments,
        initial_pods,
        scheduled_workflows,
        scheduled_updates,
        infra_pods_namespace,
    )

    non_infra_lq_nss = sorted(
        ns for (ns, _n) in parsed_infra.lqs_by_key.keys() if ns and ns != infra_pods_namespace
    )
    non_infra_nss = [ns for ns in workload_namespaces if ns != infra_pods_namespace]
    primary_ns = (
        override_workload_namespace
        or (scheduled_workflows[0].namespace if scheduled_workflows else None)
        or (initial_workloads[0].namespace if initial_workloads else None)
        or (initial_deployments[0].namespace if initial_deployments else None)
        or (non_infra_lq_nss[0] if non_infra_lq_nss else None)
        or (non_infra_nss[0] if non_infra_nss else workload_namespaces[0])
    )

    detected_strategy = override_queueing_strategy or "StrictFIFO"
    for cq_doc in parsed_infra.cqs_by_name.values():
        st_val = (cq_doc.get("spec") or {}).get("queueingStrategy")
        if st_val:
            detected_strategy = str(st_val)
            break

    all_cq_names = sorted(set(parsed_infra.cqs_by_name.keys()) | set(parsed_infra.post_t0_cq_names))

    return ScenarioBundle(
        scenario_dir=resolved_dir,
        infra_path=inf_file,
        workflows_path=wf_file,
        execution_time_path=ex_file,
        exec_index=exec_index,
        t0_epoch=t0_epoch,
        t0_iso=t0_iso,
        effective_start_epoch=effective_start_epoch,
        effective_start_iso=effective_start_iso,
        initial_jump_raw_sec=initial_jump_raw_sec,
        initial_jump_wall_sec=initial_jump_wall_sec,
        expired_initial_pods_count=expired_initial_pods_count,
        t_end_epoch=t_end_epoch,
        t_end_iso=t_end_iso,
        infra_event_count=len(infra_events),
        workflow_event_count=len(workflow_events),
        nodes=list(parsed_infra.nodes_by_name.values()),
        namespaces=list(parsed_infra.namespaces_by_name.values()),
        prereq_and_queue_docs=prereq_and_queue_docs,
        initial_pods=initial_pods,
        scheduled_workflows=scheduled_workflows,
        skipped_already_admitted_workflows=skipped_admitted,
        skipped_child_workflows=skipped_child_count,
        workload_namespaces=workload_namespaces,
        primary_workload_namespace=primary_ns,
        infra_pods_namespace=infra_pods_namespace,
        cluster_queue_names=all_cq_names,
        queueing_strategy=detected_strategy,
        initial_workloads=initial_workloads,
        initial_deployments=initial_deployments,
        scheduled_infra_events=parsed_infra.scheduled_infra_events,
        scheduled_workflow_updates=scheduled_updates,
        scheduled_workflow_deletions=scheduled_deletions,
        interrupted_duration_multiplier=interrupted_duration_multiplier,
        interrupted_duration_override=parsed_override,
        kueue_configuration=kueue_cfg,
        missing_duration_warnings=missing_warnings,
        imputed_duration_count=imputed_count,
        admission_checks=dict(parsed_infra.admission_checks_by_name),
        multikueue_configs=dict(parsed_infra.multikueue_configs_by_name),
        multikueue_clusters=dict(parsed_infra.multikueue_clusters_by_name),
    )
