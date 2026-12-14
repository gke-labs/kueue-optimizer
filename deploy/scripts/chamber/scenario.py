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

"""Shared scenario parsing primitives: execution-time indexing, resource extraction, and initial-pod filtering."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
import json
import math
from pathlib import Path
from typing import Any

from chamber.constants import CONTRACT_EXECUTION_EVENT_TYPES, DEFAULT_FALLBACK_EXEC_SEC
from chamber.parsers import parse_duration_seconds, parse_k8s_quantity, parse_rfc3339_epoch
from chamber.yaml_utils import load_jsonl_events


DEFAULT_INTERRUPTED_DURATION_MULTIPLIER = 1.5


@dataclass
class InterruptedDurationOverride:
    """Explicit true-length overrides for workloads that only recorded PartialExecution."""

    global_duration_sec: float | None = None
    by_key: dict[str, float] = field(default_factory=dict)

    def lookup(
        self,
        *,
        namespace: str,
        owner_kind: str,
        owner_name: str,
        workload_name: str = "",
    ) -> float | None:
        candidates = []
        if owner_kind and namespace and owner_name:
            candidates.append(f"{owner_kind}/{namespace}/{owner_name}")
        if namespace and owner_name:
            candidates.append(f"{namespace}/{owner_name}")
        if owner_name:
            candidates.append(owner_name)
        if namespace and workload_name:
            candidates.append(f"{namespace}/{workload_name}")
        if workload_name:
            candidates.append(workload_name)
        for cand in candidates:
            if cand in self.by_key:
                return self.by_key[cand]
        if "*" in self.by_key:
            return self.by_key["*"]
        return self.global_duration_sec


def parse_interrupted_duration_override(
    raw: str | float | dict[str, Any] | InterruptedDurationOverride | None,
) -> InterruptedDurationOverride | None:
    """Parse --interrupted-duration-override from scalar duration, k=v pairs, or a JSON file/dict."""
    if raw is None:
        return None
    if isinstance(raw, InterruptedDurationOverride):
        return raw
    if isinstance(raw, bool):
        raise ValueError(f"--interrupted-duration-override must be a duration, not boolean {raw!r}")
    if isinstance(raw, (int, float)):
        val = float(raw)
        if not math.isfinite(val) or val <= 0:
            raise ValueError(f"--interrupted-duration-override must be a finite duration > 0 (got {raw!r})")
        return InterruptedDurationOverride(global_duration_sec=val)
    if isinstance(raw, dict):
        parsed_map: dict[str, float] = {}
        for k, v in raw.items():
            k_clean = str(k).strip()
            if not k_clean:
                raise ValueError(f"Empty workload key in --interrupted-duration-override: {raw!r}")
            if isinstance(v, bool):
                raise ValueError(f"Invalid boolean duration override for {k!r}: {v!r}")
            dur = float(v) if isinstance(v, (int, float)) else parse_duration_seconds(str(v))
            if dur is None or not math.isfinite(dur) or dur <= 0:
                raise ValueError(f"Invalid duration override for {k!r}: {v!r}")
            parsed_map[k_clean] = dur
        return InterruptedDurationOverride(by_key=parsed_map)

    text = str(raw).strip()
    if not text:
        return None

    # JSON file (@path.json or existing file path)
    cand_path = Path(text[1:].strip()) if text.startswith("@") else Path(text)
    if text.startswith("@") or (cand_path.suffix.lower() == ".json" or cand_path.is_file()):
        if not cand_path.is_file():
            raise ValueError(f"Interrupted duration override file not found: {cand_path}")
        loaded = json.loads(cand_path.read_text(encoding="utf-8"))
        if not isinstance(loaded, dict):
            raise ValueError(f"Interrupted duration override JSON file {cand_path} must contain a JSON object")
        return parse_interrupted_duration_override(loaded)

    # Inline JSON object
    if text.startswith("{"):
        loaded = json.loads(text)
        if not isinstance(loaded, dict):
            raise ValueError("Inline --interrupted-duration-override JSON must be an object")
        return parse_interrupted_duration_override(loaded)

    # Inline key=dur,key2=dur2 pairs
    if "=" in text:
        parsed_pairs: dict[str, float] = {}
        for part in text.split(","):
            tok = part.strip()
            if not tok:
                continue
            if "=" not in tok:
                raise ValueError(f"Invalid key=duration entry in --interrupted-duration-override: {tok!r}")
            k, v = tok.split("=", 1)
            k_clean = k.strip()
            if not k_clean:
                raise ValueError(f"Empty workload key in --interrupted-duration-override: {tok!r}")
            dur = parse_duration_seconds(v.strip())
            if dur is None or not math.isfinite(dur) or dur <= 0:
                raise ValueError(f"Invalid duration for {k_clean!r} in --interrupted-duration-override: {v!r}")
            parsed_pairs[k_clean] = dur
        return InterruptedDurationOverride(by_key=parsed_pairs)

    # Scalar duration string (e.g. '45s' or '45')
    scalar = parse_duration_seconds(text)
    if scalar is None or not math.isfinite(scalar) or scalar <= 0:
        raise ValueError(f"Invalid --interrupted-duration-override value: {raw!r}")
    return InterruptedDurationOverride(global_duration_sec=scalar)


@dataclass
class WorkloadExecutionInfo:
    """Indexed execution timing metadata for a single workload from execution-time.json."""

    workload_name: str
    namespace: str
    owner_kind: str
    owner_name: str
    local_queue_name: str = ""
    cluster_queue_name: str = ""
    assigned_cluster_name: str = ""
    assigned_cluster_history: list[str] = field(default_factory=list)
    multi_kueue_origin: str = ""
    prebuilt_workload_name: str = ""
    priority_class_name: str = ""
    priority: int | None = None
    pod_set_assignments: list[dict[str, Any]] = field(default_factory=list)
    unhealthy_nodes: list[str] = field(default_factory=list)
    creation_epoch: float | None = None
    full_duration_sec: float | None = None
    full_end_epoch: float | None = None
    terminal_end_epoch: float | None = None
    partial_durations_sec: list[float] = field(default_factory=list)
    admitted_epochs: list[float] = field(default_factory=list)
    preempted_epochs: list[float] = field(default_factory=list)
    interrupted_epochs: list[float] = field(default_factory=list)
    requeueable_interrupted_epochs: list[float] = field(default_factory=list)
    interruption_reasons: list[str] = field(default_factory=list)
    true_duration_sec: float | None = None
    missing_duration_multiplier: float | None = None
    multi_kueue_origin_uid: str = ""

    @property
    def initial_assigned_cluster_name(self) -> str:
        """Return the earliest observed assigned cluster (t0 cluster across MultiKueue failovers)."""
        if self.assigned_cluster_history:
            return self.assigned_cluster_history[0]
        return self.assigned_cluster_name

    @property
    def is_interrupted_only(self) -> bool:
        """True when the workload recorded PartialExecution(s) without completing FullExecution."""
        return (self.full_duration_sec is None or self.full_duration_sec < 0) and bool(self.partial_durations_sec)

    @property
    def has_external_interruption(self) -> bool:
        """True when at least one PartialExecution is not a self-terminal Failed/Deleted exit."""
        if not self.interruption_reasons:
            return True
        return any(r not in ("Failed", "Deleted") for r in self.interruption_reasons)

    def resolved_duration_sec(
        self,
        default_sec: float = DEFAULT_FALLBACK_EXEC_SEC,
        *,
        interrupted_duration_multiplier: float | None = None,
        interrupted_duration_override: InterruptedDurationOverride | None = None,
        workflow_true_duration_sec: float | None = None,
        workflow_missing_multiplier: float | None = None,
    ) -> float:
        """Return the workload's execution duration in seconds.

        For workloads with FullExecution, returns full_duration_sec.
        For interrupted-only workloads (PartialExecution without FullExecution), applies:
          1. Explicit CLI true-length override (--interrupted-duration-override),
          2. Schema/annotation trueDurationSeconds (true_duration_sec / workflow_true_duration_sec),
          3. Explicit CLI multiplier (--interrupted-duration-multiplier, > 1.0),
          4. Schema/annotation missingDurationMultiplier (> 1.0),
          5. DEFAULT_INTERRUPTED_DURATION_MULTIPLIER (1.5x) for external cluster interruptions
             (Preempted, NodeFailure, PodsReadyTimeout, Evicted, ScrapeEnded), or 1.0x for
             self-terminal Failed / user-Deleted exits unless explicitly overridden.
        """
        if self.full_duration_sec is not None and self.full_duration_sec >= 0:
            return self.full_duration_sec
        if self.partial_durations_sec:
            observed_partial = max(self.partial_durations_sec)
            base_partial = observed_partial if observed_partial > 0 else default_sec

            if interrupted_duration_override is not None:
                ov = interrupted_duration_override.lookup(
                    namespace=self.namespace,
                    owner_kind=self.owner_kind,
                    owner_name=self.owner_name,
                    workload_name=self.workload_name,
                )
                if ov is not None:
                    if ov <= observed_partial:
                        raise ValueError(
                            f"Interrupted duration override ({ov:.2f}s) for workload "
                            f"{self.namespace}/{self.owner_name or self.workload_name} must be strictly longer "
                            f"than its interrupted recording ({observed_partial:.2f}s)."
                        )
                    return ov

            cand_true = (
                workflow_true_duration_sec
                if workflow_true_duration_sec is not None and workflow_true_duration_sec > 0
                else self.true_duration_sec
            )
            if cand_true is not None and cand_true > 0:
                if cand_true <= observed_partial:
                    raise ValueError(
                        f"trueDurationSeconds ({cand_true:.2f}s) for workload "
                        f"{self.namespace}/{self.owner_name or self.workload_name} must be strictly longer "
                        f"than its interrupted recording ({observed_partial:.2f}s)."
                    )
                return cand_true

            eff_mult: float
            if interrupted_duration_multiplier is not None:
                if interrupted_duration_multiplier <= 1.0:
                    raise ValueError(
                        f"--interrupted-duration-multiplier must be > 1.0 so interrupted workloads replay "
                        f"longer than their interrupted recording (got {interrupted_duration_multiplier!r})."
                    )
                eff_mult = float(interrupted_duration_multiplier)
            elif workflow_missing_multiplier is not None and workflow_missing_multiplier > 1.0:
                eff_mult = float(workflow_missing_multiplier)
            elif self.missing_duration_multiplier is not None and self.missing_duration_multiplier > 1.0:
                eff_mult = float(self.missing_duration_multiplier)
            elif self.has_external_interruption:
                eff_mult = DEFAULT_INTERRUPTED_DURATION_MULTIPLIER
            else:
                eff_mult = 1.0

            return base_partial * eff_mult
        return default_sec


def _select_incarnation(
    candidates: list[WorkloadExecutionInfo] | None,
    creation_epoch: float | None = None,
    incarnation_index: int | None = None,
) -> WorkloadExecutionInfo | None:
    if not candidates:
        return None
    if len(candidates) == 1:
        return candidates[0]
    if creation_epoch is not None:
        scored: list[tuple[int, float, int]] = []
        for idx, cand in enumerate(candidates):
            ref_ep = cand.creation_epoch
            if ref_ep is None and cand.admitted_epochs:
                ref_ep = min(cand.admitted_epochs)
            if ref_ep is not None:
                # Prefer workloads created at or right after the workflow's creationTime (within 2s clock skew).
                before_penalty = 0 if ref_ep >= creation_epoch - 2.0 else 1
                scored.append((before_penalty, abs(ref_ep - creation_epoch), idx))
        if scored:
            scored.sort()
            return candidates[scored[0][2]]
    if incarnation_index is not None and 0 <= incarnation_index < len(candidates):
        return candidates[incarnation_index]
    return candidates[0]


@dataclass
class ExecutionTimeIndex:
    """Pre-computed lookup index of workload execution durations from execution-time.json."""

    by_owner_kind_name: dict[tuple[str, str, str], WorkloadExecutionInfo] = field(default_factory=dict)
    by_owner_name: dict[tuple[str, str], WorkloadExecutionInfo] = field(default_factory=dict)
    by_workload_name: dict[tuple[str, str], WorkloadExecutionInfo] = field(default_factory=dict)
    by_prebuilt_workload_name: dict[tuple[str, str], WorkloadExecutionInfo] = field(default_factory=dict)
    by_owner_kind_name_list: dict[tuple[str, str, str], list[WorkloadExecutionInfo]] = field(default_factory=dict)
    by_owner_name_list: dict[tuple[str, str], list[WorkloadExecutionInfo]] = field(default_factory=dict)
    all_workloads: list[WorkloadExecutionInfo] = field(default_factory=list)
    total_events: int = 0
    admitted_events: int = 0
    partial_events: int = 0
    full_events: int = 0
    first_event_epoch: float | None = None
    last_event_epoch: float | None = None

    def lookup(
        self,
        namespace: str,
        object_kind: str,
        name: str,
        parent_jobset_name: str | None = None,
        *,
        creation_epoch: float | None = None,
        incarnation_index: int | None = None,
    ) -> WorkloadExecutionInfo | None:
        """Look up execution info for a workflow object by (namespace, kind, name) or workload name."""
        cands = self.by_owner_kind_name_list.get((namespace, object_kind, name))
        if cands:
            return _select_incarnation(cands, creation_epoch=creation_epoch, incarnation_index=incarnation_index)
        info = self.by_owner_kind_name.get((namespace, object_kind, name))
        if info is not None:
            return info
        cands = self.by_owner_name_list.get((namespace, name))
        if cands:
            return _select_incarnation(cands, creation_epoch=creation_epoch, incarnation_index=incarnation_index)
        info = self.by_owner_name.get((namespace, name))
        if info is not None:
            return info
        info = self.by_workload_name.get((namespace, name))
        if info is not None:
            return info
        info = self.by_prebuilt_workload_name.get((namespace, name))
        if info is not None:
            return info
        if parent_jobset_name:
            cands = self.by_owner_kind_name_list.get((namespace, "JobSet", parent_jobset_name))
            if cands:
                return _select_incarnation(cands, creation_epoch=creation_epoch, incarnation_index=incarnation_index)
            info = self.by_owner_kind_name.get((namespace, "JobSet", parent_jobset_name))
            if info is not None:
                return info
            cands = self.by_owner_name_list.get((namespace, parent_jobset_name))
            if cands:
                return _select_incarnation(cands, creation_epoch=creation_epoch, incarnation_index=incarnation_index)
            info = self.by_owner_name.get((namespace, parent_jobset_name))
            if info is not None:
                return info
        return None

    def resolve_duration_sec(
        self,
        namespace: str,
        object_kind: str,
        name: str,
        fallback_sec: float = DEFAULT_FALLBACK_EXEC_SEC,
        parent_jobset_name: str | None = None,
        *,
        interrupted_duration_multiplier: float | None = None,
        interrupted_duration_override: InterruptedDurationOverride | None = None,
        workflow_true_duration_sec: float | None = None,
        workflow_missing_multiplier: float | None = None,
        creation_epoch: float | None = None,
        incarnation_index: int | None = None,
    ) -> tuple[float, bool]:
        """Return (duration_seconds, found_in_index) for the given workload."""
        info = self.lookup(
            namespace,
            object_kind,
            name,
            parent_jobset_name=parent_jobset_name,
            creation_epoch=creation_epoch,
            incarnation_index=incarnation_index,
        )
        if info is not None:
            if (info.full_duration_sec is not None and info.full_duration_sec >= 0) or info.partial_durations_sec:
                return (
                    info.resolved_duration_sec(
                        default_sec=fallback_sec,
                        interrupted_duration_multiplier=interrupted_duration_multiplier,
                        interrupted_duration_override=interrupted_duration_override,
                        workflow_true_duration_sec=workflow_true_duration_sec,
                        workflow_missing_multiplier=workflow_missing_multiplier,
                    ),
                    True,
                )
        return fallback_sec, False


def index_execution_times(
    execution_time_path: Path,
    *,
    missing_ok: bool = False,
    strict_timestamps: bool = False,
) -> ExecutionTimeIndex:
    """Index execution time of all workloads from execution-time.json before any cluster setup."""
    idx = ExecutionTimeIndex()
    events = load_jsonl_events(execution_time_path, missing_ok=missing_ok)
    idx.total_events = len(events)
    info_order: dict[int, int] = {}

    def _insert_in_order(bucket: list[WorkloadExecutionInfo], item: WorkloadExecutionInfo) -> None:
        if any(existing is item for existing in bucket):
            return
        item_pos = info_order.get(id(item), len(idx.all_workloads))
        for i, existing in enumerate(bucket):
            if info_order.get(id(existing), len(idx.all_workloads)) > item_pos:
                bucket.insert(i, item)
                return
        bucket.append(item)

    for ev_idx, ev in enumerate(events):
        ev_type = str(ev.get("eventType") or "")
        if strict_timestamps and ev_type not in CONTRACT_EXECUTION_EVENT_TYPES:
            raise ValueError(
                f"{execution_time_path} event #{ev_idx}: disallowed execution eventType {ev_type!r}; "
                f"allowed: {sorted(CONTRACT_EXECUTION_EVENT_TYPES)}."
            )
        raw_ev_ts = ev.get("timestamp")
        if strict_timestamps and (raw_ev_ts is None or not str(raw_ev_ts).strip()):
            raise ValueError(f"{execution_time_path} event #{ev_idx}: missing required 'timestamp' field.")
        ev_ts = parse_rfc3339_epoch(raw_ev_ts, strict=strict_timestamps)
        if ev_ts is not None:
            if idx.first_event_epoch is None or ev_ts < idx.first_event_epoch:
                idx.first_event_epoch = ev_ts
            if idx.last_event_epoch is None or ev_ts > idx.last_event_epoch:
                idx.last_event_epoch = ev_ts
        pl = ev.get("payload") or {}
        wl_name = str(pl.get("workloadName") or "")
        ns = str(pl.get("namespace") or "default")
        owner_kind = str(pl.get("ownerKind") or "")
        owner_name = str(pl.get("ownerName") or "")
        lq_name = str(pl.get("localQueueName") or "")
        cq_name = str(pl.get("clusterQueueName") or "")

        key_wl = (ns, wl_name)
        info = idx.by_workload_name.get(key_wl) if wl_name else None
        if info is None and owner_name:
            cand = idx.by_owner_kind_name.get((ns, owner_kind, owner_name)) or idx.by_owner_name.get(
                (ns, owner_name)
            )
            if cand is not None and (not wl_name or not cand.workload_name or cand.workload_name == wl_name):
                info = cand
        is_new_info = False
        if info is None:
            is_new_info = True
            info = WorkloadExecutionInfo(
                workload_name=wl_name,
                namespace=ns,
                owner_kind=owner_kind,
                owner_name=owner_name,
                local_queue_name=lq_name,
                cluster_queue_name=cq_name,
            )
        elif wl_name and not info.workload_name:
            info.workload_name = wl_name

        if owner_name and not info.owner_name:
            info.owner_name = owner_name
        if owner_kind and not info.owner_kind:
            info.owner_kind = owner_kind

        if lq_name and not info.local_queue_name:
            info.local_queue_name = lq_name
        if cq_name and not info.cluster_queue_name:
            info.cluster_queue_name = cq_name
        assigned_cluster = str(pl.get("assignedClusterName") or "").strip()
        if assigned_cluster:
            # Record latest cluster across MultiKueue failovers while retaining the transition history.
            info.assigned_cluster_name = assigned_cluster
            if not info.assigned_cluster_history or info.assigned_cluster_history[-1] != assigned_cluster:
                info.assigned_cluster_history.append(assigned_cluster)
        mk_origin = str(pl.get("multiKueueOrigin") or "")
        if mk_origin and not info.multi_kueue_origin:
            info.multi_kueue_origin = mk_origin
        prebuilt_wl = str(pl.get("prebuiltWorkloadName") or "").strip()
        if prebuilt_wl and not info.prebuilt_workload_name:
            info.prebuilt_workload_name = prebuilt_wl
        mk_origin_uid = str(pl.get("multiKueueOriginUID") or "").strip()
        if mk_origin_uid and not info.multi_kueue_origin_uid:
            info.multi_kueue_origin_uid = mk_origin_uid
        pc_name = str(pl.get("priorityClassName") or "")
        if pc_name and not info.priority_class_name:
            info.priority_class_name = pc_name
        if pl.get("priority") is not None and info.priority is None:
            try:
                info.priority = int(pl["priority"])
            except (TypeError, ValueError):
                pass
        if info.creation_epoch is None and pl.get("creationTime"):
            info.creation_epoch = parse_rfc3339_epoch(pl.get("creationTime"), strict=strict_timestamps)

        true_dur_raw = pl.get("trueDurationSeconds")
        if true_dur_raw is not None:
            try:
                td = float(true_dur_raw)
                if td > 0:
                    info.true_duration_sec = td
            except (TypeError, ValueError):
                pass
        mult_raw = pl.get("missingDurationMultiplier")
        if mult_raw is not None:
            try:
                mm = float(mult_raw)
                if mm > 1.0:
                    info.missing_duration_multiplier = mm
            except (TypeError, ValueError):
                pass
        unhealthy_raw = pl.get("unhealthyNodes")
        if isinstance(unhealthy_raw, list):
            for un in unhealthy_raw:
                un_s = str(un or "").strip()
                if un_s and un_s not in info.unhealthy_nodes:
                    info.unhealthy_nodes.append(un_s)
        psa_raw = pl.get("podSetAssignments")
        if isinstance(psa_raw, list) and psa_raw:
            info.pod_set_assignments = [dict(x) for x in psa_raw if isinstance(x, dict)]

        dur_raw = pl.get("executionDurationSeconds")
        dur_val = float(dur_raw) if dur_raw is not None else None
        if dur_val is None and pl.get("executionDuration"):
            try:
                dur_val = parse_duration_seconds(pl.get("executionDuration"))
            except ValueError:
                dur_val = None

        adm_ts_any = parse_rfc3339_epoch(pl.get("admittedTime"), strict=strict_timestamps)
        if ev_type == "Admitted":
            idx.admitted_events += 1
            adm_ts = adm_ts_any or ev_ts
            if adm_ts is not None and adm_ts not in info.admitted_epochs:
                info.admitted_epochs.append(adm_ts)
        elif adm_ts_any is not None and adm_ts_any not in info.admitted_epochs:
            info.admitted_epochs.append(adm_ts_any)

        if ev_type == "PartialExecution":
            idx.partial_events += 1
            if dur_val is not None and dur_val >= 0:
                info.partial_durations_sec.append(dur_val)
            int_reason = str(pl.get("interruptionReason") or "").strip()
            preempted_flag = pl.get("preempted")
            if not int_reason:
                int_reason = "Preempted" if preempted_flag is not False else "Interrupted"
            info.interruption_reasons.append(int_reason)
            end_ts = parse_rfc3339_epoch(pl.get("endTime"), strict=strict_timestamps) or ev_ts
            if end_ts is not None:
                if int_reason != "ScrapeEnded":
                    info.interrupted_epochs.append(end_ts)
                if int_reason not in ("ScrapeEnded", "Failed", "Deleted"):
                    info.requeueable_interrupted_epochs.append(end_ts)
                elif int_reason in ("Failed", "Deleted"):
                    if info.terminal_end_epoch is None or end_ts > info.terminal_end_epoch:
                        info.terminal_end_epoch = end_ts
                if bool(preempted_flag) or int_reason == "Preempted":
                    info.preempted_epochs.append(end_ts)
        elif ev_type == "FullExecution":
            idx.full_events += 1
            if dur_val is not None and dur_val >= 0:
                info.full_duration_sec = dur_val
            end_ts = parse_rfc3339_epoch(pl.get("endTime"), strict=strict_timestamps) or ev_ts
            if end_ts is not None:
                info.full_end_epoch = end_ts

        if is_new_info:
            info_order[id(info)] = len(idx.all_workloads)
            idx.all_workloads.append(info)
        if wl_name:
            idx.by_workload_name[(ns, wl_name)] = info
        if info.prebuilt_workload_name:
            idx.by_prebuilt_workload_name[(ns, info.prebuilt_workload_name)] = info
        eff_owner_name = info.owner_name or owner_name
        eff_owner_kind = info.owner_kind or owner_kind
        if eff_owner_name:
            bucket_by_name = idx.by_owner_name_list.setdefault((ns, eff_owner_name), [])
            _insert_in_order(bucket_by_name, info)
            idx.by_owner_name[(ns, eff_owner_name)] = bucket_by_name[0]
            if eff_owner_kind:
                bucket_by_kind = idx.by_owner_kind_name_list.setdefault((ns, eff_owner_kind, eff_owner_name), [])
                _insert_in_order(bucket_by_kind, info)
                idx.by_owner_kind_name[(ns, eff_owner_kind, eff_owner_name)] = bucket_by_kind[0]

    return idx


def _pod_level_requests(p_spec: dict[str, Any], container_reqs: dict[str, float]) -> dict[str, float]:
    """Return the pod-level requests that replace entries of container_reqs in a Pod created from p_spec.

    A missing request comes from the pod-level limit, except where the API server takes the
    containers' total: cpu or memory the containers request, even zero, and hugepages without
    a pod-level limit. That total is already in container_reqs. Other resources are invalid at
    pod level and are ignored.
    """
    pod_res = p_spec.get("resources")
    if not isinstance(pod_res, dict):
        return {}
    pod_reqs = dict(pod_res.get("requests") or {})
    for rk, rv in (pod_res.get("limits") or {}).items():
        if not (rk in ("cpu", "memory") and rk in container_reqs):
            pod_reqs.setdefault(rk, rv)
    return {
        rk: parse_k8s_quantity(rv, rk)
        for rk, rv in pod_reqs.items()
        if rk in ("cpu", "memory") or rk.startswith("hugepages-")
    }


def extract_pod_spec_resources(
    p_spec: dict[str, Any] | None,
    *,
    include_ephemeral_storage: bool = False,
) -> dict[str, float]:
    """Compute effective per-pod resource requests from a Kubernetes PodSpec.

    Follows `resource.PodRequests` for a Pod created from the spec:
      - Each container resource defaults to limits[rk] when omitted from requests[rk] ({**limits, **requests}).
      - Native sidecar initContainers (`restartPolicy == "Always"`, KEP-753) remain running once started:
        they accumulate across subsequent initContainers AND sum alongside all regular containers.
      - Sequential initContainers take max(peak, running_sidecars + init_req).
      - Pod-level requests (KEP-2837) replace the total for the resources they set; see _pod_level_requests.
      - Non-zero pod overhead (`spec.overhead`), if present, is added once per pod.
    """
    if not isinstance(p_spec, dict):
        return {}

    running_sidecars: dict[str, float] = {}
    init_peak: dict[str, float] = {}
    for ic in p_spec.get("initContainers") or []:
        if not isinstance(ic, dict):
            continue
        res_block = ic.get("resources") or {}
        eff_reqs = {**(res_block.get("limits") or {}), **(res_block.get("requests") or {})}
        ic_parsed: dict[str, float] = {}
        for rk, rv in eff_reqs.items():
            if not include_ephemeral_storage and rk == "ephemeral-storage":
                continue
            ic_parsed[rk] = parse_k8s_quantity(rv, rk)
        if str(ic.get("restartPolicy") or "") == "Always":
            for rk, q in ic_parsed.items():
                running_sidecars[rk] = running_sidecars.get(rk, 0.0) + q
            for rk, sq in running_sidecars.items():
                init_peak[rk] = max(init_peak.get(rk, 0.0), sq)
        else:
            for rk in set(running_sidecars) | set(ic_parsed):
                concurrent = running_sidecars.get(rk, 0.0) + ic_parsed.get(rk, 0.0)
                init_peak[rk] = max(init_peak.get(rk, 0.0), concurrent)

    app_containers: dict[str, float] = dict(running_sidecars)
    for c in p_spec.get("containers") or []:
        if not isinstance(c, dict):
            continue
        res_block = c.get("resources") or {}
        eff_reqs = {**(res_block.get("limits") or {}), **(res_block.get("requests") or {})}
        for rk, rv in eff_reqs.items():
            if not include_ephemeral_storage and rk == "ephemeral-storage":
                continue
            app_containers[rk] = app_containers.get(rk, 0.0) + parse_k8s_quantity(rv, rk)

    per_pod: dict[str, float] = {}
    for rk in set(app_containers) | set(init_peak):
        per_pod[rk] = max(app_containers.get(rk, 0.0), init_peak.get(rk, 0.0))

    per_pod.update(_pod_level_requests(p_spec, per_pod))

    overhead = p_spec.get("overhead") or {}
    if isinstance(overhead, dict):
        for rk, rv in overhead.items():
            if not include_ephemeral_storage and rk == "ephemeral-storage":
                continue
            q_ov = parse_k8s_quantity(rv, rk)
            if q_ov > 0.0:
                per_pod[rk] = per_pod.get(rk, 0.0) + q_ov

    return per_pod


@dataclass(frozen=True)
class WorkflowPodTemplate:
    """Normalized PodSet template entry extracted from a Kubernetes workflow manifest."""

    podset_name: str
    replicas: int
    template: dict[str, Any]


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def iter_workflow_pod_templates(
    obj: dict[str, Any],
    kind: str | None = None,
) -> list[WorkflowPodTemplate]:
    """Return normalized `WorkflowPodTemplate` entries across supported Kubernetes workflow kinds.

    Zero-replica PodSets (for example a scaled-to-zero Deployment or a `size=1` LeaderWorkerSet
    worker template) are still yielded so metadata/annotation inspection and referenced-object
    synthesis see them; callers computing active pod counts should filter `tpl.replicas > 0`.
    """
    if not isinstance(obj, dict):
        return []
    spec = _as_dict(obj.get("spec"))
    resolved_kind = str(kind or obj.get("kind") or "").strip()
    templates: list[WorkflowPodTemplate] = []

    def _nonneg_int(raw: Any, default: int = 1) -> int:
        if raw is None:
            return default
        return max(0, int(raw))

    def _append_jobset_templates(replicated_jobs: Any) -> None:
        for rj in replicated_jobs or []:
            if not isinstance(rj, dict):
                continue
            rj_name = str(rj.get("name") or "main")
            replicas = _nonneg_int(rj.get("replicas"), 1)
            j_spec = _as_dict(_as_dict(rj.get("template")).get("spec"))
            raw_par = j_spec.get("parallelism")
            raw_comp = j_spec.get("completions")
            parallelism = _nonneg_int(raw_par, _nonneg_int(raw_comp, 1))
            templates.append(WorkflowPodTemplate(rj_name, replicas * parallelism, _as_dict(j_spec.get("template"))))

    def _append_lws_templates(lwt: dict[str, Any], replicas: int) -> None:
        size = max(1, int(lwt.get("size") or 1))
        leader_tpl = lwt.get("leaderTemplate")
        worker_tpl = _as_dict(lwt.get("workerTemplate"))
        if isinstance(leader_tpl, dict) and leader_tpl:
            templates.append(WorkflowPodTemplate("leader", replicas, leader_tpl))
            templates.append(WorkflowPodTemplate("worker", replicas * max(0, size - 1), worker_tpl))
        else:
            templates.append(WorkflowPodTemplate("main", replicas * size, worker_tpl))

    def _append_ray_cluster_templates(ray_spec: dict[str, Any]) -> None:
        head = ray_spec.get("headGroupSpec")
        if isinstance(head, dict):
            templates.append(WorkflowPodTemplate("head", 1, _as_dict(head.get("template"))))
        for idx_wg, wg in enumerate(ray_spec.get("workerGroupSpecs") or []):
            if isinstance(wg, dict):
                wg_name = str(wg.get("groupName") or f"worker-{idx_wg}")
                wg_replicas = _nonneg_int(wg.get("replicas"), 1)
                wg_hosts = _nonneg_int(wg.get("numOfHosts"), 1)
                wg_pods = wg_replicas * wg_hosts
                templates.append(
                    WorkflowPodTemplate(wg_name, wg_pods, _as_dict(wg.get("template")))
                )

    def _append_workload_templates(pod_sets: Any) -> None:
        for idx_ps, ps in enumerate(pod_sets or []):
            if isinstance(ps, dict):
                ps_name = str(ps.get("name") or f"ps-{idx_ps}")
                ps_count = _nonneg_int(ps.get("count"), 1)
                templates.append(WorkflowPodTemplate(ps_name, ps_count, _as_dict(ps.get("template"))))

    if resolved_kind == "JobSet":
        _append_jobset_templates(spec.get("replicatedJobs"))
    elif resolved_kind == "Job":
        raw_par = spec.get("parallelism")
        raw_comp = spec.get("completions")
        parallelism = _nonneg_int(raw_par, _nonneg_int(raw_comp, 1))
        templates.append(WorkflowPodTemplate("main", parallelism, _as_dict(spec.get("template"))))
    elif resolved_kind in ("Deployment", "StatefulSet", "ReplicaSet"):
        replicas = _nonneg_int(spec.get("replicas"), 1)
        templates.append(WorkflowPodTemplate("main", replicas, _as_dict(spec.get("template"))))
    elif resolved_kind == "LeaderWorkerSet":
        replicas = _nonneg_int(spec.get("replicas"), 1)
        _append_lws_templates(_as_dict(spec.get("leaderWorkerTemplate")), replicas)
    elif resolved_kind == "RayJob":
        sub_tpl = spec.get("submitterPodTemplate")
        if isinstance(sub_tpl, dict) and sub_tpl:
            templates.append(WorkflowPodTemplate("submitter", 1, sub_tpl))
        _append_ray_cluster_templates(_as_dict(spec.get("rayClusterSpec")))
    elif resolved_kind == "RayCluster":
        _append_ray_cluster_templates(spec)
    elif resolved_kind == "RayService":
        _append_ray_cluster_templates(_as_dict(spec.get("rayClusterConfig")))
    elif resolved_kind == "Workload":
        _append_workload_templates(spec.get("podSets"))
    elif resolved_kind == "Pod":
        templates.append(
            WorkflowPodTemplate("main", 1, {"metadata": _as_dict(obj.get("metadata")), "spec": spec})
        )
    elif not resolved_kind:
        if spec.get("replicatedJobs"):
            _append_jobset_templates(spec.get("replicatedJobs"))
        if isinstance(spec.get("leaderWorkerTemplate"), dict):
            replicas = _nonneg_int(spec.get("replicas"), 1)
            _append_lws_templates(spec["leaderWorkerTemplate"], replicas)
        sub_tpl = spec.get("submitterPodTemplate")
        if isinstance(sub_tpl, dict) and sub_tpl:
            templates.append(WorkflowPodTemplate("submitter", 1, sub_tpl))
        rcs = spec.get("rayClusterSpec")
        if isinstance(rcs, dict):
            rcs_sub = rcs.get("submitterPodTemplate")
            if isinstance(rcs_sub, dict) and rcs_sub:
                templates.append(WorkflowPodTemplate("submitter", 1, rcs_sub))
            _append_ray_cluster_templates(rcs)
        rcc = spec.get("rayClusterConfig")
        if isinstance(rcc, dict):
            _append_ray_cluster_templates(rcc)
        _append_ray_cluster_templates(spec)
        if spec.get("podSets"):
            _append_workload_templates(spec.get("podSets"))
        if isinstance(spec.get("template"), dict):
            raw_rep = spec.get("replicas")
            if raw_rep is not None:
                replicas = _nonneg_int(raw_rep, 1)
            else:
                raw_par = spec.get("parallelism")
                raw_comp = spec.get("completions")
                replicas = _nonneg_int(raw_par, _nonneg_int(raw_comp, 1))
            templates.append(WorkflowPodTemplate("main", replicas, spec["template"]))
    else:
        replicas = _nonneg_int(spec.get("replicas"), 1)
        templates.append(WorkflowPodTemplate("main", replicas, _as_dict(spec.get("template"))))

    return templates


def dict_has_kueue_domain(d: Any) -> bool:
    """Return True if mapping `d` contains any key in the `kueue.x-k8s.io/` domain."""
    if not isinstance(d, dict):
        return False
    return any("kueue.x-k8s.io/" in str(k) for k in d)


def has_kueue_queue_or_domain(
    raw_obj: dict[str, Any] | None,
    lq_name: str,
    *,
    ignore_none_sentinel: bool = False,
) -> bool:
    """Return True if a workflow specifies a Kueue queue name or carries any `kueue.x-k8s.io/` metadata key."""
    if lq_name and (not ignore_none_sentinel or lq_name != "<none>"):
        return True
    if not isinstance(raw_obj, dict):
        return False
    meta = raw_obj.get("metadata")
    if isinstance(meta, dict) and (
        dict_has_kueue_domain(meta.get("labels")) or dict_has_kueue_domain(meta.get("annotations"))
    ):
        return True
    for tpl in iter_workflow_pod_templates(raw_obj):
        t_meta = tpl.template.get("metadata")
        if isinstance(t_meta, dict) and (
            dict_has_kueue_domain(t_meta.get("labels")) or dict_has_kueue_domain(t_meta.get("annotations"))
        ):
            return True
    return False


def extract_workflow_podset_shapes(
    obj: dict[str, Any],
    kind: str | None = None,
) -> list[tuple[str, int, dict[str, float]]]:
    """Return per-PodSet `(podset_name, pod_count, per_pod_requests)` entries with `pod_count > 0`
    across JobSet, Job, Deployment, StatefulSet, ReplicaSet, LeaderWorkerSet, RayJob, RayCluster,
    Workload, and Pod."""
    shapes: list[tuple[str, int, dict[str, float]]] = []
    for tpl in iter_workflow_pod_templates(obj, kind):
        if tpl.replicas <= 0:
            continue
        p_spec = tpl.template.get("spec") if isinstance(tpl.template.get("spec"), dict) else {}
        shapes.append((tpl.podset_name, tpl.replicas, extract_pod_spec_resources(p_spec)))
    return shapes


def extract_workflow_pods_and_requests(
    obj: dict[str, Any],
    kind: str | None = None,
) -> tuple[int, dict[str, float], dict[str, float]]:
    """Return (total_pods, total_requests_across_all_pods, representative_per_pod_requests)
    across JobSet, Job, Deployment, StatefulSet, LeaderWorkerSet, RayJob, RayCluster, RayService,
    Workload, and Pod."""
    all_templates = iter_workflow_pod_templates(obj, kind)
    total_pods = 0
    total_reqs: dict[str, float] = defaultdict(float)
    sample_pod_reqs: dict[str, float] = {}

    for tpl in all_templates:
        if tpl.replicas <= 0:
            continue
        p_spec = tpl.template.get("spec") if isinstance(tpl.template.get("spec"), dict) else {}
        p_reqs = extract_pod_spec_resources(p_spec)
        if p_reqs and not sample_pod_reqs:
            sample_pod_reqs = dict(p_reqs)
        total_pods += tpl.replicas
        for rk, rv in p_reqs.items():
            total_reqs[rk] += rv * tpl.replicas

    if not all_templates:
        total_pods = max(1, total_pods)
    total_reqs["pods"] = float(total_pods)
    return total_pods, dict(total_reqs), sample_pod_reqs


def collect_known_parent_workflows(
    workflow_events: list[dict[str, Any]],
    override_workload_namespace: str | None = None,
) -> set[tuple[str, str, str]]:
    """Collect (namespace, kind, name) of all parent JobSet and RayJob objects in workflows.json."""
    known_parents: set[tuple[str, str, str]] = set()
    for ev in workflow_events:
        pl = ev.get("payload") or {}
        obj = pl.get("object") if isinstance(pl.get("object"), dict) else {}
        meta = (obj or {}).get("metadata") or {}
        kind = str(pl.get("objectKind") or (obj or {}).get("kind") or "")
        name = str(pl.get("name") or meta.get("name") or "")
        ns = override_workload_namespace or str(pl.get("namespace") or meta.get("namespace") or "default")
        if kind in ("JobSet", "RayJob") and name:
            known_parents.add((ns, kind, name))
    return known_parents


def is_child_workflow_owned_by_tracked_parent(
    obj: dict[str, Any],
    object_kind: str,
    namespace: str,
    known_parents: set[tuple[str, str, str]],
) -> tuple[bool, str | None]:
    """Return (is_child, parent_jobset_name) if this workflow is managed by a parent JobSet or RayJob."""
    meta = obj.get("metadata") or {}
    labels = meta.get("labels") or {}
    annotations = meta.get("annotations") or {}

    js_name = labels.get("jobset.sigs.k8s.io/jobset-name") or annotations.get(
        "jobset.sigs.k8s.io/jobset-name"
    )
    if object_kind == "Job" and js_name:
        if (namespace, "JobSet", str(js_name)) in known_parents:
            return True, str(js_name)

    for ref in meta.get("ownerReferences") or []:
        if not isinstance(ref, dict):
            continue
        ref_kind = str(ref.get("kind") or "")
        ref_name = str(ref.get("name") or "")
        if ref_kind and ref_name and (namespace, ref_kind, ref_name) in known_parents:
            return True, ref_name if ref_kind == "JobSet" else None

    return False, str(js_name) if js_name else None


def collect_not_admitted_workflow_admit_epochs(
    workflow_events: list[dict[str, Any]],
    known_parents: set[tuple[str, str, str]],
    override_workload_namespace: str | None = None,
    *,
    strict_timestamps: bool = False,
) -> dict[str, float]:
    """Return earliest admission epoch per namespace for workflows first observed as NotAdmitted.

    Works identically whether cluster-scraper ran with plain names or --hash-names (HMAC-SHA256),
    allowing initial-pod filtering to exclude pods spawned after NotAdmitted workflows became Admitted.
    """
    first_seen_state: dict[tuple[str, str, str], str] = {}
    earliest_admit_by_ns: dict[str, float] = {}

    for ev in workflow_events:
        ev_type = str(ev.get("eventType") or "")
        if ev_type == "Deleted":
            continue
        ev_ep = parse_rfc3339_epoch(ev.get("timestamp"), strict=strict_timestamps)
        wl_state = str(ev.get("workloadState") or "")
        pl = ev.get("payload") or {}
        raw_obj = pl.get("object")
        if not isinstance(raw_obj, dict):
            continue
        meta = raw_obj.get("metadata") or {}
        kind = str(pl.get("objectKind") or raw_obj.get("kind") or "")
        name = str(pl.get("name") or meta.get("name") or "")
        ns = override_workload_namespace or str(pl.get("namespace") or meta.get("namespace") or "default")
        if not kind or not name:
            continue
        is_child, _ = is_child_workflow_owned_by_tracked_parent(raw_obj, kind, ns, known_parents)
        if is_child:
            continue
        if not wl_state:
            suspend_val = (raw_obj.get("spec") or {}).get("suspend")
            wl_state = "NotAdmitted" if suspend_val is True else "Admitted"
        key = (ns, kind, name)
        if key not in first_seen_state:
            first_seen_state[key] = wl_state
        elif first_seen_state[key] == "NotAdmitted" and wl_state in ("Admitted", "AdmissionInProgress"):
            if ev_ep is not None:
                prev = earliest_admit_by_ns.get(ns)
                if prev is None or ev_ep < prev:
                    earliest_admit_by_ns[ns] = ev_ep

    return earliest_admit_by_ns


def filter_initial_running_pods(
    pod_new_events: dict[tuple[str, str], tuple[float, dict[str, Any]]],
    pod_delete_epochs: dict[tuple[str, str], float],
    *,
    t0_epoch: float,
    effective_start_epoch: float,
    initial_window_sec: float = 1.0,
    not_admitted_workflow_names: list[tuple[str, str]] | set[tuple[str, str]] = (),
    earliest_admit_by_ns: dict[str, float] | None = None,
    strict_timestamps: bool = False,
    pod_incarnations: list[tuple[str, str, float, dict[str, Any], float | None]] | None = None,
) -> tuple[list[tuple[str, str, float, dict[str, Any], float | None]], int]:
    """Select pods from infra.json that were genuinely running at the start of the test.

    Handles:
      1. Plain names (excludes exact NotAdmitted Pod names and `<workflow_name>-` prefixes),
      2. Anonymized `cluster-scraper --hash-names` traces where pod names are independent HMAC-SHA256
         hashes (uses nanosecond `InfraEvent.timestamp` vs `earliest_admit_by_ns` and accounts for
         1-second floor truncation on Kubernetes `metav1.Time` `schedulingTime` / `firstNoticeTime`),
      3. Synthetic scenarios where initial `Pod` events sit at `t0` with no `Update` `Admitted` events.

    Returns (qualifying_pods, expired_before_effective_start_count) where each qualifying entry is
    `(namespace, pod_name, ev_epoch, payload, delete_epoch_or_none)`.
    """
    not_admitted_exact = {(ns, name) for ns, name in not_admitted_workflow_names if name}
    prefixes_by_ns: dict[str, list[str]] = defaultdict(list)
    for ns, name in not_admitted_exact:
        # Only use prefix matching for unhashed names; HMAC-SHA256 names ("h-<32-hex>") do not share prefixes
        if not (name.startswith("h-") and len(name) == 34):
            prefixes_by_ns[ns].append(f"{name}-")
    ns_prefix_tuples = {ns: tuple(p_list) for ns, p_list in prefixes_by_ns.items()}
    admit_map = earliest_admit_by_ns or {}

    if pod_incarnations is not None:
        pod_entries = sorted(pod_incarnations, key=lambda x: (x[0], x[1], x[2]))
    else:
        pod_entries = [
            (p_ns, p_name, ev_epoch, pl, pod_delete_epochs.get((p_ns, p_name)))
            for (p_ns, p_name), (ev_epoch, pl) in sorted(pod_new_events.items())
        ]

    has_enriched_linkage = any(
        bool(entry[3].get("workloadName") or entry[3].get("ownerName"))
        for entry in pod_entries
    )

    qualifying: list[tuple[str, str, float, dict[str, Any], float | None]] = []
    expired_count = 0

    for p_ns, p_name, ev_epoch, pl, del_ep in pod_entries:
        if (p_ns, p_name) in not_admitted_exact:
            continue
        p_owner = str(pl.get("ownerName") or "")
        p_wl = str(pl.get("workloadName") or "")
        if p_owner:
            if (p_ns, p_owner) in not_admitted_exact:
                continue
        elif p_wl:
            if (p_ns, p_wl) in not_admitted_exact:
                continue
        elif not has_enriched_linkage:
            ns_prefixes = ns_prefix_tuples.get(p_ns)
            if ns_prefixes and p_name.startswith(ns_prefixes):
                continue

        sched_ep = parse_rfc3339_epoch(pl.get("schedulingTime"), strict=strict_timestamps)
        first_notice_ep = parse_rfc3339_epoch(pl.get("firstNoticeTime"), strict=strict_timestamps)
        ns_first_admit = admit_map.get(p_ns)
        window_end = max(t0_epoch + initial_window_sec, effective_start_epoch)

        if ns_first_admit is not None:
            # A NotAdmitted workflow in this namespace became Admitted during the scrape at `ns_first_admit`.
            # Pods spawned by that workflow have:
            #   - InfraEvent.timestamp (nanosecond precision) >= ns_first_admit (or at the next periodic scrape),
            #   - schedulingTime / firstNoticeTime (1s-truncated metav1.Time) >= floor(ns_first_admit).
            sec_floor_admit = float(math.floor(ns_first_admit))
            ev_initial = (
                ev_epoch <= window_end
                if window_end < ns_first_admit
                else ev_epoch < ns_first_admit
            )
            is_initial = (
                ev_initial
                or (sched_ep is not None and sched_ep < sec_floor_admit and sched_ep <= effective_start_epoch)
                or (
                    first_notice_ep is not None
                    and first_notice_ep < sec_floor_admit
                    and first_notice_ep <= effective_start_epoch
                )
            )
        else:
            # No NotAdmitted workflow in this namespace transitioned to Admitted in workflows.json
            is_initial = (
                ev_epoch <= window_end
                or (sched_ep is not None and sched_ep <= effective_start_epoch)
                or (first_notice_ep is not None and first_notice_ep <= effective_start_epoch)
            )

        if not is_initial:
            continue

        if del_ep is not None and del_ep <= effective_start_epoch:
            expired_count += 1
            continue

        qualifying.append((p_ns, p_name, ev_epoch, pl, del_ep))

    return qualifying, expired_count


def build_topology_assignment(
    placements: list[str],
    topology_levels: list[str],
    nodes_by_name: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    """Build a valid Kueue v1beta2 `TopologyAssignment` from pod placements and Topology levels.

    Respects Kueue's `tasCache` hostname-lowest-level shortcut (`levels = ["kubernetes.io/hostname"]`
    whenever `topology_levels[-1] == "kubernetes.io/hostname"`) and CEL slice invariants.
    """
    valid_placements = [p for p in placements if p]
    clean_levels = [str(lv).strip() for lv in topology_levels if str(lv).strip()]
    if not valid_placements or not clean_levels:
        return None

    eff_levels = (
        ["kubernetes.io/hostname"]
        if clean_levels[-1] == "kubernetes.io/hostname"
        else list(clean_levels)
    )

    domain_counts: dict[tuple[str, ...], int] = {}
    for node_name in valid_placements:
        nd = nodes_by_name.get(node_name) or {}
        labels = (nd.get("metadata") or {}).get("labels") or {}
        vals: list[str] = []
        for lk in eff_levels:
            if lk == "kubernetes.io/hostname":
                vals.append(str(labels.get(lk) or node_name))
            else:
                v = str(labels.get(lk) or "")
                if not v:
                    return None
                vals.append(v)
        dom = tuple(vals)
        domain_counts[dom] = domain_counts.get(dom, 0) + 1

    if not domain_counts:
        return None

    domains = list(domain_counts.keys())
    counts = [domain_counts[d] for d in domains]
    dom_cnt = len(domains)

    values_per_level: list[dict[str, Any]] = []
    for li in range(len(eff_levels)):
        level_vals = [d[li] for d in domains]
        if len(set(level_vals)) == 1:
            values_per_level.append({"universal": level_vals[0]})
        else:
            values_per_level.append({"individual": {"roots": level_vals}})

    pod_counts: dict[str, Any] = (
        {"universal": counts[0]} if len(set(counts)) == 1 else {"individual": counts}
    )

    return {
        "levels": eff_levels,
        "slices": [
            {
                "domainCount": dom_cnt,
                "valuesPerLevel": values_per_level,
                "podCounts": pod_counts,
            }
        ],
    }
