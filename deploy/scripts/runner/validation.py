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

"""Schema validation, GVK allowlists, and manifest sanitization for scraped scenarios."""

from __future__ import annotations

from collections.abc import Sequence
import copy
import functools
import hashlib
import json
import math
from pathlib import Path
from typing import Any

from chamber.extensions import AdmissionCheckAttachRule

from chamber.constants import (
    CONTRACT_EVENT_TYPES,
    CONTRACT_WORKLOAD_STATES,
    DEFAULT_PAUSE_IMAGE,
    LEAKED_RUNTIME_ANNOTATIONS as LEAKED_RUNTIME_ANNOTATIONS,
    RESERVED_POD_LABELS,
    SYSTEM_NAMESPACES as SYSTEM_NAMESPACES,
    validate_dns_label,
    validate_dns_subdomain,
)
from chamber.parsers import (
    format_pod_execution_seconds,
    parse_k8s_quantity,
    parse_positive_duration_annotation,
    parse_rfc3339_epoch,
    sanitize_k8s_name,
)
from chamber.scenario import iter_workflow_pod_templates


ALLOWED_WORKFLOW_GVKS: frozenset[tuple[str, str]] = frozenset(
    {
        ("batch/v1", "Job"),
        ("jobset.x-k8s.io/v1alpha2", "JobSet"),
        ("leaderworkerset.x-k8s.io/v1", "LeaderWorkerSet"),
        ("apps/v1", "Deployment"),
        ("ray.io/v1", "RayJob"),
        ("ray.io/v1", "RayCluster"),
        ("v1", "Pod"),
    }
)
ALLOWED_WORKFLOW_KINDS: frozenset[str] = frozenset(k for _, k in ALLOWED_WORKFLOW_GVKS)

ALLOWED_INFRA_GVKS: frozenset[tuple[str, str]] = frozenset(
    {
        ("v1", "Node"),
        ("v1", "Namespace"),
        ("v1", "Pod"),
        ("node.k8s.io/v1", "RuntimeClass"),
        ("scheduling.k8s.io/v1", "PriorityClass"),
        ("config.kueue.x-k8s.io/v1beta2", "Configuration"),
        ("config.kueue.x-k8s.io/v1beta1", "Configuration"),
        ("kueue.x-k8s.io/v1beta2", "ClusterQueue"),
        ("kueue.x-k8s.io/v1beta2", "LocalQueue"),
        ("kueue.x-k8s.io/v1beta2", "ResourceFlavor"),
        ("kueue.x-k8s.io/v1beta2", "Topology"),
        ("kueue.x-k8s.io/v1beta2", "Cohort"),
        ("kueue.x-k8s.io/v1beta2", "WorkloadPriorityClass"),
        ("kueue.x-k8s.io/v1beta2", "AdmissionCheck"),
        ("kueue.x-k8s.io/v1beta2", "MultiKueueConfig"),
        ("kueue.x-k8s.io/v1beta2", "MultiKueueCluster"),
    }
)

# SYSTEM_NAMESPACES and LEAKED_RUNTIME_ANNOTATIONS are imported from chamber.constants
# (sourced from scraper/contract.json) and re-exported on this module for callers.

SERVER_METADATA_FIELDS: tuple[str, ...] = (
    "uid",
    "resourceVersion",
    "creationTimestamp",
    "generation",
    "managedFields",
    "selfLink",
    "deletionTimestamp",
    "deletionGracePeriodSeconds",
    "finalizers",
    "ownerReferences",
)

MAX_K8S_NAME_LEN = 62  # Strictly shorter than 63 characters (< 63)

MULTIKUEUE_CONTROLLER_NAME = "kueue.x-k8s.io/multikueue"

# Long-running/infinite annotations are legitimate on Deployments (or when explicitly re-injected via
# `extra_pod_annotations` for infinite t0 workloads), but leaked copies on finite batch workflows
# would make KWOK's `Stage/pod-complete` skip them forever.
NON_DEPLOYMENT_LEAKED_ANNOTATIONS: frozenset[str] = frozenset(
    {
        "kueue-optimizer.gke.io/long-running-pod",
        "kueue-optimizer.gke.io/infinite-duration",
    }
)

# Admission-time annotations injected by Kueue onto admitted Pod templates/Pods that must not be
# replayed verbatim onto freshly suspended workflows.
KUEUE_ADMISSION_INJECTED_ANNOTATIONS: frozenset[str] = frozenset(
    {
        "kueue.x-k8s.io/workload",
        "kueue.x-k8s.io/cluster-queue-name",
        "kueue.x-k8s.io/local-queue-name",
        "kueue.x-k8s.io/podset",
    }
)

# MultiKueue worker-copy linkage metadata stripped when replaying in single-chamber mode
# (`preserve_multikueue=False`) so Kueue never waits for a nonexistent prebuilt Workload.
MULTIKUEUE_WORKLOAD_META_KEYS: tuple[str, ...] = (
    "kueue.x-k8s.io/prebuilt-workload-name",
    "kueue.x-k8s.io/multikueue-origin",
)


# Labels in `RESERVED_POD_LABELS` that are valid/required on a standalone `Pod`'s top-level metadata
# (whereas inner Job/JobSet/Deployment pod templates should not carry them).
_STANDALONE_POD_KEEP_LABELS: frozenset[str] = frozenset(
    {
        "kueue.x-k8s.io/queue-name",
        "kueue.x-k8s.io/priority-class",
    }
)


@functools.lru_cache(maxsize=8192)
def _parse_rfc3339_epoch_cached(raw_ts: str, strict: bool) -> float | None:
    return parse_rfc3339_epoch(raw_ts, strict=strict)


def _fast_copy_json(obj: Any) -> Any:
    """Fast deep copy for JSON-parsed dicts/lists without copy.deepcopy memo overhead."""
    if isinstance(obj, dict):
        return {k: _fast_copy_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_fast_copy_json(item) for item in obj]
    if isinstance(obj, (str, int, float, bool)) or obj is None:
        return obj
    return copy.deepcopy(obj)


def _overhead_runtime_class_name(overhead: dict[str, Any]) -> str:
    """Derive a deterministic per-overhead RuntimeClass name so distinct overheads never collide."""
    canonical = json.dumps(
        {str(k): str(v) for k, v in sorted(overhead.items())},
        sort_keys=True,
        separators=(",", ":"),
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:8]
    return f"kueue-optimizer-overhead-{digest}"


def _require_event_epoch(ev: dict[str, Any], source_file: Path, event_index: int) -> float:
    """Parse a required RFC3339 event timestamp strictly, raising ValueError with file & event index on failure."""
    raw_ts = ev.get("timestamp")
    if raw_ts is None or not str(raw_ts).strip():
        raise ValueError(f"{source_file} event #{event_index}: missing required 'timestamp' field.")
    try:
        ep = _parse_rfc3339_epoch_cached(str(raw_ts), True)
    except ValueError as exc:
        raise ValueError(
            f"{source_file} event #{event_index}: invalid RFC3339 timestamp {raw_ts!r}: {exc}"
        ) from exc
    if ep is None:
        raise ValueError(f"{source_file} event #{event_index}: invalid RFC3339 timestamp {raw_ts!r}.")
    return ep


def _parse_optional_event_epoch(
    raw_ts: Any,
    source_file: Path,
    event_index: int,
    field_name: str,
) -> float | None:
    """Parse an optional RFC3339 timestamp strictly, raising ValueError when present and malformed."""
    if raw_ts is None or not str(raw_ts).strip():
        return None
    try:
        return _parse_rfc3339_epoch_cached(str(raw_ts), True)
    except ValueError as exc:
        raise ValueError(
            f"{source_file} event #{event_index}: invalid RFC3339 {field_name} {raw_ts!r}: {exc}"
        ) from exc


def validate_workflow_events(workflow_events: list[dict[str, Any]], wf_file: Path) -> None:
    """Validate workflow event payloads, GVK allowlists, DNS labels, and metadata consistency."""
    for idx_wf, ev in enumerate(workflow_events):
        ev_type = str(ev.get("eventType") or "")
        if ev_type not in CONTRACT_EVENT_TYPES:
            raise ValueError(
                f"{wf_file} event #{idx_wf}: disallowed workflow eventType {ev_type!r}; "
                f"allowed: {sorted(CONTRACT_EVENT_TYPES)}."
            )
        raw_wl_state = ev.get("workloadState")
        if raw_wl_state is not None and str(raw_wl_state) != "":
            wl_state = str(raw_wl_state)
            if wl_state not in CONTRACT_WORKLOAD_STATES:
                raise ValueError(
                    f"{wf_file} event #{idx_wf}: disallowed workflow workloadState {wl_state!r}; "
                    f"allowed: {sorted(CONTRACT_WORKLOAD_STATES)}."
                )
        pl = ev.get("payload")
        if not isinstance(pl, dict):
            raise ValueError(f"{wf_file} event #{idx_wf}: missing or non-object 'payload'.")
        kind = str(pl.get("objectKind") or "")
        if kind not in ALLOWED_WORKFLOW_KINDS:
            raise ValueError(
                f"{wf_file} event #{idx_wf}: disallowed workflow objectKind {kind!r}; "
                f"allowed kinds: {sorted(ALLOWED_WORKFLOW_KINDS)}."
            )
        wf_name = validate_dns_subdomain(pl.get("name"), f"{wf_file} event #{idx_wf} payload.name")
        wf_orig_ns = validate_dns_label(
            pl.get("namespace") or "default", f"{wf_file} event #{idx_wf} payload.namespace"
        )
        wf_lq = str(pl.get("localQueueName") or "")
        if wf_lq:
            validate_dns_subdomain(wf_lq, f"{wf_file} event #{idx_wf} payload.localQueueName")
        _parse_optional_event_epoch(pl.get("creationTime"), wf_file, idx_wf, "payload.creationTime")

        raw_obj = pl.get("object")
        if ev_type != "Deleted" or raw_obj is not None:
            if not isinstance(raw_obj, dict):
                raise ValueError(f"{wf_file} event #{idx_wf}: missing or non-object 'payload.object'.")
            obj_api_ver = str(raw_obj.get("apiVersion") or "")
            obj_kind = str(raw_obj.get("kind") or "")
            if obj_kind != kind:
                raise ValueError(
                    f"{wf_file} event #{idx_wf}: payload.objectKind {kind!r} does not match "
                    f"embedded object kind {obj_kind!r}."
                )
            if (obj_api_ver, obj_kind) not in ALLOWED_WORKFLOW_GVKS:
                raise ValueError(
                    f"{wf_file} event #{idx_wf}: disallowed workflow (apiVersion, kind)=({obj_api_ver!r}, {obj_kind!r}); "
                    f"allowed: {sorted(ALLOWED_WORKFLOW_GVKS)}."
                )
            meta = raw_obj.get("metadata")
            if meta is not None and not isinstance(meta, dict):
                raise ValueError(f"{wf_file} event #{idx_wf}: 'payload.object.metadata' must be a JSON object.")
            raw_spec = raw_obj.get("spec")
            if raw_spec is not None and not isinstance(raw_spec, dict):
                raise ValueError(f"{wf_file} event #{idx_wf}: 'payload.object.spec' must be a JSON object.")
            meta_dict = meta or {}
            if meta_dict.get("name"):
                meta_name = validate_dns_subdomain(
                    meta_dict.get("name"), f"{wf_file} event #{idx_wf} payload.object.metadata.name"
                )
                if meta_name != wf_name:
                    raise ValueError(
                        f"{wf_file} event #{idx_wf}: payload.name {wf_name!r} does not match "
                        f"payload.object.metadata.name {meta_name!r}."
                    )
            if meta_dict.get("namespace"):
                meta_ns = validate_dns_label(
                    meta_dict.get("namespace"), f"{wf_file} event #{idx_wf} payload.object.metadata.namespace"
                )
                if meta_ns != wf_orig_ns:
                    raise ValueError(
                        f"{wf_file} event #{idx_wf}: payload.namespace {wf_orig_ns!r} does not match "
                        f"payload.object.metadata.namespace {meta_ns!r}."
                    )


def _clean_metadata(
    meta: dict[str, Any],
    keep_annotations: bool = True,
    *,
    copy_meta: bool = True,
) -> dict[str, Any]:
    cleaned = copy.deepcopy(meta or {}) if copy_meta else dict(meta or {})
    for k in SERVER_METADATA_FIELDS:
        cleaned.pop(k, None)
    if not keep_annotations:
        cleaned.pop("annotations", None)
    return cleaned


def extract_node_ready_status(node_obj: dict[str, Any]) -> str | None:
    """Return the Node's Ready condition status ('True', 'False', 'Unknown') if present, else None."""
    conds = ((node_obj.get("status") or {}).get("conditions")) or []
    for cond in conds:
        if isinstance(cond, dict) and cond.get("type") == "Ready" and cond.get("status"):
            return str(cond["status"])
    return None


def is_node_payload_unhealthy(node_obj: dict[str, Any]) -> tuple[bool, bool]:
    """Return (is_not_ready, has_no_execute_taint) for a scraped or synthetic Node object."""
    ready_st = extract_node_ready_status(node_obj)
    ann = ((node_obj.get("metadata") or {}).get("annotations")) or {}
    explicit_failed = str(ann.get("kueue-optimizer.gke.io/node-failed") or "").lower() == "true"
    is_not_ready = explicit_failed or (ready_st in ("False", "Unknown"))
    taints = ((node_obj.get("spec") or {}).get("taints")) or []
    has_no_exec = any(
        isinstance(t, dict) and str(t.get("effect") or "") == "NoExecute"
        for t in taints
    )
    return is_not_ready, has_no_exec


def _prepare_node_manifest(node_obj: dict[str, Any], node_idx: int) -> dict[str, Any]:
    """Prepare a scraped v1/Node manifest so KWOK initializes it with its exact scraped capacity."""
    node = _fast_copy_json(node_obj)
    meta = _clean_metadata(node.get("metadata") or {}, copy_meta=False)
    name = str(meta.get("name") or f"kwok-node-{node_idx}")
    meta["name"] = name

    labels = dict(meta.get("labels") or {})
    labels.setdefault("type", "kwok")
    hostname_label = name if len(name) <= 63 else sanitize_k8s_name(name, max_len=63)
    labels.setdefault("kubernetes.io/hostname", hostname_label)
    labels.setdefault("kubernetes.io/os", "linux")
    labels.setdefault("kubernetes.io/arch", "amd64")
    labels.setdefault("kubernetes.io/role", "agent")
    labels.setdefault("node-role.kubernetes.io/agent", "")
    meta["labels"] = labels

    st = node.get("status") or {}
    alloc = dict(st.get("allocatable") or st.get("capacity") or {"cpu": "4", "memory": "16Gi", "pods": "110"})
    cap = dict(st.get("capacity") or alloc)

    is_not_ready, _has_no_exec = is_node_payload_unhealthy(node)

    annotations = dict(meta.get("annotations") or {})
    annotations["kwok.x-k8s.io/node"] = "fake"
    annotations["node.alpha.kubernetes.io/ttl"] = "0"
    if is_not_ready:
        annotations["kueue-optimizer.gke.io/node-failed"] = "true"
    else:
        annotations.pop("kueue-optimizer.gke.io/node-failed", None)
    if "cpu" in alloc:
        annotations["kueue-optimizer.gke.io/node-cpu"] = str(alloc["cpu"])
    else:
        annotations.pop("kueue-optimizer.gke.io/node-cpu", None)
    if "memory" in alloc:
        annotations["kueue-optimizer.gke.io/node-memory"] = str(alloc["memory"])
    else:
        annotations.pop("kueue-optimizer.gke.io/node-memory", None)
    if "pods" in alloc:
        annotations["kueue-optimizer.gke.io/node-pods"] = str(alloc["pods"])
    else:
        annotations.pop("kueue-optimizer.gke.io/node-pods", None)
    accel_candidates: list[tuple[int, str, Any]] = []
    for r_key, r_val in alloc.items():
        if r_key in ("cpu", "memory", "pods", "ephemeral-storage") or str(r_key).startswith("hugepages-"):
            continue
        if parse_k8s_quantity(r_val, r_key) <= 0:
            continue
        rk_str = str(r_key)
        is_preferred_accel = rk_str.startswith(("google.com/tpu", "nvidia.com/", "amd.com/", "habana.ai/"))
        accel_candidates.append((0 if is_preferred_accel else 1, rk_str, r_val))
    chosen_accel_key = ""
    if accel_candidates:
        accel_candidates.sort(key=lambda item: (item[0], item[1]))
        _, chosen_key, chosen_val = accel_candidates[0]
        chosen_accel_key = chosen_key
        annotations["kueue-optimizer.gke.io/node-accel-resource"] = chosen_key
        annotations["kueue-optimizer.gke.io/node-accel-count"] = str(chosen_val)
    else:
        annotations.pop("kueue-optimizer.gke.io/node-accel-resource", None)
        annotations.pop("kueue-optimizer.gke.io/node-accel-count", None)
    # Preserve secondary extended resources (e.g. rdma/hca, networking.gke.io.networks/*),
    # ephemeral-storage, and hugepages-* so multi-resource nodes never lose capacity metadata.
    extra_resources: dict[str, str] = {}
    for r_key, r_val in sorted(alloc.items(), key=lambda kv: str(kv[0])):
        rk_str = str(r_key)
        if rk_str in ("cpu", "memory", "pods") or rk_str == chosen_accel_key:
            continue
        if parse_k8s_quantity(r_val, rk_str) <= 0:
            continue
        extra_resources[rk_str] = str(r_val)
    if extra_resources:
        annotations["kueue-optimizer.gke.io/node-extra-resources"] = json.dumps(
            extra_resources, sort_keys=True, separators=(",", ":")
        )
    else:
        annotations.pop("kueue-optimizer.gke.io/node-extra-resources", None)
    meta["annotations"] = annotations

    spec = dict(node.get("spec") or {})
    if not spec.get("podCIDR"):
        blk = node_idx // 256
        octet2 = (100 + blk) if blk < 156 else ((blk - 156) % 100)
        octet3 = node_idx % 256
        cidr = f"10.{octet2}.{octet3}.0/24"
        spec["podCIDR"] = cidr
        spec["podCIDRs"] = [cidr]

    return {
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": meta,
        "spec": spec,
        "status": {
            "allocatable": alloc,
            "capacity": cap,
            "nodeInfo": st.get("nodeInfo")
            or {
                "architecture": "amd64",
                "kubeProxyVersion": "fake",
                "kubeletVersion": "fake",
                "operatingSystem": "linux",
            },
        },
    }


def _filter_cq_admission_checks(
    cq_doc: dict[str, Any],
    allowed_checks: set[str] | frozenset[str] | None,
) -> list[str]:
    """Strip disallowed AdmissionChecks from a ClusterQueue doc in place; return sorted stripped names.

    When `allowed_checks` is None, strips every AdmissionCheck (single-chamber mode).
    When `allowed_checks` is a set, keeps only AdmissionChecks whose name is in `allowed_checks`.
    """
    cq_spec = cq_doc.get("spec")
    if not isinstance(cq_spec, dict):
        return []
    stripped: list[str] = []
    if allowed_checks is None:
        raw_ac = cq_spec.pop("admissionChecks", None)
        if isinstance(raw_ac, list):
            stripped.extend(str(x) for x in raw_ac if x)
        for acs_key in ("admissionChecksStrategy", "admissionCheckStrategy"):
            raw_acs = cq_spec.pop(acs_key, None)
            if isinstance(raw_acs, dict):
                for entry in raw_acs.get("admissionChecks") or []:
                    if isinstance(entry, dict) and entry.get("name"):
                        stripped.append(str(entry["name"]))
    else:
        raw_ac = cq_spec.get("admissionChecks")
        if isinstance(raw_ac, list):
            kept_ac: list[Any] = []
            for x in raw_ac:
                name = str(x)
                if name in allowed_checks:
                    kept_ac.append(x)
                elif name:
                    stripped.append(name)
            if kept_ac:
                cq_spec["admissionChecks"] = kept_ac
            else:
                cq_spec.pop("admissionChecks", None)
        for acs_key in ("admissionChecksStrategy", "admissionCheckStrategy"):
            raw_acs = cq_spec.get(acs_key)
            if isinstance(raw_acs, dict) and isinstance(raw_acs.get("admissionChecks"), list):
                kept_entries: list[Any] = []
                for entry in raw_acs["admissionChecks"]:
                    if isinstance(entry, dict) and entry.get("name"):
                        e_name = str(entry["name"])
                        if e_name in allowed_checks:
                            kept_entries.append(entry)
                        else:
                            stripped.append(e_name)
                    else:
                        kept_entries.append(entry)
                if kept_entries:
                    raw_acs["admissionChecks"] = kept_entries
                else:
                    cq_spec.pop(acs_key, None)
    if stripped:
        meta = cq_doc.setdefault("metadata", {})
        ann = dict(meta.get("annotations") or {})
        existing = [
            s.strip()
            for s in str(ann.get("kueue-optimizer.gke.io/stripped-admission-checks") or "").split(",")
            if s.strip()
        ]
        ann["kueue-optimizer.gke.io/stripped-admission-checks"] = ",".join(sorted(set(existing) | set(stripped)))
        meta["annotations"] = ann
    return sorted(set(stripped))


def attach_cq_admission_checks(
    cq_doc: dict[str, Any],
    rules: Sequence[AdmissionCheckAttachRule],
) -> list[str]:
    """Attach matching AdmissionCheck rules to a ClusterQueue's `spec.admissionChecksStrategy`."""
    if not rules or not isinstance(cq_doc, dict):
        return []
    cq_name = str(((cq_doc.get("metadata") or {}).get("name")) or "").strip()
    cq_spec = cq_doc.setdefault("spec", {})
    if not isinstance(cq_spec, dict):
        return []

    cq_flavors: set[str] = set()
    for rg in cq_spec.get("resourceGroups") or []:
        if not isinstance(rg, dict):
            continue
        for flv in rg.get("flavors") or []:
            if isinstance(flv, dict) and flv.get("name"):
                cq_flavors.add(str(flv["name"]))

    applicable: list[tuple[str, list[str]]] = []
    for rule in rules:
        if rule.cluster_queues and cq_name not in rule.cluster_queues:
            continue
        matched_flavors: list[str] = []
        if rule.on_flavors:
            matched_flavors = [f for f in rule.on_flavors if f in cq_flavors]
            if not matched_flavors:
                continue
        applicable.append((rule.name, matched_flavors))

    if not applicable:
        return []

    legacy_ac = cq_spec.pop("admissionChecks", None)
    # Normalize alias if present, preferring standard v1beta2 `admissionChecksStrategy`.
    alias_acs = cq_spec.pop("admissionCheckStrategy", None)
    acs = cq_spec.get("admissionChecksStrategy")
    if not isinstance(acs, dict):
        acs = dict(alias_acs) if isinstance(alias_acs, dict) else {}
        cq_spec["admissionChecksStrategy"] = acs
    entries = acs.get("admissionChecks")
    if not isinstance(entries, list):
        entries = []
        acs["admissionChecks"] = entries

    seen_names: set[str] = {
        str(e.get("name") or "") for e in entries if isinstance(e, dict) and e.get("name")
    }
    if isinstance(legacy_ac, list):
        for raw_name in legacy_ac:
            ac_n = str(raw_name or "").strip()
            if ac_n and ac_n not in seen_names:
                entries.append({"name": ac_n})
                seen_names.add(ac_n)

    attached: list[str] = []
    for ac_name, matched_flavors in applicable:
        if ac_name in seen_names:
            continue
        new_entry: dict[str, Any] = {"name": ac_name}
        if matched_flavors:
            new_entry["onFlavors"] = list(matched_flavors)
        entries.append(new_entry)
        seen_names.add(ac_name)
        attached.append(ac_name)
    return attached


def _prepare_kueue_or_ns_doc(
    obj: dict[str, Any],
    override_namespace: str | None = None,
    override_queueing_strategy: str | None = None,
    override_cq_fair_sharing_preemption: bool = False,
    *,
    preserve_multikueue: bool = False,
    allowed_admission_checks: set[str] | frozenset[str] | None = None,
) -> dict[str, Any]:
    doc = _fast_copy_json(obj)
    doc.pop("status", None)
    meta = _clean_metadata(doc.get("metadata") or {}, copy_meta=False)
    kind = str(doc.get("kind") or "")
    if override_namespace and kind == "LocalQueue":
        meta["namespace"] = override_namespace
    doc["metadata"] = meta
    if kind == "Namespace":
        doc.pop("spec", None)
    elif kind == "ClusterQueue":
        cq_spec = doc.setdefault("spec", {})
        if allowed_admission_checks is not None:
            _filter_cq_admission_checks(doc, allowed_admission_checks)
        elif not preserve_multikueue:
            _filter_cq_admission_checks(doc, None)
        if override_queueing_strategy:
            cq_spec["queueingStrategy"] = override_queueing_strategy
        if override_cq_fair_sharing_preemption:
            fs_spec = cq_spec.setdefault("fairSharing", {})
            if fs_spec.get("weight") is None:
                fs_spec["weight"] = 1
            pre_spec = cq_spec.setdefault("preemption", {})
            if pre_spec.get("withinClusterQueue") in (None, "", "Never"):
                pre_spec["withinClusterQueue"] = "LowerPriority"
            if pre_spec.get("reclaimWithinCohort") in (None, "", "Never"):
                pre_spec["reclaimWithinCohort"] = "Any"
            pre_spec.pop("borrowWithinCohort", None)
    return doc


def _extract_existing_pod_exec_seconds(obj: dict[str, Any]) -> float | None:
    """Extract kueue-optimizer.gke.io/pod-execution-time-seconds from an object or its pod templates if present."""
    if not isinstance(obj, dict):
        return None
    dur_keys = ("kueue-optimizer.gke.io/pod-execution-time-seconds", "kueue-optimizer.gke.io/real-duration-sec")
    top = parse_positive_duration_annotation((obj.get("metadata") or {}).get("annotations"), *dur_keys)
    if top is not None:
        return top

    for tpl in iter_workflow_pod_templates(obj):
        tpl_meta = tpl.template.get("metadata")
        tpl_ann = tpl_meta.get("annotations") if isinstance(tpl_meta, dict) else None
        val = parse_positive_duration_annotation(tpl_ann, *dur_keys)
        if val is not None:
            return val
    return None


def _extract_workflow_true_duration_and_multiplier(raw_obj: dict[str, Any] | None) -> tuple[float | None, float | None]:
    """Extract optional true-execution-time-seconds and missing-duration-multiplier annotations from a workflow."""
    if not isinstance(raw_obj, dict):
        return None, None
    ann = (raw_obj.get("metadata") or {}).get("annotations") or {}
    true_dur = parse_positive_duration_annotation(
        ann,
        "kueue-optimizer.gke.io/true-execution-time-seconds",
        "kueue-optimizer.gke.io/expected-execution-time-seconds",
    )
    mult: float | None = None
    raw_mult = ann.get("kueue-optimizer.gke.io/missing-duration-multiplier")
    if raw_mult is not None:
        try:
            mv = float(str(raw_mult).strip())
            if mv > 1.0:
                mult = mv
        except (TypeError, ValueError):
            pass
    return true_dur, mult


def _normalize_workflow_name(meta: dict[str, Any], ann: dict[str, Any], max_name_len: int) -> str:
    """Normalize a workflow name to start with an ASCII letter and fit within max_name_len."""
    cur_name = str(meta.get("name") or "workflow")
    if len(cur_name) > max_name_len or not (cur_name[0].isascii() and cur_name[0].isalpha()):
        orig = ann.get("kueue-optimizer.gke.io/original-name") or cur_name
        ann["kueue-optimizer.gke.io/original-name"] = str(orig)
        base = cur_name[2:] if cur_name.startswith("w-") else cur_name
        meta["name"] = f"w-{sanitize_k8s_name(base, max_len=max_name_len - 2)}"
    return str(meta.get("name") or cur_name)


def _max_workflow_name_len(obj: dict[str, Any], kind: str) -> int:
    """Return the maximum allowed workflow name length so all generated child/workload names are < 63 chars."""
    spec = obj.get("spec") or {}
    if kind == "JobSet":
        max_extra = 13  # len("jobset-") + len("-abcde")
        for idx, rj in enumerate(spec.get("replicatedJobs") or []):
            rj_name = str(rj.get("name") or f"ps-{idx}")
            replicas = max(1, int(rj.get("replicas") or 1))
            j_spec = ((rj.get("template") or {}).get("spec")) or {}
            completions = max(1, int(j_spec.get("completions") or j_spec.get("parallelism") or 1))
            pod_suffix = f"-{rj_name}-{replicas - 1}-{completions - 1}-abcde"
            if len(pod_suffix) > max_extra:
                max_extra = len(pod_suffix)
        return max(10, MAX_K8S_NAME_LEN - max_extra)
    if kind == "Job":
        completions = max(1, int(spec.get("completions") or spec.get("parallelism") or 1))
        max_extra = max(10, len(f"-{completions - 1}-abcde"))
        return max(10, MAX_K8S_NAME_LEN - max_extra)
    if kind in ("LeaderWorkerSet", "RayJob", "RayCluster", "Deployment"):
        return 45
    return MAX_K8S_NAME_LEN


def _translate_unsupported_workflow_to_jobset(
    obj: dict[str, Any],
    kind: str,
    pause_image: str,
    *,
    preserve_multikueue: bool = False,
    local_queue_name: str = "",
    _already_copied: bool = False,
) -> dict[str, Any]:
    """Translate a LeaderWorkerSet, RayJob, or RayCluster into an equivalent gang-scheduled JobSet."""
    spec = obj.get("spec") or {}
    meta = dict(obj.get("metadata") or {})
    labels = dict(meta.get("labels") or {})
    ann = dict(meta.get("annotations") or {})
    ann["kueue-optimizer.gke.io/translated-from-kind"] = kind
    meta["annotations"] = ann
    meta["labels"] = labels

    def _find_kueue_meta_value(key: str) -> str:
        top_ann_val = str(ann.get(key) or "").strip()
        if top_ann_val:
            return top_ann_val
        for wf_tpl in iter_workflow_pod_templates(obj, kind):
            t_meta = wf_tpl.template.get("metadata")
            if not isinstance(t_meta, dict):
                continue
            for mapping_key in ("labels", "annotations"):
                mapping = t_meta.get(mapping_key)
                if isinstance(mapping, dict):
                    val = str(mapping.get(key) or "").strip()
                    if val:
                        return val
        return ""

    if not str(labels.get("kueue.x-k8s.io/queue-name") or "").strip():
        resolved_lq = _find_kueue_meta_value("kueue.x-k8s.io/queue-name") or str(local_queue_name or "").strip()
        if resolved_lq:
            labels["kueue.x-k8s.io/queue-name"] = resolved_lq
    if not str(labels.get("kueue.x-k8s.io/priority-class") or "").strip():
        resolved_pc = _find_kueue_meta_value("kueue.x-k8s.io/priority-class")
        if resolved_pc:
            labels["kueue.x-k8s.io/priority-class"] = resolved_pc

    def _ensure_pod_tpl(raw_tpl: dict[str, Any] | None) -> dict[str, Any]:
        if isinstance(raw_tpl, dict):
            tpl = raw_tpl if _already_copied else _fast_copy_json(raw_tpl)
        else:
            tpl = {}
        p_spec = tpl.get("spec")
        if not isinstance(p_spec, dict):
            p_spec = {}
            tpl["spec"] = p_spec
        # Translated JobSet spawns batch/v1 Jobs, which strictly reject restartPolicy: Always.
        p_spec["restartPolicy"] = "Never"
        if not p_spec.get("containers"):
            p_spec["containers"] = [{"name": "pause", "image": pause_image}]
        return tpl

    replicated_jobs: list[dict[str, Any]] = []
    if kind == "LeaderWorkerSet":
        raw_lws_rep = spec.get("replicas")
        replicas = max(0, int(raw_lws_rep)) if raw_lws_rep is not None else 1
        lwt = spec.get("leaderWorkerTemplate") or {}
        size = max(1, int(lwt.get("size") or 1))
        has_leader = isinstance(lwt.get("leaderTemplate"), dict) and bool(lwt.get("leaderTemplate"))
        if has_leader and size > 1:
            leader_tpl = _ensure_pod_tpl(lwt.get("leaderTemplate"))
            worker_tpl = _ensure_pod_tpl(lwt.get("workerTemplate") or _fast_copy_json(lwt.get("leaderTemplate")))
            replicated_jobs.append(
                {
                    "name": "leader",
                    "replicas": replicas,
                    "template": {
                        "spec": {
                            "parallelism": 1,
                            "completions": 1,
                            "template": leader_tpl,
                        }
                    },
                }
            )
            replicated_jobs.append(
                {
                    "name": "worker",
                    "replicas": replicas,
                    "template": {
                        "spec": {
                            "parallelism": size - 1,
                            "completions": size - 1,
                            "template": worker_tpl,
                        }
                    },
                }
            )
        else:
            only_raw = lwt.get("leaderTemplate") if has_leader else (lwt.get("workerTemplate") or lwt.get("leaderTemplate"))
            only_tpl = _ensure_pod_tpl(only_raw)
            replicated_jobs.append(
                {
                    "name": "worker",
                    "replicas": replicas,
                    "template": {
                        "spec": {
                            "parallelism": size,
                            "completions": size,
                            "template": only_tpl,
                        }
                    },
                }
            )
    elif kind in ("RayJob", "RayCluster"):
        rcs = (spec.get("rayClusterSpec") or {}) if kind == "RayJob" else spec
        if isinstance(rcs, dict):
            head_grp = rcs.get("headGroupSpec")
            if isinstance(head_grp, dict) and head_grp:
                replicated_jobs.append(
                    {
                        "name": "head",
                        "replicas": 1,
                        "template": {
                            "spec": {
                                "parallelism": 1,
                                "completions": 1,
                                "template": _ensure_pod_tpl(head_grp.get("template")),
                            }
                        },
                    }
                )
            seen_rj_names = {"head", "submitter"}
            for idx, wg in enumerate(rcs.get("workerGroupSpecs") or []):
                if not isinstance(wg, dict):
                    continue
                raw_wg_rep = wg.get("replicas")
                wg_rep = max(0, int(raw_wg_rep)) if raw_wg_rep is not None else 1
                raw_wg_hosts = wg.get("numOfHosts")
                wg_hosts = max(1, int(raw_wg_hosts)) if raw_wg_hosts is not None else 1
                wg_pods = wg_rep * wg_hosts
                if wg_pods <= 0:
                    continue
                raw_wg_name = str(wg.get("groupName") or f"wg{idx}")
                wg_name = sanitize_k8s_name(raw_wg_name, max_len=12) or f"wg{idx}"
                if wg_name in seen_rj_names:
                    candidate = f"wg{idx}"
                    dedup = 1
                    while candidate in seen_rj_names:
                        suf = f"-{dedup}"
                        base = f"wg{idx}"[: max(1, 12 - len(suf))].rstrip("-")
                        candidate = f"{base}{suf}"
                        dedup += 1
                    wg_name = candidate
                seen_rj_names.add(wg_name)
                replicated_jobs.append(
                    {
                        "name": wg_name,
                        "replicas": 1,
                        "template": {
                            "spec": {
                                "parallelism": wg_pods,
                                "completions": wg_pods,
                                "template": _ensure_pod_tpl(wg.get("template")),
                            }
                        },
                    }
                )
        sub_mode = str(spec.get("submissionMode") or "").strip()
        sub_tpl = spec.get("submitterPodTemplate")
        if (
            kind == "RayJob"
            and isinstance(sub_tpl, dict)
            and bool(sub_tpl)
            and (sub_mode in ("", "K8sJobMode") or not replicated_jobs)
        ):
            replicated_jobs.append(
                {
                    "name": "submitter",
                    "replicas": 1,
                    "template": {
                        "spec": {
                            "parallelism": 1,
                            "completions": 1,
                            "template": _ensure_pod_tpl(sub_tpl),
                        }
                    },
                }
            )

    if not replicated_jobs:
        replicated_jobs.append(
            {
                "name": "main",
                "replicas": 1,
                "template": {
                    "spec": {
                        "parallelism": 1,
                        "completions": 1,
                        "template": _ensure_pod_tpl(None),
                    }
                },
            }
        )

    js_spec: dict[str, Any] = {
        "suspend": True,
        "replicatedJobs": replicated_jobs,
    }
    if preserve_multikueue and spec.get("managedBy"):
        js_spec["managedBy"] = spec["managedBy"]
    if kind == "RayJob" and "activeDeadlineSeconds" in spec:
        ray_dl = spec.get("activeDeadlineSeconds")
        if (
            ray_dl is not None
            and not isinstance(ray_dl, bool)
            and isinstance(ray_dl, (int, float))
            and math.isfinite(float(ray_dl))
            and float(ray_dl).is_integer()
        ):
            ray_dl_int = int(ray_dl)
            if ray_dl_int > 0:
                js_spec["activeDeadlineSeconds"] = ray_dl_int
            elif ray_dl_int == 0:
                # JobSet.spec.activeDeadlineSeconds has CRD schema minimum: 1, while batch/v1 Job
                # allows 0 (immediate expiry). Apply 0 on each inner replicatedJob Job template spec.
                for rj in replicated_jobs:
                    rj_job_spec = (rj.setdefault("template", {})).setdefault("spec", {})
                    rj_job_spec.setdefault("activeDeadlineSeconds", 0)
    js_doc: dict[str, Any] = {
        "apiVersion": "jobset.x-k8s.io/v1alpha2",
        "kind": "JobSet",
        "metadata": meta,
        "spec": js_spec,
    }
    max_js_len = _max_workflow_name_len(js_doc, "JobSet")
    _normalize_workflow_name(meta, ann, max_js_len)
    return js_doc


def _scale_active_deadline_seconds(
    target_spec: dict[str, Any],
    speedup: float,
    *,
    raw_duration_sec: float | None = None,
    compressed_duration_sec: float | None = None,
) -> None:
    """Scale Kubernetes activeDeadlineSeconds by 1/speedup with a minimum integer floor of 1 for positive deadlines.

    When `raw_duration_sec` and `compressed_duration_sec` are provided and the original deadline was
    strictly greater than `raw_duration_sec`, prevents `--min-pod-duration` clamping from inverting a
    healthy deadline below `ceil(compressed_duration_sec) + 1`.
    """
    if not isinstance(target_spec, dict) or "activeDeadlineSeconds" not in target_spec:
        return
    raw_val = target_spec.get("activeDeadlineSeconds")
    if raw_val is None or isinstance(raw_val, bool):
        return
    if isinstance(raw_val, int):
        numeric_val = float(raw_val)
    elif isinstance(raw_val, float) and math.isfinite(raw_val) and raw_val.is_integer():
        numeric_val = raw_val
    else:
        return
    if numeric_val < 0:
        return
    if numeric_val == 0:
        target_spec["activeDeadlineSeconds"] = 0
        return
    eff_speedup = max(1e-6, float(speedup))
    scaled = max(1, int(math.ceil((numeric_val / eff_speedup) - 1e-9)))
    if (
        raw_duration_sec is not None
        and compressed_duration_sec is not None
        and math.isfinite(raw_duration_sec)
        and math.isfinite(compressed_duration_sec)
        and raw_duration_sec > 0.0
        and compressed_duration_sec > 0.0
        and numeric_val > raw_duration_sec
    ):
        min_healthy = int(math.ceil(compressed_duration_sec - 1e-9)) + 1
        scaled = max(scaled, min_healthy)
    target_spec["activeDeadlineSeconds"] = scaled


def _inject_pod_execution_time_and_sanitize_workflow(
    raw_obj: dict[str, Any],
    exec_str: str,
    raw_duration_sec: float,
    compressed_duration_sec: float,
    pause_image_override: str | None = None,
    override_namespace: str | None = None,
    extra_pod_annotations: dict[str, str] | None = None,
    speedup: float = 1.0,
    *,
    scale_by_waves: bool = False,
    min_pod_duration_sec: float = 0.05,
    translate_unsupported_crds: bool = True,
    preserve_multikueue: bool = False,
    local_queue_name: str = "",
) -> tuple[dict[str, Any], int]:
    """Prepare a workflow object for submission and inject pod execution duration into all pod templates.

    Returns (prepared_manifest, total_pod_count).
    """
    eff_speedup = max(1e-6, float(speedup))
    obj = _fast_copy_json(raw_obj)
    obj.pop("status", None)
    kind = str(obj.get("kind") or "")
    orig_managed_by = str((obj.get("spec") or {}).get("managedBy") or "")

    meta = _clean_metadata(obj.get("metadata") or {}, copy_meta=False)
    if override_namespace and meta.get("namespace"):
        meta["namespace"] = override_namespace
    ann = dict(meta.get("annotations") or {})
    for leaked_key in LEAKED_RUNTIME_ANNOTATIONS:
        ann.pop(leaked_key, None)
    for adm_key in KUEUE_ADMISSION_INJECTED_ANNOTATIONS:
        ann.pop(adm_key, None)
    if kind != "Deployment":
        for non_dep_key in NON_DEPLOYMENT_LEAKED_ANNOTATIONS:
            ann.pop(non_dep_key, None)
    _normalize_workflow_name(meta, ann, _max_workflow_name_len(obj, kind))
    if kind == "Deployment":
        ann.pop("kueue-optimizer.gke.io/pod-execution-time-seconds", None)
        ann["kueue-optimizer.gke.io/long-running-pod"] = "true"
        ann["kueue-optimizer.gke.io/infinite-duration"] = "true"
    else:
        ann["kueue-optimizer.gke.io/pod-execution-time-seconds"] = exec_str
        ann["kueue-optimizer.gke.io/real-duration-sec"] = f"{raw_duration_sec:.2f}"
        ann["kueue-optimizer.gke.io/compressed-duration-sec"] = f"{compressed_duration_sec:.3f}"

    def _scale_startup_delay(src_ann: dict[str, Any]) -> str | None:
        raw_delay = parse_positive_duration_annotation(src_ann, "kueue-optimizer.gke.io/pod-startup-delay-seconds")
        if raw_delay is None or raw_delay <= 0:
            return None
        scaled = max(0.05, raw_delay / eff_speedup)
        if abs(scaled - round(scaled)) < 1e-3 and round(scaled) >= 1:
            return str(int(round(scaled)))
        return f"{max(50, int(round(scaled * 1000)))}ms"

    top_scaled_startup = _scale_startup_delay(ann)
    if top_scaled_startup is not None:
        ann["kueue-optimizer.gke.io/pod-startup-delay-seconds"] = top_scaled_startup
    top_never_ready = str(ann.get("kueue-optimizer.gke.io/pod-never-ready") or "").lower() == "true"

    labels = dict(meta.get("labels") or {})
    if not preserve_multikueue:
        for mk_key in MULTIKUEUE_WORKLOAD_META_KEYS:
            ann.pop(mk_key, None)
            labels.pop(mk_key, None)

    if extra_pod_annotations:
        ann.update({str(k): str(v) for k, v in extra_pod_annotations.items()})
    meta["annotations"] = ann
    labels["kueue-optimizer.gke.io/testrunner"] = "true"
    meta["labels"] = labels
    obj["metadata"] = meta

    if translate_unsupported_crds and kind in ("LeaderWorkerSet", "RayJob", "RayCluster"):
        obj = _translate_unsupported_workflow_to_jobset(
            obj,
            kind=kind,
            pause_image=pause_image_override or DEFAULT_PAUSE_IMAGE,
            preserve_multikueue=preserve_multikueue,
            local_queue_name=local_queue_name,
            _already_copied=True,
        )
        kind = "JobSet"
        meta = obj["metadata"]
        ann = meta["annotations"]

    spec = obj.setdefault("spec", {})
    if not preserve_multikueue and (
        str(spec.get("managedBy") or "") == MULTIKUEUE_CONTROLLER_NAME
        or orig_managed_by == MULTIKUEUE_CONTROLLER_NAME
    ):
        spec.pop("managedBy", None)
        ann["kueue-optimizer.gke.io/stripped-managed-by"] = MULTIKUEUE_CONTROLLER_NAME

    def _patch_pod_spec(
        pod_spec: dict[str, Any],
        *,
        dl_raw_dur: float | None = None,
        dl_comp_dur: float | None = None,
    ) -> None:
        if not isinstance(pod_spec, dict):
            return
        _scale_active_deadline_seconds(
            pod_spec,
            eff_speedup,
            raw_duration_sec=dl_raw_dur,
            compressed_duration_sec=dl_comp_dur,
        )
        if kind in ("Job", "JobSet"):
            if pod_spec.get("restartPolicy") not in ("Never", "OnFailure"):
                pod_spec["restartPolicy"] = "Never"
        else:
            pod_spec.setdefault("restartPolicy", "Never")
        sched_name = str(pod_spec.get("schedulerName") or "").strip()
        if sched_name and sched_name != "default-scheduler":
            pod_spec.pop("schedulerName", None)
        if pod_spec.get("priorityClassName"):
            pod_spec.pop("priority", None)
        if isinstance(pod_spec.get("schedulingGates"), list):
            kept_gates = [
                g
                for g in pod_spec["schedulingGates"]
                if not (isinstance(g, dict) and str(g.get("name") or "") == "kueue.x-k8s.io/topology")
            ]
            if kept_gates:
                pod_spec["schedulingGates"] = kept_gates
            else:
                pod_spec.pop("schedulingGates", None)
        overhead_blk = pod_spec.get("overhead")
        if isinstance(overhead_blk, dict) and overhead_blk and not pod_spec.get("runtimeClassName"):
            pod_spec["runtimeClassName"] = _overhead_runtime_class_name(overhead_blk)
        tolerations = list(pod_spec.get("tolerations") or [])
        if not any(t.get("key") == "kwok.x-k8s.io/node" for t in tolerations if isinstance(t, dict)):
            tolerations.append(
                {
                    "key": "kwok.x-k8s.io/node",
                    "operator": "Equal",
                    "value": "fake",
                    "effect": "NoSchedule",
                }
            )
        pod_spec["tolerations"] = tolerations
        for c_list_key in ("containers", "initContainers"):
            for c in pod_spec.get(c_list_key) or []:
                if isinstance(c, dict):
                    if pause_image_override:
                        c["image"] = pause_image_override
                    elif not c.get("image"):
                        c["image"] = DEFAULT_PAUSE_IMAGE
                    res_blk = c.get("resources")
                    if isinstance(res_blk, dict):
                        reqs_blk = res_blk.get("requests")
                        if isinstance(reqs_blk, dict):
                            for rk, rv in reqs_blk.items():
                                rk_s = str(rk)
                                if rk_s not in ("cpu", "memory", "ephemeral-storage", "pods") and (
                                    "/" in rk_s or rk_s.startswith("hugepages-")
                                ):
                                    lims_blk = res_blk.get("limits")
                                    if lims_blk is None:
                                        lims_blk = {}
                                        res_blk["limits"] = lims_blk
                                    if isinstance(lims_blk, dict) and rk_s not in lims_blk:
                                        lims_blk[rk_s] = rv

    def _strip_template_metadata(
        raw_meta: dict[str, Any],
        *,
        clean_server_fields: bool = False,
        strip_non_deployment: bool = True,
        promote_kueue_labels: bool = False,
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        t_meta = _clean_metadata(raw_meta, copy_meta=False) if clean_server_fields else raw_meta
        t_ann = dict(t_meta.get("annotations") or {})
        for leaked_key in LEAKED_RUNTIME_ANNOTATIONS:
            t_ann.pop(leaked_key, None)
        for adm_key in KUEUE_ADMISSION_INJECTED_ANNOTATIONS:
            t_ann.pop(adm_key, None)
        if strip_non_deployment:
            for non_dep_key in NON_DEPLOYMENT_LEAKED_ANNOTATIONS:
                t_ann.pop(non_dep_key, None)
        t_labels = dict(t_meta.get("labels") or {})
        if not preserve_multikueue:
            for mk_key in MULTIKUEUE_WORKLOAD_META_KEYS:
                t_ann.pop(mk_key, None)
                t_labels.pop(mk_key, None)
        if promote_kueue_labels:
            for k_lbl in ("kueue.x-k8s.io/queue-name", "kueue.x-k8s.io/priority-class"):
                if not str(labels.get(k_lbl) or "").strip():
                    promoted = str(
                        t_labels.get(k_lbl) or t_ann.get(k_lbl) or ann.get(k_lbl) or ""
                    ).strip()
                    if promoted:
                        labels[k_lbl] = promoted
                        meta["labels"] = labels
        for r_lbl in RESERVED_POD_LABELS:
            t_labels.pop(r_lbl, None)
        t_labels.pop("kueue-optimizer.gke.io/initial-pod", None)
        return t_meta, t_ann, t_labels

    def _finalize_template_metadata(
        t_meta: dict[str, Any],
        t_ann: dict[str, Any],
        t_labels: dict[str, Any],
        *,
        keep_empty_annotations: bool = True,
    ) -> None:
        if t_ann or keep_empty_annotations:
            t_meta["annotations"] = t_ann
        elif "annotations" in t_meta:
            t_meta.pop("annotations", None)
        if t_labels:
            t_meta["labels"] = t_labels
        elif "labels" in t_meta:
            t_meta.pop("labels", None)

    def _apply_pod_timing_annotations(t_ann: dict[str, Any]) -> None:
        tpl_scaled_delay = _scale_startup_delay(t_ann) or top_scaled_startup
        if tpl_scaled_delay is not None:
            t_ann["kueue-optimizer.gke.io/pod-startup-delay-seconds"] = tpl_scaled_delay
        if top_never_ready:
            t_ann["kueue-optimizer.gke.io/pod-never-ready"] = "true"
        if extra_pod_annotations:
            t_ann.update({str(k): str(v) for k, v in extra_pod_annotations.items()})

    def _compute_wave_timing(job_spec: dict[str, Any]) -> tuple[int, int, str, float, float, float, float]:
        parallelism = max(1, int(job_spec.get("parallelism") or job_spec.get("completions") or 1))
        completions = max(parallelism, int(job_spec.get("completions") or parallelism))
        waves = math.ceil(completions / parallelism)
        w_exec_str = exec_str
        job_raw_dur = raw_duration_sec
        job_comp_dur = compressed_duration_sec
        pod_raw_dur = raw_duration_sec
        pod_comp_dur = compressed_duration_sec
        if waves > 1:
            if scale_by_waves:
                per_wave_comp = max(min_pod_duration_sec, compressed_duration_sec / waves)
                w_exec_str = format_pod_execution_seconds(per_wave_comp, min_seconds=min_pod_duration_sec)
                job_comp_dur = max(compressed_duration_sec, per_wave_comp * waves)
                pod_raw_dur = raw_duration_sec / waves
                pod_comp_dur = per_wave_comp
            else:
                job_raw_dur = raw_duration_sec * waves
                job_comp_dur = compressed_duration_sec * waves
        return parallelism, waves, w_exec_str, job_raw_dur, job_comp_dur, pod_raw_dur, pod_comp_dur

    def _patch_pod_template(
        tpl: dict[str, Any],
        override_exec_str: str | None = None,
        *,
        dl_raw_dur: float | None = None,
        dl_comp_dur: float | None = None,
    ) -> None:
        if not isinstance(tpl, dict):
            return
        t_meta, t_ann, t_labels = _strip_template_metadata(tpl.setdefault("metadata", {}))
        t_ann["kueue-optimizer.gke.io/pod-execution-time-seconds"] = override_exec_str or exec_str
        _apply_pod_timing_annotations(t_ann)
        _finalize_template_metadata(t_meta, t_ann, t_labels)
        _patch_pod_spec(
            tpl.setdefault("spec", {}),
            dl_raw_dur=raw_duration_sec if dl_raw_dur is None else dl_raw_dur,
            dl_comp_dur=compressed_duration_sec if dl_comp_dur is None else dl_comp_dur,
        )

    def _patch_ray_cluster_spec(rcs: dict[str, Any]) -> int:
        added = 0
        if "headGroupSpec" in rcs and isinstance(rcs["headGroupSpec"], dict):
            _patch_pod_template(rcs["headGroupSpec"].setdefault("template", {}))
            added += 1
        for wg in rcs.get("workerGroupSpecs") or []:
            if isinstance(wg, dict):
                raw_wg_rep = wg.get("replicas")
                wg_rep = max(0, int(raw_wg_rep)) if raw_wg_rep is not None else 1
                raw_wg_hosts = wg.get("numOfHosts")
                wg_hosts = max(1, int(raw_wg_hosts)) if raw_wg_hosts is not None else 1
                added += wg_rep * wg_hosts
                _patch_pod_template(wg.setdefault("template", {}))
        return added

    total_pods = 0
    explicit_zero_replicas = False

    if kind == "JobSet":
        spec["suspend"] = True
        spec.pop("ttlSecondsAfterFinished", None)
        max_js_raw_dur = raw_duration_sec
        max_js_comp_dur = compressed_duration_sec
        rjs = spec.get("replicatedJobs") or []
        if rjs:
            explicit_zero_replicas = True
        for rj in rjs:
            raw_rj_rep = rj.get("replicas")
            replicas = max(0, int(raw_rj_rep)) if raw_rj_rep is not None else 1
            if replicas > 0:
                explicit_zero_replicas = False
            job_tpl = rj.setdefault("template", {})
            if isinstance(job_tpl, dict) and isinstance(job_tpl.get("metadata"), dict):
                j_meta, j_ann, j_labels = _strip_template_metadata(
                    job_tpl["metadata"], clean_server_fields=True
                )
                _finalize_template_metadata(j_meta, j_ann, j_labels, keep_empty_annotations=False)
                job_tpl["metadata"] = j_meta
            job_tpl_spec = job_tpl.setdefault("spec", {})
            job_tpl_spec.pop("ttlSecondsAfterFinished", None)
            parallelism, _rj_waves, rj_exec_str, rj_raw_dur, rj_comp_dur, rj_pod_raw_dur, rj_pod_comp_dur = (
                _compute_wave_timing(job_tpl_spec)
            )
            max_js_raw_dur = max(max_js_raw_dur, rj_raw_dur)
            max_js_comp_dur = max(max_js_comp_dur, rj_comp_dur)
            _scale_active_deadline_seconds(
                job_tpl_spec,
                eff_speedup,
                raw_duration_sec=rj_raw_dur,
                compressed_duration_sec=rj_comp_dur,
            )
            total_pods += replicas * parallelism
            _patch_pod_template(
                job_tpl_spec.setdefault("template", {}),
                override_exec_str=rj_exec_str,
                dl_raw_dur=rj_pod_raw_dur,
                dl_comp_dur=rj_pod_comp_dur,
            )
        _scale_active_deadline_seconds(
            spec,
            eff_speedup,
            raw_duration_sec=max_js_raw_dur,
            compressed_duration_sec=max_js_comp_dur,
        )

    elif kind == "Job":
        spec["suspend"] = True
        # Remove controller-generated UID selectors from scraped Jobs
        spec.pop("selector", None)
        spec.pop("manualSelector", None)
        spec.pop("ttlSecondsAfterFinished", None)
        parallelism, waves, job_exec_str, job_raw_dur, job_comp_dur, pod_raw_dur, pod_comp_dur = (
            _compute_wave_timing(spec)
        )
        if waves > 1 and scale_by_waves:
            ann["kueue-optimizer.gke.io/pod-execution-time-seconds"] = job_exec_str
            ann["kueue-optimizer.gke.io/pod-waves"] = str(waves)
        _scale_active_deadline_seconds(
            spec,
            eff_speedup,
            raw_duration_sec=job_raw_dur,
            compressed_duration_sec=job_comp_dur,
        )
        total_pods += parallelism
        _patch_pod_template(
            spec.setdefault("template", {}),
            override_exec_str=job_exec_str,
            dl_raw_dur=pod_raw_dur,
            dl_comp_dur=pod_comp_dur,
        )

    elif kind == "Deployment":
        raw_replicas = spec.get("replicas")
        replicas = max(0, int(raw_replicas)) if raw_replicas is not None else 1
        spec["replicas"] = replicas
        spec["paused"] = bool(spec.get("paused", False))
        total_pods += replicas
        tpl = spec.setdefault("template", {})
        t_meta, t_ann, t_labels = _strip_template_metadata(
            tpl.setdefault("metadata", {}),
            strip_non_deployment=False,
            promote_kueue_labels=True,
        )
        t_ann.pop("kueue-optimizer.gke.io/pod-execution-time-seconds", None)
        t_ann["kueue-optimizer.gke.io/long-running-pod"] = "true"
        t_ann["kueue-optimizer.gke.io/infinite-duration"] = "true"
        dep_applied_name = str(meta.get("name") or "")
        if dep_applied_name:
            t_ann["kueue-optimizer.gke.io/deployment-name"] = dep_applied_name
        _apply_pod_timing_annotations(t_ann)
        _finalize_template_metadata(t_meta, t_ann, t_labels)
        tpl_spec = tpl.setdefault("spec", {})
        _patch_pod_spec(tpl_spec)
        tpl_spec["restartPolicy"] = "Always"

    elif kind == "LeaderWorkerSet":
        raw_lws_rep = spec.get("replicas")
        replicas = max(0, int(raw_lws_rep)) if raw_lws_rep is not None else 1
        if replicas == 0:
            explicit_zero_replicas = True
        lwt = spec.setdefault("leaderWorkerTemplate", {})
        size = max(1, int(lwt.get("size") or 1))
        total_pods += replicas * size
        if "leaderTemplate" in lwt and isinstance(lwt["leaderTemplate"], dict):
            _patch_pod_template(lwt["leaderTemplate"])
        if "workerTemplate" in lwt and isinstance(lwt["workerTemplate"], dict):
            _patch_pod_template(lwt["workerTemplate"])

    elif kind == "RayJob":
        spec["suspend"] = True
        spec.pop("ttlSecondsAfterFinished", None)
        _scale_active_deadline_seconds(
            spec,
            eff_speedup,
            raw_duration_sec=raw_duration_sec,
            compressed_duration_sec=compressed_duration_sec,
        )
        rcs = spec.get("rayClusterSpec") or {}
        rcs_pods = _patch_ray_cluster_spec(rcs) if isinstance(rcs, dict) else 0
        total_pods += rcs_pods
        sub_mode = str(spec.get("submissionMode") or "").strip()
        sub_tpl = spec.get("submitterPodTemplate")
        if (
            isinstance(sub_tpl, dict)
            and bool(sub_tpl)
            and (sub_mode in ("", "K8sJobMode") or rcs_pods == 0)
        ):
            _patch_pod_template(sub_tpl)
            total_pods += 1

    elif kind == "RayCluster":
        spec["suspend"] = True
        total_pods += _patch_ray_cluster_spec(spec)

    elif kind == "Pod":
        total_pods += 1
        for r_lbl in RESERVED_POD_LABELS - _STANDALONE_POD_KEEP_LABELS:
            labels.pop(r_lbl, None)
        labels.pop("kueue-optimizer.gke.io/initial-pod", None)
        meta["labels"] = labels
        spec.pop("nodeName", None)
        _patch_pod_spec(spec, dl_raw_dur=raw_duration_sec, dl_comp_dur=compressed_duration_sec)

    return obj, (total_pods if (kind == "Deployment" or explicit_zero_replicas) else max(1, total_pods))
