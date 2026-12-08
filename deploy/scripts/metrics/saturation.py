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

"""Section 5.4 physical cluster saturation accounting and test-end snapshot loading."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
import json
import math
import os
import re
import subprocess
import time

from chamber.constants import (
    CHAMBER_INFRA_NAMESPACE,
    ROOT_DIR,
    SAT_SYSTEM_NAMESPACES as SAT_SYSTEM_NAMESPACES,
)
from chamber.parsers import (
    format_compact_si,
    format_resource_quantity,
    parse_k8s_quantity,
    parse_positive_duration_annotation,
    parse_rfc3339_epoch,
)
from chamber.scenario import extract_pod_spec_resources


SATURATION_TABLE_HEADERS: tuple[str, ...] = (
    "RESOURCE",
    "CLUSTER CAP",
    "EFFECTIVE SAT",
    "COMPLETED ONLY",
    "ACTIVE AT END",
    "FULL-DUR SAT",
    "EFFECTIVE / EVAL CAP",
)

ANN_POD_EXEC_TIME = "kueue-optimizer.gke.io/pod-execution-time-seconds"
ANN_INFINITE_DURATION = "kueue-optimizer.gke.io/infinite-duration"
ANN_PREEMPTED_T0_RESUBMIT = "kueue-optimizer.gke.io/preempted-t0-resubmit"
LABEL_JOB_COMPLETION_INDEX = "batch.kubernetes.io/job-completion-index"
LABEL_POD_GROUP_POD_INDEX = "kueue.x-k8s.io/pod-group-pod-index"

_FAILED_FINISH_TOKENS: tuple[str, ...] = (
    "failed",
    "failure",
    "error",
    "timeout",
    "ownernotfound",
    "outofsync",
    "backofflimitexceeded",
    "backoff limit",
    "deadlineexceeded",
    "deadline",
    "exceeded",
    "cancel",
    "abort",
    "podfailurepolicy",
    "pods succeeded: 0/",
)
_SUCCEEDED_FINISH_REASONS: frozenset[str] = frozenset({"succeeded"})
_SUCCEEDED_FINISH_MSG_TOKENS: tuple[str, ...] = (
    "successfully",
    "succeeded",
    "completed",
)
_ZERO_FAILED_MSG_RE = re.compile(r"\b0\s+failed\b|\bfailed\s*[:=]\s*0\b")
_FAILED_FINISH_MSG_RES: tuple[re.Pattern[str], ...] = (
    re.compile(r"\bfailed\b"),
    re.compile(r"\bfailure\b"),
    re.compile(r"\berror(?:s|ed)?\b"),
    re.compile(r"\btimeout\b"),
    re.compile(r"\bownernotfound\b"),
    re.compile(r"\boutofsync\b"),
    re.compile(r"\bbackofflimitexceeded\b"),
    re.compile(r"\bbackoff\s+limit\b"),
    re.compile(r"\bdeadlineexceeded\b"),
    re.compile(r"\bdeadline\b"),
    re.compile(r"\bexceeded\b"),
    re.compile(r"\bcancel"),
    re.compile(r"\babort"),
    re.compile(r"\bpodfailurepolicy\b"),
)


def _is_failed_finish_condition(fin_reason: str, fin_msg: str) -> bool:
    """Return True when a Kueue `Finished=True` condition indicates workload failure rather than success."""
    reason = str(fin_reason or "").strip().lower()
    msg = str(fin_msg or "").strip().lower()
    if reason in _SUCCEEDED_FINISH_REASONS:
        return "pods succeeded: 0/" in msg
    if any(tok in reason for tok in _FAILED_FINISH_TOKENS):
        return True
    if not msg:
        return False
    clean_msg = _ZERO_FAILED_MSG_RE.sub("", msg)
    if "pods succeeded: 0/" in clean_msg:
        return True
    return any(rx.search(clean_msg) is not None for rx in _FAILED_FINISH_MSG_RES)
_POD_OWNER_REF_KINDS: frozenset[str] = frozenset(
    {"Job", "JobSet", "StatefulSet", "RayCluster", "RayJob", "LeaderWorkerSet"}
)


def load_or_fetch_cluster_snapshot(
    snapshot_json_path: str,
    chamber_namespace: str,
    kubeconfig_path: str = "",
) -> dict | None:
    """Load pre-captured test-end snapshot JSON, or fall back to live chamber kubectl query if available."""
    if snapshot_json_path:
        try:
            with open(snapshot_json_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            if isinstance(data, dict) and ("nodes" in data or "workloads" in data):
                return data
        except Exception:
            pass

    if kubeconfig_path:
        kc_path = kubeconfig_path if os.path.isfile(kubeconfig_path) else ""
    elif (
        chamber_namespace
        and "/" not in chamber_namespace
        and "\\" not in chamber_namespace
        and ".." not in chamber_namespace
    ):
        default_kc = os.path.join(str(ROOT_DIR), f"kwok-{chamber_namespace}.kubeconfig")
        kc_path = default_kc if os.path.isfile(default_kc) else ""
    else:
        kc_path = ""

    if not kc_path:
        return None

    try:
        env = dict(os.environ, KUBECONFIG=kc_path)
        nodes_proc = subprocess.run(
            ["kubectl", "get", "nodes", "-o", "json"],
            env=env,
            capture_output=True,
            text=True,
            timeout=15.0,
            check=False,
        )
        if nodes_proc.returncode != 0:
            return None
        wl_proc = subprocess.run(
            ["kubectl", "get", "workloads.kueue.x-k8s.io", "-A", "-o", "json"],
            env=env,
            capture_output=True,
            text=True,
            timeout=15.0,
            check=False,
        )
        pods_proc = subprocess.run(
            ["kubectl", "get", "pods", "-A", "-o", "json"],
            env=env,
            capture_output=True,
            text=True,
            timeout=15.0,
            check=False,
        )
        return {
            "capturedAtEpoch": time.time(),
            "nodes": (json.loads(nodes_proc.stdout) or {}).get("items") or [],
            "workloads": (
                (json.loads(wl_proc.stdout) or {}).get("items") or []
                if wl_proc.returncode == 0 and wl_proc.stdout
                else []
            ),
            "pods": (
                (json.loads(pods_proc.stdout) or {}).get("items") or []
                if pods_proc.returncode == 0 and pods_proc.stdout
                else []
            ),
        }
    except Exception:
        return None


@dataclass(frozen=True)
class PodSetSlice:
    """Resource footprint and optional configured duration for one PodSet of a Workload."""

    name: str
    pod_count: int
    resources: dict[str, float]
    cfg_dur_sec: float | None = None
    is_infinite: bool = False
    requested_pod_count: int | None = None


@dataclass(frozen=True)
class WorkloadSaturationClassification:
    """Pure Section 5.4 classification and resource-second contribution for a single Workload."""

    outcome: str  # "out_of_window" | "completed" | "active_at_end" | "excluded_interrupted" | "admitted_pending_pods" | "pending"
    pod_count: int
    eff_res_sec: dict[str, float] = field(default_factory=dict)
    full_res_sec: dict[str, float] = field(default_factory=dict)


def _pod_matches_podset(pod: dict, ps_name: str) -> bool:
    if not ps_name:
        return False
    p_meta = pod.get("metadata") or {}
    p_labels = p_meta.get("labels") or {}
    p_anns = p_meta.get("annotations") or {}
    if ps_name in (
        str(p_anns.get("kueue.x-k8s.io/role-hash") or ""),
        str(p_labels.get("jobset.sigs.k8s.io/replicatedjob-name") or ""),
        str(p_anns.get("jobset.sigs.k8s.io/replicatedjob-name") or ""),
        str(p_labels.get("kueue.x-k8s.io/podset") or ""),
        str(p_anns.get("kueue.x-k8s.io/podset") or ""),
        str(p_labels.get("ray.io/group") or ""),
    ):
        return True
    if ps_name == "head" and (
        str(p_labels.get("ray.io/node-type") or "") == "head"
        or str(p_labels.get("ray.io/group") or "") == "headgroup"
    ):
        return True
    lws_worker_idx = p_labels.get("leaderworkerset.sigs.k8s.io/worker-index")
    if lws_worker_idx is not None:
        idx_str = str(lws_worker_idx).strip()
        if ps_name == "leader" and idx_str == "0":
            return True
        if ps_name == "worker" and idx_str and idx_str != "0":
            return True
    kf_replica = str(
        p_labels.get("training.kubeflow.org/replica-type")
        or p_labels.get("kubeflow.org/replica-type")
        or p_anns.get("training.kubeflow.org/replica-type")
        or ""
    ).strip()
    if kf_replica and kf_replica.lower() == ps_name.lower():
        return True
    return False


def _pod_dedup_preference_key(pod: dict) -> tuple[int, int, float, float, str]:
    """Order-independent tie-breaking key preferring Succeeded > live non-terminating > newer replacement."""
    p_meta = pod.get("metadata") or {}
    p_status = pod.get("status") or {}
    phase = str(p_status.get("phase") or "")
    is_succeeded = 1 if phase == "Succeeded" else 0
    is_not_terminating = 0 if p_meta.get("deletionTimestamp") else 1
    start_ep = parse_rfc3339_epoch(p_status.get("startTime"))
    created_ep = parse_rfc3339_epoch(p_meta.get("creationTimestamp"))
    uid_or_name = str(p_meta.get("uid") or p_meta.get("name") or "")
    return (
        is_succeeded,
        is_not_terminating,
        start_ep if start_ep is not None else -1.0,
        created_ep if created_ep is not None else -1.0,
        uid_or_name,
    )


def _distinct_podset_pods(
    assoc_pods: list[dict],
    ps_name: str,
    *,
    is_single_podset: bool,
    allowed_phases: tuple[str, ...],
) -> list[dict]:
    """Return distinct pods in `allowed_phases` for one PodSet, deduplicating Indexed/PodGroup retries."""
    by_key: dict[tuple[str, ...], tuple[tuple[int, int, float, float, str] | None, dict]] = {}
    for pod in assoc_pods:
        if not isinstance(pod, dict):
            continue
        phase = str((pod.get("status") or {}).get("phase") or "")
        if phase not in allowed_phases:
            continue
        if not is_single_podset and not _pod_matches_podset(pod, ps_name):
            continue
        p_meta = pod.get("metadata") or {}
        p_labels = p_meta.get("labels") or {}
        p_anns = p_meta.get("annotations") or {}
        comp_idx = p_labels.get(LABEL_JOB_COMPLETION_INDEX)
        if comp_idx is None:
            comp_idx = p_anns.get(LABEL_JOB_COMPLETION_INDEX)
        pg_idx = p_labels.get(LABEL_POD_GROUP_POD_INDEX)
        if pg_idx is None:
            pg_idx = p_anns.get(LABEL_POD_GROUP_POD_INDEX)
        if comp_idx is not None:
            rj_name = str(
                p_labels.get("jobset.sigs.k8s.io/replicatedjob-name")
                or p_anns.get("jobset.sigs.k8s.io/replicatedjob-name")
                or ""
            )
            key = (
                "idx",
                rj_name,
                str(
                    p_labels.get("jobset.sigs.k8s.io/job-index")
                    or p_labels.get("batch.kubernetes.io/job-name")
                    or ""
                ),
                str(comp_idx),
            )
        elif pg_idx is not None:
            key = (
                "pg_idx",
                str(p_anns.get("kueue.x-k8s.io/role-hash") or ps_name),
                str(pg_idx),
            )
        else:
            key = ("pod", str(p_meta.get("uid") or p_meta.get("name") or id(pod)))
        prev = by_key.get(key)
        if prev is None:
            by_key[key] = (None, pod)
        else:
            prev_rank, prev_pod = prev
            if prev_rank is None:
                prev_rank = _pod_dedup_preference_key(prev_pod)
            cand_rank = _pod_dedup_preference_key(pod)
            if cand_rank > prev_rank:
                by_key[key] = (cand_rank, pod)
            elif prev[0] is None:
                by_key[key] = (prev_rank, prev_pod)
    return [entry[1] for entry in by_key.values()]


def _pod_terminated_finish_epoch(pod: dict) -> float | None:
    p_meta = pod.get("metadata") or {}
    p_status = pod.get("status") or {}
    term_fin_epochs: list[float] = []
    for cs in p_status.get("containerStatuses") or []:
        if isinstance(cs, dict):
            t_fin_cs = parse_rfc3339_epoch((((cs.get("state") or {}).get("terminated") or {}).get("finishedAt")))
            if t_fin_cs is not None:
                term_fin_epochs.append(t_fin_cs)
    if term_fin_epochs:
        return max(term_fin_epochs)
    return parse_rfc3339_epoch(p_meta.get("deletionTimestamp"))


def _pod_spec_has_missing_resource_key(pod_spec: dict | None, existing_totals: dict[str, float]) -> bool:
    """Fast check for whether a Pod spec declares any non-ephemeral resource absent from `existing_totals`."""
    if not isinstance(pod_spec, dict):
        return False
    for section in ("containers", "initContainers"):
        for container in pod_spec.get(section) or ():
            if not isinstance(container, dict):
                continue
            res = container.get("resources") or {}
            for bucket in (res.get("requests"), res.get("limits")):
                if isinstance(bucket, dict):
                    for rk in bucket:
                        if rk != "ephemeral-storage" and existing_totals.get(rk, 0.0) <= 0.0:
                            return True
    overhead = pod_spec.get("overhead")
    if isinstance(overhead, dict):
        for rk in overhead:
            if rk != "ephemeral-storage" and existing_totals.get(rk, 0.0) <= 0.0:
                return True
    return False


def _supplement_slices_from_psa(
    slices: list[PodSetSlice],
    psa_list: list[dict],
    *,
    wl_dur: float | None,
    wl_is_inf: bool,
) -> list[PodSetSlice]:
    """Fold non-1:1 `status.admission.podSetAssignments` into extracted PodSet slices."""
    psa_totals: dict[str, float] = {}
    psa_pod_count = 0
    for psa in psa_list:
        if psa.get("count") is not None:
            try:
                psa_pod_count += max(0, int(psa["count"]))
            except (ValueError, TypeError):
                pass
        for rk, rv in (psa.get("resourceUsage") or {}).items():
            if rk == "ephemeral-storage":
                continue
            parsed_v = parse_k8s_quantity(rv, rk)
            if math.isfinite(parsed_v) and parsed_v > 0.0:
                psa_totals[rk] = psa_totals.get(rk, 0.0) + parsed_v

    if not slices:
        if psa_pod_count > 0:
            psa_totals["pods"] = float(psa_pod_count)
        return [
            PodSetSlice(
                name="admission",
                pod_count=psa_pod_count,
                resources=psa_totals,
                cfg_dur_sec=wl_dur,
                is_infinite=wl_is_inf,
            )
        ]

    existing_totals: dict[str, float] = {}
    total_pods_cur = sum(s.pod_count for s in slices)
    for s in slices:
        for rk, rv in s.resources.items():
            existing_totals[rk] = existing_totals.get(rk, 0.0) + rv
    extra_by_rk = {
        rk: rv - existing_totals.get(rk, 0.0)
        for rk, rv in psa_totals.items()
        if rv > existing_totals.get(rk, 0.0)
    }
    if not extra_by_rk and psa_pod_count <= total_pods_cur:
        return slices

    updated_slices: list[PodSetSlice] = []
    weight_denom = float(total_pods_cur) if total_pods_cur > 0 else float(len(slices))
    for idx, s in enumerate(slices):
        new_res = dict(s.resources)
        weight = (float(s.pod_count) / weight_denom) if total_pods_cur > 0 else (1.0 / weight_denom)
        for rk, delta in extra_by_rk.items():
            new_res[rk] = new_res.get(rk, 0.0) + delta * weight
        new_cnt = s.pod_count
        if idx == 0 and psa_pod_count > total_pods_cur:
            new_cnt += psa_pod_count - total_pods_cur
            new_res["pods"] = float(new_cnt)
        updated_slices.append(
            PodSetSlice(
                name=s.name,
                pod_count=new_cnt,
                resources=new_res,
                cfg_dur_sec=s.cfg_dur_sec,
                is_infinite=s.is_infinite,
                requested_pod_count=s.requested_pod_count,
            )
        )
    return updated_slices


def _supplement_slices_from_pods(
    slices: list[PodSetSlice],
    valid_pods: list[dict],
    *,
    wl_dur: float | None,
    wl_is_inf: bool,
) -> list[PodSetSlice]:
    """Supplement missing PodSet resources or durations from instantiated Kubernetes Pods."""
    if not slices:
        pod_res_totals: dict[str, float] = {"pods": float(len(valid_pods))}
        pod_durs: list[float] = []
        for pod in valid_pods:
            p_anns = (pod.get("metadata") or {}).get("annotations") or {}
            if str(p_anns.get(ANN_INFINITE_DURATION) or "").lower() != "true":
                p_dur = parse_positive_duration_annotation(p_anns, ANN_POD_EXEC_TIME)
                if p_dur is not None:
                    pod_durs.append(p_dur)
            for rk, rv in extract_pod_spec_resources(pod.get("spec")).items():
                if math.isfinite(rv) and rv > 0.0:
                    pod_res_totals[rk] = pod_res_totals.get(rk, 0.0) + rv
        return [
            PodSetSlice(
                name="pods",
                pod_count=len(valid_pods),
                resources=pod_res_totals,
                cfg_dur_sec=max(pod_durs) if pod_durs else wl_dur,
                is_infinite=wl_is_inf and not pod_durs,
            )
        ]

    existing_totals: dict[str, float] = {}
    total_pods = sum(s.pod_count for s in slices)
    for s in slices:
        for rk, rv in s.resources.items():
            existing_totals[rk] = existing_totals.get(rk, 0.0) + rv

    missing_key_totals: dict[str, float] = {}
    if total_pods > 0 and any(
        _pod_spec_has_missing_resource_key(p.get("spec"), existing_totals) for p in valid_pods
    ):
        pod_res_list = [extract_pod_spec_resources(p.get("spec")) for p in valid_pods]
        all_pod_keys = {rk for pr in pod_res_list for rk in pr}
        for rk in all_pod_keys:
            if existing_totals.get(rk, 0.0) > 0.0:
                continue
            if len(pod_res_list) == total_pods:
                missing_key_totals[rk] = sum(pr.get(rk, 0.0) for pr in pod_res_list)
            else:
                missing_key_totals[rk] = max(pr.get(rk, 0.0) for pr in pod_res_list) * total_pods

    need_dur = any(s.cfg_dur_sec is None and not s.is_infinite for s in slices)
    if not missing_key_totals and not need_dur:
        return slices

    all_pod_durs: list[float] = []
    any_pod_inf = False
    matched_by_slice: dict[str, list[dict]] = {}
    if need_dur:
        slice_names_needing_dur = [s.name for s in slices if s.cfg_dur_sec is None and not s.is_infinite]
        for p in valid_pods:
            p_anns = (p.get("metadata") or {}).get("annotations") or {}
            if str(p_anns.get(ANN_INFINITE_DURATION) or "").lower() == "true":
                any_pod_inf = True
            else:
                d = parse_positive_duration_annotation(p_anns, ANN_POD_EXEC_TIME)
                if d is not None:
                    all_pod_durs.append(d)
            for s_name in slice_names_needing_dur:
                if _pod_matches_podset(p, s_name):
                    matched_by_slice.setdefault(s_name, []).append(p)

    updated_slices: list[PodSetSlice] = []
    for s in slices:
        new_res = dict(s.resources)
        if missing_key_totals and s.pod_count > 0 and total_pods > 0:
            weight = float(s.pod_count) / float(total_pods)
            for rk, total_v in missing_key_totals.items():
                new_res[rk] = total_v * weight
        new_dur = s.cfg_dur_sec
        new_is_inf = s.is_infinite
        if new_dur is None and not new_is_inf:
            matched_pods = matched_by_slice.get(s.name, [])
            if matched_pods:
                matched_durs: list[float] = []
                matched_has_inf = False
                for p in matched_pods:
                    p_anns = (p.get("metadata") or {}).get("annotations") or {}
                    if str(p_anns.get(ANN_INFINITE_DURATION) or "").lower() == "true":
                        matched_has_inf = True
                        continue
                    d = parse_positive_duration_annotation(p_anns, ANN_POD_EXEC_TIME)
                    if d is not None:
                        matched_durs.append(d)
                if matched_durs:
                    new_dur = max(matched_durs)
                elif matched_has_inf:
                    new_is_inf = True
            elif len(slices) == 1:
                if all_pod_durs:
                    new_dur = max(all_pod_durs)
                elif any_pod_inf:
                    new_is_inf = True
            elif (
                all_pod_durs
                and len(all_pod_durs) == len(valid_pods)
                and len(set(all_pod_durs)) == 1
            ):
                new_dur = all_pod_durs[0]
        updated_slices.append(
            PodSetSlice(
                name=s.name,
                pod_count=s.pod_count,
                resources=new_res,
                cfg_dur_sec=new_dur,
                is_infinite=new_is_inf,
                requested_pod_count=s.requested_pod_count,
            )
        )
    return updated_slices


def extract_workload_podset_slices(
    wl: dict,
    assoc_pods: list[dict] | None = None,
) -> list[PodSetSlice]:
    """Extract per-PodSet resource footprints and configured durations for a Kueue Workload.

    Handles:
      - Per-PodSet `kueue-optimizer.gke.io/pod-execution-time-seconds` annotations (so short and long
        PodSets are credited independently rather than all using the maximum duration).
      - Authoritative partial-admission counts and `resourceUsage` from `status.admission.podSetAssignments`
        when assignments map 1-to-1 to `spec.podSets`.
      - Zero-count PodSets (`count: 0`), which contribute 0 pods and 0 resources.
      - Supplementation from instantiated Kubernetes Pods when resources or durations appear only on Pods.
    """
    meta = wl.get("metadata") or {}
    spec = wl.get("spec") or {}
    valid_pod_sets = [ps for ps in (spec.get("podSets") or []) if isinstance(ps, dict)]
    admission = (wl.get("status") or {}).get("admission") or {}
    psa_list = [psa for psa in (admission.get("podSetAssignments") or []) if isinstance(psa, dict)]

    wl_anns = meta.get("annotations") or {}
    wl_is_inf = str(wl_anns.get(ANN_INFINITE_DURATION) or "").lower() == "true"
    wl_dur = None if wl_is_inf else parse_positive_duration_annotation(wl_anns, ANN_POD_EXEC_TIME)

    psa_by_name: dict[str, dict] = {
        str(psa["name"]): psa for psa in psa_list if psa.get("name")
    }
    ps_names = [str(ps.get("name") or "") for ps in valid_pod_sets]
    is_1to1_psa = bool(psa_list) and len(psa_list) == len(valid_pod_sets) and (
        (len(psa_by_name) == len(psa_list) and all(n in psa_by_name for n in ps_names))
        or len(valid_pod_sets) == 1
    )

    slices: list[PodSetSlice] = []
    for idx, ps in enumerate(valid_pod_sets):
        ps_name = ps_names[idx] or f"podset-{idx}"
        raw_ps_cnt = ps.get("count")
        ps_spec_count = max(0, int(raw_ps_cnt)) if raw_ps_cnt is not None else 1

        matched_psa: dict | None = None
        if is_1to1_psa:
            matched_psa = psa_by_name.get(ps_names[idx]) if ps_names[idx] in psa_by_name else psa_list[idx]

        eff_count = ps_spec_count
        if matched_psa is not None and matched_psa.get("count") is not None:
            try:
                eff_count = max(0, int(matched_psa["count"]))
            except (ValueError, TypeError):
                pass
        req_count = ps_spec_count if (ps.get("minCount") is not None and ps_spec_count > eff_count) else None

        tpl = ps.get("template") or {}
        tpl_meta = tpl.get("metadata") or {}
        tpl_anns = tpl_meta.get("annotations") or {}
        tpl_dur = parse_positive_duration_annotation(tpl_anns, ANN_POD_EXEC_TIME)
        is_ps_inf = (
            str(tpl_anns.get(ANN_INFINITE_DURATION) or "").lower() == "true"
            or (wl_is_inf and tpl_dur is None)
        )
        ps_dur = None if is_ps_inf else (tpl_dur or wl_dur)

        ps_res: dict[str, float] = {}
        if eff_count > 0:
            per_pod = extract_pod_spec_resources(tpl.get("spec"))
            for rk, rv in per_pod.items():
                if math.isfinite(rv) and rv > 0.0:
                    ps_res[rk] = rv * eff_count
            if matched_psa is not None:
                for rk, rv in (matched_psa.get("resourceUsage") or {}).items():
                    if rk == "ephemeral-storage":
                        continue
                    parsed_v = parse_k8s_quantity(rv, rk)
                    if math.isfinite(parsed_v) and parsed_v >= 0.0:
                        ps_res[rk] = parsed_v
            ps_res["pods"] = float(eff_count)

        slices.append(
            PodSetSlice(
                name=ps_name,
                pod_count=eff_count,
                resources=ps_res,
                cfg_dur_sec=ps_dur,
                is_infinite=is_ps_inf,
                requested_pod_count=req_count,
            )
        )

    if psa_list and not is_1to1_psa:
        slices = _supplement_slices_from_psa(slices, psa_list, wl_dur=wl_dur, wl_is_inf=wl_is_inf)

    valid_pods = [p for p in (assoc_pods or []) if isinstance(p, dict)]
    if valid_pods:
        slices = _supplement_slices_from_pods(slices, valid_pods, wl_dur=wl_dur, wl_is_inf=wl_is_inf)

    return slices


def extract_workload_resource_size_and_cfg_duration(
    wl: dict,
    assoc_pods: list[dict] | None = None,
) -> tuple[dict[str, float], float | None]:
    """Extract total workload resource requests and maximum configured execution duration across PodSets."""
    slices = extract_workload_podset_slices(wl, assoc_pods=assoc_pods)
    totals: dict[str, float] = {}
    cfg_durs: list[float] = []
    for s in slices:
        for rk, rv in s.resources.items():
            totals[rk] = totals.get(rk, 0.0) + rv
        if s.cfg_dur_sec is not None:
            cfg_durs.append(s.cfg_dur_sec)
    if "pods" not in totals:
        totals["pods"] = float(sum(s.pod_count for s in slices))
    return totals, (max(cfg_durs) if cfg_durs else None)


def completed_effective_duration(
    t_start: float,
    t_finish: float,
    start_epoch: float,
    end_epoch: float,
    cfg_dur: float | None,
) -> tuple[float, float]:
    """Return (d_eff, d_full) for a completed workload/pod within [start_epoch, end_epoch]."""
    start_f = float(start_epoch)
    end_f = float(end_epoch)
    eval_duration = max(0.0, end_f - start_f)
    has_cfg = (
        cfg_dur is not None
        and not isinstance(cfg_dur, bool)
        and math.isfinite(float(cfg_dur))
        and float(cfg_dur) > 0.0
    )

    # No overlap with [start_epoch, end_epoch] -> zero effective credit.
    if t_start >= end_f or t_finish <= start_f:
        return 0.0, (float(cfg_dur) if has_cfg else 0.0)

    in_window_wall = max(0.0, min(t_finish, end_f) - max(t_start, start_f))
    if not has_cfg:
        return in_window_wall, in_window_wall

    d_full = float(cfg_dur)
    max_possible = min(d_full, eval_duration)
    if in_window_wall <= 0.0:
        # Same-second RFC3339 timestamps inside the window: actual runtime is < 1s.
        d_eff = min(max_possible, 1.0) if t_finish >= t_start else 0.0
    elif t_start >= start_f and t_finish <= end_f and abs(in_window_wall - max_possible) <= 1.5:
        # Fully inside the window: snap 1s RFC3339 rounding jitter to configured duration.
        d_eff = max_possible
    else:
        d_eff = min(max_possible, in_window_wall)
    return d_eff, d_full


@dataclass
class _SaturationAccumulator:
    eff_res_sec_completed: dict[str, float] = field(default_factory=dict)
    eff_res_sec_active: dict[str, float] = field(default_factory=dict)
    full_dur_res_sec_qual: dict[str, float] = field(default_factory=dict)
    cnt_completed: int = 0
    cnt_active_end: int = 0
    cnt_excluded_interrupted: int = 0
    cnt_admitted_pending_pods: int = 0
    cnt_pending: int = 0
    pods_completed: int = 0
    pods_active_end: int = 0
    pods_excluded_interrupted: int = 0
    pods_admitted_pending_pods: int = 0
    pods_pending: int = 0
    cnt_infra_completed: int = 0
    cnt_infra_active: int = 0


def _parse_capacity_mapping(raw_cap: dict | None) -> dict[str, float]:
    out: dict[str, float] = {}
    if not isinstance(raw_cap, dict):
        return out
    for rk, rv in raw_cap.items():
        if rk == "ephemeral-storage" or isinstance(rv, bool) or rv is None:
            continue
        if isinstance(rv, (int, float)):
            val = float(rv)
        else:
            val = parse_k8s_quantity(rv, rk)
        if math.isfinite(val) and val > 0.0:
            out[str(rk)] = val
    return out


def _aggregate_cluster_capacity(nodes: list[dict]) -> dict[str, float]:
    cluster_cap: dict[str, float] = {}
    for node in nodes:
        if not isinstance(node, dict):
            continue
        st = node.get("status") or {}
        alloc = st.get("allocatable") or st.get("capacity") or {}
        for rk, rv in _parse_capacity_mapping(alloc).items():
            cluster_cap[rk] = cluster_cap.get(rk, 0.0) + rv
    return cluster_cap


def _integrate_cluster_capacity(
    nodes: list[dict],
    start_epoch: float,
    end_epoch: float,
    node_timeline: list[dict] | None = None,
) -> tuple[dict[str, float], dict[str, float]]:
    """Integrate physical cluster capacity (resource-seconds) over [start_epoch, end_epoch].

    Returns `(cap_res_sec, avg_cap)` where `avg_cap[rk] = cap_res_sec[rk] / eval_duration`.
    Uses piecewise-constant `node_timeline` when provided; otherwise integrates surviving `nodes`
    clipped to each node's `[creationTimestamp, deletionTimestamp]` overlap with `[start_epoch, end_epoch]`.
    """
    start_f = float(start_epoch)
    end_f = float(end_epoch)
    eval_duration = max(0.0, end_f - start_f)
    if eval_duration <= 0.0:
        return {}, {}

    cap_res_sec: dict[str, float] = {}
    parsed_timeline: list[tuple[float, dict[str, float]]] = []
    for entry in node_timeline or []:
        if not isinstance(entry, dict) or entry.get("epoch") is None or isinstance(entry.get("epoch"), bool):
            continue
        try:
            ep = float(entry["epoch"])
        except (TypeError, ValueError):
            continue
        if not math.isfinite(ep):
            continue
        raw_cap = entry.get("capacity") if entry.get("capacity") is not None else entry.get("allocatable")
        parsed_timeline.append((ep, _parse_capacity_mapping(raw_cap)))

    if parsed_timeline:
        parsed_timeline.sort(key=lambda item: item[0])
        cur_cap: dict[str, float] = {}
        idx = 0
        while idx < len(parsed_timeline) and parsed_timeline[idx][0] <= start_f:
            cur_cap = parsed_timeline[idx][1]
            idx += 1
        if idx == 0 and parsed_timeline[0][0] <= start_f + 1e-3:
            # Compensate for 3-decimal --start-epoch CLI formatting rounding down by up to 0.5ms.
            cur_cap = parsed_timeline[0][1]
            idx = 1
        prev_t = start_f
        while idx < len(parsed_timeline) and parsed_timeline[idx][0] < end_f:
            next_t, next_cap = parsed_timeline[idx]
            dt = max(0.0, next_t - prev_t)
            if dt > 0.0:
                for rk, rv in cur_cap.items():
                    cap_res_sec[rk] = cap_res_sec.get(rk, 0.0) + rv * dt
            cur_cap = next_cap
            prev_t = next_t
            idx += 1
        tail_dt = max(0.0, end_f - prev_t)
        if tail_dt > 0.0:
            for rk, rv in cur_cap.items():
                cap_res_sec[rk] = cap_res_sec.get(rk, 0.0) + rv * tail_dt
    else:
        for node in nodes:
            if not isinstance(node, dict):
                continue
            meta = node.get("metadata") or {}
            t_created = parse_rfc3339_epoch(meta.get("creationTimestamp"))
            t_deleted = parse_rfc3339_epoch(meta.get("deletionTimestamp"))
            n_start = max(start_f, t_created) if t_created is not None else start_f
            n_end = min(end_f, t_deleted) if t_deleted is not None else end_f
            n_dur = max(0.0, n_end - n_start)
            if n_dur <= 0.0:
                continue
            st = node.get("status") or {}
            alloc = st.get("allocatable") or st.get("capacity") or {}
            for rk, rv in _parse_capacity_mapping(alloc).items():
                cap_res_sec[rk] = cap_res_sec.get(rk, 0.0) + rv * n_dur

    avg_cap = {rk: val / eval_duration for rk, val in cap_res_sec.items() if val > 0.0}
    return cap_res_sec, avg_cap


def _partition_and_index_pods(
    pods: list[dict],
) -> tuple[dict[tuple[str, str], list[dict]], dict[tuple[str, str], list[dict]], list[dict]]:
    """Single-pass pod indexer returning `(pods_by_wl_key, pods_by_pod_name, infra_pods)`."""
    pods_by_wl_key: dict[tuple[str, str], list[dict]] = {}
    pods_by_pod_name: dict[tuple[str, str], list[dict]] = {}
    infra_pods: list[dict] = []
    for pod in pods:
        if not isinstance(pod, dict):
            continue
        p_meta = pod.get("metadata") or {}
        p_ns = str(p_meta.get("namespace") or "default")
        if p_ns == CHAMBER_INFRA_NAMESPACE:
            infra_pods.append(pod)
            continue
        if p_ns in SAT_SYSTEM_NAMESPACES:
            continue
        p_name = p_meta.get("name")
        if p_name:
            pods_by_pod_name.setdefault((p_ns, str(p_name)), []).append(pod)
        p_labels = p_meta.get("labels") or {}
        p_anns = p_meta.get("annotations") or {}
        candidate_keys: set[str] = set()
        for k_name in (
            p_anns.get("kueue.x-k8s.io/pod-group-name"),
            p_labels.get("kueue.x-k8s.io/pod-group-name"),
            p_anns.get("kueue.x-k8s.io/prebuilt-workload-name"),
            p_labels.get("kueue.x-k8s.io/prebuilt-workload-name"),
            p_anns.get("kueue.x-k8s.io/workload"),
            p_anns.get("kueue.x-k8s.io/workload-slice-name"),
            p_labels.get("jobset.sigs.k8s.io/jobset-name"),
            p_anns.get("jobset.sigs.k8s.io/jobset-name"),
            p_labels.get("batch.kubernetes.io/job-name"),
            p_labels.get("job-name"),
            p_labels.get("leaderworkerset.sigs.k8s.io/name"),
            p_labels.get("ray.io/cluster"),
            p_labels.get("ray.io/job"),
            p_labels.get("training.kubeflow.org/job-name"),
            p_labels.get("kubeflow.org/job-name"),
        ):
            if k_name:
                candidate_keys.add(str(k_name))
        for oref in p_meta.get("ownerReferences") or ():
            if (
                isinstance(oref, dict)
                and str(oref.get("kind") or "") in _POD_OWNER_REF_KINDS
                and oref.get("name")
            ):
                candidate_keys.add(str(oref["name"]))
        for k_name in candidate_keys:
            pods_by_wl_key.setdefault((p_ns, k_name), []).append(pod)
    return pods_by_wl_key, pods_by_pod_name, infra_pods


def _index_pods_by_owner(pods: list[dict]) -> dict[tuple[str, str], list[dict]]:
    pods_by_wl_key, pods_by_pod_name, _ = _partition_and_index_pods(pods)
    combined = {k: list(v) for k, v in pods_by_wl_key.items()}
    for k, v in pods_by_pod_name.items():
        bucket = combined.setdefault(k, [])
        existing_ids = {id(p) for p in bucket}
        bucket.extend(p for p in v if id(p) not in existing_ids)
    return combined


def _running_effective_duration(
    t_start: float,
    start_epoch: float,
    end_epoch: float,
    cfg_dur: float | None,
) -> tuple[float, float]:
    """Return `(d_eff, d_full)` for an active pod/workload running uninterrupted at `end_epoch`."""
    start_f = float(start_epoch)
    end_f = float(end_epoch)
    effective_start = max(start_f, min(float(t_start), end_f))
    elapsed = max(0.0, end_f - effective_start)
    if (
        cfg_dur is not None
        and not isinstance(cfg_dur, bool)
        and math.isfinite(float(cfg_dur))
        and float(cfg_dur) > 0.0
    ):
        d_full = float(cfg_dur)
        return min(d_full, elapsed), d_full
    return elapsed, elapsed


def _pod_container_start_epoch(p_status: dict) -> float | None:
    cs_starts: list[float] = []
    for cs in p_status.get("containerStatuses") or ():
        if not isinstance(cs, dict):
            continue
        state = cs.get("state") or {}
        for phase_key in ("running", "terminated"):
            t_cs = parse_rfc3339_epoch((state.get(phase_key) or {}).get("startedAt"))
            if t_cs is not None:
                cs_starts.append(t_cs)
    return min(cs_starts) if cs_starts else None


def _resolve_pod_start_epoch(
    pod: dict,
    *,
    t_admit: float,
    requeue_cnt: int,
) -> float:
    """Resolve a Pod's effective execution start without crediting scheduling-gate queue wait or pre-eviction time."""
    p_meta = pod.get("metadata") or {}
    p_status = pod.get("status") or {}
    pod_start_raw = parse_rfc3339_epoch(p_status.get("startTime"))
    if pod_start_raw is None:
        pod_start_raw = _pod_container_start_epoch(p_status)
    if pod_start_raw is not None:
        pod_start = pod_start_raw
    else:
        # Never fall back to pre-admission `creationTimestamp` (which includes scheduling-gate queue wait).
        pod_created = parse_rfc3339_epoch(p_meta.get("creationTimestamp"))
        pod_start = max(t_admit, pod_created) if pod_created is not None else t_admit
    if requeue_cnt > 0 and pod_start < t_admit:
        pod_start = t_admit
    return pod_start


def _cap_podset_pods_for_credit(ps: PodSetSlice, distinct_pods: list[dict]) -> list[dict]:
    """Bound Non-Indexed/Deployment surge or terminating overlap pods to the PodSet's expected concurrency."""
    if ps.pod_count <= 0 or len(distinct_pods) <= ps.pod_count:
        return distinct_pods
    running_pods: list[dict] = []
    succ_pods: list[dict] = []
    for pod in distinct_pods:
        phase = str((pod.get("status") or {}).get("phase") or "")
        if phase == "Running":
            running_pods.append(pod)
        elif phase == "Succeeded":
            succ_pods.append(pod)
    if len(running_pods) > ps.pod_count:
        running_pods = sorted(running_pods, key=_pod_dedup_preference_key, reverse=True)[: ps.pod_count]
    max_succ = max(ps.pod_count, ps.requested_pod_count or ps.pod_count)
    if len(succ_pods) > max_succ:
        succ_pods = sorted(succ_pods, key=_pod_dedup_preference_key, reverse=True)[:max_succ]
    return succ_pods + running_pods


def _credit_podset_per_pod(
    ps: PodSetSlice,
    distinct_pods: list[dict],
    *,
    t_admit: float,
    requeue_cnt: int,
    start_epoch: float,
    end_epoch: float,
    default_finish_epoch: float,
    eff_res_sec: dict[str, float],
    full_res_sec: dict[str, float],
) -> None:
    """Accumulate per-pod effective and full-duration resource-seconds for a single PodSet."""
    if ps.pod_count <= 0 or not ps.resources or not distinct_pods:
        return
    bounded_pods = _cap_podset_pods_for_credit(ps, distinct_pods)
    start_f = float(start_epoch)
    end_f = float(end_epoch)
    per_pod_res = {rk: rv / float(ps.pod_count) for rk, rv in ps.resources.items()}
    for pod in bounded_pods:
        p_status = pod.get("status") or {}
        p_phase = str(p_status.get("phase") or "")
        pod_start = _resolve_pod_start_epoch(pod, t_admit=t_admit, requeue_cnt=requeue_cnt)
        if p_phase == "Succeeded":
            pod_fin = _pod_terminated_finish_epoch(pod)
            t_pfin = pod_fin if pod_fin is not None else default_finish_epoch
            # Skip out-of-window and pre-eviction Succeeded pods (clamped pod_start > t_pfin or
            # t_pfin <= t_admit on a requeued attempt) before completed_effective_duration so d_full is not inflated.
            if (
                t_pfin <= start_f
                or pod_start >= end_f
                or pod_start > t_pfin
                or (requeue_cnt > 0 and t_pfin <= t_admit)
            ):
                continue
            d_eff_pod, d_full_pod = completed_effective_duration(
                pod_start, t_pfin, start_f, end_f, ps.cfg_dur_sec
            )
        elif p_phase == "Running" and pod_start < end_f:
            d_eff_pod, d_full_pod = _running_effective_duration(
                pod_start, start_f, end_f, ps.cfg_dur_sec
            )
        else:
            continue
        for rk, r_amt in per_pod_res.items():
            eff_res_sec[rk] = eff_res_sec.get(rk, 0.0) + r_amt * d_eff_pod
            full_res_sec[rk] = full_res_sec.get(rk, 0.0) + r_amt * d_full_pod


def _partition_pods_by_podset(pods: list[dict], slices: list[PodSetSlice]) -> dict[str, list[dict]]:
    """Bucket pods by matched PodSet name in a single pass when a Workload has multiple PodSets."""
    by_ps: dict[str, list[dict]] = {ps.name: [] for ps in slices}
    for pod in pods:
        if not isinstance(pod, dict):
            continue
        for ps in slices:
            if _pod_matches_podset(pod, ps.name):
                by_ps[ps.name].append(pod)
                break
    return by_ps


def _is_resubmitted_t0_preemption(wl: dict, meta: dict) -> bool:
    if str((meta.get("annotations") or {}).get(ANN_PREEMPTED_T0_RESUBMIT) or "").lower() == "true":
        return True
    return any(
        isinstance(ps, dict)
        and str(
            (((ps.get("template") or {}).get("metadata") or {}).get("annotations") or {}).get(
                ANN_PREEMPTED_T0_RESUBMIT
            )
            or ""
        ).lower()
        == "true"
        for ps in ((wl.get("spec") or {}).get("podSets") or [])
    )


def _all_podsets_recovered(
    slices: list[PodSetSlice],
    pods: list[dict],
    pods_by_ps: dict[str, list[dict]] | None,
) -> bool:
    """Return True iff every non-empty PodSet has at least `ps.pod_count` distinct Succeeded pods."""
    is_single_ps = len(slices) == 1
    has_podset_matches = is_single_ps or bool(pods_by_ps and any(pods_by_ps.values()))
    if not has_podset_matches:
        total_req = sum(s.pod_count for s in slices)
        total_succ = sum(
            1 for p in pods if str((p.get("status") or {}).get("phase") or "") == "Succeeded"
        )
        return total_req > 0 and total_succ >= total_req
    for ps in slices:
        if ps.pod_count <= 0:
            continue
        ps_pods = pods if is_single_ps else (pods_by_ps.get(ps.name, []) if pods_by_ps is not None else [])
        distinct_succ = _distinct_podset_pods(
            ps_pods, ps.name, is_single_podset=True, allowed_phases=("Succeeded",)
        )
        if len(distinct_succ) < ps.pod_count:
            return False
    return any(ps.pod_count > 0 for ps in slices)


def classify_workload_for_saturation(
    wl: dict,
    assoc_pods: list[dict] | None,
    start_epoch: float,
    end_epoch: float,
) -> WorkloadSaturationClassification:
    """Classify one Kueue Workload and compute its per-PodSet effective/full resource-seconds."""
    meta = wl.get("metadata") or {}
    pods = assoc_pods or []
    start_f = float(start_epoch)
    end_f = float(end_epoch)
    eval_end_with_tol = end_f + 2.0

    slices = extract_workload_podset_slices(wl, assoc_pods=pods)
    wl_pod_count = sum(s.pod_count for s in slices)
    pod_phases = [str((p.get("status") or {}).get("phase") or "") for p in pods]

    st = wl.get("status") or {}
    conds = {
        str(c.get("type")): c
        for c in (st.get("conditions") or [])
        if isinstance(c, dict) and c.get("type")
    }
    c_finished = conds.get("Finished")
    c_admitted = conds.get("Admitted")
    c_quota = conds.get("QuotaReserved")
    c_evicted = conds.get("Evicted")
    c_preempted = conds.get("Preempted")

    is_finished_true = bool(c_finished and str(c_finished.get("status")) == "True")
    fin_reason = str((c_finished or {}).get("reason") or "").lower()
    fin_msg = str((c_finished or {}).get("message") or "").lower()
    is_failed_finish = _is_failed_finish_condition(fin_reason, fin_msg)
    has_failed_pods = "Failed" in pod_phases
    has_pending_pods = "Pending" in pod_phases
    succeeded_pods = sum(1 for ph in pod_phases if ph == "Succeeded")
    all_pods_succeeded = bool(pod_phases) and succeeded_pods == len(pod_phases)
    is_single_ps = len(slices) == 1
    pods_by_ps: dict[str, list[dict]] | None = None

    # Kueue emits `reason="JobFinished"` for both succeeded and failed Jobs; treat it as positive success
    # only when the message explicitly indicates success (without failure tokens) or live pods show recovery.
    is_succeeded_finish = is_finished_true and not is_failed_finish and (
        fin_reason in _SUCCEEDED_FINISH_REASONS
        or (
            fin_reason == "jobfinished"
            and (
                any(tok in fin_msg for tok in _SUCCEEDED_FINISH_MSG_TOKENS)
                or all_pods_succeeded
            )
        )
    )
    if (
        not is_succeeded_finish
        and is_finished_true
        and not is_failed_finish
        and fin_reason == "jobfinished"
        and has_failed_pods
        and succeeded_pods >= 1
    ):
        if pods and not is_single_ps:
            pods_by_ps = _partition_pods_by_podset(pods, slices)
        if _all_podsets_recovered(slices, pods, pods_by_ps):
            is_succeeded_finish = True

    is_evicted_true = bool(c_evicted and str(c_evicted.get("status")) == "True")
    is_preempted_true = bool(c_preempted and str(c_preempted.get("status")) == "True")
    # QuotaReserved=True without Admitted=True means AdmissionChecks are still pending (nothing ran yet).
    is_admitted_true = bool(c_admitted and str(c_admitted.get("status")) == "True")
    requeue_cnt = int(((st.get("requeueState") or {}).get("count")) or 0)

    c_admitted_ts = parse_rfc3339_epoch((c_admitted or {}).get("lastTransitionTime")) if is_admitted_true else None
    if c_admitted_ts is not None:
        t_admit = c_admitted_ts
    else:
        # Lazily parse non-Failed pod startTimes only when c_admitted timestamp is absent.
        pod_start_epochs = [
            ts
            for p, ph in zip(pods, pod_phases)
            if ph != "Failed"
            for ts in (parse_rfc3339_epoch((p.get("status") or {}).get("startTime")),)
            if ts is not None
        ]
        c_quota_ts = parse_rfc3339_epoch((c_quota or {}).get("lastTransitionTime")) if is_admitted_true else None
        t_created = parse_rfc3339_epoch(meta.get("creationTimestamp"))
        if pod_start_epochs:
            t_admit = min(pod_start_epochs)
        elif c_quota_ts is not None:
            t_admit = c_quota_ts
        elif t_created is not None:
            t_admit = t_created
        else:
            t_admit = start_f
    t_evicted = parse_rfc3339_epoch((c_evicted or {}).get("lastTransitionTime"))
    if requeue_cnt > 0 and t_evicted is not None and t_evicted > t_admit:
        t_admit = t_evicted

    c_finished_ts = parse_rfc3339_epoch((c_finished or {}).get("lastTransitionTime"))
    if c_finished_ts is not None:
        t_finish = c_finished_ts
    elif all_pods_succeeded:
        pod_fin_epochs = [tf for p in pods for tf in (_pod_terminated_finish_epoch(p),) if tf is not None]
        t_finish = max(pod_fin_epochs) if pod_fin_epochs else end_f
    else:
        t_finish = end_f

    # Ignore out-of-window completions (finished at/before start_epoch or admitted at/after end_epoch)
    if is_finished_true and (t_finish <= start_f or t_admit >= end_f):
        return WorkloadSaturationClassification(outcome="out_of_window", pod_count=wl_pod_count)

    all_pods_recovered = False
    if (
        not is_finished_true
        and all_pods_succeeded
        and not is_evicted_true
        and not is_preempted_true
        and not is_failed_finish
        and t_finish <= eval_end_with_tol
    ):
        if pods and not is_single_ps and pods_by_ps is None:
            pods_by_ps = _partition_pods_by_podset(pods, slices)
        all_pods_recovered = _all_podsets_recovered(slices, pods, pods_by_ps)

    # Case 1: Fully completed (succeeded) during the evaluation window
    if (
        is_finished_true
        and not is_evicted_true
        and not is_preempted_true
        and not is_failed_finish
        and (is_succeeded_finish or not has_failed_pods)
        and (not pods or succeeded_pods >= 1)
        and t_finish <= eval_end_with_tol
    ) or all_pods_recovered:
        if t_finish <= start_f or t_admit >= end_f:
            return WorkloadSaturationClassification(outcome="out_of_window", pod_count=wl_pod_count)
        eff_res_sec: dict[str, float] = {}
        full_res_sec: dict[str, float] = {}
        if pods and not is_single_ps and pods_by_ps is None:
            pods_by_ps = _partition_pods_by_podset(pods, slices)
        has_podset_matches = is_single_ps or bool(pods_by_ps and any(pods_by_ps.values()))
        unmatched_succ_scale = (
            min(1.0, float(succeeded_pods) / float(wl_pod_count))
            if (pods and not has_podset_matches and has_failed_pods and wl_pod_count > 0)
            else 1.0
        )
        for ps in slices:
            if not ps.resources:
                continue
            ps_pods = pods if is_single_ps else (pods_by_ps.get(ps.name, []) if pods_by_ps is not None else [])
            need_per_pod = False
            distinct_succ_pods: list[dict] = []
            if ps.pod_count > 0 and pods and has_podset_matches and (has_failed_pods or len(ps_pods) > ps.pod_count):
                distinct_succ_pods = _distinct_podset_pods(
                    ps_pods, ps.name, is_single_podset=True, allowed_phases=("Succeeded",)
                )
                need_per_pod = has_failed_pods or len(distinct_succ_pods) > ps.pod_count
            if need_per_pod:
                _credit_podset_per_pod(
                    ps,
                    distinct_succ_pods,
                    t_admit=t_admit,
                    requeue_cnt=requeue_cnt,
                    start_epoch=start_f,
                    end_epoch=end_f,
                    default_finish_epoch=t_finish,
                    eff_res_sec=eff_res_sec,
                    full_res_sec=full_res_sec,
                )
            else:
                ps_cfg_dur = ps.cfg_dur_sec
                if (
                    not pods
                    and ps_cfg_dur is not None
                    and ps_cfg_dur > 0.0
                    and ps.requested_pod_count is not None
                    and ps.requested_pod_count > ps.pod_count > 0
                ):
                    wall_dur = max(0.0, t_finish - t_admit)
                    if wall_dur >= ps_cfg_dur * 1.5:
                        max_wave_factor = float(ps.requested_pod_count) / float(ps.pod_count)
                        est_wave_factor = min(
                            max_wave_factor,
                            float(max(1, int(round(wall_dur / ps_cfg_dur)))),
                        )
                        ps_cfg_dur = ps_cfg_dur * est_wave_factor
                d_eff, d_full = completed_effective_duration(
                    t_admit, t_finish, start_f, end_f, ps_cfg_dur
                )
                for rk, r_amt in ps.resources.items():
                    eff_res_sec[rk] = eff_res_sec.get(rk, 0.0) + r_amt * d_eff * unmatched_succ_scale
                    full_res_sec[rk] = full_res_sec.get(rk, 0.0) + r_amt * d_full * unmatched_succ_scale
        return WorkloadSaturationClassification(
            outcome="completed",
            pod_count=wl_pod_count,
            eff_res_sec=eff_res_sec,
            full_res_sec=full_res_sec,
        )

    # Case 2: Actively running uninterrupted at the very end of the test (t_eval = end_epoch)
    active_pod_cnt = sum(1 for ph in pod_phases if ph in ("Running", "Succeeded"))
    has_active_pods = (not pod_phases) or active_pod_cnt > 0
    # A Workload that Kueue kept admitted while a failed Pod was replaced is still running uninterrupted
    # from Kueue's perspective; its Pods are then credited one by one (see below) so the replacement
    # only counts from its own start time and the failed Pod's lost work is not counted at all.
    if (
        is_admitted_true
        and not is_evicted_true
        and not is_preempted_true
        and not is_failed_finish
        and (not is_finished_true or t_finish > eval_end_with_tol)
        and has_active_pods
        and t_admit < end_f
    ):
        eff_res_sec = {}
        full_res_sec = {}
        if pods and not is_single_ps and pods_by_ps is None:
            pods_by_ps = _partition_pods_by_podset(pods, slices)
        has_podset_matches = is_single_ps or bool(pods_by_ps and any(pods_by_ps.values()))
        unmatched_active_scale = (
            min(1.0, float(active_pod_cnt) / float(wl_pod_count))
            if (pods and not has_podset_matches and wl_pod_count > 0)
            else 1.0
        )
        for ps in slices:
            if not ps.resources:
                continue
            ps_pods = pods if is_single_ps else (pods_by_ps.get(ps.name, []) if pods_by_ps is not None else [])
            distinct_active_pods = (
                _distinct_podset_pods(
                    ps_pods, ps.name, is_single_podset=True, allowed_phases=("Running", "Succeeded")
                )
                if ps.pod_count > 0 and pods and has_podset_matches
                else []
            )
            # If a requeued workload only has a partial set of pre-eviction stale pods (no current-attempt
            # pods and no failed/pending pods), fall back to workload-level post-eviction runtime.
            only_stale_pre_requeue_pods = False
            if (
                requeue_cnt > 0
                and not has_failed_pods
                and not has_pending_pods
                and 0 < len(distinct_active_pods) < ps.pod_count
            ):
                raw_starts = [
                    parse_rfc3339_epoch((p.get("status") or {}).get("startTime"))
                    or _pod_container_start_epoch(p.get("status") or {})
                    for p in distinct_active_pods
                ]
                only_stale_pre_requeue_pods = all(rs is not None and rs < t_admit for rs in raw_starts)
            if ps.pod_count > 0 and pods and has_podset_matches and not only_stale_pre_requeue_pods:
                _credit_podset_per_pod(
                    ps,
                    distinct_active_pods,
                    t_admit=t_admit,
                    requeue_cnt=requeue_cnt,
                    start_epoch=start_f,
                    end_epoch=end_f,
                    default_finish_epoch=end_f,
                    eff_res_sec=eff_res_sec,
                    full_res_sec=full_res_sec,
                )
            else:
                d_eff, d_full = _running_effective_duration(t_admit, start_f, end_f, ps.cfg_dur_sec)
                for rk, r_amt in ps.resources.items():
                    eff_res_sec[rk] = eff_res_sec.get(rk, 0.0) + r_amt * d_eff * unmatched_active_scale
                    full_res_sec[rk] = full_res_sec.get(rk, 0.0) + r_amt * d_full * unmatched_active_scale
        return WorkloadSaturationClassification(
            outcome="active_at_end",
            pod_count=wl_pod_count,
            eff_res_sec=eff_res_sec,
            full_res_sec=full_res_sec,
        )

    # Case 3: Interrupted by preemption/reclaim/eviction/failure vs admitted-with-pending-pods vs unadmitted
    was_interrupted = (
        is_evicted_true
        or is_preempted_true
        or is_failed_finish
        or has_failed_pods
        or requeue_cnt > 0
        or _is_resubmitted_t0_preemption(wl, meta)
    )
    if was_interrupted:
        outcome = "excluded_interrupted"
    elif is_admitted_true and not has_active_pods:
        outcome = "admitted_pending_pods"
    else:
        outcome = "pending"
    return WorkloadSaturationClassification(
        outcome=outcome,
        pod_count=wl_pod_count,
    )


def iter_deduplicated_kueue_workloads(workloads: list[dict]) -> Iterator[dict]:
    """Yield non-system Kueue Workload dicts, skipping duplicate child Job Workloads owned by a JobSet."""
    jobset_wl_owners: set[tuple[str, str]] = set()
    for wl in workloads:
        if not isinstance(wl, dict):
            continue
        meta = wl.get("metadata") or {}
        wl_ns = str(meta.get("namespace") or "default")
        for oref in meta.get("ownerReferences") or []:
            if isinstance(oref, dict) and str(oref.get("kind") or "") == "JobSet" and oref.get("name"):
                jobset_wl_owners.add((wl_ns, str(oref["name"])))

    for wl in workloads:
        if not isinstance(wl, dict):
            continue
        meta = wl.get("metadata") or {}
        wl_ns = str(meta.get("namespace") or "default")
        if wl_ns in SAT_SYSTEM_NAMESPACES:
            continue
        orefs = [oref for oref in (meta.get("ownerReferences") or []) if isinstance(oref, dict)]

        # If a parent JobSet Workload already exists in this namespace, skip duplicate child Job Workloads
        if jobset_wl_owners and not any(str(o.get("kind") or "") == "JobSet" for o in orefs):
            parent_js: str | None = (meta.get("labels") or {}).get("jobset.sigs.k8s.io/jobset-name")
            if not parent_js:
                for ps in ((wl.get("spec") or {}).get("podSets") or []):
                    if isinstance(ps, dict):
                        parent_js = (((ps.get("template") or {}).get("metadata") or {}).get("labels") or {}).get(
                            "jobset.sigs.k8s.io/jobset-name"
                        )
                        if parent_js:
                            break
            if parent_js and (wl_ns, str(parent_js)) in jobset_wl_owners:
                continue
        yield wl


def _accumulate_kueue_workloads(
    acc: _SaturationAccumulator,
    workloads: list[dict],
    pods_by_wl_key: dict[tuple[str, str], list[dict]],
    start_epoch: float,
    end_epoch: float,
    *,
    pods_by_pod_name: dict[tuple[str, str], list[dict]] | None = None,
) -> None:
    for wl in iter_deduplicated_kueue_workloads(workloads):
        meta = wl.get("metadata") or {}
        wl_ns = str(meta.get("namespace") or "default")
        wl_name = str(meta.get("name") or "")
        orefs = [oref for oref in (meta.get("ownerReferences") or []) if isinstance(oref, dict)]

        raw_assoc_pods: list[dict] = list(pods_by_wl_key.get((wl_ns, wl_name), []))
        for oref in orefs:
            oname = str(oref.get("name") or "")
            if not oname:
                continue
            okind = str(oref.get("kind") or "")
            if okind == "Pod":
                if pods_by_pod_name is not None:
                    raw_assoc_pods.extend(pods_by_pod_name.get((wl_ns, oname), []))
                elif (wl_ns, oname) in pods_by_wl_key:
                    raw_assoc_pods.extend(pods_by_wl_key[(wl_ns, oname)])
            elif (wl_ns, oname) in pods_by_wl_key:
                raw_assoc_pods.extend(pods_by_wl_key[(wl_ns, oname)])
        if not orefs and not raw_assoc_pods and pods_by_pod_name is not None:
            raw_assoc_pods.extend(pods_by_pod_name.get((wl_ns, wl_name), []))
        seen_pod_ids: set[str] = set()
        assoc_pods: list[dict] = []
        for p in raw_assoc_pods:
            pm = p.get("metadata") or {}
            pid = str(pm.get("uid") or pm.get("name") or id(p))
            if pid not in seen_pod_ids:
                seen_pod_ids.add(pid)
                assoc_pods.append(p)

        result = classify_workload_for_saturation(wl, assoc_pods, start_epoch, end_epoch)
        if result.outcome == "out_of_window":
            continue
        if result.outcome == "completed":
            acc.cnt_completed += 1
            acc.pods_completed += result.pod_count
            for rk, val in result.eff_res_sec.items():
                acc.eff_res_sec_completed[rk] = acc.eff_res_sec_completed.get(rk, 0.0) + val
            for rk, val in result.full_res_sec.items():
                acc.full_dur_res_sec_qual[rk] = acc.full_dur_res_sec_qual.get(rk, 0.0) + val
        elif result.outcome == "active_at_end":
            acc.cnt_active_end += 1
            acc.pods_active_end += result.pod_count
            for rk, val in result.eff_res_sec.items():
                acc.eff_res_sec_active[rk] = acc.eff_res_sec_active.get(rk, 0.0) + val
            for rk, val in result.full_res_sec.items():
                acc.full_dur_res_sec_qual[rk] = acc.full_dur_res_sec_qual.get(rk, 0.0) + val
        elif result.outcome == "excluded_interrupted":
            acc.cnt_excluded_interrupted += 1
            acc.pods_excluded_interrupted += result.pod_count
        elif result.outcome == "admitted_pending_pods":
            acc.cnt_admitted_pending_pods += 1
            acc.pods_admitted_pending_pods += result.pod_count
        else:
            acc.cnt_pending += 1
            acc.pods_pending += result.pod_count


def _accumulate_infra_pods(
    acc: _SaturationAccumulator,
    infra_pods: list[dict],
    start_epoch: float,
    end_epoch: float,
) -> None:
    """Account for pre-existing t0 running pods in namespace 'infra-pods'."""
    start_f = float(start_epoch)
    end_f = float(end_epoch)
    for pod in infra_pods:
        if not isinstance(pod, dict):
            continue
        p_meta = pod.get("metadata") or {}
        p_ns = str(p_meta.get("namespace") or "default")
        if p_ns != CHAMBER_INFRA_NAMESPACE:
            continue
        p_spec = pod.get("spec") or {}
        p_status = pod.get("status") or {}
        per_pod_res = extract_pod_spec_resources(p_spec)
        if not per_pod_res:
            continue
        per_pod_res["pods"] = 1.0
        p_anns = p_meta.get("annotations") or {}
        cfg_dur = (
            None
            if str(p_anns.get(ANN_INFINITE_DURATION) or "").lower() == "true"
            else parse_positive_duration_annotation(p_anns, ANN_POD_EXEC_TIME)
        )
        phase = str(p_status.get("phase") or "")
        t_start_raw = parse_rfc3339_epoch(p_status.get("startTime"))
        if t_start_raw is not None:
            t_start = t_start_raw
        else:
            t_created = parse_rfc3339_epoch(p_meta.get("creationTimestamp"))
            t_start = t_created if t_created is not None else start_f
        t_pod_fin = _pod_terminated_finish_epoch(pod)

        if phase == "Succeeded":
            if (t_pod_fin is not None and t_pod_fin <= start_f) or t_start >= end_f:
                continue
            acc.cnt_infra_completed += 1
            t_pfin = t_pod_fin if t_pod_fin is not None else end_f
            d_eff, d_full = completed_effective_duration(t_start, t_pfin, start_f, end_f, cfg_dur)
            for rk, r_amt in per_pod_res.items():
                acc.eff_res_sec_completed[rk] = acc.eff_res_sec_completed.get(rk, 0.0) + r_amt * d_eff
                acc.full_dur_res_sec_qual[rk] = acc.full_dur_res_sec_qual.get(rk, 0.0) + r_amt * d_full
        elif phase == "Running" and t_start < end_f:
            acc.cnt_infra_active += 1
            d_eff, d_full = _running_effective_duration(t_start, start_f, end_f, cfg_dur)
            for rk, r_amt in per_pod_res.items():
                acc.eff_res_sec_active[rk] = acc.eff_res_sec_active.get(rk, 0.0) + r_amt * d_eff
                acc.full_dur_res_sec_qual[rk] = acc.full_dur_res_sec_qual.get(rk, 0.0) + r_amt * d_full


def _merge_saturation_accumulators(accumulators: list[_SaturationAccumulator]) -> _SaturationAccumulator:
    """Sum multiple per-cluster saturation accumulators into one fleet accumulator."""
    merged = _SaturationAccumulator()
    for a in accumulators:
        for rk, val in a.eff_res_sec_completed.items():
            merged.eff_res_sec_completed[rk] = merged.eff_res_sec_completed.get(rk, 0.0) + val
        for rk, val in a.eff_res_sec_active.items():
            merged.eff_res_sec_active[rk] = merged.eff_res_sec_active.get(rk, 0.0) + val
        for rk, val in a.full_dur_res_sec_qual.items():
            merged.full_dur_res_sec_qual[rk] = merged.full_dur_res_sec_qual.get(rk, 0.0) + val
        merged.cnt_completed += a.cnt_completed
        merged.cnt_active_end += a.cnt_active_end
        merged.cnt_excluded_interrupted += a.cnt_excluded_interrupted
        merged.cnt_admitted_pending_pods += a.cnt_admitted_pending_pods
        merged.cnt_pending += a.cnt_pending
        merged.pods_completed += a.pods_completed
        merged.pods_active_end += a.pods_active_end
        merged.pods_excluded_interrupted += a.pods_excluded_interrupted
        merged.pods_admitted_pending_pods += a.pods_admitted_pending_pods
        merged.pods_pending += a.pods_pending
        merged.cnt_infra_completed += a.cnt_infra_completed
        merged.cnt_infra_active += a.cnt_infra_active
    return merged


def _format_saturation_report(
    cap_res_sec: dict[str, float],
    avg_cap: dict[str, float],
    acc: _SaturationAccumulator,
    eval_duration: float,
) -> tuple[list[list[str]], str]:
    accel_keys = sorted(
        rk for rk in cap_res_sec if rk not in ("cpu", "memory", "pods") and cap_res_sec.get(rk, 0.0) > 0.0
    )
    ordered_res = accel_keys + [
        rk for rk in ("cpu", "memory", "pods") if cap_res_sec.get(rk, 0.0) > 0.0
    ]

    rows: list[list[str]] = []
    for rk in ordered_res:
        denom = cap_res_sec.get(rk, 0.0)
        c_val = avg_cap.get(rk, 0.0)
        if denom <= 0.0:
            continue
        comp_s = acc.eff_res_sec_completed.get(rk, 0.0)
        act_s = acc.eff_res_sec_active.get(rk, 0.0)
        tot_eff_s = comp_s + act_s
        full_s = acc.full_dur_res_sec_qual.get(rk, 0.0)

        eff_pct = (tot_eff_s / denom) * 100.0
        comp_pct = (comp_s / denom) * 100.0
        act_pct = (act_s / denom) * 100.0
        full_pct = (full_s / denom) * 100.0

        unit_lbl = "core-s" if rk == "cpu" else ("GiB-s" if rk == "memory" else f"{rk.split('/')[-1]}-s")
        rows.append(
            [
                rk,
                format_resource_quantity(c_val, rk),
                f"{eff_pct:.2f}%",
                f"{comp_pct:.2f}%",
                f"{act_pct:.2f}%",
                f"{full_pct:.2f}%",
                f"{format_compact_si(tot_eff_s)} / {format_compact_si(denom)} {unit_lbl}",
            ]
        )

    infra_part = (
        f" | Initial Infra Pods: {acc.cnt_infra_completed + acc.cnt_infra_active} "
        f"(completed={acc.cnt_infra_completed}, active_at_end={acc.cnt_infra_active})"
        if (acc.cnt_infra_completed + acc.cnt_infra_active) > 0
        else ""
    )
    admitted_pending_part = (
        f" | Admitted (pending pods): {acc.cnt_admitted_pending_pods} [{acc.pods_admitted_pending_pods} pods]"
        if acc.cnt_admitted_pending_pods > 0
        else ""
    )
    unadmitted_str = (
        f"{acc.cnt_pending} [{acc.pods_pending} pods]"
        if acc.cnt_pending > 0 and acc.pods_pending > 0
        else str(acc.cnt_pending)
    )
    subtitle = (
        f"    Eval Window: {eval_duration:.1f}s | "
        f"Qualifying Workloads: {acc.cnt_completed + acc.cnt_active_end} "
        f"(completed={acc.cnt_completed} [{acc.pods_completed} pods], "
        f"active_at_end={acc.cnt_active_end} [{acc.pods_active_end} pods]){infra_part} | "
        f"Excluded (preempted/reclaimed/failed): {acc.cnt_excluded_interrupted} [{acc.pods_excluded_interrupted} pods]"
        f"{admitted_pending_part} | "
        f"Unadmitted: {unadmitted_str}\n"
        "    Note: CLUSTER CAP reflects physical installed capacity (including unhealthy/tainted nodes)."
    )
    return rows, subtitle


def compute_saturation_components(
    snapshot: dict | None,
    start_epoch: float,
    end_epoch: float,
) -> tuple[dict[str, float], dict[str, float], _SaturationAccumulator] | None:
    """Compute raw `(cap_res_sec, avg_cap, accumulator)` for a single cluster snapshot."""
    eval_duration = max(0.0, float(end_epoch) - float(start_epoch))
    if not snapshot or eval_duration <= 0.0:
        return None

    nodes = snapshot.get("nodes") or []
    node_timeline = snapshot.get("nodeCapacityTimeline") or None
    workloads = snapshot.get("workloads") or []
    pods = snapshot.get("pods") or []
    if not nodes and not node_timeline:
        return None

    cap_res_sec, avg_cap = _integrate_cluster_capacity(
        nodes, start_epoch, end_epoch, node_timeline=node_timeline
    )
    if not cap_res_sec:
        return None

    pods_by_wl_key, pods_by_pod_name, infra_pods = _partition_and_index_pods(pods)
    acc = _SaturationAccumulator()
    _accumulate_kueue_workloads(
        acc,
        workloads,
        pods_by_wl_key,
        start_epoch,
        end_epoch,
        pods_by_pod_name=pods_by_pod_name,
    )
    _accumulate_infra_pods(acc, infra_pods, start_epoch, end_epoch)
    return cap_res_sec, avg_cap, acc


def report_effective_uninterrupted_saturation(
    snapshot: dict | None,
    start_epoch: float,
    end_epoch: float,
) -> tuple[list[list[str]], str]:
    """Compute effective uninterrupted cluster saturation across all cluster resources.

    Qualifying workloads:
      1. Fully completed (succeeded) during the evaluation window [start_epoch, end_epoch], OR
      2. Actively running uninterrupted at the very end of the evaluation window (end_epoch).
    Excluded workloads (0 contribution):
      - Workloads that ran partially or stopped due to preemptions, cohort reclaims, evictions, or failures
        without completing and not actively running at end_epoch.
      - Unadmitted / pending workloads.
    """
    eval_duration = max(0.0, float(end_epoch) - float(start_epoch))
    components = compute_saturation_components(snapshot, start_epoch, end_epoch)
    if components is None:
        return [], ""
    cap_res_sec, avg_cap, acc = components
    return _format_saturation_report(cap_res_sec, avg_cap, acc, eval_duration)
