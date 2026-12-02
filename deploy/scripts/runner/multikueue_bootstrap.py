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

"""Bring a MultiKueue federation (1 management + N worker chambers) to a consistent state at replay t0.

`setup_and_activate_federation` initializes every chamber, recreates the t0 workloads that were already
running in the trace (worker-local ones and the ones dispatched by the management cluster), wires the
worker kubeconfig Secrets and MultiKueue CRs, and waits until the federation is Active. Finite t0 Pods
carry `kueue-optimizer.gke.io/t0-completion-hold: "true"` (natively gated by `Stage/pod-complete` in
`kwok-stages.yaml`) so their completion countdown starts at replay t0 (`release_t0_pod_completion_hold`)
without mutating `Stage/pod-complete` or hijacking `long-running-pod`.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
import copy
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import sys
import time
from typing import Any, TypeVar

from chamber.constants import DEFAULT_PAUSE_IMAGE, MULTIKUEUE_CRDS, REQUIRED_KWOK_CRDS
from chamber.lifecycle import ChamberManager
from chamber.manifests import build_multikueue_kubeconfig_secret_manifest
from chamber.multikueue import MultiKueueFederation, extract_worker_external_kubeconfig
from chamber.parsers import multiply_k8s_quantity_exact, parse_k8s_quantity
from chamber.scenario import build_topology_assignment, extract_pod_spec_resources
from runner.loader import InitialPodSpec, InitialWorkloadPodGroup, ScenarioBundle
from runner.multikueue_loader import (
    MANAGEMENT_CLUSTER_KEY,
    InitialMultiKueueWorkloadLink,
    MultiKueueScenarioBundle,
    MultiKueueWorkerBundle,
    ensure_multikueue_cluster_kubeconfig,
)
from runner.replay import (
    T0_COMPLETION_HOLD_ANNOTATION,
    _pod_tolerates_taint,
    bootstrap_initial_deployments,
    checked_api_request,
    compute_t0_admission_age_offsets,
    delete_rest_path,
    stamp_initial_workloads_for_bootstrap,
    workload_name_matches_owner,
)
from runner.validation import SYSTEM_NAMESPACES

KUEUE_API = "/apis/kueue.x-k8s.io/v1beta2"
QUEUE_NAME_LABEL = "kueue.x-k8s.io/queue-name"
PREBUILT_WORKLOAD_KEY = "kueue.x-k8s.io/prebuilt-workload-name"
MULTIKUEUE_ORIGIN_LABEL = "kueue.x-k8s.io/multikueue-origin"
MANAGED_LABEL = "kueue.x-k8s.io/managed"
MULTIKUEUE_MANAGED_BY = "kueue.x-k8s.io/multikueue"
ADMISSION_GATE = "kueue.x-k8s.io/admission"
LEGACY_POD_GATE = "kueue.x-k8s.io/pod"
WORKLOAD_ANNOTATION = "kueue.x-k8s.io/workload"
HOSTNAME_LABEL = "kubernetes.io/hostname"
ANNOTATION_PREFIX = "kueue-optimizer.gke.io/"
LONG_RUNNING_ANNOTATION = f"{ANNOTATION_PREFIX}long-running-pod"
INFINITE_DURATION_ANNOTATION = f"{ANNOTATION_PREFIX}infinite-duration"

# Kinds applied before any t0 workload exists; queues and MultiKueue CRs follow in dependency order.
_STATIC_PREREQ_KINDS = (
    "RuntimeClass",
    "PriorityClass",
    "Topology",
    "ResourceFlavor",
    "Cohort",
    "WorkloadPriorityClass",
)

_T = TypeVar("_T")
_R = TypeVar("_R")


@dataclass
class FederationT0State:
    """What replay needs to know about the t0 state built by `setup_and_activate_federation`."""

    # Finite t0 Workload keys `(namespace, name)` per cluster key that replay waits to see finished.
    finite_workload_keys: dict[str, set[tuple[str, str]]] = field(default_factory=dict)
    # Finite t0 Pods `(namespace, name)` per worker whose completion countdown starts when the hold is released.
    held_pods_by_worker: dict[str, list[tuple[str, str]]] = field(default_factory=dict)
    # Finite t0 Pods `(namespace, name)` on management whose completion countdown starts when the hold is released.
    held_pods_by_manager: list[tuple[str, str]] = field(default_factory=list)
    # Workers hosting finite paired t0 Job/JobSet templates carrying T0_COMPLETION_HOLD_ANNOTATION;
    # replay strips the hold from any post-t0 replacement/next-wave Pods spawned by those templates.
    t0_held_template_workers: set[str] = field(default_factory=set)
    # Paired management finite Workload keys `(namespace, live_wl_name)` hosted on each worker's
    # finite Job/JobSet template carrying T0_COMPLETION_HOLD_ANNOTATION.
    t0_held_template_workloads_by_worker: dict[str, set[tuple[str, str]]] = field(default_factory=dict)
    # Mapping from synthetic management t0 `(namespace, t0pg_name)` -> live Kueue `(namespace, live_wl_name)`.
    mgr_t0_live_workload_by_synthetic: dict[tuple[str, str], tuple[str, str]] = field(default_factory=dict)
    # Mapping from synthetic management t0 `(namespace, t0pg_name)` -> live parent `(kind, applied_name)`.
    mgr_t0_parent_by_synthetic: dict[tuple[str, str], tuple[str, str]] = field(default_factory=dict)
    # Total t0 workload count and t0 pod count across the federation (for summary / metrics JSON).
    t0_workload_count: int = 0
    t0_pod_count: int = 0


@dataclass
class _PairedT0BootstrapResult:
    """Outputs produced by `_bootstrap_multikueue_initial_workloads`."""

    finite_mgr_keys: set[tuple[str, str]] = field(default_factory=set)
    held_pods_by_worker: dict[str, list[tuple[str, str]]] = field(default_factory=dict)
    held_template_workers: set[str] = field(default_factory=set)
    held_template_workloads_by_worker: dict[str, set[tuple[str, str]]] = field(default_factory=dict)
    mgr_live_workload_by_synthetic: dict[tuple[str, str], tuple[str, str]] = field(default_factory=dict)
    mgr_parent_by_synthetic: dict[tuple[str, str], tuple[str, str]] = field(default_factory=dict)


@dataclass(frozen=True)
class _ClusterResourceCatalog:
    """Pre-indexed Nodes, ResourceFlavors, Topologies, ClusterQueues, and LocalQueue->CQ map."""

    nodes_by_name: dict[str, dict[str, Any]]
    flavors_by_name: dict[str, dict[str, Any]]
    topologies_by_name: dict[str, dict[str, Any]]
    cqs_by_name: dict[str, dict[str, Any]]
    lq_to_cq: dict[tuple[str, str], str]

    @classmethod
    def from_bundle(cls, bundle: ScenarioBundle) -> _ClusterResourceCatalog:
        nodes = {_meta_name(n): n for n in (getattr(bundle, "nodes", None) or []) if isinstance(n, dict) and _meta_name(n)}
        flavors = _docs_by_name(bundle, "ResourceFlavor")
        topologies = _docs_by_name(bundle, "Topology")
        cqs = _docs_by_name(bundle, "ClusterQueue")
        lq_to_cq: dict[tuple[str, str], str] = {}
        for lq in _docs_of_kind(bundle, "LocalQueue"):
            meta = lq.get("metadata") or {}
            lq_name = str(meta.get("name") or "")
            cq_ref = str((lq.get("spec") or {}).get("clusterQueue") or "")
            if lq_name and cq_ref:
                lq_to_cq[(str(meta.get("namespace") or "default"), lq_name)] = cq_ref
        return cls(
            nodes_by_name=nodes,
            flavors_by_name=flavors,
            topologies_by_name=topologies,
            cqs_by_name=cqs,
            lq_to_cq=lq_to_cq,
        )


def _run_parallel(fn: Callable[[_T], _R], items: Iterable[_T]) -> list[_R]:
    """Run `fn` over `items` concurrently; results keep input order and the first exception propagates."""
    todo = list(items)
    if not todo:
        return []
    if len(todo) == 1:
        return [fn(todo[0])]
    with ThreadPoolExecutor(max_workers=min(24, len(todo))) as pool:
        return list(pool.map(fn, todo))


def _meta_name(doc: dict[str, Any]) -> str:
    return str((doc.get("metadata") or {}).get("name") or "")


def _docs_of_kind(bundle: ScenarioBundle, *kinds: str) -> list[dict[str, Any]]:
    return [d for d in (getattr(bundle, "prereq_and_queue_docs", None) or []) if d.get("kind") in kinds]


def _docs_by_name(bundle: ScenarioBundle, kind: str) -> dict[str, dict[str, Any]]:
    return {_meta_name(d): d for d in _docs_of_kind(bundle, kind) if _meta_name(d)}


def has_true_condition(obj: dict[str, Any], cond_type: str) -> bool:
    return any(
        isinstance(c, dict) and c.get("type") == cond_type and c.get("status") == "True"
        for c in ((obj.get("status") or {}).get("conditions") or [])
    )


def _rfc3339(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parent_template_has_finite_pod(parent_doc: dict[str, Any] | None) -> bool:
    """Return True if `parent_doc` (Pod/Job/JobSet) has at least one non-infinite pod template."""
    if not isinstance(parent_doc, dict) or not parent_doc:
        return False
    kind = str(parent_doc.get("kind") or "")
    spec = parent_doc.get("spec")
    if not isinstance(spec, dict):
        return False
    metas: list[dict[str, Any]] = []
    if kind == "Pod":
        meta = parent_doc.get("metadata")
        metas.append(meta if isinstance(meta, dict) else {})
    elif kind == "Job":
        tpl = spec.get("template")
        meta = tpl.get("metadata") if isinstance(tpl, dict) else None
        metas.append(meta if isinstance(meta, dict) else {})
    elif kind == "JobSet":
        for rj in spec.get("replicatedJobs") or []:
            if isinstance(rj, dict):
                j_tpl = rj.get("template")
                j_spec = j_tpl.get("spec") if isinstance(j_tpl, dict) else None
                p_tpl = j_spec.get("template") if isinstance(j_spec, dict) else None
                meta = p_tpl.get("metadata") if isinstance(p_tpl, dict) else None
                metas.append(meta if isinstance(meta, dict) else {})
    if not metas:
        return False
    for meta in metas:
        anns = meta.get("annotations") or {}
        if (
            str(anns.get(INFINITE_DURATION_ANNOTATION) or "").lower() != "true"
            and str(anns.get(LONG_RUNNING_ANNOTATION) or "").lower() != "true"
        ):
            return True
    return False


def _iwl_is_finite(
    iwl: InitialWorkloadPodGroup,
    *,
    parent_doc: dict[str, Any] | None = None,
) -> bool:
    """Return True when `iwl` (or its paired parent manifest when `iwl.pods` is empty) has finite pods."""
    if iwl.pods:
        return any(not p.is_infinite for p in iwl.pods)
    doc = parent_doc if isinstance(parent_doc, dict) and parent_doc else getattr(iwl, "raw_parent_manifest", None)
    return _parent_template_has_finite_pod(doc)


# --------------------------------------------------------------------------------------------------
# podSetAssignments and worker placement
# --------------------------------------------------------------------------------------------------


def _format_request_quantities(parsed: dict[str, float]) -> dict[str, str]:
    """Render `extract_pod_spec_resources` values (CPU cores, memory GiB, counts) as exact K8s quantities.

    Returns `{}` for BestEffort pods (never fabricating default CPU/memory requests) and formats memory
    using the largest exact binary unit (`Gi`/`Mi`/`Ki`) or exact decimal bytes so sub-MiB (`256Ki`,
    `512Ki`, `1536Ki`) and decimal (`1G`) requests are never rounded up or down.
    """
    out: dict[str, str] = {}
    for res, val in parsed.items():
        if val <= 0:
            continue
        if res == "cpu":
            mcpu = int(round(val * 1000))
            if mcpu <= 0:
                continue
            out[res] = str(mcpu // 1000) if mcpu % 1000 == 0 else f"{mcpu}m"
        elif res == "memory":
            mem_bytes = int(round(val * (1024**3)))
            if mem_bytes <= 0:
                continue
            if mem_bytes % (1024**3) == 0:
                out[res] = f"{mem_bytes // (1024**3)}Gi"
            elif mem_bytes % (1024**2) == 0:
                out[res] = f"{mem_bytes // (1024**2)}Mi"
            elif mem_bytes % 1024 == 0:
                out[res] = f"{mem_bytes // 1024}Ki"
            else:
                out[res] = str(mem_bytes)
        else:
            out[res] = str(int(round(val)))
    return out


def _canonical_profile_from_reqs(reqs: dict[str, Any]) -> tuple[tuple[str, float], ...]:
    items: list[tuple[str, float]] = []
    for rk, rv in sorted(reqs.items()):
        if rk == "ephemeral-storage":
            continue
        val = parse_k8s_quantity(rv, rk) if not isinstance(rv, (int, float)) else float(rv)
        if val > 0.0:
            items.append((str(rk), round(val, 6)))
    return tuple(items)


def _match_pod_placements_for_podsets(
    pod_sets: list[dict[str, Any]],
    *,
    placements: list[str],
    pods: list[InitialPodSpec] | None = None,
) -> list[list[str]]:
    """Assign trace node placements to each entry in `pod_sets` without swapping heterogeneous roles.

    When full `InitialPodSpec` records are available, matches pods by explicit PodSet metadata
    (`kueue.x-k8s.io/podset`, `jobset.sigs.k8s.io/replicatedjob-name`, `kueue.x-k8s.io/role-hash`)
    and then by canonical resource profile before falling back to remaining pods in order.
    """
    if not pods:
        result: list[list[str]] = []
        cursor = 0
        for ps in pod_sets:
            raw_cnt = ps.get("count")
            cnt = 0 if raw_cnt == 0 else max(1, int(raw_cnt if raw_cnt is not None else 1))
            result.append(list(placements[cursor : cursor + cnt]))
            cursor += cnt
        return result

    used: set[int] = set()
    pod_meta_hints: list[set[str]] = []
    pod_profiles: list[tuple[tuple[str, float], ...]] = []
    for pod in pods:
        p_meta = (pod.manifest.get("metadata") or {}) if isinstance(pod.manifest, dict) else {}
        p_anns = p_meta.get("annotations") or {}
        p_lbls = p_meta.get("labels") or {}
        hints = {
            str(v).strip()
            for v in (
                p_anns.get("kueue.x-k8s.io/podset"),
                p_anns.get("kueue.x-k8s.io/role-hash"),
                p_lbls.get("jobset.sigs.k8s.io/replicatedjob-name"),
            )
            if str(v or "").strip()
        }
        pod_meta_hints.append(hints)
        pod_profiles.append(_canonical_profile_from_reqs(pod.resource_request or {}))

    ps_infos: list[tuple[str, int, tuple[tuple[str, float], ...]]] = []
    for ps in pod_sets:
        ps_name = str(ps.get("name") or "main")
        raw_cnt = ps.get("count")
        cnt = 0 if raw_cnt == 0 else max(1, int(raw_cnt if raw_cnt is not None else 1))
        ps_spec = ((ps.get("template") or {}).get("spec")) or {}
        ps_prof = _canonical_profile_from_reqs(extract_pod_spec_resources(ps_spec)) if cnt > 0 else ()
        ps_infos.append((ps_name, cnt, ps_prof))

    chosen_by_ps: list[list[int]] = [[] for _ in ps_infos]

    # Pass 1 (across all pod_sets): exact podSet / replicatedJob / role-hash metadata match.
    for ps_idx, (ps_name, cnt, _ps_prof) in enumerate(ps_infos):
        if cnt == 0:
            continue
        chosen = chosen_by_ps[ps_idx]
        for idx, hints in enumerate(pod_meta_hints):
            if idx not in used and ps_name in hints:
                chosen.append(idx)
                used.add(idx)
                if len(chosen) >= cnt:
                    break

    # Pass 2 (across all pod_sets): exact canonical resource profile match (prevents swapping GPU vs CPU roles).
    for ps_idx, (_ps_name, cnt, ps_prof) in enumerate(ps_infos):
        chosen = chosen_by_ps[ps_idx]
        if len(chosen) >= cnt or not ps_prof:
            continue
        for idx, prof in enumerate(pod_profiles):
            if idx not in used and prof == ps_prof:
                chosen.append(idx)
                used.add(idx)
                if len(chosen) >= cnt:
                    break

    # Pass 3 (across all pod_sets): remaining unmatched pods in deterministic order.
    for ps_idx, (_ps_name, cnt, _ps_prof) in enumerate(ps_infos):
        chosen = chosen_by_ps[ps_idx]
        if len(chosen) >= cnt:
            continue
        for idx in range(len(pods)):
            if idx not in used:
                chosen.append(idx)
                used.add(idx)
                if len(chosen) >= cnt:
                    break

    return [[str(pods[idx].placement or "").strip() for idx in chosen] for chosen in chosen_by_ps]


def _flavor_fits_node(
    node_d: dict[str, Any] | None,
    flv_d: dict[str, Any] | None,
    pod_spec: dict[str, Any] | None = None,
) -> bool:
    """Return True when `node_d` satisfies `flv_d.spec.nodeLabels` and `pod_spec` tolerates `nodeTaints`."""
    if not flv_d:
        return True
    flv_spec = flv_d.get("spec") or {}
    if node_d:
        required = flv_spec.get("nodeLabels") or {}
        if required:
            node_labels = (node_d.get("metadata") or {}).get("labels") or {}
            if not all(k in node_labels and str(node_labels[k]) == str(v) for k, v in required.items()):
                return False
    if pod_spec is not None:
        node_taints = flv_spec.get("nodeTaints") or []
        for taint in node_taints:
            if isinstance(taint, dict) and not _pod_tolerates_taint(
                pod_spec, taint, require_indefinite_no_execute=False
            ):
                return False
    return True


def _build_pod_set_assignments(
    *,
    wl_spec: dict[str, Any],
    cq_doc: dict[str, Any],
    bundle: ScenarioBundle,
    placements: list[str],
    scraped_psas: list[dict[str, Any]] | None = None,
    delayed_topology_ready: bool = False,
    override_tas_by_ps: dict[str, dict[str, Any]] | None = None,
    pods: list[InitialPodSpec] | None = None,
    catalog: _ClusterResourceCatalog | None = None,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Build Kueue `podSetAssignments` matching `wl_spec['podSets']`.

    Returns `(pod_set_assignments, topology_assignment_by_pod_set)`; the second value holds only the
    assignments computed or scraped here, never those passed in through `override_tas_by_ps`.
    """
    cat = catalog or _ClusterResourceCatalog.from_bundle(bundle)
    nodes_by_name = cat.nodes_by_name
    flavors_by_name = cat.flavors_by_name
    topologies_by_name = cat.topologies_by_name

    covered_to_flavors: dict[str, list[str]] = {}
    all_cq_flavors: list[str] = []
    for rg in (cq_doc.get("spec") or {}).get("resourceGroups") or []:
        if not isinstance(rg, dict):
            continue
        flvs = [str(f["name"]) for f in (rg.get("flavors") or []) if isinstance(f, dict) and f.get("name")]
        all_cq_flavors.extend(fn for fn in flvs if fn not in all_cq_flavors)
        for covered in rg.get("coveredResources") or []:
            covered_to_flavors[str(covered)] = flvs

    scraped = [s for s in (scraped_psas or []) if isinstance(s, dict)]
    scraped_by_name = {str(s["name"]): s for s in scraped if s.get("name")}
    pod_sets = [ps for ps in (wl_spec.get("podSets") or []) if isinstance(ps, dict)]
    matched_placements = _match_pod_placements_for_podsets(pod_sets, placements=placements, pods=pods)

    out_psas: list[dict[str, Any]] = []
    ta_by_ps: dict[str, dict[str, Any]] = {}
    for ps, ps_placements in zip(pod_sets, matched_placements):
        ps_name = str(ps.get("name") or "main")
        raw_cnt = ps.get("count")
        cnt = 0 if raw_cnt == 0 else max(1, int(raw_cnt if raw_cnt is not None else 1))
        valid_ps_placements = [p for p in ps_placements if p]
        sample_node = nodes_by_name.get(valid_ps_placements[0]) if valid_ps_placements else None

        ps_pod_spec = ((ps.get("template") or {}).get("spec")) or {}
        requests = _format_request_quantities(extract_pod_spec_resources(ps_pod_spec))
        if "pods" in covered_to_flavors and "pods" not in requests:
            requests["pods"] = "1"
        if covered_to_flavors:
            target_res = [r for r in requests if r in covered_to_flavors]
        else:
            target_res = [r for r in requests if r != "ephemeral-storage"]

        s_psa = scraped_by_name.get(ps_name) or (scraped[0] if len(scraped) == 1 else None)
        raw_scraped_flavors = (s_psa or {}).get("flavors") or {}

        flavors_map: dict[str, str] = {}
        resource_usage: dict[str, str] = {}
        tas_topology = ""
        for res in sorted(target_res):
            candidates = covered_to_flavors.get(res) or all_cq_flavors
            cand_set = set(candidates)
            scraped_flv = str(raw_scraped_flavors.get(res) or "")
            flavor = (
                scraped_flv
                if scraped_flv
                and (not cand_set or scraped_flv in cand_set)
                and _flavor_fits_node(sample_node, flavors_by_name.get(scraped_flv), ps_pod_spec)
                else ""
            )
            if not flavor:
                flavor = next(
                    (c for c in candidates if _flavor_fits_node(sample_node, flavors_by_name.get(c), ps_pod_spec)),
                    candidates[0] if candidates else "default-flavor",
                )
            flavors_map[res] = flavor
            resource_usage[res] = multiply_k8s_quantity_exact(requests.get(res, "0"), cnt, res)
            tas_topology = tas_topology or str(
                ((flavors_by_name.get(flavor) or {}).get("spec") or {}).get("topologyName") or ""
            )

        psa: dict[str, Any] = {
            "name": ps_name,
            "count": cnt,
            "flavors": flavors_map,
            "resourceUsage": resource_usage,
        }
        topo_req = ps.get("topologyRequest")
        has_topo_req = isinstance(topo_req, dict) and (
            bool(topo_req.get("required"))
            or bool(topo_req.get("preferred"))
            or topo_req.get("unconstrained") is True
            or bool(topo_req.get("podSetSliceRequiredTopology"))
        )
        assignment: dict[str, Any] | None = None
        from_override = computed_here = False
        if override_tas_by_ps and ps_name in override_tas_by_ps:
            assignment, from_override = copy.deepcopy(override_tas_by_ps[ps_name]), True
        elif (
            tas_topology in topologies_by_name
            and cnt > 0
            and len(valid_ps_placements) == cnt
            and all(p in nodes_by_name for p in valid_ps_placements)
            and has_topo_req
        ):
            levels = [
                str(lv["nodeLabel"])
                for lv in ((topologies_by_name[tas_topology].get("spec") or {}).get("levels") or [])
                if isinstance(lv, dict) and lv.get("nodeLabel")
            ]
            assignment = build_topology_assignment(valid_ps_placements, levels, nodes_by_name)
            computed_here = True
        elif s_psa and isinstance(s_psa.get("topologyAssignment"), dict) and has_topo_req:
            assignment = copy.deepcopy(s_psa["topologyAssignment"])
        if assignment is not None:
            psa["topologyAssignment"] = assignment
            if not from_override:
                ta_by_ps[ps_name] = assignment
        # A topology request without any assignment stays "Ready" only when no placement was available
        # to compute one from; a failed computation leaves the request untouched.
        if delayed_topology_ready and (assignment is not None or (has_topo_req and not computed_here)):
            psa["delayedTopologyRequest"] = "Ready"

        out_psas.append(psa)
    return out_psas, ta_by_ps


def _pod_placements(iwl: InitialWorkloadPodGroup) -> list[str]:
    return [str(p.placement or "").strip() for p in iwl.pods]


def _t0_placement_hosts(iwl: InitialWorkloadPodGroup, nodes_by_name: dict[str, Any]) -> list[str]:
    """Distinct hostname label values hosting `iwl`, or `[]` unless every pod sits on a known node."""
    placements = [str(p.placement or "").strip() for p in iwl.pods]
    if not placements or any(p not in nodes_by_name for p in placements):
        return []
    hosts: set[str] = set()
    for p in placements:
        node_doc = nodes_by_name[p]
        labels = ((node_doc.get("metadata") or {}).get("labels") or {}) if isinstance(node_doc, dict) else {}
        hosts.add(str(labels.get(HOSTNAME_LABEL) or p))
    return sorted(hosts)


def _iter_pod_templates(parent_doc: dict[str, Any]) -> Iterator[tuple[str, dict[str, Any], dict[str, Any]]]:
    """Yield `(podset_name, template_meta, pod_spec)` for each pod template in a Pod, Job, or JobSet."""
    kind = str(parent_doc.get("kind") or "")
    spec = parent_doc.setdefault("spec", {})
    if kind == "Pod":
        yield "main", parent_doc.setdefault("metadata", {}), spec
    elif kind == "Job":
        tpl = spec.setdefault("template", {})
        yield "main", tpl.setdefault("metadata", {}), tpl.setdefault("spec", {})
    elif kind == "JobSet":
        for idx, rj in enumerate(spec.get("replicatedJobs") or []):
            if isinstance(rj, dict):
                rj_name = str(rj.get("name") or f"ps-{idx}")
                job_spec = rj.setdefault("template", {}).setdefault("spec", {})
                tpl = job_spec.setdefault("template", {})
                yield rj_name, tpl.setdefault("metadata", {}), tpl.setdefault("spec", {})


def _iter_pod_specs(parent_doc: dict[str, Any]) -> Iterator[dict[str, Any]]:
    """Yield every pod spec inside a Pod, Job, or JobSet manifest, creating missing levels."""
    for _ps_name, _meta, pod_spec in _iter_pod_templates(parent_doc):
        yield pod_spec


def _pin_pod_spec_to_hosts(pod_spec: dict[str, Any], clean_hosts: list[str]) -> None:
    host_expr = {"key": HOSTNAME_LABEL, "operator": "In", "values": clean_hosts}
    selector = pod_spec.get("nodeSelector") or {}
    if len(clean_hosts) == 1:
        pod_spec["nodeSelector"] = {HOSTNAME_LABEL: clean_hosts[0], **selector}
        return
    if selector.get(HOSTNAME_LABEL):
        return
    terms = (
        pod_spec.setdefault("affinity", {})
        .setdefault("nodeAffinity", {})
        .setdefault("requiredDuringSchedulingIgnoredDuringExecution", {})
        .setdefault("nodeSelectorTerms", [])
    )
    if not terms:
        terms.append({"matchExpressions": [copy.deepcopy(host_expr)]})
    for term in terms:
        if not isinstance(term, dict):
            continue
        exprs = term.setdefault("matchExpressions", [])
        if not any(isinstance(e, dict) and e.get("key") == HOSTNAME_LABEL for e in exprs):
            exprs.append(copy.deepcopy(host_expr))


def _pin_parent_manifest_to_hosts(
    parent_doc: dict[str, Any],
    hosts: Iterable[str],
    *,
    skip_podsets: set[str] | frozenset[str] = frozenset(),
) -> None:
    """Constrain non-TAS pods of a worker bootstrap copy to `hosts` so t0 pods land on their trace nodes.

    One host uses `nodeSelector`; several use a required `nodeAffinity` term. Kueue's `ComparePodTemplate`
    ignores both fields, so the pinned worker copy still matches the management Workload's pod sets, and
    the management manifest stays unpinned so a failover can land on any worker.
    """
    clean_hosts = sorted({str(h).strip() for h in hosts if str(h).strip()})
    if not clean_hosts:
        return
    for ps_name, _meta, pod_spec in _iter_pod_templates(parent_doc):
        if ps_name in skip_podsets:
            continue
        _pin_pod_spec_to_hosts(pod_spec, clean_hosts)


# --------------------------------------------------------------------------------------------------
# Standalone Pod normalization
# --------------------------------------------------------------------------------------------------


def _normalize_kueue_pod_gates(raw_gates: Any) -> list[dict[str, str]]:
    """Normalize standalone Pod schedulingGates to use Kueue's `kueue.x-k8s.io/admission` gate."""
    names: list[str] = []
    for gate in raw_gates or []:
        if isinstance(gate, dict) and gate.get("name"):
            name = ADMISSION_GATE if str(gate["name"]) == LEGACY_POD_GATE else str(gate["name"])
            if name not in names:
                names.append(name)
    if ADMISSION_GATE not in names:
        names.append(ADMISSION_GATE)
    return [{"name": name} for name in names]


def _sync_pod_service_account_mounts(worker_spec: dict[str, Any], mgr_pod_doc: dict[str, Any] | None) -> None:
    """Copy projected ServiceAccount mounts from the created management Pod so PodSet specs match.

    The API server names the projected volume `kube-api-access-<random>`; replacing or appending
    specifically `kube-api-access-*` volumes and mounts preserves any user volumes (e.g. `emptyDir`)
    while ensuring worker Pod specs match the management Workload's pod set.
    """
    m_spec = (mgr_pod_doc or {}).get("spec") if isinstance(mgr_pod_doc, dict) else None
    if not isinstance(m_spec, dict):
        return
    for sa_key in ("serviceAccountName", "serviceAccount", "automountServiceAccountToken"):
        if sa_key in m_spec and (sa_key not in worker_spec or worker_spec.get(sa_key) in ("", None)):
            worker_spec[sa_key] = copy.deepcopy(m_spec[sa_key])

    m_vols = [v for v in (m_spec.get("volumes") or []) if isinstance(v, dict)]
    if m_vols:
        w_vols = [v for v in (worker_spec.get("volumes") or []) if isinstance(v, dict)]
        if not w_vols:
            worker_spec["volumes"] = copy.deepcopy(m_vols)
        else:
            m_sa_vols = [v for v in m_vols if str(v.get("name") or "").startswith("kube-api-access-")]
            if m_sa_vols:
                kept = [v for v in w_vols if not str(v.get("name") or "").startswith("kube-api-access-")]
                kept.extend(copy.deepcopy(m_sa_vols))
                worker_spec["volumes"] = kept

    for c_field in ("containers", "initContainers"):
        mgr_containers = {
            str(c["name"]): c for c in (m_spec.get(c_field) or []) if isinstance(c, dict) and c.get("name")
        }
        for w_c in worker_spec.get(c_field) or []:
            m_c = mgr_containers.get(str(w_c.get("name") or "")) if isinstance(w_c, dict) else None
            if not m_c:
                continue
            m_mounts = [vm for vm in (m_c.get("volumeMounts") or []) if isinstance(vm, dict)]
            if not m_mounts:
                continue
            w_mounts = [vm for vm in (w_c.get("volumeMounts") or []) if isinstance(vm, dict)]
            if not w_mounts:
                w_c["volumeMounts"] = copy.deepcopy(m_mounts)
            else:
                m_sa_mounts = [vm for vm in m_mounts if str(vm.get("name") or "").startswith("kube-api-access-")]
                if m_sa_mounts:
                    kept_m = [vm for vm in w_mounts if not str(vm.get("name") or "").startswith("kube-api-access-")]
                    kept_m.extend(copy.deepcopy(m_sa_mounts))
                    w_c["volumeMounts"] = kept_m


# --------------------------------------------------------------------------------------------------
# Finite t0 Pod completion hold (unified onto T0_COMPLETION_HOLD_ANNOTATION)
# --------------------------------------------------------------------------------------------------


def _release_held_pod(c_mgr: ChamberManager, namespace: str, pod_name: str) -> int:
    """Drop `T0_COMPLETION_HOLD_ANNOTATION` from one finite t0 Pod without touching `long-running-pod`."""
    body = {"metadata": {"annotations": {T0_COMPLETION_HOLD_ANNOTATION: None}}}
    st_code, _ = checked_api_request(
        c_mgr,
        "PATCH",
        f"/api/v1/namespaces/{namespace}/pods/{pod_name}",
        body=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/merge-patch+json"},
        ignore_not_found=True,
        context=f"Release t0 completion hold on Pod '{namespace}/{pod_name}'",
    )
    return st_code


def _release_pod_list(
    c_mgr: ChamberManager,
    pod_keys: list[tuple[str, str]],
) -> tuple[list[tuple[str, str]], BaseException | None]:
    """Release holds on `pod_keys` in parallel; returns `(failed_keys, first_exc)` so callers can prune successes."""
    if not pod_keys:
        return [], None
    remaining = set(pod_keys)

    def _one(key: tuple[str, str]) -> tuple[str, str]:
        _release_held_pod(c_mgr, key[0], key[1])
        return key

    first_exc: BaseException | None = None
    with ThreadPoolExecutor(max_workers=min(24, len(pod_keys))) as pool:
        futs = [pool.submit(_one, k) for k in pod_keys]
        for fut in futs:
            try:
                remaining.discard(fut.result())
            except BaseException as exc:
                if first_exc is None:
                    first_exc = exc
    leftover = [k for k in pod_keys if k in remaining]
    return leftover, first_exc


def restore_pod_complete_stages(federation: MultiKueueFederation, t0_state: FederationT0State) -> None:
    """Release any remaining held t0 Pods across management and workers (safe no-op if clean)."""
    first_exc: BaseException | None = None
    if t0_state.held_pods_by_manager:
        leftover, exc = _release_pod_list(federation.manager, t0_state.held_pods_by_manager)
        t0_state.held_pods_by_manager = leftover
        if exc is not None and first_exc is None:
            first_exc = exc
    for w_name, pod_keys in list(t0_state.held_pods_by_worker.items()):
        if not pod_keys or w_name not in federation.workers:
            continue
        leftover, exc = _release_pod_list(federation.workers[w_name], pod_keys)
        t0_state.held_pods_by_worker[w_name] = leftover
        if exc is not None and first_exc is None:
            first_exc = exc
    if first_exc is not None:
        raise first_exc


def release_t0_pod_completion_hold(federation: MultiKueueFederation, t0_state: FederationT0State) -> None:
    """Start the completion countdown of every held finite t0 Pod across workers and management."""
    tasks: list[tuple[str, ChamberManager, str, str]] = [
        (MANAGEMENT_CLUSTER_KEY, federation.manager, ns, pod_name)
        for ns, pod_name in t0_state.held_pods_by_manager
    ]
    for w_name, pod_keys in t0_state.held_pods_by_worker.items():
        if w_name not in federation.workers:
            continue
        w_mgr = federation.workers[w_name]
        for ns, pod_name in pod_keys:
            tasks.append((w_name, w_mgr, ns, pod_name))
    if not tasks:
        return

    released: set[tuple[str, str, str]] = set()
    first_exc: BaseException | None = None
    with ThreadPoolExecutor(max_workers=min(24, len(tasks))) as pool:
        futs = {
            pool.submit(_release_held_pod, c_mgr, ns, pod_name): (c_key, ns, pod_name)
            for c_key, c_mgr, ns, pod_name in tasks
        }
        for fut, key in futs.items():
            try:
                fut.result()
                released.add(key)
            except BaseException as exc:
                if first_exc is None:
                    first_exc = exc

    t0_state.held_pods_by_manager = [
        (ns, pn) for ns, pn in t0_state.held_pods_by_manager if (MANAGEMENT_CLUSTER_KEY, ns, pn) not in released
    ]
    for w_name in list(t0_state.held_pods_by_worker.keys()):
        t0_state.held_pods_by_worker[w_name] = [
            (ns, pn) for ns, pn in t0_state.held_pods_by_worker[w_name] if (w_name, ns, pn) not in released
        ]
    if first_exc is not None:
        raise first_exc


# --------------------------------------------------------------------------------------------------
# Worker-local t0 state
# --------------------------------------------------------------------------------------------------


def _apply_held_t0_pods(
    c_mgr: ChamberManager,
    pods: list[InitialPodSpec],
) -> list[tuple[str, str]]:
    """Apply `pods` with `T0_COMPLETION_HOLD_ANNOTATION` on finite pods and wait until all are Running."""
    if not pods:
        return []
    held_pods: list[tuple[str, str]] = []
    pod_docs: list[dict[str, Any]] = []
    pod_keys: list[tuple[str, str]] = []
    for pod in pods:
        doc = copy.deepcopy(pod.manifest)
        meta = doc.setdefault("metadata", {})
        name = _meta_name(doc) or pod.name
        if name and not pod.is_infinite:
            anns = meta.get("annotations")
            if not isinstance(anns, dict):
                anns = {}
                meta["annotations"] = anns
            anns[T0_COMPLETION_HOLD_ANNOTATION] = "true"
            held_pods.append((pod.namespace, name))
        pod_docs.append(doc)
        pod_keys.append((pod.namespace, name))
    c_mgr.apply_manifests_parallel(pod_docs, max_workers=16)
    c_mgr.wait_for_pods_running(pod_keys)
    return held_pods


def _bootstrap_worker_local_initial_state(
    w_mgr: ChamberManager,
    wb: MultiKueueWorkerBundle,
    *,
    now_dt: datetime | None = None,
) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
    """Apply worker prerequisites, worker-local (non-MultiKueue) t0 workloads, and infra-pods before queues.

    Returns `(finite_workload_keys, held_pod_keys)`.
    """
    bundle = wb.bundle
    local_iwls = wb.local_initial_workloads
    w_mgr.apply_manifests_parallel(_docs_of_kind(bundle, "Namespace"), max_workers=16)
    w_mgr.apply_manifests_parallel(_docs_of_kind(bundle, *_STATIC_PREREQ_KINDS), max_workers=16)

    finite_keys: list[tuple[str, str]] = []
    if local_iwls:
        print(
            f"    -> Worker '{wb.cluster_name}': bootstrapping {len(local_iwls)} local t0 PodGroup workload(s)...",
            flush=True,
        )
        w_mgr.apply_pre_admitted_workloads_parallel(
            stamp_initial_workloads_for_bootstrap(local_iwls, now_dt=now_dt)
        )
        for iwl in local_iwls:
            wl_name = _meta_name(iwl.workload_manifest) or iwl.workload_name
            if wl_name and _iwl_is_finite(iwl):
                finite_keys.append((iwl.namespace, wl_name))

    all_local_pods = [p for iwl in local_iwls for p in iwl.pods] + list(bundle.initial_pods or [])
    held_pods = _apply_held_t0_pods(w_mgr, all_local_pods)

    if bundle.initial_deployments:
        bootstrap_initial_deployments(w_mgr, bundle.initial_deployments)
    return finite_keys, held_pods


# --------------------------------------------------------------------------------------------------
# Paired (management + worker) t0 MultiKueue workloads
# --------------------------------------------------------------------------------------------------


@dataclass
class _T0Link:
    """One paired t0 MultiKueue workload while it is being bootstrapped."""

    link: InitialMultiKueueWorkloadLink
    kind: str  # kind of the parent object (JobSet, Job, or Pod)
    name: str  # name of the parent object applied on management
    mgr_parent: dict[str, Any]
    age_offset_sec: float  # how long before t0 the workload was admitted (admission seniority)
    mgr_workload: dict[str, Any] = field(default_factory=dict)  # Workload created by management Kueue
    mgr_pod: dict[str, Any] | None = None  # live management Pod (standalone Pod parents only)
    worker_parent_name: str = ""
    # TAS assignments computed on the worker, mirrored into the management Workload's admission.
    topology_assignments: dict[str, dict[str, Any]] = field(default_factory=dict)

    @property
    def namespace(self) -> str:
        return self.link.manager_iwl.namespace

    @property
    def workload_name(self) -> str:
        return _meta_name(self.mgr_workload)

    @property
    def is_finite(self) -> bool:
        return _iwl_is_finite(self.link.source_iwl, parent_doc=self.mgr_parent)


def _prepare_t0_parent(doc: dict[str, Any], kind: str, *, on_management: bool) -> None:
    """Put a t0 parent object into the state Kueue expects before it adopts or creates the Workload."""
    meta = doc.setdefault("metadata", {})
    labels = meta.get("labels") or {}
    meta["labels"] = labels
    spec = doc.setdefault("spec", {})
    if kind == "Pod":
        labels[MANAGED_LABEL] = "true"
        for stale_key in ("nodeName", "suspend", "managedBy"):
            spec.pop(stale_key, None)
        spec["schedulingGates"] = _normalize_kueue_pod_gates(spec.get("schedulingGates"))
        return
    spec["suspend"] = True
    if not on_management:
        spec.pop("managedBy", None)
    else:
        spec["managedBy"] = MULTIKUEUE_MANAGED_BY


def _build_mgr_t0_parent(m_iwl: InitialWorkloadPodGroup) -> dict[str, Any]:
    """Return the suspended parent object applied on management for one t0 MultiKueue workload."""
    doc = copy.deepcopy(m_iwl.raw_parent_manifest) if m_iwl.raw_parent_manifest else {}
    if not doc:
        # workflows.json carried no object body: synthesize a Job from the first recorded pod.
        pod_doc = m_iwl.pods[0].manifest if m_iwl.pods else {}
        pod_spec = copy.deepcopy(pod_doc.get("spec") or {})
        pod_spec.pop("nodeName", None)
        pod_spec.setdefault("restartPolicy", "Never")
        if not pod_spec.get("containers"):
            pod_spec["containers"] = [{"name": "pause", "image": DEFAULT_PAUSE_IMAGE}]
        replay_annotations = {
            k: v
            for k, v in ((pod_doc.get("metadata") or {}).get("annotations") or {}).items()
            if str(k).startswith(ANNOTATION_PREFIX) and str(k) != T0_COMPLETION_HOLD_ANNOTATION
        }
        doc = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": m_iwl.owner_name or m_iwl.workload_name, "namespace": m_iwl.namespace},
            "spec": {
                "parallelism": max(1, len(m_iwl.pods)),
                "completions": max(1, len(m_iwl.pods)),
                "template": {"metadata": {"annotations": replay_annotations}, "spec": pod_spec},
            },
        }
    meta = doc.setdefault("metadata", {})
    labels = dict(meta.get("labels") or {})
    anns = dict(meta.get("annotations") or {})
    for mk_key in (PREBUILT_WORKLOAD_KEY, MULTIKUEUE_ORIGIN_LABEL):
        labels.pop(mk_key, None)
        anns.pop(mk_key, None)
    if m_iwl.local_queue_name and not labels.get(QUEUE_NAME_LABEL):
        labels[QUEUE_NAME_LABEL] = m_iwl.local_queue_name
    meta["labels"] = labels
    if anns:
        meta["annotations"] = anns
    doc["kind"] = str(doc.get("kind") or m_iwl.owner_kind or "Job")
    _prepare_t0_parent(doc, doc["kind"], on_management=True)
    return doc


def _stamp_completion_hold_on_parent_templates(parent_doc: dict[str, Any]) -> None:
    """Stamp `T0_COMPLETION_HOLD_ANNOTATION` onto non-infinite pod templates of a worker t0 parent."""
    for _ps_name, tpl_meta, _pod_spec in _iter_pod_templates(parent_doc):
        anns = tpl_meta.get("annotations")
        if not isinstance(anns, dict):
            anns = {}
            tpl_meta["annotations"] = anns
        if (
            str(anns.get(INFINITE_DURATION_ANNOTATION) or "").lower() == "true"
            or str(anns.get(LONG_RUNNING_ANNOTATION) or "").lower() == "true"
        ):
            continue
        anns[T0_COMPLETION_HOLD_ANNOTATION] = "true"


def _build_worker_t0_parent(item: _T0Link) -> dict[str, Any]:
    """Return the worker copy of a t0 parent, labelled so worker Kueue adopts the prebuilt Workload."""
    w_iwl = item.link.worker_iwl
    w_raw = w_iwl.raw_parent_manifest if (w_iwl and isinstance(w_iwl.raw_parent_manifest, dict)) else None
    use_worker_raw = bool(
        w_raw
        and str(w_raw.get("kind") or "") == item.kind
        and (not _meta_name(w_raw) or _meta_name(w_raw) == item.name)
    )
    doc = copy.deepcopy(w_raw if use_worker_raw else item.mgr_parent)
    meta = doc.setdefault("metadata", {})
    labels = dict(meta.get("labels") or {})
    labels[MULTIKUEUE_ORIGIN_LABEL] = item.link.origin
    labels[PREBUILT_WORKLOAD_KEY] = item.workload_name
    if w_iwl and w_iwl.local_queue_name and not labels.get(QUEUE_NAME_LABEL):
        labels[QUEUE_NAME_LABEL] = w_iwl.local_queue_name
    meta["labels"] = labels
    meta["annotations"] = {**(meta.get("annotations") or {}), PREBUILT_WORKLOAD_KEY: item.workload_name}
    _prepare_t0_parent(doc, item.kind, on_management=False)
    if item.is_finite:
        _stamp_completion_hold_on_parent_templates(doc)
    if item.kind == "Pod":
        _sync_pod_service_account_mounts(doc["spec"], item.mgr_pod)
    return doc


def _find_owner_workload(
    workloads: list[dict[str, Any]],
    owner_kind: str,
    owner_name: str,
) -> dict[str, Any] | None:
    """Find the non-terminating Workload owned by `owner_kind/owner_name`."""
    live_wls = [wl for wl in workloads if not (wl.get("metadata") or {}).get("deletionTimestamp")]
    for wl in live_wls:
        for ref in (wl.get("metadata") or {}).get("ownerReferences") or []:
            if isinstance(ref, dict) and ref.get("kind") == owner_kind and ref.get("name") == owner_name:
                return wl
    return next((wl for wl in live_wls if workload_name_matches_owner(_meta_name(wl), owner_kind, owner_name)), None)


def _pod_belongs_to_parent(pod_meta: dict[str, Any], kind: str, parent_name: str, workload_name: str) -> bool:
    """Return True when a worker Pod was created for the t0 parent `kind/parent_name`."""
    if kind == "Pod":
        return str(pod_meta.get("name") or "") == parent_name
    if workload_name and (pod_meta.get("annotations") or {}).get(WORKLOAD_ANNOTATION) == workload_name:
        return True
    labels = pod_meta.get("labels") or {}
    if kind == "JobSet":
        return labels.get("jobset.sigs.k8s.io/jobset-name") == parent_name
    return parent_name in (labels.get("batch.kubernetes.io/job-name"), labels.get("job-name"))


def _pre_admitted_status(cluster_queue: str, psas: list[dict[str, Any]], ts: str, role: str) -> dict[str, Any]:
    """Workload status of a workload that is admitted and running at t0."""

    def _condition(cond_type: str, reason: str, message: str) -> dict[str, Any]:
        return {
            "type": cond_type,
            "status": "True",
            "reason": reason,
            "message": message,
            "lastTransitionTime": ts,
            "observedGeneration": 1,
        }

    admitted_msg = f"Pre-admitted MultiKueue {role} initial workload at t0"
    return {
        "admission": {"clusterQueue": cluster_queue, "podSetAssignments": copy.deepcopy(psas)},
        "conditions": [
            _condition("QuotaReserved", "QuotaReserved", admitted_msg),
            _condition("Admitted", "Admitted", admitted_msg),
            _condition("PodsReady", "Started", "All pods reached readiness and the workload is running"),
        ],
    }


def _list_by_namespace(mgr: ChamberManager, path_template: str, namespaces: Iterable[str]) -> dict[str, list[Any]]:
    """List one namespaced resource in several namespaces; namespaces whose request failed are omitted."""
    out: dict[str, list[Any]] = {}
    for ns in sorted(set(namespaces)):
        items = mgr.list_items(path_template.format(ns=ns))
        if items is not None:
            out[ns] = items
    return out


def _wait_for_mgr_workloads(mgr: ChamberManager, items: list[_T0Link], timeout_sec: float) -> None:
    """Wait until management Kueue created a Workload for every t0 parent, then record it on the link."""
    deadline = time.monotonic() + timeout_sec
    while True:
        pending = [it for it in items if not it.mgr_workload]
        if not pending:
            return
        workloads = _list_by_namespace(mgr, KUEUE_API + "/namespaces/{ns}/workloads", (it.namespace for it in pending))
        for it in pending:
            it.mgr_workload = _find_owner_workload(workloads.get(it.namespace, []), it.kind, it.name) or {}
        pending = [it for it in pending if not it.mgr_workload]
        if not pending:
            return
        if time.monotonic() >= deadline:
            missing = [f"{it.namespace}/{it.name}" for it in pending]
            raise RuntimeError(f"Timed out waiting for management t0 Workloads to be created: {missing}")
        time.sleep(0.15)


def _wait_for_mgr_standalone_pods(mgr: ChamberManager, pod_items: list[_T0Link], timeout_sec: float) -> None:
    """Wait until every created management standalone Pod is readable so its SA mounts can be synced."""
    if not pod_items:
        return
    deadline = time.monotonic() + timeout_sec
    while True:
        missing = [it for it in pod_items if it.mgr_pod is None]
        if not missing:
            return
        mgr_pods = _list_by_namespace(mgr, "/api/v1/namespaces/{ns}/pods", (it.namespace for it in missing))
        for it in missing:
            it.mgr_pod = next(
                (
                    p
                    for p in mgr_pods.get(it.namespace, [])
                    if _meta_name(p) == it.name and not (p.get("metadata") or {}).get("deletionTimestamp")
                ),
                None,
            )
        missing = [it for it in pod_items if it.mgr_pod is None]
        if not missing:
            return
        if time.monotonic() >= deadline:
            names = [f"{it.namespace}/{it.name}" for it in missing]
            raise RuntimeError(f"Timed out fetching management standalone t0 Pod(s) for SA mount sync: {names}")
        time.sleep(0.15)


def _expected_pod_count_for_link(it: _T0Link) -> int:
    """Return the exact active Pod count defined by `it.mgr_workload.spec.podSets`."""
    pod_sets = (it.mgr_workload.get("spec") or {}).get("podSets") or []
    if pod_sets:
        total = sum(max(0, int(ps.get("count") or 0)) for ps in pod_sets if isinstance(ps, dict))
        if total > 0:
            return total
    return max(1, len(it.link.source_iwl.pods))


def _wait_for_worker_adoption(
    w_mgr: ChamberManager,
    w_name: str,
    items: list[_T0Link],
    timeout_sec: float,
) -> dict[int, list[dict[str, Any]]]:
    """Wait until worker Kueue adopted every prebuilt Workload and all of its Pods exist.

    Returns the metadata of each link's Pods, keyed by position in `items`. Pods are matched to their own
    parent, so unrelated Pods sharing the namespace never satisfy the wait.
    """
    namespaces = sorted({it.namespace for it in items})
    expected_pods = [_expected_pod_count_for_link(it) for it in items]
    adopted: set[int] = set()
    pods_by_item: dict[int, list[dict[str, Any]]] = {}
    deadline = time.monotonic() + timeout_sec
    while True:
        if len(adopted) < len(items):
            pending_nss = sorted({it.namespace for pos, it in enumerate(items) if pos not in adopted})
            workloads_by_ns = _list_by_namespace(w_mgr, KUEUE_API + "/namespaces/{ns}/workloads", pending_nss)
            wl_index = {
                (ns, _meta_name(w)): w
                for ns, w_list in workloads_by_ns.items()
                for w in w_list
                if _meta_name(w) and not (w.get("metadata") or {}).get("deletionTimestamp")
            }
            for pos, it in enumerate(items):
                if pos in adopted:
                    continue
                wl = wl_index.get((it.namespace, it.workload_name))
                if wl and any(
                    isinstance(ref, dict) and ref.get("kind") == it.kind and ref.get("name") == it.worker_parent_name
                    for ref in (wl.get("metadata") or {}).get("ownerReferences") or []
                ):
                    adopted.add(pos)
        if len(adopted) == len(items):
            pod_metas = {
                ns: [
                    meta
                    for pod in pods
                    if isinstance((meta := pod.get("metadata")), dict) and not meta.get("deletionTimestamp")
                ]
                for ns, pods in _list_by_namespace(w_mgr, "/api/v1/namespaces/{ns}/pods", namespaces).items()
            }
            pods_by_item = {
                pos: [
                    meta
                    for meta in pod_metas.get(it.namespace, [])
                    if _pod_belongs_to_parent(meta, it.kind, it.worker_parent_name, it.workload_name)
                ]
                for pos, it in enumerate(items)
            }
            if all(len(pods_by_item[pos]) >= expected_pods[pos] for pos in range(len(items))):
                return pods_by_item
        if time.monotonic() >= deadline:
            short = [
                f"{it.namespace}/{it.worker_parent_name} ({len(pods_by_item.get(pos, []))}/{expected_pods[pos]} pods)"
                for pos, it in enumerate(items)
                if pos not in adopted or len(pods_by_item.get(pos, [])) < expected_pods[pos]
            ]
            raise RuntimeError(
                f"Worker '{w_name}' timed out bootstrapping prebuilt MultiKueue t0 workloads "
                f"(adopted {len(adopted)}/{len(items)}); incomplete: {short}"
            )
        time.sleep(0.15)


def _resolve_worker_cq(
    catalog: _ClusterResourceCatalog,
    it: _T0Link,
    wl_spec: dict[str, Any],
) -> tuple[str, dict[str, Any]]:
    """Resolve the worker ClusterQueue name and manifest for a paired t0 link."""
    w_iwl = it.link.worker_iwl
    cqs = catalog.cqs_by_name
    candidates: list[str] = []
    if w_iwl and w_iwl.cluster_queue_name:
        candidates.append(w_iwl.cluster_queue_name)
    wl_lq = str(wl_spec.get("queueName") or "")
    if wl_lq:
        mapped = catalog.lq_to_cq.get((it.namespace, wl_lq))
        if mapped:
            candidates.append(mapped)
    if w_iwl and w_iwl.local_queue_name:
        mapped_w = catalog.lq_to_cq.get((it.namespace, w_iwl.local_queue_name))
        if mapped_w:
            candidates.append(mapped_w)
    if it.link.manager_iwl.cluster_queue_name:
        candidates.append(it.link.manager_iwl.cluster_queue_name)
    for cand in candidates:
        if cand in cqs:
            return cand, cqs[cand]
    if cqs:
        first_name = next(iter(cqs))
        return first_name, cqs[first_name]
    return (candidates[0] if candidates else ""), {}


def _bootstrap_worker_t0_links(
    w_mgr: ChamberManager,
    wb: MultiKueueWorkerBundle,
    items: list[_T0Link],
    *,
    ref_epoch: float,
    timeout_sec: float,
) -> tuple[list[tuple[str, str]], set[tuple[str, str]]]:
    """Create one worker's prebuilt Workloads and parent objects, wait for their Pods, and backdate admission.

    Returns `(held_pod_keys, held_template_workload_keys)`.
    """
    bundle = wb.bundle
    catalog = _ClusterResourceCatalog.from_bundle(bundle)
    nodes_by_name = catalog.nodes_by_name

    workload_pairs: list[tuple[dict[str, Any], dict[str, Any]]] = []
    final_statuses: list[tuple[_T0Link, dict[str, Any]]] = []
    parent_docs: list[dict[str, Any]] = []
    held_template_wl_keys: set[tuple[str, str]] = set()
    # Stamp fresh wall-clock time on initial now_status so prior bootstrap steps cannot trigger
    # premature WaitForPodsReady eviction before worker Pods reach Ready=True; backdate seniority after.
    now_status_ts = _rfc3339(time.time())

    for it in items:
        src_iwl = it.link.source_iwl
        wl_spec = copy.deepcopy(it.mgr_workload.get("spec") or {})
        cq_name, cq_doc = _resolve_worker_cq(catalog, it, wl_spec)
        psas, it.topology_assignments = _build_pod_set_assignments(
            wl_spec=wl_spec,
            cq_doc=cq_doc,
            bundle=bundle,
            placements=_pod_placements(src_iwl),
            scraped_psas=src_iwl.scraped_pod_set_assignments,
            pods=src_iwl.pods,
            catalog=catalog,
        )
        labels = dict((it.mgr_workload.get("metadata") or {}).get("labels") or {})
        labels.pop("kueue.x-k8s.io/job-uid", None)
        labels[MULTIKUEUE_ORIGIN_LABEL] = it.link.origin
        workload_doc = {
            "apiVersion": "kueue.x-k8s.io/v1beta2",
            "kind": "Workload",
            "metadata": {
                "name": it.workload_name,
                "namespace": it.namespace,
                "labels": labels,
                "finalizers": ["kueue.x-k8s.io/resource-in-use"],
            },
            "spec": wl_spec,
        }
        workload_pairs.append((workload_doc, _pre_admitted_status(cq_name, psas, now_status_ts, "worker")))
        if it.age_offset_sec > 0.0:
            final_statuses.append(
                (it, _pre_admitted_status(cq_name, psas, _rfc3339(ref_epoch - it.age_offset_sec), "worker"))
            )

        parent = _build_worker_t0_parent(it)
        if it.is_finite and it.kind in ("Job", "JobSet"):
            held_template_wl_keys.add((it.namespace, it.workload_name))
        it.worker_parent_name = _meta_name(parent) or it.name
        # Pin each non-TAS pod template onto its own trace node(s) so mixed-TAS JobSets do not pin
        # non-TAS pod sets onto the union of TAS hosts; TAS pod sets use topologyAssignment instead.
        wl_pod_sets = [ps for ps in (wl_spec.get("podSets") or []) if isinstance(ps, dict)]
        matched_by_ps = _match_pod_placements_for_podsets(
            wl_pod_sets,
            placements=_pod_placements(src_iwl),
            pods=src_iwl.pods,
        )
        placements_by_ps_name = {
            str(ps.get("name") or "main"): ps_pl
            for ps, ps_pl in zip(wl_pod_sets, matched_by_ps)
        }
        tas_requested_ps = {
            str(ps.get("name") or "main")
            for ps in wl_pod_sets
            if isinstance(ps.get("topologyRequest"), dict)
            and (
                bool(ps["topologyRequest"].get("required"))
                or bool(ps["topologyRequest"].get("preferred"))
                or ps["topologyRequest"].get("unconstrained") is True
                or bool(ps["topologyRequest"].get("podSetSliceRequiredTopology"))
            )
        }
        skip_pin_ps = set(it.topology_assignments.keys()) | tas_requested_ps
        non_tas_templates = [
            (ps_n, pod_spec)
            for ps_n, _m, pod_spec in _iter_pod_templates(parent)
            if ps_n not in skip_pin_ps
        ]
        if non_tas_templates:
            missing_any = False
            fallback_hosts = _t0_placement_hosts(src_iwl, nodes_by_name)
            for ps_n, pod_spec in non_tas_templates:
                ps_placements = placements_by_ps_name.get(ps_n)
                ps_hosts: list[str] = []
                if ps_placements and all(p and p in nodes_by_name for p in ps_placements):
                    ps_hosts = sorted(
                        {
                            str(((nodes_by_name[p].get("metadata") or {}).get("labels") or {}).get(HOSTNAME_LABEL) or p)
                            for p in ps_placements
                        }
                    )
                elif not skip_pin_ps:
                    ps_hosts = fallback_hosts
                if ps_hosts:
                    _pin_pod_spec_to_hosts(pod_spec, ps_hosts)
                else:
                    missing_any = True
            if missing_any:
                print(
                    f"    WARNING: t0 workload '{it.namespace}/{it.worker_parent_name}' on worker "
                    f"'{wb.cluster_name}' has pods without a known node placement; leaving it unpinned.",
                    file=sys.stderr,
                    flush=True,
                )
        parent_docs.append(parent)

    w_mgr.apply_pre_admitted_workloads_parallel(workload_pairs)
    if any(it.kind == "Pod" for it in items):
        # Give worker Kueue's informer cache a brief beat to index prebuilt Workloads before standalone Pods arrive.
        time.sleep(0.25)
    w_mgr.apply_manifests_parallel(parent_docs, max_workers=16)

    pods_by_item = _wait_for_worker_adoption(w_mgr, wb.cluster_name, items, timeout_sec)
    w_mgr.wait_for_pods_running(
        [(it.namespace, str(meta["name"])) for pos, it in enumerate(items) for meta in pods_by_item[pos]],
        require_ready=True,
    )
    held_pods = [
        (it.namespace, str(meta["name"]))
        for pos, it in enumerate(items)
        if it.is_finite
        for meta in pods_by_item[pos]
        if str((meta.get("annotations") or {}).get(T0_COMPLETION_HOLD_ANNOTATION) or "").lower() == "true"
        or (
            str((meta.get("annotations") or {}).get(INFINITE_DURATION_ANNOTATION) or "").lower() != "true"
            and str((meta.get("annotations") or {}).get(LONG_RUNNING_ANNOTATION) or "").lower() != "true"
        )
    ]

    # Backdate worker admission seniority in parallel once the Pods are running.
    if final_statuses:
        _run_parallel(
            lambda pair: w_mgr.ssa_apply_workload_status(
                name=pair[0].workload_name,
                namespace=pair[0].namespace,
                status_body=pair[1],
            ),
            final_statuses,
        )
    return held_pods, held_template_wl_keys


def _dispatched_status(
    worker: str,
    admission_checks: list[str],
    cluster_queue: str,
    psas: list[dict[str, Any]],
    ts: str,
) -> dict[str, Any]:
    """Management Workload status of a t0 workload that MultiKueue already dispatched to `worker`."""
    return {
        "clusterName": worker,
        "admissionChecks": [
            {
                "name": check,
                "state": "Ready",
                "lastTransitionTime": ts,
                "message": f'The workload was admitted on "{worker}"',
            }
            for check in admission_checks
        ],
        **_pre_admitted_status(cluster_queue, psas, ts, "manager"),
    }


def _cq_admission_checks(cq_doc: dict[str, Any], default_check: str) -> list[str]:
    spec = cq_doc.get("spec") or {}
    strategy = (spec.get("admissionChecksStrategy") or {}).get("admissionChecks") or []
    checks = [str(e["name"]) for e in strategy if isinstance(e, dict) and e.get("name")]
    return checks or [str(c) for c in spec.get("admissionChecks") or [] if c] or [default_check]


def _admit_mgr_t0_links(
    mgr: ChamberManager,
    mk_bundle: MultiKueueScenarioBundle,
    items: list[_T0Link],
    *,
    ref_epoch: float,
) -> None:
    """Mark management Workloads admitted on their assigned worker, unsuspend parents, and backdate admission."""
    catalog = _ClusterResourceCatalog.from_bundle(mk_bundle.management)
    cqs = catalog.cqs_by_name

    now_status_ts = _rfc3339(time.time())
    prepared: list[tuple[_T0Link, str, dict[str, Any], dict[str, Any] | None]] = []
    for it in items:
        m_iwl = it.link.manager_iwl
        worker = it.link.worker_cluster_name
        cq_doc = cqs.get(m_iwl.cluster_queue_name) or next(iter(cqs.values()), {})
        eff_cq_name = _meta_name(cq_doc) or m_iwl.cluster_queue_name
        psas, _ = _build_pod_set_assignments(
            wl_spec=it.mgr_workload.get("spec") or {},
            cq_doc=cq_doc,
            bundle=mk_bundle.management,
            placements=[],
            scraped_psas=m_iwl.scraped_pod_set_assignments,
            delayed_topology_ready=True,
            override_tas_by_ps=it.topology_assignments,
            catalog=catalog,
        )
        checks = _cq_admission_checks(cq_doc, mk_bundle.topology.admission_check_name)
        now_status = _dispatched_status(worker, checks, eff_cq_name, psas, now_status_ts)
        final_status = (
            _dispatched_status(worker, checks, eff_cq_name, psas, _rfc3339(ref_epoch - it.age_offset_sec))
            if it.age_offset_sec > 0.0
            else None
        )
        prepared.append((it, worker, now_status, final_status))

    def _admit_one(entry: tuple[_T0Link, str, dict[str, Any], dict[str, Any] | None]) -> None:
        it, worker, now_status, final_status = entry
        # Kueue's webhook requires clusterName to appear in the previous nominatedClusterNames, while the
        # WorkloadStatus CEL rule makes clusterName and a non-empty nominatedClusterNames exclusive. Under
        # SSA with fieldManager=kueue-admission, omitting nominatedClusterNames from the second apply
        # deletes it and leaves the whole status owned by kueue-admission, as after a real dispatch.
        for status in ({"nominatedClusterNames": [worker]}, now_status):
            mgr.ssa_apply_workload_status(name=it.workload_name, namespace=it.namespace, status_body=status)
        if it.kind != "Pod":
            # Standalone Pods stay gated on management; MultiKueue runs them on the worker only.
            path = delete_rest_path(str(it.mgr_parent.get("apiVersion") or ""), it.kind, it.namespace, it.name)
            checked_api_request(
                mgr,
                "PATCH",
                path,
                body=json.dumps({"spec": {"suspend": False}}).encode("utf-8"),
                headers={"Content-Type": "application/merge-patch+json"},
                context=f"Unsuspend management t0 parent '{path}'",
            )
        if final_status is not None:
            mgr.ssa_apply_workload_status(name=it.workload_name, namespace=it.namespace, status_body=final_status)

    _run_parallel(_admit_one, prepared)


def _bootstrap_multikueue_initial_workloads(
    federation: MultiKueueFederation,
    mk_bundle: MultiKueueScenarioBundle,
    *,
    ref_epoch: float | None = None,
    timeout_sec: float = 60.0,
) -> _PairedT0BootstrapResult:
    """Recreate the t0 MultiKueue workloads that were already running on a worker.

    Each workload ends up as on a live federation: a management parent and Workload admitted through the
    MultiKueue AdmissionCheck with `clusterName` set, plus a worker Workload (same name and spec) owned by
    the worker parent whose Pods are running.
    """
    links = mk_bundle.initial_links
    if not links:
        return _PairedT0BootstrapResult()
    print(
        f"==> Bootstrapping {len(links)} paired t0 MultiKueue workload(s) consistently across "
        f"management + worker chambers before queue activation...",
        flush=True,
    )
    mgr = federation.manager

    # Step 1: create suspended management parents so management Kueue builds the exact Workload specs.
    raw_ages = [
        max(0.0, float(link.source_iwl.original_age_sec or link.manager_iwl.original_age_sec or 0.0))
        for link in links
    ]
    age_offsets = compute_t0_admission_age_offsets(raw_ages)
    items: list[_T0Link] = []
    for link, age in zip(links, age_offsets):
        parent = _build_mgr_t0_parent(link.manager_iwl)
        items.append(
            _T0Link(
                link=link,
                kind=str(parent["kind"]),
                name=_meta_name(parent) or link.manager_iwl.owner_name,
                mgr_parent=parent,
                age_offset_sec=age,
            )
        )
    mgr.apply_manifests_parallel([it.mgr_parent for it in items], max_workers=16)
    _wait_for_mgr_workloads(mgr, items, timeout_sec)

    # Standalone Pods: workers must reuse the management Pod's ServiceAccount volume names.
    pod_items = [it for it in items if it.kind == "Pod"]
    _wait_for_mgr_standalone_pods(mgr, pod_items, timeout_sec)

    # Step 2: per worker, create the prebuilt Workloads and parents and wait for their Pods.
    eff_ref_epoch = float(ref_epoch) if ref_epoch is not None else time.time()
    items_by_worker: dict[str, list[_T0Link]] = {}
    for it in items:
        items_by_worker.setdefault(it.link.worker_cluster_name, []).append(it)
    worker_names = list(items_by_worker)
    worker_results = _run_parallel(
        lambda w_name: _bootstrap_worker_t0_links(
            federation.workers[w_name],
            mk_bundle.workers[w_name],
            items_by_worker[w_name],
            ref_epoch=eff_ref_epoch,
            timeout_sec=timeout_sec,
        ),
        worker_names,
    )

    # Step 3: admit the management Workloads on their worker and unsuspend the management parents.
    _admit_mgr_t0_links(mgr, mk_bundle, items, ref_epoch=eff_ref_epoch)

    print(f"    -> Synchronized {len(links)} paired t0 workload(s) across manager and workers.", flush=True)
    finite_mgr_keys = {(it.namespace, it.workload_name) for it in items if it.is_finite}
    held_by_worker = {w: held for w, (held, _tpl_keys) in zip(worker_names, worker_results) if held}
    held_tpl_wls_by_worker = {w: set(tpl_keys) for w, (_held, tpl_keys) in zip(worker_names, worker_results) if tpl_keys}
    held_tpl_workers = set(held_tpl_wls_by_worker)
    mgr_live_by_synth: dict[tuple[str, str], tuple[str, str]] = {}
    mgr_parent_by_synth: dict[tuple[str, str], tuple[str, str]] = {}
    for it in items:
        synth_name = it.link.manager_iwl.workload_name
        if synth_name and it.workload_name:
            synth_key = (it.namespace, synth_name)
            mgr_live_by_synth[synth_key] = (it.namespace, it.workload_name)
            mgr_parent_by_synth[synth_key] = (it.kind, it.name)
    return _PairedT0BootstrapResult(
        finite_mgr_keys=finite_mgr_keys,
        held_pods_by_worker=held_by_worker,
        held_template_workers=held_tpl_workers,
        held_template_workloads_by_worker=held_tpl_wls_by_worker,
        mgr_live_workload_by_synthetic=mgr_live_by_synth,
        mgr_parent_by_synthetic=mgr_parent_by_synth,
    )


# --------------------------------------------------------------------------------------------------
# Federation setup & dependency-ordered HTTPS chamber reset
# --------------------------------------------------------------------------------------------------


def _delete_collection_by_path(
    mgr: ChamberManager,
    list_path: str,
    delete_path_fn: Callable[[dict[str, Any]], str | None],
) -> int:
    """List items at `list_path` and delete each matching object over HTTPS; returns deleted count."""
    items = mgr.list_items(list_path)
    if not items:
        return 0
    paths = [p for obj in items if (p := delete_path_fn(obj))]
    if not paths:
        return 0
    _run_parallel(lambda p: mgr.api_delete(p, ignore_not_found=True), paths)
    return len(paths)


def _wait_collection_empty(
    mgr: ChamberManager,
    list_path: str,
    *,
    predicate: Callable[[dict[str, Any]], bool] | None = None,
    timeout_sec: float = 15.0,
) -> bool:
    """Poll until `list_path` has no items matching `predicate` (or `timeout_sec` expires)."""
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        items = mgr.list_items(list_path)
        if items is not None:
            matched = [it for it in items if (predicate(it) if predicate is not None else True)]
            if not matched:
                return True
        time.sleep(0.25)
    return False


def _wait_collection_empty_or_warn(
    mgr: ChamberManager,
    list_path: str,
    label: str,
    *,
    predicate: Callable[[dict[str, Any]], bool] | None = None,
    timeout_sec: float = 15.0,
) -> bool:
    """Wait for `list_path` to clear and emit a visible warning if finalizers/objects remain at timeout."""
    ok = _wait_collection_empty(mgr, list_path, predicate=predicate, timeout_sec=timeout_sec)
    if not ok:
        print(
            f"    WARNING: Timed out after {timeout_sec:.0f}s waiting for {label} to clear in chamber "
            f"'{mgr.chamber_namespace}'; remaining objects may block downstream deletion.",
            file=sys.stderr,
            flush=True,
        )
    return ok


def _clear_chamber_objects_https(
    mgr: ChamberManager,
    *,
    extra_namespaces: Iterable[str] = (),
    is_manager: bool = False,
    known_secret_names: set[str] = frozenset(),
) -> None:
    """Dependency-ordered HTTPS reset of all workloads, queues, and Kueue/MultiKueue CRs in a chamber.

    Deletes objects strictly from leaves to roots (workloads/parents -> Workloads -> LocalQueues ->
    ClusterQueues -> MultiKueue CRs -> ResourceFlavors -> Topologies/Cohorts/PriorityClasses) waiting
    for finalizers to clear so reusing a chamber (`--skip-chamber-deploy`) never deadlocks on
    `kueue.x-k8s.io/resource-in-use`.
    """
    target_nss: set[str] = {ns for ns in extra_namespaces if ns and ns not in ("kube-system", "kube-public", "kube-node-lease", "kueue-system", "jobset-system")}
    for ns_obj in mgr.list_items("/api/v1/namespaces") or []:
        ns_name = _meta_name(ns_obj)
        if ns_name and ns_name not in SYSTEM_NAMESPACES:
            target_nss.add(ns_name)
    target_nss.add("default")
    sorted_nss = sorted(target_nss)

    # 1. Delete workload objects in strict parent-before-child waves (parallel across namespaces within
    # each wave) so live controllers cannot recreate child Jobs/Pods, and pass propagationPolicy=Background
    # on parent collections so batch/v1 Jobs do not default to Orphan propagation. Then wait for Pods
    # to disappear so Kueue drops Workload finalizers promptly.
    bg = "?propagationPolicy=Background"
    delete_waves: tuple[tuple[str, ...], ...] = (
        (
            "/apis/jobset.x-k8s.io/v1alpha2/namespaces/{ns}/jobsets" + bg,
            "/apis/apps/v1/namespaces/{ns}/deployments" + bg,
            "/apis/apps/v1/namespaces/{ns}/statefulsets" + bg,
        ),
        ("/apis/batch/v1/namespaces/{ns}/jobs" + bg, "/apis/apps/v1/namespaces/{ns}/replicasets" + bg),
        ("/api/v1/namespaces/{ns}/pods",),
    )
    for wave in delete_waves:
        _run_parallel(
            lambda p: mgr.api_delete(p, ignore_not_found=True),
            [tmpl.format(ns=ns) for ns in sorted_nss for tmpl in wave],
        )
    _wait_collection_empty_or_warn(
        mgr,
        "/api/v1/pods",
        "workload Pods",
        predicate=lambda p: str((p.get("metadata") or {}).get("namespace") or "default") in target_nss,
        timeout_sec=10.0,
    )

    # 2. Delete Workloads and wait briefly for Kueue to release Workload finalizers.
    _run_parallel(
        lambda ns: mgr.api_delete(f"{KUEUE_API}/namespaces/{ns}/workloads", ignore_not_found=True),
        sorted_nss,
    )
    _wait_collection_empty_or_warn(
        mgr,
        f"{KUEUE_API}/workloads",
        "Workloads",
        predicate=lambda w: str((w.get("metadata") or {}).get("namespace") or "default") in target_nss,
        timeout_sec=15.0,
    )

    # 3. Delete LocalQueues, then ClusterQueues, waiting for `resource-in-use` finalizers to drop.
    _run_parallel(
        lambda ns: mgr.api_delete(f"{KUEUE_API}/namespaces/{ns}/localqueues", ignore_not_found=True),
        sorted_nss,
    )
    _wait_collection_empty_or_warn(
        mgr,
        f"{KUEUE_API}/localqueues",
        "LocalQueues",
        predicate=lambda lq: str((lq.get("metadata") or {}).get("namespace") or "default") in target_nss,
        timeout_sec=10.0,
    )
    if _delete_collection_by_path(
        mgr,
        f"{KUEUE_API}/clusterqueues",
        lambda o: f"{KUEUE_API}/clusterqueues/{_meta_name(o)}" if _meta_name(o) else None,
    ):
        _wait_collection_empty_or_warn(mgr, f"{KUEUE_API}/clusterqueues", "ClusterQueues", timeout_sec=15.0)

    # 4. Manager MultiKueue CRs (now unreferenced by any ClusterQueue) & kubeconfig Secrets.
    if is_manager:
        _clear_manager_multikueue_crs(mgr, known_secret_names=known_secret_names)

    # 5. Remaining cluster-scoped Kueue & scheduling prerequisites.
    # Delete ResourceFlavors and wait before Topologies so Topology finalizers release cleanly.
    rf_path = f"{KUEUE_API}/resourceflavors"
    if _delete_collection_by_path(
        mgr,
        rf_path,
        lambda o: f"{rf_path}/{_meta_name(o)}" if _meta_name(o) else None,
    ):
        _wait_collection_empty_or_warn(mgr, rf_path, "ResourceFlavors", timeout_sec=10.0)
    for list_path in (
        f"{KUEUE_API}/topologies",
        f"{KUEUE_API}/cohorts",
        f"{KUEUE_API}/workloadpriorityclasses",
        "/apis/node.k8s.io/v1/runtimeclasses",
    ):
        _delete_collection_by_path(
            mgr,
            list_path,
            lambda o, lp=list_path: f"{lp}/{_meta_name(o)}" if _meta_name(o) else None,
        )
    pc_path = "/apis/scheduling.k8s.io/v1/priorityclasses"
    _delete_collection_by_path(
        mgr,
        pc_path,
        lambda o: (
            f"{pc_path}/{_meta_name(o)}"
            if _meta_name(o) and not _meta_name(o).startswith("system-")
            else None
        ),
    )


def _clear_manager_multikueue_crs(
    mgr: ChamberManager,
    *,
    known_secret_names: set[str] = frozenset(),
) -> None:
    """Remove leftover MultiKueue CRs and kubeconfig Secrets over HTTPS when reusing a management chamber."""
    # Non-skip-deploy re-applies can leave non-sample ClusterQueues referencing AdmissionChecks; clear first.
    cq_path = f"{KUEUE_API}/clusterqueues"
    if _delete_collection_by_path(
        mgr,
        cq_path,
        lambda o: f"{cq_path}/{_meta_name(o)}" if _meta_name(o) else None,
    ):
        _wait_collection_empty_or_warn(mgr, cq_path, "ClusterQueues", timeout_sec=15.0)
    for res in ("admissionchecks", "multikueueconfigs", "multikueueclusters"):
        list_path = f"{KUEUE_API}/{res}"
        if _delete_collection_by_path(
            mgr,
            list_path,
            lambda o, lp=list_path: f"{lp}/{_meta_name(o)}" if _meta_name(o) else None,
        ):
            _wait_collection_empty_or_warn(mgr, list_path, res, timeout_sec=10.0)
    for secret in mgr.list_items("/api/v1/namespaces/kueue-system/secrets") or []:
        meta = secret.get("metadata") or {}
        name = str(meta.get("name") or "")
        part_of = (meta.get("labels") or {}).get("app.kubernetes.io/part-of")
        if (
            name in known_secret_names
            or part_of in ("kueue-optimizer-multikueue", "kueue-optimizer-testrunner")
            or name.startswith("multikueue-")
            or name.endswith("-kubeconfig")
            or (name.startswith("mk-") and name.endswith("-kc"))
        ):
            mgr.api_delete(f"/api/v1/namespaces/kueue-system/secrets/{name}", ignore_not_found=True)


def ensure_worker_apiserver_running_if_scaled_down(chamber_mgr: ChamberManager) -> None:
    """Restore a worker's `kwok-kube-apiserver` to 1 replica if a prior `--no-cleanup` outage left it at 0."""
    try:
        proc = chamber_mgr.host_kubectl(
            [
                "-n",
                chamber_mgr.chamber_namespace,
                "get",
                "deployment/kwok-kube-apiserver",
                "-o",
                "jsonpath={.spec.replicas}",
            ],
            check=False,
            timeout=15.0,
        )
    except Exception:
        return
    if proc.returncode == 0 and str(proc.stdout or "").strip() == "0":
        print(
            f"    -> Restoring scaled-to-0 worker API server in chamber '{chamber_mgr.chamber_namespace}'...",
            flush=True,
        )
        chamber_mgr.host_kubectl(
            ["-n", chamber_mgr.chamber_namespace, "scale", "deployment/kwok-kube-apiserver", "--replicas=1"],
            timeout=30.0,
        )
        chamber_mgr.host_kubectl(
            [
                "-n",
                chamber_mgr.chamber_namespace,
                "rollout",
                "status",
                "--timeout=90s",
                "deployment/kwok-kube-apiserver",
            ],
            timeout=95.0,
        )


_ensure_worker_apiserver_running_if_scaled_down = ensure_worker_apiserver_running_if_scaled_down


def _init_chamber(
    chamber_mgr: ChamberManager,
    bundle: ScenarioBundle,
    *,
    is_manager: bool,
    timeout_sec: float,
    known_secret_names: set[str] = frozenset(),
    skip_deploy: bool = False,
) -> None:
    if skip_deploy and not is_manager:
        ensure_worker_apiserver_running_if_scaled_down(chamber_mgr)
    chamber_mgr.ensure_kwok_connection()
    crds = REQUIRED_KWOK_CRDS + MULTIKUEUE_CRDS if is_manager else REQUIRED_KWOK_CRDS
    chamber_mgr.wait_for_crds(required_crds=crds, timeout_sec=timeout_sec)
    chamber_mgr.apply_kwok_stages()
    chamber_mgr.ensure_kueue_webhook_namespace_exclusions(excluded_namespaces=(bundle.infra_pods_namespace,))
    chamber_mgr.sync_kueue_configuration_to_kwok_apiserver()
    if skip_deploy:
        _clear_chamber_objects_https(
            chamber_mgr,
            extra_namespaces=(*bundle.workload_namespaces, bundle.infra_pods_namespace),
            is_manager=is_manager,
            known_secret_names=known_secret_names,
        )
    else:
        for ns in bundle.workload_namespaces:
            chamber_mgr.workload_namespace = ns
            chamber_mgr.clear_workload_namespace(delete_sample_cq=(ns == bundle.workload_namespaces[0]))
        if is_manager:
            _clear_manager_multikueue_crs(chamber_mgr, known_secret_names=known_secret_names)
    chamber_mgr.workload_namespace = bundle.primary_workload_namespace
    if bundle.nodes:
        chamber_mgr.sync_kwok_nodes(bundle.nodes, remove_stale=True)


def _wait_for_federation_active(
    mgr: ChamberManager,
    *,
    clusters: set[str],
    admission_checks: set[str],
    cluster_queues: set[str],
    local_queues: set[tuple[str, str]],
    timeout_sec: float = 120.0,
) -> None:
    """Poll the management chamber until every expected MultiKueueCluster, AdmissionCheck, and queue is Active."""
    expected: dict[str, set[Any]] = {
        "multikueueclusters": clusters,
        "admissionchecks": admission_checks,
        "clusterqueues": cluster_queues,
        "localqueues": local_queues,
    }

    def _inspect_missing(resource: str, wanted: set[Any]) -> dict[str, str]:
        by_key: dict[Any, dict[str, Any]] = {}
        for obj in mgr.list_items(f"{KUEUE_API}/{resource}") or []:
            meta = obj.get("metadata") or {}
            name = str(meta.get("name") or "")
            key: Any = (str(meta.get("namespace") or "default"), name) if resource == "localqueues" else name
            by_key[key] = obj
        details: dict[str, str] = {}
        for key in sorted(wanted, key=lambda k: "/".join(k) if isinstance(k, tuple) else str(k)):
            obj = by_key.get(key)
            label = "/".join(key) if isinstance(key, tuple) else str(key)
            if obj is None:
                details[label] = "not found"
                continue
            if has_true_condition(obj, "Active"):
                continue
            cond = next(
                (
                    c
                    for c in ((obj.get("status") or {}).get("conditions") or [])
                    if isinstance(c, dict) and c.get("type") == "Active"
                ),
                None,
            )
            if cond is not None:
                details[label] = (
                    f"status={cond.get('status')!r}, reason={cond.get('reason')!r}, "
                    f"message={str(cond.get('message') or '')[:200]!r}"
                )
            else:
                details[label] = "Active condition not yet reported"
        return details

    deadline = time.monotonic() + timeout_sec
    while True:
        missing = {
            res: gone
            for res, wanted in expected.items()
            if wanted and (gone := _inspect_missing(res, wanted))
        }
        if not missing:
            return
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"Timed out waiting for MultiKueue federation readiness on manager '{mgr.chamber_namespace}'; "
                f"not Active: {json.dumps(missing)}"
            )
        time.sleep(0.35)


def setup_and_activate_federation(
    federation: MultiKueueFederation,
    mk_bundle: MultiKueueScenarioBundle,
    *,
    timeout_sec: float = 90.0,
    skip_deploy: bool = False,
) -> FederationT0State:
    """Initialize all 1+N chambers, bootstrap t0 state, wire Secrets and MultiKueue CRs, and wait until Active."""
    mgr = federation.manager
    mgr_b = mk_bundle.management
    workers = mk_bundle.worker_order
    known_secrets = {mk_bundle.workers[w].secret_name for w in workers}
    has_mgr_nodes = bool(mgr_b.nodes)
    state = FederationT0State(
        finite_workload_keys={key: set() for key, _bundle in mk_bundle.cluster_bundles()},
        held_pods_by_worker={w: [] for w in workers},
        t0_workload_count=(
            len(mk_bundle.initial_links)
            + mk_bundle.total_initial_worker_local_workloads
            + (len(mgr_b.initial_deployments) if has_mgr_nodes else 0)
            + sum(len(mk_bundle.workers[w].bundle.initial_deployments) for w in workers)
        ),
        t0_pod_count=(
            sum(len(link.source_iwl.pods) for link in mk_bundle.initial_links)
            + sum(len(iwl.pods) for w in workers for iwl in mk_bundle.workers[w].local_initial_workloads)
            + sum(len(mk_bundle.workers[w].bundle.initial_pods) for w in workers)
            + (len(mgr_b.initial_pods) if has_mgr_nodes else 0)
            + (sum(d.admitted_replicas for d in mgr_b.initial_deployments) if has_mgr_nodes else 0)
            + sum(d.admitted_replicas for w in workers for d in mk_bundle.workers[w].bundle.initial_deployments)
        ),
    )

    print(
        f"==> Initializing {1 + len(workers)} MultiKueue chamber API servers, CRDs, stages, and nodes...",
        flush=True,
    )
    _run_parallel(
        lambda item: _init_chamber(
            mgr if item[0] == MANAGEMENT_CLUSTER_KEY else federation.workers[item[0]],
            item[1],
            is_manager=item[0] == MANAGEMENT_CLUSTER_KEY,
            timeout_sec=timeout_sec,
            known_secret_names=known_secrets,
            skip_deploy=skip_deploy,
        ),
        mk_bundle.cluster_bundles(),
    )

    bootstrap_ref_dt = datetime.now(timezone.utc)

    try:
        # Worker prerequisites and worker-local t0 state, before any queue is active.
        local_results = _run_parallel(
            lambda w: _bootstrap_worker_local_initial_state(
                federation.workers[w],
                mk_bundle.workers[w],
                now_dt=bootstrap_ref_dt,
            ),
            workers,
        )
        for w, (finite_keys, held_pods) in zip(workers, local_results):
            state.finite_workload_keys[w].update(finite_keys)
            state.held_pods_by_worker[w].extend(held_pods)

        # Management prerequisites. MultiKueueConfig and AdmissionCheck must exist before the paired t0
        # bootstrap so Kueue keeps standalone management Pods gated when their Workloads become admitted.
        mgr.apply_manifests_parallel(_docs_of_kind(mgr_b, "Namespace"), max_workers=16)
        mgr.apply_manifests_parallel(_docs_of_kind(mgr_b, *_STATIC_PREREQ_KINDS), max_workers=16)
        cfg_ac_docs = _docs_of_kind(mgr_b, "MultiKueueConfig", "AdmissionCheck")
        if cfg_ac_docs:
            mgr.apply_manifests_parallel(cfg_ac_docs, max_workers=8)
        if has_mgr_nodes:
            if mgr_b.initial_pods:
                state.held_pods_by_manager.extend(_apply_held_t0_pods(mgr, list(mgr_b.initial_pods)))
            if mgr_b.initial_deployments:
                bootstrap_initial_deployments(mgr, mgr_b.initial_deployments)
        elif mgr_b.initial_pods or mgr_b.initial_deployments:
            print(
                f"    WARNING: Skipping {len(mgr_b.initial_pods)} management initial pod(s) and "
                f"{len(mgr_b.initial_deployments)} initial Deployment(s) because management chamber has 0 KWOK Nodes.",
                file=sys.stderr,
                flush=True,
            )

        # Capture a fresh reference epoch right before paired bootstrap so prior steps cannot cause
        # WaitForPodsReady timeouts before worker Pods reach Ready=True.
        paired_ref_epoch = time.time()
        mk_result = _bootstrap_multikueue_initial_workloads(
            federation,
            mk_bundle,
            ref_epoch=paired_ref_epoch,
            timeout_sec=timeout_sec,
        )
        state.finite_workload_keys[MANAGEMENT_CLUSTER_KEY].update(mk_result.finite_mgr_keys)
        state.t0_held_template_workers.update(mk_result.held_template_workers)
        for w, tpl_wls in mk_result.held_template_workloads_by_worker.items():
            state.t0_held_template_workloads_by_worker.setdefault(w, set()).update(tpl_wls)
        state.mgr_t0_live_workload_by_synthetic.update(mk_result.mgr_live_workload_by_synthetic)
        state.mgr_t0_parent_by_synthetic.update(mk_result.mgr_parent_by_synthetic)
        for w, held_pods in mk_result.held_pods_by_worker.items():
            state.held_pods_by_worker.setdefault(w, []).extend(held_pods)

        # Activate worker queues first, then hand each worker's kubeconfig to the management cluster.
        def _activate_worker_queues(w_name: str) -> str:
            w_mgr = federation.workers[w_name]
            queue_docs = _docs_of_kind(mk_bundle.workers[w_name].bundle, "ClusterQueue", "LocalQueue")
            w_mgr.apply_and_wait_queues(queue_docs, timeout_sec=timeout_sec)
            return extract_worker_external_kubeconfig(w_mgr, prefer_cluster=True)

        kubeconfigs = dict(zip(workers, _run_parallel(_activate_worker_queues, workers)))
        secret_docs = [
            build_multikueue_kubeconfig_secret_manifest(
                name=mk_bundle.workers[w].secret_name,
                kubeconfig_yaml=kubeconfigs[w],
                namespace="kueue-system",
            )
            for w in workers
        ]
        cluster_docs = [copy.deepcopy(d) for d in _docs_of_kind(mgr_b, "MultiKueueCluster")]
        for c_doc in cluster_docs:
            c_name = _meta_name(c_doc)
            if c_name in mk_bundle.workers:
                ensure_multikueue_cluster_kubeconfig(c_doc, mk_bundle.workers[c_name].secret_name)
        queue_docs = _docs_of_kind(mgr_b, "ClusterQueue", "LocalQueue")
        mgr.apply_manifests_parallel(secret_docs, max_workers=8)
        mgr.apply_manifests_parallel(cluster_docs, max_workers=8)
        mgr.apply_manifests_parallel(queue_docs, max_workers=16)

        def _names(docs: list[dict[str, Any]], kind: str) -> set[str]:
            return {_meta_name(d) for d in docs if d.get("kind") == kind and _meta_name(d)}

        expected_clusters = _names(cluster_docs, "MultiKueueCluster")
        expected_acs = _names(cfg_ac_docs, "AdmissionCheck")
        expected_cqs = _names(queue_docs, "ClusterQueue")
        _wait_for_federation_active(
            mgr,
            clusters=expected_clusters,
            admission_checks=expected_acs,
            cluster_queues=expected_cqs,
            local_queues={
                (str((d.get("metadata") or {}).get("namespace") or "default"), _meta_name(d))
                for d in queue_docs
                if d.get("kind") == "LocalQueue" and _meta_name(d)
            },
            timeout_sec=timeout_sec,
        )
    except BaseException:
        # Never leave held t0 Pods or legacy gated stages behind on a failed setup.
        try:
            restore_pod_complete_stages(federation, state)
        except Exception as restore_exc:
            print(f"WARNING: could not clean up t0 completion holds: {restore_exc}", file=sys.stderr, flush=True)
        raise

    print(
        f"==> MultiKueue federation active ({len(expected_clusters)} worker(s), "
        f"{len(expected_acs)} AdmissionCheck(s), {len(expected_cqs)} ClusterQueue(s)).",
        flush=True,
    )
    return state
