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
worker kubeconfig Secrets and MultiKueue CRs, and waits until the federation is Active. Finite t0 Pods are
held so their completion countdown starts at replay t0 (`release_t0_pod_completion_hold`).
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

from chamber.constants import MULTIKUEUE_CRDS, REQUIRED_KWOK_CRDS
from chamber.lifecycle import ChamberManager
from chamber.manifests import build_multikueue_kubeconfig_secret_manifest
from chamber.multikueue import MultiKueueFederation, extract_worker_external_kubeconfig
from chamber.parsers import multiply_k8s_quantity_exact
from chamber.scenario import build_topology_assignment, extract_pod_spec_resources
from runner.loader import InitialWorkloadPodGroup, ScenarioBundle
from runner.multikueue_loader import (
    MANAGEMENT_CLUSTER_KEY,
    InitialMultiKueueWorkloadLink,
    MultiKueueScenarioBundle,
    MultiKueueWorkerBundle,
)
from runner.replay import (
    _bootstrap_initial_deployments,
    _checked_api_request,
    _delete_rest_path,
    _stamp_initial_workloads_for_bootstrap,
    _workload_name_matches_owner,
)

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
T0_RELEASED_ANNOTATION = f"{ANNOTATION_PREFIX}t0-released"
T0_BOOTSTRAP_HOLD_ANNOTATION = f"{ANNOTATION_PREFIX}t0-bootstrap-hold"
POD_COMPLETE_STAGE_PATH = "/apis/kwok.x-k8s.io/v1alpha1/stages/pod-complete"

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
    # Original `Stage/pod-complete` per gated worker; emptied once the stages are restored.
    saved_stages_by_worker: dict[str, dict[str, Any]] = field(default_factory=dict)


def _run_parallel(fn: Callable[[_T], _R], items: Iterable[_T]) -> list[_R]:
    """Run `fn` over `items` concurrently; results keep input order and the first exception propagates."""
    todo = list(items)
    if not todo:
        return []
    with ThreadPoolExecutor(max_workers=min(24, len(todo))) as pool:
        return list(pool.map(fn, todo))


def _meta_name(doc: dict[str, Any]) -> str:
    return str((doc.get("metadata") or {}).get("name") or "")


def _docs_of_kind(bundle: ScenarioBundle, *kinds: str) -> list[dict[str, Any]]:
    return [d for d in bundle.prereq_and_queue_docs if d.get("kind") in kinds]


def _docs_by_name(bundle: ScenarioBundle, kind: str) -> dict[str, dict[str, Any]]:
    return {_meta_name(d): d for d in _docs_of_kind(bundle, kind) if _meta_name(d)}


def has_true_condition(obj: dict[str, Any], cond_type: str) -> bool:
    return any(
        isinstance(c, dict) and c.get("type") == cond_type and c.get("status") == "True"
        for c in ((obj.get("status") or {}).get("conditions") or [])
    )


def _rfc3339(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _iwl_is_finite(iwl: InitialWorkloadPodGroup) -> bool:
    """A t0 workload is finite unless every one of its recorded pods runs forever."""
    return not (iwl.pods and all(p.is_infinite for p in iwl.pods))


# --------------------------------------------------------------------------------------------------
# podSetAssignments and worker placement
# --------------------------------------------------------------------------------------------------


def _format_request_quantities(parsed: dict[str, float]) -> dict[str, str]:
    """Render `extract_pod_spec_resources` values (CPU cores, memory GiB, counts) as Kubernetes quantities."""
    out: dict[str, str] = {}
    for res, val in parsed.items():
        if res == "cpu":
            mcpu = int(round(val * 1000))
            out[res] = str(mcpu // 1000) if mcpu % 1000 == 0 else f"{mcpu}m"
        elif res == "memory":
            out[res] = f"{int(round(val))}Gi" if abs(val - round(val)) < 1e-6 else f"{int(round(val * 1024))}Mi"
        else:
            out[res] = str(int(round(val)))
    return out or {"cpu": "1", "memory": "1Gi"}


def _build_pod_set_assignments(
    *,
    wl_spec: dict[str, Any],
    cq_doc: dict[str, Any],
    bundle: ScenarioBundle,
    placements: list[str],
    scraped_psas: list[dict[str, Any]] | None = None,
    delayed_topology_ready: bool = False,
    override_tas_by_ps: dict[str, dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Build Kueue `podSetAssignments` matching `wl_spec['podSets']`.

    Returns `(pod_set_assignments, topology_assignment_by_pod_set)`; the second value holds only the
    assignments computed or scraped here, never those passed in through `override_tas_by_ps`.
    """
    nodes_by_name = {_meta_name(n): n for n in bundle.nodes if isinstance(n, dict) and _meta_name(n)}
    flavors_by_name = _docs_by_name(bundle, "ResourceFlavor")
    topologies_by_name = _docs_by_name(bundle, "Topology")

    covered_to_flavors: dict[str, list[str]] = {}
    all_cq_flavors: list[str] = []
    for rg in (cq_doc.get("spec") or {}).get("resourceGroups") or []:
        if not isinstance(rg, dict):
            continue
        flvs = [str(f["name"]) for f in (rg.get("flavors") or []) if isinstance(f, dict) and f.get("name")]
        all_cq_flavors.extend(fn for fn in flvs if fn not in all_cq_flavors)
        for covered in rg.get("coveredResources") or []:
            covered_to_flavors[str(covered)] = flvs

    def _flavor_fits_node(node_d: dict[str, Any] | None, flv_d: dict[str, Any] | None) -> bool:
        required = ((flv_d or {}).get("spec") or {}).get("nodeLabels") or {}
        if not node_d or not required:
            return True
        node_labels = (node_d.get("metadata") or {}).get("labels") or {}
        return all(str(node_labels.get(k)) == str(v) for k, v in required.items())

    scraped = [s for s in (scraped_psas or []) if isinstance(s, dict)]
    scraped_by_name = {str(s["name"]): s for s in scraped if s.get("name")}

    out_psas: list[dict[str, Any]] = []
    ta_by_ps: dict[str, dict[str, Any]] = {}
    cursor = 0
    for ps in wl_spec.get("podSets") or []:
        if not isinstance(ps, dict):
            continue
        ps_name = str(ps.get("name") or "main")
        cnt = max(1, int(ps.get("count") or 1))
        ps_placements = placements[cursor : cursor + cnt]
        cursor += cnt
        sample_node = nodes_by_name.get(ps_placements[0]) if ps_placements else None

        requests = _format_request_quantities(
            extract_pod_spec_resources(((ps.get("template") or {}).get("spec")) or {})
        )
        target_res = [r for r in requests if r in covered_to_flavors] or [
            r for r in requests if r != "ephemeral-storage"
        ]
        s_psa = scraped_by_name.get(ps_name) or (scraped[0] if len(scraped) == 1 else None)
        scraped_flavors = {
            str(res): str(flv)
            for res, flv in ((s_psa or {}).get("flavors") or {}).items()
            if str(flv) in flavors_by_name
        }

        flavors_map: dict[str, str] = {}
        resource_usage: dict[str, str] = {}
        tas_topology = ""
        for res in sorted(target_res):
            candidates = covered_to_flavors.get(res) or all_cq_flavors
            flavor = scraped_flavors.get(res, "")
            if not flavor or not _flavor_fits_node(sample_node, flavors_by_name.get(flavor)):
                flavor = next(
                    (c for c in candidates if _flavor_fits_node(sample_node, flavors_by_name.get(c))),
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
        has_topo_req = isinstance(topo_req, dict) and any(
            topo_req.get(k) is not None
            for k in ("required", "preferred", "unconstrained", "podSetSliceRequiredTopology")
        )
        assignment: dict[str, Any] | None = None
        from_override = computed_here = False
        if override_tas_by_ps and ps_name in override_tas_by_ps:
            assignment, from_override = copy.deepcopy(override_tas_by_ps[ps_name]), True
        elif tas_topology in topologies_by_name and ps_placements and has_topo_req:
            levels = [
                str(lv["nodeLabel"])
                for lv in ((topologies_by_name[tas_topology].get("spec") or {}).get("levels") or [])
                if isinstance(lv, dict) and lv.get("nodeLabel")
            ]
            assignment, computed_here = build_topology_assignment(ps_placements, levels, nodes_by_name), True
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
    return [placement for p in iwl.pods if (placement := str(p.placement or "").strip())]


def _t0_placement_hosts(iwl: InitialWorkloadPodGroup, nodes_by_name: dict[str, Any]) -> list[str]:
    """Distinct trace nodes hosting `iwl`, or `[]` unless every pod has a placement on a known node."""
    placements = [str(p.placement or "").strip() for p in iwl.pods]
    if not placements or any(p not in nodes_by_name for p in placements):
        return []
    return sorted(set(placements))


def _iter_pod_specs(parent_doc: dict[str, Any]) -> Iterator[dict[str, Any]]:
    """Yield every pod spec inside a Pod, Job, or JobSet manifest, creating missing levels."""
    kind = str(parent_doc.get("kind") or "")
    spec = parent_doc.setdefault("spec", {})
    if kind == "Pod":
        yield spec
    elif kind == "Job":
        yield spec.setdefault("template", {}).setdefault("spec", {})
    elif kind == "JobSet":
        for rj in spec.get("replicatedJobs") or []:
            if isinstance(rj, dict):
                job_spec = rj.setdefault("template", {}).setdefault("spec", {})
                yield job_spec.setdefault("template", {}).setdefault("spec", {})


def _pin_parent_manifest_to_hosts(parent_doc: dict[str, Any], hosts: Iterable[str]) -> None:
    """Constrain every pod of a worker bootstrap copy to `hosts` so t0 pods land on their trace nodes.

    One host uses `nodeSelector`; several use a required `nodeAffinity` term. Kueue's `ComparePodTemplate`
    ignores both fields, so the pinned worker copy still matches the management Workload's pod sets, and
    the management manifest stays unpinned so a failover can land on any worker.
    """
    clean_hosts = sorted({str(h).strip() for h in hosts if str(h).strip()})
    if not clean_hosts:
        return
    host_expr = {"key": HOSTNAME_LABEL, "operator": "In", "values": clean_hosts}
    for pod_spec in _iter_pod_specs(parent_doc):
        selector = pod_spec.get("nodeSelector") or {}
        if len(clean_hosts) == 1:
            pod_spec["nodeSelector"] = {HOSTNAME_LABEL: clean_hosts[0], **selector}
            continue
        if selector.get(HOSTNAME_LABEL):
            continue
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

    The API server names the projected volume `kube-api-access-<random>`; without copying it the worker
    Pod's spec differs from the management Workload's pod set and Kueue reports the pair out of sync.
    """
    m_spec = (mgr_pod_doc or {}).get("spec") if isinstance(mgr_pod_doc, dict) else None
    if not isinstance(m_spec, dict):
        return
    for sa_key in ("serviceAccountName", "serviceAccount", "automountServiceAccountToken"):
        if sa_key in m_spec and sa_key not in worker_spec:
            worker_spec[sa_key] = copy.deepcopy(m_spec[sa_key])
    if m_spec.get("volumes") and not worker_spec.get("volumes"):
        worker_spec["volumes"] = copy.deepcopy(m_spec["volumes"])
    for c_field in ("containers", "initContainers"):
        mgr_containers = {
            str(c["name"]): c for c in (m_spec.get(c_field) or []) if isinstance(c, dict) and c.get("name")
        }
        for w_c in worker_spec.get(c_field) or []:
            m_c = mgr_containers.get(str(w_c.get("name") or "")) if isinstance(w_c, dict) else None
            if m_c and m_c.get("volumeMounts") and not w_c.get("volumeMounts"):
                w_c["volumeMounts"] = copy.deepcopy(m_c["volumeMounts"])


# --------------------------------------------------------------------------------------------------
# Finite t0 Pod completion hold
# --------------------------------------------------------------------------------------------------


def _gate_worker_pod_complete_stage(w_mgr: ChamberManager) -> dict[str, Any]:
    """Gate a worker's `Stage/pod-complete` so no t0 Pod can complete during bootstrap; returns the original."""
    _st, raw = _checked_api_request(
        w_mgr,
        "GET",
        POD_COMPLETE_STAGE_PATH,
        context=f"GET Stage/pod-complete in worker chamber '{w_mgr.chamber_namespace}'",
    )
    if not raw:
        raise RuntimeError(f"Missing Stage/pod-complete in chamber '{w_mgr.chamber_namespace}'")
    live = json.loads(raw.decode("utf-8"))
    original: dict[str, Any] = {
        "apiVersion": live.get("apiVersion", "kwok.x-k8s.io/v1alpha1"),
        "kind": "Stage",
        "metadata": {"name": "pod-complete"},
        "spec": copy.deepcopy(live.get("spec") or {}),
    }
    gated = copy.deepcopy(original)
    match_exprs = gated["spec"].setdefault("selector", {}).setdefault("matchExpressions", [])
    hold_key = f'.metadata.annotations["{T0_BOOTSTRAP_HOLD_ANNOTATION}"]'
    if not any(isinstance(e, dict) and e.get("key") == hold_key for e in match_exprs):
        match_exprs.append({"key": hold_key, "operator": "Exists"})
    w_mgr.ssa_apply_doc(gated)
    return original


def restore_pod_complete_stages(federation: MultiKueueFederation, t0_state: FederationT0State) -> None:
    """Restore the original `Stage/pod-complete` on every gated worker (no-op once restored)."""
    saved = [(federation.workers[w], doc) for w, doc in t0_state.saved_stages_by_worker.items() if doc]
    _run_parallel(lambda item: item[0].ssa_apply_doc(item[1]), saved)
    t0_state.saved_stages_by_worker.clear()


def _release_held_pod(c_mgr: ChamberManager, namespace: str, pod_name: str) -> None:
    """Drop the bootstrap hold from one finite t0 Pod; the update also makes KWOK re-evaluate its stages."""
    body = {"metadata": {"annotations": {LONG_RUNNING_ANNOTATION: None, T0_RELEASED_ANNOTATION: "true"}}}
    _checked_api_request(
        c_mgr,
        "PATCH",
        f"/api/v1/namespaces/{namespace}/pods/{pod_name}",
        body=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/merge-patch+json"},
        ignore_not_found=True,
        context=f"Release t0 completion hold on Pod '{namespace}/{pod_name}'",
    )


def release_t0_pod_completion_hold(federation: MultiKueueFederation, t0_state: FederationT0State) -> None:
    """Restore `Stage/pod-complete` and start the completion countdown of every held finite t0 Pod."""
    if t0_state.saved_stages_by_worker:
        restore_pod_complete_stages(federation, t0_state)
        # Allow kwok-controller's Stage informer to observe the restored Stage before touching Pods.
        time.sleep(0.25)
    held = [
        (federation.workers[w_name], ns, pod_name)
        for w_name, pod_keys in t0_state.held_pods_by_worker.items()
        for ns, pod_name in pod_keys
    ]
    _run_parallel(lambda item: _release_held_pod(*item), held)


# --------------------------------------------------------------------------------------------------
# Worker-local t0 state
# --------------------------------------------------------------------------------------------------


def _bootstrap_worker_local_initial_state(
    w_mgr: ChamberManager,
    wb: MultiKueueWorkerBundle,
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
        w_mgr.apply_pre_admitted_workloads_parallel(_stamp_initial_workloads_for_bootstrap(local_iwls))
        for iwl in local_iwls:
            wl_name = _meta_name(iwl.workload_manifest) or iwl.workload_name
            if wl_name and _iwl_is_finite(iwl):
                finite_keys.append((iwl.namespace, wl_name))

    held_pods: list[tuple[str, str]] = []
    pod_docs: list[dict[str, Any]] = []
    pod_keys: list[tuple[str, str]] = []
    for pod in [p for iwl in local_iwls for p in iwl.pods] + list(bundle.initial_pods or []):
        doc = copy.deepcopy(pod.manifest)
        name = _meta_name(doc) or pod.name
        if name and not pod.is_infinite:
            doc.setdefault("metadata", {}).setdefault("annotations", {})[LONG_RUNNING_ANNOTATION] = "true"
            held_pods.append((pod.namespace, name))
        pod_docs.append(doc)
        pod_keys.append((pod.namespace, name))
    if pod_docs:
        w_mgr.apply_manifests_parallel(pod_docs, max_workers=16)
        w_mgr.wait_for_pods_running(pod_keys)

    if bundle.initial_deployments:
        _bootstrap_initial_deployments(w_mgr, bundle.initial_deployments)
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
        return _iwl_is_finite(self.link.source_iwl)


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
    elif not spec.get("managedBy"):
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
        replay_annotations = {
            k: v
            for k, v in ((pod_doc.get("metadata") or {}).get("annotations") or {}).items()
            if str(k).startswith(ANNOTATION_PREFIX)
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
    labels.pop(PREBUILT_WORKLOAD_KEY, None)
    if m_iwl.local_queue_name and not labels.get(QUEUE_NAME_LABEL):
        labels[QUEUE_NAME_LABEL] = m_iwl.local_queue_name
    meta["labels"] = labels
    doc["kind"] = str(doc.get("kind") or m_iwl.owner_kind or "Job")
    _prepare_t0_parent(doc, doc["kind"], on_management=True)
    return doc


def _build_worker_t0_parent(item: _T0Link) -> dict[str, Any]:
    """Return the worker copy of a t0 parent, labelled so worker Kueue adopts the prebuilt Workload."""
    w_iwl = item.link.worker_iwl
    doc = copy.deepcopy(w_iwl.raw_parent_manifest if (w_iwl and w_iwl.raw_parent_manifest) else item.mgr_parent)
    meta = doc.setdefault("metadata", {})
    labels = dict(meta.get("labels") or {})
    labels[MULTIKUEUE_ORIGIN_LABEL] = item.link.origin
    labels[PREBUILT_WORKLOAD_KEY] = item.workload_name
    if w_iwl and w_iwl.local_queue_name and not labels.get(QUEUE_NAME_LABEL):
        labels[QUEUE_NAME_LABEL] = w_iwl.local_queue_name
    meta["labels"] = labels
    meta["annotations"] = {**(meta.get("annotations") or {}), PREBUILT_WORKLOAD_KEY: item.workload_name}
    _prepare_t0_parent(doc, item.kind, on_management=False)
    if item.kind == "Pod":
        _sync_pod_service_account_mounts(doc["spec"], item.mgr_pod)
    return doc


def _find_owner_workload(
    workloads: list[dict[str, Any]],
    owner_kind: str,
    owner_name: str,
) -> dict[str, Any] | None:
    """Find the Workload owned by `owner_kind/owner_name` (ownerReferences first, then Kueue's naming scheme)."""
    for wl in workloads:
        for ref in (wl.get("metadata") or {}).get("ownerReferences") or []:
            if isinstance(ref, dict) and ref.get("kind") == owner_kind and ref.get("name") == owner_name:
                return wl
    return next((wl for wl in workloads if _workload_name_matches_owner(_meta_name(wl), owner_kind, owner_name)), None)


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
        workloads = _list_by_namespace(mgr, KUEUE_API + "/namespaces/{ns}/workloads", (it.namespace for it in items))
        pending = [it for it in items if not it.mgr_workload]
        for it in pending:
            it.mgr_workload = _find_owner_workload(workloads.get(it.namespace, []), it.kind, it.name) or {}
        pending = [it for it in pending if not it.mgr_workload]
        if not pending:
            return
        if time.monotonic() >= deadline:
            missing = [f"{it.namespace}/{it.name}" for it in pending]
            raise RuntimeError(f"Timed out waiting for management t0 Workloads to be created: {missing}")
        time.sleep(0.15)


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
    expected_pods = [max(1, len(it.link.source_iwl.pods)) for it in items]
    adopted: set[int] = set()
    pods_by_item: dict[int, list[dict[str, Any]]] = {}
    deadline = time.monotonic() + timeout_sec
    while True:
        workloads = _list_by_namespace(w_mgr, KUEUE_API + "/namespaces/{ns}/workloads", namespaces)
        for pos, it in enumerate(items):
            if pos in adopted:
                continue
            wl = next((w for w in workloads.get(it.namespace, []) if _meta_name(w) == it.workload_name), None)
            if wl and any(
                isinstance(ref, dict) and ref.get("kind") == it.kind and ref.get("name") == it.worker_parent_name
                for ref in (wl.get("metadata") or {}).get("ownerReferences") or []
            ):
                adopted.add(pos)
        if len(adopted) == len(items):
            pod_metas = {
                ns: [pod.get("metadata") or {} for pod in pods]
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


def _bootstrap_worker_t0_links(
    w_mgr: ChamberManager,
    wb: MultiKueueWorkerBundle,
    items: list[_T0Link],
    *,
    ref_epoch: float,
    timeout_sec: float,
) -> list[tuple[str, str]]:
    """Create one worker's prebuilt Workloads and parent objects, wait for their Pods, and backdate admission.

    Returns the Pods of finite workloads, which stay held until replay t0.
    """
    bundle = wb.bundle
    cqs = _docs_by_name(bundle, "ClusterQueue")
    nodes_by_name = {_meta_name(n): n for n in bundle.nodes if isinstance(n, dict) and _meta_name(n)}

    workload_pairs: list[tuple[dict[str, Any], dict[str, Any]]] = []
    final_statuses: list[tuple[_T0Link, dict[str, Any]]] = []
    parent_docs: list[dict[str, Any]] = []
    for it in items:
        w_iwl = it.link.worker_iwl
        src_iwl = it.link.source_iwl
        cq_name = (w_iwl.cluster_queue_name if w_iwl else "") or next(
            iter(cqs), it.link.manager_iwl.cluster_queue_name
        )
        wl_spec = copy.deepcopy(it.mgr_workload.get("spec") or {})
        psas, it.topology_assignments = _build_pod_set_assignments(
            wl_spec=wl_spec,
            cq_doc=cqs.get(cq_name) or next(iter(cqs.values()), {}),
            bundle=bundle,
            placements=_pod_placements(src_iwl),
            scraped_psas=src_iwl.scraped_pod_set_assignments,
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
        workload_pairs.append((workload_doc, _pre_admitted_status(cq_name, psas, _rfc3339(ref_epoch), "worker")))
        final_statuses.append(
            (it, _pre_admitted_status(cq_name, psas, _rfc3339(ref_epoch - it.age_offset_sec), "worker"))
        )

        parent = _build_worker_t0_parent(it)
        it.worker_parent_name = _meta_name(parent) or it.name
        # Pin non-TAS pods onto their trace nodes so unpinned pods cannot take the nodes of pinned ones;
        # TAS pods are already placed through the Workload's topologyAssignment.
        if not (src_iwl.is_tas or it.topology_assignments):
            hosts = _t0_placement_hosts(src_iwl, nodes_by_name)
            if hosts:
                _pin_parent_manifest_to_hosts(parent, hosts)
            else:
                print(
                    f"    WARNING: t0 workload '{it.namespace}/{it.worker_parent_name}' on worker "
                    f"'{wb.cluster_name}' has pods without a known node placement; leaving it unpinned.",
                    file=sys.stderr,
                    flush=True,
                )
        parent_docs.append(parent)

    w_mgr.apply_pre_admitted_workloads_parallel(workload_pairs)
    if any(it.kind == "Pod" for it in items):
        # Let worker Kueue's Workload informer observe prebuilt Workloads before creating standalone Pods.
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
        if str((meta.get("annotations") or {}).get(INFINITE_DURATION_ANNOTATION) or "").lower() != "true"
    ]

    # Backdate worker admission seniority once the Pods are running.
    for it, status in final_statuses:
        w_mgr.ssa_apply_workload_status(name=it.workload_name, namespace=it.namespace, status_body=status)
    return held_pods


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
    cqs = _docs_by_name(mk_bundle.management, "ClusterQueue")
    final_statuses: list[tuple[_T0Link, dict[str, Any]]] = []
    for it in items:
        m_iwl = it.link.manager_iwl
        worker = it.link.worker_cluster_name
        cq_doc = cqs.get(m_iwl.cluster_queue_name) or next(iter(cqs.values()), {})
        psas, _ = _build_pod_set_assignments(
            wl_spec=it.mgr_workload.get("spec") or {},
            cq_doc=cq_doc,
            bundle=mk_bundle.management,
            placements=[],
            scraped_psas=m_iwl.scraped_pod_set_assignments,
            delayed_topology_ready=True,
            override_tas_by_ps=it.topology_assignments,
        )
        checks = _cq_admission_checks(cq_doc, mk_bundle.topology.admission_check_name)
        now_status, final_status = (
            _dispatched_status(worker, checks, m_iwl.cluster_queue_name, psas, _rfc3339(epoch))
            for epoch in (ref_epoch, ref_epoch - it.age_offset_sec)
        )
        # Kueue's webhook requires clusterName to appear in the previous nominatedClusterNames, while the
        # WorkloadStatus CEL rule makes clusterName and a non-empty nominatedClusterNames exclusive. Under
        # SSA with fieldManager=kueue-admission, omitting nominatedClusterNames from the second apply
        # deletes it and leaves the whole status owned by kueue-admission, as after a real dispatch.
        for status in ({"nominatedClusterNames": [worker]}, now_status):
            mgr.ssa_apply_workload_status(name=it.workload_name, namespace=it.namespace, status_body=status)
        final_statuses.append((it, final_status))

    for it in items:
        if it.kind == "Pod":
            continue  # Standalone Pods stay gated on management; MultiKueue runs them on the worker only.
        path = _delete_rest_path("", it.kind, it.namespace, it.name)
        _checked_api_request(
            mgr,
            "PATCH",
            path,
            body=json.dumps({"spec": {"suspend": False}}).encode("utf-8"),
            headers={"Content-Type": "application/merge-patch+json"},
            context=f"Unsuspend management t0 parent '{path}'",
        )
    for it, status in final_statuses:
        mgr.ssa_apply_workload_status(name=it.workload_name, namespace=it.namespace, status_body=status)


def _bootstrap_multikueue_initial_workloads(
    federation: MultiKueueFederation,
    mk_bundle: MultiKueueScenarioBundle,
    *,
    timeout_sec: float = 60.0,
) -> tuple[set[tuple[str, str]], dict[str, list[tuple[str, str]]]]:
    """Recreate the t0 MultiKueue workloads that were already running on a worker.

    Each workload ends up as on a live federation: a management parent and Workload admitted through the
    MultiKueue AdmissionCheck with `clusterName` set, plus a worker Workload (same name and spec) owned by
    the worker parent whose Pods are running. Returns `(finite_management_workload_keys, held_pods_by_worker)`.
    """
    links = mk_bundle.initial_links
    if not links:
        return set(), {}
    print(
        f"==> Bootstrapping {len(links)} paired t0 MultiKueue workload(s) consistently across "
        f"management + worker chambers before queue activation...",
        flush=True,
    )
    mgr = federation.manager

    # Step 1: create suspended management parents so management Kueue builds the exact Workload specs.
    items: list[_T0Link] = []
    for idx, link in enumerate(links):
        parent = _build_mgr_t0_parent(link.manager_iwl)
        age = max(0.0, float(link.source_iwl.original_age_sec or link.manager_iwl.original_age_sec or 0.0))
        if age == 0.0 and len(links) > 1:
            age = float(len(links) - idx)  # Keep trace order as admission seniority when ages are unknown.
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
    if pod_items:
        mgr_pods = _list_by_namespace(mgr, "/api/v1/namespaces/{ns}/pods", (it.namespace for it in pod_items))
        for it in pod_items:
            it.mgr_pod = next((p for p in mgr_pods.get(it.namespace, []) if _meta_name(p) == it.name), None)

    # Step 2: per worker, create the prebuilt Workloads and parents and wait for their Pods.
    ref_epoch = time.time()
    items_by_worker: dict[str, list[_T0Link]] = {}
    for it in items:
        items_by_worker.setdefault(it.link.worker_cluster_name, []).append(it)
    worker_names = list(items_by_worker)
    held_lists = _run_parallel(
        lambda w_name: _bootstrap_worker_t0_links(
            federation.workers[w_name],
            mk_bundle.workers[w_name],
            items_by_worker[w_name],
            ref_epoch=ref_epoch,
            timeout_sec=timeout_sec,
        ),
        worker_names,
    )

    # Step 3: admit the management Workloads on their worker and unsuspend the management parents.
    _admit_mgr_t0_links(mgr, mk_bundle, items, ref_epoch=ref_epoch)

    print(f"    -> Synchronized {len(links)} paired t0 workload(s) across manager and workers.", flush=True)
    finite_mgr_keys = {(it.namespace, it.workload_name) for it in items if it.is_finite}
    return finite_mgr_keys, {w: held for w, held in zip(worker_names, held_lists) if held}


# --------------------------------------------------------------------------------------------------
# Federation setup
# --------------------------------------------------------------------------------------------------


def _clear_manager_multikueue_crs(mgr: ChamberManager) -> None:
    """Remove leftover MultiKueue CRs and kubeconfig Secrets when reusing a management chamber."""
    for res in ("admissionchecks", "multikueueconfigs", "multikueueclusters"):
        mgr.kwok_kubectl(["delete", res, "--all", "--ignore-not-found"], check=False)
    for secret in mgr.list_items("/api/v1/namespaces/kueue-system/secrets") or []:
        meta = secret.get("metadata") or {}
        name = str(meta.get("name") or "")
        part_of = (meta.get("labels") or {}).get("app.kubernetes.io/part-of")
        if (
            part_of in ("kueue-optimizer-multikueue", "kueue-optimizer-testrunner")
            or name.startswith("multikueue-")
            or name.endswith("-kubeconfig")
        ):
            mgr.api_delete(f"/api/v1/namespaces/kueue-system/secrets/{name}", ignore_not_found=True)


def _init_chamber(chamber_mgr: ChamberManager, bundle: ScenarioBundle, *, is_manager: bool, timeout_sec: float) -> None:
    chamber_mgr.ensure_kwok_connection()
    crds = REQUIRED_KWOK_CRDS + MULTIKUEUE_CRDS if is_manager else REQUIRED_KWOK_CRDS
    chamber_mgr.wait_for_crds(required_crds=crds, timeout_sec=timeout_sec)
    chamber_mgr.apply_kwok_stages()
    chamber_mgr.ensure_kueue_webhook_namespace_exclusions(excluded_namespaces=(bundle.infra_pods_namespace,))
    chamber_mgr.sync_kueue_configuration_to_kwok_apiserver()
    for ns in bundle.workload_namespaces:
        chamber_mgr.workload_namespace = ns
        chamber_mgr.clear_workload_namespace(delete_sample_cq=True)
    chamber_mgr.workload_namespace = bundle.primary_workload_namespace
    if is_manager:
        _clear_manager_multikueue_crs(chamber_mgr)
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

    def _missing(resource: str, wanted: set[Any]) -> list[str]:
        active: set[Any] = set()
        for obj in mgr.list_items(f"{KUEUE_API}/{resource}") or []:
            if has_true_condition(obj, "Active"):
                meta = obj.get("metadata") or {}
                name = str(meta.get("name") or "")
                active.add((str(meta.get("namespace") or "default"), name) if resource == "localqueues" else name)
        return sorted("/".join(key) if isinstance(key, tuple) else key for key in wanted - active)

    deadline = time.monotonic() + timeout_sec
    while True:
        missing = {res: gone for res, wanted in expected.items() if wanted and (gone := _missing(res, wanted))}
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
) -> FederationT0State:
    """Initialize all 1+N chambers, bootstrap t0 state, wire Secrets and MultiKueue CRs, and wait until Active."""
    mgr = federation.manager
    mgr_b = mk_bundle.management
    workers = mk_bundle.worker_order
    state = FederationT0State(
        finite_workload_keys={key: set() for key, _bundle in mk_bundle.cluster_bundles()},
        held_pods_by_worker={w: [] for w in workers},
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
        ),
        mk_bundle.cluster_bundles(),
    )

    try:
        # Gate Stage/pod-complete on every worker hosting finite t0 Pods BEFORE any Pod is created, so the
        # countdowns start at replay t0 instead of ticking down during queue and scraper startup.
        finite_t0_workers = sorted(
            {
                w
                for w in workers
                if any(not p.is_infinite for p in mk_bundle.workers[w].bundle.initial_pods)
                or any(_iwl_is_finite(iwl) for iwl in mk_bundle.workers[w].local_initial_workloads)
            }
            | {link.worker_cluster_name for link in mk_bundle.initial_links if _iwl_is_finite(link.source_iwl)}
        )
        if finite_t0_workers:
            saved = _run_parallel(lambda w: _gate_worker_pod_complete_stage(federation.workers[w]), finite_t0_workers)
            state.saved_stages_by_worker = dict(zip(finite_t0_workers, saved))
            time.sleep(0.15)

        # Worker prerequisites and worker-local t0 state, before any queue is active.
        local_results = _run_parallel(
            lambda w: _bootstrap_worker_local_initial_state(federation.workers[w], mk_bundle.workers[w]), workers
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

        finite_mgr_keys, mk_held_pods = _bootstrap_multikueue_initial_workloads(
            federation, mk_bundle, timeout_sec=timeout_sec
        )
        state.finite_workload_keys[MANAGEMENT_CLUSTER_KEY].update(finite_mgr_keys)
        for w, held_pods in mk_held_pods.items():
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
        cluster_docs = _docs_of_kind(mgr_b, "MultiKueueCluster")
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
        # Never leave a worker with a gated Stage/pod-complete behind a failed setup.
        try:
            restore_pod_complete_stages(federation, state)
        except Exception as restore_exc:
            print(f"WARNING: could not restore Stage/pod-complete: {restore_exc}", file=sys.stderr, flush=True)
        raise

    print(
        f"==> MultiKueue federation active ({len(expected_clusters)} worker(s), "
        f"{len(expected_acs)} AdmissionCheck(s), {len(expected_cqs)} ClusterQueue(s)).",
        flush=True,
    )
    return state
