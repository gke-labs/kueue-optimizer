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

"""Multi-cluster MultiKueue scenario bootstrap, synchronized replay loop, and metrics reporting."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import copy
from dataclasses import replace as dc_replace
from datetime import datetime, timezone
import heapq
import json
import os
from pathlib import Path
import signal
import subprocess
import time
from typing import Any

from chamber.constants import (
    CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS,
    DEFAULT_CHAMBER_NAMESPACE,
    DEFAULT_FAIR_SHARING_PREEMPTION_STRATEGIES,
    DEFAULT_FALLBACK_EXEC_SEC,
    DEFAULT_INFRA_PODS_NAMESPACE,
    DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX,
    MULTIKUEUE_CRDS,
    REQUIRED_KWOK_CRDS,
    ROOT_DIR,
    validate_dns_label,
)
from chamber.cli import resolve_fair_sharing_arg
from chamber.lifecycle import ChamberManager, ClusterStatusSnapshot, query_cluster_status
from chamber.manifests import (
    AdmissionFairSharingConfig,
    KueueScenarioConfiguration,
    MultiKueueConfigSettings,
    WaitForPodsReadyConfig,
    build_multikueue_kubeconfig_secret_manifest,
    format_go_duration_seconds,
    parse_fair_sharing_strategies,
    parse_feature_gates_arg,
    reconcile_wait_for_pods_ready_feature_gates,
    resolve_admission_fair_sharing_config,
    resolve_multikueue_config,
    resolve_wait_for_pods_ready_config,
)
from chamber.multikueue import (
    MultiKueueFederation,
    MultiKueueStatusSnapshot,
    create_multikueue_federation,
    extract_worker_external_kubeconfig,
    managed_multikueue_chambers,
    query_multikueue_status,
)
from chamber.parsers import (
    format_duration_hms,
    multiply_k8s_quantity_exact,
    parse_duration_seconds,
    parse_k8s_quantity,
)
from chamber.scenario import build_topology_assignment
from chamber.yaml_utils import docs_to_pretty_yaml
from metrics.multikueue import (
    WorkerTarget,
    collect_multikueue_metrics,
    compute_multikueue_report,
    print_multikueue_report,
)
from metrics.saturation import load_or_fetch_cluster_snapshot
from runner.loader import (
    DEFAULT_INFINITE_POD_DURATION_SEC,
    InitialWorkloadPodGroup,
    ScenarioBundle,
    ScheduledInfraEvent,
    ScheduledWorkflowDeletion,
    ScheduledWorkflowItem,
    ScheduledWorkflowUpdate,
)
from runner.multikueue_loader import (
    InitialMultiKueueWorkloadLink,
    MultiKueueScenarioBundle,
    load_multikueue_scenario_bundle,
)
from runner.replay import (
    ReplayResult,
    _bootstrap_initial_deployments,
    _checked_api_request,
    _delete_rest_path,
    _execute_scheduled_infra_event,
    _extract_cq_flavors_and_cohort,
    _pod_belongs_to_workflow,
    _stamp_initial_workloads_for_bootstrap,
    _workload_name_matches_owner,
)


def _resolve_chamber_config_kwargs(
    sc_cfg: KueueScenarioConfiguration | None,
    args: Any,
    *,
    is_manager: bool,
    speedup: float,
    max_run_seconds: float | None,
    default_fair_sharing: bool,
    fair_sharing_strategies: tuple[str, ...],
    cli_wfpr_cfg: WaitForPodsReadyConfig | None,
    cli_afs_cfg: AdmissionFairSharingConfig | None,
    cli_mk_cfg: MultiKueueConfigSettings | None,
    cli_feature_gates: dict[str, bool],
) -> dict[str, Any]:
    """Compute ChamberManager configuration kwargs for either the manager or one worker chamber."""
    has_cli_fs = getattr(args, "fair_sharing", None) is not None
    if has_cli_fs:
        fs_enabled = default_fair_sharing
    elif sc_cfg is not None:
        fs_enabled = sc_cfg.fair_sharing_enabled
    else:
        fs_enabled = True

    if getattr(args, "fair_sharing_strategies", None) is not None:
        eff_strategies = fair_sharing_strategies
    elif sc_cfg is not None:
        eff_strategies = sc_cfg.fair_sharing_strategies
    else:
        eff_strategies = DEFAULT_FAIR_SHARING_PREEMPTION_STRATEGIES

    # Per-chamber AdmissionFairSharing: explicit CLI overrides > scenario Configuration > disabled.
    has_cli_afs = any(
        getattr(args, attr, None) is not None
        for attr in ("admission_fair_sharing", "afs_usage_half_life", "afs_sampling_interval", "afs_resource_weights")
    )
    if has_cli_afs:
        eff_afs = cli_afs_cfg
    elif sc_cfg is not None and sc_cfg.afs_raw is not None:
        eff_afs = resolve_admission_fair_sharing_config(
            scenario_afs=sc_cfg.afs_raw,
            speedup=speedup,
            max_run_seconds=max_run_seconds,
        )
    else:
        eff_afs = None

    # Per-chamber WaitForPodsReady: explicit CLI overrides > scenario Configuration > Kueue default.
    has_cli_wfpr = any(
        getattr(args, attr, None) is not None
        for attr in (
            "wait_for_pods_ready",
            "wait_for_pods_ready_timeout",
            "wait_for_pods_ready_recovery_timeout",
            "wait_for_pods_ready_unscheduled_timeout",
            "wait_for_pods_ready_block_admission",
            "wait_for_pods_ready_requeue_timestamp",
            "wait_for_pods_ready_backoff_limit",
            "wait_for_pods_ready_backoff_base",
            "wait_for_pods_ready_backoff_max",
        )
    )
    sc_wfpr = sc_cfg.wfpr_raw if sc_cfg is not None else None
    sc_wfpr_req = (sc_wfpr.get("requeuingStrategy") or {}) if isinstance(sc_wfpr, dict) else {}
    if has_cli_wfpr or sc_wfpr is not None:
        eff_wfpr_enabled = (
            args.wait_for_pods_ready
            if getattr(args, "wait_for_pods_ready", None) is not None
            else (True if sc_wfpr is not None else None)
        )
        eff_wfpr = resolve_wait_for_pods_ready_config(
            enabled=eff_wfpr_enabled,
            raw_timeout=(
                args.wait_for_pods_ready_timeout
                if getattr(args, "wait_for_pods_ready_timeout", None) is not None
                else (sc_wfpr.get("timeout") if sc_wfpr else None)
            ),
            raw_recovery_timeout=(
                args.wait_for_pods_ready_recovery_timeout
                if getattr(args, "wait_for_pods_ready_recovery_timeout", None) is not None
                else (sc_wfpr.get("recoveryTimeout") if sc_wfpr else None)
            ),
            raw_unscheduled_timeout=(
                args.wait_for_pods_ready_unscheduled_timeout
                if getattr(args, "wait_for_pods_ready_unscheduled_timeout", None) is not None
                else (sc_wfpr.get("unscheduledTimeout") if sc_wfpr else None)
            ),
            block_admission=(
                args.wait_for_pods_ready_block_admission
                if getattr(args, "wait_for_pods_ready_block_admission", None) is not None
                else (sc_wfpr.get("blockAdmission") if sc_wfpr else None)
            ),
            requeuing_timestamp=(
                args.wait_for_pods_ready_requeue_timestamp
                if getattr(args, "wait_for_pods_ready_requeue_timestamp", None) is not None
                else sc_wfpr_req.get("timestamp")
            ),
            backoff_limit_count=(
                args.wait_for_pods_ready_backoff_limit
                if getattr(args, "wait_for_pods_ready_backoff_limit", None) is not None
                else sc_wfpr_req.get("backoffLimitCount")
            ),
            raw_backoff_base=(
                args.wait_for_pods_ready_backoff_base
                if getattr(args, "wait_for_pods_ready_backoff_base", None) is not None
                else sc_wfpr_req.get("backoffBaseSeconds")
            ),
            raw_backoff_max=(
                args.wait_for_pods_ready_backoff_max
                if getattr(args, "wait_for_pods_ready_backoff_max", None) is not None
                else sc_wfpr_req.get("backoffMaxSeconds")
            ),
            speedup=speedup,
            max_run_seconds=max_run_seconds,
            min_wall_timeout=getattr(args, "wait_for_pods_ready_min_timeout", "2s"),
            cap_to_duration=getattr(args, "wait_for_pods_ready_cap_to_duration", True),
        )
    else:
        eff_wfpr = cli_wfpr_cfg

    merged_fg: dict[str, bool] = {}
    if sc_cfg is not None:
        merged_fg.update(sc_cfg.raw_feature_gates or sc_cfg.feature_gates)
    merged_fg.update(cli_feature_gates)
    eff_wfpr, merged_fg = reconcile_wait_for_pods_ready_feature_gates(
        eff_wfpr,
        merged_fg,
        cli_wfpr_override=getattr(args, "wait_for_pods_ready", None),
        cli_feature_gates=cli_feature_gates,
    )

    eff_mk_cfg: MultiKueueConfigSettings | None = None
    if is_manager:
        sc_mk = sc_cfg.multikueue_raw if sc_cfg is not None else None
        cli_wlt = getattr(args, "worker_lost_timeout", None)
        cli_gci = getattr(args, "multikueue_gc_interval", None)
        if sc_mk is not None or cli_wlt is not None or cli_gci is not None:
            eff_mk_cfg = resolve_multikueue_config(
                scenario_multikueue=sc_mk,
                raw_worker_lost_timeout=cli_wlt,
                raw_gc_interval=cli_gci,
                speedup=speedup,
            )
        else:
            eff_mk_cfg = cli_mk_cfg

    return {
        "enable_fair_sharing": fs_enabled,
        "fair_sharing_strategies": eff_strategies,
        "admission_fair_sharing": eff_afs,
        "wait_for_pods_ready": eff_wfpr,
        "multi_kueue_config": eff_mk_cfg,
        "kueue_feature_gates": merged_fg,
        "kueue_resources_config": sc_cfg.resources_block if sc_cfg is not None else None,
        "manage_jobs_without_queue_name": sc_cfg.manage_jobs_without_queue_name if sc_cfg is not None else None,
        "kueue_integrations_frameworks": CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS,
    }


def _extract_node_placements_and_labels(
    iwl: InitialWorkloadPodGroup,
    nodes_by_name: dict[str, dict[str, Any]],
) -> tuple[list[str], str]:
    """Return `(placements, single_hostname_if_unique)` for pinning t0 worker pods when appropriate."""
    placements = [str(p.placement or "").strip() for p in iwl.pods if str(p.placement or "").strip()]
    uniq = sorted({p for p in placements if p in nodes_by_name})
    if len(uniq) == 1 and len(placements) == len(iwl.pods):
        return placements, uniq[0]
    return placements, ""


def _build_psas_from_workload_spec(
    *,
    wl_spec: dict[str, Any],
    cq_doc: dict[str, Any],
    bundle: ScenarioBundle,
    placements: list[str],
    scraped_psas: list[dict[str, Any]] | None = None,
    delayed_topology_ready: bool = False,
    override_tas_by_ps: dict[str, dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Build valid Kueue `podSetAssignments` matching `wl_spec['podSets']`."""
    nodes_by_name = {
        str((n.get("metadata") or {}).get("name") or ""): n
        for n in bundle.nodes
        if isinstance(n, dict) and (n.get("metadata") or {}).get("name")
    }
    flavors_by_name: dict[str, dict[str, Any]] = {}
    topologies_by_name: dict[str, dict[str, Any]] = {}
    for doc in bundle.prereq_and_queue_docs:
        if doc.get("kind") == "ResourceFlavor":
            fn = str((doc.get("metadata") or {}).get("name") or "")
            if fn:
                flavors_by_name[fn] = doc
        elif doc.get("kind") == "Topology":
            tn = str((doc.get("metadata") or {}).get("name") or "")
            if tn:
                topologies_by_name[tn] = doc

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

    def _matches_node(node_d: dict[str, Any] | None, flv_d: dict[str, Any] | None) -> bool:
        if not node_d or not flv_d:
            return True
        req_lbls = ((flv_d.get("spec") or {}).get("nodeLabels")) or {}
        if not req_lbls:
            return True
        n_lbls = ((node_d.get("metadata") or {}).get("labels")) or {}
        return all(str(n_lbls.get(k)) == str(v) for k, v in req_lbls.items())

    scraped_by_name = {
        str(s.get("name") or ""): s for s in (scraped_psas or []) if isinstance(s, dict) and s.get("name")
    }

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

        tpl_spec = ((ps.get("template") or {}).get("spec")) or {}
        from chamber.scenario import extract_pod_spec_resources

        parsed_reqs = extract_pod_spec_resources(tpl_spec)
        raw_reqs: dict[str, str] = {}
        for rk, val in parsed_reqs.items():
            if rk == "cpu":
                mcpu = int(round(val * 1000))
                raw_reqs[rk] = str(mcpu // 1000) if mcpu % 1000 == 0 else f"{mcpu}m"
            elif rk == "memory":
                gib = val
                raw_reqs[rk] = f"{int(round(gib))}Gi" if abs(gib - round(gib)) < 1e-6 else f"{int(round(gib * 1024))}Mi"
            else:
                raw_reqs[rk] = str(int(round(val)))
        if not raw_reqs:
            raw_reqs = {"cpu": "1", "memory": "1Gi"}

        target_res = [rk for rk in raw_reqs if rk in covered_to_flavors] or [
            rk for rk in raw_reqs if rk != "ephemeral-storage"
        ]
        s_psa = scraped_by_name.get(ps_name) or (scraped_psas[0] if len(scraped_psas or []) == 1 else None)
        s_flvs = {
            str(rk): str(fn)
            for rk, fn in ((s_psa or {}).get("flavors") or {}).items()
            if str(fn) in flavors_by_name
        }

        flavors_map: dict[str, str] = {}
        resource_usage: dict[str, str] = {}
        tas_topo_name = ""
        for rk in sorted(target_res):
            cands = covered_to_flavors.get(rk) or all_cq_flavors
            flv_name = ""
            if rk in s_flvs and _matches_node(sample_node, flavors_by_name.get(s_flvs[rk])):
                flv_name = s_flvs[rk]
            else:
                for cand_fn in cands:
                    if _matches_node(sample_node, flavors_by_name.get(cand_fn)):
                        flv_name = cand_fn
                        break
                if not flv_name:
                    flv_name = cands[0] if cands else "default-flavor"
            flavors_map[rk] = flv_name
            resource_usage[rk] = multiply_k8s_quantity_exact(raw_reqs.get(rk, "0"), cnt, rk)
            t_ref = str((((flavors_by_name.get(flv_name) or {}).get("spec") or {}).get("topologyName")) or "")
            if t_ref and not tas_topo_name:
                tas_topo_name = t_ref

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
        if override_tas_by_ps and ps_name in override_tas_by_ps:
            psa["topologyAssignment"] = copy.deepcopy(override_tas_by_ps[ps_name])
            if delayed_topology_ready:
                psa["delayedTopologyRequest"] = "Ready"
        elif tas_topo_name and tas_topo_name in topologies_by_name and ps_placements and has_topo_req:
            topo_doc = topologies_by_name[tas_topo_name]
            topo_levels = [
                str(lv.get("nodeLabel") or "")
                for lv in ((topo_doc.get("spec") or {}).get("levels") or [])
                if isinstance(lv, dict) and lv.get("nodeLabel")
            ]
            ta = build_topology_assignment(ps_placements, topo_levels, nodes_by_name)
            if ta is not None:
                psa["topologyAssignment"] = ta
                ta_by_ps[ps_name] = ta
                if delayed_topology_ready:
                    psa["delayedTopologyRequest"] = "Ready"
        elif s_psa and isinstance(s_psa.get("topologyAssignment"), dict) and has_topo_req:
            psa["topologyAssignment"] = copy.deepcopy(s_psa["topologyAssignment"])
            ta_by_ps[ps_name] = psa["topologyAssignment"]
            if delayed_topology_ready:
                psa["delayedTopologyRequest"] = "Ready"
        elif delayed_topology_ready and has_topo_req:
            psa["delayedTopologyRequest"] = "Ready"

        out_psas.append(psa)
    return out_psas, ta_by_ps


def _pin_parent_manifest_node_selector(parent_doc: dict[str, Any], hostname: str) -> None:
    """Pin pod templates on worker bootstrap copy via nodeSelector (ignored by ComparePodTemplate)."""
    if not hostname:
        return
    kind = str(parent_doc.get("kind") or "")
    spec = parent_doc.setdefault("spec", {})

    def _pin_tpl(tpl: dict[str, Any]) -> None:
        if not isinstance(tpl, dict):
            return
        ps = tpl.setdefault("spec", {})
        ns_sel = dict(ps.get("nodeSelector") or {})
        ns_sel.setdefault("kubernetes.io/hostname", hostname)
        ps["nodeSelector"] = ns_sel

    if kind == "JobSet":
        for rj in spec.get("replicatedJobs") or []:
            if isinstance(rj, dict):
                _pin_tpl(((rj.setdefault("template", {})).setdefault("spec", {})).setdefault("template", {}))
    elif kind == "Job":
        _pin_tpl(spec.setdefault("template", {}))
    elif kind == "Pod":
        _pin_tpl(parent_doc)


def _pin_parent_manifest_node_affinity(parent_doc: dict[str, Any], allowed_hosts: list[str]) -> None:
    """Constrain multi-node non-TAS worker bootstrap pods to `allowed_hosts` via required nodeAffinity."""
    clean_hosts = sorted({str(h).strip() for h in allowed_hosts if str(h).strip()})
    if not clean_hosts:
        return
    if len(clean_hosts) == 1:
        _pin_parent_manifest_node_selector(parent_doc, clean_hosts[0])
        return
    kind = str(parent_doc.get("kind") or "")
    spec = parent_doc.setdefault("spec", {})
    host_expr = {"key": "kubernetes.io/hostname", "operator": "In", "values": clean_hosts}

    def _constrain_tpl(tpl: dict[str, Any]) -> None:
        if not isinstance(tpl, dict):
            return
        ps = tpl.setdefault("spec", {})
        if (ps.get("nodeSelector") or {}).get("kubernetes.io/hostname"):
            return
        aff = ps.setdefault("affinity", {})
        node_aff = aff.setdefault("nodeAffinity", {})
        req = node_aff.setdefault("requiredDuringSchedulingIgnoredDuringExecution", {})
        terms = req.setdefault("nodeSelectorTerms", [])
        if not terms:
            terms.append({"matchExpressions": [copy.deepcopy(host_expr)]})
        else:
            for term in terms:
                if not isinstance(term, dict):
                    continue
                exprs = term.setdefault("matchExpressions", [])
                if not any(isinstance(e, dict) and e.get("key") == "kubernetes.io/hostname" for e in exprs):
                    exprs.append(copy.deepcopy(host_expr))

    if kind == "JobSet":
        for rj in spec.get("replicatedJobs") or []:
            if isinstance(rj, dict):
                _constrain_tpl(((rj.setdefault("template", {})).setdefault("spec", {})).setdefault("template", {}))
    elif kind == "Job":
        _constrain_tpl(spec.setdefault("template", {}))
    elif kind == "Pod":
        _constrain_tpl(parent_doc)


def _clear_manager_multikueue_crs(mgr: ChamberManager) -> None:
    """Remove leftover MultiKueue CRs and secrets when reusing a management chamber."""
    for res in ("admissionchecks", "multikueueconfigs", "multikueueclusters"):
        mgr.kwok_kubectl(["delete", res, "--all", "--ignore-not-found"], check=False)
    st_s, raw_s = mgr.api_request("GET", "/api/v1/namespaces/kueue-system/secrets")
    if st_s == 200 and raw_s:
        for sec in json.loads(raw_s.decode("utf-8")).get("items") or []:
            meta = sec.get("metadata") or {}
            sname = str(meta.get("name") or "")
            lbls = meta.get("labels") or {}
            if (
                lbls.get("app.kubernetes.io/part-of") in ("kueue-optimizer-multikueue", "kueue-optimizer-testrunner")
                or sname.startswith("multikueue-")
                or sname.endswith("-kubeconfig")
            ):
                mgr.api_delete(f"/api/v1/namespaces/kueue-system/secrets/{sname}", ignore_not_found=True)


def _patch_pod_long_running_hold(
    c_mgr: ChamberManager,
    ns: str,
    pod_name: str,
    *,
    hold: bool,
) -> None:
    """Set or clear `long-running-pod` (and touch `t0-released` on release) on a finite t0 Pod."""
    anns: dict[str, Any] = {"kueue-optimizer.gke.io/long-running-pod": "true" if hold else None}
    if not hold:
        anns["kueue-optimizer.gke.io/t0-released"] = "true"
    body = json.dumps({"metadata": {"annotations": anns}}).encode("utf-8")
    _checked_api_request(
        c_mgr,
        "PATCH",
        f"/api/v1/namespaces/{ns}/pods/{pod_name}",
        body=body,
        headers={"Content-Type": "application/merge-patch+json"},
        ignore_not_found=True,
        context=f"Patch t0 completion hold ({hold=}) on Pod '{ns}/{pod_name}'",
    )


def _gate_worker_pod_complete_stage(w_mgr: ChamberManager) -> dict[str, Any]:
    """Temporarily gate worker `Stage/pod-complete` during bootstrap so finite t0 Pods never complete early."""
    st, raw = _checked_api_request(
        w_mgr,
        "GET",
        "/apis/kwok.x-k8s.io/v1alpha1/stages/pod-complete",
        context=f"GET Stage/pod-complete in worker chamber '{w_mgr.chamber_namespace}'",
    )
    if st < 200 or st >= 300 or not raw:
        raise RuntimeError(f"Missing Stage/pod-complete in chamber '{w_mgr.chamber_namespace}'")
    orig_raw = json.loads(raw.decode("utf-8"))
    orig_clean: dict[str, Any] = {
        "apiVersion": orig_raw.get("apiVersion", "kwok.x-k8s.io/v1alpha1"),
        "kind": "Stage",
        "metadata": {"name": "pod-complete"},
        "spec": copy.deepcopy(orig_raw.get("spec") or {}),
    }
    gated = copy.deepcopy(orig_clean)
    match_exprs = (gated.setdefault("spec", {}).setdefault("selector", {})).setdefault("matchExpressions", [])
    hold_key = '.metadata.annotations["kueue-optimizer.gke.io/t0-bootstrap-hold"]'
    if not any(isinstance(e, dict) and e.get("key") == hold_key for e in match_exprs):
        match_exprs.append({"key": hold_key, "operator": "Exists"})
    w_mgr.ssa_apply_doc(gated)
    return orig_clean


def _restore_worker_pod_complete_stages(
    federation: MultiKueueFederation,
    saved_stages_by_worker: dict[str, dict[str, Any]],
) -> None:
    """Restore original `Stage/pod-complete` definitions on workers gated during bootstrap."""
    tasks = [
        (federation.workers[w_name], stage_doc)
        for w_name, stage_doc in saved_stages_by_worker.items()
        if w_name in federation.workers and stage_doc
    ]
    if not tasks:
        return
    with ThreadPoolExecutor(max_workers=min(16, len(tasks))) as pool:
        futs = [pool.submit(w_mgr.ssa_apply_doc, stage_doc) for w_mgr, stage_doc in tasks]
        for fut in as_completed(futs):
            fut.result()


def _release_t0_pod_completion_hold(
    federation: MultiKueueFederation,
    held_pods_by_worker: dict[str, list[tuple[str, str]]],
    saved_stages_by_worker: dict[str, dict[str, Any]] | None = None,
) -> None:
    """Restore `Stage/pod-complete` and trigger held finite t0 Pods at exact replay t0."""
    if saved_stages_by_worker:
        _restore_worker_pod_complete_stages(federation, saved_stages_by_worker)
        # Allow kwok-controller Stage informer to process the restored Stage before touching Pods.
        time.sleep(0.25)

    tasks: list[tuple[ChamberManager, str, str]] = []
    for w_name, pod_keys in held_pods_by_worker.items():
        w_mgr = federation.workers.get(w_name)
        if w_mgr is None:
            continue
        for ns, pn in pod_keys:
            tasks.append((w_mgr, ns, pn))
    if not tasks:
        return
    with ThreadPoolExecutor(max_workers=min(24, len(tasks))) as pool:
        futs = [pool.submit(_patch_pod_long_running_hold, wm, ns, pn, hold=False) for wm, ns, pn in tasks]
        for fut in as_completed(futs):
            fut.result()


def _bootstrap_worker_local_initial_state(
    w_mgr: ChamberManager,
    wb: Any,
    timeout_sec: float = 60.0,
) -> tuple[str, list[tuple[str, str]], list[tuple[str, str]]]:
    """Apply worker prerequisites, worker-local (non-MultiKueue) t0 workloads, and infra-pods before queues."""
    b: ScenarioBundle = wb.bundle
    local_iwls: list[InitialWorkloadPodGroup] = list(wb.local_initial_workloads)
    ns_docs = [d for d in b.prereq_and_queue_docs if d.get("kind") == "Namespace"]
    static_docs = [
        d
        for d in b.prereq_and_queue_docs
        if d.get("kind")
        in (
            "RuntimeClass",
            "PriorityClass",
            "Topology",
            "ResourceFlavor",
            "Cohort",
            "WorkloadPriorityClass",
        )
    ]
    w_mgr.apply_manifests_parallel(ns_docs, max_workers=16)
    w_mgr.apply_manifests_parallel(static_docs, max_workers=16)

    finite_local_keys: list[tuple[str, str]] = []
    if local_iwls:
        print(
            f"    -> Worker '{wb.cluster_name}': bootstrapping {len(local_iwls)} local t0 PodGroup workload(s)...",
            flush=True,
        )
        stamped_pairs = _stamp_initial_workloads_for_bootstrap(local_iwls)
        w_mgr.apply_pre_admitted_workloads_parallel(stamped_pairs)
        for iwl in local_iwls:
            if not (iwl.pods and all(p.is_infinite for p in iwl.pods)):
                wn = str((iwl.workload_manifest.get("metadata") or {}).get("name") or iwl.workload_name)
                if wn:
                    finite_local_keys.append((iwl.namespace, wn))

    local_pods = [p for w in local_iwls for p in w.pods] + list(b.initial_pods or [])
    held_pods: list[tuple[str, str]] = []
    if local_pods:
        apply_docs: list[dict[str, Any]] = []
        for p in local_pods:
            p_doc = copy.deepcopy(p.manifest)
            p_nm = str((p_doc.get("metadata") or {}).get("name") or p.name)
            if not p.is_infinite and p_nm:
                ((p_doc.setdefault("metadata", {})).setdefault("annotations", {}))[
                    "kueue-optimizer.gke.io/long-running-pod"
                ] = "true"
                held_pods.append((p.namespace, p_nm))
            apply_docs.append(p_doc)
        w_mgr.apply_manifests_parallel(apply_docs, max_workers=16)
        w_mgr.wait_for_pods_running(
            [(p.namespace, str((p.manifest.get("metadata") or {}).get("name") or p.name)) for p in local_pods]
        )

    if b.initial_deployments:
        _bootstrap_initial_deployments(w_mgr, b.initial_deployments)
    return wb.cluster_name, finite_local_keys, held_pods


def _normalize_kueue_pod_gates(raw_gates: Any) -> list[dict[str, str]]:
    """Normalize standalone Pod schedulingGates to use Kueue's `kueue.x-k8s.io/admission` gate."""
    out: list[dict[str, str]] = []
    seen: set[str] = set()
    for gate in raw_gates or []:
        if not isinstance(gate, dict) or not gate.get("name"):
            continue
        name = str(gate["name"])
        if name == "kueue.x-k8s.io/pod":
            name = "kueue.x-k8s.io/admission"
        if name not in seen:
            seen.add(name)
            out.append({"name": name})
    if "kueue.x-k8s.io/admission" not in seen:
        out.append({"name": "kueue.x-k8s.io/admission"})
    return out


def _sync_pod_service_account_mounts(
    worker_spec: dict[str, Any],
    mgr_pod_doc: dict[str, Any] | None,
) -> None:
    """Copy projected ServiceAccount mounts from the created management Pod so PodSet specs match."""
    if not isinstance(mgr_pod_doc, dict):
        return
    m_spec = mgr_pod_doc.get("spec") or {}
    if not isinstance(m_spec, dict):
        return
    for sa_key in ("serviceAccountName", "serviceAccount", "automountServiceAccountToken"):
        if sa_key in m_spec and sa_key not in worker_spec:
            worker_spec[sa_key] = copy.deepcopy(m_spec[sa_key])
    m_vols = list(m_spec.get("volumes") or [])
    if m_vols and not worker_spec.get("volumes"):
        worker_spec["volumes"] = copy.deepcopy(m_vols)
    for c_field in ("containers", "initContainers"):
        w_cs = worker_spec.get(c_field) or []
        m_cs = m_spec.get(c_field) or []
        m_by_name = {
            str(c.get("name") or ""): c
            for c in m_cs
            if isinstance(c, dict) and c.get("name")
        }
        for w_c in w_cs:
            if not isinstance(w_c, dict):
                continue
            m_c = m_by_name.get(str(w_c.get("name") or ""))
            if m_c and m_c.get("volumeMounts") and not w_c.get("volumeMounts"):
                w_c["volumeMounts"] = copy.deepcopy(m_c["volumeMounts"])


def _find_owner_workload(
    items: list[dict[str, Any]],
    owner_kind: str,
    owner_name: str,
) -> dict[str, Any] | None:
    for it in items:
        meta = it.get("metadata") or {}
        for ref in meta.get("ownerReferences") or []:
            if isinstance(ref, dict) and ref.get("kind") == owner_kind and ref.get("name") == owner_name:
                return it
    for it in items:
        wn = str((it.get("metadata") or {}).get("name") or "")
        if _workload_name_matches_owner(wn, owner_kind, owner_name):
            return it
    return None


def _patch_workload_status(
    mgr: ChamberManager,
    ns: str,
    wl_name: str,
    status_body: dict[str, Any],
) -> None:
    """Apply Workload `/status` via SSA with `fieldManager=kueue-admission` so Kueue can later clear `clusterName`."""
    mgr.ssa_apply_workload_status(
        name=wl_name,
        namespace=ns,
        status_body=status_body,
    )


def _bootstrap_multikueue_initial_workloads(
    federation: MultiKueueFederation,
    mk_bundle: MultiKueueScenarioBundle,
    *,
    timeout_sec: float = 60.0,
) -> tuple[dict[tuple[str, str], str], list[tuple[str, str]], dict[str, list[tuple[str, str]]]]:
    """Bootstrap paired t0 running MultiKueue workloads consistently across management and assigned workers.

    Returns `(mgr_wl_name_by_link_owner, finite_mgr_wl_keys, held_pods_by_worker)`.
    """
    links = mk_bundle.initial_links
    if not links:
        return {}, [], {}

    print(
        f"==> Bootstrapping {len(links)} paired t0 MultiKueue workload(s) consistently across "
        f"management + worker chambers before queue activation...",
        flush=True,
    )
    mgr = federation.manager
    mgr_b = mk_bundle.management
    mgr_cqs = {
        str((d.get("metadata") or {}).get("name") or ""): d
        for d in mgr_b.prereq_and_queue_docs
        if d.get("kind") == "ClusterQueue"
    }

    def _cq_admission_checks(cq_doc: dict[str, Any]) -> list[str]:
        spec = cq_doc.get("spec") or {}
        checks: list[str] = []
        acs = spec.get("admissionChecksStrategy") or {}
        for entry in acs.get("admissionChecks") or []:
            if isinstance(entry, dict) and entry.get("name"):
                checks.append(str(entry["name"]))
        if not checks:
            for c in spec.get("admissionChecks") or []:
                if c:
                    checks.append(str(c))
        return checks or [mk_bundle.topology.admission_check_name]

    # Step 1: Create suspended management parent JobSet/Job objects so Kueue constructs exact Workload specs.
    mgr_parents: list[tuple[InitialMultiKueueWorkloadLink, dict[str, Any], str, str]] = []
    for link in links:
        m_iwl = link.manager_iwl
        base_doc = copy.deepcopy(m_iwl.raw_parent_manifest) if m_iwl.raw_parent_manifest else {}
        if not base_doc:
            # Synthesize Job parent if workflows.json omitted object body.
            p_doc = m_iwl.pods[0].manifest if m_iwl.pods else {}
            p_sp = copy.deepcopy(p_doc.get("spec") or {})
            p_sp.pop("nodeName", None)
            base_doc = {
                "apiVersion": "batch/v1",
                "kind": "Job",
                "metadata": {
                    "name": m_iwl.owner_name or m_iwl.workload_name,
                    "namespace": m_iwl.namespace,
                    "labels": {"kueue.x-k8s.io/queue-name": m_iwl.local_queue_name},
                },
                "spec": {
                    "suspend": True,
                    "managedBy": "kueue.x-k8s.io/multikueue",
                    "parallelism": max(1, len(m_iwl.pods)),
                    "completions": max(1, len(m_iwl.pods)),
                    "template": {"spec": p_sp},
                },
            }
        meta = base_doc.setdefault("metadata", {})
        lbls = dict(meta.get("labels") or {})
        lbls.pop("kueue.x-k8s.io/prebuilt-workload-name", None)
        if m_iwl.local_queue_name and not lbls.get("kueue.x-k8s.io/queue-name"):
            lbls["kueue.x-k8s.io/queue-name"] = m_iwl.local_queue_name
        meta["labels"] = lbls
        applied_kind = str(base_doc.get("kind") or m_iwl.owner_kind or "Job")
        applied_name = str(meta.get("name") or m_iwl.owner_name)
        spec = base_doc.setdefault("spec", {})
        if applied_kind == "Pod":
            lbls["kueue.x-k8s.io/managed"] = "true"
            spec.pop("nodeName", None)
            spec.pop("suspend", None)
            spec.pop("managedBy", None)
            spec["schedulingGates"] = _normalize_kueue_pod_gates(spec.get("schedulingGates"))
        else:
            spec["suspend"] = True
            if not spec.get("managedBy"):
                spec["managedBy"] = "kueue.x-k8s.io/multikueue"
        mgr_parents.append((link, base_doc, applied_kind, applied_name))

    mgr.apply_manifests_parallel([item[1] for item in mgr_parents], max_workers=16)

    # Wait for Management Kueue to construct Workloads for all parent JobSets/Jobs/Pods.
    mgr_namespaces = sorted({item[0].manager_iwl.namespace for item in mgr_parents})
    mgr_wl_by_idx: dict[int, dict[str, Any]] = {}
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline and len(mgr_wl_by_idx) < len(mgr_parents):
        wls_by_ns: dict[str, list[dict[str, Any]]] = {}
        for ns_q in mgr_namespaces:
            st_w, raw_w = mgr.api_request("GET", f"/apis/kueue.x-k8s.io/v1beta2/namespaces/{ns_q}/workloads")
            if st_w == 200 and raw_w:
                wls_by_ns[ns_q] = json.loads(raw_w.decode("utf-8")).get("items") or []
        for idx, (link, _doc, p_kind, p_name) in enumerate(mgr_parents):
            if idx in mgr_wl_by_idx:
                continue
            found = _find_owner_workload(wls_by_ns.get(link.manager_iwl.namespace, []), p_kind, p_name)
            if found is not None:
                mgr_wl_by_idx[idx] = found
        if len(mgr_wl_by_idx) < len(mgr_parents):
            time.sleep(0.15)

    if len(mgr_wl_by_idx) < len(mgr_parents):
        missing = [
            f"{mgr_parents[i][0].manager_iwl.namespace}/{mgr_parents[i][3]}"
            for i in range(len(mgr_parents))
            if i not in mgr_wl_by_idx
        ]
        raise RuntimeError(f"Timed out waiting for management t0 Workloads to be created: {missing}")

    # Fetch live created management Pods when t0 links use standalone Pods so workers inherit
    # identical ServiceAccount volume names (avoiding `kube-api-access-*` OutOfSync mismatches).
    mgr_pod_by_idx: dict[int, dict[str, Any]] = {}
    pod_namespaces = sorted(
        {item[0].manager_iwl.namespace for item in mgr_parents if item[2] == "Pod"}
    )
    if pod_namespaces:
        mgr_pods_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        for ns_p in pod_namespaces:
            st_mp, raw_mp = mgr.api_request("GET", f"/api/v1/namespaces/{ns_p}/pods")
            if st_mp == 200 and raw_mp:
                for pit in json.loads(raw_mp.decode("utf-8")).get("items") or []:
                    pm = pit.get("metadata") or {}
                    pnm = str(pm.get("name") or "")
                    if pnm:
                        mgr_pods_by_key[(ns_p, pnm)] = pit
        for idx, (link, _doc, p_kind, p_name) in enumerate(mgr_parents):
            if p_kind == "Pod":
                live_p = mgr_pods_by_key.get((link.manager_iwl.namespace, p_name))
                if live_p is not None:
                    mgr_pod_by_idx[idx] = live_p

    ref_now = datetime.now(timezone.utc)
    now_ts = ref_now.strftime("%Y-%m-%dT%H:%M:%SZ")

    # Step 2: Populate worker-side Workloads (copying exact Workload.Spec from management) & worker parent objects.
    worker_links_by_name: dict[str, list[tuple[int, InitialMultiKueueWorkloadLink, dict[str, Any], dict[str, Any], str, str]]] = {}
    for idx, (link, m_doc, p_kind, p_name) in enumerate(mgr_parents):
        mgr_wl = mgr_wl_by_idx[idx]
        worker_links_by_name.setdefault(link.worker_cluster_name, []).append(
            (idx, link, m_doc, mgr_wl, p_kind, p_name)
        )

    worker_tas_by_idx: dict[int, dict[str, dict[str, Any]]] = {}
    mgr_wl_name_by_owner: dict[tuple[str, str], str] = {}
    finite_mgr_wl_keys: list[tuple[str, str]] = []

    def _setup_worker_t0_workloads(
        w_name: str,
        items: list[tuple[int, InitialMultiKueueWorkloadLink, dict[str, Any], dict[str, Any], str, str]],
    ) -> tuple[str, dict[int, dict[str, dict[str, Any]]], list[tuple[str, str]]]:
        w_mgr = federation.workers[w_name]
        wb = mk_bundle.workers[w_name]
        w_bundle = wb.bundle
        w_cqs = {
            str((d.get("metadata") or {}).get("name") or ""): d
            for d in w_bundle.prereq_and_queue_docs
            if d.get("kind") == "ClusterQueue"
        }
        w_nodes_by_name = {
            str((n.get("metadata") or {}).get("name") or ""): n
            for n in w_bundle.nodes
            if isinstance(n, dict) and (n.get("metadata") or {}).get("name")
        }

        wl_pairs: list[tuple[dict[str, Any], dict[str, Any]]] = []
        wl_final_patches: list[tuple[str, str, dict[str, Any]]] = []
        w_parent_docs: list[dict[str, Any]] = []
        expected_owners: list[tuple[str, str, str, str]] = []
        local_ta_map: dict[int, dict[str, dict[str, Any]]] = {}

        for idx, link, m_doc, mgr_wl, p_kind, p_name in items:
            m_iwl = link.manager_iwl
            w_iwl = link.worker_iwl
            ns = m_iwl.namespace
            mgr_wl_name = str((mgr_wl.get("metadata") or {}).get("name") or "")
            wl_spec = copy.deepcopy(mgr_wl.get("spec") or {})
            w_cq_name = (
                (w_iwl.cluster_queue_name if w_iwl else "")
                or (next(iter(w_cqs.keys())) if w_cqs else m_iwl.cluster_queue_name)
            )
            w_cq_doc = w_cqs.get(w_cq_name) or next(iter(w_cqs.values()), {})

            src_iwl = w_iwl or m_iwl
            placements, uniq_host = _extract_node_placements_and_labels(src_iwl, w_nodes_by_name)
            w_psas, ta_by_ps = _build_psas_from_workload_spec(
                wl_spec=wl_spec,
                cq_doc=w_cq_doc,
                bundle=w_bundle,
                placements=placements,
                scraped_psas=src_iwl.scraped_pod_set_assignments,
                delayed_topology_ready=False,
            )
            local_ta_map[idx] = ta_by_ps

            age_offset = max(0.0, float(src_iwl.original_age_sec or m_iwl.original_age_sec or 0.0))
            if age_offset == 0.0 and len(mgr_parents) > 1:
                age_offset = float(len(mgr_parents) - idx)
            wl_ts = datetime.fromtimestamp(ref_now.timestamp() - age_offset, tz=timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )

            w_wl_labels = dict((mgr_wl.get("metadata") or {}).get("labels") or {})
            w_wl_labels.pop("kueue.x-k8s.io/job-uid", None)
            w_wl_labels["kueue.x-k8s.io/multikueue-origin"] = link.origin
            w_wl_doc: dict[str, Any] = {
                "apiVersion": "kueue.x-k8s.io/v1beta2",
                "kind": "Workload",
                "metadata": {
                    "name": mgr_wl_name,
                    "namespace": ns,
                    "labels": w_wl_labels,
                    "finalizers": ["kueue.x-k8s.io/resource-in-use"],
                },
                "spec": wl_spec,
            }

            def _make_w_status(ts_val: str) -> dict[str, Any]:
                return {
                    "admission": {
                        "clusterQueue": w_cq_name,
                        "podSetAssignments": copy.deepcopy(w_psas),
                    },
                    "conditions": [
                        {
                            "type": "QuotaReserved",
                            "status": "True",
                            "reason": "QuotaReserved",
                            "message": "Pre-admitted MultiKueue worker initial workload at t0",
                            "lastTransitionTime": ts_val,
                            "observedGeneration": 1,
                        },
                        {
                            "type": "Admitted",
                            "status": "True",
                            "reason": "Admitted",
                            "message": "Pre-admitted MultiKueue worker initial workload at t0",
                            "lastTransitionTime": ts_val,
                            "observedGeneration": 1,
                        },
                        {
                            "type": "PodsReady",
                            "status": "True",
                            "reason": "Started",
                            "message": "All pods reached readiness and the workload is running",
                            "lastTransitionTime": ts_val,
                            "observedGeneration": 1,
                        },
                    ],
                }

            wl_pairs.append((w_wl_doc, _make_w_status(now_ts)))
            wl_final_patches.append((ns, mgr_wl_name, _make_w_status(wl_ts)))

            w_parent = copy.deepcopy(w_iwl.raw_parent_manifest if (w_iwl and w_iwl.raw_parent_manifest) else m_doc)
            w_meta = w_parent.setdefault("metadata", {})
            w_lbls = dict(w_meta.get("labels") or {})
            w_lbls["kueue.x-k8s.io/multikueue-origin"] = link.origin
            w_lbls["kueue.x-k8s.io/prebuilt-workload-name"] = mgr_wl_name
            if w_iwl and w_iwl.local_queue_name and not w_lbls.get("kueue.x-k8s.io/queue-name"):
                w_lbls["kueue.x-k8s.io/queue-name"] = w_iwl.local_queue_name
            w_meta["labels"] = w_lbls
            w_anns = dict(w_meta.get("annotations") or {})
            w_anns["kueue.x-k8s.io/prebuilt-workload-name"] = mgr_wl_name
            w_meta["annotations"] = w_anns
            w_spec = w_parent.setdefault("spec", {})
            if p_kind == "Pod":
                w_lbls["kueue.x-k8s.io/managed"] = "true"
                w_spec.pop("nodeName", None)
                w_spec.pop("suspend", None)
                w_spec.pop("managedBy", None)
                w_spec["schedulingGates"] = _normalize_kueue_pod_gates(w_spec.get("schedulingGates"))
                _sync_pod_service_account_mounts(w_spec, mgr_pod_by_idx.get(idx))
            else:
                w_spec.pop("managedBy", None)
                w_spec["suspend"] = True
            # Pin non-TAS worker t0 pods onto their trace nodes (nodeSelector for single host,
            # required nodeAffinity for multi-host) so unpinned pods cannot steal pinned nodes.
            if not (src_iwl.is_tas or ta_by_ps):
                allowed_hosts = sorted({p for p in placements if p in w_nodes_by_name})
                if len(allowed_hosts) == 1 and uniq_host:
                    _pin_parent_manifest_node_selector(w_parent, uniq_host)
                elif len(allowed_hosts) > 1:
                    _pin_parent_manifest_node_affinity(w_parent, allowed_hosts)
            w_parent_docs.append(w_parent)
            expected_owners.append((ns, mgr_wl_name, p_kind, str(w_meta.get("name") or p_name)))

        w_mgr.apply_pre_admitted_workloads_parallel(wl_pairs)
        if any(pk == "Pod" for *_rest, pk, _pn in items):
            # Let worker Kueue's Workload informer observe prebuilt Workloads before creating standalone Pods.
            time.sleep(0.25)
        w_mgr.apply_manifests_parallel(w_parent_docs, max_workers=16)

        # Wait for worker Kueue JobReconciler to adopt prebuilt Workload, unsuspend parent, and create/start Pods.
        w_deadline = time.monotonic() + timeout_sec
        adopted_set: set[tuple[str, str]] = set()
        pod_keys_to_wait: list[tuple[str, str]] = []
        while time.monotonic() < w_deadline:
            for ns, wn, okind, oname in expected_owners:
                if (ns, wn) not in adopted_set:
                    st_wl, raw_wl = w_mgr.api_request(
                        "GET", f"/apis/kueue.x-k8s.io/v1beta2/namespaces/{ns}/workloads/{wn}"
                    )
                    if st_wl == 200 and raw_wl:
                        wobj = json.loads(raw_wl.decode("utf-8"))
                        orefs = (wobj.get("metadata") or {}).get("ownerReferences") or []
                        if any(isinstance(r, dict) and r.get("kind") == okind and r.get("name") == oname for r in orefs):
                            adopted_set.add((ns, wn))
            if len(adopted_set) == len(expected_owners):
                # Wait for Pods belonging to all adopted parents to appear so wait_for_pods_running covers them.
                cur_pods: list[tuple[str, str]] = []
                for ns in sorted({e[0] for e in expected_owners}):
                    st_p, raw_p = w_mgr.api_request("GET", f"/api/v1/namespaces/{ns}/pods")
                    if st_p == 200 and raw_p:
                        for pit in json.loads(raw_p.decode("utf-8")).get("items") or []:
                            pmeta = pit.get("metadata") or {}
                            pn = str(pmeta.get("name") or "")
                            if pn:
                                cur_pods.append((ns, pn))
                expected_pod_cnt = sum(len((link.worker_iwl or link.manager_iwl).pods) for _, link, *_ in items)
                if len(cur_pods) >= max(1, expected_pod_cnt):
                    pod_keys_to_wait = cur_pods
                    break
            time.sleep(0.15)

        if len(adopted_set) < len(expected_owners):
            raise RuntimeError(
                f"Worker '{w_name}' timed out adopting prebuilt MultiKueue Workloads "
                f"({len(adopted_set)}/{len(expected_owners)})."
            )
        finite_items = [
            (
                str((mgr_wl_by_idx[idx].get("metadata") or {}).get("name") or ""),
                link.manager_iwl.namespace,
                str((link.worker_iwl or link.manager_iwl).owner_name or link.manager_iwl.owner_name),
            )
            for idx, link, _md, _mw, _pk, _pn in items
            if not all(p.is_infinite for p in (link.worker_iwl or link.manager_iwl).pods)
        ]
        finite_wl_names = {wn for wn, _ns, _on in finite_items if wn}
        finite_parent_keys = {(ns, oname) for _wn, ns, oname in finite_items if oname}
        held_pod_keys: list[tuple[str, str]] = []
        if pod_keys_to_wait:
            w_mgr.wait_for_pods_running(pod_keys_to_wait, require_ready=True)
            if finite_items:
                for p_ns in sorted({pk[0] for pk in pod_keys_to_wait}):
                    st_p2, raw_p2 = w_mgr.api_request("GET", f"/api/v1/namespaces/{p_ns}/pods")
                    if st_p2 == 200 and raw_p2:
                        for pit2 in json.loads(raw_p2.decode("utf-8")).get("items") or []:
                            pm2 = pit2.get("metadata") or {}
                            pn2 = str(pm2.get("name") or "")
                            panns2 = pm2.get("annotations") or {}
                            if not pn2 or str(panns2.get("kueue-optimizer.gke.io/infinite-duration") or "").lower() == "true":
                                continue
                            wl_ann = str(panns2.get("kueue.x-k8s.io/workload") or "")
                            belongs_finite = (
                                (wl_ann and wl_ann in finite_wl_names)
                                or (p_ns, pn2) in finite_parent_keys
                                or any(pn2.startswith(f"{on}-") for (f_ns, on) in finite_parent_keys if f_ns == p_ns)
                            )
                            if belongs_finite:
                                held_pod_keys.append((p_ns, pn2))

        # Backdate worker Workload seniority timestamps once Pods are running cleanly.
        for ns, wn, st_final in wl_final_patches:
            _patch_workload_status(w_mgr, ns, wn, st_final)

        return w_name, local_ta_map, held_pod_keys

    held_pods_by_worker: dict[str, list[tuple[str, str]]] = {}
    with ThreadPoolExecutor(max_workers=max(1, len(worker_links_by_name))) as pool:
        futs = {
            pool.submit(_setup_worker_t0_workloads, w_name, items): w_name
            for w_name, items in worker_links_by_name.items()
        }
        for fut in as_completed(futs):
            wn_res, ta_map_res, hpods_res = fut.result()
            worker_tas_by_idx.update(ta_map_res)
            if hpods_res:
                held_pods_by_worker.setdefault(wn_res, []).extend(hpods_res)

    # Step 3: Patch Management Workloads with Ready AdmissionCheck + assigned clusterName + Admitted=True,
    # unsuspend management parent objects, then apply backdated seniority timestamps.
    mgr_final_patches: list[tuple[str, str, dict[str, Any]]] = []
    mgr_unsuspend_paths: list[str] = []
    for idx, (link, _m_doc, p_kind, p_name) in enumerate(mgr_parents):
        m_iwl = link.manager_iwl
        ns = m_iwl.namespace
        mgr_wl = mgr_wl_by_idx[idx]
        mgr_wl_name = str((mgr_wl.get("metadata") or {}).get("name") or "")
        mgr_wl_name_by_owner[(ns, p_name)] = mgr_wl_name
        is_inf = all(p.is_infinite for p in m_iwl.pods) if m_iwl.pods else False
        if not is_inf:
            finite_mgr_wl_keys.append((ns, mgr_wl_name))

        cq_doc = mgr_cqs.get(m_iwl.cluster_queue_name) or next(iter(mgr_cqs.values()), {})
        ac_names = _cq_admission_checks(cq_doc)
        mgr_psas, _ = _build_psas_from_workload_spec(
            wl_spec=mgr_wl.get("spec") or {},
            cq_doc=cq_doc,
            bundle=mgr_b,
            placements=[],
            scraped_psas=m_iwl.scraped_pod_set_assignments,
            delayed_topology_ready=True,
            override_tas_by_ps=worker_tas_by_idx.get(idx),
        )

        age_offset = max(0.0, float((link.worker_iwl or m_iwl).original_age_sec or 0.0))
        if age_offset == 0.0 and len(mgr_parents) > 1:
            age_offset = float(len(mgr_parents) - idx)
        wl_ts = datetime.fromtimestamp(ref_now.timestamp() - age_offset, tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

        def _make_mgr_status(ts_val: str) -> dict[str, Any]:
            return {
                "clusterName": link.worker_cluster_name,
                "admissionChecks": [
                    {
                        "name": ac_n,
                        "state": "Ready",
                        "lastTransitionTime": ts_val,
                        "message": f'The workload was admitted on "{link.worker_cluster_name}"',
                    }
                    for ac_n in ac_names
                ],
                "admission": {
                    "clusterQueue": m_iwl.cluster_queue_name,
                    "podSetAssignments": copy.deepcopy(mgr_psas),
                },
                "conditions": [
                    {
                        "type": "QuotaReserved",
                        "status": "True",
                        "reason": "QuotaReserved",
                        "message": "Pre-admitted MultiKueue manager initial workload at t0",
                        "lastTransitionTime": ts_val,
                        "observedGeneration": 1,
                    },
                    {
                        "type": "Admitted",
                        "status": "True",
                        "reason": "Admitted",
                        "message": "Pre-admitted MultiKueue manager initial workload at t0",
                        "lastTransitionTime": ts_val,
                        "observedGeneration": 1,
                    },
                    {
                        "type": "PodsReady",
                        "status": "True",
                        "reason": "Started",
                        "message": "All pods reached readiness and the workload is running",
                        "lastTransitionTime": ts_val,
                        "observedGeneration": 1,
                    },
                ],
            }

        # Kueue webhook requires clusterName to appear in previous nominatedClusterNames while
        # WorkloadStatus CEL requires clusterName and non-empty nominatedClusterNames to be exclusive.
        # Under SSA with fieldManager=kueue-admission, omitting nominatedClusterNames on the second
        # apply cleanly deletes it while transferring full status ownership to kueue-admission.
        _patch_workload_status(mgr, ns, mgr_wl_name, {"nominatedClusterNames": [link.worker_cluster_name]})
        _patch_workload_status(mgr, ns, mgr_wl_name, _make_mgr_status(now_ts))
        mgr_final_patches.append((ns, mgr_wl_name, _make_mgr_status(wl_ts)))
        if p_kind != "Pod":
            rest_path = _delete_rest_path("", p_kind, ns, p_name)
            mgr_unsuspend_paths.append(rest_path)

    for rp in mgr_unsuspend_paths:
        _checked_api_request(
            mgr,
            "PATCH",
            rp,
            body=json.dumps({"spec": {"suspend": False}}).encode("utf-8"),
            headers={"Content-Type": "application/merge-patch+json"},
            context=f"Unsuspend management t0 parent '{rp}'",
        )
    for ns, mgr_wl_name, st_final in mgr_final_patches:
        _patch_workload_status(mgr, ns, mgr_wl_name, st_final)

    print(
        f"    -> Synchronized {len(links)} paired t0 workload(s) across manager and workers cleanly.",
        flush=True,
    )
    return mgr_wl_name_by_owner, finite_mgr_wl_keys, held_pods_by_worker


def _wait_for_all_multikueue_resources_ready(
    mgr: ChamberManager,
    *,
    expected_clusters: set[str],
    expected_acs: set[str],
    expected_cqs: set[str],
    expected_lqs: set[tuple[str, str]],
    timeout_sec: float = 120.0,
) -> None:
    """Poll management chamber until all expected MultiKueueClusters, AdmissionChecks, CQs, and LQs are Active=True."""
    deadline = time.monotonic() + timeout_sec
    last_diag: dict[str, Any] = {}

    def _is_active(obj: dict[str, Any]) -> bool:
        return any(
            isinstance(c, dict) and c.get("type") == "Active" and c.get("status") == "True"
            for c in ((obj.get("status") or {}).get("conditions") or [])
        )

    while time.monotonic() < deadline:
        ready_clusters: set[str] = set()
        ready_acs: set[str] = set()
        ready_cqs: set[str] = set()
        ready_lqs: set[tuple[str, str]] = set()

        st_mc, raw_mc = mgr.api_request("GET", "/apis/kueue.x-k8s.io/v1beta2/multikueueclusters")
        if st_mc == 200 and raw_mc:
            for it in json.loads(raw_mc.decode("utf-8")).get("items") or []:
                if _is_active(it):
                    ready_clusters.add(str((it.get("metadata") or {}).get("name") or ""))

        st_ac, raw_ac = mgr.api_request("GET", "/apis/kueue.x-k8s.io/v1beta2/admissionchecks")
        if st_ac == 200 and raw_ac:
            for it in json.loads(raw_ac.decode("utf-8")).get("items") or []:
                if _is_active(it):
                    ready_acs.add(str((it.get("metadata") or {}).get("name") or ""))

        st_cq, raw_cq = mgr.api_request("GET", "/apis/kueue.x-k8s.io/v1beta2/clusterqueues")
        if st_cq == 200 and raw_cq:
            for it in json.loads(raw_cq.decode("utf-8")).get("items") or []:
                if _is_active(it):
                    ready_cqs.add(str((it.get("metadata") or {}).get("name") or ""))

        st_lq, raw_lq = mgr.api_request("GET", "/apis/kueue.x-k8s.io/v1beta2/localqueues")
        if st_lq == 200 and raw_lq:
            for it in json.loads(raw_lq.decode("utf-8")).get("items") or []:
                if _is_active(it):
                    meta = it.get("metadata") or {}
                    ready_lqs.add((str(meta.get("namespace") or "default"), str(meta.get("name") or "")))

        if (
            expected_clusters.issubset(ready_clusters)
            and expected_acs.issubset(ready_acs)
            and expected_cqs.issubset(ready_cqs)
            and expected_lqs.issubset(ready_lqs)
        ):
            return

        last_diag = {
            "missingClusters": sorted(expected_clusters - ready_clusters),
            "missingAdmissionChecks": sorted(expected_acs - ready_acs),
            "missingClusterQueues": sorted(expected_cqs - ready_cqs),
            "missingLocalQueues": sorted(f"{n}/{k}" for n, k in (expected_lqs - ready_lqs)),
        }
        time.sleep(0.35)

    raise RuntimeError(
        f"Timed out waiting for MultiKueue federation readiness on manager '{mgr.chamber_namespace}': {json.dumps(last_diag)}"
    )


def _setup_and_activate_federation(
    federation: MultiKueueFederation,
    mk_bundle: MultiKueueScenarioBundle,
    *,
    timeout_sec: float = 90.0,
) -> tuple[
    dict[tuple[str, str], str],
    list[tuple[str, str]],
    dict[str, list[tuple[str, str]]],
    dict[str, list[tuple[str, str]]],
    dict[str, dict[str, Any]],
]:
    """Initialize all 1+N chambers, sync nodes, bootstrap t0 state, wire secrets & MultiKueue, and wait Active=True."""
    mgr = federation.manager
    mgr_b = mk_bundle.management
    infra_pods_ns = mgr_b.infra_pods_namespace

    def _init_chamber(chamber_mgr: ChamberManager, bundle: ScenarioBundle, *, is_manager: bool) -> None:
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

    print(
        f"==> Initializing {1 + len(mk_bundle.worker_order)} MultiKueue chamber API servers, CRDs, stages, and nodes...",
        flush=True,
    )
    init_tasks = [(mgr, mgr_b, True)] + [
        (federation.workers[w], mk_bundle.workers[w].bundle, False) for w in mk_bundle.worker_order
    ]
    with ThreadPoolExecutor(max_workers=len(init_tasks)) as pool:
        futs = [pool.submit(_init_chamber, cm, sb, is_manager=is_m) for cm, sb, is_m in init_tasks]
        for fut in as_completed(futs):
            fut.result()

    # Gate Stage/pod-complete on every worker hosting finite t0 Pods BEFORE any Pod is created so
    # finite t0 countdowns begin cleanly at replay t0 rather than ticking down during queue/scraper startup.
    finite_t0_workers: set[str] = set()
    for w_n in mk_bundle.worker_order:
        wb_chk = mk_bundle.workers[w_n]
        if any(not p.is_infinite for p in wb_chk.bundle.initial_pods) or any(
            not all(p.is_infinite for p in iwl.pods) for iwl in wb_chk.local_initial_workloads
        ):
            finite_t0_workers.add(w_n)
    for link in mk_bundle.initial_links:
        src_iwl = link.worker_iwl or link.manager_iwl
        if src_iwl.pods and not all(p.is_infinite for p in src_iwl.pods):
            finite_t0_workers.add(link.worker_cluster_name)

    saved_stages_by_worker: dict[str, dict[str, Any]] = {}
    if finite_t0_workers:
        with ThreadPoolExecutor(max_workers=len(finite_t0_workers)) as pool:
            futs_gate = {
                pool.submit(_gate_worker_pod_complete_stage, federation.workers[w_n]): w_n
                for w_n in sorted(finite_t0_workers)
            }
            for fut, w_n in futs_gate.items():
                saved_stages_by_worker[w_n] = fut.result()
        time.sleep(0.15)

    # Apply static prerequisites & local initial state on each worker before queue activation.
    finite_wrk_init_keys: dict[str, list[tuple[str, str]]] = {w: [] for w in mk_bundle.worker_order}
    held_pods_by_worker: dict[str, list[tuple[str, str]]] = {w: [] for w in mk_bundle.worker_order}
    with ThreadPoolExecutor(max_workers=max(1, len(mk_bundle.worker_order))) as pool:
        futs = [
            pool.submit(_bootstrap_worker_local_initial_state, federation.workers[w], mk_bundle.workers[w], timeout_sec)
            for w in mk_bundle.worker_order
        ]
        for fut in as_completed(futs):
            w_n, f_keys, h_pods = fut.result()
            finite_wrk_init_keys[w_n] = f_keys
            if h_pods:
                held_pods_by_worker[w_n].extend(h_pods)

    # Apply static prerequisites on management (including MultiKueueConfig/AdmissionCheck so
    # ShouldSkipLocalExecution preserves Pod schedulingGates during Step 3 admission status patch).
    mgr_ns_docs = [d for d in mgr_b.prereq_and_queue_docs if d.get("kind") == "Namespace"]
    mgr_static_docs = [
        d
        for d in mgr_b.prereq_and_queue_docs
        if d.get("kind")
        in (
            "RuntimeClass",
            "PriorityClass",
            "Topology",
            "ResourceFlavor",
            "Cohort",
            "WorkloadPriorityClass",
        )
    ]
    cfg_ac_docs = [
        d for d in mgr_b.prereq_and_queue_docs if d.get("kind") in ("MultiKueueConfig", "AdmissionCheck")
    ]
    mgr.apply_manifests_parallel(mgr_ns_docs, max_workers=16)
    mgr.apply_manifests_parallel(mgr_static_docs, max_workers=16)
    if cfg_ac_docs:
        mgr.apply_manifests_parallel(cfg_ac_docs, max_workers=8)

    # Bootstrap paired t0 MultiKueue running workloads consistently across manager & workers.
    mgr_wl_name_by_owner, finite_mgr_wl_keys, mk_held_pods = _bootstrap_multikueue_initial_workloads(
        federation, mk_bundle, timeout_sec=timeout_sec
    )
    for w_n, h_pods in mk_held_pods.items():
        held_pods_by_worker.setdefault(w_n, []).extend(h_pods)

    # Activate ClusterQueues and LocalQueues on all workers FIRST and extract cross-chamber kubeconfigs.
    def _activate_worker_queues(w_name: str) -> tuple[str, str]:
        w_mgr = federation.workers[w_name]
        w_docs = [
            d for d in mk_bundle.workers[w_name].bundle.prereq_and_queue_docs if d.get("kind") in ("ClusterQueue", "LocalQueue")
        ]
        w_mgr.apply_and_wait_queues(w_docs, timeout_sec=timeout_sec)
        return w_name, extract_worker_external_kubeconfig(w_mgr, prefer_cluster=True)

    worker_kconfigs: dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=max(1, len(mk_bundle.worker_order))) as pool:
        futs = [pool.submit(_activate_worker_queues, w) for w in mk_bundle.worker_order]
        for fut in as_completed(futs):
            w_n, kc_txt = fut.result()
            worker_kconfigs[w_n] = kc_txt
    federation.worker_kubeconfigs = worker_kconfigs

    # Wire real worker kubeconfig Secrets + MultiKueueClusters + Management Queues.
    secret_docs = [
        build_multikueue_kubeconfig_secret_manifest(
            name=mk_bundle.workers[w].secret_name,
            kubeconfig_yaml=worker_kconfigs[w],
            namespace="kueue-system",
        )
        for w in mk_bundle.worker_order
    ]
    cluster_docs = [
        d for d in mgr_b.prereq_and_queue_docs if d.get("kind") == "MultiKueueCluster"
    ]
    mgr_queue_docs = [
        d for d in mgr_b.prereq_and_queue_docs if d.get("kind") in ("ClusterQueue", "LocalQueue")
    ]

    mgr.apply_manifests_parallel(secret_docs, max_workers=8)
    mgr.apply_manifests_parallel(cluster_docs, max_workers=8)
    mgr.apply_manifests_parallel(mgr_queue_docs, max_workers=16)

    expected_clusters = {
        str((d.get("metadata") or {}).get("name") or "") for d in cluster_docs if (d.get("metadata") or {}).get("name")
    }
    expected_acs = {
        str((d.get("metadata") or {}).get("name") or "")
        for d in cfg_ac_docs
        if d.get("kind") == "AdmissionCheck" and (d.get("metadata") or {}).get("name")
    }
    expected_cqs = {
        str((d.get("metadata") or {}).get("name") or "")
        for d in mgr_queue_docs
        if d.get("kind") == "ClusterQueue" and (d.get("metadata") or {}).get("name")
    }
    expected_lqs = {
        (
            str((d.get("metadata") or {}).get("namespace") or "default"),
            str((d.get("metadata") or {}).get("name") or ""),
        )
        for d in mgr_queue_docs
        if d.get("kind") == "LocalQueue" and (d.get("metadata") or {}).get("name")
    }
    _wait_for_all_multikueue_resources_ready(
        mgr,
        expected_clusters=expected_clusters,
        expected_acs=expected_acs,
        expected_cqs=expected_cqs,
        expected_lqs=expected_lqs,
        timeout_sec=timeout_sec,
    )
    print(
        f"==> MultiKueue federation active ({len(expected_clusters)} worker(s), "
        f"{len(expected_acs)} AdmissionCheck(s), {len(expected_cqs)} ClusterQueue(s)).",
        flush=True,
    )
    return (
        mgr_wl_name_by_owner,
        finite_mgr_wl_keys,
        finite_wrk_init_keys,
        held_pods_by_worker,
        saved_stages_by_worker,
    )


def _simulate_worker_cluster_outage(
    federation: MultiKueueFederation,
    cluster_name: str,
    *,
    down: bool,
    wall_elapsed: float,
    cached_snapshots: dict[str, dict[str, Any] | None],
    offline_workers: set[str],
) -> None:
    """Scale worker `kwok-kube-apiserver` to 0 (total cluster outage) or 1 (recovery)."""
    w_mgr = federation.workers.get(cluster_name)
    if w_mgr is None:
        return
    ns = w_mgr.chamber_namespace
    if down:
        if cluster_name not in offline_workers:
            snap = load_or_fetch_cluster_snapshot("", ns, kubeconfig_path=str(w_mgr.kubeconfig_path))
            if snap is not None:
                cached_snapshots[cluster_name] = snap
        w_mgr.host_kubectl(
            ["-n", ns, "scale", "deployment/kwok-kube-apiserver", "--replicas=0"],
            timeout=30.0,
        )
        # Wait briefly for kwok-kube-apiserver Pod termination so remote watches close cleanly.
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline:
            proc = w_mgr.host_kubectl(
                ["-n", ns, "get", "pods", "-l", "app=kwok-kube-apiserver", "-o", "json"],
                check=False,
                timeout=15.0,
            )
            if proc.returncode == 0 and proc.stdout:
                items = json.loads(proc.stdout or "{}").get("items") or []
                if not items:
                    break
            time.sleep(0.3)
        offline_workers.add(cluster_name)
        print(
            f"  ! [t={wall_elapsed:.2f}s wall] Simulated TOTAL WORKER CLUSTER FAILURE on '{cluster_name}' "
            f"(scaled {ns}/deployment/kwok-kube-apiserver to 0 replicas)",
            flush=True,
        )
    else:
        w_mgr.host_kubectl(
            ["-n", ns, "scale", "deployment/kwok-kube-apiserver", "--replicas=1"],
            timeout=30.0,
        )
        w_mgr.host_kubectl(
            ["-n", ns, "rollout", "status", "--timeout=90s", "deployment/kwok-kube-apiserver"],
            timeout=95.0,
        )
        w_mgr.ensure_kwok_connection()
        offline_workers.discard(cluster_name)
        print(
            f"  * [t={wall_elapsed:.2f}s wall] Recovered worker cluster '{cluster_name}' "
            f"(scaled {ns}/deployment/kwok-kube-apiserver back to 1 replica)",
            flush=True,
        )


def _execute_multikueue_infra_event(
    *,
    federation: MultiKueueFederation,
    mk_bundle: MultiKueueScenarioBundle,
    target_cluster: str,
    ie: ScheduledInfraEvent,
    wall_elapsed: float,
    queue_trackers: dict[str, tuple[dict[tuple[str, str], str], dict[str, str], dict[str, set[str]]]],
    cached_snapshots: dict[str, dict[str, Any] | None],
    offline_workers: set[str],
) -> None:
    """Apply one post-t0 infra event against either management or a specific worker chamber."""
    if target_cluster == "management":
        if ie.object_kind == "MultiKueueCluster":
            anns = ((ie.manifest.get("metadata") or {}).get("annotations")) or {}
            outage_val = str(anns.get("kueue-optimizer.gke.io/cluster-outage") or "").strip().lower()
            if outage_val in ("true", "1", "yes"):
                _simulate_worker_cluster_outage(
                    federation,
                    ie.name,
                    down=True,
                    wall_elapsed=wall_elapsed,
                    cached_snapshots=cached_snapshots,
                    offline_workers=offline_workers,
                )
                return
            if outage_val in ("false", "0", "no"):
                _simulate_worker_cluster_outage(
                    federation,
                    ie.name,
                    down=False,
                    wall_elapsed=wall_elapsed,
                    cached_snapshots=cached_snapshots,
                    offline_workers=offline_workers,
                )
                return
        lq_to_cq, cq_to_coh, cq_to_flv = queue_trackers["management"]
        _execute_scheduled_infra_event(
            federation.manager,
            mk_bundle.management,
            ie,
            wall_elapsed,
            lq_to_cq=lq_to_cq,
            cq_to_cohort=cq_to_coh,
            cq_to_flavors=cq_to_flv,
        )
        return

    w_mgr = federation.workers[target_cluster]
    w_bundle = mk_bundle.workers[target_cluster].bundle
    if target_cluster in offline_workers:
        return
    lq_to_cq, cq_to_coh, cq_to_flv = queue_trackers[target_cluster]
    _execute_scheduled_infra_event(
        w_mgr,
        w_bundle,
        ie,
        wall_elapsed,
        lq_to_cq=lq_to_cq,
        cq_to_cohort=cq_to_coh,
        cq_to_flavors=cq_to_flv,
    )


def run_multikueue_scenario_replay(
    federation: MultiKueueFederation,
    mk_bundle: MultiKueueScenarioBundle,
    *,
    speedup: float,
    max_run_seconds: float | None,
    status_interval_sec: float,
    wait_for_completion: bool,
    finite_mgr_initial_wl_keys: list[tuple[str, str]],
    cached_snapshots: dict[str, dict[str, Any] | None],
    offline_workers: set[str],
    finite_worker_initial_wl_keys: dict[str, list[tuple[str, str]]] | None = None,
) -> ReplayResult:
    """Execute synchronized MultiKueue arrivals, failures, and completion polling across 1+N chambers."""
    mgr = federation.manager
    mgr_b = mk_bundle.management

    # Tagged heap items: (target_wall_offset_sec, cluster_key, seq, item)
    create_heap: list[tuple[float, str, int, ScheduledWorkflowItem]] = []
    for sw in mgr_b.scheduled_workflows:
        heapq.heappush(create_heap, (sw.target_wall_offset_sec, "management", sw.seq, sw))
    for w_name in mk_bundle.worker_order:
        for sw in mk_bundle.workers[w_name].bundle.scheduled_workflows:
            heapq.heappush(create_heap, (sw.target_wall_offset_sec, w_name, sw.seq, sw))

    infra_heap: list[tuple[float, str, int, ScheduledInfraEvent]] = []
    for ie in mgr_b.scheduled_infra_events:
        heapq.heappush(infra_heap, (ie.target_wall_offset_sec, "management", ie.seq, ie))
    for w_name in mk_bundle.worker_order:
        for ie in mk_bundle.workers[w_name].bundle.scheduled_infra_events:
            heapq.heappush(infra_heap, (ie.target_wall_offset_sec, w_name, ie.seq, ie))

    delete_heap: list[tuple[float, str, int, ScheduledWorkflowDeletion]] = []
    for d in mgr_b.scheduled_workflow_deletions:
        heapq.heappush(delete_heap, (d.target_wall_offset_sec, "management", d.seq, d))
    for w_name in mk_bundle.worker_order:
        for d in mk_bundle.workers[w_name].bundle.scheduled_workflow_deletions:
            heapq.heappush(delete_heap, (d.target_wall_offset_sec, w_name, d.seq, d))

    queue_trackers: dict[str, tuple[dict[tuple[str, str], str], dict[str, str], dict[str, set[str]]]] = {}
    for c_key, sb in [("management", mgr_b)] + [(w, mk_bundle.workers[w].bundle) for w in mk_bundle.worker_order]:
        lq_cq: dict[tuple[str, str], str] = {}
        cq_coh: dict[str, str] = {}
        cq_flv: dict[str, set[str]] = {}
        for q_doc in sb.prereq_and_queue_docs:
            qk = str(q_doc.get("kind") or "")
            qm = q_doc.get("metadata") or {}
            qn = str(qm.get("name") or "")
            if qk == "LocalQueue" and qn:
                lq_cq[(str(qm.get("namespace") or "default"), qn)] = str(((q_doc.get("spec") or {}).get("clusterQueue")) or "")
            elif qk == "ClusterQueue" and qn:
                c_r, flv_s = _extract_cq_flavors_and_cohort(q_doc)
                cq_coh[qn] = c_r
                cq_flv[qn] = flv_s
        queue_trackers[c_key] = (lq_cq, cq_coh, cq_flv)

    submitted_mgr_owners: list[tuple[str, str, str]] = []  # (ns, kind, applied_name)
    submitted_wrk_owners: dict[str, list[tuple[str, str, str]]] = {w: [] for w in mk_bundle.worker_order}
    cancelled_mgr_owners: set[tuple[str, str, str]] = set()
    cancelled_wrk_owners: dict[str, set[tuple[str, str, str]]] = {w: set() for w in mk_bundle.worker_order}

    finite_mgr_init_set = set(finite_mgr_initial_wl_keys)
    finite_wrk_init_sets: dict[str, set[tuple[str, str]]] = {
        w: set((finite_worker_initial_wl_keys or {}).get(w, ())) for w in mk_bundle.worker_order
    }
    ever_finished_mgr_sched: set[tuple[str, str]] = set()
    ever_finished_mgr_init: set[tuple[str, str]] = set()
    matched_mgr_wl_by_owner: dict[tuple[str, str, str], str] = {}
    ever_finished_wrk_sched: dict[str, set[tuple[str, str]]] = {w: set() for w in mk_bundle.worker_order}
    ever_finished_wrk_init: dict[str, set[tuple[str, str]]] = {w: set() for w in mk_bundle.worker_order}
    matched_wrk_wl_by_owner: dict[str, dict[tuple[str, str, str], str]] = {w: {} for w in mk_bundle.worker_order}

    total_planned = len(create_heap)
    submitted_count = 0
    total_pods_submitted = 0
    fifo_gate_by_cluster: dict[str, float] = {}

    stop_requested = False
    received_signal: int | None = None
    stop_reason = "completed"

    def _handle_signal(signum: int, _frame: Any) -> None:
        nonlocal stop_requested, received_signal, stop_reason
        stop_requested = True
        received_signal = signum
        stop_reason = "interrupted"

    old_sigint = signal.signal(signal.SIGINT, _handle_signal)
    old_sigterm = signal.signal(signal.SIGTERM, _handle_signal)

    start_epoch = time.time()
    t0_mono = time.monotonic()
    poll_interval_sec = 0.5 if total_planned <= 120 else 1.5
    next_poll_mono = t0_mono
    next_status_mono = t0_mono

    def _poll_cluster_workloads_and_owners(
        c_mgr: ChamberManager,
        namespaces: list[str],
    ) -> tuple[set[tuple[str, str]], dict[tuple[str, str], str], set[tuple[str, str]]]:
        """Return `(finished_wl_keys, wl_name_by_owner_key, finished_jobset_or_job_owners)`."""
        finished_wls: set[tuple[str, str]] = set()
        by_owner: dict[tuple[str, str], str] = {}
        finished_owners: set[tuple[str, str]] = set()

        st_w, raw_w = c_mgr.api_request("GET", "/apis/kueue.x-k8s.io/v1beta2/workloads")
        if st_w == 200 and raw_w:
            ns_set = set(namespaces)
            for wl in json.loads(raw_w.decode("utf-8")).get("items") or []:
                meta = wl.get("metadata") or {}
                ns = str(meta.get("namespace") or "default")
                wn = str(meta.get("name") or "")
                if not wn or (ns_set and ns not in ns_set):
                    continue
                for oref in meta.get("ownerReferences") or []:
                    if isinstance(oref, dict) and oref.get("name"):
                        by_owner[(ns, str(oref["name"]))] = wn
                conds = (wl.get("status") or {}).get("conditions") or []
                is_fin = any(
                    isinstance(c, dict) and c.get("type") == "Finished" and c.get("status") == "True"
                    for c in conds
                )
                is_deact = (wl.get("spec") or {}).get("active") is False and not any(
                    isinstance(c, dict) and c.get("type") == "Admitted" and c.get("status") == "True"
                    for c in conds
                )
                if is_fin or is_deact:
                    finished_wls.add((ns, wn))
                    for oref in meta.get("ownerReferences") or []:
                        if isinstance(oref, dict) and oref.get("name"):
                            finished_owners.add((ns, str(oref["name"])))

        return finished_wls, by_owner, finished_owners

    def _poll_and_update_progress() -> MultiKueueStatusSnapshot | None:
        try:
            snap = query_multikueue_status(
                federation,
                include_kueue_workloads=True,
                offline_workers=offline_workers,
            )
        except Exception:
            snap = None

        fin_m, own_m, fin_own_m = _poll_cluster_workloads_and_owners(mgr, mgr_b.workload_namespaces)
        ever_finished_mgr_init.update(fin_m & finite_mgr_init_set)
        non_init_fin_m = fin_m - finite_mgr_init_set
        ever_finished_mgr_sched.update(non_init_fin_m)
        for o_key in submitted_mgr_owners:
            ns_o, _k_o, n_o = o_key
            if o_key not in matched_mgr_wl_by_owner:
                wn = own_m.get((ns_o, n_o))
                if wn:
                    matched_mgr_wl_by_owner[o_key] = wn
                else:
                    for fk_ns, fk_wn in non_init_fin_m:
                        if fk_ns == ns_o and _workload_name_matches_owner(fk_wn, _k_o, n_o):
                            matched_mgr_wl_by_owner[o_key] = fk_wn
                            break

        for w_name in mk_bundle.worker_order:
            if w_name in offline_workers or (not submitted_wrk_owners[w_name] and not finite_wrk_init_sets[w_name]):
                continue
            try:
                fin_w, own_w, _ = _poll_cluster_workloads_and_owners(
                    federation.workers[w_name], mk_bundle.workers[w_name].bundle.workload_namespaces
                )
                ever_finished_wrk_init[w_name].update(fin_w & finite_wrk_init_sets[w_name])
                ever_finished_wrk_sched[w_name].update(fin_w - finite_wrk_init_sets[w_name])
                for o_key in submitted_wrk_owners[w_name]:
                    ns_o, _k_o, n_o = o_key
                    if o_key not in matched_wrk_wl_by_owner[w_name]:
                        wn = own_w.get((ns_o, n_o))
                        if wn:
                            matched_wrk_wl_by_owner[w_name][o_key] = wn
                        else:
                            for fk_ns, fk_wn in fin_w:
                                if fk_ns == ns_o and _workload_name_matches_owner(fk_wn, _k_o, n_o):
                                    matched_wrk_wl_by_owner[w_name][o_key] = fk_wn
                                    break
            except Exception:
                pass
        return snap

    def _print_mk_status(snap: MultiKueueStatusSnapshot | None, wall_elapsed: float, note: str = "") -> None:
        if snap is None:
            print(f"  [t={wall_elapsed:6.1f}s] Polling MultiKueue federation ({note or 'in progress'})...", flush=True)
            return
        w_parts = []
        for w_name in mk_bundle.worker_order:
            ws = snap.worker_statuses.get(w_name)
            disp = snap.dispatched_by_worker.get(w_name, 0)
            down_tag = "[DOWN]" if w_name in offline_workers else ""
            if ws is not None:
                w_parts.append(f"{w_name}{down_tag}(disp={disp},adm={ws.workloads_admitted},pods={ws.pods_running}r)")
            else:
                w_parts.append(f"{w_name}{down_tag}(disp={disp})")
        ms = snap.manager_status
        suffix = f" | {note}" if note else ""
        print(
            f"  [t={wall_elapsed:6.1f}s] Sub {submitted_count}/{total_planned} | "
            f"Mgr adm={ms.workloads_admitted} pend={ms.workloads_pending} fin={ms.workloads_finished} | "
            f"{' '.join(w_parts)}{suffix}",
            flush=True,
        )

    def _all_workloads_finished() -> bool:
        for o_key in submitted_mgr_owners:
            if o_key in cancelled_mgr_owners:
                continue
            wn = matched_mgr_wl_by_owner.get(o_key)
            if not wn or (o_key[0], wn) not in ever_finished_mgr_sched:
                return False
        if not finite_mgr_init_set.issubset(ever_finished_mgr_init):
            return False
        for w_name in mk_bundle.worker_order:
            if w_name in offline_workers:
                continue
            if not finite_wrk_init_sets[w_name].issubset(ever_finished_wrk_init[w_name]):
                return False
            for o_key in submitted_wrk_owners[w_name]:
                if o_key in cancelled_wrk_owners[w_name]:
                    continue
                wn = matched_wrk_wl_by_owner[w_name].get(o_key)
                if not wn or (o_key[0], wn) not in ever_finished_wrk_sched[w_name]:
                    return False
        return True

    def _execute_delete(cluster_key: str, del_ev: ScheduledWorkflowDeletion, wall_elapsed: float) -> None:
        target_mgr = mgr if cluster_key == "management" else federation.workers[cluster_key]
        if cluster_key != "management" and cluster_key in offline_workers:
            return
        del_path = _delete_rest_path(
            del_ev.manifest_api_version, del_ev.manifest_kind, del_ev.namespace, del_ev.applied_name
        )
        target_mgr.api_delete(del_path, ignore_not_found=True)
        o_key = (del_ev.namespace, del_ev.manifest_kind or del_ev.object_kind, del_ev.applied_name)
        if cluster_key == "management":
            cancelled_mgr_owners.add(o_key)
        else:
            cancelled_wrk_owners[cluster_key].add(o_key)
        print(
            f"  - [t={wall_elapsed:.2f}s wall / {cluster_key}] Deleted {del_ev.object_kind} "
            f"'{del_ev.namespace}/{del_ev.applied_name}'",
            flush=True,
        )

    try:
        while not stop_requested:
            now_mono = time.monotonic()
            wall_elapsed = now_mono - t0_mono

            if max_run_seconds is not None and max_run_seconds > 0 and wall_elapsed >= max_run_seconds:
                snap = _poll_and_update_progress()
                _print_mk_status(snap, wall_elapsed, note="run duration reached")
                stop_reason = "duration_reached"
                break

            due_infra: list[tuple[str, ScheduledInfraEvent]] = []
            while infra_heap and infra_heap[0][0] <= (time.monotonic() - t0_mono):
                _, c_key, _, ie = heapq.heappop(infra_heap)
                due_infra.append((c_key, ie))
            if due_infra:
                for c_key, ie in due_infra:
                    _execute_multikueue_infra_event(
                        federation=federation,
                        mk_bundle=mk_bundle,
                        target_cluster=c_key,
                        ie=ie,
                        wall_elapsed=time.monotonic() - t0_mono,
                        queue_trackers=queue_trackers,
                        cached_snapshots=cached_snapshots,
                        offline_workers=offline_workers,
                    )
                continue

            now_el = time.monotonic() - t0_mono
            if delete_heap and delete_heap[0][0] <= now_el:
                _, c_key, _, del_ev = heapq.heappop(delete_heap)
                _execute_delete(c_key, del_ev, now_el)
                continue

            if create_heap:
                due_by_cluster: dict[str, list[ScheduledWorkflowItem]] = {}
                requeue_items: list[tuple[float, str, int, ScheduledWorkflowItem]] = []
                while create_heap and create_heap[0][0] <= now_el + 1e-9:
                    t_w, c_key, s_i, it = heapq.heappop(create_heap)
                    gate = fifo_gate_by_cluster.get(c_key, 0.0)
                    if now_el < gate:
                        requeue_items.append((t_w, c_key, s_i, it))
                    else:
                        due_by_cluster.setdefault(c_key, []).append(it)
                for req_it in requeue_items:
                    heapq.heappush(create_heap, req_it)

                if due_by_cluster:
                    for c_key, batch in sorted(due_by_cluster.items()):
                        batch.sort(key=lambda x: (round(x.target_wall_offset_sec, 6), x.creation_epoch, x.seq))
                        distinct_c: list[float] = []
                        for x in batch:
                            cs = round(float(x.creation_epoch), 3)
                            if not distinct_c or abs(cs - distinct_c[-1]) > 1e-3:
                                distinct_c.append(cs)
                        if (
                            1 < len(distinct_c) <= 12
                            and len(batch) <= 24
                            and (max_run_seconds is None or max_run_seconds >= len(distinct_c) * 2.5)
                        ):
                            groups: list[list[ScheduledWorkflowItem]] = []
                            for x in batch:
                                if not groups or abs(float(x.creation_epoch) - float(groups[-1][0].creation_epoch)) > 1e-3:
                                    groups.append([x])
                                else:
                                    groups[-1].append(x)
                            apply_now = groups[0]
                            for grp in groups[1:]:
                                for x in grp:
                                    heapq.heappush(create_heap, (x.target_wall_offset_sec, c_key, x.seq, x))
                            fifo_gate_by_cluster[c_key] = (time.monotonic() - t0_mono) + max(
                                0.05, 1.02 - (time.time() % 1.0)
                            )
                        else:
                            apply_now = batch

                        target_mgr = mgr if c_key == "management" else federation.workers[c_key]
                        target_mgr.apply_manifests_parallel(
                            [x.manifest for x in apply_now],
                            max_workers=min(24, max(1, len(apply_now))),
                        )
                        submitted_count += len(apply_now)
                        total_pods_submitted += sum(x.pod_count for x in apply_now)
                        for x in apply_now:
                            ap_name = str((x.manifest.get("metadata") or {}).get("name") or x.name)
                            ap_kind = str(x.manifest.get("kind") or x.object_kind)
                            o_k = (x.namespace, ap_kind, ap_name)
                            if c_key == "management":
                                submitted_mgr_owners.append(o_k)
                            else:
                                submitted_wrk_owners[c_key].append(o_k)
                        cur_el = time.monotonic() - t0_mono
                        if len(apply_now) == 1:
                            it0 = apply_now[0]
                            print(
                                f"  + [t={cur_el:.2f}s wall / {c_key}] Created {it0.object_kind} "
                                f"'{it0.namespace}/{it0.name}' (queue={it0.local_queue_name or '-'}, "
                                f"pods={it0.pod_count}, pod_exec={it0.compressed_duration_sec:.2f}s)",
                                flush=True,
                            )
                        else:
                            print(
                                f"  + [t={cur_el:.2f}s wall / {c_key}] Created batch of {len(apply_now)} workflow(s) "
                                f"('{apply_now[0].name}' .. '{apply_now[-1].name}', pods={sum(x.pod_count for x in apply_now)})",
                                flush=True,
                            )
                    continue

            now_mono = time.monotonic()
            due_status = now_mono >= next_status_mono
            need_poll = (
                (not create_heap and not delete_heap)
                or bool(finite_mgr_init_set)
                or any(finite_wrk_init_sets.values())
            )
            due_poll = need_poll and now_mono >= next_poll_mono
            if due_status or due_poll:
                snap = _poll_and_update_progress()
                status_printed = False
                if due_status:
                    _print_mk_status(snap, now_mono - t0_mono)
                    status_printed = True
                    while next_status_mono <= now_mono:
                        next_status_mono += status_interval_sec
                while next_poll_mono <= now_mono:
                    next_poll_mono += poll_interval_sec

                if not create_heap and not delete_heap:
                    if not wait_for_completion:
                        if not status_printed:
                            _print_mk_status(snap, now_mono - t0_mono)
                        print("==> All MultiKueue scenario workflows submitted (--no-wait-for-completion).", flush=True)
                        stop_reason = "completed"
                        break
                    if not infra_heap and _all_workloads_finished():
                        if not status_printed:
                            _print_mk_status(snap, now_mono - t0_mono)
                        print(
                            f"==> All MultiKueue federation workloads completed ({submitted_count} submitted, "
                            f"{len(finite_mgr_init_set)} finite t0).",
                            flush=True,
                        )
                        stop_reason = "completed"
                        break

            now_mono = time.monotonic()
            wall_elapsed = now_mono - t0_mono
            wake_candidates = [next_status_mono - now_mono]
            if (not create_heap and not delete_heap) or finite_mgr_init_set or any(finite_wrk_init_sets.values()):
                wake_candidates.append(next_poll_mono - now_mono)
            if create_heap:
                wake_candidates.append(
                    max(create_heap[0][0], fifo_gate_by_cluster.get(create_heap[0][1], 0.0)) - wall_elapsed
                )
            if infra_heap:
                wake_candidates.append(infra_heap[0][0] - wall_elapsed)
            if delete_heap:
                wake_candidates.append(delete_heap[0][0] - wall_elapsed)
            if max_run_seconds is not None and max_run_seconds > 0:
                wake_candidates.append(max_run_seconds - wall_elapsed)
            time.sleep(min(max(0.01, min(wake_candidates)), 1.0))

    finally:
        signal.signal(signal.SIGINT, old_sigint)
        signal.signal(signal.SIGTERM, old_sigterm)

    end_epoch = time.time()
    return ReplayResult(
        start_epoch=start_epoch,
        end_epoch=end_epoch,
        submitted_count=submitted_count,
        total_pods=total_pods_submitted,
        stop_reason="interrupted" if stop_requested else stop_reason,
        signal_num=received_signal if stop_requested else None,
    )


def print_multikueue_dry_run(mk_bundle: MultiKueueScenarioBundle, args: Any, *, speedup: float, max_run_seconds: float | None) -> None:
    """Print complete MultiKueue federation plan without touching the host cluster."""
    topo = mk_bundle.topology
    mgr_b = mk_bundle.management
    print("================================================================================")
    print("  KUEUE-OPTIMIZER MULTIKUEUE TESTRUNNER — DRY RUN")
    print("================================================================================")
    print(f"  Scenario Directory      : {mk_bundle.scenario_dir}")
    print(f"  Manager Chamber         : {topo.manager_namespace} (port {topo.manager_apiserver_port})")
    print(f"  Worker Chambers ({topo.worker_count})   :")
    for w_spec in topo.workers:
        wb = mk_bundle.workers[w_spec.cluster_name]
        local_cnt = len(wb.local_initial_workloads)
        print(
            f"    - {w_spec.cluster_name} ({w_spec.chamber_namespace}, port {w_spec.apiserver_port}, "
            f"nodes={len(wb.bundle.nodes)}, local_t0={local_cnt}, sched={len(wb.bundle.scheduled_workflows)}, "
            f"infra_events={len(wb.bundle.scheduled_infra_events)})"
        )
    print(f"  Queueing Strategy       : {topo.queueing_strategy}")
    print(f"  Speedup / Duration      : {speedup:g}x / {max_run_seconds if max_run_seconds else 'until complete'}")
    print(
        f"  t0 MultiKueue Links     : {mk_bundle.total_initial_multikueue_workloads} "
        f"(worker-local t0: {mk_bundle.total_initial_worker_local_workloads})"
    )
    print(
        f"  Scheduled Workflows     : {mk_bundle.total_scheduled_workflows} "
        f"(mgr={len(mgr_b.scheduled_workflows)}, infra_events_mgr={len(mgr_b.scheduled_infra_events)})"
    )
    if mgr_b.kueue_configuration and mgr_b.kueue_configuration.multikueue_raw:
        mk_cfg = resolve_multikueue_config(scenario_multikueue=mgr_b.kueue_configuration.multikueue_raw, speedup=speedup)
        print(f"  Manager MultiKueue Cfg  : {mk_cfg.summary_str()}")
    print("================================================================================")
    if getattr(args, "dry_run_limit", 5) != 0:
        print(docs_to_pretty_yaml(mgr_b.prereq_and_queue_docs[: args.dry_run_limit]), end="")


def _wait_for_mk_scraper_barrier(
    scrape_dir: Path,
    proc: subprocess.Popen[str],
    *,
    expected_nodes: int,
    expected_cqs: int,
    expected_clusters: int = 0,
    timeout_sec: float = 45.0,
) -> None:
    """Wait until a chamber's cluster-scraper writes its t0 infra state."""
    infra_path = scrape_dir / "infra.json"
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"cluster-scraper exited with code {proc.returncode} (see {scrape_dir / 'scraper.log'})")
        if infra_path.is_file():
            try:
                text = infra_path.read_text(encoding="utf-8")
            except OSError:
                text = ""
            if (
                text.count('"kind":"Node"') >= expected_nodes
                and text.count('"kind":"ClusterQueue"') >= expected_cqs
                and text.count('"kind":"MultiKueueCluster"') >= expected_clusters
            ):
                time.sleep(0.25)
                return
        time.sleep(0.1)
    raise RuntimeError(f"Timed out waiting for cluster-scraper t0 barrier in {scrape_dir}")


def run_multikueue_testrunner(args: Any) -> int:
    """End-to-end entrypoint for replaying a MultiKueue scenario directory."""
    raw_prefix = (
        getattr(args, "namespace_prefix", None)
        or (args.namespace if args.namespace != DEFAULT_CHAMBER_NAMESPACE else DEFAULT_MULTIKUEUE_NAMESPACE_PREFIX)
    )
    ns_prefix = validate_dns_label(raw_prefix, "namespace prefix")
    base_port = int(getattr(args, "base_port", None) or args.port)
    override_q_strategy = getattr(args, "queueing_mode", "") or None
    if override_q_strategy:
        from chamber.parsers import normalize_queueing_strategy

        override_q_strategy = normalize_queueing_strategy(override_q_strategy)
    override_wl_ns = args.workload_namespace.strip() if args.workload_namespace else None

    status_interval_sec = parse_duration_seconds(args.status_interval) or 3.0
    min_pod_duration_sec = parse_duration_seconds(args.min_pod_duration) or 0.1
    default_exec_sec = parse_duration_seconds(args.default_exec_seconds) or DEFAULT_FALLBACK_EXEC_SEC
    infinite_pod_sec = parse_duration_seconds(args.infinite_pod_duration) or DEFAULT_INFINITE_POD_DURATION_SEC
    initial_window_sec = parse_duration_seconds(args.initial_window) or 1.0
    max_run_seconds = parse_duration_seconds(args.duration)
    infra_pods_ns = args.infra_pods_namespace.strip() or DEFAULT_INFRA_PODS_NAMESPACE

    mk_bundle = load_multikueue_scenario_bundle(
        scenario_dir=args.scenario_dir,
        namespace_prefix=ns_prefix,
        base_port=base_port,
        base_prometheus_port=args.prometheus_port,
        base_registry_port=args.registry_port,
        speedup=args.speedup,
        min_pod_duration_sec=min_pod_duration_sec,
        infinite_pod_duration_sec=infinite_pod_sec,
        default_exec_sec=default_exec_sec,
        initial_window_sec=initial_window_sec,
        skip_initial_offset=args.skip_initial_offset,
        pause_image_override=args.pause_image,
        override_workload_namespace=override_wl_ns,
        override_queueing_strategy=override_q_strategy,
        override_cq_fair_sharing_preemption=args.cq_fair_sharing_preemption,
        infra_pods_namespace=infra_pods_ns,
        interrupted_duration_multiplier=args.interrupted_duration_multiplier,
        interrupted_duration_override=args.interrupted_duration_override,
        missing_duration_policy=args.missing_duration_policy,
    )

    if args.dry_run:
        print_multikueue_dry_run(mk_bundle, args, speedup=args.speedup, max_run_seconds=max_run_seconds)
        return 0

    mgr_cfg = mk_bundle.management.kueue_configuration
    if args.skip_chamber_deploy and not args.cleanup_workloads and args.fair_sharing is not None:
        raise ValueError(
            "--fair-sharing / --no-fair-sharing cannot be combined with --skip-chamber-deploy "
            "because Kueue's controller configuration is only applied when deploying a chamber."
        )
    cli_fs = resolve_fair_sharing_arg(
        args.fair_sharing,
        args.skip_chamber_deploy and not args.cleanup_workloads,
        None,  # type: ignore[arg-type]
        scenario_default=mgr_cfg.fair_sharing_enabled if mgr_cfg is not None else None,
    )
    fs_strats = (
        parse_fair_sharing_strategies(args.fair_sharing_strategies)
        if args.fair_sharing_strategies is not None
        else (mgr_cfg.fair_sharing_strategies if mgr_cfg is not None else DEFAULT_FAIR_SHARING_PREEMPTION_STRATEGIES)
    )
    cli_afs = resolve_admission_fair_sharing_config(
        enabled=args.admission_fair_sharing,
        raw_usage_half_life=args.afs_usage_half_life,
        raw_usage_sampling_interval=args.afs_sampling_interval,
        resource_weights=args.afs_resource_weights,
        scenario_afs=None,
        speedup=args.speedup,
        max_run_seconds=max_run_seconds,
    )
    cli_wfpr = resolve_wait_for_pods_ready_config(
        enabled=args.wait_for_pods_ready,
        raw_timeout=args.wait_for_pods_ready_timeout,
        raw_recovery_timeout=args.wait_for_pods_ready_recovery_timeout,
        raw_unscheduled_timeout=args.wait_for_pods_ready_unscheduled_timeout,
        block_admission=args.wait_for_pods_ready_block_admission,
        requeuing_timestamp=args.wait_for_pods_ready_requeue_timestamp,
        backoff_limit_count=args.wait_for_pods_ready_backoff_limit,
        raw_backoff_base=args.wait_for_pods_ready_backoff_base,
        raw_backoff_max=args.wait_for_pods_ready_backoff_max,
        speedup=args.speedup,
        max_run_seconds=max_run_seconds,
        min_wall_timeout=args.wait_for_pods_ready_min_timeout,
        cap_to_duration=args.wait_for_pods_ready_cap_to_duration,
    )
    cli_mk_cfg = resolve_multikueue_config(
        raw_worker_lost_timeout=getattr(args, "worker_lost_timeout", None),
        raw_gc_interval=getattr(args, "multikueue_gc_interval", None),
        speedup=args.speedup,
    )
    cli_fg = parse_feature_gates_arg(args.kueue_feature_gates)

    shared_cfg_kw = {
        "args": args,
        "speedup": args.speedup,
        "max_run_seconds": max_run_seconds,
        "default_fair_sharing": cli_fs,
        "fair_sharing_strategies": fs_strats,
        "cli_wfpr_cfg": cli_wfpr,
        "cli_afs_cfg": cli_afs if cli_afs.enabled else None,
        "cli_mk_cfg": cli_mk_cfg if cli_mk_cfg.configured else None,
        "cli_feature_gates": cli_fg,
    }
    manager_kwargs = _resolve_chamber_config_kwargs(mgr_cfg, is_manager=True, **shared_cfg_kw)
    worker_kwargs = {
        w_name: _resolve_chamber_config_kwargs(
            mk_bundle.workers[w_name].bundle.kueue_configuration, is_manager=False, **shared_cfg_kw
        )
        for w_name in mk_bundle.worker_order
    }

    federation = create_multikueue_federation(
        mk_bundle.topology,
        scrape_interval=args.scrape_interval,
        registry_memory_limit=args.registry_memory_limit,
        kueue_image=args.kueue_image,
        kueue_build_dir=args.kueue_build_dir,
        kueue_integrations_frameworks=CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS,
        manager_chamber_kwargs=manager_kwargs,
        worker_chamber_kwargs=worker_kwargs,
    )

    should_cleanup = not args.no_cleanup
    worker_nodes = {w: mk_bundle.workers[w].bundle.nodes for w in mk_bundle.worker_order}
    cached_snapshots: dict[str, dict[str, Any] | None] = {}
    offline_workers: set[str] = set()

    with managed_multikueue_chambers(
        federation,
        skip_deploy=args.skip_chamber_deploy,
        should_cleanup=should_cleanup,
        worker_initial_nodes=worker_nodes,
    ):
        (
            _mgr_wl_map,
            finite_mgr_init_keys,
            finite_wrk_init_keys,
            held_t0_pods,
            saved_t0_stages,
        ) = _setup_and_activate_federation(federation, mk_bundle)
        for w_name in mk_bundle.worker_order:
            w_mgr = federation.workers[w_name]
            cached_snapshots[w_name] = load_or_fetch_cluster_snapshot(
                "", w_mgr.chamber_namespace, kubeconfig_path=str(w_mgr.kubeconfig_path)
            )

        scraper_procs: list[tuple[str, Path, subprocess.Popen[str], Any]] = []
        replay_started = False
        try:
            scrape_root_str = str(getattr(args, "scrape_output_dir", "") or "").strip()
            if scrape_root_str:
                scrape_root = Path(scrape_root_str).resolve()
                scraper_bin = Path(args.scraper_bin).resolve()
                if not scraper_bin.is_file():
                    raise RuntimeError(
                        f"cluster-scraper binary not found at {scraper_bin}; build it with 'make scraper-build'"
                    )
                child_env = dict(os.environ)
                if args.scrape_hash_names and not child_env.get("KUEUE_OPTIMIZER_HASH_SALT"):
                    child_env["KUEUE_OPTIMIZER_HASH_SALT"] = "kueue-optimizer-multikueue-shared-salt"

                scrape_targets = [
                    ("management", federation.manager, mk_bundle.management, len(mk_bundle.management.multikueue_clusters)),
                    *[
                        (w_n, federation.workers[w_n], mk_bundle.workers[w_n].bundle, 0)
                        for w_n in mk_bundle.worker_order
                    ],
                ]
                for c_name, c_mgr, c_bundle, exp_mk_cnt in scrape_targets:
                    s_dir = scrape_root / c_name
                    s_dir.mkdir(parents=True, exist_ok=True)
                    for st_f in ("infra.json", "workflows.json", "execution-time.json", "scraper.log"):
                        p = s_dir / st_f
                        if p.exists():
                            p.unlink()
                    cmd = [
                        str(scraper_bin),
                        "--kubeconfig",
                        str(c_mgr.kubeconfig_path),
                        "--cluster-name",
                        c_name,
                        "--output-dir",
                        str(s_dir),
                        "--interval",
                        str(args.scrape_interval_sec),
                        "--qps",
                        "500",
                        "--burst",
                        "1000",
                    ]
                    if args.scrape_hash_names:
                        cmd.append("--hash-names")
                    log_fh = (s_dir / "scraper.log").open("w", encoding="utf-8")
                    proc = subprocess.Popen(cmd, stdout=log_fh, stderr=subprocess.STDOUT, text=True, env=child_env)
                    scraper_procs.append((c_name, s_dir, proc, log_fh))

                for c_name, s_dir, proc, _ in scraper_procs:
                    c_bundle = mk_bundle.management if c_name == "management" else mk_bundle.workers[c_name].bundle
                    exp_mk = len(c_bundle.multikueue_clusters) if c_name == "management" else 0
                    _wait_for_mk_scraper_barrier(
                        s_dir,
                        proc,
                        expected_nodes=len(c_bundle.nodes),
                        expected_cqs=len(c_bundle.cluster_queue_names),
                        expected_clusters=exp_mk,
                    )
                print(
                    f"==> Started {len(scraper_procs)} cluster-scraper instance(s) under {scrape_root} at t0.",
                    flush=True,
                )

            _release_t0_pod_completion_hold(federation, held_t0_pods, saved_t0_stages)
            saved_t0_stages = {}
            replay_started = True
            replay_result = run_multikueue_scenario_replay(
                federation,
                mk_bundle,
                speedup=args.speedup,
                max_run_seconds=max_run_seconds,
                status_interval_sec=status_interval_sec,
                wait_for_completion=args.wait_for_completion,
                finite_mgr_initial_wl_keys=finite_mgr_init_keys,
                cached_snapshots=cached_snapshots,
                offline_workers=offline_workers,
                finite_worker_initial_wl_keys=finite_wrk_init_keys,
            )
        finally:
            if saved_t0_stages:
                try:
                    _restore_worker_pod_complete_stages(federation, saved_t0_stages)
                except Exception:
                    pass
            if scraper_procs:
                if replay_started:
                    time.sleep(1.5)
                for _cn, _sd, proc, _fh in scraper_procs:
                    if proc.poll() is None:
                        proc.send_signal(signal.SIGTERM)
                for _cn, _sd, proc, log_fh in scraper_procs:
                    try:
                        if proc.poll() is None:
                            proc.wait(timeout=15.0)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait(timeout=5.0)
                    finally:
                        log_fh.close()
                print(f"==> Stopped and flushed {len(scraper_procs)} cluster-scraper instance(s).", flush=True)

        if args.metrics_report and not replay_result.interrupted:
            # Wait briefly for trailing Prometheus scrapes across healthy chambers before reporting.
            scrape_wait = parse_duration_seconds(args.scrape_interval) or 10.0
            time.sleep(min(max(2.0, scrape_wait * 0.35), 4.0))
            query_end_epoch = time.time()

            def _connect_prom(cm: ChamberManager) -> str | None:
                try:
                    cm.ensure_prometheus_connection()
                    return f"http://127.0.0.1:{cm.prometheus_port}"
                except Exception:
                    return None

            mgr_prom_url = _connect_prom(federation.manager)
            manager_target = WorkerTarget(
                cluster_name="manager",
                chamber_namespace=federation.topology.manager_namespace,
                prometheus_url=mgr_prom_url,
                kubeconfig_path=str(federation.manager.kubeconfig_path),
            )
            worker_targets: list[WorkerTarget] = []
            for w_spec, w_mgr in federation.ordered_workers:
                w_prom_url = _connect_prom(w_mgr)
                worker_targets.append(
                    WorkerTarget(
                        cluster_name=w_spec.cluster_name,
                        chamber_namespace=w_spec.chamber_namespace,
                        prometheus_url=w_prom_url,
                        kubeconfig_path=str(w_mgr.kubeconfig_path),
                    )
                )

            bundle_metrics = collect_multikueue_metrics(
                worker_targets=worker_targets,
                manager_target=manager_target,
                start_epoch=replay_result.start_epoch,
                end_epoch=replay_result.end_epoch,
                query_end_epoch=query_end_epoch,
                step=1.0,
                pre_collected_snapshots=cached_snapshots,
            )
            report = compute_multikueue_report(
                bundle_metrics,
                manager_namespace=federation.topology.manager_namespace,
                workload_namespace=mk_bundle.management.primary_workload_namespace,
                queueing_strategy=mk_bundle.topology.queueing_strategy,
                jobset_count=replay_result.submitted_count,
                total_pods=replay_result.total_pods,
            )
            print_multikueue_report(report)
            json_out_str = str(getattr(args, "metrics_json_out", "") or "").strip()
            if json_out_str:
                out_p = Path(json_out_str).resolve()
                out_p.parent.mkdir(parents=True, exist_ok=True)
                out_p.write_text(json.dumps(report, indent=2), encoding="utf-8")
                print(f"Wrote MultiKueue metrics JSON to {out_p}", flush=True)

    return replay_result.exit_code
