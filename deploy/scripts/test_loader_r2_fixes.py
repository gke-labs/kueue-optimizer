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
"""Regression tests for PR #28 Round 2 loader, MultiKueue loader, validation, controller config & scrape interval fixes."""

from __future__ import annotations

import contextlib
from datetime import datetime, timedelta, timezone
import io
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
from typing import Any
import unittest
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from chamber.manifests import KueueScenarioConfiguration  # noqa: E402
from chamber.parsers import normalize_scrape_interval as parser_normalize_scrape_interval  # noqa: E402
from chamber.scenario import (  # noqa: E402
    ExecutionTimeIndex,
    WorkloadExecutionInfo,
    WorkflowPodTemplate,
    extract_workflow_podset_shapes,
    has_kueue_queue_or_domain,
    index_execution_times,
    iter_workflow_pod_templates,
)
from runner import loader as loader_mod  # noqa: E402
from runner import multikueue_loader as mk_loader_mod  # noqa: E402
from runner import outline as outline_mod  # noqa: E402
from scenario_readme import analysis as readme_analysis_mod  # noqa: E402
from runner.controller_config import (  # noqa: E402
    has_cli_controller_override,
    resolve_chamber_controller_config,
)
from runner.loader import (  # noqa: E402
    InitialPodSpec,
    InitialWorkloadPodGroup,
    _AdmittedInitialCandidate,
    _InitialBuildOptions,
    _ParsedInfra,
    _build_initial_workloads_and_pods,
    _extract_multikueue_workflow_fields,
    _match_initial_pods_to_candidates,
    load_scenario_bundle,
)
from runner.multikueue_loader import (  # noqa: E402
    _manager_chamber_namespace,
    _match_initial_links,
    _worker_chamber_namespace,
    ensure_multikueue_cluster_kubeconfig,
    load_multikueue_scenario_bundle,
    plan_multikueue_chambers,
)
from runner.scrape_interval import (  # noqa: E402
    default_scrape_interval,
    normalize_scrape_interval,
    planned_active_raw_span_sec,
    planned_replay_seconds,
    scrape_interval_explicitly_set,
)
from runner.validation import (  # noqa: E402
    MULTIKUEUE_CONTROLLER_NAME,
    _extract_existing_pod_exec_seconds,
    _inject_pod_execution_time_and_sanitize_workflow,
)
import testrunner  # noqa: E402

_T0 = datetime(2026, 3, 1, 0, 0, 0, tzinfo=timezone.utc)


def _ts(offset_sec: float) -> str:
    dt = _T0 + timedelta(seconds=offset_sec)
    if dt.microsecond:
        return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_jsonl(path: Path, events: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for ev in events:
            fh.write(json.dumps(ev) + "\n")


def _node_ev(name: str, cpu: str = "8", mem: str = "32Gi", offset: float = 0.0) -> dict[str, Any]:
    return {
        "timestamp": _ts(offset),
        "eventType": "New",
        "payload": {
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": name, "labels": {"kubernetes.io/hostname": name}},
            "status": {
                "capacity": {"cpu": cpu, "memory": mem, "pods": "110"},
                "allocatable": {"cpu": cpu, "memory": mem, "pods": "110"},
                "conditions": [{"type": "Ready", "status": "True"}],
            },
        },
    }


def _ns_ev(name: str, offset: float = 0.0) -> dict[str, Any]:
    return {
        "timestamp": _ts(offset),
        "eventType": "New",
        "payload": {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": name}},
    }


def _rf_ev(name: str = "rf1", offset: float = 0.0) -> dict[str, Any]:
    return {
        "timestamp": _ts(offset),
        "eventType": "New",
        "payload": {"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": {"name": name}, "spec": {}},
    }


def _cq_ev(name: str, *, rf: str = "rf1", admission_checks: list[str] | None = None, offset: float = 0.0) -> dict[str, Any]:
    spec: dict[str, Any] = {
        "resourceGroups": [
            {
                "coveredResources": ["cpu", "memory", "pods"],
                "flavors": [
                    {
                        "name": rf,
                        "resources": [
                            {"name": "cpu", "nominalQuota": "64"},
                            {"name": "memory", "nominalQuota": "256Gi"},
                            {"name": "pods", "nominalQuota": "100"},
                        ],
                    }
                ],
            }
        ]
    }
    if admission_checks:
        spec["admissionChecksStrategy"] = {"admissionChecks": [{"name": ac} for ac in admission_checks]}
    return {
        "timestamp": _ts(offset),
        "eventType": "New",
        "payload": {"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue", "metadata": {"name": name}, "spec": spec},
    }


def _lq_ev(name: str, ns: str, cq: str, offset: float = 0.0) -> dict[str, Any]:
    return {
        "timestamp": _ts(offset),
        "eventType": "New",
        "payload": {
            "apiVersion": "kueue.x-k8s.io/v1beta2",
            "kind": "LocalQueue",
            "metadata": {"name": name, "namespace": ns},
            "spec": {"clusterQueue": cq},
        },
    }


def _mk_ac_ev(name: str = "mk-ac", offset: float = 0.0, ev_type: str = "New") -> dict[str, Any]:
    return {
        "timestamp": _ts(offset),
        "eventType": ev_type,
        "payload": {
            "apiVersion": "kueue.x-k8s.io/v1beta2",
            "kind": "AdmissionCheck",
            "metadata": {"name": name},
            "spec": {
                "controllerName": MULTIKUEUE_CONTROLLER_NAME,
                "parameters": {"apiGroup": "kueue.x-k8s.io", "kind": "MultiKueueConfig", "name": "mk-cfg"},
            },
        },
    }


def _mk_cfg_ev(clusters: list[str], name: str = "mk-cfg", offset: float = 0.0) -> dict[str, Any]:
    return {
        "timestamp": _ts(offset),
        "eventType": "New",
        "payload": {
            "apiVersion": "kueue.x-k8s.io/v1beta2",
            "kind": "MultiKueueConfig",
            "metadata": {"name": name},
            "spec": {"clusters": clusters},
        },
    }


def _mk_cluster_ev(
    name: str,
    *,
    secret_name: str | None = None,
    offset: float = 0.0,
    ev_type: str = "New",
) -> dict[str, Any]:
    spec: dict[str, Any] = {}
    if secret_name is not None:
        spec = {"clusterSource": {"kubeConfig": {"locationType": "Secret", "location": secret_name}}}
    return {
        "timestamp": _ts(offset),
        "eventType": ev_type,
        "payload": {
            "apiVersion": "kueue.x-k8s.io/v1beta2",
            "kind": "MultiKueueCluster",
            "metadata": {"name": name},
            "spec": spec,
        },
    }


def _job_obj(
    name: str,
    *,
    ns: str = "ns1",
    lq: str = "lq1",
    suspend: bool = False,
    creation_off: float = -10.0,
    labels: dict[str, str] | None = None,
    annotations: dict[str, str] | None = None,
    managed_by: str | None = None,
    cpu: str = "2",
) -> dict[str, Any]:
    lbls = {"kueue.x-k8s.io/queue-name": lq}
    if labels:
        lbls.update(labels)
    spec: dict[str, Any] = {
        "suspend": suspend,
        "parallelism": 1,
        "completions": 1,
        "template": {
            "spec": {
                "restartPolicy": "Never",
                "containers": [{"name": "c", "image": "pause", "resources": {"requests": {"cpu": cpu, "memory": "4Gi"}}}],
            }
        },
    }
    if managed_by:
        spec["managedBy"] = managed_by
    meta: dict[str, Any] = {"name": name, "namespace": ns, "creationTimestamp": _ts(creation_off), "labels": lbls}
    if annotations:
        meta["annotations"] = dict(annotations)
    return {"apiVersion": "batch/v1", "kind": "Job", "metadata": meta, "spec": spec}


def _pod_infra_ev(
    name: str,
    *,
    ns: str = "ns1",
    placement: str = "w1-n0",
    offset: float = 0.0,
    cpu: str = "2",
    workload_name: str = "",
    owner_kind: str = "",
    owner_name: str = "",
    labels: dict[str, str] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "apiVersion": "v1",
        "kind": "Pod",
        "name": name,
        "namespace": ns,
        "placement": placement,
        "resourceRequest": {"cpu": cpu, "memory": "4Gi"},
    }
    if workload_name:
        payload["workloadName"] = workload_name
    if owner_kind:
        payload["ownerKind"] = owner_kind
    if owner_name:
        payload["ownerName"] = owner_name
    if labels:
        payload["metadata"] = {"name": name, "namespace": ns, "labels": dict(labels)}
    return {"timestamp": _ts(offset), "eventType": "New", "payload": payload}


def _wf_ev(
    obj: dict[str, Any],
    *,
    offset: float = 0.0,
    ev_type: str = "New",
    wl_state: str = "Admitted",
    lq: str = "lq1",
    extra_payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    meta = obj.get("metadata") or {}
    payload: dict[str, Any] = {
        "objectKind": obj["kind"],
        "name": meta["name"],
        "namespace": meta.get("namespace", "ns1"),
        "localQueueName": lq,
        "creationTime": meta.get("creationTimestamp", _ts(offset)),
        "object": obj,
    }
    if extra_payload:
        payload.update(extra_payload)
    return {"timestamp": _ts(offset), "eventType": ev_type, "workloadState": wl_state, "payload": payload}


def _exec_ev(
    wl_name: str,
    owner_name: str,
    *,
    ns: str = "ns1",
    owner_kind: str = "Job",
    lq: str = "lq1",
    cq: str = "cq1",
    ev_type: str = "Admitted",
    offset: float = 0.0,
    creation_off: float | None = -10.0,
    assigned_cluster: str = "",
    mk_origin: str = "",
    prebuilt_wl: str = "",
    duration_sec: float | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "workloadName": wl_name,
        "namespace": ns,
        "ownerKind": owner_kind,
        "ownerName": owner_name,
        "localQueueName": lq,
        "clusterQueueName": cq,
    }
    if creation_off is not None:
        payload["creationTime"] = _ts(creation_off)
    if assigned_cluster:
        payload["assignedClusterName"] = assigned_cluster
    if mk_origin:
        payload["multiKueueOrigin"] = mk_origin
    if prebuilt_wl:
        payload["prebuiltWorkloadName"] = prebuilt_wl
    if duration_sec is not None:
        payload["durationSeconds"] = duration_sec
        payload["trueDurationSeconds"] = duration_sec
    return {"timestamp": _ts(offset), "eventType": ev_type, "payload": payload}


class TestLoaderAndMultiKueueR2Fixes(unittest.TestCase):
    """Covers #7, #15, #25, #26, and #28 from the PR #28 Round 2 review."""

    # --- #7 Blocking: t0 failover assigned_cluster_history[0] ---

    def test_t0_failover_uses_initial_assigned_cluster_history_not_last_write(self) -> None:
        """#7: A t0 workload failing over worker-01 -> worker-02 must bootstrap & link on worker-01 at t0."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Management cluster: t0 workload admitted on worker-01 at t0, fails over to worker-02 at t+10s.
            _write_jsonl(
                root / "management" / "infra.json",
                [
                    _ns_ev("ns1"),
                    _rf_ev("rf1"),
                    _mk_ac_ev("mk-ac"),
                    _mk_cfg_ev(["worker-01", "worker-02"]),
                    _mk_cluster_ev("worker-01", secret_name="sec-w1"),
                    _mk_cluster_ev("worker-02", secret_name="sec-w2"),
                    _cq_ev("cq1", admission_checks=["mk-ac"]),
                    _lq_ev("lq1", "ns1", "cq1"),
                ],
            )
            _write_jsonl(
                root / "management" / "workflows.json",
                [
                    _wf_ev(
                        _job_obj("failover-job", managed_by=MULTIKUEUE_CONTROLLER_NAME),
                        offset=0.0,
                        wl_state="Admitted",
                        extra_payload={"workloadName": "job-failover-job-11111"},
                    )
                ],
            )
            _write_jsonl(
                root / "management" / "execution-time.json",
                [
                    _exec_ev(
                        "job-failover-job-11111",
                        "failover-job",
                        offset=-5.0,
                        assigned_cluster="worker-01",
                    ),
                    _exec_ev(
                        "job-failover-job-11111",
                        "failover-job",
                        ev_type="PartialExecution",
                        offset=10.0,
                        assigned_cluster="worker-01",
                        duration_sec=15.0,
                    ),
                    _exec_ev(
                        "job-failover-job-11111",
                        "failover-job",
                        ev_type="Admitted",
                        offset=12.0,
                        assigned_cluster="worker-02",
                    ),
                    _exec_ev(
                        "job-failover-job-11111",
                        "failover-job",
                        ev_type="FullExecution",
                        offset=30.0,
                        assigned_cluster="worker-02",
                        duration_sec=35.0,
                    ),
                ],
            )
            # worker-01 has the t0 running copy & pod.
            _write_jsonl(
                root / "worker-01" / "infra.json",
                [
                    _node_ev("w1-n0"),
                    _ns_ev("ns1"),
                    _rf_ev("rf1"),
                    _cq_ev("cq1"),
                    _lq_ev("lq1", "ns1", "cq1"),
                    _pod_infra_ev(
                        "failover-job-pod-0",
                        placement="w1-n0",
                        workload_name="job-failover-job-11111",
                        owner_kind="Job",
                        owner_name="failover-job",
                    ),
                ],
            )
            _write_jsonl(
                root / "worker-01" / "workflows.json",
                [
                    _wf_ev(
                        _job_obj(
                            "failover-job",
                            labels={
                                "kueue.x-k8s.io/multikueue-origin": "multikueue",
                                "kueue.x-k8s.io/prebuilt-workload-name": "job-failover-job-11111",
                            },
                        ),
                        offset=0.0,
                        wl_state="Admitted",
                    )
                ],
            )
            _write_jsonl(
                root / "worker-01" / "execution-time.json",
                [
                    _exec_ev(
                        "job-failover-job-11111",
                        "failover-job",
                        offset=-5.0,
                        mk_origin="multikueue",
                        prebuilt_wl="job-failover-job-11111",
                    )
                ],
            )
            # worker-02 is idle at t0.
            _write_jsonl(
                root / "worker-02" / "infra.json",
                [_node_ev("w2-n0"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            _write_jsonl(root / "worker-02" / "workflows.json", [])
            _write_jsonl(root / "worker-02" / "execution-time.json", [])

            mk_b = load_multikueue_scenario_bundle(root, skip_initial_offset=False)
            self.assertEqual(len(mk_b.management.initial_workloads), 1)
            self.assertEqual(mk_b.management.initial_workloads[0].assigned_cluster_name, "worker-01")
            self.assertEqual(len(mk_b.initial_links), 1)
            link = mk_b.initial_links[0]
            self.assertEqual(link.worker_cluster_name, "worker-01")
            self.assertIsNotNone(link.worker_iwl)
            assert link.worker_iwl is not None
            self.assertEqual([p.placement for p in link.worker_iwl.pods], ["w1-n0"])

    # --- #25 MultiKueue Loader fixes ---

    def test_match_initial_links_management_local_never_steals_worker_local(self) -> None:
        """#25a: is_mk_managed runs before scanning workers so mgmt-local t0 never steals worker-local t0."""
        def _iwl(
            wl_name: str,
            owner: str,
            cq: str,
            *,
            scraped: str = "",
            prebuilt: str = "",
            origin: str = "",
        ) -> InitialWorkloadPodGroup:
            return InitialWorkloadPodGroup(
                workload_name=wl_name,
                namespace="ns1",
                local_queue_name="lq1",
                cluster_queue_name=cq,
                owner_kind="Job",
                owner_name=owner,
                priority_class_name="",
                priority=None,
                is_tas=False,
                pods=[],
                workload_manifest={},
                workload_status={},
                multi_kueue_origin=origin,
                prebuilt_workload_name=prebuilt,
                scraped_workload_name=scraped,
            )

        mgr_stub = SimpleNamespace(
            initial_workloads=[_iwl("t0pg-job-0", "job-0", "cq-mgmt-local", scraped="job-job-0-aaaaa")],
            admission_checks={"mk-ac": _mk_ac_ev("mk-ac")["payload"]},
            prereq_and_queue_docs=[
                _cq_ev("cq-mk", admission_checks=["mk-ac"])["payload"],
                _cq_ev("cq-mgmt-local")["payload"],
            ],
        )
        w1_stub = SimpleNamespace(
            initial_workloads=[_iwl("t0pg-job-0", "job-0", "cq-w1", scraped="job-job-0-bbbbb")]
        )
        links, linked_keys = _match_initial_links(
            mgr_stub,  # type: ignore[arg-type]
            {"worker-01": w1_stub},  # type: ignore[dict-item]
            ["worker-01"],
            default_origin="multikueue",
        )
        self.assertEqual(links, [])
        self.assertEqual(linked_keys["worker-01"], set())

    def test_match_initial_links_excludes_synthetic_t0pg_and_prefers_exact_across_workers(self) -> None:
        """#25b/c: Synthetic t0pg-* never bypasses MK-marker guard; exact name pass scans all workers first."""
        def _iwl(
            wl_name: str,
            owner: str,
            cq: str,
            *,
            scraped: str = "",
            prebuilt: str = "",
            origin: str = "",
        ) -> InitialWorkloadPodGroup:
            return InitialWorkloadPodGroup(
                workload_name=wl_name,
                namespace="ns1",
                local_queue_name="lq1",
                cluster_queue_name=cq,
                owner_kind="Job",
                owner_name=owner,
                priority_class_name="",
                priority=None,
                is_tas=False,
                pods=[],
                workload_manifest={},
                workload_status={},
                multi_kueue_origin=origin,
                prebuilt_workload_name=prebuilt,
                scraped_workload_name=scraped,
            )

        mgr_stub = SimpleNamespace(
            initial_workloads=[_iwl("t0pg-shared-job", "shared-job", "cq-mk", scraped="job-shared-job-11111")],
            admission_checks={"mk-ac": _mk_ac_ev("mk-ac")["payload"]},
            prereq_and_queue_docs=[_cq_ev("cq-mk", admission_checks=["mk-ac"])["payload"]],
        )
        # worker-01 has an unrelated local job with the same owner_name & synthetic t0pg-shared-job.
        w1_stub = SimpleNamespace(
            initial_workloads=[_iwl("t0pg-shared-job", "shared-job", "cq-w1", scraped="job-shared-job-22222")]
        )
        # worker-02 has the exact MultiKueue copy.
        w2_stub = SimpleNamespace(
            initial_workloads=[
                _iwl(
                    "t0pg-shared-job",
                    "shared-job",
                    "cq-w2",
                    scraped="job-shared-job-11111",
                    prebuilt="job-shared-job-11111",
                    origin="multikueue",
                )
            ]
        )
        links, linked_keys = _match_initial_links(
            mgr_stub,  # type: ignore[arg-type]
            {"worker-01": w1_stub, "worker-02": w2_stub},  # type: ignore[dict-item]
            ["worker-01", "worker-02"],
            default_origin="multikueue",
        )
        self.assertEqual(len(links), 1)
        self.assertEqual(links[0].worker_cluster_name, "worker-02")
        assert links[0].worker_iwl is not None
        self.assertEqual(links[0].worker_iwl.prebuilt_workload_name, "job-shared-job-11111")
        self.assertEqual(linked_keys["worker-01"], set())
        self.assertEqual(linked_keys["worker-02"], {("ns1", "t0pg-shared-job")})

    def test_plan_multikueue_chambers_port_collisions_streaming_and_registry_port_explicit(self) -> None:
        """#25: Cross-port collision validation, O(1) streaming on cleanup, and registry_port_explicit propagation."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_jsonl(
                root / "management" / "infra.json",
                [
                    _ns_ev("ns1"),
                    _rf_ev("rf1"),
                    _mk_ac_ev("mk-ac"),
                    _mk_cfg_ev(["worker-01", "worker-02"]),
                    _mk_cluster_ev("worker-01", secret_name="sec-w1"),
                    _mk_cluster_ev("worker-02", secret_name="sec-w2"),
                    _cq_ev("cq1", admission_checks=["mk-ac"]),
                    _lq_ev("lq1", "ns1", "cq1"),
                ],
            )
            _write_jsonl(root / "management" / "workflows.json", [])
            _write_jsonl(root / "management" / "execution-time.json", [])
            for w in ("worker-01", "worker-02"):
                _write_jsonl(
                    root / w / "infra.json",
                    [_node_ev(f"{w}-n0"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
                )
                _write_jsonl(root / w / "workflows.json", [])
                _write_jsonl(root / w / "execution-time.json", [])

            # Overlapping apiserver and prometheus ports fail fast.
            with self.assertRaisesRegex(ValueError, "Port collision"):
                plan_multikueue_chambers(root, base_port=9090, base_prometheus_port=9091)
            # Overlapping apiserver and registry ports fail fast.
            with self.assertRaisesRegex(ValueError, "Port collision"):
                plan_multikueue_chambers(root, base_port=30500, base_prometheus_port=19090, base_registry_port=30501)

            # Streaming path does not call load_jsonl_events on NDJSON infra.json.
            with mock.patch.object(
                mk_loader_mod, "load_jsonl_events", side_effect=AssertionError("must stream infra.json")
            ):
                addrs = plan_multikueue_chambers(root, base_port=16500)
            self.assertEqual([a.cluster_key for a in addrs], ["management", "worker-01", "worker-02"])
            self.assertEqual(addrs[1].secret_name, "sec-w1")
            self.assertEqual(addrs[2].secret_name, "sec-w2")

            # registry_port_explicit is forwarded onto MultiKueueTopology.
            mk_default = load_multikueue_scenario_bundle(root, base_port=16500, base_registry_port=None)
            self.assertFalse(mk_default.topology.registry_port_explicit)
            mk_explicit = load_multikueue_scenario_bundle(root, base_port=16500, base_registry_port=30600)
            self.assertTrue(mk_explicit.topology.registry_port_explicit)
            self.assertEqual(mk_explicit.topology.manager_registry_port, 30600)

    def test_ensure_multikueue_cluster_kubeconfig_pops_cluster_profile_ref_and_aligns_updates(self) -> None:
        """#25: clusterProfileRef is popped (CEL ExactlyOneOf) and post-t0 Update location changes stay aligned."""
        prof_doc = {
            "apiVersion": "kueue.x-k8s.io/v1beta2",
            "kind": "MultiKueueCluster",
            "metadata": {"name": "worker-01"},
            "spec": {"clusterSource": {"clusterProfileRef": {"name": "fleet-prof"}}},
        }
        ensure_multikueue_cluster_kubeconfig(prof_doc, "multikueue-worker-01-kubeconfig")
        cs = prof_doc["spec"]["clusterSource"]
        self.assertNotIn("clusterProfileRef", cs)
        self.assertEqual(cs["kubeConfig"], {"locationType": "Secret", "location": "multikueue-worker-01-kubeconfig"})

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _write_jsonl(
                root / "management" / "infra.json",
                [
                    _ns_ev("ns1"),
                    _rf_ev("rf1"),
                    _mk_ac_ev("mk-ac"),
                    _mk_cfg_ev(["worker-01"]),
                    _mk_cluster_ev("worker-01", secret_name="secret-a", offset=0.0, ev_type="New"),
                    _mk_cluster_ev("worker-01", secret_name="secret-b", offset=5.0, ev_type="Update"),
                    _cq_ev("cq1", admission_checks=["mk-ac"]),
                    _lq_ev("lq1", "ns1", "cq1"),
                ],
            )
            _write_jsonl(root / "management" / "workflows.json", [])
            _write_jsonl(root / "management" / "execution-time.json", [])
            _write_jsonl(
                root / "worker-01" / "infra.json",
                [_node_ev("w1-n0"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            _write_jsonl(root / "worker-01" / "workflows.json", [])
            _write_jsonl(root / "worker-01" / "execution-time.json", [])

            mk_b = load_multikueue_scenario_bundle(root, skip_initial_offset=False)
            expected_sec = mk_b.workers["worker-01"].secret_name
            self.assertEqual(expected_sec, "secret-b")
            self.assertEqual(
                mk_b.management.multikueue_clusters["worker-01"]["spec"]["clusterSource"]["kubeConfig"]["location"],
                expected_sec,
            )
            post_mkc = next(
                ie for ie in mk_b.management.scheduled_infra_events if ie.object_kind == "MultiKueueCluster"
            )
            self.assertEqual(
                post_mkc.manifest["spec"]["clusterSource"]["kubeConfig"]["location"],
                expected_sec,
            )

    def test_multikueue_effective_start_convergence_reanchors_on_earlier_promoted_event(self) -> None:
        """#25: Pass 2 detects an earlier post-t0 arrival revealed when reloading a cluster at target_eff_start."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Management has its first post-t0 workflow at t0 + 10.0s.
            _write_jsonl(
                root / "management" / "infra.json",
                [
                    _ns_ev("ns1"),
                    _rf_ev("rf1"),
                    _mk_ac_ev("mk-ac"),
                    _mk_cfg_ev(["worker-01"]),
                    _mk_cluster_ev("worker-01", secret_name="sec-w1"),
                    _cq_ev("cq1", admission_checks=["mk-ac"]),
                    _lq_ev("lq1", "ns1", "cq1"),
                ],
            )
            _write_jsonl(
                root / "management" / "workflows.json",
                [
                    _wf_ev(
                        _job_obj("mgr-late", suspend=True, creation_off=10.0, managed_by=MULTIKUEUE_CONTROLLER_NAME),
                        offset=10.0,
                        wl_state="NotAdmitted",
                    )
                ],
            )
            _write_jsonl(root / "management" / "execution-time.json", [])

            # worker-01 has NO initial_not_admitted events, but has a local workflow first seen Admitted at
            # t0 + 0.5s with creation_off=8.0? Better: created at t0+8.0s, first seen Admitted at t0+8.0s ->
            # On Pass 0 worker-01 has a single job created at t0+8.0s (first seen Admitted at t0+8.0s),
            # wait: at eff_start=0.0, creation=8.0 > 0.0 -> promoted to post_t0_fast_admitted at 8.0 on Pass 0.
            # To make Pass 1 reveal an EARLIER event at 8.0 when jumped to 10.0:
            # Put a worker-01 local job created at t0+8.0s? No: a job with creation_off=0.0, first_seen=0.0,
            # preempted at t0+8.0s? If preempted at t0+8.0s and NOT in initial_not_admitted:
            # At eff_start=0.0, candidate is active at t0 (superseded preempt). Wait: at eff_start=10.0,
            # preempt at 8.0 <= 10.0 leaves it in scheduled_workflows with raw_offset_from_t0_sec=8.0!
            _write_jsonl(
                root / "worker-01" / "infra.json",
                [
                    _node_ev("w1-n0"),
                    _ns_ev("ns1"),
                    _rf_ev("rf1"),
                    _cq_ev("cq1"),
                    _lq_ev("lq1", "ns1", "cq1"),
                    _pod_infra_ev(
                        "w-pre-0",
                        placement="w1-n0",
                        offset=0.0,
                        workload_name="job-w-pre-11111",
                        owner_kind="Job",
                        owner_name="w-pre",
                    ),
                ],
            )
            _write_jsonl(
                root / "worker-01" / "workflows.json",
                [
                    _wf_ev(
                        _job_obj("w-pre", suspend=False, creation_off=-5.0),
                        offset=0.0,
                        wl_state="Admitted",
                    ),
                    _wf_ev(
                        _job_obj("w-pre", suspend=True, creation_off=-5.0),
                        offset=8.0,
                        ev_type="Update",
                        wl_state="NotAdmitted",
                    ),
                ],
            )
            _write_jsonl(
                root / "worker-01" / "execution-time.json",
                [
                    _exec_ev("job-w-pre-11111", "w-pre", offset=-5.0, creation_off=-5.0),
                    _exec_ev(
                        "job-w-pre-11111",
                        "w-pre",
                        ev_type="PartialExecution",
                        offset=8.0,
                        creation_off=-5.0,
                        duration_sec=13.0,
                    ),
                ],
            )

            mk_b = load_multikueue_scenario_bundle(root, skip_initial_offset=True)
            # Pass 0: management starts at t0+10.0, worker-01 has no unsuperseded post-t0 events (stays at t0+0.0).
            # Pass 1 reloads worker-01 at t0+10.0 -> `w-pre` preempt at t0+8.0 is no longer superseded -> revealed at t0+8.0!
            # Pass 2 detects earliest scheduled event at t0+8.0 via _earliest_post_t0_epoch and re-anchors BOTH to t0+8.0.
            self.assertAlmostEqual(mk_b.global_effective_start_epoch - mk_b.global_t0_epoch, 8.0, places=5)
            self.assertAlmostEqual(mk_b.management.effective_start_epoch - mk_b.global_t0_epoch, 8.0, places=5)
            self.assertAlmostEqual(mk_b.workers["worker-01"].bundle.effective_start_epoch - mk_b.global_t0_epoch, 8.0, places=5)

    def test_namespace_prefix_length_guards_keep_dns_labels_le_63(self) -> None:
        """#25: _worker_chamber_namespace (>52) and _manager_chamber_namespace (>59) always yield <=63-char DNS labels."""
        for pfx_len in (52, 53, 59, 60, 63):
            prefix = "a" * pfx_len
            mgr_ns = _manager_chamber_namespace(prefix)
            wrk_ns = _worker_chamber_namespace(prefix, "worker-01-very-long-cluster.example.com")
            self.assertLessEqual(len(mgr_ns), 63)
            self.assertLessEqual(len(wrk_ns), 63)
            self.assertTrue(mgr_ns.endswith("-mgr"))
        # Distinct >52-char prefixes with same first 40 chars do not collide.
        ns_a = _worker_chamber_namespace("p" * 52 + "a", "worker-01-long-name")
        ns_b = _worker_chamber_namespace("p" * 52 + "b", "worker-01-long-name")
        self.assertNotEqual(ns_a, ns_b)

    # --- #26 Loader fixes ---

    def test_partition_admitted_candidates_does_not_duplicate_fast_admitted_in_loop2(self) -> None:
        """#26: Single-chamber post_t0_fast_admitted within initial_window_sec must not duplicate into initial_workloads."""
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n0"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(
                        _job_obj("fast-local", suspend=False, creation_off=0.5),
                        offset=0.6,
                        wl_state="Admitted",
                    )
                ],
            )
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev(
                        "job-fast-local-12345",
                        "fast-local",
                        offset=0.6,
                        creation_off=0.5,
                    ),
                    _exec_ev(
                        "job-fast-local-12345",
                        "fast-local",
                        ev_type="FullExecution",
                        offset=10.6,
                        creation_off=0.5,
                        duration_sec=10.0,
                    ),
                ],
            )

            bundle = load_scenario_bundle(sc_dir, skip_initial_offset=False, initial_window_sec=1.0)
            self.assertEqual(bundle.initial_workloads, [])
            self.assertEqual([(w.name, w.trigger_reason) for w in bundle.scheduled_workflows], [("fast-local", "post_t0_fast_admitted")])

    def test_post_t0_worker_mk_copy_within_initial_window_not_resurrected_and_no_infra_pod_leak(self) -> None:
        """#26: Post-t0 worker MK copies admitted inside initial_window_sec neither resurrect in Loop 2 nor leak pods into infra-pods."""
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [
                    _node_ev("w1-n0"),
                    _ns_ev("ns1"),
                    _rf_ev("rf1"),
                    _cq_ev("cq1"),
                    _lq_ev("lq1", "ns1", "cq1"),
                    # Unenriched post-t0 pod belonging to filtered remote copy `late-mk-job` (no workloadName / queue label).
                    _pod_infra_ev("late-mk-job-abcde", placement="w1-n0", offset=5.0),
                    # Genuine unmanaged pod should still be scheduled as an infra pod.
                    _pod_infra_ev("standalone-daemon-0", placement="w1-n0", offset=6.0),
                ],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    # Fast post-t0 worker remote copy (within initial_window_sec=1.0s), MK markers ONLY on workflows.json.
                    _wf_ev(
                        _job_obj(
                            "fast-mk-job",
                            suspend=True,
                            creation_off=0.4,
                            labels={
                                "kueue.x-k8s.io/multikueue-origin": "multikueue",
                                "kueue.x-k8s.io/prebuilt-workload-name": "job-fast-mk-job-abcde",
                            },
                        ),
                        offset=0.5,
                        wl_state="NotAdmitted",
                    ),
                    # Later post-t0 worker remote copy whose pod appears at t0+5.0s.
                    _wf_ev(
                        _job_obj(
                            "late-mk-job",
                            suspend=True,
                            creation_off=4.5,
                            labels={
                                "kueue.x-k8s.io/multikueue-origin": "multikueue",
                                "kueue.x-k8s.io/prebuilt-workload-name": "job-late-mk-job-99999",
                            },
                        ),
                        offset=4.6,
                        wl_state="NotAdmitted",
                    ),
                ],
            )
            # execution-time.json intentionally omits multiKueueOrigin/prebuiltWorkloadName to test Loop 2 suppression!
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev("job-fast-mk-job-abcde", "fast-mk-job", offset=0.6, creation_off=0.4),
                    _exec_ev("job-late-mk-job-99999", "late-mk-job", offset=4.9, creation_off=4.5),
                ],
            )

            with mock.patch.object(
                loader_mod, "_build_scheduled_workflow_item", wraps=loader_mod._build_scheduled_workflow_item
            ) as spy_build:
                bundle = load_scenario_bundle(
                    sc_dir,
                    preserve_multikueue=True,
                    is_multikueue_worker=True,
                    skip_initial_offset=False,
                    initial_window_sec=1.0,
                )
            # Discarded post-t0 worker NotAdmitted remote copies skip _build_scheduled_workflow_item completely.
            spy_build.assert_not_called()
            self.assertEqual(bundle.initial_workloads, [])
            self.assertEqual(bundle.scheduled_workflows, [])
            post_t0_infra_pods = [ie.name for ie in bundle.scheduled_infra_events if ie.object_kind == "Pod"]
            self.assertNotIn("late-mk-job-abcde", post_t0_infra_pods)
            self.assertIn("standalone-daemon-0", post_t0_infra_pods)

    def test_skewed_worker_jumped_past_t0_preserves_t0_workloads_raw_parent_and_deployment_updates(self) -> None:
        """#26: Skewed worker (local_t0=2.5s > eff_start=1.5s) preserves raw_parent_manifest, avoids duplication, and folds Deployment t0 updates."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Management starts at T=0.0 and jumps to T=1.5s.
            _write_jsonl(
                root / "management" / "infra.json",
                [
                    _ns_ev("ns1", offset=0.0),
                    _rf_ev("rf1", offset=0.0),
                    _mk_ac_ev("mk-ac", offset=0.0),
                    _mk_cfg_ev(["worker-01"], offset=0.0),
                    _mk_cluster_ev("worker-01", secret_name="sec-w1", offset=0.0),
                    _cq_ev("cq1", admission_checks=["mk-ac"], offset=0.0),
                    _lq_ev("lq1", "ns1", "cq1", offset=0.0),
                ],
            )
            _write_jsonl(
                root / "management" / "workflows.json",
                [
                    _wf_ev(
                        _job_obj("t0-mk-job", suspend=False, creation_off=-5.0, managed_by=MULTIKUEUE_CONTROLLER_NAME),
                        offset=0.0,
                        wl_state="Admitted",
                        extra_payload={"workloadName": "job-t0-mk-job-11111"},
                    ),
                    _wf_ev(
                        _job_obj("mgr-post", suspend=True, creation_off=1.5, managed_by=MULTIKUEUE_CONTROLLER_NAME),
                        offset=1.5,
                        wl_state="NotAdmitted",
                    ),
                ],
            )
            _write_jsonl(
                root / "management" / "execution-time.json",
                [_exec_ev("job-t0-mk-job-11111", "t0-mk-job", offset=-4.0, assigned_cluster="worker-01")],
            )

            # Worker starts scraping at local_t0 = T+2.5s (> global eff_start 1.5s).
            dep_r1 = {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": "web", "namespace": "ns1", "creationTimestamp": _ts(-10.0), "labels": {"kueue.x-k8s.io/queue-name": "lq1"}},
                "spec": {
                    "replicas": 1,
                    "selector": {"matchLabels": {"app": "web"}},
                    "template": {
                        "metadata": {"labels": {"app": "web", "kueue.x-k8s.io/queue-name": "lq1"}},
                        "spec": {"containers": [{"name": "c", "image": "pause", "resources": {"requests": {"cpu": "1", "memory": "1Gi"}}}]},
                    },
                },
            }
            dep_r2 = json.loads(json.dumps(dep_r1))
            dep_r2["spec"]["replicas"] = 2

            _write_jsonl(
                root / "worker-01" / "infra.json",
                [
                    _node_ev("w1-n0", offset=2.5),
                    _ns_ev("ns1", offset=2.5),
                    _rf_ev("rf1", offset=2.5),
                    _cq_ev("cq1", offset=2.5),
                    _lq_ev("lq1", "ns1", "cq1", offset=2.5),
                    _pod_infra_ev("t0-mk-job-0", placement="w1-n0", offset=2.5, workload_name="job-t0-mk-job-11111", owner_kind="Job", owner_name="t0-mk-job"),
                    _pod_infra_ev("t0-wlocal-0", placement="w1-n0", offset=2.5, workload_name="job-t0-wlocal-22222", owner_kind="Job", owner_name="t0-wlocal"),
                    _pod_infra_ev("web-pod-0", placement="w1-n0", offset=2.5, owner_kind="Deployment", owner_name="web"),
                ],
            )
            # Notice creationTimestamp omitted/None on worker-local & MK copy to reproduce skewed t0 window!
            mk_job_w = _job_obj(
                "t0-mk-job",
                suspend=False,
                labels={
                    "kueue.x-k8s.io/multikueue-origin": "multikueue",
                    "kueue.x-k8s.io/prebuilt-workload-name": "job-t0-mk-job-11111",
                },
            )
            mk_job_w["metadata"].pop("creationTimestamp", None)
            wlocal_job = _job_obj("t0-wlocal", suspend=False)
            wlocal_job["metadata"].pop("creationTimestamp", None)
            ephemeral_t0 = _job_obj("t0-ephem", suspend=False)
            ephemeral_t0["metadata"].pop("creationTimestamp", None)

            _write_jsonl(
                root / "worker-01" / "workflows.json",
                [
                    {
                        "timestamp": _ts(2.5),
                        "eventType": "New",
                        "workloadState": "Admitted",
                        "payload": {"objectKind": "Job", "name": "t0-mk-job", "namespace": "ns1", "localQueueName": "lq1", "object": mk_job_w},
                    },
                    {
                        "timestamp": _ts(2.5),
                        "eventType": "New",
                        "workloadState": "Admitted",
                        "payload": {"objectKind": "Job", "name": "t0-wlocal", "namespace": "ns1", "localQueueName": "lq1", "object": wlocal_job},
                    },
                    # Created and deleted at local_t0=2.5s -> must be dropped cleanly.
                    {
                        "timestamp": _ts(2.5),
                        "eventType": "New",
                        "workloadState": "Admitted",
                        "payload": {"objectKind": "Job", "name": "t0-ephem", "namespace": "ns1", "localQueueName": "lq1", "object": ephemeral_t0},
                    },
                    {
                        "timestamp": _ts(2.5),
                        "eventType": "Deleted",
                        "workloadState": "Admitted",
                        "payload": {"objectKind": "Job", "name": "t0-ephem", "namespace": "ns1", "localQueueName": "lq1", "object": ephemeral_t0},
                    },
                    _wf_ev(dep_r1, offset=2.5, ev_type="New", wl_state="Admitted"),
                    _wf_ev(dep_r2, offset=2.5, ev_type="Update", wl_state="Admitted"),
                ],
            )
            _write_jsonl(
                root / "worker-01" / "execution-time.json",
                [
                    _exec_ev("job-t0-mk-job-11111", "t0-mk-job", offset=2.5, creation_off=None, mk_origin="multikueue", prebuilt_wl="job-t0-mk-job-11111"),
                    _exec_ev("job-t0-wlocal-22222", "t0-wlocal", offset=2.5, creation_off=None),
                ],
            )

            mk_b = load_multikueue_scenario_bundle(root, skip_initial_offset=True)
            wb = mk_b.workers["worker-01"].bundle
            # Worker-local t0 job is NOT duplicated into scheduled_workflows.
            self.assertEqual(wb.scheduled_workflows, [])
            self.assertEqual([w.owner_name for w in mk_b.workers["worker-01"].local_initial_workloads], ["t0-wlocal"])
            # Worker MK t0 copy preserved raw_parent_manifest (from Loop 1, not Loop 2!).
            self.assertEqual(len(mk_b.initial_links), 1)
            assert mk_b.initial_links[0].worker_iwl is not None
            self.assertTrue(bool(mk_b.initial_links[0].worker_iwl.raw_parent_manifest))
            # Deployment t0 update folded into initial_deployments (replicas=2), 0 spurious updates.
            self.assertEqual(len(wb.initial_deployments), 1)
            self.assertEqual(wb.initial_deployments[0].desired_replicas, 2)
            self.assertEqual(wb.scheduled_workflow_updates, [])
            # Ephemeral job deleted at local_t0=2.5s was dropped (no scheduled deletion).
            self.assertEqual(wb.scheduled_workflow_deletions, [])

    def test_admission_check_deleted_in_t0_window_removed_from_cq_filter(self) -> None:
        """#26: AdmissionCheck created and deleted inside t0 initial_window_sec is removed from ClusterQueue."""
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [
                    _node_ev("n0"),
                    _ns_ev("ns1"),
                    _rf_ev("rf1"),
                    _mk_ac_ev("mk-ac-gone", offset=0.0, ev_type="New"),
                    _mk_ac_ev("mk-ac-gone", offset=0.4, ev_type="Deleted"),
                    _mk_ac_ev("mk-ac-live", offset=0.0, ev_type="New"),
                    _cq_ev("cq1", admission_checks=["mk-ac-gone", "mk-ac-live"]),
                    _lq_ev("lq1", "ns1", "cq1"),
                ],
            )
            _write_jsonl(sc_dir / "workflows.json", [])
            _write_jsonl(sc_dir / "execution-time.json", [])

            bundle = load_scenario_bundle(sc_dir, preserve_multikueue=True, initial_window_sec=1.0)
            self.assertEqual(list(bundle.admission_checks.keys()), ["mk-ac-live"])
            cq_doc = next(d for d in bundle.prereq_and_queue_docs if d["kind"] == "ClusterQueue")
            self.assertEqual(
                cq_doc["spec"]["admissionChecksStrategy"]["admissionChecks"],
                [{"name": "mk-ac-live"}],
            )

    def test_extract_multikueue_origin_uid_identifies_worker_remote_copy(self) -> None:
        """#26: _extract_multikueue_workflow_fields extracts multiKueueOriginUID and filters worker remote copies."""
        assigned, origin, prebuilt, wl_name, origin_uid = _extract_multikueue_workflow_fields(
            {"multiKueueOriginUID": "uid-12345", "workloadName": "pod-p1-abc"},
            {"metadata": {"name": "p1", "namespace": "ns1"}},
        )
        self.assertEqual((assigned, origin, prebuilt, wl_name, origin_uid), ("", "", "", "pod-p1-abc", "uid-12345"))

        # End-to-end: worker post-t0 standalone Pod carrying only multiKueueOriginUID is suppressed.
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("w1-n0"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            pod_obj = {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {"name": "remote-pod", "namespace": "ns1", "labels": {"kueue.x-k8s.io/queue-name": "lq1"}},
                "spec": {"containers": [{"name": "c", "image": "pause", "resources": {"requests": {"cpu": "1"}}}]},
            }
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(
                        pod_obj,
                        offset=3.0,
                        wl_state="NotAdmitted",
                        extra_payload={"multiKueueOriginUID": "mgr-uid-999"},
                    )
                ],
            )
            _write_jsonl(sc_dir / "execution-time.json", [])

            wb = load_scenario_bundle(sc_dir, preserve_multikueue=True, is_multikueue_worker=True)
            self.assertEqual(wb.scheduled_workflows, [])

    def test_tier3_homogeneous_bucket_cursor_and_multi_podset_rollback(self) -> None:
        """#26: Tier-3 per-bucket cursor advances past claimed pods while preserving rollback on partial multi-PodSet miss."""
        infra = _ParsedInfra(
            nodes_by_name={"n0": _node_ev("n0")["payload"]},
            namespaces_by_name={"ns1": _ns_ev("ns1")["payload"]},
            runtime_classes_by_name={},
            k8s_priority_classes_by_name={},
            topologies_by_name={},
            flavors_by_name={"rf1": _rf_ev("rf1")["payload"]},
            cohorts_by_name={},
            cqs_by_name={"cq1": _cq_ev("cq1")["payload"]},
            lqs_by_key={("ns1", "lq1"): _lq_ev("lq1", "ns1", "cq1")["payload"]},
            priority_classes_by_name={},
            admission_checks_by_name={},
            multikueue_configs_by_name={},
            multikueue_clusters_by_name={},
            post_t0_cq_names=set(),
            post_t0_lq_keys=set(),
            scheduled_infra_events=[],
            pod_new_events={},
            pod_delete_epochs={},
            pod_incarnations=[],
            kueue_configuration=None,
        )
        # Candidate 0 is a 2-PodSet JobSet where PodSet 0 needs cpu=2 (matches) and PodSet 1 needs cpu=99 (misses -> rollback!).
        js_rollback = {
            "apiVersion": "jobset.x-k8s.io/v1alpha2",
            "kind": "JobSet",
            "metadata": {"name": "h-" + "0" * 32, "namespace": "ns1", "labels": {"kueue.x-k8s.io/queue-name": "lq1"}},
            "spec": {
                "replicatedJobs": [
                    {
                        "name": "a",
                        "replicas": 1,
                        "template": {
                            "spec": {
                                "parallelism": 1,
                                "template": {"spec": {"containers": [{"name": "c", "resources": {"requests": {"cpu": "2", "memory": "4Gi"}}}]}},
                            }
                        },
                    },
                    {
                        "name": "b",
                        "replicas": 1,
                        "template": {
                            "spec": {
                                "parallelism": 1,
                                "template": {"spec": {"containers": [{"name": "c", "resources": {"requests": {"cpu": "99", "memory": "4Gi"}}}]}},
                            }
                        },
                    },
                ]
            },
        }
        cands = [
            _AdmittedInitialCandidate(
                namespace="ns1",
                orig_namespace="ns1",
                kind="JobSet",
                name="h-" + "0" * 32,
                local_queue_name="lq1",
                raw_obj=js_rollback,
                exec_info=None,
                preempt_item=None,
            ),
            *[
                _AdmittedInitialCandidate(
                    namespace="ns1",
                    orig_namespace="ns1",
                    kind="Job",
                    name=f"h-{i:032x}",
                    local_queue_name="lq1",
                    raw_obj=_job_obj(f"h-{i:032x}", cpu="2"),
                    exec_info=None,
                    preempt_item=None,
                )
                for i in range(1, 6)
            ],
        ]
        pods = [
            ("ns1", f"h-pod-{i:02d}", 0.0, {"placement": "n0", "resourceRequest": {"cpu": "2", "memory": "4Gi"}}, None)
            for i in range(5)
        ]
        _updated, matched, claimed = _match_initial_pods_to_candidates(
            cands,
            pods,
            infra,
            ExecutionTimeIndex(),
            set(),
            opts=_InitialBuildOptions(effective_start_epoch=0.0),
        )
        # Candidate 0 rolled back; candidates 1..5 each received one distinct pod cleanly.
        self.assertEqual(matched[0], [])
        for idx in range(1, 6):
            self.assertEqual(len(matched[idx]), 1)
        self.assertEqual(claimed, {0, 1, 2, 3, 4})

    # --- #28 Validation & Controller Config fixes ---

    def test_validation_strips_jobset_replicated_job_template_metadata_and_pod_reserved_labels(self) -> None:
        """#28: JobSet replicatedJobs[].template.metadata & standalone Pod reserved/initial-pod labels are stripped."""
        js_raw = {
            "apiVersion": "jobset.x-k8s.io/v1alpha2",
            "kind": "JobSet",
            "metadata": {"name": "js-clean", "namespace": "ns1", "labels": {"kueue.x-k8s.io/queue-name": "lq1"}},
            "spec": {
                "replicatedJobs": [
                    {
                        "name": "w",
                        "replicas": 1,
                        "template": {
                            "metadata": {
                                "annotations": {
                                    "kueue-optimizer.gke.io/t0-completion-hold": "true",
                                    "kueue-optimizer.gke.io/long-running-pod": "true",
                                    "kueue.x-k8s.io/workload": "old-wl",
                                    "user.io/keep": "yes",
                                },
                                "labels": {
                                    "kueue.x-k8s.io/prebuilt-workload-name": "old-pb",
                                    "kueue.x-k8s.io/multikueue-origin": "mk",
                                    "kueue-optimizer.gke.io/initial-pod": "true",
                                    "controller-uid": "deadbeef",
                                    "app": "train",
                                },
                            },
                            "spec": {
                                "parallelism": 1,
                                "template": {"spec": {"containers": [{"name": "c", "image": "pause"}]}},
                            },
                        },
                    }
                ]
            },
        }
        sanitized_js, _ = _inject_pod_execution_time_and_sanitize_workflow(
            raw_obj=js_raw,
            exec_str="5",
            raw_duration_sec=5.0,
            compressed_duration_sec=5.0,
            preserve_multikueue=False,
        )
        rj_meta = sanitized_js["spec"]["replicatedJobs"][0]["template"]["metadata"]
        self.assertEqual(rj_meta.get("annotations"), {"user.io/keep": "yes"})
        self.assertEqual(rj_meta.get("labels"), {"app": "train"})

        pod_raw = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "standalone-p",
                "namespace": "ns1",
                "labels": {
                    "kueue.x-k8s.io/queue-name": "lq1",
                    "kueue.x-k8s.io/priority-class": "high-prio",
                    "controller-uid": "deadbeef",
                    "job-name": "old-job",
                    "batch.kubernetes.io/job-name": "old-job",
                    "kueue-optimizer.gke.io/initial-pod": "true",
                },
            },
            "spec": {"nodeName": "old-node", "containers": [{"name": "c", "image": "pause"}]},
        }
        sanitized_pod, _ = _inject_pod_execution_time_and_sanitize_workflow(
            raw_obj=pod_raw,
            exec_str="5",
            raw_duration_sec=5.0,
            compressed_duration_sec=5.0,
            preserve_multikueue=False,
        )
        pod_labels = sanitized_pod["metadata"]["labels"]
        self.assertNotIn("controller-uid", pod_labels)
        self.assertNotIn("job-name", pod_labels)
        self.assertNotIn("batch.kubernetes.io/job-name", pod_labels)
        self.assertNotIn("kueue-optimizer.gke.io/initial-pod", pod_labels)
        self.assertEqual(pod_labels["kueue.x-k8s.io/queue-name"], "lq1")
        self.assertEqual(pod_labels["kueue.x-k8s.io/priority-class"], "high-prio")
        self.assertEqual(pod_labels["kueue-optimizer.gke.io/testrunner"], "true")

    def test_controller_config_disable_wfpr_gate_worker_lost_timeout_eviction_and_fair_sharing_env(self) -> None:
        """#28: DisableWaitForPodsReady=true gate override, worker-lost-timeout validation, Eviction parity, FAIR_SHARING env."""
        clean_env = {
            "FAIR_SHARING": "",
            "FAIR_SHARING_STRATEGIES": "",
            "AFS_USAGE_HALF_LIFE": "",
            "AFS_SAMPLING_INTERVAL": "",
            "AFS_RESOURCE_WEIGHTS": "",
            "KUEUE_FEATURE_GATES": "",
        }
        sc_wfpr = KueueScenarioConfiguration(
            fair_sharing_enabled=True,
            wfpr_raw={"timeout": "30s", "recoveryTimeout": "20s", "unscheduledTimeout": "15s"},
            raw_feature_gates={"WaitForPodsReadyUnscheduledTimeout": True, "TopologyAwareScheduling": True},
        )
        with mock.patch.dict(os.environ, clean_env, clear=False):
            parser = testrunner.build_arg_parser()

            # 1) --kueue-feature-gates DisableWaitForPodsReady=true cleanly overrides scenario WFPR without crashing.
            args_disable = parser.parse_args(["--kueue-feature-gates", "DisableWaitForPodsReady=true"])
            cfg_disable = resolve_chamber_controller_config(args_disable, sc_wfpr, max_run_seconds=None)
            self.assertIsNotNone(cfg_disable.wait_for_pods_ready)
            assert cfg_disable.wait_for_pods_ready is not None
            self.assertFalse(cfg_disable.wait_for_pods_ready.enabled)
            self.assertTrue(cfg_disable.kueue_feature_gates.get("DisableWaitForPodsReady"))
            self.assertNotIn("WaitForPodsReadyUnscheduledTimeout", cfg_disable.kueue_feature_gates)

            # Explicit CLI WFPR subflag + DisableWaitForPodsReady=true still raises ValueError.
            args_conflict = parser.parse_args(
                ["--wait-for-pods-ready-timeout", "10s", "--kueue-feature-gates", "DisableWaitForPodsReady=true"]
            )
            with self.assertRaises(ValueError):
                resolve_chamber_controller_config(args_conflict, sc_wfpr, max_run_seconds=None)

            # 2) Single-chamber validates --worker-lost-timeout consistently.
            args_bad_wlt = parser.parse_args(["--worker-lost-timeout", "badval"])
            with self.assertRaises(ValueError):
                resolve_chamber_controller_config(args_bad_wlt, None, max_run_seconds=None, multikueue_manager=False)

            # 3) "Eviction" subflag parity with chamber/manifests.py:405.
            sc_disabled_wfpr = KueueScenarioConfiguration(
                raw_feature_gates={"DisableWaitForPodsReady": True},
            )
            args_eviction = parser.parse_args(["--wait-for-pods-ready-requeue-timestamp", "Eviction"])
            cfg_eviction = resolve_chamber_controller_config(args_eviction, sc_disabled_wfpr, max_run_seconds=None)
            assert cfg_eviction.wait_for_pods_ready is not None
            self.assertFalse(cfg_eviction.wait_for_pods_ready.enabled)

            args_creation = parser.parse_args(["--wait-for-pods-ready-requeue-timestamp", "Creation"])
            cfg_creation = resolve_chamber_controller_config(args_creation, sc_disabled_wfpr, max_run_seconds=None)
            assert cfg_creation.wait_for_pods_ready is not None
            self.assertTrue(cfg_creation.wait_for_pods_ready.enabled)
            self.assertTrue(cfg_creation.wait_for_pods_ready.configured)

        # 4) FAIR_SHARING env var parity with --skip-chamber-deploy / has_cli_controller_override.
        with mock.patch.dict(os.environ, {**clean_env, "FAIR_SHARING": "false"}, clear=False):
            parser = testrunner.build_arg_parser()
            args_skip = parser.parse_args(["--skip-chamber-deploy"])
            self.assertTrue(has_cli_controller_override(args_skip))
            with self.assertRaisesRegex(ValueError, "--skip-chamber-deploy"):
                resolve_chamber_controller_config(args_skip, None, max_run_seconds=None)

    def test_unconfigured_wait_for_pods_ready_defaults_scale_with_speedup(self) -> None:
        """Kueue's built-in waitForPodsReady defaults (30m timeout, 60s..3600s backoff) scale by 1/--speedup."""
        clean_env = {
            "FAIR_SHARING": "",
            "FAIR_SHARING_STRATEGIES": "",
            "AFS_USAGE_HALF_LIFE": "",
            "AFS_SAMPLING_INTERVAL": "",
            "AFS_RESOURCE_WEIGHTS": "",
            "KUEUE_FEATURE_GATES": "",
        }
        with mock.patch.dict(os.environ, clean_env, clear=False):
            parser = testrunner.build_arg_parser()

            def _wfpr(argv, sc_cfg=None, max_run=None):
                cfg = resolve_chamber_controller_config(parser.parse_args(argv), sc_cfg, max_run_seconds=max_run)
                assert cfg.wait_for_pods_ready is not None
                return cfg.wait_for_pods_ready, cfg.kueue_feature_gates

            # --speedup 1 keeps Kueue's own defaults: no waitForPodsReady section is rendered.
            wfpr_1x, _ = _wfpr([])
            self.assertTrue(wfpr_1x.enabled)
            self.assertFalse(wfpr_1x.configured)
            self.assertFalse(wfpr_1x.implicit_default_scaled)
            self.assertIsNone(wfpr_1x.to_kueue_dict())

            # --speedup 36 scales the defaults and does not clamp them to a short --duration.
            wfpr_36x, gates_36x = _wfpr(["--speedup", "36"], max_run=60.0)
            self.assertTrue(wfpr_36x.configured)
            self.assertTrue(wfpr_36x.implicit_default_scaled)
            self.assertEqual(
                wfpr_36x.to_kueue_dict(),
                {
                    "timeout": "50s",
                    "requeuingStrategy": {"timestamp": "Eviction", "backoffBaseSeconds": 2, "backoffMaxSeconds": 100},
                },
            )
            self.assertIn("Kueue defaults scaled by 1/--speedup", wfpr_36x.summary_str())
            self.assertEqual(gates_36x, {})

            # Explicit settings (CLI or scenario Configuration) keep the existing scaling and are not marked implicit.
            wfpr_cli, _ = _wfpr(["--speedup", "36", "--wait-for-pods-ready-timeout", "10m"])
            self.assertTrue(wfpr_cli.configured)
            self.assertFalse(wfpr_cli.implicit_default_scaled)
            self.assertAlmostEqual(wfpr_cli.effective_timeout_sec, 600.0 / 36.0)
            wfpr_sc, _ = _wfpr(["--speedup", "36"], KueueScenarioConfiguration(wfpr_raw={"timeout": "10m"}))
            self.assertTrue(wfpr_sc.configured)
            self.assertFalse(wfpr_sc.implicit_default_scaled)

            # Disabled waitForPodsReady (CLI flag or scenario feature gate) stays disabled.
            wfpr_off, _ = _wfpr(["--speedup", "36", "--no-wait-for-pods-ready"])
            self.assertFalse(wfpr_off.enabled)
            wfpr_gate, gates_gate = _wfpr(
                ["--speedup", "36"], KueueScenarioConfiguration(raw_feature_gates={"DisableWaitForPodsReady": True})
            )
            self.assertFalse(wfpr_gate.enabled)
            self.assertTrue(gates_gate.get("DisableWaitForPodsReady"))

            # A reused chamber keeps the timers it was deployed with.
            wfpr_reused, _ = _wfpr(["--speedup", "36", "--skip-chamber-deploy"])
            self.assertFalse(wfpr_reused.configured)

    # --- #15 Scrape Interval fixes ---

    def test_scrape_interval_reexport_double_dash_and_finite_t0_only_bundle(self) -> None:
        """#15: Re-export normalize_scrape_interval ('5'->'5s'), stop argv scan at '--', and handle finite t0-only bundle."""
        self.assertIs(normalize_scrape_interval, parser_normalize_scrape_interval)
        self.assertEqual(normalize_scrape_interval("5"), "5s")
        self.assertEqual(normalize_scrape_interval("   "), "10s")

        # Stop scanning argv at `--`.
        self.assertFalse(scrape_interval_explicitly_set(["--", "--scrape-interval", "5s"], {}))
        self.assertFalse(scrape_interval_explicitly_set(["--", "--scrape-interval=5s"], {}))
        self.assertTrue(scrape_interval_explicitly_set(["--scrape-interval", "5s", "--", "pos"], {}))

        # Synthetic finite-t0-only bundle with t_end == eff_start and empty exec_index.
        finite_pod = InitialPodSpec(
            name="p0",
            namespace="ns1",
            placement="n0",
            resource_request={"cpu": "2"},
            remaining_duration_sec=22.5,  # wall seconds at speedup=2.0 (raw=45.0s)
            is_infinite=False,
            manifest={},
        )
        infinite_pod = InitialPodSpec(
            name="p-inf",
            namespace="ns1",
            placement="n0",
            resource_request={"cpu": "2"},
            remaining_duration_sec=86400.0,
            is_infinite=True,
            manifest={},
        )
        iwl = InitialWorkloadPodGroup(
            workload_name="t0pg-fin",
            namespace="ns1",
            local_queue_name="lq1",
            cluster_queue_name="cq1",
            owner_kind="Job",
            owner_name="fin",
            priority_class_name="",
            priority=None,
            is_tas=False,
            pods=[finite_pod, infinite_pod],
            workload_manifest={},
            workload_status={},
        )
        synth_bundle = SimpleNamespace(
            t_end_epoch=1000.0,
            effective_start_epoch=1000.0,
            exec_index=ExecutionTimeIndex(),
            scheduled_workflows=[],
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_pods=[],
            initial_workloads=[iwl],
        )
        self.assertAlmostEqual(planned_active_raw_span_sec(synth_bundle), 22.5, places=6)  # type: ignore[arg-type]
        self.assertAlmostEqual(planned_active_raw_span_sec(synth_bundle, speedup=2.0), 45.0, places=6)  # type: ignore[arg-type]
        planned_wall = planned_replay_seconds(synth_bundle, speedup=2.0, max_run_seconds=None)  # type: ignore[arg-type]
        self.assertAlmostEqual(planned_wall, 22.5, places=6)
        self.assertEqual(default_scrape_interval(planned_wall, "10s"), "2s")

        # outline._print_timeline_and_index passes speedup= to planned_active_raw_span_sec.
        outline_bundle = SimpleNamespace(
            t0_epoch=1000.0,
            t_end_epoch=1000.0,
            effective_start_epoch=1000.0,
            t0_iso="2026-01-01T00:00:00Z",
            effective_start_iso="2026-01-01T00:00:00Z",
            t_end_iso="2026-01-01T00:00:00Z",
            initial_jump_raw_sec=0.0,
            initial_jump_wall_sec=0.0,
            scenario_dir=Path("demo"),
            infra_event_count=0,
            workflow_event_count=0,
            exec_index=ExecutionTimeIndex(),
            scheduled_workflows=[],
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_pods=[],
            initial_workloads=[iwl],
            interrupted_duration_multiplier=None,
            interrupted_duration_override=None,
        )
        with (
            mock.patch.object(outline_mod, "planned_active_raw_span_sec", return_value=45.0) as m_span,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            outline_mod._print_timeline_and_index(outline_bundle, 2.0, True, False)  # type: ignore[arg-type]
        m_span.assert_called_once_with(outline_bundle, speedup=2.0)

    def test_index_execution_times_populates_multi_kueue_origin_uid_and_loader_suppresses_before_filter(self) -> None:
        # 1. index_execution_times populates WorkloadExecutionInfo.multi_kueue_origin_uid.
        with tempfile.TemporaryDirectory() as td:
            exec_file = Path(td) / "execution-time.json"
            ev = {
                "timestamp": "2026-01-01T00:00:00Z",
                "type": "Admitted",
                "payload": {
                    "workloadName": "wl-mk-uid",
                    "namespace": "team",
                    "ownerKind": "Job",
                    "ownerName": "j-mk",
                    "multiKueueOriginUID": "origin-uid-42",
                },
            }
            exec_file.write_text(json.dumps(ev) + "\n", encoding="utf-8")
            idx = index_execution_times(exec_file)
            self.assertEqual(idx.by_workload_name[("team", "wl-mk-uid")].multi_kueue_origin_uid, "origin-uid-42")

        # 2. _build_initial_workloads_and_pods runs _partition_admitted_candidates BEFORE filter_initial_running_pods
        #    and propagates suppressed worker MK keys/names to both filter_initial_running_pods and matchers.
        class _StopSentinel(Exception):
            pass

        call_order: list[str] = []
        captured_filter_names: list[tuple[str, str]] = []
        captured_owners: set[tuple[str, str]] = set()

        def _fake_partition(*_args: Any, **kwargs: Any):
            call_order.append("partition")
            kwargs["suppressed_worker_mk_names_out"].setdefault("ns-a", set()).add("mk-copy")
            kwargs["suppressed_worker_mk_keys_out"].add(("ns-a", "wl-mk-copy"))
            return [], [], set()

        def _fake_filter(*_args: Any, **kwargs: Any):
            call_order.append("filter")
            captured_filter_names.extend(kwargs["not_admitted_workflow_names"])
            return [], 0

        def _fake_match(_cands: Any, _qp: Any, _infra: Any, _idx: Any, scheduled_owners: set[tuple[str, str]], **_kw: Any):
            captured_owners.update(scheduled_owners)
            raise _StopSentinel()

        with (
            mock.patch.object(loader_mod, "_partition_admitted_candidates", side_effect=_fake_partition),
            mock.patch.object(loader_mod, "filter_initial_running_pods", side_effect=_fake_filter),
            mock.patch.object(loader_mod, "_match_initial_pods_to_candidates", side_effect=_fake_match),
        ):
            with self.assertRaises(_StopSentinel):
                _build_initial_workloads_and_pods(
                    SimpleNamespace(pod_new_events={}, pod_delete_epochs={}, pod_incarnations=[]),  # type: ignore[arg-type]
                    [],
                    [],
                    [],
                    {},
                    SimpleNamespace(),  # type: ignore[arg-type]
                    opts=SimpleNamespace(window_anchor_epoch=0.0, effective_start_epoch=0.0, initial_window_sec=1.0),  # type: ignore[arg-type]
                    suppressed_worker_mk_keys={("ns-a", "wl-pre")},
                )
        self.assertEqual(call_order, ["partition", "filter"])
        self.assertIn(("ns-a", "mk-copy"), captured_filter_names)
        self.assertIn(("ns-a", "wl-mk-copy"), captured_filter_names)
        self.assertIn(("ns-a", "wl-pre"), captured_filter_names)
        self.assertIn(("ns-a", "wl-mk-copy"), captured_owners)
        self.assertIn(("ns-a", "wl-pre"), captured_owners)

    def test_iter_workflow_pod_templates_covers_all_kinds_and_zero_replicas(self) -> None:
        pod_tpl = {
            "metadata": {"annotations": {"kueue-optimizer.gke.io/pod-execution-time-seconds": "25"}},
            "spec": {"containers": [{"name": "c", "resources": {"requests": {"cpu": "2", "memory": "4Gi"}}}]},
        }
        worker_tpl = {
            "spec": {"containers": [{"name": "w", "resources": {"requests": {"cpu": "1", "memory": "2Gi"}}}]},
        }

        # JobSet
        js = {
            "kind": "JobSet",
            "spec": {
                "replicatedJobs": [
                    {
                        "name": "driver",
                        "replicas": 2,
                        "template": {"spec": {"parallelism": 1, "template": pod_tpl}},
                    },
                    {
                        "name": "worker",
                        "replicas": 2,
                        "template": {"spec": {"completions": 3, "template": worker_tpl}},
                    },
                ]
            },
        }
        self.assertEqual(
            [(t.podset_name, t.replicas) for t in iter_workflow_pod_templates(js)],
            [("driver", 2), ("worker", 6)],
        )

        # Job
        job = {"kind": "Job", "spec": {"parallelism": 4, "template": pod_tpl}}
        self.assertEqual(
            iter_workflow_pod_templates(job),
            [WorkflowPodTemplate("main", 4, pod_tpl)],
        )

        # Deployment (including replicas=0), StatefulSet, ReplicaSet
        dep_zero = {"kind": "Deployment", "spec": {"replicas": 0, "template": pod_tpl}}
        self.assertEqual(
            iter_workflow_pod_templates(dep_zero),
            [WorkflowPodTemplate("main", 0, pod_tpl)],
        )
        self.assertEqual(extract_workflow_podset_shapes(dep_zero), [])
        self.assertEqual(loader_mod._extract_workflow_podset_templates(dep_zero, "Deployment"), [])
        self.assertEqual(_extract_existing_pod_exec_seconds(dep_zero), 25.0)

        for kind_name, rep_cnt in (("Deployment", 3), ("StatefulSet", 2), ("ReplicaSet", 5)):
            obj = {"kind": kind_name, "spec": {"replicas": rep_cnt, "template": worker_tpl}}
            self.assertEqual(
                iter_workflow_pod_templates(obj),
                [WorkflowPodTemplate("main", rep_cnt, worker_tpl)],
            )

        # LeaderWorkerSet with and without leaderTemplate
        lws_with_leader = {
            "kind": "LeaderWorkerSet",
            "spec": {
                "replicas": 2,
                "leaderWorkerTemplate": {
                    "size": 3,
                    "leaderTemplate": pod_tpl,
                    "workerTemplate": worker_tpl,
                },
            },
        }
        self.assertEqual(
            iter_workflow_pod_templates(lws_with_leader),
            [
                WorkflowPodTemplate("leader", 2, pod_tpl),
                WorkflowPodTemplate("worker", 4, worker_tpl),
            ],
        )
        lws_without_leader = {
            "kind": "LeaderWorkerSet",
            "spec": {
                "replicas": 2,
                "leaderWorkerTemplate": {"size": 3, "workerTemplate": worker_tpl},
            },
        }
        self.assertEqual(
            iter_workflow_pod_templates(lws_without_leader),
            [WorkflowPodTemplate("main", 6, worker_tpl)],
        )

        # RayJob with submitterPodTemplate + RayCluster
        rayjob = {
            "kind": "RayJob",
            "spec": {
                "submitterPodTemplate": pod_tpl,
                "rayClusterSpec": {
                    "headGroupSpec": {"template": pod_tpl},
                    "workerGroupSpecs": [{"groupName": "gpu-workers", "replicas": 3, "template": worker_tpl}],
                },
            },
        }
        self.assertEqual(
            iter_workflow_pod_templates(rayjob),
            [
                WorkflowPodTemplate("submitter", 1, pod_tpl),
                WorkflowPodTemplate("head", 1, pod_tpl),
                WorkflowPodTemplate("gpu-workers", 3, worker_tpl),
            ],
        )
        raycluster = {
            "kind": "RayCluster",
            "spec": {
                "headGroupSpec": {"template": pod_tpl},
                "workerGroupSpecs": [{"groupName": "cpu-workers", "replicas": 2, "template": worker_tpl}],
            },
        }
        self.assertEqual(
            iter_workflow_pod_templates(raycluster),
            [
                WorkflowPodTemplate("head", 1, pod_tpl),
                WorkflowPodTemplate("cpu-workers", 2, worker_tpl),
            ],
        )

        # Workload
        wl = {
            "kind": "Workload",
            "spec": {
                "podSets": [
                    {"name": "train", "count": 4, "template": pod_tpl},
                    {"template": worker_tpl},
                ]
            },
        }
        self.assertEqual(
            iter_workflow_pod_templates(wl),
            [
                WorkflowPodTemplate("train", 4, pod_tpl),
                WorkflowPodTemplate("ps-1", 1, worker_tpl),
            ],
        )

        # Pod
        pod = {"kind": "Pod", "metadata": {"name": "p1"}, "spec": worker_tpl["spec"]}
        self.assertEqual(
            iter_workflow_pod_templates(pod),
            [WorkflowPodTemplate("main", 1, {"metadata": {"name": "p1"}, "spec": worker_tpl["spec"]})],
        )

        # Kindless dict still yields template annotations for _extract_existing_pod_exec_seconds
        kindless = {"spec": {"template": pod_tpl}}
        self.assertEqual(_extract_existing_pod_exec_seconds(kindless), 25.0)

    def test_has_kueue_queue_or_domain_covers_rayjob_submitter_pod_template(self) -> None:
        rayjob_submitter_only = {
            "apiVersion": "ray.io/v1",
            "kind": "RayJob",
            "metadata": {"name": "rj-submitter", "namespace": "team"},
            "spec": {
                "submitterPodTemplate": {
                    "metadata": {"labels": {"kueue.x-k8s.io/queue-name": "lq-main"}},
                    "spec": {"containers": [{"name": "submitter", "image": "pause"}]},
                },
                "rayClusterSpec": {
                    "headGroupSpec": {"template": {"metadata": {}, "spec": {}}},
                    "workerGroupSpecs": [{"groupName": "w", "replicas": 1, "template": {"metadata": {}, "spec": {}}}],
                },
            },
        }
        self.assertTrue(loader_mod._has_kueue_queue_or_domain(rayjob_submitter_only, ""))
        self.assertTrue(readme_analysis_mod._has_kueue_queue_or_domain(rayjob_submitter_only, "<none>"))
        self.assertTrue(has_kueue_queue_or_domain(rayjob_submitter_only, ""))

        plain_rayjob = {
            "apiVersion": "ray.io/v1",
            "kind": "RayJob",
            "metadata": {"name": "rj-plain", "namespace": "team"},
            "spec": {
                "submitterPodTemplate": {"metadata": {"labels": {"app": "ray"}}, "spec": {}},
                "rayClusterSpec": {"headGroupSpec": {"template": {"metadata": {}, "spec": {}}}},
            },
        }
        self.assertFalse(loader_mod._has_kueue_queue_or_domain(plain_rayjob, ""))
        self.assertFalse(readme_analysis_mod._has_kueue_queue_or_domain(plain_rayjob, "<none>"))
        self.assertTrue(loader_mod._has_kueue_queue_or_domain(plain_rayjob, "lq-a"))

    def test_synthesize_referenced_objects_covers_lws_rayjob_and_raycluster(self) -> None:
        parsed_infra = _ParsedInfra(
            nodes_by_name={},
            namespaces_by_name={},
            runtime_classes_by_name={},
            topologies_by_name={},
            flavors_by_name={},
            cohorts_by_name={},
            priority_classes_by_name={},
            cqs_by_name={},
            lqs_by_key={},
            pod_new_events={},
            pod_delete_epochs={},
        )

        def _sw(kind: str, name: str, manifest: dict[str, Any]) -> Any:
            return SimpleNamespace(namespace="team", object_kind=kind, name=name, manifest=manifest)

        lws_manifest = {
            "apiVersion": "leaderworkerset.x-k8s.io/v1",
            "kind": "LeaderWorkerSet",
            "metadata": {"name": "lws-1", "namespace": "team"},
            "spec": {
                "replicas": 1,
                "leaderWorkerTemplate": {
                    "size": 2,
                    "leaderTemplate": {
                        "spec": {
                            "runtimeClassName": "rc-lws-leader",
                            "overhead": {"cpu": "250m"},
                            "priorityClassName": "pc-lws-leader",
                        }
                    },
                    "workerTemplate": {
                        "spec": {
                            "runtimeClassName": "rc-lws-worker",
                            "priorityClassName": "pc-lws-worker",
                        }
                    },
                },
            },
        }
        rayjob_manifest = {
            "apiVersion": "ray.io/v1",
            "kind": "RayJob",
            "metadata": {"name": "rj-1", "namespace": "team"},
            "spec": {
                "submitterPodTemplate": {
                    "spec": {
                        "runtimeClassName": "rc-ray-sub",
                        "priorityClassName": "pc-ray-sub",
                    }
                },
                "rayClusterSpec": {
                    "headGroupSpec": {
                        "template": {
                            "spec": {
                                "runtimeClassName": "rc-ray-head",
                                "priorityClassName": "pc-ray-head",
                            }
                        }
                    },
                    "workerGroupSpecs": [
                        {
                            "groupName": "gpu",
                            "replicas": 2,
                            "template": {
                                "spec": {
                                    "runtimeClassName": "rc-ray-worker",
                                    "priorityClassName": "pc-ray-worker",
                                }
                            },
                        }
                    ],
                },
            },
        }
        raycluster_manifest = {
            "apiVersion": "ray.io/v1",
            "kind": "RayCluster",
            "metadata": {"name": "rc-1", "namespace": "team"},
            "spec": {
                "headGroupSpec": {
                    "template": {
                        "spec": {
                            "runtimeClassName": "rc-cluster-head",
                            "priorityClassName": "pc-cluster-head",
                        }
                    }
                },
                "workerGroupSpecs": [
                    {
                        "groupName": "cpu",
                        "replicas": 1,
                        "template": {
                            "spec": {
                                "runtimeClassName": "rc-cluster-worker",
                                "priorityClassName": "pc-cluster-worker",
                            }
                        },
                    }
                ],
            },
        }

        prereq_docs, _ = loader_mod._synthesize_referenced_objects(
            parsed_infra=parsed_infra,
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
            scheduled_workflows=[
                _sw("LeaderWorkerSet", "lws-1", lws_manifest),
                _sw("RayJob", "rj-1", rayjob_manifest),
                _sw("RayCluster", "rc-1", raycluster_manifest),
            ],
            scheduled_updates=[],
            infra_pods_namespace="infra-pods",
        )

        expected_rcs = {
            "rc-lws-leader",
            "rc-lws-worker",
            "rc-ray-sub",
            "rc-ray-head",
            "rc-ray-worker",
            "rc-cluster-head",
            "rc-cluster-worker",
        }
        expected_pcs = {
            "pc-lws-leader",
            "pc-lws-worker",
            "pc-ray-sub",
            "pc-ray-head",
            "pc-ray-worker",
            "pc-cluster-head",
            "pc-cluster-worker",
        }
        self.assertEqual(set(parsed_infra.runtime_classes_by_name.keys()), expected_rcs)
        self.assertEqual(set(parsed_infra.k8s_priority_classes_by_name.keys()), expected_pcs)
        self.assertEqual(
            parsed_infra.runtime_classes_by_name["rc-lws-leader"]["overhead"],
            {"podFixed": {"cpu": "250m"}},
        )
        synthesized_rc_names = {d["metadata"]["name"] for d in prereq_docs if d.get("kind") == "RuntimeClass"}
        synthesized_pc_names = {d["metadata"]["name"] for d in prereq_docs if d.get("kind") == "PriorityClass"}
        self.assertTrue(expected_rcs.issubset(synthesized_rc_names))
        self.assertTrue(expected_pcs.issubset(synthesized_pc_names))

    def test_normalize_workflow_name_handles_non_ascii_alpha_prefix(self) -> None:
        raw_job = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": "é-job", "namespace": "team"},
            "spec": {"template": {"spec": {"containers": [{"name": "c", "image": "pause"}]}}},
        }
        sanitized, _ = _inject_pod_execution_time_and_sanitize_workflow(raw_job, "10", 10.0, 10.0)
        new_name = sanitized["metadata"]["name"]
        self.assertTrue(new_name.startswith("w-"))
        self.assertTrue(new_name[0].isascii() and new_name[0].isalpha())
        self.assertEqual(sanitized["metadata"]["annotations"]["kueue-optimizer.gke.io/original-name"], "é-job")

        # Translated RayJob starting with non-ASCII alpha also preserves original-name across translation.
        raw_rayjob = {
            "apiVersion": "ray.io/v1",
            "kind": "RayJob",
            "metadata": {"name": "é-ray-job", "namespace": "team"},
            "spec": {
                "rayClusterSpec": {
                    "headGroupSpec": {"template": {"spec": {"containers": [{"name": "h", "image": "pause"}]}}},
                }
            },
        }
        translated, _ = _inject_pod_execution_time_and_sanitize_workflow(
            raw_rayjob, "10", 10.0, 10.0, translate_unsupported_crds=True
        )
        self.assertTrue(translated["metadata"]["name"].startswith("w-"))
        self.assertEqual(translated["metadata"]["annotations"]["kueue-optimizer.gke.io/original-name"], "é-ray-job")

    def test_rayjob_translation_includes_submitter_and_promotes_queue_labels(self) -> None:
        raw_rayjob = {
            "apiVersion": "ray.io/v1",
            "kind": "RayJob",
            "metadata": {"name": "rj-submitter-only", "namespace": "ns1"},
            "spec": {
                "submitterPodTemplate": {
                    "metadata": {
                        "labels": {
                            "kueue.x-k8s.io/queue-name": "lq-b",
                            "kueue.x-k8s.io/priority-class": "pc-ray-custom",
                        }
                    },
                    "spec": {
                        "priorityClassName": "pc-ray-custom",
                        "runtimeClassName": "rc-ray-custom",
                        "containers": [{"name": "submitter", "image": "pause"}],
                    },
                },
                "rayClusterSpec": {
                    "headGroupSpec": {
                        "template": {"spec": {"containers": [{"name": "head", "image": "pause"}]}}
                    },
                    "workerGroupSpecs": [
                        {
                            "groupName": "w",
                            "replicas": 1,
                            "template": {"spec": {"containers": [{"name": "worker", "image": "pause"}]}},
                        }
                    ],
                },
            },
        }
        translated, _ = _inject_pod_execution_time_and_sanitize_workflow(
            raw_rayjob, "10", 10.0, 10.0, translate_unsupported_crds=True
        )
        self.assertEqual(translated["kind"], "JobSet")
        rj_names = [rj["name"] for rj in translated["spec"]["replicatedJobs"]]
        self.assertIn("submitter", rj_names)
        self.assertEqual(translated["metadata"]["labels"]["kueue.x-k8s.io/queue-name"], "lq-b")
        self.assertEqual(translated["metadata"]["labels"]["kueue.x-k8s.io/priority-class"], "pc-ray-custom")

        # HTTPMode skips submitter pod, while local_queue_name fallback still populates JobSet labels.
        http_rayjob = {
            "apiVersion": "ray.io/v1",
            "kind": "RayJob",
            "metadata": {"name": "rj-http", "namespace": "ns1"},
            "spec": {
                "submissionMode": "HTTPMode",
                "submitterPodTemplate": {
                    "spec": {"containers": [{"name": "submitter", "image": "pause"}]},
                },
                "rayClusterSpec": raw_rayjob["spec"]["rayClusterSpec"],
            },
        }
        translated_http, _ = _inject_pod_execution_time_and_sanitize_workflow(
            http_rayjob, "10", 10.0, 10.0, translate_unsupported_crds=True, local_queue_name="lq-fallback"
        )
        self.assertNotIn("submitter", [rj["name"] for rj in translated_http["spec"]["replicatedJobs"]])
        self.assertEqual(translated_http["metadata"]["labels"]["kueue.x-k8s.io/queue-name"], "lq-fallback")

        # Empty submitterPodTemplate does not emit a bogus submitter replicatedJob when headGroupSpec exists.
        empty_sub_rayjob = {
            "apiVersion": "ray.io/v1",
            "kind": "RayJob",
            "metadata": {"name": "rj-empty-sub", "namespace": "ns1"},
            "spec": {
                "submitterPodTemplate": {},
                "rayClusterSpec": raw_rayjob["spec"]["rayClusterSpec"],
            },
        }
        translated_empty, _ = _inject_pod_execution_time_and_sanitize_workflow(
            empty_sub_rayjob, "10", 10.0, 10.0, translate_unsupported_crds=True
        )
        self.assertNotIn("submitter", [rj["name"] for rj in translated_empty["spec"]["replicatedJobs"]])

        # Full load_scenario_bundle admits submitter-only RayJob and synthesizes submitter PriorityClass/RuntimeClass.
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq-b", "ns1", "cq1")],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [_wf_ev(raw_rayjob, offset=5.0, wl_state="NotAdmitted", lq="")],
            )
            _write_jsonl(sc_dir / "execution-time.json", [])
            bundle = load_scenario_bundle(sc_dir, skip_initial_offset=True)
            self.assertEqual(len(bundle.scheduled_workflows), 1)
            wf_manifest = bundle.scheduled_workflows[0].manifest
            self.assertEqual(wf_manifest["kind"], "JobSet")
            self.assertIn("submitter", [rj["name"] for rj in wf_manifest["spec"]["replicatedJobs"]])
            self.assertEqual(wf_manifest["metadata"]["labels"]["kueue.x-k8s.io/queue-name"], "lq-b")
            self.assertEqual(wf_manifest["metadata"]["labels"]["kueue.x-k8s.io/priority-class"], "pc-ray-custom")
            prereq_pcs = {d["metadata"]["name"] for d in bundle.prereq_and_queue_docs if d.get("kind") == "PriorityClass"}
            prereq_rcs = {d["metadata"]["name"] for d in bundle.prereq_and_queue_docs if d.get("kind") == "RuntimeClass"}
            self.assertIn("pc-ray-custom", prereq_pcs)
            self.assertIn("rc-ray-custom", prereq_rcs)

    def test_outline_summarize_queue_load_uses_translated_manifest_kind(self) -> None:
        """F1: outline.py must summarize translated LWS/RayJob/RayCluster JobSet manifests without zeroing resources."""
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1", cpu="32", mem="128Gi"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            rayjob = {
                "apiVersion": "ray.io/v1",
                "kind": "RayJob",
                "metadata": {"name": "rj-outline", "namespace": "ns1", "labels": {"kueue.x-k8s.io/queue-name": "lq1"}},
                "spec": {
                    "rayClusterSpec": {
                        "headGroupSpec": {
                            "template": {
                                "spec": {
                                    "containers": [
                                        {"name": "head", "image": "pause", "resources": {"requests": {"cpu": "2", "memory": "4Gi"}}}
                                    ]
                                }
                            }
                        },
                        "workerGroupSpecs": [
                            {
                                "groupName": "wg",
                                "replicas": 2,
                                "template": {
                                    "spec": {
                                        "containers": [
                                            {"name": "w", "image": "pause", "resources": {"requests": {"cpu": "4", "memory": "8Gi"}}}
                                        ]
                                    }
                                },
                            }
                        ],
                    }
                },
            }
            _write_jsonl(sc_dir / "workflows.json", [_wf_ev(rayjob, offset=5.0, wl_state="NotAdmitted", lq="lq1")])
            _write_jsonl(sc_dir / "execution-time.json", [])
            bundle = load_scenario_bundle(sc_dir, skip_initial_offset=True)

        lq_docs = [d for d in bundle.prereq_and_queue_docs if d.get("kind") == "LocalQueue"]
        summary = outline_mod._summarize_queue_load(lq_docs, bundle.scheduled_workflows)
        self.assertEqual(summary.total_wf_pods, 3)
        self.assertAlmostEqual(summary.total_wf_cpu, 10.0)
        self.assertAlmostEqual(summary.total_wf_mem_gi, 20.0)
        self.assertAlmostEqual(float(summary.wf_stats_by_cq["cq1"]["cpu"]), 10.0)
        self.assertAlmostEqual(float(summary.wf_stats_by_cq["cq1"]["mem_gi"]), 20.0)

    def test_filter_initial_running_pods_preserves_pre_jump_pods_without_scheduling_time(self) -> None:
        """F2: Pods created between t0+initial_window and effective_start_epoch without schedulingTime must not vanish."""
        from chamber.scenario import filter_initial_running_pods

        pod_new_events = {
            ("infra-extra", "pre-jump-no-sched"): (
                50.0,
                {"apiVersion": "v1", "kind": "Pod", "name": "pre-jump-no-sched", "namespace": "infra-extra", "placement": "n1", "resourceRequest": {"cpu": "1", "memory": "1Gi"}},
            ),
            ("ns1", "pre-jump-before-admit"): (
                50.0,
                {"apiVersion": "v1", "kind": "Pod", "name": "pre-jump-before-admit", "namespace": "ns1", "placement": "n1", "resourceRequest": {"cpu": "1", "memory": "1Gi"}},
            ),
            ("ns1", "post-admit-pod"): (
                105.0,
                {"apiVersion": "v1", "kind": "Pod", "name": "post-admit-pod", "namespace": "ns1", "placement": "n1", "resourceRequest": {"cpu": "1", "memory": "1Gi"}},
            ),
        }
        qualifying, expired = filter_initial_running_pods(
            pod_new_events,
            {},
            t0_epoch=0.0,
            effective_start_epoch=100.0,
            initial_window_sec=1.0,
            earliest_admit_by_ns={"ns1": 105.0},
        )
        self.assertEqual(expired, 0)
        self.assertEqual(
            {(p_ns, p_name) for p_ns, p_name, *_ in qualifying},
            {("infra-extra", "pre-jump-no-sched"), ("ns1", "pre-jump-before-admit")},
        )

        # Full load_scenario_bundle check: pod at t=+50s (jump to t=+100s) is retained in initial_pods rather than dropped.
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [
                    _node_ev("n1", cpu="8", mem="32Gi", offset=0.0),
                    _ns_ev("ns1", offset=0.0),
                    _rf_ev("rf1", offset=0.0),
                    _cq_ev("cq1", offset=0.0),
                    _lq_ev("lq1", "ns1", "cq1", offset=0.0),
                    _pod_infra_ev("daemon-midgap", ns="kube-system", placement="n1", offset=50.0, cpu="1"),
                ],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [_wf_ev(_job_obj("j1", suspend=True), offset=100.0, wl_state="NotAdmitted", lq="lq1")],
            )
            _write_jsonl(sc_dir / "execution-time.json", [])
            bundle = load_scenario_bundle(sc_dir, skip_initial_offset=True)
            self.assertEqual([p.manifest["metadata"]["annotations"]["kueue-optimizer.gke.io/original-name"] for p in bundle.initial_pods], ["daemon-midgap"])

    def test_podgroup_deleted_without_object_marks_podgroup_deleted(self) -> None:
        """F3: Pod Deleted event with payload.object=None must still clear PodGroup membership."""
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            pg_pod_1 = {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {
                    "name": "pg-pod-1",
                    "namespace": "ns1",
                    "creationTimestamp": _ts(-10.0),
                    "labels": {"kueue.x-k8s.io/queue-name": "lq1"},
                    "annotations": {"kueue.x-k8s.io/pod-group-name": "pg1"},
                },
                "spec": {"containers": [{"name": "c", "image": "pause", "resources": {"requests": {"cpu": "1", "memory": "1Gi"}}}]},
            }
            pg_pod_2 = {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {
                    "name": "pg-pod-2",
                    "namespace": "ns1",
                    "creationTimestamp": _ts(-10.0),
                    "labels": {"kueue.x-k8s.io/queue-name": "lq1"},
                    "annotations": {"kueue.x-k8s.io/pod-group-name": "pg1"},
                },
                "spec": {"containers": [{"name": "c", "image": "pause", "resources": {"requests": {"cpu": "1", "memory": "1Gi"}}}]},
            }
            del_1 = {"timestamp": _ts(0.2), "eventType": "Deleted", "payload": {"objectKind": "Pod", "name": "pg-pod-1", "namespace": "ns1"}}
            del_2 = {"timestamp": _ts(0.3), "eventType": "Deleted", "payload": {"objectKind": "Pod", "name": "pg-pod-2", "namespace": "ns1"}}
            # Post-t0 job anchors effective_start_epoch at t=+5s, well after pg1 was deleted at t=+0.3s.
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(pg_pod_1, offset=0.0, wl_state="Admitted", lq="lq1"),
                    _wf_ev(pg_pod_2, offset=0.0, wl_state="Admitted", lq="lq1"),
                    del_1,
                    del_2,
                    _wf_ev(_job_obj("j-later", suspend=True), offset=5.0, wl_state="NotAdmitted", lq="lq1"),
                ],
            )
            _write_jsonl(sc_dir / "execution-time.json", [])
            bundle = load_scenario_bundle(sc_dir, skip_initial_offset=True)
            self.assertEqual(bundle.initial_workloads, [])

    def test_partition_admitted_candidates_loop2_aligns_jump_and_interruptions(self) -> None:
        """F4: Loop 2 must reject workloads created/admitted after jumped effective_start_epoch and requeueable-interrupted workloads."""
        t0 = _T0.timestamp()
        opts = _InitialBuildOptions(
            t0_epoch=t0,
            effective_start_epoch=t0 + 100.0,
            speedup=1.0,
            min_pod_duration_sec=0.5,
        )
        # 1) Created/admitted after jumped effective_start_epoch (within +0.5s window) -> must NOT become t0 active.
        post_jump = WorkloadExecutionInfo(
            workload_name="pg-post-jump",
            namespace="ns1",
            owner_kind="PodGroup",
            owner_name="pg-post-jump",
            local_queue_name="lq1",
            creation_epoch=t0 + 100.2,
            admitted_epochs=[t0 + 100.4],
        )
        # 2) Interrupted via NodeFailure/Evicted before effective_start_epoch without re-admission -> must NOT become t0 active.
        evicted_pre_start = WorkloadExecutionInfo(
            workload_name="pg-evicted-pre-start",
            namespace="ns1",
            owner_kind="PodGroup",
            owner_name="pg-evicted-pre-start",
            local_queue_name="lq1",
            creation_epoch=t0 - 10.0,
            admitted_epochs=[t0 - 5.0],
            requeueable_interrupted_epochs=[t0 + 20.0],
            interruption_reasons=["NodeFailure"],
        )
        # 3) Interrupted at +20s, re-admitted at +50s before effective_start_epoch=+100s -> STILL active at +100s.
        readmitted_pre_start = WorkloadExecutionInfo(
            workload_name="pg-readmitted-pre-start",
            namespace="ns1",
            owner_kind="PodGroup",
            owner_name="pg-readmitted-pre-start",
            local_queue_name="lq1",
            creation_epoch=t0 - 10.0,
            admitted_epochs=[t0 - 5.0, t0 + 50.0],
            preempted_epochs=[t0 + 20.0],
            interruption_reasons=["Preempted"],
        )
        exec_index = ExecutionTimeIndex(
            by_workload_name={
                ("ns1", "pg-post-jump"): post_jump,
                ("ns1", "pg-evicted-pre-start"): evicted_pre_start,
                ("ns1", "pg-readmitted-pre-start"): readmitted_pre_start,
            }
        )
        active, _, _ = loader_mod._partition_admitted_candidates(
            [],
            scheduled_not_admitted_owners=set(),
            exec_index=exec_index,
            next_post_t0_seq=1,
            opts=opts,
        )
        self.assertEqual([c.name for c in active], ["pg-readmitted-pre-start"])

    def test_ray_workergroup_num_of_hosts_counted_in_templates_and_untranslated_sanitize(self) -> None:
        """F5: iter_workflow_pod_templates and untranslated RayJob/RayCluster sanitization must multiply by numOfHosts."""
        raycluster = {
            "apiVersion": "ray.io/v1",
            "kind": "RayCluster",
            "metadata": {"name": "rc-multihost", "namespace": "ns1"},
            "spec": {
                "headGroupSpec": {
                    "template": {"spec": {"containers": [{"name": "head", "image": "pause", "resources": {"requests": {"cpu": "2", "memory": "4Gi"}}}]}}
                },
                "workerGroupSpecs": [
                    {
                        "groupName": "tpu-wg",
                        "replicas": 2,
                        "numOfHosts": 4,
                        "template": {"spec": {"containers": [{"name": "w", "image": "pause", "resources": {"requests": {"cpu": "4", "memory": "8Gi"}}}]}}
                    }
                ],
            },
        }
        rayjob = {
            "apiVersion": "ray.io/v1",
            "kind": "RayJob",
            "metadata": {"name": "rj-multihost", "namespace": "ns1"},
            "spec": {
                "submitterPodTemplate": {"spec": {"containers": [{"name": "sub", "image": "pause", "resources": {"requests": {"cpu": "1", "memory": "1Gi"}}}]}},
                "rayClusterSpec": raycluster["spec"],
            },
        }
        rc_shapes = extract_workflow_podset_shapes(raycluster, "RayCluster")
        self.assertEqual([(n, c) for n, c, _ in rc_shapes], [("head", 1), ("tpu-wg", 8)])
        rj_shapes = extract_workflow_podset_shapes(rayjob, "RayJob")
        self.assertEqual([(n, c) for n, c, _ in rj_shapes], [("submitter", 1), ("head", 1), ("tpu-wg", 8)])

        _, rc_pods = _inject_pod_execution_time_and_sanitize_workflow(
            raycluster, "10", 10.0, 10.0, translate_unsupported_crds=False
        )
        _, rj_pods = _inject_pod_execution_time_and_sanitize_workflow(
            rayjob, "10", 10.0, 10.0, translate_unsupported_crds=False
        )
        self.assertEqual(rc_pods, 9)
        self.assertEqual(rj_pods, 10)

    def test_deployment_promotes_template_priority_class_and_candidate_resolves_template_queue_name(self) -> None:
        """F6: Deployment preserves template priority-class and t0 candidate resolves template queue-name across multi-LQ."""
        dep = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "dep-tpl-meta", "namespace": "ns1"},
            "spec": {
                "replicas": 1,
                "template": {
                    "metadata": {
                        "labels": {
                            "kueue.x-k8s.io/queue-name": "lq-b",
                            "kueue.x-k8s.io/priority-class": "pc-high",
                        }
                    },
                    "spec": {
                        "containers": [{"name": "c", "image": "pause", "resources": {"requests": {"cpu": "1", "memory": "1Gi"}}}]
                    },
                },
            },
        }
        sanitized, _ = _inject_pod_execution_time_and_sanitize_workflow(dep, "1", 1.0, 1.0)
        self.assertEqual(sanitized["metadata"]["labels"]["kueue.x-k8s.io/queue-name"], "lq-b")
        self.assertEqual(sanitized["metadata"]["labels"]["kueue.x-k8s.io/priority-class"], "pc-high")
        self.assertNotIn("kueue.x-k8s.io/priority-class", sanitized["spec"]["template"]["metadata"].get("labels", {}))

        # With two LocalQueues and two ClusterQueues in ns1, _resolve_cq_and_lq_for_candidate must still find lq-b/cq-b.
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [
                    _node_ev("n1"),
                    _ns_ev("ns1"),
                    _rf_ev("rf1"),
                    _cq_ev("cq-a"),
                    _cq_ev("cq-b"),
                    _lq_ev("lq-a", "ns1", "cq-a"),
                    _lq_ev("lq-b", "ns1", "cq-b"),
                    {
                        "timestamp": _ts(0.0),
                        "eventType": "New",
                        "payload": {"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "WorkloadPriorityClass", "metadata": {"name": "pc-high"}, "value": 500},
                    },
                ],
            )
            _write_jsonl(sc_dir / "workflows.json", [_wf_ev(dep, offset=0.0, wl_state="Admitted", lq="")])
            _write_jsonl(sc_dir / "execution-time.json", [])
            bundle = load_scenario_bundle(sc_dir, skip_initial_offset=False)
            self.assertEqual(len(bundle.initial_deployments), 1)
            idep = bundle.initial_deployments[0]
            self.assertEqual(idep.local_queue_name, "lq-b")
            self.assertEqual(idep.cluster_queue_name, "cq-b")
            self.assertEqual(idep.priority_class_name, "pc-high")
            self.assertEqual(idep.priority, 500)

    def test_validation_enforces_contract_enums_spec_dict_and_numeric_bounds(self) -> None:
        """F7: Contract eventType/workloadState enums, dict spec, and positive finite numeric options are enforced."""
        from runner.validation import validate_workflow_events

        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(sc_dir / "infra.json", [_node_ev("n1"), _ns_ev("ns1")])
            _write_jsonl(sc_dir / "workflows.json", [_wf_ev(_job_obj("j1", suspend=True), offset=1.0, wl_state="NotAdmitted")])
            _write_jsonl(sc_dir / "execution-time.json", [])

            for bad_kwargs in (
                {"speedup": 0.0},
                {"speedup": -2.0},
                {"speedup": float("nan")},
                {"min_pod_duration_sec": 0.0},
                {"default_exec_sec": -1.0},
                {"initial_window_sec": -0.5},
                {"interrupted_duration_multiplier": float("nan")},
                {"interrupted_duration_multiplier": float("inf")},
            ):
                with self.assertRaises(ValueError):
                    load_scenario_bundle(sc_dir, **bad_kwargs)  # type: ignore[arg-type]

            # Invalid workflow eventType, workloadState, and non-dict spec fail validation.
            bad_wf_ev = _wf_ev(_job_obj("j1"), ev_type="Modified")
            with self.assertRaisesRegex(ValueError, "eventType"):
                validate_workflow_events([bad_wf_ev], sc_dir / "workflows.json")

            bad_state_ev = _wf_ev(_job_obj("j1"), wl_state="Pending")
            with self.assertRaisesRegex(ValueError, "workloadState"):
                validate_workflow_events([bad_state_ev], sc_dir / "workflows.json")

            bad_spec_obj = _job_obj("j1")
            bad_spec_obj["spec"] = ["not-a-dict"]
            with self.assertRaisesRegex(ValueError, "payload\\.object\\.spec"):
                validate_workflow_events([_wf_ev(bad_spec_obj)], sc_dir / "workflows.json")

            # Invalid infra eventType fails load_scenario_bundle.
            _write_jsonl(sc_dir / "infra.json", [{**_node_ev("n1"), "eventType": "Added"}])
            with self.assertRaisesRegex(ValueError, "eventType"):
                load_scenario_bundle(sc_dir)

            # Invalid execution-time eventType fails strict indexing.
            bad_exec = sc_dir / "bad-exec.json"
            _write_jsonl(bad_exec, [_exec_ev("wl1", "j1", ev_type="Queued")])
            with self.assertRaisesRegex(ValueError, "eventType"):
                index_execution_times(bad_exec, strict_timestamps=True)

    def test_resolve_podset_assignment_uses_first_non_empty_placement(self) -> None:
        """F11: _resolve_podset_assignment_for_group must skip leading empty placements when matching flavor."""
        parsed_infra = _ParsedInfra(
            nodes_by_name={
                "node-b": {
                    "apiVersion": "v1",
                    "kind": "Node",
                    "metadata": {"name": "node-b", "labels": {"pool": "b"}},
                }
            },
            namespaces_by_name={},
            runtime_classes_by_name={},
            topologies_by_name={},
            flavors_by_name={
                "rf-a": {"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": {"name": "rf-a"}, "spec": {"nodeLabels": {"pool": "a"}}},
                "rf-b": {"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": {"name": "rf-b"}, "spec": {"nodeLabels": {"pool": "b"}}},
            },
            cohorts_by_name={},
            priority_classes_by_name={},
            cqs_by_name={},
            lqs_by_key={},
            pod_new_events={},
            pod_delete_epochs={},
        )
        cq_doc = {
            "spec": {
                "resourceGroups": [
                    {
                        "coveredResources": ["cpu"],
                        "flavors": [{"name": "rf-a"}, {"name": "rf-b"}],
                    }
                ]
            }
        }
        psa, _ = loader_mod._resolve_podset_assignment_for_group(
            role_hash="abcd1234",
            count=2,
            reqs={"cpu": "1"},
            placements=["", "node-b"],
            cq_doc=cq_doc,
            parsed_infra=parsed_infra,
            scraped_psas=[],
        )
        self.assertEqual(psa["flavors"]["cpu"], "rf-b")

    def test_partition_admitted_candidates_loop1_multi_preemption_pre_start_readmission(self) -> None:
        """Loop 1 must retain a candidate readmitted after multiple pre-start preemptions, and drop if re-preempted."""
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1", cpu="8", mem="32Gi"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            # Pre-start timeline: admit@10, preempt@20, admit@30, preempt@40, admit@50 -> active at effective_start=60.
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(_job_obj("j-multi", suspend=False, creation_off=5.0), offset=10.0, wl_state="Admitted", lq="lq1"),
                    _wf_ev(_job_obj("j-later", suspend=True), offset=60.0, wl_state="NotAdmitted", lq="lq1"),
                ],
            )
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev("wl-multi", "j-multi", offset=10.0, ev_type="Admitted", duration_sec=30.0),
                    _exec_ev("wl-multi", "j-multi", offset=20.0, ev_type="PartialExecution", duration_sec=5.0),
                    _exec_ev("wl-multi", "j-multi", offset=30.0, ev_type="Admitted", duration_sec=30.0),
                    _exec_ev("wl-multi", "j-multi", offset=40.0, ev_type="PartialExecution", duration_sec=5.0),
                    _exec_ev("wl-multi", "j-multi", offset=50.0, ev_type="Admitted", duration_sec=30.0),
                ],
            )
            bundle = load_scenario_bundle(sc_dir, skip_initial_offset=True)
            self.assertEqual({w.workload_name for w in bundle.initial_workloads}, {"t0pg-j-multi"})

            # Add one more pre-start preemption at 55 (not followed by admission) -> must NOT stay in initial_workloads.
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev("wl-multi", "j-multi", offset=10.0, ev_type="Admitted", duration_sec=30.0),
                    _exec_ev("wl-multi", "j-multi", offset=20.0, ev_type="PartialExecution", duration_sec=5.0),
                    _exec_ev("wl-multi", "j-multi", offset=30.0, ev_type="Admitted", duration_sec=30.0),
                    _exec_ev("wl-multi", "j-multi", offset=40.0, ev_type="PartialExecution", duration_sec=5.0),
                    _exec_ev("wl-multi", "j-multi", offset=50.0, ev_type="Admitted", duration_sec=30.0),
                    _exec_ev("wl-multi", "j-multi", offset=55.0, ev_type="PartialExecution", duration_sec=5.0),
                ],
            )
            bundle_preempted = load_scenario_bundle(sc_dir, skip_initial_offset=True)
            self.assertEqual(bundle_preempted.initial_workloads, [])
            self.assertEqual(
                [w.name for w in bundle_preempted.scheduled_workflows if w.name == "j-multi"],
                ["j-multi"],
            )

    def test_partition_admitted_candidates_loop1_blocks_podgroup_worker_copy_and_evicted_pre_start(self) -> None:
        """Loop 1 must exclude pre-start-interrupted PodGroups, MK worker copies, and Evicted->post-start Preempted Jobs."""
        # 1. PodGroup from workflows.json preempted before effective_start_epoch without pre-start re-admission.
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1", cpu="8", mem="32Gi"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            pg_pod = {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {
                    "name": "pg-pod-0",
                    "namespace": "ns1",
                    "creationTimestamp": _ts(5.0),
                    "labels": {
                        "kueue.x-k8s.io/queue-name": "lq1",
                        "kueue.x-k8s.io/pod-group-name": "pg-pre",
                        "kueue.x-k8s.io/pod-group-total-count": "1",
                    },
                },
                "spec": {"containers": [{"name": "c", "image": "pause", "resources": {"requests": {"cpu": "2", "memory": "4Gi"}}}]},
            }
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(pg_pod, offset=10.0, wl_state="Admitted", lq="lq1"),
                    _wf_ev(_job_obj("j-later", suspend=True), offset=60.0, wl_state="NotAdmitted", lq="lq1"),
                ],
            )
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev("pg-pre", "pg-pre", owner_kind="PodGroup", offset=10.0, ev_type="Admitted", duration_sec=30.0),
                    _exec_ev("pg-pre", "pg-pre", owner_kind="PodGroup", offset=20.0, ev_type="PartialExecution", duration_sec=5.0),
                ],
            )
            pg_bundle = load_scenario_bundle(sc_dir, skip_initial_offset=True)
            self.assertEqual(pg_bundle.initial_workloads, [])

        # 2. MultiKueue worker remote copy interrupted before effective_start_epoch without pre-start re-admission.
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1", cpu="8", mem="32Gi"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(
                        _job_obj("j-mk-worker", suspend=False, creation_off=5.0, managed_by="kueue.x-k8s.io/multikueue"),
                        offset=10.0,
                        wl_state="Admitted",
                        lq="lq1",
                    ),
                    _wf_ev(_job_obj("j-later", suspend=True), offset=60.0, wl_state="NotAdmitted", lq="lq1"),
                ],
            )
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev(
                        "wl-mk-worker",
                        "j-mk-worker",
                        offset=10.0,
                        ev_type="Admitted",
                        duration_sec=30.0,
                        mk_origin="mk-origin",
                    ),
                    _exec_ev(
                        "wl-mk-worker",
                        "j-mk-worker",
                        offset=20.0,
                        ev_type="PartialExecution",
                        duration_sec=5.0,
                        mk_origin="mk-origin",
                    ),
                ],
            )
            mk_worker_bundle = load_scenario_bundle(
                sc_dir,
                skip_initial_offset=True,
                is_multikueue_worker=True,
                preserve_multikueue=True,
            )
            self.assertEqual(mk_worker_bundle.initial_workloads, [])

        # 3. Pre-start Evicted interruption (t=20) followed by post-start Preempted event (t=80 > effective_start=60).
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1", cpu="8", mem="32Gi"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(_job_obj("j-evicted-pre", suspend=False, creation_off=5.0), offset=10.0, wl_state="Admitted", lq="lq1"),
                    _wf_ev(_job_obj("j-later", suspend=True), offset=60.0, wl_state="NotAdmitted", lq="lq1"),
                ],
            )
            evicted_ev = _exec_ev("wl-evpre", "j-evicted-pre", offset=20.0, ev_type="PartialExecution", duration_sec=5.0)
            evicted_ev["payload"]["interruptionReason"] = "NodeFailure"
            evicted_ev["payload"]["preempted"] = False
            post_preempt_ev = _exec_ev("wl-evpre", "j-evicted-pre", offset=80.0, ev_type="PartialExecution", duration_sec=10.0)
            post_preempt_ev["payload"]["interruptionReason"] = "Preempted"
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev("wl-evpre", "j-evicted-pre", offset=10.0, ev_type="Admitted", duration_sec=30.0),
                    evicted_ev,
                    post_preempt_ev,
                ],
            )
            evicted_bundle = load_scenario_bundle(sc_dir, skip_initial_offset=True)
            self.assertEqual(evicted_bundle.initial_workloads, [])
            self.assertEqual(
                [w.name for w in evicted_bundle.scheduled_workflows if w.name == "j-evicted-pre"],
                ["j-evicted-pre"],
            )


class TestRunnerLoaderR4Fixes(unittest.TestCase):
    """Regression tests for Round 4 loader, validation, outline, controller_config, and scraper_proc fixes."""

    def test_r4_validation_restart_policy_zero_replicas_name_dedup_runtimeclass_and_node_extras(self) -> None:
        from runner import validation as val_mod

        # B1: Force restartPolicy="Never" on translated LWS/RayCluster/RayJob -> JobSet inner Jobs.
        lws_obj = {
            "apiVersion": "leaderworkerset.x-k8s.io/v1",
            "kind": "LeaderWorkerSet",
            "metadata": {"name": "lws-always", "namespace": "ns1", "labels": {"kueue.x-k8s.io/queue-name": "lq1"}},
            "spec": {
                "replicas": 1,
                "leaderWorkerTemplate": {
                    "size": 2,
                    "leaderTemplate": {
                        "spec": {
                            "restartPolicy": "Always",
                            "containers": [{"name": "c", "image": "pause", "resources": {"requests": {"cpu": "1"}}}],
                        }
                    },
                    "workerTemplate": {
                        "spec": {
                            "restartPolicy": "Always",
                            "containers": [{"name": "c", "image": "pause", "resources": {"requests": {"cpu": "1"}}}],
                        }
                    },
                },
            },
        }
        lws_sanitized, lws_pods = _inject_pod_execution_time_and_sanitize_workflow(
            lws_obj, "10s", 10.0, 10.0, local_queue_name="lq1"
        )
        self.assertEqual(lws_sanitized["kind"], "JobSet")
        self.assertEqual(lws_pods, 2)
        for rj in lws_sanitized["spec"]["replicatedJobs"]:
            self.assertEqual(rj["template"]["spec"]["template"]["spec"]["restartPolicy"], "Never")

        # B9 & B10: RayCluster with replicas==0 worker group + colliding worker group names ("head", "wg1", "wg1").
        ray_obj = {
            "apiVersion": "ray.io/v1",
            "kind": "RayCluster",
            "metadata": {"name": "rc-zero-dup", "namespace": "ns1", "labels": {"kueue.x-k8s.io/queue-name": "lq1"}},
            "spec": {
                "headGroupSpec": {
                    "template": {
                        "spec": {
                            "restartPolicy": "Always",
                            "containers": [{"name": "h", "image": "pause", "resources": {"requests": {"cpu": "1"}}}],
                        }
                    }
                },
                "workerGroupSpecs": [
                    {
                        "groupName": "zero-group",
                        "replicas": 0,
                        "template": {
                            "spec": {"containers": [{"name": "w", "image": "pause", "resources": {"requests": {"cpu": "1"}}}]}
                        },
                    },
                    {
                        "groupName": "head",
                        "replicas": 1,
                        "template": {
                            "spec": {
                                "restartPolicy": "Always",
                                "containers": [{"name": "w", "image": "pause", "resources": {"requests": {"cpu": "1"}}}],
                            }
                        },
                    },
                    {
                        "groupName": "wg-alpha-long-prefix-a",
                        "replicas": 1,
                        "template": {
                            "spec": {"containers": [{"name": "w", "image": "pause", "resources": {"requests": {"cpu": "1"}}}]}
                        },
                    },
                    {
                        "groupName": "wg-alpha-long-prefix-b",
                        "replicas": 1,
                        "template": {
                            "spec": {"containers": [{"name": "w", "image": "pause", "resources": {"requests": {"cpu": "1"}}}]}
                        },
                    },
                ],
            },
        }
        ray_sanitized, ray_pods = _inject_pod_execution_time_and_sanitize_workflow(
            ray_obj, "10s", 10.0, 10.0, local_queue_name="lq1"
        )
        self.assertEqual(ray_sanitized["kind"], "JobSet")
        self.assertEqual(ray_pods, 4)  # 1 head + 0 (zero-group) + 1 + 1 + 1
        rj_names = [rj["name"] for rj in ray_sanitized["spec"]["replicatedJobs"]]
        self.assertEqual(len(rj_names), len(set(rj_names)), f"colliding replicatedJob names: {rj_names}")
        self.assertNotIn("zero-group", rj_names)
        for rj in ray_sanitized["spec"]["replicatedJobs"]:
            self.assertEqual(rj["template"]["spec"]["template"]["spec"]["restartPolicy"], "Never")

        # B9: LWS with explicit replicas == 0 produces 0 pods.
        lws_zero = dict(lws_obj)
        lws_zero["spec"] = dict(lws_obj["spec"], replicas=0)
        lws_zero_san, lws_zero_pods = _inject_pod_execution_time_and_sanitize_workflow(
            lws_zero, "10s", 10.0, 10.0, local_queue_name="lq1"
        )
        self.assertEqual(lws_zero_pods, 0)
        self.assertEqual(lws_zero_san["spec"]["replicatedJobs"][0]["replicas"], 0)

        # B11: Distinct pod spec.overhead maps to distinct RuntimeClass names & manifests.
        j_ov1 = _job_obj("j-ov1", suspend=True)
        j_ov1["spec"]["template"]["spec"]["overhead"] = {"cpu": "250m", "memory": "256Mi"}
        j_ov2 = _job_obj("j-ov2", suspend=True)
        j_ov2["spec"]["template"]["spec"]["overhead"] = {"cpu": "500m", "memory": "1Gi"}
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(j_ov1, offset=1.0, wl_state="NotAdmitted", lq="lq1"),
                    _wf_ev(j_ov2, offset=2.0, wl_state="NotAdmitted", lq="lq1"),
                ],
            )
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev("wl-ov1", "j-ov1", offset=1.0, ev_type="FullExecution", duration_sec=10.0),
                    _exec_ev("wl-ov2", "j-ov2", offset=2.0, ev_type="FullExecution", duration_sec=10.0),
                ],
            )
            b_ov = load_scenario_bundle(sc_dir, skip_initial_offset=True)
            rc_names = [
                w.manifest["spec"]["template"]["spec"]["runtimeClassName"]
                for w in b_ov.scheduled_workflows
            ]
            self.assertEqual(len(set(rc_names)), 2, f"expected distinct RuntimeClasses, got {rc_names}")
            rc_docs = {
                d["metadata"]["name"]: d
                for d in b_ov.prereq_and_queue_docs
                if d.get("kind") == "RuntimeClass"
            }
            self.assertEqual(set(rc_names), set(rc_docs.keys()))
            self.assertEqual(rc_docs[rc_names[0]]["overhead"]["podFixed"]["cpu"], "250m")
            self.assertEqual(rc_docs[rc_names[1]]["overhead"]["podFixed"]["cpu"], "500m")

        # B18 & B26: Secondary extended resources preserved in node-extra-resources; podCIDR valid for huge node_idx.
        node_payload = {
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": "n-multi-res", "labels": {"kubernetes.io/hostname": "n-multi-res"}},
            "status": {
                "capacity": {
                    "cpu": "64",
                    "memory": "256Gi",
                    "pods": "110",
                    "nvidia.com/gpu": "8",
                    "rdma/hca_shared": "4",
                    "ephemeral-storage": "500Gi",
                },
                "allocatable": {
                    "cpu": "64",
                    "memory": "256Gi",
                    "pods": "110",
                    "nvidia.com/gpu": "8",
                    "rdma/hca_shared": "4",
                    "ephemeral-storage": "500Gi",
                },
                "conditions": [{"type": "Ready", "status": "True"}],
            },
        }
        prep_node = val_mod._prepare_node_manifest(node_payload, node_idx=50000)
        anns = prep_node["metadata"]["annotations"]
        self.assertEqual(anns["kueue-optimizer.gke.io/node-accel-resource"], "nvidia.com/gpu")
        extra_res = json.loads(anns["kueue-optimizer.gke.io/node-extra-resources"])
        self.assertEqual(extra_res.get("rdma/hca_shared"), "4")
        self.assertEqual(extra_res.get("ephemeral-storage"), "500Gi")
        cidr = prep_node["spec"]["podCIDR"]
        octets = [int(x) for x in cidr.split("/")[0].split(".")]
        self.assertTrue(all(0 <= o <= 255 for o in octets), f"invalid IPv4 podCIDR: {cidr}")

        # B24: _patch_pod_spec handles "limits": None without crashing when mirroring extended resources.
        job_null_limits = _job_obj("j-null-lim", suspend=True)
        job_null_limits["spec"]["template"]["spec"]["containers"][0]["resources"] = {
            "requests": {"cpu": "1", "nvidia.com/gpu": "2"},
            "limits": None,
        }
        patched_lim, _ = _inject_pod_execution_time_and_sanitize_workflow(
            job_null_limits, "10s", 10.0, 10.0, local_queue_name="lq1"
        )
        self.assertEqual(
            patched_lim["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]["nvidia.com/gpu"],
            "2",
        )

    def test_r4_noexecute_taint_tolerations_on_t0_and_post_t0_pods(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            node = _node_ev("n-tainted", cpu="16", mem="64Gi")
            node["payload"]["spec"] = {
                "taints": [
                    {"key": "cloud.google.com/gke-spot", "value": "true", "effect": "NoExecute"},
                    {"key": "node.kubernetes.io/not-ready", "effect": "NoExecute"},
                ]
            }
            unmanaged = _pod_infra_ev("unmanaged-pods-n-tainted", ns="infra-pods", placement="n-tainted", cpu="2")
            unmanaged["payload"]["aggregatedPodCount"] = 3
            post_infra = _pod_infra_ev("late-sys-pod", ns="infra-pods", placement="n-tainted", offset=15.0, cpu="1")
            _write_jsonl(
                sc_dir / "infra.json",
                [node, _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1"), unmanaged, post_infra],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(_job_obj("j-t0", suspend=False, creation_off=-5.0), offset=0.0, wl_state="Admitted", lq="lq1"),
                    _wf_ev(_job_obj("j-post", suspend=True), offset=5.0, wl_state="NotAdmitted", lq="lq1"),
                ],
            )
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev("wl-t0", "j-t0", offset=0.0, ev_type="Admitted", duration_sec=30.0),
                    _exec_ev("wl-post", "j-post", offset=5.0, ev_type="FullExecution", duration_sec=10.0),
                ],
            )
            bundle = load_scenario_bundle(sc_dir, skip_initial_offset=False)
            pods_to_check: list[dict[str, Any]] = []
            self.assertEqual(len(bundle.initial_workloads), 1)
            pods_to_check.append(bundle.initial_workloads[0].pods[0].manifest)
            self.assertEqual(len(bundle.initial_pods), 1)
            pods_to_check.append(bundle.initial_pods[0].manifest)
            post_pod_events = [ie for ie in bundle.scheduled_infra_events if ie.object_kind == "Pod"]
            self.assertEqual(len(post_pod_events), 1)
            pods_to_check.append(post_pod_events[0].manifest)

            for pm in pods_to_check:
                tols = pm["spec"].get("tolerations") or []
                keys_noexec = {t.get("key") for t in tols if t.get("effect") == "NoExecute"}
                self.assertIn("cloud.google.com/gke-spot", keys_noexec, f"missing spot NoExecute toleration on {pm}")
                self.assertNotIn("node.kubernetes.io/not-ready", keys_noexec)
                self.assertFalse(
                    any(t.get("operator") == "Exists" and t.get("effect") == "NoExecute" and not t.get("key") for t in tols),
                    f"unexpected wildcard NoExecute toleration on {pm}",
                )

    def test_r4_unmanaged_pods_namespace_preservation_pre_jump_update_and_outline(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            agg_new = _pod_infra_ev("unmanaged-pods-n1", ns="infra-pods", placement="n1", offset=0.0, cpu="2")
            agg_new["payload"]["aggregatedPodCount"] = 12
            agg_upd = {
                "timestamp": _ts(5.0),
                "eventType": "Update",
                "payload": {
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "name": "unmanaged-pods-n1",
                    "namespace": "infra-pods",
                    "placement": "n1",
                    "aggregatedPodCount": 18,
                    "resourceRequest": {"cpu": "6", "memory": "12Gi"},
                },
            }
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1", cpu="16", mem="64Gi"), _ns_ev("team-a"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "team-a", "cq1"), agg_new, agg_upd],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [_wf_ev(_job_obj("j-1", ns="team-a", suspend=True), offset=10.0, wl_state="NotAdmitted", lq="lq1")],
            )
            _write_jsonl(
                sc_dir / "execution-time.json",
                [_exec_ev("wl-1", "j-1", ns="team-a", offset=10.0, ev_type="FullExecution", duration_sec=10.0)],
            )
            bundle = load_scenario_bundle(sc_dir, skip_initial_offset=True, override_workload_namespace="team-x")
            self.assertEqual(len(bundle.initial_pods), 1)
            ipod = bundle.initial_pods[0]
            self.assertEqual(ipod.namespace, "infra-pods")
            self.assertEqual(
                ipod.manifest["metadata"]["annotations"].get("kueue-optimizer.gke.io/original-namespace"),
                "infra-pods",
            )
            self.assertEqual(ipod.resource_request.get("cpu"), "6")
            self.assertEqual(ipod.aggregated_pod_count, 18)
            self.assertEqual(
                ipod.manifest["metadata"]["annotations"].get("kueue-optimizer.gke.io/aggregated-pod-count"),
                "18",
            )

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                outline_mod.print_scenario_outline(bundle, speedup=1.0)
            out = buf.getvalue()
            self.assertIn("18 running pod(s)", out)
            self.assertIn("Pods=18/110", out)
            self.assertIn("1 per-node aggregate(s)", out)

    def test_r4_t0_end_epoch_preempted_finished_interruption_order_and_prestart_cancel(self) -> None:
        # B5: Multi-preemption pre-start re-admission uses latest pre-start admission (50s, not min 10s).
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1", cpu="16", mem="64Gi"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(_job_obj("j-multi", suspend=False, creation_off=5.0), offset=10.0, wl_state="Admitted", lq="lq1"),
                    _wf_ev(_job_obj("j-start", suspend=True), offset=60.0, wl_state="NotAdmitted", lq="lq1"),
                ],
            )
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev("wl-multi", "j-multi", offset=10.0, ev_type="Admitted"),
                    _exec_ev("wl-multi", "j-multi", offset=20.0, ev_type="PartialExecution", duration_sec=5.0),
                    _exec_ev("wl-multi", "j-multi", offset=50.0, ev_type="Admitted"),
                    _exec_ev("wl-multi", "j-multi", offset=80.0, ev_type="FullExecution", duration_sec=30.0),
                    _exec_ev("wl-start", "j-start", offset=60.0, ev_type="FullExecution", duration_sec=10.0),
                ],
            )
            b_multi = load_scenario_bundle(sc_dir, skip_initial_offset=True)
            self.assertEqual(len(b_multi.initial_workloads), 1)
            # active_adm_ep=50, full_end_epoch=80, effective_start=60 -> remaining=20s (not 0.1s!).
            self.assertAlmostEqual(b_multi.initial_workloads[0].pods[0].remaining_duration_sec, 20.0, places=2)

        # B6: Preempted-then-finished pre-start t0 workload supersedes its preempt_item.
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1", cpu="16", mem="64Gi"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(_job_obj("j-fin", suspend=False, creation_off=0.0), offset=0.0, wl_state="Admitted", lq="lq1"),
                    _wf_ev(_job_obj("j-fin", suspend=True, creation_off=0.0), offset=10.0, ev_type="Update", wl_state="NotAdmitted", lq="lq1"),
                    _wf_ev(_job_obj("j-later", suspend=True), offset=50.0, wl_state="NotAdmitted", lq="lq1"),
                ],
            )
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev("wl-fin", "j-fin", offset=0.0, ev_type="Admitted"),
                    _exec_ev("wl-fin", "j-fin", offset=10.0, ev_type="PartialExecution", duration_sec=5.0),
                    _exec_ev("wl-fin", "j-fin", offset=20.0, ev_type="Admitted"),
                    _exec_ev("wl-fin", "j-fin", offset=30.0, ev_type="FullExecution", duration_sec=10.0),
                    _exec_ev("wl-later", "j-later", offset=50.0, ev_type="FullExecution", duration_sec=10.0),
                ],
            )
            b_fin = load_scenario_bundle(sc_dir, skip_initial_offset=True)
            self.assertEqual(b_fin.initial_workloads, [])
            self.assertEqual([w.name for w in b_fin.scheduled_workflows], ["j-later"])

        # B7: NodeFailure before later Preempted picks earliest epoch; multi-preemption picks latest active epoch.
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1", cpu="16", mem="64Gi"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(_job_obj("j-nf", suspend=False, creation_off=0.0), offset=0.0, wl_state="Admitted", lq="lq1"),
                    _wf_ev(_job_obj("j-later", suspend=True), offset=100.0, wl_state="NotAdmitted", lq="lq1"),
                ],
            )
            nf_ev = _exec_ev("wl-nf", "j-nf", offset=15.0, ev_type="PartialExecution", duration_sec=5.0)
            nf_ev["payload"]["interruptionReason"] = "NodeFailure"
            nf_ev["payload"]["preempted"] = False
            pr_ev = _exec_ev("wl-nf", "j-nf", offset=45.0, ev_type="PartialExecution", duration_sec=5.0)
            pr_ev["payload"]["interruptionReason"] = "Preempted"
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev("wl-nf", "j-nf", offset=0.0, ev_type="Admitted"),
                    nf_ev,
                    _exec_ev("wl-nf", "j-nf", offset=30.0, ev_type="Admitted"),
                    pr_ev,
                    _exec_ev("wl-later", "j-later", offset=100.0, ev_type="FullExecution", duration_sec=10.0),
                ],
            )
            b_nf = load_scenario_bundle(sc_dir, skip_initial_offset=True)
            resub = [w for w in b_nf.scheduled_workflows if w.name == "j-nf"]
            self.assertEqual(len(resub), 1)
            # Active un-readmitted interruption is at t=45s (not stale t=15s), so raw_offset_from_t0_sec == 45.0.
            self.assertAlmostEqual(resub[0].raw_offset_from_t0_sec, 45.0, places=2)

        # B8: Pre-start cancelled t0 workload emits NO phantom t=0.0 ScheduledWorkflowDeletion and doesn't stall jump.
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1", cpu="16", mem="64Gi"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(_job_obj("j-cancelled-early", suspend=False, creation_off=0.0), offset=0.0, wl_state="Admitted", lq="lq1"),
                    _wf_ev(_job_obj("j-cancelled-early", suspend=False, creation_off=0.0), offset=5.0, ev_type="Deleted", wl_state="Admitted", lq="lq1"),
                    _wf_ev(_job_obj("j-later", suspend=True), offset=40.0, wl_state="NotAdmitted", lq="lq1"),
                ],
            )
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev("wl-ce", "j-cancelled-early", offset=0.0, ev_type="Admitted"),
                    _exec_ev("wl-later", "j-later", offset=40.0, ev_type="FullExecution", duration_sec=10.0),
                ],
            )
            b_ce = load_scenario_bundle(sc_dir, skip_initial_offset=True)
            self.assertEqual(b_ce.initial_workloads, [])
            self.assertEqual(b_ce.scheduled_workflow_deletions, [])
            self.assertAlmostEqual(b_ce.initial_jump_raw_sec, 40.0, places=2)

    def test_r4_tas_partial_placement_outline_fixes_and_loader_p2s(self) -> None:
        # B12: Partial empty placement on TAS PodSetAssignment keeps sum(podCounts) == count.
        node_docs = {
            "n1": {
                "metadata": {"name": "n1", "labels": {"kubernetes.io/hostname": "n1", "rack": "r1"}},
                "status": {"allocatable": {"cpu": "8", "memory": "32Gi"}},
            }
        }
        topo_docs = {
            "t1": {"metadata": {"name": "t1"}, "spec": {"levels": [{"nodeLabel": "rack"}, {"nodeLabel": "kubernetes.io/hostname"}]}}
        }
        rf_docs = {"rf1": {"metadata": {"name": "rf1"}, "spec": {"topologyName": "t1"}}}
        parsed_tas = _ParsedInfra(
            nodes_by_name=node_docs,
            namespaces_by_name={},
            runtime_classes_by_name={},
            topologies_by_name=topo_docs,
            flavors_by_name=rf_docs,
            cohorts_by_name={},
            priority_classes_by_name={},
            cqs_by_name={},
            lqs_by_key={},
            pod_new_events={},
            pod_delete_epochs={},
        )
        psa, uses_tas = loader_mod._resolve_podset_assignment_for_group(
            role_hash="main",
            count=2,
            reqs={"cpu": "2", "memory": "4Gi"},
            placements=["", "n1"],
            cq_doc={"spec": {"resourceGroups": [{"coveredResources": ["cpu", "memory"], "flavors": [{"name": "rf1"}]}]}},
            parsed_infra=parsed_tas,
            scraped_psas=[],
        )
        self.assertTrue(uses_tas)
        self.assertEqual(psa["count"], 2)
        ta = psa.get("topologyAssignment") or {}
        total_tas_pods = 0
        for sl in ta.get("slices", []):
            pc = sl.get("podCounts") or {}
            if "universal" in pc:
                total_tas_pods += int(pc["universal"]) * int(sl.get("domainCount") or 1)
            elif "individual" in pc:
                total_tas_pods += sum(int(x) for x in pc["individual"])
        self.assertEqual(total_tas_pods, 2)

        # B13 & B20: outline handles --interrupted-duration-override with longer historical entry, Cohort without RF/Topo,
        # unknown node in initial_pods (no -1 idle), and post-t0 LocalQueue mapping.
        hist_info = WorkloadExecutionInfo(workload_name="wl-hist", namespace="ns1", owner_kind="Job", owner_name="j-hist")
        hist_info.partial_durations_sec = [50.0]
        hist_idx = ExecutionTimeIndex()
        hist_idx.all_workloads.append(hist_info)
        hist_idx.by_workload_name[("ns1", "wl-hist")] = hist_info
        ov_cfg = testrunner.parse_interrupted_duration_override("20s")
        post_lq_ev = loader_mod.ScheduledInfraEvent(
            target_wall_offset_sec=5.0,
            seq=1,
            raw_offset_sec=5.0,
            raw_offset_from_t0_sec=5.0,
            event_timestamp=_ts(5.0),
            event_type="New",
            object_kind="LocalQueue",
            name="lq-late",
            namespace="ns1",
            manifest={
                "apiVersion": "kueue.x-k8s.io/v1beta2",
                "kind": "LocalQueue",
                "metadata": {"name": "lq-late", "namespace": "ns1"},
                "spec": {"clusterQueue": "cq1"},
            },
        )
        outline_bundle = loader_mod.ScenarioBundle(
            scenario_dir=Path("demo"),
            infra_path=Path("demo/infra.json"),
            workflows_path=Path("demo/workflows.json"),
            execution_time_path=Path("demo/execution-time.json"),
            exec_index=hist_idx,
            t0_epoch=1000.0,
            t0_iso="2026-03-01T00:00:00Z",
            effective_start_epoch=1000.0,
            effective_start_iso="2026-03-01T00:00:00Z",
            initial_jump_raw_sec=0.0,
            initial_jump_wall_sec=0.0,
            expired_initial_pods_count=0,
            t_end_epoch=1060.0,
            t_end_iso="2026-03-01T00:01:00Z",
            infra_event_count=2,
            workflow_event_count=0,
            nodes=[_node_ev("n1")["payload"]],
            namespaces=[_ns_ev("ns1")["payload"]],
            prereq_and_queue_docs=[
                {"kind": "Cohort", "metadata": {"name": "coh-only"}, "spec": {}},
                _cq_ev("cq1")["payload"],
            ],
            initial_pods=[
                InitialPodSpec(
                    name="ghost-pod",
                    namespace="infra-pods",
                    placement="unknown-node-x",
                    resource_request={"cpu": "1"},
                    remaining_duration_sec=100.0,
                    is_infinite=True,
                    manifest={"metadata": {"name": "ghost-pod"}},
                )
            ],
            scheduled_workflows=[],
            skipped_already_admitted_workflows=[],
            skipped_child_workflows=0,
            workload_namespaces=["ns1"],
            primary_workload_namespace="ns1",
            infra_pods_namespace="infra-pods",
            cluster_queue_names=["cq1"],
            queueing_strategy="StrictFIFO",
            initial_workloads=[],
            initial_deployments=[],
            scheduled_infra_events=[post_lq_ev],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            interrupted_duration_multiplier=None,
            interrupted_duration_override=ov_cfg,
        )
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            outline_mod.print_scenario_outline(outline_bundle, speedup=1.0)
        out = buf.getvalue()
        self.assertIn("Cohorts", out)
        self.assertIn("coh-only", out)
        self.assertIn("ns1/lq-late", out)
        self.assertNotIn("-1 idle", out)

        # B15: _apply_missing_duration_policy clamps activeDeadlineSeconds, scopes tier_lq by (ns, lq), handles None annotations.
        idx_imp = ExecutionTimeIndex()
        peer_a = WorkloadExecutionInfo(workload_name="w-a", namespace="ns-a", owner_kind="Job", owner_name="p-a", local_queue_name="shared-lq")
        peer_a.full_duration_sec = 100.0
        peer_b = WorkloadExecutionInfo(workload_name="w-b", namespace="ns-b", owner_kind="Job", owner_name="p-b", local_queue_name="shared-lq")
        peer_b.full_duration_sec = 10.0
        idx_imp.all_workloads.extend([peer_a, peer_b])
        wf_missing = loader_mod.ScheduledWorkflowItem(
            target_wall_offset_sec=0.0,
            seq=0,
            raw_offset_sec=0.0,
            raw_offset_from_t0_sec=0.0,
            event_timestamp=_ts(0.0),
            object_kind="Job",
            name="j-miss",
            namespace="ns-b",
            local_queue_name="shared-lq",
            workload_state="NotAdmitted",
            trigger_reason="initial_not_admitted",
            execution_duration_sec=5.0,
            compressed_duration_sec=5.0,
            indexed_from_execution_time=False,
            pod_count=1,
            manifest={
                "apiVersion": "batch/v1",
                "kind": "Job",
                "metadata": {"name": "j-miss", "namespace": "ns-b", "annotations": None},
                "spec": {
                    "activeDeadlineSeconds": 3,
                    "parallelism": 1,
                    "completions": 1,
                    "template": {"spec": {"containers": [{"name": "c", "image": "pause"}]}},
                },
            },
        )
        warnings_imp, imputed_cnt = loader_mod._apply_missing_duration_policy(
            [wf_missing],
            idx_imp,
            policy="impute",
            speedup=1.0,
            min_pod_duration_sec=0.1,
            default_exec_sec=30.0,
            interrupted_duration_multiplier=None,
            interrupted_duration_override=None,
        )
        self.assertEqual(imputed_cnt, 1)
        self.assertTrue(warnings_imp)
        self.assertAlmostEqual(wf_missing.execution_duration_sec, 10.0, places=2)
        self.assertGreaterEqual(wf_missing.manifest["spec"]["activeDeadlineSeconds"], 11)

        # B19: Post-t0 Configuration Deleted does NOT wipe t0 Configuration.
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            cfg_new = {
                "timestamp": _ts(0.0),
                "eventType": "New",
                "payload": {
                    "apiVersion": "config.kueue.x-k8s.io/v1beta2",
                    "kind": "Configuration",
                    "fairSharing": {"enable": True},
                },
            }
            cfg_del = {
                "timestamp": _ts(30.0),
                "eventType": "Deleted",
                "payload": {"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration"},
            }
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1"), cfg_new, cfg_del],
            )
            _write_jsonl(sc_dir / "workflows.json", [_wf_ev(_job_obj("j1", suspend=True), offset=5.0, wl_state="NotAdmitted", lq="lq1")])
            _write_jsonl(sc_dir / "execution-time.json", [_exec_ev("w1", "j1", offset=5.0, ev_type="FullExecution", duration_sec=10.0)])
            b_cfg = load_scenario_bundle(sc_dir, skip_initial_offset=False)
            self.assertIsNotNone(b_cfg.kueue_configuration)
            self.assertTrue(b_cfg.kueue_configuration.fair_sharing_enabled)  # type: ignore[union-attr]

        # B21: CLI --wait-for-pods-ready-unscheduled-timeout overrides scenario WaitForPodsReadyUnscheduledTimeout=false.
        sc_cfg = KueueScenarioConfiguration(
            raw_doc={},
            feature_gates={"WaitForPodsReadyUnscheduledTimeout": False},
        )
        parser = testrunner.build_arg_parser()
        cli_args = parser.parse_args(["--wait-for-pods-ready-unscheduled-timeout", "15s"])
        resolved_cfg = resolve_chamber_controller_config(cli_args, sc_cfg, max_run_seconds=None)
        self.assertTrue(resolved_cfg.kueue_feature_gates.get("WaitForPodsReadyUnscheduledTimeout"))

    def test_r4_scraper_proc_systemexit_graceful_stop_and_salt_validation(self) -> None:
        from runner import scraper_proc

        # B14: First SystemExit during proc.wait() must NOT SIGKILL mid-flush; log_fh closed and ready_file unlinked.
        with tempfile.TemporaryDirectory() as tmp:
            ready_path = Path(tmp) / "ready"
            ready_path.write_text("ok", encoding="utf-8")
            log_path = Path(tmp) / "scraper.log"
            log_fh = log_path.open("wb")

            wait_calls = 0

            class _FakeProc:
                def __init__(self) -> None:
                    self.terminated = False
                    self.killed = False
                    self.polled = None

                def poll(self) -> int | None:
                    return self.polled

                def send_signal(self, _sig: int) -> None:
                    self.terminated = True

                def terminate(self) -> None:
                    self.terminated = True

                def kill(self) -> None:
                    self.killed = True
                    self.polled = -9

                def wait(self, timeout: float | None = None) -> int:
                    nonlocal wait_calls
                    wait_calls += 1
                    if wait_calls == 1:
                        raise SystemExit(143)
                    self.polled = 0
                    return 0

            proc = _FakeProc()
            sc = scraper_proc.ClusterScraper(
                output_dir=Path(tmp),
                proc=proc,  # type: ignore[arg-type]
                log_fh=log_fh,  # type: ignore[arg-type]
                ready_file=ready_path,
            )
            with self.assertRaises(SystemExit) as ctx:
                scraper_proc.stop_cluster_scrapers([sc], settle_sec=0.0, grace_sec=2.0)
            self.assertEqual(ctx.exception.code, 143)
            self.assertTrue(proc.terminated)
            self.assertFalse(proc.killed, "must not SIGKILL during graceful flush after first SystemExit")
            self.assertTrue(log_fh.closed)
            self.assertFalse(ready_path.exists())

        # B22: Salt >= 16 chars validation + blank base_dictionary / directory dictionary rejection.
        with self.assertRaisesRegex(ValueError, "at least 16"):
            scraper_proc.validate_hash_salt_env({scraper_proc.HASH_SALT_ENV: "too-short"})
        self.assertEqual(
            scraper_proc.validate_hash_salt_env({scraper_proc.HASH_SALT_ENV: "0123456789abcdef"}),
            "0123456789abcdef",
        )
        self.assertIsNone(scraper_proc.validate_hash_salt_env({}))
        with self.assertRaisesRegex(ValueError, "must not be empty"):
            scraper_proc.multikueue_cluster_dictionary_path("   ", "management")
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "out"
            out_dir.mkdir()
            dict_dir = Path(tmp) / "dict_dir"
            dict_dir.mkdir()
            with self.assertRaisesRegex(ValueError, "not an existing directory"):
                scraper_proc.resolve_and_validate_dictionary_path(dict_dir, out_dir)
            with self.assertRaisesRegex(ValueError, "at least 16"):
                scraper_proc.start_cluster_scraper(
                    Path("cluster-scraper"),
                    Path("kwok.kubeconfig"),
                    out_dir,
                    interval_sec="10s",
                    hash_names=True,
                    env={scraper_proc.HASH_SALT_ENV: "short-salt"},
                )

    def test_r4_override_workload_namespace_rewrites_default_t0_pods(self) -> None:
        """Default-namespace t0 workload + Pod rewrite cleanly under override_workload_namespace."""
        # Subtest A: Enriched trace (workloadName present on Pod).
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            p_enr = _pod_infra_ev(
                "j-def-0",
                ns="default",
                placement="n2",
                offset=0.0,
                workload_name="job-j-def-abc12",
                owner_kind="Job",
                owner_name="j-def",
            )
            agg_pod = _pod_infra_ev("unmanaged-pods-n1", ns="infra-pods", placement="n1", offset=0.0, cpu="1")
            agg_pod["payload"]["aggregatedPodCount"] = 2
            kube_sys_pod = _pod_infra_ev("kube-dns-0", ns="kube-system", placement="n1", offset=0.0, cpu="1")
            _write_jsonl(
                sc_dir / "infra.json",
                [
                    _node_ev("n1", cpu="16", mem="64Gi"),
                    _node_ev("n2", cpu="16", mem="64Gi"),
                    _ns_ev("default"),
                    _rf_ev("rf1"),
                    _cq_ev("cq1"),
                    _lq_ev("lq1", "default", "cq1"),
                    p_enr,
                    agg_pod,
                    kube_sys_pod,
                ],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(
                        _job_obj("j-def", ns="default", suspend=False, creation_off=-5.0),
                        offset=0.0,
                        wl_state="Admitted",
                        lq="lq1",
                    )
                ],
            )
            _write_jsonl(
                sc_dir / "execution-time.json",
                [_exec_ev("job-j-def-abc12", "j-def", ns="default", offset=-4.0, lq="lq1")],
            )
            b_enr = load_scenario_bundle(sc_dir, skip_initial_offset=False, override_workload_namespace="team-x")
            self.assertEqual(len(b_enr.initial_workloads), 1)
            self.assertEqual(b_enr.initial_workloads[0].namespace, "team-x")
            self.assertEqual([p.placement for p in b_enr.initial_workloads[0].pods], ["n2"])
            self.assertEqual([p.namespace for p in b_enr.initial_workloads[0].pods], ["team-x"])
            orig_ns_set = {
                ip.manifest["metadata"]["annotations"].get("kueue-optimizer.gke.io/original-namespace")
                for ip in b_enr.initial_pods
            }
            self.assertEqual(orig_ns_set, {"infra-pods", "kube-system"})

        # Subtest B: Legacy unenriched trace (no workloadName/ownerName on Pod).
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            p_leg = _pod_infra_ev("j-def-abcde", ns="default", placement="n2", offset=0.0)
            agg_pod = _pod_infra_ev("unmanaged-pods-n1", ns="infra-pods", placement="n1", offset=0.0, cpu="1")
            agg_pod["payload"]["aggregatedPodCount"] = 2
            kube_sys_pod = _pod_infra_ev("kube-dns-0", ns="kube-system", placement="n1", offset=0.0, cpu="1")
            _write_jsonl(
                sc_dir / "infra.json",
                [
                    _node_ev("n1", cpu="16", mem="64Gi"),
                    _node_ev("n2", cpu="16", mem="64Gi"),
                    _ns_ev("default"),
                    _rf_ev("rf1"),
                    _cq_ev("cq1"),
                    _lq_ev("lq1", "default", "cq1"),
                    p_leg,
                    agg_pod,
                    kube_sys_pod,
                ],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(
                        _job_obj("j-def", ns="default", suspend=False, creation_off=-5.0),
                        offset=0.0,
                        wl_state="Admitted",
                        lq="lq1",
                    )
                ],
            )
            _write_jsonl(
                sc_dir / "execution-time.json",
                [_exec_ev("job-j-def-abc12", "j-def", ns="default", offset=-4.0, lq="lq1")],
            )
            b_leg = load_scenario_bundle(sc_dir, skip_initial_offset=False, override_workload_namespace="team-x")
            self.assertEqual(len(b_leg.initial_workloads), 1)
            self.assertEqual(b_leg.initial_workloads[0].namespace, "team-x")
            self.assertEqual([p.placement for p in b_leg.initial_workloads[0].pods], ["n2"])
            orig_names = {
                ip.manifest["metadata"]["annotations"].get("kueue-optimizer.gke.io/original-name")
                for ip in b_leg.initial_pods
            }
            self.assertNotIn("j-def-abcde", orig_names)
            self.assertEqual(orig_names, {"unmanaged-pods-n1", "kube-dns-0"})

    def test_r4_partition_admitted_candidates_supersedes_preempted_then_terminal_or_full_end(self) -> None:
        """A t0 workload preempted and then FullExecution/Failed before effective_start_epoch is superseded."""
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp)
            _write_jsonl(
                sc_dir / "infra.json",
                [_node_ev("n1", cpu="16", mem="64Gi"), _ns_ev("ns1"), _rf_ev("rf1"), _cq_ev("cq1"), _lq_ev("lq1", "ns1", "cq1")],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    _wf_ev(_job_obj("j-pre-full", suspend=False, creation_off=0.0), offset=0.0, wl_state="Admitted", lq="lq1"),
                    _wf_ev(_job_obj("j-pre-fail", suspend=False, creation_off=0.0), offset=0.0, wl_state="Admitted", lq="lq1"),
                    _wf_ev(_job_obj("j-later", suspend=True), offset=40.0, wl_state="NotAdmitted", lq="lq1"),
                ],
            )
            fail_ev = _exec_ev("wl-pf", "j-pre-fail", offset=20.0, ev_type="PartialExecution", duration_sec=5.0)
            fail_ev["payload"]["interruptionReason"] = "Failed"
            fail_ev["payload"]["preempted"] = False
            _write_jsonl(
                sc_dir / "execution-time.json",
                [
                    _exec_ev("wl-full", "j-pre-full", offset=0.0, ev_type="Admitted"),
                    _exec_ev("wl-full", "j-pre-full", offset=10.0, ev_type="PartialExecution", duration_sec=5.0),
                    _exec_ev("wl-full", "j-pre-full", offset=25.0, ev_type="FullExecution", duration_sec=10.0),
                    _exec_ev("wl-pf", "j-pre-fail", offset=0.0, ev_type="Admitted"),
                    _exec_ev("wl-pf", "j-pre-fail", offset=10.0, ev_type="PartialExecution", duration_sec=5.0),
                    fail_ev,
                    _exec_ev("wl-later", "j-later", offset=40.0, ev_type="FullExecution", duration_sec=10.0),
                ],
            )
            bundle = load_scenario_bundle(sc_dir, skip_initial_offset=True)
            self.assertEqual(bundle.initial_workloads, [])
            self.assertEqual([w.name for w in bundle.scheduled_workflows], ["j-later"])


if __name__ == "__main__":
    unittest.main()
