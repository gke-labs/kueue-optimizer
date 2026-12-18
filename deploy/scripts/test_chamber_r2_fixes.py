#!/usr/bin/env python3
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

"""Unit tests for PR #28 Round 2 Chamber, Manifests, PKI, Registry, and Demo fixes."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
import dataclasses
import io
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import tomllib
import unittest
from unittest.mock import MagicMock, patch

import yaml

SCRIPTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from chamber.k8s_client import _redact_secret_dict, resource_rest_path
from chamber.lifecycle import (
    ChamberDeployCancelledError,
    ChamberManager,
    ClusterStatusSnapshot,
    _is_deployment_ready,
)
from chamber.manifests import build_kwok_node_manifest
from chamber.multikueue import (
    MultiKueueFederation,
    MultiKueueTopology,
    build_multikueue_topology,
    cleanup_chamber_kueue_resources_via_api,
    configure_multikueue_federation,
    create_multikueue_federation,
    managed_multikueue_chambers,
    query_multikueue_status,
    verify_multikueue_connectivity,
)
from chamber.parsers import resolve_kubeconfig_path
from chamber.pki import _write_file_mode
from chamber.registry import _is_localhost_port_open
from chamber.scenario import WorkloadExecutionInfo, index_execution_times
from chamber import upstream_manifests
import multikueue_demo
from test_multikueue import _ScrubbedEnvTestCase


class K8sClientR2FixesTests(_ScrubbedEnvTestCase):
    def test_sync_kwok_nodes_preserves_existing_pod_cidrs_even_without_spec(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-cidr-preserve", apiserver_port=16501)
        self.addCleanup(mgr.close)

        existing_with_spec = {
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": "node-0", "labels": {"type": "kwok"}},
            "spec": {"podCIDR": "10.100.0.0/24", "podCIDRs": ["10.100.0.0/24"]},
            "status": {
                "allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"},
                "conditions": [{"type": "Ready", "status": "True"}],
            },
        }
        existing_specless = {
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": "node-1", "labels": {"type": "kwok"}},
            "spec": {"podCIDR": "10.100.1.0/24", "podCIDRs": ["10.100.1.0/24"]},
            "status": {
                "allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"},
                "conditions": [{"type": "Ready", "status": "True"}],
            },
        }
        desired_with_diff_cidr = build_kwok_node_manifest("node-0", 0, cpu=4, mem_gi=16, use_legacy_cidr=True)
        desired_without_spec = {
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": "node-1", "labels": {"type": "kwok"}},
            "status": {"allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"}},
        }
        applied_docs: list[dict] = []

        def _fake_api(method: str, path: str, **_kwargs):
            if method == "GET" and path == "/api/v1/nodes":
                return 200, json.dumps({"items": [existing_with_spec, existing_specless]}).encode("utf-8")
            return 200, b"{}"

        with (
            patch.object(mgr, "api_request", side_effect=_fake_api),
            patch.object(mgr, "apply_manifests_parallel", side_effect=lambda docs, **_kw: applied_docs.extend(docs)),
        ):
            mgr.sync_kwok_nodes([desired_with_diff_cidr, desired_without_spec], remove_stale=False)

        by_name = {d["metadata"]["name"]: d for d in applied_docs}
        self.assertEqual(by_name["node-0"]["spec"]["podCIDR"], "10.100.0.0/24")
        self.assertEqual(by_name["node-0"]["spec"]["podCIDRs"], ["10.100.0.0/24"])
        self.assertEqual(by_name["node-1"]["spec"]["podCIDR"], "10.100.1.0/24")
        self.assertEqual(by_name["node-1"]["spec"]["podCIDRs"], ["10.100.1.0/24"])

    def test_apply_and_wait_queues_skips_gets_when_no_queues(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-empty-q", apiserver_port=16502)
        self.addCleanup(mgr.close)

        ns_doc = {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "ai-lab"}}
        rf_doc = {"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": {"name": "rf"}}
        with (
            patch.object(mgr, "apply_manifests_parallel") as m_apply,
            patch.object(mgr, "api_request") as m_api,
        ):
            mgr.apply_and_wait_queues([ns_doc, rf_doc], timeout_sec=5.0)
        self.assertEqual(m_apply.call_count, 2)
        m_api.assert_not_called()

    def test_apiserver_pf_rejects_foreign_listener_and_kills_proc_on_timeout(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-api-pf", apiserver_port=16503)
        self.addCleanup(mgr.close)

        with (
            patch.object(mgr, "_probe_apiserver_ready", return_value=False),
            patch.object(mgr, "_pkill_chamber_port_forward"),
            patch("chamber.k8s_client._wait_localhost_port_free", return_value=False),
            patch("chamber.k8s_client.subprocess.Popen") as m_popen,
        ):
            with self.assertRaisesRegex(RuntimeError, "already in use by another process/chamber"):
                mgr._start_or_restart_apiserver_pf_locked(timeout_sec=1.0)
            m_popen.assert_not_called()

        dead_proc = MagicMock()
        dead_proc.poll.return_value = None
        mono_vals = iter([0.0, 0.5, 2.0])
        with (
            patch.object(mgr, "_probe_apiserver_ready", return_value=False),
            patch.object(mgr, "_pkill_chamber_port_forward"),
            patch("chamber.k8s_client._wait_localhost_port_free", return_value=True),
            patch("chamber.k8s_client.subprocess.Popen", return_value=dead_proc) as m_popen,
            patch("chamber.k8s_client.time.monotonic", side_effect=lambda: next(mono_vals, 5.0)),
            patch("chamber.k8s_client.time.sleep"),
        ):
            with self.assertRaisesRegex(RuntimeError, "Timed out waiting to connect to KWOK kube-apiserver"):
                mgr._start_or_restart_apiserver_pf_locked(timeout_sec=1.0)
        cmd = m_popen.call_args.args[0]
        self.assertIn("--address", cmd)
        self.assertIn("127.0.0.1", cmd)
        dead_proc.terminate.assert_called_once()
        self.assertIsNone(mgr._apiserver_pf_proc)

    def test_pkill_chamber_port_forward_matches_with_and_without_address_flag(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-chamber-1", apiserver_port=16504)
        self.addCleanup(mgr.close)
        with patch("chamber.k8s_client.subprocess.run") as m_run:
            mgr._pkill_chamber_port_forward("kwok-kube-apiserver", "16504:6443")
        pat = re.compile(m_run.call_args.args[0][2])
        self.assertIsNotNone(
            pat.search("kubectl -n kueue-optimizer-chamber-1 port-forward svc/kwok-kube-apiserver 16504:6443")
        )
        self.assertIsNotNone(
            pat.search(
                "kubectl -n kueue-optimizer-chamber-1 port-forward --address 127.0.0.1 svc/kwok-kube-apiserver 16504:6443"
            )
        )
        self.assertIsNone(
            pat.search(
                "kubectl -n kueue-optimizer-chamber-10 port-forward --address 127.0.0.1 svc/kwok-kube-apiserver 16504:6443"
            )
        )

    @unittest.skipUnless(shutil.which("pgrep"), "pgrep not installed")
    def test_pkill_chamber_port_forward_pattern_is_valid_posix_ere(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-chamber-ere-check", apiserver_port=16504)
        self.addCleanup(mgr.close)
        patterns: list[str] = []
        with patch(
            "chamber.k8s_client.subprocess.run",
            side_effect=lambda cmd, **_kw: patterns.append(cmd[2]) or subprocess.CompletedProcess(cmd, 1),
        ):
            mgr._pkill_chamber_port_forward("kwok-kube-apiserver", "16504:6443")
            mgr._pkill_chamber_port_forward("prometheus")

        self.assertEqual(len(patterns), 2)
        for pat in patterns:
            self.assertNotIn("(?", pat)
            proc = subprocess.run(["pgrep", "-f", pat], capture_output=True, text=True, check=False)
            self.assertIn(proc.returncode, (0, 1), msg=f"pgrep rejected ERE pattern {pat!r}: {proc.stderr}")

    def test_is_deployment_ready_checks_surge_and_zero_replicas(self) -> None:
        # Surge RollingUpdate with old pod still ready while new surge pod is pending -> not ready.
        surge_dep = {
            "metadata": {"generation": 2},
            "spec": {"replicas": 1},
            "status": {
                "observedGeneration": 2,
                "replicas": 2,
                "updatedReplicas": 1,
                "availableReplicas": 1,
                "readyReplicas": 1,
            },
        }
        self.assertFalse(_is_deployment_ready(surge_dep))

        steady_dep = {
            "metadata": {"generation": 2},
            "spec": {"replicas": 1},
            "status": {
                "observedGeneration": 2,
                "replicas": 1,
                "updatedReplicas": 1,
                "availableReplicas": 1,
                "readyReplicas": 1,
            },
        }
        self.assertTrue(_is_deployment_ready(steady_dep))

        zero_dep = {
            "metadata": {"generation": 1},
            "spec": {"replicas": 0},
            "status": {"observedGeneration": 1},
        }
        self.assertTrue(_is_deployment_ready(zero_dep))

        no_total_dep = {
            "metadata": {"generation": 1},
            "spec": {"replicas": 1},
            "status": {
                "observedGeneration": 1,
                "updatedReplicas": 1,
                "availableReplicas": 1,
                "readyReplicas": 1,
            },
        }
        self.assertTrue(_is_deployment_ready(no_total_dep))

    def test_redact_secret_dict_handles_secret_list_and_last_applied_annotation(self) -> None:
        secret_list = {
            "apiVersion": "v1",
            "kind": "SecretList",
            "items": [
                {
                    "metadata": {
                        "name": "mk-kc",
                        "annotations": {
                            "kubectl.kubernetes.io/last-applied-configuration": '{"data":{"kubeconfig":"SUPER_SECRET"}}',
                            "other": "keep-me",
                        },
                    },
                    "data": {"kubeconfig": "SUPER_SECRET"},
                }
            ],
        }
        redacted = _redact_secret_dict(secret_list)
        item = redacted["items"][0]
        self.assertEqual(item["data"]["kubeconfig"], "<REDACTED>")
        self.assertEqual(
            item["metadata"]["annotations"]["kubectl.kubernetes.io/last-applied-configuration"],
            "<REDACTED>",
        )
        self.assertEqual(item["metadata"]["annotations"]["other"], "keep-me")
        # Original input was not mutated.
        self.assertEqual(secret_list["items"][0]["data"]["kubeconfig"], "SUPER_SECRET")

    def test_capture_cluster_saturation_snapshot_returns_none_on_500_or_503(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-snap-err", apiserver_port=16505)
        self.addCleanup(mgr.close)

        for status_code in (500, 503):
            with self.subTest(status_code=status_code):
                with patch.object(mgr, "api_request", return_value=(status_code, b'{"kind":"Status"}')):
                    snap = mgr.capture_cluster_saturation_snapshot(fast_fail=True)
                self.assertIsNone(snap)

        # Partial failure on pods returns None rather than partial dict.
        def _fail_pods(_method: str, path: str, **_kwargs):
            if path == "/api/v1/pods":
                return 503, b"service unavailable"
            return 200, b'{"items": []}'

        with patch.object(mgr, "api_request", side_effect=_fail_pods):
            self.assertIsNone(mgr.capture_cluster_saturation_snapshot(fast_fail=True))

    def test_resource_rest_path_y_pluralization_and_empty_name_guard(self) -> None:
        self.assertEqual(
            resource_rest_path("networking.k8s.io/v1", "NetworkPolicy", "deny-all", "ai-lab"),
            "/apis/networking.k8s.io/v1/namespaces/ai-lab/networkpolicies/deny-all",
        )
        with self.assertRaisesRegex(ValueError, "non-empty"):
            resource_rest_path("v1", "Pod", "", "default")


class DeployCancelAndRaceTests(_ScrubbedEnvTestCase):
    def test_managed_multikueue_chambers_waits_for_siblings_before_cleanup(self) -> None:
        topo = build_multikueue_topology(worker_count=2)
        events: list[str] = []
        events_lock = threading.Lock()
        sibling_started = threading.Event()

        class _FakeChamber:
            def __init__(self, ns: str, mode: str) -> None:
                self.chamber_namespace = ns
                self.mode = mode
                self.created_namespace_in_this_run = False
                self.registry_port = 30500
                self._registry_port_resolved = True

            def _ensure_namespace_safe_for_apply(self, record_creation: bool = False) -> None:
                pass

            def deploy_chamber(self, initial_nodes=None, *, cancel_event=None) -> None:
                if self.mode == "slow":
                    sibling_started.set()
                    assert cancel_event is not None
                    # Simulate work until cancel_event fires; verify we exit BEFORE cleanup runs.
                    cancelled = cancel_event.wait(timeout=2.0)
                    with events_lock:
                        events.append(f"sibling_exited:{self.chamber_namespace}:cancelled={cancelled}")
                    if cancelled:
                        raise ChamberDeployCancelledError("cancelled")
                    self.created_namespace_in_this_run = True
                elif self.mode == "fail":
                    sibling_started.wait(timeout=2.0)
                    with events_lock:
                        events.append(f"fail:{self.chamber_namespace}")
                    raise RuntimeError("worker-01 deploy boom")
                else:
                    self.created_namespace_in_this_run = True
                    with events_lock:
                        events.append(f"ok:{self.chamber_namespace}")

            def cleanup_chamber(self, **_kw) -> None:
                with events_lock:
                    events.append(f"cleanup:{self.chamber_namespace}")

            def close(self) -> None:
                with events_lock:
                    events.append(f"close:{self.chamber_namespace}")

        mgr = _FakeChamber(topo.manager_namespace, "slow")
        w1 = _FakeChamber(topo.workers[0].chamber_namespace, "fail")
        w2 = _FakeChamber(topo.workers[1].chamber_namespace, "ok")
        fed = MultiKueueFederation(topology=topo, manager=mgr, workers={"worker-01": w1, "worker-02": w2})

        with (
            patch("chamber.multikueue._assign_free_registry_ports"),
            redirect_stdout(io.StringIO()),
            self.assertRaisesRegex(RuntimeError, "worker-01 deploy boom"),
        ):
            with managed_multikueue_chambers(fed, skip_deploy=False, should_cleanup=True):
                pass

        # Sibling thread MUST have observed cancel_event and exited strictly BEFORE any cleanup/close ran.
        sib_idx = next(i for i, e in enumerate(events) if e.startswith(f"sibling_exited:{mgr.chamber_namespace}"))
        self.assertIn("cancelled=True", events[sib_idx])
        cleanup_indices = [i for i, e in enumerate(events) if e.startswith(("cleanup:", "close:"))]
        self.assertTrue(cleanup_indices)
        self.assertLess(sib_idx, min(cleanup_indices))
        self.assertFalse(mgr.created_namespace_in_this_run)

    def test_deploy_chamber_aborts_before_namespace_creation_when_cancelled(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-cancel-pre", apiserver_port=16506)
        self.addCleanup(mgr.close)
        cancel_ev = threading.Event()
        cancel_ev.set()

        with (
            patch.object(mgr, "_ensure_namespace_safe_for_apply") as m_ns,
            patch.object(mgr, "host_kubectl") as m_kubectl,
        ):
            with self.assertRaises(ChamberDeployCancelledError):
                mgr.deploy_chamber(cancel_event=cancel_ev)
        m_ns.assert_not_called()
        m_kubectl.assert_not_called()


class MultiKueueChamberR2FixesTests(_ScrubbedEnvTestCase):
    def test_create_federation_empty_build_dir_preserves_kueue_image(self) -> None:
        topo = build_multikueue_topology(worker_count=2)
        for empty_val in ("", "   "):
            with self.subTest(empty_val=empty_val):
                fed = create_multikueue_federation(
                    topo,
                    kueue_build_dir=empty_val,
                    kueue_image="example.io/kueue:v1",
                )
                self.addCleanup(fed.close)
                self.assertEqual(fed.manager.kueue_image, "example.io/kueue:v1")
                self.assertIsNone(fed.manager.kueue_build_dir)
                self.assertEqual(fed.workers["worker-01"].kueue_image, "example.io/kueue:v1")
                self.assertIsNone(fed.workers["worker-01"].kueue_build_dir)

    def test_create_federation_closes_earlier_chambers_on_worker_constructor_failure(self) -> None:
        topo = build_multikueue_topology(worker_count=2)
        closed_ns: list[str] = []
        orig_close = ChamberManager.close

        def _tracking_close(self_cm: ChamberManager) -> None:
            closed_ns.append(self_cm.chamber_namespace)
            orig_close(self_cm)

        with (
            patch.object(ChamberManager, "close", _tracking_close),
            self.assertRaises(TypeError),
        ):
            create_multikueue_federation(
                topo,
                worker_chamber_kwargs={"worker-02": {"nonexistent_kwarg": True}},
            )
        self.assertIn(topo.manager_namespace, closed_ns)
        self.assertIn(topo.workers[0].chamber_namespace, closed_ns)

    def test_configure_federation_fails_fast_when_pki_secret_missing(self) -> None:
        topo = build_multikueue_topology(worker_count=1)
        fed = create_multikueue_federation(topo)
        self.addCleanup(fed.close)

        with (
            patch("chamber.pki.fetch_pki_from_cluster", return_value=False),
            patch("chamber.pki.generate_adhoc_pki") as m_gen,
            redirect_stdout(io.StringIO()),
        ):
            with self.assertRaisesRegex(RuntimeError, "Could not read Secret/kwok-pki"):
                configure_multikueue_federation(fed, readiness_timeout_sec=5.0)
            m_gen.assert_not_called()

    def test_cleanup_chamber_kueue_resources_via_api_statefulsets_and_queue_scope(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-clean-api", apiserver_port=16507)
        self.addCleanup(mgr.close)

        # Case 1: delete_all_queues=True discovers other non-system namespaces holding workloads/LQs,
        # deletes statefulsets, and deletes cluster-scoped ClusterQueues.
        deleted_paths: list[str] = []

        def _fake_list(path: str):
            if path == "/apis/kueue.x-k8s.io/v1beta2/workloads":
                if not any("/namespaces/other-ns/workloads" in p for p in deleted_paths):
                    return [
                        {"metadata": {"name": "wl-1", "namespace": "other-ns"}},
                        {"metadata": {"name": "wl-sys", "namespace": "kube-system"}},
                    ]
                return []
            if path == "/apis/kueue.x-k8s.io/v1beta2/localqueues":
                return [{"metadata": {"name": "lq-other", "namespace": "other-ns"}}]
            if path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues":
                if not any("/clusterqueues/cq-1" in p for p in deleted_paths):
                    return [{"metadata": {"name": "cq-1"}}]
                return []
            return []

        with (
            patch.object(mgr, "list_items", side_effect=_fake_list),
            patch.object(mgr, "api_delete", side_effect=lambda p, **_kw: deleted_paths.append(p)),
        ):
            cleanup_chamber_kueue_resources_via_api(
                mgr,
                workload_namespace="ai-lab",
                is_manager=True,
                delete_all_queues=True,
                wait_timeout_sec=5.0,
            )

        self.assertIn("/apis/apps/v1/namespaces/ai-lab/statefulsets", deleted_paths)
        self.assertIn("/apis/apps/v1/namespaces/other-ns/statefulsets", deleted_paths)
        self.assertIn("/apis/kueue.x-k8s.io/v1beta2/namespaces/other-ns/workloads", deleted_paths)
        self.assertIn("/apis/kueue.x-k8s.io/v1beta2/namespaces/other-ns/localqueues", deleted_paths)
        self.assertIn("/apis/kueue.x-k8s.io/v1beta2/clusterqueues/cq-1", deleted_paths)
        # System namespaces must never be touched.
        self.assertFalse(any("kube-system" in p for p in deleted_paths))

        # Case 2: delete_all_queues=False only touches wl_ns and explicitly named CQ/LQ.
        deleted_scoped: list[str] = []
        with (
            patch.object(mgr, "list_items", return_value=[]),
            patch.object(mgr, "api_delete", side_effect=lambda p, **_kw: deleted_scoped.append(p)),
            patch.object(mgr, "api_request", return_value=(404, b"")),
        ):
            cleanup_chamber_kueue_resources_via_api(
                mgr,
                workload_namespace="ai-lab",
                is_manager=False,
                delete_all_queues=False,
                cluster_queue_name="ai-lab-cq",
                local_queue_name="ai-lab-lq",
                resource_flavor_name="default-flavor",
                wait_timeout_sec=5.0,
            )
        self.assertIn("/apis/apps/v1/namespaces/ai-lab/statefulsets", deleted_scoped)
        self.assertIn("/apis/kueue.x-k8s.io/v1beta2/namespaces/ai-lab/localqueues/ai-lab-lq", deleted_scoped)
        self.assertIn("/apis/kueue.x-k8s.io/v1beta2/clusterqueues/ai-lab-cq", deleted_scoped)
        self.assertNotIn("/apis/kueue.x-k8s.io/v1beta2/clusterqueues/cq-1", deleted_scoped)

    def test_query_multikueue_status_treats_spaced_backoff_and_deadline_as_failed(self) -> None:
        topo = build_multikueue_topology(worker_count=1)
        fed = create_multikueue_federation(topo)
        self.addCleanup(fed.close)

        mgr_wls = [
            {
                "metadata": {"name": "wl-ok", "namespace": "ai-lab"},
                "status": {
                    "clusterName": "worker-01",
                    "conditions": [{"type": "Finished", "status": "True", "reason": "JobFinished", "message": "Job finished successfully"}],
                },
            },
            {
                "metadata": {"name": "wl-backoff", "namespace": "ai-lab"},
                "status": {
                    "clusterName": "worker-01",
                    "conditions": [
                        {
                            "type": "Finished",
                            "status": "True",
                            "reason": "JobFinished",
                            "message": "Job has reached the specified backoff limit",
                        }
                    ],
                },
            },
            {
                "metadata": {"name": "wl-deadline", "namespace": "ai-lab"},
                "status": {
                    "clusterName": "worker-01",
                    "conditions": [
                        {
                            "type": "Finished",
                            "status": "True",
                            "reason": "JobFinished",
                            "message": "Job was active longer than specified deadline",
                        }
                    ],
                },
            },
        ]

        def _fake_query(cm: ChamberManager, **_kw):
            if cm is fed.manager:
                return ClusterStatusSnapshot(reachable=True, raw_workloads=mgr_wls)
            return ClusterStatusSnapshot(reachable=True)

        with patch("chamber.multikueue.query_cluster_status", side_effect=_fake_query):
            st = query_multikueue_status(fed, include_kueue_workloads=False)
        self.assertEqual(st.dispatched_by_worker["worker-01"], 3)
        self.assertEqual(st.finished_by_worker["worker-01"], 1)

    def test_verify_multikueue_connectivity_false_when_no_workers(self) -> None:
        empty_topo = MultiKueueTopology(
            manager_namespace="kueue-optimizer-empty-mgr",
            manager_apiserver_port=16508,
            manager_prometheus_port=19155,
            manager_registry_port=30565,
            workers=[],
        )
        mgr = ChamberManager(chamber_namespace=empty_topo.manager_namespace, apiserver_port=16508)
        self.addCleanup(mgr.close)
        fed = MultiKueueFederation(topology=empty_topo, manager=mgr, workers={})

        active_obj = json.dumps({"status": {"conditions": [{"type": "Active", "status": "True"}]}}).encode("utf-8")
        with (
            patch.object(mgr, "list_items", return_value=[]),
            patch.object(mgr, "api_request", return_value=(200, active_obj)),
        ):
            res = verify_multikueue_connectivity(fed)
        self.assertFalse(res["allReady"])


class LifecyclePkiRegistryParsersScenarioManifestTests(_ScrubbedEnvTestCase):
    def test_kueue_fg_recovery_uses_component_label_and_patches_configmap(self) -> None:
        mgr = ChamberManager(
            chamber_namespace="kueue-optimizer-fg-rec",
            apiserver_port=16509,
            kueue_image="example.io/kueue:v1",
        )
        self.addCleanup(mgr.close)

        with tempfile.TemporaryDirectory() as td:
            base_dst = Path(td)
            cfg_dir = base_dst / "config"
            cfg_dir.mkdir(parents=True)
            (cfg_dir / "controller_manager_config.yaml").write_text(
                "apiVersion: config.kueue.x-k8s.io/v1beta2\n"
                "kind: Configuration\n"
                "featureGates:\n"
                "  BogusGate: true\n",
                encoding="utf-8",
            )
            seen_cmds: list[list[str]] = []
            dep_calls = 0

            def _fake_kubectl(args: list[str], **_kw):
                nonlocal dep_calls
                seen_cmds.append(list(args))
                if args[2:4] == ["get", "deployment"]:
                    dep_calls += 1
                    if dep_calls == 1:
                        return subprocess.CompletedProcess(args, 0, stdout=json.dumps({"metadata": {"generation": 1}, "spec": {"replicas": 1}, "status": {"observedGeneration": 1, "readyReplicas": 0}}), stderr="")
                    return subprocess.CompletedProcess(
                        args,
                        0,
                        stdout=json.dumps(
                            {
                                "metadata": {"generation": 1},
                                "spec": {"replicas": 1},
                                "status": {
                                    "observedGeneration": 1,
                                    "updatedReplicas": 1,
                                    "availableReplicas": 1,
                                    "readyReplicas": 1,
                                },
                            }
                        ),
                        stderr="",
                    )
                if args[2:4] == ["get", "pods"]:
                    self.assertIn("app.kubernetes.io/component=kueue-controller-manager", args)
                    self.assertNotIn("control-plane=controller-manager", args)
                    pods = {
                        "items": [
                            {
                                "metadata": {"name": "kueue-cm-abc"},
                                "status": {
                                    "containerStatuses": [
                                        {"state": {"terminated": {"exitCode": 1}}}
                                    ]
                                },
                            }
                        ]
                    }
                    return subprocess.CompletedProcess(args, 0, stdout=json.dumps(pods), stderr="")
                if args[2] == "logs":
                    return subprocess.CompletedProcess(
                        args,
                        0,
                        stdout="error: unrecognized feature gate: BogusGate",
                        stderr="",
                    )
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

            with (
                patch.object(mgr, "host_kubectl", side_effect=_fake_kubectl),
                patch("chamber.lifecycle.time.sleep"),
                redirect_stdout(io.StringIO()),
            ):
                mgr._wait_for_kueue_rollout_with_fg_recovery(base_dst, {"BogusGate": True})

            self.assertTrue(any(cmd[2:5] == ["patch", "configmap", "kueue-manager-config"] for cmd in seen_cmds))
            self.assertTrue(any(cmd[2:4] == ["rollout", "restart"] for cmd in seen_cmds))

    def test_rollout_readiness_loops_retry_transient_kubectl_timeout(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-rollout-to", apiserver_port=16511)
        self.addCleanup(mgr.close)

        ready_dep_json = json.dumps(
            {
                "metadata": {"generation": 1},
                "spec": {"replicas": 1},
                "status": {
                    "observedGeneration": 1,
                    "updatedReplicas": 1,
                    "availableReplicas": 1,
                    "readyReplicas": 1,
                },
            }
        )
        not_ready_dep_json = json.dumps(
            {
                "metadata": {"generation": 1},
                "spec": {"replicas": 1},
                "status": {"observedGeneration": 1, "readyReplicas": 0},
            }
        )
        crashed_pods_json = json.dumps(
            {
                "items": [
                    {
                        "metadata": {"name": "kueue-cm-xyz"},
                        "status": {"containerStatuses": [{"state": {"terminated": {"exitCode": 1}}}]},
                    }
                ]
            }
        )

        # 1. _wait_for_deployment_rollout_cancellable retries TimeoutExpired and succeeds.
        dep_calls = 0

        def _dep_timeout_then_ready(args: list[str], **_kw):
            nonlocal dep_calls
            dep_calls += 1
            if dep_calls == 1:
                raise subprocess.TimeoutExpired(cmd=args, timeout=20.0)
            return subprocess.CompletedProcess(args, 0, stdout=ready_dep_json, stderr="")

        cancel_ev = threading.Event()
        with (
            patch.object(mgr, "host_kubectl", side_effect=_dep_timeout_then_ready),
            patch.object(cancel_ev, "wait", return_value=False),
        ):
            mgr._wait_for_deployment_rollout_cancellable("deployment/kwok-controller", cancel_event=cancel_ev)
        self.assertEqual(dep_calls, 2)

        # 2. _wait_for_kueue_rollout_with_fg_recovery retries TimeoutExpired across get deployment,
        # get pods, and logs before succeeding on the next ready poll.
        fg_dep_calls = 0
        fg_pod_calls = 0
        fg_log_calls = 0

        def _fg_transient_timeouts(args: list[str], **_kw):
            nonlocal fg_dep_calls, fg_pod_calls, fg_log_calls
            if args[2:4] == ["get", "deployment"]:
                fg_dep_calls += 1
                if fg_dep_calls == 1:
                    raise subprocess.TimeoutExpired(cmd=args, timeout=20.0)
                if fg_dep_calls <= 3:
                    return subprocess.CompletedProcess(args, 0, stdout=not_ready_dep_json, stderr="")
                return subprocess.CompletedProcess(args, 0, stdout=ready_dep_json, stderr="")
            if args[2:4] == ["get", "pods"]:
                fg_pod_calls += 1
                if fg_pod_calls == 1:
                    raise subprocess.TimeoutExpired(cmd=args, timeout=20.0)
                return subprocess.CompletedProcess(args, 0, stdout=crashed_pods_json, stderr="")
            if args[2] == "logs":
                fg_log_calls += 1
                raise subprocess.TimeoutExpired(cmd=args, timeout=15.0)
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

        with tempfile.TemporaryDirectory() as td:
            with (
                patch.object(mgr, "host_kubectl", side_effect=_fg_transient_timeouts),
                patch("chamber.lifecycle.time.sleep"),
            ):
                mgr._wait_for_kueue_rollout_with_fg_recovery(Path(td), {"SomeGate": True})
        self.assertEqual(fg_dep_calls, 4)
        self.assertGreaterEqual(fg_pod_calls, 2)
        self.assertGreaterEqual(fg_log_calls, 1)

    def test_ensure_prometheus_connection_retries_early_exit_with_address_flag(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-prom-retry", apiserver_port=16510)
        self.addCleanup(mgr.close)

        first_proc = MagicMock()
        first_proc.poll.return_value = 1  # exited immediately
        first_proc.stdout = io.BytesIO(b"")
        first_proc.stderr = io.BytesIO(b"transient bind error\n")
        second_proc = MagicMock()
        second_proc.poll.return_value = None
        second_proc.stdout = io.BytesIO(b"Forwarding from 127.0.0.1:45157 -> 9090\n")
        second_proc.stderr = io.BytesIO(b"")

        with (
            patch.object(mgr, "_pkill_chamber_port_forward", return_value=False),
            patch("chamber.lifecycle._wait_localhost_port_free", return_value=True),
            patch.object(mgr, "_is_local_tcp_port_listening", return_value=False),
            patch.object(mgr, "_probe_prometheus_ready", side_effect=lambda p, timeout=1.5: p == 45157),
            patch("chamber.lifecycle.subprocess.Popen", side_effect=[first_proc, second_proc]) as m_popen,
            patch("chamber.lifecycle.time.sleep"),
            redirect_stdout(io.StringIO()),
        ):
            mgr.ensure_prometheus_connection(timeout_sec=5.0)

        self.assertEqual(m_popen.call_count, 2)
        cmd = m_popen.call_args.args[0]
        self.assertIn("--address", cmd)
        self.assertIn("127.0.0.1", cmd)
        self.assertEqual(mgr.prometheus_port, 45157)
        self.assertIs(mgr._prom_pf_proc, second_proc)

    def test_write_file_mode_no_double_close_on_write_error(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            target = Path(td) / "secret.key"

            # Case 1: os.fdopen fails -> fd MUST be closed once.
            closed_fds: list[int] = []
            orig_close = os.close
            with (
                patch("chamber.pki.os.fdopen", side_effect=OSError("fdopen failed")),
                patch("chamber.pki.os.close", side_effect=lambda fd: (closed_fds.append(fd), orig_close(fd))),
                self.assertRaises(OSError),
            ):
                _write_file_mode(target, b"abc", 0o600)
            self.assertEqual(len(closed_fds), 1)

            # Case 2: fh.write fails AFTER os.fdopen succeeds -> os.close must NOT be called manually.
            class _FailingFile:
                def __enter__(self):
                    return self

                def __exit__(self, *_exc):
                    return False

                def write(self, _data):
                    raise OSError("ENOSPC")

            orig_open = os.open
            opened_fds: list[int] = []

            def _track_open(*args, **kwargs):
                fd = orig_open(*args, **kwargs)
                opened_fds.append(fd)
                return fd

            try:
                with (
                    patch("chamber.pki.os.open", side_effect=_track_open),
                    patch("chamber.pki.os.fdopen", return_value=_FailingFile()),
                    patch("chamber.pki.os.close") as m_close,
                    self.assertRaisesRegex(OSError, "ENOSPC"),
                ):
                    _write_file_mode(target, b"abc", 0o600)
                m_close.assert_not_called()
            finally:
                for fd in opened_fds:
                    orig_close(fd)

    def test_is_localhost_port_open_detects_ipv4_wildcard_and_ipv6(self) -> None:
        # Active IPv4 127.0.0.1 listener -> True; after closing server connection first (leaving a
        # residual TIME_WAIT socket on the local port), SO_REUSEADDR ensures _is_localhost_port_open
        # returns False so immediate --skip-chamber-deploy reuse does not false-positive.
        srv4 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv4.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv4.bind(("127.0.0.1", 0))
        srv4.listen(1)
        port4 = srv4.getsockname()[1]
        cli4 = None
        conn4 = None
        try:
            self.assertTrue(_is_localhost_port_open(port4))
            cli4 = socket.create_connection(("127.0.0.1", port4), timeout=1.0)
            conn4, _ = srv4.accept()
        finally:
            # Close server-side accepted socket first to induce TIME_WAIT on 127.0.0.1:<port4>.
            if conn4 is not None:
                conn4.close()
            srv4.close()
            if cli4 is not None:
                cli4.close()
        self.assertFalse(_is_localhost_port_open(port4))

        # Verify Step 2 bind probe explicitly enables SO_REUSEADDR.
        seen_sockopts: list[tuple[int, int, int]] = []
        real_socket_cls = socket.socket

        class _RecordingSocket(real_socket_cls):
            def setsockopt(self, level: int, optname: int, value, *args, **kwargs):
                if level == socket.SOL_SOCKET and optname == socket.SO_REUSEADDR:
                    seen_sockopts.append((level, optname, int(value)))
                return super().setsockopt(level, optname, value, *args, **kwargs)

        with patch("chamber.registry.socket.socket", _RecordingSocket):
            self.assertFalse(_is_localhost_port_open(port4))
        self.assertIn((socket.SOL_SOCKET, socket.SO_REUSEADDR, 1), seen_sockopts)

        # Active IPv4 0.0.0.0 wildcard listener
        srv_any = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv_any.bind(("0.0.0.0", 0))
        srv_any.listen(1)
        port_any = srv_any.getsockname()[1]
        try:
            self.assertTrue(_is_localhost_port_open(port_any))
        finally:
            srv_any.close()

        # Active IPv6 ::1 listener (when supported in test environment)
        if socket.has_ipv6:
            srv6 = None
            try:
                srv6 = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
                if hasattr(socket, "IPV6_V6ONLY"):
                    srv6.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
                srv6.bind(("::1", 0))
                srv6.listen(1)
                port6 = srv6.getsockname()[1]
            except OSError:
                if srv6 is not None:
                    srv6.close()
                srv6 = None
            if srv6 is not None:
                try:
                    self.assertTrue(_is_localhost_port_open(port6))
                finally:
                    srv6.close()

    def test_resolve_kubeconfig_path_honors_scope_env_by_namespace(self) -> None:
        with patch.dict(os.environ, {"KUBECONFIG_OUT": "/tmp/my.kubeconfig"}):
            # scope_env_by_namespace=False must NOT rewrite explicit KUBECONFIG_OUT even for custom namespace.
            self.assertEqual(
                resolve_kubeconfig_path("custom-chamber-ns", scope_env_by_namespace=False),
                Path("/tmp/my.kubeconfig"),
            )
            # scope_env_by_namespace=True scopes per chamber namespace.
            self.assertEqual(
                resolve_kubeconfig_path("custom-chamber-ns", scope_env_by_namespace=True),
                Path("/tmp/my-custom-chamber-ns.kubeconfig"),
            )

    def test_kwok_stages_and_generate_sh_guard_nil_container_statuses_and_apache_header(self) -> None:
        stages_text = (REPO_ROOT / "deploy" / "base" / "manifests" / "kwok-stages.yaml").read_text(encoding="utf-8")
        gen_text = (REPO_ROOT / "deploy" / "scripts" / "generate.sh").read_text(encoding="utf-8")
        guard_snippet = "{{ with $root.status.containerStatuses }}\n      {{ if lt $index (len .) }}"
        self.assertIn(guard_snippet, stages_text)
        self.assertNotIn("len $root.status.containerStatuses", stages_text)
        self.assertIn("# Licensed under the Apache License, Version 2.0", stages_text)
        # generate.sh preserves kwok-stages.yaml as the single source of truth via chamber.upstream_manifests.
        self.assertNotIn("name: pod-complete", gen_text)
        self.assertNotIn("sed -i", gen_text)
        self.assertNotIn("APISERVER_SVC", gen_text)
        self.assertNotIn("CONTROLLER_SVC", gen_text)
        self.assertIn("update-kwok-heartbeat", gen_text)
        self.assertIn("# Licensed under the Apache License, Version 2.0", gen_text)

    def test_workload_execution_info_initial_assigned_cluster_name(self) -> None:
        # Empty history falls back to assigned_cluster_name.
        info_no_hist = WorkloadExecutionInfo(
            workload_name="wl-0",
            namespace="ai-lab",
            owner_kind="JobSet",
            owner_name="js-0",
            assigned_cluster_name="worker-01",
        )
        self.assertEqual(info_no_hist.initial_assigned_cluster_name, "worker-01")

        # Across failover transitions, assigned_cluster_name is latest while initial_assigned_cluster_name is first.
        with tempfile.TemporaryDirectory() as td:
            exec_file = Path(td) / "execution-time.json"
            events = [
                {
                    "timestamp": "2026-01-01T00:00:00Z",
                    "type": "Admitted",
                    "payload": {
                        "workloadName": "wl-failover",
                        "namespace": "ai-lab",
                        "ownerKind": "JobSet",
                        "ownerName": "js-failover",
                        "assignedClusterName": "worker-03",
                    },
                },
                {
                    "timestamp": "2026-01-01T00:00:10Z",
                    "type": "Admitted",
                    "payload": {
                        "workloadName": "wl-failover",
                        "namespace": "ai-lab",
                        "ownerKind": "JobSet",
                        "ownerName": "js-failover",
                        "assignedClusterName": "worker-04",
                    },
                },
            ]
            exec_file.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")
            idx = index_execution_times(exec_file)
            info = idx.by_workload_name[("ai-lab", "wl-failover")]
            self.assertEqual(info.assigned_cluster_history, ["worker-03", "worker-04"])
            self.assertEqual(info.assigned_cluster_name, "worker-04")
            self.assertEqual(info.initial_assigned_cluster_name, "worker-03")


class MultiKueueDemoR2FixesTests(_ScrubbedEnvTestCase):
    def test_cleanup_workloads_dry_run_is_non_destructive_and_invalid_env_does_not_block_cleanup(self) -> None:
        fake_fed = MagicMock()
        fake_fed.cleanup_chambers.return_value = []
        buf = io.StringIO()
        with (
            patch.dict(os.environ, {"QUEUEING_MODE": "bogus", "NODE_COUNT": "0", "NODE_CPU": "-1"}),
            patch.object(multikueue_demo, "create_multikueue_federation", return_value=fake_fed),
            patch.object(multikueue_demo, "_cleanup_multikueue_workloads") as m_cw,
            redirect_stdout(buf),
        ):
            rc = multikueue_demo.main(["--cleanup-workloads", "--dry-run", "--workers", "2"])
        self.assertEqual(rc, 0)
        m_cw.assert_not_called()
        self.assertIn("[dry-run] Would delete workloads and MultiKueue objects", buf.getvalue())

        # Unrelated invalid env vars must NOT block live --cleanup either.
        with (
            patch.dict(os.environ, {"QUEUEING_MODE": "bogus", "NODE_COUNT": "0", "DRY_RUN": "true"}),
            patch.object(multikueue_demo, "create_multikueue_federation", return_value=fake_fed),
            redirect_stdout(io.StringIO()),
        ):
            rc2 = multikueue_demo.main(["--cleanup", "--workers", "2"])
        self.assertEqual(rc2, 0)
        fake_fed.cleanup_chambers.assert_called_once_with(only_created=False)

    def test_validation_runs_before_dry_run_and_before_chamber_deploy(self) -> None:
        with redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, "--jobsets must be >= 0"):
            multikueue_demo.main(["--dry-run", "--jobsets", "-1"])
        with redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, "--exec-seconds must be > 0"):
            multikueue_demo.main(["--dry-run", "--jobsets", "0", "--exec-seconds", "0"])
        with (
            patch.object(multikueue_demo, "create_multikueue_federation") as m_create,
            redirect_stdout(io.StringIO()),
            self.assertRaisesRegex(ValueError, "--min-pods.*<= --max-pods"),
        ):
            multikueue_demo.main(["--workers", "2", "--min-pods", "10", "--max-pods", "5"])
        m_create.assert_not_called()

    def test_watch_loop_reconnects_manager_and_workers_and_passes_include_kueue_workloads_false(self) -> None:
        topo = build_multikueue_topology(worker_count=2)
        fed = create_multikueue_federation(topo)
        self.addCleanup(fed.close)
        fed.manager.apply_manifests_parallel = MagicMock()  # type: ignore[method-assign]
        fed.manager.ensure_kwok_connection = MagicMock()  # type: ignore[method-assign]
        fed.workers["worker-01"].ensure_kwok_connection = MagicMock()  # type: ignore[method-assign]
        fed.workers["worker-02"].ensure_kwok_connection = MagicMock()  # type: ignore[method-assign]

        # Poll 1: manager unreachable -> reconnect manager, no fake 0/N printed
        # Poll 2: manager reachable, worker-02 unreachable -> reconnect worker-02
        # Poll 3: all done
        snaps = [
            MagicMock(
                manager_status=ClusterStatusSnapshot(reachable=False),
                worker_statuses={},
                dispatched_by_worker={"worker-01": 0, "worker-02": 0},
                finished_by_worker={"worker-01": 0, "worker-02": 0},
            ),
            MagicMock(
                manager_status=ClusterStatusSnapshot(reachable=True, jobsets_completed=1, jobsets_failed=0),
                worker_statuses={"worker-01": ClusterStatusSnapshot(reachable=True, pods_running=1, pods_pending=0)},
                dispatched_by_worker={"worker-01": 1, "worker-02": 1},
                finished_by_worker={"worker-01": 1, "worker-02": 0},
            ),
            MagicMock(
                manager_status=ClusterStatusSnapshot(reachable=True, jobsets_completed=2, jobsets_failed=0),
                worker_statuses={
                    "worker-01": ClusterStatusSnapshot(reachable=True, pods_running=0, pods_pending=0),
                    "worker-02": ClusterStatusSnapshot(reachable=True, pods_running=0, pods_pending=0),
                },
                dispatched_by_worker={"worker-01": 1, "worker-02": 1},
                finished_by_worker={"worker-01": 1, "worker-02": 1},
            ),
        ]
        conn_status = {
            "clusters": {
                "worker-01": {"active": True, "detail": "status=True"},
                "worker-02": {"active": True, "detail": "status=True"},
            },
            "admissionCheck": {"active": True, "detail": "status=True"},
        }

        @dataclasses.dataclass
        class _NoopCtx:
            def __enter__(self):
                return fed

            def __exit__(self, *_exc):
                return False

        out_buf = io.StringIO()
        with (
            patch.object(multikueue_demo, "create_multikueue_federation", return_value=fed),
            patch.object(multikueue_demo, "managed_multikueue_chambers", return_value=_NoopCtx()),
            patch.object(multikueue_demo, "configure_multikueue_federation", return_value=conn_status),
            patch.object(multikueue_demo, "query_multikueue_status", side_effect=snaps) as m_q,
            patch.object(multikueue_demo, "_capture_and_run_report", return_value=0),
            patch("multikueue_demo.time.sleep"),
            redirect_stdout(out_buf),
            redirect_stderr(io.StringIO()),
        ):
            rc = multikueue_demo.main(["--workers", "2", "--jobsets", "2", "--watch"])

        self.assertEqual(rc, 0)
        for call in m_q.call_args_list:
            self.assertFalse(call.kwargs.get("include_kueue_workloads"))
        fed.manager.ensure_kwok_connection.assert_called_once()
        fed.workers["worker-02"].ensure_kwok_connection.assert_called_once()
        fed.workers["worker-01"].ensure_kwok_connection.assert_not_called()
        self.assertNotIn("0/ 2", out_buf.getvalue())

    def test_outer_sigterm_handler_converts_to_keyboard_interrupt_and_restores(self) -> None:
        topo = build_multikueue_topology(worker_count=1)
        fed = create_multikueue_federation(topo)
        self.addCleanup(fed.close)

        prev_handler = signal.getsignal(signal.SIGTERM)
        exited_cleanly = False

        class _SigtermCtx:
            def __enter__(self):
                return fed

            def __exit__(self, exc_type, _exc, _tb):
                nonlocal exited_cleanly
                exited_cleanly = exc_type is KeyboardInterrupt
                return False

        def _raise_sigterm(*_args, **_kwargs):
            os.kill(os.getpid(), signal.SIGTERM)

        with (
            patch.object(multikueue_demo, "create_multikueue_federation", return_value=fed),
            patch.object(multikueue_demo, "managed_multikueue_chambers", return_value=_SigtermCtx()),
            patch.object(multikueue_demo, "configure_multikueue_federation", side_effect=_raise_sigterm),
            redirect_stdout(io.StringIO()),
            self.assertRaises(KeyboardInterrupt),
        ):
            multikueue_demo.main(["--workers", "1", "--jobsets", "1"])

        self.assertTrue(exited_cleanly)
        self.assertEqual(signal.getsignal(signal.SIGTERM), prev_handler)

    def test_capture_and_run_report_passes_inline_snapshot_when_worker_target_supports_it(self) -> None:
        @dataclasses.dataclass(frozen=True)
        class _ExtendedWorkerTarget:
            cluster_name: str
            chamber_namespace: str
            prometheus_url: str | None = None
            snapshot_json_path: str = ""
            kubeconfig_path: str = ""
            snapshot: dict | None = None

        topo = build_multikueue_topology(worker_count=1)
        fed = create_multikueue_federation(topo)
        self.addCleanup(fed.close)
        fake_snap = {"capturedAtEpoch": 100.0, "nodes": [], "workloads": [], "pods": []}
        fed.manager.capture_cluster_saturation_snapshot = MagicMock(return_value=fake_snap)  # type: ignore[method-assign]
        fed.workers["worker-01"].capture_cluster_saturation_snapshot = MagicMock(return_value=fake_snap)  # type: ignore[method-assign]
        fed.manager.wait_for_prometheus_scrape = MagicMock(return_value=101)  # type: ignore[method-assign]
        fed.workers["worker-01"].wait_for_prometheus_scrape = MagicMock(return_value=101)  # type: ignore[method-assign]

        captured_targets: dict = {}

        def _fake_collect(*, worker_targets, manager_target, **_kw):
            captured_targets["workers"] = worker_targets
            captured_targets["manager"] = manager_target
            bundle = MagicMock()
            bundle.manager = MagicMock()
            bundle.workers = {"worker-01": MagicMock()}
            return bundle

        with (
            patch.object(multikueue_demo, "WorkerTarget", _ExtendedWorkerTarget),
            patch.object(multikueue_demo, "collect_multikueue_metrics", side_effect=_fake_collect),
            patch.object(multikueue_demo, "compute_multikueue_report", return_value={"ok": True}),
            patch.object(multikueue_demo, "print_multikueue_report"),
            redirect_stdout(io.StringIO()),
        ):
            rc = multikueue_demo._capture_and_run_report(
                fed,
                start_epoch=90.0,
                end_epoch=100.0,
                jobset_count=1,
                total_pods=1,
                json_out=None,
            )

        self.assertEqual(rc, 0)
        self.assertEqual(captured_targets["manager"].snapshot, fake_snap)
        self.assertEqual(captured_targets["manager"].kubeconfig_path, "")
        self.assertEqual(captured_targets["workers"][0].snapshot, fake_snap)
        self.assertEqual(captured_targets["workers"][0].kubeconfig_path, "")


class UpstreamManifestsAndCiPinsTests(_ScrubbedEnvTestCase):
    def test_patch_namespace_and_scrape_interval_portable_edit(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            deploy_dir = Path(td) / "deploy"
            (deploy_dir / "base" / "config").mkdir(parents=True)
            (deploy_dir / "overlays" / "with-sample-queues").mkdir(parents=True)
            for rel in (
                "base/namespace.yaml",
                "base/kustomization.yaml",
                "overlays/with-sample-queues/kustomization.yaml",
                "kustomization.yaml",
                "base/config/prometheus.yaml",
            ):
                shutil.copy2(REPO_ROOT / "deploy" / rel, deploy_dir / rel)

            # Namespace-only edit leaves prometheus.yaml unchanged.
            orig_prom = (deploy_dir / "base" / "config" / "prometheus.yaml").read_text(encoding="utf-8")
            upstream_manifests.patch_namespace_and_scrape_interval(deploy_dir, "kueue-optimizer-chamber-42")
            self.assertIn(
                "  name: kueue-optimizer-chamber-42",
                (deploy_dir / "base" / "namespace.yaml").read_text(encoding="utf-8"),
            )
            for rel in (
                "base/kustomization.yaml",
                "overlays/with-sample-queues/kustomization.yaml",
                "kustomization.yaml",
            ):
                self.assertIn(
                    "namespace: kueue-optimizer-chamber-42",
                    (deploy_dir / rel).read_text(encoding="utf-8"),
                )
            self.assertEqual(
                (deploy_dir / "base" / "config" / "prometheus.yaml").read_text(encoding="utf-8"),
                orig_prom,
            )

            # CLI subcommand with numeric scrape interval normalizes "5" -> "5s".
            rc = upstream_manifests.main(
                [
                    "set-namespace",
                    "--deploy-dir",
                    str(deploy_dir),
                    "--namespace",
                    "kueue-optimizer-chamber-99",
                    "--scrape-interval",
                    "5",
                ]
            )
            self.assertEqual(rc, 0)
            prom_cfg = yaml.safe_load((deploy_dir / "base" / "config" / "prometheus.yaml").read_text(encoding="utf-8"))
            self.assertEqual(prom_cfg["global"]["scrape_interval"], "5s")
            self.assertEqual(prom_cfg["global"]["evaluation_interval"], "5s")
            self.assertEqual(prom_cfg["scrape_configs"][0]["scrape_interval"], "5s")
            self.assertIn(
                "namespace: kueue-optimizer-chamber-99",
                (deploy_dir / "kustomization.yaml").read_text(encoding="utf-8"),
            )

    def test_prepare_tmp_deploy_dir_preserves_nested_name_fields_and_headers(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_deploy = Path(td) / "deploy"
            shutil.copytree(REPO_ROOT / "deploy" / "base", fake_deploy / "base")
            shutil.copytree(REPO_ROOT / "deploy" / "overlays", fake_deploy / "overlays")
            shutil.copy2(REPO_ROOT / "deploy" / "kustomization.yaml", fake_deploy / "kustomization.yaml")
            # Add a nested label named 'name' and omit top-level namespace in overlay kustomization.
            ns_path = fake_deploy / "base" / "namespace.yaml"
            ns_doc = yaml.safe_load(ns_path.read_text(encoding="utf-8"))
            ns_doc["metadata"]["labels"]["name"] = "keep-this-label"
            ns_path.write_text(yaml.safe_dump(ns_doc, sort_keys=False), encoding="utf-8")

            ov_kust = fake_deploy / "overlays" / "with-sample-queues" / "kustomization.yaml"
            ov_doc = yaml.safe_load(ov_kust.read_text(encoding="utf-8"))
            ov_doc.pop("namespace", None)
            ov_kust.write_text(yaml.safe_dump(ov_doc, sort_keys=False), encoding="utf-8")

            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-f5",
                apiserver_port=16562,
                scrape_interval="5s",
            )
            self.addCleanup(mgr.close)
            with (
                patch("chamber.lifecycle.DEPLOY_DIR", fake_deploy),
                patch("chamber.registry.DEPLOY_DIR", fake_deploy),
            ):
                base_dst = mgr.prepare_tmp_deploy_dir(include_overlays=True, prefer_cluster_pki=False)

            patched_ns = yaml.safe_load((base_dst / "namespace.yaml").read_text(encoding="utf-8"))
            self.assertEqual(patched_ns["metadata"]["name"], "kueue-optimizer-f5")
            self.assertEqual(patched_ns["metadata"]["labels"]["name"], "keep-this-label")
            patched_ov = yaml.safe_load(
                (base_dst.parent / "overlays" / "with-sample-queues" / "kustomization.yaml").read_text(encoding="utf-8")
            )
            self.assertEqual(patched_ov["namespace"], "kueue-optimizer-f5")
            patched_prom = yaml.safe_load((base_dst / "config" / "prometheus.yaml").read_text(encoding="utf-8"))
            self.assertEqual(patched_prom["global"]["scrape_interval"], "5s")
            self.assertEqual(patched_prom["scrape_configs"][0]["scrape_interval"], "5s")

    def test_patch_kwok_config_sets_parallelism_options(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg_path = Path(td) / "kwok.yaml"
            cfg_path.write_text(
                "apiVersion: config.kwok.x-k8s.io/v1alpha1\n"
                "kind: KwokConfiguration\n"
                "options:\n"
                "  nodeLeaseParallelism: 1\n"
                "  podPlayStageParallelism: 1\n"
                "  nodePlayStageParallelism: 1\n"
                "  nodePort: 10247\n",
                encoding="utf-8",
            )
            rc = upstream_manifests.main(["patch-kwok-config", "--config-path", str(cfg_path)])
            self.assertEqual(rc, 0)
            text = cfg_path.read_text(encoding="utf-8")
            self.assertTrue(text.startswith(upstream_manifests.APACHE_HEADER))
            parsed = yaml.safe_load(text)
            self.assertEqual(parsed["options"]["nodeLeaseParallelism"], 32)
            self.assertEqual(parsed["options"]["podPlayStageParallelism"], 64)
            self.assertEqual(parsed["options"]["nodePlayStageParallelism"], 32)
            self.assertEqual(parsed["options"]["nodePort"], 10247)

    def test_render_kwok_nodes_yaml_matches_committed_manifest(self) -> None:
        committed_path = REPO_ROOT / "deploy" / "base" / "manifests" / "kwok-nodes.yaml"
        committed_docs = [d for d in yaml.safe_load_all(committed_path.read_text(encoding="utf-8")) if d]

        rendered = upstream_manifests.render_kwok_nodes_yaml(node_count=10, node_cpu=4, node_memory_gb=16)
        self.assertTrue(rendered.startswith(upstream_manifests.APACHE_HEADER))
        rendered_docs = [d for d in yaml.safe_load_all(rendered) if d]
        self.assertEqual(rendered_docs, committed_docs)

        with tempfile.TemporaryDirectory() as td:
            out_path = Path(td) / "nodes.yaml"
            rc = upstream_manifests.main(
                [
                    "render-kwok-nodes",
                    "--node-count",
                    "2",
                    "--node-cpu",
                    "8",
                    "--node-memory-gb",
                    "32",
                    "--out",
                    str(out_path),
                ]
            )
            self.assertEqual(rc, 0)
            two_docs = [d for d in yaml.safe_load_all(out_path.read_text(encoding="utf-8")) if d]
            self.assertEqual(len(two_docs), 2)
            self.assertEqual(two_docs[1]["metadata"]["name"], "kwok-node-1")
            self.assertEqual(two_docs[1]["spec"]["podCIDR"], "10.244.1.0/24")
            self.assertEqual(two_docs[1]["status"]["capacity"]["cpu"], "8")
            self.assertEqual(two_docs[1]["status"]["capacity"]["memory"], "32Gi")

    def test_update_kwok_stages_heartbeat_preserves_custom_stages_and_injects_node_failed_selector(self) -> None:
        committed_stages = REPO_ROOT / "deploy" / "base" / "manifests" / "kwok-stages.yaml"
        upstream_hb = (
            "apiVersion: kwok.x-k8s.io/v1alpha1\n"
            "kind: Stage\n"
            "metadata:\n"
            "  name: node-heartbeat-with-lease\n"
            "spec:\n"
            "  delay:\n"
            "    durationMilliseconds: 600000\n"
            "  next:\n"
            "    statusTemplate: |\n"
            "      conditions:\n"
            "      - type: Ready\n"
            '        status: "True"\n'
            "  resourceRef:\n"
            "    apiGroup: v1\n"
            "    kind: Node\n"
            "  selector:\n"
            "    matchExpressions:\n"
            "    - key: .status.phase\n"
            "      operator: In\n"
            "      values:\n"
            "      - Running\n"
        )
        with tempfile.TemporaryDirectory() as td:
            stages_copy = Path(td) / "kwok-stages.yaml"
            shutil.copy2(committed_stages, stages_copy)
            hb_file = Path(td) / "hb.yaml"
            hb_file.write_text(upstream_hb, encoding="utf-8")

            rc = upstream_manifests.main(
                [
                    "update-kwok-heartbeat",
                    "--stages-path",
                    str(stages_copy),
                    "--heartbeat-path",
                    str(hb_file),
                ]
            )
            self.assertEqual(rc, 0)
            updated_text = stages_copy.read_text(encoding="utf-8")
            self.assertTrue(updated_text.startswith(upstream_manifests.APACHE_HEADER))
            self.assertIn("{{ with $root.status.containerStatuses }}\n      {{ if lt $index (len .) }}", updated_text)
            self.assertIn("statusTemplate: |", updated_text)

            docs = [d for d in yaml.safe_load_all(updated_text) if isinstance(d, dict)]
            by_name = {d["metadata"]["name"]: d for d in docs}
            self.assertEqual(
                list(by_name.keys()),
                [
                    "node-initialize",
                    "node-heartbeat-with-lease",
                    "node-failed",
                    "pod-ready",
                    "pod-complete",
                    "pod-delete",
                    "pod-terminal",
                ],
            )
            hb_exprs = by_name["node-heartbeat-with-lease"]["spec"]["selector"]["matchExpressions"]
            expected_expr = {
                "key": upstream_manifests.NODE_FAILED_SELECTOR_KEY,
                "operator": "NotIn",
                "values": ["true"],
            }
            self.assertIn(expected_expr, hb_exprs)

            # Re-running against already-patched YAML must remain idempotent (no duplicate selector).
            upstream_manifests.update_kwok_stages_heartbeat(
                stages_copy,
                yaml.safe_dump(by_name["node-heartbeat-with-lease"], sort_keys=False),
            )
            docs_again = [d for d in yaml.safe_load_all(stages_copy.read_text(encoding="utf-8")) if isinstance(d, dict)]
            hb_again = [d for d in docs_again if d["metadata"]["name"] == "node-heartbeat-with-lease"][0]
            self.assertEqual(hb_again["spec"]["selector"]["matchExpressions"].count(expected_expr), 1)

            with self.assertRaisesRegex(ValueError, "No Stage/node-heartbeat-with-lease"):
                upstream_manifests.update_kwok_stages_heartbeat(stages_copy, "apiVersion: v1\nkind: ConfigMap\n")

    def test_transform_kueue_manifests_preserves_full_contract(self) -> None:
        raw_docs = [
            {
                "apiVersion": "v1",
                "kind": "Namespace",
                "metadata": {"name": "kueue-system"},
            },
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "kueue-manager-config", "namespace": "kueue-system"},
                "data": {
                    "controller_manager_config.yaml": (
                        "apiVersion: config.kueue.x-k8s.io/v1beta2\n"
                        "kind: Configuration\n"
                        "leaderElection:\n"
                        "  leaderElect: true\n"
                        "controller:\n"
                        "  groupKindConcurrency:\n"
                        "    Job.batch: 5\n"
                        "    ClusterQueue.kueue.x-k8s.io: 5\n"
                    )
                },
            },
            {
                "apiVersion": "apiextensions.k8s.io/v1",
                "kind": "CustomResourceDefinition",
                "metadata": {
                    "name": "workloads.kueue.x-k8s.io",
                    "annotations": {"cert-manager.io/inject-ca-from": "kueue-system/cert"},
                },
                "spec": {
                    "conversion": {
                        "strategy": "Webhook",
                        "webhook": {"clientConfig": {"service": {"name": "kueue-webhook-service", "port": 443}}},
                    },
                    "versions": [
                        {
                            "name": "v1beta2",
                            "schema": {
                                "openAPIV3Schema": {
                                    "description": "Root description to strip",
                                    "properties": {"spec": {"description": "Nested description"}},
                                }
                            },
                        }
                    ],
                },
            },
            {
                "apiVersion": "apiextensions.k8s.io/v1",
                "kind": "CustomResourceDefinition",
                "metadata": {"name": "clusterqueues.kueue.x-k8s.io"},
                "spec": {
                    "versions": [{"name": "v1beta2", "schema": {"openAPIV3Schema": {"description": "Strip me"}}}]
                },
            },
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {"name": "kueue-webhook-service", "namespace": "kueue-system"},
                "spec": {"ports": [{"port": 443, "targetPort": 9443}], "selector": {"app": "kueue"}},
            },
            {
                "apiVersion": "apiregistration.k8s.io/v1",
                "kind": "APIService",
                "metadata": {
                    "name": "v1beta2.visibility.kueue.x-k8s.io",
                    "annotations": {"cert-manager.io/inject-ca-from": "kueue-system/cert"},
                },
                "spec": {"group": "visibility.kueue.x-k8s.io", "service": {"name": "kueue-visibility", "port": 443}},
            },
            {
                "apiVersion": "apiregistration.k8s.io/v1",
                "kind": "APIService",
                "metadata": {"name": "v1beta2.other.kueue.x-k8s.io"},
                "spec": {"group": "other.kueue.x-k8s.io", "service": {"name": "kueue-other", "port": 443}},
            },
            {
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": "MutatingWebhookConfiguration",
                "metadata": {
                    "name": "kueue-mutating-webhook-configuration",
                    "annotations": {"cert-manager.io/inject-ca-from": "kueue-system/cert"},
                },
                "webhooks": [
                    {
                        "name": "mpod.kb.io",
                        "clientConfig": {"service": {"name": "kueue-webhook-service", "port": 443}},
                    },
                    {
                        "name": "mjob.kb.io",
                        "clientConfig": {"service": {"name": "kueue-webhook-service", "port": 443}},
                    },
                ],
            },
            {
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": "ValidatingWebhookConfiguration",
                "metadata": {"name": "kueue-validating-webhook-configuration"},
                "webhooks": [
                    {
                        "name": "vjob.kb.io",
                        "clientConfig": {"service": {"name": "kueue-webhook-service", "port": 443}},
                    }
                ],
            },
        ]

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            raw_path = root / "kueue-raw.yaml"
            raw_path.write_text(yaml.safe_dump_all(raw_docs, sort_keys=False), encoding="utf-8")
            out_cfg = root / "controller_manager_config.yaml"
            out_crds = root / "kueue-crds.yaml"
            out_wl_crd = root / "kueue-workloads-crd.json"
            out_boot = root / "kueue-bootstrap.yaml"

            rc = upstream_manifests.main(
                [
                    "transform-kueue",
                    "--raw-manifest",
                    str(raw_path),
                    "--ca-bundle",
                    "__KWOK_CA_BUNDLE__",
                    "--external-name",
                    "kwok-kueue",
                    "--out-config",
                    str(out_cfg),
                    "--out-crds",
                    str(out_crds),
                    "--out-workloads-crd",
                    str(out_wl_crd),
                    "--out-bootstrap",
                    str(out_boot),
                ]
            )
            self.assertEqual(rc, 0)

            cfg_text = out_cfg.read_text(encoding="utf-8")
            self.assertTrue(cfg_text.startswith(upstream_manifests.APACHE_HEADER))
            cfg = yaml.safe_load(cfg_text)
            self.assertEqual(cfg["namespace"], "kueue-system")
            self.assertTrue(cfg["metrics"]["enableClusterQueueResources"])
            self.assertFalse(cfg["leaderElection"]["leaderElect"])
            self.assertFalse(cfg["internalCertManagement"]["enable"])
            self.assertEqual(
                cfg["fairSharing"]["preemptionStrategies"],
                ["LessThanOrEqualToFinalShare", "LessThanInitialShare"],
            )
            self.assertEqual(cfg["controller"]["groupKindConcurrency"]["Job.batch"], 20)
            self.assertEqual(cfg["controller"]["groupKindConcurrency"]["JobSet.jobset.x-k8s.io"], 20)
            self.assertEqual(cfg["controller"]["groupKindConcurrency"]["ClusterQueue.kueue.x-k8s.io"], 5)
            self.assertEqual(cfg["clientConnection"], {"qps": 1000, "burst": 2000})

            wl_crd = json.loads(out_wl_crd.read_text(encoding="utf-8"))
            self.assertNotIn("cert-manager.io/inject-ca-from", wl_crd["metadata"].get("annotations", {}))
            self.assertEqual(wl_crd["spec"]["conversion"]["webhook"]["clientConfig"]["caBundle"], "__KWOK_CA_BUNDLE__")
            self.assertEqual(wl_crd["spec"]["conversion"]["webhook"]["clientConfig"]["service"]["port"], 9443)
            self.assertNotIn("description", wl_crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"])
            self.assertNotIn(
                "description",
                wl_crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"],
            )

            other_crds = [d for d in yaml.safe_load_all(out_crds.read_text(encoding="utf-8")) if d]
            self.assertEqual(len(other_crds), 1)
            self.assertNotIn("description", other_crds[0]["spec"]["versions"][0]["schema"]["openAPIV3Schema"])

            boot_docs = [d for d in yaml.safe_load_all(out_boot.read_text(encoding="utf-8")) if d]
            by_kind_name = {(d["kind"], d["metadata"]["name"]): d for d in boot_docs}

            svc = by_kind_name[("Service", "kueue-webhook-service")]
            self.assertEqual(svc["spec"], {"type": "ExternalName", "externalName": "kwok-kueue"})

            vis_api = by_kind_name[("APIService", "v1beta2.visibility.kueue.x-k8s.io")]
            self.assertEqual(vis_api["spec"]["service"]["port"], 8082)
            self.assertNotIn("cert-manager.io/inject-ca-from", vis_api["metadata"].get("annotations", {}))
            other_api = by_kind_name[("APIService", "v1beta2.other.kueue.x-k8s.io")]
            self.assertEqual(other_api["spec"]["service"]["port"], 9443)

            mwc = by_kind_name[("MutatingWebhookConfiguration", "kueue-mutating-webhook-configuration")]
            self.assertNotIn("cert-manager.io/inject-ca-from", mwc["metadata"].get("annotations", {}))
            mpod = [w for w in mwc["webhooks"] if w["name"] == "mpod.kb.io"][0]
            self.assertEqual(mpod["clientConfig"]["caBundle"], "__KWOK_CA_BUNDLE__")
            self.assertEqual(mpod["clientConfig"]["service"]["port"], 9443)
            self.assertIn(
                {"key": "kueue-optimizer.gke.io/initial-pod", "operator": "NotIn", "values": ["true"]},
                mpod["objectSelector"]["matchExpressions"],
            )
            mjob = [w for w in mwc["webhooks"] if w["name"] == "mjob.kb.io"][0]
            self.assertNotIn("objectSelector", mjob)

            vwc = by_kind_name[("ValidatingWebhookConfiguration", "kueue-validating-webhook-configuration")]
            self.assertEqual(vwc["webhooks"][0]["clientConfig"]["caBundle"], "__KWOK_CA_BUNDLE__")
            self.assertEqual(vwc["webhooks"][0]["clientConfig"]["service"]["port"], 9443)

            self.assertIn(("ClusterRole", "kueue-metrics-reader"), by_kind_name)
            self.assertIn(("ClusterRoleBinding", "kueue-metrics-reader-binding"), by_kind_name)

    def test_transform_jobset_manifests_preserves_full_contract(self) -> None:
        raw_docs = [
            {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "jobset-system"}},
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "jobset-manager-config", "namespace": "jobset-system"},
                "data": {
                    "controller_manager_config.yaml": (
                        "apiVersion: config.jobset.x-k8s.io/v1alpha1\n"
                        "kind: Configuration\n"
                        "leaderElection:\n"
                        "  leaderElect: true\n"
                    )
                },
            },
            {
                "apiVersion": "apiextensions.k8s.io/v1",
                "kind": "CustomResourceDefinition",
                "metadata": {
                    "name": "jobsets.jobset.x-k8s.io",
                    "annotations": {"cert-manager.io/inject-ca-from": "jobset-system/cert"},
                },
                "spec": {
                    "conversion": {
                        "strategy": "Webhook",
                        "webhook": {"clientConfig": {"service": {"name": "jobset-webhook-service", "port": 443}}},
                    },
                    "versions": [
                        {
                            "name": "v1alpha2",
                            "schema": {"openAPIV3Schema": {"description": "Strip jobset description"}},
                        }
                    ],
                },
            },
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {"name": "jobset-webhook-service", "namespace": "jobset-system"},
                "spec": {"ports": [{"port": 443}], "selector": {"app": "jobset"}},
            },
            {
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": "MutatingWebhookConfiguration",
                "metadata": {
                    "name": "jobset-mutating-webhook-configuration",
                    "annotations": {"cert-manager.io/inject-ca-from": "jobset-system/cert"},
                },
                "webhooks": [
                    {
                        "name": "mjobset.kb.io",
                        "clientConfig": {"service": {"name": "jobset-webhook-service", "port": 443}},
                    }
                ],
            },
        ]

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            raw_path = root / "jobset-raw.yaml"
            raw_path.write_text(yaml.safe_dump_all(raw_docs, sort_keys=False), encoding="utf-8")
            out_cfg = root / "jobset_controller_manager_config.yaml"
            out_crds = root / "jobset-crds.json"
            out_boot = root / "jobset-bootstrap.yaml"

            rc = upstream_manifests.main(
                [
                    "transform-jobset",
                    "--raw-manifest",
                    str(raw_path),
                    "--ca-bundle",
                    "__KWOK_CA_BUNDLE__",
                    "--external-name",
                    "kwok-jobset",
                    "--out-config",
                    str(out_cfg),
                    "--out-crds",
                    str(out_crds),
                    "--out-bootstrap",
                    str(out_boot),
                ]
            )
            self.assertEqual(rc, 0)

            cfg_text = out_cfg.read_text(encoding="utf-8")
            self.assertTrue(cfg_text.startswith(upstream_manifests.APACHE_HEADER))
            cfg = yaml.safe_load(cfg_text)
            self.assertEqual(cfg["health"]["healthProbeBindAddress"], ":8081")
            self.assertEqual(cfg["metrics"]["bindAddress"], ":8443")
            self.assertEqual(cfg["webhook"]["port"], 9443)
            self.assertFalse(cfg["leaderElection"]["leaderElect"])
            self.assertEqual(cfg["leaderElection"]["resourceName"], "6d4f6a47.jobset.x-k8s.io")
            self.assertEqual(cfg["clientConnection"], {"qps": 1000, "burst": 2000})
            self.assertFalse(cfg["internalCertManagement"]["enable"])

            crd = json.loads(out_crds.read_text(encoding="utf-8"))
            self.assertNotIn("cert-manager.io/inject-ca-from", crd["metadata"].get("annotations", {}))
            self.assertEqual(crd["spec"]["conversion"]["webhook"]["clientConfig"]["caBundle"], "__KWOK_CA_BUNDLE__")
            self.assertEqual(crd["spec"]["conversion"]["webhook"]["clientConfig"]["service"]["port"], 9443)
            self.assertNotIn("description", crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"])

            boot_docs = [d for d in yaml.safe_load_all(out_boot.read_text(encoding="utf-8")) if d]
            by_kind = {d["kind"]: d for d in boot_docs}
            self.assertEqual(by_kind["Service"]["spec"], {"type": "ExternalName", "externalName": "kwok-jobset"})
            mwc = by_kind["MutatingWebhookConfiguration"]
            self.assertNotIn("cert-manager.io/inject-ca-from", mwc["metadata"].get("annotations", {}))
            self.assertEqual(mwc["webhooks"][0]["clientConfig"]["caBundle"], "__KWOK_CA_BUNDLE__")
            self.assertEqual(mwc["webhooks"][0]["clientConfig"]["service"]["port"], 9443)

    def test_pyproject_dependency_pins_and_ci_composite_action_hygiene(self) -> None:
        pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
        project = pyproject["project"]
        self.assertEqual(project["name"], "kueue-optimizer-scripts")
        self.assertEqual(project["requires-python"], ">=3.12")
        self.assertTrue(
            any(re.fullmatch(r"pyyaml==\d+\.\d+\.\d+", dep) for dep in project["dependencies"]),
            f"Expected exact pyyaml==X.Y.Z pin in {project['dependencies']!r}",
        )
        self.assertTrue(
            any(re.fullmatch(r"ruff==\d+\.\d+\.\d+", dep) for dep in project["optional-dependencies"]["lint"]),
            f"Expected exact ruff==X.Y.Z pin in {project['optional-dependencies']['lint']!r}",
        )

        action_path = REPO_ROOT / ".github" / "actions" / "setup-python-env" / "action.yml"
        action_raw = action_path.read_text(encoding="utf-8")
        self.assertIn("# Licensed under the Apache License, Version 2.0", action_raw)
        action_doc = yaml.safe_load(action_raw)
        self.assertEqual(action_doc["runs"]["using"], "composite")
        steps = action_doc["runs"]["steps"]
        setup_step = steps[0]
        self.assertEqual(
            setup_step["uses"],
            "actions/setup-python@6d4fd22b20465ccc0f7354476588e8df7c9ca0e0",
        )
        for step in steps:
            if "run" in step:
                self.assertEqual(step.get("shell"), "bash")
                self.assertNotIn("${{ inputs.", step["run"])

        ci_doc = yaml.safe_load((REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8"))
        self.assertEqual(ci_doc["permissions"], {})
        for job_name in ("python-test", "python-lint", "drift-and-manifests"):
            job = ci_doc["jobs"][job_name]
            self.assertEqual(job["permissions"], {"contents": "read"})
            uses_list = [s.get("uses") for s in job["steps"] if "uses" in s]
            self.assertIn("./.github/actions/setup-python-env", uses_list)
            for s in job["steps"]:
                if str(s.get("uses", "")).startswith("actions/checkout@"):
                    self.assertIs(s.get("with", {}).get("persist-credentials"), False)


class ChamberRound4FixesTests(_ScrubbedEnvTestCase):
    """Regression tests for Round 4 chamber, k8s_client, scenario, manifest, and upstream CRD fixes."""

    def test_api_request_does_not_retry_non_idempotent_post_on_5xx_or_timeout(self) -> None:
        import http.client

        mgr = ChamberManager(chamber_namespace="kueue-optimizer-r4-post", apiserver_port=16571)
        self.addCleanup(mgr.close)

        # 1. POST receiving HTTP 500 executes exactly once (GET still retries).
        post_calls = 0

        class _Fake500Conn:
            sock = None
            timeout = 30.0

            def request(self, _method: str, _path: str, body=None, headers=None) -> None:
                nonlocal post_calls
                post_calls += 1

            def getresponse(self):
                resp = MagicMock()
                resp.status = 500
                resp.read.return_value = b'{"kind":"Status","code":500}'
                resp.getheader.return_value = None
                return resp

            def close(self) -> None:
                pass

        with (
            patch.object(mgr, "_get_https_conn", return_value=_Fake500Conn()),
            patch("chamber.k8s_client.time.sleep"),
        ):
            st, _ = mgr.api_request("POST", "/api/v1/namespaces/default/pods", body=b"{}")
        self.assertEqual(st, 500)
        self.assertEqual(post_calls, 1)

        # GET with default allow_reconnect=True still retries 6 times on HTTP 500.
        post_calls = 0
        with (
            patch.object(mgr, "_get_https_conn", return_value=_Fake500Conn()),
            patch("chamber.k8s_client.time.sleep"),
        ):
            st_get, _ = mgr.api_request("GET", "/api/v1/pods")
        self.assertEqual(st_get, 500)
        self.assertEqual(post_calls, 6)

        # 2. POST raising TimeoutError / RemoteDisconnected does NOT retry unless retry_non_idempotent=True.
        for exc_cls in (TimeoutError, http.client.RemoteDisconnected):
            with self.subTest(exc=exc_cls.__name__):
                req_calls = 0

                class _FakeErrConn:
                    sock = None
                    timeout = 30.0

                    def request(self, *_a, **_kw) -> None:
                        nonlocal req_calls
                        req_calls += 1

                    def getresponse(self):
                        raise exc_cls("post-send error")

                    def close(self) -> None:
                        pass

                with (
                    patch.object(mgr, "_get_https_conn", return_value=_FakeErrConn()),
                    patch.object(mgr, "_start_or_restart_apiserver_pf_locked") as m_reconn,
                    patch("chamber.k8s_client.time.sleep"),
                ):
                    with self.assertRaises(RuntimeError):
                        mgr.api_request("POST", "/api/v1/namespaces/default/pods", body=b'{"kind":"Pod"}')
                self.assertEqual(req_calls, 1)
                m_reconn.assert_not_called()

        # 3. Pre-connect ConnectionRefusedError on POST DOES safely reconnect and retry.
        refused_calls = 0

        class _FakeRefusedThenOkConn:
            sock = None
            timeout = 30.0

            def request(self, *_a, **_kw) -> None:
                nonlocal refused_calls
                refused_calls += 1
                if refused_calls == 1:
                    raise ConnectionRefusedError("port-forward down")

            def getresponse(self):
                resp = MagicMock()
                resp.status = 201
                resp.read.return_value = b"{}"
                resp.getheader.return_value = None
                return resp

            def close(self) -> None:
                pass

        with (
            patch.object(mgr, "_get_https_conn", return_value=_FakeRefusedThenOkConn()),
            patch.object(mgr, "_start_or_restart_apiserver_pf_locked") as m_reconn,
            patch("chamber.k8s_client.time.sleep"),
        ):
            st_ok, _ = mgr.api_request("POST", "/api/v1/namespaces/default/pods", body=b"{}")
        self.assertEqual(st_ok, 201)
        self.assertEqual(refused_calls, 2)
        m_reconn.assert_called_once()

    def test_sync_kwok_nodes_checks_unhealthy_patch_status_verifies_ready_false_and_clears_stale_ext_resources(
        self,
    ) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-r4-nodes", apiserver_port=16572)
        self.addCleanup(mgr.close)

        # 1. _stamp_unhealthy HTTP 422 raises RuntimeError.
        unhealthy_node = {
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {
                "name": "node-bad",
                "labels": {"type": "kwok"},
                "annotations": {"kueue-optimizer.gke.io/node-failed": "true"},
            },
            "status": {
                "allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"},
                "capacity": {"cpu": "4", "memory": "16Gi", "pods": "110"},
            },
        }

        def _fail_unhealthy_patch(method: str, path: str, **_kw):
            if method == "GET" and path == "/api/v1/nodes":
                return 200, b'{"items":[]}'
            if method == "PATCH" and path == "/api/v1/nodes/node-bad/status":
                return 422, b'{"kind":"Status","reason":"Invalid","message":"bad status"}'
            return 200, b"{}"

        with (
            patch.object(mgr, "apply_manifests_parallel"),
            patch.object(mgr, "api_request", side_effect=_fail_unhealthy_patch),
        ):
            with self.assertRaisesRegex(RuntimeError, "HTTP 422"):
                mgr.sync_kwok_nodes([unhealthy_node], remove_stale=False, timeout_sec=1.0)

        # 2. Wait loop must NOT succeed when t0-NotReady node still reports Ready=True.
        def _still_ready_true(method: str, path: str, **_kw):
            if method == "GET" and path == "/api/v1/nodes":
                return 200, json.dumps(
                    {
                        "items": [
                            {
                                "metadata": {"name": "node-bad", "labels": {"type": "kwok"}},
                                "status": {
                                    "conditions": [{"type": "Ready", "status": "True"}],
                                    "allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"},
                                },
                            }
                        ]
                    }
                ).encode("utf-8")
            return 200, b"{}"

        with (
            patch.object(mgr, "apply_manifests_parallel"),
            patch.object(mgr, "api_request", side_effect=_still_ready_true),
            patch("chamber.k8s_client.time.sleep"),
            patch("chamber.k8s_client.time.monotonic", side_effect=[0.0, 0.0, 0.1, 2.0]),
        ):
            with self.assertRaisesRegex(RuntimeError, "Timed out waiting"):
                mgr.sync_kwok_nodes([unhealthy_node], remove_stale=False, timeout_sec=1.0)

        # 3. Reused healthy node with stale nvidia.com/gpu gets JSON merge-patch clearing stale resource.
        desired_cpu_only = {
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": "kwok-node-0", "labels": {"type": "kwok"}},
            "status": {
                "allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"},
                "capacity": {"cpu": "4", "memory": "16Gi", "pods": "110"},
            },
        }
        reused_with_gpu = {
            "metadata": {"name": "kwok-node-0", "labels": {"type": "kwok"}},
            "status": {
                "conditions": [{"type": "Ready", "status": "True"}],
                "allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110", "nvidia.com/gpu": "8"},
                "capacity": {"cpu": "4", "memory": "16Gi", "pods": "110", "nvidia.com/gpu": "8"},
            },
        }
        status_patches: list[tuple[str, str, dict]] = []

        def _reused_api(method: str, path: str, **kw):
            if method == "GET" and path == "/api/v1/nodes":
                return 200, json.dumps({"items": [reused_with_gpu]}).encode("utf-8")
            if method == "PATCH" and "/status" in path:
                ct = (kw.get("headers") or {}).get("Content-Type", "")
                status_patches.append((path, ct, json.loads(kw["body"].decode("utf-8"))))
                return 200, b"{}"
            return 200, b"{}"

        with (
            patch.object(mgr, "apply_manifests_parallel"),
            patch.object(mgr, "api_request", side_effect=_reused_api),
        ):
            mgr.sync_kwok_nodes([desired_cpu_only], remove_stale=False, timeout_sec=2.0)

        self.assertGreaterEqual(len(status_patches), 2)
        merge_path, merge_ct, merge_body = status_patches[0]
        self.assertEqual(merge_path, "/api/v1/nodes/kwok-node-0/status")
        self.assertEqual(merge_ct, "application/merge-patch+json")
        self.assertIsNone(merge_body["status"]["allocatable"]["nvidia.com/gpu"])
        self.assertIsNone(merge_body["status"]["capacity"]["nvidia.com/gpu"])
        ssa_path, ssa_ct, _ = status_patches[1]
        self.assertIn("fieldManager=kueue-optimizer-runner", ssa_path)
        self.assertEqual(ssa_ct, "application/apply-patch+yaml")

    def test_clear_workload_namespace_deletes_deployments_jobs_replicasets_before_pods(self) -> None:
        mgr = ChamberManager(
            chamber_namespace="kueue-optimizer-r4-clear",
            workload_namespace="team-a",
            apiserver_port=16573,
        )
        self.addCleanup(mgr.close)
        deleted_paths: list[str] = []
        with patch.object(
            mgr,
            "api_delete",
            side_effect=lambda p, **_kw: deleted_paths.append(p) or (200, b"{}"),
        ):
            mgr.clear_workload_namespace(delete_sample_cq=True)

        for resource_path in (
            "/apis/jobset.x-k8s.io/v1alpha2/namespaces/team-a/jobsets",
            "/apis/apps/v1/namespaces/team-a/deployments",
            "/apis/apps/v1/namespaces/team-a/statefulsets",
            "/apis/apps/v1/namespaces/team-a/replicasets",
            "/apis/batch/v1/namespaces/team-a/jobs",
            "/apis/kueue.x-k8s.io/v1beta2/namespaces/team-a/workloads",
            "/api/v1/namespaces/team-a/pods",
            "/apis/kueue.x-k8s.io/v1beta2/clusterqueues/cluster-queue",
        ):
            self.assertIn(resource_path, deleted_paths)
        pods_idx = deleted_paths.index("/api/v1/namespaces/team-a/pods")
        self.assertLess(deleted_paths.index("/apis/apps/v1/namespaces/team-a/deployments"), pods_idx)
        self.assertLess(deleted_paths.index("/apis/apps/v1/namespaces/team-a/replicasets"), pods_idx)
        self.assertLess(deleted_paths.index("/apis/batch/v1/namespaces/team-a/jobs"), pods_idx)

    def test_sync_kueue_configuration_uses_idempotent_ssa(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-r4-cfg", apiserver_port=16574)
        self.addCleanup(mgr.close)
        mgr._rendered_controller_manager_config_yaml = "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\n"
        applied: list[dict] = []
        with patch.object(mgr, "ssa_apply_doc", side_effect=applied.append):
            mgr.sync_kueue_configuration_to_kwok_apiserver()
        self.assertEqual([(d["kind"], d["metadata"]["name"]) for d in applied], [("Namespace", "kueue-system"), ("ConfigMap", "kueue-manager-config")])

    def test_query_cluster_status_does_not_leak_other_ns_cq_totals_when_ns_filter_empty(self) -> None:
        from chamber.lifecycle import query_cluster_status

        mgr = ChamberManager(chamber_namespace="kueue-optimizer-r4-qs", apiserver_port=16575)
        self.addCleanup(mgr.close)

        def _fake_api(method: str, path: str, **_kw):
            if path.endswith("/clusterqueues"):
                return 200, json.dumps(
                    {
                        "items": [
                            {
                                "metadata": {"name": "shared-cq"},
                                "status": {"admittedWorkloads": 5, "pendingWorkloads": 3},
                            }
                        ]
                    }
                ).encode("utf-8")
            if path.endswith("/workloads"):
                return 200, json.dumps(
                    {
                        "items": [
                            {
                                "metadata": {"name": "other-wl", "namespace": "other-ns"},
                                "status": {"conditions": [{"type": "Admitted", "status": "True"}]},
                            }
                        ]
                    }
                ).encode("utf-8")
            return 200, b'{"items":[]}'

        with patch.object(mgr, "api_request", side_effect=_fake_api):
            snap = query_cluster_status(mgr, workload_namespaces={"team-a"}, include_kueue_workloads=True)
        self.assertTrue(snap.workloads_query_ok)
        self.assertEqual(snap.workloads_admitted, 0)
        self.assertEqual(snap.workloads_pending, 0)
        self.assertEqual(snap.raw_workloads, [])

    def test_scenario_zero_replicas_and_ray_service_preserved(self) -> None:
        from chamber.scenario import extract_workflow_pods_and_requests, iter_workflow_pod_templates

        pod_tpl = {"spec": {"containers": [{"name": "c", "resources": {"requests": {"cpu": "2"}}}]}}

        # RayCluster workerGroupSpecs replicas=0 -> head (1) + worker (0), NOT worker=2.
        ray_cluster = {
            "kind": "RayCluster",
            "spec": {
                "headGroupSpec": {"template": pod_tpl},
                "workerGroupSpecs": [{"groupName": "gpu", "replicas": 0, "numOfHosts": 2, "template": pod_tpl}],
            },
        }
        self.assertEqual([(t.podset_name, t.replicas) for t in iter_workflow_pod_templates(ray_cluster)], [("head", 1), ("gpu", 0)])
        rc_pods, rc_reqs, _ = extract_workflow_pods_and_requests(ray_cluster)
        self.assertEqual(rc_pods, 1)
        self.assertEqual(rc_reqs["cpu"], 2.0)

        # LeaderWorkerSet replicas=0 -> 0 pods.
        lws_zero = {
            "kind": "LeaderWorkerSet",
            "spec": {"replicas": 0, "leaderWorkerTemplate": {"size": 4, "workerTemplate": pod_tpl}},
        }
        self.assertEqual([(t.podset_name, t.replicas) for t in iter_workflow_pod_templates(lws_zero)], [("main", 0)])
        self.assertEqual(extract_workflow_pods_and_requests(lws_zero)[0], 0)

        # JobSet replicas=0 & parallelism=0 -> 0 pods.
        js_zero = {
            "kind": "JobSet",
            "spec": {
                "replicatedJobs": [
                    {"name": "w", "replicas": 0, "template": {"spec": {"parallelism": 2, "template": pod_tpl}}}
                ]
            },
        }
        self.assertEqual([(t.podset_name, t.replicas) for t in iter_workflow_pod_templates(js_zero)], [("w", 0)])
        self.assertEqual(extract_workflow_pods_and_requests(js_zero)[0], 0)

        # Workload podSets count=0 & Deployment replicas=0 -> 0 pods.
        wl_zero = {"kind": "Workload", "spec": {"podSets": [{"name": "ps", "count": 0, "template": pod_tpl}]}}
        self.assertEqual(extract_workflow_pods_and_requests(wl_zero)[0], 0)
        dep_zero = {"kind": "Deployment", "spec": {"replicas": 0, "template": pod_tpl}}
        dep_pods, dep_reqs, _ = extract_workflow_pods_and_requests(dep_zero)
        self.assertEqual(dep_pods, 0)
        self.assertEqual(dep_reqs["pods"], 0.0)

        # RayService extracts rayClusterConfig head + workers.
        ray_svc = {
            "kind": "RayService",
            "spec": {
                "rayClusterConfig": {
                    "headGroupSpec": {"template": pod_tpl},
                    "workerGroupSpecs": [{"groupName": "serve", "replicas": 3, "numOfHosts": 1, "template": pod_tpl}],
                }
            },
        }
        self.assertEqual(
            [(t.podset_name, t.replicas) for t in iter_workflow_pod_templates(ray_svc)],
            [("head", 1), ("serve", 3)],
        )
        rs_pods, rs_reqs, _ = extract_workflow_pods_and_requests(ray_svc)
        self.assertEqual(rs_pods, 4)
        self.assertEqual(rs_reqs["cpu"], 8.0)

    def test_input_validation_holes_closed(self) -> None:
        from chamber.manifests import (
            parse_afs_resource_weights,
            parse_feature_gates_arg,
            resolve_wait_for_pods_ready_config,
        )
        from chamber.parsers import multiply_k8s_quantity_exact, parse_k8s_quantity
        from chamber.scenario import parse_interrupted_duration_override

        for bad_weights in ("cpu=nan", "memory=inf", "=1", {"cpu": float("nan")}, {"cpu": True}, {"": 1}):
            with self.subTest(bad_weights=bad_weights):
                with self.assertRaises(ValueError):
                    parse_afs_resource_weights(bad_weights)  # type: ignore[arg-type]

        for bad_fg in ("=true", {"": True}):
            with self.subTest(bad_fg=bad_fg):
                with self.assertRaises(ValueError):
                    parse_feature_gates_arg(bad_fg)  # type: ignore[arg-type]

        with self.assertRaises(ValueError):
            resolve_wait_for_pods_ready_config(raw_backoff_base=0, speedup=10.0)
        with self.assertRaises(ValueError):
            resolve_wait_for_pods_ready_config(raw_backoff_max=0, speedup=10.0)

        for bad_ov in (float("nan"), float("inf"), True, {"w1": True}, {"w1": float("nan")}, "=10s"):
            with self.subTest(bad_ov=bad_ov):
                with self.assertRaises(ValueError):
                    parse_interrupted_duration_override(bad_ov)  # type: ignore[arg-type]

        self.assertEqual(parse_k8s_quantity("inf", "cpu"), 0.0)
        self.assertEqual(parse_k8s_quantity("nan", "cpu"), 0.0)
        self.assertEqual(parse_k8s_quantity(float("inf"), "cpu"), 0.0)
        self.assertEqual(parse_k8s_quantity(True, "cpu"), 0.0)
        self.assertEqual(multiply_k8s_quantity_exact("2K", 3), "6000")

    def test_transform_jobset_manifests_preserves_multiple_crds(self) -> None:
        raw_docs = [
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "jobset-manager-config", "namespace": "jobset-system"},
                "data": {"controller_manager_config.yaml": "apiVersion: config.jobset.x-k8s.io/v1alpha1\nkind: Configuration\n"},
            },
            {
                "apiVersion": "apiextensions.k8s.io/v1",
                "kind": "CustomResourceDefinition",
                "metadata": {"name": "jobsets.jobset.x-k8s.io"},
                "spec": {"versions": [{"name": "v1alpha2", "schema": {"openAPIV3Schema": {"description": "d1"}}}]},
            },
            {
                "apiVersion": "apiextensions.k8s.io/v1",
                "kind": "CustomResourceDefinition",
                "metadata": {"name": "jobsettemplates.jobset.x-k8s.io"},
                "spec": {"versions": [{"name": "v1alpha2", "schema": {"openAPIV3Schema": {"description": "d2"}}}]},
            },
        ]
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            raw_path = root / "raw.yaml"
            raw_path.write_text(yaml.safe_dump_all(raw_docs, sort_keys=False), encoding="utf-8")
            out_cfg = root / "cfg.yaml"
            out_crds = root / "crds.json"
            out_boot = root / "boot.yaml"
            upstream_manifests.transform_jobset_manifests(
                raw_path,
                ca_bundle="__KWOK_CA_BUNDLE__",
                external_name="kwok-jobset",
                out_config_path=out_cfg,
                out_crds_path=out_crds,
                out_bootstrap_path=out_boot,
            )
            parsed = json.loads(out_crds.read_text(encoding="utf-8"))
            self.assertEqual(parsed["kind"], "List")
            self.assertEqual(
                [it["metadata"]["name"] for it in parsed["items"]],
                ["jobsets.jobset.x-k8s.io", "jobsettemplates.jobset.x-k8s.io"],
            )

    def test_pkill_pattern_avoids_non_portable_hyphen_escape(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-chamber-01", apiserver_port=16576)
        self.addCleanup(mgr.close)
        seen_cmds: list[list[str]] = []
        with patch(
            "chamber.k8s_client.subprocess.run",
            side_effect=lambda cmd, **_kw: (
                seen_cmds.append(list(cmd)) or subprocess.CompletedProcess(cmd, 1)
            ),
        ):
            mgr._pkill_chamber_port_forward("kwok-kube-apiserver", "16576:6443")
        self.assertEqual(len(seen_cmds), 1)
        pattern = seen_cmds[0][2]
        self.assertNotIn(r"\-", pattern)
        self.assertIn("kueue-optimizer-chamber-01", pattern)
        self.assertIn("kwok-kube-apiserver", pattern)


if __name__ == "__main__":
    unittest.main()
