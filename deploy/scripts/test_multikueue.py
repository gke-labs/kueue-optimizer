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

"""Unit tests for MultiKueue multi-chamber orchestration, demo CLI, and worker fleet statistics."""

from __future__ import annotations

import base64
from contextlib import contextmanager, redirect_stderr, redirect_stdout
import dataclasses
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import yaml


SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from chamber.constants import (  # noqa: E402
    CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS,
    DEFAULT_FLAVOR_NAME,
    MULTIKUEUE_CRDS,
    REQUIRED_KWOK_CRDS,
)
from chamber.k8s_client import ChamberK8sClientMixin, _redact_obj_for_logging  # noqa: E402
from chamber.lifecycle import ChamberManager, ClusterStatusSnapshot  # noqa: E402
from chamber.manifests import (  # noqa: E402
    MultiKueueConfigSettings,
    build_cluster_queue_manifest,
    build_kwok_node_manifest,
    build_multikueue_admission_check_manifest,
    build_multikueue_cluster_manifest,
    build_multikueue_config_manifest,
    build_multikueue_kubeconfig_secret_manifest,
    patch_kueue_integrations_frameworks_config,
    render_kueue_controller_config,
)
from chamber.multikueue import (  # noqa: E402
    MultiKueueFederation,
    _assign_free_registry_ports,
    _ensure_shared_kueue_build_tag,
    build_manager_chamber_manifests,
    build_multikueue_topology,
    build_worker_chamber_manifests,
    cleanup_chamber_kueue_resources_via_api,
    configure_multikueue_federation,
    create_multikueue_federation,
    managed_multikueue_chambers,
    query_multikueue_status,
    verify_multikueue_connectivity,
    wait_for_multikueue_ready,
)
from chamber.parsers import parse_k8s_quantity, parse_rfc3339_epoch  # noqa: E402
import metrics  # noqa: E402
from metrics.multikueue import (  # noqa: E402
    PROM_COUNTER_INSTANT_EXPR,
    PROM_RANGE_EXPR,
    ChamberMetricsPayload,
    MultiKueueMetricsBundle,
    WorkerTarget,
    _count_snapshot_workloads_by_cluster,
    _fetch_single_chamber_payload,
    _parse_in_window_grid_ts,
    _snap_ts_to_grid,
    _workload_cluster_target,
    aggregate_fleet_saturation,
    aggregate_multikueue_dispatch_and_load_balance,
    aggregate_worker_and_manager_latencies,
    aggregate_worker_evictions_and_reclaims,
    aggregate_worker_quota_utilization,
    build_worker_targets_from_args,
    compute_multikueue_report,
    print_multikueue_report,
    synthesize_multikueue_worker_snapshots,
)
from metrics.prometheus import PrometheusClient  # noqa: E402
import multikueue_demo  # noqa: E402
import multikueue_metrics_report  # noqa: E402


_SCRUBBED_ENV_KEYS: tuple[str, ...] = (
    "LOCAL_PROMETHEUS_PORT",
    "LOCAL_APISERVER_PORT",
    "LOCAL_REGISTRY_PORT",
    "KUBECONFIG_OUT",
    "PROMETHEUS_SCRAPE_INTERVAL",
    "FAIR_SHARING",
    "FAIR_SHARING_STRATEGIES",
    "AFS_USAGE_HALF_LIFE",
    "AFS_SAMPLING_INTERVAL",
    "AFS_RESOURCE_WEIGHTS",
    "NAMESPACE",
    "CLEANUP",
    "CLEANUP_WORKLOADS",
    "NO_CLEANUP",
    "DRY_RUN",
    "WATCH",
    "WATCH_TIMEOUT",
    "QUEUEING_MODE",
    "QUEUEING_STRATEGY",
    "MULTIKUEUE_NAMESPACE_PREFIX",
    "MANAGER_NAMESPACE",
    "WORKER_NAMESPACES",
    "WORKER_CLUSTER_NAMES",
    "WORKER_COUNT",
    "NODE_COUNT",
    "NODE_CPU",
    "NODE_MEMORY_GB",
    "NODE_PODS",
    "JOBSET_COUNT",
    "WORKLOAD_NAMESPACE",
    "RESOURCE_FLAVOR_NAME",
    "CLUSTER_QUEUE_NAME",
    "LOCAL_QUEUE_NAME",
    "ADMISSION_CHECK_NAME",
    "MULTIKUEUE_CONFIG_NAME",
    "MIN_PODS",
    "MAX_PODS",
    "MIN_CPU",
    "MAX_CPU",
    "MIN_MEM_GB",
    "MAX_MEM_GB",
    "POD_EXECUTION_SECONDS",
    "PAUSE_IMAGE",
    "REGISTRY_MEMORY_LIMIT",
    "KUEUE_IMAGE",
    "MANAGER_KUEUE_IMAGE",
    "WORKER_KUEUE_IMAGE",
    "KUEUE_BUILD_DIR",
    "KUEUE_FEATURE_GATES",
)


class _ScrubbedEnvTestCase(unittest.TestCase):
    """Base TestCase that isolates tests from host chamber/demo environment variables."""

    def setUp(self) -> None:
        super().setUp()
        env_patch = patch.dict(os.environ, clear=False)
        env_patch.start()
        self.addCleanup(env_patch.stop)
        for key in _SCRUBBED_ENV_KEYS:
            os.environ.pop(key, None)


class MultiKueueManifestsAndClientTests(_ScrubbedEnvTestCase):
    def test_resource_ssa_path_handles_secrets_and_multikueue_crds(self) -> None:
        sec_path = ChamberK8sClientMixin._resource_ssa_path(
            {
                "apiVersion": "v1",
                "kind": "Secret",
                "metadata": {"name": "worker-1-kc", "namespace": "kueue-system"},
            }
        )
        self.assertEqual(
            sec_path,
            "/api/v1/namespaces/kueue-system/secrets/worker-1-kc?fieldManager=kueue-optimizer-runner&force=true",
        )

        for kind, plural in (
            ("AdmissionCheck", "admissionchecks"),
            ("MultiKueueConfig", "multikueueconfigs"),
            ("MultiKueueCluster", "multikueueclusters"),
        ):
            path = ChamberK8sClientMixin._resource_ssa_path(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": kind,
                    "metadata": {"name": "mk-item", "namespace": "ignored-if-cluster-scoped"},
                }
            )
            self.assertEqual(
                path,
                f"/apis/kueue.x-k8s.io/v1beta2/{plural}/mk-item?fieldManager=kueue-optimizer-runner&force=true",
            )

    def test_build_cluster_queue_manifest_backward_compatible_and_supports_admission_checks(self) -> None:
        base_cq = build_cluster_queue_manifest(
            name="cq",
            flavor_name=DEFAULT_FLAVOR_NAME,
            resources=[{"name": "cpu", "nominalQuota": "32"}],
        )
        self.assertNotIn("admissionChecksStrategy", base_cq["spec"])

        mk_cq = build_cluster_queue_manifest(
            name="cq",
            flavor_name=DEFAULT_FLAVOR_NAME,
            resources=[{"name": "cpu", "nominalQuota": "96"}],
            admission_checks=["multikueue-ac"],
        )
        self.assertEqual(
            mk_cq["spec"]["admissionChecksStrategy"],
            {"admissionChecks": [{"name": "multikueue-ac"}]},
        )

    def test_multikueue_secret_and_crd_builders(self) -> None:
        kc_yaml = "apiVersion: v1\nkind: Config\nclusters: []\n"
        sec = build_multikueue_kubeconfig_secret_manifest("w1-kc", kc_yaml)
        self.assertEqual(sec["kind"], "Secret")
        self.assertEqual(sec["metadata"]["namespace"], "kueue-system")
        self.assertEqual(
            base64.b64decode(sec["data"]["kubeconfig"]).decode("utf-8"),
            kc_yaml,
        )

        mc = build_multikueue_cluster_manifest("worker-01", "w1-kc")
        self.assertEqual(
            mc["spec"]["clusterSource"]["kubeConfig"],
            {"locationType": "Secret", "location": "w1-kc"},
        )
        cfg = build_multikueue_config_manifest("mk-cfg", ["worker-01", "worker-02"])
        self.assertEqual(cfg["spec"]["clusters"], ["worker-01", "worker-02"])
        ac = build_multikueue_admission_check_manifest("mk-ac", "mk-cfg")
        self.assertEqual(ac["spec"]["controllerName"], "kueue.x-k8s.io/multikueue")
        self.assertEqual(ac["spec"]["parameters"]["name"], "mk-cfg")

    def test_patch_integrations_frameworks_removes_uninstalled_crds_for_multikueue(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            cfg_dir = base / "config"
            cfg_dir.mkdir(parents=True)
            cfg = cfg_dir / "controller_manager_config.yaml"
            cfg.write_text(
                "apiVersion: config.kueue.x-k8s.io/v1beta2\n"
                "kind: Configuration\n"
                "integrations:\n"
                "  frameworks:\n"
                "  - batch/job\n"
                "  - trainer.kubeflow.org/trainjob\n"
                "  - jobset.x-k8s.io/jobset\n"
                "namespace: kueue-system\n",
                encoding="utf-8",
            )
            patch_kueue_integrations_frameworks_config(base, CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS)
            text = cfg.read_text(encoding="utf-8")
            self.assertNotIn("trainer.kubeflow.org/trainjob", text)
            self.assertIn("jobset.x-k8s.io/jobset", text)
            self.assertIn("batch/job", text)

    def test_secret_redaction_in_k8s_api_and_kubectl_errors(self) -> None:
        secret_value = "c3VwZXItc2VjcmV0LWt1YmVjb25maWc="
        secret_doc = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": "w1-kc", "namespace": "kueue-system"},
            "data": {"kubeconfig": secret_value},
            "stringData": {"token": "plain-secret-token"},
        }
        redacted_dict = _redact_obj_for_logging(secret_doc)
        self.assertEqual(redacted_dict["data"], {"kubeconfig": "<REDACTED>"})
        self.assertEqual(redacted_dict["stringData"], {"token": "<REDACTED>"})
        # Original input is not mutated.
        self.assertEqual(secret_doc["data"]["kubeconfig"], secret_value)

        # Unparseable text on a Secret path must still be redacted.
        self.assertEqual(
            _redact_obj_for_logging(
                "not: valid: [yaml",
                path="/api/v1/namespaces/kueue-system/secrets/w1-kc",
            ),
            "<REDACTED Secret payload>",
        )

        # Error formatting on SSA PATCH & transport failures must redact both request and server Secret payloads.
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-sec-redact", apiserver_port=16480)
        self.addCleanup(mgr.close)
        server_secret = json.dumps(
            {
                "apiVersion": "v1",
                "kind": "Secret",
                "metadata": {"name": "w1-kc", "namespace": "kueue-system"},
                "data": {"kubeconfig": "c2VydmVyLXNlY3JldA=="},
            }
        ).encode("utf-8")
        with patch.object(mgr, "api_request", return_value=(200, server_secret)):
            err_msg = mgr._format_k8s_api_error(
                "SSA PATCH",
                "/api/v1/namespaces/kueue-system/secrets/w1-kc?fieldManager=test&force=true",
                422,
                b'{"kind":"Status","reason":"Invalid","message":"bad secret"}',
                obj=secret_doc,
            )
        self.assertIn("<REDACTED>", err_msg)
        self.assertNotIn(secret_value, err_msg)
        self.assertNotIn("plain-secret-token", err_msg)
        self.assertNotIn("c2VydmVyLXNlY3JldA==", err_msg)

        # Transport exception in api_request with Secret bytes body also redacts Secret values.
        with patch.object(mgr, "_get_ssl_ctx", side_effect=OSError("connection refused")):
            with self.assertRaises(RuntimeError) as ctx:
                mgr.api_request(
                    "PATCH",
                    "/api/v1/namespaces/kueue-system/secrets/w1-kc",
                    body=json.dumps(secret_doc).encode("utf-8"),
                    max_attempts=1,
                    allow_reconnect=False,
                )
        self.assertIn("<REDACTED>", str(ctx.exception))
        self.assertNotIn(secret_value, str(ctx.exception))

        # Mutating kubectl failure with Secret YAML input redacts secret data on stderr.
        secret_yaml = yaml.safe_dump(secret_doc, sort_keys=False)
        fake_proc = subprocess.CompletedProcess(
            ["kubectl", "apply", "-f", "-"],
            returncode=1,
            stdout="",
            stderr="error: invalid secret\n",
        )
        err_buf = io.StringIO()
        with (
            patch("chamber.k8s_client.subprocess.run", return_value=fake_proc),
            redirect_stderr(err_buf),
            self.assertRaises(subprocess.CalledProcessError),
        ):
            ChamberK8sClientMixin._run_kubectl(["kubectl", "apply", "-f", "-"], input_text=secret_yaml, check=True)
        self.assertIn("<REDACTED>", err_buf.getvalue())
        self.assertNotIn(secret_value, err_buf.getvalue())

    def test_sync_kwok_nodes_strips_immutable_pod_cidr_only_on_existing_nodes(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-node-cidr", apiserver_port=16481)
        self.addCleanup(mgr.close)

        existing_node = {
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": "kwok-node-0", "labels": {"type": "kwok"}},
            "spec": {"podCIDR": "10.244.0.0/24", "podCIDRs": ["10.244.0.0/24"]},
            "status": {
                "allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"},
                "conditions": [{"type": "Ready", "status": "True"}],
            },
        }
        desired_existing = build_kwok_node_manifest("kwok-node-0", 0, cpu=4, mem_gi=16, use_legacy_cidr=False)
        desired_new = build_kwok_node_manifest("kwok-node-1", 1, cpu=4, mem_gi=16, use_legacy_cidr=False)
        applied_docs: list[dict] = []

        get_calls = 0

        def _fake_api(method: str, path: str, **_kwargs):
            nonlocal get_calls
            if method == "GET" and path == "/api/v1/nodes":
                get_calls += 1
                if get_calls == 1:
                    return 200, json.dumps({"items": [existing_node]}).encode("utf-8")
                ready_new = {
                    **desired_new,
                    "status": {
                        "allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"},
                        "conditions": [{"type": "Ready", "status": "True"}],
                    },
                }
                return 200, json.dumps({"items": [existing_node, ready_new]}).encode("utf-8")
            return 200, b"{}"

        with (
            patch.object(mgr, "api_request", side_effect=_fake_api),
            patch.object(mgr, "apply_manifests_parallel", side_effect=lambda docs, **_kw: applied_docs.extend(docs)),
        ):
            mgr.sync_kwok_nodes([desired_existing, desired_new], remove_stale=False)

        by_name = {d["metadata"]["name"]: d for d in applied_docs}
        # Existing node preserves its live immutable podCIDR/podCIDRs so SSA never clears owned podCIDRs.
        self.assertEqual(by_name["kwok-node-0"]["spec"]["podCIDR"], existing_node["spec"]["podCIDR"])
        self.assertEqual(by_name["kwok-node-0"]["spec"]["podCIDRs"], existing_node["spec"]["podCIDRs"])
        # Brand-new node retains its podCIDR/podCIDRs.
        self.assertEqual(by_name["kwok-node-1"]["spec"]["podCIDR"], desired_new["spec"]["podCIDR"])
        self.assertEqual(by_name["kwok-node-1"]["spec"]["podCIDRs"], desired_new["spec"]["podCIDRs"])

    def test_render_kueue_controller_config_preserves_siblings_multidoc_and_special_values(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            cfg_dir = base / "config"
            cfg_dir.mkdir(parents=True)
            cfg_path = cfg_dir / "controller_manager_config.yaml"
            cfg_path.write_text(
                "apiVersion: config.kueue.x-k8s.io/v1beta2\n"
                "kind: Configuration\n"
                "integrations:\n"
                "  frameworks:\n"
                "  - batch/job\n"
                "  podOptions:\n"
                "    namespaceSelector:\n"
                "      matchLabels:\n"
                "        managed: 'true'\n"
                "internalCertManagement:\n"
                "  enable: false\n"
                "---\n"
                "apiVersion: v1\n"
                "kind: ConfigMap\n"
                "metadata:\n"
                "  name: extra-doc\n"
                "data: {}\n",
                encoding="utf-8",
            )
            mk_cfg = MultiKueueConfigSettings(
                configured=True,
                origin=r"mk\origin\1",
                effective_gc_interval_sec=5.0,
                effective_worker_lost_timeout_sec=15.0,
                dispatcher_name="kueue.x-k8s.io/multikueue-incremental-dispatcher",
                incremental_dispatcher_config={"stepSize": 2},
            )
            rendered, _fg = render_kueue_controller_config(
                base,
                enable_fair_sharing=True,
                mk_cfg=mk_cfg,
                resources_block={"excludeResourcePrefixes": [r"vendor\prefix/"]},
                integrations_frameworks=("batch/job", "jobset.x-k8s.io/jobset"),
            )
            assert rendered is not None
            docs = list(yaml.safe_load_all(rendered))
            self.assertEqual(len(docs), 2)
            cfg_doc, extra_doc = docs
            # Sibling integrations.podOptions preserved when frameworks are updated.
            self.assertEqual(cfg_doc["integrations"]["frameworks"], ["batch/job", "jobset.x-k8s.io/jobset"])
            self.assertEqual(
                cfg_doc["integrations"]["podOptions"],
                {"namespaceSelector": {"matchLabels": {"managed": "true"}}},
            )
            # Backslashes and incrementalDispatcherConfig survive structured YAML rendering intact.
            self.assertEqual(cfg_doc["multiKueue"]["origin"], r"mk\origin\1")
            self.assertEqual(cfg_doc["multiKueue"]["incrementalDispatcherConfig"], {"stepSize": 2})
            self.assertEqual(cfg_doc["resources"], {"excludeResourcePrefixes": [r"vendor\prefix/"]})
            # internalCertManagement stays last in the Configuration mapping.
            self.assertEqual(list(cfg_doc.keys())[-1], "internalCertManagement")
            # Second YAML document and empty `{}` mapping preserved.
            self.assertEqual(extra_doc["metadata"]["name"], "extra-doc")
            self.assertEqual(extra_doc["data"], {})

    def test_ensure_prometheus_and_registry_connection_reject_foreign_listener_and_timeout(self) -> None:
        mgr = ChamberManager(
            chamber_namespace="kueue-optimizer-pf-guard",
            apiserver_port=16482,
            prometheus_port=19182,
            registry_port=30582,
        )
        self.addCleanup(mgr.close)

        # Foreign localhost listener on Prometheus port must be rejected without spawning port-forward.
        with (
            patch.object(mgr, "_pkill_chamber_port_forward"),
            patch("chamber.lifecycle._wait_localhost_port_free", return_value=False),
            patch("chamber.lifecycle.subprocess.Popen") as m_popen,
        ):
            with self.assertRaisesRegex(RuntimeError, "already in use by another process/chamber"):
                mgr.ensure_prometheus_connection(timeout_sec=1.0)
            m_popen.assert_not_called()

        # Timeout on Prometheus port-forward raises RuntimeError and terminates the spawned process.
        dead_prom_proc = MagicMock()
        dead_prom_proc.poll.return_value = None
        mono_vals = iter([0.0, 0.5, 2.0])
        with (
            patch.object(mgr, "_pkill_chamber_port_forward"),
            patch("chamber.lifecycle._wait_localhost_port_free", return_value=True),
            patch("chamber.lifecycle.subprocess.Popen", return_value=dead_prom_proc),
            patch("chamber.lifecycle.urllib.request.build_opener") as m_opener,
            patch("chamber.lifecycle.time.monotonic", side_effect=lambda: next(mono_vals, 5.0)),
            patch("chamber.lifecycle.time.sleep"),
        ):
            m_opener.return_value.open.side_effect = OSError("refused")
            with self.assertRaisesRegex(RuntimeError, "Timed out waiting to connect to Prometheus"):
                mgr.ensure_prometheus_connection(timeout_sec=1.0)
        dead_prom_proc.terminate.assert_called_once()
        self.assertIsNone(mgr._prom_pf_proc)

        # Foreign localhost listener on registry port must be rejected without spawning port-forward.
        mgr._registry_port_resolved = True
        with (
            patch.object(mgr, "_pkill_chamber_port_forward"),
            patch("chamber.registry._wait_localhost_port_free", return_value=False),
            patch("chamber.registry.subprocess.Popen") as m_reg_popen,
        ):
            with self.assertRaisesRegex(RuntimeError, "already in use by another process/chamber"):
                mgr.ensure_registry_connection(timeout_sec=1.0)
            m_reg_popen.assert_not_called()

        # Timeout on registry port-forward raises RuntimeError and terminates the spawned process.
        dead_reg_proc = MagicMock()
        dead_reg_proc.poll.return_value = None
        reg_mono = iter([0.0, 0.5, 2.0])
        with (
            patch.object(mgr, "_pkill_chamber_port_forward"),
            patch("chamber.registry._wait_localhost_port_free", return_value=True),
            patch("chamber.registry.subprocess.Popen", return_value=dead_reg_proc),
            patch.object(mgr, "_probe_registry_ready", return_value=False),
            patch("chamber.registry.time.monotonic", side_effect=lambda: next(reg_mono, 5.0)),
            patch("chamber.registry.time.sleep"),
        ):
            with self.assertRaisesRegex(RuntimeError, "Timed out waiting to connect to per-chamber registry"):
                mgr.ensure_registry_connection(timeout_sec=1.0)
        dead_reg_proc.terminate.assert_called_once()
        self.assertIsNone(mgr._registry_pf_proc)


class MultiKueueTopologyAndLifecycleTests(_ScrubbedEnvTestCase):
    def test_topology_and_manifests_default_three_workers(self) -> None:
        topo = build_multikueue_topology()
        self.assertEqual(topo.manager_namespace, "kueue-optimizer-mk-mgr")
        self.assertEqual(topo.worker_count, 3)
        self.assertEqual(topo.total_cpu, 96)
        self.assertEqual(topo.total_memory_gb, 384)
        self.assertEqual(topo.min_worker_cpu, 32)
        self.assertEqual([w.apiserver_port for w in topo.workers], [16444, 16445, 16446])
        self.assertEqual([w.prometheus_port for w in topo.workers], [19091, 19092, 19093])
        self.assertEqual([w.registry_port for w in topo.workers], [30501, 30502, 30503])

        mgr_mk, mgr_q = build_manager_chamber_manifests(
            topo,
            worker_kubeconfigs={
                w.cluster_name: f"server: https://kwok-kube-apiserver.{w.chamber_namespace}.svc:6443\n"
                for w in topo.workers
            },
        )
        self.assertEqual(len([d for d in mgr_mk if d["kind"] == "Secret"]), 3)
        self.assertEqual(len([d for d in mgr_mk if d["kind"] == "MultiKueueCluster"]), 3)
        mgr_cq = next(d for d in mgr_q if d["kind"] == "ClusterQueue")
        self.assertEqual(
            mgr_cq["spec"]["resourceGroups"][0]["flavors"][0]["resources"][0]["nominalQuota"],
            "96",
        )
        self.assertEqual(
            mgr_cq["spec"]["admissionChecksStrategy"],
            {"admissionChecks": [{"name": topo.admission_check_name}]},
        )

        w_nodes, w_q = build_worker_chamber_manifests(topo, topo.workers[0])
        self.assertEqual(len(w_nodes), 8)
        self.assertEqual(w_nodes[0]["status"]["allocatable"]["cpu"], "4")
        w_cq = next(d for d in w_q if d["kind"] == "ClusterQueue")
        self.assertEqual(
            w_cq["spec"]["resourceGroups"][0]["flavors"][0]["resources"][0]["nominalQuota"],
            "32",
        )
        self.assertNotIn("admissionChecksStrategy", w_cq["spec"])
        w_lq = next(d for d in w_q if d["kind"] == "LocalQueue")
        mgr_lq = next(d for d in mgr_q if d["kind"] == "LocalQueue")
        self.assertEqual(w_lq["metadata"], mgr_lq["metadata"])

    def test_topology_validation_errors(self) -> None:
        with self.assertRaises(ValueError):
            build_multikueue_topology(worker_count=0)
        with self.assertRaises(ValueError):
            build_multikueue_topology(
                worker_count=2,
                worker_namespaces=["ns-a", "ns-a"],
            )
        with self.assertRaises(ValueError):
            build_multikueue_topology(
                worker_count=2,
                manager_namespace="same-ns",
                worker_namespaces=["same-ns", "other-ns"],
            )
        with self.assertRaises(ValueError):
            build_multikueue_topology(worker_count=3, base_registry_port=32766)
        for reserved in ("management", "manager"):
            with self.assertRaisesRegex(ValueError, "reserved for the management cluster"):
                build_multikueue_topology(worker_count=2, worker_cluster_names=["worker-a", reserved])

    def test_create_federation_applies_per_chamber_overrides_and_rejects_unknown_keys(self) -> None:
        topo = build_multikueue_topology(worker_count=2)
        with patch.dict(os.environ, {"KUBECONFIG_OUT": "/tmp/custom-mk.kubeconfig"}):
            fed = create_multikueue_federation(
                topo,
                enable_fair_sharing=True,
                kueue_build_dir="/tmp/fake-kueue-src",
                manager_kueue_image="custom/mgr-kueue:v1",
                manager_chamber_kwargs={"enable_fair_sharing": False, "manage_jobs_without_queue_name": True},
                worker_chamber_kwargs={"worker-02": {"kueue_feature_gates": {"TopologyAwareScheduling": True}}},
            )
        try:
            self.assertFalse(fed.manager.enable_fair_sharing)
            self.assertTrue(fed.manager.manage_jobs_without_queue_name)
            self.assertEqual(fed.manager.kueue_image, "custom/mgr-kueue:v1")
            self.assertIsNone(fed.manager.kueue_build_dir)
            self.assertEqual(fed.manager.kueue_integrations_frameworks, CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS)
            self.assertTrue(fed.workers["worker-01"].enable_fair_sharing)
            self.assertEqual(fed.workers["worker-01"].kueue_build_dir, Path("/tmp/fake-kueue-src").resolve())
            self.assertIsNone(fed.workers["worker-01"].kueue_image)
            self.assertEqual(fed.workers["worker-01"].kueue_feature_gates, {})
            self.assertEqual(fed.workers["worker-01"].kueue_integrations_frameworks, CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS)
            self.assertEqual(fed.workers["worker-02"].kueue_feature_gates, {"TopologyAwareScheduling": True})
            self.assertEqual(
                fed.workers["worker-02"].kueue_integrations_frameworks, CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS
            )
            # KUBECONFIG_OUT is scoped per-chamber so manager and workers never collide on the same file.
            self.assertEqual(
                fed.manager.kubeconfig_path,
                Path(f"/tmp/custom-mk-{topo.manager_namespace}.kubeconfig"),
            )
            self.assertEqual(
                fed.workers["worker-01"].kubeconfig_path,
                Path(f"/tmp/custom-mk-{topo.workers[0].chamber_namespace}.kubeconfig"),
            )
            self.assertEqual(
                fed.workers["worker-02"].kubeconfig_path,
                Path(f"/tmp/custom-mk-{topo.workers[1].chamber_namespace}.kubeconfig"),
            )
        finally:
            fed.close()
        # A misspelt ChamberManager kwarg fails loudly with TypeError; unknown worker cluster fails with ValueError.
        with self.assertRaises(TypeError):
            create_multikueue_federation(topo, manager_chamber_kwargs={"enable_fair_sharng": False})
        with self.assertRaisesRegex(ValueError, "Unknown worker cluster name"):
            create_multikueue_federation(topo, worker_chamber_kwargs={"ghost-worker": {"enable_fair_sharing": False}})

    def test_assign_free_registry_ports_avoids_collisions_non_registry_svcs_and_bool_guard(self) -> None:
        topo = build_multikueue_topology(worker_count=2)
        fed = create_multikueue_federation(topo)
        self.addCleanup(fed.close)

        svcs_payload = {
            "items": [
                # Non-registry service inside manager's own namespace holding 30500 must count as occupied, not own!
                {
                    "metadata": {"namespace": topo.manager_namespace, "name": "other-svc"},
                    "spec": {"ports": [{"nodePort": 30500}, {"nodePort": True}, {"nodePort": False}]},
                },
                # Existing kwok-registry in worker-01's own namespace must be reused.
                {
                    "metadata": {"namespace": topo.workers[0].chamber_namespace, "name": "kwok-registry"},
                    "spec": {"ports": [{"nodePort": 30555}]},
                },
                # Foreign chamber holding worker-02's default 30502.
                {
                    "metadata": {"namespace": "other-chamber", "name": "kwok-registry"},
                    "spec": {"ports": [{"nodePort": 30502}]},
                },
            ]
        }
        fake_proc = subprocess.CompletedProcess(
            ["kubectl", "get", "svc", "-A", "-o", "json"],
            returncode=0,
            stdout=json.dumps(svcs_payload),
            stderr="",
        )
        with patch.object(fed.manager, "host_kubectl", return_value=fake_proc):
            _assign_free_registry_ports(fed)

        self.assertEqual(fed.manager.registry_port, 30501)
        self.assertEqual(fed.workers["worker-01"].registry_port, 30555)
        self.assertEqual(fed.workers["worker-02"].registry_port, 30503)
        self.assertEqual(
            len({fed.manager.registry_port, fed.workers["worker-01"].registry_port, fed.workers["worker-02"].registry_port}),
            3,
        )
        self.assertTrue(all(m._registry_port_resolved for m in fed.all_managers))

        # Explicit registry port collision must fail loudly.
        topo_exp = build_multikueue_topology(worker_count=1, base_registry_port=30500)
        fed_exp = create_multikueue_federation(topo_exp)
        self.addCleanup(fed_exp.close)
        with (
            patch.object(fed_exp.manager, "host_kubectl", return_value=fake_proc),
            self.assertRaisesRegex(RuntimeError, "Requested registry NodePort 30500.*already in use"),
        ):
            _assign_free_registry_ports(fed_exp)

    def test_ensure_shared_kueue_build_tag_builds_once_and_preserves_build_dir(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            src_dir = Path(td) / "kueue"
            src_dir.mkdir()
            (src_dir / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")

            topo = build_multikueue_topology(worker_count=2)
            fed = create_multikueue_federation(topo, kueue_build_dir=src_dir)
            self.addCleanup(fed.close)

            with (
                patch("chamber.multikueue.ensure_docker_available"),
                patch("chamber.multikueue.subprocess.run") as m_run,
                redirect_stdout(io.StringIO()),
            ):
                _ensure_shared_kueue_build_tag(fed)

            m_run.assert_called_once()
            cmd = m_run.call_args.args[0]
            expected_tag = f"kueue-optimizer-multikueue-local:{topo.manager_namespace}"
            self.assertEqual(cmd[:4], ["docker", "build", "-t", expected_tag])
            self.assertIn("-f", cmd)
            for mgr in fed.all_managers:
                self.assertEqual(mgr.kueue_image, expected_tag)
                self.assertTrue(mgr._skip_kueue_build)
                # kueue_build_dir is preserved so source-tree feature-gate discovery still works.
                self.assertEqual(mgr.kueue_build_dir, src_dir.resolve())

            # Only 1 chamber using kueue_build_dir skips shared pre-build.
            fed_single = create_multikueue_federation(
                topo,
                worker_chamber_kwargs={"worker-01": {"kueue_build_dir": src_dir}},
            )
            self.addCleanup(fed_single.close)
            with patch("chamber.multikueue.subprocess.run") as m_run_single:
                _ensure_shared_kueue_build_tag(fed_single)
            m_run_single.assert_not_called()

    def test_query_multikueue_status_fast_fail_no_nominated_and_single_mgr_list(self) -> None:
        topo = build_multikueue_topology(worker_count=3)
        fed = create_multikueue_federation(topo)
        self.addCleanup(fed.close)

        mgr_wls = [
            # Confirmed dispatched & succeeded on worker-01
            {
                "metadata": {"name": "wl-ok", "namespace": "ai-lab"},
                "status": {
                    "clusterName": "worker-01",
                    "conditions": [{"type": "Finished", "status": "True", "reason": "Succeeded"}],
                },
            },
            # Confirmed dispatched on worker-01, but failed finish -> dispatched++, finished unchanged
            {
                "metadata": {"name": "wl-fail", "namespace": "ai-lab"},
                "status": {
                    "clusterName": "worker-01",
                    "conditions": [{"type": "Finished", "status": "True", "reason": "OwnerNotFound"}],
                },
            },
            # Speculative nominatedClusterNames[0] ONLY (no clusterName) -> must NOT count as dispatched
            {
                "metadata": {"name": "wl-nom-only", "namespace": "ai-lab"},
                "status": {"nominatedClusterNames": ["worker-02"], "conditions": []},
            },
        ]
        mgr_calls: list[dict] = []
        queried_ns: list[str] = []

        def _fake_query(chamber_mgr, **kwargs):
            queried_ns.append(chamber_mgr.chamber_namespace)
            if chamber_mgr is fed.manager:
                mgr_calls.append(kwargs)
                return ClusterStatusSnapshot(
                    workloads_admitted=1,
                    workloads_finished=2,
                    raw_workloads=mgr_wls,
                    reachable=True,
                )
            if chamber_mgr is fed.workers["worker-01"]:
                return ClusterStatusSnapshot(pods_running=4, reachable=True)
            if chamber_mgr is fed.workers["worker-02"]:
                # Fast-fail unreachable worker omitted from worker_statuses.
                return ClusterStatusSnapshot(reachable=False)
            raise AssertionError(f"Unexpected query to offline worker {chamber_mgr.chamber_namespace}")

        with patch("chamber.multikueue.query_cluster_status", side_effect=_fake_query):
            snap = query_multikueue_status(
                fed,
                include_kueue_workloads=False,
                offline_workers={"worker-03"},
                fast_fail=True,
            )

        # Manager queried exactly once with include_kueue_workloads=True (no duplicate Workload list).
        self.assertEqual(len(mgr_calls), 1)
        self.assertTrue(mgr_calls[0]["include_kueue_workloads"])
        self.assertTrue(mgr_calls[0]["fast_fail"])
        # Offline worker-03 was skipped, unreachable worker-02 is omitted from worker_statuses.
        self.assertNotIn(topo.workers[2].chamber_namespace, queried_ns)
        self.assertEqual(list(snap.worker_statuses.keys()), ["worker-01"])
        self.assertEqual(snap.worker_statuses["worker-01"].pods_running, 4)
        # Only confirmed status.clusterName counts; nominatedClusterNames[0] is ignored; failed finish excluded.
        self.assertEqual(snap.dispatched_by_worker, {"worker-01": 2, "worker-02": 0, "worker-03": 0})
        self.assertEqual(snap.finished_by_worker, {"worker-01": 1, "worker-02": 0, "worker-03": 0})

    def test_wait_for_multikueue_ready_zero_timeout_polls_once_and_tolerates_transient_error(self) -> None:
        topo = build_multikueue_topology(worker_count=1)
        fed = create_multikueue_federation(topo)
        self.addCleanup(fed.close)

        # timeout_sec <= 0 still polls once and succeeds if ready.
        with patch("chamber.multikueue.verify_multikueue_connectivity", return_value={"allReady": True}) as m_ver:
            res = wait_for_multikueue_ready(fed, timeout_sec=0.0)
        self.assertTrue(res["allReady"])
        self.assertEqual(m_ver.call_count, 1)

        with patch("chamber.multikueue.verify_multikueue_connectivity", return_value={"allReady": False}) as m_ver2:
            with self.assertRaisesRegex(RuntimeError, "Timed out waiting for MultiKueue federation connectivity"):
                wait_for_multikueue_ready(fed, timeout_sec=-1.0)
        self.assertEqual(m_ver2.call_count, 1)

        # Tolerates transient exception on first poll and succeeds on second poll.
        with (
            patch(
                "chamber.multikueue.verify_multikueue_connectivity",
                side_effect=[RuntimeError("transient apiserver blip"), {"allReady": True}],
            ) as m_ver3,
            patch("chamber.multikueue.time.sleep"),
        ):
            res_ok = wait_for_multikueue_ready(fed, timeout_sec=5.0)
        self.assertTrue(res_ok["allReady"])
        self.assertEqual(m_ver3.call_count, 2)

    def test_managed_multikueue_chambers_partial_failure_cleans_only_created(self) -> None:
        topo = build_multikueue_topology(worker_count=3)

        class _FakeChamber:
            def __init__(self, ns: str, *, created: bool, fail_deploy: bool = False) -> None:
                self.chamber_namespace = ns
                self.created_namespace_in_this_run = created
                self._fail = fail_deploy
                self.cleaned = False
                self.closed = False
                self.registry_port = 30500
                self.kueue_build_dir = None
                self.kueue_image = None

            def host_kubectl(self, args, check=False, timeout=20.0):
                class _Res:
                    returncode = 1
                    stdout = ""
                return _Res()

            def deploy_chamber(self, initial_nodes=None):
                if self._fail:
                    raise RuntimeError(f"boom deploying {self.chamber_namespace}")

            def cleanup_chamber(self):
                self.cleaned = True

            def close(self):
                self.closed = True

        mgr = _FakeChamber(topo.manager_namespace, created=True)
        w1 = _FakeChamber(topo.workers[0].chamber_namespace, created=True)
        w2 = _FakeChamber(topo.workers[1].chamber_namespace, created=False, fail_deploy=True)
        w3 = _FakeChamber(topo.workers[2].chamber_namespace, created=False)

        fed = MultiKueueFederation(
            topology=topo,
            manager=mgr,  # type: ignore[arg-type]
            workers={
                "worker-01": w1,  # type: ignore[dict-item]
                "worker-02": w2,  # type: ignore[dict-item]
                "worker-03": w3,  # type: ignore[dict-item]
            },
        )

        with redirect_stdout(io.StringIO()), self.assertRaisesRegex(RuntimeError, "boom deploying"):
            with managed_multikueue_chambers(fed, skip_deploy=False, should_cleanup=True):
                pass

        self.assertTrue(mgr.cleaned)
        self.assertTrue(w1.cleaned)
        self.assertFalse(w2.cleaned)
        self.assertFalse(w3.cleaned)
        self.assertTrue(w2.closed)
        self.assertTrue(w3.closed)

    def test_configure_federation_and_verify_connectivity(self) -> None:
        topo = build_multikueue_topology(worker_count=2)
        test_case = self

        class _FakeWireChamber:
            def __init__(self, ns: str, is_mgr: bool = False) -> None:
                self.chamber_namespace = ns
                self.is_mgr = is_mgr
                self.workload_namespace = topo.workload_namespace
                self.crds_waited = None
                self.stages_applied = False
                self.nodes_synced = 0
                self.queues_applied: list[str] = []
                self.docs_applied: list[tuple[str, str]] = []
                self.inactive_clusters: set[str] = set()
                self.fail_cluster_list = False
                tmp_pki = Path(tempfile.mkdtemp(prefix="mk-test-pki-"))
                test_case.addCleanup(shutil.rmtree, tmp_pki, True)
                self._tmp_pki = tmp_pki
                (self._tmp_pki / "external-kubeconfig").write_text(
                    f"apiVersion: v1\nkind: Config\nserver: https://kwok-kube-apiserver.{ns}.svc:6443\n",
                    encoding="utf-8",
                )

            def ensure_kwok_connection(self):
                return None

            def wait_for_crds(self, required_crds=REQUIRED_KWOK_CRDS, timeout_sec=120.0):
                self.crds_waited = tuple(required_crds)

            def apply_kwok_stages(self):
                self.stages_applied = True

            def clear_workload_namespace(self, delete_sample_cq=True):
                return None

            def sync_kwok_nodes(self, nodes, remove_stale=True):
                self.nodes_synced = len(nodes)

            def apply_and_wait_queues(self, docs, timeout_sec=60.0):
                self.queues_applied.extend(d["kind"] for d in docs)

            def ensure_pki(self, prefer_cluster=True):
                return self._tmp_pki

            def apply_manifests_parallel(self, docs, max_workers=8):
                for d in docs:
                    self.docs_applied.append((d["kind"], d["metadata"]["name"]))

            list_items = ChamberK8sClientMixin.list_items

            def api_request(self, method, path):
                def _status(active: bool) -> dict:
                    cond = {"type": "Active", "status": "True" if active else "False", "reason": "Active"}
                    return {"conditions": [{**cond, "message": "Connected" if active else "unreachable"}]}

                api = "/apis/kueue.x-k8s.io/v1beta2"
                if path == f"{api}/multikueueclusters":
                    if self.fail_cluster_list:
                        return 503, b""
                    items = [
                        {"metadata": {"name": w.cluster_name}, "status": _status(w.cluster_name not in self.inactive_clusters)}
                        for w in topo.workers
                    ]
                    return 200, json.dumps({"items": items}).encode("utf-8")
                # Only the exact objects named by the topology exist; any other path is a 404.
                if path in (
                    f"{api}/admissionchecks/{topo.admission_check_name}",
                    f"{api}/clusterqueues/{topo.cluster_queue_name}",
                    f"{api}/namespaces/{topo.workload_namespace}/localqueues/{topo.local_queue_name}",
                ):
                    return 200, json.dumps({"status": _status(True)}).encode("utf-8")
                return 404, b"{}"

        mgr = _FakeWireChamber(topo.manager_namespace, is_mgr=True)
        w1 = _FakeWireChamber(topo.workers[0].chamber_namespace)
        w2 = _FakeWireChamber(topo.workers[1].chamber_namespace)
        fed = MultiKueueFederation(
            topology=topo,
            manager=mgr,  # type: ignore[arg-type]
            workers={"worker-01": w1, "worker-02": w2},  # type: ignore[dict-item]
        )
        with redirect_stdout(io.StringIO()):
            status = configure_multikueue_federation(fed)
        self.assertTrue(status["allReady"])
        self.assertEqual(mgr.crds_waited, REQUIRED_KWOK_CRDS + MULTIKUEUE_CRDS)
        self.assertEqual(w1.crds_waited, REQUIRED_KWOK_CRDS)
        self.assertEqual(w1.nodes_synced, 8)
        self.assertEqual(w2.nodes_synced, 8)
        self.assertIn(("MultiKueueCluster", "worker-01"), mgr.docs_applied)
        self.assertIn(("MultiKueueCluster", "worker-02"), mgr.docs_applied)
        self.assertIn(("AdmissionCheck", topo.admission_check_name), mgr.docs_applied)
        self.assertIn("ClusterQueue", mgr.queues_applied)
        self.assertIn("LocalQueue", mgr.queues_applied)
        self.assertTrue(verify_multikueue_connectivity(fed)["allReady"])

        # Negative cases: an inactive cluster, a failed list request, and a missing queue object.
        mgr.inactive_clusters = {"worker-02"}
        diag = verify_multikueue_connectivity(fed)
        self.assertFalse(diag["allReady"])
        self.assertEqual(
            {c: info["active"] for c, info in diag["clusters"].items()}, {"worker-01": True, "worker-02": False}
        )
        mgr.inactive_clusters = set()
        mgr.fail_cluster_list = True
        diag = verify_multikueue_connectivity(fed)
        self.assertFalse(diag["allReady"])
        self.assertEqual(diag["clusters"]["worker-01"]["detail"], "MultiKueueCluster list failed")
        mgr.fail_cluster_list = False
        other_topo = dataclasses.replace(topo, cluster_queue_name="no-such-cq")
        diag = verify_multikueue_connectivity(MultiKueueFederation(topology=other_topo, manager=mgr, workers={}))
        self.assertEqual(diag["clusterQueue"], {"name": "no-such-cq", "active": False, "detail": "GET HTTP 404"})
        self.assertFalse(diag["allReady"])

    def test_cleanup_chamber_kueue_resources_via_api_wave_order_and_prereqs(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-clean-waves", apiserver_port=16482)
        self.addCleanup(mgr.close)
        deleted_paths: list[str] = []

        def _fake_list(path: str):
            if path == "/api/v1/namespaces":
                return [
                    {"metadata": {"name": "stale-pod-ns"}},
                    {"metadata": {"name": "kube-system"}},
                ]
            if path == "/apis/kueue.x-k8s.io/v1beta2/resourceflavors":
                return [] if any("/resourceflavors/default-flavor" in p for p in deleted_paths) else [{"metadata": {"name": "default-flavor"}}]
            if path == "/apis/kueue.x-k8s.io/v1beta2/topologies":
                return [{"metadata": {"name": "tas-topo"}}]
            if path == "/apis/kueue.x-k8s.io/v1beta2/cohorts":
                return [{"metadata": {"name": "team-cohort"}}]
            if path == "/apis/kueue.x-k8s.io/v1beta2/workloadpriorityclasses":
                return [{"metadata": {"name": "wpc-high"}}]
            if path == "/apis/node.k8s.io/v1/runtimeclasses":
                return [{"metadata": {"name": "kwok-rc"}}]
            if path == "/apis/scheduling.k8s.io/v1/priorityclasses":
                return [{"metadata": {"name": "system-node-critical"}}, {"metadata": {"name": "custom-high"}}]
            if path == "/api/v1/namespaces/kueue-system/secrets":
                return [
                    {"metadata": {"name": "multikueue-stale-kubeconfig"}},
                    {"metadata": {"name": "unrelated-secret"}},
                ]
            return []

        with (
            patch.object(mgr, "list_items", side_effect=_fake_list),
            patch.object(mgr, "api_delete", side_effect=lambda p, **_kw: deleted_paths.append(p)),
            patch("chamber.multikueue.time.sleep"),
        ):
            cleanup_chamber_kueue_resources_via_api(
                mgr,
                workload_namespace="ai-lab",
                is_manager=True,
                delete_all_queues=True,
                wait_timeout_sec=5.0,
            )

        idx_deploy = deleted_paths.index("/apis/apps/v1/namespaces/stale-pod-ns/deployments")
        idx_rs = deleted_paths.index("/apis/apps/v1/namespaces/stale-pod-ns/replicasets")
        idx_pods = deleted_paths.index("/api/v1/namespaces/stale-pod-ns/pods")
        self.assertLess(idx_deploy, idx_rs)
        self.assertLess(idx_rs, idx_pods)
        self.assertIn("/apis/kueue.x-k8s.io/v1beta2/topologies/tas-topo", deleted_paths)
        self.assertIn("/apis/kueue.x-k8s.io/v1beta2/cohorts/team-cohort", deleted_paths)
        self.assertIn("/apis/kueue.x-k8s.io/v1beta2/workloadpriorityclasses/wpc-high", deleted_paths)
        self.assertIn("/apis/node.k8s.io/v1/runtimeclasses/kwok-rc", deleted_paths)
        self.assertIn("/apis/scheduling.k8s.io/v1/priorityclasses/custom-high", deleted_paths)
        self.assertNotIn("/apis/scheduling.k8s.io/v1/priorityclasses/system-node-critical", deleted_paths)
        self.assertIn("/api/v1/namespaces/kueue-system/secrets/multikueue-stale-kubeconfig", deleted_paths)
        self.assertNotIn("/api/v1/namespaces/kueue-system/secrets/unrelated-secret", deleted_paths)
        self.assertFalse(any("kube-system" in p for p in deleted_paths))

    def test_cleanup_chambers_closes_all_managers_on_keyboard_interrupt(self) -> None:
        topo = build_multikueue_topology(worker_count=2)
        fed = create_multikueue_federation(topo)
        fed.manager._created_namespace_in_this_run = True
        fed.workers["worker-01"]._created_namespace_in_this_run = False
        fed.workers["worker-02"]._created_namespace_in_this_run = True

        closed: list[str] = []
        for m in fed.all_managers:
            m.close = MagicMock(side_effect=lambda ns=m.chamber_namespace: closed.append(ns))

        with (
            patch.object(fed.manager, "cleanup_chamber", side_effect=KeyboardInterrupt("sigint")),
            patch.object(fed.workers["worker-02"], "cleanup_chamber"),
        ):
            with self.assertRaises(KeyboardInterrupt):
                fed.cleanup_chambers(only_created=True)

        self.assertEqual(set(closed), {m.chamber_namespace for m in fed.all_managers})

    def test_managed_multikueue_chambers_tears_down_chambers_before_docker_rmi(self) -> None:
        topo = build_multikueue_topology(worker_count=1)
        events: list[str] = []

        def _fake_subprocess(cmd, **_kw):
            if cmd[:2] == ["docker", "build"]:
                events.append("docker_build")
                return MagicMock(returncode=0, stdout="", stderr="")
            if cmd[:2] == ["docker", "rmi"]:
                events.append("docker_rmi")
                raise KeyboardInterrupt("interrupted during docker rmi")
            return MagicMock(returncode=0, stdout="", stderr="")

        with tempfile.TemporaryDirectory() as tmpdir:
            fed = create_multikueue_federation(topo, kueue_build_dir=Path(tmpdir))
            self.addCleanup(fed.close)
            with (
                patch("chamber.multikueue.ensure_docker_available"),
                patch("chamber.multikueue.ChamberManager._ensure_namespace_safe_for_apply"),
                patch("chamber.multikueue._assign_free_registry_ports"),
                patch("chamber.multikueue.subprocess.run", side_effect=_fake_subprocess),
                patch("chamber.multikueue.ChamberManager.deploy_chamber"),
                patch.object(
                    fed,
                    "cleanup_chambers",
                    side_effect=lambda **_kw: events.append("cleanup_chambers") or [],
                ),
            ):
                with self.assertRaises(KeyboardInterrupt):
                    with managed_multikueue_chambers(
                        fed,
                        skip_deploy=False,
                        should_cleanup=True,
                    ):
                        pass

        self.assertEqual(events, ["docker_build", "cleanup_chambers", "docker_rmi"])

    def test_demo_cleanup_closes_federation_and_uses_termination_handlers(self) -> None:
        closed = False
        handler_entered = False

        @contextmanager
        def _fake_handlers():
            nonlocal handler_entered
            handler_entered = True
            yield {}

        class _FakeFed:
            def cleanup_chambers(self, **_kw) -> list[str]:
                return ["boom"]

            def close(self) -> None:
                nonlocal closed
                closed = True

        with (
            patch("multikueue_demo.termination_signal_handlers", side_effect=_fake_handlers, create=True),
            patch("multikueue_demo.create_multikueue_federation", return_value=_FakeFed()),
        ):
            with self.assertRaises(RuntimeError):
                multikueue_demo.main(["--cleanup", "--workers", "1"])

        self.assertTrue(handler_entered)
        self.assertTrue(closed)


class MultiKueueDemoTests(_ScrubbedEnvTestCase):
    def _assert_jobsets_fit_single_wave_bin_packing(self, topo, jobsets: list[dict]) -> None:
        for js in jobsets:
            rj = js["spec"]["replicatedJobs"][0]["template"]["spec"]
            pods = int(rj["parallelism"])
            res = rj["template"]["spec"]["containers"][0]["resources"]["requests"]
            cpu = int(round(parse_k8s_quantity(res["cpu"], "cpu")))
            mem = int(round(parse_k8s_quantity(res["memory"], "memory")))
            self.assertGreaterEqual(pods, 1)
            for w in topo.workers:
                self.assertLessEqual(cpu, w.node_cpu)
                self.assertLessEqual(mem, w.node_memory_gb)
                pods_per_node = min(w.node_cpu // cpu, w.node_memory_gb // mem, w.node_pods)
                self.assertGreaterEqual(pods_per_node, 1)
                # Discrete 1-wave node bin-packing invariant: all pods must fit simultaneously on one worker.
                self.assertLessEqual(
                    pods,
                    w.node_count * pods_per_node,
                    f"JobSet {js['metadata']['name']} ({pods}x {cpu}CPU/{mem}Gi) exceeds 1-wave packing on "
                    f"{w.node_count}x({w.node_cpu}CPU/{w.node_memory_gb}Gi)",
                )
                self.assertLessEqual(pods * cpu, w.total_cpu)
                self.assertLessEqual(pods * mem, w.total_memory_gb)

    def test_demo_dry_run_default_and_small_nodes_fit_single_wave_bin_packing(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = multikueue_demo.main(["--dry-run"])
        self.assertEqual(rc, 0)
        out = buf.getvalue()
        self.assertIn("kueue-optimizer-mk-mgr", out)
        self.assertIn("kueue-optimizer-mk-worker-01", out)
        self.assertIn("kueue-optimizer-mk-worker-03", out)
        self.assertIn("kind: AdmissionCheck", out)
        self.assertIn("kind: MultiKueueConfig", out)
        self.assertIn("kind: MultiKueueCluster", out)
        self.assertIn("kind: JobSet", out)
        self.assertIn("name: jobset-60", out)

        for node_count in (8, 2):
            with self.subTest(nodes=node_count):
                topo = build_multikueue_topology(nodes_per_worker=node_count)
                args = multikueue_demo.build_arg_parser().parse_args(["--nodes", str(node_count)])
                jobsets, total_pods = multikueue_demo._build_demo_jobsets_for_topology(topo, args)
                self.assertEqual(len(jobsets), 60)
                self.assertGreater(total_pods, 0)
                self._assert_jobsets_fit_single_wave_bin_packing(topo, jobsets)

    def test_demo_dry_run_setup_only_omits_jobsets(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = multikueue_demo.main(["--dry-run", "--setup-only", "--workers", "2"])
        self.assertEqual(rc, 0)
        out = buf.getvalue()
        self.assertIn("kueue-optimizer-mk-worker-02", out)
        self.assertNotIn("kueue-optimizer-mk-worker-03", out)
        self.assertNotIn("kind: JobSet", out)

    def test_demo_cleanup_precedes_dry_run_and_exec_seconds_validation(self) -> None:
        # Explicit CLI --cleanup --dry-run prints a non-destructive preview without deleting chambers.
        fake_fed = MagicMock()
        fake_fed.cleanup_chambers.return_value = []
        buf = io.StringIO()
        with (
            patch.dict(os.environ, {"DRY_RUN": "true"}),
            patch.object(multikueue_demo, "create_multikueue_federation", return_value=fake_fed),
            redirect_stdout(buf),
        ):
            rc = multikueue_demo.main(["--cleanup", "--dry-run", "--workers", "2"])
        self.assertEqual(rc, 0)
        fake_fed.cleanup_chambers.assert_not_called()
        self.assertIn("[dry-run] Would tear down MultiKueue chambers:", buf.getvalue())
        self.assertIn("kueue-optimizer-mk-mgr", buf.getvalue())
        self.assertIn("kueue-optimizer-mk-worker-02", buf.getvalue())

        # DRY_RUN=true env var alone (without CLI --dry-run) does NOT silently neuter --cleanup.
        buf2 = io.StringIO()
        with (
            patch.dict(os.environ, {"DRY_RUN": "true"}),
            patch.object(multikueue_demo, "create_multikueue_federation", return_value=fake_fed),
            redirect_stdout(buf2),
        ):
            rc2 = multikueue_demo.main(["--cleanup", "--workers", "2"])
        self.assertEqual(rc2, 0)
        fake_fed.cleanup_chambers.assert_called_once_with(only_created=False)

        # --exec-seconds 0 (and non-positive) must be rejected.
        with redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, "--exec-seconds must be > 0"):
            multikueue_demo.main(["--dry-run", "--exec-seconds", "0"])
        with redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, "Invalid duration"):
            multikueue_demo.main(["--dry-run", "--exec-seconds", "-5"])

    def test_demo_non_dry_run_submits_watches_and_reports_exit_codes(self) -> None:
        for failed_count, expected_rc in ((0, 0), (1, 1)):
            with self.subTest(failed_count=failed_count):
                topo = build_multikueue_topology(worker_count=2)
                fed = create_multikueue_federation(topo)
                self.addCleanup(fed.close)
                fed.manager.apply_manifests_parallel = MagicMock()  # type: ignore[method-assign]

                status_snap = MagicMock(
                    manager_status=ClusterStatusSnapshot(
                        jobsets_completed=2 - failed_count,
                        jobsets_failed=failed_count,
                        workloads_admitted=0,
                        workloads_pending=0,
                    ),
                    worker_statuses={
                        "worker-01": ClusterStatusSnapshot(pods_running=0, pods_pending=0),
                        "worker-02": ClusterStatusSnapshot(pods_running=0, pods_pending=0),
                    },
                    dispatched_by_worker={"worker-01": 1, "worker-02": 1},
                    finished_by_worker={"worker-01": 1, "worker-02": 1 - failed_count},
                )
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

                with (
                    patch.object(multikueue_demo, "create_multikueue_federation", return_value=fed),
                    patch.object(multikueue_demo, "managed_multikueue_chambers", return_value=_NoopCtx()),
                    patch.object(multikueue_demo, "configure_multikueue_federation", return_value=conn_status),
                    patch.object(multikueue_demo, "query_multikueue_status", return_value=status_snap),
                    patch.object(multikueue_demo, "_capture_and_run_report", return_value=0) as m_rep,
                    redirect_stdout(io.StringIO()),
                    redirect_stderr(io.StringIO()),
                ):
                    rc = multikueue_demo.main(["--workers", "2", "--jobsets", "2", "--watch"])

                self.assertEqual(rc, expected_rc)
                self.assertEqual(len(fed.manager.apply_manifests_parallel.call_args.args[0]), 2)
                m_rep.assert_called_once()

    def test_capture_and_run_report_propagates_prometheus_error_and_manager_fast_fail_false(self) -> None:
        topo = build_multikueue_topology(worker_count=1)
        fed = create_multikueue_federation(topo)
        self.addCleanup(fed.close)

        mgr_snap_calls: list[bool] = []
        wrk_snap_calls: list[bool] = []
        fake_snap = {"capturedAtEpoch": 100.0, "nodes": [], "workloads": [], "pods": []}

        def _mgr_snap(*, fast_fail: bool = False, **_kw):
            mgr_snap_calls.append(fast_fail)
            return dict(fake_snap)

        def _wrk_snap(*, fast_fail: bool = False, **_kw):
            wrk_snap_calls.append(fast_fail)
            return dict(fake_snap)

        fed.manager.capture_cluster_saturation_snapshot = MagicMock(side_effect=_mgr_snap)  # type: ignore[method-assign]
        fed.workers["worker-01"].capture_cluster_saturation_snapshot = MagicMock(side_effect=_wrk_snap)  # type: ignore[method-assign]
        fed.manager.wait_for_prometheus_scrape = MagicMock(return_value=101)  # type: ignore[method-assign]
        fed.workers["worker-01"].wait_for_prometheus_scrape = MagicMock(side_effect=RuntimeError("prom dead"))  # type: ignore[method-assign]

        captured: dict = {}

        def _fake_collect(*, worker_targets, manager_target, **_kw):
            captured["worker"] = worker_targets[0]
            captured["manager"] = manager_target
            bundle = MagicMock()
            bundle.manager = MagicMock()
            bundle.workers = {"worker-01": MagicMock()}
            return bundle

        with (
            patch.object(multikueue_demo, "collect_multikueue_metrics", side_effect=_fake_collect),
            patch.object(multikueue_demo, "compute_multikueue_report", return_value={"ok": True}),
            patch.object(multikueue_demo, "print_multikueue_report"),
            redirect_stdout(io.StringIO()),
            redirect_stderr(io.StringIO()),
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
        self.assertEqual(mgr_snap_calls, [False])
        self.assertEqual(wrk_snap_calls, [True])
        self.assertIsNone(captured["worker"].prometheus_url)
        self.assertIn("RuntimeError: prom dead", captured["worker"].prometheus_error)
        self.assertEqual(captured["manager"].prometheus_error, "")


class MultiKueueMetricsAggregationTests(_ScrubbedEnvTestCase):
    @staticmethod
    def _range_series(metric: dict[str, str], values: list[list[object]]) -> dict:
        return {"metric": metric, "values": values}

    @staticmethod
    def _hist_bundle(prefix: str, counts: list[float], total_sum: float, total_count: float, *, cq: str = "ai-lab-cq") -> dict[str, list[dict]]:
        # Buckets at 1.0, 5.0, 10.0, +Inf
        les = ["1", "5", "10", "+Inf"]
        out_b = [
            {
                "metric": {"__name__": f"{prefix}_bucket", "cluster_queue": cq, "priority_class": "default", "le": le},
                "value": [200.0, str(c)],
            }
            for le, c in zip(les, counts)
        ]
        return {
            f"{prefix}_bucket": out_b,
            f"{prefix}_sum": [
                {"metric": {"__name__": f"{prefix}_sum", "cluster_queue": cq, "priority_class": "default"}, "value": [200.0, str(total_sum)]}
            ],
            f"{prefix}_count": [
                {"metric": {"__name__": f"{prefix}_count", "cluster_queue": cq, "priority_class": "default"}, "value": [200.0, str(total_count)]}
            ],
        }

    @staticmethod
    def _kwok_nodes(count: int, cpu: int = 4, mem_gi: int = 16) -> list[dict]:
        return [
            {
                "metadata": {"name": f"kwok-node-{i}"},
                "status": {"allocatable": {"cpu": str(cpu), "memory": f"{mem_gi}Gi", "pods": "110"}},
            }
            for i in range(count)
        ]

    @staticmethod
    def _wl(name: str, cluster_name: str, cpu: int, mem_gi: int, pods: int, admit_iso: str, fin_iso: str, exec_s: str = "10s") -> dict:
        return {
            "metadata": {"name": name, "namespace": "ai-lab", "creationTimestamp": admit_iso},
            "spec": {
                "podSets": [
                    {
                        "name": "workers",
                        "count": pods,
                        "template": {
                            "metadata": {"annotations": {"kueue-optimizer.gke.io/pod-execution-time-seconds": exec_s}},
                            "spec": {"containers": [{"name": "pause", "resources": {"requests": {"cpu": str(cpu), "memory": f"{mem_gi}Gi"}}}]},
                        },
                    }
                ]
            },
            "status": {
                "clusterName": cluster_name,
                "admission": {"clusterQueue": "ai-lab-cq"},
                "conditions": [
                    {"type": "QuotaReserved", "status": "True", "lastTransitionTime": admit_iso},
                    {"type": "Admitted", "status": "True", "lastTransitionTime": admit_iso},
                    {"type": "Finished", "status": "True", "reason": "Succeeded", "lastTransitionTime": fin_iso},
                ],
            },
        }

    def _sample_bundle(self) -> MultiKueueMetricsBundle:
        # Align Prometheus timestamps with ISO workload timestamps:
        # 2026-11-27T00:01:40Z = 1795737700.0, 2026-11-27T00:02:00Z = 1795737720.0.
        t0 = parse_rfc3339_epoch("2026-11-27T00:01:40Z")
        t_end = parse_rfc3339_epoch("2026-11-27T00:02:00Z")
        assert t0 is not None and t_end is not None

        # Three workers, unaligned scrape timestamps (t0/t0+10 vs t0+2/t0+12 vs t0+1/t0+11)
        w1 = ChamberMetricsPayload(
            name="worker-01",
            namespace="kueue-optimizer-mk-worker-01",
            range_by_name={
                "kueue_cluster_queue_nominal_quota": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "flavor": "default-flavor", "resource": "cpu"}, [[t0, "32"], [t0 + 10.0, "32"]]),
                ],
                "kueue_cluster_queue_resource_usage": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "flavor": "default-flavor", "resource": "cpu"}, [[t0, "16"], [t0 + 10.0, "16"]]),
                ],
                "kueue_admitted_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[t0 - 1.0, "0"], [t_end, "20"]]),
                ],
                "kueue_finished_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[t0 - 1.0, "0"], [t_end, "20"]]),
                ],
                "kueue_evicted_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "reason": "Preempted", "priority_class": "default"}, [[t0 - 1.0, "0"], [t_end, "1"]]),
                ],
                "kueue_evicted_workloads_once_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[t0 - 1.0, "0"], [t_end, "1"]]),
                ],
            },
            start_hist_by_name={},
            end_hist_by_name=self._hist_bundle("kueue_admission_wait_time_seconds", [10, 20, 20, 20], 40.0, 20.0),
            snapshot={
                "nodes": self._kwok_nodes(8),
                # Simulated MultiKueue GC: finished workloads removed on worker, 1 still present live
                "workloads": [self._wl("wl-1", "worker-01", 2, 4, 4, "2026-11-27T00:01:40Z", "2026-11-27T00:01:50Z")],
                "pods": [],
            },
        )
        w2 = ChamberMetricsPayload(
            name="worker-02",
            namespace="kueue-optimizer-mk-worker-02",
            range_by_name={
                "kueue_cluster_queue_nominal_quota": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "flavor": "default-flavor", "resource": "cpu"}, [[t0 + 2.0, "32"], [t0 + 12.0, "32"]]),
                ],
                "kueue_cluster_queue_resource_usage": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "flavor": "default-flavor", "resource": "cpu"}, [[t0 + 2.0, "32"], [t0 + 12.0, "32"]]),
                ],
                "kueue_admitted_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[t0 - 1.0, "0"], [t_end, "25"]]),
                ],
                "kueue_finished_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[t0 - 1.0, "0"], [t_end, "25"]]),
                ],
            },
            start_hist_by_name={},
            end_hist_by_name=self._hist_bundle("kueue_admission_wait_time_seconds", [5, 25, 25, 25], 75.0, 25.0),
            snapshot={"nodes": self._kwok_nodes(8), "workloads": [], "pods": []},
        )
        w3 = ChamberMetricsPayload(
            name="worker-03",
            namespace="kueue-optimizer-mk-worker-03",
            range_by_name={
                "kueue_cluster_queue_nominal_quota": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "flavor": "default-flavor", "resource": "cpu"}, [[t0 + 1.0, "32"], [t0 + 11.0, "32"]]),
                ],
                "kueue_cluster_queue_resource_usage": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "flavor": "default-flavor", "resource": "cpu"}, [[t0 + 1.0, "0"], [t0 + 11.0, "0"]]),
                ],
                "kueue_admitted_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[t0 - 1.0, "0"], [t_end, "15"]]),
                ],
                "kueue_finished_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[t0 - 1.0, "0"], [t_end, "15"]]),
                ],
            },
            start_hist_by_name={},
            end_hist_by_name=self._hist_bundle("kueue_admission_wait_time_seconds", [5, 10, 15, 15], 65.0, 15.0),
            snapshot={"nodes": self._kwok_nodes(8), "workloads": [], "pods": []},
        )
        mgr = ChamberMetricsPayload(
            name="manager",
            namespace="kueue-optimizer-mk-mgr",
            range_by_name={
                "multikueue_workloads_dispatched_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "cluster": "worker-01"}, [[t0 - 1.0, "0"], [t_end, "20"]]),
                    self._range_series({"cluster_queue": "ai-lab-cq", "cluster": "worker-02"}, [[t0 - 1.0, "0"], [t_end, "25"]]),
                    self._range_series({"cluster_queue": "ai-lab-cq", "cluster": "worker-03"}, [[t0 - 1.0, "0"], [t_end, "15"]]),
                ],
                "multikueue_workloads_admitted_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "cluster": "worker-01"}, [[t0 - 1.0, "0"], [t_end, "20"]]),
                    self._range_series({"cluster_queue": "ai-lab-cq", "cluster": "worker-02"}, [[t0 - 1.0, "0"], [t_end, "25"]]),
                    self._range_series({"cluster_queue": "ai-lab-cq", "cluster": "worker-03"}, [[t0 - 1.0, "0"], [t_end, "15"]]),
                ],
            },
            start_hist_by_name={},
            end_hist_by_name=self._hist_bundle("kueue_admission_checks_wait_time_seconds", [40, 60, 60, 60], 90.0, 60.0),
            snapshot={
                "nodes": [],
                "workloads": [
                    self._wl("wl-1", "worker-01", 2, 4, 4, "2026-11-27T00:01:40Z", "2026-11-27T00:01:50Z"),
                    self._wl("wl-2", "worker-02", 4, 8, 4, "2026-11-27T00:01:40Z", "2026-11-27T00:01:50Z"),
                    self._wl("wl-3", "worker-03", 2, 4, 4, "2026-11-27T00:01:40Z", "2026-11-27T00:01:50Z"),
                ],
                "pods": [],
            },
        )
        return MultiKueueMetricsBundle(
            workers={"worker-01": w1, "worker-02": w2, "worker-03": w3},
            manager=mgr,
            start_epoch=t0,
            end_epoch=t_end,
            query_end_epoch=t_end,
            step=10.0,
        )

    def test_dispatch_quota_latency_evictions_aggregations(self) -> None:
        bundle = self._sample_bundle()
        dispatch_rows, skew = aggregate_multikueue_dispatch_and_load_balance(bundle)
        self.assertEqual(skew["totalWorkerAdmitted"], 60)
        self.assertEqual(skew["totalWorkerFinished"], 60)
        self.assertEqual(skew["minWorkerAdmitted"], 15)
        self.assertEqual(skew["maxWorkerAdmitted"], 25)
        self.assertEqual(len(dispatch_rows), 4)  # 3 workers + fleet total

        quota_rows = aggregate_worker_quota_utilization(bundle)
        fleet_row = next(r for r in quota_rows if r[0] == "Worker Fleet Total (All)" and r[1] == "cpu")
        # Fleet total used = 16 + 32 + 0 = 48 out of 96 CPUs = 50.00%
        self.assertEqual(fleet_row[5], "50.00%")
        self.assertEqual(fleet_row[6], "48.00 / 96.00")
        w2_row = next(r for r in quota_rows if r[0] == "Worker: worker-02/ai-lab-cq" and r[1] == "cpu")
        self.assertEqual(w2_row[5], "100.00%")

        lat = aggregate_worker_and_manager_latencies(bundle)
        # Total worker workloads = 20 + 25 + 15 = 60, sum = 40 + 75 + 65 = 180s -> avg = 3.00s
        self.assertEqual(lat["workerAdmissionWait"][0][5], "60")
        self.assertEqual(lat["workerAdmissionWait"][0][4], "3.00s")
        self.assertEqual(lat["managerAdmissionCheckWait"][0][5], "60")
        self.assertEqual(lat["managerAdmissionCheckWait"][0][4], "1.50s")

        ev_sum, _, per_w_ev = aggregate_worker_evictions_and_reclaims(bundle)
        self.assertEqual(ev_sum[0][2], "1")
        self.assertEqual(len(per_w_ev), 3)

    def test_synthesize_snapshots_recovers_after_worker_gc_without_double_count(self) -> None:
        bundle = self._sample_bundle()

        worker_snaps, fleet_snap, prov = synthesize_multikueue_worker_snapshots(bundle)
        self.assertEqual(prov["worker-01"]["liveWorkerWorkloads"], 1)
        self.assertEqual(prov["worker-01"]["managerRecoveredAfterGc"], 0)
        self.assertEqual(prov["worker-02"]["managerRecoveredAfterGc"], 1)
        self.assertEqual(prov["worker-03"]["managerRecoveredAfterGc"], 1)
        self.assertEqual(len(worker_snaps["worker-01"]["workloads"]), 1)
        assert fleet_snap is not None
        self.assertEqual(len(fleet_snap["nodes"]), 24)
        self.assertEqual(len(fleet_snap["workloads"]), 3)

        sat = aggregate_fleet_saturation(bundle)
        cpu_row = next(r for r in sat["fleetRows"] if r[0] == "cpu")
        self.assertEqual(cpu_row[1], "96 cores")
        # Completed CPU-s across 3 workloads: (8 + 16 + 8) CPUs * 10s = 320 core-s / (96*20=1920) = 16.67%
        self.assertEqual(cpu_row[2], "16.67%")
        self.assertIn("completed=3 [12 pods]", sat["fleetSubtitle"])

    def test_fleet_quota_hierarchical_cohorts_and_window_grid_filtering(self) -> None:
        def _pts(val: str) -> list[list[object]]:
            return [[100.0, val], [110.0, val], [120.0, val]]

        res = {"flavor": "default-flavor", "resource": "cpu"}
        nested = {
            "kueue_cohort_subtree_quota": [
                self._range_series({"cohort": "root", **res}, _pts("100")),
                self._range_series({"cohort": "child", **res}, _pts("40")),
            ],
            "kueue_cohort_subtree_resource_reservations": [
                self._range_series({"cohort": "root", **res}, _pts("50")),
                self._range_series({"cohort": "child", **res}, _pts("20")),
            ],
            "kueue_cohort_info": [
                self._range_series({"cohort": "child", "parent_cohort": "root", "root_cohort": "root"}, _pts("1")),
                self._range_series({"cohort": "root", "parent_cohort": "", "root_cohort": "root"}, _pts("1")),
            ],
        }
        bundle = MultiKueueMetricsBundle(
            workers={"worker-01": ChamberMetricsPayload(name="worker-01", namespace="ns", range_by_name=nested)},
            start_epoch=100.0,
            end_epoch=120.0,
            query_end_epoch=120.0,
            step=10.0,
        )
        all_cohorts = next(r for r in aggregate_worker_quota_utilization(bundle) if r[0] == "Cohort Quotas (All)")
        # The child cohort's 40 CPU is part of the root's 100 CPU subtree, not an additional 40.
        self.assertEqual(all_cohorts[-1], "50.00 / 100.00")

        # Pre-start (start_epoch - 1.0) and post-end (end_epoch + 4.0) samples are filtered out BEFORE snapping
        # instead of leaking into bucket 0 or end_epoch (C31).
        self.assertIsNone(_parse_in_window_grid_ts(99.0, 100.0, 120.0, 10.0))
        self.assertIsNone(_parse_in_window_grid_ts(124.0, 100.0, 120.0, 10.0))
        self.assertEqual(
            [_parse_in_window_grid_ts(ts, 1000.0, 1010.0, 2.0) for ts in (1001.0, 1003.0, 1005.0)],
            [1002.0, 1004.0, 1006.0],
        )
        self.assertEqual([_snap_ts_to_grid(ts, 100.0, 10.0) for ts in (101.0, 112.0)], [100.0, 110.0])

        # End-to-end leak repro: pre-start t=99 (32/32) and post-end t=124 (32/32) must NOT pollute [100, 120] (0/32).
        leak_bundle = MultiKueueMetricsBundle(
            workers={
                "worker-01": ChamberMetricsPayload(
                    name="worker-01",
                    namespace="ns",
                    range_by_name={
                        "kueue_cluster_queue_nominal_quota": [
                            self._range_series({"cluster_queue": "cq", **res}, [[99.0, "32"], [100.0, "32"], [110.0, "32"], [120.0, "32"], [124.0, "32"]]),
                        ],
                        "kueue_cluster_queue_resource_usage": [
                            self._range_series({"cluster_queue": "cq", **res}, [[99.0, "32"], [100.0, "0"], [110.0, "0"], [120.0, "0"], [124.0, "32"]]),
                        ],
                    },
                )
            },
            start_epoch=100.0,
            end_epoch=120.0,
            query_end_epoch=124.0,
            step=10.0,
        )
        leak_row = next(r for r in aggregate_worker_quota_utilization(leak_bundle) if r[0] == "Worker Fleet Total (All)")
        self.assertEqual(leak_row[2:6], ["0.00%", "0.00%", "0.00%", "0.00%"])

        # Microsecond start_epoch sample at bucket 0 must NOT round below start_epoch or be dropped (C31).
        micro_start = 1700000000.123456
        micro_end = micro_start + 10.0
        snapped_b0 = _parse_in_window_grid_ts(micro_start, micro_start, micro_end, 10.0)
        self.assertIsNotNone(snapped_b0)
        assert snapped_b0 is not None
        self.assertGreaterEqual(snapped_b0, micro_start)
        micro_bundle = MultiKueueMetricsBundle(
            workers={
                "worker-01": ChamberMetricsPayload(
                    name="worker-01",
                    namespace="ns",
                    range_by_name={
                        "kueue_cluster_queue_nominal_quota": [
                            self._range_series({"cluster_queue": "cq", **res}, [[micro_start, "32"]]),
                        ],
                        "kueue_cluster_queue_resource_usage": [
                            self._range_series({"cluster_queue": "cq", **res}, [[micro_start, "16"]]),
                        ],
                    },
                )
            },
            start_epoch=micro_start,
            end_epoch=micro_end,
            query_end_epoch=micro_end,
            step=10.0,
        )
        micro_row = next(r for r in aggregate_worker_quota_utilization(micro_bundle) if r[0] == "Worker Fleet Total (All)")
        self.assertEqual(micro_row[5], "50.00%")

    def test_section1_share_uses_mgr_admitted_and_dispatch_fallback_excludes_worker_local(self) -> None:
        # C56: SHARE must be computed from manager-confirmed `mgrAdmitted`, NOT speculative AllAtOnce `workerAdmitted`.
        w1 = ChamberMetricsPayload(
            name="worker-01",
            namespace="ns-w1",
            range_by_name={
                "kueue_admitted_workloads_total": [self._range_series({"cluster_queue": "cq"}, [[99.0, "0"], [120.0, "30"]])],
                "kueue_finished_workloads_total": [self._range_series({"cluster_queue": "cq"}, [[99.0, "0"], [120.0, "10"]])],
            },
        )
        w2 = ChamberMetricsPayload(
            name="worker-02",
            namespace="ns-w2",
            range_by_name={
                "kueue_admitted_workloads_total": [self._range_series({"cluster_queue": "cq"}, [[99.0, "0"], [120.0, "30"]])],
                "kueue_finished_workloads_total": [self._range_series({"cluster_queue": "cq"}, [[99.0, "0"], [120.0, "30"]])],
            },
        )
        w3_off = ChamberMetricsPayload(name="worker-03", namespace="ns-w3", prometheus_error="connection refused")
        mgr = ChamberMetricsPayload(
            name="manager",
            namespace="ns-mgr",
            range_by_name={
                "multikueue_workloads_dispatched_total": [
                    self._range_series({"cluster_queue": "cq", "cluster": "worker-01"}, [[99.0, "0"], [120.0, "40"]]),
                    self._range_series({"cluster_queue": "cq", "cluster": "worker-02"}, [[99.0, "0"], [120.0, "40"]]),
                ],
                "multikueue_workloads_admitted_total": [
                    self._range_series({"cluster_queue": "cq", "cluster": "worker-01"}, [[99.0, "0"], [120.0, "10"]]),
                    self._range_series({"cluster_queue": "cq", "cluster": "worker-02"}, [[99.0, "0"], [120.0, "30"]]),
                ],
            },
        )
        bundle = MultiKueueMetricsBundle(
            workers={"worker-01": w1, "worker-02": w2, "worker-03": w3_off},
            manager=mgr,
            start_epoch=100.0,
            end_epoch=120.0,
            query_end_epoch=120.0,
            step=10.0,
            offline_workers=frozenset({"worker-03"}),
        )
        rows, skew = aggregate_multikueue_dispatch_and_load_balance(bundle)
        self.assertEqual(skew["shareBasis"], "mgrAdmitted")
        by_w = {r[0]: r for r in rows}
        self.assertEqual(by_w["worker-01"][7], "25.0%")
        self.assertEqual(by_w["worker-02"][7], "75.0%")
        self.assertEqual(by_w["worker-03"][4:7], ["N/A", "N/A", "N/A"])

        # C31: Flat 0 manager counters must NOT fall back to worker-local admissions (never feed worker-local into MGR DISP).
        mgr_zero = ChamberMetricsPayload(
            name="manager",
            namespace="ns-mgr",
            range_by_name={
                "multikueue_workloads_dispatched_total": [
                    self._range_series({"cluster_queue": "cq", "cluster": "worker-01"}, [[99.0, "0"], [120.0, "0"]]),
                ],
                "multikueue_workloads_admitted_total": [
                    self._range_series({"cluster_queue": "cq", "cluster": "worker-01"}, [[99.0, "0"], [120.0, "0"]]),
                ],
            },
            snapshot={"nodes": [], "workloads": [], "pods": []},
        )
        local_only_bundle = MultiKueueMetricsBundle(
            workers={
                "worker-01": ChamberMetricsPayload(
                    name="worker-01",
                    namespace="ns-w1",
                    range_by_name={
                        "kueue_admitted_workloads_total": [self._range_series({"cluster_queue": "cq"}, [[99.0, "0"], [120.0, "10"]])],
                        "kueue_finished_workloads_total": [self._range_series({"cluster_queue": "cq"}, [[99.0, "0"], [120.0, "10"]])],
                    },
                )
            },
            manager=mgr_zero,
            start_epoch=100.0,
            end_epoch=120.0,
            query_end_epoch=120.0,
            step=10.0,
        )
        rows_loc, skew_loc = aggregate_multikueue_dispatch_and_load_balance(local_only_bundle)
        self.assertEqual(skew_loc["totalDispatched"], 0)
        self.assertEqual(skew_loc["totalManagerAdmitted"], 0)
        self.assertEqual(rows_loc[0][3], "0 / 0")

        # Snapshot fallback excludes pre-window finished, QuotaReserved-only, and duplicate JobSet child Workloads.
        t0 = parse_rfc3339_epoch("2026-11-27T00:01:40Z")
        t_end = parse_rfc3339_epoch("2026-11-27T00:02:00Z")
        assert t0 is not None and t_end is not None
        snap = {
            "workloads": [
                # Valid in-window JobSet workload
                {
                    "metadata": {"name": "jobset-js1-aaa11", "namespace": "ai-lab", "ownerReferences": [{"kind": "JobSet", "name": "js1"}]},
                    "status": {
                        "clusterName": "worker-01",
                        "conditions": [
                            {"type": "Admitted", "status": "True", "lastTransitionTime": "2026-11-27T00:01:45Z"},
                            {"type": "Finished", "status": "True", "reason": "Succeeded", "lastTransitionTime": "2026-11-27T00:01:55Z"},
                        ],
                    },
                },
                # Child Job workload of js1 -> must be deduplicated
                {
                    "metadata": {
                        "name": "job-js1-w-0-bbb22",
                        "namespace": "ai-lab",
                        "labels": {"jobset.sigs.k8s.io/jobset-name": "js1"},
                        "ownerReferences": [{"kind": "Job", "name": "js1-w-0"}],
                    },
                    "status": {
                        "clusterName": "worker-01",
                        "conditions": [{"type": "Admitted", "status": "True", "lastTransitionTime": "2026-11-27T00:01:45Z"}],
                    },
                },
                # QuotaReserved-only (not Admitted) -> excluded
                {
                    "metadata": {"name": "job-qr-ccc33", "namespace": "ai-lab"},
                    "status": {
                        "clusterName": "worker-01",
                        "conditions": [{"type": "QuotaReserved", "status": "True", "lastTransitionTime": "2026-11-27T00:01:45Z"}],
                    },
                },
                # Finished before start_epoch -> excluded
                {
                    "metadata": {"name": "job-old-ddd44", "namespace": "ai-lab"},
                    "status": {
                        "clusterName": "worker-01",
                        "conditions": [
                            {"type": "Admitted", "status": "True", "lastTransitionTime": "2026-11-27T00:01:00Z"},
                            {"type": "Finished", "status": "True", "reason": "Succeeded", "lastTransitionTime": "2026-11-27T00:01:30Z"},
                        ],
                    },
                },
            ]
        }
        s_adm, s_fin = _count_snapshot_workloads_by_cluster(snap, start_epoch=t0, end_epoch=t_end)
        self.assertEqual(s_adm, {"worker-01": 1})
        self.assertEqual(s_fin, {"worker-01": 1})

    def test_section2_dead_worker_outage_gating_and_async_scrape_phase_quota_preservation(self) -> None:
        res = {"cluster_queue": "cq", "flavor": "default-flavor", "resource": "cpu"}
        # C57: worker-01 goes down at t=110 with stale usage=32 reported after outage; worker-02 stays up at 16/32.
        # Fleet nominal quota must remain 64 across [100, 110, 120] while worker-01 usage at t>=110 is gated to 0:
        # t=100: (32+16)/64 = 75%, t=110: (0+16)/64 = 25%, t=120: (0+16)/64 = 25% -> AVG used = 26.67 / 64.00 (41.67%).
        w1_down = ChamberMetricsPayload(
            name="worker-01",
            namespace="ns-w1",
            range_by_name={
                "up": [self._range_series({"job": "kueue-metrics"}, [[100.0, "1"], [110.0, "0"], [120.0, "0"]])],
                "kueue_cluster_queue_nominal_quota": [
                    self._range_series(res, [[100.0, "32"], [110.0, "32"], [120.0, "32"]]),
                ],
                "kueue_cluster_queue_resource_usage": [
                    self._range_series(res, [[100.0, "32"], [110.0, "32"], [120.0, "32"]]),
                ],
            },
        )
        w2_up = ChamberMetricsPayload(
            name="worker-02",
            namespace="ns-w2",
            range_by_name={
                "up": [self._range_series({"job": "kueue-metrics"}, [[100.0, "1"], [110.0, "1"], [120.0, "1"]])],
                "kueue_cluster_queue_nominal_quota": [
                    self._range_series(res, [[100.0, "32"], [110.0, "32"], [120.0, "32"]]),
                ],
                "kueue_cluster_queue_resource_usage": [
                    self._range_series(res, [[100.0, "16"], [110.0, "16"], [120.0, "16"]]),
                ],
            },
        )
        outage_bundle = MultiKueueMetricsBundle(
            workers={"worker-01": w1_down, "worker-02": w2_up},
            start_epoch=100.0,
            end_epoch=120.0,
            query_end_epoch=120.0,
            step=10.0,
            offline_workers=frozenset({"worker-01"}),
            worker_outage_epochs={"worker-01": 110.0},
        )
        q_rows = aggregate_worker_quota_utilization(outage_bundle)
        fleet_row = next(r for r in q_rows if r[0] == "Worker Fleet Total (All)" and r[1] == "cpu")
        self.assertEqual(fleet_row[5], "41.67%")
        self.assertEqual(fleet_row[6], "26.67 / 64.00")

        # C57: Async scrape phase offsets (worker-01 at 100/110, worker-02 at 104/114 with step=2) must preserve
        # full 64 CPU fleet nominal quota at every grid timestamp instead of dropping to 32.
        w_a = ChamberMetricsPayload(
            name="worker-01",
            namespace="ns-w1",
            range_by_name={
                "kueue_cluster_queue_nominal_quota": [self._range_series(res, [[100.0, "32"], [110.0, "32"]])],
                "kueue_cluster_queue_resource_usage": [self._range_series(res, [[100.0, "16"], [110.0, "16"]])],
            },
        )
        w_b = ChamberMetricsPayload(
            name="worker-02",
            namespace="ns-w2",
            range_by_name={
                "kueue_cluster_queue_nominal_quota": [self._range_series(res, [[104.0, "32"], [114.0, "32"]])],
                "kueue_cluster_queue_resource_usage": [self._range_series(res, [[104.0, "16"], [114.0, "16"]])],
            },
        )
        async_bundle = MultiKueueMetricsBundle(
            workers={"worker-01": w_a, "worker-02": w_b},
            start_epoch=100.0,
            end_epoch=114.0,
            query_end_epoch=114.0,
            step=2.0,
        )
        async_rows = aggregate_worker_quota_utilization(async_bundle)
        async_fleet = next(r for r in async_rows if r[0] == "Worker Fleet Total (All)" and r[1] == "cpu")
        self.assertEqual(async_fleet[5], "50.00%")
        self.assertEqual(async_fleet[6], "32.00 / 64.00")
        for w_label in ("Worker: worker-01/cq", "Worker: worker-02/cq"):
            w_row = next(r for r in async_rows if r[0] == w_label and r[1] == "cpu")
            self.assertEqual(w_row[5], "50.00%")
            self.assertEqual(w_row[6], "16.00 / 32.00")

    def test_section5_outage_failover_timeline_allatonce_dedup_and_nominated_guard(self) -> None:
        t0 = parse_rfc3339_epoch("2026-11-27T00:01:40Z")
        t_end = parse_rfc3339_epoch("2026-11-27T00:02:00Z")
        assert t0 is not None and t_end is not None

        # 1) Outage failover no double-counting & stale offline active_at_end / infra-pods not credited (C32).
        stale_admitted_failover = {
            "metadata": {"name": "wl-failover", "namespace": "ai-lab", "creationTimestamp": "2026-11-27T00:01:40Z"},
            "spec": {
                "podSets": [
                    {
                        "name": "w",
                        "count": 4,
                        "template": {
                            "metadata": {"annotations": {"kueue-optimizer.gke.io/pod-execution-time-seconds": "10s"}},
                            "spec": {"containers": [{"name": "c", "resources": {"requests": {"cpu": "4", "memory": "16Gi"}}}]},
                        },
                    }
                ]
            },
            "status": {
                "clusterName": "worker-01",
                "admission": {"clusterQueue": "cq"},
                "conditions": [
                    {"type": "QuotaReserved", "status": "True", "lastTransitionTime": "2026-11-27T00:01:40Z"},
                    {"type": "Admitted", "status": "True", "lastTransitionTime": "2026-11-27T00:01:40Z"},
                ],
            },
        }
        stale_local_admitted = {
            **stale_admitted_failover,
            "metadata": {"name": "wl-local-stale", "namespace": "ai-lab", "creationTimestamp": "2026-11-27T00:01:40Z"},
        }
        stale_infra_pod = {
            "metadata": {"name": "infra-p0", "namespace": "infra-pods", "creationTimestamp": "2026-11-27T00:01:40Z"},
            "spec": {"nodeName": "kwok-node-0", "containers": [{"name": "c", "resources": {"requests": {"cpu": "4"}}}]},
            "status": {"phase": "Running", "startTime": "2026-11-27T00:01:40Z"},
        }
        mgr_failover_done = self._wl("wl-failover", "worker-02", 4, 16, 4, "2026-11-27T00:01:45Z", "2026-11-27T00:01:55Z")
        # 2) Unadmitted AllAtOnce workload present on manager + all workers -> must appear ONCE, not N+1 (C32).
        unadmitted_wl = {
            "metadata": {"name": "wl-pending-allatonce", "namespace": "ai-lab", "creationTimestamp": "2026-11-27T00:01:42Z"},
            "spec": stale_admitted_failover["spec"],
            "status": {"nominatedClusterNames": ["worker-01"], "conditions": []},
        }
        # 3) _workload_cluster_target must never fall back to nominatedClusterNames[0] (C58).
        self.assertEqual(_workload_cluster_target(unadmitted_wl), "")

        # 4) Workload referencing unrecognized clusterName routes to mgr_unassigned + emits warning (C32),
        # while an admitted/completed management-local workload with unrecognized clusterName is skipped
        # without saying "routed to fleet-level unassigned."
        unknown_cluster_wl = {
            "metadata": {"name": "wl-ghost", "namespace": "ai-lab", "creationTimestamp": "2026-11-27T00:01:40Z"},
            "spec": stale_admitted_failover["spec"],
            "status": {"clusterName": "ghost-worker", "conditions": []},
        }
        unknown_cluster_mgmt_local_wl = {
            "metadata": {"name": "wl-ghost-local", "namespace": "ai-lab", "creationTimestamp": "2026-11-27T00:01:40Z"},
            "spec": stale_admitted_failover["spec"],
            "status": {
                "clusterName": "ghost-local",
                "conditions": [
                    {"type": "Admitted", "status": "True", "lastTransitionTime": "2026-11-27T00:01:40Z"},
                ],
            },
        }

        outage_bundle = MultiKueueMetricsBundle(
            workers={
                "worker-01": ChamberMetricsPayload(
                    name="worker-01",
                    namespace="ns-w1",
                    snapshot={
                        "capturedAtEpoch": t0 + 5.0,
                        "nodes": self._kwok_nodes(4, cpu=4, mem_gi=16),
                        "workloads": [stale_admitted_failover, stale_local_admitted, unadmitted_wl],
                        "pods": [stale_infra_pod],
                    },
                    snapshot_is_stale=True,
                ),
                "worker-02": ChamberMetricsPayload(
                    name="worker-02",
                    namespace="ns-w2",
                    snapshot={
                        "capturedAtEpoch": t_end,
                        "nodes": self._kwok_nodes(4, cpu=4, mem_gi=16),
                        "workloads": [unadmitted_wl],
                        "pods": [],
                    },
                ),
            },
            manager=ChamberMetricsPayload(
                name="manager",
                namespace="ns-mgr",
                snapshot={
                    "nodes": [],
                    "workloads": [mgr_failover_done, unadmitted_wl, unknown_cluster_wl, unknown_cluster_mgmt_local_wl],
                    "pods": [],
                },
            ),
            start_epoch=t0,
            end_epoch=t_end,
            query_end_epoch=t_end,
            step=1.0,
            offline_workers=frozenset({"worker-01"}),
            worker_outage_epochs={"worker-01": t0 + 5.0},
        )
        worker_snaps, fleet_snap, _prov = synthesize_multikueue_worker_snapshots(outage_bundle)
        assert fleet_snap is not None
        # Stale infra-pods stripped from offline worker-01.
        self.assertEqual(worker_snaps["worker-01"]["pods"], [])
        # wl-failover dropped from worker-01 (owned by worker-02), wl-pending-allatonce dropped from workers.
        w1_wl_names = [w["metadata"]["name"] for w in worker_snaps["worker-01"]["workloads"]]
        self.assertNotIn("wl-failover", w1_wl_names)
        self.assertNotIn("wl-pending-allatonce", w1_wl_names)
        # wl-local-stale on offline worker-01 is marked Evicted=True / Admitted=False (never active_at_end).
        local_stale_reconciled = next(w for w in worker_snaps["worker-01"]["workloads"] if w["metadata"]["name"] == "wl-local-stale")
        stale_conds = {c["type"]: c["status"] for c in local_stale_reconciled["status"]["conditions"]}
        self.assertEqual(stale_conds["Admitted"], "False")
        self.assertEqual(stale_conds["Evicted"], "True")
        # Unadmitted AllAtOnce workload appears exactly ONCE in fleet_snap (manager-scoped, not N+1).
        pending_copies = [w for w in fleet_snap["workloads"] if w["metadata"]["name"] == "wl-pending-allatonce"]
        self.assertEqual(len(pending_copies), 1)
        self.assertEqual(pending_copies[0]["metadata"]["namespace"], "manager__ai-lab")

        sat = aggregate_fleet_saturation(outage_bundle)
        # Only wl-failover (16 CPU * 10s = 160 CPU-s) counts across 32 fleet CPUs * 20s = 640 CPU-s -> 25.00%
        # (neither stale active_at_end nor stale infra-pods nor double-counted failover is credited).
        cpu_row = next(r for r in sat["fleetRows"] if r[0] == "cpu")
        self.assertEqual(cpu_row[2], "25.00%")
        self.assertIn("completed=1", sat["fleetSubtitle"])
        self.assertNotIn("active_at_end=1", sat["fleetSubtitle"])
        # Unrecognized clusterName produces distinct warnings for routed-unassigned vs skipped management-local.
        self.assertTrue(
            any("ghost-worker" in w and "routed to fleet-level unassigned." in w for w in sat["warnings"])
        )
        self.assertTrue(
            any(
                "ghost-local" in w
                and "management-local" in w
                and "routed to fleet-level unassigned." not in w
                for w in sat["warnings"]
            )
        )
        self.assertFalse(any(w["metadata"]["name"] == "wl-ghost-local" for w in fleet_snap["workloads"]))
        rep = compute_multikueue_report(outage_bundle)
        self.assertTrue(any("ghost-worker" in w for w in rep["metadata"]["collectionWarnings"]))
        self.assertTrue(any("ghost-local" in w and "management-local" in w for w in rep["metadata"]["collectionWarnings"]))

        # 5) Fleet nodeCapacityTimeline synthesized even for scale-to-zero workers (nodes=[], C32).
        tl_bundle = MultiKueueMetricsBundle(
            workers={
                "worker-01": ChamberMetricsPayload(
                    name="worker-01",
                    namespace="ns-w1",
                    snapshot={
                        "capturedAtEpoch": t_end,
                        "nodes": [],
                        "nodeCapacityTimeline": [
                            {"epoch": t0, "capacity": {"cpu": 40.0, "memory": 160.0}},
                            {"epoch": t0 + 10.0, "capacity": {"cpu": 4.0, "memory": 16.0}},
                        ],
                        "workloads": [self._wl("wl-scale", "worker-01", 4, 16, 5, "2026-11-27T00:01:40Z", "2026-11-27T00:01:50Z")],
                        "pods": [],
                    },
                )
            },
            manager=None,
            start_epoch=t0,
            end_epoch=t_end,
            query_end_epoch=t_end,
            step=1.0,
        )
        _ws, tl_fleet_snap, _p = synthesize_multikueue_worker_snapshots(tl_bundle)
        self.assertIsNotNone(tl_fleet_snap)
        assert tl_fleet_snap is not None
        self.assertEqual(
            tl_fleet_snap["nodeCapacityTimeline"],
            [
                {"epoch": t0, "capacity": {"cpu": 40.0, "memory": 160.0}},
                {"epoch": t0 + 10.0, "capacity": {"cpu": 4.0, "memory": 16.0}},
            ],
        )
        tl_sat = aggregate_fleet_saturation(tl_bundle)
        # Avg capacity = (40*10 + 4*10)/20 = 22 cores -> 440 CPU-s; workload used 20*10 = 200 CPU-s -> 45.45% (NOT 250%!).
        tl_cpu_row = next(r for r in tl_sat["fleetRows"] if r[0] == "cpu")
        self.assertEqual(tl_cpu_row[1], "22 cores")
        self.assertEqual(tl_cpu_row[2], "45.45%")

    def test_worker_targets_reject_duplicates_and_empty_fleet_share(self) -> None:
        with self.assertRaisesRegex(ValueError, "must be unique"):
            build_worker_targets_from_args(worker_namespaces=["ns-1", "ns-2"], worker_cluster_names=["w", "w"])
        with self.assertRaisesRegex(ValueError, "reserved"):
            build_worker_targets_from_args(worker_namespaces=["ns-1"], worker_cluster_names=["__manager__"])
        idle = MultiKueueMetricsBundle(
            workers={"worker-01": ChamberMetricsPayload(name="worker-01", namespace="ns")},
            start_epoch=100.0,
            end_epoch=120.0,
            query_end_epoch=120.0,
            step=10.0,
        )
        rows, _summary = aggregate_multikueue_dispatch_and_load_balance(idle)
        self.assertEqual(rows[-1][-1], "0.0%", "a fleet that admitted nothing has no 100% share")

    def test_report_formatting_and_cli_json_out(self) -> None:
        self.assertIn("aggregate_manager_quota_and_evictions", metrics.__all__)
        targets = build_worker_targets_from_args(
            worker_namespaces=["ns-1", "ns-2"],
            base_worker_prometheus_port=19091,
        )
        self.assertEqual([t.cluster_name for t in targets], ["worker-01", "worker-02"])
        self.assertEqual([t.prometheus_url for t in targets], ["http://127.0.0.1:19091", "http://127.0.0.1:19092"])

        bundle = self._sample_bundle()
        report = compute_multikueue_report(
            bundle,
            manager_namespace="kueue-optimizer-mk-mgr",
            queueing_strategy="StrictFIFO",
            jobset_count=60,
            total_pods=450,
        )
        # Aligned Prom/ISO timestamps yield non-zero Section 5 saturation in the fixture (C43).
        sat_cpu_row = next(r for r in report["saturation"]["fleetRows"] if r[0] == "cpu")
        self.assertEqual(sat_cpu_row[2], "16.67%")

        buf = io.StringIO()
        with redirect_stdout(buf):
            print_multikueue_report(report)
        printed = buf.getvalue()
        self.assertIn("MULTIKUEUE FLEET & WORKER STATISTICS REPORT", printed)
        self.assertIn("MultiKueue Dispatch & Per-Worker Load Balance", printed)
        self.assertIn("Worker Fleet Total (All)", printed)
        self.assertIn("16.67%", printed)

        # CLI: --json-out creates missing parent directories, --manager-namespace "" omits manager,
        # and CSV preserves empty positional slots (C33).
        with tempfile.TemporaryDirectory() as td:
            out_json = Path(td) / "nested" / "subdir" / "report.json"
            captured_kwargs: dict = {}

            def _fake_collect(**kwargs):
                captured_kwargs.update(kwargs)
                return bundle

            with (
                patch("multikueue_metrics_report.collect_multikueue_metrics", side_effect=_fake_collect),
                redirect_stdout(io.StringIO()),
            ):
                rc = multikueue_metrics_report.main(
                    [
                        "--namespace-prefix",
                        "kueue-optimizer-mk",
                        "--workers",
                        "3",
                        "--manager-namespace",
                        "",
                        "--worker-snapshot-jsons",
                        "a.json,,c.json",
                        "--start-epoch",
                        str(int(bundle.start_epoch)),
                        "--end-epoch",
                        str(int(bundle.end_epoch)),
                        "--json-out",
                        str(out_json),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertIsNone(captured_kwargs["manager_target"])
            self.assertEqual(
                [wt.snapshot_json_path for wt in captured_kwargs["worker_targets"]],
                ["a.json", "", "c.json"],
            )
            self.assertTrue(out_json.is_file())
            loaded = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(loaded["dispatchSummary"]["totalWorkerAdmitted"], 60)
            self.assertEqual(next(r for r in loaded["saturation"]["fleetRows"] if r[0] == "cpu")[2], "16.67%")

    def test_prometheus_client_empty_namespace_guard_and_promql_error_raising(self) -> None:
        # Empty namespace == "" must never spawn kubectl port-forward or proxy against /api/v1/namespaces//.
        with (
            patch("metrics.prometheus.subprocess.Popen") as m_popen,
            patch("metrics.prometheus.subprocess.run") as m_run,
            patch.object(PrometheusClient, "_is_url_ready", return_value=False),
        ):
            cli = PrometheusClient(
                prometheus_url="http://127.0.0.1:59991",
                namespace="",
                probe_default_ports=False,
            )
            self.addCleanup(cli.close)
            m_popen.assert_not_called()
            with self.assertRaisesRegex(RuntimeError, "no namespace is configured"):
                cli.query_instant("up", 100.0)
            m_run.assert_not_called()

        # PromQL status != "success" must raise RuntimeError instead of silently returning [].
        with patch.object(PrometheusClient, "_is_url_ready", return_value=True):
            cli_err = PrometheusClient(
                prometheus_url="http://127.0.0.1:59992",
                namespace="",
                probe_default_ports=False,
            )
            self.addCleanup(cli_err.close)
        err_payload = {"status": "error", "errorType": "bad_data", "error": "invalid PromQL expression"}
        with (
            patch.object(cli_err, "_get_json", return_value=err_payload),
            self.assertRaisesRegex(RuntimeError, r"Prometheus query failed \(bad_data\): invalid PromQL expression"),
        ):
            cli_err.query_instant("up{bad", 100.0)
        with (
            patch.object(cli_err, "_get_json", return_value=err_payload),
            self.assertRaisesRegex(RuntimeError, r"Prometheus query failed \(bad_data\): invalid PromQL expression"),
        ):
            cli_err.query_range("up{bad", 90.0, 100.0, step=5.0)

    def test_fetch_single_chamber_payload_merges_trailing_counter_instant(self) -> None:
        client_kwargs: list[dict] = []

        class _FakeClient:
            def __init__(self, url, ns, **kwargs) -> None:
                client_kwargs.append(kwargs)

            def query_range(self, expr, start, end, step=1.0):
                if expr == PROM_RANGE_EXPR:
                    return [
                        {
                            "metric": {"__name__": "kueue_finished_workloads_total", "cluster_queue": "ai-lab-cq"},
                            "values": [[99.0, "0"], [179.0, "8"]],
                        }
                    ]
                return []

            def query_instant(self, expr, eval_time):
                if expr == PROM_COUNTER_INSTANT_EXPR and abs(eval_time - 188.0) < 1e-3:
                    return [
                        {
                            "metric": {"__name__": "kueue_finished_workloads_total", "cluster_queue": "ai-lab-cq"},
                            "value": [188.0, "10"],
                        }
                    ]
                return []

            def close(self) -> None:
                return None

        with patch("metrics.multikueue.PrometheusClient", _FakeClient):
            payload = _fetch_single_chamber_payload(
                WorkerTarget(cluster_name="worker-02", chamber_namespace="mk-w2", prometheus_url="http://127.0.0.1:19092"),
                baseline_time=99.0,
                query_end=188.0,
                step=10.0,
            )
        # Each chamber is read from its own Prometheus, never from a shared default localhost port.
        self.assertEqual(client_kwargs, [{"probe_default_ports": False}])
        self.assertEqual(payload.prometheus_error, "")
        vals = payload.range_by_name["kueue_finished_workloads_total"][0]["values"]
        self.assertEqual(vals[-1], [188.0, "10"])
        bundle = MultiKueueMetricsBundle(
            workers={"worker-02": payload},
            manager=None,
            start_epoch=100.0,
            end_epoch=182.0,
            query_end_epoch=188.0,
            step=10.0,
        )
        _, skew = aggregate_multikueue_dispatch_and_load_balance(bundle)
        self.assertEqual(skew["totalWorkerFinished"], 10)

    def test_manager_unreachable_error_enforces_stall_and_watch_deadlines(self) -> None:
        # Stall timeout fires even when watch_timeout_sec is None (e.g., /readyz succeeds while Kueue lists fail).
        msg_stall = multikueue_demo._manager_unreachable_error(
            130.0,
            watch_start_mono=0.0,
            watch_timeout_sec=None,
            last_progress_mono=10.0,
            stall_timeout_sec=120.0,
            manager_namespace="mk-mgr",
        )
        self.assertIsNotNone(msg_stall)
        assert msg_stall is not None
        self.assertIn("remains unreachable", msg_stall)

        msg_timeout = multikueue_demo._manager_unreachable_error(
            60.0,
            watch_start_mono=0.0,
            watch_timeout_sec=60.0,
            last_progress_mono=0.0,
            stall_timeout_sec=120.0,
            manager_namespace="mk-mgr",
        )
        self.assertIsNotNone(msg_timeout)
        assert msg_timeout is not None
        self.assertIn("Timed out", msg_timeout)

        self.assertIsNone(
            multikueue_demo._manager_unreachable_error(
                50.0,
                watch_start_mono=0.0,
                watch_timeout_sec=60.0,
                last_progress_mono=0.0,
                stall_timeout_sec=120.0,
                manager_namespace="mk-mgr",
            )
        )

    def test_r4_allocate_federation_ports_wraps_defaults_and_validates_explicit(self) -> None:
        from chamber.multikueue import allocate_federation_ports

        # Default-derived registry port wraps cleanly across NODEPORT_MAX (32767 -> 30000, 30001).
        mgr_p, wrk_p = allocate_federation_ports(
            manager_namespace="m",
            worker_namespaces=["w1", "w2"],
            base_port=18710,
        )
        self.assertEqual(mgr_p[2], 32767)
        self.assertEqual([p[2] for p in wrk_p], [30000, 30001])

        # Default-derived Prometheus port wraps cleanly across 65535 -> 1024.
        mgr_p2, wrk_p2 = allocate_federation_ports(
            manager_namespace="m",
            worker_namespaces=["w1"],
            base_port=62888,
        )
        self.assertEqual(mgr_p2[1], 65535)
        self.assertEqual(wrk_p2[0][1], 1024)

        # Explicit base_registry_port / base_prometheus_port still fail fast out of range.
        with self.assertRaisesRegex(ValueError, "NodePort 32768"):
            allocate_federation_ports(
                manager_namespace="m",
                worker_namespaces=["w1"],
                base_port=16443,
                base_registry_port=32767,
            )
        with self.assertRaisesRegex(ValueError, "Prometheus port 65536"):
            allocate_federation_ports(
                manager_namespace="m",
                worker_namespaces=["w1"],
                base_port=16443,
                base_prometheus_port=65535,
            )

    def test_r4_ensure_shared_kueue_build_tag_cleans_earlier_tags_on_second_dir_failure(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            dir_a = Path(td) / "kueue-a"
            dir_b = Path(td) / "kueue-b"
            for d in (dir_a, dir_b):
                d.mkdir()
                (d / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")

            topo = build_multikueue_topology(worker_count=3)
            fed = create_multikueue_federation(
                topo,
                manager_chamber_kwargs={"kueue_build_dir": dir_a},
                worker_chamber_kwargs={
                    "worker-01": {"kueue_build_dir": dir_a},
                    "worker-02": {"kueue_build_dir": dir_b},
                    "worker-03": {"kueue_build_dir": dir_b},
                },
            )
            self.addCleanup(fed.close)

            cmds: list[list[str]] = []

            def _fake_run(cmd, **_kw):
                cmds.append(list(cmd))
                if cmd[:2] == ["docker", "build"] and str(dir_b.resolve()) in cmd:
                    raise subprocess.CalledProcessError(1, cmd)
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with (
                patch("chamber.multikueue.ensure_docker_available"),
                patch("chamber.multikueue.subprocess.run", side_effect=_fake_run),
                redirect_stdout(io.StringIO()),
            ):
                with self.assertRaises(subprocess.CalledProcessError):
                    _ensure_shared_kueue_build_tag(fed)

            tag_0 = f"kueue-optimizer-multikueue-local:{topo.manager_namespace}-0"
            self.assertTrue(any(c[:4] == ["docker", "build", "-t", tag_0] for c in cmds))
            self.assertTrue(any(c == ["docker", "rmi", tag_0] for c in cmds))

    def test_r4_clear_manager_multikueue_crs_scoped_waits_for_finalizers(self) -> None:
        from chamber.multikueue import clear_manager_multikueue_crs

        mgr = ChamberManager(chamber_namespace="kueue-optimizer-r4-clr", apiserver_port=16880)
        self.addCleanup(mgr.close)
        ops: list[tuple[str, str]] = []

        def _fake_del(path: str, **_kw):
            ops.append(("delete", path))

        def _fake_wait(_mgr, list_path: str, **_kw):
            ops.append(("wait", list_path))
            return True

        with (
            patch.object(mgr, "api_delete", side_effect=_fake_del),
            patch.object(mgr, "list_items", return_value=[]),
            patch("chamber.multikueue.wait_collection_empty", side_effect=_fake_wait),
        ):
            clear_manager_multikueue_crs(
                mgr,
                delete_all_queues=False,
                admission_check_name="ac-1",
                multikueue_config_name="cfg-1",
                worker_cluster_names=["worker-01"],
                known_secret_names=["sec-1"],
            )

        self.assertEqual(
            ops,
            [
                ("delete", "/apis/kueue.x-k8s.io/v1beta2/admissionchecks/ac-1"),
                ("wait", "/apis/kueue.x-k8s.io/v1beta2/admissionchecks"),
                ("delete", "/apis/kueue.x-k8s.io/v1beta2/multikueueconfigs/cfg-1"),
                ("wait", "/apis/kueue.x-k8s.io/v1beta2/multikueueconfigs"),
                ("delete", "/apis/kueue.x-k8s.io/v1beta2/multikueueclusters/worker-01"),
                ("wait", "/apis/kueue.x-k8s.io/v1beta2/multikueueclusters"),
                ("delete", "/api/v1/namespaces/kueue-system/secrets/sec-1"),
            ],
        )

    def test_r4_dns_subdomain_worker_names_and_long_prefix_parity(self) -> None:
        long_prefix = "a" * 60
        topo = build_multikueue_topology(
            worker_count=1,
            namespace_prefix=long_prefix,
            worker_cluster_names=["us.east.1"],
        )
        self.assertLessEqual(len(topo.manager_namespace), 63)
        self.assertTrue(topo.manager_namespace.endswith("-mgr"))
        self.assertEqual(topo.workers[0].cluster_name, "us.east.1")
        self.assertLessEqual(len(topo.workers[0].chamber_namespace), 63)
        self.assertLessEqual(len(topo.workers[0].secret_name), 63)
        self.assertNotIn(".", topo.workers[0].secret_name)

        targets = build_worker_targets_from_args(
            worker_namespaces=["mk-w1"],
            worker_cluster_names=["us.east.1"],
        )
        self.assertEqual(targets[0].cluster_name, "us.east.1")

        captured: dict = {}
        empty_bundle = MultiKueueMetricsBundle(
            workers={"us.east.1": ChamberMetricsPayload(name="us.east.1", namespace="mk-w1")},
            manager=ChamberMetricsPayload(name="manager", namespace=topo.manager_namespace),
            start_epoch=100.0,
            end_epoch=120.0,
            query_end_epoch=121.0,
            step=1.0,
        )

        def _fake_collect(**kw):
            captured.update(kw)
            return empty_bundle

        with (
            patch("multikueue_metrics_report.collect_multikueue_metrics", side_effect=_fake_collect),
            redirect_stdout(io.StringIO()),
        ):
            rc = multikueue_metrics_report.main(
                [
                    "--namespace-prefix",
                    long_prefix,
                    "--worker-namespaces",
                    "mk-w1",
                    "--worker-cluster-names",
                    "us.east.1",
                    "--start-epoch",
                    "100",
                    "--end-epoch",
                    "120",
                ]
            )
        self.assertEqual(rc, 0)
        self.assertEqual(captured["manager_target"].chamber_namespace, topo.manager_namespace)
        self.assertEqual(captured["worker_targets"][0].cluster_name, "us.east.1")
        self.assertEqual(captured["query_end_epoch"], 121.0)

    def test_r4_demo_watch_repoll_after_slow_reconnect_and_signal_exit_codes(self) -> None:
        import signal as sig_mod

        topo = build_multikueue_topology(worker_count=2)
        fed = create_multikueue_federation(topo)
        self.addCleanup(fed.close)
        fed.manager.apply_manifests_parallel = MagicMock()  # type: ignore[method-assign]

        # 1. Watch loop: both workers unreachable on poll 1, slow reconnect pushes monotonic clock past
        # stall_timeout_sec (120s); fresh post-reconnect poll returns completed -> must NOT raise stall error.
        mono_now = [0.0]

        def _fake_mono() -> float:
            return mono_now[0]

        def _slow_reconnect() -> None:
            mono_now[0] = 150.0  # exceeds 120s stall_timeout_sec during reconnect

        fed.workers["worker-01"].ensure_kwok_connection = MagicMock(side_effect=_slow_reconnect)  # type: ignore[method-assign]
        fed.workers["worker-02"].ensure_kwok_connection = MagicMock(side_effect=_slow_reconnect)  # type: ignore[method-assign]

        snaps = [
            MagicMock(
                manager_status=ClusterStatusSnapshot(reachable=True, jobsets_completed=0, jobsets_failed=0),
                worker_statuses={},
                dispatched_by_worker={"worker-01": 1, "worker-02": 1},
                finished_by_worker={"worker-01": 0, "worker-02": 0},
            ),
            # Fresh post-reconnect snapshot shows running pods (progress!) -> avoids false stall.
            MagicMock(
                manager_status=ClusterStatusSnapshot(reachable=True, jobsets_completed=0, jobsets_failed=0),
                worker_statuses={
                    "worker-01": ClusterStatusSnapshot(reachable=True, pods_running=2),
                    "worker-02": ClusterStatusSnapshot(reachable=True, pods_running=2),
                },
                dispatched_by_worker={"worker-01": 1, "worker-02": 1},
                finished_by_worker={"worker-01": 0, "worker-02": 0},
            ),
            # Next tick finishes cleanly.
            MagicMock(
                manager_status=ClusterStatusSnapshot(reachable=True, jobsets_completed=2, jobsets_failed=0),
                worker_statuses={
                    "worker-01": ClusterStatusSnapshot(reachable=True, pods_running=0),
                    "worker-02": ClusterStatusSnapshot(reachable=True, pods_running=0),
                },
                dispatched_by_worker={"worker-01": 1, "worker-02": 1},
                finished_by_worker={"worker-01": 1, "worker-02": 1},
            ),
        ]
        conn_status = {
            "clusters": {
                "worker-01": {"active": True, "detail": "ok"},
                "worker-02": {"active": True, "detail": "ok"},
            },
            "admissionCheck": {"active": True, "detail": "ok"},
        }

        @dataclasses.dataclass
        class _NoopCtx:
            def __enter__(self):
                return fed

            def __exit__(self, *_exc):
                return False

        with (
            patch.object(multikueue_demo, "create_multikueue_federation", return_value=fed),
            patch.object(multikueue_demo, "managed_multikueue_chambers", return_value=_NoopCtx()),
            patch.object(multikueue_demo, "configure_multikueue_federation", return_value=conn_status),
            patch.object(multikueue_demo, "query_multikueue_status", side_effect=snaps) as m_q,
            patch.object(multikueue_demo, "_capture_and_run_report", return_value=0),
            patch("multikueue_demo.time.monotonic", side_effect=_fake_mono),
            patch("multikueue_demo.time.sleep"),
            redirect_stdout(io.StringIO()),
            redirect_stderr(io.StringIO()),
        ):
            rc = multikueue_demo.main(["--workers", "2", "--jobsets", "2", "--watch"])
        self.assertEqual(rc, 0)
        self.assertEqual(m_q.call_count, 3)

        # 2. SIGTERM -> exit code 143; SIGHUP -> exit code 129 (both raise KeyboardInterrupt & restore).
        for sig_num in (sig_mod.SIGTERM, getattr(sig_mod, "SIGHUP", None)):
            if sig_num is None:
                continue
            prev_h = sig_mod.getsignal(sig_num)
            with (
                patch.object(multikueue_demo, "create_multikueue_federation", return_value=fed),
                patch.object(multikueue_demo, "managed_multikueue_chambers", return_value=_NoopCtx()),
                patch.object(
                    multikueue_demo,
                    "configure_multikueue_federation",
                    side_effect=lambda *_a, _s=sig_num, **_kw: os.kill(os.getpid(), _s),
                ),
                redirect_stdout(io.StringIO()),
                self.assertRaises(KeyboardInterrupt),
            ):
                multikueue_demo.main(["--workers", "2", "--jobsets", "1"])
            self.assertEqual(multikueue_demo._keyboard_interrupt_exit_code(), 128 + int(sig_num))
            self.assertEqual(sig_mod.getsignal(sig_num), prev_h)

    def test_r4_query_multikueue_status_lightweight_preloaded_and_token_sync(self) -> None:
        from concurrent.futures import ThreadPoolExecutor
        import chamber.multikueue as cmk
        import metrics.saturation as msat

        self.assertEqual(cmk._WORKLOAD_FAILED_FINISH_TOKENS, msat._FAILED_FINISH_TOKENS)
        self.assertNotIn("fail", cmk._WORKLOAD_FAILED_FINISH_TOKENS)

        topo = build_multikueue_topology(worker_count=2)
        fed = create_multikueue_federation(topo)
        self.addCleanup(fed.close)

        mgr_wls = [
            {
                "metadata": {"name": "wl-failover-ok", "namespace": "ai-lab"},
                "status": {
                    "clusterName": "worker-01",
                    "conditions": [
                        {
                            "type": "Finished",
                            "status": "True",
                            "reason": "Succeeded",
                            "message": "Job failover-test completed (0 failed)",
                        }
                    ],
                },
            },
            {
                "metadata": {"name": "wl-running", "namespace": "ai-lab"},
                "status": {
                    "clusterName": "worker-02",
                    "conditions": [{"type": "Admitted", "status": "True"}],
                },
            },
        ]
        w1_wls = [
            {
                "metadata": {"name": "wl-w1-adm", "namespace": "ai-lab"},
                "status": {"conditions": [{"type": "Admitted", "status": "True"}]},
            }
        ]
        api_paths: dict[str, list[str]] = {"mgr": [], "w1": [], "w2": []}

        def _make_req(tag: str):
            def _req(_method: str, path: str, **_kw):
                api_paths[tag].append(path)
                if path.endswith("/pods"):
                    body = {"items": [{"metadata": {"namespace": "ai-lab"}, "status": {"phase": "Running"}}]}
                    return 200, json.dumps(body).encode("utf-8")
                if path.endswith("/workloads"):
                    return 200, json.dumps({"items": []}).encode("utf-8")
                raise AssertionError(f"Unexpected lightweight status GET on {tag}: {path}")

            return _req

        fed.manager.api_request = MagicMock(side_effect=_make_req("mgr"))  # type: ignore[method-assign]
        fed.workers["worker-01"].api_request = MagicMock(side_effect=_make_req("w1"))  # type: ignore[method-assign]
        fed.workers["worker-02"].api_request = MagicMock(side_effect=_make_req("w2"))  # type: ignore[method-assign]

        with ThreadPoolExecutor(max_workers=3) as pool:
            snap = query_multikueue_status(
                fed,
                include_kueue_workloads=True,
                workload_namespaces=["ai-lab"],
                include_clusterqueues=False,
                include_jobsets=False,
                preloaded_manager_workloads=mgr_wls,
                preloaded_worker_workloads={"worker-01": w1_wls},
                executor=pool,
            )

        # Zero GETs on manager, only /pods on preloaded worker-01, only /workloads+/pods on worker-02.
        self.assertEqual(api_paths["mgr"], [])
        self.assertEqual(len(api_paths["w1"]), 1)
        self.assertTrue(api_paths["w1"][0].endswith("/pods"))
        self.assertEqual(len(api_paths["w2"]), 2)
        self.assertFalse(any("clusterqueues" in p or "jobsets" in p for ps in api_paths.values() for p in ps))
        self.assertEqual(snap.manager_status.workloads_finished, 1)
        self.assertEqual(snap.manager_status.workloads_admitted, 1)
        self.assertEqual(snap.finished_by_worker["worker-01"], 1)
        self.assertEqual(snap.worker_statuses["worker-01"].workloads_admitted, 1)
        self.assertEqual(snap.worker_statuses["worker-01"].pods_running, 1)


if __name__ == "__main__":
    unittest.main()
