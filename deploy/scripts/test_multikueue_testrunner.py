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

"""Unit tests for MultiKueue scenario config, loader, offline metrics fallback, and testrunner dry-run."""

from __future__ import annotations

import contextlib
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

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from chamber.lifecycle import ChamberManager  # noqa: E402
from chamber.manifests import (  # noqa: E402
    DEFAULT_MULTIKUEUE_GC_INTERVAL_SEC,
    DEFAULT_MULTIKUEUE_WORKER_LOST_TIMEOUT_SEC,
    parse_kueue_configuration_payload,
    patch_kueue_multikueue_config,
    resolve_multikueue_config,
)
from chamber.multikueue import MultiKueueFederation  # noqa: E402
from metrics.multikueue import (  # noqa: E402
    ChamberMetricsPayload,
    MultiKueueMetricsBundle,
    WorkerTarget,
    collect_multikueue_metrics,
    compute_multikueue_report,
)
from metrics.prometheus import PrometheusClient  # noqa: E402
from runner.loader import load_scenario_bundle  # noqa: E402
from runner.multikueue_loader import (  # noqa: E402
    is_multikueue_scenario_dir,
    load_multikueue_scenario_bundle,
)
from runner import multikueue_replay  # noqa: E402
from runner.controller_config import resolve_chamber_controller_config  # noqa: E402
from runner.multikueue_bootstrap import (  # noqa: E402
    FederationT0State,
    _build_mgr_t0_parent,
    _build_pod_set_assignments,
    _gate_worker_pod_complete_stage,
    _normalize_kueue_pod_gates,
    _pin_parent_manifest_to_hosts,
    _pod_belongs_to_parent,
    _sync_pod_service_account_mounts,
    _t0_placement_hosts,
    release_t0_pod_completion_hold,
    setup_and_activate_federation,
)
from runner.multikueue_loader import MANAGEMENT_CLUSTER_KEY, plan_multikueue_chambers  # noqa: E402
from runner.multikueue_replay import VANISHED_WORKLOAD_GRACE_SEC, _ClusterProgress  # noqa: E402
from runner.replay import plan_creation_batch  # noqa: E402
from runner.scraper_proc import HASH_SALT_ENV, shared_hash_salt_env, wait_for_scraper_t0_barrier  # noqa: E402
import testrunner  # noqa: E402


def _ts(offset_sec: float) -> str:
    sec = int(offset_sec)
    return f"2026-07-01T00:00:{sec:02d}Z"


class MultiKueueConfigUnitTests(unittest.TestCase):
    def test_resolve_and_patch_multikueue_config_with_speedup(self) -> None:
        raw_doc = {
            "apiVersion": "config.kueue.x-k8s.io/v1beta2",
            "kind": "Configuration",
            "multiKueue": {
                "workerLostTimeout": "20s",
                "gcInterval": "4s",
                "origin": "mk-origin",
                "dispatcherName": "kueue.x-k8s.io/multikueue-dispatcher",
            },
        }
        parsed = parse_kueue_configuration_payload(raw_doc, source_desc="test cfg")
        self.assertIsNotNone(parsed.multikueue_raw)
        resolved = resolve_multikueue_config(
            scenario_multikueue=parsed.multikueue_raw,
            speedup=4.0,
        )
        self.assertTrue(resolved.configured)
        self.assertAlmostEqual(resolved.effective_worker_lost_timeout_sec or 0.0, 5.0)
        self.assertAlmostEqual(resolved.effective_gc_interval_sec or 0.0, 1.0)
        self.assertEqual(resolved.origin, "mk-origin")

        with tempfile.TemporaryDirectory() as tmp:
            cfg_dir = Path(tmp) / "config"
            cfg_dir.mkdir(parents=True)
            cfg_yaml = cfg_dir / "controller_manager_config.yaml"
            cfg_yaml.write_text(
                "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nhealth:\n  healthProbeBindAddress: :8081\n",
                encoding="utf-8",
            )
            patch_kueue_multikueue_config(Path(tmp), resolved)
            txt = cfg_yaml.read_text(encoding="utf-8")
            self.assertIn("multiKueue:", txt)
            self.assertIn("workerLostTimeout: 5s", txt)
            self.assertIn("gcInterval: 1s", txt)
            self.assertIn("origin: mk-origin", txt)

        # CLI overrides take precedence over scenario values.
        cli_ovr = resolve_multikueue_config(
            scenario_multikueue=parsed.multikueue_raw,
            raw_worker_lost_timeout="12s",
            raw_gc_interval="0s",
            speedup=2.0,
        )
        self.assertAlmostEqual(cli_ovr.effective_worker_lost_timeout_sec or 0.0, 6.0)
        self.assertEqual(cli_ovr.effective_gc_interval_sec, 0.0)
        self.assertGreater(DEFAULT_MULTIKUEUE_WORKER_LOST_TIMEOUT_SEC, DEFAULT_MULTIKUEUE_GC_INTERVAL_SEC)


class MultiKueueLoaderAndMetricsUnitTests(unittest.TestCase):
    @staticmethod
    def _write_minimal_mk_dir(root: Path) -> None:
        mgr = root / "management"
        w1 = root / "worker-01"
        w2 = root / "worker-02"
        for d in (mgr, w1, w2):
            d.mkdir(parents=True)

        mgr_inf = [
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "team"}},
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ResourceFlavor",
                    "metadata": {"name": "default-flavor"},
                },
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "MultiKueueCluster",
                    "metadata": {"name": "worker-01"},
                    "spec": {"clusterSource": {"kubeConfig": {"location": "custom-w1-sec", "locationType": "Secret"}}},
                },
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "MultiKueueCluster",
                    "metadata": {"name": "worker-02"},
                    "spec": {"clusterSource": {"kubeConfig": {"location": "custom-w2-sec", "locationType": "Secret"}}},
                },
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "MultiKueueConfig",
                    "metadata": {"name": "mk-cfg"},
                    "spec": {"clusters": ["worker-01", "worker-02"]},
                },
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "AdmissionCheck",
                    "metadata": {"name": "mk-ac"},
                    "spec": {
                        "controllerName": "kueue.x-k8s.io/multikueue",
                        "parameters": {"apiGroup": "kueue.x-k8s.io", "kind": "MultiKueueConfig", "name": "mk-cfg"},
                    },
                },
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ClusterQueue",
                    "metadata": {"name": "cq"},
                    "spec": {
                        "namespaceSelector": {},
                        "admissionChecksStrategy": {"admissionChecks": [{"name": "mk-ac"}]},
                        "resourceGroups": [
                            {"coveredResources": ["cpu"], "flavors": [{"name": "default-flavor", "resources": [{"name": "cpu", "nominalQuota": "8"}]}]}
                        ],
                    },
                },
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "LocalQueue",
                    "metadata": {"name": "lq", "namespace": "team"},
                    "spec": {"clusterQueue": "cq"},
                },
            },
        ]
        (mgr / "infra.json").write_text("\n".join(json.dumps(x) for x in mgr_inf) + "\n")
        (mgr / "workflows.json").write_text(
            json.dumps(
                {
                    "timestamp": _ts(10),
                    "eventType": "New",
                    "clusterName": "management",
                    "workloadState": "NotAdmitted",
                    "payload": {
                        "objectKind": "Job",
                        "name": "arr-1",
                        "namespace": "team",
                        "creationTime": _ts(10),
                        "localQueueName": "lq",
                        "object": {
                            "apiVersion": "batch/v1",
                            "kind": "Job",
                            "metadata": {"name": "arr-1", "namespace": "team", "labels": {"kueue.x-k8s.io/queue-name": "lq"}},
                            "spec": {
                                "suspend": True,
                                "managedBy": "kueue.x-k8s.io/multikueue",
                                "parallelism": 1,
                                "completions": 1,
                                "template": {"spec": {"restartPolicy": "Never", "containers": [{"name": "c", "image": "pause", "resources": {"requests": {"cpu": "2"}}}]}},
                            },
                        },
                    },
                }
            )
            + "\n"
        )
        (mgr / "execution-time.json").write_text("", encoding="utf-8")

        for idx, (wn, wd) in enumerate([("worker-01", w1), ("worker-02", w2)]):
            w_inf = [
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": wn,
                    "payload": {
                        "apiVersion": "v1",
                        "kind": "Node",
                        "metadata": {"name": f"{wn}-n0", "labels": {"kubernetes.io/hostname": f"{wn}-n0", "type": "kwok"}},
                        "status": {"capacity": {"cpu": "4", "pods": "110"}, "allocatable": {"cpu": "4", "pods": "110"}},
                    },
                },
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": wn,
                    "payload": {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "team"}},
                },
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": wn,
                    "payload": {"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": {"name": "default-flavor"}},
                },
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": wn,
                    "payload": {
                        "apiVersion": "kueue.x-k8s.io/v1beta2",
                        "kind": "ClusterQueue",
                        "metadata": {"name": "cq"},
                        "spec": {
                            "namespaceSelector": {},
                            "resourceGroups": [{"coveredResources": ["cpu"], "flavors": [{"name": "default-flavor", "resources": [{"name": "cpu", "nominalQuota": "4"}]}]}],
                        },
                    },
                },
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": wn,
                    "payload": {"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "LocalQueue", "metadata": {"name": "lq", "namespace": "team"}, "spec": {"clusterQueue": "cq"}},
                },
            ]
            (wd / "infra.json").write_text("\n".join(json.dumps(x) for x in w_inf) + "\n")
            (wd / "workflows.json").write_text("", encoding="utf-8")
            (wd / "execution-time.json").write_text("", encoding="utf-8")

    def test_preserve_multikueue_and_multikueue_loader(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_minimal_mk_dir(root)
            self.assertTrue(is_multikueue_scenario_dir(root))
            self.assertFalse(is_multikueue_scenario_dir(root / "management"))

            # Single-chamber loader keeps stripping managedBy & admissionChecks for backward compat.
            single_b = load_scenario_bundle(root / "management", preserve_multikueue=False)
            self.assertNotIn("managedBy", single_b.scheduled_workflows[0].manifest["spec"])

            # MultiKueue loader preserves them, secret names, and aligns global t0!
            mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utmk", base_port=16550, speedup=2.0)
            self.assertEqual(mk_b.worker_order, ["worker-01", "worker-02"])
            self.assertEqual(mk_b.workers["worker-01"].secret_name, "custom-w1-sec")
            self.assertEqual(mk_b.workers["worker-02"].secret_name, "custom-w2-sec")
            self.assertEqual(
                mk_b.management.scheduled_workflows[0].manifest["spec"].get("managedBy"),
                "kueue.x-k8s.io/multikueue",
            )
            self.assertAlmostEqual(mk_b.management.scheduled_workflows[0].target_wall_offset_sec, 0.0)
            self.assertEqual(mk_b.topology.workers[0].apiserver_port, 16551)
            self.assertEqual(mk_b.topology.workers[1].apiserver_port, 16552)

            # Verify --dry-run succeeds cleanly without contacting a cluster; `--dry-run-limit 0` prints
            # every management object, as documented for single-chamber dry runs.
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = testrunner.main(
                    ["--dry-run", "--dry-run-limit", "0", "--namespace-prefix", "utmk", "--base-port", "16550", str(root)]
                )
            self.assertEqual(rc, 0)
            self.assertIn("showing 9 of 9", out.getvalue())
            self.assertIn("kind: MultiKueueCluster", out.getvalue())

    def test_cleanup_dry_run_on_multikueue_scenario_dir_resolves_namespace_prefix(self) -> None:
        """`--cleanup --dry-run` on a MultiKueue directory must not crash and must report the chamber prefix."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_minimal_mk_dir(root)
            for extra_args, expected_prefix in (
                ([], "kueue-optimizer-mk"),
                (["--namespace-prefix", "utmk"], "utmk"),
                (["--namespace", "legacy-ns"], "legacy-ns"),
            ):
                with self.subTest(extra_args=extra_args):
                    buf = io.StringIO()
                    with contextlib.redirect_stdout(buf):
                        rc = testrunner.main(["--cleanup", "--dry-run", *extra_args, str(root)])
                    self.assertEqual(rc, 0)
                    self.assertIn(
                        f"MultiKueue chambers prefixed '{expected_prefix}-*': {expected_prefix}-mgr, "
                        f"{expected_prefix}-worker-01, {expected_prefix}-worker-02.",
                        buf.getvalue(),
                    )

    def test_prometheus_client_explicit_url_does_not_probe_default_ports(self) -> None:
        from unittest.mock import MagicMock, patch

        probed: list[str] = []

        def _fake_ready(self_obj: PrometheusClient, url: str, timeout: float = 1.5) -> bool:
            probed.append(url)
            # Even if 19090/9090 were live on localhost, explicit URL mode must never probe/hijack them.
            return url in ("http://127.0.0.1:19090", "http://127.0.0.1:9090")

        mock_proc = MagicMock()
        mock_proc.poll.return_value = 1
        with (
            patch.object(PrometheusClient, "_is_url_ready", _fake_ready),
            patch("metrics.prometheus.subprocess.Popen", return_value=mock_proc),
        ):
            cli = PrometheusClient(prometheus_url="http://127.0.0.1:59999", namespace="ns-test")
            self.assertEqual(cli.prometheus_url, "http://127.0.0.1:59999")
            self.assertNotIn("http://127.0.0.1:19090", probed)
            self.assertNotIn("http://127.0.0.1:9090", probed)
            cli.close()

            # Multi-chamber collectors pass no URL but must still never bind to a shared default port.
            probed.clear()
            cli = PrometheusClient(prometheus_url=None, namespace="ns-test", probe_default_ports=False)
            self.assertEqual(probed, [])
            self.assertIsNone(cli.prometheus_url)
            cli.close()

    def test_offline_worker_snapshot_fallback_and_manager_evictions(self) -> None:
        from unittest.mock import patch

        snap_w1 = {
            "nodes": [
                {"metadata": {"name": "w1-n0"}, "status": {"allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"}}}
            ],
            "workloads": [],
            "pods": [],
        }
        with (
            patch("metrics.multikueue.PrometheusClient", side_effect=RuntimeError("offline")),
            patch("metrics.multikueue.load_or_fetch_cluster_snapshot", return_value=None),
        ):
            bundle = collect_multikueue_metrics(
                worker_targets=[
                    WorkerTarget(cluster_name="worker-01", chamber_namespace="mk-worker-01", prometheus_url="http://127.0.0.1:59998")
                ],
                manager_target=WorkerTarget(cluster_name="manager", chamber_namespace="mk-mgr", prometheus_url="http://127.0.0.1:59997"),
                start_epoch=100.0,
                end_epoch=120.0,
                query_end_epoch=121.0,
                pre_collected_snapshots={"worker-01": snap_w1, "__manager__": {"nodes": [], "workloads": [], "pods": []}},
            )
        self.assertIsNotNone(bundle.workers["worker-01"].snapshot)
        self.assertEqual(len(bundle.workers["worker-01"].snapshot["nodes"]), 1)
        # The failure is recorded and surfaced in the report instead of being swallowed.
        self.assertIn("offline", bundle.workers["worker-01"].prometheus_error)
        warnings = compute_multikueue_report(bundle)["metadata"]["collectionWarnings"]
        self.assertEqual(len(warnings), 2)
        self.assertTrue(any("'worker-01'" in w and "offline" in w for w in warnings))

        # Synthetic manager eviction counter appears in managerEvictionsSummary.
        mgr_payload = ChamberMetricsPayload(
            name="manager",
            namespace="mk-mgr",
            range_by_name={
                "kueue_evicted_workloads_total": [
                    {
                        "metric": {"cluster_queue": "cq", "reason": "AdmissionCheck"},
                        "values": [[100, "0"], [120, "4"]],
                    }
                ]
            },
            snapshot={"nodes": [], "workloads": [], "pods": []},
        )
        b2 = MultiKueueMetricsBundle(
            workers={"worker-01": bundle.workers["worker-01"]},
            manager=mgr_payload,
            start_epoch=100.0,
            end_epoch=120.0,
            query_end_epoch=121.0,
            step=1.0,
        )
        rep = compute_multikueue_report(b2)
        self.assertIn("managerEvictionsSummary", rep)
        self.assertTrue(any(r[0] == "Total Evictions" and r[2] == "4" for r in rep["managerEvictionsSummary"]))

    def test_generated_self_test_multikueue_suite_dry_runs(self) -> None:
        mk_root = SCRIPT_DIR.parent.parent / "testscenarios" / "self-test-multikueue"
        sc_dirs = sorted(
            d for d in mk_root.iterdir() if d.is_dir() and d.name.startswith("mk") and is_multikueue_scenario_dir(d)
        )
        self.assertEqual(len(sc_dirs), 30, f"Expected 30 MultiKueue self-test scenarios, found {len(sc_dirs)}")
        for idx, sc_dir in enumerate(sc_dirs):
            with self.subTest(scenario=sc_dir.name):
                mk_b = load_multikueue_scenario_bundle(
                    sc_dir,
                    namespace_prefix=f"drymk{idx + 1:02d}",
                    base_port=16450 + idx * 10,
                )
                self.assertGreaterEqual(len(mk_b.worker_order), 2)
                self.assertLessEqual(len(mk_b.worker_order), 4)
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    rc = testrunner.main(
                        [
                            "--dry-run",
                            "--namespace-prefix",
                            f"drymk{idx + 1:02d}",
                            "--base-port",
                            str(16450 + idx * 10),
                            str(sc_dir),
                        ]
                    )
                self.assertEqual(rc, 0)
                self.assertIn(f"Worker Chambers ({len(mk_b.worker_order)})", out.getvalue())


class MultiKueueRegressionUnitTests(unittest.TestCase):
    def test_ssa_apply_workload_status_uses_kueue_admission_field_manager(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-chamber-unit", apiserver_port=16480)
        try:
            with mock.patch.object(mgr, "api_request", return_value=(200, b"{}")) as m_req:
                mgr.ssa_apply_workload_status(
                    name="wl-test",
                    namespace="mk-workloads",
                    status_body={"clusterName": "worker-01", "conditions": []},
                )
            m_req.assert_called_once()
            args, kwargs = m_req.call_args
            self.assertEqual(args[0], "PATCH")
            self.assertIn(
                "/apis/kueue.x-k8s.io/v1beta2/namespaces/mk-workloads/workloads/wl-test/status"
                "?fieldManager=kueue-admission&force=true",
                args[1],
            )
            self.assertEqual(kwargs["headers"], {"Content-Type": "application/apply-patch+yaml"})
            payload = json.loads(kwargs["body"].decode("utf-8"))
            self.assertEqual(payload["kind"], "Workload")
            self.assertEqual(payload["status"]["clusterName"], "worker-01")
        finally:
            mgr.close()

    def test_build_psas_skips_delayed_topology_ready_for_non_tas_pod_index_only(self) -> None:
        bundle_non_tas = SimpleNamespace(
            nodes=[],
            prereq_and_queue_docs=[{"kind": "ResourceFlavor", "metadata": {"name": "rf-plain"}, "spec": {}}],
        )
        cq_doc = {
            "kind": "ClusterQueue",
            "spec": {"resourceGroups": [{"coveredResources": ["cpu", "memory"], "flavors": [{"name": "rf-plain"}]}]},
        }
        wl_spec_non_tas = {
            "podSets": [
                {
                    "name": "main",
                    "count": 2,
                    "topologyRequest": {"podIndexLabel": "batch.kubernetes.io/job-completion-index"},
                    "template": {
                        "spec": {
                            "containers": [{"name": "c", "resources": {"requests": {"cpu": "4", "memory": "16Gi"}}}]
                        }
                    },
                }
            ]
        }
        psas, ta_by_ps = _build_pod_set_assignments(
            wl_spec=wl_spec_non_tas,
            cq_doc=cq_doc,
            bundle=bundle_non_tas,
            placements=[],
            delayed_topology_ready=True,
        )
        self.assertEqual(ta_by_ps, {})
        self.assertEqual(len(psas), 1)
        self.assertNotIn("delayedTopologyRequest", psas[0])
        self.assertNotIn("topologyAssignment", psas[0])

        # True TAS topologyRequest DOES emit delayedTopologyRequest=Ready + topologyAssignment when TAS nodes match.
        bundle_tas = SimpleNamespace(
            nodes=[
                {"metadata": {"name": "w01-node-00", "labels": {"kubernetes.io/hostname": "w01-node-00"}}},
                {"metadata": {"name": "w01-node-01", "labels": {"kubernetes.io/hostname": "w01-node-01"}}},
            ],
            prereq_and_queue_docs=[
                {"kind": "ResourceFlavor", "metadata": {"name": "rf-tas"}, "spec": {"topologyName": "topo"}},
                {"kind": "Topology", "metadata": {"name": "topo"}, "spec": {"levels": [{"nodeLabel": "kubernetes.io/hostname"}]}},
            ],
        )
        cq_tas = {
            "kind": "ClusterQueue",
            "spec": {"resourceGroups": [{"coveredResources": ["cpu", "memory"], "flavors": [{"name": "rf-tas"}]}]},
        }
        wl_spec_tas = {
            "podSets": [
                {
                    "name": "main",
                    "count": 2,
                    "topologyRequest": {"required": "kubernetes.io/hostname"},
                    "template": {
                        "spec": {
                            "containers": [{"name": "c", "resources": {"requests": {"cpu": "4", "memory": "16Gi"}}}]
                        }
                    },
                }
            ]
        }
        psas_tas, ta_tas = _build_pod_set_assignments(
            wl_spec=wl_spec_tas,
            cq_doc=cq_tas,
            bundle=bundle_tas,
            placements=["w01-node-00", "w01-node-01"],
            delayed_topology_ready=True,
        )
        self.assertIn("main", ta_tas)
        self.assertEqual(psas_tas[0].get("delayedTopologyRequest"), "Ready")
        self.assertIn("topologyAssignment", psas_tas[0])

    def test_pin_parent_manifest_node_selector_and_affinity_all_kinds(self) -> None:
        pod_doc = {"kind": "Pod", "metadata": {"name": "p1"}, "spec": {"containers": []}}
        job_doc = {"kind": "Job", "metadata": {"name": "j1"}, "spec": {"template": {"spec": {"containers": []}}}}
        js_doc = {
            "kind": "JobSet",
            "metadata": {"name": "js1"},
            "spec": {"replicatedJobs": [{"name": "w", "template": {"spec": {"template": {"spec": {"containers": []}}}}}]},
        }
        _pin_parent_manifest_to_hosts(pod_doc, ["w01-node-00"])
        _pin_parent_manifest_to_hosts(job_doc, ["w01-node-01"])
        _pin_parent_manifest_to_hosts(js_doc, ["w01-node-02"])
        self.assertEqual(pod_doc["spec"]["nodeSelector"]["kubernetes.io/hostname"], "w01-node-00")
        self.assertEqual(job_doc["spec"]["template"]["spec"]["nodeSelector"]["kubernetes.io/hostname"], "w01-node-01")
        self.assertEqual(
            js_doc["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]["spec"]["nodeSelector"][
                "kubernetes.io/hostname"
            ],
            "w01-node-02",
        )

        # Multi-host non-TAS workloads get required nodeAffinity (`In`) across allowed hosts.
        js_multi = {
            "kind": "JobSet",
            "metadata": {"name": "js-multi"},
            "spec": {
                "replicatedJobs": [
                    {
                        "name": "w",
                        "template": {
                            "spec": {
                                "template": {
                                    "spec": {
                                        "affinity": {
                                            "nodeAffinity": {
                                                "requiredDuringSchedulingIgnoredDuringExecution": {
                                                    "nodeSelectorTerms": [
                                                        {"matchExpressions": [{"key": "tier", "operator": "In", "values": ["gpu"]}]}
                                                    ]
                                                }
                                            }
                                        },
                                        "containers": [],
                                    }
                                }
                            }
                        },
                    }
                ]
            },
        }
        _pin_parent_manifest_to_hosts(js_multi, ["w01-node-03", "w01-node-02", "w01-node-02"])
        terms = js_multi["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]["spec"]["affinity"][
            "nodeAffinity"
        ]["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"]
        self.assertEqual(len(terms[0]["matchExpressions"]), 2)
        self.assertEqual(
            terms[0]["matchExpressions"][1],
            {"key": "kubernetes.io/hostname", "operator": "In", "values": ["w01-node-02", "w01-node-03"]},
        )

        # Stage/pod-complete must require .spec.nodeName Exists so gated management Pods never self-complete.
        stages_txt = (SCRIPT_DIR.parent / "base" / "manifests" / "kwok-stages.yaml").read_text(encoding="utf-8")
        self.assertIn("name: pod-complete", stages_txt)
        pod_complete_blk = stages_txt.split("name: pod-complete", 1)[1].split("name: pod-delete", 1)[0]
        self.assertIn(".spec.nodeName\n      operator: Exists", pod_complete_blk)

    def test_normalize_kueue_pod_gates_and_sync_sa_mounts(self) -> None:
        self.assertEqual(
            _normalize_kueue_pod_gates([{"name": "kueue.x-k8s.io/pod"}, {"name": "example.com/extra"}]),
            [{"name": "kueue.x-k8s.io/admission"}, {"name": "example.com/extra"}],
        )
        self.assertEqual(_normalize_kueue_pod_gates([]), [{"name": "kueue.x-k8s.io/admission"}])

        worker_spec = {"containers": [{"name": "worker", "image": "pause"}], "volumes": []}
        mgr_pod = {
            "spec": {
                "serviceAccountName": "default",
                "serviceAccount": "default",
                "volumes": [{"name": "kube-api-access-abcde", "projected": {"defaultMode": 420}}],
                "containers": [
                    {
                        "name": "worker",
                        "volumeMounts": [{"name": "kube-api-access-abcde", "mountPath": "/var/run/secrets"}],
                    }
                ],
            }
        }
        _sync_pod_service_account_mounts(worker_spec, mgr_pod)
        self.assertEqual(worker_spec["serviceAccountName"], "default")
        self.assertEqual(worker_spec["volumes"][0]["name"], "kube-api-access-abcde")
        self.assertEqual(worker_spec["containers"][0]["volumeMounts"][0]["name"], "kube-api-access-abcde")

    def test_gate_and_release_worker_pod_complete_stage(self) -> None:
        orig_stage = {
            "apiVersion": "kwok.x-k8s.io/v1alpha1",
            "kind": "Stage",
            "metadata": {"name": "pod-complete", "resourceVersion": "12"},
            "spec": {"selector": {"matchExpressions": [{"key": ".status.phase", "operator": "In", "values": ["Running"]}]}},
        }
        w_mgr = ChamberManager(chamber_namespace="kueue-optimizer-chamber-unit-w1", apiserver_port=16481)
        try:
            call_seq: list[tuple[str, Any]] = []

            def _fake_api(method: str, path: str, **_kwargs: Any) -> tuple[int, bytes]:
                call_seq.append((method, path))
                if method == "GET" and path.endswith("/stages/pod-complete"):
                    return 200, json.dumps(orig_stage).encode("utf-8")
                return 200, b"{}"

            def _fake_ssa(doc: dict[str, Any]) -> None:
                exprs = (doc.get("spec") or {}).get("selector", {}).get("matchExpressions") or []
                call_seq.append(("SSA", len(exprs)))

            with (
                mock.patch.object(w_mgr, "api_request", side_effect=_fake_api),
                mock.patch.object(w_mgr, "ssa_apply_doc", side_effect=_fake_ssa),
            ):
                saved = _gate_worker_pod_complete_stage(w_mgr)
                fed = MultiKueueFederation(manager=w_mgr, workers={"worker-01": w_mgr}, topology=mock.MagicMock())
                state = FederationT0State(
                    held_pods_by_worker={"worker-01": [("mk-workloads", "p0")]},
                    saved_stages_by_worker={"worker-01": saved},
                )
                with mock.patch("runner.multikueue_bootstrap.time.sleep"):
                    release_t0_pod_completion_hold(fed, state)
                # The stages are restored exactly once: a later safety-net restore is a no-op.
                self.assertEqual(state.saved_stages_by_worker, {})
            self.assertEqual(
                call_seq,
                [
                    ("GET", "/apis/kwok.x-k8s.io/v1alpha1/stages/pod-complete"),
                    ("SSA", 2),
                    ("SSA", 1),
                    ("PATCH", "/api/v1/namespaces/mk-workloads/pods/p0"),
                ],
            )
        finally:
            w_mgr.close()

    def test_setup_and_activate_federation_applies_admission_check_before_t0_bootstrap(self) -> None:
        mk06_dir = SCRIPT_DIR.parent.parent / "testscenarios" / "self-test-multikueue" / "mk06-t0-2w-saturated-worker1-overflow-worker2"
        mk_b = load_multikueue_scenario_bundle(mk06_dir, namespace_prefix="ordtest", base_port=16500)

        timeline: list[str] = []

        def _make_fake_mgr(ns: str) -> ChamberManager:
            m = ChamberManager(chamber_namespace=ns, apiserver_port=16500)

            def _rec_apply(docs: list[dict[str, Any]], **_kwargs: Any) -> None:
                kinds = [str(d.get("kind") or "") for d in docs]
                if kinds:
                    timeline.append(f"{ns}:apply:{','.join(sorted(set(kinds)))}")

            m.ensure_kwok_connection = mock.MagicMock()  # type: ignore[method-assign]
            m.wait_for_crds = mock.MagicMock()  # type: ignore[method-assign]
            m.apply_kwok_stages = mock.MagicMock()  # type: ignore[method-assign]
            m.ensure_kueue_webhook_namespace_exclusions = mock.MagicMock()  # type: ignore[method-assign]
            m.sync_kueue_configuration_to_kwok_apiserver = mock.MagicMock()  # type: ignore[method-assign]
            m.clear_workload_namespace = mock.MagicMock()  # type: ignore[method-assign]
            m.sync_kwok_nodes = mock.MagicMock()  # type: ignore[method-assign]
            m.apply_manifests_parallel = mock.MagicMock(side_effect=_rec_apply)  # type: ignore[method-assign]
            m.apply_and_wait_queues = mock.MagicMock(side_effect=lambda docs, **_kw: _rec_apply(docs))  # type: ignore[method-assign]
            return m

        mgr_c = _make_fake_mgr("ordtest-mgr")
        wrk_c = {w: _make_fake_mgr(f"ordtest-{w}") for w in mk_b.worker_order}
        fed = MultiKueueFederation(manager=mgr_c, workers=wrk_c, topology=mk_b.topology)
        try:
            def _fake_t0_mk(*_args: Any, **_kwargs: Any) -> tuple[set[Any], dict[Any, Any]]:
                timeline.append("bootstrap_multikueue_t0")
                return {("mk-workloads", "wl-t0")}, {"worker-01": [("mk-workloads", "pod-t0")]}

            boot = "runner.multikueue_bootstrap."
            with (
                mock.patch(boot + "_clear_manager_multikueue_crs"),
                mock.patch(
                    boot + "_gate_worker_pod_complete_stage",
                    return_value={"kind": "Stage", "metadata": {"name": "pod-complete"}, "spec": {}},
                ),
                mock.patch(boot + "_bootstrap_worker_local_initial_state", return_value=([], [])),
                mock.patch(boot + "_bootstrap_multikueue_initial_workloads", side_effect=_fake_t0_mk),
                mock.patch(boot + "extract_worker_external_kubeconfig", return_value="apiVersion: v1\nkind: Config\n"),
                mock.patch(boot + "_wait_for_federation_active"),
                mock.patch(boot + "time.sleep"),
            ):
                t0_state = setup_and_activate_federation(fed, mk_b)

            self.assertEqual(t0_state.finite_workload_keys[MANAGEMENT_CLUSTER_KEY], {("mk-workloads", "wl-t0")})
            self.assertEqual(t0_state.held_pods_by_worker["worker-01"], [("mk-workloads", "pod-t0")])
            self.assertTrue(t0_state.saved_stages_by_worker, "mk06 has finite t0 pods, so worker stages are gated")

            t0_idx = timeline.index("bootstrap_multikueue_t0")
            before_t0 = "\n".join(timeline[:t0_idx])
            after_t0 = "\n".join(timeline[t0_idx + 1 :])
            self.assertIn("AdmissionCheck", before_t0)
            self.assertIn("MultiKueueConfig", before_t0)
            self.assertNotIn("MultiKueueCluster", before_t0)
            self.assertIn("Secret", after_t0)
            self.assertIn("MultiKueueCluster", after_t0)
            self.assertIn("ClusterQueue", after_t0)
        finally:
            mgr_c.close()
            for wm in wrk_c.values():
                wm.close()

    def test_generated_suite_builder_invariants(self) -> None:
        suite_dir = SCRIPT_DIR.parent.parent / "testscenarios" / "self-test-multikueue"
        sys.path.insert(0, str(suite_dir))
        try:
            import generate_multikueue_self_test_suite as gen_mk  # noqa: PLC0415

            specs = gen_mk.build_all_30_scenarios()
        finally:
            if sys.path and sys.path[0] == str(suite_dir):
                sys.path.pop(0)

        self.assertEqual(len(specs), 30)
        for sp in specs:
            self.assertGreaterEqual(len(sp.workers), 2)
            self.assertLessEqual(len(sp.workers), 4)
            for ev in sp.management.workflows:
                pl = ev.get("payload") or {}
                if pl.get("objectKind") == "Pod":
                    gates = (((pl.get("object") or {}).get("spec") or {}).get("schedulingGates")) or []
                    gate_names = {g.get("name") for g in gates if isinstance(g, dict)}
                    self.assertIn("kueue.x-k8s.io/admission", gate_names)
                    self.assertNotIn("kueue.x-k8s.io/pod", gate_names)


class MultiKueueRunnerUnitTests(unittest.TestCase):
    """Entrypoint error contracts, shared configuration precedence, scraper salt, and replay bookkeeping."""

    def _mk_dir(self) -> Path:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        MultiKueueLoaderAndMetricsUnitTests._write_minimal_mk_dir(root)
        return root

    def test_runtime_value_error_is_not_reported_as_usage_error(self) -> None:
        root = self._mk_dir()
        # A ValueError raised while chambers are running (for example a JSON decode error) must propagate.
        with mock.patch.object(multikueue_replay, "_execute_run", side_effect=ValueError("boom while running")):
            with self.assertRaisesRegex(ValueError, "boom while running"):
                testrunner.main([str(root)])
        # An invalid flag value is still a usage error (argparse exit code 2).
        with self.assertRaises(SystemExit) as cm, contextlib.redirect_stderr(io.StringIO()):
            testrunner.main(["--duration", "not-a-duration", str(root)])
        self.assertEqual(cm.exception.code, 2)

    def test_unsupported_flag_combinations_are_rejected(self) -> None:
        root = self._mk_dir()
        mk27_dir = (
            SCRIPT_DIR.parent.parent
            / "testscenarios"
            / "self-test-multikueue"
            / "mk27-failure-3w-total-worker-outage-failover"
        )
        cases = (
            (["--cleanup-workloads", str(root)], "--cleanup-workloads is not supported"),
            (["--skip-chamber-deploy", "--worker-lost-timeout", "10s", str(root)], "--skip-chamber-deploy"),
            # mk27 carries a scenario Kueue Configuration, which a reused chamber would silently ignore.
            (["--skip-chamber-deploy", str(mk27_dir)], "--skip-chamber-deploy"),
        )
        for argv, expected in cases:
            err = io.StringIO()
            with self.subTest(argv=argv[:-1]), self.assertRaises(SystemExit), contextlib.redirect_stderr(err):
                testrunner.main(argv)
            self.assertIn(expected, err.getvalue())

    def test_cleanup_tears_down_every_chamber_and_reports_all_failures(self) -> None:
        root = self._mk_dir()
        attempted: list[str] = []

        class _FakeChamber:
            def __init__(self, chamber_namespace: str, **_kwargs: Any) -> None:
                self.chamber_namespace = chamber_namespace

            def cleanup_chamber(self) -> None:
                attempted.append(self.chamber_namespace)
                if self.chamber_namespace.endswith("worker-01"):
                    raise RuntimeError("namespace is not a chamber")

        with mock.patch.object(multikueue_replay, "ChamberManager", _FakeChamber):
            with self.assertRaisesRegex(RuntimeError, "utmk-worker-01: namespace is not a chamber"):
                testrunner.main(["--cleanup", "--namespace-prefix", "utmk", "--base-port", "16550", str(root)])
        self.assertEqual(sorted(attempted), ["utmk-mgr", "utmk-worker-01", "utmk-worker-02"])

    def test_plan_multikueue_chambers_addresses_and_reserved_worker_names(self) -> None:
        root = self._mk_dir()
        addrs = plan_multikueue_chambers(root, namespace_prefix="utmk", base_port=16550)
        self.assertEqual(
            [(a.cluster_key, a.chamber_namespace, a.apiserver_port) for a in addrs],
            [
                (MANAGEMENT_CLUSTER_KEY, "utmk-mgr", 16550),
                ("worker-01", "utmk-worker-01", 16551),
                ("worker-02", "utmk-worker-02", 16552),
            ],
        )
        self.assertEqual(addrs[1].secret_name, "custom-w1-sec")
        # The loader derives its chambers from the same plan, so run and cleanup always address the same ones.
        topo = load_multikueue_scenario_bundle(root, namespace_prefix="utmk", base_port=16550).topology
        self.assertEqual(
            [(w.chamber_namespace, w.apiserver_port, w.prometheus_port, w.registry_port) for w in topo.workers],
            [(a.chamber_namespace, a.apiserver_port, a.prometheus_port, a.registry_port) for a in addrs[1:]],
        )

        (root / "manager").mkdir()
        (root / "manager" / "infra.json").write_text("", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "reserved for the management cluster"):
            plan_multikueue_chambers(root)

    def test_controller_config_precedence_matches_single_chamber(self) -> None:
        parser = testrunner.build_arg_parser()
        sc_cfg = parse_kueue_configuration_payload(
            {
                "apiVersion": "config.kueue.x-k8s.io/v1beta2",
                "kind": "Configuration",
                "fairSharing": {"enable": True},
                "admissionFairSharing": {"usageHalfLifeTime": "10m", "usageSamplingInterval": "5m"},
                "multiKueue": {"workerLostTimeout": "40s"},
            },
            source_desc="test cfg",
        )

        def _resolve(argv: list[str], **kwargs: Any) -> Any:
            return resolve_chamber_controller_config(
                parser.parse_args(argv), sc_cfg, parser=parser, max_run_seconds=None, **kwargs
            )

        # FAIR_SHARING beats the scenario Configuration for every chamber, and --no-fair-sharing beats both.
        with mock.patch.dict(os.environ, {"FAIR_SHARING": "false"}):
            self.assertFalse(_resolve([]).enable_fair_sharing)
            self.assertTrue(_resolve(["--fair-sharing"]).enable_fair_sharing)
        with mock.patch.dict(os.environ):
            os.environ.pop("FAIR_SHARING", None)
            self.assertTrue(_resolve([]).enable_fair_sharing)
            self.assertFalse(_resolve(["--no-fair-sharing"]).enable_fair_sharing)

            # AdmissionFairSharing flags override single fields and keep the scenario's other fields.
            afs = _resolve(["--afs-sampling-interval", "1m"]).admission_fair_sharing
            self.assertTrue(afs.enabled)
            self.assertAlmostEqual(afs.effective_usage_sampling_interval_sec, 60.0)
            self.assertAlmostEqual(afs.effective_usage_half_life_sec, 600.0)

            # Only the management chamber resolves Configuration.multiKueue; durations scale with --speedup.
            self.assertIsNone(_resolve(["--speedup", "4"]).multi_kueue_config)
            self.assertNotIn("multi_kueue_config", _resolve([]).chamber_kwargs())
            mgr_cfg = _resolve(["--speedup", "4"], multikueue_manager=True).multi_kueue_config
            self.assertAlmostEqual(mgr_cfg.effective_worker_lost_timeout_sec, 10.0)
            cli_cfg = _resolve(
                ["--speedup", "4", "--worker-lost-timeout", "20s"], multikueue_manager=True
            ).multi_kueue_config
            self.assertAlmostEqual(cli_cfg.effective_worker_lost_timeout_sec, 5.0)

    def test_cluster_progress_completion_and_vanished_workload_grace(self) -> None:
        t0_key = ("ns", "wl-t0")
        job_wl = ("ns", "job-job-a-abc12")
        by_owner = {("ns", "job-a"): job_wl[1]}
        prog = _ClusterProgress(namespaces=["ns"], finite_init={t0_key})
        prog.submitted.append(("ns", "Job", "job-a"))

        prog.observe(set(), by_owner, {t0_key, job_wl}, now=0.0)
        self.assertFalse(prog.all_done())
        prog.observe({job_wl}, by_owner, {t0_key, job_wl}, now=1.0)
        self.assertFalse(prog.all_done(), "the finite t0 workload is still running")

        # Kueue may delete and re-create a Workload under the same name: a short absence is not completion.
        prog.observe({job_wl}, by_owner, {job_wl}, now=2.0)
        prog.observe({job_wl}, by_owner, {t0_key, job_wl}, now=3.0)
        prog.observe({job_wl}, by_owner, {job_wl}, now=4.0)
        prog.observe({job_wl}, by_owner, {job_wl}, now=4.0 + VANISHED_WORKLOAD_GRACE_SEC - 0.1)
        self.assertFalse(prog.all_done())
        # A workload that stays gone (its parent was deleted) is terminal, so replay cannot hang on it.
        prog.observe({job_wl}, by_owner, {job_wl}, now=4.0 + VANISHED_WORKLOAD_GRACE_SEC)
        self.assertTrue(prog.all_done())

        # A workload that was never observed is not presumed finished; a cancelled workflow is done.
        unseen = _ClusterProgress(namespaces=["ns"], finite_init={t0_key})
        unseen.observe(set(), {}, set(), now=0.0)
        unseen.observe(set(), {}, set(), now=1000.0)
        self.assertFalse(unseen.all_done())
        cancelled = _ClusterProgress(namespaces=["ns"], finite_init=set())
        cancelled.submitted.append(("ns", "Job", "never-admitted"))
        self.assertFalse(cancelled.all_done())
        cancelled.cancelled.add(("ns", "Job", "never-admitted"))
        self.assertTrue(cancelled.all_done())

    def test_scrapers_share_one_random_per_run_hash_salt(self) -> None:
        env_a = shared_hash_salt_env({})
        env_b = shared_hash_salt_env({})
        self.assertRegex(env_a[HASH_SALT_ENV], r"^[0-9a-f]{64}$")
        self.assertNotEqual(env_a[HASH_SALT_ENV], env_b[HASH_SALT_ENV], "the salt must differ between runs")
        self.assertEqual(shared_hash_salt_env({HASH_SALT_ENV: "operator-salt"})[HASH_SALT_ENV], "operator-salt")

        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utmk", base_port=16550)
        fake_chamber = SimpleNamespace(kubeconfig_path=Path("/nonexistent/kubeconfig"))
        federation = SimpleNamespace(manager=fake_chamber, workers={w: fake_chamber for w in mk_b.worker_order})
        args = SimpleNamespace(
            scrape_output_dir=str(root / "scrapes"),
            scraper_bin="cluster-scraper",
            scrape_hash_names=True,
            scrape_interval_sec=30,
        )
        started: list[dict[str, Any]] = []
        barriers: list[int] = []

        def _fake_start(_bin: Path, _kubeconfig: Path, out_dir: Path, **kwargs: Any) -> Any:
            started.append({"dir": out_dir.name, **kwargs})
            return SimpleNamespace(output_dir=out_dir, proc=mock.MagicMock(), log_fh=mock.MagicMock())

        def _fake_barrier(_dir: Path, _proc: Any, *, expected_multikueue_clusters: int, **_kwargs: Any) -> None:
            barriers.append(expected_multikueue_clusters)

        with (
            mock.patch.object(multikueue_replay, "resolve_scraper_binary", return_value=Path("cluster-scraper")),
            mock.patch.object(multikueue_replay, "start_cluster_scraper", side_effect=_fake_start),
            mock.patch.object(multikueue_replay, "wait_for_scraper_t0_barrier", side_effect=_fake_barrier),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            scrapers = multikueue_replay._start_scrapers(args, federation, mk_b)
        self.assertEqual(len(scrapers), 3)
        self.assertEqual([c["cluster_name"] for c in started], ["management", "worker-01", "worker-02"])
        self.assertEqual([c["dir"] for c in started], ["management", "worker-01", "worker-02"])
        salts = {c["env"][HASH_SALT_ENV] for c in started}
        self.assertEqual(len(salts), 1, "management and workers must hash with the same salt")
        self.assertRegex(salts.pop(), r"^[0-9a-f]{64}$")
        self.assertEqual(barriers, [2, 0, 0])

        # A scraper that fails its t0 barrier stops the ones already started instead of leaking them.
        with (
            mock.patch.object(multikueue_replay, "resolve_scraper_binary", return_value=Path("cluster-scraper")),
            mock.patch.object(multikueue_replay, "start_cluster_scraper", side_effect=_fake_start),
            mock.patch.object(multikueue_replay, "wait_for_scraper_t0_barrier", side_effect=RuntimeError("barrier")),
            mock.patch.object(multikueue_replay, "stop_cluster_scrapers") as m_stop,
        ):
            with self.assertRaisesRegex(RuntimeError, "barrier"):
                multikueue_replay._start_scrapers(args, federation, mk_b)
        self.assertEqual(len(m_stop.call_args.args[0]), 3)

    def test_scraper_t0_barrier_waits_for_multikueue_clusters(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            scrape_dir = Path(tmp)
            proc = mock.MagicMock()
            proc.poll.return_value = None
            lines = ['{"payload":{"kind":"Node"}}', '{"payload":{"kind":"ClusterQueue"}}']
            (scrape_dir / "infra.json").write_text("\n".join(lines), encoding="utf-8")
            with mock.patch("runner.scraper_proc.time.sleep"):
                wait_for_scraper_t0_barrier(scrape_dir, proc, expected_nodes=1, expected_cqs=1)
                with self.assertRaisesRegex(RuntimeError, "Timed out"):
                    wait_for_scraper_t0_barrier(
                        scrape_dir,
                        proc,
                        expected_nodes=1,
                        expected_cqs=1,
                        expected_multikueue_clusters=1,
                        timeout_sec=0.01,
                    )
                proc.poll.return_value = 3
                proc.returncode = 3
                with self.assertRaisesRegex(RuntimeError, "exited prematurely with code 3"):
                    wait_for_scraper_t0_barrier(scrape_dir, proc, expected_nodes=1, expected_cqs=1)

    def test_t0_pod_matching_and_placement_hosts(self) -> None:
        def _meta(name: str, labels: dict[str, str] | None = None, wl: str = "") -> dict[str, Any]:
            return {"name": name, "labels": labels or {}, "annotations": {"kueue.x-k8s.io/workload": wl} if wl else {}}

        job_pod = _meta("train-abcde", {"batch.kubernetes.io/job-name": "train"})
        sibling_pod = _meta("train-2-abcde", {"batch.kubernetes.io/job-name": "train-2"})
        js_pod = _meta("js-w-0-0-abcde", {"jobset.sigs.k8s.io/jobset-name": "js", "job-name": "js-w-0"})
        self.assertTrue(_pod_belongs_to_parent(job_pod, "Job", "train", "job-train-1a2b3"))
        # A sibling Job whose name merely starts with the parent's name must not be counted.
        self.assertFalse(_pod_belongs_to_parent(sibling_pod, "Job", "train", "job-train-1a2b3"))
        self.assertTrue(_pod_belongs_to_parent(js_pod, "JobSet", "js", ""))
        self.assertFalse(_pod_belongs_to_parent(js_pod, "Job", "js", ""))
        self.assertTrue(_pod_belongs_to_parent(_meta("anything", wl="jobset-js-9f8e7"), "JobSet", "js", "jobset-js-9f8e7"))
        self.assertTrue(_pod_belongs_to_parent(_meta("solo"), "Pod", "solo", "pod-solo-12345"))
        self.assertFalse(_pod_belongs_to_parent(_meta("solo-2", wl="pod-solo-12345"), "Pod", "solo", "pod-solo-12345"))

        nodes = {"n0": {}, "n1": {}}

        def _iwl(*placements: str) -> Any:
            return SimpleNamespace(pods=[SimpleNamespace(placement=p) for p in placements])

        self.assertEqual(_t0_placement_hosts(_iwl("n1", "n0", "n1"), nodes), ["n0", "n1"])
        # Pin only complete, known placements: a pod without a node or on an unknown node leaves it unpinned.
        self.assertEqual(_t0_placement_hosts(_iwl("n0", ""), nodes), [])
        self.assertEqual(_t0_placement_hosts(_iwl("n0", "n9"), nodes), [])
        self.assertEqual(_t0_placement_hosts(_iwl(), nodes), [])

    def test_synthesized_management_parent_keeps_replay_annotations(self) -> None:
        pod_manifest = {
            "metadata": {
                "name": "t0-pod-0",
                "annotations": {
                    "kueue-optimizer.gke.io/pod-execution-time-seconds": "12",
                    "kueue.x-k8s.io/workload": "stale",
                },
            },
            "spec": {"nodeName": "n0", "containers": [{"name": "c", "image": "pause"}]},
        }
        m_iwl = SimpleNamespace(
            raw_parent_manifest={},
            pods=[SimpleNamespace(manifest=pod_manifest), SimpleNamespace(manifest=pod_manifest)],
            owner_name="t0-job",
            owner_kind="Job",
            workload_name="job-t0-job-abc12",
            namespace="team",
            local_queue_name="lq",
        )
        doc = _build_mgr_t0_parent(m_iwl)
        self.assertEqual((doc["kind"], doc["metadata"]["name"]), ("Job", "t0-job"))
        self.assertEqual(doc["metadata"]["labels"]["kueue.x-k8s.io/queue-name"], "lq")
        self.assertEqual((doc["spec"]["suspend"], doc["spec"]["parallelism"]), (True, 2))
        self.assertEqual(doc["spec"]["managedBy"], "kueue.x-k8s.io/multikueue")
        tpl = doc["spec"]["template"]
        # Without the execution-time annotation the KWOK pod-complete stage could not time the pods.
        self.assertEqual(tpl["metadata"]["annotations"], {"kueue-optimizer.gke.io/pod-execution-time-seconds": "12"})
        self.assertNotIn("nodeName", tpl["spec"])
        self.assertEqual(tpl["spec"]["restartPolicy"], "Never")

    def test_plan_creation_batch_tiers_sequential_and_parallel(self) -> None:
        def _items(epochs: list[float]) -> list[Any]:
            return [
                SimpleNamespace(target_wall_offset_sec=0.0, creation_epoch=ep, seq=i) for i, ep in enumerate(epochs)
            ]

        # Several creation seconds in a small batch: create the earliest tier now, defer the rest.
        plan = plan_creation_batch(_items([12.0, 10.0, 10.0, 11.0]), None)
        self.assertEqual([x.creation_epoch for x in plan.create_now], [10.0, 10.0])
        self.assertEqual([x.creation_epoch for x in plan.deferred], [11.0, 12.0])
        self.assertTrue(plan.wait_next_second)
        self.assertEqual(plan.max_workers, 2)
        # Too short a run to space tiers: keep order by creating sequentially.
        plan = plan_creation_batch(_items([12.0, 10.0, 11.0]), 3.0)
        self.assertEqual(([x.creation_epoch for x in plan.create_now], plan.deferred), ([10.0, 11.0, 12.0], []))
        self.assertEqual((plan.max_workers, plan.wait_next_second), (1, False))
        # A single creation second (or a large batch) is created in parallel.
        plan = plan_creation_batch(_items([10.0] * 5), None)
        self.assertEqual((len(plan.create_now), plan.deferred, plan.max_workers), (5, [], 24))
        plan = plan_creation_batch(_items([float(i) for i in range(30)]), None)
        self.assertEqual((len(plan.create_now), plan.deferred, plan.max_workers), (30, [], 24))


if __name__ == "__main__":
    unittest.main()
