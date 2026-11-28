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

import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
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
from runner.multikueue_replay import (  # noqa: E402
    _build_psas_from_workload_spec,
    _gate_worker_pod_complete_stage,
    _normalize_kueue_pod_gates,
    _pin_parent_manifest_node_affinity,
    _pin_parent_manifest_node_selector,
    _release_t0_pod_completion_hold,
    _setup_and_activate_federation,
    _sync_pod_service_account_mounts,
)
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
    def _write_minimal_mk_dir(self, root: Path) -> None:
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

            # Verify --dry-run succeeds cleanly without contacting a cluster.
            rc = testrunner.main(["--dry-run", "--namespace-prefix", "utmk", "--base-port", "16550", str(root)])
            self.assertEqual(rc, 0)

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
                rc = testrunner.main(
                    [
                        "--dry-run",
                        "--dry-run-limit",
                        "0",
                        "--namespace-prefix",
                        f"drymk{idx + 1:02d}",
                        "--base-port",
                        str(16450 + idx * 10),
                        str(sc_dir),
                    ]
                )
                self.assertEqual(rc, 0)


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
        psas, ta_by_ps = _build_psas_from_workload_spec(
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
        psas_tas, ta_tas = _build_psas_from_workload_spec(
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
        _pin_parent_manifest_node_selector(pod_doc, "w01-node-00")
        _pin_parent_manifest_node_selector(job_doc, "w01-node-01")
        _pin_parent_manifest_node_selector(js_doc, "w01-node-02")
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
        _pin_parent_manifest_node_affinity(js_multi, ["w01-node-03", "w01-node-02", "w01-node-02"])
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
                with mock.patch("runner.multikueue_replay.time.sleep"):
                    _release_t0_pod_completion_hold(
                        fed,
                        held_pods_by_worker={"worker-01": [("mk-workloads", "p0")]},
                        saved_stages_by_worker={"worker-01": saved},
                    )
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
            def _fake_t0_mk(*_args: Any, **_kwargs: Any) -> tuple[dict[Any, Any], list[Any], dict[Any, Any]]:
                timeline.append("bootstrap_multikueue_t0")
                return {}, [], {}

            with (
                mock.patch("runner.multikueue_replay._clear_manager_multikueue_crs"),
                mock.patch(
                    "runner.multikueue_replay._gate_worker_pod_complete_stage",
                    return_value={"kind": "Stage", "metadata": {"name": "pod-complete"}, "spec": {}},
                ),
                mock.patch("runner.multikueue_replay._bootstrap_worker_local_initial_state", return_value=("worker-01", [], [])),
                mock.patch("runner.multikueue_replay._bootstrap_multikueue_initial_workloads", side_effect=_fake_t0_mk),
                mock.patch("runner.multikueue_replay.extract_worker_external_kubeconfig", return_value="apiVersion: v1\nkind: Config\n"),
                mock.patch("runner.multikueue_replay._wait_for_all_multikueue_resources_ready"),
                mock.patch("runner.multikueue_replay.time.sleep"),
            ):
                _setup_and_activate_federation(fed, mk_b)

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


if __name__ == "__main__":
    unittest.main()
