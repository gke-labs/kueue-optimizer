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
from contextlib import redirect_stdout
import dataclasses
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch


SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from chamber.constants import (  # noqa: E402
    CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS,
    DEFAULT_FLAVOR_NAME,
    MULTIKUEUE_CRDS,
    REQUIRED_KWOK_CRDS,
)
from chamber.k8s_client import ChamberK8sClientMixin  # noqa: E402
from chamber.manifests import (  # noqa: E402
    build_cluster_queue_manifest,
    build_multikueue_admission_check_manifest,
    build_multikueue_cluster_manifest,
    build_multikueue_config_manifest,
    build_multikueue_kubeconfig_secret_manifest,
    patch_kueue_integrations_frameworks_config,
)
from chamber.multikueue import (  # noqa: E402
    MultiKueueFederation,
    build_manager_chamber_manifests,
    build_multikueue_topology,
    build_worker_chamber_manifests,
    configure_multikueue_federation,
    create_multikueue_federation,
    managed_multikueue_chambers,
    verify_multikueue_connectivity,
)
from chamber.parsers import parse_k8s_quantity  # noqa: E402
from metrics.multikueue import (  # noqa: E402
    ChamberMetricsPayload,
    MultiKueueMetricsBundle,
    _snap_ts_to_grid,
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
import multikueue_demo  # noqa: E402
import multikueue_metrics_report  # noqa: E402


class MultiKueueManifestsAndClientTests(unittest.TestCase):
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

        topo = build_multikueue_topology(worker_count=2)
        fed = create_multikueue_federation(topo)
        try:
            self.assertEqual(fed.manager.kueue_integrations_frameworks, CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS)
            self.assertEqual(fed.workers["worker-01"].kueue_integrations_frameworks, CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS)
        finally:
            fed.close()


class MultiKueueTopologyAndLifecycleTests(unittest.TestCase):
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
        fed = create_multikueue_federation(
            topo,
            enable_fair_sharing=True,
            manager_chamber_kwargs={"enable_fair_sharing": False, "manage_jobs_without_queue_name": True},
            worker_chamber_kwargs={"worker-02": {"kueue_feature_gates": {"TopologyAwareScheduling": True}}},
        )
        try:
            self.assertFalse(fed.manager.enable_fair_sharing)
            self.assertTrue(fed.manager.manage_jobs_without_queue_name)
            self.assertTrue(fed.workers["worker-01"].enable_fair_sharing)
            self.assertEqual(fed.workers["worker-01"].kueue_feature_gates, {})
            self.assertEqual(fed.workers["worker-02"].kueue_feature_gates, {"TopologyAwareScheduling": True})
            self.assertEqual(
                fed.workers["worker-02"].kueue_integrations_frameworks, CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS
            )
        finally:
            fed.close()
        # A misspelt option fails loudly instead of being dropped.
        with self.assertRaises(TypeError):
            create_multikueue_federation(topo, manager_chamber_kwargs={"enable_fair_sharng": False})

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

        with self.assertRaisesRegex(RuntimeError, "boom deploying"):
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
                self._tmp_pki = Path(tempfile.mkdtemp(prefix="mk-test-pki-"))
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

            def cleanup_tmp(self):
                for p in self._tmp_pki.iterdir():
                    p.unlink()
                self._tmp_pki.rmdir()

        mgr = _FakeWireChamber(topo.manager_namespace, is_mgr=True)
        w1 = _FakeWireChamber(topo.workers[0].chamber_namespace)
        w2 = _FakeWireChamber(topo.workers[1].chamber_namespace)
        try:
            fed = MultiKueueFederation(
                topology=topo,
                manager=mgr,  # type: ignore[arg-type]
                workers={"worker-01": w1, "worker-02": w2},  # type: ignore[dict-item]
            )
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
        finally:
            mgr.cleanup_tmp()
            w1.cleanup_tmp()
            w2.cleanup_tmp()


class MultiKueueDemoDryRunTests(unittest.TestCase):
    def test_demo_dry_run_default_three_workers_and_60_jobsets_fit_single_worker(self) -> None:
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

        topo = build_multikueue_topology()
        args = multikueue_demo.build_arg_parser().parse_args([])
        jobsets, total_pods = multikueue_demo._build_demo_jobsets_for_topology(topo, args)
        self.assertEqual(len(jobsets), 60)
        self.assertGreater(total_pods, 0)
        for js in jobsets:
            rj = js["spec"]["replicatedJobs"][0]["template"]["spec"]
            pods = int(rj["parallelism"])
            res = rj["template"]["spec"]["containers"][0]["resources"]["requests"]
            cpu = parse_k8s_quantity(res["cpu"], "cpu")
            mem = parse_k8s_quantity(res["memory"], "memory")
            self.assertLessEqual(cpu, topo.workers[0].node_cpu)
            self.assertLessEqual(mem, topo.workers[0].node_memory_gb)
            self.assertLessEqual(pods * cpu, topo.min_worker_cpu)
            self.assertLessEqual(pods * mem, topo.min_worker_memory_gb)

    def test_demo_dry_run_setup_only_omits_jobsets(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = multikueue_demo.main(["--dry-run", "--setup-only", "--workers", "2"])
        self.assertEqual(rc, 0)
        out = buf.getvalue()
        self.assertIn("kueue-optimizer-mk-worker-02", out)
        self.assertNotIn("kueue-optimizer-mk-worker-03", out)
        self.assertNotIn("kind: JobSet", out)


class MultiKueueMetricsAggregationTests(unittest.TestCase):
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
        # Three workers, unaligned scrape timestamps (100/110 vs 102/112 vs 101/111)
        w1 = ChamberMetricsPayload(
            name="worker-01",
            namespace="kueue-optimizer-mk-worker-01",
            range_by_name={
                "kueue_cluster_queue_nominal_quota": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "flavor": "default-flavor", "resource": "cpu"}, [[100.0, "32"], [110.0, "32"]]),
                ],
                "kueue_cluster_queue_resource_usage": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "flavor": "default-flavor", "resource": "cpu"}, [[100.0, "16"], [110.0, "16"]]),
                ],
                "kueue_admitted_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[99.0, "0"], [120.0, "20"]]),
                ],
                "kueue_finished_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[99.0, "0"], [120.0, "20"]]),
                ],
                "kueue_evicted_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "reason": "Preempted", "priority_class": "default"}, [[99.0, "0"], [120.0, "1"]]),
                ],
                "kueue_evicted_workloads_once_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[99.0, "0"], [120.0, "1"]]),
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
                    self._range_series({"cluster_queue": "ai-lab-cq", "flavor": "default-flavor", "resource": "cpu"}, [[102.0, "32"], [112.0, "32"]]),
                ],
                "kueue_cluster_queue_resource_usage": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "flavor": "default-flavor", "resource": "cpu"}, [[102.0, "32"], [112.0, "32"]]),
                ],
                "kueue_admitted_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[99.0, "0"], [120.0, "25"]]),
                ],
                "kueue_finished_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[99.0, "0"], [120.0, "25"]]),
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
                    self._range_series({"cluster_queue": "ai-lab-cq", "flavor": "default-flavor", "resource": "cpu"}, [[101.0, "32"], [111.0, "32"]]),
                ],
                "kueue_cluster_queue_resource_usage": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "flavor": "default-flavor", "resource": "cpu"}, [[101.0, "0"], [111.0, "0"]]),
                ],
                "kueue_admitted_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[99.0, "0"], [120.0, "15"]]),
                ],
                "kueue_finished_workloads_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq"}, [[99.0, "0"], [120.0, "15"]]),
                ],
            },
            start_hist_by_name={},
            end_hist_by_name=self._hist_bundle("kueue_admission_wait_time_seconds", [5, 10, 15, 15], 65.0, 15.0),
            snapshot={"nodes": self._kwok_nodes(8), "workloads": [], "pods": []},
        )
        # 2026-11-27T00:01:40Z = 1795737700, T00:02:00Z = 1795737720
        # Test [1795737700, 1795737720] is aligned cleanly with ISO times for Section 5.4 check;
        # Prometheus mock timestamps use 100..120 -> override start/end to 1795737700..1795737720 below when testing sat.
        mgr = ChamberMetricsPayload(
            name="manager",
            namespace="kueue-optimizer-mk-mgr",
            range_by_name={
                "multikueue_workloads_dispatched_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "cluster": "worker-01"}, [[99.0, "0"], [120.0, "20"]]),
                    self._range_series({"cluster_queue": "ai-lab-cq", "cluster": "worker-02"}, [[99.0, "0"], [120.0, "25"]]),
                    self._range_series({"cluster_queue": "ai-lab-cq", "cluster": "worker-03"}, [[99.0, "0"], [120.0, "15"]]),
                ],
                "multikueue_workloads_admitted_total": [
                    self._range_series({"cluster_queue": "ai-lab-cq", "cluster": "worker-01"}, [[99.0, "0"], [120.0, "20"]]),
                    self._range_series({"cluster_queue": "ai-lab-cq", "cluster": "worker-02"}, [[99.0, "0"], [120.0, "25"]]),
                    self._range_series({"cluster_queue": "ai-lab-cq", "cluster": "worker-03"}, [[99.0, "0"], [120.0, "15"]]),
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
            start_epoch=100.0,
            end_epoch=120.0,
            query_end_epoch=120.0,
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
        # Use matching epoch window [2026-11-27T00:01:40Z, 2026-11-27T00:02:00Z] = [1795737700, 1795737720]
        from chamber.parsers import parse_rfc3339_epoch
        t_start = parse_rfc3339_epoch("2026-11-27T00:01:40Z")
        t_end = parse_rfc3339_epoch("2026-11-27T00:02:00Z")
        assert t_start is not None and t_end is not None
        bundle.start_epoch = t_start
        bundle.end_epoch = t_end

        worker_snaps, fleet_snap, prov = synthesize_multikueue_worker_snapshots(bundle)
        self.assertEqual(prov["worker-01"]["liveWorkerWorkloads"], 1)
        self.assertEqual(prov["worker-01"]["managerRecoveredAfterGc"], 0)
        self.assertEqual(prov["worker-02"]["managerRecoveredAfterGc"], 1)
        self.assertEqual(prov["worker-03"]["managerRecoveredAfterGc"], 1)
        self.assertEqual(len(worker_snaps["worker-01"]["workloads"]), 1)
        self.assertEqual(len(fleet_snap["nodes"]), 24)
        self.assertEqual(len(fleet_snap["workloads"]), 3)

        sat = aggregate_fleet_saturation(bundle)
        cpu_row = next(r for r in sat["fleetRows"] if r[0] == "cpu")
        self.assertEqual(cpu_row[1], "96 cores")
        # Completed CPU-s across 3 workloads: (8 + 16 + 8) CPUs * 10s = 320 core-s / (96*20=1920) = 16.67%
        self.assertEqual(cpu_row[2], "16.67%")
        self.assertIn("completed=3 [12 pods]", sat["fleetSubtitle"])

    def test_fleet_quota_hierarchical_cohorts_and_step2_grid(self) -> None:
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

        # Samples half a step off the grid (range queries start 1s before start_epoch) stay distinct.
        self.assertEqual(
            [_snap_ts_to_grid(ts, 1000.0, 2.0) for ts in (999.0, 1001.0, 1003.0, 1005.0)],
            [1000.0, 1002.0, 1004.0, 1006.0],
        )
        self.assertEqual([_snap_ts_to_grid(ts, 100.0, 10.0) for ts in (101.0, 112.0)], [100.0, 110.0])

    def test_worker_targets_reject_duplicates_and_empty_fleet_share(self) -> None:
        with self.assertRaisesRegex(ValueError, "must be unique"):
            build_worker_targets_from_args(worker_namespaces=["ns-1", "ns-2"], worker_cluster_names=["w", "w"])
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
        buf = io.StringIO()
        with redirect_stdout(buf):
            print_multikueue_report(report)
        printed = buf.getvalue()
        self.assertIn("MULTIKUEUE FLEET & WORKER STATISTICS REPORT", printed)
        self.assertIn("MultiKueue Dispatch & Per-Worker Load Balance", printed)
        self.assertIn("Worker Fleet Total (All)", printed)

        with tempfile.TemporaryDirectory() as td:
            out_json = Path(td) / "report.json"
            with (
                patch("multikueue_metrics_report.collect_multikueue_metrics", return_value=bundle),
                redirect_stdout(io.StringIO()),
            ):
                rc = multikueue_metrics_report.main(
                    [
                        "--namespace-prefix",
                        "kueue-optimizer-mk",
                        "--workers",
                        "3",
                        "--start-epoch",
                        "100",
                        "--end-epoch",
                        "120",
                        "--json-out",
                        str(out_json),
                    ]
                )
            self.assertEqual(rc, 0)
            loaded = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(loaded["dispatchSummary"]["totalWorkerAdmitted"], 60)

    def test_fetch_single_chamber_payload_merges_trailing_counter_instant(self) -> None:
        from metrics.multikueue import PROM_COUNTER_INSTANT_EXPR, PROM_RANGE_EXPR, WorkerTarget, _fetch_single_chamber_payload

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


if __name__ == "__main__":
    unittest.main()
