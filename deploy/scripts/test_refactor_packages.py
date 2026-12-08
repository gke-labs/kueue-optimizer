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

"""Focused unit tests for the modularized chamber, metrics, runner, and scenario_readme packages."""

from __future__ import annotations

import io
import json
from pathlib import Path
import sys
import unittest
from unittest import mock

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from chamber.cli import managed_chamber
from chamber import constants as chamber_constants
from chamber.lifecycle import ChamberManager
import demo
from metrics.aggregations import _index_quota_series_by_resource
from metrics import saturation as metrics_saturation
from metrics.saturation import (
    _aggregate_cluster_capacity,
    _index_pods_by_owner,
    completed_effective_duration,
)
from chamber.parsers import sanitize_k8s_name
from runner import validation as runner_validation
from runner.validation import (
    MAX_K8S_NAME_LEN,
    _inject_pod_execution_time_and_sanitize_workflow,
    _max_workflow_name_len,
    _prepare_kueue_or_ns_doc,
    _prepare_node_manifest,
    validate_workflow_events,
)
from scenario_readme.analysis import (
    ParsedWorkload,
    ScenarioAnalysis,
    _resolve_t0_lq_cq,
    analyze_scenario,
)
from scenario_readme.histograms import (
    render_duration_histogram,
    render_timeline_arrival_histogram,
)
from scenario_readme.render import render_scenario_readme


class ManagedChamberLifecycleTests(unittest.TestCase):
    def _make_mgr(self, ns: str = "kueue-optimizer-chamber-unit") -> ChamberManager:
        return ChamberManager(chamber_namespace=ns, apiserver_port=16480)

    def test_managed_chamber_cleans_up_on_success_when_requested(self) -> None:
        mgr = self._make_mgr()
        try:
            with (
                mock.patch.object(mgr, "deploy_chamber") as m_deploy,
                mock.patch.object(mgr, "cleanup_chamber") as m_cleanup,
                mock.patch.object(mgr, "close") as m_close,
                mock.patch("sys.stdout", new_callable=io.StringIO),
            ):
                with managed_chamber(mgr, skip_deploy=False, should_cleanup=True, initial_nodes=[{"kind": "Node"}]):
                    pass
                m_deploy.assert_called_once_with(initial_nodes=[{"kind": "Node"}])
                m_cleanup.assert_called_once()
                m_close.assert_not_called()
        finally:
            mgr.close()

    def test_managed_chamber_preserves_preexisting_namespace_on_error(self) -> None:
        mgr = self._make_mgr()
        try:
            with (
                mock.patch.object(mgr, "deploy_chamber", side_effect=RuntimeError("pre-apply fail")),
                mock.patch.object(mgr, "cleanup_chamber") as m_cleanup,
                mock.patch.object(mgr, "close") as m_close,
            ):
                with self.assertRaisesRegex(RuntimeError, "pre-apply fail"):
                    with managed_chamber(mgr, skip_deploy=False, should_cleanup=True):
                        pass
                m_cleanup.assert_not_called()
                m_close.assert_called_once()
        finally:
            mgr.close()

    def test_managed_chamber_cleans_up_newly_created_namespace_on_error_and_preserves_original_exc(self) -> None:
        mgr = self._make_mgr()
        try:
            def _deploy_and_fail(initial_nodes: object = None) -> None:
                mgr._created_namespace_in_this_run = True
                raise RuntimeError("rollout failed")

            with (
                mock.patch.object(mgr, "deploy_chamber", side_effect=_deploy_and_fail),
                mock.patch.object(mgr, "cleanup_chamber", side_effect=RuntimeError("cleanup hiccup")) as m_cleanup,
                mock.patch("sys.stdout", new_callable=io.StringIO),
                mock.patch("sys.stderr", new_callable=io.StringIO) as err_buf,
            ):
                with self.assertRaisesRegex(RuntimeError, "rollout failed"):
                    with managed_chamber(mgr, skip_deploy=False, should_cleanup=True):
                        pass
                m_cleanup.assert_called_once()
                self.assertIn("WARNING: Chamber cleanup after error failed", err_buf.getvalue())
        finally:
            mgr.close()

    def test_managed_chamber_skip_deploy_never_deploys_or_deletes_on_error(self) -> None:
        mgr = self._make_mgr()
        try:
            with (
                mock.patch.object(mgr, "deploy_chamber") as m_deploy,
                mock.patch.object(mgr, "cleanup_chamber") as m_cleanup,
                mock.patch.object(mgr, "close") as m_close,
            ):
                with self.assertRaisesRegex(RuntimeError, "connection boom"):
                    with managed_chamber(mgr, skip_deploy=True, should_cleanup=True):
                        raise RuntimeError("connection boom")
                m_deploy.assert_not_called()
                m_cleanup.assert_not_called()
                m_close.assert_called_once()
        finally:
            mgr.close()

    def test_managed_chamber_only_closes_when_cleanup_not_requested(self) -> None:
        mgr = self._make_mgr()
        try:
            with (
                mock.patch.object(mgr, "deploy_chamber") as m_deploy,
                mock.patch.object(mgr, "cleanup_chamber") as m_cleanup,
                mock.patch.object(mgr, "close") as m_close,
            ):
                with managed_chamber(mgr, skip_deploy=False, should_cleanup=False):
                    pass
                m_deploy.assert_called_once_with(initial_nodes=None)
                m_cleanup.assert_not_called()
                m_close.assert_called_once()
        finally:
            mgr.close()

    def test_managed_chamber_reused_chamber_is_torn_down_after_success_when_requested(self) -> None:
        # --skip-chamber-deploy --cleanup-after: never deploys, but a successful run still deletes the chamber
        mgr = self._make_mgr()
        try:
            with (
                mock.patch.object(mgr, "deploy_chamber") as m_deploy,
                mock.patch.object(mgr, "cleanup_chamber") as m_cleanup,
                mock.patch.object(mgr, "close") as m_close,
                mock.patch("sys.stdout", new_callable=io.StringIO),
            ):
                with managed_chamber(mgr, skip_deploy=True, should_cleanup=True):
                    pass
                m_deploy.assert_not_called()
                m_cleanup.assert_called_once()
                m_close.assert_not_called()
        finally:
            mgr.close()

    def test_demo_main_uses_managed_chamber_lifecycle_safely(self) -> None:
        # Failure BEFORE namespace creation must NOT call cleanup_chamber
        with (
            mock.patch.object(ChamberManager, "deploy_chamber", side_effect=RuntimeError("pre-apply boom")),
            mock.patch.object(ChamberManager, "cleanup_chamber") as m_cleanup,
            mock.patch("sys.stdout", new_callable=io.StringIO),
        ):
            with self.assertRaisesRegex(RuntimeError, "pre-apply boom"):
                demo.main(["--namespace", "kueue-optimizer-chamber-demo-pre", "--port", "16481"])
            m_cleanup.assert_not_called()

        # Failure AFTER namespace creation DOES call cleanup_chamber
        def _create_then_fail(self_mgr: ChamberManager, initial_nodes: object = None) -> None:
            self_mgr._created_namespace_in_this_run = True
            raise RuntimeError("demo rollout boom")

        with (
            mock.patch.object(ChamberManager, "deploy_chamber", autospec=True, side_effect=_create_then_fail),
            mock.patch.object(ChamberManager, "cleanup_chamber") as m_cleanup,
            mock.patch("sys.stdout", new_callable=io.StringIO),
        ):
            with self.assertRaisesRegex(RuntimeError, "demo rollout boom"):
                demo.main(["--namespace", "kueue-optimizer-chamber-demo-new", "--port", "16482"])
            m_cleanup.assert_called_once()

        # --skip-chamber-deploy skips deploy_chamber and preserves reused chamber
        with (
            mock.patch.object(ChamberManager, "detect_live_fair_sharing_enabled", return_value=True),
            mock.patch.object(ChamberManager, "deploy_chamber") as m_deploy,
            mock.patch.object(ChamberManager, "ensure_kwok_connection", side_effect=RuntimeError("conn boom")),
            mock.patch.object(ChamberManager, "cleanup_chamber") as m_cleanup,
            mock.patch("sys.stdout", new_callable=io.StringIO),
        ):
            with self.assertRaisesRegex(RuntimeError, "conn boom"):
                demo.main(["--skip-chamber-deploy", "--namespace", "kueue-optimizer-chamber-reuse", "--port", "16483"])
            m_deploy.assert_not_called()
            m_cleanup.assert_not_called()


class ScenarioReadmePackageBoundaryTests(unittest.TestCase):
    def test_analyze_scenario_and_render_match_committed_demo_readme(self) -> None:
        demo_dir = REPO_ROOT / "testscenarios/demo"
        analysis = analyze_scenario(demo_dir)
        self.assertIsInstance(analysis, ScenarioAnalysis)
        self.assertEqual(analysis.scenario_title, "demo")
        self.assertEqual(len(analysis.all_nodes), 10)
        self.assertEqual(len(analysis.unadmitted_wfs), 20)
        self.assertEqual(sum(w.total_pods for w in analysis.unadmitted_wfs), 154)
        self.assertEqual(analysis.total_initial_pods, 0)

        rendered = render_scenario_readme(analysis)
        committed = (demo_dir / "README.md").read_text(encoding="utf-8")
        self.assertEqual(rendered, committed)

    def test_resolve_t0_lq_cq_sanitizes_long_synthetic_local_queue_name(self) -> None:
        long_cq = "cluster-queue-" + "a" * 44  # 58 chars; appending "-init-lq" would be 66 > 62
        wf = ParsedWorkload(
            name="init-job",
            namespace="team-ns",
            kind="Job",
            workload_state="Admitted",
            arrival_epoch=100.0,
            local_queue="<none>",
            priority_class="<default>",
            priority_value=0,
            total_pods=1,
            total_requests={"cpu": 1.0},
            per_pod_requests={"cpu": 1.0},
            duration_sec=60.0,
            found_duration=True,
            annotations={},
            labels={},
            has_kueue_signal=True,
        )
        lq_name, cq_name = _resolve_t0_lq_cq(wf, lqs_by_key={}, cqs_by_name={long_cq: {}})
        expected_lq = sanitize_k8s_name(f"{long_cq}-init-lq", max_len=MAX_K8S_NAME_LEN)
        self.assertEqual(cq_name, long_cq)
        self.assertEqual(lq_name, expected_lq)
        self.assertLessEqual(len(lq_name), MAX_K8S_NAME_LEN)

    def test_histogram_renderers_align_bars_consistently(self) -> None:
        dur = render_duration_histogram("Exec", [30.0, 120.0, 180.0], max_bar_width=10)
        self.assertIn("  < 1m   (0-60s)       |     1 ( 33.3%) | █████", dur)
        self.assertIn("  1-5m   (60-300s)     |     2 ( 66.7%) | ██████████", dur)

        arr = render_timeline_arrival_histogram([0.0, 50.0, 99.0], 100.0, num_buckets=2, max_bar_width=10)
        self.assertIn("  [   0.0s -   50.0s] |     1 ( 33.3%) | █████", arr)
        self.assertIn("  [  50.0s -  100.0s] |     2 ( 66.7%) | ██████████", arr)


class MetricsSaturationHelperTests(unittest.TestCase):
    def test_aggregate_cluster_capacity_excludes_ephemeral_storage(self) -> None:
        nodes = [
            {
                "status": {
                    "allocatable": {
                        "cpu": "4",
                        "memory": "16Gi",
                        "pods": "110",
                        "google.com/tpu": "4",
                        "ephemeral-storage": "100Gi",
                    }
                }
            },
            {
                "status": {
                    "capacity": {
                        "cpu": "8",
                        "memory": "32Gi",
                        "google.com/tpu": "4",
                    }
                }
            },
        ]
        cap = _aggregate_cluster_capacity(nodes)
        self.assertAlmostEqual(cap["cpu"], 12.0)
        self.assertAlmostEqual(cap["memory"], 48.0)
        self.assertAlmostEqual(cap["google.com/tpu"], 8.0)
        self.assertNotIn("ephemeral-storage", cap)

    def test_index_pods_by_owner_skips_system_namespaces_and_indexes_labels(self) -> None:
        pods = [
            {
                "metadata": {
                    "name": "sys-pod",
                    "namespace": "infra-pods",
                    "labels": {"job-name": "ignored"},
                }
            },
            {
                "metadata": {
                    "name": "worker-0",
                    "namespace": "ai-lab",
                    "labels": {"jobset.sigs.k8s.io/jobset-name": "train-js", "job-name": "train-js-w-0"},
                    "annotations": {"kueue.x-k8s.io/workload": "jobset-train-js-12345"},
                }
            },
        ]
        indexed = _index_pods_by_owner(pods)
        self.assertNotIn(("infra-pods", "ignored"), indexed)
        self.assertEqual(len(indexed[("ai-lab", "train-js")]), 1)
        self.assertEqual(len(indexed[("ai-lab", "jobset-train-js-12345")]), 1)

    def test_completed_effective_duration_respects_window_and_cfg_cap(self) -> None:
        d_eff, d_full = completed_effective_duration(
            t_start=100.0,
            t_finish=200.0,
            start_epoch=100.0,
            end_epoch=200.0,
            cfg_dur=300.0,
        )
        self.assertAlmostEqual(d_eff, 100.0)
        self.assertAlmostEqual(d_full, 300.0)


class RunnerValidationHelperTests(unittest.TestCase):
    def test_prepare_node_manifest_and_cq_override(self) -> None:
        node = _prepare_node_manifest(
            {
                "apiVersion": "v1",
                "kind": "Node",
                "metadata": {"name": "n-0", "uid": "server-uid", "resourceVersion": "99"},
                "status": {"allocatable": {"cpu": "8", "memory": "32Gi", "pods": "110", "google.com/tpu": "4"}},
            },
            node_idx=0,
        )
        self.assertNotIn("uid", node["metadata"])
        self.assertEqual(node["metadata"]["labels"]["type"], "kwok")
        self.assertEqual(node["metadata"]["annotations"]["kueue-optimizer.gke.io/node-accel-resource"], "google.com/tpu")
        self.assertEqual(node["spec"]["podCIDR"], "10.100.0.0/24")

        cq = _prepare_kueue_or_ns_doc(
            {
                "apiVersion": "kueue.x-k8s.io/v1beta2",
                "kind": "ClusterQueue",
                "metadata": {"name": "cq-a"},
                "spec": {"preemption": {"borrowWithinCohort": {"policy": "LowerPriority"}}},
            },
            override_queueing_strategy="StrictFIFO",
            override_cq_fair_sharing_preemption=True,
        )
        self.assertEqual(cq["spec"]["queueingStrategy"], "StrictFIFO")
        self.assertEqual(cq["spec"]["fairSharing"], {"weight": 1})
        self.assertNotIn("borrowWithinCohort", cq["spec"]["preemption"])

    def test_prepare_node_manifest_preserves_full_anonymization_hashed_node_and_hostname(self) -> None:
        hashed_node = "h-0123456789abcdef0123456789abcdef"
        node = _prepare_node_manifest(
            {
                "apiVersion": "v1",
                "kind": "Node",
                "metadata": {
                    "name": hashed_node,
                    "labels": {"kubernetes.io/hostname": hashed_node},
                },
                "status": {"allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"}},
            },
            node_idx=0,
        )
        self.assertEqual(node["metadata"]["name"], hashed_node)
        self.assertEqual(node["metadata"]["labels"]["kubernetes.io/hostname"], hashed_node)

    def test_max_workflow_name_len_and_validate_workflow_events(self) -> None:
        js = {
            "spec": {
                "replicatedJobs": [
                    {"name": "workers", "replicas": 2, "template": {"spec": {"completions": 4}}}
                ]
            }
        }
        # 62 - len("-workers-1-3-abcde"): the longest generated pod-name suffix must still fit
        self.assertEqual(_max_workflow_name_len(js, "JobSet"), 44)
        self.assertEqual(_max_workflow_name_len({"spec": {}}, "Job"), 52)
        self.assertEqual(_max_workflow_name_len({}, "LeaderWorkerSet"), 45)
        self.assertEqual(_max_workflow_name_len({}, "Pod"), 62)

        # Valid Deleted event without embedded object succeeds
        validate_workflow_events(
            [
                {
                    "timestamp": "2026-10-30T12:00:00Z",
                    "eventType": "Deleted",
                    "payload": {"objectKind": "JobSet", "name": "demo-js", "namespace": "ai-lab"},
                }
            ],
            Path("workflows.json"),
        )

        # Any other event type must embed the object
        with self.assertRaisesRegex(ValueError, "missing or non-object 'payload.object'"):
            validate_workflow_events(
                [
                    {
                        "timestamp": "2026-10-30T12:00:00Z",
                        "eventType": "New",
                        "payload": {"objectKind": "JobSet", "name": "demo-js", "namespace": "ai-lab"},
                    }
                ],
                Path("workflows.json"),
            )


class MetricsQuotaIndexTests(unittest.TestCase):
    @staticmethod
    def _series(values: list, **labels: str) -> dict:
        return {"metric": labels, "values": values}

    def test_index_quota_series_by_resource_modes(self) -> None:
        series = [
            # ts=5 is before the window start, NaN is dropped
            self._series([[5, "99"], [10, "4"], [20, "8"], [30, "NaN"]], cluster_queue="cq-a", cohort="org", flavor="f1", resource="cpu"),
            # same (entity, flavor) and timestamp from a second replica: the larger sample wins
            self._series([[20, "2"]], cluster_queue="cq-a", cohort="org", flavor="f1", resource="cpu"),
            self._series([[20, "1"]], cluster_queue="cq-b", flavor="f2", resource="cpu"),
            self._series([[20, "1"]], cluster_queue="", flavor="f1", resource="cpu"),
            self._series([[20, "1"]], cluster_queue="cq-a", flavor="f1", resource=""),
        ]

        cohorts = {"cq-b": "old"}
        by_res, entities = _index_quota_series_by_resource(
            series, 10.0, "cluster_queue", record_cq_cohort=cohorts, overwrite_cq_cohort=True
        )
        self.assertEqual(
            by_res,
            {"cpu": {10.0: {("cq-a", "f1"): 4.0}, 20.0: {("cq-a", "f1"): 8.0, ("cq-b", "f2"): 1.0}}},
        )
        self.assertEqual(entities, {"cpu": {"cq-a", "cq-b"}})
        self.assertEqual(cohorts, {"cq-a": "org", "cq-b": "old"})

        # Usage series must not replace a cohort already learned from the quota series
        cohorts_from_quota = {"cq-a": "from-quota"}
        _index_quota_series_by_resource(
            series, 10.0, "cluster_queue", record_cq_cohort=cohorts_from_quota, overwrite_cq_cohort=False
        )
        self.assertEqual(cohorts_from_quota, {"cq-a": "from-quota"})

        # Fallback when no cohort_subtree series exist: cohort totals keyed by "<cluster_queue>:<flavor>"
        by_cohort, cohort_names = _index_quota_series_by_resource(
            series, 10.0, "cohort", secondary_from_cq_flavor=True
        )
        self.assertEqual(
            by_cohort,
            {"cpu": {10.0: {("org", "cq-a:f1"): 4.0}, 20.0: {("org", "cq-a:f1"): 8.0}}},
        )
        self.assertEqual(cohort_names, {"cpu": {"org"}})


class SchemaContractParityTests(unittest.TestCase):
    def test_chamber_constants_match_scraper_contract_json(self) -> None:
        raw_contract = json.loads((REPO_ROOT / "scraper" / "contract.json").read_text(encoding="utf-8"))

        self.assertEqual(chamber_constants.SCHEMA_CONTRACT, raw_contract)
        self.assertEqual(chamber_constants.CORE_SYSTEM_NAMESPACES, frozenset(raw_contract["coreSystemNamespaces"]))
        self.assertEqual(chamber_constants.CHAMBER_INFRA_NAMESPACE, raw_contract["chamberInfraNamespace"])
        self.assertEqual(chamber_constants.DEFAULT_INFRA_PODS_NAMESPACE, raw_contract["chamberInfraNamespace"])
        self.assertEqual(chamber_constants.LEAKED_RUNTIME_ANNOTATIONS, frozenset(raw_contract["leakedRuntimeAnnotations"]))
        self.assertEqual(chamber_constants.CONTRACT_EVENT_TYPES, frozenset(raw_contract["eventTypes"]))
        self.assertEqual(chamber_constants.CONTRACT_EXECUTION_EVENT_TYPES, frozenset(raw_contract["executionEventTypes"]))
        self.assertEqual(chamber_constants.CONTRACT_WORKLOAD_STATES, frozenset(raw_contract["workloadStates"]))
        self.assertEqual(chamber_constants.CONTRACT_INTERRUPTION_REASONS, frozenset(raw_contract["interruptionReasons"]))

        # Verify module-level re-exports stay wired to chamber.constants
        self.assertIs(runner_validation.SYSTEM_NAMESPACES, chamber_constants.SYSTEM_NAMESPACES)
        self.assertIs(runner_validation.LEAKED_RUNTIME_ANNOTATIONS, chamber_constants.LEAKED_RUNTIME_ANNOTATIONS)
        self.assertIs(metrics_saturation.SAT_SYSTEM_NAMESPACES, chamber_constants.SAT_SYSTEM_NAMESPACES)

    def test_system_namespace_set_memberships(self) -> None:
        expected_core = frozenset({"kube-system", "kube-public", "kube-node-lease", "kueue-system", "jobset-system"})
        self.assertEqual(chamber_constants.CORE_SYSTEM_NAMESPACES, expected_core)
        self.assertEqual(chamber_constants.SYSTEM_NAMESPACES, expected_core | {"default"})
        self.assertEqual(chamber_constants.SAT_SYSTEM_NAMESPACES, expected_core | {"infra-pods"})
        self.assertIn("default", chamber_constants.SYSTEM_NAMESPACES)
        self.assertNotIn("infra-pods", chamber_constants.SYSTEM_NAMESPACES)
        self.assertIn("infra-pods", chamber_constants.SAT_SYSTEM_NAMESPACES)
        self.assertNotIn("default", chamber_constants.SAT_SYSTEM_NAMESPACES)

    def test_validation_strips_original_owner_runtime_annotations(self) -> None:
        drifted_keys = (
            "kueue-optimizer.gke.io/original-owner-name",
            "kueue-optimizer.gke.io/original-owner-kind",
        )
        for key in drifted_keys:
            self.assertIn(key, runner_validation.LEAKED_RUNTIME_ANNOTATIONS)

        raw_job = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {
                "name": "contract-job",
                "namespace": "team-a",
                "labels": {"kueue.x-k8s.io/queue-name": "lq"},
                "annotations": {
                    "kueue-optimizer.gke.io/original-owner-name": "leaked-job",
                    "kueue-optimizer.gke.io/original-owner-kind": "Job",
                    "kueue.x-k8s.io/podset-required-topology": "rack",
                },
            },
            "spec": {
                "suspend": True,
                "parallelism": 1,
                "completions": 1,
                "template": {
                    "metadata": {
                        "annotations": {
                            "kueue-optimizer.gke.io/original-owner-name": "leaked-job",
                            "kueue-optimizer.gke.io/original-owner-kind": "Job",
                            "kueue.x-k8s.io/podset-required-topology": "rack",
                        },
                    },
                    "spec": {
                        "restartPolicy": "Never",
                        "containers": [{"name": "c", "resources": {"requests": {"cpu": "1"}}}],
                    },
                },
            },
        }
        sanitized, _ = _inject_pod_execution_time_and_sanitize_workflow(raw_job, "10", 10.0, 10.0)
        top_ann = sanitized["metadata"]["annotations"]
        tpl_ann = sanitized["spec"]["template"]["metadata"]["annotations"]
        for key in drifted_keys:
            self.assertNotIn(key, top_ann)
            self.assertNotIn(key, tpl_ann)
        self.assertEqual(top_ann.get("kueue.x-k8s.io/podset-required-topology"), "rack")
        self.assertEqual(tpl_ann.get("kueue.x-k8s.io/podset-required-topology"), "rack")


if __name__ == "__main__":
    unittest.main()
