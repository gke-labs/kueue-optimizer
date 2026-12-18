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

"""Regression tests for Round 4 tooling, scenario_readme, generator, and CI fixes."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

import yaml

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from scenario_readme import (  # noqa: E402
    analysis as sr_analysis,
    analyze_scenario,
    describe_node_group,
    generate_readme_for_scenario,
)


def _write_jsonl(path: Path, records: list[dict]) -> None:
    path.write_text(
        "\n".join(json.dumps(r, separators=(",", ":")) for r in records) + ("\n" if records else ""),
        encoding="utf-8",
    )


def _make_node(
    name: str,
    *,
    cpu: str = "16",
    memory: str = "64Gi",
    pods: str = "110",
    tpu: str | None = None,
    extra_labels: dict[str, str] | None = None,
) -> dict:
    cap = {"cpu": cpu, "memory": memory, "pods": pods}
    if tpu is not None:
        cap["google.com/tpu"] = tpu
    labels = {"kubernetes.io/hostname": name, "type": "kwok"}
    if extra_labels:
        labels.update(extra_labels)
    return {
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {"name": name, "labels": labels},
        "status": {"capacity": dict(cap), "allocatable": dict(cap)},
    }


def _make_job(
    name: str,
    ns: str,
    *,
    lq: str = "",
    cpu: str = "2",
    memory: str = "4Gi",
    annotations: dict | None = None,
) -> dict:
    labels: dict[str, str] = {}
    if lq:
        labels["kueue.x-k8s.io/queue-name"] = lq
    meta: dict = {"name": name, "namespace": ns, "labels": labels}
    if annotations is not None:
        meta["annotations"] = annotations
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": meta,
        "spec": {
            "suspend": True,
            "parallelism": 1,
            "template": {
                "spec": {
                    "restartPolicy": "Never",
                    "containers": [
                        {
                            "name": "c",
                            "image": "registry.k8s.io/pause:3.10",
                            "resources": {"requests": {"cpu": cpu, "memory": memory}},
                        }
                    ],
                }
            },
        },
    }


class ScenarioReadmeAggregatedPodsAndZeroNodeTests(unittest.TestCase):
    """Tests for PR #57/#58 aggregatedPodCount and 0-node MultiKueue management READMEs."""

    def test_aggregated_pod_count_totals_and_separate_profile_rendering(self) -> None:
        t0 = "2026-08-01T00:00:00Z"
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp) / "pr57-agg"
            sc_dir.mkdir()
            infra = [
                {"timestamp": t0, "eventType": "New", "payload": _make_node("n-0")},
                {"timestamp": t0, "eventType": "New", "payload": _make_node("n-1")},
                {
                    "timestamp": t0,
                    "eventType": "New",
                    "payload": {
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "name": "unmanaged-pods-n-0",
                        "namespace": "infra-pods",
                        "placement": "n-0",
                        "schedulingTime": t0,
                        "aggregatedPodCount": 14,
                        "resourceRequest": {"cpu": "2500m", "memory": "5Gi"},
                    },
                },
                {
                    "timestamp": t0,
                    "eventType": "New",
                    "payload": {
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "name": "unmanaged-pods-n-1",
                        "namespace": "infra-pods",
                        "placement": "n-1",
                        "schedulingTime": t0,
                        "aggregatedPodCount": 9,
                        "resourceRequest": {"cpu": "1800m", "memory": "3Gi"},
                    },
                },
                {
                    "timestamp": t0,
                    "eventType": "New",
                    "payload": {
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "name": "workload-pod-0",
                        "namespace": "team-a",
                        "placement": "n-0",
                        "schedulingTime": t0,
                        "resourceRequest": {"cpu": "4", "memory": "16Gi"},
                    },
                },
            ]
            _write_jsonl(sc_dir / "infra.json", infra)
            _write_jsonl(sc_dir / "workflows.json", [])
            _write_jsonl(sc_dir / "execution-time.json", [])

            a = analyze_scenario(sc_dir)
            self.assertEqual(a.total_initial_pods, 24)
            self.assertEqual(a.aggregated_initial_node_records, 2)
            self.assertEqual(a.aggregated_initial_pods, 23)
            self.assertAlmostEqual(a.init_pod_requests_sum["pods"], 24.0)
            self.assertAlmostEqual(a.init_pod_requests_sum["cpu"], 8.3)
            self.assertAlmostEqual(a.init_pod_requests_sum["memory"], 24.0)
            self.assertEqual(a.init_nodes_used["n-0"], 15)
            self.assertEqual(a.init_nodes_used["n-1"], 9)
            self.assertEqual(a.init_ns_counts["infra-pods"], 23)
            self.assertEqual(a.init_ns_counts["team-a"], 1)
            self.assertEqual(a.init_pod_infinite_count, 24)
            # Individual profile table must contain only the non-aggregated pod, not per-node sums.
            self.assertEqual(dict(a.init_pod_profiles), {(("cpu", "4"), ("memory", "16Gi")): 1})

            md = generate_readme_for_scenario(sc_dir)
            self.assertIn("**24** pods across **2** / 2 nodes", md)
            self.assertIn("includes 23 unmanaged pod(s) from 2 per-node aggregate record(s)", md)
            self.assertIn("`infra-pods`: **23** (includes `23` via `2` per-node aggregate record(s))", md)
            self.assertIn("**2** node aggregate record(s) representing **23** unmanaged pod(s)", md)
            self.assertNotIn("`cpu: 2500m`", md)
            self.assertNotIn("`cpu: 1800m`", md)
            self.assertIn("| `pods` | **24** | 220 | 196 | **10.91%** |", md)

    def test_aggregated_pods_only_renders_without_individual_profile_table(self) -> None:
        t0 = "2026-08-01T00:00:00Z"
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp) / "agg-only"
            sc_dir.mkdir()
            _write_jsonl(
                sc_dir / "infra.json",
                [
                    {"timestamp": t0, "eventType": "New", "payload": _make_node("n-0")},
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "payload": {
                            "apiVersion": "v1",
                            "kind": "Pod",
                            "name": "unmanaged-pods-n-0",
                            "namespace": "infra-pods",
                            "placement": "n-0",
                            "schedulingTime": t0,
                            "aggregatedPodCount": 8,
                            "resourceRequest": {"cpu": "500m", "memory": "1Gi"},
                        },
                    },
                ],
            )
            _write_jsonl(sc_dir / "workflows.json", [])
            _write_jsonl(sc_dir / "execution-time.json", [])

            a = analyze_scenario(sc_dir)
            self.assertEqual(a.total_initial_pods, 8)
            self.assertEqual(a.init_pod_profiles, {})
            md = generate_readme_for_scenario(sc_dir)
            self.assertIn("All initial pods are represented by per-node unmanaged aggregates", md)
            self.assertNotIn("| Rank | Initial Pod Resource Request Profile |", md)

    def test_zero_node_multikueue_management_suppresses_phantom_t0_pods_and_sets_title(self) -> None:
        mk09_mgr = REPO_ROOT / "testscenarios/self-test-multikueue/mk09-t0-3w-infinite-t0-duration-cutoff/management"
        a = analyze_scenario(mk09_mgr)
        self.assertEqual(a.total_node_count, 0)
        self.assertEqual(a.total_initial_pods, 0)
        self.assertEqual(a.synthesized_initial_pods, 0)
        self.assertEqual(a.scenario_title, "mk09-t0-3w-infinite-t0-duration-cutoff — management")

        md = generate_readme_for_scenario(mk09_mgr)
        self.assertIn("# Test Scenario Summary: `mk09-t0-3w-infinite-t0-duration-cutoff — management`", md)
        self.assertIn("| `nodes` | **0** | **0** | `0` |", md)
        self.assertIn("**0** pods across **0** / 0 nodes", md)
        self.assertNotIn("synthesized from pre-admitted", md)

    def test_table_4_1_includes_init_pod_only_resource_keys_absent_from_cluster_cap(self) -> None:
        t0 = "2026-08-01T00:00:00Z"
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp) / "init-only-tpu"
            sc_dir.mkdir()
            _write_jsonl(
                sc_dir / "infra.json",
                [
                    {"timestamp": t0, "eventType": "New", "payload": _make_node("n-0")},
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "payload": {
                            "apiVersion": "v1",
                            "kind": "Pod",
                            "name": "p-tpu-0",
                            "namespace": "team-a",
                            "placement": "n-0",
                            "schedulingTime": t0,
                            "resourceRequest": {"cpu": "4", "memory": "16Gi", "google.com/tpu": "4"},
                        },
                    },
                ],
            )
            _write_jsonl(sc_dir / "workflows.json", [])
            _write_jsonl(sc_dir / "execution-time.json", [])

            md = generate_readme_for_scenario(sc_dir)
            self.assertIn("| `google.com/tpu` | **4** |", md)


class ScenarioReadmeNamespaceScopeAndP2FixesTests(unittest.TestCase):
    """Tests for manageJobsWithoutQueueName scope, hashed nodepools, PodGroup/Deployment/Priority/Render P2s."""

    def test_manage_jobs_without_queue_name_and_namespace_selector_scope(self) -> None:
        t0 = "2026-08-01T00:00:00Z"
        t1 = "2026-08-01T00:00:05Z"
        with tempfile.TemporaryDirectory() as tmp:
            # Default selector: manages `default`, excludes `infra-pods` and `kube-system`.
            sc_def = Path(tmp) / "mjwq-default"
            sc_def.mkdir()
            _write_jsonl(
                sc_def / "infra.json",
                [
                    {"timestamp": t0, "eventType": "New", "payload": _make_node("n-0")},
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "payload": {
                            "apiVersion": "config.kueue.x-k8s.io/v1beta2",
                            "kind": "Configuration",
                            "manageJobsWithoutQueueName": True,
                        },
                    },
                ],
            )
            _write_jsonl(
                sc_def / "workflows.json",
                [
                    {
                        "timestamp": t1,
                        "eventType": "New",
                        "workloadState": "NotAdmitted",
                        "payload": {
                            "objectKind": "Job",
                            "name": "j-default",
                            "namespace": "default",
                            "object": _make_job("j-default", "default"),
                        },
                    },
                    {
                        "timestamp": t1,
                        "eventType": "New",
                        "workloadState": "NotAdmitted",
                        "payload": {
                            "objectKind": "Job",
                            "name": "j-infra",
                            "namespace": "infra-pods",
                            "object": _make_job("j-infra", "infra-pods"),
                        },
                    },
                    {
                        "timestamp": t1,
                        "eventType": "New",
                        "workloadState": "NotAdmitted",
                        "payload": {
                            "objectKind": "Job",
                            "name": "j-sys",
                            "namespace": "kube-system",
                            "object": _make_job("j-sys", "kube-system"),
                        },
                    },
                ],
            )
            _write_jsonl(sc_def / "execution-time.json", [])
            a_def = analyze_scenario(sc_def)
            self.assertEqual([w.name for w in a_def.unadmitted_wfs], ["j-default"])
            md_def = generate_readme_for_scenario(sc_def)
            self.assertIn("`manageJobsWithoutQueueName`: `true`", md_def)

            # Explicit managedJobsNamespaceSelector restricts scope by Namespace label.
            sc_sel = Path(tmp) / "mjwq-selector"
            sc_sel.mkdir()
            _write_jsonl(
                sc_sel / "infra.json",
                [
                    {"timestamp": t0, "eventType": "New", "payload": _make_node("n-0")},
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "payload": {
                            "apiVersion": "v1",
                            "kind": "Namespace",
                            "metadata": {"name": "team-opt-in", "labels": {"kueue-managed": "true"}},
                        },
                    },
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "payload": {
                            "apiVersion": "v1",
                            "kind": "Namespace",
                            "metadata": {"name": "default"},
                        },
                    },
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "payload": {
                            "apiVersion": "config.kueue.x-k8s.io/v1beta2",
                            "kind": "Configuration",
                            "manageJobsWithoutQueueName": True,
                            "managedJobsNamespaceSelector": {"matchLabels": {"kueue-managed": "true"}},
                        },
                    },
                ],
            )
            _write_jsonl(
                sc_sel / "workflows.json",
                [
                    {
                        "timestamp": t1,
                        "eventType": "New",
                        "workloadState": "NotAdmitted",
                        "payload": {
                            "objectKind": "Job",
                            "name": "j-opt-in",
                            "namespace": "team-opt-in",
                            "object": _make_job("j-opt-in", "team-opt-in"),
                        },
                    },
                    {
                        "timestamp": t1,
                        "eventType": "New",
                        "workloadState": "NotAdmitted",
                        "payload": {
                            "objectKind": "Job",
                            "name": "j-default-excluded",
                            "namespace": "default",
                            "object": _make_job("j-default-excluded", "default"),
                        },
                    },
                ],
            )
            _write_jsonl(sc_sel / "execution-time.json", [])
            a_sel = analyze_scenario(sc_sel)
            self.assertEqual([w.name for w in a_sel.unadmitted_wfs], ["j-opt-in"])
            md_sel = generate_readme_for_scenario(sc_sel)
            self.assertIn("`managedJobsNamespaceSelector`: `kueue-managed=true`", md_sel)

    def test_hashed_nodepool_and_reservation_labels_group_identical_nodes(self) -> None:
        t0 = "2026-08-01T00:00:00Z"
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp) / "hashed-pools"
            sc_dir.mkdir()
            h_pool_a = "h-" + "a" * 32
            h_pool_b = "h-" + "b" * 32
            h_res_a = "h-" + "1" * 32
            h_res_b = "h-" + "2" * 32
            n0 = _make_node(
                "h-" + "c" * 32,
                extra_labels={
                    "node.kubernetes.io/instance-type": "c4-standard-32",
                    "cloud.google.com/gke-nodepool": h_pool_a,
                    "cloud.google.com/reservation-name": h_res_a,
                    "custom/opaque-id": "h-" + "0" * 32,
                },
            )
            n1 = _make_node(
                "h-" + "d" * 32,
                extra_labels={
                    "node.kubernetes.io/instance-type": "c4-standard-32",
                    "cloud.google.com/gke-nodepool": h_pool_b,
                    "cloud.google.com/reservation-name": h_res_b,
                    "custom/opaque-id": "h-" + "0" * 32,
                },
            )
            _write_jsonl(
                sc_dir / "infra.json",
                [
                    {"timestamp": t0, "eventType": "New", "payload": n0},
                    {"timestamp": t0, "eventType": "New", "payload": n1},
                ],
            )
            _write_jsonl(sc_dir / "workflows.json", [])
            _write_jsonl(sc_dir / "execution-time.json", [])

            a = analyze_scenario(sc_dir)
            self.assertEqual(len(a.node_groups), 1)
            title = describe_node_group(a.node_groups[0][0], 0, a.node_groups[0])
            self.assertIn("pool=`h-*` (2 pools)", title)
            # All-digit 32-hex digest on non-pool label must NOT be mangled to h-*.
            self.assertEqual(
                sr_analysis._normalize_group_label_value("custom/opaque-id", "h-" + "0" * 32),
                "h-" + "0" * 32,
            )

    def test_podgroup_member_duration_fallback_gi_priority_typeerror_and_multiple_topologies(self) -> None:
        t0 = "2026-08-01T00:00:00Z"
        t1 = "2026-08-01T00:00:05Z"
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp) / "p2-bundle"
            sc_dir.mkdir()
            _write_jsonl(
                sc_dir / "infra.json",
                [
                    {"timestamp": t0, "eventType": "New", "payload": _make_node("n-0")},
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "payload": {
                            "apiVersion": "kueue.x-k8s.io/v1beta2",
                            "kind": "Topology",
                            "metadata": {"name": "topo-a"},
                            "spec": {"levels": [{"nodeLabel": "kubernetes.io/hostname"}]},
                        },
                    },
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "payload": {
                            "apiVersion": "kueue.x-k8s.io/v1beta2",
                            "kind": "Topology",
                            "metadata": {"name": "topo-b"},
                            "spec": {"levels": [{"nodeLabel": "kubernetes.io/hostname"}]},
                        },
                    },
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "payload": {
                            "apiVersion": "v1",
                            "kind": "ResourceFlavor",
                            "metadata": {"name": "rf-plain"},
                            "spec": {},
                        },
                    },
                    # Initial pod without resourceRequest -> fallback spec parser must format memory with Gi.
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "payload": {
                            "apiVersion": "v1",
                            "kind": "Pod",
                            "name": "spec-only-pod",
                            "namespace": "team-a",
                            "placement": "n-0",
                            "schedulingTime": t0,
                            "spec": {
                                "nodeName": "n-0",
                                "containers": [
                                    {"name": "c", "resources": {"requests": {"cpu": "2", "memory": "16Gi"}}}
                                ],
                            },
                        },
                    },
                ],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    # PodGroup member 0 lacks duration annotation; member 1 has 45s.
                    {
                        "timestamp": t1,
                        "eventType": "New",
                        "workloadState": "NotAdmitted",
                        "payload": {
                            "objectKind": "Pod",
                            "name": "pg-m-0",
                            "namespace": "team-a",
                            "localQueueName": "lq-main",
                            "object": {
                                "apiVersion": "v1",
                                "kind": "Pod",
                                "metadata": {
                                    "name": "pg-m-0",
                                    "namespace": "team-a",
                                    "labels": {"kueue.x-k8s.io/queue-name": "lq-main"},
                                    "annotations": {
                                        "kueue.x-k8s.io/pod-group-name": "pg-dur",
                                        "kueue.x-k8s.io/pod-group-total-count": "2",
                                        "kueue-optimizer.gke.io/priority": "100",
                                    },
                                },
                                "spec": {
                                    "containers": [
                                        {"name": "c", "resources": {"requests": {"cpu": "1", "memory": "2Gi"}}}
                                    ]
                                },
                            },
                        },
                    },
                    {
                        "timestamp": t1,
                        "eventType": "New",
                        "workloadState": "NotAdmitted",
                        "payload": {
                            "objectKind": "Pod",
                            "name": "pg-m-1",
                            "namespace": "team-a",
                            "localQueueName": "lq-main",
                            "object": {
                                "apiVersion": "v1",
                                "kind": "Pod",
                                "metadata": {
                                    "name": "pg-m-1",
                                    "namespace": "team-a",
                                    "labels": {"kueue.x-k8s.io/queue-name": "lq-main"},
                                    "annotations": {
                                        "kueue.x-k8s.io/pod-group-name": "pg-dur",
                                        "kueue.x-k8s.io/pod-group-total-count": "2",
                                        "kueue-optimizer.gke.io/pod-execution-time-seconds": "45",
                                    },
                                },
                                "spec": {
                                    "containers": [
                                        {"name": "c", "resources": {"requests": {"cpu": "1", "memory": "2Gi"}}}
                                    ]
                                },
                            },
                        },
                    },
                    # Job with None priority annotation must not raise TypeError.
                    {
                        "timestamp": t1,
                        "eventType": "New",
                        "workloadState": "NotAdmitted",
                        "payload": {
                            "objectKind": "Job",
                            "name": "j-none-prio",
                            "namespace": "team-a",
                            "localQueueName": "lq-main",
                            "object": _make_job(
                                "j-none-prio",
                                "team-a",
                                lq="lq-main",
                                annotations={"kueue-optimizer.gke.io/priority": None},
                            ),
                        },
                    },
                ],
            )
            _write_jsonl(sc_dir / "execution-time.json", [])

            with mock.patch.object(
                sr_analysis,
                "extract_workflow_podset_shapes",
                wraps=sr_analysis.extract_workflow_podset_shapes,
            ) as m_shapes:
                a = analyze_scenario(sc_dir)
                # 3 workflow New events -> exactly 3 calls (not 6!).
                self.assertEqual(m_shapes.call_count, 3)

            pg_wf = next(w for w in a.unadmitted_wfs if w.name == "pg-dur")
            self.assertAlmostEqual(pg_wf.duration_sec, 45.0)
            self.assertTrue(pg_wf.found_duration)
            self.assertEqual(pg_wf.priority_value, 100)
            self.assertIn((("cpu", "2"), ("memory", "16Gi")), a.init_pod_profiles)

            md = generate_readme_for_scenario(sc_dir)
            self.assertIn("### 3.1 Topology `topo-a`", md)
            self.assertIn("### 3.2 Topology `topo-b`", md)
            self.assertIn("`memory: 16Gi`", md)
            self.assertIn("| `<default>` | `100` |", md)
            self.assertNotIn("`*(none)*`", md)
            self.assertNotIn("`*(undeclared)*`", md)

    def test_deployment_update_events_and_empty_workload_quantiles(self) -> None:
        st81 = REPO_ROOT / "testscenarios/self-tests/st81-deployment-scale-up-headroom"
        a81 = analyze_scenario(st81)
        self.assertAlmostEqual(a81.test_length_sec, 10.0)
        self.assertEqual(len(a81.deployment_update_events), 1)
        self.assertEqual(a81.unadmitted_wfs[0].peak_replicas, 6)
        md81 = generate_readme_for_scenario(st81)
        self.assertIn("peak 6 after `ScaleUp`", md81)
        self.assertIn("`Deployment` `Update` event(s) (1 `ScaleUp`)", md81)
        self.assertNotIn("--speedup 0.008", md81)

        # Empty unadmitted workloads -> n/a quantiles and no `gang size min=0`.
        t0 = "2026-08-01T00:00:00Z"
        with tempfile.TemporaryDirectory() as tmp:
            sc_empty = Path(tmp) / "empty-wfs"
            sc_empty.mkdir()
            _write_jsonl(sc_empty / "infra.json", [{"timestamp": t0, "eventType": "New", "payload": _make_node("n-0")}])
            _write_jsonl(sc_empty / "workflows.json", [])
            _write_jsonl(sc_empty / "execution-time.json", [])
            md_empty = generate_readme_for_scenario(sc_empty)
            self.assertIn("| **Execution Duration Quantiles** | n/a |", md_empty)
            self.assertNotIn("gang size min=0", md_empty)

    def test_deployment_pure_state_transition_update_is_ignored(self) -> None:
        t0 = "2026-08-01T00:00:00Z"
        t_admit = "2026-08-01T00:05:00Z"  # t0 + 300s
        dep_obj = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "dep-st",
                "namespace": "team-a",
                "creationTimestamp": t0,
                "labels": {"kueue.x-k8s.io/queue-name": "lq-main"},
            },
            "spec": {
                "replicas": 2,
                "selector": {"matchLabels": {"app": "dep-st"}},
                "template": {
                    "metadata": {"labels": {"app": "dep-st"}},
                    "spec": {
                        "containers": [
                            {"name": "c", "resources": {"requests": {"cpu": "2", "memory": "4Gi"}}}
                        ]
                    },
                },
            },
        }
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp) / "dep-state-transition"
            sc_dir.mkdir()
            _write_jsonl(sc_dir / "infra.json", [{"timestamp": t0, "eventType": "New", "payload": _make_node("n-0")}])
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "workloadState": "NotAdmitted",
                        "payload": {
                            "objectKind": "Deployment",
                            "name": "dep-st",
                            "namespace": "team-a",
                            "creationTime": t0,
                            "localQueueName": "lq-main",
                            "replicas": 2,
                            "object": dep_obj,
                        },
                    },
                    {
                        "timestamp": t_admit,
                        "eventType": "Update",
                        "workloadState": "Admitted",
                        "payload": {
                            "objectKind": "Deployment",
                            "name": "dep-st",
                            "namespace": "team-a",
                            "creationTime": t0,
                            "localQueueName": "lq-main",
                            "replicas": 2,
                            "updateTypes": ["StateTransition"],
                            "object": dep_obj,
                        },
                    },
                ],
            )
            _write_jsonl(sc_dir / "execution-time.json", [])

            a = analyze_scenario(sc_dir)
            self.assertAlmostEqual(a.test_length_sec, 0.0)
            self.assertEqual(a.deployment_update_events, [])

    def test_unmanaged_and_pre_t0_deleted_deployment_updates_are_excluded(self) -> None:
        t0 = "2026-08-01T00:00:00Z"
        t_j2 = "2026-08-01T00:01:00Z"  # t0 + 60s
        t_late_upd = "2026-08-01T01:00:00Z"  # t0 + 3600s
        coredns_new = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "coredns", "namespace": "kube-system", "creationTimestamp": t0},
            "spec": {
                "replicas": 2,
                "selector": {"matchLabels": {"k8s-app": "kube-dns"}},
                "template": {
                    "metadata": {"labels": {"k8s-app": "kube-dns"}},
                    "spec": {
                        "containers": [
                            {"name": "coredns", "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}}}
                        ]
                    },
                },
            },
        }
        coredns_upd = {
            **coredns_new,
            "spec": {**coredns_new["spec"], "replicas": 4},
        }
        pre_dep_new = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "pre-dep",
                "namespace": "team-a",
                "creationTimestamp": t0,
                "labels": {"kueue.x-k8s.io/queue-name": "lq-main"},
            },
            "spec": {
                "replicas": 1,
                "selector": {"matchLabels": {"app": "pre-dep"}},
                "template": {
                    "metadata": {"labels": {"app": "pre-dep"}},
                    "spec": {"containers": [{"name": "c", "resources": {"requests": {"cpu": "1"}}}]},
                },
            },
        }
        pre_dep_upd = {**pre_dep_new, "spec": {**pre_dep_new["spec"], "replicas": 2}}

        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp) / "unmanaged-dep-upd"
            sc_dir.mkdir()
            _write_jsonl(
                sc_dir / "infra.json",
                [
                    {"timestamp": t0, "eventType": "New", "payload": _make_node("n-0", cpu="4", memory="16Gi")},
                ],
            )
            _write_jsonl(
                sc_dir / "workflows.json",
                [
                    # Pre-t0 Kueue Deployment deleted at t0: its ScaleUp must be excluded too.
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "workloadState": "Admitted",
                        "payload": {
                            "objectKind": "Deployment",
                            "name": "pre-dep",
                            "namespace": "team-a",
                            "creationTime": t0,
                            "localQueueName": "lq-main",
                            "replicas": 1,
                            "object": pre_dep_new,
                        },
                    },
                    {
                        "timestamp": t0,
                        "eventType": "Update",
                        "workloadState": "Admitted",
                        "payload": {
                            "objectKind": "Deployment",
                            "name": "pre-dep",
                            "namespace": "team-a",
                            "creationTime": t0,
                            "localQueueName": "lq-main",
                            "replicas": 2,
                            "updateTypes": ["ScaleUp"],
                            "object": pre_dep_upd,
                        },
                    },
                    {
                        "timestamp": t0,
                        "eventType": "Deleted",
                        "payload": {"objectKind": "Deployment", "name": "pre-dep", "namespace": "team-a"},
                    },
                    # Unmanaged kube-system/coredns Deployment with ScaleUp at t0 + 3600s.
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "workloadState": "Admitted",
                        "payload": {
                            "objectKind": "Deployment",
                            "name": "coredns",
                            "namespace": "kube-system",
                            "creationTime": t0,
                            "replicas": 2,
                            "object": coredns_new,
                        },
                    },
                    # Two Kueue Jobs running 30s each across a 60s arrival window -> 100% CPU saturation.
                    {
                        "timestamp": t0,
                        "eventType": "New",
                        "workloadState": "NotAdmitted",
                        "payload": {
                            "objectKind": "Job",
                            "name": "j-1",
                            "namespace": "team-a",
                            "creationTime": t0,
                            "localQueueName": "lq-main",
                            "object": _make_job(
                                "j-1",
                                "team-a",
                                lq="lq-main",
                                cpu="4",
                                memory="8Gi",
                                annotations={"kueue-optimizer.gke.io/pod-execution-time-seconds": "30"},
                            ),
                        },
                    },
                    {
                        "timestamp": t_j2,
                        "eventType": "New",
                        "workloadState": "NotAdmitted",
                        "payload": {
                            "objectKind": "Job",
                            "name": "j-2",
                            "namespace": "team-a",
                            "creationTime": t_j2,
                            "localQueueName": "lq-main",
                            "object": _make_job(
                                "j-2",
                                "team-a",
                                lq="lq-main",
                                cpu="4",
                                memory="8Gi",
                                annotations={"kueue-optimizer.gke.io/pod-execution-time-seconds": "30"},
                            ),
                        },
                    },
                    {
                        "timestamp": t_late_upd,
                        "eventType": "Update",
                        "workloadState": "Admitted",
                        "payload": {
                            "objectKind": "Deployment",
                            "name": "coredns",
                            "namespace": "kube-system",
                            "creationTime": t0,
                            "replicas": 4,
                            "updateTypes": ["ScaleUp"],
                            "object": coredns_upd,
                        },
                    },
                ],
            )
            _write_jsonl(sc_dir / "execution-time.json", [])

            a = analyze_scenario(sc_dir)
            self.assertAlmostEqual(a.test_length_sec, 60.0)
            self.assertAlmostEqual(a.saturation_pct(a.unadmitted_wfs, "cpu") or 0.0, 100.0)
            self.assertEqual(a.deployment_update_events, [])
            md = generate_readme_for_scenario(sc_dir)
            self.assertNotIn("Deployment Lifecycle Updates", md)
            self.assertNotIn("Update` event(s)", md)


class ScenarioReadmeSpeedupFidelityTests(unittest.TestCase):
    """Generated scenario READMEs apply the trace-content `--speedup` limits from SPEEDUP.md."""

    def test_sample_scrape_limits_classification_and_readme_rows(self) -> None:
        scenario_dir = REPO_ROOT / "testscenarios" / "sample-scrape"
        analysis = analyze_scenario(scenario_dir)
        limits = analysis.speedup_fidelity_limits()
        assert limits is not None
        self.assertAlmostEqual(limits["workloads_per_sec"], 4000 / 21600.0)
        self.assertEqual(
            {tier: cap["binding"] for tier, cap in limits["tiers"].items()},
            {"decision-grade": "workload arrival rate", "screening": "workload arrival rate"},
        )
        self.assertAlmostEqual(limits["tiers"]["decision-grade"]["max_speedup"], 21.6)
        self.assertAlmostEqual(limits["tiers"]["screening"]["max_speedup"], 35.1)

        cases = {
            "slow-down is not classified": (0.5, None),
            "native speed is not classified": (1.0, None),
            "below the decision-grade limit": (20.0, "decision-grade"),
            "at the decision-grade limit rounded down": (21.0, "decision-grade"),
            "between floored and raw decision-grade cap": (21.4, "screening"),
            "between the limits": (24.0, "screening"),
            "at the screening limit rounded down": (35.0, "screening"),
            "between floored and raw screening cap": (35.05, "smoke-only"),
            "above the screening limit": (36.0, "smoke-only"),
            "far above the screening limit": (144.0, "smoke-only"),
        }
        for name, (speedup, want) in cases.items():
            with self.subTest(name):
                self.assertEqual(analysis.classify_speedup_fidelity(speedup), want)

        readme = generate_readme_for_scenario(scenario_dir)
        self.assertNotIn("Recommended", readme)
        self.assertIn("`--speedup 144.0 --duration 5m` *(smoke-only)*", readme)
        self.assertIn("`--speedup 72.00 --duration 10m` *(smoke-only)*", readme)
        self.assertIn("decision-grade: `--speedup <= 21` *(limited by workload arrival rate)*", readme)
        self.assertIn("screening: `--speedup <= 35` *(limited by workload arrival rate)*", readme)
        self.assertIn("| **decision-grade** | `--speedup 21` | workload arrival rate | `--duration 1029s` (`17.1m`) |", readme)
        self.assertIn("| **screening** | `--speedup 35` | workload arrival rate | `--duration 618s` (`10.3m`) |", readme)

    def test_plans_without_time_compression_are_not_classified(self) -> None:
        scenario_dir = REPO_ROOT / "testscenarios" / "demo"
        analysis = analyze_scenario(scenario_dir)
        for target_sec, label in ((300.0, "5m"), (600.0, "10m")):
            with self.subTest(label):
                plan = analysis.build_target_window_plan(target_sec, label)
                assert plan is not None
                self.assertLessEqual(plan["speedup"], 1.0)
                self.assertIsNone(plan["fidelity"])

        # The demo arrival window (0.3s) is too short for an average arrival rate, so only durations limit it.
        limits = analysis.speedup_fidelity_limits()
        assert limits is not None
        self.assertIsNone(limits["workloads_per_sec"])
        self.assertIsNone(limits["pods_per_sec"])
        self.assertEqual(limits["tiers"]["screening"]["binding"], "harmonic-mean job duration")

        readme = generate_readme_for_scenario(scenario_dir)
        self.assertNotIn("Recommended", readme)
        self.assertNotIn("Time-Compression Fidelity", readme)
        self.assertNotIn("Trace-Content Limits", readme)

    def test_sub_1x_caps_use_any_time_compressed_smoke_only_wording(self) -> None:
        t0 = "2026-01-01T00:00:00Z"
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp) / "sub-1x-caps"
            sc_dir.mkdir()
            _write_jsonl(
                sc_dir / "infra.json",
                [{"timestamp": t0, "eventType": "New", "payload": _make_node("n-0", cpu="1", memory="4Gi")}],
            )
            # 10 jobs of 2s each requesting 40 CPU on a 1-CPU node -> T_100% = 800s (5m=2.67x, 10m=1.33x),
            # while 2s harmonic-mean duration puts both decision-grade and screening caps below 1.0.
            wf_events = [
                {
                    "timestamp": f"2026-01-01T00:00:{idx:02d}Z",
                    "eventType": "New",
                    "workloadState": "NotAdmitted",
                    "payload": {
                        "objectKind": "Job",
                        "name": f"j-{idx}",
                        "namespace": "team-a",
                        "creationTime": f"2026-01-01T00:00:{idx:02d}Z",
                        "localQueueName": "lq-main",
                        "object": _make_job(
                            f"j-{idx}",
                            "team-a",
                            lq="lq-main",
                            cpu="40",
                            memory="1Gi",
                            annotations={"kueue-optimizer.gke.io/pod-execution-time-seconds": "2"},
                        ),
                    },
                }
                for idx in range(10)
            ]
            _write_jsonl(sc_dir / "workflows.json", wf_events)
            _write_jsonl(sc_dir / "execution-time.json", [])

            analysis = analyze_scenario(sc_dir)
            limits = analysis.speedup_fidelity_limits()
            assert limits is not None
            self.assertLess(limits["tiers"]["decision-grade"]["max_speedup"], 1.0)
            self.assertLess(limits["tiers"]["screening"]["max_speedup"], 1.0)
            for target_sec, label in ((300.0, "5m"), (600.0, "10m")):
                plan = analysis.build_target_window_plan(target_sec, label)
                assert plan is not None
                self.assertEqual(plan["fidelity"], "smoke-only")

            readme = generate_readme_for_scenario(sc_dir)
            self.assertIn("Any time-compressed replay is smoke-only.", readme)
            self.assertNotIn("Faster replays are smoke-only.", readme)


class GeneratorAndCIRegressionTests(unittest.TestCase):
    """Tests for st97 verification script, st51-st60 v1beta2 TAS slices, double-build fix, and CI/Makefile guards."""

    def test_st96_st97_st98_agents_md_cover_pr55_and_pr57_contracts(self) -> None:
        st96_md = (REPO_ROOT / "testscenarios/self-tests/st96-full-anonymization-cohort-reclaim/AGENTS.md").read_text(
            encoding="utf-8"
        )
        st97_md = (REPO_ROOT / "testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0/AGENTS.md").read_text(
            encoding="utf-8"
        )
        st98_md = (
            REPO_ROOT / "testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector/AGENTS.md"
        ).read_text(encoding="utf-8")

        for label, txt in (("st96", st96_md), ("st97", st97_md), ("st98", st98_md)):
            self.assertIn('"kwok-node-"', txt, f"{label} missing kwok-node- leak check")
            self.assertIn('"kwok-node-0"', txt, f"{label} missing kwok-node-0 dict check")

        # st97 must assert unmanaged-pods-* aggregate and NOT require bg-monitor-agent-0 in dictionary.
        self.assertIn("unmanaged-pods-", st97_md)
        self.assertIn('"tas-7level-tree"', st97_md)
        self.assertIn('assert "bg-monitor-agent-0" not in mapped', st97_md)
        self.assertNotIn('"tenant-vision-tas", "bg-monitor-agent-0"} <= mapped', st97_md)

    def test_st51_to_st60_tas_topology_assignment_slices_use_v1beta2_schema(self) -> None:
        suite_dir = REPO_ROOT / "testscenarios/self-tests"
        checked_slices = 0
        for idx in range(51, 61):
            matches = list(suite_dir.glob(f"st{idx}-*"))
            self.assertEqual(len(matches), 1, f"Expected 1 scenario dir for st{idx}")
            exec_path = matches[0] / "execution-time.json"
            for line in exec_path.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                ev = json.loads(line)
                for psa in (ev.get("payload") or {}).get("podSetAssignments") or []:
                    ta = psa.get("topologyAssignment")
                    if not ta:
                        continue
                    for sl in ta.get("slices") or []:
                        checked_slices += 1
                        self.assertNotIn("podCount", sl, f"Legacy invalid podCount in {exec_path.name}")
                        self.assertIn("domainCount", sl, f"Missing v1beta2 domainCount in {exec_path.name}")
                        self.assertIn("podCounts", sl, f"Missing v1beta2 podCounts in {exec_path.name}")
                        self.assertGreater(sl["domainCount"], 0)
        self.assertGreater(checked_slices, 0, "Expected TAS TopologyAssignmentSlice records across st51-st60")

    def test_generate_self_test_suite_check_builds_expected_files_only_once(self) -> None:
        suite_dir = REPO_ROOT / "testscenarios/self-tests"
        if str(suite_dir) not in sys.path:
            sys.path.insert(0, str(suite_dir))
        import generate_self_test_suite as gen_suite

        fake_expected = {gen_suite.SUITE_DIR / "AGENTS.md": "ok"}
        with (
            mock.patch.object(gen_suite, "build_expected_suite_files", return_value=fake_expected) as m_build,
            mock.patch.object(gen_suite, "check_suite_sync", return_value=[]) as m_check,
            mock.patch.object(sys, "argv", ["generate_self_test_suite.py", "--check", "--skip-readmes"]),
        ):
            gen_suite.main()
            self.assertEqual(m_build.call_count, 1)
            m_check.assert_called_once_with(gen_suite.SUITE_DIR, skip_readmes=True, expected=fake_expected)

    def test_ci_makefile_and_dependabot_guards_present(self) -> None:
        makefile_txt = (REPO_ROOT / "Makefile").read_text(encoding="utf-8")
        self.assertIn("scraper-fmt-check:", makefile_txt)
        self.assertIn("kustomize-check:", makefile_txt)
        self.assertIn("check: test lint scraper-fmt-check drift-check kustomize-check", makefile_txt)

        ci_txt = (REPO_ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        self.assertIn("make scraper-fmt-check", ci_txt)
        self.assertIn("make kustomize-check", ci_txt)

        e2e_txt = (REPO_ROOT / ".github/workflows/e2e-kind.yml").read_text(encoding="utf-8")
        self.assertIn("=== 5.4 Effective Uninterrupted Cluster Saturation ===", e2e_txt)
        self.assertIn('"kwok-node-"', e2e_txt)
        self.assertIn('"llm-pretrain-secret"', e2e_txt)
        self.assertIn("generate_scenario_readme.py /tmp/e2e-st96-scrape", e2e_txt)
        self.assertIn("testrunner.py /tmp/e2e-st96-scrape --dry-run", e2e_txt)

        dep_cfg = yaml.safe_load((REPO_ROOT / ".github/dependabot.yml").read_text(encoding="utf-8"))
        ecosystems = {u["package-ecosystem"] for u in dep_cfg.get("updates", [])}
        self.assertTrue({"github-actions", "gomod", "pip"} <= ecosystems)

        setup_py = yaml.safe_load((REPO_ROOT / ".github/actions/setup-python-env/action.yml").read_text(encoding="utf-8"))
        py_step = next(s for s in setup_py["runs"]["steps"] if s.get("name") == "Setup Python")
        self.assertEqual(py_step["with"].get("cache"), "pip")
        self.assertEqual(py_step["with"].get("cache-dependency-path"), "pyproject.toml")


if __name__ == "__main__":
    unittest.main()
