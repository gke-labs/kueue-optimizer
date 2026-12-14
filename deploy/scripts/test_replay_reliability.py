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

"""Focused unit tests for replay reliability (R1-R5, R9), duration parsing, and dead-branch cleanup."""

from __future__ import annotations

import contextlib
import copy
import dataclasses
import inspect
import io
import json
import os
from pathlib import Path
import shutil
import signal
import sys
import tempfile
import threading
import time
from typing import Any
import unittest
from unittest import mock
import yaml

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from chamber.lifecycle import ChamberManager, ClusterStatusSnapshot
from chamber.parsers import parse_duration_seconds, parse_positive_duration_annotation
from chamber.scenario import index_execution_times
from chamber.upstream_manifests import patch_kwok_heartbeat_stage_docs
from runner.loader import ScheduledWorkflowDeletion, load_scenario_bundle
from runner.multikueue_bootstrap import _flavor_fits_node
import runner.replay as replay
from runner.replay import ReplayResult, _execute_scheduled_infra_event, run_scenario_replay
from runner.validation import _prepare_node_manifest
import testrunner


class _FakeMgr:
    """In-memory ChamberManager stub that records API calls without contacting any cluster."""

    def __init__(self, responder=None) -> None:
        self.t0 = time.monotonic()
        self.t0_wall = time.time()
        self._responder = responder
        self.applied: list[tuple[str, str]] = []
        self.requests: list[tuple[str, str, dict | None, int]] = []
        self.workload_namespace = "default"
        self.chamber_namespace = "kueue-optimizer-chamber-unit"
        self._retired_serving_workloads: dict = {}

    def ssa_apply_doc(self, doc: dict) -> None:
        self.applied.append((str(doc.get("kind") or ""), str((doc.get("metadata") or {}).get("name") or "")))

    def apply_manifests_parallel(self, docs: list[dict], max_workers: int = 24) -> None:
        for d in docs:
            self.ssa_apply_doc(d)

    def api_request(
        self,
        method: str,
        path: str,
        body: bytes | None = None,
        headers: dict | None = None,
        content_type: str | None = None,
    ) -> tuple[int, bytes]:
        parsed_body = json.loads(body.decode("utf-8")) if body else None
        resp = self._responder(method, path, parsed_body) if self._responder is not None else None
        status, data = resp if resp is not None else (200, b'{"items": []}')
        self.requests.append((method, path, parsed_body, status))
        return status, data

    def api_delete(self, path: str, obj=None, ignore_not_found: bool = True) -> tuple[int, bytes]:
        return self.api_request("DELETE", path)


def _load_kwok_stage_docs(rel: str = "deploy/base/manifests/kwok-stages.yaml") -> dict[str, dict]:
    """Parse Stage manifests from kwok-stages.yaml using yaml.safe_load_all."""
    text = (REPO_ROOT / rel).read_text(encoding="utf-8")
    docs = [d for d in yaml.safe_load_all(text) if isinstance(d, dict)]
    by_name: dict[str, dict] = {}
    for d in docs:
        if d.get("kind") == "Stage":
            name = str((d.get("metadata") or {}).get("name") or "")
            assert name not in by_name, f"Duplicate Stage '{name}' in {rel}"
            by_name[name] = d
    return by_name


def _load_bundle(scenario_name: str = "st08-single-priority-deep-backlog-waves"):
    return load_scenario_bundle(
        scenario_dir=REPO_ROOT / "testscenarios" / "self-tests" / scenario_name,
        speedup=1.0,
        skip_initial_offset=True,
    )


def _synth_items(template, count: int, wall_gap: float = 0.0, prefix: str = "wf"):
    out = []
    for i in range(count):
        man = copy.deepcopy(template.manifest)
        man.setdefault("metadata", {})["name"] = f"{prefix}-{i:03d}"
        out.append(
            dataclasses.replace(
                template,
                target_wall_offset_sec=i * wall_gap,
                seq=i,
                raw_offset_sec=i * wall_gap,
                raw_offset_from_t0_sec=i * wall_gap,
                name=f"{prefix}-{i:03d}",
                manifest=man,
                creation_epoch=template.creation_epoch + i * wall_gap,
                incarnation_index=0,
            )
        )
    return out


class NodeUpdateAndFailFastTests(unittest.TestCase):
    """Tests for R1 (Node Update labels/allocatable/capacity) and R2 (fail-fast HTTP checks)."""

    def test_node_update_patches_labels_allocatable_and_capacity(self) -> None:
        b61 = _load_bundle("st61-tas-single-node-failure-hotswap-same-rack")
        ie0 = next(ie for ie in b61.scheduled_infra_events if ie.object_kind == "Node")
        node0 = next(n for n in b61.nodes if n["metadata"]["name"] == ie0.name)

        cases = [
            ("healthy_update", False, False, "True", None, True),
            ("unhealthy_not_ready", True, False, "False", "true", True),
            ("no_execute_taint_only", False, True, "True", "true", False),
        ]
        for label, is_not_ready, has_no_exec, ready_st, expected_failed_ann, expect_conditions in cases:
            with self.subTest(case=label):
                scraped = copy.deepcopy(node0)
                scraped["status"]["allocatable"]["google.com/tpu"] = "16"
                scraped["status"]["capacity"]["google.com/tpu"] = "16"
                scraped["metadata"]["labels"]["cloud.google.com/gke-nodepool"] = "resized-pool"
                scraped["status"]["conditions"] = [{"type": "Ready", "status": ready_st}]
                if has_no_exec:
                    scraped.setdefault("spec", {})["taints"] = [
                        {"key": "maintenance", "value": "true", "effect": "NoExecute"}
                    ]
                man = _prepare_node_manifest(scraped, 0)
                ie = dataclasses.replace(
                    ie0,
                    event_type="Update",
                    is_not_ready=is_not_ready,
                    has_no_execute_taint=has_no_exec,
                    ready_status=ready_st,
                    manifest=man,
                    has_explicit_capacity=True,
                )
                mgr = _FakeMgr()
                with contextlib.redirect_stdout(io.StringIO()):
                    _execute_scheduled_infra_event(mgr, b61, ie, 1.0)

                node_patches = [b for m, p, b, _ in mgr.requests if m == "PATCH" and p == f"/api/v1/nodes/{ie.name}"]
                status_patches = [
                    b for m, p, b, _ in mgr.requests if m == "PATCH" and p == f"/api/v1/nodes/{ie.name}/status"
                ]
                self.assertEqual(len(node_patches), 1)
                self.assertEqual(len(status_patches), 1)

                n_body = node_patches[0]
                self.assertEqual(n_body["metadata"]["labels"]["cloud.google.com/gke-nodepool"], "resized-pool")
                self.assertEqual(
                    n_body["metadata"]["annotations"]["kueue-optimizer.gke.io/node-failed"],
                    expected_failed_ann,
                )
                self.assertEqual(n_body["metadata"]["annotations"]["kueue-optimizer.gke.io/node-accel-count"], "16")

                s_body = status_patches[0]["status"]
                self.assertEqual(s_body["allocatable"]["google.com/tpu"], "16")
                self.assertEqual(s_body["capacity"]["google.com/tpu"], "16")
                if expect_conditions:
                    self.assertEqual(s_body["conditions"][0]["status"], ready_st)
                else:
                    self.assertNotIn("conditions", s_body)

    def test_node_update_without_raw_capacity_never_touches_capacity(self) -> None:
        """A taint-only or condition-only Node Update must not push the synthetic default capacity."""
        b61 = _load_bundle("st61-tas-single-node-failure-hotswap-same-rack")
        ie0 = next(ie for ie in b61.scheduled_infra_events if ie.object_kind == "Node")
        node0 = next(n for n in b61.nodes if n["metadata"]["name"] == ie0.name)
        res_anns = (
            "kueue-optimizer.gke.io/node-cpu",
            "kueue-optimizer.gke.io/node-memory",
            "kueue-optimizer.gke.io/node-pods",
            "kueue-optimizer.gke.io/node-accel-resource",
            "kueue-optimizer.gke.io/node-accel-count",
        )
        cases = [
            ("healthy_update", False, False, "True"),
            ("unhealthy_not_ready", True, False, "False"),
            ("no_execute_taint_only", False, True, "True"),
        ]
        for label, is_not_ready, has_no_exec, ready_st in cases:
            with self.subTest(case=label):
                scraped = copy.deepcopy(node0)
                scraped["status"] = {"conditions": [{"type": "Ready", "status": ready_st}]}
                if has_no_exec:
                    scraped.setdefault("spec", {})["taints"] = [
                        {"key": "maintenance", "value": "true", "effect": "NoExecute"}
                    ]
                man = _prepare_node_manifest(scraped, 0)
                # The prepared manifest carries the synthetic default, not the node's real 16 CPU / 4 TPU.
                self.assertEqual(man["status"]["allocatable"], {"cpu": "4", "memory": "16Gi", "pods": "110"})
                ie = dataclasses.replace(
                    ie0,
                    event_type="Update",
                    is_not_ready=is_not_ready,
                    has_no_execute_taint=has_no_exec,
                    ready_status=ready_st,
                    manifest=man,
                    has_explicit_capacity=False,
                )
                mgr = _FakeMgr()
                with contextlib.redirect_stdout(io.StringIO()):
                    _execute_scheduled_infra_event(mgr, b61, ie, 1.0)
                for m, p, b, _ in mgr.requests:
                    if m != "PATCH" or not p.startswith(f"/api/v1/nodes/{ie.name}"):
                        continue
                    if p.endswith("/status"):
                        for key in ("allocatable", "capacity", "nodeInfo"):
                            self.assertNotIn(key, b["status"])
                    else:
                        for key in res_anns:
                            self.assertNotIn(key, (b.get("metadata") or {}).get("annotations") or {})

    def test_loader_marks_explicit_capacity_from_raw_node_payload(self) -> None:
        """has_explicit_capacity reflects the raw infra.json payload, not the prepared manifest."""
        src = REPO_ROOT / "testscenarios" / "self-tests" / "st61-tas-single-node-failure-hotswap-same-rack"
        with tempfile.TemporaryDirectory() as td:
            dst = Path(td) / "sc"
            shutil.copytree(src, dst)
            lines = (dst / "infra.json").read_text(encoding="utf-8").splitlines()
            node_updates = [
                i
                for i, ln in enumerate(lines)
                if ln.strip()
                and json.loads(ln).get("eventType") == "Update"
                and (json.loads(ln).get("payload") or {}).get("kind") == "Node"
            ]
            self.assertGreaterEqual(len(node_updates), 1)
            with_cap = load_scenario_bundle(scenario_dir=dst, speedup=1.0, skip_initial_offset=True)
            upd_with = [
                ie for ie in with_cap.scheduled_infra_events if ie.object_kind == "Node" and ie.event_type == "Update"
            ]
            self.assertTrue(upd_with and all(ie.has_explicit_capacity for ie in upd_with))

            for i in node_updates:
                ev = json.loads(lines[i])
                st = ev["payload"].get("status") or {}
                st.pop("allocatable", None)
                st.pop("capacity", None)
                ev["payload"]["status"] = st
                lines[i] = json.dumps(ev, separators=(",", ":"))
            (dst / "infra.json").write_text("\n".join(lines) + "\n", encoding="utf-8")
            without_cap = load_scenario_bundle(scenario_dir=dst, speedup=1.0, skip_initial_offset=True)
            upd_without = [
                ie
                for ie in without_cap.scheduled_infra_events
                if ie.object_kind == "Node" and ie.event_type == "Update"
            ]
            self.assertTrue(upd_without and not any(ie.has_explicit_capacity for ie in upd_without))
            self.assertTrue(all((ie.manifest.get("status") or {}).get("allocatable") for ie in upd_without))

    def test_node_update_for_missing_node_is_skipped_with_warning(self) -> None:
        """An Update for a Node that no longer exists is skipped (GET, spec PATCH, or /status PATCH 404) without timeline drift."""
        b61 = _load_bundle("st61-tas-single-node-failure-hotswap-same-rack")
        ie_upd = next(ie for ie in b61.scheduled_infra_events if ie.object_kind == "Node" and ie.event_type == "Update")
        ie_healthy = dataclasses.replace(ie_upd, is_not_ready=False, has_no_execute_taint=False, ready_status="True")
        cases = [
            ("unhealthy_get_404", ie_upd, "GET", f"/api/v1/nodes/{ie_upd.name}", []),
            ("healthy_get_404", ie_healthy, "GET", f"/api/v1/nodes/{ie_upd.name}", []),
            ("unhealthy_spec_patch_404", ie_upd, "PATCH", f"/api/v1/nodes/{ie_upd.name}", [f"/api/v1/nodes/{ie_upd.name}"]),
            ("healthy_spec_patch_404", ie_healthy, "PATCH", f"/api/v1/nodes/{ie_upd.name}", [f"/api/v1/nodes/{ie_upd.name}"]),
            (
                "unhealthy_status_patch_404",
                ie_upd,
                "PATCH",
                f"/api/v1/nodes/{ie_upd.name}/status",
                [f"/api/v1/nodes/{ie_upd.name}", f"/api/v1/nodes/{ie_upd.name}/status"],
            ),
            (
                "healthy_status_patch_404",
                ie_healthy,
                "PATCH",
                f"/api/v1/nodes/{ie_upd.name}/status",
                [f"/api/v1/nodes/{ie_upd.name}", f"/api/v1/nodes/{ie_upd.name}/status"],
            ),
        ]
        for label, ie, fail_method, fail_path, expected_patches in cases:
            with self.subTest(case=label):
                mgr = _FakeMgr(
                    responder=lambda m, p, _b, fm=fail_method, fp=fail_path: (404, b'{"kind":"Status","code":404}')
                    if m == fm and p == fp
                    else None
                )
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    deferred, reason = _execute_scheduled_infra_event(mgr, b61, ie, 1.0)
                self.assertFalse(deferred)
                self.assertEqual(reason, "not_found")
                self.assertIn("does not exist in the chamber", out.getvalue())
                self.assertEqual(
                    [p for m, p, _b, _s in mgr.requests if m == "PATCH"],
                    expected_patches,
                )

    def test_node_update_merge_patch_nulls_dropped_resources_labels_and_annotations(self) -> None:
        """RFC 7396 merge-patch emits explicit null values for resources/labels/annotations removed by a Node Update."""
        b61 = _load_bundle("st61-tas-single-node-failure-hotswap-same-rack")
        ie0 = next(ie for ie in b61.scheduled_infra_events if ie.object_kind == "Node")
        node0 = next(n for n in b61.nodes if n["metadata"]["name"] == ie0.name)

        live_node = copy.deepcopy(node0)
        live_node["metadata"]["labels"]["custom.io/removed-label"] = "present"
        live_node["metadata"].setdefault("annotations", {})["kueue-optimizer.gke.io/node-accel-resource"] = "google.com/tpu"
        live_node["metadata"]["annotations"]["kueue-optimizer.gke.io/node-accel-count"] = "4"

        updated = copy.deepcopy(node0)
        updated["status"]["allocatable"].pop("google.com/tpu", None)
        updated["status"]["capacity"].pop("google.com/tpu", None)
        updated["status"]["conditions"] = [{"type": "Ready", "status": "True"}]
        man = _prepare_node_manifest(updated, 0)
        ie = dataclasses.replace(
            ie0,
            event_type="Update",
            is_not_ready=False,
            has_no_execute_taint=False,
            ready_status="True",
            manifest=man,
            has_explicit_capacity=True,
        )
        live_bytes = json.dumps(live_node).encode("utf-8")
        mgr = _FakeMgr(
            responder=lambda m, p, _b: (200, live_bytes) if m == "GET" and p == f"/api/v1/nodes/{ie.name}" else None
        )
        with contextlib.redirect_stdout(io.StringIO()):
            deferred, reason = _execute_scheduled_infra_event(mgr, b61, ie, 1.0)
        self.assertFalse(deferred)
        self.assertEqual(reason, "")

        node_patches = [b for m, p, b, _ in mgr.requests if m == "PATCH" and p == f"/api/v1/nodes/{ie.name}"]
        status_patches = [b for m, p, b, _ in mgr.requests if m == "PATCH" and p == f"/api/v1/nodes/{ie.name}/status"]
        self.assertEqual(len(node_patches), 1)
        self.assertEqual(len(status_patches), 1)

        self.assertIn("custom.io/removed-label", node_patches[0]["metadata"]["labels"])
        self.assertIsNone(node_patches[0]["metadata"]["labels"]["custom.io/removed-label"])
        self.assertIsNone(node_patches[0]["metadata"]["annotations"]["kueue-optimizer.gke.io/node-accel-resource"])
        self.assertIsNone(node_patches[0]["metadata"]["annotations"]["kueue-optimizer.gke.io/node-accel-count"])
        self.assertIn("google.com/tpu", status_patches[0]["status"]["allocatable"])
        self.assertIsNone(status_patches[0]["status"]["allocatable"]["google.com/tpu"])
        self.assertIn("google.com/tpu", status_patches[0]["status"]["capacity"])
        self.assertIsNone(status_patches[0]["status"]["capacity"]["google.com/tpu"])

    def test_skipped_404_node_update_records_no_capacity_timeline_transition(self) -> None:
        """A Node Update skipped due to HTTP 404 must never append phantom capacity to _node_capacity_timeline."""
        b61 = _load_bundle("st61-tas-single-node-failure-hotswap-same-rack")
        ie0 = next(ie for ie in b61.scheduled_infra_events if ie.object_kind == "Node" and ie.event_type == "Update")
        node0 = next(n for n in b61.nodes if n["metadata"]["name"] == ie0.name)
        resized = copy.deepcopy(node0)
        resized["status"]["allocatable"]["google.com/tpu"] = "16"
        resized["status"]["capacity"]["google.com/tpu"] = "16"
        resized_man = _prepare_node_manifest(resized, 0)
        ie_upd = dataclasses.replace(
            ie0,
            target_wall_offset_sec=0.05,
            event_type="Update",
            is_not_ready=False,
            has_no_execute_taint=False,
            ready_status="True",
            manifest=resized_man,
            has_explicit_capacity=True,
        )
        bundle = dataclasses.replace(
            b61,
            scheduled_workflows=[],
            scheduled_infra_events=[ie_upd],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        mgr = _FakeMgr(
            responder=lambda m, p, _b: (404, b'{"kind":"Status","code":404}')
            if p == f"/api/v1/nodes/{ie_upd.name}"
            else None
        )
        with (
            mock.patch.object(
                replay,
                "query_cluster_status",
                return_value=ClusterStatusSnapshot(workloads_query_ok=True),
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=0.3,
                status_interval_sec=0.05,
                wait_for_completion=False,
            )
        # Only the initial t0 snapshot should exist; the 404-skipped resize must not append a transition.
        self.assertEqual(len(mgr._node_capacity_timeline), 1)

    def test_fail_pods_bound_to_node_tolerates_404_and_fails_fast_on_5xx(self) -> None:
        pod_list = json.dumps(
            {
                "items": [
                    {
                        "metadata": {"name": "pod-0", "namespace": "default"},
                        "spec": {"containers": [{"name": "c", "image": "pause"}]},
                        "status": {"phase": "Running"},
                    }
                ]
            }
        ).encode("utf-8")

        mgr_404 = _FakeMgr(
            responder=lambda m, p, _b: (200, pod_list)
            if m == "GET" and p.startswith("/api/v1/pods?")
            else ((404, b'{"code":404}') if m == "PATCH" else None)
        )
        self.assertEqual(
            replay._fail_pods_bound_to_node(mgr_404, {"default"}, "node-0", "NodeFailure", "gone"),
            0,
        )

        mgr_503 = _FakeMgr(
            responder=lambda m, p, _b: (200, pod_list)
            if m == "GET" and p.startswith("/api/v1/pods?")
            else ((503, b'{"code":503}') if m == "PATCH" else None)
        )
        with self.assertRaisesRegex(RuntimeError, "503"):
            replay._fail_pods_bound_to_node(mgr_503, {"default"}, "node-0", "NodeFailure", "err")

    def test_finite_t0_pods_are_held_from_completing_until_the_replay_clock_starts(self) -> None:
        """Finite t0 Pods are created with the completion hold and released by run_scenario_replay at its start."""
        from runner.loader import InitialPodSpec

        def pod_spec(name: str, *, infinite: bool) -> InitialPodSpec:
            return InitialPodSpec(
                name=name,
                namespace="st-workloads",
                placement="n-0",
                resource_request={},
                remaining_duration_sec=864000.0 if infinite else 30.0,
                is_infinite=infinite,
                manifest={"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "st-workloads"}},
            )

        class _BootstrapMgr(_FakeMgr):
            def __init__(self) -> None:
                super().__init__()
                self.applied_docs: list[dict] = []

            def apply_manifests_parallel(self, docs: list[dict], max_workers: int = 24) -> None:
                self.applied_docs.extend(docs)

            def wait_for_pods_running(self, keys: list[tuple[str, str]]) -> None:
                self.waited_for = list(keys)

        pods = [pod_spec("finite-a", infinite=False), pod_spec("forever", infinite=True), pod_spec("finite-b", infinite=False)]
        mgr = _BootstrapMgr()
        with contextlib.redirect_stdout(io.StringIO()):
            replay.apply_scenario_queues_and_wait(mgr, [], initial_pods=pods)

        hold = replay.T0_COMPLETION_HOLD_ANNOTATION
        applied_hold = {
            d["metadata"]["name"]: (d["metadata"].get("annotations") or {}).get(hold) for d in mgr.applied_docs
        }
        self.assertEqual(applied_hold, {"finite-a": "true", "forever": None, "finite-b": "true"})
        # The scenario bundle itself is not modified, and every Pod (held or not) is still awaited.
        self.assertTrue(all("annotations" not in p.manifest["metadata"] for p in pods))
        self.assertEqual(len(mgr.waited_for), 3)
        self.assertEqual(mgr._t0_completion_held_pods, [("st-workloads", "finite-a"), ("st-workloads", "finite-b")])

        # The Stage that completes Pods skips held ones (manifest and its generator stay identical).
        expected_hold_expr = {
            "key": f'.metadata.annotations["{hold}"]',
            "operator": "NotIn",
            "values": ["true"],
        }
        stages = _load_kwok_stage_docs("deploy/base/manifests/kwok-stages.yaml")
        pod_complete = stages["pod-complete"]
        exprs = (pod_complete.get("spec") or {}).get("selector", {}).get("matchExpressions") or []
        self.assertIn(expected_hold_expr, exprs)
        gen_text = (REPO_ROOT / "deploy/scripts/generate.sh").read_text(encoding="utf-8")
        self.assertIn("update-kwok-heartbeat", gen_text)
        self.assertNotIn("name: pod-complete", gen_text)

        # run_scenario_replay releases the hold strictly BEFORE recording start_epoch.
        bundle = dataclasses.replace(
            _load_bundle(),
            scheduled_workflows=[],
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        orig_release = replay.release_t0_completion_hold
        clock_val = [1700000000.0]
        release_done_at: list[float] = []

        def _advancing_time() -> float:
            clock_val[0] += 1.0
            return clock_val[0]

        def _wrapped_release(m):
            cnt = orig_release(m)
            release_done_at.append(clock_val[0])
            return cnt

        with (
            mock.patch.object(replay, "query_cluster_status", return_value=ClusterStatusSnapshot(workloads_query_ok=True)),
            mock.patch.object(replay, "release_t0_completion_hold", side_effect=_wrapped_release),
            mock.patch.object(replay.time, "time", side_effect=_advancing_time),
            contextlib.redirect_stdout(io.StringIO()) as out_buf,
        ):
            res = run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=0.2,
                status_interval_sec=0.05,
                wait_for_completion=False,
            )
        releases = [(m, p, b) for m, p, b, _st in mgr.requests if m == "PATCH" and "/pods/" in p]
        self.assertEqual(
            sorted(p for _m, p, _b in releases),
            ["/api/v1/namespaces/st-workloads/pods/finite-a", "/api/v1/namespaces/st-workloads/pods/finite-b"],
        )
        self.assertTrue(all(b == {"metadata": {"annotations": {hold: None}}} for _m, _p, b in releases))
        self.assertIn("Released the completion hold of 2 finite t0 Pod(s)", out_buf.getvalue())
        self.assertEqual(len(release_done_at), 1)
        # start_epoch must be captured strictly after release_t0_completion_hold finishes.
        self.assertGreater(res.start_epoch, release_done_at[0])
        self.assertEqual(mgr._t0_completion_held_pods, [])
        # Nothing is left to release, so a second call is a no-op.
        self.assertEqual(replay.release_t0_completion_hold(mgr), 0)

    def test_terminal_pods_match_a_noop_kwok_stage_so_stale_stage_jobs_are_cancelled(self) -> None:
        """C46/C09: Verify kwok-stages.yaml (single source of truth) and heartbeat patcher via YAML parsing."""
        node_failed_key = '.metadata.annotations["kueue-optimizer.gke.io/node-failed"]'
        stages = _load_kwok_stage_docs("deploy/base/manifests/kwok-stages.yaml")

        # Stage/pod-terminal: matches non-deleting Failed/Succeeded Pods with no-op next: {}.
        pod_term = stages["pod-terminal"]
        self.assertEqual(pod_term["spec"]["resourceRef"]["kind"], "Pod")
        term_exprs = pod_term["spec"]["selector"]["matchExpressions"]
        self.assertIn({"key": ".metadata.deletionTimestamp", "operator": "DoesNotExist"}, term_exprs)
        self.assertIn(
            {"key": ".status.phase", "operator": "In", "values": ["Failed", "Succeeded"]},
            term_exprs,
        )
        self.assertEqual(pod_term["spec"]["next"], {})

        # pod-ready and pod-complete must match ONLY their exact non-terminal phases.
        pod_ready_exprs = stages["pod-ready"]["spec"]["selector"]["matchExpressions"]
        self.assertIn(
            {"key": ".status.phase", "operator": "In", "values": ["", "Pending"]},
            pod_ready_exprs,
        )
        pod_complete_exprs = stages["pod-complete"]["spec"]["selector"]["matchExpressions"]
        self.assertIn(
            {"key": ".status.phase", "operator": "In", "values": ["Running"]},
            pod_complete_exprs,
        )
        self.assertIn(
            {
                "key": '.metadata.annotations["kueue-optimizer.gke.io/t0-completion-hold"]',
                "operator": "NotIn",
                "values": ["true"],
            },
            pod_complete_exprs,
        )
        self.assertIn(
            {
                "key": '.metadata.annotations["kueue-optimizer.gke.io/long-running-pod"]',
                "operator": "NotIn",
                "values": ["true"],
            },
            pod_complete_exprs,
        )

        # Stage/pod-delete: requires both deletionTimestamp Exists and .spec.nodeName Exists.
        pod_del = stages["pod-delete"]
        del_exprs = pod_del["spec"]["selector"]["matchExpressions"]
        self.assertIn({"key": ".metadata.deletionTimestamp", "operator": "Exists"}, del_exprs)
        self.assertIn({"key": ".spec.nodeName", "operator": "Exists"}, del_exprs)
        self.assertEqual(pod_del["spec"]["next"], {"delete": True})

        # Stage/node-failed (C09): matches node-failed="true" Nodes with no-op next: {}.
        node_failed = stages["node-failed"]
        self.assertEqual(node_failed["spec"]["resourceRef"]["kind"], "Node")
        self.assertIn(
            {"key": node_failed_key, "operator": "In", "values": ["true"]},
            node_failed["spec"]["selector"]["matchExpressions"],
        )
        self.assertEqual(node_failed["spec"]["next"], {})

        # Stage/node-heartbeat-with-lease (C09): excludes node-failed="true" Nodes both in
        # kwok-stages.yaml and when refreshed via chamber.upstream_manifests.
        expected_hb_expr = {"key": node_failed_key, "operator": "NotIn", "values": ["true"]}
        hb = stages["node-heartbeat-with-lease"]
        self.assertIn(expected_hb_expr, hb["spec"]["selector"]["matchExpressions"])

        gen_text = (REPO_ROOT / "deploy/scripts/generate.sh").read_text(encoding="utf-8")
        self.assertIn("update-kwok-heartbeat", gen_text)
        sample_hb = (
            "apiVersion: kwok.x-k8s.io/v1alpha1\n"
            "kind: Stage\n"
            "metadata:\n"
            "  name: node-heartbeat-with-lease\n"
            "spec:\n"
            "  selector:\n"
            "    matchExpressions:\n"
            "    - key: .status.phase\n"
            "      operator: In\n"
            "      values: [Running]\n"
        )
        patched_docs = patch_kwok_heartbeat_stage_docs(sample_hb)
        self.assertEqual(len(patched_docs), 1)
        self.assertIn(expected_hb_expr, patched_docs[0]["spec"]["selector"]["matchExpressions"])

    def test_node_patch_and_delete_fail_fast_on_non_2xx(self) -> None:
        b61 = _load_bundle("st61-tas-single-node-failure-hotswap-same-rack")
        ie_upd = next(ie for ie in b61.scheduled_infra_events if ie.object_kind == "Node" and ie.event_type == "Update")
        ie_healthy = dataclasses.replace(ie_upd, is_not_ready=False, has_no_execute_taint=False, ready_status="True")
        ie_del = dataclasses.replace(ie_upd, event_type="Deleted")

        fail_cases = [
            (
                "node_patch_503",
                ie_upd,
                lambda m, p, _b: (503, b'{"kind":"Status","code":503,"message":"apiserver busy"}')
                if m == "PATCH" and p == f"/api/v1/nodes/{ie_upd.name}"
                else None,
                "503",
            ),
            (
                "node_status_patch_500",
                ie_healthy,
                lambda m, p, _b: (500, b'{"kind":"Status","code":500,"message":"internal error"}')
                if m == "PATCH" and p == f"/api/v1/nodes/{ie_upd.name}/status"
                else None,
                "500",
            ),
            (
                "node_delete_503",
                ie_del,
                lambda m, p, _b: (503, b'{"kind":"Status","code":503}')
                if m == "DELETE" and p == f"/api/v1/nodes/{ie_upd.name}"
                else None,
                "503",
            ),
        ]
        for label, ie, responder, expected_code in fail_cases:
            with self.subTest(case=label):
                mgr = _FakeMgr(responder=responder)
                with contextlib.redirect_stdout(io.StringIO()):
                    with self.assertRaisesRegex(RuntimeError, expected_code):
                        _execute_scheduled_infra_event(mgr, b61, ie, 1.0)

        # Idempotent 404 on Node DELETE must succeed cleanly
        mgr_404 = _FakeMgr(
            responder=lambda m, p, _b: (404, b'{"kind":"Status","code":404}')
            if m == "DELETE" and p == f"/api/v1/nodes/{ie_del.name}"
            else None
        )
        with contextlib.redirect_stdout(io.StringIO()):
            _execute_scheduled_infra_event(mgr_404, b61, ie_del, 1.0)

    def test_workflow_delete_failure_raises_instead_of_counting_cancelled(self) -> None:
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        ns = tmpl.namespace
        items = _synth_items(tmpl, 2)
        del_ev = ScheduledWorkflowDeletion(
            target_wall_offset_sec=0.05,
            seq=0,
            raw_offset_sec=0.05,
            raw_offset_from_t0_sec=0.05,
            event_timestamp="",
            object_kind="JobSet",
            manifest_kind="JobSet",
            manifest_api_version="jobset.x-k8s.io/v1alpha2",
            name="wf-000",
            applied_name="wf-000",
            namespace=ns,
        )
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=items,
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[del_ev],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )

        # 503 on DELETE must raise RuntimeError rather than silently marking wf-000 cancelled
        mgr_503 = _FakeMgr(responder=lambda m, p, _b: (503, b'{"code":503}') if m == "DELETE" else None)
        with (
            mock.patch.object(
                replay,
                "query_cluster_status",
                return_value=ClusterStatusSnapshot(workloads_query_ok=True),
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            with self.assertRaisesRegex(RuntimeError, "503"):
                run_scenario_replay(
                    mgr=mgr_503,
                    bundle=bundle,
                    speedup=1.0,
                    max_run_seconds=5.0,
                    status_interval_sec=0.05,
                    wait_for_completion=True,
                )

        # 404 on DELETE is idempotent and allows completion once remaining workflow finishes
        k1 = (ns, "jobset-wf-001-bbbbb")
        mgr_404 = _FakeMgr(responder=lambda m, p, _b: (404, b'{"code":404}') if m == "DELETE" else None)
        with (
            mock.patch.object(
                replay,
                "query_cluster_status",
                return_value=ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    present_workload_keys={k1},
                    finished_workload_keys={k1},
                    workloads_finished=1,
                ),
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=mgr_404,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=5.0,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res.stop_reason, "completed")


class VanishedWorkloadAndInitialResubmitTests(unittest.TestCase):
    """Tests for R3 (vanished-before-poll terminal workload handling) and R9 (finished t0 Workload not resubmitted)."""

    def test_vanished_after_seen_completes_without_hanging(self) -> None:
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        ns = tmpl.namespace
        items = _synth_items(tmpl, 2)
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=items,
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        k0, k1 = (ns, "jobset-wf-000-aaaaa"), (ns, "jobset-wf-001-bbbbb")
        snaps = [
            # Poll 1: both running and present
            ClusterStatusSnapshot(
                workloads_query_ok=True,
                present_workload_keys={k0, k1},
                workloads_admitted=2,
                jobsets_total=2,
                jobsets_active=2,
            ),
            # Poll 2: wf-001 finished AND TTL-deleted between polls (never observed Finished=True); wf-000 still running
            ClusterStatusSnapshot(
                workloads_query_ok=True,
                present_workload_keys={k0},
                workloads_admitted=1,
                jobsets_total=1,
                jobsets_active=1,
            ),
            # Poll 3: wf-000 finishes normally
            ClusterStatusSnapshot(
                workloads_query_ok=True,
                present_workload_keys={k0},
                finished_workload_keys={k0},
                workloads_finished=1,
                jobsets_total=1,
                jobsets_completed=1,
            ),
        ]
        idx = {"i": 0}

        def _next_snap(*_a, **_kw):
            s = snaps[min(idx["i"], len(snaps) - 1)]
            idx["i"] += 1
            return s

        mgr = _FakeMgr()
        t_start = time.monotonic()
        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=_next_snap),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=8.0,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res.stop_reason, "completed")
        self.assertEqual(res.submitted_count, 2)
        self.assertLess(time.monotonic() - t_start, 3.0)
        self.assertEqual(idx["i"], 3)

    def test_workload_absent_for_one_poll_then_back_is_not_counted_finished(self) -> None:
        """A Workload deleted and re-created under the same name between polls must keep the replay open."""
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        ns = tmpl.namespace
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=_synth_items(tmpl, 1),
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        k0 = (ns, "jobset-wf-000-aaaaa")
        running = ClusterStatusSnapshot(workloads_query_ok=True, present_workload_keys={k0}, workloads_admitted=1)
        gone = ClusterStatusSnapshot(workloads_query_ok=True)
        done = ClusterStatusSnapshot(
            workloads_query_ok=True, present_workload_keys={k0}, finished_workload_keys={k0}, workloads_finished=1
        )
        snaps = [running, gone, running, running, done]
        idx = {"i": 0}

        def _next_snap(*_a, **_kw):
            s = snaps[min(idx["i"], len(snaps) - 1)]
            idx["i"] += 1
            return s

        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=_next_snap),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=_FakeMgr(),
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=8.0,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res.stop_reason, "completed")
        # The replay must not stop at the poll where the Workload was briefly absent.
        self.assertEqual(idx["i"], 5)

    def test_cancelled_workflow_vanishing_is_not_double_counted(self) -> None:
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        ns = tmpl.namespace
        items = _synth_items(tmpl, 2)
        del_ev = ScheduledWorkflowDeletion(
            target_wall_offset_sec=0.12,
            seq=0,
            raw_offset_sec=0.12,
            raw_offset_from_t0_sec=0.12,
            event_timestamp="",
            object_kind="JobSet",
            manifest_kind="JobSet",
            manifest_api_version="jobset.x-k8s.io/v1alpha2",
            name="wf-000",
            applied_name="wf-000",
            namespace=ns,
        )
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=items,
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[del_ev],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        k0, k1 = (ns, "jobset-wf-000-aaaaa"), (ns, "jobset-wf-001-bbbbb")
        state = {"deleted": False, "polls_after_del": 0}

        def _resp(m, p, _b):
            if m == "DELETE" and p.endswith("/jobsets/wf-000"):
                state["deleted"] = True
            return None

        def _snap(*_a, **_kw):
            if not state["deleted"]:
                return ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    present_workload_keys={k0, k1},
                    workloads_admitted=2,
                )
            state["polls_after_del"] += 1
            if state["polls_after_del"] < 3:
                # wf-000 is gone (cancelled), wf-001 is STILL running -> must NOT exit early!
                return ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    present_workload_keys={k1},
                    workloads_admitted=1,
                )
            return ClusterStatusSnapshot(
                workloads_query_ok=True,
                present_workload_keys={k1},
                finished_workload_keys={k1},
                workloads_finished=1,
            )

        mgr = _FakeMgr(responder=_resp)
        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=_snap),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=5.0,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res.stop_reason, "completed")
        self.assertGreaterEqual(state["polls_after_del"], 3)

    def test_finished_then_vanished_workflow_deletion_is_not_double_counted(self) -> None:
        """A workflow recorded Finished before vanishing must not increment cancelled_workflow_count on later delete."""
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        ns = tmpl.namespace
        items = _synth_items(tmpl, 2)
        del_ev = ScheduledWorkflowDeletion(
            target_wall_offset_sec=0.18,
            seq=0,
            raw_offset_sec=0.18,
            raw_offset_from_t0_sec=0.18,
            event_timestamp="",
            object_kind="JobSet",
            manifest_kind="JobSet",
            manifest_api_version="jobset.x-k8s.io/v1alpha2",
            name="wf-000",
            applied_name="wf-000",
            namespace=ns,
            delete_reason="cancelled",
            incarnation_index=0,
        )
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=items,
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[del_ev],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        k0, k1 = (ns, "jobset-wf-000-aaaaa"), (ns, "jobset-wf-001-bbbbb")
        state = {"poll_num": 0, "deleted": False, "polls_after_del": 0}

        def _resp(m, p, _b):
            if m == "DELETE" and p.endswith("/jobsets/wf-000"):
                state["deleted"] = True
            return None

        def _snap(*_a, **_kw):
            state["poll_num"] += 1
            if not state["deleted"]:
                if state["poll_num"] == 1:
                    # wf-000 finishes before vanishing from /workloads.
                    return ClusterStatusSnapshot(
                        workloads_query_ok=True,
                        present_workload_keys={k0, k1},
                        finished_workload_keys={k0},
                        workloads_admitted=1,
                        workloads_finished=1,
                    )
                # k0 has vanished before del_ev runs; wf-001 is still running.
                return ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    present_workload_keys={k1},
                    workloads_admitted=1,
                )
            state["polls_after_del"] += 1
            if state["polls_after_del"] < 3:
                return ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    present_workload_keys={k1},
                    workloads_admitted=1,
                )
            return ClusterStatusSnapshot(
                workloads_query_ok=True,
                present_workload_keys={k1},
                finished_workload_keys={k1},
                workloads_finished=1,
            )

        mgr = _FakeMgr(responder=_resp)
        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=_snap),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=5.0,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res.stop_reason, "completed")
        self.assertGreaterEqual(state["polls_after_del"], 3)

    def test_recreated_incarnation_delete_ignores_lingering_inc0_finished_workload(self) -> None:
        """A lingering inc=0 Finished Workload must not suppress cancelled_workflow_count when inc=1 is cancelled."""
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        ns = tmpl.namespace
        man0 = copy.deepcopy(tmpl.manifest)
        man0.setdefault("metadata", {})["name"] = "wf-reuse"
        inc0 = dataclasses.replace(
            tmpl,
            target_wall_offset_sec=0.0,
            seq=0,
            raw_offset_sec=0.0,
            raw_offset_from_t0_sec=0.0,
            name="wf-reuse",
            manifest=man0,
            incarnation_index=0,
        )
        inc1 = dataclasses.replace(
            inc0,
            target_wall_offset_sec=0.14,
            seq=1,
            raw_offset_sec=0.14,
            raw_offset_from_t0_sec=0.14,
            incarnation_index=1,
        )
        del0 = ScheduledWorkflowDeletion(
            target_wall_offset_sec=0.08,
            seq=0,
            raw_offset_sec=0.08,
            raw_offset_from_t0_sec=0.08,
            event_timestamp="",
            object_kind="JobSet",
            manifest_kind="JobSet",
            manifest_api_version="jobset.x-k8s.io/v1alpha2",
            name="wf-reuse",
            applied_name="wf-reuse",
            namespace=ns,
            delete_reason="before_recreate",
            incarnation_index=0,
            has_later_incarnation=True,
        )
        del1 = dataclasses.replace(
            del0,
            target_wall_offset_sec=0.22,
            seq=1,
            raw_offset_sec=0.22,
            raw_offset_from_t0_sec=0.22,
            delete_reason="cancelled",
            incarnation_index=1,
            has_later_incarnation=False,
        )
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=[inc0, inc1],
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[del0, del1],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        k_inc0 = (ns, "jobset-wf-reuse-11111")
        lingering_wl = json.dumps(
            {
                "items": [
                    {
                        "metadata": {
                            "name": "jobset-wf-reuse-11111",
                            "namespace": ns,
                            "ownerReferences": [{"kind": "JobSet", "name": "wf-reuse"}],
                        },
                        "status": {"conditions": [{"type": "Finished", "status": "True"}]},
                    }
                ]
            }
        ).encode("utf-8")

        def _resp(m, p, _b):
            if m == "GET" and p == f"/apis/kueue.x-k8s.io/v1beta2/namespaces/{ns}/workloads":
                return (200, lingering_wl)
            if m == "GET" and p.endswith("/jobsets/wf-reuse"):
                return (404, b'{"code":404}')
            return None

        mgr = _FakeMgr(responder=_resp)
        with (
            mock.patch.object(
                replay,
                "query_cluster_status",
                return_value=ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    present_workload_keys={k_inc0},
                    finished_workload_keys={k_inc0},
                    workloads_finished=1,
                ),
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=0.8,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res.stop_reason, "completed")

    def test_scheduled_deletion_ignores_finished_t0_initial_podgroup_workload(self) -> None:
        """A Finished t0 InitialWorkload sharing a name with a cancelled scheduled JobSet must not mask cancellation."""
        from runner.loader import InitialWorkloadPodGroup

        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        ns = tmpl.namespace
        man0 = copy.deepcopy(tmpl.manifest)
        man0.setdefault("metadata", {})["name"] = "wf-000"
        sched_item = dataclasses.replace(
            tmpl,
            target_wall_offset_sec=0.05,
            seq=0,
            raw_offset_sec=0.05,
            raw_offset_from_t0_sec=0.05,
            name="wf-000",
            manifest=man0,
            incarnation_index=0,
        )
        del_ev = ScheduledWorkflowDeletion(
            target_wall_offset_sec=0.14,
            seq=0,
            raw_offset_sec=0.14,
            raw_offset_from_t0_sec=0.14,
            event_timestamp="",
            object_kind="JobSet",
            manifest_kind="JobSet",
            manifest_api_version="jobset.x-k8s.io/v1alpha2",
            name="wf-000",
            applied_name="wf-000",
            namespace=ns,
            delete_reason="cancelled",
            incarnation_index=0,
        )
        init_wl = InitialWorkloadPodGroup(
            workload_name="jobset-wf-000-aaaaa",
            namespace=ns,
            local_queue_name=tmpl.local_queue_name,
            cluster_queue_name="cq",
            owner_kind="JobSet",
            owner_name="wf-000",
            priority_class_name="med",
            priority=500,
            is_tas=False,
            pods=[],
            workload_manifest={
                "apiVersion": "kueue.x-k8s.io/v1beta2",
                "kind": "Workload",
                "metadata": {"name": "jobset-wf-000-aaaaa", "namespace": ns},
            },
            workload_status={"conditions": [{"type": "Admitted", "status": "True"}]},
        )
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=[sched_item],
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[del_ev],
            initial_workloads=[init_wl],
            initial_deployments=[],
            initial_pods=[],
        )
        k_init = (ns, "jobset-wf-000-aaaaa")
        wls_payload = json.dumps(
            {
                "items": [
                    {
                        "metadata": {"name": "jobset-wf-000-aaaaa", "namespace": ns},
                        "status": {"conditions": [{"type": "Finished", "status": "True"}]},
                    }
                ]
            }
        ).encode("utf-8")

        def _resp(m, p, _b):
            if m == "GET" and p == f"/apis/kueue.x-k8s.io/v1beta2/namespaces/{ns}/workloads":
                return (200, wls_payload)
            return None

        mgr = _FakeMgr(responder=_resp)
        with (
            mock.patch.object(
                replay,
                "query_cluster_status",
                return_value=ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    present_workload_keys={k_init},
                    finished_workload_keys={k_init},
                    workloads_finished=1,
                ),
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=2.0,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res.stop_reason, "completed")

    def test_vanished_before_first_poll_checks_parent_404_after_grace(self) -> None:
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        ns = tmpl.namespace
        items = _synth_items(tmpl, 1)
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=items,
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        parent_path = f"/apis/jobset.x-k8s.io/v1alpha2/namespaces/{ns}/jobsets/wf-000"

        # Case 1: parent STILL exists (200) -> must NOT prematurely treat as vanished
        mgr_present = _FakeMgr(responder=lambda m, p, _b: (200, b"{}") if m == "GET" and p == parent_path else None)
        with (
            mock.patch.object(
                replay,
                "query_cluster_status",
                return_value=ClusterStatusSnapshot(workloads_query_ok=True),
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res_wait = run_scenario_replay(
                mgr=mgr_present,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=2.3,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res_wait.stop_reason, "duration_reached")

        # Case 2: parent returns 404 (TTL-deleted before first poll) -> completes once grace elapses
        mgr_gone = _FakeMgr(responder=lambda m, p, _b: (404, b'{"code":404}') if m == "GET" and p == parent_path else None)
        t_start = time.monotonic()
        with (
            mock.patch.object(
                replay,
                "query_cluster_status",
                return_value=ClusterStatusSnapshot(workloads_query_ok=True),
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res_gone = run_scenario_replay(
                mgr=mgr_gone,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=6.0,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        elapsed = time.monotonic() - t_start
        self.assertEqual(res_gone.stop_reason, "completed")
        self.assertGreaterEqual(elapsed, 1.9)
        self.assertLess(elapsed, 4.5)

    def test_finished_t0_workload_that_disappears_is_never_resubmitted(self) -> None:
        ib = _load_bundle("st37-t0-preempt-within-cq-lower-priority-resubmit")
        iw = next(w for w in ib.initial_workloads if w.resubmit_item is not None)
        key = (iw.namespace, iw.workload_name)
        late = dataclasses.replace(ib.scheduled_workflows[0], target_wall_offset_sec=30.0)
        bundle = dataclasses.replace(
            ib,
            scheduled_workflows=[late],
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[iw],
            initial_deployments=[],
            initial_pods=[],
        )

        # Scenario A: t0 workload finishes normally, then disappears (GC) -> MUST NOT resubmit
        snaps = [
            ClusterStatusSnapshot(workloads_query_ok=True, present_workload_keys={key}, workloads_admitted=1),
            ClusterStatusSnapshot(
                workloads_query_ok=True,
                present_workload_keys={key},
                finished_workload_keys={key},
                workloads_finished=1,
            ),
            ClusterStatusSnapshot(workloads_query_ok=True),
        ]
        poll_i = {"i": 0}

        def _snap_finish_then_gc(*_a, **_kw):
            s = snaps[min(poll_i["i"], len(snaps) - 1)]
            poll_i["i"] += 1
            return s

        mgr = _FakeMgr()
        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=_snap_finish_then_gc),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=0.35,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res.stop_reason, "duration_reached")
        self.assertEqual(mgr.applied, [])
        self.assertEqual(res.submitted_count, 0)

        # Scenario B (control): t0 workload disappears WITHOUT ever finishing (preempted) -> MUST resubmit
        mgr_preempt = _FakeMgr()
        with (
            mock.patch.object(
                replay,
                "query_cluster_status",
                return_value=ClusterStatusSnapshot(workloads_query_ok=True),
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res_p = run_scenario_replay(
                mgr=mgr_preempt,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=0.2,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(len(mgr_preempt.applied), 1)
        self.assertEqual(res_p.submitted_count, 1)

    def test_workload_name_matches_owner_avoids_prefix_collisions(self) -> None:
        """Kueue Workload matching requires the exact 5-hex suffix so sibling prefixes never collide."""
        long_owner = "a" * 60
        trunc_jobset = f"jobset-{long_owner}"[:57]
        cases = [
            ("exact_5hex", "jobset-train-abcde", "JobSet", "train", True),
            ("exact_5hex_digits", "job-train-01234", "Job", "train", True),
            ("sibling_prefix_rejected", "jobset-train-eval-abcde", "JobSet", "train", False),
            ("extra_suffix_rejected", "jobset-train-abcde-extra", "JobSet", "train", False),
            ("non_hex_suffix_rejected", "jobset-train-zzzzz", "JobSet", "train", False),
            ("truncated_long_owner_valid", f"{trunc_jobset}-1a2b3", "JobSet", long_owner, True),
            ("truncated_long_owner_non_hex", f"{trunc_jobset}-ghijk", "JobSet", long_owner, False),
        ]
        for label, wl_name, kind, owner_name, expected in cases:
            with self.subTest(case=label):
                self.assertEqual(replay._workload_name_matches_owner(wl_name, kind, owner_name), expected)

    def test_recreated_incarnation_vanishing_and_scale_burst_probe_rate_limit(self) -> None:
        """Recreated same-name incarnations are not masked by incarnation 0, and burst probes are capped/cooldown-limited."""
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        ns = tmpl.namespace

        # Subtest 1: incarnation 0 finishes normally, is deleted (before_recreate), incarnation 1 vanishes before poll.
        inc0 = _synth_items(tmpl, 1)[0]
        inc1 = dataclasses.replace(inc0, target_wall_offset_sec=0.15, seq=1, incarnation_index=1)
        del_inc0 = ScheduledWorkflowDeletion(
            target_wall_offset_sec=0.10,
            seq=0,
            raw_offset_sec=0.10,
            raw_offset_from_t0_sec=0.10,
            event_timestamp="",
            object_kind="JobSet",
            manifest_kind="JobSet",
            manifest_api_version="jobset.x-k8s.io/v1alpha2",
            name="wf-000",
            applied_name="wf-000",
            namespace=ns,
            incarnation_index=0,
            delete_reason="before_recreate",
            has_later_incarnation=True,
        )
        bundle_recreate = dataclasses.replace(
            base,
            scheduled_workflows=[inc0, inc1],
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[del_inc0],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        k0 = (ns, "jobset-wf-000-aaaaa")
        parent_path = f"/apis/jobset.x-k8s.io/v1alpha2/namespaces/{ns}/jobsets/wf-000"
        wls_list_resp = json.dumps(
            {
                "items": [
                    {
                        "metadata": {
                            "name": k0[1],
                            "namespace": ns,
                            "ownerReferences": [{"name": "wf-000"}],
                        },
                        "status": {"conditions": [{"type": "Finished", "status": "True"}]},
                    }
                ]
            }
        ).encode("utf-8")
        recreate_state = {"deleted_inc0": False}

        def _recreate_resp(m, p, _b):
            if m == "GET" and p.endswith("/workloads"):
                return (200, wls_list_resp)
            if m == "DELETE" and p == parent_path:
                recreate_state["deleted_inc0"] = True
                return (200, b"{}")
            if m == "GET" and p == parent_path and recreate_state["deleted_inc0"]:
                return (404, b'{"code":404}')
            return None

        def _recreate_snap(*_a, **_kw):
            if not recreate_state["deleted_inc0"]:
                return ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    present_workload_keys={k0},
                    finished_workload_keys={k0},
                    workloads_finished=1,
                )
            return ClusterStatusSnapshot(workloads_query_ok=True)

        mgr_rec = _FakeMgr(responder=_recreate_resp)
        t0 = time.monotonic()
        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=_recreate_snap),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res_rec = run_scenario_replay(
                mgr=mgr_rec,
                bundle=bundle_recreate,
                speedup=1.0,
                max_run_seconds=6.0,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res_rec.stop_reason, "completed")
        self.assertLess(time.monotonic() - t0, 4.5)

        # Subtest 2: scale-burst probe cooldown prevents hammering GET on every 0.05s poll.
        burst_items = _synth_items(tmpl, 40)
        bundle_burst = dataclasses.replace(
            base,
            scheduled_workflows=burst_items,
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        parent_gets: dict[str, int] = {}

        def _burst_resp(m, p, _b):
            if m == "GET" and "/jobsets/wf-" in p:
                parent_gets[p] = parent_gets.get(p, 0) + 1
                return (200, b"{}")
            return None

        mgr_burst = _FakeMgr(responder=_burst_resp)
        with (
            mock.patch.object(
                replay,
                "query_cluster_status",
                return_value=ClusterStatusSnapshot(workloads_query_ok=True),
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res_burst = run_scenario_replay(
                mgr=mgr_burst,
                bundle=bundle_burst,
                speedup=1.0,
                max_run_seconds=2.5,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res_burst.stop_reason, "duration_reached")
        # Every record should have been probed at most once during the 5s cooldown window.
        self.assertGreater(len(parent_gets), 0)
        self.assertTrue(all(cnt == 1 for cnt in parent_gets.values()), f"Repeated probes during cooldown: {parent_gets}")


class ParseDurationSecondsTests(unittest.TestCase):
    """Tests for R4 (Go compound duration parsing)."""

    def test_parse_duration_seconds_table(self) -> None:
        valid_cases = [
            ("300", 300.0),
            ("0", 0.0),
            ("0s", 0.0),
            ("1.5", 1.5),
            (".5s", 0.5),
            ("5.", 5.0),
            ("45s", 45.0),
            ("10m", 600.0),
            ("1.5h", 5400.0),
            ("1m30s", 90.0),
            ("5m0s", 300.0),
            ("1h30m", 5400.0),
            ("1h2m3.5s", 3723.5),
            ("168h0m0s", 604800.0),
            ("500ms", 0.5),
            ("100us", 0.0001),
            ("100\u00b5s", 0.0001),
            ("100\u03bcs", 0.0001),
            ("500ns", 5e-7),
            ("2d12h", 216000.0),
            ("1m30s500ms", 90.5),
            ("1m 30s", 90.0),
            (" 12 s ", 12.0),
            ("1 h", 3600.0),
            ("2D", 172800.0),
            ("30sec", 30.0),
            ("2mins", 120.0),
            ("+1m30s", 90.0),
            ("+45s", 45.0),
            ("+10", 10.0),
            (0, 0.0),
            (42, 42.0),
            (2.5, 2.5),
        ]
        for raw, expected in valid_cases:
            with self.subTest(valid=raw):
                got = parse_duration_seconds(raw)
                self.assertIsNotNone(got)
                self.assertAlmostEqual(got, expected, places=9)

        for raw in (None, "", "   "):
            with self.subTest(empty=raw):
                self.assertIsNone(parse_duration_seconds(raw))

        invalid_cases = [
            "-5s",
            -3,
            -0.1,
            float("nan"),
            float("inf"),
            float("-inf"),
            True,
            False,
            "abc",
            "PT5M",
            "1w",
            "1m30",
            "1.2.3s",
            "1e3",
            "9" * 400,
            "9" * 400 + "s",
            "1" + "0" * 308 + "d",
            "+",
            "+-5s",
            "++5s",
        ]
        for raw in invalid_cases:
            with self.subTest(invalid=raw):
                with self.assertRaises(ValueError):
                    parse_duration_seconds(raw)

    def test_compound_durations_in_annotations_and_execution_time_index(self) -> None:
        self.assertAlmostEqual(parse_positive_duration_annotation({"k": "1m30s"}, "k"), 90.0)
        self.assertAlmostEqual(parse_positive_duration_annotation({"k": "5m0s"}, "k"), 300.0)
        self.assertIsNone(parse_positive_duration_annotation({"k": "-5s"}, "k"))
        self.assertIsNone(parse_positive_duration_annotation({"k": "0s"}, "k"))

        with tempfile.TemporaryDirectory() as tmp:
            et_path = Path(tmp) / "execution-time.json"
            ev = {
                "timestamp": "2026-10-30T12:01:30Z",
                "eventType": "FullExecution",
                "payload": {
                    "workloadName": "jobset-demo-abcde",
                    "namespace": "ai-lab",
                    "ownerKind": "JobSet",
                    "ownerName": "demo",
                    "executionDuration": "1m30s",
                },
            }
            et_path.write_text(json.dumps(ev) + "\n", encoding="utf-8")
            idx = index_execution_times(et_path)
            info = idx.lookup("ai-lab", "JobSet", "demo")
            self.assertIsNotNone(info)
            self.assertAlmostEqual(info.full_duration_sec, 90.0)


class ReplayResultSignalAndCleanupTests(unittest.TestCase):
    """Tests for R5 (ReplayResult, stop_reason, signal exit codes) and dead bootstrap branch removal."""

    def test_dead_bootstrap_parameter_removed(self) -> None:
        sig = inspect.signature(run_scenario_replay)
        self.assertNotIn("initial_state_already_bootstrapped", sig.parameters)

    def test_replay_result_tuple_unpacking_and_exit_codes(self) -> None:
        ok = ReplayResult(10.0, 20.0, 3, 12, stop_reason="completed")
        s, e, sub, pods = ok
        self.assertEqual((s, e, sub, pods), (10.0, 20.0, 3, 12))
        self.assertEqual(len(ok), 4)
        self.assertEqual(ok[2], 3)
        self.assertFalse(ok.interrupted)
        self.assertEqual(ok.exit_code, 0)

        dur = ReplayResult(10.0, 20.0, 2, 8, stop_reason="duration_reached")
        self.assertFalse(dur.interrupted)
        self.assertEqual(dur.exit_code, 0)

        sigint = ReplayResult(10.0, 12.0, 1, 4, stop_reason="interrupted", signal_num=int(signal.SIGINT))
        self.assertTrue(sigint.interrupted)
        self.assertEqual(sigint.exit_code, 128 + int(signal.SIGINT))

        sigterm = ReplayResult(10.0, 12.0, 1, 4, stop_reason="interrupted", signal_num=int(signal.SIGTERM))
        self.assertTrue(sigterm.interrupted)
        self.assertEqual(sigterm.exit_code, 128 + int(signal.SIGTERM))

    def test_sigint_and_sigterm_return_interrupted_replay_result(self) -> None:
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        items = _synth_items(tmpl, 3, wall_gap=5.0)
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=items,
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )

        for sig in (signal.SIGINT, signal.SIGTERM):
            with self.subTest(signal=sig.name):
                mgr = _FakeMgr()
                timer = threading.Timer(0.15, lambda s=sig: os.kill(os.getpid(), s))
                timer.start()
                try:
                    with (
                        mock.patch.object(
                            replay,
                            "query_cluster_status",
                            return_value=ClusterStatusSnapshot(workloads_query_ok=True),
                        ),
                        contextlib.redirect_stdout(io.StringIO()),
                    ):
                        res = run_scenario_replay(
                            mgr=mgr,
                            bundle=bundle,
                            speedup=1.0,
                            max_run_seconds=10.0,
                            status_interval_sec=0.05,
                            wait_for_completion=True,
                        )
                finally:
                    timer.cancel()

                self.assertIsInstance(res, ReplayResult)
                self.assertTrue(res.interrupted)
                self.assertEqual(res.stop_reason, "interrupted")
                self.assertEqual(res.signal_num, int(sig))
                self.assertEqual(res.exit_code, 128 + int(sig))

    def test_testrunner_main_returns_signal_exit_code_and_skips_metrics_on_interrupt(self) -> None:
        cases = [
            ("completed", ReplayResult(100.0, 105.0, 2, 4, stop_reason="completed"), 0, True),
            ("sigint", ReplayResult(100.0, 101.0, 1, 2, stop_reason="interrupted", signal_num=int(signal.SIGINT)), 130, False),
            ("sigterm", ReplayResult(100.0, 101.0, 1, 2, stop_reason="interrupted", signal_num=int(signal.SIGTERM)), 143, False),
        ]
        demo_dir = str(REPO_ROOT / "testscenarios" / "demo")
        for label, replay_res, expected_rc, expect_metrics in cases:
            with self.subTest(case=label):
                with (
                    mock.patch.object(ChamberManager, "deploy_chamber"),
                    mock.patch.object(ChamberManager, "cleanup_chamber") as m_cleanup,
                    mock.patch.object(ChamberManager, "ensure_kwok_connection"),
                    mock.patch.object(ChamberManager, "wait_for_crds"),
                    mock.patch.object(ChamberManager, "apply_kwok_stages"),
                    mock.patch.object(ChamberManager, "ensure_kueue_webhook_namespace_exclusions"),
                    mock.patch.object(ChamberManager, "sync_kueue_configuration_to_kwok_apiserver"),
                    mock.patch.object(ChamberManager, "clear_workload_namespace"),
                    mock.patch.object(ChamberManager, "sync_kwok_nodes"),
                    mock.patch.object(ChamberManager, "run_kueue_metrics_report") as m_metrics,
                    mock.patch.object(testrunner, "apply_scenario_queues_and_wait"),
                    mock.patch.object(testrunner, "run_scenario_replay", return_value=replay_res),
                    mock.patch.object(
                        testrunner,
                        "query_cluster_status",
                        return_value=ClusterStatusSnapshot(workloads_query_ok=True),
                    ),
                    contextlib.redirect_stdout(io.StringIO()) as out_buf,
                ):
                    rc = testrunner.main(
                        [demo_dir, "--namespace", "kueue-optimizer-chamber-sigtest", "--port", "16491"]
                    )
                self.assertEqual(rc, expected_rc)
                m_cleanup.assert_called_once()
                if expect_metrics:
                    m_metrics.assert_called_once()
                else:
                    m_metrics.assert_not_called()
                    self.assertIn("Stop Reason", out_buf.getvalue())

    def test_stop_cluster_scrapers_sends_sigterm_when_system_exit_hits_settle_sleep(self) -> None:
        from runner.scraper_proc import ClusterScraper, stop_cluster_scrapers

        events: list[str] = []
        state = {"exited": False}

        class _FakeProc:
            returncode = None

            def poll(self):
                return 0 if state["exited"] else None

            def send_signal(self, sig):
                events.append(f"signal:{sig}")
                if sig == signal.SIGTERM:
                    state["exited"] = True
                    self.returncode = 0

            def wait(self, timeout=None):
                return 0

            def kill(self):
                events.append("kill")
                state["exited"] = True
                self.returncode = -9

        with tempfile.TemporaryDirectory() as td:
            log_fh = (Path(td) / "scraper.log").open("w", encoding="utf-8")
            scraper = ClusterScraper(output_dir=Path(td), proc=_FakeProc(), log_fh=log_fh, ready_file=None)  # type: ignore[arg-type]
            with mock.patch("runner.scraper_proc.time.sleep", side_effect=SystemExit(143)):
                with self.assertRaises(SystemExit) as cm:
                    stop_cluster_scrapers([scraper], settle_sec=1.5, grace_sec=5.0)
        self.assertEqual(cm.exception.code, 143)
        self.assertEqual(events, [f"signal:{signal.SIGTERM}"])

    def test_run_scenario_replay_clamps_nonpositive_status_interval(self) -> None:
        base = _load_bundle()
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=[],
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        mgr = _FakeMgr()
        with (
            mock.patch.object(
                replay,
                "query_cluster_status",
                return_value=ClusterStatusSnapshot(workloads_query_ok=True),
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=0.1,
                status_interval_sec=0.0,
                wait_for_completion=False,
            )
        self.assertEqual(res.stop_reason, "completed")

    def test_run_scenario_replay_non_main_thread_and_interrupt_paths(self) -> None:
        base = _load_bundle()
        b_dep = load_scenario_bundle(
            scenario_dir=REPO_ROOT / "testscenarios" / "self-tests" / "st89-deployment-t0-partial-status-and-preemption",
            speedup=1.0,
            skip_initial_offset=True,
        )
        # 1. Non-main thread invocation must not raise ValueError from signal.signal().
        bundle_empty = dataclasses.replace(
            base,
            scheduled_workflows=[],
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        thread_out: list[Any] = []

        def _worker() -> None:
            try:
                with (
                    mock.patch.object(
                        replay,
                        "query_cluster_status",
                        return_value=ClusterStatusSnapshot(workloads_query_ok=True),
                    ),
                    contextlib.redirect_stdout(io.StringIO()),
                ):
                    res_t = run_scenario_replay(
                        mgr=_FakeMgr(),
                        bundle=bundle_empty,
                        speedup=1.0,
                        max_run_seconds=0.1,
                        status_interval_sec=0.05,
                        wait_for_completion=False,
                    )
                thread_out.append(res_t)
            except BaseException as exc:
                thread_out.append(exc)

        t = threading.Thread(target=_worker)
        t.start()
        t.join(timeout=5.0)
        self.assertEqual(len(thread_out), 1)
        self.assertIsInstance(thread_out[0], ReplayResult, f"Thread failed: {thread_out[0]!r}")

        # 2. Interrupt during first due infra event stops remaining due_infra events and skips finally _sync_serving_workloads.
        b61 = _load_bundle("st61-tas-single-node-failure-hotswap-same-rack")
        ie_tmpl = b61.scheduled_infra_events[0]
        ie0 = dataclasses.replace(ie_tmpl, target_wall_offset_sec=0.0, seq=1)
        ie1 = dataclasses.replace(ie_tmpl, target_wall_offset_sec=0.0, seq=2, name="second-node")
        bundle_infra = dataclasses.replace(
            b_dep,
            scheduled_workflows=[],
            scheduled_infra_events=[ie0, ie1],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_pods=[],
        )
        executed_infra: list[int] = []
        wl_gets_after_sig: list[str] = []
        sig_sent = {"flag": False}

        def _fake_exec_infra(_mgr, _bundle, ie, _wall_elapsed, **_kw):
            executed_infra.append(ie.seq)
            if not sig_sent["flag"]:
                sig_sent["flag"] = True
                os.kill(os.getpid(), signal.SIGINT)
            return False, ""

        def _resp(m, p, _b):
            if sig_sent["flag"] and m == "GET" and "/workloads" in p:
                wl_gets_after_sig.append(p)
            return None

        mgr_i = _FakeMgr(responder=_resp)
        with (
            mock.patch.object(replay, "_execute_scheduled_infra_event", side_effect=_fake_exec_infra),
            mock.patch.object(
                replay,
                "query_cluster_status",
                return_value=ClusterStatusSnapshot(workloads_query_ok=True),
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res_i = run_scenario_replay(
                mgr=mgr_i,
                bundle=bundle_infra,
                speedup=1.0,
                max_run_seconds=2.0,
                status_interval_sec=0.05,
                wait_for_completion=False,
            )
        self.assertEqual(res_i.stop_reason, "interrupted")
        self.assertEqual(executed_infra, [1])
        self.assertEqual(wl_gets_after_sig, [])

    def test_submitted_zero_early_exit_requires_reachable_cluster_snapshot(self) -> None:
        base = _load_bundle()
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=[],
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        calls = [0]

        def _snap(*_a, **_kw):
            calls[0] += 1
            if calls[0] <= 2:
                return ClusterStatusSnapshot(reachable=False, workloads_query_ok=False)
            return ClusterStatusSnapshot(reachable=True, workloads_query_ok=True, pods_running=1, workloads_admitted=1)

        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=_snap),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=_FakeMgr(),
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=0.25,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res.stop_reason, "duration_reached")
        self.assertGreaterEqual(calls[0], 3)


class C29C22C23RegressionTests(unittest.TestCase):
    """Regression tests for C29 (hold/signal/batching), C22 (controller_config), and C23 (scrape_interval)."""

    def test_C29_signal_handlers_restored_when_release_t0_completion_hold_raises(self) -> None:
        """SIGINT/SIGTERM handlers are restored via try:...finally: even if release_t0_completion_hold raises."""
        bundle = dataclasses.replace(
            _load_bundle(),
            scheduled_workflows=[],
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        orig_sigint = signal.getsignal(signal.SIGINT)
        orig_sigterm = signal.getsignal(signal.SIGTERM)
        mgr = _FakeMgr()
        with (
            mock.patch.object(replay, "release_t0_completion_hold", side_effect=RuntimeError("patch failed")),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            with self.assertRaisesRegex(RuntimeError, "patch failed"):
                run_scenario_replay(
                    mgr=mgr,
                    bundle=bundle,
                    speedup=1.0,
                    max_run_seconds=0.2,
                    status_interval_sec=0.05,
                    wait_for_completion=False,
                )
        self.assertIs(signal.getsignal(signal.SIGINT), orig_sigint)
        self.assertIs(signal.getsignal(signal.SIGTERM), orig_sigterm)

    def test_C29_release_t0_hold_partial_failure_retry_404_count_annotations_none_and_stale_clear(self) -> None:
        """C29: partial failure keeps failed keys for retry, 404 excluded from count, annotations=None safe, stale keys cleared."""
        from runner.loader import InitialPodSpec

        # 1. Partial failure preserves only failed pod key for retry; 404 is popped and NOT counted as released.
        fail_p2 = {"flag": True}

        def _resp(m: str, p: str, _b: dict | None):
            if m != "PATCH":
                return None
            if p.endswith("/pods/p-ok"):
                return (200, b"{}")
            if p.endswith("/pods/p-404"):
                return (404, b'{"code":404}')
            if p.endswith("/pods/p-fail"):
                return (503, b'{"code":503}') if fail_p2["flag"] else (200, b"{}")
            return None

        mgr = _FakeMgr(responder=_resp)
        mgr._t0_completion_held_pods = [("ns", "p-ok"), ("ns", "p-fail"), ("ns", "p-404")]
        with self.assertRaisesRegex(RuntimeError, "503"):
            replay.release_t0_completion_hold(mgr)
        self.assertEqual(mgr._t0_completion_held_pods, [("ns", "p-fail")])

        # Retry succeeds and clears remaining key.
        fail_p2["flag"] = False
        self.assertEqual(replay.release_t0_completion_hold(mgr), 1)
        self.assertEqual(mgr._t0_completion_held_pods, [])

        # 2. Pure 200 + 404 batch excludes 404 from released count.
        mgr_404 = _FakeMgr(responder=_resp)
        mgr_404._t0_completion_held_pods = [("ns", "p-ok"), ("ns", "p-404")]
        self.assertEqual(replay.release_t0_completion_hold(mgr_404), 1)
        self.assertEqual(mgr_404._t0_completion_held_pods, [])

        # 3. Explicit `"annotations": None` in pod manifest is handled without TypeError.
        spec_none_ann = InitialPodSpec(
            name="p-none-ann",
            namespace="ns",
            placement="n-0",
            resource_request={},
            remaining_duration_sec=20.0,
            is_infinite=False,
            manifest={
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {"name": "p-none-ann", "namespace": "ns", "annotations": None},
            },
        )
        manifests, held_keys = replay._hold_finite_t0_pod_completion([spec_none_ann])
        self.assertEqual(manifests[0]["metadata"]["annotations"][replay.T0_COMPLETION_HOLD_ANNOTATION], "true")
        self.assertEqual(held_keys, [("ns", "p-none-ann")])

        # 4. apply_scenario_queues_and_wait clears stale _t0_completion_held_pods unconditionally when bootstrap pods are empty.
        mgr_stale = _FakeMgr()
        mgr_stale._t0_completion_held_pods = [("old-ns", "stale-pod")]
        with contextlib.redirect_stdout(io.StringIO()):
            replay.apply_scenario_queues_and_wait(mgr_stale, [], initial_pods=[], initial_workloads=[])
        self.assertEqual(mgr_stale._t0_completion_held_pods, [])

    def test_C29_plan_creation_batch_ieee754_boundary_and_remaining_wall_time(self) -> None:
        """C29: plan_creation_batch avoids IEEE 754 pass divergence and checks remaining wall time via elapsed_wall_sec."""
        tmpl = _load_bundle().scheduled_workflows[0]
        items = _synth_items(tmpl, 2)

        # 1. IEEE 754 boundary: diff = 0.0009901 <= 1e-3 -> single tier, no wait_next_second.
        i0 = dataclasses.replace(items[0], creation_epoch=1700000000.0014899)
        i1 = dataclasses.replace(items[1], creation_epoch=1700000000.00248)
        plan_same = replay.plan_creation_batch([i0, i1], max_run_seconds=60.0)
        self.assertEqual(len(plan_same.create_now), 2)
        self.assertEqual(plan_same.deferred, [])
        self.assertFalse(plan_same.wait_next_second)

        # 2. Two distinct epoch tiers (needs 2 * 2.5 = 5.0s remaining): elapsed_wall_sec shrinks remaining budget.
        t0 = dataclasses.replace(items[0], creation_epoch=1700000000.0)
        t1 = dataclasses.replace(items[1], creation_epoch=1700000001.0)
        plan_enough = replay.plan_creation_batch([t0, t1], max_run_seconds=10.0, elapsed_wall_sec=0.0)
        self.assertEqual(len(plan_enough.create_now), 1)
        self.assertEqual(len(plan_enough.deferred), 1)
        self.assertTrue(plan_enough.wait_next_second)

        plan_tight = replay.plan_creation_batch([t0, t1], max_run_seconds=10.0, elapsed_wall_sec=6.0)
        self.assertEqual(len(plan_tight.create_now), 2)
        self.assertEqual(plan_tight.deferred, [])
        self.assertEqual(plan_tight.max_workers, 1)
        self.assertFalse(plan_tight.wait_next_second)

        # 3. max_run_seconds=0.0 is treated as uncapped (same as None), permitting FIFO spacing.
        plan_zero = replay.plan_creation_batch([t0, t1], max_run_seconds=0.0, elapsed_wall_sec=100.0)
        self.assertEqual(len(plan_zero.create_now), 1)
        self.assertEqual(len(plan_zero.deferred), 1)
        self.assertTrue(plan_zero.wait_next_second)

    def test_C22_controller_config_empty_env_vars_and_wfpr_overrides(self) -> None:
        """C22: Blank env vars are ignored across all 6 vars, --no-wait-for-pods-ready clears scenario WFPR, and CLI WFPR subflags override scenario DisableWaitForPodsReady."""
        from chamber.manifests import KueueScenarioConfiguration
        from runner.controller_config import has_cli_controller_override, resolve_chamber_controller_config

        # 1. All 6 controller env vars set to "" or whitespace must behave as unset.
        empty_env = {
            "FAIR_SHARING": "",
            "FAIR_SHARING_STRATEGIES": "",
            "AFS_USAGE_HALF_LIFE": "   ",
            "AFS_SAMPLING_INTERVAL": "",
            "AFS_RESOURCE_WEIGHTS": "  ",
            "KUEUE_FEATURE_GATES": "",
        }
        sc_fs_off = KueueScenarioConfiguration(fair_sharing_enabled=False)
        with mock.patch.dict(os.environ, empty_env, clear=False):
            parser = testrunner.build_arg_parser()
            args = parser.parse_args([])
            self.assertFalse(has_cli_controller_override(args))
            cfg = resolve_chamber_controller_config(args, sc_fs_off, max_run_seconds=None)
        # FAIR_SHARING="" must NOT override scenario fairSharing=False to True.
        self.assertFalse(cfg.enable_fair_sharing)
        self.assertFalse(cfg.admission_fair_sharing.enabled)
        self.assertEqual(cfg.kueue_feature_gates, {})

        # 2. --no-wait-for-pods-ready ignores scenario waitForPodsReady and clears scenario WaitForPodsReadyUnscheduledTimeout.
        sc_wfpr = KueueScenarioConfiguration(
            fair_sharing_enabled=True,
            wfpr_raw={"timeout": "30s", "recoveryTimeout": "20s", "unscheduledTimeout": "15s"},
            raw_feature_gates={"WaitForPodsReadyUnscheduledTimeout": True, "TopologyAwareScheduling": True},
        )
        with mock.patch.dict(os.environ, empty_env, clear=False):
            parser = testrunner.build_arg_parser()
            args_no_wfpr = parser.parse_args(["--no-wait-for-pods-ready"])
            cfg_no_wfpr = resolve_chamber_controller_config(args_no_wfpr, sc_wfpr, max_run_seconds=None)
        self.assertIsNotNone(cfg_no_wfpr.wait_for_pods_ready)
        assert cfg_no_wfpr.wait_for_pods_ready is not None
        self.assertFalse(cfg_no_wfpr.wait_for_pods_ready.enabled)
        self.assertNotIn("WaitForPodsReadyUnscheduledTimeout", cfg_no_wfpr.kueue_feature_gates)
        self.assertTrue(cfg_no_wfpr.kueue_feature_gates.get("TopologyAwareScheduling"))

        # Explicit CLI WFPR subflag combined with --no-wait-for-pods-ready still raises ValueError.
        with mock.patch.dict(os.environ, empty_env, clear=False):
            parser = testrunner.build_arg_parser()
            args_conflict = parser.parse_args(["--no-wait-for-pods-ready", "--wait-for-pods-ready-timeout", "30s"])
            with self.assertRaises(ValueError):
                resolve_chamber_controller_config(args_conflict, sc_wfpr, max_run_seconds=None)

        # 3. CLI WFPR subflag against scenario DisableWaitForPodsReady=true overrides the gate instead of crashing.
        sc_disabled_wfpr = KueueScenarioConfiguration(
            fair_sharing_enabled=True,
            raw_feature_gates={"DisableWaitForPodsReady": True},
        )
        with mock.patch.dict(os.environ, empty_env, clear=False):
            parser = testrunner.build_arg_parser()
            args_sub = parser.parse_args(["--wait-for-pods-ready-timeout", "30s"])
            cfg_sub = resolve_chamber_controller_config(args_sub, sc_disabled_wfpr, max_run_seconds=None)
        self.assertIsNotNone(cfg_sub.wait_for_pods_ready)
        assert cfg_sub.wait_for_pods_ready is not None
        self.assertTrue(cfg_sub.wait_for_pods_ready.enabled)
        self.assertFalse(cfg_sub.kueue_feature_gates.get("DisableWaitForPodsReady", False))

    def test_C23_scrape_interval_st90_span_and_whitespace_env_normalization(self) -> None:
        """C23: st90 planned active raw span is > 0 (not 0.0), and whitespace PROMETHEUS_SCRAPE_INTERVAL normalizes to 10s."""
        from chamber.parsers import normalize_scrape_interval as parser_norm_scrape
        from runner.scrape_interval import (
            default_scrape_interval,
            normalize_scrape_interval,
            planned_active_raw_span_sec,
            planned_replay_seconds,
            scrape_interval_explicitly_set,
        )

        # 1. st90 (Deployment-only scenario with no execution-time.json events) has positive raw span -> auto 2s scrape.
        b90 = _load_bundle("st90-deployment-t0-delete-and-recreate-lifecycle")
        raw_span = planned_active_raw_span_sec(b90)
        self.assertGreater(raw_span, 0.0)
        planned = planned_replay_seconds(b90, speedup=1.0, max_run_seconds=None)
        self.assertGreater(planned, 0.0)
        self.assertEqual(default_scrape_interval(planned, "10s"), "2s")

        # 2. Whitespace PROMETHEUS_SCRAPE_INTERVAL is treated as unset and normalized to "10s".
        self.assertFalse(scrape_interval_explicitly_set([], {"PROMETHEUS_SCRAPE_INTERVAL": "   "}))
        self.assertEqual(normalize_scrape_interval("   "), "10s")
        self.assertEqual(default_scrape_interval(300.0, "   "), "10s")
        self.assertEqual(parser_norm_scrape("   "), "10s")
        with mock.patch.dict(os.environ, {"PROMETHEUS_SCRAPE_INTERVAL": "   "}, clear=False):
            parser = testrunner.build_arg_parser()
            args = parser.parse_args([])
            self.assertEqual(args.scrape_interval, "10s")
            mgr = ChamberManager("kueue-optimizer-chamber-scrape-ws", scrape_interval="   ")
            try:
                self.assertEqual(mgr.scrape_interval, "10s")
            finally:
                mgr.close()

    def test_pod_tolerates_taint_default_toleration_seconds_not_immune_and_delete_rest_path(self) -> None:
        """PR #28 R2 #6: Kubernetes DefaultTolerationSeconds (300s) must NOT grant NoExecute eviction immunity."""
        unreachable_taint = {"key": "node.kubernetes.io/unreachable", "effect": "NoExecute"}
        not_ready_taint = {"key": "node.kubernetes.io/not-ready", "effect": "NoExecute"}

        # 1. Pod with Kubernetes auto-injected DefaultTolerationSeconds: 300 is NOT immune -> returns False.
        default_pod_spec = {
            "tolerations": [
                {
                    "key": "node.kubernetes.io/not-ready",
                    "operator": "Exists",
                    "effect": "NoExecute",
                    "tolerationSeconds": 300,
                },
                {
                    "key": "node.kubernetes.io/unreachable",
                    "operator": "Exists",
                    "effect": "NoExecute",
                    "tolerationSeconds": 300,
                },
            ]
        }
        self.assertFalse(replay._pod_tolerates_taint(default_pod_spec, unreachable_taint))
        self.assertFalse(replay._pod_tolerates_taint(default_pod_spec, not_ready_taint))

        # 2. Pod with explicit indefinite toleration (tolerationSeconds omitted / None) IS immune -> returns True.
        indefinite_pod_spec = {
            "tolerations": [
                {
                    "key": "node.kubernetes.io/unreachable",
                    "operator": "Exists",
                    "effect": "NoExecute",
                }
            ]
        }
        self.assertTrue(replay._pod_tolerates_taint(indefinite_pod_spec, unreachable_taint))
        self.assertFalse(replay._pod_tolerates_taint(indefinite_pod_spec, not_ready_taint))

        # 3. Pod with both a finite toleration AND an explicit indefinite toleration IS immune -> returns True.
        mixed_pod_spec = {
            "tolerations": [
                {
                    "key": "node.kubernetes.io/unreachable",
                    "operator": "Exists",
                    "effect": "NoExecute",
                    "tolerationSeconds": 300,
                },
                {
                    "key": "node.kubernetes.io/unreachable",
                    "operator": "Exists",
                    "effect": "NoExecute",
                    "tolerationSeconds": None,
                },
            ]
        }
        self.assertTrue(replay._pod_tolerates_taint(mixed_pod_spec, unreachable_taint))

        # 3b. ResourceFlavor matching admits tolerations with finite tolerationSeconds (NoSchedule & spot NoExecute).
        nosched_taint = {"key": "spot", "value": "true", "effect": "NoSchedule"}
        spot_noexec_taint = {"key": "spot", "value": "true", "effect": "NoExecute"}
        spot_pod_spec = {
            "tolerations": [
                {"key": "spot", "operator": "Equal", "value": "true", "effect": "NoSchedule", "tolerationSeconds": 30},
                {"key": "spot", "operator": "Equal", "value": "true", "effect": "NoExecute", "tolerationSeconds": 30},
            ]
        }
        self.assertTrue(replay._pod_tolerates_taint(spot_pod_spec, nosched_taint))
        self.assertFalse(replay._pod_tolerates_taint(spot_pod_spec, spot_noexec_taint))
        self.assertTrue(
            replay._pod_tolerates_taint(spot_pod_spec, spot_noexec_taint, require_indefinite_no_execute=False)
        )
        spot_flavor = {"spec": {"nodeTaints": [spot_noexec_taint]}}
        self.assertTrue(_flavor_fits_node(None, spot_flavor, spot_pod_spec))

        # 4. End-to-end _fail_pods_bound_to_node evicts DefaultTolerationSeconds pod and spares indefinite pod.
        pods_payload = {
            "items": [
                {
                    "metadata": {"name": "victim-default-tol", "namespace": "mk-workloads"},
                    "spec": {"nodeName": "w01-node-00", **default_pod_spec},
                    "status": {"phase": "Running"},
                },
                {
                    "metadata": {"name": "immune-indefinite-tol", "namespace": "mk-workloads"},
                    "spec": {"nodeName": "w01-node-00", **indefinite_pod_spec},
                    "status": {"phase": "Running"},
                },
            ]
        }
        mgr = _FakeMgr(
            responder=lambda m, p, _b: (200, json.dumps(pods_payload).encode("utf-8"))
            if m == "GET" and p.startswith("/api/v1/pods?")
            else None
        )
        failed_cnt = replay._fail_pods_bound_to_node(
            mgr,
            {"mk-workloads"},
            "w01-node-00",
            reason="TaintManagerEviction",
            message="Simulated NoExecute taint eviction",
            no_execute_taints=[unreachable_taint],
        )
        self.assertEqual(failed_cnt, 1)
        patched_paths = [p for m, p, _b, _st in mgr.requests if m == "PATCH" and p.endswith("/status")]
        self.assertEqual(patched_paths, ["/api/v1/namespaces/mk-workloads/pods/victim-default-tol/status"])

        # 5. _delete_rest_path delegates to chamber.k8s_client.resource_rest_path (all 9 previously drifted kinds).
        expected_paths = [
            ("ClusterRole", "ignored", "cr-1", "/apis/rbac.authorization.k8s.io/v1/clusterroles/cr-1"),
            ("ClusterRoleBinding", "ignored", "crb-1", "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/crb-1"),
            (
                "MutatingWebhookConfiguration",
                "ignored",
                "mwc-1",
                "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/mwc-1",
            ),
            (
                "ProvisioningRequestConfig",
                "ignored",
                "prc-1",
                "/apis/kueue.x-k8s.io/v1beta2/provisioningrequestconfigs/prc-1",
            ),
            ("RayService", "team", "rs-1", "/apis/ray.io/v1/namespaces/team/rayservices/rs-1"),
            ("Role", "team", "r-1", "/apis/rbac.authorization.k8s.io/v1/namespaces/team/roles/r-1"),
            ("RoleBinding", "team", "rb-1", "/apis/rbac.authorization.k8s.io/v1/namespaces/team/rolebindings/rb-1"),
            ("StatefulSet", "team", "ss-1", "/apis/apps/v1/namespaces/team/statefulsets/ss-1"),
            (
                "ValidatingWebhookConfiguration",
                "ignored",
                "vwc-1",
                "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations/vwc-1",
            ),
        ]
        for kind, ns, name, want in expected_paths:
            self.assertEqual(replay._delete_rest_path("", kind, ns, name), want)

        # 6. _mark_finite_t0_pods_with_hold handles "metadata": None cleanly.
        from runner.loader import InitialPodSpec

        p_none_meta = InitialPodSpec(
            name="pod-none-meta",
            namespace="team",
            placement="n0",
            remaining_duration_sec=5.0,
            is_infinite=False,
            resource_request={},
            manifest={"apiVersion": "v1", "kind": "Pod", "metadata": None, "spec": {}},
        )
        docs, held = replay._hold_finite_t0_pod_completion([p_none_meta])
        self.assertEqual(held, [("team", "pod-none-meta")])
        self.assertEqual(docs[0]["metadata"]["annotations"][replay.T0_COMPLETION_HOLD_ANNOTATION], "true")

    def test_testrunner_default_nodes_fallback_cleanup_and_no_cleanup_hints(self) -> None:
        """PR #28 R2 Companion §2: testrunner.py default-nodes fallback, --cleanup ordering, -- stop, and port-forward-prometheus."""
        # 1. --cleanup skips replay duration/queueing validation.
        with (
            mock.patch.object(ChamberManager, "cleanup_chamber") as m_clean,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            rc = testrunner.main(["--cleanup", "--duration", "not-a-duration", "--queueing-mode", "invalid-mode"])
        self.assertEqual(rc, 0)
        m_clean.assert_called_once()

        # 2. argv scan for --no-cleanup / --keep stops at "--".
        parser = testrunner.build_arg_parser()
        args = parser.parse_args(["--cleanup-after", "--", "--no-cleanup"])
        testrunner._validate_mode_and_cleanup_flags(
            args, parser, ["--cleanup-after", "--", "--no-cleanup"], is_multikueue=False
        )

        # 3. 0-node has_workloads=False clears stale nodes on --skip-chamber-deploy;
        #    0-node has_workloads=True on 0-node reused chamber restores default KWOK nodes & populates bundle.nodes;
        #    --no-cleanup prints make port-forward-prometheus.
        base_bundle = _load_bundle("st02-100pct-full-cluster-saturation")
        empty_no_wl = dataclasses.replace(
            base_bundle,
            nodes=[],
            scheduled_workflows=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
            scheduled_infra_events=[],
        )
        empty_with_wl = dataclasses.replace(
            base_bundle,
            nodes=[],
            scheduled_infra_events=[],
        )

        def _run_exec(bundle_in: Any, *, live_nodes: list[dict[str, Any]]) -> tuple[list[Any], Any, str]:
            mgr = ChamberManager("kueue-optimizer-chamber-r2-ut", apiserver_port=16491, prometheus_port=19491)
            self.addCleanup(mgr.close)
            synced_calls: list[tuple[list[Any], bool]] = []
            captured_bundle: list[Any] = []

            @contextlib.contextmanager
            def _fake_mc(*_a: Any, **_kw: Any):
                yield mgr

            def _fake_replay(*, bundle: Any, **_kw: Any) -> ReplayResult:
                captured_bundle.append(bundle)
                return ReplayResult(start_epoch=1.0, end_epoch=2.0, submitted_count=0, total_pods=0)

            args_run = parser.parse_args(
                ["--skip-chamber-deploy", "--no-cleanup", "--no-metrics-report", "--port", "16491"]
            )
            plan = testrunner._SingleChamberPlan(
                bundle=bundle_in,
                controller_cfg=testrunner.ChamberControllerConfig(
                    enable_fair_sharing=True,
                    fair_sharing_strategies=(),
                    admission_fair_sharing=None,
                    wait_for_pods_ready=None,
                    kueue_feature_gates={},
                    kueue_resources_config=None,
                    manage_jobs_without_queue_name=None,
                    multi_kueue_config=None,
                ),
                mgr=mgr,
                max_run_seconds=None,
                status_interval_sec=3.0,
                auto_scrape_planned_sec=None,
            )
            buf = io.StringIO()
            with (
                mock.patch.object(testrunner, "managed_chamber", side_effect=_fake_mc),
                mock.patch.object(mgr, "detect_live_fair_sharing_enabled", return_value=True),
                mock.patch.object(mgr, "ensure_kwok_connection"),
                mock.patch.object(mgr, "wait_for_crds"),
                mock.patch.object(mgr, "apply_kwok_stages"),
                mock.patch.object(mgr, "ensure_kueue_webhook_namespace_exclusions"),
                mock.patch.object(mgr, "sync_kueue_configuration_to_kwok_apiserver"),
                mock.patch.object(mgr, "clear_workload_namespace"),
                mock.patch.object(mgr, "api_delete", return_value=(200, b"{}")),
                mock.patch.object(
                    mgr,
                    "sync_kwok_nodes",
                    side_effect=lambda nodes, remove_stale=True: synced_calls.append((list(nodes), remove_stale)),
                ),
                mock.patch.object(mgr, "list_items", return_value=live_nodes),
                mock.patch.object(testrunner, "apply_scenario_queues_and_wait"),
                mock.patch.object(testrunner, "run_scenario_replay", side_effect=_fake_replay),
                mock.patch.object(testrunner, "query_cluster_status", return_value=ClusterStatusSnapshot()),
                contextlib.redirect_stdout(buf),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                rc_run = testrunner._execute_single_chamber_run(args_run, plan)
            self.assertEqual(rc_run, 0)
            return synced_calls, captured_bundle[0], buf.getvalue()

        # Case A: 0-node has_workloads=False clears stale nodes on --skip-chamber-deploy.
        synced_a, _b_a, out_a = _run_exec(empty_no_wl, live_nodes=[])
        self.assertEqual(synced_a, [([], True)])
        self.assertIn("make port-forward NAMESPACE=kueue-optimizer-chamber-01 LOCAL_APISERVER_PORT=16491", out_a)
        self.assertNotIn("LOCAL_APISERVER_PORT=16491 LOCAL_PROMETHEUS_PORT=", out_a)
        self.assertIn(
            "make port-forward-prometheus NAMESPACE=kueue-optimizer-chamber-01 LOCAL_PROMETHEUS_PORT=19491",
            out_a,
        )

        # Case B: 0-node has_workloads=True on 0-node reused chamber restores default KWOK nodes & populates bundle.nodes.
        synced_b, b_b, _out_b = _run_exec(empty_with_wl, live_nodes=[])
        self.assertEqual(len(synced_b), 1)
        self.assertGreater(len(synced_b[0][0]), 0)
        self.assertFalse(synced_b[0][1])
        self.assertEqual(len(b_b.nodes), len(synced_b[0][0]))


class TestReplayR4Fixes(unittest.TestCase):
    """Regression tests for Round 4 replay reliability and performance fixes."""

    def test_r4_cancelled_workflow_finished_before_gc_not_double_counted(self) -> None:
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        items = _synth_items(tmpl, count=2, wall_gap=0.0, prefix="wf")
        del_ev = ScheduledWorkflowDeletion(
            target_wall_offset_sec=0.05,
            seq=10,
            raw_offset_sec=0.05,
            raw_offset_from_t0_sec=0.05,
            event_timestamp="2026-01-01T00:00:00Z",
            object_kind="JobSet",
            manifest_kind="JobSet",
            manifest_api_version="jobset.x-k8s.io/v1alpha2",
            name="wf-000",
            applied_name="wf-000",
            namespace=tmpl.namespace,
            incarnation_index=0,
            delete_reason="cancelled",
        )
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=items,
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[del_ev],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        fake_now = [1000.0]
        wl0 = (tmpl.namespace, "jobset-wf-000-11111")
        wl1 = (tmpl.namespace, "jobset-wf-001-22222")
        poll_count = [0]

        def _fake_status(*_a, **_kw) -> ClusterStatusSnapshot:
            poll_count[0] += 1
            elapsed = fake_now[0] - 1000.0
            if elapsed < 0.05:
                return ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    workloads_admitted=2,
                    present_workload_keys={wl0, wl1},
                    raw_workloads=[
                        {"metadata": {"name": wl0[1], "namespace": wl0[0], "ownerReferences": [{"name": "wf-000"}]}, "status": {"conditions": []}},
                        {"metadata": {"name": wl1[1], "namespace": wl1[0], "ownerReferences": [{"name": "wf-001"}]}, "status": {"conditions": []}},
                    ],
                )
            if elapsed < 0.30:
                # Cancelled wf-000 flips Finished=True before GC, while wf-001 is STILL running!
                return ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    workloads_admitted=1,
                    workloads_finished=1,
                    present_workload_keys={wl0, wl1},
                    finished_workload_keys={wl0},
                    raw_workloads=[
                        {"metadata": {"name": wl0[1], "namespace": wl0[0], "ownerReferences": [{"name": "wf-000"}]}, "status": {"conditions": [{"type": "Finished", "status": "True"}]}},
                        {"metadata": {"name": wl1[1], "namespace": wl1[0], "ownerReferences": [{"name": "wf-001"}]}, "status": {"conditions": []}},
                    ],
                )
            return ClusterStatusSnapshot(
                workloads_query_ok=True,
                workloads_finished=2,
                present_workload_keys={wl0, wl1},
                finished_workload_keys={wl0, wl1},
                raw_workloads=[
                    {"metadata": {"name": wl0[1], "namespace": wl0[0], "ownerReferences": [{"name": "wf-000"}]}, "status": {"conditions": [{"type": "Finished", "status": "True"}]}},
                    {"metadata": {"name": wl1[1], "namespace": wl1[0], "ownerReferences": [{"name": "wf-001"}]}, "status": {"conditions": [{"type": "Finished", "status": "True"}]}},
                ],
            )

        mgr = _FakeMgr()
        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=_fake_status),
            mock.patch("runner.replay.time.monotonic", side_effect=lambda: fake_now[0]),
            mock.patch("runner.replay.time.time", side_effect=lambda: fake_now[0]),
            mock.patch("runner.replay.time.sleep", side_effect=lambda s: fake_now.__setitem__(0, fake_now[0] + max(0.01, float(s)))),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=5.0,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res.stop_reason, "completed")
        # Must wait until wf-001 actually finishes at >= 0.30s, NOT exit prematurely at ~0.05s!
        self.assertGreaterEqual(fake_now[0] - 1000.0, 0.30)

    def test_r4_post_t0_multi_pod_podgroup_completes_as_single_workload(self) -> None:
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        pg_items = []
        for i in range(4):
            pod_man = {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {
                    "name": f"pg-member-{i}",
                    "namespace": tmpl.namespace,
                    "labels": {
                        "kueue.x-k8s.io/queue-name": tmpl.local_queue_name,
                        "kueue.x-k8s.io/pod-group-name": "pg-four",
                        "kueue.x-k8s.io/pod-group-total-count": "4",
                    },
                },
                "spec": {"containers": [{"name": "c", "image": "pause"}]},
            }
            pg_items.append(
                dataclasses.replace(
                    tmpl,
                    target_wall_offset_sec=0.0,
                    seq=i,
                    raw_offset_sec=0.0,
                    raw_offset_from_t0_sec=0.0,
                    object_kind="Pod",
                    name=f"pg-member-{i}",
                    pod_count=1,
                    manifest=pod_man,
                    incarnation_index=0,
                )
            )
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=pg_items,
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        fake_now = [1000.0]
        pg_wl_key = (tmpl.namespace, "pg-four")

        def _fake_status(*_a, **_kw) -> ClusterStatusSnapshot:
            if fake_now[0] - 1000.0 < 0.10:
                return ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    workloads_admitted=1,
                    present_workload_keys={pg_wl_key},
                )
            return ClusterStatusSnapshot(
                workloads_query_ok=True,
                workloads_finished=1,
                present_workload_keys={pg_wl_key},
                finished_workload_keys={pg_wl_key},
            )

        mgr = _FakeMgr()
        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=_fake_status),
            mock.patch("runner.replay.time.monotonic", side_effect=lambda: fake_now[0]),
            mock.patch("runner.replay.time.time", side_effect=lambda: fake_now[0]),
            mock.patch("runner.replay.time.sleep", side_effect=lambda s: fake_now.__setitem__(0, fake_now[0] + max(0.01, float(s)))),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=5.0,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res.stop_reason, "completed")
        self.assertEqual(res.submitted_count, 4)
        self.assertLess(fake_now[0] - 1000.0, 1.0)

    def test_r4_deferred_queue_delete_serving_exit_and_batch_drain(self) -> None:
        from runner.loader import ScheduledInfraEvent

        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        del_lq_ev = ScheduledInfraEvent(
            target_wall_offset_sec=0.05,
            seq=5,
            raw_offset_sec=0.05,
            raw_offset_from_t0_sec=0.05,
            event_timestamp="2026-01-01T00:00:00Z",
            event_type="Deleted",
            object_kind="LocalQueue",
            name=tmpl.local_queue_name,
            namespace=tmpl.namespace,
            manifest={"metadata": {"name": tmpl.local_queue_name, "namespace": tmpl.namespace}},
        )

        # Subtest A: Active serving Deployment + Deleted LocalQueue settles cleanly without hanging forever.
        dep_man = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "srv-web",
                "namespace": tmpl.namespace,
                "labels": {"kueue.x-k8s.io/queue-name": tmpl.local_queue_name},
            },
            "spec": {"replicas": 1, "template": {"spec": {"containers": [{"name": "c", "image": "pause"}]}}},
        }
        dep_item = dataclasses.replace(
            tmpl,
            target_wall_offset_sec=0.0,
            seq=0,
            raw_offset_sec=0.0,
            raw_offset_from_t0_sec=0.0,
            object_kind="Deployment",
            name="srv-web",
            pod_count=1,
            manifest=dep_man,
            incarnation_index=0,
        )
        bundle_srv = dataclasses.replace(
            base,
            scheduled_workflows=[dep_item],
            scheduled_infra_events=[del_lq_ev],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        fake_now = [1000.0]
        mgr_srv = _FakeMgr()
        with (
            mock.patch.object(
                replay,
                "query_cluster_status",
                return_value=ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    workloads_admitted=1,
                    present_workload_keys={(tmpl.namespace, "deployment-srv-web-aaa")},
                ),
            ),
            mock.patch("runner.replay.time.monotonic", side_effect=lambda: fake_now[0]),
            mock.patch("runner.replay.time.time", side_effect=lambda: fake_now[0]),
            mock.patch("runner.replay.time.sleep", side_effect=lambda s: fake_now.__setitem__(0, fake_now[0] + max(0.05, float(s)))),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res_srv = run_scenario_replay(
                mgr=mgr_srv,
                bundle=bundle_srv,
                speedup=1.0,
                max_run_seconds=None,
                status_interval_sec=0.5,
                wait_for_completion=True,
            )
        self.assertEqual(res_srv.stop_reason, "completed")
        self.assertLess(fake_now[0] - 1000.0, 20.0)

        # Subtest B: Batch Job + deferred Deleted LocalQueue executes DELETE once the batch Job finishes!
        batch_item = _synth_items(tmpl, count=1, wall_gap=0.0, prefix="wf")[0]
        bundle_batch = dataclasses.replace(
            base,
            scheduled_workflows=[batch_item],
            scheduled_infra_events=[del_lq_ev],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        fake_now_b = [2000.0]
        wl_b = (tmpl.namespace, "jobset-wf-000-11111")

        def _batch_status(*_a, **_kw) -> ClusterStatusSnapshot:
            if fake_now_b[0] - 2000.0 < 0.20:
                return ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    workloads_admitted=1,
                    present_workload_keys={wl_b},
                )
            return ClusterStatusSnapshot(
                workloads_query_ok=True,
                workloads_finished=1,
                present_workload_keys={wl_b},
                finished_workload_keys={wl_b},
            )

        def _batch_api(m: str, p: str, _b: Any) -> tuple[int, bytes]:
            if m == "GET" and "/workloads" in p:
                finished = fake_now_b[0] - 2000.0 >= 0.20
                wl_doc = {
                    "metadata": {
                        "name": wl_b[1],
                        "namespace": wl_b[0],
                        "ownerReferences": [{"name": "wf-000"}],
                    },
                    "spec": {"queueName": tmpl.local_queue_name, "active": True},
                    "status": {
                        "conditions": (
                            [{"type": "Finished", "status": "True"}]
                            if finished
                            else [{"type": "Admitted", "status": "True"}]
                        )
                    },
                }
                return 200, json.dumps({"items": [wl_doc]}).encode("utf-8")
            return 200, b"{}"

        mgr_b = _FakeMgr(responder=_batch_api)
        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=_batch_status),
            mock.patch("runner.replay.time.monotonic", side_effect=lambda: fake_now_b[0]),
            mock.patch("runner.replay.time.time", side_effect=lambda: fake_now_b[0]),
            mock.patch("runner.replay.time.sleep", side_effect=lambda s: fake_now_b.__setitem__(0, fake_now_b[0] + max(0.05, float(s)))),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res_b = run_scenario_replay(
                mgr=mgr_b,
                bundle=bundle_batch,
                speedup=1.0,
                max_run_seconds=10.0,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res_b.stop_reason, "completed")
        deleted_paths = [p for m, p, _b, _s in mgr_b.requests if m == "DELETE"]
        self.assertTrue(
            any(f"/localqueues/{tmpl.local_queue_name}" in p for p in deleted_paths),
            f"expected deferred LocalQueue delete to drain on batch completion, got {deleted_paths}",
        )

    def test_r4_reset_reused_chamber_workloads_clears_controllers_and_queues(self) -> None:
        deleted: list[str] = []

        class _ReuseMgr(_FakeMgr):
            def list_items(self, path: str, **_kw: Any) -> list[dict[str, Any]]:
                if path == "/api/v1/namespaces":
                    return [
                        {"metadata": {"name": "kube-system"}},
                        {"metadata": {"name": "kueue-system"}},
                        {"metadata": {"name": "prior-team"}},
                    ]
                return []

            def api_delete(self, path: str, obj=None, ignore_not_found: bool = True) -> tuple[int, bytes]:
                deleted.append(path)
                return 200, b"{}"

        replay.reset_reused_chamber_workloads(
            _ReuseMgr(),  # type: ignore[arg-type]
            ["team-a"],
            infra_pods_namespace="infra-pods",
        )
        self.assertIn("/apis/apps/v1/namespaces/team-a/deployments", deleted)
        self.assertIn("/apis/apps/v1/namespaces/prior-team/deployments", deleted)
        self.assertIn("/api/v1/namespaces/infra-pods/pods", deleted)
        self.assertIn("/apis/kueue.x-k8s.io/v1beta2/clusterqueues", deleted)
        self.assertFalse(any("kube-system" in p or "kueue-system" in p for p in deleted))

    def test_r4_standalone_pod_prefix_isolation_and_minimal_node_update_and_notready_taint(self) -> None:
        from runner.loader import ScheduledInfraEvent

        # P2-1: No prefix collision between standalone pod "app" and workload "pod-app-web-abc12".
        self.assertTrue(replay._workload_name_matches_owner("pod-app-a1b2c", "Pod", "app"))
        self.assertFalse(replay._workload_name_matches_owner("pod-app-web-a1b2c", "Pod", "app"))

        # P2-6: Minimal Node Update with has_explicit_labels=False preserves existing live labels.
        live_node = {
            "metadata": {"name": "n-live", "labels": {"kubernetes.io/hostname": "n-live", "gpu-pool": "h100"}},
            "status": {"allocatable": {"cpu": "8"}, "capacity": {"cpu": "8"}},
        }
        mgr = _FakeMgr(
            responder=lambda m, p, _b: (200, json.dumps(live_node).encode("utf-8"))
            if m == "GET" and p == "/api/v1/nodes/n-live"
            else (200, b"{}")
        )
        upd_ev = ScheduledInfraEvent(
            target_wall_offset_sec=1.0,
            seq=1,
            raw_offset_sec=1.0,
            raw_offset_from_t0_sec=1.0,
            event_timestamp="2026-01-01T00:00:01Z",
            event_type="Update",
            object_kind="Node",
            name="n-live",
            manifest={"apiVersion": "v1", "kind": "Node", "metadata": {"name": "n-live", "annotations": {}}},
            has_explicit_labels=False,
        )
        base_bundle = _load_bundle()
        with contextlib.redirect_stdout(io.StringIO()):
            _execute_scheduled_infra_event(mgr, base_bundle, upd_ev, wall_elapsed=1.0)  # type: ignore[arg-type]
        meta_patches = [b for m, p, b, _s in mgr.requests if m == "PATCH" and p == "/api/v1/nodes/n-live"]
        for mp in meta_patches:
            lbls = (mp.get("metadata") or {}).get("labels") or {}
            self.assertNotIn("gpu-pool", lbls, f"must not null-delete live label on minimal Update: {mp}")

        # P2-9: Post-t0 Node New with is_not_ready=True injects node.kubernetes.io/not-ready:NoSchedule taint.
        applied_docs: list[dict[str, Any]] = []

        class _CapMgr(_FakeMgr):
            def ssa_apply_doc(self, doc: dict) -> None:
                applied_docs.append(doc)

        nr_ev = ScheduledInfraEvent(
            target_wall_offset_sec=2.0,
            seq=2,
            raw_offset_sec=2.0,
            raw_offset_from_t0_sec=2.0,
            event_timestamp="2026-01-01T00:00:02Z",
            event_type="New",
            object_kind="Node",
            name="n-nr",
            manifest={"apiVersion": "v1", "kind": "Node", "metadata": {"name": "n-nr"}, "spec": {}},
            is_not_ready=True,
        )
        with contextlib.redirect_stdout(io.StringIO()):
            _execute_scheduled_infra_event(_CapMgr(), base_bundle, nr_ev, wall_elapsed=2.0)  # type: ignore[arg-type]
        self.assertEqual(len(applied_docs), 1)
        taints = applied_docs[0].get("spec", {}).get("taints") or []
        self.assertIn({"key": "node.kubernetes.io/not-ready", "effect": "NoSchedule"}, taints)

    def test_r4_serving_node_failure_preserved_and_finally_skips_sync_on_exception(self) -> None:
        # P2-3: Serving Pod failing due to NodeFailure must NOT be rewritten to Evicted/Preempted.
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        dep_man = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "srv-nf",
                "namespace": tmpl.namespace,
                "labels": {"kueue.x-k8s.io/queue-name": tmpl.local_queue_name},
            },
            "spec": {"replicas": 1, "template": {"spec": {"containers": [{"name": "c", "image": "pause"}]}}},
        }
        dep_item = dataclasses.replace(
            tmpl,
            target_wall_offset_sec=0.0,
            seq=0,
            raw_offset_sec=0.0,
            raw_offset_from_t0_sec=0.0,
            object_kind="Deployment",
            name="srv-nf",
            pod_count=1,
            manifest=dep_man,
            incarnation_index=0,
        )
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=[dep_item],
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        wl_name = "pod-srv-nf-abc12-xyz"
        raw_wl = {
            "metadata": {
                "name": wl_name,
                "namespace": tmpl.namespace,
                "ownerReferences": [{"kind": "Pod", "name": "srv-nf-abc12-xyz"}],
            },
            "status": {
                "conditions": [
                    {"type": "Admitted", "status": "True", "reason": "Admitted"},
                    {"type": "Finished", "status": "True", "reason": "PodFailed"},
                ]
            },
        }
        mgr = _FakeMgr(
            responder=lambda m, p, _b: (
                (200, json.dumps({"items": [{"metadata": {"name": "srv-nf-abc12-xyz", "namespace": tmpl.namespace}, "status": {"phase": "Failed", "reason": "NodeFailure"}}]}).encode("utf-8"))
                if m == "GET" and "/pods" in p
                else (200, json.dumps({"items": [raw_wl]}).encode("utf-8"))
                if m == "GET" and "/workloads" in p
                else (200, b"{}")
            )
        )
        fake_now = [1000.0]
        with (
            mock.patch.object(
                replay,
                "query_cluster_status",
                return_value=ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    present_workload_keys={(tmpl.namespace, wl_name)},
                    finished_workload_keys={(tmpl.namespace, wl_name)},
                    raw_workloads=[raw_wl],
                ),
            ),
            mock.patch("runner.replay.time.monotonic", side_effect=lambda: fake_now[0]),
            mock.patch("runner.replay.time.time", side_effect=lambda: fake_now[0]),
            mock.patch("runner.replay.time.sleep", side_effect=lambda s: fake_now.__setitem__(0, fake_now[0] + max(0.25, float(s)))),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=2.0,
                status_interval_sec=0.5,
                wait_for_completion=True,
            )
        self.assertIn(res.stop_reason, ("completed", "duration_reached"))
        # Poll loop reused snap.raw_workloads (at most 1 final GET in finally: after normal exit) AND preserved Finished/PodFailed!
        wl_gets = [p for m, p, _b, _s in mgr.requests if m == "GET" and "/workloads" in p]
        self.assertLessEqual(len(wl_gets), 1, f"expected snap.raw_workloads reuse during polling, got {wl_gets}")
        rec = mgr._retired_serving_workloads.get((tmpl.namespace, wl_name)) or {}
        rec_conds = (rec.get("status") or {}).get("conditions") or []
        self.assertTrue(
            any(c.get("type") == "Finished" and c.get("reason") == "PodFailed" for c in rec_conds),
            f"expected Finished/PodFailed preserved, got {rec_conds}",
        )
        self.assertFalse(
            any(c.get("type") in ("Evicted", "Preempted") or c.get("reason") == "Preempted" for c in rec_conds),
            f"must not fabricate Evicted/Preempted on NodeFailure: {rec_conds}",
        )
        preempt_patches = [
            b
            for m, p, b, _s in mgr.requests
            if m == "PATCH"
            and "/workloads/" in p
            and any(c.get("reason") == "Preempted" for c in ((b or {}).get("status") or {}).get("conditions") or [])
        ]
        self.assertEqual(preempt_patches, [], f"must not fabricate Preempted on NodeFailure: {preempt_patches}")

        # P2-10: SystemExit inside replay loop skips finally: _sync_serving_workloads()!
        mgr_exc = _FakeMgr()
        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=SystemExit(129)),
            contextlib.redirect_stdout(io.StringIO()),
            self.assertRaises(SystemExit),
        ):
            run_scenario_replay(
                mgr=mgr_exc,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=5.0,
                status_interval_sec=0.1,
                wait_for_completion=True,
            )
        exc_wl_gets = [p for m, p, _b, _s in mgr_exc.requests if m == "GET" and "/workloads" in p]
        self.assertEqual(exc_wl_gets, [], f"finally must skip _sync_serving_workloads on SystemExit: {exc_wl_gets}")

    def test_r4_recreated_incarnation_clears_cancelled_owner_specs_and_completes(self) -> None:
        """Incarnation 0 deleted unfinished must not swallow incarnation 1's Workload on recreation."""
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        ns = tmpl.namespace
        man0 = copy.deepcopy(tmpl.manifest)
        man0.setdefault("metadata", {})["name"] = "wf-reuse"
        inc0 = dataclasses.replace(
            tmpl,
            target_wall_offset_sec=0.0,
            seq=0,
            raw_offset_sec=0.0,
            raw_offset_from_t0_sec=0.0,
            name="wf-reuse",
            manifest=man0,
            incarnation_index=0,
        )
        inc1 = dataclasses.replace(
            inc0,
            target_wall_offset_sec=0.10,
            seq=1,
            raw_offset_sec=0.10,
            raw_offset_from_t0_sec=0.10,
            incarnation_index=1,
        )
        del0 = ScheduledWorkflowDeletion(
            target_wall_offset_sec=0.05,
            seq=0,
            raw_offset_sec=0.05,
            raw_offset_from_t0_sec=0.05,
            event_timestamp="",
            object_kind="JobSet",
            manifest_kind="JobSet",
            manifest_api_version="jobset.x-k8s.io/v1alpha2",
            name="wf-reuse",
            applied_name="wf-reuse",
            namespace=ns,
            delete_reason="cancelled",
            incarnation_index=0,
            has_later_incarnation=True,
        )
        bundle = dataclasses.replace(
            base,
            scheduled_workflows=[inc0, inc1],
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=[del0],
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        fake_now = [1000.0]
        wl_inc0 = (ns, "jobset-wf-reuse-11111")
        wl_inc1 = (ns, "jobset-wf-reuse-22222")

        def _fake_status(*_a, **_kw) -> ClusterStatusSnapshot:
            elapsed = fake_now[0] - 1000.0
            if elapsed < 0.05:
                return ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    workloads_admitted=1,
                    present_workload_keys={wl_inc0},
                )
            if elapsed < 0.10:
                return ClusterStatusSnapshot(workloads_query_ok=True)
            if elapsed < 0.20:
                return ClusterStatusSnapshot(
                    workloads_query_ok=True,
                    workloads_admitted=1,
                    present_workload_keys={wl_inc1},
                )
            return ClusterStatusSnapshot(
                workloads_query_ok=True,
                workloads_finished=1,
                present_workload_keys={wl_inc1},
                finished_workload_keys={wl_inc1},
            )

        def _api_resp(m: str, p: str, _b: Any) -> tuple[int, bytes]:
            elapsed = fake_now[0] - 1000.0
            if m == "GET" and p == f"/apis/kueue.x-k8s.io/v1beta2/namespaces/{ns}/workloads":
                if elapsed < 0.06:
                    return (
                        200,
                        json.dumps(
                            {
                                "items": [
                                    {
                                        "metadata": {
                                            "name": wl_inc0[1],
                                            "namespace": ns,
                                            "ownerReferences": [{"kind": "JobSet", "name": "wf-reuse"}],
                                        },
                                        "status": {"conditions": [{"type": "Admitted", "status": "True"}]},
                                    }
                                ]
                            }
                        ).encode("utf-8"),
                    )
                return (200, b'{"items": []}')
            if m == "GET" and p.endswith("/jobsets/wf-reuse") and 0.05 <= elapsed < 0.10:
                return (404, b'{"code":404}')
            return (200, b"{}")

        mgr = _FakeMgr(responder=_api_resp)
        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=_fake_status),
            mock.patch("runner.replay.time.monotonic", side_effect=lambda: fake_now[0]),
            mock.patch("runner.replay.time.time", side_effect=lambda: fake_now[0]),
            mock.patch("runner.replay.time.sleep", side_effect=lambda s: fake_now.__setitem__(0, fake_now[0] + max(0.01, float(s)))),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res = run_scenario_replay(
                mgr=mgr,
                bundle=bundle,
                speedup=1.0,
                max_run_seconds=2.0,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res.stop_reason, "completed")
        self.assertLess(fake_now[0] - 1000.0, 1.0)

    def test_r4_post_t0_podgroup_cancellation_deduplicated_and_unsubmitted_denominator(self) -> None:
        """Cancelling a K-Pod PodGroup increments cancelled count once and tracks unsubmitted denominator."""
        base = _load_bundle()
        tmpl = base.scheduled_workflows[0]
        ns = tmpl.namespace

        def _make_pg_pods(pg_name: str, count: int, offset_sec: float, seq_start: int) -> list[Any]:
            out = []
            for idx in range(count):
                pod_man = {
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "metadata": {
                        "name": f"{pg_name}-m{idx}",
                        "namespace": ns,
                        "labels": {
                            "kueue.x-k8s.io/queue-name": tmpl.local_queue_name,
                            "kueue.x-k8s.io/pod-group-name": pg_name,
                            "kueue.x-k8s.io/pod-group-total-count": str(count),
                        },
                    },
                    "spec": {"containers": [{"name": "c", "image": "pause"}]},
                }
                out.append(
                    dataclasses.replace(
                        tmpl,
                        target_wall_offset_sec=offset_sec,
                        seq=seq_start + idx,
                        raw_offset_sec=offset_sec,
                        raw_offset_from_t0_sec=offset_sec,
                        object_kind="Pod",
                        name=f"{pg_name}-m{idx}",
                        pod_count=1,
                        manifest=pod_man,
                        incarnation_index=0,
                    )
                )
            return out

        def _make_pg_dels(pg_name: str, count: int, offset_sec: float, seq_start: int) -> list[ScheduledWorkflowDeletion]:
            return [
                ScheduledWorkflowDeletion(
                    target_wall_offset_sec=offset_sec,
                    seq=seq_start + idx,
                    raw_offset_sec=offset_sec,
                    raw_offset_from_t0_sec=offset_sec,
                    event_timestamp="",
                    object_kind="Pod",
                    manifest_kind="Pod",
                    manifest_api_version="v1",
                    name=f"{pg_name}-m{idx}",
                    applied_name=f"{pg_name}-m{idx}",
                    namespace=ns,
                    delete_reason="cancelled",
                    incarnation_index=0,
                    has_later_incarnation=False,
                )
                for idx in range(count)
            ]

        # Subtest A: 4-Pod PodGroup cancelled at 0.05s alongside 3 sibling Jobs finishing at 0.40s.
        pg_items = _make_pg_pods("pg-four", 4, 0.0, seq_start=0)
        siblings = [
            dataclasses.replace(s, seq=10 + i)
            for i, s in enumerate(_synth_items(tmpl, count=3, wall_gap=0.0, prefix="sib"))
        ]
        pg_dels = _make_pg_dels("pg-four", 4, 0.05, seq_start=0)
        bundle_a = dataclasses.replace(
            base,
            scheduled_workflows=pg_items + siblings,
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=pg_dels,
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        fake_now_a = [1000.0]
        sib_wls = {(ns, f"jobset-sib-{i:03d}-11111") for i in range(3)}
        pg_wl = (ns, "pg-four")

        def _status_a(*_a, **_kw) -> ClusterStatusSnapshot:
            elapsed = fake_now_a[0] - 1000.0
            if elapsed < 0.06:
                present = set(sib_wls) | {pg_wl}
                return ClusterStatusSnapshot(workloads_query_ok=True, workloads_admitted=4, present_workload_keys=present)
            if elapsed < 0.40:
                return ClusterStatusSnapshot(workloads_query_ok=True, workloads_admitted=3, present_workload_keys=set(sib_wls))
            return ClusterStatusSnapshot(
                workloads_query_ok=True,
                workloads_finished=3,
                present_workload_keys=set(sib_wls),
                finished_workload_keys=set(sib_wls),
            )

        mgr_a = _FakeMgr()
        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=_status_a),
            mock.patch("runner.replay.time.monotonic", side_effect=lambda: fake_now_a[0]),
            mock.patch("runner.replay.time.time", side_effect=lambda: fake_now_a[0]),
            mock.patch("runner.replay.time.sleep", side_effect=lambda s: fake_now_a.__setitem__(0, fake_now_a[0] + max(0.01, float(s)))),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res_a = run_scenario_replay(
                mgr=mgr_a,
                bundle=bundle_a,
                speedup=1.0,
                max_run_seconds=2.0,
                status_interval_sec=0.05,
                wait_for_completion=True,
            )
        self.assertEqual(res_a.stop_reason, "completed")
        self.assertGreaterEqual(fake_now_a[0] - 1000.0, 0.40)

        # Subtest B: Unsubmitted 4-Pod PodGroup (scheduled at 0.50s) alongside 1 fast Job finishing at 0.12s.
        # Partial cancellation of 2 members at 0.04s keeps denominator=2; cancelling remaining 2 at 0.08s drops it to 1.
        fast_job = _synth_items(tmpl, count=1, wall_gap=0.0, prefix="fast")[0]
        unsub_pg = _make_pg_pods("pg-unsub", 4, 0.50, seq_start=10)
        unsub_dels = _make_pg_dels("pg-unsub", 2, 0.04, seq_start=0) + [
            dataclasses.replace(d, target_wall_offset_sec=0.08, raw_offset_sec=0.08, raw_offset_from_t0_sec=0.08, seq=2 + i)
            for i, d in enumerate(_make_pg_dels("pg-unsub", 4, 0.08, seq_start=0)[2:])
        ]
        bundle_b = dataclasses.replace(
            base,
            scheduled_workflows=[fast_job] + unsub_pg,
            scheduled_infra_events=[],
            scheduled_workflow_updates=[],
            scheduled_workflow_deletions=unsub_dels,
            initial_workloads=[],
            initial_deployments=[],
            initial_pods=[],
        )
        fake_now_b = [2000.0]
        fast_wl = (ns, "jobset-fast-000-11111")

        def _status_b(*_a, **_kw) -> ClusterStatusSnapshot:
            if fake_now_b[0] - 2000.0 < 0.12:
                return ClusterStatusSnapshot(workloads_query_ok=True, workloads_admitted=1, present_workload_keys={fast_wl})
            return ClusterStatusSnapshot(
                workloads_query_ok=True,
                workloads_finished=1,
                present_workload_keys={fast_wl},
                finished_workload_keys={fast_wl},
            )

        out_b = io.StringIO()
        mgr_b = _FakeMgr()
        with (
            mock.patch.object(replay, "query_cluster_status", side_effect=_status_b),
            mock.patch("runner.replay.time.monotonic", side_effect=lambda: fake_now_b[0]),
            mock.patch("runner.replay.time.time", side_effect=lambda: fake_now_b[0]),
            mock.patch("runner.replay.time.sleep", side_effect=lambda s: fake_now_b.__setitem__(0, fake_now_b[0] + max(0.01, float(s)))),
            contextlib.redirect_stdout(out_b),
        ):
            res_b = run_scenario_replay(
                mgr=mgr_b,
                bundle=bundle_b,
                speedup=1.0,
                max_run_seconds=2.0,
                status_interval_sec=0.03,
                wait_for_completion=True,
            )
        self.assertEqual(res_b.stop_reason, "completed")
        log_b = out_b.getvalue()
        self.assertIn("done=0/2", log_b)
        self.assertIn("done=1/1", log_b)

    def test_r4_reset_reused_chamber_workloads_polls_queues_until_empty_and_warns_on_timeout(self) -> None:
        """reset_reused_chamber_workloads polls LocalQueue/ClusterQueue/RF/Topology/Cohort until empty or warns."""
        # Subtest A: Terminating LocalQueue & ClusterQueue clear on 2nd poll.
        polls: dict[str, int] = {}

        class _DrainingMgr(_FakeMgr):
            def list_items(self, path: str, **_kw: Any) -> list[dict[str, Any]]:
                if path == "/api/v1/namespaces":
                    return [{"metadata": {"name": "team-a"}}]
                polls[path] = polls.get(path, 0) + 1
                if path in (
                    "/apis/kueue.x-k8s.io/v1beta2/namespaces/team-a/localqueues",
                    "/apis/kueue.x-k8s.io/v1beta2/clusterqueues",
                ) and polls[path] == 1:
                    return [{"metadata": {"name": "still-terminating"}}]
                return []

        err_a = io.StringIO()
        with (
            mock.patch("runner.replay.time.sleep") as sleep_mock,
            contextlib.redirect_stderr(err_a),
        ):
            replay.reset_reused_chamber_workloads(
                _DrainingMgr(),  # type: ignore[arg-type]
                ["team-a"],
                wait_timeout_sec=5.0,
            )
        self.assertGreaterEqual(polls.get("/apis/kueue.x-k8s.io/v1beta2/namespaces/team-a/localqueues", 0), 2)
        self.assertGreaterEqual(polls.get("/apis/kueue.x-k8s.io/v1beta2/clusterqueues", 0), 2)
        self.assertGreaterEqual(sleep_mock.call_count, 1)
        self.assertEqual(err_a.getvalue(), "")

        # Subtest B: Stuck ClusterQueue times out under small wait_timeout_sec and emits WARNING.
        class _StuckMgr(_FakeMgr):
            def list_items(self, path: str, **_kw: Any) -> list[dict[str, Any]]:
                if path == "/api/v1/namespaces":
                    return [{"metadata": {"name": "team-a"}}]
                if path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues":
                    return [{"metadata": {"name": "stuck-cq"}}]
                return []

        err_b = io.StringIO()
        with contextlib.redirect_stderr(err_b):
            replay.reset_reused_chamber_workloads(
                _StuckMgr(),  # type: ignore[arg-type]
                ["team-a"],
                wait_timeout_sec=0.15,
            )
        self.assertIn("WARNING:", err_b.getvalue())
        self.assertIn("clusterqueues", err_b.getvalue())


if __name__ == "__main__":
    unittest.main()
