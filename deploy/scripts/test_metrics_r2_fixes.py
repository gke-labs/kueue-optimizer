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

"""Regression tests for PR #28 Round 2 Metrics & Section 5.4 Saturation fixes (#17-#23)."""

from __future__ import annotations

import os
import sys
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from chamber.parsers import parse_rfc3339_epoch
import metrics.aggregations as agg
import metrics.multikueue as mk
from metrics.prometheus import PrometheusClient
import metrics.saturation as sat
import multikueue_metrics_report as mk_cli


def _iso(epoch: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch))


def _node(name: str, alloc: dict[str, str]) -> dict:
    return {"metadata": {"name": name}, "status": {"allocatable": dict(alloc)}}


def _podset(
    name: str,
    count: int,
    res: dict[str, str],
    *,
    dur: float | None = None,
    min_count: int | None = None,
) -> dict:
    tpl: dict = {"spec": {"containers": [{"name": "c", "resources": {"requests": dict(res), "limits": dict(res)}}]}}
    if dur is not None:
        tpl["metadata"] = {"annotations": {sat.ANN_POD_EXEC_TIME: str(dur)}}
    ps: dict = {"name": name, "count": count, "template": tpl}
    if min_count is not None:
        ps["minCount"] = min_count
    return ps


def _cond(
    ctype: str,
    status: str,
    epoch: float,
    reason: str = "",
    message: str = "",
) -> dict:
    c: dict = {
        "type": ctype,
        "status": status,
        "lastTransitionTime": _iso(epoch),
    }
    if reason:
        c["reason"] = reason
    if message:
        c["message"] = message
    return c


def _pod(
    name: str,
    phase: str,
    start_epoch: float | None = None,
    fin_epoch: float | None = None,
    *,
    ns: str = "ai-lab",
    created_epoch: float | None = None,
    labels: dict[str, str] | None = None,
    annotations: dict[str, str] | None = None,
    owner_refs: list[dict] | None = None,
    res: dict[str, str] | None = None,
    container_started_epoch: float | None = None,
) -> dict:
    meta: dict = {"name": name, "uid": f"uid-{name}", "namespace": ns}
    if created_epoch is not None:
        meta["creationTimestamp"] = _iso(created_epoch)
    if labels:
        meta["labels"] = dict(labels)
    if annotations:
        meta["annotations"] = dict(annotations)
    if owner_refs:
        meta["ownerReferences"] = list(owner_refs)
    status: dict = {"phase": phase}
    if start_epoch is not None:
        status["startTime"] = _iso(start_epoch)
    if fin_epoch is not None:
        cs_start = container_started_epoch if container_started_epoch is not None else start_epoch
        term: dict = {"finishedAt": _iso(fin_epoch)}
        if cs_start is not None:
            term["startedAt"] = _iso(cs_start)
        status["containerStatuses"] = [{"state": {"terminated": term}}]
    elif container_started_epoch is not None:
        status["containerStatuses"] = [{"state": {"running": {"startedAt": _iso(container_started_epoch)}}}]
    req = res if res is not None else {"google.com/tpu": "4"}
    return {
        "metadata": meta,
        "spec": {"containers": [{"name": "c", "resources": {"requests": dict(req)}}]},
        "status": status,
    }


def _wl(
    name: str,
    podsets: list[dict],
    conditions: list[dict],
    *,
    ns: str = "ai-lab",
    owner_refs: list[dict] | None = None,
    admission: dict | None = None,
    requeue_count: int | None = None,
    cluster_name: str | None = None,
    labels: dict[str, str] | None = None,
) -> dict:
    meta: dict = {"name": name, "namespace": ns}
    if owner_refs:
        meta["ownerReferences"] = list(owner_refs)
    if labels:
        meta["labels"] = dict(labels)
    st: dict = {"conditions": list(conditions)}
    if admission is not None:
        st["admission"] = admission
    if requeue_count is not None:
        st["requeueState"] = {"count": requeue_count}
    if cluster_name is not None:
        st["clusterName"] = cluster_name
    return {"metadata": meta, "spec": {"podSets": podsets}, "status": st}


class TestSaturationRound2Fixes(unittest.TestCase):
    T0 = 1700000000.0
    TPU = "google.com/tpu"

    def test_17_failed_jobfinished_and_zero_succeeded_podgroup_excluded(self) -> None:
        """#17: Failed Jobs (reason=JobFinished) & 0/2 PodGroups are excluded_interrupted with 0 credit."""
        backoff_msg = "Job has reached the specified backoff limit"
        deadline_msg = "Job was active longer than specified deadline"

        wl_backoff = _wl(
            "wl-job-backoff",
            [_podset("main", 2, {self.TPU: "4"}, dur=100)],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
                _cond("Finished", "True", self.T0 + 100, "JobFinished", backoff_msg),
            ],
        )

        # N2a: 2 Failed pods
        res_n2a = sat.classify_workload_for_saturation(
            wl_backoff,
            [
                _pod("p0", "Failed", self.T0, self.T0 + 50),
                _pod("p1", "Failed", self.T0, self.T0 + 50),
            ],
            self.T0,
            self.T0 + 200,
        )
        self.assertEqual(res_n2a.outcome, "excluded_interrupted")
        self.assertEqual(res_n2a.eff_res_sec, {})

        # N2b: 1 Succeeded + 1 Failed pod
        res_n2b = sat.classify_workload_for_saturation(
            wl_backoff,
            [
                _pod("p0", "Succeeded", self.T0, self.T0 + 100),
                _pod("p1", "Failed", self.T0, self.T0 + 50),
            ],
            self.T0,
            self.T0 + 200,
        )
        self.assertEqual(res_n2b.outcome, "excluded_interrupted")
        self.assertEqual(res_n2b.eff_res_sec, {})

        # N2c: MultiKueue GC-recovered failed Job (pods=[]) — backoff limit & deadline
        for msg in (backoff_msg, deadline_msg):
            wl_gc_fail = _wl(
                "wl-gc-fail",
                [_podset("main", 2, {self.TPU: "4"}, dur=100)],
                [
                    _cond("QuotaReserved", "True", self.T0),
                    _cond("Admitted", "True", self.T0),
                    _cond("Finished", "True", self.T0 + 100, "JobFinished", msg),
                ],
            )
            res_gc_fail = sat.classify_workload_for_saturation(wl_gc_fail, [], self.T0, self.T0 + 200)
            self.assertEqual(res_gc_fail.outcome, "excluded_interrupted", msg=msg)
            self.assertEqual(res_gc_fail.eff_res_sec, {}, msg=msg)

        # Positive GC-recovered JobFinished ("Job finished successfully") still credits 100%
        wl_gc_ok = _wl(
            "wl-gc-ok",
            [_podset("main", 2, {self.TPU: "4"}, dur=100)],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
                _cond("Finished", "True", self.T0 + 100, "JobFinished", "Job finished successfully"),
            ],
        )
        res_gc_ok = sat.classify_workload_for_saturation(wl_gc_ok, [], self.T0, self.T0 + 200)
        self.assertEqual(res_gc_ok.outcome, "completed")
        self.assertAlmostEqual(res_gc_ok.eff_res_sec[self.TPU], 800.0, places=6)

        # Ambiguous JobFinished with empty message and unrecovered failed PodSet (1/2) -> excluded_interrupted
        wl_jf_unrec = _wl(
            "wl-jf-unrec",
            [_podset("main", 2, {self.TPU: "4"}, dur=100)],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
                _cond("Finished", "True", self.T0 + 100, "JobFinished", ""),
            ],
        )
        res_jf_unrec = sat.classify_workload_for_saturation(
            wl_jf_unrec,
            [
                _pod("p0", "Succeeded", self.T0, self.T0 + 100),
                _pod("p1", "Failed", self.T0, self.T0 + 50),
            ],
            self.T0,
            self.T0 + 200,
        )
        self.assertEqual(res_jf_unrec.outcome, "excluded_interrupted")
        self.assertEqual(res_jf_unrec.eff_res_sec, {})

        # N2d: 0/2-succeeded PodGroup (with or without message) -> excluded_interrupted
        for pg_msg in ("Pods succeeded: 0/2.", ""):
            wl_pg0 = _wl(
                "wl-pg-0-of-2",
                [_podset("main", 2, {self.TPU: "4"}, dur=100)],
                [
                    _cond("QuotaReserved", "True", self.T0),
                    _cond("Admitted", "True", self.T0),
                    _cond("Finished", "True", self.T0 + 100, "Succeeded", pg_msg),
                ],
            )
            res_pg0 = sat.classify_workload_for_saturation(
                wl_pg0,
                [
                    _pod("p0", "Failed", self.T0, self.T0 + 50),
                    _pod("p1", "Failed", self.T0, self.T0 + 50),
                ],
                self.T0,
                self.T0 + 200,
            )
            self.assertEqual(res_pg0.outcome, "excluded_interrupted")
            self.assertEqual(res_pg0.eff_res_sec, {})

    def test_18_gc_recovered_multi_wave_no_math_ceil_overcredit(self) -> None:
        """#18: GC-recovered uneven multi-wave credits min(requested*dur, admitted*eff_wall), not math.ceil."""
        # minCount=2, count=5, admitted=4, 4 TPU/pod, dur=100s, wall=200s, pods=[] -> 2000.0 (not 3200.0)
        wl_5_4 = _wl(
            "wl-5-4",
            [_podset("main", 5, {self.TPU: "4"}, dur=100, min_count=2)],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
                _cond("Finished", "True", self.T0 + 200, "Succeeded"),
            ],
            admission={
                "clusterQueue": "cq",
                "podSetAssignments": [{"name": "main", "count": 4, "resourceUsage": {self.TPU: "16"}}],
            },
        )
        res_5_4 = sat.classify_workload_for_saturation(wl_5_4, [], self.T0, self.T0 + 300)
        self.assertEqual(res_5_4.outcome, "completed")
        self.assertAlmostEqual(res_5_4.eff_res_sec[self.TPU], 2000.0, places=6)
        self.assertAlmostEqual(res_5_4.full_res_sec[self.TPU], 2000.0, places=6)

        # Window-straddling: eff_wall=100s -> eff=admitted*100*4=1600.0, full=requested*100*4=2000.0
        res_straddle = sat.classify_workload_for_saturation(wl_5_4, [], self.T0 + 100, self.T0 + 300)
        self.assertEqual(res_straddle.outcome, "completed")
        self.assertAlmostEqual(res_straddle.eff_res_sec[self.TPU], 1600.0, places=6)
        self.assertAlmostEqual(res_straddle.full_res_sec[self.TPU], 2000.0, places=6)

        # count=5, admitted=2, dur=100s, wall=300s -> 2.5 * 8 * 100 = 2000.0 (not 2400.0)
        wl_5_2 = _wl(
            "wl-5-2",
            [_podset("main", 5, {self.TPU: "4"}, dur=100, min_count=2)],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
                _cond("Finished", "True", self.T0 + 300, "Succeeded"),
            ],
            admission={
                "clusterQueue": "cq",
                "podSetAssignments": [{"name": "main", "count": 2, "resourceUsage": {self.TPU: "8"}}],
            },
        )
        res_5_2 = sat.classify_workload_for_saturation(wl_5_2, [], self.T0, self.T0 + 400)
        self.assertAlmostEqual(res_5_2.eff_res_sec[self.TPU], 2000.0, places=6)

    def test_19_kubeflow_and_unknown_multipodset_fallback(self) -> None:
        """#19: Kubeflow replica-type matching and unknown multi-PodSet graceful fallback."""
        self.assertTrue(
            sat._pod_matches_podset(
                {"metadata": {"labels": {"training.kubeflow.org/replica-type": "Master"}}}, "master"
            )
        )
        self.assertTrue(
            sat._pod_matches_podset(
                {"metadata": {"labels": {"training.kubeflow.org/replica-type": "worker"}}}, "worker"
            )
        )

        # Case 1: Kubeflow PyTorchJob with 1 replaced failed worker pod -> 1200.0 TPU-s (not 0.0)
        wl_pt_done = _wl(
            "pytorch-done",
            [
                _podset("master", 1, {self.TPU: "4"}, dur=100),
                _podset("worker", 2, {self.TPU: "4"}, dur=100),
            ],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
                _cond("Finished", "True", self.T0 + 180, "Succeeded"),
            ],
        )
        pt_done_pods = [
            _pod("pt-master-0", "Succeeded", self.T0, self.T0 + 100, labels={"training.kubeflow.org/replica-type": "master"}),
            _pod("pt-worker-0", "Succeeded", self.T0, self.T0 + 100, labels={"training.kubeflow.org/replica-type": "worker"}),
            _pod("pt-worker-1-old", "Failed", self.T0, self.T0 + 40, labels={"training.kubeflow.org/replica-type": "worker"}),
            _pod("pt-worker-1-new", "Succeeded", self.T0 + 80, self.T0 + 180, labels={"training.kubeflow.org/replica-type": "worker"}),
        ]
        res_pt_done = sat.classify_workload_for_saturation(wl_pt_done, pt_done_pods, self.T0, self.T0 + 200)
        self.assertEqual(res_pt_done.outcome, "completed")
        self.assertAlmostEqual(res_pt_done.eff_res_sec[self.TPU], 1200.0, places=6)

        # Case 2: Kubeflow PyTorchJob active with 1 Running master + 1 Running worker + 1 Pending worker -> 800.0
        wl_pt_act = _wl(
            "pytorch-act",
            [
                _podset("master", 1, {self.TPU: "4"}, dur=200),
                _podset("worker", 2, {self.TPU: "4"}, dur=200),
            ],
            [_cond("QuotaReserved", "True", self.T0), _cond("Admitted", "True", self.T0)],
        )
        pt_act_pods = [
            _pod("pt-m0", "Running", self.T0, labels={"training.kubeflow.org/replica-type": "master"}),
            _pod("pt-w0", "Running", self.T0, labels={"training.kubeflow.org/replica-type": "worker"}),
            _pod("pt-w1", "Pending", None, labels={"training.kubeflow.org/replica-type": "worker"}),
        ]
        res_pt_act = sat.classify_workload_for_saturation(wl_pt_act, pt_act_pods, self.T0, self.T0 + 100)
        self.assertEqual(res_pt_act.outcome, "active_at_end")
        self.assertAlmostEqual(res_pt_act.eff_res_sec[self.TPU], 800.0, places=6)

        # Unknown multi-PodSet framework (no recognized PodSet labels) must NOT yield 0.0%
        unk_done_pods = [
            _pod("u-m0", "Succeeded", self.T0, self.T0 + 100),
            _pod("u-w0", "Succeeded", self.T0, self.T0 + 100),
            _pod("u-w1-old", "Failed", self.T0, self.T0 + 40),
            _pod("u-w1-new", "Succeeded", self.T0 + 80, self.T0 + 180),
        ]
        res_unk_done = sat.classify_workload_for_saturation(wl_pt_done, unk_done_pods, self.T0, self.T0 + 200)
        self.assertEqual(res_unk_done.outcome, "completed")
        self.assertAlmostEqual(res_unk_done.eff_res_sec[self.TPU], 1200.0, places=6)

        unk_act_pods = [
            _pod("u-m0", "Running", self.T0),
            _pod("u-w0", "Running", self.T0),
            _pod("u-w1", "Pending", None),
        ]
        res_unk_act = sat.classify_workload_for_saturation(wl_pt_act, unk_act_pods, self.T0, self.T0 + 100)
        self.assertEqual(res_unk_act.outcome, "active_at_end")
        self.assertAlmostEqual(res_unk_act.eff_res_sec[self.TPU], 800.0, places=6)

    def test_19_pod_job_name_isolation_and_owner_merge(self) -> None:
        """#19: Standalone Pod/train must not collide into Job/train, and owner_names are always merged."""
        nodes = [_node("n0", {self.TPU: "16"})]
        wl_job = _wl(
            "job-train-11111",
            [_podset("main", 2, {self.TPU: "4"}, dur=100)],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
                _cond("Finished", "True", self.T0 + 100, "Succeeded"),
            ],
            owner_refs=[{"kind": "Job", "name": "train"}],
        )
        wl_solo = _wl(
            "pod-train-22222",
            [_podset("pod", 1, {self.TPU: "4"}, dur=100)],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
            ],
            owner_refs=[{"kind": "Pod", "name": "train"}],
        )
        # Job/train has 1 pod tagged with wl_name and 1 pod tagged only with job-name="train".
        # Standalone Pod/train is Failed and must NOT taint Job/train!
        job_p0 = _pod(
            "train-abc",
            "Succeeded",
            self.T0,
            self.T0 + 100,
            annotations={"kueue.x-k8s.io/workload": "job-train-11111"},
        )
        job_p1 = _pod(
            "train-def",
            "Succeeded",
            self.T0,
            self.T0 + 100,
            labels={"batch.kubernetes.io/job-name": "train"},
        )
        solo_failed = _pod("train", "Failed", self.T0, self.T0 + 20)

        by_wl, by_pod, _ = sat._partition_and_index_pods([job_p0, job_p1, solo_failed])
        self.assertEqual([p["metadata"]["name"] for p in by_wl[("ai-lab", "train")]], ["train-def"])
        self.assertEqual([p["metadata"]["name"] for p in by_pod[("ai-lab", "train")]], ["train"])

        comp = sat.compute_saturation_components(
            {"nodes": nodes, "workloads": [wl_job, wl_solo], "pods": [job_p0, job_p1, solo_failed]},
            self.T0,
            self.T0 + 100,
        )
        assert comp is not None
        _cap, _avg, acc = comp
        self.assertEqual(acc.cnt_completed, 1)
        self.assertEqual(acc.cnt_excluded_interrupted, 1)
        self.assertAlmostEqual(acc.eff_res_sec_completed[self.TPU], 800.0, places=6)

    def test_19_requeue_full_dur_deleted_failed_pod_container_start_and_dead_code(self) -> None:
        """#19: Requeue FULL-DUR SAT, deleted-failed-pod Case 2, containerStatuses.startedAt, dead helper."""
        # 1. Requeue FULL-DUR SAT: pre-eviction Succeeded pod (0..100) must not inflate full_res_sec
        wl_req = _wl(
            "wl-requeue",
            [_podset("main", 2, {self.TPU: "4"}, dur=100)],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
                _cond("Evicted", "False", self.T0 + 200, "Preempted"),
            ],
            requeue_count=1,
        )
        req_pods = [
            _pod("p0", "Succeeded", self.T0, self.T0 + 100),
            _pod("p1", "Running", self.T0 + 250),
            _pod("p2", "Failed", self.T0 + 200, self.T0 + 220),
        ]
        res_req = sat.classify_workload_for_saturation(wl_req, req_pods, self.T0, self.T0 + 300)
        self.assertEqual(res_req.outcome, "active_at_end")
        self.assertAlmostEqual(res_req.eff_res_sec[self.TPU], 200.0, places=6)
        self.assertAlmostEqual(res_req.full_res_sec[self.TPU], 400.0, places=6)

        # 2. Deleted-failed-pod Case 2 hole: 2 Running pods of 3 (0 Failed, 0 Pending) -> 1280.0 (not 1920.0)
        wl_del_fail = _wl(
            "wl-del-fail",
            [_podset("main", 3, {self.TPU: "4"}, dur=200)],
            [_cond("QuotaReserved", "True", self.T0), _cond("Admitted", "True", self.T0)],
        )
        del_fail_pods = [
            _pod("r0", "Running", self.T0),
            _pod("r1", "Running", self.T0),
        ]
        res_del_fail = sat.classify_workload_for_saturation(wl_del_fail, del_fail_pods, self.T0, self.T0 + 160)
        self.assertEqual(res_del_fail.outcome, "active_at_end")
        self.assertAlmostEqual(res_del_fail.eff_res_sec[self.TPU], 1280.0, places=6)

        # 3. _resolve_pod_start_epoch falls back to containerStatuses[].startedAt when status.startTime is absent
        wl_cs = _wl(
            "wl-cs-start",
            [_podset("main", 1, {self.TPU: "4"})],
            [_cond("QuotaReserved", "True", self.T0), _cond("Admitted", "True", self.T0)],
        )
        cs_pod = _pod(
            "repl-0",
            "Running",
            start_epoch=None,
            created_epoch=self.T0 + 60,
            container_started_epoch=self.T0 + 160,
        )
        res_cs = sat.classify_workload_for_saturation(wl_cs, [cs_pod], self.T0, self.T0 + 360)
        self.assertEqual(res_cs.outcome, "active_at_end")
        self.assertAlmostEqual(res_cs.eff_res_sec[self.TPU], 800.0, places=6)

        # 4. Dead code _wave_adjusted_cfg_dur removed
        self.assertFalse(hasattr(sat, "_wave_adjusted_cfg_dur"))


class TestMultiKueueAndAggregationsRound2Fixes(unittest.TestCase):
    T0 = 1795737700.0  # 2026-11-27T00:01:40Z

    @staticmethod
    def _rs(labels: dict[str, str], values: list[list[object]]) -> dict:
        return {"metric": dict(labels), "values": values}

    @staticmethod
    def _hist_instant(metric: str, prio: str, count: float, total_sum: float) -> dict[str, list[dict]]:
        base = {"priority_class": prio, "cluster_queue": "cq"}
        return {
            f"{metric}_bucket": [
                {"metric": {**base, "__name__": f"{metric}_bucket", "le": "1"}, "value": [120.0, str(count)]},
                {"metric": {**base, "__name__": f"{metric}_bucket", "le": "+Inf"}, "value": [120.0, str(count)]},
            ],
            f"{metric}_sum": [{"metric": {**base, "__name__": f"{metric}_sum"}, "value": [120.0, str(total_sum)]}],
            f"{metric}_count": [{"metric": {**base, "__name__": f"{metric}_count"}, "value": [120.0, str(count)]}],
        }

    def test_20_async_grid_boundary_and_idle_scrape_quota_alignment(self) -> None:
        """#20: Online worker usage aligns onto fleet_grid without halving or resurrecting idle scrapes."""
        res = {"cluster_queue": "cq", "flavor": "default-flavor", "resource": "cpu"}
        # Boundary offset: w1 has 100/102/104, w2 starts at 102/104 (both 100% utilized)
        w1 = mk.ChamberMetricsPayload(
            name="worker-01",
            namespace="ns-w1",
            range_by_name={
                "kueue_cluster_queue_nominal_quota": [self._rs(res, [[100.0, "32"], [102.0, "32"], [104.0, "32"]])],
                "kueue_cluster_queue_resource_usage": [self._rs(res, [[100.0, "32"], [102.0, "32"], [104.0, "32"]])],
            },
        )
        w2 = mk.ChamberMetricsPayload(
            name="worker-02",
            namespace="ns-w2",
            range_by_name={
                "kueue_cluster_queue_nominal_quota": [self._rs(res, [[102.0, "32"], [104.0, "32"]])],
                "kueue_cluster_queue_resource_usage": [self._rs(res, [[102.0, "32"], [104.0, "32"]])],
            },
        )
        bundle = mk.MultiKueueMetricsBundle(
            workers={"worker-01": w1, "worker-02": w2},
            start_epoch=100.0,
            end_epoch=104.0,
            query_end_epoch=104.0,
            step=2.0,
        )
        rows = mk.aggregate_worker_quota_utilization(bundle)
        fleet_row = next(r for r in rows if r[0] == "Worker Fleet Total (All)" and r[1] == "cpu")
        w2_row = next(r for r in rows if r[0] == "Worker: worker-02/cq" and r[1] == "cpu")
        self.assertEqual(fleet_row[5], "100.00%")
        self.assertEqual(fleet_row[6], "64.00 / 64.00")
        self.assertEqual(w2_row[5], "100.00%")
        self.assertEqual(w2_row[6], "32.00 / 32.00")

        # Live idle scrape (w1 scraped at 110 with absent usage gauge) must NOT carry forward t=100 usage
        w1_idle = mk.ChamberMetricsPayload(
            name="worker-01",
            namespace="ns-w1",
            range_by_name={
                "kueue_cluster_queue_nominal_quota": [self._rs(res, [[100.0, "32"], [110.0, "32"], [120.0, "32"]])],
                "kueue_cluster_queue_resource_usage": [self._rs(res, [[100.0, "32"], [120.0, "32"]])],
            },
        )
        w2_offset = mk.ChamberMetricsPayload(
            name="worker-02",
            namespace="ns-w2",
            range_by_name={
                "kueue_cluster_queue_nominal_quota": [self._rs(res, [[104.0, "32"], [114.0, "32"]])],
                "kueue_cluster_queue_resource_usage": [self._rs(res, [[104.0, "16"], [114.0, "16"]])],
            },
        )
        idle_bundle = mk.MultiKueueMetricsBundle(
            workers={"worker-01": w1_idle, "worker-02": w2_offset},
            start_epoch=100.0,
            end_epoch=120.0,
            query_end_epoch=120.0,
            step=2.0,
        )
        idle_rows = mk.aggregate_worker_quota_utilization(idle_bundle)
        w1_row = next(r for r in idle_rows if r[0] == "Worker: worker-01/cq" and r[1] == "cpu")
        # w1 at grid [100, 104, 110, 114, 120]: [32, 32, 0, 0, 32] -> avg = 96/5 = 19.20 / 32.00 = 60.00%
        self.assertEqual(w1_row[5], "60.00%")
        self.assertEqual(w1_row[6], "19.20 / 32.00")

    def test_21_worker_target_snapshot_bypasses_kubectl_and_file_io(self) -> None:
        """#21: WorkerTarget.snapshot is returned directly without calling load_or_fetch_cluster_snapshot."""
        in_mem_snap = {"capturedAtEpoch": 120.0, "nodes": [_node("n0", {"cpu": "4"})], "workloads": [], "pods": []}
        tgt = mk.WorkerTarget(
            cluster_name="worker-01",
            chamber_namespace="",
            snapshot_json_path="/nonexistent/snap.json",
            kubeconfig_path="/nonexistent/kc",
            snapshot=in_mem_snap,
        )
        with mock.patch.object(mk, "load_or_fetch_cluster_snapshot", side_effect=AssertionError("must not be called")):
            payload = mk._fetch_single_chamber_payload(
                tgt, baseline_time=99.0, query_end=120.0, step=1.0, is_offline=False
            )
        self.assertIs(payload.snapshot, in_mem_snap)

    def test_21_rfc3339_boundary_and_non_admitted_failed_exclusion(self) -> None:
        """#21: First-second RFC3339 admissions are retained; non-admitted failed Finished=True are excluded."""
        t0_int = parse_rfc3339_epoch("2026-11-27T00:01:40Z")
        assert t0_int is not None
        start_micro = t0_int + 0.450
        end_micro = t0_int + 20.0
        snap = {
            "workloads": [
                # Admitted at t0_int + 0.2s (RFC3339 truncated to t0_int) -> MUST count in snap_adm!
                _wl(
                    "wl-first-sec",
                    [_podset("main", 1, {"cpu": "1"})],
                    [
                        _cond("Admitted", "True", t0_int),
                        _cond("Finished", "True", t0_int + 10, "Succeeded"),
                    ],
                    cluster_name="worker-01",
                ),
                # Non-admitted failed Finished=True -> MUST NOT count in snap_adm!
                _wl(
                    "wl-failed-unadmitted",
                    [_podset("main", 1, {"cpu": "1"})],
                    [_cond("Finished", "True", t0_int + 5, "OwnerNotFound", "owner deleted")],
                    cluster_name="worker-01",
                ),
                _wl(
                    "wl-failed-backoff",
                    [_podset("main", 1, {"cpu": "1"})],
                    [_cond("Finished", "True", t0_int + 6, "JobFinished", "Job has reached the specified backoff limit")],
                    cluster_name="worker-01",
                ),
            ]
        }
        snap_adm, snap_fin = mk._count_snapshot_workloads_by_cluster(
            snap, start_epoch=start_micro, end_epoch=end_micro
        )
        self.assertEqual(snap_adm, {"worker-01": 1})
        self.assertEqual(snap_fin, {"worker-01": 3})

    def test_21_dispatch_never_fabricates_m_disp_and_na_when_no_snap(self) -> None:
        """#21: Absent dispatched counter reports N/A (not m_adm), and mgr_prom_ok without snap reports N/A / N/A."""
        w1 = mk.ChamberMetricsPayload(
            name="worker-01",
            namespace="ns-w1",
            range_by_name={
                "kueue_admitted_workloads_total": [self._rs({"cluster_queue": "cq"}, [[99.0, "0"], [120.0, "5"]])],
                "kueue_finished_workloads_total": [self._rs({"cluster_queue": "cq"}, [[99.0, "0"], [120.0, "5"]])],
            },
        )
        # Case A: mgr_prom_ok=True, no multikueue_workloads_* counters, has_mgr_snap=True -> "N/A / 1"
        mgr_snap_only = mk.ChamberMetricsPayload(
            name="manager",
            namespace="ns-mgr",
            range_by_name={},
            snapshot={
                "nodes": [],
                "workloads": [
                    _wl(
                        "wl-1",
                        [_podset("main", 1, {"cpu": "1"})],
                        [_cond("Admitted", "True", self.T0 + 5)],
                        cluster_name="worker-01",
                    )
                ],
                "pods": [],
            },
        )
        rows_a, skew_a = mk.aggregate_multikueue_dispatch_and_load_balance(
            mk.MultiKueueMetricsBundle(
                workers={"worker-01": w1},
                manager=mgr_snap_only,
                start_epoch=self.T0,
                end_epoch=self.T0 + 20.0,
                query_end_epoch=self.T0 + 20.0,
                step=10.0,
            )
        )
        self.assertEqual(rows_a[0][3], "N/A / 1")
        self.assertEqual(rows_a[-1][3], "N/A / 1")
        self.assertIsNone(skew_a["workers"][0]["dispatched"])
        self.assertEqual(skew_a["workers"][0]["mgrAdmitted"], 1)

        # Case B: mgr_prom_ok=True, no multikueue_workloads_* counters, has_mgr_snap=False -> "N/A / N/A"
        mgr_empty = mk.ChamberMetricsPayload(name="manager", namespace="ns-mgr", range_by_name={}, snapshot=None)
        rows_b, skew_b = mk.aggregate_multikueue_dispatch_and_load_balance(
            mk.MultiKueueMetricsBundle(
                workers={"worker-01": w1},
                manager=mgr_empty,
                start_epoch=self.T0,
                end_epoch=self.T0 + 20.0,
                query_end_epoch=self.T0 + 20.0,
                step=10.0,
            )
        )
        self.assertEqual(rows_b[0][3], "N/A / N/A")
        self.assertEqual(rows_b[-1][3], "N/A / N/A")
        self.assertIsNone(skew_b["workers"][0]["dispatched"])
        self.assertIsNone(skew_b["workers"][0]["mgrAdmitted"])

    def test_21_stale_worker_reconcile_without_mgr_admitted_condition(self) -> None:
        """#21: Under is_worker_stale=True, m_wl with clusterName==w_name and no Admitted=True still neutralizes stale w_wl."""
        w_wl = _wl(
            "wl-stale",
            [_podset("main", 2, {"cpu": "4"}, dur=20)],
            [_cond("Admitted", "True", self.T0)],
        )
        m_wl = _wl(
            "wl-stale",
            [_podset("main", 2, {"cpu": "4"}, dur=20)],
            [_cond("QuotaReserved", "True", self.T0)],
            cluster_name="worker-01",
        )
        rec = mk._reconcile_worker_workload_with_manager(w_wl, m_wl, is_worker_stale=True)
        self.assertFalse(mk._workload_has_true_condition(rec, "Admitted"))
        self.assertTrue(mk._workload_has_true_condition(rec, "Evicted"))

        bundle = mk.MultiKueueMetricsBundle(
            workers={
                "worker-01": mk.ChamberMetricsPayload(
                    name="worker-01",
                    namespace="ns-w1",
                    snapshot={"nodes": [_node("n0", {"cpu": "8"})], "workloads": [w_wl], "pods": []},
                    snapshot_is_stale=True,
                )
            },
            manager=mk.ChamberMetricsPayload(
                name="manager",
                namespace="ns-mgr",
                snapshot={"nodes": [], "workloads": [m_wl], "pods": []},
            ),
            start_epoch=self.T0,
            end_epoch=self.T0 + 20.0,
            query_end_epoch=self.T0 + 20.0,
            offline_workers=frozenset({"worker-01"}),
        )
        sat_rep = mk.aggregate_fleet_saturation(bundle)
        cpu_row = next(r for r in sat_rep["fleetRows"] if r[0] == "cpu")
        self.assertEqual(cpu_row[2], "0.00%")
        self.assertNotIn("active_at_end=1", sat_rep["fleetSubtitle"])

    def test_21_merge_worker_hist_skips_stale_start_admission_wait_and_exec_resets(self) -> None:
        """#21: start_hist admission_wait is skipped when use_quota_reserved_for_adm=True (3a == 3c == 5)."""
        start_hist = {
            **self._hist_instant("kueue_quota_reserved_wait_time_seconds", "high", 5.0, 2.5),
            **self._hist_instant("kueue_admission_wait_time_seconds", "high", 99.0, 50.0),
            **self._hist_instant("kueue_execution_time_seconds", "high", 10.0, 100.0),
        }
        end_hist = {
            **self._hist_instant("kueue_quota_reserved_wait_time_seconds", "high", 10.0, 5.0),
            **self._hist_instant("kueue_execution_time_seconds", "high", 3.0, 30.0),  # reset: 3 < 10
        }
        bundle = mk.MultiKueueMetricsBundle(
            workers={
                "worker-01": mk.ChamberMetricsPayload(
                    name="worker-01",
                    namespace="ns-w1",
                    start_hist_by_name=start_hist,
                    end_hist_by_name=end_hist,
                )
            },
            start_epoch=100.0,
            end_epoch=120.0,
            query_end_epoch=120.0,
        )
        lat = mk.aggregate_worker_and_manager_latencies(bundle)
        row_3a = next(r for r in lat["workerAdmissionWait"] if r[0] == "high")
        row_3c = next(r for r in lat["perWorkerAdmissionWait"] if r[0] == "worker-01" and r[1] == "high")
        self.assertEqual(row_3a[5], "5")
        self.assertEqual(row_3c[6], "5")
        self.assertTrue(
            any("worker-01: kueue_execution_time_seconds (high)" in w for w in lat["resetWarnings"]),
            f"Expected execution_time reset warning, got {lat['resetWarnings']}",
        )

    def test_21_deleted_cq_not_resurrected_temp_outage_intervals_and_up_filter(self) -> None:
        """#21: Deleted CQs are not resurrected on outage; temp outage intervals & job=kueue-metrics up filter work."""
        res_act = {"cluster_queue": "cq-act", "flavor": "f", "resource": "cpu"}
        res_del = {"cluster_queue": "cq-del", "flavor": "f", "resource": "cpu"}
        w1 = mk.ChamberMetricsPayload(
            name="worker-01",
            namespace="ns-w1",
            range_by_name={
                "up": [
                    self._rs({"job": "kueue-metrics"}, [[100.0, "1"], [110.0, "1"], [120.0, "0"]]),
                    # Second scrape target must NOT mask kueue-metrics up=0!
                    self._rs({"job": "prometheus"}, [[100.0, "1"], [110.0, "1"], [120.0, "1"]]),
                ],
                "kueue_cluster_queue_nominal_quota": [
                    self._rs(res_act, [[100.0, "32"], [110.0, "32"]]),
                    self._rs(res_del, [[100.0, "32"]]),  # deleted before t=110
                ],
                "kueue_cluster_queue_resource_usage": [
                    self._rs(res_act, [[100.0, "16"], [110.0, "16"], [120.0, "16"]]),
                ],
            },
        )
        del_bundle = mk.MultiKueueMetricsBundle(
            workers={"worker-01": w1},
            start_epoch=100.0,
            end_epoch=120.0,
            query_end_epoch=120.0,
            step=10.0,
            offline_workers=frozenset({"worker-01"}),
            worker_outage_epochs={"worker-01": 120.0},
        )
        q_rows = mk.aggregate_worker_quota_utilization(del_bundle)
        fleet_row = next(r for r in q_rows if r[0] == "Worker Fleet Total (All)" and r[1] == "cpu")
        # t=100: 64 nominal, 16 used; t=110: 32 nominal, 16 used; t=120 (down): 32 nominal (cq-del NOT resurrected!), 0 used
        # avg nominal = (64 + 32 + 32)/3 = 42.67 (not 53.33!), avg used = 32/3 = 10.67
        self.assertEqual(fleet_row[6], "10.67 / 42.67")

        # Temporary outage interval [110, 120) with up=1 still gates usage to 0 at t=110 and recovers at t=120
        w_temp = mk.ChamberMetricsPayload(
            name="worker-01",
            namespace="ns-w1",
            range_by_name={
                "up": [self._rs({"job": "kueue-metrics"}, [[100.0, "1"], [110.0, "1"], [120.0, "1"]])],
                "kueue_cluster_queue_nominal_quota": [self._rs(res_act, [[100.0, "32"], [110.0, "32"], [120.0, "32"]])],
                "kueue_cluster_queue_resource_usage": [self._rs(res_act, [[100.0, "32"], [110.0, "32"], [120.0, "32"]])],
            },
        )
        for temp_bundle in (
            mk.MultiKueueMetricsBundle(
                workers={"worker-01": w_temp},
                start_epoch=100.0,
                end_epoch=120.0,
                query_end_epoch=120.0,
                step=10.0,
                worker_outage_intervals={"worker-01": [(110.0, 120.0)]},
            ),
            mk.MultiKueueMetricsBundle(
                workers={"worker-01": w_temp},
                start_epoch=100.0,
                end_epoch=120.0,
                query_end_epoch=120.0,
                step=10.0,
                worker_outage_epochs={"worker-01": (110.0, 120.0)},
            ),
        ):
            t_rows = mk.aggregate_worker_quota_utilization(temp_bundle)
            t_fleet = next(r for r in t_rows if r[0] == "Worker Fleet Total (All)" and r[1] == "cpu")
            # t=100: 32/32, t=110: 0/32 (outage), t=120: 32/32 (recovered) -> avg 21.33 / 32.00 = 66.67%
            self.assertEqual(t_fleet[5], "66.67%")
            self.assertEqual(t_fleet[6], "21.33 / 32.00")

    def test_21_build_fleet_snapshot_flag_and_allatonce_nodeless_parity(self) -> None:
        """#21/N4: aggregate_fleet_saturation skips fleet_snap, deduplicates managerless AllAtOnce, and includes nodeless worker workloads."""
        spec_wl = _wl(
            "wl-spec",
            [_podset("main", 1, {"cpu": "2"})],
            [],
            labels={"kueue.x-k8s.io/multikueue-origin": "mk-ac"},
        )
        bundle = mk.MultiKueueMetricsBundle(
            workers={
                "worker-01": mk.ChamberMetricsPayload(
                    name="worker-01",
                    namespace="ns-w1",
                    snapshot={"nodes": [_node("n0", {"cpu": "4"})], "workloads": [spec_wl], "pods": []},
                ),
                "worker-02": mk.ChamberMetricsPayload(
                    name="worker-02",
                    namespace="ns-w2",
                    snapshot={
                        "nodes": [],  # node-less worker with a local pending workload
                        "workloads": [
                            spec_wl,
                            _wl("wl-nodeless-pending", [_podset("main", 1, {"cpu": "1"})], []),
                        ],
                        "pods": [],
                    },
                ),
            },
            manager=None,
            start_epoch=self.T0,
            end_epoch=self.T0 + 20.0,
            query_end_epoch=self.T0 + 20.0,
        )
        _, fleet_snap_none, _, _, _ = mk._synthesize_multikueue_worker_snapshots_detailed(
            bundle, build_fleet_snapshot=False
        )
        self.assertIsNone(fleet_snap_none)

        _, fleet_snap, _ = mk.synthesize_multikueue_worker_snapshots(bundle)
        assert fleet_snap is not None
        sat_agg = mk.aggregate_fleet_saturation(bundle)
        _rows_snap, sub_snap = sat.report_effective_uninterrupted_saturation(fleet_snap, self.T0, self.T0 + 20.0)
        # wl-spec deduplicated (1 not 2) + wl-nodeless-pending (1) = 2 Unadmitted in BOTH fleet_snap and aggregate_fleet_saturation
        self.assertIn("Unadmitted: 2 [2 pods]", sat_agg["fleetSubtitle"])
        self.assertEqual(sat_agg["fleetSubtitle"], sub_snap)

    def test_22_aggregations_covered_cq_res_per_flavor_and_cohort_fast_path(self) -> None:
        """#22: covered_cq_res keys on (cq, flavor, resource), ignores empty/pre-window values, skips redundant cohort scan."""
        range_by_name = {
            "kueue_cluster_queue_nominal_quota": [
                self._rs({"cluster_queue": "cq1", "flavor": "f1", "resource": "cpu"}, [[100.0, "8"]]),
                self._rs({"cluster_queue": "cq2", "flavor": "f1", "resource": "cpu"}, [[100.0, "8"]]),
                self._rs({"cluster_queue": "cq3", "flavor": "f1", "resource": "cpu"}, [[100.0, "8"]]),
                self._rs({"cluster_queue": "cq3", "flavor": "f2", "resource": "cpu"}, [[100.0, "8"]]),
            ],
            "kueue_cluster_queue_resource_usage": [
                # cq1: empty values -> must fall back to reservation (4/8 = 50%)
                self._rs({"cluster_queue": "cq1", "flavor": "f1", "resource": "cpu"}, []),
                # cq2: only pre-window value -> must fall back to reservation (8/8 = 100%)
                self._rs({"cluster_queue": "cq2", "flavor": "f1", "resource": "cpu"}, [[10.0, "0"]]),
                # cq3: only f1 present in usage -> f2 must fall back to reservation ((4+8)/16 = 75%)
                self._rs({"cluster_queue": "cq3", "flavor": "f1", "resource": "cpu"}, [[100.0, "4"]]),
            ],
            "kueue_cluster_queue_resource_reservation": [
                self._rs({"cluster_queue": "cq1", "flavor": "f1", "resource": "cpu"}, [[100.0, "4"]]),
                self._rs({"cluster_queue": "cq2", "flavor": "f1", "resource": "cpu"}, [[100.0, "8"]]),
                self._rs({"cluster_queue": "cq3", "flavor": "f1", "resource": "cpu"}, [[100.0, "4"]]),
                self._rs({"cluster_queue": "cq3", "flavor": "f2", "resource": "cpu"}, [[100.0, "8"]]),
            ],
        }
        rows = agg.report_aggregated_quota_utilization(range_by_name, start=100.0, end=120.0)
        by_scope = {r[0]: r for r in rows}
        self.assertEqual(by_scope["ClusterQueue: cq1"][5], "50.00%")
        self.assertEqual(by_scope["ClusterQueue: cq1"][6], "4.00 / 8.00")
        self.assertEqual(by_scope["ClusterQueue: cq2"][5], "100.00%")
        self.assertEqual(by_scope["ClusterQueue: cq2"][6], "8.00 / 8.00")
        self.assertEqual(by_scope["ClusterQueue: cq3"][5], "75.00%")
        self.assertEqual(by_scope["ClusterQueue: cq3"][6], "12.00 / 16.00")

        # Cohort fast-path: skip secondary_from_cq_flavor re-indexing when cohort_quota_series covers all cohorts
        cohort_range = {
            "kueue_cluster_queue_nominal_quota": [
                self._rs({"cluster_queue": "cq1", "cohort": "c1", "flavor": "f1", "resource": "cpu"}, [[100.0, "8"]]),
            ],
            "kueue_cluster_queue_resource_usage": [
                self._rs({"cluster_queue": "cq1", "cohort": "c1", "flavor": "f1", "resource": "cpu"}, [[100.0, "4"]]),
            ],
            "kueue_cohort_subtree_quota": [
                self._rs({"cohort": "c1", "flavor": "f1", "resource": "cpu"}, [[100.0, "8"]]),
            ],
            "kueue_cohort_subtree_resource_reservations": [
                self._rs({"cohort": "c1", "flavor": "f1", "resource": "cpu"}, [[100.0, "4"]]),
            ],
        }
        real_idx = agg._index_quota_series_by_resource
        seen_secondary: list[bool] = []

        def spy_idx(*args, **kwargs):
            seen_secondary.append(bool(kwargs.get("secondary_from_cq_flavor", False)))
            return real_idx(*args, **kwargs)

        with mock.patch.object(agg, "_index_quota_series_by_resource", side_effect=spy_idx):
            c_rows = agg.report_aggregated_quota_utilization(cohort_range, start=100.0, end=120.0)
        self.assertTrue(any(r[0] == "Cohort: c1" for r in c_rows))
        self.assertNotIn(True, seen_secondary)

    def test_23_prometheus_stdout_closed_on_immediate_exit_and_report_cli_flags(self) -> None:
        """#23: PrometheusClient closes proc.stdout on immediate exit; report CLI rejects --worker-namespaces ''."""
        fake_stdout = mock.MagicMock()
        fake_proc = mock.MagicMock()
        fake_proc.poll.return_value = 1  # exited immediately before drainer thread starts
        fake_proc.stdout = fake_stdout

        with mock.patch("metrics.prometheus.subprocess.Popen", return_value=fake_proc):
            client = PrometheusClient(None, "test-ns", probe_default_ports=False)
            client.close()
        self.assertTrue(fake_stdout.close.called, "proc.stdout must be closed when port-forward exits immediately")

        # --worker-namespaces "" raises ValueError instead of silently falling back to 3 default workers
        with self.assertRaises(ValueError):
            mk_cli.main(["--worker-namespaces", "", "--start-epoch", "100", "--end-epoch", "120"])

        # --manager-namespace help documents "" opt-out
        help_text = mk_cli.build_arg_parser().format_help()
        self.assertIn('""', help_text)

    def test_24_pr32_prometheus_error_origin_dedup_and_outage_carry_forward(self) -> None:
        """PR #32: honor prometheus_error, rank managerless origin copies, skip usage carry across outages."""
        # 1. WorkerTarget.prometheus_error skips PrometheusClient creation and records error.
        wt_err = mk.WorkerTarget(
            cluster_name="worker-01",
            chamber_namespace="ch-w1",
            prometheus_url=None,
            snapshot={"nodes": [], "workloads": [], "pods": []},
            prometheus_error="RuntimeError: prom down",
        )
        with mock.patch.object(mk, "PrometheusClient") as prom_cls:
            payload = mk._fetch_single_chamber_payload(
                wt_err, baseline_time=100.0, query_end=200.0, step=15.0, is_offline=False
            )
        prom_cls.assert_not_called()
        self.assertEqual(payload.prometheus_error, "RuntimeError: prom down")

        # 2. Rank ordering for managerless multikueue-origin dedup & stale failover attribution.
        t0 = 1700000000.0
        tpu = "google.com/tpu"
        wl_finished_ok = _wl(
            "wl-origin",
            [_podset("main", 1, {tpu: "4"}, dur=30)],
            [_cond("Admitted", "True", t0), _cond("Finished", "True", t0 + 30, "Succeeded")],
            labels={"kueue.x-k8s.io/multikueue-origin": "manager"},
        )
        wl_finished_fail = _wl(
            "wl-origin",
            [_podset("main", 1, {tpu: "4"}, dur=30)],
            [_cond("Admitted", "True", t0), _cond("Finished", "True", t0 + 30, "JobFinished", "BackoffLimitExceeded")],
            labels={"kueue.x-k8s.io/multikueue-origin": "manager"},
        )
        wl_evicted = _wl(
            "wl-origin",
            [_podset("main", 1, {tpu: "4"}, dur=30)],
            [_cond("Admitted", "True", t0), _cond("Evicted", "True", t0 + 10, "Preempted")],
            labels={"kueue.x-k8s.io/multikueue-origin": "manager"},
        )
        wl_admitted = _wl(
            "wl-origin",
            [_podset("main", 1, {tpu: "4"}, dur=30)],
            [_cond("Admitted", "True", t0)],
            labels={"kueue.x-k8s.io/multikueue-origin": "manager"},
        )
        wl_pending = _wl(
            "wl-origin",
            [_podset("main", 1, {tpu: "4"}, dur=30)],
            [_cond("QuotaReserved", "False", t0)],
            labels={"kueue.x-k8s.io/multikueue-origin": "manager"},
        )
        self.assertEqual(mk._mk_origin_copy_rank(wl_finished_ok, is_worker_stale=False), 3)
        self.assertEqual(mk._mk_origin_copy_rank(wl_finished_fail, is_worker_stale=False), 1)
        self.assertEqual(mk._mk_origin_copy_rank(wl_evicted, is_worker_stale=False), 1)
        self.assertEqual(mk._mk_origin_copy_rank(wl_admitted, is_worker_stale=False), 2)
        self.assertEqual(mk._mk_origin_copy_rank(wl_pending, is_worker_stale=False), 1)
        self.assertEqual(mk._mk_origin_copy_rank(wl_admitted, is_worker_stale=True), 0)

        # End-to-end managerless failover: stale offline worker-01 holds Admitted copy, online worker-02 Finished.
        failover_bundle = mk.MultiKueueMetricsBundle(
            manager=None,
            workers={
                "worker-01": mk.ChamberMetricsPayload(
                    name="worker-01",
                    namespace="ch-w1",
                    snapshot={"capturedAtEpoch": 108.0, "nodes": [], "workloads": [wl_admitted], "pods": []},
                    snapshot_is_stale=True,
                ),
                "worker-02": mk.ChamberMetricsPayload(
                    name="worker-02",
                    namespace="ch-w2",
                    snapshot={"capturedAtEpoch": 200.0, "nodes": [], "workloads": [wl_finished_ok], "pods": []},
                    snapshot_is_stale=False,
                ),
            },
            start_epoch=100.0,
            end_epoch=200.0,
            query_end_epoch=200.0,
            offline_workers=("worker-01",),
            worker_outage_intervals={"worker-01": ((110.0, None),)},
        )
        w_snaps, _, _, _, _ = mk._synthesize_multikueue_worker_snapshots_detailed(failover_bundle)
        self.assertEqual([w["metadata"]["name"] for w in w_snaps["worker-01"]["workloads"]], [])
        self.assertEqual([w["metadata"]["name"] for w in w_snaps["worker-02"]["workloads"]], ["wl-origin"])

        # 3. _merge_worker_quota_series must NOT carry pre-outage usage across closed outage (110, 120) onto 120.
        def _series(metric: dict[str, str], values: list[list]) -> dict:
            return {"metric": metric, "values": values}

        usage_bundle = mk.MultiKueueMetricsBundle(
            workers={
                "worker-01": mk.ChamberMetricsPayload(
                    name="worker-01",
                    namespace="ch-w1",
                    range_by_name={
                        "up": [_series({}, [[100.0, "1"], [110.0, "0"], [120.0, "1"]])],
                        "kueue_cluster_queue_nominal_quota": [
                            _series(
                                {"cluster_queue": "cq-a", "flavor": "f1", "resource": "cpu"},
                                [[100.0, "32"], [125.0, "32"]],
                            )
                        ],
                        "kueue_cluster_queue_resource_usage": [
                            _series(
                                {"cluster_queue": "cq-a", "flavor": "f1", "resource": "cpu"},
                                [[100.0, "32"], [125.0, "0"]],
                            )
                        ],
                    },
                ),
                "worker-02": mk.ChamberMetricsPayload(
                    name="worker-02",
                    namespace="ch-w2",
                    range_by_name={
                        "kueue_cluster_queue_nominal_quota": [
                            _series(
                                {"cluster_queue": "cq-a", "flavor": "f1", "resource": "cpu"},
                                [[100.0, "32"], [110.0, "32"], [120.0, "32"], [125.0, "32"]],
                            )
                        ],
                    },
                ),
            },
            start_epoch=100.0,
            end_epoch=125.0,
            query_end_epoch=125.0,
            step=5.0,
            worker_outage_intervals={"worker-01": ((110.0, 120.0),)},
        )
        merged = mk._merge_worker_quota_series(usage_bundle)
        w1_usage = [
            s for s in merged.get("kueue_cluster_queue_resource_usage", [])
            if s["metric"].get("kueue_optimizer_worker") == "worker-01"
        ][0]["values"]
        by_ts = {float(ts): val for ts, val in w1_usage}
        self.assertEqual(by_ts.get(100.0), "32")
        self.assertNotIn(120.0, by_ts)
        self.assertEqual(by_ts.get(125.0), "0")

        # Also verify `up < 0.5` without explicit worker_outage_intervals blocks carry-forward onto 120.0.
        up_only_bundle = mk.MultiKueueMetricsBundle(
            workers=usage_bundle.workers,
            start_epoch=100.0,
            end_epoch=125.0,
            query_end_epoch=125.0,
            step=5.0,
            worker_outage_intervals={},
        )
        merged_up_only = mk._merge_worker_quota_series(up_only_bundle)
        w1_up_usage = [
            s for s in merged_up_only.get("kueue_cluster_queue_resource_usage", [])
            if s["metric"].get("kueue_optimizer_worker") == "worker-01"
        ][0]["values"]
        self.assertNotIn(120.0, {float(ts): val for ts, val in w1_up_usage})

        # Open-ended outage epoch of a worker that later recovered: the carry is blocked across the outage
        # start (100 -> 120), but post-recovery samples still align onto later grid points (125 -> 130).
        recovered_bundle = mk.MultiKueueMetricsBundle(
            workers={
                "worker-01": mk.ChamberMetricsPayload(
                    name="worker-01",
                    namespace="ch-w1",
                    range_by_name={
                        "up": [_series({}, [[100.0, "1"], [110.0, "0"], [120.0, "1"], [130.0, "1"]])],
                        "kueue_cluster_queue_nominal_quota": [
                            _series(
                                {"cluster_queue": "cq-a", "flavor": "f1", "resource": "cpu"},
                                [[100.0, "32"], [125.0, "32"]],
                            )
                        ],
                        "kueue_cluster_queue_resource_usage": [
                            _series(
                                {"cluster_queue": "cq-a", "flavor": "f1", "resource": "cpu"},
                                [[100.0, "32"], [125.0, "8"]],
                            )
                        ],
                    },
                ),
                "worker-02": usage_bundle.workers["worker-02"],
            },
            start_epoch=100.0,
            end_epoch=130.0,
            query_end_epoch=130.0,
            step=5.0,
            worker_outage_epochs={"worker-01": 110.0},
        )
        merged_recovered = mk._merge_worker_quota_series(recovered_bundle)
        w1_rec_usage = [
            s for s in merged_recovered.get("kueue_cluster_queue_resource_usage", [])
            if s["metric"].get("kueue_optimizer_worker") == "worker-01"
        ][0]["values"]
        rec_by_ts = {float(ts): val for ts, val in w1_rec_usage}
        self.assertEqual(rec_by_ts.get(100.0), "32")
        self.assertNotIn(120.0, rec_by_ts)
        self.assertEqual(rec_by_ts.get(125.0), "8")
        self.assertEqual(rec_by_ts.get(130.0), "8")


class TestMetricsAggregationAndSaturationFixes(unittest.TestCase):
    T0 = 1700000000.0
    TPU = "google.com/tpu"

    def test_report_counter_merges_restarted_series_guards_step_and_float_grid(self) -> None:
        """report_counter merges series sharing formatted labels, guards step<=0, and tolerates float grid rounding."""
        # Controller Pod restarted at t=1020: pod-0 had baseline 10 -> 15; pod-1 started at 0 -> 4.
        series = [
            {
                "metric": {
                    "__name__": "kueue_admitted_workloads_total",
                    "cluster_queue": "cq-a",
                    "instance": "pod-0:8080",
                    "replica_role": "leader",
                },
                "values": [[999.0, "10"], [1010.0, "15"]],
            },
            {
                "metric": {
                    "__name__": "kueue_admitted_workloads_total",
                    "cluster_queue": "cq-a",
                    "instance": "pod-1:8080",
                    "replica_role": "leader",
                },
                "values": [[1020.0, "2"], [1030.0, "4"]],
            },
        ]
        rows = agg.report_counter(series, start=1000.0, end=1030.0, step=10.0, window_sec=30.0)
        self.assertEqual(len(rows), 1)
        lbl, p50, _p90, p99, _avg, total_inc = rows[0]
        self.assertEqual(lbl, "cluster_queue=cq-a")
        self.assertEqual(total_inc, "9.00")
        # eval_times=[1000,1010,1020,1030] -> increases=[0,5,7,9]; P50=6.00, P99=8.94
        self.assertEqual(p50, "6.00")
        self.assertEqual(p99, "8.94")

        # step <= 0 must not raise ZeroDivisionError.
        rows_zero_step = agg.report_counter(series, start=1000.0, end=1030.0, step=0.0, window_sec=30.0)
        self.assertEqual(len(rows_zero_step), 1)
        self.assertEqual(rows_zero_step[0][5], "9.00")

        # Float grid rounding: 1000.1 + 3 * 0.3 == 1000.9999999999999 < 1001.0 in IEEE 754.
        float_series = [
            {
                "metric": {"cluster_queue": "cq-f"},
                "values": [[999.0, "0"], [1001.0, "5"]],
            }
        ]
        rows_float = agg.report_counter(float_series, start=1000.1, end=1001.0, step=0.3, window_sec=30.0)
        self.assertEqual(len(rows_float), 1)
        self.assertEqual(rows_float[0][3], "4.85")

    def test_single_cluster_report_merges_trailing_instant_counters(self) -> None:
        """kueue_metrics_report merges query_end instant counter samples when effective_step > 1 clips range tail."""
        import io
        from contextlib import redirect_stdout
        from http.server import BaseHTTPRequestHandler, HTTPServer
        import json
        import threading
        from urllib.parse import parse_qs, urlparse
        import kueue_metrics_report as kmr

        t_start = 1700000000.0
        t_end = 1700020002.0
        seen_queries: list[tuple[str, str]] = []

        class _PromStub(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def do_GET(self):
                parsed = urlparse(self.path)
                qs = parse_qs(parsed.query)
                if parsed.path == "/-/ready":
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(b"ok")
                    return
                if parsed.path == "/api/v1/query_range":
                    q_start = float(qs["start"][0])
                    q_end = float(qs["end"][0])
                    q_step = float(qs["step"][0])
                    seen_queries.append(("query_range", qs["query"][0]))
                    last_grid = q_start + int((q_end - q_start) // q_step) * q_step
                    if last_grid >= q_end - 1e-6:
                        last_grid = q_end - 1.0
                    result = [
                        {
                            "metric": {
                                "__name__": "kueue_admitted_workloads_total",
                                "cluster_queue": "cq-a",
                                "priority_class": "high",
                            },
                            "values": [[q_start, "0"], [last_grid, "4"]],
                        }
                    ]
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(json.dumps({"status": "success", "data": {"result": result}}).encode())
                    return
                if parsed.path == "/api/v1/query":
                    eval_ts = float(qs["time"][0])
                    q_expr = qs["query"][0]
                    seen_queries.append(("query", q_expr))
                    res = []
                    if eval_ts >= t_end - 1e-3 and "_total" in q_expr:
                        res.append(
                            {
                                "metric": {
                                    "__name__": "kueue_admitted_workloads_total",
                                    "cluster_queue": "cq-a",
                                    "priority_class": "high",
                                },
                                "value": [t_end, "7"],
                            }
                        )
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(json.dumps({"status": "success", "data": {"result": res}}).encode())
                    return
                self.send_response(404)
                self.end_headers()

        srv = HTTPServer(("127.0.0.1", 0), _PromStub)
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            buf = io.StringIO()
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "kueue_metrics_report.py",
                        "--namespace",
                        "kueue-optimizer-unit",
                        "--prometheus-url",
                        f"http://127.0.0.1:{srv.server_address[1]}",
                        "--start-epoch",
                        f"{t_start:.3f}",
                        "--end-epoch",
                        f"{t_end:.3f}",
                        "--query-end-epoch",
                        f"{t_end:.3f}",
                        "--jobset-count",
                        "7",
                        "--total-pods",
                        "7",
                    ],
                ),
                redirect_stdout(buf),
            ):
                rc = kmr.main()
            self.assertEqual(rc, 0)
            out = buf.getvalue()
            self.assertEqual(len(seen_queries), 3)
            self.assertIn("7.00", out)
            self.assertNotIn("4.00", out)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_all_pods_succeeded_requires_all_podsets_recovered(self) -> None:
        """Unfinished Workload with only 1/3 pods Succeeded must not score completed for all 3 pods."""
        wl = _wl(
            "wl-partial-created",
            [_podset("main", 3, {self.TPU: "4"}, dur=50)],
            [_cond("QuotaReserved", "True", self.T0), _cond("Admitted", "True", self.T0)],
        )
        pods = [_pod("p0", "Succeeded", self.T0, self.T0 + 50)]
        res = sat.classify_workload_for_saturation(wl, pods, self.T0, self.T0 + 100)
        self.assertEqual(res.outcome, "active_at_end")
        # Only the 1 Succeeded pod (4 TPUs * 50s = 200 TPU-s) is credited, not all 3 pods (600 TPU-s).
        self.assertAlmostEqual(res.eff_res_sec[self.TPU], 200.0, places=6)
        self.assertAlmostEqual(res.full_res_sec[self.TPU], 200.0, places=6)

        # Multi-PodSet: leader (1/1 Succeeded) + worker (0/2 created yet), Finished=False -> credits only leader.
        wl_multi = _wl(
            "wl-multi-partial-created",
            [_podset("leader", 1, {self.TPU: "4"}, dur=50), _podset("worker", 2, {self.TPU: "4"}, dur=50)],
            [_cond("QuotaReserved", "True", self.T0), _cond("Admitted", "True", self.T0)],
        )
        pods_multi = [
            _pod("l0", "Succeeded", self.T0, self.T0 + 50, labels={"kueue.x-k8s.io/podset": "leader"}),
        ]
        res_multi = sat.classify_workload_for_saturation(wl_multi, pods_multi, self.T0, self.T0 + 100)
        self.assertEqual(res_multi.outcome, "active_at_end")
        self.assertAlmostEqual(res_multi.eff_res_sec[self.TPU], 200.0, places=6)
        self.assertAlmostEqual(res_multi.full_res_sec[self.TPU], 200.0, places=6)

    def test_histogram_missing_count_falls_back_to_inf_bucket_in_all_row(self) -> None:
        """Section 5.2 ALL row falls back to +Inf bucket delta when a series lacks _count."""
        end_by_name = {
            "kueue_admission_wait_time_seconds_bucket": [
                {"metric": {"priority_class": "high", "le": "10"}, "value": [100, "5"]},
                {"metric": {"priority_class": "high", "le": "+Inf"}, "value": [100, "5"]},
                {"metric": {"priority_class": "low", "le": "10"}, "value": [100, "3"]},
                {"metric": {"priority_class": "low", "le": "+Inf"}, "value": [100, "3"]},
            ],
            "kueue_admission_wait_time_seconds_sum": [
                {"metric": {"priority_class": "high"}, "value": [100, "50"]},
                {"metric": {"priority_class": "low"}, "value": [100, "30"]},
            ],
            # Intentionally omit _count for "low" while keeping _count for "high".
            "kueue_admission_wait_time_seconds_count": [
                {"metric": {"priority_class": "high"}, "value": [100, "5"]},
            ],
        }
        rows = agg.report_aggregated_wait_time_by_priority(end_by_name, {})
        by_prio = {r[0]: r for r in rows}
        self.assertEqual(by_prio["high"][5], "5")
        self.assertEqual(by_prio["low"][5], "3")
        self.assertEqual(by_prio["ALL (Across All Priorities)"][5], "8")
        self.assertEqual(by_prio["ALL (Across All Priorities)"][4], "10.00s")

    def test_lower_bound_tolerance_neg_inf_gauge_and_cli_validation(self) -> None:
        """start-1e-9 lower-bound tolerance, -Inf gauge sign, and kueue_metrics_report window/step guards."""
        import kueue_metrics_report as kmr

        # 1. Sample 1e-11 below fractional start_epoch is retained (symmetric to end + 1e-9).
        t_start = 1700000000.123
        gauge_series = [
            {
                "metric": {"__name__": "kueue_pending_workloads", "cluster_queue": "cq-a", "status": "active"},
                "values": [[t_start - 1e-11, "10"], [t_start + 1.0, "20"]],
            }
        ]
        g_rows = agg.report_gauge(gauge_series, start=t_start, end=t_start + 1.0)
        self.assertEqual(g_rows[0][1], "15.00")

        # 2. -Inf gauge preserves sign instead of rendering "+Inf".
        neg_inf_series = [
            {
                "metric": {"__name__": "kueue_cluster_queue_weighted_share", "cluster_queue": "cq-a"},
                "values": [[1000.0, "-Inf"]],
            }
        ]
        neg_rows = agg.report_gauge(neg_inf_series, start=1000.0, end=1000.0)
        self.assertEqual(neg_rows[0][1:], ("-Inf", "-Inf", "-Inf", "-Inf"))

        # 3. kueue_metrics_report validates end_epoch >= start_epoch and step > 0 before querying Prometheus.
        for bad_args in (
            ["--start-epoch", "200", "--end-epoch", "100"],
            ["--start-epoch", "100", "--end-epoch", "200", "--step", "0"],
        ):
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "kueue_metrics_report.py",
                        "--namespace",
                        "kueue-optimizer-unit",
                        "--jobset-count",
                        "1",
                        "--total-pods",
                        "1",
                        *bad_args,
                    ],
                ),
                self.assertRaises(ValueError),
            ):
                kmr.main()

    def test_prometheus_client_closes_port_forward_on_startup_exception(self) -> None:
        """PrometheusClient._ensure_connection terminates/closes _pf_proc if startup raises."""
        fake_proc = mock.MagicMock()
        fake_proc.poll.return_value = None
        with (
            mock.patch("metrics.prometheus.subprocess.Popen", return_value=fake_proc),
            mock.patch(
                "metrics.prometheus.wait_for_kubectl_port_forward",
                side_effect=RuntimeError("port-forward handshake crashed"),
            ),
        ):
            with self.assertRaisesRegex(RuntimeError, "port-forward handshake crashed"):
                PrometheusClient(prometheus_url=None, namespace="ch-f6")
        fake_proc.terminate.assert_called_once()
        fake_proc.wait.assert_called_once()

    def test_r4_saturation_finish_tokens_deployment_surge_cap_and_nan_inf_guards(self) -> None:
        # 1. Succeeded/JobFinished with "failover" or "0 failed" must NOT be classified excluded_interrupted.
        for reason, msg in (
            ("Succeeded", "Job failover-test completed (0 failed)"),
            ("JobFinished", "Job failover-test completed (0 failed)"),
            ("JobFinished", "Job completed (failed: 0)"),
        ):
            wl_ok = _wl(
                "wl-failover-ok",
                [_podset("main", 1, {"cpu": "4"}, dur=10)],
                [
                    _cond("QuotaReserved", "True", self.T0),
                    _cond("Admitted", "True", self.T0),
                    _cond("Finished", "True", self.T0 + 10, reason, msg),
                ],
            )
            res = sat.classify_workload_for_saturation(wl_ok, [], self.T0, self.T0 + 10)
            self.assertEqual(res.outcome, "completed", msg=f"{reason}: {msg}")
            self.assertAlmostEqual(res.eff_res_sec["cpu"], 40.0, places=6)

        # Explicit 0-succeeded PodGroup or real failures remain excluded_interrupted.
        for reason, msg in (
            ("Succeeded", "Pods succeeded: 0/2"),
            ("JobFinished", "Job failed: BackoffLimitExceeded"),
            ("JobFinished", "Job has reached the specified backoff limit"),
        ):
            wl_bad = _wl(
                "wl-fail-real",
                [_podset("main", 1, {"cpu": "4"}, dur=10)],
                [
                    _cond("QuotaReserved", "True", self.T0),
                    _cond("Admitted", "True", self.T0),
                    _cond("Finished", "True", self.T0 + 10, reason, msg),
                ],
            )
            res_bad = sat.classify_workload_for_saturation(wl_bad, [], self.T0, self.T0 + 10)
            self.assertEqual(res_bad.outcome, "excluded_interrupted", msg=f"{reason}: {msg}")
            self.assertEqual(res_bad.eff_res_sec, {})

        # 2. Deployment / Non-Indexed surge pods (1 terminating + 2 active, or 3 active) are capped at count=2 (100%, not 150%).
        wl_dep = _wl(
            "dep-web",
            [_podset("main", 2, {"cpu": "4"})],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
            ],
        )
        term_pod = {
            "metadata": {
                "name": "web-old-0",
                "uid": "u-old",
                "creationTimestamp": _iso(self.T0),
                "deletionTimestamp": _iso(self.T0 + 8),
            },
            "status": {"phase": "Running", "startTime": _iso(self.T0)},
        }
        active_pods = [
            {
                "metadata": {"name": f"web-new-{i}", "uid": f"u-new-{i}", "creationTimestamp": _iso(self.T0)},
                "status": {"phase": "Running", "startTime": _iso(self.T0)},
            }
            for i in range(2)
        ]
        res_dep = sat.classify_workload_for_saturation(wl_dep, [term_pod, *active_pods], self.T0, self.T0 + 10)
        self.assertEqual(res_dep.outcome, "active_at_end")
        # 2 pods * 4 CPU * 10s = 80.0 core-s (NOT 120.0 core-s / 150%).
        self.assertAlmostEqual(res_dep.eff_res_sec["cpu"], 80.0, places=6)

        surge_3 = [
            {
                "metadata": {"name": f"web-surge-{i}", "uid": f"u-s-{i}", "creationTimestamp": _iso(self.T0)},
                "status": {"phase": "Running", "startTime": _iso(self.T0)},
            }
            for i in range(3)
        ]
        res_surge = sat.classify_workload_for_saturation(wl_dep, surge_3, self.T0, self.T0 + 10)
        self.assertAlmostEqual(res_surge.eff_res_sec["cpu"], 80.0, places=6)

        # 3. NaN / Inf / bool capacity values are rejected cleanly.
        cap = sat._parse_capacity_mapping(
            {"cpu": float("inf"), "memory": float("nan"), "pods": True, "gpu": "inf", "ok": "4"}
        )
        self.assertEqual(cap, {"ok": 4.0})
        tl_cap, _ = sat._integrate_cluster_capacity(
            [],
            self.T0,
            self.T0 + 10.0,
            node_timeline=[
                {"epoch": float("nan"), "capacity": {"cpu": 99.0}},
                {"epoch": True, "capacity": {"cpu": 99.0}},
                {"epoch": self.T0, "capacity": {"cpu": 4.0, "bad": float("inf")}},
            ],
        )
        self.assertEqual(tl_cap, {"cpu": 40.0})

    def test_r4_multikueue_prom_errors_offline_histograms_and_fleet_saturation_bounds(self) -> None:
        # 1. Manager prometheus_error suppresses Section 4b (no fabricated measured 0s), and worker
        # prometheus_error excludes partial range_by_name from Section 2 quota aggregation.
        mgr_err = mk.ChamberMetricsPayload(
            name="manager",
            namespace="mk-mgr",
            range_by_name={},
            prometheus_error="RuntimeError: prom down",
        )
        w1_partial_err = mk.ChamberMetricsPayload(
            name="worker-01",
            namespace="mk-w1",
            range_by_name={
                "kueue_cluster_queue_nominal_quota": [
                    {
                        "metric": {"cluster_queue": "cq-1", "flavor": "f1", "resource": "cpu"},
                        "values": [[100.0, "32"], [110.0, "32"]],
                    }
                ],
                "kueue_cluster_queue_resource_usage": [
                    {
                        "metric": {"cluster_queue": "cq-1", "flavor": "f1", "resource": "cpu"},
                        "values": [[100.0, "16"], [110.0, "16"]],
                    }
                ],
            },
            prometheus_error="RuntimeError: instant query failed",
        )
        err_bundle = mk.MultiKueueMetricsBundle(
            workers={"worker-01": w1_partial_err},
            manager=mgr_err,
            start_epoch=100.0,
            end_epoch=110.0,
            query_end_epoch=110.0,
            step=10.0,
        )
        self.assertEqual(mk.aggregate_manager_quota_and_evictions(err_bundle), ([], [], []))
        self.assertEqual(mk.aggregate_worker_quota_utilization(err_bundle), [])

        # Atomic assignment in _fetch_single_chamber_payload: if instant query fails, range_by_name stays {}.
        fake_prom = mock.MagicMock()
        fake_prom.query_range.return_value = [
            {"metric": {"__name__": "kueue_cluster_queue_nominal_quota"}, "values": [[100.0, "8"]]}
        ]
        fake_prom.query_instant.side_effect = RuntimeError("instant boom")
        with (
            mock.patch.object(mk, "PrometheusClient", return_value=fake_prom),
            mock.patch("sys.stderr", new_callable=lambda: __import__("io").StringIO()),
        ):
            p_atomic = mk._fetch_single_chamber_payload(
                mk.WorkerTarget(cluster_name="worker-01", chamber_namespace="mk-w1", prometheus_url="http://127.0.0.1:1"),
                baseline_time=99.0,
                query_end=110.0,
                step=1.0,
            )
        self.assertIn("instant boom", p_atomic.prometheus_error)
        self.assertEqual(p_atomic.range_by_name, {})

        # 2. Offline worker latency histograms query at outage_epoch (not query_end past 5m lookback-delta),
        # and fall back to query_range (NOT last_over_time, which strips __name__ and collides *_sum/*_count).
        hist_ts_seen: list[tuple[str, float]] = []
        range_calls_seen: list[tuple[str, float, float, float]] = []

        class _OfflineProm:
            def __init__(self, *_a, **_kw):
                pass

            def query_range(self, expr: str, start: float, end: float, step: float = 1.0):
                range_calls_seen.append((expr, start, end, step))
                if expr == mk.PROM_RANGE_EXPR:
                    return [
                        {
                            "metric": {
                                "__name__": "kueue_cluster_queue_nominal_quota",
                                "cluster_queue": "cq-1",
                                "flavor": "f1",
                                "resource": "cpu",
                            },
                            "values": [[100.0, "16"], [150.0, "16"]],
                        }
                    ]
                if expr == mk.PROM_HIST_EXPR:
                    return [
                        {
                            "metric": {
                                "__name__": "kueue_admission_wait_time_seconds_bucket",
                                "priority_class": "high",
                                "le": "1",
                            },
                            "values": [[120.0, "1"], [180.0, "3"]],
                        },
                        {
                            "metric": {
                                "__name__": "kueue_admission_wait_time_seconds_bucket",
                                "priority_class": "high",
                                "le": "+Inf",
                            },
                            "values": [[120.0, "1"], [180.0, "3"]],
                        },
                        {
                            "metric": {
                                "__name__": "kueue_admission_wait_time_seconds_sum",
                                "priority_class": "high",
                            },
                            "values": [[120.0, "0.5"], [180.0, "1.5"]],
                        },
                        {
                            "metric": {
                                "__name__": "kueue_admission_wait_time_seconds_count",
                                "priority_class": "high",
                            },
                            "values": [[120.0, "1"], [180.0, "3"]],
                        },
                    ]
                return []

            def query_instant(self, expr: str, eval_ts: float):
                hist_ts_seen.append((expr, eval_ts))
                if expr.startswith("last_over_time("):
                    raise RuntimeError("Prometheus HTTP 422: vector cannot contain metrics with the same labelset")
                if "bucket" in expr and eval_ts <= 150.0:
                    return [
                        {
                            "metric": {
                                "__name__": "kueue_admission_wait_time_seconds_count",
                                "priority_class": "high",
                            },
                            "value": [eval_ts, "5"],
                        }
                    ]
                return []

            def close(self) -> None:
                pass

        with (
            mock.patch.object(mk, "PrometheusClient", _OfflineProm),
            mock.patch("sys.stderr", new_callable=lambda: __import__("io").StringIO()),
        ):
            col_b = mk.collect_multikueue_metrics(
                worker_targets=[
                    mk.WorkerTarget(
                        cluster_name="worker-01",
                        chamber_namespace="mk-w1",
                        prometheus_url="http://127.0.0.1:19091",
                    ),
                    mk.WorkerTarget(
                        cluster_name="worker-02",
                        chamber_namespace="mk-w2",
                        prometheus_url="http://127.0.0.1:19092",
                    ),
                ],
                start_epoch=100.0,
                end_epoch=600.0,
                query_end_epoch=601.0,
                offline_workers={"worker-01", "worker-02"},
                worker_outage_epochs={"worker-01": 150.0},
            )
        # worker-01 queried at outage_epoch=150.0 and preserved count=5; worker-02 kept range metrics and
        # recovered histogram buckets/sum/count via query_range without calling last_over_time.
        self.assertEqual(col_b.workers["worker-02"].prometheus_error, "")
        self.assertIn("kueue_cluster_queue_nominal_quota", col_b.workers["worker-02"].range_by_name)
        self.assertEqual(
            col_b.workers["worker-01"].end_hist_by_name["kueue_admission_wait_time_seconds_count"][0]["value"][1],
            "5",
        )
        self.assertEqual(
            col_b.workers["worker-02"].end_hist_by_name["kueue_admission_wait_time_seconds_count"][0]["value"][1],
            "3",
        )
        self.assertEqual(
            col_b.workers["worker-02"].end_hist_by_name["kueue_admission_wait_time_seconds_sum"][0]["value"][1],
            "1.5",
        )
        self.assertEqual(
            col_b.workers["worker-02"].end_hist_by_name["kueue_admission_wait_time_seconds_bucket"][0]["value"][1],
            "3",
        )
        self.assertTrue(any(ts == 150.0 and "bucket" in expr for expr, ts in hist_ts_seen))
        self.assertFalse(any(expr.startswith("last_over_time(") for expr, _ts in hist_ts_seen))
        self.assertTrue(any(expr == mk.PROM_HIST_EXPR for expr, _s, _e, _st in range_calls_seen))

        # 3a. Management-local completed workload (no status.clusterName) must NOT inflate worker fleet saturation >100%.
        wl_worker_done = _wl(
            "wl-on-w1",
            [_podset("main", 1, {"cpu": "4"}, dur=10)],
            [
                _cond("Admitted", "True", self.T0),
                _cond("Finished", "True", self.T0 + 10, "Succeeded"),
            ],
        )
        wl_worker_done["status"]["clusterName"] = "worker-01"
        wl_mgmt_local_done = _wl(
            "wl-mgmt-local",
            [_podset("main", 1, {"cpu": "4"}, dur=10)],
            [
                _cond("Admitted", "True", self.T0),
                _cond("Finished", "True", self.T0 + 10, "Succeeded"),
            ],
        )
        mgmt_local_bundle = mk.MultiKueueMetricsBundle(
            workers={
                "worker-01": mk.ChamberMetricsPayload(
                    name="worker-01",
                    namespace="mk-w1",
                    snapshot={"nodes": [_node("n0", {"cpu": "4"})], "workloads": [], "pods": []},
                )
            },
            manager=mk.ChamberMetricsPayload(
                name="manager",
                namespace="mk-mgr",
                snapshot={"nodes": [], "workloads": [wl_worker_done, wl_mgmt_local_done], "pods": []},
            ),
            start_epoch=self.T0,
            end_epoch=self.T0 + 10.0,
            query_end_epoch=self.T0 + 10.0,
        )
        sat_ml = mk.aggregate_fleet_saturation(mgmt_local_bundle)
        cpu_ml = next(r for r in sat_ml["fleetRows"] if r[0] == "cpu")
        self.assertEqual(cpu_ml[2], "100.00%")

        # 3b. Missing worker snapshot (payload.snapshot is None) emits collectionWarnings and does NOT inflate >100%.
        wl_w2_done = _wl(
            "wl-on-w2",
            [_podset("main", 1, {"cpu": "4"}, dur=10)],
            [
                _cond("Admitted", "True", self.T0),
                _cond("Finished", "True", self.T0 + 10, "Succeeded"),
            ],
        )
        wl_w2_done["status"]["clusterName"] = "worker-02"
        missing_snap_bundle = mk.MultiKueueMetricsBundle(
            workers={
                "worker-01": mk.ChamberMetricsPayload(
                    name="worker-01",
                    namespace="mk-w1",
                    snapshot={"nodes": [_node("n0", {"cpu": "4"})], "workloads": [], "pods": []},
                ),
                "worker-02": mk.ChamberMetricsPayload(
                    name="worker-02",
                    namespace="mk-w2",
                    snapshot=None,
                ),
            },
            manager=mk.ChamberMetricsPayload(
                name="manager",
                namespace="mk-mgr",
                snapshot={"nodes": [], "workloads": [wl_worker_done, wl_w2_done], "pods": []},
            ),
            start_epoch=self.T0,
            end_epoch=self.T0 + 10.0,
            query_end_epoch=self.T0 + 10.0,
        )
        rep_ms = mk.compute_multikueue_report(missing_snap_bundle)
        cpu_ms = next(r for r in rep_ms["saturation"]["fleetRows"] if r[0] == "cpu")
        self.assertEqual(cpu_ms[2], "100.00%")
        self.assertTrue(
            any("worker-02" in w and "snapshot missing" in w.lower() for w in rep_ms["metadata"]["collectionWarnings"])
        )

    def test_r4_saturation_multi_wave_job_credit_no_succeeded_truncation(self) -> None:
        # 1. Standard multi-wave Job (parallelism=2, completions=10, 5 waves * 20s = 100s on 8-CPU cluster) -> 800.0 core-s (100%).
        wl_multi = _wl(
            "wl-multiwave",
            [_podset("main", 2, {"cpu": "4"}, dur=20)],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
                _cond("Finished", "True", self.T0 + 100, "Succeeded", "Job completed"),
            ],
        )
        pods_10 = [
            _pod(
                f"mw-pod-{i}",
                "Succeeded",
                self.T0 + (i // 2) * 20,
                self.T0 + (i // 2 + 1) * 20,
                res={"cpu": "4"},
            )
            for i in range(10)
        ]
        res_multi = sat.classify_workload_for_saturation(wl_multi, pods_10, self.T0, self.T0 + 100)
        self.assertEqual(res_multi.outcome, "completed")
        self.assertAlmostEqual(res_multi.eff_res_sec["cpu"], 800.0, places=6)

        snap_multi = {
            "nodes": [_node("n0", {"cpu": "8"})],
            "workloads": [wl_multi],
            "pods": [
                {
                    **p,
                    "metadata": {
                        **p["metadata"],
                        "annotations": {"kueue.x-k8s.io/pod-group-name": "wl-multiwave"},
                    },
                }
                for p in pods_10
            ],
        }
        comp_multi = sat.compute_saturation_components(snap_multi, self.T0, self.T0 + 100)
        self.assertIsNotNone(comp_multi)
        assert comp_multi is not None
        cap_res_sec, _avg_cap, acc_multi = comp_multi
        self.assertAlmostEqual(acc_multi.eff_res_sec_completed["cpu"], 800.0, places=6)
        self.assertAlmostEqual(cap_res_sec["cpu"], 800.0, places=6)

        # 2. Partial-admission multi-wave Job (parallelism=4, completions=8, minCount=2, count=2, 4 waves * 10s) -> 320.0 core-s.
        wl_partial = _wl(
            "wl-partial-mw",
            [_podset("main", 4, {"cpu": "4"}, dur=10, min_count=2)],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
                _cond("Finished", "True", self.T0 + 40, "Succeeded", "Job completed"),
            ],
        )
        wl_partial["status"]["admission"] = {"podSetAssignments": [{"name": "main", "count": 2}]}
        pods_8 = [
            _pod(
                f"pmw-pod-{i}",
                "Succeeded",
                self.T0 + (i // 2) * 10,
                self.T0 + (i // 2 + 1) * 10,
                res={"cpu": "4"},
            )
            for i in range(8)
        ]
        res_partial = sat.classify_workload_for_saturation(wl_partial, pods_8, self.T0, self.T0 + 40)
        self.assertEqual(res_partial.outcome, "completed")
        self.assertAlmostEqual(res_partial.eff_res_sec["cpu"], 320.0, places=6)

        # 3. Active-at-end multi-wave Job (6 Succeeded across waves 1-3 * 20s + 2 Running for 10s) -> 560.0 core-s.
        wl_active = _wl(
            "wl-active-mw",
            [_podset("main", 2, {"cpu": "4"}, dur=20)],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
            ],
        )
        pods_active = [
            _pod(
                f"amw-succ-{i}",
                "Succeeded",
                self.T0 + (i // 2) * 20,
                self.T0 + (i // 2 + 1) * 20,
                res={"cpu": "4"},
            )
            for i in range(6)
        ] + [
            _pod(f"amw-run-{i}", "Running", self.T0 + 60, res={"cpu": "4"})
            for i in range(2)
        ]
        res_active = sat.classify_workload_for_saturation(wl_active, pods_active, self.T0, self.T0 + 70)
        self.assertEqual(res_active.outcome, "active_at_end")
        self.assertAlmostEqual(res_active.eff_res_sec["cpu"], 560.0, places=6)

        # 4. Deployment Running surge (3 active Running on count=2) stays <= 100% (80.0 / 80.0 core-s).
        wl_dep = _wl(
            "wl-dep-surge",
            [_podset("main", 2, {"cpu": "4"})],
            [
                _cond("QuotaReserved", "True", self.T0),
                _cond("Admitted", "True", self.T0),
            ],
        )
        dep_pods = [_pod(f"dep-r-{i}", "Running", self.T0, res={"cpu": "4"}) for i in range(3)]
        res_dep = sat.classify_workload_for_saturation(wl_dep, dep_pods, self.T0, self.T0 + 10)
        self.assertAlmostEqual(res_dep.eff_res_sec["cpu"], 80.0, places=6)


if __name__ == "__main__":
    unittest.main()
