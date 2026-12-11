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

"""Full Infrastructure & Queue Anonymization (`--full-anonymization`) self-test scenarios (`st96`–`st98`).

Covers Category 20 (`st96`–`st98`):
- `st96`: Multi-namespace `Cohort` borrowing & reclamation round-trip scenario
  (`cohort-enterprise-ai`, `rf-v7x-shared`, `cq-research-gpu`, `cq-ads-serving`,
  `org-ml-research`, `org-ads-ranking`, `JobSet`s with custom `ReplicatedJob` names
  and sensitive org labels).
- `st97`: Dual heterogeneous `ResourceFlavor` (`rf-tpu-tas` 7-level TAS + `rf-cpu-gen4`),
  pre-admitted `t0` TAS `PodGroup` (`podSetAssignments[].flavors`), and preserved plaintext
  `infra-pods` system namespace with an out-of-scope unmanaged pod (`bg-monitor-agent-0`,
  aggregated per node into `unmanaged-pods-<hashed-node>` with `aggregatedPodCount: 1`).
- `st98`: `ClusterQueue.spec.namespaceSelector` (`matchLabels` + `matchExpressions` on
  `kubernetes.io/metadata.name`), Kueue-managed `Deployment` rolling `Upgrade` + `ScaleDown`
  (`4 -> 2 -> 0`), and cross-namespace batch `Job`.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sys
from typing import Any, Callable

_TESTSCENARIOS_DIR = Path(__file__).resolve().parent.parent
if str(_TESTSCENARIOS_DIR) not in sys.path:
    sys.path.insert(0, str(_TESTSCENARIOS_DIR))

from scenario_gen_common import (  # noqa: E402
    KWOK_FAKE_TOLERATION as KWOK_TOLERATION,
    TOPOLOGY_LEVELS,
    fmt_ts as _common_fmt_ts,
    make_kwok_node as _common_make_kwok_node,
)

FULL_ANON_BASE_TIME = datetime(2026, 8, 1, 0, 0, 0, tzinfo=timezone.utc)


def _fmt_ts(offset_sec: float) -> str:
    return _common_fmt_ts(FULL_ANON_BASE_TIME, offset_sec)


def _fmt_duration(seconds: float) -> str:
    if float(seconds).is_integer():
        return f"{int(seconds)}s"
    return f"{seconds:g}s"


def _infra_new(payload: dict[str, Any], offset_sec: float = 0.0) -> dict[str, Any]:
    return {
        "timestamp": _fmt_ts(offset_sec),
        "eventType": "New",
        "payload": payload,
    }


def _make_kwok_node(
    det_uid_fn: Callable[[str], str],
    idx: int,
    *,
    cpu: int,
    mem_gi: int,
    tpu: int | None = None,
    extra_labels: dict[str, str] | None = None,
) -> dict[str, Any]:
    name = f"kwok-node-{idx}"
    labels: dict[str, str] = {
        "beta.kubernetes.io/arch": "amd64",
        "beta.kubernetes.io/os": "linux",
        "kubernetes.io/arch": "amd64",
        "kubernetes.io/hostname": name,
        "kubernetes.io/os": "linux",
        "kubernetes.io/role": "agent",
        "node-role.kubernetes.io/agent": "",
        "type": "kwok",
        "kueue-optimizer.gke.io/node-role": "agent",
    }
    if extra_labels:
        labels.update(extra_labels)

    return _common_make_kwok_node(
        name=name,
        uid=det_uid_fn(f"node:{name}"),
        labels=labels,
        cpu=cpu,
        mem_gi=mem_gi,
        accel_count=tpu,
        include_phase=True,
    )


def _make_ns(det_uid_fn: Callable[[str], str], name: str, extra_labels: dict[str, str] | None = None) -> dict[str, Any]:
    labels = {"kubernetes.io/metadata.name": name}
    if extra_labels:
        labels.update(extra_labels)
    return {
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": {
            "name": name,
            "uid": det_uid_fn(f"ns:{name}"),
            "labels": labels,
        },
    }


def _make_rf(
    det_uid_fn: Callable[[str], str],
    name: str,
    node_labels: dict[str, str],
    *,
    topology_name: str | None = None,
) -> dict[str, Any]:
    spec: dict[str, Any] = {"nodeLabels": dict(node_labels)}
    if topology_name is not None:
        spec["topologyName"] = topology_name
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "ResourceFlavor",
        "metadata": {"name": name, "uid": det_uid_fn(f"rf:{name}")},
        "spec": spec,
    }


def _make_wpc(det_uid_fn: Callable[[str], str], name: str, value: int) -> dict[str, Any]:
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "WorkloadPriorityClass",
        "metadata": {"name": name, "uid": det_uid_fn(f"wpc:{name}")},
        "value": value,
    }


def _make_lq(det_uid_fn: Callable[[str], str], namespace: str, name: str, cluster_queue: str) -> dict[str, Any]:
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "LocalQueue",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "uid": det_uid_fn(f"lq:{namespace}/{name}"),
        },
        "spec": {"clusterQueue": cluster_queue},
    }


def _build_st96_cohort_reclaim(det_uid_fn: Callable[[str], str]) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    infra: list[dict[str, Any]] = [
        _infra_new({"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration"}),
    ]
    for i in range(8):
        infra.append(_infra_new(_make_kwok_node(det_uid_fn, i, cpu=16, mem_gi=64, tpu=4, extra_labels={"pool": "pool-prod-tpu"})))

    infra.extend(
        [
            _infra_new(_make_ns(det_uid_fn, "org-ml-research", {"team": "research", "department": "ai-research"})),
            _infra_new(_make_ns(det_uid_fn, "org-ads-ranking", {"team": "ads-ranking", "department": "monetization"})),
            _infra_new(_make_rf(det_uid_fn, "rf-v7x-shared", {"pool": "pool-prod-tpu", "type": "kwok"})),
            _infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "Cohort",
                    "metadata": {"name": "cohort-enterprise-ai", "uid": det_uid_fn("cohort:cohort-enterprise-ai")},
                    "spec": {
                        "resourceGroups": [
                            {
                                "coveredResources": ["cpu", "memory", "google.com/tpu"],
                                "flavors": [
                                    {
                                        "name": "rf-v7x-shared",
                                        "resources": [
                                            {"name": "cpu", "nominalQuota": "0"},
                                            {"name": "memory", "nominalQuota": "0Gi"},
                                            {"name": "google.com/tpu", "nominalQuota": "0"},
                                        ],
                                    }
                                ],
                            }
                        ]
                    },
                }
            ),
            _infra_new(_make_wpc(det_uid_fn, "prio-batch-low", 100)),
            _infra_new(_make_wpc(det_uid_fn, "prio-train-high", 1000)),
        ]
    )

    for cq_name in ("cq-research-gpu", "cq-ads-serving"):
        infra.append(
            _infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ClusterQueue",
                    "metadata": {"name": cq_name, "uid": det_uid_fn(f"cq:{cq_name}")},
                    "spec": {
                        "namespaceSelector": {},
                        "queueingStrategy": "BestEffortFIFO",
                        "preemption": {
                            "withinClusterQueue": "LowerPriority",
                            "reclaimWithinCohort": "Any",
                        },
                        "cohortName": "cohort-enterprise-ai",
                        "resourceGroups": [
                            {
                                "coveredResources": ["cpu", "memory", "google.com/tpu"],
                                "flavors": [
                                    {
                                        "name": "rf-v7x-shared",
                                        "resources": [
                                            {"name": "cpu", "nominalQuota": "64"},
                                            {"name": "memory", "nominalQuota": "256Gi"},
                                            {"name": "google.com/tpu", "nominalQuota": "16"},
                                        ],
                                    }
                                ],
                            }
                        ],
                    },
                }
            )
        )

    infra.append(_infra_new(_make_lq(det_uid_fn, "org-ml-research", "lq-research-main", "cq-research-gpu")))
    infra.append(_infra_new(_make_lq(det_uid_fn, "org-ads-ranking", "lq-ads-prod", "cq-ads-serving")))

    workflows: list[dict[str, Any]] = []
    execs: list[dict[str, Any]] = []

    def _add_jobset(
        *,
        name: str,
        namespace: str,
        lq: str,
        cq: str,
        rj_name: str,
        priority_class: str,
        priority: int,
        sensitive_labels: dict[str, str],
        arrival_sec: float,
        duration_sec: float,
    ) -> None:
        uid = det_uid_fn(f"st96:jobset:{namespace}/{name}")
        wl_name = f"jobset-{name}-{uid[:5]}"
        ts = _fmt_ts(arrival_sec)
        end_ts = _fmt_ts(arrival_sec + duration_sec)
        meta_labels = {
            "kueue.x-k8s.io/queue-name": lq,
            "kueue.x-k8s.io/priority-class": priority_class,
            **sensitive_labels,
        }
        res = {"cpu": "16", "memory": "64Gi", "google.com/tpu": "4"}
        workflows.append(
            {
                "timestamp": ts,
                "eventType": "New",
                "workloadState": "NotAdmitted",
                "payload": {
                    "objectKind": "JobSet",
                    "name": name,
                    "namespace": namespace,
                    "creationTime": ts,
                    "localQueueName": lq,
                    "object": {
                        "apiVersion": "jobset.x-k8s.io/v1alpha2",
                        "kind": "JobSet",
                        "metadata": {
                            "name": name,
                            "namespace": namespace,
                            "uid": uid,
                            "creationTimestamp": ts,
                            "labels": meta_labels,
                        },
                        "spec": {
                            "suspend": True,
                            "replicatedJobs": [
                                {
                                    "name": rj_name,
                                    "replicas": 1,
                                    "template": {
                                        "metadata": {},
                                        "spec": {
                                            "parallelism": 1,
                                            "completions": 1,
                                            "backoffLimit": 0,
                                            "template": {
                                                "metadata": {"labels": dict(sensitive_labels)},
                                                "spec": {
                                                    "restartPolicy": "Never",
                                                    "tolerations": [dict(KWOK_TOLERATION)],
                                                    "containers": [
                                                        {
                                                            "name": "trainer",
                                                            "image": "registry.k8s.io/pause:3.10",
                                                            "resources": {"requests": dict(res), "limits": dict(res)},
                                                        }
                                                    ],
                                                },
                                            },
                                        },
                                    },
                                }
                            ],
                        },
                    },
                },
            }
        )
        base_exec = {
            "workloadName": wl_name,
            "namespace": namespace,
            "ownerKind": "JobSet",
            "ownerName": name,
            "ownerAPIVersion": "jobset.x-k8s.io/v1alpha2",
            "localQueueName": lq,
            "clusterQueueName": cq,
            "priority": priority,
            "priorityClassName": priority_class,
            "creationTime": ts,
            "admittedTime": ts,
        }
        execs.append(
            {
                "timestamp": ts,
                "eventType": "Admitted",
                "workloadState": "Admitted",
                "payload": {**base_exec, "preempted": False, "reason": "Admitted"},
            }
        )
        execs.append(
            {
                "timestamp": end_ts,
                "eventType": "FullExecution",
                "workloadState": "Admitted",
                "payload": {
                    "executionType": "Full",
                    **base_exec,
                    "endTime": end_ts,
                    "executionDurationSeconds": float(duration_sec),
                    "executionDuration": _fmt_duration(duration_sec),
                    "preempted": False,
                    "reason": "Succeeded",
                },
            }
        )

    res_labels = {
        "owner": "alice",
        "team": "research",
        "project": "llm-pretrain-secret",
        "cost-center": "cc-4201",
    }
    for i in range(8):
        _add_jobset(
            name=f"res-pretrain-{i:02d}",
            namespace="org-ml-research",
            lq="lq-research-main",
            cq="cq-research-gpu",
            rj_name="rj-pretrain-worker",
            priority_class="prio-batch-low",
            priority=100,
            sensitive_labels=res_labels,
            arrival_sec=0.0 if i < 4 else 0.5,
            duration_sec=24.0,
        )

    ads_labels = {
        "owner": "bob",
        "team": "ads-ranking",
        "project": "ctr-ranker-secret",
        "cost-center": "cc-7100",
    }
    for i in range(4):
        _add_jobset(
            name=f"ads-eval-{i:02d}",
            namespace="org-ads-ranking",
            lq="lq-ads-prod",
            cq="cq-ads-serving",
            rj_name="rj-ads-eval",
            priority_class="prio-train-high",
            priority=1000,
            sensitive_labels=ads_labels,
            arrival_sec=8.0 + 0.05 * i,
            duration_sec=10.0,
        )

    return infra, workflows, execs


def _build_st97_dual_flavor_tas_t0(det_uid_fn: Callable[[str], str]) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    infra: list[dict[str, Any]] = []
    for i in range(4):
        infra.append(
            _infra_new(
                _make_kwok_node(
                    det_uid_fn,
                    i,
                    cpu=16,
                    mem_gi=64,
                    tpu=4,
                    extra_labels={
                        "pool-hw": "tpu-v7x",
                        "cloud.google.com/gce-topology-block": "st-block-00",
                        "cloud.google.com/gke-tpu-partition-4x4x4-id": "b00-c00",
                        "cloud.google.com/gke-tpu-partition-2x4x4-id": "b00-c00-p244-0",
                        "cloud.google.com/gke-tpu-partition-2x2x4-id": "b00-c00-p224-0",
                        "cloud.google.com/gke-tpu-partition-2x2x2-id": f"b00-c00-p222-{i // 2}",
                        "cloud.google.com/gke-tpu-partition-2x2x1-id": f"b00-c00-p221-{i:02d}",
                    },
                )
            )
        )
    for i in range(4, 8):
        infra.append(
            _infra_new(
                _make_kwok_node(
                    det_uid_fn,
                    i,
                    cpu=32,
                    mem_gi=128,
                    tpu=None,
                    extra_labels={"pool-hw": "cpu-gen4"},
                )
            )
        )

    infra.extend(
        [
            _infra_new(_make_ns(det_uid_fn, "tenant-vision-tas", {"team": "vision-lab"})),
            _infra_new(_make_ns(det_uid_fn, "tenant-cpu-batch", {"team": "data-platform"})),
            _infra_new(_make_ns(det_uid_fn, "infra-pods")),
            _infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "Topology",
                    "metadata": {"name": "tas-7level-tree", "uid": det_uid_fn("topo:tas-7level-tree")},
                    "spec": {"levels": [{"nodeLabel": lvl} for lvl in TOPOLOGY_LEVELS]},
                }
            ),
            _infra_new(_make_rf(det_uid_fn, "rf-tpu-tas", {"pool-hw": "tpu-v7x"}, topology_name="tas-7level-tree")),
            _infra_new(_make_rf(det_uid_fn, "rf-cpu-gen4", {"pool-hw": "cpu-gen4"})),
            _infra_new(_make_wpc(det_uid_fn, "prio-std", 500)),
            _infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ClusterQueue",
                    "metadata": {"name": "cq-vision-tas", "uid": det_uid_fn("cq:cq-vision-tas")},
                    "spec": {
                        "namespaceSelector": {},
                        "queueingStrategy": "StrictFIFO",
                        "preemption": {"withinClusterQueue": "Never", "reclaimWithinCohort": "Never"},
                        "resourceGroups": [
                            {
                                "coveredResources": ["cpu", "memory", "google.com/tpu"],
                                "flavors": [
                                    {
                                        "name": "rf-tpu-tas",
                                        "resources": [
                                            {"name": "cpu", "nominalQuota": "64"},
                                            {"name": "memory", "nominalQuota": "256Gi"},
                                            {"name": "google.com/tpu", "nominalQuota": "16"},
                                        ],
                                    }
                                ],
                            }
                        ],
                    },
                }
            ),
            _infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ClusterQueue",
                    "metadata": {"name": "cq-cpu-etl", "uid": det_uid_fn("cq:cq-cpu-etl")},
                    "spec": {
                        "namespaceSelector": {},
                        "queueingStrategy": "BestEffortFIFO",
                        "preemption": {"withinClusterQueue": "Never", "reclaimWithinCohort": "Never"},
                        "resourceGroups": [
                            {
                                "coveredResources": ["cpu", "memory"],
                                "flavors": [
                                    {
                                        "name": "rf-cpu-gen4",
                                        "resources": [
                                            {"name": "cpu", "nominalQuota": "96"},
                                            {"name": "memory", "nominalQuota": "384Gi"},
                                        ],
                                    }
                                ],
                            }
                        ],
                    },
                }
            ),
            _infra_new(_make_lq(det_uid_fn, "tenant-vision-tas", "lq-vision-jobs", "cq-vision-tas")),
            _infra_new(_make_lq(det_uid_fn, "tenant-cpu-batch", "lq-etl-jobs", "cq-cpu-etl")),
        ]
    )

    t0 = _fmt_ts(0.0)
    t14 = _fmt_ts(14.0)
    t20 = _fmt_ts(20.0)
    for i in range(2):
        pod_name = f"pg-t0-vision-0-{i}"
        infra.append(
            _infra_new(
                {
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "name": pod_name,
                    "namespace": "tenant-vision-tas",
                    "placement": f"kwok-node-{i}",
                    "schedulingTime": t0,
                    "firstNoticeTime": t0,
                    "resourceRequest": {"cpu": "16", "memory": "64Gi", "google.com/tpu": "4"},
                    "workloadName": "pg-t0-vision-0",
                    "ownerKind": "PodGroup",
                    "ownerName": "pg-t0-vision-0",
                    "podSetName": "main",
                    "isTAS": True,
                }
            )
        )
        infra.append(
            {
                "timestamp": t14,
                "eventType": "Deleted",
                "payload": {
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "name": pod_name,
                    "namespace": "tenant-vision-tas",
                    "deletionTime": t14,
                },
            }
        )

    infra.append(
        _infra_new(
            {
                "apiVersion": "v1",
                "kind": "Pod",
                "name": "bg-monitor-agent-0",
                "namespace": "infra-pods",
                "placement": "kwok-node-7",
                "schedulingTime": t0,
                "firstNoticeTime": t0,
                "resourceRequest": {"cpu": "32", "memory": "64Gi"},
            }
        )
    )
    infra.append(
        {
            "timestamp": t20,
            "eventType": "Deleted",
            "payload": {
                "apiVersion": "v1",
                "kind": "Pod",
                "name": "bg-monitor-agent-0",
                "namespace": "infra-pods",
                "deletionTime": t20,
            },
        }
    )

    workflows: list[dict[str, Any]] = []
    execs: list[dict[str, Any]] = []

    vision_labels = {
        "owner": "maya-vision",
        "team": "vision-lab",
        "project": "foundation-vit-v3",
    }
    tpu_res = {"cpu": "16", "memory": "64Gi", "google.com/tpu": "4"}
    tas_key = "cloud.google.com/gke-tpu-partition-2x2x2-id"

    for i in range(2):
        pod_name = f"pg-t0-vision-0-{i}"
        workflows.append(
            {
                "timestamp": t0,
                "eventType": "New",
                "workloadState": "Admitted",
                "payload": {
                    "objectKind": "Pod",
                    "name": pod_name,
                    "namespace": "tenant-vision-tas",
                    "creationTime": t0,
                    "localQueueName": "lq-vision-jobs",
                    "object": {
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "metadata": {
                            "name": pod_name,
                            "namespace": "tenant-vision-tas",
                            "uid": det_uid_fn(f"st97:pod:tenant-vision-tas/{pod_name}"),
                            "creationTimestamp": t0,
                            "labels": {
                                "kueue.x-k8s.io/queue-name": "lq-vision-jobs",
                                "kueue.x-k8s.io/priority-class": "prio-std",
                                **vision_labels,
                            },
                            "annotations": {
                                "kueue.x-k8s.io/pod-group-name": "pg-t0-vision-0",
                                "kueue.x-k8s.io/pod-group-total-count": "2",
                                "kueue.x-k8s.io/podset-required-topology": tas_key,
                            },
                        },
                        "spec": {
                            "restartPolicy": "Never",
                            "nodeSelector": {"pool-hw": "tpu-v7x"},
                            "tolerations": [dict(KWOK_TOLERATION)],
                            "containers": [
                                {
                                    "name": "trainer",
                                    "image": "registry.k8s.io/pause:3.10",
                                    "resources": {"requests": dict(tpu_res), "limits": dict(tpu_res)},
                                }
                            ],
                        },
                    },
                },
            }
        )

    pg_assignments = [
        {
            "name": "main",
            "count": 2,
            "flavors": {"cpu": "rf-tpu-tas", "memory": "rf-tpu-tas", "google.com/tpu": "rf-tpu-tas"},
            "resourceUsage": {"cpu": "32", "memory": "128Gi", "google.com/tpu": "8"},
        }
    ]
    pg_base_exec = {
        "workloadName": "pg-t0-vision-0",
        "namespace": "tenant-vision-tas",
        "ownerKind": "PodGroup",
        "ownerName": "pg-t0-vision-0",
        "localQueueName": "lq-vision-jobs",
        "clusterQueueName": "cq-vision-tas",
        "priority": 500,
        "priorityClassName": "prio-std",
        "podSetAssignments": pg_assignments,
        "creationTime": t0,
        "admittedTime": t0,
    }
    execs.append({"timestamp": t0, "eventType": "Admitted", "workloadState": "Admitted", "payload": dict(pg_base_exec)})
    execs.append(
        {
            "timestamp": t14,
            "eventType": "FullExecution",
            "workloadState": "Admitted",
            "payload": {
                "executionType": "Full",
                **pg_base_exec,
                "endTime": t14,
                "executionDurationSeconds": 14.0,
                "executionDuration": "14s",
            },
        }
    )

    for idx, (arr_sec, adm_sec) in enumerate(((1.0, 1.0), (1.2, 14.0))):
        name = f"vis-train-{idx}"
        uid = det_uid_fn(f"st97:jobset:tenant-vision-tas/{name}")
        wl_name = f"jobset-{name}-{uid[:5]}"
        arr_ts = _fmt_ts(arr_sec)
        adm_ts = _fmt_ts(adm_sec)
        end_ts = _fmt_ts(adm_sec + 12.0)
        workflows.append(
            {
                "timestamp": arr_ts,
                "eventType": "New",
                "workloadState": "NotAdmitted",
                "payload": {
                    "objectKind": "JobSet",
                    "name": name,
                    "namespace": "tenant-vision-tas",
                    "creationTime": arr_ts,
                    "localQueueName": "lq-vision-jobs",
                    "object": {
                        "apiVersion": "jobset.x-k8s.io/v1alpha2",
                        "kind": "JobSet",
                        "metadata": {
                            "name": name,
                            "namespace": "tenant-vision-tas",
                            "uid": uid,
                            "creationTimestamp": arr_ts,
                            "labels": {
                                "kueue.x-k8s.io/queue-name": "lq-vision-jobs",
                                "kueue.x-k8s.io/priority-class": "prio-std",
                                **vision_labels,
                            },
                            "annotations": {"kueue.x-k8s.io/podset-required-topology": tas_key},
                        },
                        "spec": {
                            "suspend": True,
                            "replicatedJobs": [
                                {
                                    "name": "rj-vit-trainer",
                                    "replicas": 1,
                                    "template": {
                                        "metadata": {"annotations": {"kueue.x-k8s.io/podset-required-topology": tas_key}},
                                        "spec": {
                                            "parallelism": 2,
                                            "completions": 2,
                                            "backoffLimit": 0,
                                            "template": {
                                                "metadata": {
                                                    "labels": dict(vision_labels),
                                                    "annotations": {"kueue.x-k8s.io/podset-required-topology": tas_key},
                                                },
                                                "spec": {
                                                    "restartPolicy": "Never",
                                                    "nodeSelector": {"pool-hw": "tpu-v7x"},
                                                    "tolerations": [dict(KWOK_TOLERATION)],
                                                    "containers": [
                                                        {
                                                            "name": "trainer",
                                                            "image": "registry.k8s.io/pause:3.10",
                                                            "resources": {"requests": dict(tpu_res), "limits": dict(tpu_res)},
                                                        }
                                                    ],
                                                },
                                            },
                                        },
                                    },
                                }
                            ],
                        },
                    },
                },
            }
        )
        base_exec = {
            "workloadName": wl_name,
            "namespace": "tenant-vision-tas",
            "ownerKind": "JobSet",
            "ownerName": name,
            "ownerAPIVersion": "jobset.x-k8s.io/v1alpha2",
            "localQueueName": "lq-vision-jobs",
            "clusterQueueName": "cq-vision-tas",
            "priority": 500,
            "priorityClassName": "prio-std",
            "creationTime": arr_ts,
            "admittedTime": adm_ts,
        }
        execs.append({"timestamp": adm_ts, "eventType": "Admitted", "workloadState": "Admitted", "payload": dict(base_exec)})
        execs.append(
            {
                "timestamp": end_ts,
                "eventType": "FullExecution",
                "workloadState": "Admitted",
                "payload": {
                    "executionType": "Full",
                    **base_exec,
                    "endTime": end_ts,
                    "executionDurationSeconds": 12.0,
                    "executionDuration": "12s",
                },
            }
        )

    etl_labels = {
        "owner": "liam-data",
        "team": "data-platform",
        "project": "clickstream-etl",
    }
    cpu_res = {"cpu": "16", "memory": "64Gi"}
    for idx, (arr_sec, adm_sec) in enumerate(((2.0, 2.0), (2.2, 2.2), (2.4, 2.4), (4.0, 14.0))):
        name = f"etl-batch-{idx}"
        uid = det_uid_fn(f"st97:job:tenant-cpu-batch/{name}")
        wl_name = f"job-{name}-{uid[:5]}"
        arr_ts = _fmt_ts(arr_sec)
        adm_ts = _fmt_ts(adm_sec)
        end_ts = _fmt_ts(adm_sec + 12.0)
        workflows.append(
            {
                "timestamp": arr_ts,
                "eventType": "New",
                "workloadState": "NotAdmitted",
                "payload": {
                    "objectKind": "Job",
                    "name": name,
                    "namespace": "tenant-cpu-batch",
                    "creationTime": arr_ts,
                    "localQueueName": "lq-etl-jobs",
                    "object": {
                        "apiVersion": "batch/v1",
                        "kind": "Job",
                        "metadata": {
                            "name": name,
                            "namespace": "tenant-cpu-batch",
                            "uid": uid,
                            "creationTimestamp": arr_ts,
                            "labels": {
                                "kueue.x-k8s.io/queue-name": "lq-etl-jobs",
                                "kueue.x-k8s.io/priority-class": "prio-std",
                                **etl_labels,
                            },
                        },
                        "spec": {
                            "suspend": True,
                            "parallelism": 2,
                            "completions": 2,
                            "backoffLimit": 0,
                            "template": {
                                "metadata": {"labels": {"app": name, **etl_labels}},
                                "spec": {
                                    "restartPolicy": "Never",
                                    "nodeSelector": {"pool-hw": "cpu-gen4"},
                                    "tolerations": [dict(KWOK_TOLERATION)],
                                    "containers": [
                                        {
                                            "name": "etl-worker",
                                            "image": "registry.k8s.io/pause:3.10",
                                            "resources": {"requests": dict(cpu_res), "limits": dict(cpu_res)},
                                        }
                                    ],
                                },
                            },
                        },
                    },
                },
            }
        )
        base_exec = {
            "workloadName": wl_name,
            "namespace": "tenant-cpu-batch",
            "ownerKind": "Job",
            "ownerName": name,
            "ownerAPIVersion": "batch/v1",
            "localQueueName": "lq-etl-jobs",
            "clusterQueueName": "cq-cpu-etl",
            "priority": 500,
            "priorityClassName": "prio-std",
            "creationTime": arr_ts,
            "admittedTime": adm_ts,
        }
        execs.append({"timestamp": adm_ts, "eventType": "Admitted", "workloadState": "Admitted", "payload": dict(base_exec)})
        execs.append(
            {
                "timestamp": end_ts,
                "eventType": "FullExecution",
                "workloadState": "Admitted",
                "payload": {
                    "executionType": "Full",
                    **base_exec,
                    "endTime": end_ts,
                    "executionDurationSeconds": 12.0,
                    "executionDuration": "12s",
                },
            }
        )

    return infra, workflows, execs


def _build_st98_deployment_ns_selector(det_uid_fn: Callable[[str], str]) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    infra: list[dict[str, Any]] = [
        _infra_new(_make_kwok_node(det_uid_fn, i, cpu=16, mem_gi=64, tpu=4)) for i in range(4)
    ]
    infra.extend(
        [
            _infra_new(_make_ns(det_uid_fn, "app-finance-serving", {"team": "finance-core"})),
            _infra_new(_make_ns(det_uid_fn, "app-finance-batch", {"team": "finance-core"})),
            _infra_new(_make_rf(det_uid_fn, "rf-finance-tpu", {"type": "kwok"})),
            _infra_new(_make_wpc(det_uid_fn, "prio-prod", 500)),
            _infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ClusterQueue",
                    "metadata": {"name": "cq-finance-prod", "uid": det_uid_fn("cq:cq-finance-prod")},
                    "spec": {
                        "namespaceSelector": {
                            "matchLabels": {"team": "finance-core"},
                            "matchExpressions": [
                                {
                                    "key": "kubernetes.io/metadata.name",
                                    "operator": "In",
                                    "values": ["app-finance-serving", "app-finance-batch"],
                                }
                            ],
                        },
                        "queueingStrategy": "StrictFIFO",
                        "preemption": {"withinClusterQueue": "Never", "reclaimWithinCohort": "Never"},
                        "resourceGroups": [
                            {
                                "coveredResources": ["cpu", "memory", "google.com/tpu"],
                                "flavors": [
                                    {
                                        "name": "rf-finance-tpu",
                                        "resources": [
                                            {"name": "cpu", "nominalQuota": "32"},
                                            {"name": "memory", "nominalQuota": "128Gi"},
                                            {"name": "google.com/tpu", "nominalQuota": "8"},
                                        ],
                                    }
                                ],
                            }
                        ],
                    },
                }
            ),
            _infra_new(_make_lq(det_uid_fn, "app-finance-serving", "lq-finance-serving", "cq-finance-prod")),
            _infra_new(_make_lq(det_uid_fn, "app-finance-batch", "lq-finance-batch", "cq-finance-prod")),
        ]
    )

    t0 = _fmt_ts(0.0)
    dep_uid = det_uid_fn("st98:deployment:app-finance-serving/dep-risk-scorer")
    dep_res = {"cpu": "8", "memory": "32Gi", "google.com/tpu": "2"}

    def _make_dep_event(
        *,
        offset_sec: float,
        event_type: str,
        workload_state: str,
        replicas: int,
        ready_replicas: int,
        template_hash: str,
        update_types: list[str] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "objectKind": "Deployment",
            "name": "dep-risk-scorer",
            "namespace": "app-finance-serving",
            "creationTime": t0,
            "localQueueName": "lq-finance-serving",
            "replicas": replicas,
            "readyReplicas": ready_replicas,
            "paused": False,
            "templateHash": template_hash,
        }
        if update_types is not None:
            payload["updateTypes"] = list(update_types)
        payload["object"] = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "dep-risk-scorer",
                "namespace": "app-finance-serving",
                "uid": dep_uid,
                "creationTimestamp": t0,
                "labels": {
                    "app": "dep-risk-scorer",
                    "kueue.x-k8s.io/queue-name": "lq-finance-serving",
                    "kueue.x-k8s.io/priority-class": "prio-prod",
                    "owner": "carol",
                    "team": "finance-core",
                },
            },
            "spec": {
                "replicas": replicas,
                "paused": False,
                "strategy": {
                    "type": "RollingUpdate",
                    "rollingUpdate": {"maxUnavailable": 1, "maxSurge": 0},
                },
                "selector": {"matchLabels": {"app": "dep-risk-scorer"}},
                "template": {
                    "metadata": {
                        "labels": {
                            "app": "dep-risk-scorer",
                            "kueue.x-k8s.io/queue-name": "lq-finance-serving",
                            "kueue.x-k8s.io/managed": "true",
                            "kueue.x-k8s.io/priority-class": "prio-prod",
                            "owner": "carol",
                            "team": "finance-core",
                        },
                        "annotations": {
                            "kueue.x-k8s.io/pod-suspending-parent": "deployment",
                            "kueue-optimizer.gke.io/template-hash": template_hash,
                        },
                    },
                    "spec": {
                        "restartPolicy": "Always",
                        "tolerations": [dict(KWOK_TOLERATION)],
                        "containers": [
                            {
                                "name": "risk-serving",
                                "image": "registry.k8s.io/pause:3.10",
                                "resources": {"requests": dict(dep_res), "limits": dict(dep_res)},
                            }
                        ],
                    },
                },
            },
        }
        return {
            "timestamp": _fmt_ts(offset_sec),
            "eventType": event_type,
            "workloadState": workload_state,
            "payload": payload,
        }

    job_uid = det_uid_fn("st98:job:app-finance-batch/job-eod-reconcile")
    job_wl = f"job-job-eod-reconcile-{job_uid[:5]}"
    t16 = _fmt_ts(16.0)
    t18 = _fmt_ts(18.0)
    t24 = _fmt_ts(24.0)
    job_res = {"cpu": "16", "memory": "64Gi", "google.com/tpu": "4"}

    workflows = [
        _make_dep_event(
            offset_sec=0.0,
            event_type="New",
            workload_state="NotAdmitted",
            replicas=4,
            ready_replicas=0,
            template_hash="th-0000000000000001",
        ),
        _make_dep_event(
            offset_sec=8.0,
            event_type="Update",
            workload_state="Admitted",
            replicas=4,
            ready_replicas=4,
            template_hash="th-0000000000000002",
            update_types=["Upgrade"],
        ),
        {
            "timestamp": t16,
            "eventType": "New",
            "workloadState": "NotAdmitted",
            "payload": {
                "objectKind": "Job",
                "name": "job-eod-reconcile",
                "namespace": "app-finance-batch",
                "creationTime": t16,
                "localQueueName": "lq-finance-batch",
                "object": {
                    "apiVersion": "batch/v1",
                    "kind": "Job",
                    "metadata": {
                        "name": "job-eod-reconcile",
                        "namespace": "app-finance-batch",
                        "uid": job_uid,
                        "creationTimestamp": t16,
                        "labels": {
                            "kueue.x-k8s.io/queue-name": "lq-finance-batch",
                            "kueue.x-k8s.io/priority-class": "prio-prod",
                            "owner": "dave",
                            "team": "finance-core",
                            "project": "eod-ledger-close",
                        },
                    },
                    "spec": {
                        "suspend": True,
                        "parallelism": 1,
                        "completions": 1,
                        "backoffLimit": 0,
                        "template": {
                            "metadata": {
                                "labels": {
                                    "app": "job-eod-reconcile",
                                    "owner": "dave",
                                    "team": "finance-core",
                                    "project": "eod-ledger-close",
                                }
                            },
                            "spec": {
                                "restartPolicy": "Never",
                                "tolerations": [dict(KWOK_TOLERATION)],
                                "containers": [
                                    {
                                        "name": "reconciler",
                                        "image": "registry.k8s.io/pause:3.10",
                                        "resources": {"requests": dict(job_res), "limits": dict(job_res)},
                                    }
                                ],
                            },
                        },
                    },
                },
            },
        },
        _make_dep_event(
            offset_sec=18.0,
            event_type="Update",
            workload_state="Admitted",
            replicas=2,
            ready_replicas=4,
            template_hash="th-0000000000000002",
            update_types=["ScaleDown"],
        ),
        _make_dep_event(
            offset_sec=26.0,
            event_type="Update",
            workload_state="NotAdmitted",
            replicas=0,
            ready_replicas=0,
            template_hash="th-0000000000000002",
            update_types=["ScaleDown", "StateTransition"],
        ),
    ]

    job_base_exec = {
        "workloadName": job_wl,
        "namespace": "app-finance-batch",
        "ownerKind": "Job",
        "ownerName": "job-eod-reconcile",
        "ownerAPIVersion": "batch/v1",
        "localQueueName": "lq-finance-batch",
        "clusterQueueName": "cq-finance-prod",
        "priority": 500,
        "priorityClassName": "prio-prod",
        "creationTime": t16,
        "admittedTime": t18,
    }
    execs = [
        {"timestamp": t18, "eventType": "Admitted", "workloadState": "Admitted", "payload": dict(job_base_exec)},
        {
            "timestamp": t24,
            "eventType": "FullExecution",
            "workloadState": "Admitted",
            "payload": {
                "executionType": "Full",
                **job_base_exec,
                "endTime": t24,
                "executionDurationSeconds": 6.0,
                "executionDuration": "6s",
            },
        },
    ]

    return infra, workflows, execs


_ST96_ROUND_TRIP_MD = """### Round-Trip `--scrape-full-anonymization` & Dictionary Verification Protocol

Run Chamber A with `--scrape-full-anonymization` and `--scrape-dictionary-file`, verify zero plaintext leaks across all three trace files and mode `0600` dictionary permissions, then replay the anonymized trace in a separate fresh Chamber B (`--port 16596`):

```bash
# 1. Run Original Chamber A and scrape with --scrape-full-anonymization + dictionary export:
rm -rf /tmp/st96-anon /tmp/st96-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st96-full-anonymization-cohort-reclaim \\
  --namespace kueue-optimizer-chamber-st96 \\
  --port 16496 \\
  --scrape-output-dir /tmp/st96-anon \\
  --scrape-full-anonymization \\
  --scrape-dictionary-file /tmp/st96-dict.txt | tee /tmp/st96-orig.log

# 2. Verify zero plaintext leaks, mode 0600 permissions & the '<anonymized> <original>' dictionary:
python3 - <<'PY'
from pathlib import Path
dict_path = Path("/tmp/st96-dict.txt")
mode = oct(dict_path.stat().st_mode & 0o777)
assert mode == "0o600", f"Expected 0600 permissions on {dict_path}, got {mode}"
tokens = [
    "cohort-enterprise-ai", "rf-v7x-shared", "cq-research-gpu", "cq-ads-serving",
    "org-ml-research", "org-ads-ranking", "lq-research-main", "lq-ads-prod",
    "res-pretrain", "ads-eval", "rj-pretrain-worker", "rj-ads-eval",
    "kwok-node-",
    "alice", "research", "ai-research", "llm-pretrain-secret", "cc-4201",
    "bob", "ads-ranking", "monetization", "ctr-ranker-secret", "cc-7100",
]
anon_text = "\\n".join(
    (Path("/tmp/st96-anon") / f).read_text(encoding="utf-8")
    for f in ("infra.json", "workflows.json", "execution-time.json")
)
leaks = [t for t in tokens if t in anon_text]
assert not leaks, f"Plaintext leak(s) found: {leaks}"
dict_lines = dict_path.read_text(encoding="utf-8").splitlines()
mapped = {line.split(" ", 1)[1] for line in dict_lines if " " in line}
assert {
    "cohort-enterprise-ai", "rf-v7x-shared", "cq-research-gpu",
    "org-ml-research", "lq-research-main", "kwok-node-0",
} <= mapped
print(f"OK: mode {mode}; 0 leaks across anonymized trace; dictionary has {len(dict_lines)} mappings.")
PY

# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/st96-anon --dry-run
python3 deploy/scripts/testrunner.py /tmp/st96-anon \\
  --namespace kueue-optimizer-chamber-st96-anon \\
  --port 16596 | tee /tmp/st96-anon.log

# 4. Verify zero leftover chambers on the host cluster:
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```"""


_ST97_ROUND_TRIP_MD = """### Round-Trip `--scrape-full-anonymization` & Dictionary Verification Protocol

Run Chamber A with `--no-skip-initial-offset`, `--scrape-full-anonymization`, and `--scrape-dictionary-file`, verify zero plaintext leaks while `infra-pods` stays plaintext, then replay the anonymized trace in a separate fresh Chamber B (`--port 16597`):

```bash
# 1. Run Original Chamber A and scrape with --scrape-full-anonymization + dictionary export:
rm -rf /tmp/st97-anon /tmp/st97-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 \\
  --no-skip-initial-offset \\
  --namespace kueue-optimizer-chamber-st97 \\
  --port 16497 \\
  --scrape-output-dir /tmp/st97-anon \\
  --scrape-full-anonymization \\
  --scrape-dictionary-file /tmp/st97-dict.txt | tee /tmp/st97-orig.log

# 2. Verify zero plaintext leaks, per-node unmanaged aggregate in 'infra-pods', anonymized flavors/nodes/topology, and dictionary:
python3 - <<'PY'
import json
from pathlib import Path
leaked_tokens = [
    "rf-tpu-tas", "rf-cpu-gen4", "cq-vision-tas", "cq-cpu-etl",
    "lq-vision-jobs", "lq-etl-jobs", "tenant-vision-tas", "tenant-cpu-batch",
    "tas-7level-tree", "kwok-node-",
    "pg-t0-vision-0", "bg-monitor-agent-0", "vis-train-0", "vis-train-1",
    "etl-batch-0", "rj-vit-trainer", "maya-vision", "vision-lab",
    "foundation-vit-v3", "liam-data", "data-platform", "clickstream-etl",
]
infra_txt = Path("/tmp/st97-anon/infra.json").read_text(encoding="utf-8")
wf_txt = Path("/tmp/st97-anon/workflows.json").read_text(encoding="utf-8")
exec_txt = Path("/tmp/st97-anon/execution-time.json").read_text(encoding="utf-8")
all_txt = "\\n".join((infra_txt, wf_txt, exec_txt))
leaks = [t for t in leaked_tokens if t in all_txt]
assert not leaks, f"Plaintext leak(s) found: {leaks}"
infra_recs = [json.loads(line) for line in infra_txt.splitlines() if line.strip()]
node_names = {
    rec["payload"]["metadata"]["name"]
    for rec in infra_recs
    if rec.get("eventType") == "New" and rec.get("payload", {}).get("kind") == "Node"
}
agg_pods = [
    rec["payload"]
    for rec in infra_recs
    if rec.get("eventType") == "New"
    and rec.get("payload", {}).get("kind") == "Pod"
    and rec.get("payload", {}).get("namespace") == "infra-pods"
    and str(rec.get("payload", {}).get("name", "")).startswith("unmanaged-pods-")
]
assert agg_pods, "Expected per-node unmanaged-pods-<hashed-node> aggregate in plaintext infra-pods!"
assert any(
    p.get("aggregatedPodCount") == 1
    and p.get("placement") in node_names
    and p.get("name") == f"unmanaged-pods-{p.get('placement')}"
    for p in agg_pods
), f"Unexpected unmanaged-pods aggregate payload(s): {agg_pods}"
dict_lines = Path("/tmp/st97-dict.txt").read_text(encoding="utf-8").splitlines()
mapped = {line.split(" ", 1)[1] for line in dict_lines if " " in line}
assert {
    "rf-tpu-tas", "rf-cpu-gen4", "cq-vision-tas", "cq-cpu-etl",
    "tenant-vision-tas", "tas-7level-tree", "kwok-node-0", "kwok-node-7",
} <= mapped
assert "infra-pods" not in mapped, "Preserved system namespace infra-pods should not be anonymized"
assert "bg-monitor-agent-0" not in mapped, "Out-of-scope infra-pods pod is aggregated per node, not hashed into dictionary"
print(f"OK: 0 leaks; infra-pods unmanaged-pods-* aggregate verified; dictionary has {len(dict_lines)} mappings.")
PY

# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/st97-anon --no-skip-initial-offset --dry-run
python3 deploy/scripts/testrunner.py /tmp/st97-anon \\
  --no-skip-initial-offset \\
  --namespace kueue-optimizer-chamber-st97-anon \\
  --port 16597 | tee /tmp/st97-anon.log

# 4. Verify zero leftover chambers:
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```"""


_ST98_ROUND_TRIP_MD = """### Round-Trip `--scrape-full-anonymization` & Dictionary Verification Protocol

Always pass matching `--duration 34s` in both Chamber A and Chamber B because `Deployment` workloads are long-running/event-driven. Verify zero plaintext leaks, consistent `ClusterQueue.spec.namespaceSelector` hashes, salted `templateHash`, and dictionary entries before replaying in Chamber B (`--port 16598`):

```bash
# 1. Run Original Chamber A and scrape with --scrape-full-anonymization + dictionary export:
rm -rf /tmp/st98-anon /tmp/st98-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector \\
  --duration 34s \\
  --namespace kueue-optimizer-chamber-st98 \\
  --port 16498 \\
  --scrape-output-dir /tmp/st98-anon \\
  --scrape-full-anonymization \\
  --scrape-dictionary-file /tmp/st98-dict.txt | tee /tmp/st98-orig.log

# 2. Verify zero plaintext leaks, consistent namespaceSelector hashes, salted templateHash & dictionary:
python3 - <<'PY'
import json
from pathlib import Path

leaked = [
    "rf-finance-tpu", "cq-finance-prod", "app-finance-serving", "app-finance-batch",
    "lq-finance-serving", "lq-finance-batch", "finance-core", "dep-risk-scorer",
    "job-eod-reconcile", "kwok-node-", "carol", "dave", "eod-ledger-close",
]
infra_path = Path("/tmp/st98-anon/infra.json")
wf_path = Path("/tmp/st98-anon/workflows.json")
exec_path = Path("/tmp/st98-anon/execution-time.json")
all_txt = "\\n".join(p.read_text(encoding="utf-8") for p in (infra_path, wf_path, exec_path))
found = [t for t in leaked if t in all_txt]
assert not found, f"Plaintext leak(s) found: {found}"

infra_recs = [json.loads(line) for line in infra_path.read_text(encoding="utf-8").splitlines() if line.strip()]
ns_docs = {
    rec["payload"]["metadata"]["name"]: rec["payload"]["metadata"].get("labels", {})
    for rec in infra_recs
    if rec.get("eventType") == "New" and rec.get("payload", {}).get("kind") == "Namespace"
}
cq_docs = [
    rec["payload"]
    for rec in infra_recs
    if rec.get("eventType") == "New" and rec.get("payload", {}).get("kind") == "ClusterQueue"
]
assert len(cq_docs) == 1
nsel = cq_docs[0]["spec"]["namespaceSelector"]
team_hash = nsel["matchLabels"]["team"]
in_vals = set(nsel["matchExpressions"][0]["values"])
assert in_vals <= set(ns_docs), f"namespaceSelector In values {in_vals} missing from Namespace names {set(ns_docs)}"
for ns_name in in_vals:
    assert ns_docs[ns_name].get("team") == team_hash
    assert ns_docs[ns_name].get("kubernetes.io/metadata.name") == ns_name

dict_lines = Path("/tmp/st98-dict.txt").read_text(encoding="utf-8").splitlines()
mapped = {line.split(" ", 1)[1] for line in dict_lines if " " in line}
assert {
    "cq-finance-prod", "app-finance-serving", "app-finance-batch",
    "finance-core", "dep-risk-scorer", "job-eod-reconcile", "kwok-node-0",
} <= mapped
print(f"OK: 0 leaks; namespaceSelector & {len(dict_lines)} dictionary entries verified.")
PY

# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/st98-anon --duration 34s --dry-run
python3 deploy/scripts/testrunner.py /tmp/st98-anon \\
  --duration 34s \\
  --namespace kueue-optimizer-chamber-st98-anon \\
  --port 16598 | tee /tmp/st98-anon.log

# 4. Verify zero leftover chambers:
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```"""


def build_full_anonymization_3_scenarios(
    *,
    scenario_spec_cls: type[Any],
    det_uid_fn: Callable[[str], str],
) -> list[Any]:
    """Build Category 20 (`st96`–`st98`) full infrastructure & queue anonymization round-trip scenarios."""
    cat = "20. Full Infrastructure & Queue Anonymization (--full-anonymization)"

    inf96, wf96, ex96 = _build_st96_cohort_reclaim(det_uid_fn)
    inf97, wf97, ex97 = _build_st97_dual_flavor_tas_t0(det_uid_fn)
    inf98, wf98, ex98 = _build_st98_deployment_ns_selector(det_uid_fn)

    return [
        scenario_spec_cls(
            scenario_id="st96",
            slug="full-anonymization-cohort-reclaim",
            category=cat,
            title="`--full-anonymization` Round-Trip: Multi-Namespace `Cohort` Borrowing & Reclaim",
            feature_focus="End-to-end `--full-anonymization` + `--dictionary-file` round-trip covering `Cohort`, `ResourceFlavor`, `ClusterQueue`, `LocalQueue`, non-system `Namespace`s, custom `ReplicatedJob` names, and sensitive org labels under classical cohort reclamation",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-tests/st96-full-anonymization-cohort-reclaim",
            setup_summary="`8` KWOK TPU nodes (`kwok-node-0`..`7`, `4` TPU / `16` CPU / `64Gi`, `pool=pool-prod-tpu`). Explicit `config.kueue.x-k8s.io/v1beta2` `Configuration` omitting `fairSharing` (classical cohort preemption). `rf-v7x-shared`, `cohort-enterprise-ai`, `cq-research-gpu` & `cq-ads-serving` (`16` TPU each, `BestEffortFIFO`, `withinClusterQueue: LowerPriority`, `reclaimWithinCohort: Any`), `org-ml-research/lq-research-main` (`team=research, department=ai-research`), and `org-ads-ranking/lq-ads-prod` (`team=ads-ranking, department=monetization`). `8` `prio-batch-low` (`100`) `JobSet`s (`res-pretrain-00..07`, `t=0s..0.5s`, `4` TPU × `24s`, `rj-pretrain-worker`) and `4` `prio-train-high` (`1000`) `JobSet`s (`ads-eval-00..03`, `t=8.0s..8.15s`, `4` TPU × `10s`, `rj-ads-eval`).",
            expected_behavior="`res-pretrain-00..07` borrow `cq-ads-serving`'s idle `16` TPUs (`cq-research-gpu` at `200%` during `0s..8s`). At `t=8s`, `ads-eval-00..03` trigger `4` Cohort reclaims (`reclaimWithinCohort: Any`), leaving `cq-research-gpu`'s `16` nominal TPUs running; reclaimed jobs re-admit once `ads-eval-*` finish at `t=18s`. Scraping with `--scrape-full-anonymization --scrape-dictionary-file` must anonymize every queue, cohort, flavor, node (`kwok-node-*`), non-system namespace, workload, PodSet, and sensitive label while preserving priority classes, system namespaces, hardware node labels, and replay metrics in Chamber B.",
            expected_metrics=[
                "`Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=12`; `KWOK Pods Status: failed=0` in both Original Chamber A and Anonymized Chamber B.",
                "`Section 5.1`: `cq-research-gpu` peaks at `200%` (`0s..8s`), `cq-ads-serving` runs at `100%` (`8s..18s`), and `cohort-enterprise-ai` aggregate `AVG ~70%–85%` (dropping to `0` at completion), matching across Chamber A and Chamber B via the dictionary.",
                "`Section 5.2`: `prio-train-high` (`ads-eval-*`) wait **`< 2.5s`**; `prio-batch-low` records `8` initial admissions + `4` re-admissions (`12` total admissions).",
                "`Section 5.3`: **`4` Cohort reclaims** (`Preempted = 4` across the 12 workloads, evicting only the `4` borrowed slots).",
                "`Section 5.4`: `Qualifying Workloads: 12 (completed: 12, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~60%–75%`, matching across Chamber A and Chamber B.",
            ],
            must_not_happen=[
                "Plaintext leakage of `cohort-enterprise-ai`, `rf-v7x-shared`, `cq-research-gpu`, `cq-ads-serving`, `org-ml-research`, `org-ads-ranking`, `lq-research-main`, `lq-ads-prod`, `res-pretrain`, `ads-eval`, `rj-pretrain-worker`, `rj-ads-eval`, `kwok-node-`, `alice`, `research`, `ai-research`, `llm-pretrain-secret`, `cc-4201`, `bob`, `ads-ranking`, `monetization`, `ctr-ranker-secret`, or `cc-7100` in the anonymized scrape.",
                "Dictionary missing `ClusterQueue`/`Cohort`/`ResourceFlavor`/`LocalQueue`/`Namespace` entries or file permissions `!= 0600`.",
                "Chamber B failing `Workload`/`LocalQueue`/`ClusterQueue` lookup due to mismatched cross-reference anonymization.",
                "`Total Evictions = 0` or `prio-train-high` wait `> 10s` in Chamber B due to mismatched `Cohort.spec.resourceGroups[].flavors[].name` or `ClusterQueue.spec.cohortName`.",
            ],
            sec51_target="Cohort AVG ~70%–85% (cq-research 200% peak, cq-ads 100%)",
            sec52_target="prio-train-high < 2.5s; prio-batch-low 12 admissions",
            sec53_target="4 Cohort reclaims (Preempted = 4)",
            sec54_target="~60%–75% (12 completed, 0 excluded)",
            infra_events=inf96,
            workflow_events=wf96,
            exec_events=ex96,
            extra_agents_section=_ST96_ROUND_TRIP_MD,
        ),
        scenario_spec_cls(
            scenario_id="st97",
            slug="full-anonymization-dual-flavor-tas-t0",
            category=cat,
            title="`--full-anonymization` Round-Trip: Dual-Flavor 7-Level TAS, `t0` `PodGroup` & `infra-pods`",
            feature_focus="End-to-end `--full-anonymization` + `--dictionary-file` round-trip covering dual heterogeneous `ResourceFlavor`s (`TPU TAS` + `CPU-only`), pre-admitted `t0` `PodGroup` `podSetAssignments[].flavors`, 7-level `Topology`, and preserved plaintext `infra-pods` namespace",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 --no-skip-initial-offset",
            setup_summary="`8` KWOK nodes split into `2` pools: `kwok-node-0..3` (`pool-hw=tpu-v7x`, `4` TPU / `16` CPU / `64Gi`, 7-level `tas-7level-tree`: `b00-c00-p222-0` on `0..1`, `b00-c00-p222-1` on `2..3`) and `kwok-node-4..7` (`pool-hw=cpu-gen4`, `32` CPU / `128Gi`, `0` TPU). `rf-tpu-tas` -> `cq-vision-tas` (`16` TPU / `64` CPU / `256Gi`, `StrictFIFO`) <- `tenant-vision-tas/lq-vision-jobs`; `rf-cpu-gen4` -> `cq-cpu-etl` (`96` CPU / `384Gi`, `BestEffortFIFO`) <- `tenant-cpu-batch/lq-etl-jobs`. At `t0`: pre-admitted TAS `PodGroup` `pg-t0-vision-0` (`2` pods on `kwok-node-0..1`, `14s`, `podSetAssignments[].flavors` referencing `rf-tpu-tas`) and non-Kueue pod `bg-monitor-agent-0` in `infra-pods` on `kwok-node-7` (`32` CPU / `64Gi`, `20s`). Arrivals: `2` TAS `JobSet`s (`vis-train-0..1`, `t=1.0s, 1.2s`, `2×4` TPU, `12s`, `2x2x2-id`) and `4` CPU `Job`s (`etl-batch-0..3`, `t=2.0s, 2.2s, 2.4s, 4.0s`, `2×16` CPU, `12s`).",
            expected_behavior="`pg-t0-vision-0` holds `b00-c00-p222-0` until `t=14s`, so `vis-train-0` admits immediately onto `b00-c00-p222-1` while `vis-train-1` waits `~12s–13s`. `etl-batch-0..2` saturate `cq-cpu-etl` (`96/96` CPU) while `etl-batch-3` waits `~10s–11s`. `bg-monitor-agent-0` occupies `kwok-node-7` as an unmanaged `infra-pods` pod (`20s`). Under `--scrape-full-anonymization`, tenant namespaces, flavors, queues, workloads, `Node` names (`kwok-node-*`), and `Topology` (`tas-7level-tree`) are anonymized to `h-<32hex>`, while out-of-scope `infra-pods` pod `bg-monitor-agent-0` is aggregated per node into `unmanaged-pods-<hashed-node>` (`aggregatedPodCount: 1`) in plaintext `infra-pods`, and priority class `prio-std` plus hardware node labels stay plaintext.",
            expected_metrics=[
                "`t0 Bootstrapping Outline`: `Initial Usage at Start: 3 running pod(s) (1 pre-admitted Kueue PodGroup workload(s) [2 pod(s)] + 1 non-Kueue pod(s) in 'infra-pods')` across `3/8` nodes (`kwok-node-0, kwok-node-1, kwok-node-7`) in both Chamber A and Chamber B.",
                "`Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=7` (`1` `t0` `PodGroup` + `2` TAS `JobSet`s + `4` CPU `Job`s); `bg-monitor-agent-0` finishes cleanly; `failed=0`.",
                "`Section 5.1`: `cq-vision-tas` holds `16/16` TPUs during `1s..14s` and drops to `8/16` during `14s..26s`; `cq-cpu-etl` saturates `96/96` CPU during `2.4s..14s` before admitting `etl-batch-3`.",
                "`Section 5.2`: `vis-train-0` & `etl-batch-0..2` admit immediately (`< 2.0s`); `vis-train-1` waits `~12s–13s` for `pg-t0-vision-0`; `etl-batch-3` waits `~10s–11s` for `etl-batch-0`.",
                "`Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).",
                "`Section 5.4`: `Qualifying Workloads: 7 (completed: 7, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; `1` completed `infra-pods` pod (`bg-monitor-agent-0`) credited toward cluster-wide `cpu`/`memory` saturation.",
            ],
            must_not_happen=[
                "`infra-pods` namespace anonymized (or listed in the dictionary), or `Initial Non-Kueue Running Pods: 0` in Chamber B.",
                "Plaintext leakage of `rf-tpu-tas`, `rf-cpu-gen4`, `cq-vision-tas`, `cq-cpu-etl`, `lq-vision-jobs`, `lq-etl-jobs`, `tenant-vision-tas`, `tenant-cpu-batch`, `tas-7level-tree`, `kwok-node-`, `pg-t0-vision-0`, `bg-monitor-agent-0`, `vis-train-0`, `vis-train-1`, `etl-batch-0`, `rj-vit-trainer`, `maya-vision`, `vision-lab`, `foundation-vit-v3`, `liam-data`, `data-platform`, or `clickstream-etl`.",
                "Chamber B `cq-cpu-etl` or `cq-vision-tas` failing admission due to `ResourceFlavor` mismatch or stripped `pool-hw` node label.",
                "`vis-train-1` admitting concurrently with `pg-t0-vision-0` (`wait < 3s`) due to `t0` `PodGroup` `topologyAssignment` / `podSetAssignments[].flavors` mismatch.",
            ],
            sec51_target="cq-vision 16/16 (1s..14s) -> 8/16; cq-cpu 96/96 (2.4s..14s)",
            sec52_target="vis-train-1 ~12s–13s; etl-batch-3 ~10s–11s; others < 2s",
            sec53_target="0 evictions",
            sec54_target="7 completed + 1 infra-pods (0 excluded)",
            infra_events=inf97,
            workflow_events=wf97,
            exec_events=ex97,
            extra_agents_section=_ST97_ROUND_TRIP_MD,
        ),
        scenario_spec_cls(
            scenario_id="st98",
            slug="full-anonymization-deployment-ns-selector",
            category=cat,
            title="`--full-anonymization` Round-Trip: `namespaceSelector`, `Deployment` Upgrade & Batch `Job`",
            feature_focus="End-to-end `--full-anonymization` + `--dictionary-file` round-trip verifying `ClusterQueue.spec.namespaceSelector` (`matchLabels` + `matchExpressions` on `kubernetes.io/metadata.name`), salted `th-<16hex>` `Deployment` rolling `Upgrade` + `ScaleDown`, and cross-namespace batch `Job` admission",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector --duration 34s",
            setup_summary="`4` KWOK nodes (`kwok-node-0..3`, `4` TPU / `16` CPU / `64Gi`, `type=kwok`). `rf-finance-tpu`, `app-finance-serving` & `app-finance-batch` (`team=finance-core`), `cq-finance-prod` (`StrictFIFO`, `8` TPU / `32` CPU / `128Gi`) with `namespaceSelector` requiring `matchLabels: {team: finance-core}` AND `matchExpressions: kubernetes.io/metadata.name In [app-finance-serving, app-finance-batch]`. `t=0s`: `Deployment` `dep-risk-scorer` (`replicas: 4`, `2` TPU/pod = `8` TPUs, `maxUnavailable: 1, maxSurge: 0`, `th-0000000000000001`). `t=8s`: rolling `Upgrade` (`th-0000000000000002`). `t=16s`: batch `Job` `job-eod-reconcile` (`1×4` TPU, `6s`) in `app-finance-batch`. `t=18s`: `ScaleDown` (`4 -> 2`). `t=26s`: `ScaleDown` (`2 -> 0`). `--duration 34s`.",
            expected_behavior="`dep-risk-scorer` fills `8/8` TPUs at `t=0s` and performs a rolling `Upgrade` at `t=8s` (`4` v1 pods -> `4` v2 pods). `job-eod-reconcile` queues at `t=16s` and admits upon `ScaleDown 4 -> 2` at `t=18s` (`wait ~1.5s–3.5s`, runs `6s`). `ScaleDown 2 -> 0` retires remaining serving pods at `t=26s`. Under `--scrape-full-anonymization`, `namespaceSelector.matchLabels.team` and `matchExpressions[].values` for `kubernetes.io/metadata.name` must match the anonymized `Namespace` labels and names identically, and `templateHash` values must be re-keyed by HMAC salt without collapsing.",
            expected_metrics=[
                "`Rollout & Lifecycle`: both Chamber A and Chamber B roll `dep-risk-scorer` across `4` v1 -> `4` v2 pods (`maxUnavailable: 1, maxSurge: 0`), unblock `job-eod-reconcile` on `ScaleDown 4 -> 2` (`t=18s`), and scale to `0` (`t=26s`).",
                "`Section 5.1`: `cq-finance-prod` (or its `h-<32hex>` alias) holds `100%` (`8/8` TPUs) during `0s..18s` (and `18s..24s` alongside `job-eod-reconcile`) and `0%` after `t=26s`.",
                "`Section 5.2`: `job-eod-reconcile` waits **`~1.5s–3.5s`** (`t=16s -> ~t=18s`); initial `dep-risk-scorer` v1 replicas admit immediately (`< 2s`).",
                "`Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).",
                "`Section 5.4`: `active-at-end: 0`, `Excluded: 0`, `Unadmitted: 0`, matching `Completed Workloads` (`9+`: `4` v1 + `4` v2 + `1` batch `Job`) and TPU saturation across Chamber A and Chamber B.",
            ],
            must_not_happen=[
                "`job-eod-reconcile` or `dep-risk-scorer` staying `Pending` (`Inadmissible` due to `NamespaceSelector`) because `ClusterQueue.spec.namespaceSelector` diverged from anonymized `Namespace` names/labels.",
                "Rolling `Upgrade` in Chamber B creating `0` new `ReplicaSet` pods due to collapsed salted `templateHash` or mismatched `selector.matchLabels` / `spec.template.metadata.labels`.",
                "Batch `Job` admitting before `t=18s` `ScaleDown` because `Deployment` replicas failed admission.",
                "Plaintext leakage of `rf-finance-tpu`, `cq-finance-prod`, `app-finance-serving`, `app-finance-batch`, `lq-finance-serving`, `lq-finance-batch`, `finance-core`, `dep-risk-scorer`, `job-eod-reconcile`, `kwok-node-`, `carol`, `dave`, or `eod-ledger-close`.",
            ],
            sec51_target="100% (8/8 TPUs, 0s..24s) -> 0% after t=26s",
            sec52_target="v1 < 2s; batch Job ~1.5s–3.5s",
            sec53_target="0 evictions",
            sec54_target="9+ completed (active=0, excluded=0)",
            infra_events=inf98,
            workflow_events=wf98,
            exec_events=ex98,
            extra_agents_section=_ST98_ROUND_TRIP_MD,
        ),
    ]


FULL_ANONYMIZATION_PAIRINGS: dict[str, list[dict[str, str]]] = {
    "st96": [
        {
            "peer_id": "st18",
            "relationship": "Full-Anonymization Multi-NS `Cohort` Reclaim (`st96`) vs. Single-NS `Cohort` Reclaim Baseline (`st18`)",
            "knob_changed": "Adds multi-namespace org labels, custom `ReplicatedJob` names, explicit `Configuration`, and named `Cohort`/`ResourceFlavor`/`ClusterQueue`/`LocalQueue` identifiers targeting `--scrape-full-anonymization` (`st96`) vs. core `Cohort` reclaim baseline (`st18`).",
            "cross_check": "Both `st96` (Original Chamber A and anonymized Chamber B) and `st18` trigger exact `4` Cohort reclaims (`reclaimWithinCohort: Any`) with `< 2.5s` high-priority wait and `0` failed pods.",
        },
        {
            "peer_id": "st92",
            "relationship": "Full Queue/Infra Anonymization Capture Target (`st96`, `--full-anonymization`) vs. Workload-Only Hashing Capture Target (`st92`, `--hash-names`)",
            "knob_changed": "`--scrape-full-anonymization` additionally anonymizes `Cohort`, `ResourceFlavor`, `ClusterQueue`, `LocalQueue`, and non-system `Namespace`s (`st96`) vs. `--scrape-hash-names` leaving infrastructure/queue names plaintext (`st92`).",
            "cross_check": "Scraping `st96` with `--scrape-full-anonymization --scrape-dictionary-file` strips every org/queue/flavor/cohort/namespace token and replays identically in Chamber B, with a mode `0600` dictionary mapping them back.",
        },
    ],
    "st97": [
        {
            "peer_id": "st95",
            "relationship": "Full-Anonymization Dual-Flavor 7-Level TAS `t0` `PodGroup` (`st97`) vs. Workload-Only Hashed TAS `t0` `PodGroup` (`st95`)",
            "knob_changed": "Dual heterogeneous `ResourceFlavor`s (`rf-tpu-tas` + `rf-cpu-gen4`) + preserved `infra-pods` pod for live `--scrape-full-anonymization` round-trip (`st97`) vs. pre-hashed single-flavor TAS preemption (`st95`).",
            "cross_check": "Both `st97` Chamber A and its anonymized Chamber B bootstrap `1` TAS `t0` `PodGroup` (`2` pods) + `1` non-Kueue pod in plaintext `infra-pods`, holding `vis-train-1` for `~12s–13s` and `etl-batch-3` for `~10s–11s` with `0` evictions.",
        },
        {
            "peer_id": "st93",
            "relationship": "Preserved `infra-pods` Under `--full-anonymization` (`st97`) vs. Hashed `t0` Hybrid `infra-pods` (`st93`)",
            "knob_changed": "Verifies `infra-pods` stays plaintext with out-of-scope pod `bg-monitor-agent-0` aggregated into `unmanaged-pods-<hashed-node>` while tenant namespaces (`tenant-vision-tas`, `tenant-cpu-batch`), `Node`s, and `Topology` (`tas-7level-tree`) are anonymized under `--scrape-full-anonymization` (`st97`) vs. single-namespace `--hash-names` hybrid separation (`st93`).",
            "cross_check": "`Initial Infra Pods` stays exact `1` in both `st97` Chamber A and anonymized Chamber B (never leaked into Kueue `PodGroup`s and never re-namespaced away from `infra-pods`).",
        },
    ],
    "st98": [
        {
            "peer_id": "st94",
            "relationship": "Full-Anonymization `namespaceSelector` + `Deployment` Upgrade (`st98`) vs. Pre-Hashed `Deployment` Salted Upgrade (`st94`)",
            "knob_changed": "Adds dual-namespace `ClusterQueue.spec.namespaceSelector` (`matchLabels` + `matchExpressions` on `kubernetes.io/metadata.name`) targeting live `--scrape-full-anonymization` round-trip (`st98`) vs. single-namespace pre-hashed `--hash-names` `Deployment` upgrade (`st94`).",
            "cross_check": "Both `st98` Chamber A and anonymized Chamber B keep `namespaceSelector` aligned with the anonymized `Namespace` names/labels, roll `4` v1 -> `4` v2 pods across salted `th-<16hex>` hashes (`0` evictions), and unblock `job-eod-reconcile` at `t=18s`.",
        },
    ],
}
