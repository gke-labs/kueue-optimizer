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

"""Enhanced Label Allowlist & Key Anonymization self-test scenarios (`st99`–`st101`).

Covers Category 21 (`st99`–`st101`):
- `st99`: Label allowlist exact-domain vs. subdomain boundary (`hnc.x-k8s.io/*` vs.
  `<ns>.tree.hnc.x-k8s.io/depth`), zero blanket exemption for `kubernetes.io`/`k8s.io`/`x-k8s.io`,
  and `--hash-label-keys` consistency across `Node` labels/taints, `Namespace`, `ClusterQueue.spec.namespaceSelector`,
  `ResourceFlavor` (`nodeLabels`, `nodeTaints`, `tolerations`), `Pod` `nodeSelector`, `tolerations`,
  `podAntiAffinity` (`topologyKey`, `matchLabelKeys`, `mismatchLabelKeys`), and `topologySpreadConstraints`
  (`topologyKey`, `matchLabelKeys`).
- `st100`: `--hash-label-keys` consistency across custom TAS `Topology.spec.levels`
  (`corp.internal/fabric-block`, `corp.internal/rack-slice`, preserved `kubernetes.io/hostname` key),
  `t0` pre-admitted TAS `PodGroup` `TopologyAssignment`, `JobSet` TAS annotations
  (`podset-required-topology`, `podset-preferred-topology`), and explicit subdomain allowlist
  `*.public.example.com/*` (matching `tier1.public.example.com/hw-class` while hashing apex
  `public.example.com/internal-fleet`).
- `st101`: `nodeAffinity` numeric `Gt`/`Lt` validation on `hw.example.com/gpu-gen` and
  `hw.example.com/rack-power-kw` alongside confidential preferred `nodeAffinity`
  (`corp.internal/rack-zone`), testing both negative fail-fast scrape rejection (without allowlist)
  and positive allowlisted round-trip replay (`--scrape-allow-plain-labels`).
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
    fmt_ts as _common_fmt_ts,
    make_kwok_node as _common_make_kwok_node,
)

LABEL_ANON_BASE_TIME = datetime(2026, 9, 1, 0, 0, 0, tzinfo=timezone.utc)


def _fmt_ts(offset_sec: float) -> str:
    return _common_fmt_ts(LABEL_ANON_BASE_TIME, offset_sec)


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
    extra_taints: list[dict[str, Any]] | None = None,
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

    node = _common_make_kwok_node(
        name=name,
        uid=det_uid_fn(f"node:{name}"),
        labels=labels,
        cpu=cpu,
        mem_gi=mem_gi,
        accel_count=tpu,
        include_phase=True,
    )
    if extra_taints:
        spec = dict(node.get("spec") or {})
        taints = list(spec.get("taints") or [])
        taints.extend(extra_taints)
        spec["taints"] = taints
        node["spec"] = spec
    return node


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


def _build_st99_hnc_and_selector_key_hashing(
    det_uid_fn: Callable[[str], str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """st99: HNC exact-domain vs. subdomain allowlist + selector/taint/affinity/spread key hashing."""
    infra: list[dict[str, Any]] = [
        _infra_new({"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration"}),
    ]
    node_taints = [
        {"key": "corp.internal/dedicated-pool", "value": "alpha-reserved", "effect": "NoSchedule"},
        {"key": "corp.internal/rf-injected-taint", "value": "injected-val", "effect": "NoSchedule"},
    ]
    for i in range(8):
        infra.append(
            _infra_new(
                _make_kwok_node(
                    det_uid_fn,
                    i,
                    cpu=16,
                    mem_gi=64,
                    tpu=4,
                    extra_labels={
                        "topology.kubernetes.io/zone": "secret-zone-west",
                        "custom.k8s.io/cluster-tier": "tier-gold",
                        "corp.internal/pool-class": "tpu-alpha",
                        "corp.internal/spread-ring": f"ring-{i // 4}",
                    },
                    extra_taints=node_taints,
                )
            )
        )

    infra.extend(
        [
            _infra_new(
                _make_ns(
                    det_uid_fn,
                    "org-alpha-hnc",
                    {
                        "hnc.x-k8s.io/included-namespace": "true",
                        "org-alpha.tree.hnc.x-k8s.io/depth": "1",
                    },
                )
            ),
            _infra_new(
                _make_ns(
                    det_uid_fn,
                    "org-beta-hnc",
                    {
                        "hnc.x-k8s.io/included-namespace": "true",
                        "org-beta.tree.hnc.x-k8s.io/depth": "1",
                    },
                )
            ),
            _infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ResourceFlavor",
                    "metadata": {"name": "rf-hnc-tpu", "uid": det_uid_fn("rf:rf-hnc-tpu")},
                    "spec": {
                        "nodeLabels": {
                            "corp.internal/pool-class": "tpu-alpha",
                            "topology.kubernetes.io/zone": "secret-zone-west",
                            "custom.k8s.io/cluster-tier": "tier-gold",
                        },
                        "nodeTaints": [
                            {"key": "corp.internal/dedicated-pool", "value": "alpha-reserved", "effect": "NoSchedule"}
                        ],
                        "tolerations": [
                            {
                                "key": "corp.internal/rf-injected-taint",
                                "operator": "Equal",
                                "value": "injected-val",
                                "effect": "NoSchedule",
                            }
                        ],
                    },
                }
            ),
            _infra_new(_make_wpc(det_uid_fn, "prio-hnc-std", 500)),
        ]
    )

    for cq_name, sub_key in (
        ("cq-hnc-alpha", "org-alpha.tree.hnc.x-k8s.io/depth"),
        ("cq-hnc-beta", "org-beta.tree.hnc.x-k8s.io/depth"),
    ):
        infra.append(
            _infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ClusterQueue",
                    "metadata": {"name": cq_name, "uid": det_uid_fn(f"cq:{cq_name}")},
                    "spec": {
                        "namespaceSelector": {
                            "matchLabels": {
                                "hnc.x-k8s.io/included-namespace": "true",
                                sub_key: "1",
                            },
                            "matchExpressions": [
                                {"key": sub_key, "operator": "Exists"},
                            ],
                        },
                        "queueingStrategy": "StrictFIFO",
                        "preemption": {"withinClusterQueue": "Never"},
                        "resourceGroups": [
                            {
                                "coveredResources": ["cpu", "memory", "google.com/tpu"],
                                "flavors": [
                                    {
                                        "name": "rf-hnc-tpu",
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

    infra.append(_infra_new(_make_lq(det_uid_fn, "org-alpha-hnc", "lq-hnc-alpha", "cq-hnc-alpha")))
    infra.append(_infra_new(_make_lq(det_uid_fn, "org-beta-hnc", "lq-hnc-beta", "cq-hnc-beta")))

    workflows: list[dict[str, Any]] = []
    execs: list[dict[str, Any]] = []

    def _add_job(
        *,
        name: str,
        namespace: str,
        lq: str,
        cq: str,
        cohort_tag: str,
        arrival_sec: float,
        duration_sec: float,
    ) -> None:
        uid = det_uid_fn(f"st99:job:{namespace}/{name}")
        wl_name = f"job-{name}-{uid[:5]}"
        ts = _fmt_ts(arrival_sec)
        end_ts = _fmt_ts(arrival_sec + duration_sec)
        res = {"cpu": "16", "memory": "64Gi", "google.com/tpu": "4"}
        pod_labels = {
            "corp.internal/workload-group": "hnc-batch",
            "corp.internal/spread-rev": "rev-1",
            "corp.internal/cohort-tag": cohort_tag,
        }
        workflows.append(
            {
                "timestamp": ts,
                "eventType": "New",
                "workloadState": "NotAdmitted",
                "payload": {
                    "objectKind": "Job",
                    "name": name,
                    "namespace": namespace,
                    "creationTime": ts,
                    "localQueueName": lq,
                    "object": {
                        "apiVersion": "batch/v1",
                        "kind": "Job",
                        "metadata": {
                            "name": name,
                            "namespace": namespace,
                            "uid": uid,
                            "creationTimestamp": ts,
                            "labels": {
                                "kueue.x-k8s.io/queue-name": lq,
                                "kueue.x-k8s.io/priority-class": "prio-hnc-std",
                                **pod_labels,
                            },
                        },
                        "spec": {
                            "suspend": True,
                            "parallelism": 2,
                            "completions": 2,
                            "backoffLimit": 0,
                            "template": {
                                "metadata": {"labels": dict(pod_labels)},
                                "spec": {
                                    "restartPolicy": "Never",
                                    "nodeSelector": {"custom.k8s.io/cluster-tier": "tier-gold"},
                                    "tolerations": [
                                        dict(KWOK_TOLERATION),
                                        {
                                            "key": "corp.internal/dedicated-pool",
                                            "operator": "Equal",
                                            "value": "alpha-reserved",
                                            "effect": "NoSchedule",
                                        },
                                    ],
                                    "affinity": {
                                        "podAntiAffinity": {
                                            "preferredDuringSchedulingIgnoredDuringExecution": [
                                                {
                                                    "weight": 50,
                                                    "podAffinityTerm": {
                                                        "labelSelector": {
                                                            "matchLabels": {
                                                                "corp.internal/workload-group": "hnc-batch"
                                                            }
                                                        },
                                                        "topologyKey": "corp.internal/spread-ring",
                                                        "matchLabelKeys": ["corp.internal/spread-rev"],
                                                        "mismatchLabelKeys": ["corp.internal/cohort-tag"],
                                                    },
                                                }
                                            ]
                                        }
                                    },
                                    "topologySpreadConstraints": [
                                        {
                                            "maxSkew": 1,
                                            "topologyKey": "corp.internal/spread-ring",
                                            "whenUnsatisfiable": "ScheduleAnyway",
                                            "labelSelector": {
                                                "matchLabels": {
                                                    "corp.internal/workload-group": "hnc-batch"
                                                }
                                            },
                                            "matchLabelKeys": ["corp.internal/spread-rev"],
                                        }
                                    ],
                                    "containers": [
                                        {
                                            "name": "worker",
                                            "image": "registry.k8s.io/pause:3.10",
                                            "resources": {"requests": dict(res), "limits": dict(res)},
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
            "namespace": namespace,
            "ownerKind": "Job",
            "ownerName": name,
            "ownerAPIVersion": "batch/v1",
            "localQueueName": lq,
            "clusterQueueName": cq,
            "priority": 500,
            "priorityClassName": "prio-hnc-std",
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

    # 4 Jobs in org-alpha-hnc (8 TPU each; CQ nominal 16 TPU -> 2 waves: 0..14s and 14..26s).
    for i in range(4):
        _add_job(
            name=f"alpha-job-{i:02d}",
            namespace="org-alpha-hnc",
            lq="lq-hnc-alpha",
            cq="cq-hnc-alpha",
            cohort_tag="alpha-tag",
            arrival_sec=0.0 if i < 2 else 1.0 + 0.1 * (i - 2),
            duration_sec=14.0 if i < 2 else 12.0,
        )
    # 2 Jobs in org-beta-hnc (8 TPU each; CQ nominal 16 TPU -> both admit immediately at t=0.5s, 14s).
    for i in range(2):
        _add_job(
            name=f"beta-job-{i:02d}",
            namespace="org-beta-hnc",
            lq="lq-hnc-beta",
            cq="cq-hnc-beta",
            cohort_tag="beta-tag",
            arrival_sec=0.5 + 0.1 * i,
            duration_sec=14.0,
        )

    return infra, workflows, execs


def _build_st100_tas_topology_and_subdomain_allowlist(
    det_uid_fn: Callable[[str], str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """st100: Custom TAS Topology levels + t0 PodGroup TopologyAssignment + subdomain wildcard allowlist."""
    infra: list[dict[str, Any]] = [
        _infra_new({"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration"}),
    ]
    for i in range(8):
        infra.append(
            _infra_new(
                _make_kwok_node(
                    det_uid_fn,
                    i,
                    cpu=16,
                    mem_gi=64,
                    tpu=4,
                    extra_labels={
                        "corp.internal/fabric-block": f"blk-{i // 4}",
                        "corp.internal/rack-slice": f"rack-{i // 2}",
                        "tier1.public.example.com/hw-class": "tpu-v7x",
                        "public.example.com/internal-fleet": "secret-fleet-9",
                    },
                )
            )
        )

    infra.extend(
        [
            _infra_new(_make_ns(det_uid_fn, "ns-corp-tas", {"corp.internal/tenant": "vision-fabric"})),
            _infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "Topology",
                    "metadata": {"name": "topo-corp-fabric", "uid": det_uid_fn("topo:topo-corp-fabric")},
                    "spec": {
                        "levels": [
                            {"nodeLabel": "corp.internal/fabric-block"},
                            {"nodeLabel": "corp.internal/rack-slice"},
                            {"nodeLabel": "kubernetes.io/hostname"},
                        ]
                    },
                }
            ),
            _infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ResourceFlavor",
                    "metadata": {"name": "rf-corp-tas", "uid": det_uid_fn("rf:rf-corp-tas")},
                    "spec": {
                        "topologyName": "topo-corp-fabric",
                        "nodeLabels": {
                            "tier1.public.example.com/hw-class": "tpu-v7x",
                            "public.example.com/internal-fleet": "secret-fleet-9",
                        },
                    },
                }
            ),
            _infra_new(_make_wpc(det_uid_fn, "prio-tas-std", 500)),
            _infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ClusterQueue",
                    "metadata": {"name": "cq-corp-tas", "uid": det_uid_fn("cq:cq-corp-tas")},
                    "spec": {
                        "namespaceSelector": {},
                        "queueingStrategy": "StrictFIFO",
                        "preemption": {"withinClusterQueue": "Never"},
                        "resourceGroups": [
                            {
                                "coveredResources": ["cpu", "memory", "google.com/tpu"],
                                "flavors": [
                                    {
                                        "name": "rf-corp-tas",
                                        "resources": [
                                            {"name": "cpu", "nominalQuota": "128"},
                                            {"name": "memory", "nominalQuota": "512Gi"},
                                            {"name": "google.com/tpu", "nominalQuota": "32"},
                                        ],
                                    }
                                ],
                            }
                        ],
                    },
                }
            ),
            _infra_new(_make_lq(det_uid_fn, "ns-corp-tas", "lq-corp-tas", "cq-corp-tas")),
        ]
    )

    # Pre-admitted t0 TAS PodGroup occupying rack-0 (kwok-node-0 and kwok-node-1) for 14s.
    t0_pg_name = "pg-t0-fabric-0"
    t0_wl_name = f"pod-{t0_pg_name}-t0wl"
    t0_admit_ts = _fmt_ts(-4.0)
    t0_end_ts = _fmt_ts(14.0)
    t0_res = {"cpu": "16", "memory": "64Gi", "google.com/tpu": "4"}
    for p_idx in range(2):
        infra.append(
            _infra_new(
                {
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "name": f"{t0_pg_name}-{p_idx}",
                    "namespace": "ns-corp-tas",
                    "placement": f"kwok-node-{p_idx}",
                    "schedulingTime": t0_admit_ts,
                    "firstNoticeTime": _fmt_ts(0.0),
                    "resourceRequest": dict(t0_res),
                    "workloadName": t0_wl_name,
                    "ownerKind": "PodGroup",
                    "ownerName": t0_pg_name,
                    "podSetName": "main",
                    "isTAS": True,
                }
            )
        )

    workflows: list[dict[str, Any]] = []
    execs: list[dict[str, Any]] = [
        {
            "timestamp": _fmt_ts(0.0),
            "eventType": "Admitted",
            "workloadState": "Admitted",
            "payload": {
                "workloadName": t0_wl_name,
                "namespace": "ns-corp-tas",
                "ownerKind": "PodGroup",
                "ownerName": t0_pg_name,
                "ownerAPIVersion": "v1",
                "localQueueName": "lq-corp-tas",
                "clusterQueueName": "cq-corp-tas",
                "priority": 500,
                "priorityClassName": "prio-tas-std",
                "creationTime": t0_admit_ts,
                "admittedTime": t0_admit_ts,
                "preempted": False,
                "reason": "Admitted",
                "podSetAssignments": [
                    {
                        "name": "main",
                        "flavors": {
                            "cpu": "rf-corp-tas",
                            "memory": "rf-corp-tas",
                            "google.com/tpu": "rf-corp-tas",
                        },
                        "count": 2,
                        "topologyAssignment": {
                            "levels": ["kubernetes.io/hostname"],
                            "slices": [
                                {
                                    "domainCount": 2,
                                    "valuesPerLevel": [
                                        {"individual": {"roots": ["kwok-node-0", "kwok-node-1"]}}
                                    ],
                                    "podCounts": {"universal": 1},
                                }
                            ],
                        },
                    }
                ],
            },
        },
        {
            "timestamp": t0_end_ts,
            "eventType": "FullExecution",
            "workloadState": "Admitted",
            "payload": {
                "executionType": "Full",
                "workloadName": t0_wl_name,
                "namespace": "ns-corp-tas",
                "ownerKind": "PodGroup",
                "ownerName": t0_pg_name,
                "ownerAPIVersion": "v1",
                "localQueueName": "lq-corp-tas",
                "clusterQueueName": "cq-corp-tas",
                "priority": 500,
                "priorityClassName": "prio-tas-std",
                "creationTime": t0_admit_ts,
                "admittedTime": t0_admit_ts,
                "endTime": t0_end_ts,
                "executionDurationSeconds": 18.0,
                "executionDuration": "18s",
                "preempted": False,
                "reason": "Succeeded",
            },
        },
    ]

    def _add_tas_jobset(
        *,
        name: str,
        rj_name: str,
        topo_annot_key: str,
        topo_level_key: str,
        arrival_sec: float,
        duration_sec: float,
    ) -> None:
        uid = det_uid_fn(f"st100:jobset:ns-corp-tas/{name}")
        wl_name = f"jobset-{name}-{uid[:5]}"
        ts = _fmt_ts(arrival_sec)
        end_ts = _fmt_ts(arrival_sec + duration_sec)
        res = {"cpu": "16", "memory": "64Gi", "google.com/tpu": "4"}
        workflows.append(
            {
                "timestamp": ts,
                "eventType": "New",
                "workloadState": "NotAdmitted",
                "payload": {
                    "objectKind": "JobSet",
                    "name": name,
                    "namespace": "ns-corp-tas",
                    "creationTime": ts,
                    "localQueueName": "lq-corp-tas",
                    "object": {
                        "apiVersion": "jobset.x-k8s.io/v1alpha2",
                        "kind": "JobSet",
                        "metadata": {
                            "name": name,
                            "namespace": "ns-corp-tas",
                            "uid": uid,
                            "creationTimestamp": ts,
                            "labels": {
                                "kueue.x-k8s.io/queue-name": "lq-corp-tas",
                                "kueue.x-k8s.io/priority-class": "prio-tas-std",
                                "corp.internal/workload-family": "fabric-train",
                            },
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
                                            "parallelism": 2,
                                            "completions": 2,
                                            "backoffLimit": 0,
                                            "template": {
                                                "metadata": {
                                                    "annotations": {topo_annot_key: topo_level_key},
                                                    "labels": {"corp.internal/workload-family": "fabric-train"},
                                                },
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
            "namespace": "ns-corp-tas",
            "ownerKind": "JobSet",
            "ownerName": name,
            "ownerAPIVersion": "jobset.x-k8s.io/v1alpha2",
            "localQueueName": "lq-corp-tas",
            "clusterQueueName": "cq-corp-tas",
            "priority": 500,
            "priorityClassName": "prio-tas-std",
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

    # 3 rack-required JobSets fill rack-1, rack-2, rack-3 immediately at t=1.0..1.4s.
    for i in range(3):
        _add_tas_jobset(
            name=f"js-rack-{i:02d}",
            rj_name="rj-rack-worker",
            topo_annot_key="kueue.x-k8s.io/podset-required-topology",
            topo_level_key="corp.internal/rack-slice",
            arrival_sec=1.0 + 0.2 * i,
            duration_sec=12.0,
        )
    # 4th rack-required JobSet waits until pg-t0-fabric-0 releases rack-0 (or rack-1 frees at t=13s).
    _add_tas_jobset(
        name="js-rack-03",
        rj_name="rj-rack-worker",
        topo_annot_key="kueue.x-k8s.io/podset-required-topology",
        topo_level_key="corp.internal/rack-slice",
        arrival_sec=2.0,
        duration_sec=12.0,
    )
    # 5th JobSet uses preferred-topology on corp.internal/fabric-block after racks clear at t=15s.
    _add_tas_jobset(
        name="js-block-pref",
        rj_name="rj-block-worker",
        topo_annot_key="kueue.x-k8s.io/podset-preferred-topology",
        topo_level_key="corp.internal/fabric-block",
        arrival_sec=15.0,
        duration_sec=10.0,
    )

    return infra, workflows, execs


def _build_st101_node_affinity_gt_lt(
    det_uid_fn: Callable[[str], str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """st101: nodeAffinity Gt/Lt validation (fail-fast without allowlist, round-trip with allowlist)."""
    infra: list[dict[str, Any]] = [
        _infra_new({"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration"}),
    ]
    for i in range(8):
        is_gen8 = i < 4
        infra.append(
            _infra_new(
                _make_kwok_node(
                    det_uid_fn,
                    i,
                    cpu=16,
                    mem_gi=64,
                    tpu=4,
                    extra_labels={
                        "corp.internal/fleet-id": "fleet-gtlt",
                        "corp.internal/rack-zone": "secret-rack-a" if is_gen8 else "secret-rack-b",
                        "hw.example.com/gpu-gen": "8" if is_gen8 else "6",
                        "hw.example.com/rack-power-kw": "90" if is_gen8 else "150",
                    },
                )
            )
        )

    infra.extend(
        [
            _infra_new(_make_ns(det_uid_fn, "ns-hw-gtlt", {"corp.internal/org": "hw-validation"})),
            _infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ResourceFlavor",
                    "metadata": {"name": "rf-hw-pool", "uid": det_uid_fn("rf:rf-hw-pool")},
                    "spec": {
                        "nodeLabels": {"corp.internal/fleet-id": "fleet-gtlt"},
                    },
                }
            ),
            _infra_new(_make_wpc(det_uid_fn, "prio-hw-std", 500)),
            _infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ClusterQueue",
                    "metadata": {"name": "cq-hw-gtlt", "uid": det_uid_fn("cq:cq-hw-gtlt")},
                    "spec": {
                        "namespaceSelector": {},
                        "queueingStrategy": "BestEffortFIFO",
                        "preemption": {"withinClusterQueue": "Never"},
                        "resourceGroups": [
                            {
                                "coveredResources": ["cpu", "memory", "google.com/tpu"],
                                "flavors": [
                                    {
                                        "name": "rf-hw-pool",
                                        "resources": [
                                            {"name": "cpu", "nominalQuota": "128"},
                                            {"name": "memory", "nominalQuota": "512Gi"},
                                            {"name": "google.com/tpu", "nominalQuota": "32"},
                                        ],
                                    }
                                ],
                            }
                        ],
                    },
                }
            ),
            _infra_new(_make_lq(det_uid_fn, "ns-hw-gtlt", "lq-hw-gtlt", "cq-hw-gtlt")),
        ]
    )

    workflows: list[dict[str, Any]] = []
    execs: list[dict[str, Any]] = []

    def _add_affinity_job(
        *,
        name: str,
        match_expressions: list[dict[str, Any]],
        preferred_rack_zone: str,
        arrival_sec: float,
        duration_sec: float,
    ) -> None:
        uid = det_uid_fn(f"st101:job:ns-hw-gtlt/{name}")
        wl_name = f"job-{name}-{uid[:5]}"
        ts = _fmt_ts(arrival_sec)
        end_ts = _fmt_ts(arrival_sec + duration_sec)
        res = {"cpu": "16", "memory": "64Gi", "google.com/tpu": "4"}
        workflows.append(
            {
                "timestamp": ts,
                "eventType": "New",
                "workloadState": "NotAdmitted",
                "payload": {
                    "objectKind": "Job",
                    "name": name,
                    "namespace": "ns-hw-gtlt",
                    "creationTime": ts,
                    "localQueueName": "lq-hw-gtlt",
                    "object": {
                        "apiVersion": "batch/v1",
                        "kind": "Job",
                        "metadata": {
                            "name": name,
                            "namespace": "ns-hw-gtlt",
                            "uid": uid,
                            "creationTimestamp": ts,
                            "labels": {
                                "kueue.x-k8s.io/queue-name": "lq-hw-gtlt",
                                "kueue.x-k8s.io/priority-class": "prio-hw-std",
                                "corp.internal/workload-class": "gtlt-probe",
                            },
                        },
                        "spec": {
                            "suspend": True,
                            "parallelism": 1,
                            "completions": 1,
                            "backoffLimit": 0,
                            "template": {
                                "metadata": {"labels": {"corp.internal/workload-class": "gtlt-probe"}},
                                "spec": {
                                    "restartPolicy": "Never",
                                    "tolerations": [dict(KWOK_TOLERATION)],
                                    "affinity": {
                                        "nodeAffinity": {
                                            "requiredDuringSchedulingIgnoredDuringExecution": {
                                                "nodeSelectorTerms": [{"matchExpressions": match_expressions}]
                                            },
                                            "preferredDuringSchedulingIgnoredDuringExecution": [
                                                {
                                                    "weight": 80,
                                                    "preference": {
                                                        "matchExpressions": [
                                                            {
                                                                "key": "corp.internal/rack-zone",
                                                                "operator": "In",
                                                                "values": [preferred_rack_zone],
                                                            }
                                                        ]
                                                    },
                                                }
                                            ],
                                        }
                                    },
                                    "containers": [
                                        {
                                            "name": "probe",
                                            "image": "registry.k8s.io/pause:3.10",
                                            "resources": {"requests": dict(res), "limits": dict(res)},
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
            "namespace": "ns-hw-gtlt",
            "ownerKind": "Job",
            "ownerName": name,
            "ownerAPIVersion": "batch/v1",
            "localQueueName": "lq-hw-gtlt",
            "clusterQueueName": "cq-hw-gtlt",
            "priority": 500,
            "priorityClassName": "prio-hw-std",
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

    # 4 Jobs requiring gpu-gen > 7 AND rack-power-kw < 120 (nodes 0..3).
    for i in range(4):
        _add_affinity_job(
            name=f"job-gen8-{i:02d}",
            match_expressions=[
                {"key": "hw.example.com/gpu-gen", "operator": "Gt", "values": ["7"]},
                {"key": "hw.example.com/rack-power-kw", "operator": "Lt", "values": ["120"]},
            ],
            preferred_rack_zone="secret-rack-a",
            arrival_sec=0.1 * i,
            duration_sec=14.0,
        )
    # 2 Jobs requiring gpu-gen < 7 (nodes 4..7).
    for i in range(2):
        _add_affinity_job(
            name=f"job-gen6-{i:02d}",
            match_expressions=[
                {"key": "hw.example.com/gpu-gen", "operator": "Lt", "values": ["7"]},
            ],
            preferred_rack_zone="secret-rack-b",
            arrival_sec=0.5 + 0.1 * i,
            duration_sec=14.0,
        )
    # 2 Wave-2 Jobs requiring gpu-gen > 7 after Wave 1 finishes at t=14s.
    for i in range(2):
        _add_affinity_job(
            name=f"job-gen8-w2-{i:02d}",
            match_expressions=[
                {"key": "hw.example.com/gpu-gen", "operator": "Gt", "values": ["7"]},
            ],
            preferred_rack_zone="secret-rack-a",
            arrival_sec=15.0 + 0.2 * i,
            duration_sec=12.0,
        )

    return infra, workflows, execs


_ST99_ROUND_TRIP_MD = """### Round-Trip `--scrape-hash-label-keys` & Exact-Domain `--scrape-allow-plain-labels` Verification Protocol

Run Chamber A with `--scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels "hnc.x-k8s.io/*" --scrape-dictionary-file`, verify that `hnc.x-k8s.io/included-namespace` stays plain while `<ns>.tree.hnc.x-k8s.io/depth`, `topology.kubernetes.io/zone`, `custom.k8s.io/cluster-tier`, and all `corp.internal/*` label keys and values are anonymized consistently to `k-<32-hex>` / `h-<32-hex>`, then replay in a separate fresh Chamber B (`--port 16599`):

```bash
# 1. Run Original Chamber A and scrape with allowlist + label-key hashing:
rm -rf /tmp/st99-anon /tmp/st99-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing \\
  --namespace kueue-optimizer-chamber-st99 \\
  --port 16499 \\
  --scrape-output-dir /tmp/st99-anon \\
  --scrape-full-anonymization \\
  --scrape-hash-label-keys \\
  --scrape-allow-plain-labels "hnc.x-k8s.io/*" \\
  --scrape-dictionary-file /tmp/st99-dict.txt | tee /tmp/st99-orig.log

# 2. Verify zero leaks, exact-domain HNC allowlist, consistent k-<32hex> keys & mode 0600 dictionary:
python3 - <<'PY'
import json
from pathlib import Path

dict_path = Path("/tmp/st99-dict.txt")
assert oct(dict_path.stat().st_mode & 0o777) == "0o600"
infra_txt = Path("/tmp/st99-anon/infra.json").read_text(encoding="utf-8")
wf_txt = Path("/tmp/st99-anon/workflows.json").read_text(encoding="utf-8")
exec_txt = Path("/tmp/st99-anon/execution-time.json").read_text(encoding="utf-8")
all_txt = "\\n".join((infra_txt, wf_txt, exec_txt))

leaked = [
    "org-alpha.tree.hnc.x-k8s.io/depth", "org-beta.tree.hnc.x-k8s.io/depth",
    "topology.kubernetes.io/zone", "secret-zone-west",
    "custom.k8s.io/cluster-tier", "tier-gold",
    "corp.internal/pool-class", "tpu-alpha",
    "corp.internal/spread-ring", "ring-0",
    "corp.internal/dedicated-pool", "alpha-reserved",
    "corp.internal/rf-injected-taint", "injected-val",
    "corp.internal/workload-group", "hnc-batch",
    "corp.internal/spread-rev", "rev-1",
    "corp.internal/cohort-tag", "alpha-tag", "beta-tag",
]
found = [t for t in leaked if t in all_txt]
assert not found, f"Plaintext key/value leak(s) found: {found}"
assert '"hnc.x-k8s.io/included-namespace":"true"' in infra_txt, "Allowlisted exact-domain HNC label must stay plain"

dict_map = dict(line.split(" ", 1) for line in dict_path.read_text(encoding="utf-8").splitlines() if " " in line)
inv = {v: k for k, v in dict_map.items()}
for key in (
    "org-alpha.tree.hnc.x-k8s.io/depth",
    "topology.kubernetes.io/zone",
    "custom.k8s.io/cluster-tier",
    "corp.internal/spread-ring",
    "corp.internal/spread-rev",
    "corp.internal/dedicated-pool",
    "corp.internal/workload-group",
):
    assert key in inv and inv[key].startswith("k-"), f"Missing k-<32hex> dictionary entry for {key}"
print(f"OK: 0 leaks; HNC exact-domain preserved; {sum(1 for k in dict_map if k.startswith('k-'))} hashed keys verified.")
PY

# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/st99-anon --dry-run
python3 deploy/scripts/testrunner.py /tmp/st99-anon \\
  --namespace kueue-optimizer-chamber-st99-anon \\
  --port 16599 | tee /tmp/st99-anon.log

# 4. Verify zero leftover chambers:
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```"""


_ST100_ROUND_TRIP_MD = """### Round-Trip `--scrape-hash-label-keys` TAS `Topology` & Explicit Subdomain Allowlist Verification Protocol

Run Chamber A with `--no-skip-initial-offset --scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels "*.public.example.com/*" --scrape-dictionary-file`, verify that `tier1.public.example.com/hw-class` stays plain while apex `public.example.com/internal-fleet`, `corp.internal/fabric-block`, and `corp.internal/rack-slice` are hashed consistently across `Node`, `Topology`, `t0` `PodGroup` `TopologyAssignment`, and `JobSet` TAS annotations (while `kubernetes.io/hostname` stays plain as the lowest `Topology` level key), then replay in a separate fresh Chamber B (`--port 16600`):

```bash
# 1. Run Original Chamber A and scrape with subdomain allowlist + label-key hashing:
rm -rf /tmp/st100-anon /tmp/st100-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations \\
  --no-skip-initial-offset \\
  --namespace kueue-optimizer-chamber-st100 \\
  --port 16500 \\
  --scrape-output-dir /tmp/st100-anon \\
  --scrape-full-anonymization \\
  --scrape-hash-label-keys \\
  --scrape-allow-plain-labels "*.public.example.com/*" \\
  --scrape-dictionary-file /tmp/st100-dict.txt | tee /tmp/st100-orig.log

# 2. Verify zero leaks, subdomain vs apex allowlist, Topology & TAS annotation key consistency:
python3 - <<'PY'
import json
from pathlib import Path

dict_path = Path("/tmp/st100-dict.txt")
assert oct(dict_path.stat().st_mode & 0o777) == "0o600"
infra_txt = Path("/tmp/st100-anon/infra.json").read_text(encoding="utf-8")
wf_txt = Path("/tmp/st100-anon/workflows.json").read_text(encoding="utf-8")
exec_txt = Path("/tmp/st100-anon/execution-time.json").read_text(encoding="utf-8")
all_txt = "\\n".join((infra_txt, wf_txt, exec_txt))

leaked = [
    "corp.internal/fabric-block", "corp.internal/rack-slice",
    "public.example.com/internal-fleet", "secret-fleet-9",
    "blk-0", "blk-1", "rack-0", "rack-1", "rack-2", "rack-3",
    "topo-corp-fabric", "rf-corp-tas", "cq-corp-tas", "ns-corp-tas",
]
found = [t for t in leaked if t in all_txt]
assert not found, f"Plaintext leak(s) found: {found}"
assert '"tier1.public.example.com/hw-class":"tpu-v7x"' in infra_txt, "Subdomain allowlist label must stay plain"

dict_map = dict(line.split(" ", 1) for line in dict_path.read_text(encoding="utf-8").splitlines() if " " in line)
inv = {v: k for k, v in dict_map.items()}
k_fabric = inv["corp.internal/fabric-block"]
k_rack = inv["corp.internal/rack-slice"]
assert k_fabric.startswith("k-") and k_rack.startswith("k-")

infra_recs = [json.loads(ln) for ln in infra_txt.splitlines() if ln.strip()]
topos = [r["payload"] for r in infra_recs if r.get("eventType") == "New" and r.get("payload", {}).get("kind") == "Topology"]
assert len(topos) == 1
assert [lv["nodeLabel"] for lv in topos[0]["spec"]["levels"]] == [k_fabric, k_rack, "kubernetes.io/hostname"]
assert f'"kueue.x-k8s.io/podset-required-topology":"{k_rack}"' in wf_txt
assert f'"kueue.x-k8s.io/podset-preferred-topology":"{k_fabric}"' in wf_txt
print(f"OK: 0 leaks; TAS Topology ({k_fabric}, {k_rack}, kubernetes.io/hostname) & subdomain allowlist verified.")
PY

# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/st100-anon --no-skip-initial-offset --dry-run
python3 deploy/scripts/testrunner.py /tmp/st100-anon \\
  --no-skip-initial-offset \\
  --namespace kueue-optimizer-chamber-st100-anon \\
  --port 16600 | tee /tmp/st100-anon.log

# 4. Verify zero leftover chambers:
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```"""


_ST101_ROUND_TRIP_MD = """### Negative (`Gt`/`Lt` Fail-Fast) & Positive Allowlisted Round-Trip Verification Protocol

First verify that scraping `st101` in allowlist mode **without** allowlisting `hw.example.com/gpu-gen` / `hw.example.com/rack-power-kw` fails loudly because `nodeAffinity` uses `Gt`/`Lt`. Then run Chamber A with `--scrape-allow-plain-labels "hw.example.com/gpu-gen,hw.example.com/rack-power-kw"`, verify numeric labels stay plain while `corp.internal/*` keys/values are anonymized, and replay in a separate fresh Chamber B (`--port 16601`):

```bash
# 1. Negative check: omit Gt/Lt keys from --scrape-allow-plain-labels -> MUST exit non-zero:
rm -rf /tmp/st101-neg
if python3 deploy/scripts/testrunner.py testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation \\
  --namespace kueue-optimizer-chamber-st101-neg \\
  --port 16502 \\
  --scrape-output-dir /tmp/st101-neg \\
  --scrape-full-anonymization \\
  --scrape-hash-label-keys > /tmp/st101-neg.log 2>&1; then
  echo "ERROR: expected scrape to fail on non-allowlisted nodeAffinity Gt/Lt!" >&2
  exit 1
fi
grep -E "nodeAffinity uses (Gt|Lt) operator on non-allowlisted label key" /tmp/st101-neg/scraper.log

# 2. Positive check: allowlist the numeric Gt/Lt keys and scrape cleanly:
rm -rf /tmp/st101-anon /tmp/st101-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation \\
  --namespace kueue-optimizer-chamber-st101 \\
  --port 16501 \\
  --scrape-output-dir /tmp/st101-anon \\
  --scrape-full-anonymization \\
  --scrape-hash-label-keys \\
  --scrape-allow-plain-labels "hw.example.com/gpu-gen,hw.example.com/rack-power-kw" \\
  --scrape-dictionary-file /tmp/st101-dict.txt | tee /tmp/st101-orig.log

# 3. Verify plain Gt/Lt numeric keys/values + anonymized corp.internal/* keys/values + 0600 dictionary:
python3 - <<'PY'
from pathlib import Path
dict_path = Path("/tmp/st101-dict.txt")
assert oct(dict_path.stat().st_mode & 0o777) == "0o600"
infra_txt = Path("/tmp/st101-anon/infra.json").read_text(encoding="utf-8")
wf_txt = Path("/tmp/st101-anon/workflows.json").read_text(encoding="utf-8")
exec_txt = Path("/tmp/st101-anon/execution-time.json").read_text(encoding="utf-8")
all_txt = "\\n".join((infra_txt, wf_txt, exec_txt))

leaked = ["corp.internal/fleet-id", "fleet-gtlt", "corp.internal/rack-zone", "secret-rack-a", "secret-rack-b", "corp.internal/workload-class", "gtlt-probe"]
found = [t for t in leaked if t in all_txt]
assert not found, f"Plaintext leak(s) found: {found}"
assert '"hw.example.com/gpu-gen":"8"' in infra_txt and '"hw.example.com/rack-power-kw":"90"' in infra_txt
assert '"operator":"Gt","values":["7"]' in wf_txt and '"operator":"Lt","values":["120"]' in wf_txt
print("OK: Gt/Lt numeric keys/values preserved; all confidential corp.internal/* keys/values hashed.")
PY

# 4. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/st101-anon --dry-run
python3 deploy/scripts/testrunner.py /tmp/st101-anon \\
  --namespace kueue-optimizer-chamber-st101-anon \\
  --port 16601 | tee /tmp/st101-anon.log

# 5. Verify zero leftover chambers:
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```"""


def build_label_anonymization_3_scenarios(
    *,
    scenario_spec_cls: type[Any],
    det_uid_fn: Callable[[str], str],
) -> list[Any]:
    """Build Category 21 (`st99`–`st101`) label allowlist & label-key anonymization scenarios."""
    cat = "21. Enhanced Label Allowlist & Key Anonymization (--hash-all-labels / --hash-label-keys)"

    inf99, wf99, ex99 = _build_st99_hnc_and_selector_key_hashing(det_uid_fn)
    inf100, wf100, ex100 = _build_st100_tas_topology_and_subdomain_allowlist(det_uid_fn)
    inf101, wf101, ex101 = _build_st101_node_affinity_gt_lt(det_uid_fn)

    return [
        scenario_spec_cls(
            scenario_id="st99",
            slug="label-allowlist-hnc-and-selector-key-hashing",
            category=cat,
            title="Label Allowlist & Key Hashing: HNC Exact Domain vs. Subdomains, Taints, Selectors & Spread",
            feature_focus="End-to-end `--hash-all-labels` + `--allow-plain-labels` (exact domain `hnc.x-k8s.io/*` vs. subdomain `<ns>.tree.hnc.x-k8s.io/depth`) + `--hash-label-keys` consistency across `Node`, `Namespace`, `ClusterQueue.spec.namespaceSelector`, `ResourceFlavor` (`nodeLabels`/`nodeTaints`/`tolerations`), `nodeSelector`, `podAntiAffinity` (`topologyKey`/`matchLabelKeys`/`mismatchLabelKeys`), and `topologySpreadConstraints`",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing",
            setup_summary="`8` KWOK TPU nodes (`kwok-node-0..7`, `4` TPU / `16` CPU / `64Gi`) carrying `topology.kubernetes.io/zone=secret-zone-west`, `custom.k8s.io/cluster-tier=tier-gold`, `corp.internal/pool-class=tpu-alpha`, `corp.internal/spread-ring=ring-0|1`, and two custom `NoSchedule` taints (`corp.internal/dedicated-pool=alpha-reserved`, `corp.internal/rf-injected-taint=injected-val`). `rf-hnc-tpu` sets `nodeLabels`, `nodeTaints`, and `tolerations`. Two HNC-style namespaces (`org-alpha-hnc`, `org-beta-hnc`) carry exact-domain `hnc.x-k8s.io/included-namespace=true` and subdomain `<ns>.tree.hnc.x-k8s.io/depth=1`, selected by `cq-hnc-alpha` and `cq-hnc-beta` (`16` TPU each, `StrictFIFO`). `4` `Job`s in `org-alpha-hnc` (`2×4` TPU each, `2` waves) and `2` `Job`s in `org-beta-hnc` (`2×4` TPU each) use `nodeSelector`, `tolerations`, `podAntiAffinity` (`topologyKey`, `matchLabelKeys`, `mismatchLabelKeys`), and `topologySpreadConstraints` (`topologyKey`, `matchLabelKeys`).",
            expected_behavior="Wave 1 (`alpha-job-00..01` + `beta-job-00..01`) fills `32/32` TPUs (`0s..14s`); `alpha-job-02..03` queue on `cq-hnc-alpha` and admit at `t=14s` (`wait ~13s`). Scraping with `--scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels 'hnc.x-k8s.io/*'` keeps `hnc.x-k8s.io/included-namespace=true` plain while hashing `<ns>.tree.hnc.x-k8s.io/depth`, `topology.kubernetes.io/zone`, `custom.k8s.io/cluster-tier`, and all `corp.internal/*` keys (`k-<32-hex>`) and values (`h-<32-hex>`) consistently across every object, replaying identically in Chamber B.",
            expected_metrics=[
                "`Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=6`; `KWOK Pods Status: succeeded=12, failed=0` in both Chamber A and Chamber B.",
                "`Section 5.1`: `cq-hnc-alpha` runs `100%` (`16/16` TPUs) across both waves (`0s..26s`); `cq-hnc-beta` runs `100%` (`16/16` TPUs) during `0.5s..14.5s`.",
                "`Section 5.2`: Wave 1 (`4` jobs) admits immediately (`< 2.0s`); `alpha-job-02..03` wait `~12s–14s` for Wave 1 completion.",
                "`Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).",
                "`Section 5.4`: `Qualifying Workloads: 6 (completed: 6, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~65%–75%`, matching across Chamber A and Chamber B.",
            ],
            must_not_happen=[
                "Subdomain HNC key `org-alpha.tree.hnc.x-k8s.io/depth` or `org-beta.tree.hnc.x-k8s.io/depth` left plaintext by `--allow-plain-labels 'hnc.x-k8s.io/*'`.",
                "Any `kubernetes.io/*` (`topology.kubernetes.io/zone`), `k8s.io/*` (`custom.k8s.io/cluster-tier`), or `corp.internal/*` key/value leaking in plaintext under allowlist + key hashing.",
                "Chamber B jobs stuck `Pending`/`Inadmissible` due to mismatched `k-<32-hex>` keys on `namespaceSelector`, `ResourceFlavor` (`nodeLabels`/`nodeTaints`/`tolerations`), `nodeSelector`, `podAntiAffinity`, or `topologySpreadConstraints`.",
            ],
            sec51_target="cq-hnc-alpha ~85%–100% (2 waves); cq-hnc-beta ~45%–55%",
            sec52_target="Wave 1 < 2s; alpha Wave 2 ~12s–14s (6 admissions)",
            sec53_target="0 evictions",
            sec54_target="~65%–75% (6 completed, 0 excluded)",
            infra_events=inf99,
            workflow_events=wf99,
            exec_events=ex99,
            extra_agents_section=_ST99_ROUND_TRIP_MD,
        ),
        scenario_spec_cls(
            scenario_id="st100",
            slug="label-key-hashing-tas-topology-and-annotations",
            category=cat,
            title="Label Key Hashing: Custom TAS `Topology`, `t0` `PodGroup` & Subdomain Allowlist",
            feature_focus="End-to-end `--hash-label-keys` consistency across custom TAS `Topology.spec.levels`, `t0` `PodGroup` `TopologyAssignment`, `JobSet` TAS annotations (`podset-required-topology`, `podset-preferred-topology`), preserved `kubernetes.io/hostname` lowest-level key, and explicit subdomain wildcard `--allow-plain-labels '*.public.example.com/*'` vs. apex `public.example.com/*`",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations --no-skip-initial-offset",
            setup_summary="`8` KWOK TPU nodes (`kwok-node-0..7`, `4` TPU / `16` CPU / `64Gi`) organized into custom 3-level `Topology` `topo-corp-fabric` (`corp.internal/fabric-block`, `corp.internal/rack-slice`, `kubernetes.io/hostname`), plus allowlisted subdomain label `tier1.public.example.com/hw-class=tpu-v7x` and non-allowlisted apex label `public.example.com/internal-fleet=secret-fleet-9`. `rf-corp-tas` binds `topo-corp-fabric` and both `nodeLabels` to `cq-corp-tas` (`32` TPU, `StrictFIFO`). At `t0`: pre-admitted TAS `PodGroup` `pg-t0-fabric-0` occupies `rack-0` (`kwok-node-0..1`, `14s`). Arrivals: `js-rack-00..02` (`t=1.0s..1.4s`, `2×4` TPU, `12s`, `podset-required-topology: corp.internal/rack-slice`), `js-rack-03` (`t=2.0s`, `2×4` TPU, `12s`, `podset-required-topology: corp.internal/rack-slice`), and `js-block-pref` (`t=15.0s`, `2×4` TPU, `10s`, `podset-preferred-topology: corp.internal/fabric-block`).",
            expected_behavior="`pg-t0-fabric-0` holds `rack-0` until `t=14s`; `js-rack-00..02` fill `rack-1..3` immediately (`< 2s`), forcing `js-rack-03` to wait `~11s–13s` until a rack frees; `js-block-pref` admits immediately at `t=15s`. Under `--scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels '*.public.example.com/*'`, `tier1.public.example.com/hw-class=tpu-v7x` stays plain while apex `public.example.com/internal-fleet` and both custom TAS level keys (`corp.internal/fabric-block`, `corp.internal/rack-slice`) are hashed identically to `k-<32-hex>` across `Node`, `Topology`, `TopologyAssignment`, and `JobSet` annotations (keeping `kubernetes.io/hostname` as the plain lowest-level key with hashed hostname values).",
            expected_metrics=[
                "`t0 Bootstrapping Outline`: `Initial Kueue Workloads: 1 PodGroup(s) (2 pod(s))` in both Chamber A and Chamber B.",
                "`Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=6` (`1` `t0` `PodGroup` + `5` TAS `JobSet`s); `KWOK Pods Status: succeeded=12, failed=0`.",
                "`Section 5.1`: `cq-corp-tas` saturates `32/32` TPUs (`100%`) during `1.4s..13s`, drops to `16/32` during `15s..25s`, and returns to `0` at completion.",
                "`Section 5.2`: `js-rack-00..02` & `js-block-pref` admit in `< 2.0s`; `js-rack-03` waits `~11s–13s`.",
                "`Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).",
                "`Section 5.4`: `Qualifying Workloads: 6 (completed: 6, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~58%–70%` across both chambers.",
            ],
            must_not_happen=[
                "Apex domain label `public.example.com/internal-fleet` accidentally matched by `--allow-plain-labels '*.public.example.com/*'`.",
                "Any plaintext leak of `corp.internal/fabric-block`, `corp.internal/rack-slice`, `blk-0`, `rack-0`, or `secret-fleet-9`.",
                "`Topology.spec.levels[-1]` hashing `kubernetes.io/hostname` (breaking Kueue `Topology` CRD CEL validation) or diverging from `JobSet` TAS annotation `k-<32-hex>` keys in Chamber B.",
            ],
            sec51_target="cq-corp-tas 100% (1.4s..13s) -> 50% (15s..25s)",
            sec52_target="js-rack-03 ~11s–13s; others < 2s",
            sec53_target="0 evictions",
            sec54_target="~58%–70% (6 completed, 0 excluded)",
            infra_events=inf100,
            workflow_events=wf100,
            exec_events=ex100,
            extra_agents_section=_ST100_ROUND_TRIP_MD,
        ),
        scenario_spec_cls(
            scenario_id="st101",
            slug="label-allowlist-node-affinity-gt-lt-validation",
            category=cat,
            title="Label Allowlist `nodeAffinity` `Gt`/`Lt` Fail-Fast Rejection & Allowlisted Replay",
            feature_focus="Strict fail-fast scrape error when `nodeAffinity` uses `Gt`/`Lt` on a non-allowlisted label key (`hw.example.com/gpu-gen`, `hw.example.com/rack-power-kw`), paired with positive allowlisted `--hash-label-keys` round-trip preserving numeric `Gt`/`Lt` labels while hashing confidential `corp.internal/*` keys/values",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation",
            setup_summary="`8` KWOK TPU nodes (`kwok-node-0..7`, `4` TPU / `16` CPU / `64Gi`) carrying `corp.internal/fleet-id=fleet-gtlt`: nodes `0..3` have `hw.example.com/gpu-gen=8`, `hw.example.com/rack-power-kw=90`, `corp.internal/rack-zone=secret-rack-a`; nodes `4..7` have `hw.example.com/gpu-gen=6`, `hw.example.com/rack-power-kw=150`, `corp.internal/rack-zone=secret-rack-b`. `rf-hw-pool` -> `cq-hw-gtlt` (`32` TPU, `BestEffortFIFO`) <- `ns-hw-gtlt/lq-hw-gtlt`. `8` `Job`s (`1×4` TPU each): `job-gen8-00..03` (`t=0..0.3s`, `14s`, required `gpu-gen Gt 7` & `rack-power-kw Lt 120`, preferred `rack-zone In [secret-rack-a]`), `job-gen6-00..01` (`t=0.5..0.6s`, `14s`, required `gpu-gen Lt 7`, preferred `rack-zone In [secret-rack-b]`), and `job-gen8-w2-00..01` (`t=15.0..15.2s`, `12s`, required `gpu-gen Gt 7`).",
            expected_behavior="Wave 1 places `4` `gen8` jobs on nodes `0..3` and `2` `gen6` jobs on nodes `4..7` (`24/32` TPUs = `75%`, `0s..14s`); Wave 2 places `2` `gen8` jobs on nodes `0..3` (`8/32` TPUs = `25%`, `15s..27s`). Scraping in allowlist mode WITHOUT allowlisting `hw.example.com/gpu-gen` & `hw.example.com/rack-power-kw` MUST abort immediately with a non-zero exit code citing `nodeAffinity uses Gt/Lt operator on non-allowlisted label key`. Scraping WITH `--scrape-allow-plain-labels 'hw.example.com/gpu-gen,hw.example.com/rack-power-kw'` keeps those numeric labels plain while hashing all `corp.internal/*` keys/values and replays cleanly in Chamber B.",
            expected_metrics=[
                "`Negative Fail-Fast Gate`: Running with `--scrape-full-anonymization --scrape-hash-label-keys` (without `--scrape-allow-plain-labels`) MUST exit non-zero and log `nodeAffinity uses Gt` (or `Lt`) `operator on non-allowlisted label key`.",
                "`Lifecycle Completion (Positive)`: `Workloads Status: admitted=0, pending=0, finished=8`; `KWOK Pods Status: succeeded=8, failed=0` in both Chamber A and Chamber B.",
                "`Section 5.1`: `cq-hw-gtlt` runs at `75%` (`24/32` TPUs, `0.6s..14s`) then `25%` (`8/32` TPUs, `15.2s..27s`), AVG `~42%–55%`.",
                "`Section 5.2`: All `8` Jobs admit immediately (`< 2.0s`).",
                "`Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).",
                "`Section 5.4`: `Qualifying Workloads: 8 (completed: 8, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~42%–55%`, matching across Chamber A and Chamber B.",
            ],
            must_not_happen=[
                "Scraper succeeding (exit `0`) when `hw.example.com/gpu-gen` or `hw.example.com/rack-power-kw` is omitted from `--scrape-allow-plain-labels`, or silently hashing `Gt`/`Lt` integer values into `h-<32-hex>` strings.",
                "Any plaintext leak of `corp.internal/fleet-id`, `fleet-gtlt`, `corp.internal/rack-zone`, `secret-rack-a`, `secret-rack-b`, or `gtlt-probe` in the positive anonymized scrape.",
                "Chamber B `kube-scheduler` rejecting or stalling `Gt`/`Lt` pods due to corrupted numeric label values.",
            ],
            sec51_target="cq-hw-gtlt 75% (0.6s..14s) -> 25% (15.2s..27s), AVG ~42%–55%",
            sec52_target="All 8 jobs < 2s",
            sec53_target="0 evictions",
            sec54_target="~42%–55% (8 completed, 0 excluded)",
            infra_events=inf101,
            workflow_events=wf101,
            exec_events=ex101,
            extra_agents_section=_ST101_ROUND_TRIP_MD,
        ),
    ]


LABEL_ANONYMIZATION_PAIRINGS: dict[str, list[dict[str, str]]] = {
    "st99": [
        {
            "peer_id": "st98",
            "relationship": "Allowlist + Label-Key Hashing `namespaceSelector` (`st99`) vs. Denylist `--full-anonymization` `namespaceSelector` (`st98`)",
            "knob_changed": "Switches from denylist `--full-anonymization` (`st98`, keeping keys plaintext) to allowlist + `--hash-label-keys` with exact-domain `--allow-plain-labels 'hnc.x-k8s.io/*'` (`st99`), hashing subdomain HNC keys, `kubernetes.io`/`k8s.io` labels, taints, tolerations, `topologyKey`, and `matchLabelKeys`.",
            "cross_check": "Both `st99` Chamber A and anonymized Chamber B match all `Namespace` selectors, `ResourceFlavor` taints/tolerations, and `podAntiAffinity`/`topologySpreadConstraints` identically (`6` finished, `0` failed, `0` evictions).",
        },
        {
            "peer_id": "st100",
            "relationship": "Exact-Domain Allowlist (`hnc.x-k8s.io/*`, `st99`) vs. Explicit Subdomain Allowlist (`*.public.example.com/*`, `st100`)",
            "knob_changed": "`st99` allowlists only the apex domain `hnc.x-k8s.io/*` (hashing subdomains), whereas `st100` allowlists only subdomains `*.public.example.com/*` (hashing the apex domain) and exercises TAS `Topology` level key hashing.",
            "cross_check": "Neither allowlist pattern bleeds across the apex/subdomain boundary, and both round-trip cleanly into Chamber B with matching `Sec 5.1`–`5.4` metrics.",
        },
    ],
    "st100": [
        {
            "peer_id": "st97",
            "relationship": "Custom TAS `Topology` Key Hashing (`st100`, `--hash-label-keys`) vs. Plain-Key 7-Level TAS (`st97`, `--full-anonymization`)",
            "knob_changed": "Replaces default plain-key 7-level TAS (`st97`) with custom `corp.internal/*` TAS levels hashed to `k-<32-hex>` across `Node`, `Topology`, `TopologyAssignment`, and `JobSet` annotations (`st100`) while keeping lowest-level `kubernetes.io/hostname` key plain.",
            "cross_check": "Both `st100` Chamber A and anonymized Chamber B bootstrap `1` `t0` TAS `PodGroup` (`2` pods), hold `js-rack-03` for `~11s–13s`, and finish `6/6` workloads with `0` evictions.",
        },
        {
            "peer_id": "st99",
            "relationship": "Explicit Subdomain Allowlist (`*.public.example.com/*`, `st100`) vs. Exact-Domain Allowlist (`hnc.x-k8s.io/*`, `st99`)",
            "knob_changed": "`st100` tests subdomain-only allowlisting (`*.public.example.com/*`) + TAS `Topology`/annotation key rewriting, complementing `st99`'s exact-domain allowlisting + selector/taint/spread key rewriting.",
            "cross_check": "Apex `public.example.com/internal-fleet` is hashed in `st100` while subdomain `tier1.public.example.com/hw-class` stays plain, mirroring `st99`'s exact-domain isolation.",
        },
    ],
    "st101": [
        {
            "peer_id": "st99",
            "relationship": "Numeric `nodeAffinity` `Gt`/`Lt` Validation (`st101`) vs. Equality/Existence Selector Key Hashing (`st99`)",
            "knob_changed": "Introduces numeric `nodeAffinity` `Gt`/`Lt` operators (`st101`) that must fail fast unless explicitly allowlisted, compared to equality/existence selectors (`st99`) that safely hash both keys and values.",
            "cross_check": "`st101` fails non-zero without `--scrape-allow-plain-labels`, succeeds with allowlisted `hw.example.com/{gpu-gen,rack-power-kw}`, and replays `8/8` Jobs cleanly in Chamber B while keeping all `corp.internal/*` keys/values anonymized.",
        },
    ],
}
