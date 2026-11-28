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

"""Shared schema builders and dataclasses for the 30-scenario MultiKueue Self-Test Suite."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
from typing import Any

BASE_TIME = datetime(2026, 7, 1, 0, 0, 0, tzinfo=timezone.utc)

DEFAULT_NS = "mk-workloads"
DEFAULT_FLAVOR = "mk-tpu-flavor"
DEFAULT_TOPOLOGY = "mk-slice-topology"
DEFAULT_ACCEL_LABEL = "tpu-v7x-mk"
DEFAULT_ORIGIN = "multikueue"
DEFAULT_AC_NAME = "multikueue-ac"
DEFAULT_MK_CFG_NAME = "multikueue-cfg"

TOPOLOGY_LEVELS = [
    "cloud.google.com/gce-topology-block",
    "cloud.google.com/gke-tpu-partition-4x4x4-id",
    "cloud.google.com/gke-tpu-partition-2x4x4-id",
    "cloud.google.com/gke-tpu-partition-2x2x4-id",
    "cloud.google.com/gke-tpu-partition-2x2x2-id",
    "cloud.google.com/gke-tpu-partition-2x2x1-id",
    "kubernetes.io/hostname",
]

KWOK_FAKE_TOLERATION = {
    "key": "kwok.x-k8s.io/node",
    "operator": "Equal",
    "value": "fake",
    "effect": "NoSchedule",
}


@dataclass
class ClusterEvents:
    """Three-stream JSONL payload bundle for one cluster (`management` or `worker-XX`)."""

    infra: list[dict[str, Any]] = field(default_factory=list)
    workflows: list[dict[str, Any]] = field(default_factory=list)
    exec_times: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class MultiKueueScenarioSpec:
    """Complete deterministic specification for one 1+N cluster MultiKueue test scenario."""

    scenario_id: str
    slug: str
    category: str
    title: str
    feature_focus: str
    recommended_cmd: str
    setup_summary: str
    expected_behavior: str
    expected_metrics: list[str]
    must_not_happen: list[str]
    paired_with: str = ""
    speedup_hint: float = 1.0
    duration_hint: str = ""
    management: ClusterEvents = field(default_factory=ClusterEvents)
    workers: dict[str, ClusterEvents] = field(default_factory=dict)


def fmt_ts(offset_sec: float) -> str:
    dt = BASE_TIME + timedelta(seconds=max(0.0, float(offset_sec)))
    if dt.microsecond:
        return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def det_uid(seed_str: str) -> str:
    h = hashlib.sha256(seed_str.encode("utf-8")).hexdigest()[:32]
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:32]}"


def make_infra_event(
    cluster_name: str,
    obj: dict[str, Any],
    offset_sec: float = 0.0,
    event_type: str = "New",
) -> dict[str, Any]:
    return {
        "timestamp": fmt_ts(offset_sec),
        "eventType": event_type,
        "clusterName": cluster_name,
        "payload": obj,
    }


def make_configuration(
    *,
    fair_sharing_strategies: list[str] | None = None,
    fair_sharing_enabled: bool | None = None,
    admission_fair_sharing: dict[str, Any] | None = None,
    wait_for_pods_ready: dict[str, Any] | None = None,
    multi_kueue: dict[str, Any] | None = None,
    feature_gates: dict[str, bool] | None = None,
) -> dict[str, Any]:
    """Build a `config.kueue.x-k8s.io/v1beta2` `Configuration` object for `infra.json`."""
    cfg: dict[str, Any] = {
        "apiVersion": "config.kueue.x-k8s.io/v1beta2",
        "kind": "Configuration",
    }
    if fair_sharing_strategies is not None or fair_sharing_enabled is True:
        fs_blk: dict[str, Any] = {}
        if fair_sharing_strategies is not None:
            fs_blk["preemptionStrategies"] = list(fair_sharing_strategies)
        cfg["fairSharing"] = fs_blk
    if admission_fair_sharing is not None:
        cfg["admissionFairSharing"] = dict(admission_fair_sharing)
    if wait_for_pods_ready is not None:
        cfg["waitForPodsReady"] = dict(wait_for_pods_ready)
    if multi_kueue is not None:
        cfg["multiKueue"] = dict(multi_kueue)
    if feature_gates:
        cfg["featureGates"] = dict(feature_gates)
    return cfg


def make_namespace(name: str = DEFAULT_NS) -> dict[str, Any]:
    return {
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": {"name": name, "uid": det_uid(f"ns:{name}")},
    }


def make_node(
    cluster_name: str,
    idx: int,
    *,
    tpu_per_node: int = 4,
    cpu_per_node: int = 16,
    mem_gi_per_node: int = 64,
    pods_per_node: int = 110,
    with_topology: bool = False,
    rack_override: int | None = None,
    ready_status: str = "True",
    unschedulable: bool = False,
    extra_taints: list[dict[str, str]] | None = None,
    accel_label: str = DEFAULT_ACCEL_LABEL,
) -> dict[str, Any]:
    short_w = cluster_name.replace("worker-", "w")
    node_name = f"{short_w}-node-{idx:02d}"
    local_idx = idx % 16
    rack_id = rack_override if rack_override is not None else (local_idx // 4)
    labels: dict[str, str] = {
        "type": "kwok",
        "kubernetes.io/arch": "amd64",
        "kubernetes.io/os": "linux",
        "kubernetes.io/role": "agent",
        "node-role.kubernetes.io/agent": "",
        "kueue-optimizer.gke.io/node-role": "agent",
        "kubernetes.io/hostname": node_name,
        "cloud.google.com/gke-tpu-accelerator": accel_label,
    }
    if with_topology:
        labels.update(
            {
                "cloud.google.com/gce-topology-block": f"{short_w}-blk-00",
                "cloud.google.com/gke-tpu-partition-4x4x4-id": f"{short_w}-c00",
                "cloud.google.com/gke-tpu-partition-2x4x4-id": f"{short_w}-c00-p244-{rack_id // 2}",
                "cloud.google.com/gke-tpu-partition-2x2x4-id": f"{short_w}-c00-p224-{rack_id}",
                "cloud.google.com/gke-tpu-partition-2x2x2-id": f"{short_w}-c00-p222-{local_idx // 2}",
                "cloud.google.com/gke-tpu-partition-2x2x1-id": f"{short_w}-c00-p221-{idx:02d}",
            }
        )
    cap: dict[str, str] = {
        "cpu": str(cpu_per_node),
        "memory": f"{mem_gi_per_node}Gi",
        "pods": str(pods_per_node),
    }
    anns: dict[str, str] = {
        "kwok.x-k8s.io/node": "fake",
        "node.alpha.kubernetes.io/ttl": "0",
        "kueue-optimizer.gke.io/node-cpu": str(cpu_per_node),
        "kueue-optimizer.gke.io/node-memory": f"{mem_gi_per_node}Gi",
        "kueue-optimizer.gke.io/node-pods": str(pods_per_node),
    }
    if tpu_per_node > 0:
        cap["google.com/tpu"] = str(tpu_per_node)
        anns["kueue-optimizer.gke.io/node-accel-resource"] = "google.com/tpu"
        anns["kueue-optimizer.gke.io/node-accel-count"] = str(tpu_per_node)
    if ready_status != "True":
        anns["kueue-optimizer.gke.io/node-failed"] = "true"
    spec: dict[str, Any] = {}
    if unschedulable:
        spec["unschedulable"] = True
    if extra_taints:
        spec["taints"] = [dict(t) for t in extra_taints]
    return {
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {
            "name": node_name,
            "uid": det_uid(f"{cluster_name}:node:{node_name}"),
            "labels": labels,
            "annotations": anns,
        },
        "spec": spec,
        "status": {
            "capacity": dict(cap),
            "allocatable": dict(cap),
            "conditions": [
                {
                    "type": "Ready",
                    "status": ready_status,
                    "reason": "KubeletReady" if ready_status == "True" else "KubeletNotReady",
                    "message": "kwok kubelet is posting ready status"
                    if ready_status == "True"
                    else "simulated node failure",
                }
            ],
        },
    }


def make_topology(name: str = DEFAULT_TOPOLOGY) -> dict[str, Any]:
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "Topology",
        "metadata": {"name": name, "uid": det_uid(f"topo:{name}")},
        "spec": {"levels": [{"nodeLabel": lbl} for lbl in TOPOLOGY_LEVELS]},
    }


def make_flavor(
    name: str = DEFAULT_FLAVOR,
    *,
    topology_name: str | None = None,
    accel_label: str = DEFAULT_ACCEL_LABEL,
) -> dict[str, Any]:
    spec: dict[str, Any] = {
        "nodeLabels": {
            "cloud.google.com/gke-tpu-accelerator": accel_label,
            "type": "kwok",
        }
    }
    if topology_name:
        spec["topologyName"] = topology_name
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "ResourceFlavor",
        "metadata": {"name": name, "uid": det_uid(f"rf:{name}")},
        "spec": spec,
    }


def make_priority_class(name: str, value: int) -> dict[str, Any]:
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "WorkloadPriorityClass",
        "metadata": {"name": name, "uid": det_uid(f"wpc:{name}")},
        "value": int(value),
    }


def make_resource_entry(
    name: str,
    nominal: str,
    borrowing_limit: str | None = None,
    lending_limit: str | None = None,
) -> dict[str, Any]:
    d: dict[str, Any] = {"name": name, "nominalQuota": nominal}
    if borrowing_limit is not None:
        d["borrowingLimit"] = borrowing_limit
    if lending_limit is not None:
        d["lendingLimit"] = lending_limit
    return d


def make_resource_group(
    *,
    tpu_quota: int,
    cpu_quota: int = 256,
    mem_gi_quota: int = 1024,
    flavor_name: str = DEFAULT_FLAVOR,
    tpu_borrowing_limit: int | None = None,
    tpu_lending_limit: int | None = None,
) -> dict[str, Any]:
    return {
        "coveredResources": ["cpu", "memory", "google.com/tpu"],
        "flavors": [
            {
                "name": flavor_name,
                "resources": [
                    make_resource_entry("cpu", str(cpu_quota)),
                    make_resource_entry("memory", f"{mem_gi_quota}Gi"),
                    make_resource_entry(
                        "google.com/tpu",
                        str(tpu_quota),
                        borrowing_limit=str(tpu_borrowing_limit) if tpu_borrowing_limit is not None else None,
                        lending_limit=str(tpu_lending_limit) if tpu_lending_limit is not None else None,
                    ),
                ],
            }
        ],
    }


def make_cohort(
    name: str,
    *,
    tpu_quota: int = 0,
    cpu_quota: int = 0,
    mem_gi_quota: int = 0,
    flavor_name: str = DEFAULT_FLAVOR,
    fair_sharing_weight: str | None = None,
) -> dict[str, Any]:
    spec: dict[str, Any] = {
        "resourceGroups": [
            make_resource_group(
                tpu_quota=tpu_quota,
                cpu_quota=cpu_quota,
                mem_gi_quota=mem_gi_quota,
                flavor_name=flavor_name,
            )
        ]
    }
    if fair_sharing_weight is not None:
        spec["fairSharing"] = {"weight": str(fair_sharing_weight)}
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "Cohort",
        "metadata": {"name": name, "uid": det_uid(f"cohort:{name}")},
        "spec": spec,
    }


def make_cluster_queue(
    name: str,
    *,
    tpu_quota: int,
    cpu_quota: int = 256,
    mem_gi_quota: int = 1024,
    flavor_name: str = DEFAULT_FLAVOR,
    cohort_name: str | None = None,
    queueing_strategy: str = "BestEffortFIFO",
    within_cq: str = "Never",
    reclaim_within_cohort: str = "Never",
    borrow_policy: str | None = None,
    borrow_max_prio_threshold: int | None = None,
    fair_sharing_weight: str | None = None,
    tpu_borrowing_limit: int | None = None,
    tpu_lending_limit: int | None = None,
    admission_checks: list[str] | None = None,
    admission_mode: str | None = None,
) -> dict[str, Any]:
    preemption: dict[str, Any] = {
        "withinClusterQueue": within_cq,
        "reclaimWithinCohort": reclaim_within_cohort,
    }
    if borrow_policy is not None:
        bwc: dict[str, Any] = {"policy": borrow_policy}
        if borrow_max_prio_threshold is not None:
            bwc["maxPriorityThreshold"] = int(borrow_max_prio_threshold)
        preemption["borrowWithinCohort"] = bwc

    spec: dict[str, Any] = {
        "namespaceSelector": {},
        "queueingStrategy": queueing_strategy,
        "preemption": preemption,
        "resourceGroups": [
            make_resource_group(
                tpu_quota=tpu_quota,
                cpu_quota=cpu_quota,
                mem_gi_quota=mem_gi_quota,
                flavor_name=flavor_name,
                tpu_borrowing_limit=tpu_borrowing_limit,
                tpu_lending_limit=tpu_lending_limit,
            )
        ],
    }
    if cohort_name:
        spec["cohortName"] = cohort_name
    if fair_sharing_weight is not None:
        spec["fairSharing"] = {"weight": str(fair_sharing_weight)}
    if admission_checks:
        spec["admissionChecksStrategy"] = {
            "admissionChecks": [{"name": ac} for ac in admission_checks]
        }
    if admission_mode:
        spec["admissionScope"] = {"admissionMode": admission_mode}

    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "ClusterQueue",
        "metadata": {"name": name, "uid": det_uid(f"cq:{name}")},
        "spec": spec,
    }


def make_local_queue(
    name: str,
    cluster_queue: str,
    namespace: str = DEFAULT_NS,
    *,
    fair_sharing_weight: str | None = None,
) -> dict[str, Any]:
    spec: dict[str, Any] = {"clusterQueue": cluster_queue}
    if fair_sharing_weight is not None:
        spec["fairSharing"] = {"weight": str(fair_sharing_weight)}
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "LocalQueue",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "uid": det_uid(f"lq:{namespace}/{name}"),
        },
        "spec": spec,
    }


def make_multikueue_cluster(
    cluster_name: str,
    *,
    secret_name: str | None = None,
    outage: bool | None = None,
) -> dict[str, Any]:
    sec = secret_name or f"multikueue-{cluster_name}-kubeconfig"
    meta: dict[str, Any] = {
        "name": cluster_name,
        "uid": det_uid(f"mkc:{cluster_name}"),
    }
    if outage is not None:
        meta["annotations"] = {
            "kueue-optimizer.gke.io/cluster-outage": "true" if outage else "false"
        }
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "MultiKueueCluster",
        "metadata": meta,
        "spec": {
            "clusterSource": {
                "kubeConfig": {
                    "location": sec,
                    "locationType": "Secret",
                }
            }
        },
    }


def make_multikueue_config(name: str, clusters: list[str]) -> dict[str, Any]:
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "MultiKueueConfig",
        "metadata": {"name": name, "uid": det_uid(f"mkcfg:{name}")},
        "spec": {"clusters": list(clusters)},
    }


def make_admission_check(
    name: str = DEFAULT_AC_NAME,
    config_name: str = DEFAULT_MK_CFG_NAME,
) -> dict[str, Any]:
    return {
        "apiVersion": "kueue.x-k8s.io/v1beta2",
        "kind": "AdmissionCheck",
        "metadata": {"name": name, "uid": det_uid(f"ac:{name}")},
        "spec": {
            "controllerName": "kueue.x-k8s.io/multikueue",
            "parameters": {
                "apiGroup": "kueue.x-k8s.io",
                "kind": "MultiKueueConfig",
                "name": config_name,
            },
        },
    }


def build_standard_worker_infra(
    cluster_name: str,
    *,
    num_nodes: int = 4,
    tpu_per_node: int = 4,
    cpu_per_node: int = 16,
    mem_gi_per_node: int = 64,
    with_topology: bool = False,
    topology_name: str = DEFAULT_TOPOLOGY,
    flavor_name: str = DEFAULT_FLAVOR,
    accel_label: str = DEFAULT_ACCEL_LABEL,
    cq_name: str = "cq-mk",
    lq_name: str = "lq-mk",
    cq_tpu_quota: int | None = None,
    cq_cpu_quota: int | None = None,
    cq_mem_gi_quota: int | None = None,
    queueing_strategy: str = "BestEffortFIFO",
    within_cq: str = "Never",
    reclaim_within_cohort: str = "Never",
    cohort_name: str | None = None,
    priority_classes: list[tuple[str, int]] | None = None,
    config_obj: dict[str, Any] | None = None,
    namespace: str = DEFAULT_NS,
    include_queues: bool = True,
) -> list[dict[str, Any]]:
    """Build standard infra.json events for one worker cluster."""
    ev: list[dict[str, Any]] = []
    if config_obj is not None:
        ev.append(make_infra_event(cluster_name, config_obj))
    for i in range(num_nodes):
        ev.append(
            make_infra_event(
                cluster_name,
                make_node(
                    cluster_name,
                    i,
                    tpu_per_node=tpu_per_node,
                    cpu_per_node=cpu_per_node,
                    mem_gi_per_node=mem_gi_per_node,
                    with_topology=with_topology,
                    accel_label=accel_label,
                ),
            )
        )
    ev.append(make_infra_event(cluster_name, make_namespace(namespace)))
    if with_topology:
        ev.append(make_infra_event(cluster_name, make_topology(topology_name)))
    ev.append(
        make_infra_event(
            cluster_name,
            make_flavor(
                flavor_name,
                topology_name=topology_name if with_topology else None,
                accel_label=accel_label,
            ),
        )
    )
    for pc_n, pc_v in priority_classes or [("p-standard", 100)]:
        ev.append(make_infra_event(cluster_name, make_priority_class(pc_n, pc_v)))
    if include_queues:
        tot_tpu = num_nodes * tpu_per_node if cq_tpu_quota is None else cq_tpu_quota
        tot_cpu = num_nodes * cpu_per_node if cq_cpu_quota is None else cq_cpu_quota
        tot_mem = num_nodes * mem_gi_per_node if cq_mem_gi_quota is None else cq_mem_gi_quota
        ev.append(
            make_infra_event(
                cluster_name,
                make_cluster_queue(
                    cq_name,
                    tpu_quota=tot_tpu,
                    cpu_quota=tot_cpu,
                    mem_gi_quota=tot_mem,
                    flavor_name=flavor_name,
                    cohort_name=cohort_name,
                    queueing_strategy=queueing_strategy,
                    within_cq=within_cq,
                    reclaim_within_cohort=reclaim_within_cohort,
                ),
            )
        )
        ev.append(make_infra_event(cluster_name, make_local_queue(lq_name, cq_name, namespace=namespace)))
    return ev


def build_standard_manager_infra(
    worker_names: list[str],
    *,
    tpu_quota: int,
    cpu_quota: int = 512,
    mem_gi_quota: int = 2048,
    with_topology: bool = False,
    topology_name: str = DEFAULT_TOPOLOGY,
    flavor_name: str = DEFAULT_FLAVOR,
    accel_label: str = DEFAULT_ACCEL_LABEL,
    cq_name: str = "cq-mk",
    lq_name: str = "lq-mk",
    ac_name: str = DEFAULT_AC_NAME,
    mk_cfg_name: str = DEFAULT_MK_CFG_NAME,
    queueing_strategy: str = "BestEffortFIFO",
    within_cq: str = "Never",
    reclaim_within_cohort: str = "Never",
    cohort_name: str | None = None,
    priority_classes: list[tuple[str, int]] | None = None,
    config_obj: dict[str, Any] | None = None,
    namespace: str = DEFAULT_NS,
    include_queues: bool = True,
) -> list[dict[str, Any]]:
    """Build standard infra.json events for the management cluster (0 worker Nodes)."""
    ev: list[dict[str, Any]] = []
    if config_obj is not None:
        ev.append(make_infra_event("management", config_obj))
    ev.append(make_infra_event("management", make_namespace(namespace)))
    if with_topology:
        ev.append(make_infra_event("management", make_topology(topology_name)))
    ev.append(
        make_infra_event(
            "management",
            make_flavor(
                flavor_name,
                topology_name=topology_name if with_topology else None,
                accel_label=accel_label,
            ),
        )
    )
    for pc_n, pc_v in priority_classes or [("p-standard", 100)]:
        ev.append(make_infra_event("management", make_priority_class(pc_n, pc_v)))
    for w_n in worker_names:
        ev.append(make_infra_event("management", make_multikueue_cluster(w_n)))
    ev.append(make_infra_event("management", make_multikueue_config(mk_cfg_name, worker_names)))
    ev.append(make_infra_event("management", make_admission_check(ac_name, mk_cfg_name)))
    if include_queues:
        ev.append(
            make_infra_event(
                "management",
                make_cluster_queue(
                    cq_name,
                    tpu_quota=tpu_quota,
                    cpu_quota=cpu_quota,
                    mem_gi_quota=mem_gi_quota,
                    flavor_name=flavor_name,
                    cohort_name=cohort_name,
                    queueing_strategy=queueing_strategy,
                    within_cq=within_cq,
                    reclaim_within_cohort=reclaim_within_cohort,
                    admission_checks=[ac_name],
                ),
            )
        )
        ev.append(make_infra_event("management", make_local_queue(lq_name, cq_name, namespace=namespace)))
    return ev


def make_workflow_object(
    *,
    name: str,
    ts_create: str,
    duration_sec: float,
    local_queue: str,
    object_kind: str = "JobSet",
    managed_by_multikueue: bool = True,
    num_pods: int = 1,
    tpu_per_pod: int = 4,
    cpu_per_pod: int = 4,
    mem_gi_per_pod: int = 16,
    priority_class: str | None = None,
    namespace: str = DEFAULT_NS,
    tas_required_level: str | None = None,
    tas_preferred_level: str | None = None,
    accel_label: str = DEFAULT_ACCEL_LABEL,
    backoff_limit: int = 4,
    suspend: bool = True,
    never_ready: bool = False,
    record_duration_ann: bool = True,
    true_duration_sec: float | None = None,
) -> dict[str, Any]:
    labels: dict[str, str] = {"kueue.x-k8s.io/queue-name": local_queue}
    if priority_class:
        labels["kueue.x-k8s.io/priority-class"] = priority_class

    top_anns: dict[str, str] = {}
    pod_anns: dict[str, str] = {}
    if record_duration_ann:
        dur_str = str(int(round(duration_sec)))
        top_anns["kueue-optimizer.gke.io/pod-execution-time-seconds"] = dur_str
        pod_anns["kueue-optimizer.gke.io/pod-execution-time-seconds"] = dur_str
    if tas_required_level:
        pod_anns["kueue.x-k8s.io/podset-required-topology"] = tas_required_level
    if tas_preferred_level:
        pod_anns["kueue.x-k8s.io/podset-preferred-topology"] = tas_preferred_level
    if never_ready:
        top_anns["kueue-optimizer.gke.io/pod-never-ready"] = "true"
        pod_anns["kueue-optimizer.gke.io/pod-never-ready"] = "true"
    if true_duration_sec is not None:
        top_anns["kueue-optimizer.gke.io/true-execution-time-seconds"] = str(true_duration_sec)

    reqs: dict[str, str] = {"cpu": str(cpu_per_pod), "memory": f"{mem_gi_per_pod}Gi"}
    if tpu_per_pod > 0:
        reqs["google.com/tpu"] = str(tpu_per_pod)

    pod_spec = {
        "restartPolicy": "Never",
        "tolerations": [dict(KWOK_FAKE_TOLERATION)],
        "nodeSelector": {"cloud.google.com/gke-tpu-accelerator": accel_label},
        "containers": [
            {
                "name": "worker",
                "image": "registry.k8s.io/pause:3.10",
                "resources": {"requests": dict(reqs), "limits": dict(reqs)},
            }
        ],
    }

    if object_kind == "Pod":
        if suspend:
            pod_spec["schedulingGates"] = [{"name": "kueue.x-k8s.io/admission"}]
        pod_labels = dict(labels)
        pod_labels["kueue.x-k8s.io/managed"] = "true"
        return {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": name,
                "namespace": namespace,
                "uid": det_uid(f"pod:{namespace}/{name}"),
                "creationTimestamp": ts_create,
                "labels": pod_labels,
                "annotations": {**top_anns, **pod_anns},
            },
            "spec": pod_spec,
        }

    if object_kind == "Job":
        job_spec: dict[str, Any] = {
            "suspend": suspend,
            "parallelism": int(num_pods),
            "completions": int(num_pods),
            "backoffLimit": int(backoff_limit),
            "completionMode": "Indexed",
            "template": {"metadata": {"annotations": pod_anns}, "spec": pod_spec},
        }
        if managed_by_multikueue:
            job_spec["managedBy"] = "kueue.x-k8s.io/multikueue"
        return {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {
                "name": name,
                "namespace": namespace,
                "uid": det_uid(f"job:{namespace}/{name}"),
                "creationTimestamp": ts_create,
                "labels": labels,
                "annotations": top_anns,
            },
            "spec": job_spec,
        }

    js_spec: dict[str, Any] = {
        "suspend": suspend,
        "replicatedJobs": [
            {
                "name": "w",
                "replicas": 1,
                "template": {
                    "metadata": {"annotations": dict(pod_anns)},
                    "spec": {
                        "parallelism": int(num_pods),
                        "completions": int(num_pods),
                        "backoffLimit": int(backoff_limit),
                        "template": {
                            "metadata": {"annotations": dict(pod_anns)},
                            "spec": pod_spec,
                        },
                    },
                },
            }
        ],
    }
    if managed_by_multikueue:
        js_spec["managedBy"] = "kueue.x-k8s.io/multikueue"
    return {
        "apiVersion": "jobset.x-k8s.io/v1alpha2",
        "kind": "JobSet",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "uid": det_uid(f"js:{namespace}/{name}"),
            "creationTimestamp": ts_create,
            "labels": labels,
            "annotations": top_anns,
        },
        "spec": js_spec,
    }


def add_scheduled_workflow(
    cluster: ClusterEvents,
    cluster_name: str,
    *,
    name: str,
    arrival_sec: float,
    duration_sec: float,
    lq: str,
    cq: str,
    object_kind: str = "JobSet",
    managed_by_multikueue: bool = True,
    num_pods: int = 1,
    tpu_per_pod: int = 4,
    cpu_per_pod: int = 4,
    mem_gi_per_pod: int = 16,
    prio: str | None = None,
    tas_required_level: str | None = None,
    tas_preferred_level: str | None = None,
    accel_label: str = DEFAULT_ACCEL_LABEL,
    backoff_limit: int = 4,
    never_ready: bool = False,
    record_full: bool = True,
    true_duration_sec: float | None = None,
    assigned_cluster: str | None = None,
    namespace: str = DEFAULT_NS,
) -> None:
    ts_create = fmt_ts(arrival_sec)
    api_v = "batch/v1" if object_kind == "Job" else "jobset.x-k8s.io/v1alpha2"
    wl_pfx = "job" if object_kind == "Job" else "jobset"
    wl_hash = hashlib.sha256(f"{namespace}/{name}".encode("utf-8")).hexdigest()[:5]
    wl_name = f"{wl_pfx}-{name[:40]}-{wl_hash}"
    obj = make_workflow_object(
        name=name,
        ts_create=ts_create,
        duration_sec=duration_sec,
        local_queue=lq,
        object_kind=object_kind,
        managed_by_multikueue=managed_by_multikueue,
        num_pods=num_pods,
        tpu_per_pod=tpu_per_pod,
        cpu_per_pod=cpu_per_pod,
        mem_gi_per_pod=mem_gi_per_pod,
        priority_class=prio,
        namespace=namespace,
        tas_required_level=tas_required_level,
        tas_preferred_level=tas_preferred_level,
        accel_label=accel_label,
        backoff_limit=backoff_limit,
        suspend=True,
        never_ready=never_ready,
        record_duration_ann=not never_ready,
        true_duration_sec=true_duration_sec,
    )
    cluster.workflows.append(
        {
            "timestamp": ts_create,
            "eventType": "New",
            "clusterName": cluster_name,
            "workloadState": "NotAdmitted",
            "payload": {
                "clusterName": cluster_name,
                "objectKind": object_kind,
                "name": name,
                "namespace": namespace,
                "creationTime": ts_create,
                "localQueueName": lq,
                "object": obj,
            },
        }
    )
    if record_full:
        ts_end = fmt_ts(arrival_sec + duration_sec)
        pl: dict[str, Any] = {
            "executionType": "Full",
            "clusterName": cluster_name,
            "workloadName": wl_name,
            "namespace": namespace,
            "ownerKind": object_kind,
            "ownerName": name,
            "ownerAPIVersion": api_v,
            "localQueueName": lq,
            "clusterQueueName": cq,
            "creationTime": ts_create,
            "admittedTime": ts_create,
            "endTime": ts_end,
            "executionDurationSeconds": float(duration_sec),
            "executionDuration": f"{int(round(duration_sec))}s",
            "preempted": False,
        }
        if prio:
            pl["priorityClassName"] = prio
        if assigned_cluster:
            pl["assignedClusterName"] = assigned_cluster
        cluster.exec_times.append(
            {
                "timestamp": ts_end,
                "eventType": "FullExecution",
                "clusterName": cluster_name,
                "workloadState": "Admitted",
                "payload": pl,
            }
        )


def add_t0_multikueue_workload(
    management: ClusterEvents,
    worker: ClusterEvents,
    worker_name: str,
    *,
    name: str,
    remaining_sec: float,
    lq: str,
    cq: str,
    node_names: list[str],
    worker_lq: str | None = None,
    worker_cq: str | None = None,
    object_kind: str = "JobSet",
    tpu_per_pod: int = 4,
    cpu_per_pod: int = 4,
    mem_gi_per_pod: int = 16,
    prio: str | None = None,
    prio_val: int | None = None,
    tas_required_level: str | None = None,
    accel_label: str = DEFAULT_ACCEL_LABEL,
    is_infinite: bool = False,
    backoff_limit: int = 4,
    namespace: str = DEFAULT_NS,
    flavor_name: str = DEFAULT_FLAVOR,
    with_topology: bool = False,
) -> None:
    """Emit consistent t0 MultiKueue Workload events across management and assigned worker."""
    t_start = fmt_ts(0.0)
    wl_pfx = "pod" if object_kind == "Pod" else ("job" if object_kind == "Job" else "jobset")
    api_v = "v1" if object_kind == "Pod" else ("batch/v1" if object_kind == "Job" else "jobset.x-k8s.io/v1alpha2")
    wl_hash = hashlib.sha256(f"{namespace}/{name}".encode("utf-8")).hexdigest()[:5]
    mgr_wl_name = f"{wl_pfx}-{name[:40]}-{wl_hash}"
    w_lq = worker_lq or lq
    w_cq = worker_cq or cq
    num_pods = len(node_names)

    m_obj = make_workflow_object(
        name=name,
        ts_create=t_start,
        duration_sec=remaining_sec,
        local_queue=lq,
        object_kind=object_kind,
        managed_by_multikueue=True,
        num_pods=num_pods,
        tpu_per_pod=tpu_per_pod,
        cpu_per_pod=cpu_per_pod,
        mem_gi_per_pod=mem_gi_per_pod,
        priority_class=prio,
        namespace=namespace,
        tas_required_level=tas_required_level,
        accel_label=accel_label,
        backoff_limit=backoff_limit,
        suspend=(object_kind == "Pod"),
    )
    management.workflows.append(
        {
            "timestamp": t_start,
            "eventType": "New",
            "clusterName": "management",
            "workloadState": "Admitted",
            "payload": {
                "clusterName": "management",
                "objectKind": object_kind,
                "name": name,
                "namespace": namespace,
                "creationTime": t_start,
                "localQueueName": lq,
                "object": m_obj,
            },
        }
    )

    m_adm: dict[str, Any] = {
        "clusterName": "management",
        "workloadName": mgr_wl_name,
        "namespace": namespace,
        "ownerKind": object_kind,
        "ownerName": name,
        "ownerAPIVersion": api_v,
        "localQueueName": lq,
        "clusterQueueName": cq,
        "assignedClusterName": worker_name,
        "multiKueueOrigin": DEFAULT_ORIGIN,
        "creationTime": t_start,
        "admittedTime": t_start,
        "preempted": False,
        "reason": "Admitted",
        "message": f"Already running on {worker_name} at t0",
    }
    if prio:
        m_adm["priorityClassName"] = prio
    if prio_val is not None:
        m_adm["priority"] = int(prio_val)
    management.exec_times.append(
        {
            "timestamp": t_start,
            "eventType": "Admitted",
            "clusterName": "management",
            "workloadState": "Admitted",
            "payload": m_adm,
        }
    )
    if not is_infinite:
        t_end = fmt_ts(remaining_sec)
        m_full = dict(m_adm)
        m_full.update(
            {
                "executionType": "Full",
                "endTime": t_end,
                "executionDurationSeconds": float(remaining_sec),
                "executionDuration": f"{int(round(remaining_sec))}s",
                "reason": "Succeeded",
                "message": "t0 workload completed",
            }
        )
        management.exec_times.append(
            {
                "timestamp": t_end,
                "eventType": "FullExecution",
                "clusterName": "management",
                "workloadState": "Admitted",
                "payload": m_full,
            }
        )

    # Worker counterpart: JobSet/Job/Pod with multikueue-origin + prebuilt-workload-name + Pods pinned to nodes.
    w_obj = make_workflow_object(
        name=name,
        ts_create=t_start,
        duration_sec=remaining_sec,
        local_queue=w_lq,
        object_kind=object_kind,
        managed_by_multikueue=False,
        num_pods=num_pods,
        tpu_per_pod=tpu_per_pod,
        cpu_per_pod=cpu_per_pod,
        mem_gi_per_pod=mem_gi_per_pod,
        priority_class=prio,
        namespace=namespace,
        tas_required_level=tas_required_level,
        accel_label=accel_label,
        backoff_limit=backoff_limit,
        suspend=False,
    )
    w_obj["metadata"]["labels"]["kueue.x-k8s.io/multikueue-origin"] = DEFAULT_ORIGIN
    w_obj["metadata"]["labels"]["kueue.x-k8s.io/prebuilt-workload-name"] = mgr_wl_name
    w_obj["metadata"]["annotations"]["kueue.x-k8s.io/prebuilt-workload-name"] = mgr_wl_name
    worker.workflows.append(
        {
            "timestamp": t_start,
            "eventType": "New",
            "clusterName": worker_name,
            "workloadState": "Admitted",
            "payload": {
                "clusterName": worker_name,
                "objectKind": object_kind,
                "name": name,
                "namespace": namespace,
                "creationTime": t_start,
                "localQueueName": w_lq,
                "object": w_obj,
            },
        }
    )

    w_adm = dict(m_adm)
    w_adm.update(
        {
            "clusterName": worker_name,
            "localQueueName": w_lq,
            "clusterQueueName": w_cq,
            "prebuiltWorkloadName": mgr_wl_name,
        }
    )
    w_adm.pop("assignedClusterName", None)
    worker.exec_times.append(
        {
            "timestamp": t_start,
            "eventType": "Admitted",
            "clusterName": worker_name,
            "workloadState": "Admitted",
            "payload": w_adm,
        }
    )
    if not is_infinite:
        t_end = fmt_ts(remaining_sec)
        w_full = dict(w_adm)
        w_full.update(
            {
                "executionType": "Full",
                "endTime": t_end,
                "executionDurationSeconds": float(remaining_sec),
                "executionDuration": f"{int(round(remaining_sec))}s",
                "reason": "Succeeded",
                "message": "t0 workload completed",
            }
        )
        worker.exec_times.append(
            {
                "timestamp": t_end,
                "eventType": "FullExecution",
                "clusterName": worker_name,
                "workloadState": "Admitted",
                "payload": w_full,
            }
        )

    reqs = {"cpu": str(cpu_per_pod), "memory": f"{mem_gi_per_pod}Gi"}
    if tpu_per_pod > 0:
        reqs["google.com/tpu"] = str(tpu_per_pod)
    for idx, n_name in enumerate(node_names):
        p_name = name if (object_kind == "Pod" and num_pods == 1) else f"{name}-w-0-{idx}-pod"
        worker.infra.append(
            make_infra_event(
                worker_name,
                {
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "name": p_name,
                    "namespace": namespace,
                    "placement": n_name,
                    "schedulingTime": t_start,
                    "firstNoticeTime": t_start,
                    "resourceRequest": dict(reqs),
                    "workloadName": mgr_wl_name,
                    "ownerKind": object_kind,
                    "ownerName": name,
                    "podSetName": "main" if object_kind == "Pod" else "w",
                    **({"isTAS": True} if with_topology else {}),
                },
            )
        )
        if not is_infinite:
            worker.infra.append(
                make_infra_event(
                    worker_name,
                    {"apiVersion": "v1", "kind": "Pod", "name": p_name, "namespace": namespace},
                    offset_sec=remaining_sec,
                    event_type="Deleted",
                )
            )


def add_worker_infra_pod(
    worker: ClusterEvents,
    worker_name: str,
    *,
    pod_name: str,
    node_name: str,
    remaining_sec: float,
    tpu_req: int = 4,
    cpu_req: int = 4,
    mem_gi_req: int = 16,
    namespace: str = "kube-system",
) -> None:
    """Emit a Class 2 non-Kueue infra pod running at t0 on a worker node."""
    t_start = fmt_ts(0.0)
    reqs: dict[str, str] = {"cpu": str(cpu_req), "memory": f"{mem_gi_req}Gi"}
    if tpu_req > 0:
        reqs["google.com/tpu"] = str(tpu_req)
    worker.infra.append(
        make_infra_event(
            worker_name,
            {
                "apiVersion": "v1",
                "kind": "Pod",
                "name": pod_name,
                "namespace": namespace,
                "placement": node_name,
                "schedulingTime": t_start,
                "firstNoticeTime": t_start,
                "resourceRequest": reqs,
            },
        )
    )
    worker.infra.append(
        make_infra_event(
            worker_name,
            {"apiVersion": "v1", "kind": "Pod", "name": pod_name, "namespace": namespace},
            offset_sec=remaining_sec,
            event_type="Deleted",
        )
    )
