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

"""Shared schema builders and dataclasses for the 30-scenario MultiKueue Self-Test Suite.

Every scenario is assembled from the same fixed building blocks: one workload namespace (`DEFAULT_NS`), standard
KWOK worker nodes (`NODE_TPU` / `NODE_CPU` / `NODE_MEM_GI`), and pods that each request one full node's TPUs
(`POD_REQUESTS`). Builders emit plain dicts in the exact key order of the generated JSON Lines streams, so
reordering keys here changes the generated scenario files.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
import copy
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
from typing import Any, NamedTuple

JsonObj = dict[str, Any]

BASE_TIME = datetime(2026, 7, 1, 0, 0, 0, tzinfo=timezone.utc)

SUITE_REL_DIR = "testscenarios/self-test-multikueue"
MANAGEMENT = "management"

DEFAULT_NS = "mk-workloads"
INFRA_POD_NS = "kube-system"
DEFAULT_FLAVOR = "mk-tpu-flavor"
DEFAULT_TOPOLOGY = "mk-slice-topology"
DEFAULT_ACCEL_LABEL = "tpu-v7x-mk"
DEFAULT_ORIGIN = "multikueue"
DEFAULT_AC_NAME = "multikueue-ac"
DEFAULT_MK_CFG_NAME = "multikueue-cfg"
DEFAULT_CQ = "cq-mk"
DEFAULT_LQ = "lq-mk"
DEFAULT_PRIORITY_CLASSES: Sequence[tuple[str, int]] = (("p-standard", 100),)
FAIR_SHARING_STRATEGIES = ("LessThanOrEqualToFinalShare", "LessThanInitialShare")

KUEUE_API_VERSION = "kueue.x-k8s.io/v1beta2"
MULTIKUEUE_CONTROLLER = "kueue.x-k8s.io/multikueue"
ACCEL_NODE_LABEL = "cloud.google.com/gke-tpu-accelerator"
TPU_RESOURCE = "google.com/tpu"

# Standard KWOK worker node shape, and the single pod shape (one pod consumes a full node's TPUs).
NODE_TPU = 4
NODE_CPU = 16
NODE_MEM_GI = 64
NODE_PODS = 110
POD_REQUESTS = {"cpu": "4", "memory": "16Gi", TPU_RESOURCE: "4"}
JOB_BACKOFF_LIMIT = 4

# Management ClusterQueue CPU / memory quota used by `add_standard_manager_infra` (TPUs are the binding resource).
MANAGER_CQ_CPU_QUOTA = 512
MANAGER_CQ_MEM_GI_QUOTA = 2048

# 10-day placeholder matching `runner.loader.DEFAULT_INFINITE_POD_DURATION_SEC` for infinite t0 workloads.
INFINITE_DURATION_SEC = 864000.0

RACK_LEVEL = "cloud.google.com/gke-tpu-partition-2x2x4-id"  # One 4-node rack: the level TAS scenarios pack against.
TOPOLOGY_LEVELS = [
    "cloud.google.com/gce-topology-block",
    "cloud.google.com/gke-tpu-partition-4x4x4-id",
    "cloud.google.com/gke-tpu-partition-2x4x4-id",
    RACK_LEVEL,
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


def fmt_ts(offset_sec: float) -> str:
    return fmt_ts_offset(max(0.0, float(offset_sec)))


def fmt_ts_offset(offset_sec: float) -> str:
    """Format `BASE_TIME + offset_sec` as RFC3339 UTC, allowing negative offsets for pre-t0 timestamps."""
    dt = BASE_TIME + timedelta(seconds=float(offset_sec))
    if dt.microsecond:
        return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _fmt_dur_str(duration_sec: float) -> str:
    val = float(duration_sec)
    if val.is_integer():
        return str(int(val))
    return f"{val:g}"


def det_uid(seed_str: str) -> str:
    h = hashlib.sha256(seed_str.encode("utf-8")).hexdigest()[:32]
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:32]}"


@dataclass
class ClusterEvents:
    """Three-stream JSONL payload bundle for one named cluster (`management` or `worker-XX`)."""

    name: str
    infra: list[JsonObj] = field(default_factory=list)
    workflows: list[JsonObj] = field(default_factory=list)
    exec_times: list[JsonObj] = field(default_factory=list)

    @property
    def short_name(self) -> str:
        """Compact worker tag used in node and workload names (`worker-01` -> `w01`)."""
        return self.name.replace("worker-", "w")

    def node_name(self, node: int) -> str:
        """Name of this worker's node with index `node` (`worker-01`, `3` -> `w01-node-03`)."""
        return f"{self.short_name}-node-{node:02d}"

    def add_infra(self, *objs: JsonObj, offset_sec: float = 0.0, event_type: str = "New") -> None:
        """Append one `infra.json` event per object, stamped with this cluster's name."""
        for obj in objs:
            self.infra.append(
                {
                    "timestamp": fmt_ts(offset_sec),
                    "eventType": event_type,
                    "clusterName": self.name,
                    "payload": obj,
                }
            )


@dataclass
class MultiKueueScenarioSpec:
    """Complete deterministic specification for one 1+N cluster MultiKueue test scenario."""

    scenario_id: str
    slug: str
    category: str
    title: str
    feature_focus: str
    setup_summary: str
    expected_behavior: str
    expected_metrics: list[str]
    must_not_happen: list[str]
    management: ClusterEvents
    workers: dict[str, ClusterEvents]
    cmd_flags: str = ""  # Extra `testrunner.py` flags the scenario needs (e.g. `--speedup 4`).
    paired_with: str = ""  # `scenario_id` of the A/B twin, when the scenario is one half of a control pair.

    @property
    def dir_name(self) -> str:
        return f"{self.scenario_id}-{self.slug}"

    @property
    def clusters(self) -> list[ClusterEvents]:
        """Management first, then the workers in order."""
        return [self.management, *self.workers.values()]

    @property
    def recommended_cmd(self) -> str:
        cmd = f"python3 deploy/scripts/testrunner.py {SUITE_REL_DIR}/{self.dir_name}"
        return f"{cmd} {self.cmd_flags}" if self.cmd_flags else cmd


def new_clusters(num_workers: int) -> tuple[ClusterEvents, dict[str, ClusterEvents]]:
    """Create empty event bundles for `management` and `worker-01`..`worker-<num_workers>`."""
    worker_names = [f"worker-{i:02d}" for i in range(1, num_workers + 1)]
    return ClusterEvents(MANAGEMENT), {name: ClusterEvents(name) for name in worker_names}


# ---------------------------------------------------------------------------------------------------------------------
# infra.json object builders
# ---------------------------------------------------------------------------------------------------------------------


def _kueue_object(kind: str, uid_prefix: str, name: str, **body: Any) -> JsonObj:
    """Build a cluster-scoped Kueue object whose deterministic UID derives from `<uid_prefix>:<name>`."""
    return {
        "apiVersion": KUEUE_API_VERSION,
        "kind": kind,
        "metadata": {"name": name, "uid": det_uid(f"{uid_prefix}:{name}")},
        **body,
    }


def make_configuration(
    *,
    fair_sharing_strategies: Iterable[str] | None = None,
    admission_fair_sharing: JsonObj | None = None,
    wait_for_pods_ready: JsonObj | None = None,
    multi_kueue: JsonObj | None = None,
    feature_gates: dict[str, bool] | None = None,
) -> JsonObj:
    """Build a `config.kueue.x-k8s.io/v1beta2` `Configuration` object for `infra.json`."""
    cfg: JsonObj = {
        "apiVersion": "config.kueue.x-k8s.io/v1beta2",
        "kind": "Configuration",
    }
    if fair_sharing_strategies is not None:
        cfg["fairSharing"] = {"preemptionStrategies": list(fair_sharing_strategies)}
    if admission_fair_sharing is not None:
        cfg["admissionFairSharing"] = dict(admission_fair_sharing)
    if wait_for_pods_ready is not None:
        cfg["waitForPodsReady"] = dict(wait_for_pods_ready)
    if multi_kueue is not None:
        cfg["multiKueue"] = dict(multi_kueue)
    if feature_gates:
        cfg["featureGates"] = dict(feature_gates)
    return cfg


def make_namespace() -> JsonObj:
    return {
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": {"name": DEFAULT_NS, "uid": det_uid(f"ns:{DEFAULT_NS}")},
    }


def _ready_condition(ready: bool) -> JsonObj:
    return {
        "type": "Ready",
        "status": "True" if ready else "False",
        "reason": "KubeletReady" if ready else "KubeletNotReady",
        "message": "kwok kubelet is posting ready status" if ready else "simulated node failure",
    }


def make_node(
    worker: ClusterEvents,
    node: int,
    *,
    with_topology: bool = False,
    accel_label: str = DEFAULT_ACCEL_LABEL,
) -> JsonObj:
    """Build a healthy standard KWOK `Node` for a worker, optionally labelled for the 7-level TAS topology."""
    name = worker.node_name(node)
    short_w = worker.short_name
    labels: dict[str, str] = {
        "type": "kwok",
        "kubernetes.io/arch": "amd64",
        "kubernetes.io/os": "linux",
        "kubernetes.io/role": "agent",
        "node-role.kubernetes.io/agent": "",
        "kueue-optimizer.gke.io/node-role": "agent",
        "kubernetes.io/hostname": name,
        ACCEL_NODE_LABEL: accel_label,
    }
    if with_topology:
        block_id = node // 64
        cluster_id = node // 16
        local_idx = node % 16
        rack_id = local_idx // 4
        c_tag = f"{short_w}-c{cluster_id:02d}"
        labels.update(
            {
                "cloud.google.com/gce-topology-block": f"{short_w}-blk-{block_id:02d}",
                "cloud.google.com/gke-tpu-partition-4x4x4-id": c_tag,
                "cloud.google.com/gke-tpu-partition-2x4x4-id": f"{c_tag}-p244-{rack_id // 2}",
                RACK_LEVEL: f"{c_tag}-p224-{rack_id}",
                "cloud.google.com/gke-tpu-partition-2x2x2-id": f"{c_tag}-p222-{local_idx // 2}",
                "cloud.google.com/gke-tpu-partition-2x2x1-id": f"{c_tag}-p221-{node:02d}",
            }
        )
    capacity = {
        "cpu": str(NODE_CPU),
        "memory": f"{NODE_MEM_GI}Gi",
        "pods": str(NODE_PODS),
        TPU_RESOURCE: str(NODE_TPU),
    }
    return {
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {
            "name": name,
            "uid": det_uid(f"{worker.name}:node:{name}"),
            "labels": labels,
            "annotations": {
                "kwok.x-k8s.io/node": "fake",
                "node.alpha.kubernetes.io/ttl": "0",
                "kueue-optimizer.gke.io/node-cpu": str(NODE_CPU),
                "kueue-optimizer.gke.io/node-memory": f"{NODE_MEM_GI}Gi",
                "kueue-optimizer.gke.io/node-pods": str(NODE_PODS),
                "kueue-optimizer.gke.io/node-accel-resource": TPU_RESOURCE,
                "kueue-optimizer.gke.io/node-accel-count": str(NODE_TPU),
            },
        },
        "spec": {},
        "status": {
            "capacity": dict(capacity),
            "allocatable": dict(capacity),
            "conditions": [_ready_condition(True)],
        },
    }


def make_topology() -> JsonObj:
    return _kueue_object(
        "Topology", "topo", DEFAULT_TOPOLOGY, spec={"levels": [{"nodeLabel": lbl} for lbl in TOPOLOGY_LEVELS]}
    )


def make_flavor(
    name: str = DEFAULT_FLAVOR,
    *,
    with_topology: bool = False,
    accel_label: str = DEFAULT_ACCEL_LABEL,
) -> JsonObj:
    spec: JsonObj = {"nodeLabels": {ACCEL_NODE_LABEL: accel_label, "type": "kwok"}}
    if with_topology:
        spec["topologyName"] = DEFAULT_TOPOLOGY
    return _kueue_object("ResourceFlavor", "rf", name, spec=spec)


def make_priority_class(name: str, value: int) -> JsonObj:
    return _kueue_object("WorkloadPriorityClass", "wpc", name, value=value)


def node_quota(num_nodes: int) -> dict[str, int]:
    """Quota keyword arguments (`tpu_quota` / `cpu_quota` / `mem_gi_quota`) worth `num_nodes` standard nodes."""
    return {
        "tpu_quota": num_nodes * NODE_TPU,
        "cpu_quota": num_nodes * NODE_CPU,
        "mem_gi_quota": num_nodes * NODE_MEM_GI,
    }


# Quota keyword arguments for ClusterQueues that own no nominal quota and live purely off their Cohort.
ZERO_QUOTA = node_quota(0)


def _resource_group(*, tpu_quota: int, cpu_quota: int, mem_gi_quota: int, flavor_name: str) -> JsonObj:
    return {
        "coveredResources": ["cpu", "memory", TPU_RESOURCE],
        "flavors": [
            {
                "name": flavor_name,
                "resources": [
                    {"name": "cpu", "nominalQuota": str(cpu_quota)},
                    {"name": "memory", "nominalQuota": f"{mem_gi_quota}Gi"},
                    {"name": TPU_RESOURCE, "nominalQuota": str(tpu_quota)},
                ],
            }
        ],
    }


def make_cohort(name: str, *, tpu_quota: int = 0, cpu_quota: int = 0, mem_gi_quota: int = 0) -> JsonObj:
    group = _resource_group(
        tpu_quota=tpu_quota, cpu_quota=cpu_quota, mem_gi_quota=mem_gi_quota, flavor_name=DEFAULT_FLAVOR
    )
    return _kueue_object("Cohort", "cohort", name, spec={"resourceGroups": [group]})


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
    fair_sharing_weight: str | None = None,
    admission_checks: list[str] | None = None,
    admission_mode: str | None = None,
) -> JsonObj:
    spec: JsonObj = {
        "namespaceSelector": {},
        "queueingStrategy": queueing_strategy,
        "preemption": {
            "withinClusterQueue": within_cq,
            "reclaimWithinCohort": reclaim_within_cohort,
        },
        "resourceGroups": [
            _resource_group(
                tpu_quota=tpu_quota, cpu_quota=cpu_quota, mem_gi_quota=mem_gi_quota, flavor_name=flavor_name
            )
        ],
    }
    if cohort_name:
        spec["cohortName"] = cohort_name
    if fair_sharing_weight is not None:
        spec["fairSharing"] = {"weight": str(fair_sharing_weight)}
    if admission_checks:
        spec["admissionChecksStrategy"] = {"admissionChecks": [{"name": ac} for ac in admission_checks]}
    if admission_mode:
        spec["admissionScope"] = {"admissionMode": admission_mode}
    return _kueue_object("ClusterQueue", "cq", name, spec=spec)


def make_local_queue(name: str, cluster_queue: str, *, fair_sharing_weight: str | None = None) -> JsonObj:
    spec: JsonObj = {"clusterQueue": cluster_queue}
    if fair_sharing_weight is not None:
        spec["fairSharing"] = {"weight": str(fair_sharing_weight)}
    return {
        "apiVersion": KUEUE_API_VERSION,
        "kind": "LocalQueue",
        "metadata": {
            "name": name,
            "namespace": DEFAULT_NS,
            "uid": det_uid(f"lq:{DEFAULT_NS}/{name}"),
        },
        "spec": spec,
    }


def make_multikueue_cluster(cluster_name: str, *, outage: bool | None = None) -> JsonObj:
    """Build a `MultiKueueCluster` for a worker.

    `outage` adds the replay annotation that takes the worker's API server down (`True`) or brings it back
    (`False`) when the object is replayed as a post-t0 `Update`; leave it `None` for the initial registration.
    """
    obj = _kueue_object(
        "MultiKueueCluster",
        "mkc",
        cluster_name,
        spec={
            "clusterSource": {
                "kubeConfig": {
                    "location": f"multikueue-{cluster_name}-kubeconfig",
                    "locationType": "Secret",
                }
            }
        },
    )
    if outage is not None:
        obj["metadata"]["annotations"] = {"kueue-optimizer.gke.io/cluster-outage": "true" if outage else "false"}
    return obj


def make_multikueue_config(name: str, clusters: Iterable[str]) -> JsonObj:
    return _kueue_object("MultiKueueConfig", "mkcfg", name, spec={"clusters": list(clusters)})


def make_admission_check(name: str = DEFAULT_AC_NAME, config_name: str = DEFAULT_MK_CFG_NAME) -> JsonObj:
    return _kueue_object(
        "AdmissionCheck",
        "ac",
        name,
        spec={
            "controllerName": MULTIKUEUE_CONTROLLER,
            "parameters": {
                "apiGroup": "kueue.x-k8s.io",
                "kind": "MultiKueueConfig",
                "name": config_name,
            },
        },
    )


# ---------------------------------------------------------------------------------------------------------------------
# Standard per-cluster infra
# ---------------------------------------------------------------------------------------------------------------------


def _shared_kueue_objects(
    *,
    with_topology: bool,
    flavor_name: str,
    accel_label: str,
    priority_classes: Sequence[tuple[str, int]],
) -> list[JsonObj]:
    """Namespace, optional Topology, ResourceFlavor, and WorkloadPriorityClasses common to every cluster."""
    return [
        make_namespace(),
        *([make_topology()] if with_topology else []),
        make_flavor(flavor_name, with_topology=with_topology, accel_label=accel_label),
        *[make_priority_class(pc_name, pc_value) for pc_name, pc_value in priority_classes],
    ]


def add_worker_base_infra(
    worker: ClusterEvents,
    *,
    num_nodes: int,
    with_topology: bool = False,
    flavor_name: str = DEFAULT_FLAVOR,
    accel_label: str = DEFAULT_ACCEL_LABEL,
    priority_classes: Sequence[tuple[str, int]] = DEFAULT_PRIORITY_CLASSES,
    config_obj: JsonObj | None = None,
) -> None:
    """Add a worker's Nodes and Kueue prerequisites, leaving ClusterQueues / LocalQueues to the caller."""
    if config_obj is not None:
        worker.add_infra(config_obj)
    worker.add_infra(
        *[make_node(worker, i, with_topology=with_topology, accel_label=accel_label) for i in range(num_nodes)],
        *_shared_kueue_objects(
            with_topology=with_topology,
            flavor_name=flavor_name,
            accel_label=accel_label,
            priority_classes=priority_classes,
        ),
    )


def add_standard_worker_infra(
    worker: ClusterEvents,
    *,
    num_nodes: int,
    with_topology: bool = False,
    flavor_name: str = DEFAULT_FLAVOR,
    accel_label: str = DEFAULT_ACCEL_LABEL,
    cq_name: str = DEFAULT_CQ,
    lq_name: str = DEFAULT_LQ,
    cq_quota_nodes: int | None = None,
    queueing_strategy: str = "BestEffortFIFO",
    within_cq: str = "Never",
    priority_classes: Sequence[tuple[str, int]] = DEFAULT_PRIORITY_CLASSES,
    config_obj: JsonObj | None = None,
) -> None:
    """Add worker base infra plus one ClusterQueue / LocalQueue pair.

    The ClusterQueue quota covers `cq_quota_nodes` standard nodes (default: all `num_nodes`).
    """
    add_worker_base_infra(
        worker,
        num_nodes=num_nodes,
        with_topology=with_topology,
        flavor_name=flavor_name,
        accel_label=accel_label,
        priority_classes=priority_classes,
        config_obj=config_obj,
    )
    worker.add_infra(
        make_cluster_queue(
            cq_name,
            **node_quota(num_nodes if cq_quota_nodes is None else cq_quota_nodes),
            flavor_name=flavor_name,
            queueing_strategy=queueing_strategy,
            within_cq=within_cq,
        ),
        make_local_queue(lq_name, cq_name),
    )


def add_manager_base_infra(
    management: ClusterEvents,
    worker_names: Iterable[str],
    *,
    with_topology: bool = False,
    priority_classes: Sequence[tuple[str, int]] = DEFAULT_PRIORITY_CLASSES,
    config_obj: JsonObj | None = None,
) -> None:
    """Add management Kueue prerequisites and the default MultiKueue wiring for `worker_names` (0 Nodes).

    Registers one `MultiKueueCluster` per worker behind `DEFAULT_MK_CFG_NAME` / `DEFAULT_AC_NAME`, leaving
    ClusterQueues / LocalQueues to the caller.
    """
    worker_names = list(worker_names)
    if config_obj is not None:
        management.add_infra(config_obj)
    management.add_infra(
        *_shared_kueue_objects(
            with_topology=with_topology,
            flavor_name=DEFAULT_FLAVOR,
            accel_label=DEFAULT_ACCEL_LABEL,
            priority_classes=priority_classes,
        ),
        *[make_multikueue_cluster(name) for name in worker_names],
        make_multikueue_config(DEFAULT_MK_CFG_NAME, worker_names),
        make_admission_check(),
    )


def add_standard_manager_infra(
    management: ClusterEvents,
    worker_names: Iterable[str],
    *,
    tpu_quota: int,
    with_topology: bool = False,
    queueing_strategy: str = "BestEffortFIFO",
    within_cq: str = "Never",
    priority_classes: Sequence[tuple[str, int]] = DEFAULT_PRIORITY_CLASSES,
    config_obj: JsonObj | None = None,
) -> None:
    """Add management base infra plus the default `cq-mk` / `lq-mk` pair gated by the MultiKueue AdmissionCheck."""
    add_manager_base_infra(
        management,
        worker_names,
        with_topology=with_topology,
        priority_classes=priority_classes,
        config_obj=config_obj,
    )
    management.add_infra(
        make_cluster_queue(
            DEFAULT_CQ,
            tpu_quota=tpu_quota,
            cpu_quota=MANAGER_CQ_CPU_QUOTA,
            mem_gi_quota=MANAGER_CQ_MEM_GI_QUOTA,
            queueing_strategy=queueing_strategy,
            within_cq=within_cq,
            admission_checks=[DEFAULT_AC_NAME],
        ),
        make_local_queue(DEFAULT_LQ, DEFAULT_CQ),
    )


def add_node_failure(
    worker: ClusterEvents,
    node: int,
    *,
    offset_sec: float,
    taint_key: str,
    taint_effect: str,
    mark_not_ready: bool = True,
) -> None:
    """Replay an `Update` at `offset_sec` that marks a worker node unschedulable, appends a taint,
    and optionally marks it `Ready=False` (`mark_not_ready=True`).

    Set `mark_not_ready=False` to inject a taint-only `NoExecute` failure (`Ready=True` without the
    `node-failed` annotation) so replay exercises `TaintManagerEviction` rather than `NodeFailure`.
    The updated Node is derived from the most recent Node event in the worker's infra, preserving
    its exact labels, capacity, and any pre-existing taints.
    """
    name = worker.node_name(node)
    prior = next(
        (
            ev["payload"]
            for ev in reversed(worker.infra)
            if ev["payload"].get("kind") == "Node" and ev["payload"]["metadata"]["name"] == name
        ),
        None,
    )
    if prior is None:
        raise ValueError(f"{worker.name}: cannot fail node '{name}' before the worker's infra defines it")
    failed = copy.deepcopy(prior)
    spec = dict(failed.get("spec") or {})
    spec["unschedulable"] = True
    taints = [dict(t) for t in (spec.get("taints") or [])]
    new_taint = {"key": taint_key, "effect": taint_effect}
    if new_taint not in taints:
        taints.append(new_taint)
    spec["taints"] = taints
    failed["spec"] = spec
    if mark_not_ready:
        failed["metadata"]["annotations"]["kueue-optimizer.gke.io/node-failed"] = "true"
        failed["status"]["conditions"] = [_ready_condition(False)]
    worker.add_infra(failed, offset_sec=offset_sec, event_type="Update")


# ---------------------------------------------------------------------------------------------------------------------
# workflows.json / execution-time.json builders
# ---------------------------------------------------------------------------------------------------------------------


class _OwnerKind(NamedTuple):
    workload_prefix: str  # Prefix of the Kueue `Workload` name generated for the owner object.
    api_version: str
    uid_prefix: str  # Seed prefix of the owner object's deterministic UID.


_OWNER_KINDS = {
    "JobSet": _OwnerKind("jobset", "jobset.x-k8s.io/v1alpha2", "js"),
    "Job": _OwnerKind("job", "batch/v1", "job"),
    "Pod": _OwnerKind("pod", "v1", "pod"),
}


def _owner_kind(object_kind: str) -> _OwnerKind:
    if object_kind not in _OWNER_KINDS:
        raise ValueError(f"Unsupported object_kind {object_kind!r}; expected one of {sorted(_OWNER_KINDS)}")
    return _OWNER_KINDS[object_kind]


def _workload_name(object_kind: str, name: str) -> str:
    """Name of the Kueue `Workload` that Kueue derives for an owner object (`<kind>-<owner>-<5-hex hash>`)."""
    wl_hash = hashlib.sha256(f"{DEFAULT_NS}/{name}".encode("utf-8")).hexdigest()[:5]
    base = f"{_owner_kind(object_kind).workload_prefix}-{name}"[:57].rstrip("-")
    return f"{base}-{wl_hash}"


def _workflow_object(
    *,
    name: str,
    ts_create: str,
    duration_sec: float | None,
    lq: str,
    prio: str,
    object_kind: str,
    managed_by_multikueue: bool,
    num_pods: int,
    tas_required_level: str | None,
    accel_label: str,
    suspend: bool,
    tas_preferred_level: str | None = None,
    never_ready: bool = False,
    true_duration_sec: float | None = None,
    is_infinite: bool = False,
) -> JsonObj:
    """Build the `JobSet` / `Job` / `Pod` owner object replayed for one workflow."""
    kind = _owner_kind(object_kind)
    labels: dict[str, str] = {
        "kueue.x-k8s.io/queue-name": lq,
        "kueue.x-k8s.io/priority-class": prio,
    }
    top_anns: dict[str, str] = {}
    pod_anns: dict[str, str] = {}
    if not never_ready:
        if duration_sec is None:
            raise ValueError(f"workflow '{name}' requires duration_sec when never_ready=False")
        dur_str = _fmt_dur_str(duration_sec)
        top_anns["kueue-optimizer.gke.io/pod-execution-time-seconds"] = dur_str
        pod_anns["kueue-optimizer.gke.io/pod-execution-time-seconds"] = dur_str
    if is_infinite:
        top_anns["kueue-optimizer.gke.io/infinite-duration"] = "true"
        pod_anns["kueue-optimizer.gke.io/infinite-duration"] = "true"
    if tas_required_level:
        pod_anns["kueue.x-k8s.io/podset-required-topology"] = tas_required_level
    if tas_preferred_level:
        pod_anns["kueue.x-k8s.io/podset-preferred-topology"] = tas_preferred_level
    if never_ready:
        top_anns["kueue-optimizer.gke.io/pod-never-ready"] = "true"
        pod_anns["kueue-optimizer.gke.io/pod-never-ready"] = "true"
    if true_duration_sec is not None:
        top_anns["kueue-optimizer.gke.io/true-execution-time-seconds"] = _fmt_dur_str(true_duration_sec)

    metadata: JsonObj = {
        "name": name,
        "namespace": DEFAULT_NS,
        "uid": det_uid(f"{kind.uid_prefix}:{DEFAULT_NS}/{name}"),
        "creationTimestamp": ts_create,
        "labels": labels,
        "annotations": top_anns,
    }
    pod_spec: JsonObj = {
        "restartPolicy": "Never",
        "tolerations": [dict(KWOK_FAKE_TOLERATION)],
        "nodeSelector": {ACCEL_NODE_LABEL: accel_label},
        "containers": [
            {
                "name": "worker",
                "image": "registry.k8s.io/pause:3.10",
                "resources": {"requests": dict(POD_REQUESTS), "limits": dict(POD_REQUESTS)},
            }
        ],
    }

    if object_kind == "Pod":
        labels["kueue.x-k8s.io/managed"] = "true"
        metadata["annotations"] = {**top_anns, **pod_anns}
        if suspend:
            pod_spec["schedulingGates"] = [{"name": "kueue.x-k8s.io/admission"}]
        return {"apiVersion": kind.api_version, "kind": object_kind, "metadata": metadata, "spec": pod_spec}

    pod_template = {"metadata": {"annotations": dict(pod_anns)}, "spec": pod_spec}
    if object_kind == "Job":
        spec: JsonObj = {
            "suspend": suspend,
            "parallelism": num_pods,
            "completions": num_pods,
            "backoffLimit": JOB_BACKOFF_LIMIT,
            "completionMode": "Indexed",
            "template": pod_template,
        }
    else:
        spec = {
            "suspend": suspend,
            "replicatedJobs": [
                {
                    "name": "w",
                    "replicas": 1,
                    "template": {
                        "metadata": {},
                        "spec": {
                            "parallelism": num_pods,
                            "completions": num_pods,
                            "backoffLimit": JOB_BACKOFF_LIMIT,
                            "template": pod_template,
                        },
                    },
                }
            ],
        }
    if managed_by_multikueue:
        spec["managedBy"] = MULTIKUEUE_CONTROLLER
    return {"apiVersion": kind.api_version, "kind": object_kind, "metadata": metadata, "spec": spec}


def _add_workflow(
    cluster: ClusterEvents,
    obj: JsonObj,
    *,
    state: str,
    lq: str,
    event_ts: str | None = None,
) -> None:
    """Append the `workflows.json` `New` event that submits an owner object to `cluster`."""
    ts_create = obj["metadata"]["creationTimestamp"]
    cluster.workflows.append(
        {
            "timestamp": event_ts if event_ts is not None else ts_create,
            "eventType": "New",
            "clusterName": cluster.name,
            "workloadState": state,
            "payload": {
                "clusterName": cluster.name,
                "objectKind": obj["kind"],
                "name": obj["metadata"]["name"],
                "namespace": DEFAULT_NS,
                "creationTime": ts_create,
                "localQueueName": lq,
                "object": obj,
            },
        }
    )


def _add_exec_record(cluster: ClusterEvents, ts: str, event_type: str, payload: JsonObj) -> None:
    """Append one `execution-time.json` record for `cluster`."""
    cluster.exec_times.append(
        {
            "timestamp": ts,
            "eventType": event_type,
            "clusterName": cluster.name,
            "workloadState": "Admitted",
            "payload": payload,
        }
    )


def _owner_fields(object_kind: str, name: str, lq: str, cq: str) -> JsonObj:
    """Workload identity block shared by every `execution-time.json` payload."""
    return {
        "workloadName": _workload_name(object_kind, name),
        "namespace": DEFAULT_NS,
        "ownerKind": object_kind,
        "ownerName": name,
        "ownerAPIVersion": _owner_kind(object_kind).api_version,
        "localQueueName": lq,
        "clusterQueueName": cq,
    }


def _completion_fields(end_ts: str, duration_sec: float) -> JsonObj:
    return {
        "endTime": end_ts,
        "executionDurationSeconds": float(duration_sec),
        "executionDuration": f"{_fmt_dur_str(duration_sec)}s",
    }


def add_scheduled_workflow(
    cluster: ClusterEvents,
    *,
    name: str,
    arrival_sec: float,
    duration_sec: float | None = None,
    prio: str,
    lq: str = DEFAULT_LQ,
    cq: str = DEFAULT_CQ,
    object_kind: str = "JobSet",
    num_pods: int = 1,
    tas_required_level: str | None = None,
    tas_preferred_level: str | None = None,
    accel_label: str = DEFAULT_ACCEL_LABEL,
    never_ready: bool = False,
    true_duration_sec: float | None = None,
    partial_timeout_sec: float | None = None,
) -> None:
    """Submit a suspended workflow to `cluster` at `arrival_sec`, running for `duration_sec` once admitted.

    Workflows submitted to the management cluster are `managedBy` MultiKueue; worker-local ones are not. A
    `never_ready` workflow carries `pod-never-ready: "true"` and emits a `PartialExecution` (`PodsReadyTimeout`)
    record in `execution-time.json` so loader duration lookup resolves cleanly without missing-duration warnings.
    """
    if not never_ready and duration_sec is None:
        raise ValueError(f"workflow '{name}' requires duration_sec when never_ready=False")
    ts_create = fmt_ts(arrival_sec)
    obj = _workflow_object(
        name=name,
        ts_create=ts_create,
        duration_sec=duration_sec,
        lq=lq,
        prio=prio,
        object_kind=object_kind,
        managed_by_multikueue=cluster.name == MANAGEMENT,
        num_pods=num_pods,
        tas_required_level=tas_required_level,
        tas_preferred_level=tas_preferred_level,
        accel_label=accel_label,
        suspend=True,
        never_ready=never_ready,
        true_duration_sec=true_duration_sec,
    )
    _add_workflow(cluster, obj, state="NotAdmitted", lq=lq)
    if never_ready:
        partial_dur = float(
            partial_timeout_sec
            if partial_timeout_sec is not None
            else (duration_sec if duration_sec is not None else (true_duration_sec or 10.0))
        )
        ts_end = fmt_ts(arrival_sec + partial_dur)
        pl: JsonObj = {
            "executionType": "Partial",
            "clusterName": cluster.name,
            **_owner_fields(object_kind, name, lq, cq),
            "creationTime": ts_create,
            "admittedTime": ts_create,
            **_completion_fields(ts_end, partial_dur),
            "preempted": False,
            "interruptionReason": "PodsReadyTimeout",
            "reason": "PodsReadyTimeout",
            "priorityClassName": prio,
        }
        if true_duration_sec is not None:
            pl["trueDurationSeconds"] = float(true_duration_sec)
        _add_exec_record(cluster, ts_end, "PartialExecution", pl)
        return
    assert duration_sec is not None
    ts_end = fmt_ts(arrival_sec + duration_sec)
    _add_exec_record(
        cluster,
        ts_end,
        "FullExecution",
        {
            "executionType": "Full",
            "clusterName": cluster.name,
            **_owner_fields(object_kind, name, lq, cq),
            "creationTime": ts_create,
            "admittedTime": ts_create,
            **_completion_fields(ts_end, duration_sec),
            "preempted": False,
            "priorityClassName": prio,
        },
    )


def _add_t0_exec_records(cluster: ClusterEvents, admitted: JsonObj, finish_sec: float | None) -> None:
    """Append the t0 `Admitted` record and, for workloads that finish, the matching `FullExecution` record."""
    _add_exec_record(cluster, fmt_ts(0.0), "Admitted", admitted)
    if finish_sec is None:
        return
    t_end = fmt_ts(finish_sec)
    full = {
        **admitted,
        "executionType": "Full",
        **_completion_fields(t_end, finish_sec),
        "reason": "Succeeded",
        "message": "t0 workload completed",
    }
    _add_exec_record(cluster, t_end, "FullExecution", full)


def _add_t0_pod(
    worker: ClusterEvents,
    *,
    pod_name: str,
    namespace: str,
    node: int,
    finish_sec: float | None,
    owner_fields: JsonObj | None = None,
) -> None:
    """Pin one already-running Pod onto a worker node at t0 and, if it finishes, delete it at `finish_sec`."""
    t_start = fmt_ts(0.0)
    pod_ref = {"apiVersion": "v1", "kind": "Pod", "name": pod_name, "namespace": namespace}
    worker.add_infra(
        {
            **pod_ref,
            "placement": worker.node_name(node),
            "schedulingTime": t_start,
            "firstNoticeTime": t_start,
            "resourceRequest": dict(POD_REQUESTS),
            **(owner_fields or {}),
        }
    )
    if finish_sec is not None:
        worker.add_infra(pod_ref, offset_sec=finish_sec, event_type="Deleted")


def add_t0_multikueue_workload(
    management: ClusterEvents,
    worker: ClusterEvents,
    *,
    name: str,
    remaining_sec: float,
    nodes: Iterable[int],
    prio: str,
    prio_val: int,
    lq: str = DEFAULT_LQ,
    cq: str = DEFAULT_CQ,
    object_kind: str = "JobSet",
    tas_required_level: str | None = None,
    is_infinite: bool = False,
    admitted_before_t0_sec: float = 0.0,
) -> None:
    """Emit consistent t0 MultiKueue Workload events across management and the assigned worker.

    The workload is already admitted and running at t0 with one pod pinned to each worker node index in `nodes`.
    Unless `is_infinite`, it completes (and its pods are deleted) after `remaining_sec`.
    """
    nodes = list(nodes)
    if not nodes:
        raise ValueError(f"t0 workload '{name}' must occupy at least one node on {worker.name}")
    if object_kind == "Pod" and len(nodes) != 1:
        raise ValueError(f"t0 standalone Pod workload '{name}' must occupy exactly one node, got {nodes}")
    t_event = fmt_ts(0.0)
    t_admitted = fmt_ts_offset(-max(0.0, float(admitted_before_t0_sec)))
    eff_duration_sec = INFINITE_DURATION_SEC if is_infinite else remaining_sec
    finish_sec = None if is_infinite else remaining_sec
    wl_name = _workload_name(object_kind, name)
    owner_kwargs: dict[str, Any] = {
        "name": name,
        "ts_create": t_admitted,
        "duration_sec": eff_duration_sec,
        "lq": lq,
        "prio": prio,
        "object_kind": object_kind,
        "num_pods": len(nodes),
        "tas_required_level": tas_required_level,
        "accel_label": DEFAULT_ACCEL_LABEL,
        "is_infinite": is_infinite,
    }

    # Management side: the MultiKueue-managed owner object, already admitted and assigned to the worker.
    m_obj = _workflow_object(**owner_kwargs, managed_by_multikueue=True, suspend=(object_kind == "Pod"))
    _add_workflow(management, m_obj, state="Admitted", lq=lq, event_ts=t_event)
    m_adm: JsonObj = {
        "clusterName": management.name,
        **_owner_fields(object_kind, name, lq, cq),
        "assignedClusterName": worker.name,
        "multiKueueOrigin": DEFAULT_ORIGIN,
        "creationTime": t_admitted,
        "admittedTime": t_admitted,
        "preempted": False,
        "reason": "Admitted",
        "message": f"Already running on {worker.name} at t0",
        "priorityClassName": prio,
        "priority": prio_val,
    }
    _add_t0_exec_records(management, m_adm, finish_sec)

    # Worker counterpart: JobSet/Job/Pod with multikueue-origin + prebuilt-workload-name + Pods pinned to nodes.
    w_obj = _workflow_object(**owner_kwargs, managed_by_multikueue=False, suspend=False)
    w_obj["metadata"]["labels"]["kueue.x-k8s.io/multikueue-origin"] = DEFAULT_ORIGIN
    w_obj["metadata"]["labels"]["kueue.x-k8s.io/prebuilt-workload-name"] = wl_name
    w_obj["metadata"]["annotations"]["kueue.x-k8s.io/prebuilt-workload-name"] = wl_name
    _add_workflow(worker, w_obj, state="Admitted", lq=lq, event_ts=t_event)
    w_adm = {**m_adm, "clusterName": worker.name, "prebuiltWorkloadName": wl_name}
    del w_adm["assignedClusterName"]
    _add_t0_exec_records(worker, w_adm, finish_sec)

    if object_kind == "Pod":
        pod_set_name = "main"
    elif object_kind == "Job":
        pod_set_name = "main"
    else:
        pod_set_name = "w"
    for pod_idx, node in enumerate(nodes):
        if object_kind == "Pod":
            pod_name = name
        elif object_kind == "Job":
            pod_name = f"{name}-{pod_idx}-pod"
        else:
            pod_name = f"{name}-w-0-{pod_idx}-pod"
        _add_t0_pod(
            worker,
            pod_name=pod_name,
            namespace=DEFAULT_NS,
            node=node,
            finish_sec=finish_sec,
            owner_fields={
                "workloadName": wl_name,
                "ownerKind": object_kind,
                "ownerName": name,
                "podSetName": pod_set_name,
                **({"isTAS": True} if tas_required_level else {}),
            },
        )


def add_worker_infra_pod(worker: ClusterEvents, *, pod_name: str, node: int, remaining_sec: float) -> None:
    """Emit a Class 2 non-Kueue infra pod running at t0 on a worker node until `remaining_sec`."""
    _add_t0_pod(worker, pod_name=pod_name, namespace=INFRA_POD_NS, node=node, finish_sec=remaining_sec)
