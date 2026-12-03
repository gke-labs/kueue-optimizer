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

"""Deterministic generator for the synthetic `testscenarios/sample-scrape` benchmark.

Creates a 100% generic 20x16 (320-node, 1,280-chip) TPU v7x cluster trace with:
- 7-level GKE TPU v7x topology labels and node/partition/slice/ICI health labels.
- 4 `WorkloadPriorityClass` tiers: `low` (100), `medium` (500), `high` (1000), `herojob` (2000).
- Superslicing multi-cube `herojob` `JobSet`s (32, 64, and 128 nodes = 2, 4, and 8 cubes) and
  variable-size `low`/`medium`/`high` `JobSet`s (1, 2, 4, 8, and 16 nodes).
- 20 `ClusterQueue`s across 3 child `Cohort`s (`cohort-alpha`, `cohort-beta`, `cohort-gamma`)
  under 1 root `Cohort` (`cohort-root`), with Preemption-Based Fair Sharing enabled.
- 4,000 workloads arriving over a 6-hour window (`21,600s`), with durations spanning
  `300s` (5 min) to `7,200s` (2 hours), positively correlated with priority on average (with
  substantial overlap across tiers).
- Exact `200.00%` offered TPU load: `sum(tpus * duration) == 55,296,000` TPU-seconds
  (`2 * 1,280 TPUs * 21,600s` = `13,824,000` node-seconds).
- Intentionally suboptimal baseline Kueue configuration (`StrictFIFO`, mismatched nominal
  quotas, restrictive lending limits, aggressive reclamation, and inverted Fair Sharing weights)
  targeting ~50% baseline utilization so optimization experiments have clear headroom.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
from pathlib import Path
import random
import sys
import tempfile
from typing import Any


SEED = 20261203
BASE_TIME = datetime(2026, 9, 1, 0, 0, 0, tzinfo=timezone.utc)
WINDOW_SECONDS = 6 * 3600  # 21,600s (6 hours)

NUM_CUBES = 20
NODES_PER_CUBE = 16
TOTAL_NODES = NUM_CUBES * NODES_PER_CUBE  # 320
TPUS_PER_NODE = 4
TOTAL_TPUS = TOTAL_NODES * TPUS_PER_NODE  # 1,280
CPU_PER_NODE = 224
MEM_GI_PER_NODE = 960
PODS_PER_NODE = 110

POD_CPU_REQUEST = 220
POD_MEM_GI_REQUEST = 900

TOTAL_WORKLOADS = 4000
MIN_DURATION_SEC = 300   # 5 min
MAX_DURATION_SEC = 7200  # 2 hours
TARGET_NODE_SECONDS = 2 * TOTAL_NODES * WINDOW_SECONDS  # 13,824,000 (200.00%)
TARGET_TPU_SECONDS = TARGET_NODE_SECONDS * TPUS_PER_NODE  # 55,296,000

# 20 cubes partitioned into 3 blocks: 8 + 8 + 4 = 20 cubes (128 + 128 + 64 = 320 nodes).
BLOCK_CUBE_COUNTS = (8, 8, 4)

TOPOLOGY_NAME = "tpu-v7x-topology"
FLAVOR_NAME = "tpu-v7x-flavor"
ROOT_COHORT = "cohort-root"
LOCAL_QUEUE_NAME = "lq-default"

TOPOLOGY_LEVELS = [
    "cloud.google.com/gce-topology-block",
    "cloud.google.com/gke-tpu-partition-4x4x4-id",
    "cloud.google.com/gke-tpu-partition-2x4x4-id",
    "cloud.google.com/gke-tpu-partition-2x2x4-id",
    "cloud.google.com/gke-tpu-partition-2x2x2-id",
    "cloud.google.com/gke-tpu-partition-2x2x1-id",
    "kubernetes.io/hostname",
]

PRIORITY_CLASSES: list[tuple[str, int]] = [
    ("low", 100),
    ("medium", 500),
    ("high", 1000),
    ("herojob", 2000),
]
PRIORITY_VALUE = dict(PRIORITY_CLASSES)

KWOK_TOLERATION = {
    "key": "kwok.x-k8s.io/node",
    "operator": "Equal",
    "value": "fake",
    "effect": "NoSchedule",
}

SLICE_TOPOLOGY_BY_NODES: dict[int, str] = {
    1: "2x2x1",
    2: "2x2x2",
    4: "2x2x4",
    8: "2x4x4",
    16: "4x4x4",
    32: "4x4x8",
    64: "4x8x8",
    128: "8x8x8",
}

SINGLE_SLICE_LEVEL_BY_NODES: dict[int, str] = {
    1: "cloud.google.com/gke-tpu-partition-2x2x1-id",
    2: "cloud.google.com/gke-tpu-partition-2x2x2-id",
    4: "cloud.google.com/gke-tpu-partition-2x2x4-id",
    8: "cloud.google.com/gke-tpu-partition-2x4x4-id",
    16: "cloud.google.com/gke-tpu-partition-4x4x4-id",
}


@dataclass(frozen=True)
class QueueDef:
    name: str
    namespace: str
    cohort: str
    nominal_nodes: int
    traffic_weight: float
    hero_weight: float = 0.0


# 20 ClusterQueues grouped under 3 child cohorts (7 + 7 + 6 = 20).
# Baseline nominal quotas sum to 128 + 112 + 80 = 320 nodes (1,280 TPUs = 100% of cluster).
# Demand is intentionally skewed toward cohort-alpha (heavy) and away from cohort-gamma (light).
QUEUE_DEFS: tuple[QueueDef, ...] = (
    # cohort-alpha: 7 CQs, 128 nominal nodes (512 TPUs)
    QueueDef("cq-alpha-01", "ns-alpha-01", "cohort-alpha", 32, 14.0, hero_weight=10.0),
    QueueDef("cq-alpha-02", "ns-alpha-02", "cohort-alpha", 24, 11.0, hero_weight=8.0),
    QueueDef("cq-alpha-03", "ns-alpha-03", "cohort-alpha", 16, 9.0, hero_weight=6.0),
    QueueDef("cq-alpha-04", "ns-alpha-04", "cohort-alpha", 16, 7.0, hero_weight=0.0),
    QueueDef("cq-alpha-05", "ns-alpha-05", "cohort-alpha", 16, 6.0, hero_weight=0.0),
    QueueDef("cq-alpha-06", "ns-alpha-06", "cohort-alpha", 12, 4.0, hero_weight=0.0),
    QueueDef("cq-alpha-07", "ns-alpha-07", "cohort-alpha", 12, 3.0, hero_weight=0.0),
    # cohort-beta: 7 CQs, 112 nominal nodes (448 TPUs)
    QueueDef("cq-beta-01", "ns-beta-01", "cohort-beta", 24, 8.5, hero_weight=6.0),
    QueueDef("cq-beta-02", "ns-beta-02", "cohort-beta", 20, 7.0, hero_weight=4.0),
    QueueDef("cq-beta-03", "ns-beta-03", "cohort-beta", 16, 5.5, hero_weight=0.0),
    QueueDef("cq-beta-04", "ns-beta-04", "cohort-beta", 16, 4.5, hero_weight=0.0),
    QueueDef("cq-beta-05", "ns-beta-05", "cohort-beta", 16, 3.5, hero_weight=0.0),
    QueueDef("cq-beta-06", "ns-beta-06", "cohort-beta", 12, 2.0, hero_weight=0.0),
    QueueDef("cq-beta-07", "ns-beta-07", "cohort-beta", 8, 1.0, hero_weight=0.0),
    # cohort-gamma: 6 CQs, 80 nominal nodes (320 TPUs)
    QueueDef("cq-gamma-01", "ns-gamma-01", "cohort-gamma", 20, 4.5, hero_weight=2.0),
    QueueDef("cq-gamma-02", "ns-gamma-02", "cohort-gamma", 16, 3.5, hero_weight=0.0),
    QueueDef("cq-gamma-03", "ns-gamma-03", "cohort-gamma", 16, 2.5, hero_weight=0.0),
    QueueDef("cq-gamma-04", "ns-gamma-04", "cohort-gamma", 12, 1.5, hero_weight=0.0),
    QueueDef("cq-gamma-05", "ns-gamma-05", "cohort-gamma", 8, 1.0, hero_weight=0.0),
    QueueDef("cq-gamma-06", "ns-gamma-06", "cohort-gamma", 8, 1.0, hero_weight=0.0),
)

assert len(QUEUE_DEFS) == 20
assert sum(q.nominal_nodes for q in QUEUE_DEFS) == TOTAL_NODES


def det_uid(seed_str: str) -> str:
    h = hashlib.sha256(seed_str.encode("utf-8")).hexdigest()[:32]
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:32]}"


def fmt_ts(offset_sec: float) -> str:
    dt = BASE_TIME + timedelta(seconds=max(0.0, float(offset_sec)))
    if dt.microsecond:
        return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def fmt_duration(seconds: int) -> str:
    return f"{int(seconds)}s"


def infra_new(payload: dict[str, Any], offset_sec: float = 0.0) -> dict[str, Any]:
    return {
        "timestamp": fmt_ts(offset_sec),
        "eventType": "New",
        "payload": payload,
    }


def build_nodes() -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    node_idx = 0
    cube_idx = 0
    for block_idx, cubes_in_block in enumerate(BLOCK_CUBE_COUNTS):
        block_id = f"block-{block_idx:02d}"
        for _ in range(cubes_in_block):
            cube_id = f"b{block_idx:02d}-c{cube_idx:02d}"
            pool_name = f"tpu-v7x-pool-{cube_idx:02d}"
            for local_idx in range(NODES_PER_CUBE):
                node_name = f"tpu-node-{node_idx:03d}"
                labels = {
                    "type": "kwok",
                    "kubernetes.io/arch": "amd64",
                    "kubernetes.io/os": "linux",
                    "kubernetes.io/role": "agent",
                    "node-role.kubernetes.io/agent": "",
                    "kueue-optimizer.gke.io/node-role": "agent",
                    "kubernetes.io/hostname": node_name,
                    "cloud.google.com/gce-machine-type": "tpu7x-standard-4t",
                    "cloud.google.com/gke-tpu-accelerator": "tpu7x",
                    "cloud.google.com/gke-nodepool": pool_name,
                    # 7-level GKE TPU v7x topology labels (plus kubernetes.io/hostname above)
                    "cloud.google.com/gce-topology-block": block_id,
                    "cloud.google.com/gke-tpu-partition-4x4x4-id": cube_id,
                    "cloud.google.com/gke-tpu-partition-2x4x4-id": f"{cube_id}-p244-{local_idx // 8}",
                    "cloud.google.com/gke-tpu-partition-2x2x4-id": f"{cube_id}-p224-{local_idx // 4}",
                    "cloud.google.com/gke-tpu-partition-2x2x2-id": f"{cube_id}-p222-{local_idx // 2}",
                    "cloud.google.com/gke-tpu-partition-2x2x1-id": f"{cube_id}-p221-{local_idx:02d}",
                    # TPU node, partition, slice, and ICI health labels
                    "cloud.google.com/gke-tpu-node-health": "HEALTHY",
                    "cloud.google.com/gke-tpu-partition-4x4x4-state": "HEALTHY",
                    "cloud.google.com/gke-tpu-partition-2x4x4-state": "HEALTHY",
                    "cloud.google.com/gke-tpu-partition-2x2x4-state": "HEALTHY",
                    "cloud.google.com/gke-tpu-partition-2x2x2-state": "HEALTHY",
                    "cloud.google.com/gke-tpu-partition-2x2x1-state": "HEALTHY",
                    "cloud.google.com/gke-tpu-slice-health": "HEALTHY",
                    "cloud.google.com/gke-tpu-ici-health": "HEALTHY",
                }
                annotations = {
                    "kwok.x-k8s.io/node": "fake",
                    "node.alpha.kubernetes.io/ttl": "0",
                    "kueue-optimizer.gke.io/node-cpu": str(CPU_PER_NODE),
                    "kueue-optimizer.gke.io/node-memory": f"{MEM_GI_PER_NODE}Gi",
                    "kueue-optimizer.gke.io/node-pods": str(PODS_PER_NODE),
                    "kueue-optimizer.gke.io/node-accel-resource": "google.com/tpu",
                    "kueue-optimizer.gke.io/node-accel-count": str(TPUS_PER_NODE),
                }
                cap = {
                    "cpu": str(CPU_PER_NODE),
                    "memory": f"{MEM_GI_PER_NODE}Gi",
                    "pods": str(PODS_PER_NODE),
                    "google.com/tpu": str(TPUS_PER_NODE),
                }
                node_obj = {
                    "apiVersion": "v1",
                    "kind": "Node",
                    "metadata": {
                        "name": node_name,
                        "uid": det_uid(f"sample-scrape:node:{node_name}"),
                        "labels": labels,
                        "annotations": annotations,
                    },
                    "spec": {},
                    "status": {
                        "phase": "Running",
                        "capacity": dict(cap),
                        "allocatable": dict(cap),
                        "conditions": [
                            {
                                "type": "Ready",
                                "status": "True",
                                "reason": "KubeletReady",
                                "message": "kwok kubelet is posting ready status",
                            }
                        ],
                    },
                }
                events.append(infra_new(node_obj))
                node_idx += 1
            cube_idx += 1
    assert node_idx == TOTAL_NODES
    assert cube_idx == NUM_CUBES
    return events


def _resource_entry(
    name: str,
    nominal: str,
    *,
    lending_limit: str | None = None,
    borrowing_limit: str | None = None,
) -> dict[str, str]:
    entry: dict[str, str] = {"name": name, "nominalQuota": nominal}
    if borrowing_limit is not None:
        entry["borrowingLimit"] = borrowing_limit
    if lending_limit is not None:
        entry["lendingLimit"] = lending_limit
    return entry


def _make_flavor_resources(
    nominal_nodes: int,
    *,
    lending_nodes: int | None = None,
    borrowing_nodes: int | None = None,
) -> list[dict[str, str]]:
    if lending_nodes is not None:
        assert 0 <= lending_nodes <= nominal_nodes, f"invalid lending_nodes={lending_nodes} > nominal={nominal_nodes}"
    if borrowing_nodes is not None:
        assert borrowing_nodes >= 0
    return [
        _resource_entry(
            "cpu",
            str(nominal_nodes * CPU_PER_NODE),
            lending_limit=str(lending_nodes * CPU_PER_NODE) if lending_nodes is not None else None,
            borrowing_limit=str(borrowing_nodes * CPU_PER_NODE) if borrowing_nodes is not None else None,
        ),
        _resource_entry(
            "memory",
            f"{nominal_nodes * MEM_GI_PER_NODE}Gi",
            lending_limit=f"{lending_nodes * MEM_GI_PER_NODE}Gi" if lending_nodes is not None else None,
            borrowing_limit=f"{borrowing_nodes * MEM_GI_PER_NODE}Gi" if borrowing_nodes is not None else None,
        ),
        _resource_entry(
            "google.com/tpu",
            str(nominal_nodes * TPUS_PER_NODE),
            lending_limit=str(lending_nodes * TPUS_PER_NODE) if lending_nodes is not None else None,
            borrowing_limit=str(borrowing_nodes * TPUS_PER_NODE) if borrowing_nodes is not None else None,
        ),
    ]


def build_infra() -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []

    # Explicit Kueue controller Configuration enabling Preemption-Based Fair Sharing.
    events.append(
        infra_new(
            {
                "apiVersion": "config.kueue.x-k8s.io/v1beta2",
                "kind": "Configuration",
                "fairSharing": {
                    "preemptionStrategies": [
                        "LessThanOrEqualToFinalShare",
                        "LessThanInitialShare",
                    ],
                },
            }
        )
    )

    # 320 TPU v7x nodes
    events.extend(build_nodes())

    # 20 namespaces (1 per ClusterQueue)
    for q in QUEUE_DEFS:
        events.append(
            infra_new(
                {
                    "apiVersion": "v1",
                    "kind": "Namespace",
                    "metadata": {
                        "name": q.namespace,
                        "uid": det_uid(f"sample-scrape:ns:{q.namespace}"),
                        "labels": {
                            "kubernetes.io/metadata.name": q.namespace,
                            "kueue-optimizer.gke.io/cohort-group": q.cohort,
                        },
                    },
                }
            )
        )

    # 7-level TAS Topology and ResourceFlavor
    events.append(
        infra_new(
            {
                "apiVersion": "kueue.x-k8s.io/v1beta2",
                "kind": "Topology",
                "metadata": {
                    "name": TOPOLOGY_NAME,
                    "uid": det_uid(f"sample-scrape:topo:{TOPOLOGY_NAME}"),
                },
                "spec": {
                    "levels": [{"nodeLabel": lvl} for lvl in TOPOLOGY_LEVELS],
                },
            }
        )
    )
    events.append(
        infra_new(
            {
                "apiVersion": "kueue.x-k8s.io/v1beta2",
                "kind": "ResourceFlavor",
                "metadata": {
                    "name": FLAVOR_NAME,
                    "uid": det_uid(f"sample-scrape:rf:{FLAVOR_NAME}"),
                },
                "spec": {
                    "nodeLabels": {
                        "cloud.google.com/gke-tpu-accelerator": "tpu7x",
                        "type": "kwok",
                    },
                    "topologyName": TOPOLOGY_NAME,
                },
            }
        )
    )

    # 4 WorkloadPriorityClasses
    for pc_name, pc_val in PRIORITY_CLASSES:
        events.append(
            infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "WorkloadPriorityClass",
                    "metadata": {
                        "name": pc_name,
                        "uid": det_uid(f"sample-scrape:wpc:{pc_name}"),
                    },
                    "value": pc_val,
                }
            )
        )

    # Root cohort + 3 child cohorts (zero extra unallocated quota so nominal sums stay exact 100%).
    zero_rg = [
        {
            "coveredResources": ["cpu", "memory", "google.com/tpu"],
            "flavors": [
                {
                    "name": FLAVOR_NAME,
                    "resources": _make_flavor_resources(0),
                }
            ],
        }
    ]
    events.append(
        infra_new(
            {
                "apiVersion": "kueue.x-k8s.io/v1beta2",
                "kind": "Cohort",
                "metadata": {
                    "name": ROOT_COHORT,
                    "uid": det_uid(f"sample-scrape:cohort:{ROOT_COHORT}"),
                },
                "spec": {
                    "fairSharing": {"weight": 1},
                    "resourceGroups": zero_rg,
                },
            }
        )
    )

    # Intentionally inverted cohort Fair Sharing weights relative to offered demand:
    # cohort-alpha carries the heaviest load (~63.8% TPU-s) but gets weight 0.5, while
    # cohort-gamma carries the lightest load (~10.9% TPU-s) and gets weight 4.
    cohort_weights = {"cohort-alpha": "0.5", "cohort-beta": "1", "cohort-gamma": "4"}

    for child_cohort in ("cohort-alpha", "cohort-beta", "cohort-gamma"):
        events.append(
            infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "Cohort",
                    "metadata": {
                        "name": child_cohort,
                        "uid": det_uid(f"sample-scrape:cohort:{child_cohort}"),
                    },
                    "spec": {
                        "parentName": ROOT_COHORT,
                        "fairSharing": {"weight": cohort_weights[child_cohort]},
                        "resourceGroups": zero_rg,
                    },
                }
            )
        )

    # 20 ClusterQueues with intentionally suboptimal baseline policies:
    # - StrictFIFO causes head-of-line blocking behind queued multi-cube herojobs.
    # - reclaimWithinCohort: Any + borrowWithinCohort: LowerPriority drives heavy eviction churn.
    # - Hero queues get lower Fair Sharing weight (0.5) than non-hero queues (2).
    # - Asymmetric lendingLimit / borrowingLimit caps strand idle quota in cohort-gamma and
    #   throttle non-hero queues while keeping 128-node (512-TPU) herojobs admissible.
    for q in QUEUE_DEFS:
        nom = q.nominal_nodes
        if q.cohort == "cohort-gamma":
            lending_nodes = 0 if q.name in ("cq-gamma-05", "cq-gamma-06") else nom // 4
        else:
            lending_nodes = nom // 2
        borrowing_nodes: int | None = nom // 2 if q.hero_weight == 0 else None
        strategy = "StrictFIFO"
        preemption: dict[str, Any] = {
            "withinClusterQueue": "LowerPriority",
            "reclaimWithinCohort": "Any",
            "borrowWithinCohort": {"policy": "LowerPriority"},
        }
        cq_weight = "0.5" if q.hero_weight > 0 else "2"

        cq_obj = {
            "apiVersion": "kueue.x-k8s.io/v1beta2",
            "kind": "ClusterQueue",
            "metadata": {
                "name": q.name,
                "uid": det_uid(f"sample-scrape:cq:{q.name}"),
            },
            "spec": {
                "namespaceSelector": {},
                "queueingStrategy": strategy,
                "cohortName": q.cohort,
                "fairSharing": {"weight": cq_weight},
                "preemption": preemption,
                "resourceGroups": [
                    {
                        "coveredResources": ["cpu", "memory", "google.com/tpu"],
                        "flavors": [
                            {
                                "name": FLAVOR_NAME,
                                "resources": _make_flavor_resources(
                                    nom,
                                    lending_nodes=lending_nodes,
                                    borrowing_nodes=borrowing_nodes,
                                ),
                            }
                        ],
                    }
                ],
            },
        }
        events.append(infra_new(cq_obj))

    # 20 LocalQueues (1 per namespace)
    for q in QUEUE_DEFS:
        events.append(
            infra_new(
                {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "LocalQueue",
                    "metadata": {
                        "name": LOCAL_QUEUE_NAME,
                        "namespace": q.namespace,
                        "uid": det_uid(f"sample-scrape:lq:{q.namespace}/{LOCAL_QUEUE_NAME}"),
                    },
                    "spec": {"clusterQueue": q.name},
                }
            )
        )

    return events


def _sample_clamped_lognormal(rng: random.Random, median: float, sigma: float, low: int, high: int) -> int:
    val = rng.lognormvariate(math.log(median), sigma)
    return int(round(max(low, min(high, val))))


def _sample_arrival_sec(rng: random.Random, is_hero: bool) -> float:
    """Sample realistic wave-modulated arrival times over [0, WINDOW_SECONDS]."""
    if is_hero:
        # Spread hero jobs across [180s, 19800s] so they hit an active cluster.
        return round(rng.uniform(180.0, WINDOW_SECONDS - 1800.0), 3)
    # Rejection sampling with gentle 3-peak intensity profile over 6 hours.
    while True:
        t = rng.uniform(0.0, float(WINDOW_SECONDS))
        phase = 2.0 * math.pi * t / WINDOW_SECONDS
        intensity = 1.0 + 0.30 * math.sin(phase - 0.6) + 0.18 * math.sin(3.0 * phase)
        if rng.uniform(0.0, 1.50) <= intensity:
            return round(t, 3)


def _calibrate_durations(records: list[dict[str, Any]], rng: random.Random) -> None:
    """Adjust integer durations within [min_d, max_d] so sum(nodes * dur) == TARGET_NODE_SECONDS."""
    # Pin exact boundary exemplars so the trace spans literally [300s (5m), 7200s (2h)].
    min_low_idx = min(
        (i for i, r in enumerate(records) if r["priority"] == "low" and r["nodes"] == 1),
        key=lambda i: records[i]["duration"],
    )
    max_hero_idx = max(
        (i for i, r in enumerate(records) if r["priority"] == "herojob"),
        key=lambda i: records[i]["duration"],
    )
    records[min_low_idx]["duration"] = MIN_DURATION_SEC
    records[min_low_idx]["pinned"] = True
    records[max_hero_idx]["duration"] = MAX_DURATION_SEC
    records[max_hero_idx]["pinned"] = True

    # Smooth proportional scaling first (preserves priority ordering and overlap).
    for _ in range(12):
        cur = sum(r["nodes"] * r["duration"] for r in records)
        diff = TARGET_NODE_SECONDS - cur
        if abs(diff) <= 5000:
            break
        adjustable_sum = sum(
            r["nodes"] * r["duration"]
            for r in records
            if not r.get("pinned")
            and ((diff > 0 and r["duration"] < r["max_d"]) or (diff < 0 and r["duration"] > r["min_d"]))
        )
        assert adjustable_sum > 0, "Cannot scale durations to meet TARGET_NODE_SECONDS"
        factor = 1.0 + diff / adjustable_sum
        for r in records:
            if r.get("pinned"):
                continue
            new_d = int(round(r["duration"] * factor))
            r["duration"] = max(r["min_d"], min(r["max_d"], new_d))

    # Exact integer correction using 1-node workloads (step = +/-1 node-second).
    cur = sum(r["nodes"] * r["duration"] for r in records)
    diff = TARGET_NODE_SECONDS - cur
    one_node_indices = [i for i, r in enumerate(records) if r["nodes"] == 1 and not r.get("pinned")]
    rng.shuffle(one_node_indices)
    idx_ptr = 0
    while diff != 0:
        r = records[one_node_indices[idx_ptr % len(one_node_indices)]]
        idx_ptr += 1
        if diff > 0 and r["duration"] < r["max_d"]:
            step = min(diff, r["max_d"] - r["duration"], 5)
            r["duration"] += step
            diff -= step
        elif diff < 0 and r["duration"] > r["min_d"]:
            step = min(-diff, r["duration"] - r["min_d"], 5)
            r["duration"] -= step
            diff += step
        assert idx_ptr < len(one_node_indices) * 500, f"Exact calibration failed with residual diff={diff}"

    assert sum(r["nodes"] * r["duration"] for r in records) == TARGET_NODE_SECONDS
    for r in records:
        assert MIN_DURATION_SEC <= r["duration"] <= MAX_DURATION_SEC


def build_workloads() -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    rng = random.Random(SEED)

    all_cqs = list(QUEUE_DEFS)
    all_cq_weights = [q.traffic_weight for q in all_cqs]
    hero_cqs = [q for q in QUEUE_DEFS if q.hero_weight > 0]
    hero_cq_weights = [q.hero_weight for q in hero_cqs]

    # Exact priority counts summing to 4,000 workloads.
    specs: list[dict[str, Any]] = []

    # 36 herojob workloads — ALL use superslicing spanning multiple 16-node cubes (2, 4, or 8 cubes).
    hero_sizes = [32] * 24 + [64] * 10 + [128] * 2
    rng.shuffle(hero_sizes)
    for nodes in hero_sizes:
        # Place 128-node (8-cube = 512 TPU) superslices on the largest hero CQs in cohort-alpha.
        if nodes == 128:
            q = rng.choice([QUEUE_DEFS[0], QUEUE_DEFS[1]])
        elif nodes == 64:
            q = rng.choices(hero_cqs[:5], weights=[10, 8, 6, 5, 3], k=1)[0]
        else:
            q = rng.choices(hero_cqs, weights=hero_cq_weights, k=1)[0]
        specs.append(
            {
                "priority": "herojob",
                "nodes": nodes,
                "queue": q,
                "min_d": 900,
                "max_d": 7200,
                "duration": _sample_clamped_lognormal(rng, median=2350, sigma=0.52, low=900, high=7200),
                "arrival": _sample_arrival_sec(rng, is_hero=True),
            }
        )

    # 264 high-priority workloads (1..16 nodes).
    high_size_choices = [1, 2, 4, 8, 16]
    high_size_weights = [0.15, 0.20, 0.25, 0.25, 0.15]
    for _ in range(264):
        nodes = rng.choices(high_size_choices, weights=high_size_weights, k=1)[0]
        q = rng.choices(all_cqs, weights=all_cq_weights, k=1)[0]
        specs.append(
            {
                "priority": "high",
                "nodes": nodes,
                "queue": q,
                "min_d": 600,
                "max_d": 6600,
                "duration": _sample_clamped_lognormal(rng, median=1750, sigma=0.55, low=600, high=6600),
                "arrival": _sample_arrival_sec(rng, is_hero=False),
            }
        )

    # 1,100 medium-priority workloads (1..16 nodes).
    med_size_choices = [1, 2, 4, 8, 16]
    med_size_weights = [0.45, 0.25, 0.18, 0.09, 0.03]
    for _ in range(1100):
        nodes = rng.choices(med_size_choices, weights=med_size_weights, k=1)[0]
        q = rng.choices(all_cqs, weights=all_cq_weights, k=1)[0]
        specs.append(
            {
                "priority": "medium",
                "nodes": nodes,
                "queue": q,
                "min_d": 360,
                "max_d": 5400,
                "duration": _sample_clamped_lognormal(rng, median=920, sigma=0.58, low=360, high=5400),
                "arrival": _sample_arrival_sec(rng, is_hero=False),
            }
        )

    # 2,600 low-priority workloads (1..8 nodes).
    low_size_choices = [1, 2, 4, 8]
    low_size_weights = [0.68, 0.20, 0.09, 0.03]
    for _ in range(2600):
        nodes = rng.choices(low_size_choices, weights=low_size_weights, k=1)[0]
        q = rng.choices(all_cqs, weights=all_cq_weights, k=1)[0]
        specs.append(
            {
                "priority": "low",
                "nodes": nodes,
                "queue": q,
                "min_d": 300,
                "max_d": 3600,
                "duration": _sample_clamped_lognormal(rng, median=500, sigma=0.55, low=300, high=3600),
                "arrival": _sample_arrival_sec(rng, is_hero=False),
            }
        )

    assert len(specs) == TOTAL_WORKLOADS
    _calibrate_durations(specs, rng)

    # Sort chronologically and pin first/last arrivals to exact [0.0, 21600.0] (6h span).
    specs.sort(key=lambda r: (r["arrival"], r["queue"].name, r["priority"], -r["nodes"]))
    specs[0]["arrival"] = 0.0
    specs[-1]["arrival"] = float(WINDOW_SECONDS)

    # Verify strict average duration ordering: avg(low) < avg(medium) < avg(high) < avg(herojob),
    # and genuine overlap between every adjacent pair ("on average, but not always").
    tier_durs = {p: [r["duration"] for r in specs if r["priority"] == p] for p, _ in PRIORITY_CLASSES}
    tier_means = {p: sum(ds) / len(ds) for p, ds in tier_durs.items()}
    assert tier_means["low"] < tier_means["medium"] < tier_means["high"] < tier_means["herojob"], tier_means
    for lower, higher in (("low", "medium"), ("medium", "high"), ("high", "herojob")):
        assert max(tier_durs[lower]) > min(tier_durs[higher]), f"No overlap between {lower} and {higher}"

    wf_events: list[dict[str, Any]] = []
    exec_events: list[dict[str, Any]] = []
    res = {
        "cpu": str(POD_CPU_REQUEST),
        "memory": f"{POD_MEM_GI_REQUEST}Gi",
        "google.com/tpu": str(TPUS_PER_NODE),
    }

    for idx, r in enumerate(specs, start=1):
        q: QueueDef = r["queue"]
        prio: str = r["priority"]
        nodes: int = r["nodes"]
        dur: int = r["duration"]
        arr: float = r["arrival"]
        name = f"job-{idx:04d}"
        uid = det_uid(f"sample-scrape:jobset:{q.namespace}/{name}")
        wl_name = f"jobset-{name}-{uid[:5]}"
        arr_ts = fmt_ts(arr)
        end_ts = fmt_ts(arr + dur)
        slice_topo = SLICE_TOPOLOGY_BY_NODES[nodes]
        is_superslice = nodes > NODES_PER_CUBE

        if is_superslice:
            tas_anns = {
                "kueue.x-k8s.io/podset-required-topology": "cloud.google.com/gce-topology-block",
                "kueue.x-k8s.io/podset-slice-required-topology": "cloud.google.com/gke-tpu-partition-4x4x4-id",
                "kueue.x-k8s.io/podset-slice-size": str(NODES_PER_CUBE),
                "cloud.google.com/gke-tpu-slice-topology": slice_topo,
            }
            slice_mode = "superslice"
        else:
            tas_anns = {
                "kueue.x-k8s.io/podset-required-topology": SINGLE_SLICE_LEVEL_BY_NODES[nodes],
                "cloud.google.com/gke-tpu-slice-topology": slice_topo,
            }
            slice_mode = "cube" if nodes == NODES_PER_CUBE else "subslice"

        jobset_obj = {
            "apiVersion": "jobset.x-k8s.io/v1alpha2",
            "kind": "JobSet",
            "metadata": {
                "name": name,
                "namespace": q.namespace,
                "uid": uid,
                "creationTimestamp": arr_ts,
                "labels": {
                    "kueue.x-k8s.io/queue-name": LOCAL_QUEUE_NAME,
                    "kueue.x-k8s.io/priority-class": prio,
                    "kueue-optimizer.gke.io/slice-mode": slice_mode,
                    "kueue-optimizer.gke.io/tpu-nodes": str(nodes),
                },
                "annotations": dict(tas_anns),
            },
            "spec": {
                "suspend": True,
                "replicatedJobs": [
                    {
                        "name": "worker",
                        "replicas": 1,
                        "template": {
                            "metadata": {"annotations": dict(tas_anns)},
                            "spec": {
                                "parallelism": nodes,
                                "completions": nodes,
                                "backoffLimit": 0,
                                "template": {
                                    "metadata": {
                                        "labels": {
                                            "cloud.google.com/gke-tpu-accelerator": "tpu7x",
                                        },
                                        "annotations": dict(tas_anns),
                                    },
                                    "spec": {
                                        "restartPolicy": "Never",
                                        "nodeSelector": {
                                            "cloud.google.com/gke-tpu-accelerator": "tpu7x",
                                        },
                                        "tolerations": [dict(KWOK_TOLERATION)],
                                        "containers": [
                                            {
                                                "name": "tpu-worker",
                                                "image": "registry.k8s.io/pause:3.10",
                                                "resources": {
                                                    "requests": dict(res),
                                                    "limits": dict(res),
                                                },
                                            }
                                        ],
                                    },
                                },
                            },
                        },
                    }
                ],
            },
        }
        wf_events.append(
            {
                "timestamp": arr_ts,
                "eventType": "New",
                "workloadState": "NotAdmitted",
                "payload": {
                    "objectKind": "JobSet",
                    "name": name,
                    "namespace": q.namespace,
                    "creationTime": arr_ts,
                    "localQueueName": LOCAL_QUEUE_NAME,
                    "object": jobset_obj,
                },
            }
        )

        base_exec = {
            "workloadName": wl_name,
            "namespace": q.namespace,
            "ownerKind": "JobSet",
            "ownerName": name,
            "ownerAPIVersion": "jobset.x-k8s.io/v1alpha2",
            "localQueueName": LOCAL_QUEUE_NAME,
            "clusterQueueName": q.name,
            "priority": PRIORITY_VALUE[prio],
            "priorityClassName": prio,
            "creationTime": arr_ts,
            "admittedTime": arr_ts,
        }
        exec_events.append(
            {
                "timestamp": arr_ts,
                "eventType": "Admitted",
                "workloadState": "Admitted",
                "payload": {**base_exec, "preempted": False, "reason": "Admitted"},
            }
        )
        exec_events.append(
            {
                "timestamp": end_ts,
                "eventType": "FullExecution",
                "workloadState": "Admitted",
                "payload": {
                    "executionType": "Full",
                    **base_exec,
                    "endTime": end_ts,
                    "executionDurationSeconds": float(dur),
                    "executionDuration": fmt_duration(dur),
                    "preempted": False,
                    "reason": "Succeeded",
                },
            }
        )

    return wf_events, exec_events, specs


def _write_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    lines = [json.dumps(r, separators=(",", ":"), sort_keys=False) for r in records]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate the synthetic 320-node TPU v7x testscenarios/sample-scrape bundle."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path(__file__).resolve().parent,
        help="Destination directory for infra.json, workflows.json, and execution-time.json.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Generate into a temporary directory and fail if any committed JSONL file differs.",
    )
    args = parser.parse_args()

    out_dir: Path = args.output_dir
    infra_events = build_infra()
    wf_events, exec_events, specs = build_workloads()

    if args.check:
        expected_files = (
            ("infra.json", infra_events),
            ("workflows.json", wf_events),
            ("execution-time.json", exec_events),
        )
        drifted: list[str] = []
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            for fname, records in expected_files:
                gen_path = tmp_dir / fname
                _write_jsonl(gen_path, records)
                cur_path = out_dir / fname
                if not cur_path.exists():
                    drifted.append(f"{fname} (missing)")
                elif cur_path.read_bytes() != gen_path.read_bytes():
                    drifted.append(f"{fname} (content mismatch)")
        if drifted:
            print(
                f"DRIFT DETECTED in {out_dir}: {', '.join(drifted)}. "
                "Re-run: python3 testscenarios/sample-scrape/generate_scenario.py",
                file=sys.stderr,
            )
            sys.exit(1)
        print(f"OK: {out_dir} matches generate_scenario.py byte-for-byte (3/3 JSONL files).")
        return

    out_dir.mkdir(parents=True, exist_ok=True)
    _write_jsonl(out_dir / "infra.json", infra_events)
    _write_jsonl(out_dir / "workflows.json", wf_events)
    _write_jsonl(out_dir / "execution-time.json", exec_events)

    total_pods = sum(r["nodes"] for r in specs)
    total_tpu_s = sum(r["nodes"] * TPUS_PER_NODE * r["duration"] for r in specs)
    offered_pct = 100.0 * total_tpu_s / (TOTAL_TPUS * WINDOW_SECONDS)
    print(
        f"Generated into {out_dir}: "
        f"{TOTAL_NODES} nodes ({TOTAL_TPUS} TPUs), {len(specs)} workloads, {total_pods} pods, "
        f"{total_tpu_s:,} TPU-s ({offered_pct:.4f}% of 6h cluster capacity)."
    )
    for p, val in PRIORITY_CLASSES:
        rows = [r for r in specs if r["priority"] == p]
        ds = [r["duration"] for r in rows]
        ns = [r["nodes"] for r in rows]
        tpu_s = sum(r["nodes"] * TPUS_PER_NODE * r["duration"] for r in rows)
        print(
            f"  {p:8s} (val={val:4d}): count={len(rows):4d}, "
            f"nodes=[{min(ns)}..{max(ns)}] (avg={sum(ns)/len(ns):.2f}), "
            f"dur=[{min(ds)}s..{max(ds)}s] (avg={sum(ds)/len(ds)/60:.1f}m), "
            f"share={100.0*tpu_s/total_tpu_s:.1f}% TPU-s"
        )
    for ch in ("cohort-alpha", "cohort-beta", "cohort-gamma"):
        rows = [r for r in specs if r["queue"].cohort == ch]
        tpu_s = sum(r["nodes"] * TPUS_PER_NODE * r["duration"] for r in rows)
        nom = sum(q.nominal_nodes for q in QUEUE_DEFS if q.cohort == ch)
        print(
            f"  {ch:12s}: nominal={nom:3d}n ({100.0*nom/TOTAL_NODES:.1f}%), "
            f"count={len(rows):4d}, offered={100.0*tpu_s/total_tpu_s:.1f}% TPU-s"
        )


if __name__ == "__main__":
    main()
