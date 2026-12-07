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

"""Shared deterministic builders and JSON Lines helpers for scenario generators.

Every helper preserves exact dictionary key ordering and JSON formatting expected by
the committed self-test (`st01`–`st98`), MultiKueue (`mk01`–`mk30`), and `sample-scrape`
scenario fixtures.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
from typing import Any


JsonObj = dict[str, Any]

DEFAULT_UTC_BASE_TIME = datetime(2026, 6, 1, 0, 0, 0, tzinfo=timezone.utc)

TOPOLOGY_LEVELS: list[str] = [
    "cloud.google.com/gce-topology-block",
    "cloud.google.com/gke-tpu-partition-4x4x4-id",
    "cloud.google.com/gke-tpu-partition-2x4x4-id",
    "cloud.google.com/gke-tpu-partition-2x2x4-id",
    "cloud.google.com/gke-tpu-partition-2x2x2-id",
    "cloud.google.com/gke-tpu-partition-2x2x1-id",
    "kubernetes.io/hostname",
]

KWOK_FAKE_TOLERATION: JsonObj = {
    "key": "kwok.x-k8s.io/node",
    "operator": "Equal",
    "value": "fake",
    "effect": "NoSchedule",
}


def det_uid(seed_str: str) -> str:
    """Return a deterministic UUID-shaped identifier derived from `seed_str`."""
    h = hashlib.sha256(seed_str.encode("utf-8")).hexdigest()[:32]
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:32]}"


def fmt_ts_offset(base_time: datetime, offset_sec: float) -> str:
    """Format `base_time + offset_sec` as RFC3339 UTC, allowing negative offsets."""
    dt = base_time + timedelta(seconds=float(offset_sec))
    if dt.microsecond:
        return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def fmt_ts(base_time: datetime, offset_sec: float) -> str:
    """Format `base_time + max(0.0, offset_sec)` as RFC3339 UTC."""
    return fmt_ts_offset(base_time, max(0.0, float(offset_sec)))


def format_jsonl(records: Sequence[Mapping[str, Any]]) -> str:
    """Serialize records into compact newline-terminated JSON Lines."""
    lines = [json.dumps(r, separators=(",", ":"), sort_keys=False) for r in records]
    return "\n".join(lines) + ("\n" if lines else "")


def write_text_if_changed(path: Path, content: str) -> bool:
    """Write `content` to `path` only if missing or changed; return True if written."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_file() and path.read_text(encoding="utf-8") == content:
        return False
    path.write_text(content, encoding="utf-8")
    return True


def make_kueue_configuration(
    *,
    fair_sharing_strategies: Iterable[str] | None = None,
    admission_fair_sharing: Mapping[str, Any] | None = None,
    wait_for_pods_ready: Mapping[str, Any] | None = None,
    multi_kueue: Mapping[str, Any] | None = None,
    feature_gates: Mapping[str, bool] | None = None,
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


def ready_condition(ready: bool | str = "True", *, message: str | None = None) -> JsonObj:
    """Build a Kubernetes `Ready` NodeCondition entry for a KWOK node."""
    ready_status = ("True" if ready else "False") if isinstance(ready, bool) else ready
    is_ready = ready_status == "True"
    default_msg = "kwok kubelet is posting ready status" if is_ready else "simulated node failure"
    return {
        "type": "Ready",
        "status": ready_status,
        "reason": "KubeletReady" if is_ready else "KubeletNotReady",
        "message": message if message is not None else default_msg,
    }


def make_kwok_node(
    *,
    name: str,
    uid: str,
    labels: Mapping[str, str],
    cpu: int,
    mem_gi: int,
    pods: int = 110,
    accel_resource: str = "google.com/tpu",
    accel_count: int | None = None,
    include_node_resource_annotations: bool = True,
    include_phase: bool = False,
    ready_status: str = "True",
    ready_message: str | None = None,
    unschedulable: bool = False,
    extra_taints: Sequence[Mapping[str, str]] | None = None,
) -> JsonObj:
    """Build a simulated KWOK `v1/Node` manifest with caller-provided labels and resource capacity."""
    annotations: dict[str, str] = {
        "kwok.x-k8s.io/node": "fake",
        "node.alpha.kubernetes.io/ttl": "0",
    }
    if include_node_resource_annotations:
        annotations["kueue-optimizer.gke.io/node-cpu"] = str(cpu)
        annotations["kueue-optimizer.gke.io/node-memory"] = f"{mem_gi}Gi"
        annotations["kueue-optimizer.gke.io/node-pods"] = str(pods)
        if accel_count is not None:
            annotations["kueue-optimizer.gke.io/node-accel-resource"] = accel_resource
            annotations["kueue-optimizer.gke.io/node-accel-count"] = str(accel_count)
    if ready_status != "True":
        annotations["kueue-optimizer.gke.io/node-failed"] = "true"

    cap: dict[str, str] = {
        "cpu": str(cpu),
        "memory": f"{mem_gi}Gi",
        "pods": str(pods),
    }
    if accel_count is not None:
        cap[accel_resource] = str(accel_count)

    spec: JsonObj = {}
    if unschedulable:
        spec["unschedulable"] = True
    if extra_taints:
        spec["taints"] = [dict(t) for t in extra_taints]

    status: JsonObj = {}
    if include_phase:
        status["phase"] = "Running"
    status["capacity"] = dict(cap)
    status["allocatable"] = dict(cap)
    status["conditions"] = [ready_condition(ready_status, message=ready_message)]

    return {
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {
            "name": name,
            "uid": uid,
            "labels": dict(labels),
            "annotations": annotations,
        },
        "spec": spec,
        "status": status,
    }
