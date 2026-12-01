# Agent Execution Guide — `testscenarios/full-anonymization-dual-flavor-tas-t0`

## 1. Scenario Purpose & Anonymization Coverage

End-to-end **`--full-anonymization` scrape-and-replay round-trip** test scenario exercising **dual heterogeneous `ResourceFlavor`s (`TPU TAS` + `CPU-only`), pre-admitted `t0` `PodGroup` state with `podSetAssignments[].flavors`, `Topology`-aware scheduling, and preserved non-Kueue `infra-pods`**:

- **Cluster Topology**: `8` simulated KWOK nodes split into `2` hardware pools:
  - `kwok-node-0`..`kwok-node-3` (`pool-hw=tpu-v7x`): `4` `google.com/tpu`, `16` CPU, `64Gi` memory each, carrying 7-level GKE TPU topology labels (`tas-7level-tree`: `b00-c00-p222-0` on nodes `0..1`, `b00-c00-p222-1` on nodes `2..3`).
  - `kwok-node-4`..`kwok-node-7` (`pool-hw=cpu-gen4`): `32` CPU, `128Gi` memory, `0` TPU each.
- **Protected vs. Preserved Entities**:
  - **`Topology`**: `tas-7level-tree` (`spec.levels` topology keys remain intact; domain node labels remain functional for TAS placement).
  - **`ResourceFlavor`s (Anonymized)**: `rf-tpu-tas` (bound to `tas-7level-tree` and `pool-hw=tpu-v7x`) and `rf-cpu-gen4` (`pool-hw=cpu-gen4`).
  - **`ClusterQueue`s & `LocalQueue`s (Anonymized)**:
    - `cq-vision-tas` (`StrictFIFO`, `rf-tpu-tas`: `16` TPU / `64` CPU / `256Gi`) <- `tenant-vision-tas/lq-vision-jobs`.
    - `cq-cpu-etl` (`BestEffortFIFO`, `rf-cpu-gen4`: `96` CPU / `384Gi`) <- `tenant-cpu-batch/lq-etl-jobs`.
  - **Tenant vs. System `Namespace`s**:
    - `tenant-vision-tas` (`team=vision-lab`) and `tenant-cpu-batch` (`team=data-platform`) MUST be anonymized to `h-<32hex>`.
    - `"infra-pods"` MUST remain **plaintext `"infra-pods"`** while its pod name `bg-monitor-agent-0` IS anonymized to `h-<32hex>`.
  - **`t0` State & Arrivals**:
    - Pre-admitted `t0` TAS `PodGroup` `pg-t0-vision-0` (`2` pods on `kwok-node-0..1` = `b00-c00-p222-0`, `14s` remaining, `podSetAssignments[].flavors` referencing `rf-tpu-tas`, sensitive labels `owner=maya-vision`, `team=vision-lab`, `project=foundation-vit-v3`).
    - Pre-existing non-Kueue pod `bg-monitor-agent-0` in `infra-pods` on `kwok-node-7` (`32` CPU / `64Gi`, `20s`).
    - `2` arriving TAS `JobSet`s (`vis-train-0` at `t=1.0s`, `vis-train-1` at `t=1.2s`, `2` pods × `4` TPU, `12s`, `ReplicatedJob` `rj-vit-trainer`, required topology `cloud.google.com/gke-tpu-partition-2x2x2-id`).
    - `4` arriving CPU `Job`s (`etl-batch-0..3` at `t=2.0s, 2.2s, 2.4s, 4.0s`, `2` pods × `16` CPU, `12s`, labels `owner=liam-data`, `team=data-platform`, `project=clickstream-etl`).

---

## 2. Step-by-Step Round-Trip Protocol (Two Isolated `kueue-optimizer` Chambers)

> **Chamber Isolation & Host Scaling Note**: Run Chamber A and Chamber B in separate `kueue-optimizer` chambers with `--no-skip-initial-offset` so the `t0..t=1s` initial occupancy gap is preserved verbatim. Wait patiently if the autoscaled GKE host cluster spins up nodes when creating chambers.

```bash
# 0. Fast offline schema & t0 timeline check (<1s):
python3 deploy/scripts/testrunner.py testscenarios/full-anonymization-dual-flavor-tas-t0 \
  --no-skip-initial-offset --dry-run

# 1. Run Original Chamber A and scrape with --scrape-full-anonymization + dictionary export:
rm -rf /tmp/fa-tas-anon /tmp/fa-tas-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/full-anonymization-dual-flavor-tas-t0 \
  --no-skip-initial-offset \
  --namespace kueue-optimizer-chamber-fa-tas-orig \
  --port 16503 \
  --scrape-output-dir /tmp/fa-tas-anon \
  --scrape-full-anonymization \
  --scrape-dictionary-file /tmp/fa-tas-dict.txt | tee /tmp/fa-tas-orig.log

# 2. Verify zero plaintext leaks, preserved 'infra-pods', anonymized flavors, and dictionary:
python3 - <<'PY'
from pathlib import Path
leaked_tokens = [
    "rf-tpu-tas", "rf-cpu-gen4", "cq-vision-tas", "cq-cpu-etl",
    "lq-vision-jobs", "lq-etl-jobs", "tenant-vision-tas", "tenant-cpu-batch",
    "pg-t0-vision-0", "bg-monitor-agent-0", "vis-train-0", "vis-train-1",
    "etl-batch-0", "rj-vit-trainer", "maya-vision", "vision-lab",
    "foundation-vit-v3", "liam-data", "data-platform", "clickstream-etl",
]
infra_txt = Path("/tmp/fa-tas-anon/infra.json").read_text(encoding="utf-8")
wf_txt = Path("/tmp/fa-tas-anon/workflows.json").read_text(encoding="utf-8")
exec_txt = Path("/tmp/fa-tas-anon/execution-time.json").read_text(encoding="utf-8")
all_txt = "\n".join((infra_txt, wf_txt, exec_txt))
leaks = [t for t in leaked_tokens if t in all_txt]
assert not leaks, f"Plaintext leak(s) found: {leaks}"
assert '"namespace":"infra-pods"' in infra_txt, "System namespace infra-pods must stay plaintext!"
dict_lines = Path("/tmp/fa-tas-dict.txt").read_text(encoding="utf-8").splitlines()
mapped = {line.split(" ", 1)[1] for line in dict_lines if " " in line}
assert {"rf-tpu-tas", "rf-cpu-gen4", "cq-vision-tas", "cq-cpu-etl", "tenant-vision-tas", "bg-monitor-agent-0"} <= mapped
assert "infra-pods" not in mapped, "Preserved system namespace infra-pods should not be anonymized"
print(f"OK: 0 leaks; infra-pods preserved; dictionary has {len(dict_lines)} mappings.")
PY

# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/fa-tas-anon --no-skip-initial-offset --dry-run
python3 deploy/scripts/testrunner.py /tmp/fa-tas-anon \
  --no-skip-initial-offset \
  --namespace kueue-optimizer-chamber-fa-tas-anon \
  --port 16504 | tee /tmp/fa-tas-anon.log

# 4. Verify zero leftover chambers:
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```

---

## 3. Expected Metrics & A/B Consistency Criteria (`Original` vs. `Anonymized Replay`)

| Metric / Report Section | Expected Healthy Band (Chamber A Original ≈ Chamber B Anonymized Replay) |
| :--- | :--- |
| **`t0` Bootstrapping Outline** | `Initial Usage at Start: 3 running pod(s) (1 pre-admitted Kueue PodGroup workload(s) [2 pod(s)] + 1 non-Kueue pod(s) in 'infra-pods')` across `3/8` nodes (`kwok-node-0, kwok-node-1, kwok-node-7`) in BOTH Chamber A and Chamber B |
| **Lifecycle Completion** | `Workloads Status: admitted=0, pending=0, finished=7` (`1` `t0` `PodGroup` + `2` TAS `JobSet`s + `4` CPU `Job`s); `bg-monitor-agent-0` finishes cleanly; `failed=0` |
| **`Section 5.1` Quota Util** | `cq-vision-tas` (or its `h-<32hex>` alias) holds `16/16` TPUs during `1s..14s` and drops to `8/16` during `14s..26s`; `cq-cpu-etl` saturates `96/96` CPU during `2.4s..14s` before admitting the 4th CPU `Job` |
| **`Section 5.2` Wait Time** | `vis-train-0` & `etl-batch-0..2` admit immediately (`< 2.0s`); `vis-train-1` waits `~12s–13s` for `pg-t0-vision-0` (`b00-c00-p222-0`); `etl-batch-3` waits `~10s–11s` for `etl-batch-0` |
| **`Section 5.3` Evictions** | **`0`** evictions (`withinClusterQueue: Never`) |
| **`Section 5.4` Effective Saturation** | `Qualifying Workloads: 7 (completed: 7, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; `1` completed `infra-pods` pod (`bg-monitor-agent-0`) also credited toward cluster-wide `cpu`/`memory` saturation cleanly |

---

## 4. Diagnostic Red Flags

| Symptom | Likely Root Cause to Inspect |
| :--- | :--- |
| `infra-pods` anonymized or `Initial Non-Kueue Running Pods: 0` in Chamber B | `IsPreservedSystemNamespace` regression or `t0` `PodGroup` failed to link `pg-t0-vision-0` |
| Chamber B `cq-cpu-etl` or `cq-vision-tas` fails admission (`ResourceFlavor` mismatch) | Mismatch between `ClusterQueue.spec.resourceGroups[].flavors[].name` and anonymized `ResourceFlavor.metadata.name`, or stripped `pool-hw` node label |
| `vis-train-1` admits concurrently with `pg-t0-vision-0` (`wait < 3s`) | `t0` `PodGroup` TAS `topologyAssignment` / `podSetAssignments[].flavors` mismatch in `execution-time.json` |

---

## 5. Regeneration & Maintenance

```bash
python3 deploy/scripts/generate_scenario_readme.py testscenarios/full-anonymization-dual-flavor-tas-t0
python3 deploy/scripts/testrunner.py testscenarios/full-anonymization-dual-flavor-tas-t0 --no-skip-initial-offset --dry-run
```
