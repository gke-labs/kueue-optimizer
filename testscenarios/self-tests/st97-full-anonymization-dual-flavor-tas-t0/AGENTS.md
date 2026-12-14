# Agent Execution & Cross-Examination Guide — `st97-full-anonymization-dual-flavor-tas-t0`

> **AUTO-GENERATED FILE — DO NOT HAND-EDIT.**
> This file is generated via `make self-tests` from [`../generate_self_test_suite.py`](../generate_self_test_suite.py).
> If you change any scenario definition, pairing rule, or expected metric band, update `generate_self_test_suite.py` and run:
> ```bash
> make self-tests
> make self-tests-check
> ```

## 1. Scenario Identity & Dedicated Chamber Isolation

- **Scenario ID / Directory**: `st97-full-anonymization-dual-flavor-tas-t0`
- **Category**: 20. Full Infrastructure & Queue Anonymization (--full-anonymization)
- **Title**: `--full-anonymization` Round-Trip: Dual-Flavor 7-Level TAS, `t0` `PodGroup` & `infra-pods`
- **Primary Verification Target**: End-to-end `--full-anonymization` + `--dictionary-file` round-trip covering dual heterogeneous `ResourceFlavor`s (`TPU TAS` + `CPU-only`), pre-admitted `t0` `PodGroup` `podSetAssignments[].flavors`, 7-level `Topology`, and preserved plaintext `infra-pods` namespace
- **Dedicated `kueue-optimizer` Chamber Namespace**: `kueue-optimizer-chamber-st97` (`--namespace kueue-optimizer-chamber-st97`)
- **Dedicated Local Port Allocation**: KWOK API `--port 16497` | Prometheus `19144` (collision-free across all 101 scenarios `st01`–`st101`)
- **Mandatory Paired Counterpart(s)**: [`st95-hash-names-tas-podgroup-annotation-and-preemption`](../st95-hash-names-tas-podgroup-annotation-and-preemption/AGENTS.md), [`st93-hash-names-t0-mixed-workloads-and-infra-pods`](../st93-hash-names-t0-mixed-workloads-and-infra-pods/AGENTS.md)
- **Suite Master Protocol**: See [`../AGENTS.md`](../AGENTS.md) and [`../README.md`](../README.md); auto-generated static stats in [`README.md`](README.md).

---

## 2. How to Fire This Test (Strict Separate-Chamber Isolation)

**CRITICAL METRIC-ISOLATION RULE**: Never run paired scenarios in the same `kueue-optimizer` chamber with `--skip-chamber-deploy`. Kueue Prometheus counters (`kueue_admitted_workloads_total`, `kueue_evicted_workloads_total`), cumulative histogram buckets (`kueue_admission_wait_time_seconds_bucket`, `kueue_pods_ready_to_evicted_time_seconds_bucket`), and chamber Prometheus TSDB series persist inside a running chamber and will contaminate subsequent runs. **Always fire each scenario in its own dedicated `kueue-optimizer` chamber namespace (`--namespace kueue-optimizer-chamber-stXX --port 164XX`)** so every run starts with a brand-new `etcd`, `kueue-controller-manager`, and `prometheus` instance at exact zero baseline.

### Option A: Parallel Side-by-Side Execution in Separate `kueue-optimizer` Chambers

Because every scenario in `testscenarios/self-tests/` has its own unique `kueue-optimizer` chamber namespace (`kueue-optimizer-chamber-st01` .. `kueue-optimizer-chamber-st101`) and non-overlapping port pair (`16401/19048` .. `16501/19148`), you can fire this scenario and its paired counterpart(s) **concurrently in separate chambers** with zero cross-contamination:

```bash
# Launch ST97 in dedicated kueue-optimizer chamber 'kueue-optimizer-chamber-st97' (API port 16497, Prom port 19144):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 --no-skip-initial-offset --namespace kueue-optimizer-chamber-st97 --port 16497 > /tmp/st97.log 2>&1 &
PID_ST97=$!

# Simultaneously launch paired ST95 in its own separate kueue-optimizer chamber 'kueue-optimizer-chamber-st95' (API port 16495, Prom port 19142):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st95-hash-names-tas-podgroup-annotation-and-preemption --no-skip-initial-offset --namespace kueue-optimizer-chamber-st95 --port 16495 > /tmp/st95.log 2>&1 &
PID_ST95=$!

# Simultaneously launch paired ST93 in its own separate kueue-optimizer chamber 'kueue-optimizer-chamber-st93' (API port 16493, Prom port 19140):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st93-hash-names-t0-mixed-workloads-and-infra-pods --no-skip-initial-offset --namespace kueue-optimizer-chamber-st93 --port 16493 > /tmp/st93.log 2>&1 &
PID_ST93=$!

# Wait for all isolated kueue-optimizer chambers to finish and tear down cleanly:
wait "$PID_ST97" "$PID_ST95" "$PID_ST93"
```

### Option B: Sequential Execution in Separate Fresh `kueue-optimizer` Chambers

Run from the repository root:

```bash
# 1. Run ST97 in its own isolated kueue-optimizer chamber 'kueue-optimizer-chamber-st97' (auto-deployed & auto-cleaned):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 --no-skip-initial-offset --namespace kueue-optimizer-chamber-st97 --port 16497 | tee /tmp/st97.log

# 2. Run paired ST95 in its own separate fresh kueue-optimizer chamber 'kueue-optimizer-chamber-st95':
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st95-hash-names-tas-podgroup-annotation-and-preemption --no-skip-initial-offset --namespace kueue-optimizer-chamber-st95 --port 16495 | tee /tmp/st95.log

# 3. Run paired ST93 in its own separate fresh kueue-optimizer chamber 'kueue-optimizer-chamber-st93':
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st93-hash-names-t0-mixed-workloads-and-infra-pods --no-skip-initial-offset --namespace kueue-optimizer-chamber-st93 --port 16493 | tee /tmp/st93.log

# Fast offline manifest & timeline sanity check (<1s, no cluster required):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 --dry-run
```

---

## 3. Mandatory Side-by-Side Paired Cross-Examination Protocol

Never evaluate this scenario in isolation when validating scheduler behavior or `kueue_metrics_report.py` changes. Always execute it in its dedicated `kueue-optimizer` chamber (`kueue-optimizer-chamber-st97`) alongside its paired counterpart(s) in their dedicated chamber(s) below and verify every cross-scenario delta:

### Pair: `st97-full-anonymization-dual-flavor-tas-t0` (`kueue-optimizer-chamber-st97`) ↔ [`st95-hash-names-tas-podgroup-annotation-and-preemption`](../st95-hash-names-tas-podgroup-annotation-and-preemption/AGENTS.md) (`kueue-optimizer-chamber-st95`) — Full-Anonymization Dual-Flavor 7-Level TAS `t0` `PodGroup` (`st97`) vs. Workload-Only Hashed TAS `t0` `PodGroup` (`st95`)

- **Controlled Variable Changed**: Dual heterogeneous `ResourceFlavor`s (`rf-tpu-tas` + `rf-cpu-gen4`) + preserved `infra-pods` pod for live `--scrape-full-anonymization` round-trip (`st97`) vs. pre-hashed single-flavor TAS preemption (`st95`).
- **Isolated Peer Command**: `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st95-hash-names-tas-podgroup-annotation-and-preemption --no-skip-initial-offset --namespace kueue-optimizer-chamber-st95 --port 16495`
- **Cross-Examination Assertion**: Both `st97` Chamber A and its anonymized Chamber B bootstrap `1` TAS `t0` `PodGroup` (`2` pods) + `1` non-Kueue pod in plaintext `infra-pods`, holding `vis-train-1` for `~12s–13s` and `etl-batch-3` for `~10s–11s` with `0` evictions.
- **Expected Target Shift**:
  - `Sec 5.1 Quota Util`: `cq-vision 16/16 (1s..14s) -> 8/16; cq-cpu 96/96 (2.4s..14s)` (`st97`) vs. `~58%–64% (60.7% theoretical; P90 100% = 16/16 TAS TPUs)` (`st95`)
  - `Sec 5.2 Wait Time`: `vis-train-1 ~12s–13s; etl-batch-3 ~10s–11s; others < 2s` (`st97`) vs. `p-high < 2.5s; p-low re-admits` (`st95`)
  - `Sec 5.3 Evictions`: `0 evictions` (`st97`) vs. `1 Preempted (p-low)` (`st95`)
  - `Sec 5.4 Effective Sat`: `7 completed + 1 infra-pods (0 excluded)` (`st97`) vs. `5 completed (TAS + annotation PG)` (`st95`)

### Pair: `st97-full-anonymization-dual-flavor-tas-t0` (`kueue-optimizer-chamber-st97`) ↔ [`st93-hash-names-t0-mixed-workloads-and-infra-pods`](../st93-hash-names-t0-mixed-workloads-and-infra-pods/AGENTS.md) (`kueue-optimizer-chamber-st93`) — Preserved `infra-pods` Under `--full-anonymization` (`st97`) vs. Hashed `t0` Hybrid `infra-pods` (`st93`)

- **Controlled Variable Changed**: Verifies `infra-pods` stays plaintext with out-of-scope pod `bg-monitor-agent-0` aggregated into `unmanaged-pods-<hashed-node>` while tenant namespaces (`tenant-vision-tas`, `tenant-cpu-batch`), `Node`s, and `Topology` (`tas-7level-tree`) are anonymized under `--scrape-full-anonymization` (`st97`) vs. single-namespace `--hash-names` hybrid separation (`st93`).
- **Isolated Peer Command**: `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st93-hash-names-t0-mixed-workloads-and-infra-pods --no-skip-initial-offset --namespace kueue-optimizer-chamber-st93 --port 16493`
- **Cross-Examination Assertion**: `Initial Infra Pods` stays exact `1` in both `st97` Chamber A and anonymized Chamber B (never leaked into Kueue `PodGroup`s and never re-namespaced away from `infra-pods`).
- **Expected Target Shift**:
  - `Sec 5.1 Quota Util`: `cq-vision 16/16 (1s..14s) -> 8/16; cq-cpu 96/96 (2.4s..14s)` (`st97`) vs. `~75%–95% (12/12 CQ TPUs)` (`st93`)
  - `Sec 5.2 Wait Time`: `vis-train-1 ~12s–13s; etl-batch-3 ~10s–11s; others < 2s` (`st97`) vs. `p-std AVG ~5s (0s / ~10s)` (`st93`)
  - `Sec 5.3 Evictions`: `0 evictions` (`st97`) vs. `0 evictions` (`st93`)
  - `Sec 5.4 Effective Sat`: `7 completed + 1 infra-pods (0 excluded)` (`st97`) vs. `4 completed + 2 infra pods` (`st93`)

---

## 4. Scenario Mechanics & Expected Live Metrics

- **Setup**: `8` KWOK nodes split into `2` pools: `kwok-node-0..3` (`pool-hw=tpu-v7x`, `4` TPU / `16` CPU / `64Gi`, 7-level `tas-7level-tree`: `b00-c00-p222-0` on `0..1`, `b00-c00-p222-1` on `2..3`) and `kwok-node-4..7` (`pool-hw=cpu-gen4`, `32` CPU / `128Gi`, `0` TPU). `rf-tpu-tas` -> `cq-vision-tas` (`16` TPU / `64` CPU / `256Gi`, `StrictFIFO`) <- `tenant-vision-tas/lq-vision-jobs`; `rf-cpu-gen4` -> `cq-cpu-etl` (`96` CPU / `384Gi`, `BestEffortFIFO`) <- `tenant-cpu-batch/lq-etl-jobs`. At `t0`: pre-admitted TAS `PodGroup` `pg-t0-vision-0` (`2` pods on `kwok-node-0..1`, `14s`, `podSetAssignments[].flavors` referencing `rf-tpu-tas`) and non-Kueue pod `bg-monitor-agent-0` in `infra-pods` on `kwok-node-7` (`32` CPU / `64Gi`, `20s`). Arrivals: `2` TAS `JobSet`s (`vis-train-0..1`, `t=1.0s, 1.2s`, `2×4` TPU, `12s`, `2x2x2-id`) and `4` CPU `Job`s (`etl-batch-0..3`, `t=2.0s, 2.2s, 2.4s, 4.0s`, `2×16` CPU, `12s`).
- **Expected Runtime Behavior**: `pg-t0-vision-0` holds `b00-c00-p222-0` until `t=14s`, so `vis-train-0` admits immediately onto `b00-c00-p222-1` while `vis-train-1` waits `~12s–13s`. `etl-batch-0..2` saturate `cq-cpu-etl` (`96/96` CPU) while `etl-batch-3` waits `~10s–11s`. `bg-monitor-agent-0` occupies `kwok-node-7` as an unmanaged `infra-pods` pod (`20s`). Under `--scrape-full-anonymization`, tenant namespaces, flavors, queues, workloads, `Node` names (`kwok-node-*`), and `Topology` (`tas-7level-tree`) are anonymized to `h-<32hex>`, while out-of-scope `infra-pods` pod `bg-monitor-agent-0` is aggregated per node into `unmanaged-pods-<hashed-node>` (`aggregatedPodCount: 1`) in plaintext `infra-pods`, and priority class `prio-std` plus hardware node labels stay plaintext.

### Target Metric Scorecard

| Report Section | Expected Healthy Band |
| :--- | :--- |
| **Section `5.1` Quota Utilization** | `cq-vision 16/16 (1s..14s) -> 8/16; cq-cpu 96/96 (2.4s..14s)` |
| **Section `5.2` Queue Wait Time** | `vis-train-1 ~12s–13s; etl-batch-3 ~10s–11s; others < 2s` |
| **Section `5.3` Evictions & Reclaims** | `0 evictions` |
| **Section `5.4` Effective Saturation** | `7 completed + 1 infra-pods (0 excluded)` |

### Detailed Metric Checkpoints

- `t0 Bootstrapping Outline`: `Initial Usage at Start: 3 running pod(s) (1 pre-admitted Kueue PodGroup workload(s) [2 pod(s)] + 1 non-Kueue pod(s) in 'infra-pods')` across `3/8` nodes (`kwok-node-0, kwok-node-1, kwok-node-7`) in both Chamber A and Chamber B.
- `Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=7` (`1` `t0` `PodGroup` + `2` TAS `JobSet`s + `4` CPU `Job`s); `bg-monitor-agent-0` finishes cleanly; `failed=0`.
- `Section 5.1`: `cq-vision-tas` holds `16/16` TPUs during `1s..14s` and drops to `8/16` during `14s..26s`; `cq-cpu-etl` saturates `96/96` CPU during `2.4s..14s` before admitting `etl-batch-3`.
- `Section 5.2`: `vis-train-0` & `etl-batch-0..2` admit immediately (`< 2.0s`); `vis-train-1` waits `~12s–13s` for `pg-t0-vision-0`; `etl-batch-3` waits `~10s–11s` for `etl-batch-0`.
- `Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).
- `Section 5.4`: `Qualifying Workloads: 7 (completed: 7, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; `1` completed `infra-pods` pod (`bg-monitor-agent-0`) credited toward cluster-wide `cpu`/`memory` saturation.

### Hard Failure Invariants (What Definitely MUST NOT Happen)

- ❌ `infra-pods` namespace anonymized (or listed in the dictionary), or `Initial Non-Kueue Running Pods: 0` in Chamber B.
- ❌ Plaintext leakage of `rf-tpu-tas`, `rf-cpu-gen4`, `cq-vision-tas`, `cq-cpu-etl`, `lq-vision-jobs`, `lq-etl-jobs`, `tenant-vision-tas`, `tenant-cpu-batch`, `tas-7level-tree`, `kwok-node-`, `pg-t0-vision-0`, `bg-monitor-agent-0`, `vis-train-0`, `vis-train-1`, `etl-batch-0`, `rj-vit-trainer`, `maya-vision`, `vision-lab`, `foundation-vit-v3`, `liam-data`, `data-platform`, or `clickstream-etl`.
- ❌ Chamber B `cq-cpu-etl` or `cq-vision-tas` failing admission due to `ResourceFlavor` mismatch or stripped `pool-hw` node label.
- ❌ `vis-train-1` admitting concurrently with `pg-t0-vision-0` (`wait < 3s`) due to `t0` `PodGroup` `topologyAssignment` / `podSetAssignments[].flavors` mismatch.

### Round-Trip `--scrape-full-anonymization` & Dictionary Verification Protocol

Run Chamber A with `--no-skip-initial-offset`, `--scrape-full-anonymization`, and `--scrape-dictionary-file`, verify zero plaintext leaks while `infra-pods` stays plaintext, then replay the anonymized trace in a separate fresh Chamber B (`--port 16597`):

```bash
# 1. Run Original Chamber A and scrape with --scrape-full-anonymization + dictionary export:
rm -rf /tmp/st97-anon /tmp/st97-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 \
  --no-skip-initial-offset \
  --namespace kueue-optimizer-chamber-st97 \
  --port 16497 \
  --scrape-output-dir /tmp/st97-anon \
  --scrape-full-anonymization \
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
all_txt = "\n".join((infra_txt, wf_txt, exec_txt))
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
python3 deploy/scripts/testrunner.py /tmp/st97-anon \
  --no-skip-initial-offset \
  --namespace kueue-optimizer-chamber-st97-anon \
  --port 16597 | tee /tmp/st97-anon.log

# 4. Verify zero leftover chambers:
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```

---

## 5. Synchronization & Anti-Drift Rule

If `infra.json`, `workflows.json`, `execution-time.json`, `README.md`, or this `AGENTS.md` gets out of sync with `generate_self_test_suite.py` or `deploy/scripts/generate_scenario_readme.py`, immediately synchronize all artifacts and verify zero drift:

```bash
make self-tests
make self-tests-check
```
