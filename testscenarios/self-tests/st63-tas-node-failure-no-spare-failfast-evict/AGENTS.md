# Agent Execution & Cross-Examination Guide — `st63-tas-node-failure-no-spare-failfast-evict`

> **AUTO-GENERATED FILE — DO NOT HAND-EDIT.**
> This file is generated via `make self-tests` from [`../generate_self_test_suite.py`](../generate_self_test_suite.py).
> If you change any scenario definition, pairing rule, or expected metric band, update `generate_self_test_suite.py` and run:
> ```bash
> make self-tests
> make self-tests-check
> ```

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Not reliable in a ~1 min chamber.** The documented command runs for about `35s`. In live validation the result(s) below fell outside or at the edge of the documented band at that length and landed inside (or within timing jitter of) the documented band when the chamber ran for about `4 min`:
>
> | Report section | Documented | Documented length | Longer chamber |
> | :--- | :--- | :--- | :--- |
> | `Section 5.2` | `< 2.0s initial, re-admit ~7s after evict (3-adm AVG ~2.3s–2.6s)` | `AVG 2.8s` | `AVG 2.4s` |
> | `Section 5.4` | `~49%–53% (51.9% theoretical: 448 / 864 TPU-s; 6s aborted slice excluded)` | `42.5%` | `50.7%` |
>
> Cause: the Kubernetes `Job` controller waits a fixed `10s` before it replaces a failed pod (`20s` after a second failure), and that delay is not compressed by `--speedup`.
>
> Wait times in the table are scenario seconds. The report of a slowed-down run prints wall-clock seconds, which are `1 / --speedup` times larger, so divide them by that factor before comparing.
>
> When you check these sections, run the longer command in its own isolated chamber instead:
> `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st63-tas-node-failure-no-spare-failfast-evict --speedup 0.125 --namespace kueue-optimizer-chamber-st63 --port 16463`
>
> Eviction counts (`Section 5.3`) and workload completion counts did not depend on the chamber length in validation.
<!-- chamber-length-warning:end -->

## 1. Scenario Identity & Dedicated Chamber Isolation

- **Scenario ID / Directory**: `st63-tas-node-failure-no-spare-failfast-evict`
- **Category**: 13. Mid-Scenario Node Failures & Placement Hot-Swap
- **Title**: TAS Node Failure With Zero Spare Nodes — `FailFast` `NodeFailures` Eviction & Recovery (Twin of st61)
- **Primary Verification Target**: Direct A/B twin of `st61` using `4`-pod full-rack `Job`s (`0` spare nodes in `p224-0`): `TASFailedNodeReplacementFailFast` immediately evicts with `NodeFailures`, then re-admits once `st-node-00` recovers at `t=13s`
- **Dedicated `kueue-optimizer` Chamber Namespace**: `kueue-optimizer-chamber-st63` (`--namespace kueue-optimizer-chamber-st63`)
- **Dedicated Local Port Allocation**: KWOK API `--port 16463` | Prometheus `19110` (collision-free across all 101 scenarios `st01`–`st101`)
- **Mandatory Paired Counterpart(s)**: [`st61-tas-single-node-failure-hotswap-same-rack`](../st61-tas-single-node-failure-hotswap-same-rack/AGENTS.md)
- **Suite Master Protocol**: See [`../AGENTS.md`](../AGENTS.md) and [`../README.md`](../README.md); auto-generated static stats in [`README.md`](README.md).

---

## 2. How to Fire This Test (Strict Separate-Chamber Isolation)

**CRITICAL METRIC-ISOLATION RULE**: Never run paired scenarios in the same `kueue-optimizer` chamber with `--skip-chamber-deploy`. Kueue Prometheus counters (`kueue_admitted_workloads_total`, `kueue_evicted_workloads_total`), cumulative histogram buckets (`kueue_admission_wait_time_seconds_bucket`, `kueue_pods_ready_to_evicted_time_seconds_bucket`), and chamber Prometheus TSDB series persist inside a running chamber and will contaminate subsequent runs. **Always fire each scenario in its own dedicated `kueue-optimizer` chamber namespace (`--namespace kueue-optimizer-chamber-stXX --port 164XX`)** so every run starts with a brand-new `etcd`, `kueue-controller-manager`, and `prometheus` instance at exact zero baseline.

### Option A: Parallel Side-by-Side Execution in Separate `kueue-optimizer` Chambers

Because every scenario in `testscenarios/self-tests/` has its own unique `kueue-optimizer` chamber namespace (`kueue-optimizer-chamber-st01` .. `kueue-optimizer-chamber-st101`) and non-overlapping port pair (`16401/19048` .. `16501/19148`), you can fire this scenario and its paired counterpart(s) **concurrently in separate chambers** with zero cross-contamination:

```bash
# Launch ST63 in dedicated kueue-optimizer chamber 'kueue-optimizer-chamber-st63' (API port 16463, Prom port 19110):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st63-tas-node-failure-no-spare-failfast-evict --namespace kueue-optimizer-chamber-st63 --port 16463 > /tmp/st63.log 2>&1 &
PID_ST63=$!

# Simultaneously launch paired ST61 in its own separate kueue-optimizer chamber 'kueue-optimizer-chamber-st61' (API port 16461, Prom port 19108):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st61-tas-single-node-failure-hotswap-same-rack --namespace kueue-optimizer-chamber-st61 --port 16461 > /tmp/st61.log 2>&1 &
PID_ST61=$!

# Wait for all isolated kueue-optimizer chambers to finish and tear down cleanly:
wait "$PID_ST63" "$PID_ST61"
```

### Option B: Sequential Execution in Separate Fresh `kueue-optimizer` Chambers

Run from the repository root:

```bash
# 1. Run ST63 in its own isolated kueue-optimizer chamber 'kueue-optimizer-chamber-st63' (auto-deployed & auto-cleaned):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st63-tas-node-failure-no-spare-failfast-evict --namespace kueue-optimizer-chamber-st63 --port 16463 | tee /tmp/st63.log

# 2. Run paired ST61 in its own separate fresh kueue-optimizer chamber 'kueue-optimizer-chamber-st61':
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st61-tas-single-node-failure-hotswap-same-rack --namespace kueue-optimizer-chamber-st61 --port 16461 | tee /tmp/st61.log

# Fast offline manifest & timeline sanity check (<1s, no cluster required):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st63-tas-node-failure-no-spare-failfast-evict --dry-run
```

---

## 3. Mandatory Side-by-Side Paired Cross-Examination Protocol

Never evaluate this scenario in isolation when validating scheduler behavior or `kueue_metrics_report.py` changes. Always execute it in its dedicated `kueue-optimizer` chamber (`kueue-optimizer-chamber-st63`) alongside its paired counterpart(s) in their dedicated chamber(s) below and verify every cross-scenario delta:

### Pair: `st63-tas-node-failure-no-spare-failfast-evict` (`kueue-optimizer-chamber-st63`) ↔ [`st61-tas-single-node-failure-hotswap-same-rack`](../st61-tas-single-node-failure-hotswap-same-rack/AGENTS.md) (`kueue-optimizer-chamber-st61`) — Exact TAS Rack Node-Failure A/B Twin (`0` Spare Nodes FailFast Eviction `st63` vs. `1` Spare Node Hot-Swap `st61`)

- **Controlled Variable Changed**: `4`-pod full-rack `Job` (`0` spares, `st63`) vs. `3`-pod rack `Job` (`1` spare, `st61`).
- **Isolated Peer Command**: `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st61-tas-single-node-failure-hotswap-same-rack --namespace kueue-optimizer-chamber-st61 --port 16461`
- **Cross-Examination Assertion**: `st63` records `1` `NodeFailures` eviction + `PartialExecution (interruptionReason='NodeFailure')` before re-admitting on `st-node-00` recovery at `t=13s`, whereas `st61` records `0` evictions.
- **Expected Target Shift**:
  - `Sec 5.1 Quota Util`: `~60%–69% (62.9% theoretical)` (`st63`) vs. `~54%–60% (58.0% theoretical: 408 / 704 TPU-s; 24/32 TPUs peak, quota of finished pods is returned)` (`st61`)
  - `Sec 5.2 Wait Time`: `< 2.0s initial, re-admit ~7s after evict (3-adm AVG ~2.3s–2.6s)` (`st63`) vs. `< 1.5s` (`st61`)
  - `Sec 5.3 Evictions`: `1 eviction (NodeFailures)` (`st63`) vs. `0 evictions (in-place hot-swap)` (`st61`)
  - `Sec 5.4 Effective Sat`: `~49%–53% (51.9% theoretical: 448 / 864 TPU-s; 6s aborted slice excluded)` (`st63`) vs. `~50%–55% (54.5% theoretical: 384 / 704 TPU-s; 2 completed, 0 evicted)` (`st61`)

---

## 4. Scenario Mechanics & Expected Live Metrics

- **Setup**: Identical 8-node (`32`-TPU, `2` racks of `4` nodes) TAS cluster and `t=6s` `st-node-00` failure as `st61`, except both `Job`s request **all `4` nodes (`16` TPUs) per rack** (`0` spare nodes). At `t=13s`, `st-node-00` recovers (`Ready=True`).
- **Expected Runtime Behavior**: Healthy rack `p224-1`'s `Job` finishes uninterrupted at `t≈14s`. Affected rack `p224-0`'s `Job` cannot hot-swap (`0` spare nodes in `p224-0`), so Kueue immediately evicts its Workload (`NodeFailures`) at `t≈6s`, holds it suspended while `st-node-00` is down (`6s–13s`), and re-admits it at `t≈13s` to run `14s` to completion.

### Target Metric Scorecard

| Report Section | Expected Healthy Band |
| :--- | :--- |
| **Section `5.1` Quota Utilization** | `~60%–69% (62.9% theoretical)` |
| **Section `5.2` Queue Wait Time** | `< 2.0s initial, re-admit ~7s after evict (3-adm AVG ~2.3s–2.6s)` |
| **Section `5.3` Evictions & Reclaims** | `1 eviction (NodeFailures)` |
| **Section `5.4` Effective Saturation** | `~49%–53% (51.9% theoretical: 448 / 864 TPU-s; 6s aborted slice excluded)` |

### Detailed Metric Checkpoints

- `Section 5.3 (Total Evictions)`: **`1` eviction** (`NodeFailures` — contrasting with `0` in `st61`).
- `Execution Summary`: Both `2/2` `Job`s finish (`workloads finished = 2`). Note: in a slowed-down chamber where `st-node-00` stays `NotReady` for `> 5 min` of wall clock (or once evicted pods are GC'd), the node taint manager deletes the failed pod and `pods failed` can read `0`.
- `Section 5.4`: **`~49%–53%`** in a long chamber. The evicted `Job` restarts its full `14s` at `t=13s`, so the makespan is `27s` and the ceiling is `448 / (32 × 27) = 51.9%`; about `43%` at the documented length.
- `cluster-scraper`: Emits `PartialExecution` (`interruptionReason: 'NodeFailure'`, `preempted: false`) at `t≈6s`, followed by re-`Admitted` at `t≈13s` and `FullExecution` (`~14s`).

### Hard Failure Invariants (What Definitely MUST NOT Happen)

- ❌ `Section 5.3` reporting `0` evictions when `0` spare nodes exist in the required `2x2x4-id` rack.
- ❌ `cluster-scraper` mislabeling a `NodeFailures` eviction as `preempted: true`.

---

## 5. Synchronization & Anti-Drift Rule

If `infra.json`, `workflows.json`, `execution-time.json`, `README.md`, or this `AGENTS.md` gets out of sync with `generate_self_test_suite.py` or `deploy/scripts/generate_scenario_readme.py`, immediately synchronize all artifacts and verify zero drift:

```bash
make self-tests
make self-tests-check
```
