# `st65-nontas-node-failure-reschedule-preemption-and-recovery` — Non-TAS `NoExecute` Node Failure Pod Rescheduling + `LowerPriority` Preemption + Node Recovery

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~35s` vs. `~13 min`, cause: `Job` pod-failure back-off — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `48.7%` (`~35s`) -> `54.4%` (`~13 min`; target: `~52%–56% (54.7% theoretical: 560 / 1,024 TPU-s; 10 completed)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st65-nontas-node-failure-reschedule-preemption-and-recovery --speedup 0.04 --namespace kueue-optimizer-chamber-st65 --port 16465`
<!-- chamber-length-warning:end -->

- **Category**: 13. Mid-Scenario Node Failures & Placement Hot-Swap
- **Focus**: Quota-only (non-TAS) `NoExecute` node failure reschedules replacement pod onto spare node (`0` node-failure evictions), followed by `p-high` arrival preempting `2` `p-low` jobs (`40 > 32` TPUs) and `st-node-00` recovery
- **Run** (chamber `kueue-optimizer-chamber-st65`, API port `16465`, Prom `19112`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st65-nontas-node-failure-reschedule-preemption-and-recovery --namespace kueue-optimizer-chamber-st65 --port 16465
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st61-tas-single-node-failure-hotswap-same-rack`](../st61-tas-single-node-failure-hotswap-same-rack/AGENTS.md) *(Non-TAS `NoExecute` Pod Rescheduling + Preemption (`st65`) vs. TAS In-Place Hot-Swap (`st61`))* | Quota-only non-TAS cluster with `NoExecute` node taint + `p-high` preemption (`st65`) vs. 7-level TAS rack hot-swap (`st61`). | In `st65`, the `t=5s` node failure causes `0` Kueue evictions (pod reschedules to spare node), while the `t=9s` `p-high` wave causes exact `2` `InClusterQueue` preemption evictions. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) non-TAS cluster, `withinClusterQueue: LowerPriority`. Six `1`-node `p-low (100)` `Job`s (`24` TPUs, `16s`) start at `t=0s` (`2` spare nodes). At `t=5s`, `st-node-00` fails with `NoExecute` taint (pod reschedules to spare node). At `t=9s`, four `1`-node `p-high (1000)` `Job`s (`16` TPUs, `11s`) arrive (`24 + 16 = 40 > 32` quota). At `t=16s`, `st-node-00` recovers.
- **Expected Behavior**: The `t=5s` node failure kills `1` pod, which `Job` controller reschedules onto an idle healthy node without Workload eviction. At `t=9s`, `4` `p-high` jobs preempt exact **`2` `p-low` jobs** (`InClusterQueue`). At `t=16s`, `st-node-00` recovers and all `10` jobs complete.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~64%–73%` |
| `5.2` Queue Wait Time | `p-high wait < 2.0s` |
| `5.3` Evictions & Reclaims | `2 evictions (InClusterQueue)` |
| `5.4` Effective Saturation | `~52%–56% (54.7% theoretical: 560 / 1,024 TPU-s; 10 completed)` |

**Checkpoints:**
- `Section 5.3 (Total Evictions)`: **`2` evictions** (`InClusterQueue` preemption of `2` `p-low` jobs at `t=9s`).
- `Section 5.2`: `p-high (1000)` wait `< 2.0s`.
- `Section 5.4`: **`~52%–56%`** in a long chamber. The 2 preempted `p-low` jobs restart their full `16s` at `t=16s`, so the makespan is `32s` and the ceiling is `560 / (32 × 32) = 560 / 1,024 = 54.7%`; about `49%` at the documented length.
- `Execution Summary`: All **`10/10` `Job`s** finish (`workloads finished = 10`). Note: in a slowed-down chamber where `st-node-00` stays `NotReady` for `> 5 min` of wall clock (or once preempted/failed pods are GC'd), the node taint manager deletes failed pods and `pods failed` can read `0`.

**Must Not Happen:**
- ❌ `p-high` jobs stalling behind `NotReady` `st-node-00` or failing to preempt `2` `p-low` jobs.
- ❌ `st-node-00` failing to recover at `t=16s`.
