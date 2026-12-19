# `st11-preempt-within-cq-never` — Intra-CQ Preemption Disabled Control (`withinClusterQueue: Never`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~55s` vs. `~105s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `73.5%` (`~55s`) -> `77.0%` (`~105s`; target: `~77%–82% (Excluded: 0)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st11-preempt-within-cq-never --speedup 0.5 --namespace kueue-optimizer-chamber-st11 --port 16411`
<!-- chamber-length-warning:end -->

- **Category**: 3. Intra-CQ Preemption Matrix
- **Focus**: Baseline control for `st12`: high-priority arrivals wait patiently without preempting running low-priority jobs
- **Run** (chamber `kueue-optimizer-chamber-st11`, API port `16411`, Prom `19058`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st11-preempt-within-cq-never --namespace kueue-optimizer-chamber-st11 --port 16411
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st12-preempt-within-cq-lower-priority`](../st12-preempt-within-cq-lower-priority/AGENTS.md) *(Exact A/B Twin (`withinClusterQueue: Never` vs. `LowerPriority`))* | ONLY `ClusterQueue.spec.preemption.withinClusterQueue` changes (`Never` in `st11` vs. `LowerPriority` in `st12`); all 8 nodes, 8 `p-low` jobs (`t=0s`), and 4 `p-high` jobs (`t=8s`) are 100% identical. | `Sec 5.3 Evictions` flips from `0` (`st11`) to `4` (`st12`), and `Sec 5.2` wait time for `p-high (1000)` drops from `~22s` (`st11`) to `< 2.0s` (`st12`). |
| [`st36-t0-preempt-within-cq-never`](../st36-t0-preempt-within-cq-never/AGENTS.md) *(Fresh `t=0s` Non-Preemptive Control (`st11`) vs. Bootstrapped `t0` `PodGroup` Control (`st36`) Pair)* | `st11` submits 8 `NotAdmitted` `p-low` JobSets at `t=0s`, whereas `st36` bootstraps 8 pre-admitted `t0` `p-low` `PodGroup`s. | Both scenarios report `0` evictions and hold incoming `p-high` workloads in queue until the low-priority incumbents finish. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `withinClusterQueue: Never`. 8 `p-low (100)` jobs (`30s`) fill all `32` TPUs at `t=0s`. 4 `p-high (1000)` jobs (`20s`) arrive at `t=8s`.
- **Expected Behavior**: All 8 `p-low` jobs run uninterrupted from `0s` to `30s`. All 4 `p-high` jobs wait `22s` (`t=8s -> t=30s`), then run from `30s` to `50s`. Zero work is lost.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~77%–82% (1,280/1,600 TPU-s)` |
| `5.2` Queue Wait Time | `p-high wait ~22s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~77%–82% (Excluded: 0)` |

**Checkpoints:**
- `Section 5.2 (Wait Time)`: `p-low` waits `~0s`, while `p-high` waits **`~22s`** (intentional non-preemptive wait).
- `Section 5.3 (Evictions)`: Strictly **`0`**.
- `Section 5.4 (Effective Saturation)`: All 12 jobs complete (`1,280 TPU-s` over `50s × 32 = 1,600 TPU-s`) → **`EFFECTIVE SAT ≈ 77%–82%`** with `Excluded (preempted/reclaimed/failed): 0 [0 pods]`.

**Must Not Happen:**
- ❌ Any eviction (`Section 5.3 > 0`) when `withinClusterQueue: Never`.
