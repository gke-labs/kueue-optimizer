# `st37-t0-preempt-within-cq-lower-priority-resubmit` — Active Intra-CQ Preemption of `t0` `PodGroup`s & Dynamic Parent `JobSet` Resubmission (Twin of st36)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 8. Initial t0 Workloads — Preemption & TAS
- **Focus**: Direct A/B twin of `st36` with `withinClusterQueue: LowerPriority`: verifies Kueue preempts 4 `t0` `PodGroup`s, `kueue-optimizer testrunner` dynamically resubmits their 4 parent `JobSet`s without name collisions, and all 12 complete
- **Run** (chamber `kueue-optimizer-chamber-st37`, API port `16437`, Prom `19084`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st37-t0-preempt-within-cq-lower-priority-resubmit --no-skip-initial-offset --namespace kueue-optimizer-chamber-st37 --port 16437
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st36-t0-preempt-within-cq-never`](../st36-t0-preempt-within-cq-never/AGENTS.md) *(Exact A/B Twin (`t0` `withinClusterQueue: LowerPriority` + Dynamic Resubmit vs. `Never`))* | ONLY `withinClusterQueue` changes (`LowerPriority` in `st37` vs. `Never` in `st36`). | `st37` preempts exact `4` `t0` `PodGroup`s at `t=11s`, dynamically resubmits all 4 parent `JobSet`s with zero `Workload` name collisions, and completes all `12` workloads. |
| [`st12-preempt-within-cq-lower-priority`](../st12-preempt-within-cq-lower-priority/AGENTS.md) *(`t0` `PodGroup` Preemption (`st37`) vs. Scheduled `JobSet` Preemption (`st12`) Pair)* | Bootstrapped `t0` `PodGroup` victims (`st37`) vs. `t=0s` `JobSet` victims (`st12`). | Both emit `4` `InClusterQueue` evictions, `< 2.5s` `p-high` wait, and `12` completed workloads. |

## Mechanics & Expected Metrics

- **Setup**: Identical 8 `t0` `p-low (100)` incumbents (`30s` remaining, `24s` full restart duration) and 4 `p-high (1000)` arrivals at `t=11s` (`18s`) as `st36`, changing ONLY `withinClusterQueue` from `Never` to `LowerPriority`.
- **Expected Behavior**: At `t=11s`, Kueue preempts **exact 4** of the 8 `t0` `p-low` `PodGroup` `Workload`s (`InClusterQueue = 4`). `arr-high-0..3` admit in `< 2.5s` and finish at `t=29s`. `kueue-optimizer testrunner` detects all 4 evicted/GC'd `t0pg-init-low-*` `PodGroup`s, dynamically submits `JobSet/init-low-*` (`[+4 preempted-t0 resubmit]`), and Kueue re-admits all 4 to full completion.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~75%–81% (78.3% theoretical incl. the 4 aborted 11s runs)` |
| `5.2` Queue Wait Time | `p-high wait < 2.5s` |
| `5.3` Evictions & Reclaims | `4 evictions (InClusterQueue, p-low)` |
| `5.4` Effective Saturation | `~62%–68% (67.9% theoretical: 1,152 / 1,696 TPU-s; 12 completed after resubmit)` |

**Checkpoints:**
- `Execution Summary`: `Workflows Submitted: 8/8 [+4 preempted-t0 resubmit]`, `KWOK Pods Status: ... failed=0`.
- `Section 5.2`: `p-high` wait drops from `~19s` (`st36`) down to **`< 2.5s`**.
- `Section 5.3`: `Total Evictions = 4`, `InClusterQueue = 4` (`priority_class=p-low`).
- `Section 5.4`: `Qualifying Workloads: 12 (completed=12 [12 pods])`, `Excluded: 0` (the 4 aborted `0s–11s` `PodGroup` runs are GC'd with zero credit while their 4 uninterrupted resubmitted `JobSet` runs complete), yielding **`EFFECTIVE SAT ≈ 62%–68%`** (the 4 resubmitted `JobSet`s restart their full `24s` at `t=29s`, giving a `53s` makespan and `1,152 / (32 × 53) = 67.9%` ceiling; about `62.5%` at the documented length).

**Must Not Happen:**
- ❌ `Section 5.3 Total Evictions == 0` (would mean `t0` `PodGroup`s were immune to preemption or missing `priority: 100`).
- ❌ Workload name collision or hang when resubmitting `JobSet/init-low-*` after `PodGroup` eviction.
