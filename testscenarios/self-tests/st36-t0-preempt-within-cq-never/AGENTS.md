# `st36-t0-preempt-within-cq-never` — Non-Preemptive Protection of `t0` `PodGroup` Incumbents (`withinClusterQueue: Never`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 8. Initial t0 Workloads — Preemption & TAS
- **Focus**: Baseline control twin of `st37`: high-priority arrivals wait for `t0` low-priority `PodGroup`s to finish without eviction
- **Run** (chamber `kueue-optimizer-chamber-st36`, API port `16436`, Prom `19083`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st36-t0-preempt-within-cq-never --no-skip-initial-offset --namespace kueue-optimizer-chamber-st36 --port 16436
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st37-t0-preempt-within-cq-lower-priority-resubmit`](../st37-t0-preempt-within-cq-lower-priority-resubmit/AGENTS.md) *(Exact A/B Twin (`t0` `withinClusterQueue: Never` vs. `LowerPriority`))* | ONLY `withinClusterQueue` changes (`Never` in `st36` vs. `LowerPriority` in `st37`); all 8 `t0` `p-low` `PodGroup`s and 4 `t=11s` `p-high` arrivals are identical. | `Sec 5.3 Evictions` flips from `0` (`st36`) to `4` (`st37`, `[+4 preempted-t0 resubmit]`), and `p-high` wait drops from `~19s` (`st36`) to `< 2.5s` (`st37`). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `withinClusterQueue: Never`. At `t0`, 8 `p-low (100)` `Admitted` `JobSet`s (`init-low-0..7`, `30s` remaining) fill all `32` TPUs. At `t=11s` (`--no-skip-initial-offset`), 4 `p-high (1000)` `JobSet`s (`18s`) arrive.
- **Expected Behavior**: All 8 `t0` `p-low` `PodGroup`s run uninterrupted until `t≈30s` (`0` evictions). All 4 `p-high` arrivals wait `~19s` (`t=11s -> t=30s`) and finish at `t≈48s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~75%–82%` |
| `5.2` Queue Wait Time | `p-high wait ~18s–20s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~74%–82% (12 completed, Excluded: 0)` |

**Checkpoints:**
- `Section 5.2`: `p-high` waits **`~16s–21s`**.
- `Section 5.3`: **`0`** evictions (`0` preempted-t0 resubmits).
- `Section 5.4`: `Qualifying Workloads: 12 (completed=12 [12 pods])`, `Excluded: 0`, **`EFFECTIVE SAT ≈ 74%–82%`**.

**Must Not Happen:**
- ❌ Any eviction (`Section 5.3 > 0`) of a `t0` `PodGroup` when `withinClusterQueue: Never`.
