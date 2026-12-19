# `st12-preempt-within-cq-lower-priority` — Immediate Intra-CQ Preemption (`withinClusterQueue: LowerPriority` — Twin of st11)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 3. Intra-CQ Preemption Matrix
- **Focus**: Direct A/B twin of `st11` enabling `withinClusterQueue: LowerPriority`: verifies eviction counters, `p-high` near-zero wait, and requeued completion
- **Run** (chamber `kueue-optimizer-chamber-st12`, API port `16412`, Prom `19059`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st12-preempt-within-cq-lower-priority --namespace kueue-optimizer-chamber-st12 --port 16412
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st11-preempt-within-cq-never`](../st11-preempt-within-cq-never/AGENTS.md) *(Exact A/B Twin (`withinClusterQueue: LowerPriority` vs. `Never`))* | ONLY `withinClusterQueue` changes (`LowerPriority` in `st12` vs. `Never` in `st11`). | `st12` MUST emit exact `4` evictions (`Unique workloads evicted once = 4`) and `< 2.0s` wait for `p-high` vs. `0` evictions and `~22s` wait in `st11`. |
| [`st37-t0-preempt-within-cq-lower-priority-resubmit`](../st37-t0-preempt-within-cq-lower-priority-resubmit/AGENTS.md) *(Scheduled `JobSet` Preemption (`st12`) vs. Bootstrapped `t0` `PodGroup` Preemption + Resubmit (`st37`) Pair)* | `st12` preempts controller-owned `JobSet` Workloads (in-place requeue), whereas `st37` preempts bootstrapped `t0` `PodGroup` Workloads (GC + dynamic parent `JobSet` resubmission). | Both `st12` and `st37` record exact `4` `InClusterQueue` evictions, `< 2.5s` `p-high` wait, and `12` completed workloads (`Excluded: 0`). |

## Mechanics & Expected Metrics

- **Setup**: Identical 8-node cluster and identical 12 workloads as `st11`, changing ONLY `withinClusterQueue` from `Never` to `LowerPriority`.
- **Expected Behavior**: At `t=8s`, arrival of the 4 `p-high (1000)` jobs immediately preempts 4 of the 8 running `p-low (100)` jobs (`kueue_evicted_workloads_total` increments by `4`). The 4 `p-high` jobs start immediately (`wait < 2s`), finish at `t=28s`, and the 4 preempted `p-low` jobs are automatically re-admitted and run to completion.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~70%–80% (75.9% theoretical incl. the 4 aborted 8s runs)` |
| `5.2` Queue Wait Time | `p-high wait < 2.0s` |
| `5.3` Evictions & Reclaims | `4 evictions (4 unique)` |
| `5.4` Effective Saturation | `~62%–69% (69.0% theoretical: 1,280 / 1,856 TPU-s after requeue)` |

**Checkpoints:**
- `Section 2 Counter (kueue_evicted_workloads_total)`: **`4`** evictions with `reason='Preempted'`.
- `Section 3 Histogram (kueue_pods_ready_to_evicted_time_seconds)`: `P50 ≈ 8s` (evicted `8s` after starting at `t=0s`).
- `Section 5.2 (Wait Time)`: `p-high` wait drops from `~22s` (`st11`) down to **`< 2.0s`**.
- `Section 5.3 (Total Evictions and Reclaims)`: `Total Evictions = 4`, `Unique workloads evicted once = 4` (no thrashing).
- `Section 5.4`: **`~62%–69%`**. The 4 preempted `p-low` jobs restart their full `30s` at `t=28s`, so the makespan is `58s` and the ceiling is `1,280 / (32 × 58) = 69.0%`.

**Must Not Happen:**
- ❌ `Section 5.3 Total Evictions == 0` (would mean intra-CQ preemption failed to trigger).
- ❌ `p-high` waiting `> 5s` while `p-low` jobs occupy the queue.
- ❌ `Total Evictions > 6` (would indicate spurious extra evictions beyond the 4 required slots).
