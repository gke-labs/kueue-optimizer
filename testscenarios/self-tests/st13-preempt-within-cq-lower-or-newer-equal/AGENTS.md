# `st13-preempt-within-cq-lower-or-newer-equal` — Equal-Priority Timestamp Semantics (`withinClusterQueue: LowerOrNewerEqualPriority`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 3. Intra-CQ Preemption Matrix
- **Focus**: Verifies `LowerOrNewerEqualPriority` protects older `t=0s` incumbents while allowing an older `t=2s` waiting job to preempt newer `t=5s` equal-priority backfills without ping-pong loops
- **Run** (chamber `kueue-optimizer-chamber-st13`, API port `16413`, Prom `19060`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st13-preempt-within-cq-lower-or-newer-equal --namespace kueue-optimizer-chamber-st13 --port 16413
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st38-t0-preempt-lower-or-newer-equal-protection`](../st38-t0-preempt-lower-or-newer-equal-protection/AGENTS.md) *(Fresh `t=0s` Seniority (`st13`) vs. Pre-Existing `t0` `PodGroup` Seniority (`st38`) Under `LowerOrNewerEqualPriority`)* | `st13` creates older incumbents as `NotAdmitted` arrivals at `t=0s`, whereas `st38` bootstraps them as pre-admitted `t0` `PodGroup`s before queue activation. | Both runs protect all `t0` / `t=0s` incumbents (`0` evictions of initial jobs) and evict ONLY the `2` newer equal-priority backfill jobs (`InClusterQueue = 2`). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `queueingStrategy: BestEffortFIFO`, `withinClusterQueue: LowerOrNewerEqualPriority`, single priority class `p-equal (500)`. 6 older `1-pod` jobs start at `t=0s` (`24/32` TPUs, one finishing at `t=12s`); 1 `3-pod` (`12`-TPU) job arrives at `t=2s` (blocked behind `t=0s` incumbents); 2 newer `1-pod` jobs arrive at `t=5s` and backfill to `32/32` TPUs until `t=12s`, when the older `t=2s` job preempts the newer `t=5s` jobs.
- **Expected Behavior**: `t=0s` older incumbents are protected at `t=2s`; `t=5s` newer jobs backfill the `8` free TPUs (`t=5s..12s`); at `t=12s` the older `t=2s` job preempts the 2 newer `t=5s` jobs (`InClusterQueue = 2` evictions) with zero counter-preemption ping-pong loop, and all `9/9` jobs complete cleanly.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~55%–68% (61.7% theoretical incl. the 2 aborted 7s runs)` |
| `5.2` Queue Wait Time | `Older 12-TPU job waits ~10s` |
| `5.3` Evictions & Reclaims | `2 evictions (InClusterQueue, newer-equal)` |
| `5.4` Effective Saturation | `~54%–59% (58.8% theoretical: 1,128 / 1,920 TPU-s)` |

**Checkpoints:**
- `Section 5.3 (Evictions)`: **`2`** (`InClusterQueue = 2` evictions of the newer `t=5s` jobs by the older `t=2s` job; `0` evictions of `t=0s` incumbents; `0` ping-pong re-evictions).
- `Section 5.4 (Effective Saturation)`: **`~54%–59%`** with `100%` (`9/9`) job completion. The 2 preempted `t=5s` jobs restart their full `30s` at `t=30s`, so the makespan is `60s` and the ceiling is `1,128 / (32 × 60) = 58.8%`.

**Must Not Happen:**
- ❌ Ping-pong preemption loop (`Total Evictions >> 4`) between equal-priority workloads.
- ❌ Preemption of any older `t=0s` incumbent by a newer equal-priority arrival.
