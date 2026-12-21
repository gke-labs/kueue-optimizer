# `st38-t0-preempt-lower-or-newer-equal-protection` — Seniority Protection of `t0` `PodGroup`s Under `withinClusterQueue: LowerOrNewerEqualPriority`

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 8. Initial t0 Workloads — Preemption & TAS
- **Focus**: Verifies `t0` `PodGroup`s carry older `creationTimestamp` than `t > 0` arrivals so equal-priority newcomers never preempt `t0` incumbents
- **Run** (chamber `kueue-optimizer-chamber-st38`, API port `16438`, Prom `19085`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st38-t0-preempt-lower-or-newer-equal-protection --no-skip-initial-offset --namespace kueue-optimizer-chamber-st38 --port 16438
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st13-preempt-within-cq-lower-or-newer-equal`](../st13-preempt-within-cq-lower-or-newer-equal/AGENTS.md) *(`t0` `PodGroup` Seniority (`st38`) vs. `t=0s` `JobSet` Seniority (`st13`) Under `LowerOrNewerEqualPriority`)* | Pre-admitted `t0` `PodGroup` incumbents (`st38`) vs. `t=0s` `NotAdmitted` incumbents (`st13`). | Both emit exact `2` evictions (evicting only the 2 newer equal-priority backfills) and `0` evictions of `t0` incumbents. |
| [`st37-t0-preempt-within-cq-lower-priority-resubmit`](../st37-t0-preempt-within-cq-lower-priority-resubmit/AGENTS.md) *(Equal-Priority Seniority Protection (`st38`) vs. Higher-Priority Preemption (`st37`) on `t0` `PodGroup`s)* | Equal priority `500` with `LowerOrNewerEqualPriority` (`st38`) vs. `p-high (1000) > p-low (100)` with `LowerPriority` (`st37`). | `t0` `PodGroup` evictions drop from `4` (`st37`) to `0` (`st38`). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `withinClusterQueue: LowerOrNewerEqualPriority`, single priority `p-equal (500)`. At `t0`, 6 `Admitted` `1-pod` jobs (`24/32` TPUs: 5 running `32s`, 1 running `14s`) hold `st-node-00..05`. At `t=3s`, `arr-eq-older-3n` (`12` TPUs, `18s`) arrives; at `t=6s`, 2 `1-pod` `arr-eq-newer-*` jobs (`8` TPUs, `28s`) backfill `st-node-06..07`.
- **Expected Behavior**: `arr-eq-older-3n` (`t=3s`) CANNOT preempt any `t0` `PodGroup` incumbent (`creationTimestamp < t0`). When `init-eq-short` finishes at `t≈14s`, `arr-eq-older-3n` preempts ONLY the 2 newer `t=6s` backfills (`InClusterQueue = 2`), leaving all 5 remaining `t0` `PodGroup`s untouched (`0` `preempted-t0` resubmits).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~60%–66% (62.5% theoretical incl. the 2 aborted 8s runs)` |
| `5.2` Queue Wait Time | `arr-eq-older-3n waits ~10s–12s` |
| `5.3` Evictions & Reclaims | `2 evictions (0 t0 incumbents evicted)` |
| `5.4` Effective Saturation | `~55%–60% (59.2% theoretical: 1,136 / 1,920 TPU-s; 9 completed)` |

**Checkpoints:**
- `Execution Summary`: `Workflows Submitted: 3/3` (zero `[+N preempted-t0 resubmit]`).
- `Section 5.3`: **`2`** evictions (`InClusterQueue = 2` against `arr-eq-newer-*`; `0` evictions of `t0` incumbents).
- `Section 5.4`: `Qualifying Workloads: 9 (completed=9 [11 pods])`, **`EFFECTIVE SAT ≈ 55%–60%`**: the 2 preempted backfills restart their full `28s` at `t=32s`, so the makespan is `60s` and the ceiling is `1,136 / (32 × 60) = 59.2%`.

**Must Not Happen:**
- ❌ Any `t0` `PodGroup` (`init-eq-*`) being preempted by an equal-priority `t > 0` arrival.
