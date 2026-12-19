# `st05-mixed-completed-and-active-at-end` — 50% Completed Workloads + 50% Active-at-End Workloads Decomposition

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 1. Baseline Saturation & Accounting
- **Focus**: Exact additive split `COMPLETED ONLY (~48%) + ACTIVE AT END (~50%) = EFFECTIVE SAT (~98%)` in Section 5.4
- **Run** (chamber `kueue-optimizer-chamber-st05`, API port `16405`, Prom `19052`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st05-mixed-completed-and-active-at-end --duration 42s --namespace kueue-optimizer-chamber-st05 --port 16405
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st35-t0-infinite-workload-and-active-at-end`](../st35-t0-infinite-workload-and-active-at-end/AGENTS.md) *(Scheduled Active-at-End (`st05`) vs. Infinite `t0` `PodGroup` Active-at-End (`st35`) Pair)* | `st05` (`--duration 42s`) runs 4 long `120s` scheduled JobSets active at `t_end`, whereas `st35` (`--duration 40s`) runs 4 infinite `t0` `PodGroup`s (`is_infinite=True`) active at `t_end`. | Both scenarios split `Sec 5.4` into `COMPLETED ONLY ~45%–48% + ACTIVE AT END ~48%–50% ≈ 95%–98%`, while `st35` additionally keeps `FULL-DUR SAT ≈ 95%` without `864000s` inflation. |
| [`st15-preemption-badput-collapse-stress`](../st15-preemption-badput-collapse-stress/AGENTS.md) *(Active-at-End Uninterrupted Work (`st05`) vs. Evicted Incomplete Work (`st15`) Pair)* | Incomplete jobs in `st05` are still actively running at `t_end` (counted in `ACTIVE AT END`), whereas incomplete jobs in `st15` were preempted at `t=26s` (excluded as badput). | `Sec 5.4(st05) ≈ 93%–100%` vs. `Sec 5.4(st15) ≈ 32%–40%` (`>50pp` delta), proving `Sec 5.4` cleanly separates healthy in-flight work at test end from aborted/preempted work. |

## Mechanics & Expected Metrics

- **Setup**: 8-node cluster (`32` TPUs). Half the cluster (`4` nodes = `16` TPUs) runs two waves of short completed jobs (`20s` + `18s`); the other half (`4` nodes = `16` TPUs) runs 4 long `120s` jobs that are still actively running when `--duration 42s` ends the evaluation window.
- **Expected Behavior**: 8 short jobs complete cleanly before `t=42s` (`completed=8 [8 pods]`), while all 4 long jobs remain actively running at the exact end of the test (`active_at_end=4 [4 pods]`). Both groups contribute to `EFFECTIVE SAT`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `94%–100%` |
| `5.2` Queue Wait Time | `< 1.5s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `COMPLETED ~47% + ACTIVE ~49% = ~96%` |

**Checkpoints:**
- `Section 5.4` columns for `google.com/tpu`: `COMPLETED ONLY ≈ 44%–50%`, `ACTIVE AT END ≈ 47%–50%`, and `EFFECTIVE SAT = COMPLETED ONLY + ACTIVE AT END ≈ 92%–100%`.
- `Section 5.4` subtitle: `Qualifying Workloads: 12 (completed=8 [8 pods], active_at_end=4 [4 pods]) | Excluded (preempted/reclaimed/failed): 0 [0 pods]`.

**Must Not Happen:**
- ❌ Long jobs still actively running at `t_end` being misclassified as `Excluded` (`ACTIVE AT END == 0%`).
- ❌ Active jobs credited with their full `120s` declared duration in `EFFECTIVE SAT` instead of elapsed runtime `t_end - admit_time` (`42s`), which would falsely push `EFFECTIVE SAT` above `100%`.
