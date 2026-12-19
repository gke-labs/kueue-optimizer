# `st35-t0-infinite-workload-and-active-at-end` — Long-Running / Infinite `t0` Kueue Workloads (`is_infinite=True`) With `ACTIVE AT END` & `FULL-DUR SAT` Guard

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 7. Initial t0 Workloads — Handling & Accounting
- **Focus**: Verifies `t0` `PodGroup`s with no `deletionTime` (`864000s` placeholder) report exact `~50%` `ACTIVE AT END` without inflating `FULL-DUR SAT`
- **Run** (chamber `kueue-optimizer-chamber-st35`, API port `16435`, Prom `19082`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st35-t0-infinite-workload-and-active-at-end --duration 40s --namespace kueue-optimizer-chamber-st35 --port 16435
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st05-mixed-completed-and-active-at-end`](../st05-mixed-completed-and-active-at-end/AGENTS.md) *(Infinite `t0` `PodGroup` Active-at-End (`st35`) vs. Finite `120s` Active-at-End (`st05`) Pair)* | 4 `t0` `PodGroup`s with omitted `Deleted`/`FullExecution` events (`is_infinite=True`, `864000s` stage timer) in `st35` vs. 4 scheduled `120s` JobSets in `st05`. | `Sec 5.4` in `st35` reports `ACTIVE AT END ≈ 48%–50%`, `EFFECTIVE SAT ≈ 90%–98%`, AND `FULL-DUR SAT ≈ 90%–98%` (never inflated by `864000s`). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `cq-t0-inf` (`32` TPUs). At `t0`, 4 `Admitted` `JobSet`s (`init-inf-0..3`, no pod `Deleted` event -> `is_infinite=True`) hold `st-node-00..03` (`16` TPUs = `50%`). Two waves of 4 short `18s` jobs run on `st-node-04..07` (`16` TPUs = `50%`) inside `--duration 40s`.
- **Expected Behavior**: All 4 `init-inf-*` workloads remain actively running at `t=40s` (`active_at_end=4 [4 pods]`), while all 8 short jobs complete (`completed=8 [8 pods]`). `kueue-optimizer.gke.io/infinite-duration: 'true'` prevents the `864000s` KWOK placeholder from inflating `FULL-DUR SAT`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~92%–100%` |
| `5.2` Queue Wait Time | `< 1.5s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `COMPLETED ~45% + ACTIVE ~50% = ~95% (FULL-DUR ~95%)` |

**Checkpoints:**
- `Section 5.1 (cq-t0-inf)`: **`~92%–100%`** (`32/32` TPUs for `36s`, `16/32` for `4s`).
- `Section 5.4`: `COMPLETED ONLY ≈ 42%–48%`, `ACTIVE AT END ≈ 48%–50%`, `EFFECTIVE SAT ≈ 90%–98%`, AND **`FULL-DUR SAT ≈ 90%–98%`** (matching `EFFECTIVE SAT` rather than exploding to `>1,000,000%`).

**Must Not Happen:**
- ❌ `FULL-DUR SAT` exceeding `110%` due to the `864000s` (`10d`) infinite-pod timer annotation.
- ❌ `ACTIVE AT END == 0.00%` when 4 `init-inf-*` `PodGroup`s ran uninterrupted across the entire `40s` window.
