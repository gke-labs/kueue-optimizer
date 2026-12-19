# `st75-combined-tas-failure-hotswap-preemption-wfpr-stress` — Combined Multi-Fault TAS Hot-Swap + `t0` Preemption Resubmit (`2.0x` Partial Multiplier) + `waitForPodsReady` Timeout

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 15. Interrupted-Workload Recording, Multiplier & True-Length Replay
- **Focus**: End-to-end integration of all 4 capabilities: TAS failed-node hot-swap (`st-node-08` -> `st-node-11` with `0` node-failure evictions), `p-high` intra-CQ preemption of `2` `t0` `PodGroup`s, `2.0x` `--interrupted-duration-multiplier` (`8s -> 16s`) on resubmitted `t0` jobs, and `8s` `waitForPodsReady` deactivation of a stuck `JobSet`
- **Run** (chamber `kueue-optimizer-chamber-st75`, API port `16475`, Prom `19122`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st75-combined-tas-failure-hotswap-preemption-wfpr-stress --no-skip-initial-offset --interrupted-duration-multiplier 2.0 --wait-for-pods-ready-timeout 8s --wait-for-pods-ready-recovery-timeout 18s --wait-for-pods-ready-backoff-limit 0 --namespace kueue-optimizer-chamber-st75 --port 16475
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st61-tas-single-node-failure-hotswap-same-rack`](../st61-tas-single-node-failure-hotswap-same-rack/AGENTS.md) *(Combined Multi-Fault Stress (`st75`) vs. Isolated TAS Hot-Swap (`st61`))* | `st75` combines `st61`'s TAS rack hot-swap (`st-node-08 -> st-node-11`) with `p-high` preemption of `2` `t0` `PodGroup`s (`2.0x` partial multiplier `8s -> 16s`) and `8s` `waitForPodsReady` deactivation. | `st75` records `3` total evictions (`2` `InClusterQueue` + `1` `PodsReadyTimeout`, **`0` `NodeFailures`**) and completes all `6` healthy workflows. |

## Mechanics & Expected Metrics

- **Setup**: 16-node (`64`-TPU, `4` racks of `4` nodes) TAS cluster (`timeout=8s`, `recoveryTimeout=18s` exceeding `batch/v1` `Job`'s `10s` pod-recreation backoff, `backoffLimit=0`): `2` `t0` `p-low` `4`-node `PodGroup`s (`PartialExecution=8s`, scaled `2.0x -> 16s`), `2` `t=0s` `p-med` `3`-node `Job`s (`14s`), `st-node-08` fails at `t=4s`, `2` `t=5s` `p-high` `4`-node `JobSet`s (`10s`) preempt `t0` `p-low`, and `1` `t=6s` unready `p-low` `JobSet` hits `waitForPodsReady` (`8s`).
- **Expected Behavior**: `st-node-08` failure at `t=4s` hot-swaps `p-med` onto `st-node-11` within `recoveryTimeout=18s` (`0` node-failure or recovery evictions); `p-high` preempts both `t0` `p-low` `PodGroup`s (`2` `InClusterQueue` evictions) which dynamically resubmit with **`16.0s`** (`8s * 2.0`) duration and complete on racks `0` & `1` after `p-high` finishes; `js-low-stuck-wfpr` never reaches `PodsReady=True` and gets evicted & deactivated after `timeout=8s` (`1` `PodsReadyTimeout`/`Deactivated` eviction).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~65%–85%` |
| `5.2` Queue Wait Time | `p-high < 2.5s` |
| `5.3` Evictions & Reclaims | `3 evictions (2 Preempt + 1 WFPR, 0 NodeFailure)` |
| `5.4` Effective Saturation | `~46%–55% (58.9% ceiling: 1,168 / 1,984 TPU-s; 6 healthy completed)` |

**Checkpoints:**
- `Section 5.3 (Total Evictions)`: **`3` evictions** (`2` `InClusterQueue` preemptions + `1` `PodsReadyTimeout`/`Deactivated` eviction, and **`0` `NodeFailures` evictions** thanks to TAS hot-swap!).
- `Section 5.4`: **`~46%–55%`** at `1.0x` (total useful work across the 6 healthy completed workloads is `2×3×4×14 + 2×4×4×10 + 2×4×4×16 = 1,168` TPU-s over minimum zero-overhead makespan `5s + 10s + 16s = 31.0s`, giving a hard theoretical ceiling of `1,168 / (64 × 31) = 58.9%`; live GKE validation measured `49.52%` over a `36.9s` eval window).
- `Execution Summary`: All `6` healthy workflows (`2` `p-med` + `2` `p-high` + `2` resubmitted `t0` `p-low`) succeed and `1` stuck workflow deactivates cleanly (`pods failed = 1` at `1.0x`; in slowed-down chambers where `st-node-08` stays `NotReady` for `> 5 min` of wall clock, the node taint manager deletes the failed pod and `pods failed` can read `0`).
- `cluster-scraper`: Captures `Node` `Update` (`st-node-08`), hot-swapped pod on `st-node-11`, `Preempted` + `PodsReadyTimeout` `PartialExecution`s, and `6` `FullExecution`s (`~16s` on resubmitted `p-low`).

**Must Not Happen:**
- ❌ `p-med` suffering a `NodeFailures` eviction when `st-node-11` is available in rack `2`.
- ❌ Resubmitted `t0` `p-low` jobs running only `8s` instead of `16s` (`2.0x`).
