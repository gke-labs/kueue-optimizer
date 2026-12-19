# `st74-partial-exec-t0-interrupted-and-scrape-cutoff` — Interrupted `t0` `PodGroup` Multiplier Extension (`6s -> 15s`) + Mid-Flight `ScrapeEnded` Cutoff Recording

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 15. Interrupted-Workload Recording, Multiplier & True-Length Replay
- **Focus**: Extends `t0` pre-admitted pods whose `deletionTime=6s` came from preemption (`PartialExecution` only) to `15.0s` (`2.5x`) when replayed without preemption, and verifies `cluster-scraper` flushes `PartialExecution (ScrapeEnded)` at `--duration 22s`
- **Run** (chamber `kueue-optimizer-chamber-st74`, API port `16474`, Prom `19121`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st74-partial-exec-t0-interrupted-and-scrape-cutoff --no-skip-initial-offset --duration 22s --interrupted-duration-multiplier 2.5 --namespace kueue-optimizer-chamber-st74 --port 16474
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st71-partial-exec-preempted-multiplier-replay`](../st71-partial-exec-preempted-multiplier-replay/AGENTS.md) *(Interrupted `t0` `PodGroup` Extension + `ScrapeEnded` Flush (`st74`) vs. Arriving `PartialExecution` Multiplier (`st71`))* | Pre-admitted `t0` `PodGroup`s (`6s -> 15s` at `2.5x`) + mid-flight `--duration 22s` cutoff (`st74`) vs. `NotAdmitted` arriving jobs (`st71`). | `st74` proves `t0` interrupted-only pods extend past `6s` to `15s` when unpreempted AND `cluster-scraper` flushes `ScrapeEnded` `PartialExecution` for all `4` jobs still running at `t=22s`. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster: 4 `t0` `PodGroup`s (`16` TPUs) recorded `PartialExecution = 6.0s` (`Preempted`, `deletionTime = t0+6s`, no `FullExecution`); 4 arriving `JobSet`s (`16` TPUs, `32s`) enter at `t=3s`. Run with `--no-skip-initial-offset --duration 22s --interrupted-duration-multiplier 2.5`.
- **Expected Behavior**: Because the `4` `t0` workloads are NOT preempted during replay, `pkg/runner` extends their `t0` pod lifetimes from `6s` to **`6.0s * 2.5 = 15.0s`**, so they complete at `t≈15s` (`COMPLETED ONLY = 4`). Meanwhile, the `4` `t=3s` `JobSet`s (`32s`) are still running at `t=22s` (`ACTIVE AT END = 4`), and `cluster-scraper` flushes `PartialExecution` (`interruptionReason: 'ScrapeEnded'`, `~19s`) for all 4 in-flight jobs on shutdown!

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~75%–88%` |
| `5.2` Queue Wait Time | `< 1.5s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~72%–86% (4 completed @15s + 4 active)` |

**Checkpoints:**
- `Section 5.4`: Additive split of `4` completed `t0` `PodGroup`s (`15s` each) + `4` active-at-end `JobSet`s (`~19s` each) -> **`EFFECTIVE SAT ≈ 72%–86%`** (`(4*4*15 + 4*4*19) / (32*22) = 544 / 704 = 77.3%`, vs `59%` if `t0` pods had died early at `6s`!).
- `cluster-scraper`: Emits `4` `FullExecution` (`~15s`) + `4` `PartialExecution` (`interruptionReason: 'ScrapeEnded'`) records.

**Must Not Happen:**
- ❌ `t0` interrupted-only pods terminating at `t=6s` instead of `t≈15s` (`2.5x`).
- ❌ `cluster-scraper` dropping in-flight `Admitted` workloads without a `ScrapeEnded` `PartialExecution` at shutdown.
