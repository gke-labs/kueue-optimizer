# `st07-best-effort-fifo-backfill` — BestEffortFIFO Out-of-Order Backfill Eliminating Head-of-Line Blocking (Twin of st06)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 2. Queueing, Backfill & Topology
- **Focus**: Direct A/B twin of `st06` with `queueingStrategy: BestEffortFIFO` proving out-of-order backfill
- **Run** (chamber `kueue-optimizer-chamber-st07`, API port `16407`, Prom `19054`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st07-best-effort-fifo-backfill --namespace kueue-optimizer-chamber-st07 --port 16407
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st06-strict-fifo-hol-blocking`](../st06-strict-fifo-hol-blocking/AGENTS.md) *(Exact A/B Twin (`BestEffortFIFO` Backfill vs. `StrictFIFO` HoL Blocking))* | ONLY `ClusterQueue.spec.queueingStrategy` changes (`BestEffortFIFO` in `st07` vs. `StrictFIFO` in `st06`). | `st07` MUST backfill all 6 small 1-node jobs ahead of `js-blocker-7n` at `t=2s`, reducing wall-clock makespan by `~15s` (`~45s` vs. `~60s`), boosting `Sec 5.4 EFFECTIVE SAT` by `+15pp..+20pp`, and collapsing `Sec 5.2 P50 Wait Time` from `33s–48s` to `< 2.0s`. |

## Mechanics & Expected Metrics

- **Setup**: Identical 8-node cluster, identical job sizes, and identical arrival timestamps as `st06`, changing ONLY `queueingStrategy` from `StrictFIFO` to `BestEffortFIFO`.
- **Expected Behavior**: When `js-blocker-7n` cannot fit at `t=1s`, `BestEffortFIFO` immediately admits all 6 small 1-node jobs (`24` TPUs) at `t=2s` into the 6 free nodes (`100%` cluster fill from `t=2s` to `t=17s`), completes them all before `js-anchor-2n` finishes at `t=30s`, and then runs `js-blocker-7n` from `t=30s` to `t=45s` — cutting total makespan from `60s` (`st06`) down to `45s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~66%–75% (+16pp over st06)` |
| `5.2` Queue Wait Time | `P50 < 2.0s (vs 33s–48s in st06)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~66%–75%` |

**Checkpoints:**
- `Section 5.1` & `Section 5.4`: Higher utilization **`~66%–75%`** (vs `~52%` in `st06`) because total makespan shrinks by `25%` (`45s` vs `60s`) for the exact same total TPU-seconds (`1,020 TPU-s`).
- `Section 5.2 (Wait Time)`: Median wait time drops from `33s–48s` (`st06`) to **`< 2.0s`** because 7 of the 8 jobs (`js-anchor-2n` + all 6 `js-small-*`) start immediately upon arrival.

**Must Not Happen:**
- ❌ `P50` wait time matching `st06` (`>20s`) — would mean `BestEffortFIFO` failed to backfill past `js-blocker-7n`.
