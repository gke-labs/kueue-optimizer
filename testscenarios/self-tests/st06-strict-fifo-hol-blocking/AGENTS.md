# `st06-strict-fifo-hol-blocking` — StrictFIFO Head-of-Line Blocking Under Heterogeneous Job Sizes

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 2. Queueing, Backfill & Topology
- **Focus**: `queueingStrategy: StrictFIFO` blocking 6 small 1-node jobs behind an inadmissible 7-node head-of-line job
- **Run** (chamber `kueue-optimizer-chamber-st06`, API port `16406`, Prom `19053`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st06-strict-fifo-hol-blocking --namespace kueue-optimizer-chamber-st06 --port 16406
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st07-best-effort-fifo-backfill`](../st07-best-effort-fifo-backfill/AGENTS.md) *(Exact A/B Twin (`StrictFIFO` vs. `BestEffortFIFO`))* | ONLY `ClusterQueue.spec.queueingStrategy` changes (`StrictFIFO` in `st06` vs. `BestEffortFIFO` in `st07`); nodes, job sizes, durations, and arrival times are 100% identical. | `st06` MUST show severe head-of-line blocking behind `js-blocker-7n`: total wall duration `~60s` (vs. `~45s` in `st07`), `Sec 5.4 EFFECTIVE SAT ≈ 49%–58%` (vs. `~66%–75%` in `st07`), and `Sec 5.2 AVG Wait Time ≈ 34s–37s` (vs. `< 6s` in `st07`; `P50` reads `33s–48s` vs. `< 2.0s`). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `cq-strict` (`StrictFIFO`). At `t=0s`, a 2-node (`8`-TPU, `30s`) anchor job starts, leaving `24` TPUs (`75%` of cluster) free. At `t=1s`, a 7-node (`28`-TPU, `15s`) blocker arrives. At `t=2s`, six 1-node (`4`-TPU, `15s`) jobs arrive.
- **Expected Behavior**: Because `js-blocker-7n` needs `28` TPUs and only `24` are free, `StrictFIFO` keeps `js-blocker-7n` AND all 6 small jobs behind it pending for `29s` while 6 out of 8 cluster nodes sit idle. At `t=30s`, `js-anchor-2n` completes, `js-blocker-7n` + one 1-node job run (`30s–45s`), and the remaining 5 small jobs finish (`45s–60s`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~49%–58% (HoL blocked)` |
| `5.2` Queue Wait Time | `AVG ~34s–37s (P50 33s–48s, histogram estimate)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~49%–58%` |

**Checkpoints:**
- `Section 5.1 (cq-strict)` & `Section 5.4`: Low utilization **`~49%–58%`** (`25%` during the first `30s` due to HoL blocking, then `100%` for `15s`, then `62.5%` for `15s`).
- `Section 5.2 (Wait Time)`: High wait time on the small jobs (`~28s–43s`), `AVG ≈ 34s–37s` (`(0 + 28 + 29 + 5 × 43) / 8 = 34s`). `P50` is interpolated from histogram buckets and reads anywhere in `33s–48s`.
- `Section 1 Gauge (kueue_pending_workloads)`: Remains `7` for almost `30s`.

**Must Not Happen:**
- ❌ Small jobs `js-small-*` admitting before `js-blocker-7n` while `queueingStrategy == StrictFIFO`.
- ❌ Cluster utilization exceeding `65%` in this trace (which would mean out-of-order backfilling occurred despite `StrictFIFO`).
