# `st30-inadmissible-oversized-workload-rejection` — Permanently Inadmissible Oversized Workloads (`64` TPUs Requested on a `32`-TPU Cluster)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 6. Tricky Accounting & Edge Cases
- **Focus**: Graceful handling of permanently `inadmissible` jobs (`Unadmitted: 2 [32 pods]`) without hang, crash, or saturation inflation
- **Run** (chamber `kueue-optimizer-chamber-st30`, API port `16430`, Prom `19077`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st30-inadmissible-oversized-workload-rejection --duration 42s --namespace kueue-optimizer-chamber-st30 --port 16430
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st01-50pct-single-cq-quota-cap`](../st01-50pct-single-cq-quota-cap/AGENTS.md) *(Oversized `inadmissible` Monster Guard (`st30`) vs. Clean Half-Cluster Load (`st01`) Pair)* | `st30` injects two impossible `16`-node (`64`-TPU > `32`-TPU cluster) JobSets alongside 4 valid `1`-node (`4`-TPU) JobSets (`--duration 42s`). | The 2 oversized `64`-TPU jobs MUST remain in `Unadmitted: 2 [32 pods]` (`pending=2`), contributing `0.00%` to `Sec 5.4` (`EFFECTIVE SAT ≈ 40%–45%` from the 4 valid jobs only). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `cq-guard` (`32` TPUs). 4 valid 1-node (`4`-TPU, `35s`) jobs arrive at `t=0s` (`16` TPUs = `50%` of cluster), plus 2 impossible 16-node (`64`-TPU) jobs at `t=1s` that exceed both CQ quota and physical cluster size (bounded by `--duration 42s`).
- **Expected Behavior**: All 4 valid jobs admit at `t=0s` and complete cleanly at `t=35s`. Both `js-oversized-*` workloads remain permanently `Pending` (`status=inadmissible` in `kueue_pending_workloads`) until `--duration 42s` concludes the test.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~40%–45% (16/32 TPUs for 35s of 42s)` |
| `5.2` Queue Wait Time | `Valid jobs < 1.0s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~40%–45% (Unadmitted: 2 [32 pods])` |

**Checkpoints:**
- `Execution Summary`: `Workloads Status: admitted=0, pending=2, finished=4` (surfacing the 2 unrunnable workloads).
- `Section 1 Gauge (kueue_pending_workloads{status='inadmissible'})`: Constant `2.00` throughout the run.
- `Section 5.4 (Effective Saturation)`: Subtitle shows `Qualifying Workloads: 4 (completed=4 [4 pods], active_at_end=0 [0 pods]) | Excluded (preempted/reclaimed/failed): 0 [0 pods] | Unadmitted: 2 [32 pods]`. `EFFECTIVE SAT` reflects ONLY the 4 completed valid jobs (`560 / 1,344 TPU-s ≈ 40%–45%`).

**Must Not Happen:**
- ❌ Unadmitted `64`-TPU workloads being counted as `Active at End` (which would push `EFFECTIVE SAT` above `400%`).
- ❌ `kueue-optimizer testrunner` or `pkg/metrics` crashing when workloads have `status.admission == None`.
