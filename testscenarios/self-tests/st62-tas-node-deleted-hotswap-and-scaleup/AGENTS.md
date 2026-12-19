# `st62-tas-node-deleted-hotswap-and-scaleup` — TAS Mid-Run Node Deletion Hot-Swap + Post-`t0` Replacement Node Scale-Up

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~45s` vs. `~4 min`, cause: `Job` pod-failure back-off — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.1`: `AVG 70.0%` (`~45s`) -> `AVG 75.2%` (`~4 min`; target: `~75%–88%`)
> - `Section 5.4`: `46.7%` (`~45s`) -> `67.9%` (`~4 min`; target: `~67%–72% (70.1% over 30s: 656 / 936 TPU-s; 4 completed)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st62-tas-node-deleted-hotswap-and-scaleup --speedup 0.125 --scrape-interval 2s --namespace kueue-optimizer-chamber-st62 --port 16462`
<!-- chamber-length-warning:end -->

- **Category**: 13. Mid-Scenario Node Failures & Placement Hot-Swap
- **Focus**: `Node` `Deleted` hot-swap (`!nodeExists` immediate replacement onto spare `st-node-03`) followed by post-`t0` `Node` `New` (`st-node-08` joining rack `p224-0`) unblocking full-rack `4`-node Wave-2 `JobSet`s
- **Run** (chamber `kueue-optimizer-chamber-st62`, API port `16462`, Prom `19109`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st62-tas-node-deleted-hotswap-and-scaleup --namespace kueue-optimizer-chamber-st62 --port 16462
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st61-tas-single-node-failure-hotswap-same-rack`](../st61-tas-single-node-failure-hotswap-same-rack/AGENTS.md) *(`Node` `Deleted` + Scale-Up (`st62`) vs. `Node` `NotReady` (`st61`) Hot-Swap Pair)* | Mid-run `Node` deletion + replacement node addition (`st62`) vs. mid-run `Ready=False` transition (`st61`). | Both achieve `0` Workload evictions; `st62` completes `4/4` `JobSet`s including `2` full-rack Wave-2 jobs requiring the newly added `st-node-08`. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) TAS cluster (`2` racks of `4` nodes). Wave 1 (`t=0s`): two `3`-pod TAS `JobSet`s (`backoffLimit: 4`, `14s`). At `t=5s`, `st-node-00` is **Deleted** (`EventDeleted`), triggering hot-swap to `st-node-03`. Wave 2 (`t=9s`): two `4`-pod full-rack TAS `JobSet`s (`10s`) arrive; at `t=11s`, replacement `st-node-08` joins `p224-0` (`EventNew`).
- **Expected Behavior**: Wave 1 survives `st-node-00` deletion with `0` Workload evictions via hot-swap to `st-node-03`. Adding `st-node-08` restores `p224-0` to `4` healthy nodes (`st-node-01,02,03,08`), allowing both `4`-pod full-rack Wave-2 `JobSet`s to admit and succeed once Wave 1 finishes.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~75%–88%` |
| `5.2` Queue Wait Time | `Wave 1 < 1.5s, Wave 2 ~10s–12s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~67%–72% (70.1% over 30s: 656 / 936 TPU-s; 4 completed)` |

**Checkpoints:**
- `Section 5.3 (Total Evictions)`: Strictly **`0`**.
- `Execution Summary`: All **`4/4` `JobSet`s** complete (`workloads finished = 4`). Note: failed pods deleted by node deletion or node taint-manager GC (when a failed node remains `NotReady` for `> 5 min` wall clock in slowed-down runs) may reduce `pods failed` to `0`.
- `Section 5.4`: **`~67%–72%`** in a long chamber (`656 / 936` TPU-s = `70.1%` over the `30s` makespan with `6s` at `28` TPUs between `t=5s` and `t=11s`; zero-overhead `29s` makespan = `656 / 904 = 72.6%`) and about `48%` at the documented length because of the `Job` controller's fixed `10s` pod-failure back-off.
- `cluster-scraper`: `infra.json` records `Node` `Deleted` (`st-node-00`) at `t≈5s` and `Node` `New` (`st-node-08`) at `t≈11s` via real-time `watchNodesLoop`.

**Must Not Happen:**
- ❌ Wave-2 `4`-node full-rack `JobSet` deadlocking in `Pending` (would happen if post-`t0` `Node` `New` `st-node-08` were ignored).
- ❌ Wave-1 `JobSet` getting evicted when `st-node-00` is deleted while `st-node-03` is idle in `p224-0`.
