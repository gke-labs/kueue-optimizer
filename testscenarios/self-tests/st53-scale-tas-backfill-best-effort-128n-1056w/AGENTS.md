# `st53-scale-tas-backfill-best-effort-128n-1056w` — 128-Node, 1,056-Workload TAS Rack-Fragmentation Blocking & `BestEffortFIFO` Backfill

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~70s` vs. `~11 min`, cause: control-plane load — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `53.5%` (`~70s`) -> `72.1%` (`~11 min`; target: `~64%–90% (1,056 completed)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st53-scale-tas-backfill-best-effort-128n-1056w --no-skip-initial-offset --speedup 0.08 --namespace kueue-optimizer-chamber-st53 --port 16453`
<!-- chamber-length-warning:end -->

- **Category**: 11. Large-Scale TAS Packing, Slices & Multi-Pool (>100 Nodes, >1,000 Workloads)
- **Focus**: Pins 1 full node (`8` TPUs) in every one of the `32` racks at `t0` (`256/1,024` TPUs), proving `4`-node full-rack TAS jobs block on topology while `1,016` `4`-TPU jobs backfill `768` free TPUs
- **Run** (chamber `kueue-optimizer-chamber-st53`, API port `16453`, Prom `19100`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st53-scale-tas-backfill-best-effort-128n-1056w --no-skip-initial-offset --namespace kueue-optimizer-chamber-st53 --port 16453
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st54-scale-tas-preferred-and-partial-t0-144n-1104w`](../st54-scale-tas-preferred-and-partial-t0-144n-1104w/AGENTS.md) *(TAS Rack-Blocked Backfill (`st53`) vs. Mixed Required/Preferred/Unconstrained TAS (`st54`) Pair)* | `32` rack-pinning `t0` blockers delaying `8` full-rack `32`-TPU jobs while `1,016` host jobs backfill (`st53`) vs. `48` `t0` `2`-pod TAS jobs (half partially bound at `t0`) + `1,056` required/preferred/unconstrained arrivals (`st54`). | `st53` delays `arr-fullrack-*` until `t >= 16s` while maintaining `> 90%` backfill utilization; `st54` reconstructs all `96` `t0` pods (`48` bound + `24`+`24` Tier-4 synthesized) and completes `1,104` workloads. |

## Mechanics & Expected Metrics

- **Setup**: 128 nodes (`32` `4`-node racks, `8` TPUs/node = `1,024` TPUs), `BestEffortFIFO`. At `t0`, `32` `8`-TPU TAS jobs pin `1` node in each of the `32` racks (`16s` remaining -> `0` completely empty `32`-TPU racks, `768` TPUs free). At `t=1s`, `8` full-rack `32`-TPU (`4×8`) TAS jobs (`2x2x4-id`) arrive, followed by `1,016` `4`-TPU `hostname` TAS jobs across `t=2s..14s` (**`1,056` workloads**).
- **Expected Behavior**: `arr-fullrack-00..07` cannot fit any single `2x2x4-id` rack at `t=1s` despite `768` free TPUs (`32 × 8 = 256` needed), proving TAS enforces rack-level `t0` occupancy; meanwhile `BestEffortFIFO` backfills the `768` free TPUs with `arr-bf-small-*` jobs and drains all `1,056` workloads once racks clear.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Backfill > 90% during rack block, AVG ~68%–90%` |
| `5.2` Queue Wait Time | `Full-rack jobs wait >= 15s; small jobs backfill` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~64%–90% (1,056 completed)` |

**Checkpoints:**
- `Section 5.1`: `cq-tas-backfill` climbs above `90%` during `2s–16s` via `BestEffortFIFO` backfill instead of stalling at `25%` (`256/1,024`).
- `Section 5.4`: `Qualifying Workloads: 1056 (completed=1056 [1080 pods])`.

**Must Not Happen:**
- ❌ `arr-fullrack-*` admitting at `t=1s` onto racks whose 4th node is already full at `t0`.
- ❌ Head-of-line blocking holding cluster utilization at `25%` under `BestEffortFIFO`.
