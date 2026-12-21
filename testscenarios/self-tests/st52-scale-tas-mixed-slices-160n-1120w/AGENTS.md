# `st52-scale-tas-mixed-slices-160n-1120w` — 160-Node, 1,120-Workload Mixed `4`-Node Rack, `2`-Node Pair & `1`-Node TAS Slices

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~70s` vs. `~105s`, cause: control-plane load — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `49.2%` (`~70s`) -> `69.2%` (`~105s`; target: `~62%–90% (1,120 completed)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st52-scale-tas-mixed-slices-160n-1120w --no-skip-initial-offset --speedup 0.5 --namespace kueue-optimizer-chamber-st52 --port 16452`
<!-- chamber-length-warning:end -->

- **Category**: 11. Large-Scale TAS Packing, Slices & Multi-Pool (>100 Nodes, >1,000 Workloads)
- **Focus**: Co-schedules `40` `4`-pod `t0` rack `JobSet`s (`160` pods), `80` `2`-pod pair `JobSet`s (`160` pods), and `1,000` `1`-pod TAS `Job`s across `40` racks (`160` nodes)
- **Run** (chamber `kueue-optimizer-chamber-st52`, API port `16452`, Prom `19099`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st52-scale-tas-mixed-slices-160n-1120w --no-skip-initial-offset --namespace kueue-optimizer-chamber-st52 --port 16452
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st51-scale-tas-rack-packing-128n-1088w`](../st51-scale-tas-rack-packing-128n-1088w/AGENTS.md) *(160-Node Multi-Slice (`4`/`2`/`1`-Node) TAS `JobSet`s vs. 128-Node `2`/`1`-Node TAS Jobs Pair)* | `40` `4`-node rack `t0` `JobSet`s + `80` `2`-node `JobSet`s + `1,000` `1`-node `Job`s (`st52`) vs. `64` `2`-node `t0` `Job`s + `1,024` `1`-node `Job`s (`st51`). | Both complete `100%` of workloads with `0` evictions and `0` duplicate child `Job` submissions. |

## Mechanics & Expected Metrics

- **Setup**: 160 nodes (`10` cubes / `40` racks, `8` TPUs/node = `1,280` TPUs) with TAS. At `t0`, `40` `4`-pod (`16`-TPU) `JobSet`s (`2x2x4-id`, `12s` remaining) span all `40` racks (`640` TPUs). Arrivals: `80` `2`-pod (`8`-TPU) TAS `JobSet`s (`2x2x2-id`, `9s`) + `1,000` `1`-pod (`4`-TPU) TAS `Job`s (`hostname`, `8s`) (**`1,120` workloads**, `1,320` pods).
- **Expected Behavior**: All three TAS slice granularities (`4`-node rack, `2`-node pair, `1`-node host) pack cleanly across `160` nodes without topology fragmentation deadlocks, completing all `1,120` workloads.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Peak 100% (1,280/1,280 TPUs), AVG ~68%–90%` |
| `5.2` Queue Wait Time | `Multi-slice TAS packing` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~62%–90% (1,120 completed)` |

**Checkpoints:**
- `Execution Summary`: `Initial Kueue Workloads: 40 PodGroup(s) (160 pod(s))`, `Workflows Submitted: 1080/1080`.
- `Section 5.4`: `Qualifying Workloads: 1120 (completed=1120 [1320 pods])`.

**Must Not Happen:**
- ❌ Child `Job`s owned by the `120` `JobSet`s duplicated as standalone workflows in `workflows.json` or replay.
