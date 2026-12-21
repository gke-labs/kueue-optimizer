# `st51-scale-tas-rack-packing-128n-1088w` — 128-Node, 1,088-Workload 7-Level TAS Pair & Host Packing with `64` `t0` TAS Jobs

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~70s` vs. `~115s`, cause: control-plane load — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `61.6%` (`~70s`) -> `71.8%` (`~115s`; target: `~65%–92% (1,088 completed)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st51-scale-tas-rack-packing-128n-1088w --no-skip-initial-offset --speedup 0.5 --namespace kueue-optimizer-chamber-st51 --port 16451`
<!-- chamber-length-warning:end -->

- **Category**: 11. Large-Scale TAS Packing, Slices & Multi-Pool (>100 Nodes, >1,000 Workloads)
- **Focus**: Validates 7-level TAS `topologyAssignment` seeding across `64` `2`-node `t0` TAS `PodGroup`s (`512` TPUs) and `1,024` arriving TAS jobs on `128` nodes
- **Run** (chamber `kueue-optimizer-chamber-st51`, API port `16451`, Prom `19098`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st51-scale-tas-rack-packing-128n-1088w --no-skip-initial-offset --namespace kueue-optimizer-chamber-st51 --port 16451
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st46-scale-quota-saturation-128n-1056w`](../st46-scale-quota-saturation-128n-1056w/AGENTS.md) *(128-Node TAS Packing vs. Quota-Only Baseline Pair)* | 7-level TAS `st-slice-topology` (`st51`) vs. quota-only (`st46`). | Both achieve `100.0%` peak CQ utilization (`1,024/1,024` TPUs) and `0` evictions across >1,050 workloads. |
| [`st55-scale-tas-dual-flavor-256n-1200w`](../st55-scale-tas-dual-flavor-256n-1200w/AGENTS.md) *(128-Node Single-Pool TAS vs. 256-Node Dual-`ResourceFlavor` TAS Scale Pair)* | `128` nodes / `1,024` TPUs / 1 flavor (`st51`) vs. `256` nodes / `2,048` TPUs / 2 flavors (`st55`, `1,200` workloads). | Both complete `100%` of >1,080 TAS workloads with `0` evictions while `st55` doubles concurrent pod capacity to `512` pods (`2,048` TPUs). |

## Mechanics & Expected Metrics

- **Setup**: 128 nodes (`8` cubes / `32` racks, `8` TPUs/node = `1,024` TPUs) with 7-level `st-slice-topology`. At `t0`, `64` `Admitted` `2`-pod (`8`-TPU) TAS `Job`s (`podset-required-topology: 2x2x2-id`, `12s` remaining) occupy `4` TPUs on every node (`512/1,024` TPUs). `1,024` `1`-pod (`4`-TPU) TAS `Job`s (`hostname`, `9s`) arrive in 4 waves of `256` (`t=1s, 4s, 8s, 12s`) for **`1,088` total TAS workloads**.
- **Expected Behavior**: Kueue's TAS cache ingests all `64` `t0` `topologyAssignment`s (`4/8` TPUs used per node), packs the first `128` arrivals onto the remaining `4` TPUs of each node (`1,024/1,024` TPUs), and completes all `1,088` TAS workloads with `0` evictions.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Peak 100% (1,024/1,024 TPUs), AVG ~70%–92%` |
| `5.2` Queue Wait Time | `4-wave TAS drain` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~65%–92% (1,088 completed)` |

**Checkpoints:**
- `Execution Summary`: `Initial Kueue Workloads: 64 PodGroup(s) (128 pod(s))`, `Workflows Submitted: 1024/1024`.
- `Section 5.1`: `cq-tas-pack` peaks at **`100.0%`** (`1,024 / 1,024` TPUs).
- `Section 5.4`: `Qualifying Workloads: 1088 (completed=1088 [1152 pods])`.

**Must Not Happen:**
- ❌ TAS double-booking any node above `8` TPUs (`pods[pend]` stuck due to missing `t0` `topologyAssignment`).
- ❌ `cluster-scraper` omitting `podSetAssignments[].topologyAssignment` in `execution-time.json`.
