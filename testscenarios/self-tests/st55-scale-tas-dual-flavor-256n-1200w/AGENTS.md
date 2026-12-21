# `st55-scale-tas-dual-flavor-256n-1200w` — 256-Node (`2,048`-TPU), 1,200-Workload Dual-`ResourceFlavor` TAS Fleet Stress Test

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~50s` vs. `~75s`, cause: control-plane load — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `47.2%` (`~50s`) -> `66.6%` (`~75s`; target: `~58%–88% (1,200 completed)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st55-scale-tas-dual-flavor-256n-1200w --no-skip-initial-offset --speedup 0.5 --namespace kueue-optimizer-chamber-st55 --port 16455`
<!-- chamber-length-warning:end -->

- **Category**: 11. Large-Scale TAS Packing, Slices & Multi-Pool (>100 Nodes, >1,000 Workloads)
- **Focus**: Largest node & workload scale test: `256` KWOK nodes (`64` racks, `2,048` TPUs) across 2 TAS `ResourceFlavor`s (`st-tpu-pool-a`, `st-tpu-pool-b`) with `128` `t0` TAS jobs (`256` pods) and `1,072` arrivals
- **Run** (chamber `kueue-optimizer-chamber-st55`, API port `16455`, Prom `19102`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st55-scale-tas-dual-flavor-256n-1200w --no-skip-initial-offset --namespace kueue-optimizer-chamber-st55 --port 16455
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st51-scale-tas-rack-packing-128n-1088w`](../st51-scale-tas-rack-packing-128n-1088w/AGENTS.md) *(256-Node Dual-Flavor TAS Fleet (`st55`) vs. 128-Node Single-Flavor TAS (`st51`))* | `256` nodes (`2,048` TPUs, `st-tpu-pool-a` + `st-tpu-pool-b`, `1,200` workloads) vs. `128` nodes (`1,024` TPUs, `1,088` workloads). | `st55` syncs `256` nodes without ConfigMap overflow and saturates both `1,024`-TPU flavors concurrently (`2,048` TPUs total). |

## Mechanics & Expected Metrics

- **Setup**: **256 nodes** (`16` cubes / `64` racks, `8` TPUs/node = **`2,048` TPUs**) split across `st-tpu-pool-a` (`128` nodes, `1,024` TPUs) and `st-tpu-pool-b` (`128` nodes, `1,024` TPUs) inside `cq-tas-dual-256n` (`2,048` TPUs). At `t0`, `128` `2`-pod (`8`-TPU) TAS `Job`s (`1,024` TPUs across both pools, `12s` remaining) run alongside `1,072` arriving `4`-TPU TAS `Job`s (`9s`) for **`1,200` total workloads** (`1,328` pods).
- **Expected Behavior**: Both `st-tpu-pool-a` and `st-tpu-pool-b` saturate up to `1,024` TPUs each (`512` concurrent pods across `256` nodes!), `cluster-scraper` captures all `256` nodes, both `ResourceFlavor`s, and all `1,200` workflows cleanly, and all `1,200` workloads finish.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Peak ~100% (2,048/2,048 TPUs), AVG ~60%–88%` |
| `5.2` Queue Wait Time | `Dual-flavor 512-pod concurrency` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~58%–88% (1,200 completed)` |

**Checkpoints:**
- `Execution Summary`: `256` synced KWOK Nodes, `Initial Kueue Workloads: 128 PodGroup(s) (256 pod(s))`, `Workflows Submitted: 1072/1072`.
- `Section 5.1`: `cq-tas-dual-256n` peaks near **`100.0%`** (`2,048 / 2,048` TPUs).
- `Section 5.4`: `Qualifying Workloads: 1200 (completed=1200 [1328 pods])`.

**Must Not Happen:**
- ❌ ConfigMap `1MiB` overflow when syncing `256` nodes (`pkg/chamber` dynamically omits `kwok-nodes.yaml` >50 nodes).
- ❌ Flavor mismatch assigning `st-tpu-pool-a` `t0` pods to `st-tpu-pool-b`.
