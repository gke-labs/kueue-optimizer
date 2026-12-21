# `st61-tas-single-node-failure-hotswap-same-rack` — TAS Single-Node Failure In-Place Placement Hot-Swap (`0` Workload Evictions)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~35s` vs. `~3 min`, cause: `Job` pod-failure back-off — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.1`: `AVG 43.1%` (`~35s`) -> `AVG 55.6%` (`~3 min`; target: `~54%–60% (58.0% theoretical: 408 / 704 TPU-s; 24/32 TPUs peak, quota of finished pods is returned)`)
> - `Section 5.4`: `34.3%` (`~35s`) -> `50.9%` (`~3 min`; target: `~50%–55% (54.5% theoretical: 384 / 704 TPU-s; 2 completed, 0 evicted)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st61-tas-single-node-failure-hotswap-same-rack --speedup 0.125 --scrape-interval 2s --namespace kueue-optimizer-chamber-st61 --port 16461`
<!-- chamber-length-warning:end -->

- **Category**: 13. Mid-Scenario Node Failures & Placement Hot-Swap
- **Focus**: Kueue `TASFailedNodeReplacement` + `TASReplaceNodeOnPodTermination` hot-swaps a failed rack node (`st-node-00`) to a healthy spare node (`st-node-03`) in the same `2x2x4-id` rack without evicting the Workload
- **Run** (chamber `kueue-optimizer-chamber-st61`, API port `16461`, Prom `19108`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st61-tas-single-node-failure-hotswap-same-rack --namespace kueue-optimizer-chamber-st61 --port 16461
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st63-tas-node-failure-no-spare-failfast-evict`](../st63-tas-node-failure-no-spare-failfast-evict/AGENTS.md) *(Exact TAS Rack Node-Failure A/B Twin (`1` Spare Node Hot-Swap `st61` vs. `0` Spare Nodes FailFast Eviction `st63`))* | `3`-pod (`12`-TPU) rack `Job`s leaving `st-node-03` spare in `p224-0` (`st61`) vs. `4`-pod (`16`-TPU) full-rack `Job`s leaving `0` spare nodes (`st63`) when `st-node-00` fails at `t=6s`. | `Sec 5.3 Evictions` flips from **`0` (`st61`, in-place TAS hot-swap)** to **`1` (`st63`, `NodeFailures` FailFast eviction)**, proving Kueue replaces failed TAS nodes without eviction iff a healthy spare exists in the required topology domain. |
| [`st62-tas-node-deleted-hotswap-and-scaleup`](../st62-tas-node-deleted-hotswap-and-scaleup/AGENTS.md) *(`Node` `NotReady` Hot-Swap (`st61`) vs. `Node` `Deleted` Hot-Swap + Scale-Up (`st62`))* | `Node` `Update` (`Ready=False`) in `st61` vs. `Node` `Deleted` (`!nodeExists`) + post-`t0` `Node` `New` (`st-node-08`) in `st62`. | Both `st61` and `st62` complete Wave 1 with **`0` Workload evictions** via TAS hot-swap, while `st62` additionally unblocks `4`-node full-rack Wave-2 `JobSet`s once `st-node-08` joins. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU, `2` racks of `4` nodes: `p224-0` = `st-node-00..03`, `p224-1` = `st-node-04..07`) 7-level TAS cluster. Two `3`-pod (`12`-TPU) `Indexed` `Job`s (`backoffLimit: 4`, `podset-required-topology: 2x2x4-id`, `16s`) admit at `t=0s`, leaving `1` spare node per rack. At `t=6s`, `st-node-00` fails (`Ready=False`).
- **Expected Behavior**: Pod on `st-node-00` fails immediately (`NodeFailure`); `tas-node-reconciler` sets `unhealthyNodes=[st-node-00]`, Kueue hot-swaps `TopologyAssignment` in-place to spare `st-node-03` in `p224-0` with **zero Workload evictions**, `Job` controller creates 1 replacement pod ungated onto `st-node-03`, and both `Job`s complete cleanly. The replacement pod runs its full `16s` again, so the makespan is `6s + 16s = 22s` plus the `Job` controller's fixed `10s` pod-failure back-off (wall clock, not compressed by `--speedup`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~54%–60% (58.0% theoretical: 408 / 704 TPU-s; 24/32 TPUs peak, quota of finished pods is returned)` |
| `5.2` Queue Wait Time | `< 1.5s` |
| `5.3` Evictions & Reclaims | `0 evictions (in-place hot-swap)` |
| `5.4` Effective Saturation | `~50%–55% (54.5% theoretical: 384 / 704 TPU-s; 2 completed, 0 evicted)` |

**Checkpoints:**
- `Section 5.3 (Total Evictions)`: Strictly **`0`** (in-place TAS failed-node hot-swap, NOT a Workload eviction).
- `Execution Summary`: `workloads finished = 2`, `pods failed = 1`, `pods succeeded = 6` (`3 + 3`). In a chamber that keeps `st-node-00` `NotReady` for more than `5 min` of wall clock, the node taint manager deletes the failed pod and `pods failed` reads `0`.
- `Section 5.4`: Both `Job`s (`24` TPUs total) complete uninterrupted from Kueue's Workload perspective (`Excluded: 0`); **`~50%–55%`** in a long chamber (`384 / (32 × 22) = 54.5%` zero-backoff ceiling; `51.6%` at `--speedup 0.125` with `10s` Job backoff) and about `35%` at the documented length because of the `10s` back-off.
- `cluster-scraper`: Captures `Node` `Update` (`Ready=False`) + failed pod `Deleted` + replacement pod `New` on `st-node-03` in `infra.json`.

**Must Not Happen:**
- ❌ `Section 5.3` reporting `>= 1` Workload eviction when a healthy spare node (`st-node-03`) exists in the same `2x2x4-id` rack.
- ❌ Replacement pod getting stuck `Pending` on `st-node-00` or failing to ungate onto `st-node-03`.
