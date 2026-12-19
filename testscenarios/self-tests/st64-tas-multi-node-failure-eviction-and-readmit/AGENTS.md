# `st64-tas-multi-node-failure-eviction-and-readmit` — TAS Sequential Dual-Node Failure — 1st Node Hot-Swaps, 2nd Node Evicts & Re-Admits on Healthy Spares

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~30s` vs. `~3 min`, cause: `Job` pod-failure back-off — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `21.7%` (`~30s`) -> `27.3%` (`~3 min`; target: `~27%–31% (31.0% @21s: 208 / 672 TPU-s; 29.5% @22s: 208 / 704 TPU-s)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st64-tas-multi-node-failure-eviction-and-readmit --speedup 0.125 --namespace kueue-optimizer-chamber-st64 --port 16464`
> - Workload completion counts (`1/1`) did not depend on chamber length; slowing `st64` to `--speedup 0.125` stretches the `4s` gap between node faults to `32s >> 10s` `Job` back-off, taking the `0`-eviction path (within the documented `0–1 evictions` range).
<!-- chamber-length-warning:end -->

- **Category**: 13. Mid-Scenario Node Failures & Placement Hot-Swap
- **Focus**: Sequential two-node failure (`st-node-00` at `t=4s`, `st-node-01` at `t=8s`) on a `4`-pod block-level TAS `Job` with `8` block nodes (`6` remain healthy): verifies multi-node `NodeFailures` eviction and immediate re-admission onto the `6` remaining healthy nodes
- **Run** (chamber `kueue-optimizer-chamber-st64`, API port `16464`, Prom `19111`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st64-tas-multi-node-failure-eviction-and-readmit --namespace kueue-optimizer-chamber-st64 --port 16464
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st61-tas-single-node-failure-hotswap-same-rack`](../st61-tas-single-node-failure-hotswap-same-rack/AGENTS.md) *(Sequential Dual-Node Failure (`st64`) vs. Single-Node Failure (`st61`) Pair)* | Two nodes (`st-node-00` at `t=4s`, `st-node-01` at `t=8s`) failing on the same `4`-pod block `Job` (`st64`) vs. single node failure (`st61`). | Both `st-node-00` and `st-node-01` remain `Ready=False` throughout `st64` while the `4`-pod `Job` recovers onto healthy spares `st-node-02..07` and finishes cleanly. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) single-block (`st-block-00`) TAS cluster. One `4`-pod (`16`-TPU) `Job` (`backoffLimit: 8`, `podset-required-topology: gce-topology-block`, `13s`) admits at `t=0s`. `st-node-00` fails at `t=4s`; `st-node-01` fails at `t=8s` (`6` healthy nodes = `24` TPUs remain available in `st-block-00`).
- **Expected Behavior**: At `t=4s`, `st-node-00` hot-swaps in-place to a spare node. Wait: if Kueue clears `unhealthyNodes` before `t=8s`, `st-node-01` ALSO hot-swaps in-place (`0` evictions), OR if both overlap in `unhealthyNodes`, Kueue evicts (`1` `NodeFailures` eviction) and immediately re-admits onto 4 of the 6 healthy nodes (`st-node-02..07`) — in both cases completing cleanly while `st-node-00/01` stay `NotReady`!

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~35%–40% on 0-eviction path (38.1%: 256/672) or ~45%–50% on 1-eviction path (48.8%: 336/688)` |
| `5.2` Queue Wait Time | `< 1.5s` |
| `5.3` Evictions & Reclaims | `0–1 evictions (timing of 1st swap vs 2nd fault)` |
| `5.4` Effective Saturation | `~27%–31% (31.0% @21s: 208 / 672 TPU-s; 29.5% @22s: 208 / 704 TPU-s)` |

**Checkpoints:**
- `Execution Summary`: `workloads finished = 1` despite `2` permanently failed nodes (`st-node-00`, `st-node-01`). Note: in a slowed-down chamber keeping `st-node-00`/`st-node-01` `NotReady` for `> 5 min` of wall clock, the node taint manager deletes failed pods and `pods failed` can read `0`.
- `Section 5.4`: **`~27%–31%`** in a long chamber. Each replacement pod runs its full `13s` again (`t=4s→17s`, `t=8s→21s`), so the zero-overhead makespan is `21s` (`208 / (32 × 21) = 208 / 672 = 31.0%`) or `22s` (`208 / 704 = 29.5%`, and `208 / (32 × 21.5) = 30.2%` on the 1-eviction path); about `22%` at the documented length because of the `Job` controller's `10s` and `20s` pod-failure back-offs.
- `KWOK Nodes`: `st-node-00` and `st-node-01` remain `Ready=False` (`node-failed=true`), proving `Stage/node-initialize` never resurrects failed nodes prematurely.
- `cluster-scraper`: Records both `Node` `Update` (`Ready=False`) events in `infra.json` and pod replacements onto `st-node-02..07`.

**Must Not Happen:**
- ❌ KWOK `Stage/node-initialize` flipping `st-node-00` or `st-node-01` back to `Ready=True` while `kueue-optimizer.gke.io/node-failed=true` is set.
- ❌ `job-tas-block-4n` failing to finish when `6` healthy nodes (`24` TPUs >= `16` TPUs) remain in `st-block-00`.
