# `st63-tas-node-failure-no-spare-failfast-evict` — TAS Node Failure With Zero Spare Nodes — `FailFast` `NodeFailures` Eviction & Recovery (Twin of st61)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~35s` vs. `~4 min`, cause: `Job` pod-failure back-off — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.2` (scenario seconds): `AVG 2.8s` (`~35s`) -> `AVG 2.4s` (`~4 min`; target: `< 2.0s initial, re-admit ~7s after evict (3-adm AVG ~2.3s–2.6s)`)
> - `Section 5.4`: `42.5%` (`~35s`) -> `50.7%` (`~4 min`; target: `~49%–53% (51.9% theoretical: 448 / 864 TPU-s; 6s aborted slice excluded)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st63-tas-node-failure-no-spare-failfast-evict --speedup 0.125 --namespace kueue-optimizer-chamber-st63 --port 16463`
<!-- chamber-length-warning:end -->

- **Category**: 13. Mid-Scenario Node Failures & Placement Hot-Swap
- **Focus**: Direct A/B twin of `st61` using `4`-pod full-rack `Job`s (`0` spare nodes in `p224-0`): `TASFailedNodeReplacementFailFast` immediately evicts with `NodeFailures`, then re-admits once `st-node-00` recovers at `t=13s`
- **Run** (chamber `kueue-optimizer-chamber-st63`, API port `16463`, Prom `19110`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st63-tas-node-failure-no-spare-failfast-evict --namespace kueue-optimizer-chamber-st63 --port 16463
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st61-tas-single-node-failure-hotswap-same-rack`](../st61-tas-single-node-failure-hotswap-same-rack/AGENTS.md) *(Exact TAS Rack Node-Failure A/B Twin (`0` Spare Nodes FailFast Eviction `st63` vs. `1` Spare Node Hot-Swap `st61`))* | `4`-pod full-rack `Job` (`0` spares, `st63`) vs. `3`-pod rack `Job` (`1` spare, `st61`). | `st63` records `1` `NodeFailures` eviction + `PartialExecution (interruptionReason='NodeFailure')` before re-admitting on `st-node-00` recovery at `t=13s`, whereas `st61` records `0` evictions. |

## Mechanics & Expected Metrics

- **Setup**: Identical 8-node (`32`-TPU, `2` racks of `4` nodes) TAS cluster and `t=6s` `st-node-00` failure as `st61`, except both `Job`s request **all `4` nodes (`16` TPUs) per rack** (`0` spare nodes). At `t=13s`, `st-node-00` recovers (`Ready=True`).
- **Expected Behavior**: Healthy rack `p224-1`'s `Job` finishes uninterrupted at `t≈14s`. Affected rack `p224-0`'s `Job` cannot hot-swap (`0` spare nodes in `p224-0`), so Kueue immediately evicts its Workload (`NodeFailures`) at `t≈6s`, holds it suspended while `st-node-00` is down (`6s–13s`), and re-admits it at `t≈13s` to run `14s` to completion.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~60%–69% (62.9% theoretical)` |
| `5.2` Queue Wait Time | `< 2.0s initial, re-admit ~7s after evict (3-adm AVG ~2.3s–2.6s)` |
| `5.3` Evictions & Reclaims | `1 eviction (NodeFailures)` |
| `5.4` Effective Saturation | `~49%–53% (51.9% theoretical: 448 / 864 TPU-s; 6s aborted slice excluded)` |

**Checkpoints:**
- `Section 5.3 (Total Evictions)`: **`1` eviction** (`NodeFailures` — contrasting with `0` in `st61`).
- `Execution Summary`: Both `2/2` `Job`s finish (`workloads finished = 2`). Note: in a slowed-down chamber where `st-node-00` stays `NotReady` for `> 5 min` of wall clock (or once evicted pods are GC'd), the node taint manager deletes the failed pod and `pods failed` can read `0`.
- `Section 5.4`: **`~49%–53%`** in a long chamber. The evicted `Job` restarts its full `14s` at `t=13s`, so the makespan is `27s` and the ceiling is `448 / (32 × 27) = 51.9%`; about `43%` at the documented length.
- `cluster-scraper`: Emits `PartialExecution` (`interruptionReason: 'NodeFailure'`, `preempted: false`) at `t≈6s`, followed by re-`Admitted` at `t≈13s` and `FullExecution` (`~14s`).

**Must Not Happen:**
- ❌ `Section 5.3` reporting `0` evictions when `0` spare nodes exist in the required `2x2x4-id` rack.
- ❌ `cluster-scraper` mislabeling a `NodeFailures` eviction as `preempted: true`.
