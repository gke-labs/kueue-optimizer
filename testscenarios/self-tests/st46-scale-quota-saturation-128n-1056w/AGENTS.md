# `st46-scale-quota-saturation-128n-1056w` — 128-Node, 1,056-Workload Quota-Only Full Saturation with 128 In-Flight `t0` Jobs

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~60s` vs. `~105s`, cause: control-plane load — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `62.8%` (`~60s`) -> `73.6%` (`~105s`; target: `~65%–92% (1,056 completed)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st46-scale-quota-saturation-128n-1056w --no-skip-initial-offset --speedup 0.5 --namespace kueue-optimizer-chamber-st46 --port 16446`
<!-- chamber-length-warning:end -->

- **Category**: 10. Large-Scale Quota-Only Admission (>100 Nodes, >1,000 Workloads — No TAS)
- **Focus**: Validates chamber throughput, `t0` quota accounting (`512/1,024` TPUs), and live `cluster-scraper` parity at >100 nodes and >1,000 workloads without TAS
- **Run** (chamber `kueue-optimizer-chamber-st46`, API port `16446`, Prom `19093`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st46-scale-quota-saturation-128n-1056w --no-skip-initial-offset --namespace kueue-optimizer-chamber-st46 --port 16446
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st51-scale-tas-rack-packing-128n-1088w`](../st51-scale-tas-rack-packing-128n-1088w/AGENTS.md) *(128-Node Quota-Only vs. 7-Level TAS Packing Scale Pair)* | Quota-only `ResourceFlavor` without `Topology` (`st46`, `1,056` workloads) vs. 7-level `st-slice-topology` TAS packing (`st51`, `1,088` workloads) on `128` nodes (`1,024` TPUs). | Both hit `100.0%` peak quota utilization (`1,024/1,024` TPUs) with `0` evictions and `100%` completion; `cluster-scraper` records `Topology` + `podSetAssignments[].topologyAssignment` in `st51` and omits them in `st46`. |
| [`st47-scale-quota-preemption-128n-1080w`](../st47-scale-quota-preemption-128n-1080w/AGENTS.md) *(128-Node Non-Preemptive Saturation vs. Intra-CQ `LowerPriority` Preemption Pair)* | Single priority `withinClusterQueue: Never` (`st46`) vs. `p-high` burst preempting `64` `t0` `p-low` `PodGroup`s (`withinClusterQueue: LowerPriority`, `st47`). | `Sec 5.3` shifts from `0` (`st46`) to `>= 64` `InClusterQueue` evictions + `[+64 preempted-t0 resubmit]` (`st47`). |

## Mechanics & Expected Metrics

- **Setup**: 128 simulated KWOK nodes (`8` TPUs/node = `1,024` TPUs, no TAS), single `cq-scale-full` (`1,024` TPUs). At `t0`, `128` `Admitted` `batch/v1` `Job`s (`4` TPUs each = `512` TPUs, `12s` remaining) run across `st-node-000..127`. `928` `NotAdmitted` `Job`s (`4` TPUs, `9s`) arrive across 4 waves (`128` at `t=1s`, `256` at `t=3s`, `256` at `t=6s`, `288` at `t=9s`) for **`1,056` total workloads**.
- **Expected Behavior**: `128` `t0` `PodGroup`s hold `512/1,024` TPUs immediately at `t0`; the first `128` arrivals at `t=1s` fill the remaining `512` TPUs (`1,024/1,024 = 100%`), while the remaining `800` arrivals drain across waves with `0` evictions and `1,056/1,056` completed workloads.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Peak 100% (1,024/1,024 TPUs), AVG ~70%–92%` |
| `5.2` Queue Wait Time | `Staircase waves (AVG ~12s–26s)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~65%–92% (1,056 completed)` |

**Checkpoints:**
- `Execution Summary`: `Initial Kueue Workloads: 128 PodGroup(s) (128 pod(s))`, `Workflows Submitted: 928/928`.
- `Section 5.1`: `cq-scale-full` peaks at **`100.0%`** (`1,024 / 1,024` TPUs).
- `Section 5.3`: **`0`** evictions.
- `Section 5.4`: `Qualifying Workloads: 1056 (completed=1056 [1056 pods])` with high effective saturation (`~65%–92%`).

**Must Not Happen:**
- ❌ `cq-scale-full` admitting >128 new `4`-TPU jobs at `t=1s` while `128` `t0` `PodGroup`s occupy `512` TPUs.
- ❌ Any dropped/failed pods or missing terminal `Pod` `Deleted` events when captured by `cluster-scraper`.
