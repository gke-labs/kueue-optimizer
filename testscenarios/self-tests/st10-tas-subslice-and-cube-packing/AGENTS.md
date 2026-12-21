# `st10-tas-subslice-and-cube-packing` — 7-Level Topology-Aware Scheduling (TAS) Exact Binary Tree Cube Packing

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 2. Queueing, Backfill & Topology
- **Focus**: Kueue `Topology` + `ResourceFlavor.spec.topologyName` + `kueue.x-k8s.io/podset-required-topology` packing `8+4+2+1+1 = 16` nodes
- **Run** (chamber `kueue-optimizer-chamber-st10`, API port `16410`, Prom `19057`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st10-tas-subslice-and-cube-packing --namespace kueue-optimizer-chamber-st10 --port 16410
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st40-t0-tas-topology-domain-occupancy`](../st40-t0-tas-topology-domain-occupancy/AGENTS.md) *(Greenfield TAS Cube Packing (`st10`) vs. Pre-Occupied `t0` TAS Cube Packing (`st40`) Pair)* | `st10` packs `8+4+2+1+1 = 16` fresh `t=0s` nodes, whereas `st40` starts with `p244-0` (`8` nodes) + `p224-2` (`4` nodes) already occupied by `t0` `PodGroup`s and schedules new `2x2x4` and `2x4x4` arrivals against `t0` TAS state. | Both runs achieve `0` pod collisions; in `st40`, `arr-tas-4n-fit` lands immediately (`< 2s`) on disjoint `p224-3` while `arr-tas-8n-wait` queues `~26s` until `init-tas-8n` frees `p244-0`. |

## Mechanics & Expected Metrics

- **Setup**: 16-node (`64`-TPU) v7x cube with full 7-level hierarchy (`block -> 4x4x4 -> 2x4x4 -> 2x2x4 -> 2x2x2 -> 2x2x1 -> hostname`). 5 workloads submitted at `t=0s` whose binary partition sizes sum to `8 + 4 + 2 + 1 + 1 = 16` nodes (`64/64` TPUs).
- **Expected Behavior**: Kueue TAS assigns each JobSet to a non-overlapping aligned sub-tree (`p244-0`, `p224-2`, `p222-6`, `p221-14`, `p221-15`) on the very first scheduling cycle with zero fragmentation.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `93%–100% (64/64 TPUs)` |
| `5.2` Queue Wait Time | `< 1.5s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `92%–100%` |

**Checkpoints:**
- `Execution Summary`: `Workflows Submitted: 5/5`, `Workloads Status: ... finished=5`, `KWOK Pods Status: ... succeeded=16, pending=0`.
- `Section 5.1` & `Section 5.4`: **`93%–100%`** (`64/64` TPUs packed across all 16 nodes).
- `Section 5.2`: `< 1.5s` (all 5 TAS shapes admit simultaneously).

**Must Not Happen:**
- ❌ Misaligned 1-node or 2-node placement splintering the `2x4x4` or `2x2x4` domain and forcing `js-tas-8n` to wait (`Wait > 5s`).
- ❌ Pods stuck in `Pending` due to missing node topology labels.
