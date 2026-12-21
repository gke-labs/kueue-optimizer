# `st56-scale-tas-preempt-within-cq-128n-1060w` — 128-Node, 1,060-Workload TAS Intra-CQ Preemption (`2x2x2-id` Evicting `64` `t0` TAS Jobs)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 12. Large-Scale TAS Preemption, Reclaim, Fair Sharing & Hybrid (>100 Nodes, >1,000 Workloads)
- **Focus**: Verifies TAS topology-aware preemption evicts `64` `t0` `p-low` TAS `PodGroup`s (`32` node-pairs = `512` TPUs) for `32` arriving `2`-node `p-high` TAS jobs and dynamically resubmits all `64` victims
- **Run** (chamber `kueue-optimizer-chamber-st56`, API port `16456`, Prom `19103`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st56-scale-tas-preempt-within-cq-128n-1060w --no-skip-initial-offset --namespace kueue-optimizer-chamber-st56 --port 16456
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st47-scale-quota-preemption-128n-1080w`](../st47-scale-quota-preemption-128n-1080w/AGENTS.md) *(128-Node TAS vs. Quota-Only Intra-CQ Preemption Pair)* | 7-level TAS `2x2x2-id` preemption (`st56`, `1,060` workloads) vs. quota-only preemption (`st47`, `1,080` workloads). | Both evict `>= 64` `t0` `p-low` `PodGroup`s (`512` TPUs) at `t=3s` and dynamically resubmit all `64` victims. |

## Mechanics & Expected Metrics

- **Setup**: 128 nodes (`32` racks, `1,024` TPUs) with TAS, `withinClusterQueue: LowerPriority`. At `t0`, `64` `p-low` `8`-TPU TAS jobs (`st-node-000..063`, `34s` remaining) + `64` `p-high` `8`-TPU TAS jobs (`st-node-064..127`, `20s` remaining) occupy `100%` of the cluster (`128` `t0` workloads). At `t=3s`, `32` `2`-node (`16`-TPU) `p-high` TAS jobs (`2x2x2-id`) arrive, followed by `900` `4`-TPU TAS jobs across `t=8s..18s` (**`1,060` workloads**).
- **Expected Behavior**: At `t=3s`, Kueue's TAS preemptor evicts `64` `t0` `p-low` TAS `PodGroup`s to free `32` contiguous `2x2x2-id` node pairs, admits all `32` `p-high` `2`-node TAS jobs immediately, dynamically resubmits the `64` `p-low` TAS `Job`s (`[+64 preempted-t0 resubmit]`), and completes all `1,060` workloads.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Peak 100% (1,024/1,024 TPUs), AVG ~68%–90%` |
| `5.2` Queue Wait Time | `p-high < p-low wait (the t=3s burst admits right after the preemption)` |
| `5.3` Evictions & Reclaims | `>= 64 InClusterQueue TAS evictions` |
| `5.4` Effective Saturation | `~60%–88% (1,060 completed)` |

**Checkpoints:**
- `Execution Summary`: `Initial Kueue Workloads: 128 PodGroup(s)`, `[+64 preempted-t0 resubmit]`.
- `Section 5.3`: **`>= 64`** `InClusterQueue` TAS evictions.
- `Section 5.4`: `Qualifying Workloads: 1060 (completed=1060)`, `Excluded: 0` (the `64` preempted `t0` workloads are resubmitted and complete). At the documented length, `1–4` of the workloads were reported as `Excluded` in some validation runs although every workload finished; this did not occur in the 15-minute runs.

**Must Not Happen:**
- ❌ TAS preemption failing to free contiguous `2x2x2-id` node pairs occupied by `t0` `PodGroup`s.
