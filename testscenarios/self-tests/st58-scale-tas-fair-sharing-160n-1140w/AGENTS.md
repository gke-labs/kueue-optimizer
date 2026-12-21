# `st58-scale-tas-fair-sharing-160n-1140w` — 160-Node, 1,140-Workload 4-CQ TAS Preemption-Based Fair Sharing

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 12. Large-Scale TAS Preemption, Reclaim, Fair Sharing & Hybrid (>100 Nodes, >1,000 Workloads)
- **Focus**: TAS counterpart to `st49`: verifies `InCohortFairSharing` + TAS domain eviction & reassignment across `160` nodes (`40` racks, `1,280` TPUs) and `1,140` TAS workloads
- **Run** (chamber `kueue-optimizer-chamber-st58`, API port `16458`, Prom `19105`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st58-scale-tas-fair-sharing-160n-1140w --no-skip-initial-offset --namespace kueue-optimizer-chamber-st58 --port 16458
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st49-scale-quota-fair-sharing-160n-1160w`](../st49-scale-quota-fair-sharing-160n-1160w/AGENTS.md) *(160-Node TAS (`st58`) vs. Quota-Only (`st49`) 4-CQ Fair Sharing Pair)* | 7-level TAS (`st58`, `1,140` workloads) vs. quota-only (`st49`, `1,160` workloads) on `160` nodes (`1,280` TPUs). | Both trigger `>= 120` `InCohortFairSharing` evictions (`120` `t0` monopolizer `PodGroup`s at `t=3s`) so all 4 CQs converge to `320` TPUs (`25%` each). |

## Mechanics & Expected Metrics

- **Setup**: 160 nodes (`40` racks, `1,280` TPUs) with TAS, `cohort-tas-fs` (`1,280` TPUs) shared by `cq-tas-fs1..4` (`weight=1`, `reclaimWithinCohort: Any`). At `t0`, `cq-tas-fs1` occupies `100%` of the cohort (`160` `8`-TPU TAS jobs, `28s` remaining). At `t=3s`, `cq-tas-fs2..4` each submit `40` `8`-TPU TAS jobs (`320` TPUs each), followed by `860` `4`-TPU TAS jobs across `t=11s..21s` (**`1,140` workloads**).
- **Expected Behavior**: Fair Sharing preempts `120` of `cq-tas-fs1`'s `160` `t0` TAS `PodGroup`s at `t=3s`, frees their TAS node domains for `cq-tas-fs2..4` (`320` TPUs each), dynamically resubmits the `120` victims, and drains all `1,140` TAS workloads.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Cohort ~75%–95%, 4 TAS CQs equalized ~320 TPUs` |
| `5.2` Queue Wait Time | `fs2..fs4 burst waits < 6s` |
| `5.3` Evictions & Reclaims | `>= 120 InCohortFairSharing TAS evictions (120 t0 PodGroups at t=3s)` |
| `5.4` Effective Saturation | `~60%–88% (1,140 completed)` |

**Checkpoints:**
- `Section 5.3`: **`>= 120`** `InCohortFairSharing` TAS evictions: exactly `120` `t0` TAS `PodGroup`s of `cq-tas-fs1` at `t=3s`, then further Fair Sharing preemptions between the four queues while the later arrival waves rebalance (total `~170–195` at the documented length, `248` in a 15-minute chamber).
- `Section 5.4`: `Qualifying Workloads: 1140 (completed=1140)`. At the documented length, `1–4` of the workloads were reported as `Excluded` in some validation runs although every workload finished; this did not occur in the 15-minute runs.

**Must Not Happen:**
- ❌ TAS topology cache retaining stale `t0` victim domain reservations after Fair-Sharing eviction.
