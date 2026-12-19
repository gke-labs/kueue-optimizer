# `st49-scale-quota-fair-sharing-160n-1160w` — 160-Node, 1,160-Workload 4-CQ Preemption-Based Fair Sharing Against `t0` Monopolizer

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 10. Large-Scale Quota-Only Admission (>100 Nodes, >1,000 Workloads — No TAS)
- **Focus**: Verifies `InCohortFairSharing` across `160` nodes (`1,280` TPUs) when `cq-fs-q1` holds `100%` of the cohort at `t0` (`160` jobs) and 3 equal-weight peer CQs arrive at `t=3s`
- **Run** (chamber `kueue-optimizer-chamber-st49`, API port `16449`, Prom `19096`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st49-scale-quota-fair-sharing-160n-1160w --no-skip-initial-offset --namespace kueue-optimizer-chamber-st49 --port 16449
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st58-scale-tas-fair-sharing-160n-1140w`](../st58-scale-tas-fair-sharing-160n-1140w/AGENTS.md) *(160-Node Quota-Only vs. TAS 4-CQ Fair Sharing Pair)* | Quota-only 4-CQ Fair Sharing (`st49`, `1,160` workloads) vs. 7-level TAS 4-CQ Fair Sharing (`st58`, `1,140` workloads) on `160` nodes (`1,280` TPUs). | Both preempt `>= 120` `t0` monopolizer `PodGroup`s (`InCohortFairSharing`, `120` of `160` at `t=3s`) to equalize all 4 CQs around `320` TPUs (`25%` each). |

## Mechanics & Expected Metrics

- **Setup**: 160 nodes (`1,280` TPUs, no TAS), `cohort-scale-fs` (`1,280` TPUs) shared by `cq-fs-q1..q4` (`nominalQuota=0`, `fairSharing.weight=1`, `reclaimWithinCohort: Any`). At `t0`, `cq-fs-q1` monopolizes all `1,280` TPUs (`160` `8`-TPU `Job`s, `28s` remaining). At `t=3s`, `cq-fs-q2..q4` each submit `40` `8`-TPU `Job`s (`320` TPUs each), followed by `880` `4`-TPU `Job`s (`220` per CQ) across `t=11s..21s` (**`1,160` workloads**).
- **Expected Behavior**: At `t=3s`, Fair Sharing preempts `120` of `cq-fs-q1`'s `160` `t0` `PodGroup`s (`InCohortFairSharing`), equalizing all 4 CQs at `320` TPUs (`25%` each), dynamically resubmits the `120` preempted `Job`s, and completes all `1,160` workloads.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Cohort ~75%–95%, 4 CQs equalized ~320 TPUs` |
| `5.2` Queue Wait Time | `q2..q4 burst waits < 6s` |
| `5.3` Evictions & Reclaims | `>= 120 InCohortFairSharing evictions (120 t0 PodGroups at t=3s)` |
| `5.4` Effective Saturation | `~60%–88% (1,160 completed)` |

**Checkpoints:**
- `Section 5.1`: Cohort `cohort-scale-fs` maintains high saturation while `cq-fs-q1..q4` equalize around `320` TPUs each during contention.
- `Section 5.3`: **`>= 120`** `InCohortFairSharing` evictions: exactly `120` `t0` `PodGroup`s of `cq-fs-q1` at `t=3s`, then further Fair Sharing preemptions between the four queues while the later arrival waves rebalance (total `~170–200` at the documented length, `244` in a 15-minute chamber).
- `Section 5.4`: `Qualifying Workloads: 1160 (completed=1160)`. At the documented length, `1–4` of the workloads were reported as `Excluded` in some validation runs although every workload finished; this did not occur in the 15-minute runs.

**Must Not Happen:**
- ❌ `0` evictions at `t=3s` while `cq-fs-q1` monopolizes `100%` of the `1,280`-TPU cohort.
- ❌ Evicting more than `120` `t0` `PodGroup`s below `cq-fs-q1`'s `320`-TPU (`25%`) fair share.
