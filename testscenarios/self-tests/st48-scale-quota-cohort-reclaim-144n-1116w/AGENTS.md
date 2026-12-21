# `st48-scale-quota-cohort-reclaim-144n-1116w` — 144-Node, 1,116-Workload Quota-Only Cohort Borrowing (`200%`) & Instant Reclamation

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 10. Large-Scale Quota-Only Admission (>100 Nodes, >1,000 Workloads — No TAS)
- **Focus**: Verifies Cohort borrowing (`1,152/576 = 200%`) at `t0` across `144` nodes and exact `72`-workload (`576`-TPU) reclamation when `cq-scale-lender` arrives at `t=3s`
- **Run** (chamber `kueue-optimizer-chamber-st48`, API port `16448`, Prom `19095`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st48-scale-quota-cohort-reclaim-144n-1116w --no-skip-initial-offset --namespace kueue-optimizer-chamber-st48 --port 16448
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st57-scale-tas-cohort-borrow-reclaim-128n-1088w`](../st57-scale-tas-cohort-borrow-reclaim-128n-1088w/AGENTS.md) *(Quota-Only (`144` Nodes) vs. TAS (`128` Nodes) Cohort Borrowing & Reclamation Pair)* | Quota-only Cohort borrowing (`1,152/576 = 200%`, `>= 72` reclaims in `st48`) vs. TAS Cohort borrowing (`1,024/512 = 200%`, `>= 64` reclaims in `st57`). | Both hit `200.0%` borrower `Sec 5.1` at `t0` and reclaim at least `50%` of cluster TPUs (`>= 72` vs. `>= 64` `8`-TPU `t0` `PodGroup`s at `t=3s`, plus any later-wave reclaims) within `< 5s` of lender arrival. |
| [`st49-scale-quota-fair-sharing-160n-1160w`](../st49-scale-quota-fair-sharing-160n-1160w/AGENTS.md) *(Nominal Cohort Reclamation (`st48`) vs. Zero-Nominal 4-CQ Fair Sharing (`st49`))* | 2 CQs with `576` nominal TPUs each (`st48`) vs. 4 CQs with `0` nominal TPUs and `1:1:1:1` `fairSharing.weight` (`st49`). | `st48` reclaims `>= 72` `t0` `PodGroup`s (`50%` of `144` at `t=3s`), whereas `st49` preempts `>= 120` `t0` `PodGroup`s (`75%` of `160` at `t=3s`) via `InCohortFairSharing`. |

## Mechanics & Expected Metrics

- **Setup**: 144 nodes (`1,152` TPUs, no TAS), `cohort-scale-quota` (`cq-scale-borrower`: `576` TPUs, `cq-scale-lender`: `576` TPUs, `reclaimWithinCohort: Any`). At `t0`, `cq-scale-borrower` runs `144` `8`-TPU `Job`s (`1,152` TPUs = `200%` of nominal). At `t=3s`, `cq-scale-lender` submits `72` `8`-TPU `Job`s (`576` TPUs), followed by `900` `4`-TPU `Job`s (`450` per CQ) across `t=10s..20s` (**`1,116` workloads**).
- **Expected Behavior**: `cq-scale-borrower` starts at `200%` (`1,152/576`); at `t=3s` Kueue reclaims **exact `72`** `t0` `PodGroup`s so `cq-scale-borrower` and `cq-scale-lender` run side-by-side at `576` TPUs (`100%` each), dynamically resubmitting the `72` reclaimed `Job`s and completing all `1,116` workloads.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cq-scale-borrower P99=200% (peak before t=3s), Cohort ~75%–97%` |
| `5.2` Queue Wait Time | `t=3s lender burst waits < 5s` |
| `5.3` Evictions & Reclaims | `>= 72 Cohort reclaims (72 t0 PodGroups at t=3s)` |
| `5.4` Effective Saturation | `~62%–90% (1,116 completed)` |

**Checkpoints:**
- `Section 5.1`: `cq-scale-borrower` hits **`200.0%`** before `t=3s`, then settles to `~100%` alongside `cq-scale-lender`.
- `Section 5.3`: **`>= 72`** Cohort reclamation evictions: exactly `72` `t0` `PodGroup`s at `t=3s`, then further reclaims in both directions while the two queues' arrival waves alternately borrow each other's idle quota and are reclaimed (total `~100–130` at the documented length, `161` in a 15-minute chamber).
- `Section 5.4`: `Qualifying Workloads: 1116 (completed=1116)`, `Excluded: 0` (every reclaimed workload is resubmitted or re-admitted and completes). At the documented length, `1–4` of the workloads were reported as `Excluded` in some validation runs although every workload finished; this did not occur in the 15-minute runs.

**Must Not Happen:**
- ❌ More than `72` `t0` borrower `PodGroup`s reclaimed (`cq-scale-borrower`'s `576` nominal TPUs are untouchable).
- ❌ `cq-scale-lender` waiting `25s` until `t=28s` for `t0` borrowers to drain naturally.
