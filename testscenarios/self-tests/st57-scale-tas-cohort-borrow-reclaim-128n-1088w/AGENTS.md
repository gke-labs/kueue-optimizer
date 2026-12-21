# `st57-scale-tas-cohort-borrow-reclaim-128n-1088w` — 128-Node, 1,088-Workload TAS Cohort Borrowing (`200%`) & Reclamation (`reclaimWithinCohort: Any`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 12. Large-Scale TAS Preemption, Reclaim, Fair Sharing & Hybrid (>100 Nodes, >1,000 Workloads)
- **Focus**: TAS counterpart to `st48`: verifies `cq-tas-lender` reclaims **exact `64`** `t0` TAS `PodGroup`s (`512` TPUs) from `200%`-borrowing `cq-tas-borrower` at `t=3s`
- **Run** (chamber `kueue-optimizer-chamber-st57`, API port `16457`, Prom `19104`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st57-scale-tas-cohort-borrow-reclaim-128n-1088w --no-skip-initial-offset --namespace kueue-optimizer-chamber-st57 --port 16457
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st59-scale-tas-borrowing-limit-128n-1048w`](../st59-scale-tas-borrowing-limit-128n-1048w/AGENTS.md) *(Unbounded TAS Cohort Borrowing (`200%`, `st57`) vs. Capped TAS `borrowingLimit: 256` (`150%`, `st59`))* | Unbounded Cohort borrowing + lender reclaim (`st57`) vs. `borrowingLimit: 256` / `lendingLimit: 256` with idle donor (`st59`) on `128` TAS nodes. | Borrower `Sec 5.1` hits `200.0%` (`1,024/512`) in `st57` with `>= 64` reclaims (`64` `t0` `PodGroup`s at `t=3s`), whereas `cq-tas-capped` in `st59` is strictly capped at `150.0%` (`768/512`) with `0` evictions and `32` idle nodes. |
| [`st48-scale-quota-cohort-reclaim-144n-1116w`](../st48-scale-quota-cohort-reclaim-144n-1116w/AGENTS.md) *(TAS (`st57`) vs. Quota-Only (`st48`) Cohort Borrowing & Reclamation Pair)* | 7-level TAS (`st57`) vs. quota-only (`st48`). | Both reclaim at least `50%` of cluster TPUs (`>= 64` vs. `>= 72` reclaims) from `200%`-borrowing `t0` `PodGroup`s upon lender arrival. |

## Mechanics & Expected Metrics

- **Setup**: 128 nodes (`32` racks, `1,024` TPUs) with TAS, `cohort-tas-reclaim` (`512` + `512` TPUs, `reclaimWithinCohort: Any`). At `t0`, `cq-tas-borrower` runs `128` `8`-TPU TAS jobs (`1,024/512 = 200%`, `28s` remaining). At `t=3s`, `cq-tas-lender` submits `64` `8`-TPU TAS jobs (`512` TPUs), followed by `896` `4`-TPU TAS jobs (`448` per CQ) across `t=10s..20s` (**`1,088` workloads**).
- **Expected Behavior**: At `t=3s`, Kueue reclaims **exact `64`** `t0` TAS `PodGroup`s (`512` TPUs), admits `cq-tas-lender`'s `64` TAS jobs onto the freed nodes, dynamically resubmits the `64` reclaimed TAS jobs (`[+64 preempted-t0 resubmit]`), and completes all `1,088` workloads.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cq-tas-borrower P99=200% (peak before t=3s), Cohort ~75%–97%` |
| `5.2` Queue Wait Time | `t=3s lender TAS burst waits < 5s` |
| `5.3` Evictions & Reclaims | `>= 64 TAS Cohort reclaims (64 t0 PodGroups at t=3s)` |
| `5.4` Effective Saturation | `~62%–92% (1,088 completed)` |

**Checkpoints:**
- `Section 5.1`: `cq-tas-borrower` hits **`200.0%`** during `0s–3s`, then `100.0%` alongside `cq-tas-lender = 100.0%`.
- `Section 5.3`: **`>= 64`** Cohort TAS reclaims: exactly `64` `t0` `PodGroup`s at `t=3s`, then further reclaims in both directions while the two queues' arrival waves alternately borrow each other's idle quota and are reclaimed (total `~95–130` at the documented length, `165` in a 15-minute chamber).
- `Section 5.4`: `Qualifying Workloads: 1088 (completed=1088)`, `Excluded: 0` (every reclaimed workload is resubmitted or re-admitted and completes). At the documented length, `1–4` of the workloads were reported as `Excluded` in some validation runs although every workload finished; this did not occur in the 15-minute runs.

**Must Not Happen:**
- ❌ More than `64` `t0` TAS borrower `PodGroup`s reclaimed.
