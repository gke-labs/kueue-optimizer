# `st41-t0-cohort-borrowing-reclaim-any` — Cohort Reclamation (`reclaimWithinCohort: Any`) Against `t0` Borrowing `PodGroup`s (`200% -> 100%`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~55s` vs. `~105s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `67.2%` (`~55s`) -> `69.5%` (`~105s`; target: `~68%–73% (72.5% theoretical: 1,184 / 1,632 TPU-s; 12 completed)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st41-t0-cohort-borrowing-reclaim-any --no-skip-initial-offset --speedup 0.5 --namespace kueue-optimizer-chamber-st41 --port 16441`
<!-- chamber-length-warning:end -->

- **Category**: 9. Initial t0 Workloads — Reclaims, Limits & Fair Sharing
- **Focus**: Verifies `Cache.AddClusterQueue` registers `t0` borrowed Cohort usage (`32/16 = 200%`) so `cq-lender` immediately reclaims **exact 4** `t0` `PodGroup`s at `t=11s`
- **Run** (chamber `kueue-optimizer-chamber-st41`, API port `16441`, Prom `19088`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st41-t0-cohort-borrowing-reclaim-any --no-skip-initial-offset --namespace kueue-optimizer-chamber-st41 --port 16441
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st42-t0-cohort-borrowing-reclaim-never`](../st42-t0-cohort-borrowing-reclaim-never/AGENTS.md) *(Exact A/B Twin (`t0` Cohort Borrowing with `reclaimWithinCohort: Any` vs. `Never`))* | ONLY `reclaimWithinCohort` changes (`Any` in `st41` vs. `Never` in `st42`); all 8 `t0` borrower `PodGroup`s (`32/16 = 200%`) and 4 `t=11s` lender arrivals are identical. | `Sec 5.3 Evictions` flips from `4` (`st41`, reclaiming `cq-lender`'s `16` TPUs while protecting `cq-borrower`'s `16` nominal TPUs) to `0` (`st42`), and `cq-lender` wait jumps from `< 2.5s` (`st41`) to `~19s` (`st42`). |
| [`st18-cohort-reclaim-on-lender-arrival`](../st18-cohort-reclaim-on-lender-arrival/AGENTS.md) *(`t0` Borrower Reclaim (`st41`) vs. Scheduled Borrower Reclaim (`st18`) Pair)* | Bootstrapped `t0` `PodGroup` borrowers (`st41`) vs. `t=0s` scheduled borrowers (`st18`). | Both hit `200%` borrower nominal utilization before reclaim, emit `4` reclaims, and complete all 12 workloads. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `cohort-t0-rec` (`cq-borrower`: `16` TPUs, `cq-lender`: `16` TPUs, `reclaimWithinCohort: Any`). At `t0`, `cq-borrower` runs 8 `Admitted` `JobSet`s (`32` TPUs = `16` nominal + `16` borrowed, `34s` remaining, `22s` restart). At `t=11s`, `cq-lender` submits 4 `JobSet`s (`16` TPUs, `18s`).
- **Expected Behavior**: During `0s–11s`, `cq-borrower` reports `200%` (`32/16` TPUs). At `t=11s`, Kueue evicts **exact 4** `init-bor-*` `t0` `PodGroup`s (`cq-borrower`'s own `16` nominal TPUs remain protected), admits all 4 `arr-lend-*` jobs in `< 2.5s`, dynamically resubmits the 4 reclaimed `init-bor-*` `JobSet`s (`[+4 preempted-t0 resubmit]`), and completes all 12 workloads.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cq-borrower P90/P99=200%, Cohort ~78%–83% (83.3% ceiling)` |
| `5.2` Queue Wait Time | `cq-lender wait < 2.5s` |
| `5.3` Evictions & Reclaims | `4 reclaims (4 unique)` |
| `5.4` Effective Saturation | `~68%–73% (72.5% theoretical: 1,184 / 1,632 TPU-s; 12 completed)` |

**Checkpoints:**
- `Section 5.1`: `cq-borrower` hits **`200.0%`** during `0s–11s`, then `100.0%` alongside `cq-lender = 100.0%` during `11s–29s`.
- `Section 5.2`: `arr-lend-*` wait **`< 2.5s`**.
- `Section 5.3`: **`4`** evictions (`4` unique) reclaiming `cq-lender`'s nominal quota.
- `Section 5.4`: `Qualifying Workloads: 12 (completed=12 [12 pods])`, **`EFFECTIVE SAT ≈ 68%–73%`** (`1,184 / (32 × 51) = 72.5%` zero-overhead ceiling; ~`67.2%` at the documented length).

**Must Not Happen:**
- ❌ More than 4 `init-bor-*` `t0` `PodGroup`s evicted (`cq-borrower`'s 4 nominal slots are untouchable).
- ❌ `arr-lend-*` waiting `23s` until `t=34s` when `reclaimWithinCohort: Any`.
