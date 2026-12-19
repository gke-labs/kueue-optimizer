# `st18-cohort-reclaim-on-lender-arrival` — Cohort Quota Reclaim When Lending Queue Submits Work (`reclaimWithinCohort: Any`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 4. Multi-CQ & Cohort Borrowing/Reclaim
- **Focus**: Cross-CQ quota reclaim eviction (`4` borrowed jobs evicted at `t=9s` so `cq-lender` immediately reclaims its `16` nominal TPUs)
- **Run** (chamber `kueue-optimizer-chamber-st18`, API port `16418`, Prom `19065`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st18-cohort-reclaim-on-lender-arrival --namespace kueue-optimizer-chamber-st18 --port 16418
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st19-cohort-reclaim-disabled-lender-waits`](../st19-cohort-reclaim-disabled-lender-waits/AGENTS.md) *(Exact A/B Twin (`reclaimWithinCohort: Any` vs. `reclaimWithinCohort: Never`))* | ONLY `reclaimWithinCohort` changes (`Any` in `st18` vs. `Never` in `st19`); all 8 borrower jobs (`t=0s`) and 4 lender jobs (`t=9s`) are 100% identical. | `Sec 5.3 Evictions` flips from `4` (`st18`, evicting only the 4 borrowed slots while protecting `cq-borrower`'s own 4 nominal slots) to `0` (`st19`), and `cq-lender` wait time jumps from `< 2.0s` (`st18`) to `~21s` (`st19`). |
| [`st41-t0-cohort-borrowing-reclaim-any`](../st41-t0-cohort-borrowing-reclaim-any/AGENTS.md) *(Scheduled Borrower Reclaim (`st18`) vs. Bootstrapped `t0` Borrower Reclaim (`st41`) Pair)* | `st18` admits borrower jobs at `t=0s`, whereas `st41` bootstraps all 8 borrower jobs as pre-admitted `t0` `PodGroup`s (`200%` quota at startup). | Both scenarios evict **exact 4** borrower jobs when `cq-lender` arrives, admit `cq-lender` in `< 2.5s`, and complete all 12 workloads. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `cohort-reclaim` (`cq-borrower`: `16` TPUs, `cq-lender`: `16` TPUs, `reclaimWithinCohort: Any`). At `t=0s`, `cq-borrower` starts 8 jobs (`32` TPUs, `35s`). At `t=9s`, `cq-lender` submits 4 jobs (`16` TPUs, `20s`).
- **Expected Behavior**: At `t=9s`, Kueue sees `cq-borrower` is over its `16`-TPU nominal quota (`using 32`) while `cq-lender` is under its `16`-TPU nominal quota (`using 0`). Kueue immediately evicts **exactly 4** of `cq-borrower`'s jobs (`cq-borrower`'s own `16`-TPU nominal quota is untouchable), admits all 4 `cq-lender` jobs within `<2s`, and re-admits the 4 evicted `cq-borrower` jobs as soon as capacity frees at `t=29s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Cohort ~70%–79% AVG (100% until t=35s, then 50%; 77.3% theoretical)` |
| `5.2` Queue Wait Time | `cq-lender wait < 2.0s` |
| `5.3` Evictions & Reclaims | `4 reclaims (4 unique)` |
| `5.4` Effective Saturation | `~64%–71% (70.3% theoretical: 1,440 / 2,048 TPU-s)` |

**Checkpoints:**
- `Section 5.3 (Total Evictions and Reclaims)`: **`4`** evictions (`Unique workloads evicted once = 4`).
- `Section 5.1`: From `0s–9s`, `cq-borrower = 200%, cq-lender = 0%`; from `9s–29s`, `cq-borrower = 100% (16/16), cq-lender = 100% (16/16)`.
- `Section 5.2`: `cq-lender` jobs wait **`< 2.0s`**.
- `Section 5.4`: **`~64%–71%`**. The 4 reclaimed `cq-borrower` jobs restart their full `35s` at `t=29s`, so the makespan is `64s` and the ceiling is `1,440 / (32 × 64) = 70.3%`.

**Must Not Happen:**
- ❌ More than 4 `cq-borrower` workloads evicted (`cq-lender` may only reclaim its own `16` nominal TPUs, never invade `cq-borrower`'s `16` nominal TPUs).
- ❌ `cq-lender` jobs waiting until `t=35s` when `reclaimWithinCohort: Any`.
