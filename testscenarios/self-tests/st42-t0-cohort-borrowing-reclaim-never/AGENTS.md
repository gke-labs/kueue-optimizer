# `st42-t0-cohort-borrowing-reclaim-never` — Non-Preemptive `t0` Cohort Borrowing (`reclaimWithinCohort: Never` — Twin of st41)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 9. Initial t0 Workloads — Reclaims, Limits & Fair Sharing
- **Focus**: Direct A/B twin of `st41` with `reclaimWithinCohort: Never`: `t0` borrower holds `200%` quota uninterrupted while `cq-lender` waits `~19s`
- **Run** (chamber `kueue-optimizer-chamber-st42`, API port `16442`, Prom `19089`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st42-t0-cohort-borrowing-reclaim-never --no-skip-initial-offset --namespace kueue-optimizer-chamber-st42 --port 16442
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st41-t0-cohort-borrowing-reclaim-any`](../st41-t0-cohort-borrowing-reclaim-any/AGENTS.md) *(Exact A/B Twin (`t0` Non-Preemptive Borrowing `st42` vs. Instant Cohort Reclaim `st41`))* | ONLY `reclaimWithinCohort` changes (`Never` in `st42` vs. `Any` in `st41`). | `Sec 5.3` is strictly `0` in `st42` vs. `4` in `st41`, and `cq-lender` waits `~19s` (`st42`) vs. `< 2.5s` (`st41`). |

## Mechanics & Expected Metrics

- **Setup**: Identical cohort quotas (`16` + `16` TPUs), 8 `t0` borrower jobs (`30s`), and 4 `cq-lender` arrivals at `t=11s` (`18s`) as `st41`, changing ONLY `reclaimWithinCohort` from `Any` to `Never`.
- **Expected Behavior**: Because `cq-borrower`'s `32`-TPU `t0` usage consumes the entire Cohort and `reclaimWithinCohort: Never` forbids eviction, all 8 `init-bor-*` jobs finish naturally at `t=30s` (`0` evictions), and `arr-lend-*` wait `~19s` (`t=11s -> t=30s`) before running `30s–48s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cq-borrower 200% in 0s–30s, Cohort ~78%` |
| `5.2` Queue Wait Time | `cq-lender wait ~18s–20s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~74%–82% (Excluded: 0)` |

**Checkpoints:**
- `Section 5.2`: `arr-lend-*` wait **`~16s–21s`** (vs `< 2.5s` in `st41`).
- `Section 5.3`: Strictly **`0`** evictions (vs `4` in `st41`).
- `Section 5.4`: `Qualifying Workloads: 12 (completed=12 [12 pods])`, `Excluded: 0`, **`EFFECTIVE SAT ≈ 74%–82%`**.

**Must Not Happen:**
- ❌ Any eviction (`Section 5.3 > 0`) when `reclaimWithinCohort: Never`.
- ❌ `arr-lend-*` admitting at `t=11s` (which would mean `cq-borrower`'s `t0` borrowed quota was not tracked in the Cohort).
