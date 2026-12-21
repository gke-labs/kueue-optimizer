# `st19-cohort-reclaim-disabled-lender-waits` — Non-Preemptive Cohort Borrowing (`reclaimWithinCohort: Never` — Twin of st18)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~55s` vs. `~105s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `74.1%` (`~55s`) -> `77.0%` (`~105s`; target: `~77%–82% (Excluded: 0)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st19-cohort-reclaim-disabled-lender-waits --speedup 0.5 --namespace kueue-optimizer-chamber-st19 --port 16419`
<!-- chamber-length-warning:end -->

- **Category**: 4. Multi-CQ & Cohort Borrowing/Reclaim
- **Focus**: Direct A/B twin of `st18` with `reclaimWithinCohort: Never`: zero evictions, lender waits for borrowed leases to finish naturally
- **Run** (chamber `kueue-optimizer-chamber-st19`, API port `16419`, Prom `19066`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st19-cohort-reclaim-disabled-lender-waits --namespace kueue-optimizer-chamber-st19 --port 16419
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st18-cohort-reclaim-on-lender-arrival`](../st18-cohort-reclaim-on-lender-arrival/AGENTS.md) *(Exact A/B Twin (Non-Preemptive Cohort Lending `st19` vs. Instant Quota Reclaim `st18`))* | ONLY `reclaimWithinCohort` changes (`Never` in `st19` vs. `Any` in `st18`). | `Sec 5.3 Evictions` MUST be strictly `0` in `st19` vs. `4` in `st18`. |
| [`st42-t0-cohort-borrowing-reclaim-never`](../st42-t0-cohort-borrowing-reclaim-never/AGENTS.md) *(Scheduled Non-Preemptive Borrowing (`st19`) vs. `t0` Non-Preemptive Borrowing (`st42`) Pair)* | `st19` starts 8 `NotAdmitted` borrower jobs at `t=0s`, whereas `st42` bootstraps 8 `Admitted` `t0` `PodGroup` borrower jobs. | Both runs record `0` evictions and hold `cq-lender` in queue (`~19s–21s`) until the borrower finishes. |

## Mechanics & Expected Metrics

- **Setup**: Identical cohort and arrivals as `st18`, changing `reclaimWithinCohort` from `Any` to `Never`.
- **Expected Behavior**: `cq-borrower` borrows all `32` TPUs at `t=0s`. When `cq-lender` submits 4 jobs at `t=9s`, `reclaimWithinCohort: Never` forbids killing running borrowers, so all 8 `cq-borrower` jobs finish cleanly at `t=30s` (`0` evictions), and `cq-lender`'s 4 jobs run from `t=30s` to `t=50s` (`wait ≈ 21s`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~77%–82% across 50s makespan` |
| `5.2` Queue Wait Time | `cq-lender wait ~21s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~77%–82% (Excluded: 0)` |

**Checkpoints:**
- `Section 5.3 (Evictions)`: Strictly **`0`** (vs `4` in `st18`).
- `Section 5.2`: `cq-lender` wait increases from `<2s` (`st18`) to **`~21s`**.
- `Section 5.4`: Zero wasted compute (`Excluded (preempted/reclaimed/failed): 0 [0 pods]`), `EFFECTIVE SAT ≈ 77%–82%` (`1,280 / 1,600 TPU-s`).

**Must Not Happen:**
- ❌ Any reclaim eviction (`Section 5.3 > 0`) when `reclaimWithinCohort: Never`.
