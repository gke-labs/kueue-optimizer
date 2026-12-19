# Config Diff vs. Baseline — Option 4: Zero-Eviction `BestEffortFIFO`

Compares `artifacts/option-4-zero-eviction-befifo/` against the unmodified baseline in `testscenarios/sample-scrape/infra.json` (exported in `config/`).

## Summary of Changes

- **Kueue Go source changes:** None (`kueue.patch` is metadata-only).
- **Nominal quota changes:** None (baseline `128n / 112n / 80n` preserved).
- **Preemption mode:** Disables all preemption (`withinClusterQueue: Never`, `reclaimWithinCohort: Never`, `borrowWithinCohort.policy: Never`) on all `20` `ClusterQueue`s.
- **Queueing strategy:** Switches all `20` `ClusterQueue`s from `StrictFIFO` to `BestEffortFIFO`.

## Field-by-Field Diff Table

| Object / Scope | Field | Baseline (`sample-scrape`) | Option 4 (`option-4-zero-eviction-befifo`) | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| `Configuration` | `fairSharing.preemptionStrategies` | `[LessThanOrEqualToFinalShare, LessThanInitialShare]` | `[LessThanOrEqualToFinalShare]` | Retained for admission ordering; preemption itself is disabled at the `ClusterQueue` level. |
| `Cohort/cohort-alpha`, `beta`, `gamma` | `spec.fairSharing.weight` | `'0.5'` / `'1'` / `'4'` | `'5.1'` / `'3.2'` / `'1'` | Aligns Fair Sharing admission ordering weights with offered demand (`55.04% / 34.25% / 10.70%`). |
| All `20` `ClusterQueue`s | `spec.queueingStrategy` | `StrictFIFO` | `BestEffortFIFO` | Allows smaller workloads to backfill freely around large queued jobs, driving `3,401` completions and `87.70%` effective saturation. |
| All `20` `ClusterQueue`s | `spec.fairSharing.weight` | `'0.5'` / `'2'` | `'1'` | Equalizes per-queue admission share ordering within cohorts. |
| All `20` `ClusterQueue`s | `spec.preemption.*` | `LowerPriority` / `Any` / `LowerPriority` | `Never` / `Never` / `Never` | Eliminates 100% of eviction waste (`0` evictions), at the severe trade-off of starving all `35/36` post-cold-start `herojob`s and increasing `high` AVG wait `3.7x` (`6.3m -> 23.3m`). |
| All `20` `ClusterQueue`s | `lendingLimit` / `borrowingLimit` | `0`–`50%` caps | *(removed / unbounded)* | Unlocks full cross-cohort sharing so idle capacity is immediately backfilled. |
| All `20` `ClusterQueue`s | `nominalQuota` | Baseline (`128n` / `112n` / `80n`) | Unchanged (`128n` / `112n` / `80n`) | Zero tenant quota renegotiation required. |
