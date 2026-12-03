# Config Diff vs. Baseline — Option 3: Rebalanced Fair Sharing `BestEffortFIFO` (`w3-rebal-befifo`)

Compares `artifacts/option-3-rebalanced-fair-sharing-befifo/` against the unmodified baseline in `testscenarios/sample-scrape/infra.json` (exported in `config/`).

## Summary of Changes

- **Kueue Go source changes**: None (`kueue.patch` is metadata-only).
- **Nominal quota changes**: Same demand-proportional rebalance as Option 2 (`200` / `82` / `38` nodes = `320` nodes / `1,280` TPUs; see table in `../option-2-rebalanced-classical-befifo/config-diff-vs-default.md`).
- **Controller flags**: None — retains Preemption-Based Fair Sharing (`[LessThanOrEqualToFinalShare]`) for organizations that require weighted cohort fairness enforcement.

## Field-by-Field Diff Table

| Object / Scope | Field | Baseline (`sample-scrape`) | Option 3 (`option-3-rebalanced-fair-sharing-befifo`) | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| `Configuration` | `fairSharing.preemptionStrategies` | `[LessThanOrEqualToFinalShare, LessThanInitialShare]` | `[LessThanOrEqualToFinalShare]` | Retains Fair Sharing while dropping the aggressive `LessThanInitialShare` strategy. |
| `Cohort/cohort-alpha`, `cohort-beta`, `cohort-gamma` | `spec.fairSharing.weight` | `"0.5"`, `"1"`, `"4"` | `"1"`, `"1"`, `"1"` | Equal weighted share ratios on top of demand-proportional nominal quotas. |
| All `20` `ClusterQueue`s | `spec.queueingStrategy` | `StrictFIFO` | `BestEffortFIFO` | Eliminates head-of-line blocking behind queued `herojob`s (`0` queues at `P50 = 0%`). |
| All `20` `ClusterQueue`s | `spec.fairSharing.weight` | `"0.5"` (hero) / `"2"` (non-hero) | `"1"` | Removes anti-hero weighting inside cohorts. |
| All `20` `ClusterQueue`s | `spec.preemption.withinClusterQueue` | `LowerPriority` | `LowerPriority` | Unchanged. |
| All `20` `ClusterQueue`s | `spec.preemption.reclaimWithinCohort` | `Any` | `LowerPriority` | Prevents lower-priority arrivals from reclaiming quota out from under `high` and `herojob` workloads. |
| All `20` `ClusterQueue`s | `spec.preemption.borrowWithinCohort.policy` | `LowerPriority` | `Never` | **No effect under Preemption-Based Fair Sharing** (Kueue only reads `borrowWithinCohort` in Classical Preemption; set to `Never` for config hygiene in case Fair Sharing is later disabled). |
| All `20` `ClusterQueue`s | `lendingLimit` & `borrowingLimit` | `0%`–`50%` lending; `50%` borrowing on non-hero CQs | *(removed / unbounded)* | Unlocks cohort-wide idle capacity. |
| All `20` `ClusterQueue`s | `nominalQuota` | `128n` / `112n` / `80n` | `200n` / `82n` / `38n` (exact per-CQ table in Option 2 diff) | Gives `cq-alpha-01..03` `56n / 56n / 40n` (`>= 32n`) so `32`-node `herojob`s can reclaim their own nominal quota under `BestEffortFIFO`. |
