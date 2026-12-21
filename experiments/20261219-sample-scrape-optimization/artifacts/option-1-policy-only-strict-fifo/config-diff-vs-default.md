# Config Diff vs. Baseline — Option 1: Policy-Only `StrictFIFO`

Compares `artifacts/option-1-policy-only-strict-fifo/` against the unmodified baseline in `testscenarios/sample-scrape/infra.json` (exported in `config/`).

## Summary of Changes

- **Kueue Go source changes:** None (`kueue.patch` is metadata-only).
- **Nominal quota changes:** None (all `20` `ClusterQueue`s keep their baseline `nominalQuota`, summing to `320` nodes / `1,280` TPUs).
- **Cohort hierarchy / flavors / priorities / topology:** Unchanged.
- **Controller flags:** None (Preemption-Based Fair Sharing stays enabled).

## Field-by-Field Diff Table

| Object / Scope | Field | Baseline (`sample-scrape`) | Option 1 (`option-1-policy-only-strict-fifo`) | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| `Configuration` | `fairSharing.preemptionStrategies` | `[LessThanOrEqualToFinalShare, LessThanInitialShare]` | `[LessThanOrEqualToFinalShare]` | Removes `LessThanInitialShare`, which permits aggressive cross-cohort fair-share evictions that drive ping-pong churn. |
| `Cohort/cohort-root` | `spec.fairSharing.weight` | `1` | `'1'` | Unchanged. |
| `Cohort/cohort-alpha` | `spec.fairSharing.weight` | `'0.5'` | `'5.1'` | Aligns cohort Fair Sharing weight with offered TPU-second demand in `testscenarios/sample-scrape` (`55.04% / 10.70% = 5.14`, rounded to `5.1`). |
| `Cohort/cohort-beta` | `spec.fairSharing.weight` | `'1'` | `'3.2'` | Aligns cohort Fair Sharing weight with offered TPU-second demand (`34.25% / 10.70% = 3.20`). |
| `Cohort/cohort-gamma` | `spec.fairSharing.weight` | `'4'` | `'1'` | Removes the inverted weight that gave the lightest cohort (`10.70%` demand) `8x` the weight of `cohort-alpha` (`55.04%`). |
| All `20` `ClusterQueue`s | `spec.queueingStrategy` | `StrictFIFO` | `StrictFIFO` | Unchanged; preserves FIFO ordering behind queued `herojob` superslices so they are not starved by continuous small-job backfill. |
| All `20` `ClusterQueue`s | `spec.fairSharing.weight` | `'0.5'` (hero CQs) / `'2'` (non-hero CQs) | `'1'` | Removes anti-hero queue weighting inside each cohort. |
| All `20` `ClusterQueue`s | `spec.preemption.withinClusterQueue` | `LowerPriority` | `LowerPriority` | Unchanged. |
| All `20` `ClusterQueue`s | `spec.preemption.reclaimWithinCohort` | `Any` | `LowerPriority` | Prevents lower-priority arrivals from reclaiming quota out from under running `herojob` and `high` workloads. |
| All `20` `ClusterQueue`s | `spec.preemption.borrowWithinCohort.policy` | `LowerPriority` | `Never` | **No effect while Preemption-Based Fair Sharing is enabled** (Kueue only evaluates `borrowWithinCohort` under Classical Preemption); set to `Never` as defensive hygiene if Fair Sharing is later disabled. |
| `cq-alpha-01..07`, `cq-beta-01..07` | `resourceGroups[0].flavors[0].resources[*].lendingLimit` | `50%` of `nominalQuota` | *(removed / unbounded)* | Unlocks idle quota stranded in head-of-line-blocked queues. |
| `cq-gamma-01..04` | `resourceGroups[0].flavors[0].resources[*].lendingLimit` | `25%` of `nominalQuota` | *(removed / unbounded)* | Unlocks idle capacity in lightly loaded `cohort-gamma`. |
| `cq-gamma-05..06` | `resourceGroups[0].flavors[0].resources[*].lendingLimit` | `0` | *(removed / unbounded)* | Eliminates completely locked quota in `cq-gamma-05..06`. |
| All `14` non-hero `ClusterQueue`s | `resourceGroups[0].flavors[0].resources[*].borrowingLimit` | `50%` of `nominalQuota` | *(removed / unbounded)* | Stops busy queues from hitting an artificial `150%` ceiling and triggering intra-queue preemptions while cluster capacity sits idle. |
| All `20` `ClusterQueue`s | `resourceGroups[0].flavors[0].resources[*].nominalQuota` | Baseline (`128n` / `112n` / `80n`) | Unchanged (`128n` / `112n` / `80n`) | Zero tenant quota renegotiation required. |
