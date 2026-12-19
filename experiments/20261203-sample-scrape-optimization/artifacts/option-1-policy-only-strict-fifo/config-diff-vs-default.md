# Config Diff vs. Baseline — Option 1: Policy-Only `StrictFIFO` (`w2-combo-strict`)

Compares `artifacts/option-1-policy-only-strict-fifo/` against the unmodified baseline in `testscenarios/sample-scrape/infra.json` (exported in `config/`).

## Summary of Changes

- **Kueue Go source changes**: None (`kueue.patch` is metadata-only).
- **Nominal quota changes**: None (all `20` `ClusterQueue`s keep their baseline `nominalQuota`, summing to `320` nodes / `1,280` TPUs).
- **Cohort hierarchy / flavors / priorities / topology**: Unchanged.
- **Controller flags**: None (Preemption-Based Fair Sharing stays enabled).

## Field-by-Field Diff Table

| Object / Scope | Field | Baseline (`sample-scrape`) | Option 1 (`option-1-policy-only-strict-fifo`) | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| `Configuration` | `fairSharing.preemptionStrategies` | `[LessThanOrEqualToFinalShare, LessThanInitialShare]` | `[LessThanOrEqualToFinalShare]` | Removes aggressive `LessThanInitialShare` fair-share preemption strategy that drives cross-cohort ping-pong evictions. |
| `Cohort/cohort-root` | `spec.fairSharing.weight` | `1` | `1` | Unchanged. |
| `Cohort/cohort-alpha` | `spec.fairSharing.weight` | `"0.5"` | `"6"` | Aligns Fair Sharing weight with offered TPU-second demand in the `0a082a7` snapshot (`63.8%` vs. `cohort-gamma` `10.9%`; current `HEAD` is `55.0%` vs. `10.7%`). |
| `Cohort/cohort-beta` | `spec.fairSharing.weight` | `"1"` | `"2.5"` | Aligns Fair Sharing weight with offered TPU-second demand in the `0a082a7` snapshot (`25.4%`; current `HEAD` is `34.3%`). |
| `Cohort/cohort-gamma` | `spec.fairSharing.weight` | `"4"` | `"1"` | Removes inverted weight that allowed the lightest cohort (`10.9%` demand in `0a082a7`; `10.7%` on `HEAD`) to preempt heavier cohorts. |
| All `20` `ClusterQueue`s | `spec.queueingStrategy` | `StrictFIFO` | `StrictFIFO` | Unchanged; preserves FIFO ordering behind queued `herojob` superslices. |
| All `20` `ClusterQueue`s | `spec.fairSharing.weight` | `"0.5"` (hero CQs) / `"2"` (non-hero CQs) | `"1"` | Removes anti-hero queue weighting inside each cohort. |
| All `20` `ClusterQueue`s | `spec.preemption.withinClusterQueue` | `LowerPriority` | `LowerPriority` | Unchanged. |
| All `20` `ClusterQueue`s | `spec.preemption.reclaimWithinCohort` | `Any` | `LowerPriority` | Prevents lower-priority arrivals from reclaiming quota out from under borrowing `high` and `herojob` workloads. |
| All `20` `ClusterQueue`s | `spec.preemption.borrowWithinCohort.policy` | `LowerPriority` | `Never` | **No effect under Preemption-Based Fair Sharing** (Kueue only reads `borrowWithinCohort` in Classical Preemption; set to `Never` for config hygiene in case Fair Sharing is later disabled). |
| `cq-alpha-01..07`, `cq-beta-01..07` | `resourceGroups[0].flavors[0].resources[*].lendingLimit` | `50%` of `nominalQuota` | *(removed / unbounded)* | Unlocks idle quota held by head-of-line-blocked queues. |
| `cq-gamma-01..04` | `resourceGroups[0].flavors[0].resources[*].lendingLimit` | `25%` of `nominalQuota` | *(removed / unbounded)* | Eliminates stranded idle capacity in lightly loaded `cohort-gamma`. |
| `cq-gamma-05..06` | `resourceGroups[0].flavors[0].resources[*].lendingLimit` | `0` | *(removed / unbounded)* | Eliminates fully locked quota in `cq-gamma-05..06`. |
| All `14` non-hero `ClusterQueue`s | `resourceGroups[0].flavors[0].resources[*].borrowingLimit` | `50%` of `nominalQuota` | *(removed / unbounded)* | Stops heavy non-hero queues from clipping at `150%` and self-preempting inside an artificial ceiling. |
| All `20` `ClusterQueue`s | `resourceGroups[0].flavors[0].resources[*].nominalQuota` | Baseline (`128n` / `112n` / `80n`) | Unchanged (`128n` / `112n` / `80n`) | No tenant quota renegotiation required. |
