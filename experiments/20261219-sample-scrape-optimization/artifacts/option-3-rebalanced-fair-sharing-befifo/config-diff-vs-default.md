# Config Diff vs. Baseline — Option 3: Rebalanced Fair Sharing `BestEffortFIFO`

Compares `artifacts/option-3-rebalanced-fair-sharing-befifo/` against the unmodified baseline in `testscenarios/sample-scrape/infra.json` (exported in `config/`).

## Summary of Changes

- **Kueue Go source changes:** None (`kueue.patch` is metadata-only).
- **Nominal quota changes:** Same demand-proportional rebalance as Option 2 (`176 / 110 / 34` nodes across `cohort-alpha` / `cohort-beta` / `cohort-gamma`, summing to `320` nodes / `1,280` TPUs).
- **Preemption mode:** Retains **Preemption-Based Fair Sharing** with `[LessThanOrEqualToFinalShare]` and `reclaimWithinCohort: LowerPriority`.
- **Queueing strategy:** Switches all `20` `ClusterQueue`s from `StrictFIFO` to `BestEffortFIFO`.

## Field-by-Field Diff Table

| Object / Scope | Field | Baseline (`sample-scrape`) | Option 3 (`option-3-rebalanced-fair-sharing-befifo`) | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| `Configuration` | `fairSharing.preemptionStrategies` | `[LessThanOrEqualToFinalShare, LessThanInitialShare]` | `[LessThanOrEqualToFinalShare]` | Removes `LessThanInitialShare` while keeping Preemption-Based Fair Sharing active. |
| All `4` `Cohort`s | `spec.fairSharing.weight` | `1 / 0.5 / 1 / 4` | `'1'` | Equal weights because rebalanced nominal quotas already reflect offered cohort demand (`55.0% / 34.4% / 10.6%`). |
| All `20` `ClusterQueue`s | `spec.queueingStrategy` | `StrictFIFO` | `BestEffortFIFO` | Eliminates HoL blocking (`P50 = 0%` CQs drop from `5` to `0`) and increases workload completions (`2,091.3` vs. `1,221.0`). |
| All `20` `ClusterQueue`s | `spec.fairSharing.weight` | `'0.5'` / `'2'` | `'1'` | Equal queue weights across all `20` `ClusterQueue`s. |
| All `20` `ClusterQueue`s | `spec.preemption.reclaimWithinCohort` | `Any` | `LowerPriority` | Protects running `herojob`/`high` workloads from lower-priority reclamation. |
| All `20` `ClusterQueue`s | `spec.preemption.borrowWithinCohort.policy` | `LowerPriority` | `Never` | Inactive while Preemption-Based Fair Sharing is enabled; set to `Never` for config hygiene. |
| All `20` `ClusterQueue`s | `lendingLimit` / `borrowingLimit` | `0`–`50%` caps | *(removed / unbounded)* | Unlocks full cross-cohort sharing. |
| All `20` `ClusterQueue`s | `nominalQuota` (nodes / TPUs) | `128n / 112n / 80n` | `176n / 110n / 34n` (`alpha`: `62/42/32/14/13/7/6`, `beta`: `50/22/13/9/9/5/2`, `gamma`: `11/11/4/3/3/2`) | Aligns nominal quota with offered TPU-second demand per cohort and per CQ. |
