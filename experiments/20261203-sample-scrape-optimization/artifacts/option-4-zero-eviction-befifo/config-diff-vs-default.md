# Config Diff vs. Baseline — Option 4: Zero-Eviction `BestEffortFIFO` (`w2-nopreempt-befifo`)

Compares `artifacts/option-4-zero-eviction-befifo/` against the unmodified baseline in `testscenarios/sample-scrape/infra.json` (exported in `config/`).

## Summary of Changes

- **Kueue Go source changes**: None (`kueue.patch` is metadata-only).
- **Nominal quota changes**: None (all `20` `ClusterQueue`s keep their baseline `nominalQuota`, summing to `320` nodes / `1,280` TPUs).
- **Controller flags**: None (Preemption-Based Fair Sharing stays configured, though all preemption policies are set to `Never`).

## Field-by-Field Diff Table

| Object / Scope | Field | Baseline (`sample-scrape`) | Option 4 (`option-4-zero-eviction-befifo`) | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| `Configuration` | `fairSharing.preemptionStrategies` | `[LessThanOrEqualToFinalShare, LessThanInitialShare]` | `[LessThanOrEqualToFinalShare]` | Conservative Fair Sharing setting (inactive while all CQ preemption policies are `Never`). |
| `Cohort/cohort-alpha`, `cohort-beta`, `cohort-gamma` | `spec.fairSharing.weight` | `"0.5"`, `"1"`, `"4"` | `"6"`, `"2.5"`, `"1"` | Aligns cohort weights with offered TPU-second demand in the `0a082a7` snapshot (`63.8%` / `25.4%` / `10.9%`; current `HEAD` is `55.0%` / `34.3%` / `10.7%`). |
| All `20` `ClusterQueue`s | `spec.queueingStrategy` | `StrictFIFO` | `BestEffortFIFO` | Eliminates head-of-line blocking behind queued `herojob`s (`0` queues at `P50 = 0%`). |
| All `20` `ClusterQueue`s | `spec.fairSharing.weight` | `"0.5"` (hero) / `"2"` (non-hero) | `"1"` | Uniform queue weighting. |
| All `20` `ClusterQueue`s | `spec.preemption.withinClusterQueue` | `LowerPriority` | `Never` | Disables in-queue preemption; eliminates wasted partial runs at the cost of higher `high`-priority wait time. |
| All `20` `ClusterQueue`s | `spec.preemption.reclaimWithinCohort` | `Any` | `Never` | Disables cross-queue reclamation preemption. |
| All `20` `ClusterQueue`s | `spec.preemption.borrowWithinCohort.policy` | `LowerPriority` | `Never` | **No effect under Preemption-Based Fair Sharing** (and inactive with `reclaimWithinCohort: Never`; set to `Never` for hygiene if Fair Sharing is later disabled). |
| All `20` `ClusterQueue`s | `lendingLimit` & `borrowingLimit` | `0%`–`50%` lending; `50%` borrowing on non-hero CQs | *(removed / unbounded)* | Enables full work-conserving sharing across all `20` queues. |
| All `20` `ClusterQueue`s | `nominalQuota` | Baseline (`128n` / `112n` / `80n`) | Unchanged (`128n` / `112n` / `80n`) | No tenant quota renegotiation required. |
