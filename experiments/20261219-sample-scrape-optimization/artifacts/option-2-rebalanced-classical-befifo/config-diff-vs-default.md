# Config Diff vs. Baseline — Option 2: Rebalanced Classical Preemption `BestEffortFIFO`

Compares `artifacts/option-2-rebalanced-classical-befifo/` against the unmodified baseline in `testscenarios/sample-scrape/infra.json` (exported in `config/`).

## Summary of Changes

- **Kueue Go source changes:** None (`kueue.patch` is metadata-only).
- **Nominal quota changes:** Full demand-proportional rebalance across all `20` `ClusterQueue`s (total unchanged at `320` nodes / `1,280` TPUs): `cohort-alpha` `128n -> 176n`, `cohort-beta` `112n -> 110n`, `cohort-gamma` `80n -> 34n`.
- **Preemption mode:** Switches from Preemption-Based Fair Sharing to **Classical Preemption** by omitting `fairSharing` from `01-kueue-configuration.yaml`.
- **Queueing strategy:** Switches all `20` `ClusterQueue`s from `StrictFIFO` to `BestEffortFIFO`.

## Field-by-Field Diff Table

| Object / Scope | Field | Baseline (`sample-scrape`) | Option 2 (`option-2-rebalanced-classical-befifo`) | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| `Configuration` | `fairSharing` | `preemptionStrategies: [LessThanOrEqualToFinalShare, LessThanInitialShare]` | *(omitted — Classical Preemption)* | Allows `borrowWithinCohort` priority-thresholded preemption so `herojob` (`2000`) and `high` (`1000`) workloads can preempt `low`/`medium` borrowers (`<= 500`) without Fair Sharing dominance checks blocking multi-cube admission. |
| All `4` `Cohort`s | `spec.fairSharing.weight` | `1 / 0.5 / 1 / 4` | `'1'` | Normalized to `1` because nominal quotas already match cohort demand (`55.0% / 34.4% / 10.6%`) and Fair Sharing is disabled. |
| All `20` `ClusterQueue`s | `spec.queueingStrategy` | `StrictFIFO` | `BestEffortFIFO` | Eliminates head-of-line blocking behind queued `herojob`s (`P50 = 0%` CQs drop from `5` to `0`). |
| All `20` `ClusterQueue`s | `spec.fairSharing.weight` | `'0.5'` / `'2'` | `'1'` | Normalized to `1`. |
| All `20` `ClusterQueue`s | `spec.preemption.reclaimWithinCohort` | `Any` | `LowerPriority` | Protects borrowing `herojob`/`high` workloads from lower-priority reclamation. |
| All `20` `ClusterQueue`s | `spec.preemption.borrowWithinCohort` | `{policy: LowerPriority}` (inactive under FS) | `{policy: LowerPriority, maxPriorityThreshold: 500}` | Active under Classical Preemption: allows higher-priority workloads to preempt `low` (`100`) and `medium` (`500`) borrowers while protecting `high` (`1000`) and `herojob` (`2000`) from cross-queue borrowing preemption. |
| All `20` `ClusterQueue`s | `lendingLimit` / `borrowingLimit` | `0`–`50%` caps | *(removed / unbounded)* | Unlocks full cohort elasticity. |
| `cohort-alpha` CQs (`cq-alpha-01..07`) | `nominalQuota` (nodes / TPUs) | `32/24/16/16/16/12/12n` (`128n` / `512` TPUs) | `62/42/32/14/13/7/6n` (`176n` / `704` TPUs) | Matches `55.04%` offered demand and gives `cq-alpha-01..03` `>= 32` nodes (`128` TPUs) each so `32`-node `herojob`s fit inside nominal quota. |
| `cohort-beta` CQs (`cq-beta-01..07`) | `nominalQuota` (nodes / TPUs) | `24/20/16/16/16/12/8n` (`112n` / `448` TPUs) | `50/22/13/9/9/5/2n` (`110n` / `440` TPUs) | Matches `34.25%` offered demand and gives `cq-beta-01` `50` nodes (`200` TPUs, covering `13/15` beta `herojob`s). |
| `cohort-gamma` CQs (`cq-gamma-01..06`) | `nominalQuota` (nodes / TPUs) | `20/16/16/12/8/8n` (`80n` / `320` TPUs) | `11/11/4/3/3/2n` (`34n` / `136` TPUs) | Matches `10.70%` offered demand, eliminating permanent over-provisioning (`80n -> 34n`). |
