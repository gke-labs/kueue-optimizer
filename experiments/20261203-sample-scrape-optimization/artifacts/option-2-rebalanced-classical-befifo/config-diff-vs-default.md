# Config Diff vs. Baseline — Option 2: Rebalanced Classical `BestEffortFIFO` (`w3-rebal-classical`)

Compares `artifacts/option-2-rebalanced-classical-befifo/` against the unmodified baseline in `testscenarios/sample-scrape/infra.json` (exported in `config/`).

## Summary of Changes

- **Kueue Go source changes**: None (`kueue.patch` is metadata-only).
- **Nominal quota changes**: Rebalanced across all `20` `ClusterQueue`s to approximate offered TPU-second demand (`200` / `82` / `38` nodes = `320` nodes / `1,280` TPUs, minimum `4` nodes per queue).
- **Controller flags / `Configuration`**: Disables Preemption-Based Fair Sharing (switches to Classical Preemption; pass `--no-fair-sharing` to `kueue-optimizer testrunner`).
- **Cohort hierarchy / flavors / priorities / topology**: Unchanged.

## Policy Field-by-Field Diff Table

| Object / Scope | Field | Baseline (`sample-scrape`) | Option 2 (`option-2-rebalanced-classical-befifo`) | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| `Configuration` | `fairSharing` | `{preemptionStrategies: [LessThanOrEqualToFinalShare, LessThanInitialShare]}` | *(removed; Classical Preemption via `--no-fair-sharing`)* | Stops Fair Sharing checks from blocking multi-cube `herojob` admissions and removes `InCohortFairSharing` evictions (`272 -> 0`). |
| `Cohort/cohort-alpha`, `cohort-beta`, `cohort-gamma` | `spec.fairSharing.weight` | `"0.5"`, `"1"`, `"4"` | `"1"`, `"1"`, `"1"` | Normalized to equal weights because nominal quotas match offered demand and Fair Sharing preemption is disabled. |
| All `20` `ClusterQueue`s | `spec.queueingStrategy` | `StrictFIFO` | `BestEffortFIFO` | Eliminates head-of-line blocking behind queued `herojob`s (`0` queues at `P50 = 0%`). |
| All `20` `ClusterQueue`s | `spec.fairSharing.weight` | `"0.5"` (hero) / `"2"` (non-hero) | `"1"` | Uniform queue weighting. |
| All `20` `ClusterQueue`s | `spec.preemption.withinClusterQueue` | `LowerPriority` | `LowerPriority` | Unchanged. |
| All `20` `ClusterQueue`s | `spec.preemption.reclaimWithinCohort` | `Any` | `LowerPriority` | Protects borrowing `high` and `herojob` workloads from lower-priority reclamation. |
| All `20` `ClusterQueue`s | `spec.preemption.borrowWithinCohort` | `{policy: LowerPriority}` | `{policy: LowerPriority, maxPriorityThreshold: 500}` | Allows `high` (`1000`) and `herojob` (`2000`) workloads to borrow-preempt `low` (`100`) and `medium` (`500`) workloads while protecting `high` and `herojob` from cross-queue borrow-preemption. |
| All `20` `ClusterQueue`s | `lendingLimit` & `borrowingLimit` | `0%`–`50%` lending; `50%` borrowing on non-hero CQs | *(removed / unbounded)* | Unlocks cohort-wide idle capacity and removes self-preemption ceilings. |

## Nominal Quota Diff Table (`1` node = `4` `google.com/tpu`, `224` `cpu`, `960Gi` `memory`; `0a082a7` Trace Snapshot)

| ClusterQueue | Cohort | `0a082a7` Offered Share | Baseline Nodes (TPUs) | Option 2 Nodes (TPUs) | Delta Nodes |
| :--- | :--- | ---: | ---: | ---: | ---: |
| `cq-alpha-01` | `cohort-alpha` | 17.95% | 32 (128) | 56 (224) | +24 |
| `cq-alpha-02` | `cohort-alpha` | 18.71% | 24 (96) | 56 (224) | +32 |
| `cq-alpha-03` | `cohort-alpha` | 12.71% | 16 (64) | 40 (160) | +24 |
| `cq-alpha-04` | `cohort-alpha` | 4.70% | 16 (64) | 16 (64) | 0 |
| `cq-alpha-05` | `cohort-alpha` | 4.77% | 16 (64) | 16 (64) | 0 |
| `cq-alpha-06` | `cohort-alpha` | 3.04% | 12 (48) | 10 (40) | -2 |
| `cq-alpha-07` | `cohort-alpha` | 1.89% | 12 (48) | 6 (24) | -6 |
| *`cohort-alpha` subtotal* | | *63.75%* | *128 (512)* | *200 (800)* | *+72* |
| `cq-beta-01` | `cohort-beta` | 7.68% | 24 (96) | 24 (96) | 0 |
| `cq-beta-02` | `cohort-beta` | 7.70% | 20 (80) | 24 (96) | +4 |
| `cq-beta-03` | `cohort-beta` | 3.21% | 16 (64) | 10 (40) | -6 |
| `cq-beta-04` | `cohort-beta` | 2.65% | 16 (64) | 8 (32) | -8 |
| `cq-beta-05` | `cohort-beta` | 2.22% | 16 (64) | 8 (32) | -8 |
| `cq-beta-06` | `cohort-beta` | 1.33% | 12 (48) | 4 (16) | -8 |
| `cq-beta-07` | `cohort-beta` | 0.57% | 8 (32) | 4 (16) | -4 |
| *`cohort-beta` subtotal* | | *25.36%* | *112 (448)* | *82 (328)* | *-30* |
| `cq-gamma-01` | `cohort-gamma` | 4.70% | 20 (80) | 14 (56) | -6 |
| `cq-gamma-02` | `cohort-gamma` | 2.40% | 16 (64) | 8 (32) | -8 |
| `cq-gamma-03` | `cohort-gamma` | 1.52% | 16 (64) | 4 (16) | -12 |
| `cq-gamma-04` | `cohort-gamma` | 0.56% | 12 (48) | 4 (16) | -8 |
| `cq-gamma-05` | `cohort-gamma` | 1.24% | 8 (32) | 4 (16) | -4 |
| `cq-gamma-06` | `cohort-gamma` | 0.47% | 8 (32) | 4 (16) | -4 |
| *`cohort-gamma` subtotal* | | *10.89%* | *80 (320)* | *38 (152)* | *-42* |
| **Total** | | **100.00%** | **320 (1,280)** | **320 (1,280)** | **0** |

Note: Cohort subtotals (`63.75%`, `25.36%`, `10.89%`) reflect the `2026-12-03` trace snapshot (`commit 0a082a7`, `10,485` pods) and are computed directly from unrounded TPU-seconds summing to `100.00%` (the independently rounded per-queue values in `cohort-alpha` sum to `63.77%`, a `+0.02%` rounding difference). On current `HEAD` after commit `b3152f2` migrated the trace generator to Go `math/rand/v2` (`10,964` pods), cohort shares are `55.04% / 34.25% / 10.70%`, so re-deriving demand-proportional quotas against `HEAD` would shift roughly `24–28` nodes from `cohort-alpha` to `cohort-beta`. Giving `cq-alpha-01` (`56n`), `cq-alpha-02` (`56n`), and `cq-alpha-03` (`40n`) nominal quota `>= 32` nodes (`128` TPUs) allows `32`-node (`4x4x8`) `herojob` superslices in those queues to reclaim their own nominal quota instead of relying solely on cross-queue borrowing.
