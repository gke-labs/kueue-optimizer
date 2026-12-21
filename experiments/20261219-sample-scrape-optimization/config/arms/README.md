# Exploratory & Single-Factor Ablation Arms (`config/arms/`)

This directory preserves the exact declarative YAML overlays for all `5` non-option ablation chambers (`w1-nocaps`, `w1-preempt`, `w1-befifo`, `w1-weights`, and `w2-rebal-afs`) executed alongside the `15` primary chambers (`n=3` replicates each for Baseline and Options 1–4; `20` isolated `15m` `--single-pod` chambers total).

Each subdirectory merges cleanly onto the unmodified `testscenarios/sample-scrape/infra.json` via `./bin/kueue-optimizer apply-option` (exact commands in [`SETUP.md`](../../SETUP.md)).

## Summary of Exploratory Arms (`n = 1` per Arm, `6h` Original Trace Scale)

| Arm Directory | Isolates / Tests | Extra CLI Flags | Sec 5.4 EFF TPU Sat | Sec 5.1 Raw TPU Util | Jain (TPU) | `P50=0%` CQs | Completed WLs (6h) | Evictions (`herojob` / `high`) | Unint. `herojob` (`5.2b`) | `5.2` Wait AVG (`ALL` / `high`) | Outcome |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| *(Reference)* Baseline (`n=3` mean) | Unmodified `testscenarios/sample-scrape` | *(none)* | `55.93%` | `75.69%` | `0.7834` | `5` | `1,221.0` | `987.7` (`65.7` / `59.0`) | `0.3` | `28.7m` / `6.3m` | Reference baseline |
| [`w1-nocaps/`](./w1-nocaps/) | Remove `lendingLimit` and `borrowingLimit` caps only | *(none)* | `75.15%` (`+19.22 pp`) | `88.76%` | `0.7136` | `5` | `2,012` | `452` (`5` / `81`) | `4` | `17.1m` / `8.8m` | Largest single-factor goodput gain, but worsens `high` evictions (`81`), drops Jain to `0.7136`, and leaves `5` hero queues at `P50 = 0%` |
| [`w1-preempt/`](./w1-preempt/) | Tighten preemption only (`reclaimWithinCohort: LowerPriority`, `[LessThanOrEqualToFinalShare]`) | *(none)* | `68.88%` (`+12.95 pp`) | `75.58%` | `0.7970` | `5` | `1,222` | `197` (`0` / `0`) | `7` | `36.7m` / `10.9m` | Cuts evictions `-80.1%` and eliminates `herojob`/`high` evictions, but caps still lock raw util at `75.58%` and completions stay flat (`1,222`) |
| [`w1-befifo/`](./w1-befifo/) | Switch `queueingStrategy: BestEffortFIFO` only (keeps caps, aggressive preemption, inverted weights) | *(none)* | `73.79%` (`+17.86 pp`) | `91.51%` | `0.9292` | `0` | `1,761` | **`3,145`** (`1` / `52`) | **`0`** | `33.3m` / `13.1m` | Negative churn result: evictions triple (`+218%`), `17.72 pp` wasted compute gap (`91.51% - 73.79%`), and `0` uninterrupted `herojob`s |
| [`w1-weights/`](./w1-weights/) | Fix cohort weights (`5.1 / 3.2 / 1`) and CQ weights (`1`) only | *(none)* | `57.63%` (`+1.70 pp`) | `75.75%` | `0.7658` | `6` | `1,174` | `927` (`63` / `67`) | **`0`** | `26.5m` / `6.7m` | Negative standalone result: Fair Sharing evictions rise (`286 -> 417`), completions drop (`-3.8%`), and `6` CQs drop to `P50 = 0%` |
| [`w2-rebal-afs/`](./w2-rebal-afs/) | Option 3 + `AdmissionFairSharing` (`usageHalfLifeTime=36m`, `usageSamplingInterval=6m` original time) | `--admission-fair-sharing --afs-usage-half-life 36m --afs-sampling-interval 6m` | `82.95%` (`+0.96 pp` vs. Opt 3) | `95.02%` | `0.8981` | `0` | `1,994` | `505` (`0` / `3`) | `3` | `32.3m` / `18.3m` | Inconclusive / mixed vs. Option 3 (`81.04–82.96%` range): fewer completions (`-4.7%`), slower `high` AVG (`18.3m` vs. `14.8m`) and `P90` (`68.7m` vs. `50.4m`) |

*(Note: `w2-rebal-afs` scales `--afs-usage-half-life 36m` and `--afs-sampling-interval 6m` by `1 / 24` to wall-clock `90s` and `15s` with zero floor clamping, verified via `--dry-run` and chamber startup logs.)*
