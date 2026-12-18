# Exploratory & Ablation Arm Overlays (`config/arms/`)

These `11` subdirectories stage the exact YAML overlays for every non-option run in the `20`-chamber study (paired with `testscenarios/sample-scrape/infra.json` and the `4` recommended bundles under `artifacts/`, all `20/20` runs are reproducible from staged files). Each directory merges cleanly onto `testscenarios/sample-scrape/infra.json` via `./bin/kueue-optimizer apply-option`.

| Arm | Wave | Modified Manifests | Extra `kueue-optimizer testrunner` Flags *(beyond `--speedup 36 --duration 600s --scrape-interval 10s`)* | Notes |
| :--- | :---: | :--- | :--- | :--- |
| `w1-befifo` | W1 | `03-clusterqueues.yaml` | *(none)* | Only `queueingStrategy: BestEffortFIFO` |
| `w1-preempt` | W1 | `01-kueue-configuration.yaml`, `03-clusterqueues.yaml` | *(none)* | Only preemption & FS-strategy tightening (`reclaimWithinCohort: LowerPriority`, `[LessThanOrEqualToFinalShare]`; `borrowWithinCohort: Never` is a no-op under Fair Sharing) |
| `w1-nocaps` | W1 | `03-clusterqueues.yaml` | *(none)* | Only remove `lendingLimit` and `borrowingLimit` |
| `w1-weights` | W1 | `02-cohorts.yaml`, `03-clusterqueues.yaml` | *(none)* | Only cohort weights (`6` / `2.5` / `1`) and CQ weights (`1`) |
| `w2-combo-befifo` | W2 | `01..03-*.yaml` | *(none)* | `BestEffortFIFO` + no caps + low-churn preemption + demand weights |
| `w2-hero-borrow` | W2 | `01..03-*.yaml` | *(none)* | Identical to `w2-combo-befifo` except `borrowWithinCohort: {policy: LowerPriority, maxPriorityThreshold: 500}` (ignored by Kueue under Preemption-Based Fair Sharing; unintentional A/A repeat) |
| `w2-rebal-strict` | W2 | `01..03-*.yaml` | *(none)* | Demand-proportional nominal quotas (`200/82/38n`) + equal weights + no caps + `StrictFIFO` + low-churn preemption |
| `w3-rebal-icqonly` | W3 | `01..03-*.yaml` | *(none)* | Rebalanced quotas + equal weights + no caps + `BestEffortFIFO` + `withinClusterQueue: LowerPriority` only (`reclaim: Never`) |
| `w3-hybrid-qs-rebal` | W3 | `01..03-*.yaml` | *(none)* | Rebalanced quotas + equal weights + no caps + `StrictFIFO` on `cq-alpha-01..03`, `BestEffortFIFO` elsewhere |
| `w3-rebal-afs` | W3 | `01..03-*.yaml` | `--admission-fair-sharing --afs-usage-half-life 60s --afs-sampling-interval 10s` | Same YAML as Option 3 (`w3-rebal-befifo`). Note: `kueue-optimizer testrunner` scales AFS flags by `1 / --speedup`, so these flags ran with `usageHalfLifeTime=1667ms` (`60s` original time) and `usageSamplingInterval=500ms` floor (`18s` effective original time, raw flag `10s`) |
| `w4-befifo-icqonly` | W4 | `01..03-*.yaml` | *(none)* | Baseline quotas + demand weights + no caps + `BestEffortFIFO` + `withinClusterQueue: LowerPriority` only (`reclaim: Never`) |

*Baseline (`w1-base`, `w4-rep-base`) uses unmodified `testscenarios/sample-scrape/infra.json`; Options 1–4 (`w2-combo-strict`/`w4-rep-combo-strict`, `w3-rebal-classical`/`w4-rep-rebal-classical`, `w3-rebal-befifo`, `w2-nopreempt-befifo`/`w4-rep-nopreempt-befifo`) live under `artifacts/`.*
