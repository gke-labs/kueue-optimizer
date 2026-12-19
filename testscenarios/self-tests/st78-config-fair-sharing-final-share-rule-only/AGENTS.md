# `st78-config-fair-sharing-final-share-rule-only` — Declarative Kueue `Configuration` Changing Fair Sharing Rules (`[LessThanOrEqualToFinalShare]` Only — Twin of st76)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 16. Kueue Controller Configuration (`FairSharing` & `AdmissionFairSharing`)
- **Focus**: Declarative `kind: Configuration` restricting `fairSharing.preemptionStrategies` to `[LessThanOrEqualToFinalShare]` (Rule S2-a only): evicts the `2` small `4`-TPU jobs (`2` evictions) while protecting the lumpy `24`-TPU job (`TargetNewShare=0.00 < PreemptorNewShare=0.375`)
- **Run** (chamber `kueue-optimizer-chamber-st78`, API port `16478`, Prom `19125`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st78-config-fair-sharing-final-share-rule-only --namespace kueue-optimizer-chamber-st78 --port 16478
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st76-config-fair-sharing-enabled-default`](../st76-config-fair-sharing-enabled-default/AGENTS.md) *(Exact Fair-Sharing Strategy Rule Twin (`[LessThanOrEqualToFinalShare]` Only `st78` vs. Default Dual-Rule `st76`))* | `Configuration.fairSharing.preemptionStrategies` restricted to `['LessThanOrEqualToFinalShare']` (`st78`) vs. `['LessThanOrEqualToFinalShare', 'LessThanInitialShare']` (`st76`). | `st78` evicts only the `2` `4`-TPU jobs (`FairSharing=2`) and protects the `24`-TPU job, whereas `st76` additionally evicts the `24`-TPU job via `LessThanInitialShare` (`FairSharing=3`). |
| [`st77-config-fair-sharing-disabled-globally`](../st77-config-fair-sharing-disabled-globally/AGENTS.md) *(Strict `LessThanOrEqualToFinalShare` Fair Sharing (`st78`) vs. Global Fair Sharing Disabled (`st77`))* | `preemptionStrategies: [LessThanOrEqualToFinalShare]` (`st78`) vs. `fairSharing` disabled (`st77`). | `st78` reclaims `8` TPUs (`2` evictions) immediately for `cq-alpha`, whereas `st77` reclaims `0` TPUs (`0` evictions). |

## Mechanics & Expected Metrics

- **Setup**: Identical 8-node (`32`-TPU) cluster, `cohort-fs-cfg`, `ClusterQueue`s, and 7 workloads as `st76` and `st77`, changing ONLY `Configuration.fairSharing.preemptionStrategies` in `infra.json` to `['LessThanOrEqualToFinalShare']`.
- **Expected Behavior**: At `t=5s`, `js-alpha-0` (`0.125 <= 0.875`) and `js-alpha-1` (`0.25 <= 0.75`) satisfy `LessThanOrEqualToFinalShare` and evict `js-beta-small-0/1` (`2` evictions, `2` `p-alpha` jobs start in `< 2s` and hold `8` TPUs until `t=25.5s`). `js-alpha-2/3` (`0.375 > TargetNewShare=0.00`) fail `LessThanOrEqualToFinalShare`, and because `LessThanInitialShare` is disabled in `Configuration`, `js-beta-large-0` (`24` TPUs) runs uninterrupted to `t=24s` (`0` `p-beta-large` evictions) while `js-alpha-2/3` wait `~19s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Cohort 72%–95%` |
| `5.2` Queue Wait Time | `p-alpha bimodal AVG ~9.5s–12s, P50 <= 2.5s` |
| `5.3` Evictions & Reclaims | `2 evictions (FairSharing=2, 24-TPU protected)` |
| `5.4` Effective Saturation | `~60%–78%` |

**Checkpoints:**
- `Section 5.3 (Total Evictions & Preemptions)`: Exact **`2` `FairSharing` preemptions** (`Total Evictions = 2`, `Unique workloads evicted once = 2`, `0` `p-beta-large` evictions — strictly between `0` in `st77` and `3` in `st76`!).
- `Section 5.2 (Wait Time)`: `p-alpha` shows bimodal wait — `2` jobs `< 2.5s` and `2` jobs `~19s` (**`AVG ≈ 9s–12s`, `P50 <= 2.5s`, `P90 ≈ 18s–25s`**); `p-beta-large` has `ADMISSIONS = 1` (`AVG < 1.5s`).
- `cluster-scraper`: Preserves `preemptionStrategies: ['LessThanOrEqualToFinalShare']` in `infra.json`.

**Must Not Happen:**
- ❌ Any eviction of `p-beta-large` (`js-beta-large-0` evicted would mean `LessThanInitialShare` was still active despite `Configuration` removing it).
- ❌ `0` evictions (would mean `LessThanOrEqualToFinalShare` failed to run).
