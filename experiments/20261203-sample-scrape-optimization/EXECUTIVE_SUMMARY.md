# Executive Summary — Optimizing `testscenarios/sample-scrape` (`hybrid` Baseline)

- **Experiment ID**: `20261203-sample-scrape-optimization`
- **Status / Verdict**: `Effective with trade-offs`
- **Scenario Type**: **Synthetic** (`testscenarios/sample-scrape` at `2026-12-03` commit `0a082a7`: `320` simulated KWOK TPU v7x nodes / `1,280` TPUs, `4,000` workloads / `10,485` pods over a **`6h` evaluation window** at `200.00%` offered load; replayed at `--speedup 36`, ~`10m` wall clock per chamber. Note: commit `b3152f2` subsequently migrated the trace generator PRNG to Go `math/rand/v2`, changing current `HEAD` `testscenarios/sample-scrape` to `10,964` pods and `55.0% / 34.3% / 10.7%` cohort demand — see [`SETUP.md`](./SETUP.md) for exact `0a082a7` trace checkout.)
- **Evaluation Effort**: `20` isolated **`kueue-optimizer` chambers** across `4` parallel waves (`5` chambers per wave, `~1` hour total wall clock, `0` failed KWOK pods)
- **Code Changes Required**: **None** — pure declarative Kueue configuration changes (zero custom controller builds or patches)
- **Time Scale**: All reported times, evaluation windows, throughput intervals, and admission wait times are expressed in **original (uncompressed) trace time** (`raw_chamber_time × 36`; sub-`2m` wait values primarily reflect uncompressed controller reconciliation lag amplified by `36x`). Compressed wall-clock values are shown only where explicitly labeled (CLI flags and simulation-fidelity caveats).

## 1. Summary & Key Metric Scorecard

Across `20` isolated `kueue-optimizer` chamber runs, pure configuration fixes raised uninterrupted effective TPU saturation from **`50.06%`** (`n=2` in-campaign baseline mean; `46.70%–53.41%`) to **`74.65%`–`77.99%`** (`+24.6` to `+27.9` percentage points), eliminated **`herojob` preemptions completely (`50.5 -> 0`)**, and reduced total evictions by **`91%` to `100%`**.

No single configuration improved every metric simultaneously. Because offered load is `200%` of cluster capacity, every choice sits on a three-way trade-off between **cluster throughput / saturation**, **large multi-cube `herojob` admission**, and **wait times across priority tiers**.

| Metric (`n=2` mean, except Option 3 `n=1`) | Baseline (`hybrid`) | Option 1: Policy-Only `StrictFIFO` *(recommended default)* | Option 2: Rebalanced Classical `BestEffortFIFO` | Option 3: Rebalanced Fair Sharing `BestEffortFIFO` (`n=1`) | Option 4: Zero-Eviction `BestEffortFIFO` |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Sec 5.4 TPU Effective Saturation** | 50.06% (`46.7%–53.4%`) | **74.65%** (`+24.6 pp`) | 68.35% (`+18.3 pp`) | 69.67% (`+19.6 pp`) | **77.99%** (`+27.9 pp`) |
| **Sec 5.1 Raw TPU Quota Util (AVG)** | 76.72% | 85.46% (`+8.7 pp`) | 89.94% (`+13.2 pp`) | **91.63%** (`+14.9 pp`) | 91.25% (`+14.5 pp`) |
| **Completed Workloads (in 6h)** | 1,270 | 1,820 (`+43%`) | 1,208 (`-5%`) | 1,387 (`+9%`) | **2,128** (`+68%`) |
| **Total Evictions / Preemptions (in 6h)** | 633.5 | **57.0** (`-91.0%`) | 204.5 (`-67.7%`) | 284 (`-55.2%`) | **0.0** (`-100%`) |
| **`herojob` Admissions / Evictions (in 6h)** | 53.5 / 50.5 | 7.5 / **0.0** | **9.5 / 0.0** | **10 / 0** | 2.0 / **0.0** |
| **`high` Priority AVG Wait (`ev`)** | 14.1m (`37.0`) | **7.7m** (`1.5`, `-45%`) | 12.5m (`12.0`, `-12%`) | 13.8m (`12`, `-3%`) | 20.9m (`0.0`, **`+48%`**) |
| **`medium` Priority AVG Wait** | 19.5m | **12.6m** (`-36%`) | 40.3m (`+106%`) | 35.8m (`+83%`) | 25.5m (`+31%`) |
| **`low` Priority AVG Wait** | 37.0m | 50.3m (`+36%`) | 39.1m (`+6%`) | 36.6m (`-1%`) | 46.0m (`+24%`) |
| **`ALL` Admitted AVG Wait** | 30.8m | 35.6m (`+15%`) | 35.4m (`+15%`) | 33.5m (`+9%`) | 36.0m (`+17%`) |
| **Queues w/ `P50 = 0%` (HoL-blocked)** | 3–4 of 20 | 3 of 20 | **0 of 20** | **0 of 20** | **0 of 20** |
| **Requires Quota Renegotiation?** | No | **No** | Yes | Yes | **No** |
| **Custom Kueue Code Cost** | None | **None** | **None** | **None** | **None** |

*Important measurement caveat on `ALL` AVG wait:* Wait time metrics only record workloads that were **admitted** during the **`6`-hour** evaluation window. Under `200%` load, baseline re-admits the same repeatedly evicted jobs (`~50` `herojob` evictions) while leaving `~2,560` workloads unadmitted, whereas Option 1 completes `550` more workloads (`1,820` vs. `1,270`) and Option 4 completes `858` more (`2,128` vs. `1,270`). Wait time changes across priority tiers must therefore be read alongside completion counts and queue-starvation counts.

## 2. The Problem in Plain Language

The baseline `testscenarios/sample-scrape` cluster has `1,280` TPUs shared across `20` team queues in `3` cohorts (`alpha`, `beta`, `gamma`) under one root cohort, facing twice as much work as it can run in `6` hours. In the baseline configuration, roughly half of physical TPU capacity fails to produce completed, uninterrupted work (`~50%` effective saturation) for two roughly equal reasons:

1. **Stranded idle capacity (`~23%` unallocated):** Restrictive lending and borrowing caps lock spare TPUs inside lightly loaded `cohort-gamma` queues and cap heavily loaded queues at `150%` of nominal quota. Meanwhile, `StrictFIFO` ordering stalls small jobs behind large queued `herojob` requests.
2. **Preemption churn (`~27%` allocated but not producing uninterrupted work, combining evicted compute and compressed lifecycle overhead):** Because the baseline allows *any* returning arrival to reclaim borrowed quota regardless of priority (`reclaimWithinCohort: Any`), pairs it with an aggressive Fair Sharing strategy (`LessThanInitialShare`), and gives the lightest cohort `8x` the Fair Sharing weight of the heaviest cohort (`4` vs. `0.5`), large borrowing `herojob`s are repeatedly admitted and killed (`50.5` evictions out of `53.5` admissions on average).

## 3. How the Proposed Changes Work

All four staged options under [`artifacts/`](./artifacts/README.md) are standard Kubernetes manifest updates (zero custom scheduler code):

- **Remove lending and borrowing caps** so idle capacity in any queue can be borrowed by waiting queues. Single-factor testing showed this alone produced the largest gain (`+23.5 pp` effective saturation, `-62.5%` evictions, and `-76%` admitted average wait).
- **Tighten preemption rules** so lower-priority jobs cannot evict higher-priority borrowing jobs (`reclaimWithinCohort: LowerPriority`) and remove the aggressive `LessThanInitialShare` strategy. *(Under Option 2's Classical Preemption mode, `borrowWithinCohort.maxPriorityThreshold: 500` additionally prevents `high` and `herojob` workloads from borrow-preempting one another; under Fair Sharing in Options 1, 3, and 4, Kueue ignores `borrowWithinCohort`.)*
- **Correct inverted Fair Sharing weights** so `cohort-alpha` (carrying `63.8%` of demand in the `0a082a7` trace snapshot; `55.0%` on current `HEAD`) is no longer subordinated to `cohort-gamma` (`10.9%` in `0a082a7`; `10.7%` on current `HEAD`).
- **Optionally rebalance nominal quotas and switch to `BestEffortFIFO`** (Options 2 and 3) so the three heavy hero queues hold enough dedicated quota (`>= 32` nodes) to run `32`-node multi-cube `herojob`s without blocking smaller jobs in the same queue.

**Default recommendation:** **Option 1 (`option-1-policy-only-strict-fifo`)** delivers most of the saturation gain (`74.65%` vs. `77.99%` ceiling), cuts evictions by `91.0%` (`633.5 -> 57.0`), cuts `high`-priority average wait by `45%` (`14.1m -> 7.7m`), keeps Fair Sharing enabled, exhibits very tight repeatability (`1.52 pp` spread across runs), and requires **no tenant nominal quota renegotiation**.

## 4. Trade-Offs, Limitations, What Didn't Work, & Rollout Considerations

### Regressions & Trade-Offs
- **Option 1** keeps `StrictFIFO`, leaving `3` hero queues at `P50 = 0%` quota utilization while large `herojob`s wait at the queue head, and increases `low`-priority admitted average wait (`37.0m -> 50.3m`).
- **Option 2** eliminates all `P50 = 0%` queues and admits the most uninterrupted `herojob`s (`9.5` mean, `0` evicted), **but** displayed a **`10.53 pp` run-to-run swing** (`63.08%` vs. `73.61%`), removes Preemption-Based Fair Sharing enforcement, increases `medium`-priority average wait (`19.5m -> 40.3m`), and requires tenant quota renegotiation.
- **Option 4** achieves `0` evictions and `77.99%` effective saturation, **but** admits **no `herojob` once the cluster is full** (the `2` admissions per `6h` window match the first two early cold-start arrivals at `4.9m` and `9.8m`, before cumulative requests fill the `320`-node cluster at `10.7m`) and degrades `high`-priority average wait by `+48%` (`14.1m -> 20.9m`).

### Ideas Tested That Did Not Work Well *(Single-Run `n=1` Exploratory Observations Unless Noted)*
- **Fixing Fair Sharing weights alone (`w1-weights`, `n=1`):** More than tripled `high`-priority average wait (`39.9m` vs. `12.2m`–`16.1m` across all `3` baseline runs, well outside baseline variance). Total evictions (`831`) were `+28.8%` vs. `w1-base` (`645`) but only `+6.0%` vs. the pre-campaign baseline (`784`), so the eviction increase itself is within baseline jitter.
- **Enabling `BestEffortFIFO` alone (`w1-befifo`, `n=1`):** Observed only `1` `herojob` admission and higher unique evicted workloads (`374` vs. `288`–`321` across baseline runs).
- **Adding `AdmissionFairSharing` (`w3-rebal-afs`, `n=1`, misconfigured timer):** Because `testrunner.py` already divides AFS timer flags by `--speedup`, passing `60s`/`10s` inadvertently ran a **`1m` original-time half-life** (far shorter than the `5m`–`2h` job durations) and hit the `0.5s` wall-clock sampling floor (`18s` effective original time). In that single run, evictions rose (`284 -> 449`) and `herojob` admissions dropped (`10 -> 5`, `P50` wait `224.0m`) while `5.4 EFF` rose `69.67% -> 74.32%` (a `4.65 pp` single-run delta inside the variance band). A properly scaled `36m`/`6m` AFS test remains untested.
- **Disabling cross-queue preemption while keeping in-queue preemption (`w3-rebal-icqonly`, `w4-befifo-icqonly`, `n=1` each):** Both single runs landed `14`–`18 pp` below zero-preemption `BestEffortFIFO` (`64.01%` and `59.88%` vs. `77.99%`).
- **Hybrid `StrictFIFO` on `cq-alpha-01..03` + `BestEffortFIFO` elsewhere (`w3-hybrid-qs-rebal`, `n=1`):** Trailed Option 1 in a single run on saturation (`67.26%` vs. `74.65%`, `-7.4 pp`), evictions (`94` vs. `57`), and all-priority wait (`49.2m` vs. `35.6m`).

### Simulation Limitations (Do Not Extrapolate Directly to Fleet Savings)
- **Synthetic trace:** Workload arrivals, priority mixes, and cohort skew were artificially generated, not scraped from production. All `320` nodes remained healthy with zero hardware failures, network faults, or checkpoint-restart overhead.
- **Time compression (`36x`):** At `36x`, a `5`-minute job runs in `8.3s` and the mean job runs in `24.2s`. Controller/scheduler lifecycle overhead (`~2`–`3s`) accounts for an artificial `~13 pp` gap between raw allocated quota (`91.25%`) and physical running saturation (`77.99%`) even with zero evictions. Real uncompressed runs with longer job lifetimes would differ.
- **Small sample size & variance:** `20` total chambers provide `n=2` replicates for baseline and Options 1, 2, and 4 (plus `1` pre-campaign baseline run), and `n=1` for exploratory arms. Differences smaller than `~5`–`10 pp` on single runs (particularly under `herojob` churn) should be treated as inconclusive.
- **No dollar or production-ROI projections** are claimed; validate against a production-scraped trace before rolling out.

### When Not to Use These Options
- Do not remove `lendingLimit` / `borrowingLimit` caps on clusters where contractual isolation or strict blast-radius caps forbid unbounded borrowing.
- Do not adopt Option 4 on clusters with strict `high`-priority latency SLOs or frequent multi-cube training runs.
- Do not adopt Option 2 on clusters that require automated cross-cohort Fair Sharing preemption.

### Staged Rollout Path
1. **`off` (offline + chamber replay on real trace):** Scrape a `6h+` window from the target cluster via `scraper/`, run `n >= 3` isolated `kueue-optimizer` chamber replicates comparing baseline vs. Option 1 (and Option 2/3 if rebalancing is feasible).
2. **`shadow` / staging:** Apply `02-cohorts.yaml` and `03-clusterqueues.yaml` in a non-production cluster or subset cohort with `kubectl apply --dry-run=server` first; verify `kueue_evicted_workloads_total` and `herojob` admission rates.
3. **`enforce` (incremental):** First remove `LessThanInitialShare` and change `reclaimWithinCohort: Any -> LowerPriority` (lowest risk); next relax `lendingLimit`/`borrowingLimit` caps incrementally (e.g., `50% -> 75% -> unbounded`); finally adjust weights or rebalance nominal quotas if needed. Roll back by re-applying the baseline manifests in [`config/`](./config/).
