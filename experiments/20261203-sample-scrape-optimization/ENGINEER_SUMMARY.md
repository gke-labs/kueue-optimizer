# Engineer Summary — Optimizing `testscenarios/sample-scrape` (`hybrid` Baseline)

- **Experiment ID**: `20261203-sample-scrape-optimization`
- **Verdict**: `Effective with trade-offs` (pure declarative configuration; zero Kueue Go source edits)
- **Target**: `testscenarios/sample-scrape` at `2026-12-03` commit `0a082a7` (`320` KWOK TPU v7x nodes / `20` `4x4x4` cubes / `1,280` TPUs, `4` `WorkloadPriorityClass` tiers, `20` `ClusterQueue`s across `3` child `Cohort`s under `cohort-root`, `4,000` `JobSet` workloads / `10,485` pods over `6h`, `200.00%` offered TPU load; current `HEAD` after `b3152f2`'s Go `math/rand/v2` PRNG migration carries `10,964` pods and `55.0% / 34.3% / 10.7%` cohort demand — see [`SETUP.md`](./SETUP.md))
- **Pinned Kueue Image**: `us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue@sha256:df95036d15451ca77eb0f69a7a60ae32f21d6facda8c3324a797409cd90cbd85`
- **Time Scale**: All reported times, evaluation windows (`6h` trace), throughput intervals, `Section 5.2` wait times, and effective controller timers are published in **original (uncompressed) trace time** (`raw_chamber_time × 36`). Compressed wall-clock values are cited only where explicitly labeled (CLI flags and `36x` lifecycle-overhead caveats). Very small raw waits (`~1–2s` wall clock) include uncompressed controller reconciliation latency amplified by `36x`.

## 1. Context on the Relevant Kueue Path & Bottleneck

Every `JobSet` enters one of `20` `LocalQueue`s (`ns-*/lq-default`), maps 1:1 to a `ClusterQueue` under `cohort-alpha`, `cohort-beta`, or `cohort-gamma` (all children of `cohort-root` with `0` extra unallocated `nominalQuota`), and requests `google.com/tpu` from `ResourceFlavor/tpu-v7x-flavor` bound to the 7-level `Topology/tpu-v7x-topology` (`TAS`). Large `herojob` (`2000`) workloads use multi-cube superslicing (`32`, `64`, or `128` nodes = `2`, `4`, or `8` `4x4x4` cubes inside `block-00..02`).

In the baseline (`hybrid`) configuration, five interacting defects hold Section 5.4 effective uninterrupted TPU saturation to **`50.06%`** (`n=2` mean: `46.70%`, `53.41%`; `n=3` incl. calibration: `51.20%`) despite `200%` offered load:

1. **Restrictive `lendingLimit` / `borrowingLimit` caps**: `cq-gamma-05..06` lend `0%`, `cq-gamma-01..04` lend `25%`, `alpha`/`beta` lend `50%`, and all `14` non-hero CQs cap borrowing at `50%` (total lendable pool: `544` TPUs). Heavy non-hero queues clip at `150%` and self-preempt (`InClusterQueue: 236–288`).
2. **`StrictFIFO` head-of-line (HoL) blocking**: When a `32`/`64`/`128`-node `herojob` waits at the head of `cq-alpha-01..03` or `cq-beta-02`, all smaller `low`/`medium`/`high` jobs behind it stall (`3`–`4` queues sit at `P50 = 0%` quota usage).
3. **Aggressive cross-queue preemption**: `reclaimWithinCohort: Any` lets a `low` (`100`) arrival in a lender queue evict a borrowing `herojob` (`2000`), driving `137–146` `InCohortReclamation` preemptions and **`48–53` `herojob` evictions per `50–57` admissions**. *(Although the baseline manifest also sets `borrowWithinCohort: {policy: LowerPriority}`, Kueue ignores `borrowWithinCohort` while Preemption-Based Fair Sharing is active; in Fair Sharing mode, borrowing preemption is already permitted whenever `reclaimWithinCohort` is not `Never`.)*
4. **Aggressive Fair Sharing strategy**: `Configuration.fairSharing.preemptionStrategies` enables both `LessThanOrEqualToFinalShare` and `LessThanInitialShare`, driving `188–272` `InCohortFairSharing` preemptions.
5. **Inverted Fair Sharing weights & skewed nominal quotas**: in the evaluated `0a082a7` trace snapshot, `cohort-alpha` carries `63.8%` of offered TPU-s (`cq-alpha-01..03` alone carry `49.4%` and `27/36` `herojob`s; on current `HEAD` after `b3152f2`, `cohort-alpha` carries `55.0%`, `cohort-beta` `34.3%`, `cohort-gamma` `10.7%`) but gets `40.0%` of nominal quota (`128n`) and cohort weight `0.5` (hero CQs weight `0.5`), while `cohort-gamma` carries `10.9%` of offered TPU-s (`10.7%` on `HEAD`) yet gets `25.0%` nominal quota (`80n`) and cohort weight `4`.

## 2. How the Optimization Works Under the Hood

```mermaid
flowchart LR
    A["Baseline Defect"] --> B["Scheduler Mechanism"]
    B --> C["Option 1: Policy-Only StrictFIFO"]
    B --> D["Option 2/3: Rebalanced BestEffortFIFO"]
    B --> E["Option 4: Zero-Eviction BestEffortFIFO"]

    C --> C1["Remove lending/borrowing caps"]
    C --> C2["reclaimWithinCohort: LowerPriority<br/>(borrowWithinCohort ignored under FS)"]
    C --> C3["FS: LessThanOrEqualToFinalShare<br/>Weights: 6 / 2.5 / 1, CQ=1"]

    D --> D1["Rebalance nominalQuota<br/>alpha=200n, beta=82n, gamma=38n"]
    D --> D2["BestEffortFIFO (0 HoL queues)<br/>cq-alpha-01..03 >= 32n for heroes"]
    D --> D3["Opt 2: --no-fair-sharing +<br/>maxPriorityThreshold: 500<br/>Opt 3: Keep FS (weights 1:1:1)"]

    E --> E1["BestEffortFIFO + no caps"]
    E --> E2["All preemption policies: Never"]
    E --> E3["Weights: 6 / 2.5 / 1, CQ=1"]
```

Why each mechanism moves the metrics differently:

- **Removing caps (`lendingLimit`, `borrowingLimit`)** is the dominant lever: in `w1-nocaps` alone, `InClusterQueue` preemptions dropped `236 -> 49` (`-79%`) because non-hero queues stopped hitting a `150%` ceiling and cannibalizing their own running jobs; `5.4 EFF` jumped `46.70% -> 70.16%`. However, under `StrictFIFO`, those non-hero queues borrowed idle quota from **`5` HoL-blocked hero queues (`P50 = 0%`)** (`cq-alpha-04` ran at `236%`, `cq-alpha-05` at `232%`).
- **Preemption tightening (`reclaimWithinCohort: LowerPriority`, `[LessThanOrEqualToFinalShare]`)** stops `herojob` (`48 -> 0`) and `high` (`34 -> 0`) eviction loops in `w1-preempt` (`n=1`), lifting `5.4 EFF` by `+13.58 pp` (`46.70% -> 60.28%`) even while raw `5.1` quota util *fell* `-2.66 pp` (`77.62% -> 74.96%`). *(Setting `borrowWithinCohort: Never` has no effect while Preemption-Based Fair Sharing is enabled.)*
- **`BestEffortFIFO` + `herojob` starvation interaction**: Under baseline nominal quotas (`cq-alpha-01..03` = `32/24/16n`), switching to `BestEffortFIFO` (`w1-befifo`, `w2-combo-befifo`, `w2-nopreempt-befifo`) allows small jobs to backfill continuously and drops `herojob` admissions to **`1–2`** — matching only the `2` early cold-start arrivals (`job-0040` at `4.9m`, `32n`; `job-0090` at `9.8m`, `64n`) before cumulative arrivals fill `320` nodes (`10.7m`), with **no `herojob` admitted once the cluster is full**. Rebalancing `cq-alpha-01..03` to `56/56/40n` (`>= 32n`, Options 2 and 3) lets `32`-node (`4x4x8`) superslices **reclaim their own nominal quota** under `BestEffortFIFO`, restoring `herojob` admissions to **`9–10` with `0` evictions** while keeping **`0` queues at `P50 = 0%`**.
- **Classical Preemption vs. Fair Sharing (`Option 2` vs. `Option 3`)**: Removing Fair Sharing (`--no-fair-sharing`) eliminates `InCohortFairSharing` evictions (`62 -> 0`), and `borrowWithinCohort: {policy: LowerPriority, maxPriorityThreshold: 500}` allows `herojob` (`2000`) and `high` (`1000`) to borrow-preempt `low`/`medium` without ever preempting each other. In Wave 3 this lifted `5.4 EFF` (`69.67% -> 73.61%`) and cut `herojob` `P50` wait (`123.4m -> 48.0m`), **but** Wave 4 replication exposed a `10.53 pp` swing (`63.08%`), leaving the two options statistically close (`68.35%` mean vs. `69.67%` `n=1`).

## 3. What Ideas Were Tested That Didn't Work — And Why

| Run | Idea Tested | Expected Effect | Observed Outcome vs. `w1-base` | Root Cause |
| :--- | :--- | :--- | :--- | :--- |
| `w1-weights` (`n=1`) | Fix inverted FS weights alone (`6 / 2.5 / 1`, CQ `1`) | Cut `InCohortFairSharing` evictions | **`high` wait regression; eviction delta within baseline noise:** `high` AVG wait rose to **`39.9m`** (vs. `12.2m`–`16.1m` across all `3` baseline runs; `high` evictions `95` vs. `34`–`56`). Total evictions **`831`** (`+28.8%` vs. `w1-base` `645`, but only `+6.0%` vs. `cal-base` `784`); `5.4 EFF` `57.20%` | Higher weight empowered `cohort-alpha` to fair-share preempt `beta`/`gamma`, while tight caps and `reclaimWithinCohort: Any` immediately triggered reverse reclaims (especially hitting `high` priority). |
| `w1-befifo` (`n=1`) | Switch to `BestEffortFIFO` alone | Cut HoL blocking and improve utilization | **Hero starvation & higher unique churn (`n=1`):** `herojob` admissions fell to **`1`**, unique evictions rose to **`374`** (vs. `288`–`321` baseline; `5.4 EFF` `58.53%`, `high` AVG wait `20.7m`) | Small jobs backfilled around multi-cube requests, preventing contiguous `4x4x4` cubes from clearing while leaving baseline preemption churn intact. |
| `w2-hero-borrow` (`n=1` A/A repeat) | Set `borrowWithinCohort.maxPriorityThreshold: 500` under Fair Sharing without quota rebalance | Rescue `herojob` admissions under `BestEffortFIFO` | **No-op config (unintentional A/A repeat of `w2-combo-befifo`):** `5.4 EFF` `73.15%` vs. `76.16%` (`3.01 pp` diff), evictions `305` vs. `254` (`+20%`), `herojob` adm `3` vs. `2` | Kueue ignores `borrowWithinCohort` under Preemption-Based Fair Sharing (`borrowWithinCohort` is read only under Classical Preemption). Both arms execute the same policy, so the delta measures `BestEffortFIFO` run-to-run noise. |
| `w3-rebal-afs` (`n=1`, misconfigured timer) | Add `AdmissionFairSharing` via `--afs-usage-half-life 60s --afs-sampling-interval 10s` | Smooth waits and lower evictions | **Mixed (`n=1`, within noise band on `EFF`):** vs. `w3-rebal-befifo` (`n=1`), evictions rose **`284 -> 449` (`+58%`)** (`FS: 62 -> 144`), `herojob` adm **`10 -> 5`**, `herojob` `P50` **`224.0m`**, `5.4 EFF` `69.67% -> 74.32%` (`+4.65 pp`) | `testrunner.py` already divides AFS flags by `--speedup 36`, so passing `60s`/`10s` inadvertently ran **`usageHalfLifeTime=1667ms` (`60s` original time — far shorter than `5m`–`2h` jobs)** and clamped `usageSamplingInterval` to the **`500ms` wall-clock floor (`18s` effective original time)**. Intended `36m`/`6m` (`--afs-usage-half-life 36m --afs-sampling-interval 6m`) remains untested. |
| `w3-hybrid-qs-rebal` (`n=1`) | `StrictFIFO` only on `cq-alpha-01..03`, `BestEffortFIFO` on other `17` CQs | Combine hero protection with no HoL elsewhere | **Trailed Option 1 (`n=1`):** `5.4 EFF 67.26%` (vs. `74.65%`, `-7.4 pp`), `94` evictions (vs. `57`), `ALL` AVG wait `49.2m` (vs. `35.6m`), `high` AVG `15.9m` (vs. `7.7m`), still `2` queues at `P50=0%` | Rebalanced `cq-alpha-01..03` hold `47.5%` of total capacity; HoL-blocking them left `w3-hybrid-qs-rebal` behind Option 1 on every reported metric in this single run (needs replication to confirm the `7.4 pp` margin). |
| `w3-rebal-icqonly` & `w4-befifo-icqonly` (`n=1` each) | Disable cross-queue preemption (`reclaim: Never`) while keeping `withinClusterQueue: LowerPriority` | Cut `RCL`/`FS` evictions while preserving `high` wait | **Saturation drop in both runs:** `64.01%` (`w3`) and `59.88%` (`w4`) `5.4 EFF` vs. `77.99%` for full `Never`/`Never`/`Never` (`w4` `high` AVG wait `25.4m`, worse than `w4-rep-nopreempt-befifo` `18.0m`) | Average running KWOK pods fell to `67.0%–68.4%` (vs. `76.8%–79.8%` with zero preemption) while `5.1` reserved quota stayed `87.9%–90.1%`: unbounded borrowing without reclamation locked idle owners out, triggering `68–70` local `ICQ` evictions and repeated pod-lifecycle churn. |

## 4. `kueue-optimizer` Chamber Results, Regressions, & Edge-Case Failure Modes

### Replicated Candidate Summary (`6h` Original Trace Window; replayed at `--speedup 36`)

| Arm / Option | Runs | Sec 5.1 TPU AVG | Avg Running Pods | Sec 5.4 TPU EFF | Spread (`max-min`) | Finished WLs (`6h`) | Evictions (`6h`, `ICQ/RCL/FS`) | `herojob` Adm/Ev | `high` AVG (`ev`) | `P50=0%` CQs |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| Baseline (`w1-base`, `w4-rep-base`) | `n=2` | 76.72% | 64.7% | 50.06% | 6.71 pp | 1,270 | 633.5 (`262/142/230`) | 53.5 / 50.5 | 14.1m (`37.0`) | 3–4 |
| Baseline (`+cal-base` pre-campaign) | `n=3` | 76.75% | — | 51.20% | 6.78 pp | 1,309 | 683.7 (`272/173/239`) | 57.0 / 53.7 | 14.0m (`43.3`) | — |
| Option 1 (`w2/w4 combo-strict`) | `n=2` | 85.46% | 76.9% | **74.65%** | **1.52 pp** | 1,820 | **57.0** (`24.5/25.0/7.5`) | 7.5 / **0** | **7.7m** (`1.5`) | 3 |
| Option 2 (`w3/w4 rebal-classical`) | `n=2` | 89.94% | 75.6% | 68.35% | **10.53 pp** | 1,208 | 204.5 (`46.5/158.0/0`) | **9.5 / 0** | 12.5m (`12.0`) | **0** |
| Option 3 (`w3-rebal-befifo`) | `n=1` | **91.63%** | 78.9% | 69.67% | — | 1,387 | 284 (`78/144/62`) | **10 / 0** | 13.8m (`12`) | **0** |
| Option 4 (`w2/w4 nopreempt-befifo`) | `n=2` | 91.25% | 78.3% | **77.99%** | 2.64 pp | **2,128** | **0.0** (`0/0/0`) | 2.0 / **0** *(cold start)* | 20.9m (`0.0`) | **0** |
| `w2-combo-befifo` / `w2-hero-borrow` *(A/A pair)* | `n=2` | 91.72% | 80.0% | 74.66% | 3.01 pp | 1,931 | 279.5 (`80/146/53.5`) | 2.5 / **0** | 16.8m (`0.0`) | **0** |

### Edge-Case Failure Modes & Diagnostic Nuances
- **Survivorship bias in `Section 5.2` wait times:** `w1-nocaps` printed the lowest `ALL` AVG wait (`8.3m`), **not** because all workloads ran quickly, but because `5` hero queues were HoL-blocked (`P50=0%`) and their waiting jobs stayed *unadmitted* (excluded from `admitted_wait_time` histogram observations) while fast small jobs flooded non-hero queues.
- **High variance on `rebal-classical` (`Option 2`):** Replicate `w4-rep-rebal-classical` landed at `63.08%` vs. `73.61%` in Wave 3 (`-10.53 pp`, `1,078` vs. `1,338` finished WLs) even with nearly identical eviction counts (`199` vs. `210`). When a `64`- or `128`-node `herojob` lands late or triggers a cluster-wide `InCohortReclamation` wave (`157–159` events), `TAS` topology fragmentation temporarily leaves pods unscheduled/pending inside reserved quota (`avg_run` dropped `79.6% -> 71.5%`).
- **`Section 5.1` vs. `Section 5.4` lifecycle overhead gap (`~13 pp` at `36x`):** Even with `0` evictions (`Option 4`), `5.1 AVG` (`91.25%`) exceeds both mean live running KWOK pods (`78.3%`) and `5.4 EFF` (`77.99%`) by `~13 pp`. Under `36x` compression, mean pod execution is `24.2s` (min `8.3s`), so `~2–3s` of `JobSet`/`Job`/Pod creation and completion tear-down while Kueue holds quota accounts for `~10%–13%` of reserved TPU-seconds.
- **Cohort quota denominator in `Section 5.1`:** Because `cohort-root` and its `3` child cohorts carry `0` extra `nominalQuota`, Kueue's cohort quota gauge reports aggregate lendable quota (`544` TPUs in baseline) rather than `1,280` TPUs. Always evaluate cluster-wide utilization using `ClusterQueue Quotas (All)` and `Section 5.4`.
- **Transient webhook startup race:** Not observed in any of the `20` experiment chambers (`20/20` clean), though seen once during pre-campaign calibration (`mjobset.kb.io` `connection refused` immediately after `jobset-controller-manager` rollout). Retry in a fresh namespace if hit.

## 5. Day-2 Operations & Debugging

- **Controller flags & `Configuration`:**
  - Options 1, 3, and 4 use default Preemption-Based Fair Sharing with `fairSharing.preemptionStrategies: [LessThanOrEqualToFinalShare]` in `kueue-manager-config` (`01-kueue-configuration.yaml`).
  - Option 2 disables Preemption-Based Fair Sharing (omit `fairSharing` block in `Configuration`; pass `--no-fair-sharing` in `testrunner.py`).
  - No alpha feature gates or custom CLI flags are required.
- **Key Prometheus metrics to alert on after rollout:**
  - `rate(kueue_evicted_workloads_total{reason="Preempted"}[15m])` by `priority_class` (verify `herojob` stays near `0`).
  - `rate(kueue_preempted_workloads_total[15m])` by `reason` (`InClusterQueue`, `InCohortReclamation`, `InCohortFairSharing`).
  - `kueue_cluster_queue_resource_usage{resource="google.com/tpu"}` per queue (watch for queues stuck at `0` under Option 1 `StrictFIFO` while `kueue_pending_workloads{status="active"} > 0`).
  - `kueue_admitted_workload_wait_time_seconds` bucket quantiles by `priority_class` (watch for `low` drift under Option 1 and `high` drift under Option 4).
  - `kueue_admission_cycle_preemption_skips` (sustained `1` indicates repeated failed preemption attempts or HoL blocking).
- **Overhead bounds:** Pure YAML policy change; zero added controller binaries, CRDs, or goroutines. Reducing eviction churn (`633.5 -> 0–57`) reduces `JobSet`/Pod recreation load on `kube-apiserver` and `etcd`.
- **Rollback:** Re-apply [`config/03-baseline-cohorts.yaml`](./config/03-baseline-cohorts.yaml), [`config/04-baseline-clusterqueues.yaml`](./config/04-baseline-clusterqueues.yaml), and [`config/01-kueue-configuration.yaml`](./config/01-kueue-configuration.yaml) (restart `deployment/kueue-controller-manager` after updating controller `Configuration`).
