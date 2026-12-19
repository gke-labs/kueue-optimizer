# Detailed Technical Report — `20261203-sample-scrape-optimization`

- **Experiment ID**: `20261203-sample-scrape-optimization`
- **Date Evaluated**: `2026-12-03` (`12:36Z`–`13:36Z`, `~60` minutes wall clock)
- **Status / Verdict**: `Effective with trade-offs`
- **Repository Commit**: Harness `a2816c1ac1ff63c0632538cfd675f3e0c04f4db3`; trace snapshot **`0a082a7`** *(commit `b3152f2` subsequently regenerated `testscenarios/sample-scrape/` with Go `math/rand/v2` to `10,964` pods and `55.04% / 34.25% / 10.70%` cohort shares — see [`SETUP.md`](./SETUP.md) for exact `0a082a7` checkout)*
- **Kueue Image**: `us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue@sha256:df95036d15451ca77eb0f69a7a60ae32f21d6facda8c3324a797409cd90cbd85`
- **JobSet Image**: `us-central1-docker.pkg.dev/k8s-staging-images/jobset/jobset@sha256:a758b7079c71f4a3946955e872017421be7035165c267491259242dca2dff3fe`
- **Total Chamber Runs**: `20` in-campaign isolated **`kueue-optimizer` chambers** (each evaluating the **`6h` trace**; `4` waves × `5` parallel runs, ~`10m` wall clock per chamber at `--speedup 36 --duration 600s --scrape-interval 10s`) + `1` pre-campaign baseline calibration reference (`cal-base`).
- **Time Scale**: All reported times, evaluation windows, throughput intervals, admission wait times, and effective controller timers are expressed in **original (uncompressed) trace time** (`raw_chamber_time × 36`). Compressed wall-clock values are shown only where explicitly labeled (CLI flags, host runtime budget, and `36x` simulation-fidelity notes).

---

## 1. Problem Statement, Queueing Behavior, & Falsifiable Hypotheses

`testscenarios/sample-scrape` (evaluated here at `2026-12-03` commit **`0a082a7`**) is a synthetic, deterministically generated (`SEED = 20261203`) 320-node TPU v7x (`20` × `16`-node `4x4x4` cubes, `1,280` TPUs, `71,680` CPU cores, `300.0 TiB` RAM) trace with `4,000` `JobSet` arrivals (`10,485` pods in `0a082a7`; `10,964` pods on current `HEAD` after commit `b3152f2` switched the generator PRNG to Go `math/rand/v2`) over `T = 21,600s` (`6h`). Offered TPU-second demand equals exactly `200.0000%` of cluster capacity (`55,296,000` TPU-s = `2 × 1,280 × 21,600s`) in both revisions. All `36` `herojob` (`2000`) workloads require multi-cube superslicing (`24 × 32n`, `10 × 64n`, `2 × 128n`, `podset-slice-size: "16"`, block-level `podset-required-topology`, `4x4x4`-level `podset-slice-required-topology`).

The objective was to test declarative Kueue configuration changes against three goals simultaneously:
1. Increase physical effective uninterrupted TPU saturation (`Section 5.4`, baseline `n=2` mean `50.06%`) and raw quota utilization (`Section 5.1`, baseline `76.72%`).
2. Lower wait times (`Section 5.2`) across priority tiers (`herojob`, `high`, `medium`, `low`, `ALL`) without hiding starvation behind survivorship bias.
3. Reduce total evictions/preemptions (`Section 5.3`, baseline `n=2` mean `633.5`, `50.5` on `herojob`).

### Falsifiable Hypotheses & Outcomes

| # | Hypothesis | Test Arm(s) | Outcome |
| :---: | :--- | :--- | :--- |
| **H1** | Switching `StrictFIFO -> BestEffortFIFO` alone removes HoL blocking and raises saturation, but starves multi-cube `herojob`s. | `w1-befifo` (`n=1`) | **Observed (`n=1`).** `P50=0%` CQs dropped `3 -> 0`, `5.4 EFF` rose `46.70% -> 58.53%` (`+11.83 pp` vs. `w1-base`, `+5.05 pp` vs. `cal-base`), `herojob` adm dropped to `1`. |
| **H2** | Changing preemption to `reclaimWithinCohort: LowerPriority` and `preemptionStrategies: [LessThanOrEqualToFinalShare]` cuts eviction churn and raises `5.4 EFF` without raising raw quota usage. *(The arm also sets `borrowWithinCohort: Never`, which Kueue ignores while Preemption-Based Fair Sharing is enabled.)* | `w1-preempt` (`n=1`) | **Observed (`n=1`).** Evictions dropped `645 -> 253` (`-60.8%`), `herojob`/`high` evictions hit `0`, `5.4 EFF` rose `+13.58 pp` vs. `w1-base` (`+6.80 pp` vs. `cal-base`) while `5.1 AVG` fell `-2.66 pp`. |
| **H3** | Removing `lendingLimit` and `borrowingLimit` alone unlocks idle quota *but* increases eviction churn under `reclaimWithinCohort: Any`. | `w1-nocaps` (`n=1`) | **Observed (`n=1`, opposite on churn).** Unlocked quota (`+23.46 pp` `5.4 EFF` vs. `w1-base`, `2,027` finished WLs) and **reduced** evictions (`645 -> 242`, `-62.5%`) as `ICQ` self-preemptions dropped `236 -> 49`. |
| **H4** | Reversing the inverted cohort/CQ Fair Sharing weights alone (`6 / 2.5 / 1`, CQ `1`) lowers `InCohortFairSharing` evictions. | `w1-weights` (`n=1`) | **Observed (`n=1`, mixed / within noise on evictions).** Total evictions (`831`) were `+28.8%` vs. `w1-base` (`645`) but only `+6.0%` vs. `cal-base` (`784`), so the eviction delta is within baseline jitter (`622`–`784`). However, `high` AVG wait rose to **`39.9m`** (vs. `12.2m`–`16.1m` across all `3` baseline runs) and `high` evictions rose to `95` (vs. `34`–`56`). |
| **H5** | Rebalancing `cq-alpha-01..03` nominal quotas to `>= 32` nodes (`56 / 56 / 40n`) restores `herojob` admission under `BestEffortFIFO` by enabling nominal reclamation. | `w3-rebal-befifo` (`n=1`), `w3/w4 rebal-classical` (`n=2`) | **Observed (`n=3` combined).** `herojob` admissions rose from `2` (`w2-combo-befifo`, cold start only; `3` in A/A repeat `w2-hero-borrow`) to `9–10` (`0` evicted) while keeping `0` queues at `P50=0%`. |
| **H6** | Disabling cross-queue preemption (`reclaim: Never`) while keeping `withinClusterQueue: LowerPriority` yields near-ceiling saturation (`~77%`) with low evictions and low `high` wait. | `w3-rebal-icqonly` (`n=1`), `w4-befifo-icqonly` (`n=1`) | **Observed (opposite across `2` distinct configs, `n=1` each).** Both runs dropped to `64.01%` and `59.88%` `5.4 EFF` (`14–18 pp` below zero-preemption `77.99%` mean) with higher `high` wait (`16.9m`, `25.4m`). |
| **H7** | Enabling `AdmissionFairSharing` lowers evictions and smooths waits vs. pure Preemption-Based Fair Sharing. *(Misconfigured timer: passed `--afs-usage-half-life 60s --afs-sampling-interval 10s`, which `testrunner.py` scaled by `1/36` to `usageHalfLifeTime=1667ms` [`60s` original time] and `usageSamplingInterval=500ms` floor [`18s` effective original time].)* | `w3-rebal-afs` (`n=1`) | **Inconclusive (`n=1`, misconfigured timer).** Vs. `w3-rebal-befifo` (`n=1`), evictions rose `284 -> 449` (`+58%`) and `herojob` adm fell `10 -> 5` (`P50 224.0m`), while `5.4 EFF` rose `69.67% -> 74.32%` (`+4.65 pp`, within single-run noise). Because `60s` half-life is far shorter than `5m`–`2h` job durations, a properly scaled `36m`/`6m` AFS test remains untested. |

---

## 2. Technical Formulation, Accounting Rules, & Invariants

### Cluster & Offered-Load Accounting

- Physical capacity: `N = 320` nodes (`20` cubes × `16` nodes/cube, blocks `8 + 8 + 4` cubes), `4` `google.com/tpu` / `224` `cpu` / `960Gi` `memory` per node (`1,280` TPUs, `71,680` cores, `307,200 GiB` = `300.0 TiB`).
- Per-pod request: `4` TPUs (`100%` of node TPUs), `220` CPU (`98.21%`), `900Gi` memory (`93.75%`).
- Offered load over `T_test = 21,600s`:
  - `google.com/tpu`: `55,296,000 / (1,280 × 21,600) = 200.00%`
  - `cpu`: `196.43%`
  - `memory`: `187.50%`
- Execution duration distribution in the evaluated `0a082a7` snapshot (original trace time): `min = 5.0m` (`300s`), `P50 = 10.9m` (`652s`), `AVG = 14.5m` (`871s`), `P90 = 27.5m` (`1,648s`), `P99 = 1.03h` (`3,697s`), `max = 2.00h` (`7,200s`). *(Current `HEAD` after `b3152f2`: `P50 = 10.5m` [`631s`], `AVG = 14.3m` [`858s`], `P90 = 27.4m` [`1,646s`], `P99 = 1.04h` [`3,738s`]. At `--speedup 36`, the `6h` window compresses to `600s` wall clock and pod lifetimes compress to `8.33s`–`200.00s`, mean `24.19s` in `0a082a7`.)*
- Nominal quota conservation invariant (checked on every variant):

$$\sum_{i=1}^{20} \text{nominalQuota}_{\text{tpu}}(cq_i) = 1{,}280 \text{ TPUs} \quad (320 \text{ nodes}), \qquad \text{nominalQuota}(\text{cohort}_k) = 0$$

### Offered Demand Breakdown & Rebalanced Nominal Quotas (`0a082a7` Snapshot vs. Current `HEAD`)

| Cohort | Baseline Nominal (`n` / `%`) | `0a082a7` Offered TPU-s Share | Rebalanced Nominal (`n` / `%`) | `0a082a7` WLs (`herojob`s) | Current `HEAD` (`b3152f2`) Share & WLs (`herojob`s) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `cohort-alpha` (`7` CQs) | `128n` (`40.0%`) | `63.75%` | `200n` (`62.5%`) | `2,161` (`27`) | `55.04%` · `2,160` (`19`) |
| `cohort-beta` (`7` CQs) | `112n` (`35.0%`) | `25.36%` | `82n` (`25.6%`) | `1,271` (`8`) | `34.25%` · `1,264` (`15`) |
| `cohort-gamma` (`6` CQs) | `80n` (`25.0%`) | `10.89%` | `38n` (`11.9%`) | `568` (`1`) | `10.70%` · `576` (`2`) |
| **Total (`20` CQs)** | **`320n` (`100.0%`)** | **`100.00%`** | **`320n` (`100.0%`)** | **`4,000` (`36`)** | **`100.00%` · `4,000` (`36`)** |

In the evaluated `0a082a7` snapshot, the top three hero queues alone (`cq-alpha-01`: `17.95%` / `12` heroes, `cq-alpha-02`: `18.71%` / `8` heroes, `cq-alpha-03`: `12.71%` / `7` heroes) represent `49.37%` of cluster TPU-second demand (`27/36` `herojob`s) but only `22.5%` (`72n`) of baseline nominal quota. Rebalancing assigns them `56n`, `56n`, and `40n` (`152n` = `47.5%`), crossing the `32n` (`4x4x8`) single-superslice threshold on all three queues. Exact per-queue allocations for all `20` CQs (evaluated against `0a082a7`) are recorded in [`artifacts/option-2-rebalanced-classical-befifo/config-diff-vs-default.md`](./artifacts/option-2-rebalanced-classical-befifo/config-diff-vs-default.md).

### Accounting Decomposition of the `5.1` vs. `5.4` Gap

Across all `20` runs, three distinct utilization measures separate idle capacity, lifecycle overhead, and preemption waste:
1. **`Section 5.1` `ClusterQueue Quotas (All)` AVG (`q_avg`)**: Mean fraction of `1,280` TPUs held in Kueue quota reservation (includes running pods, pods pending creation/binding, tear-down lag, and workloads later evicted).
2. **Mean live running KWOK pods (`avg_run_pct`)**: Mean `running_pods / 320` sampled from `testrunner.py` periodic status lines (`q_avg - avg_run_pct` measures pod lifecycle + unscheduled/pending-binding overhead inside reserved quota).
3. **`Section 5.4` Effective Uninterrupted TPU Saturation (`sat_eff`)**: Sum of `(tpus × uninterrupted_runtime_in_window) / (1,280 × eval_window)` across qualifying non-evicted workloads (`completed + active_at_end`). Under `0` evictions (`w2-nopreempt-befifo`: `avg_run_pct = 76.8%`, `sat_eff = 76.67%`; `w4-rep-nopreempt-befifo`: `avg_run_pct = 79.8%`, `sat_eff = 79.31%`), `avg_run_pct - sat_eff <= 0.5 pp`, while `q_avg - avg_run_pct = 12.9–13.0 pp` isolates `36x` lifecycle overhead.

---

## 3. Code Architecture & File-by-File Symbol Breakdown

This experiment modifies **zero** lines of upstream Kueue Go code (`kueue.patch` files under `artifacts/option-*/` are metadata-only headers documenting the pinned `@sha256` image digest and verified via `git apply --check --allow-empty`) and **zero** lines of `deploy/` (`kueue-optimizer.patch` is omitted because no tracked file in `deploy/` was modified).

### Files Staged Under `experiments/20261203-sample-scrape-optimization/`

| File / Path | Purpose |
| :--- | :--- |
| `README.md` | Navigation hub linking the 3-tier report suite, `SETUP.md`, pinned versions, and summary. |
| `EXECUTIVE_SUMMARY.md` | Leadership summary, scorecard, trade-offs, and staged rollout guidance. |
| `ENGINEER_SUMMARY.md` | Technical mechanism, Mermaid diagram, failed-ideas catalog, and Day-2 ops guide. |
| `DETAILED_REPORT.md` | Complete `20`-chamber quantitative record, hypotheses, ablation history, and validity analysis. |
| `SETUP.md` | Copy-paste reproduction and direct `kubectl apply` runbook. |
| `config/versions.env` | Pinned commit SHA, immutable `@sha256:` image digests, toolchain versions, and replay flags. |
| `config/01-kueue-configuration.yaml` | Baseline `config.kueue.x-k8s.io/v1beta2` `Configuration`. |
| `config/02-topology-flavor-priorities.yaml` | Shared `Topology`, `ResourceFlavor`, and `4` `WorkloadPriorityClass` manifests. |
| `config/03-baseline-cohorts.yaml` | Baseline `4` `Cohort` manifests (`cohort-root` + `3` child cohorts). |
| `config/04-baseline-clusterqueues.yaml` | Baseline `20` `ClusterQueue` manifests (zero ellipses). |
| `config/apply_option_to_infra.py` | Deterministic helper merging any `artifacts/option-*/` or `config/arms/*/` YAML bundle onto `testscenarios/sample-scrape/infra.json` (keyed by `(kind, namespace, name)`; exits non-zero on unmatched or duplicate overrides). |
| `config/arms/` | Exact YAML overlays (`README.md` + `11` subdirectories) for all non-option exploratory and ablation arms so `20/20` runs are reproducible from staged files. |
| `artifacts/README.md` | Side-by-side matrix and rollout order for Options 1–4. |
| `artifacts/option-1-policy-only-strict-fifo/` | Zero-ellipsis `01..03-*.yaml`, metadata `kueue.patch`, `config-diff-vs-default.md` (`w2-combo-strict`). |
| `artifacts/option-2-rebalanced-classical-befifo/` | Zero-ellipsis `01..03-*.yaml`, metadata `kueue.patch`, `config-diff-vs-default.md` (`w3-rebal-classical`). |
| `artifacts/option-3-rebalanced-fair-sharing-befifo/` | Zero-ellipsis `01..03-*.yaml`, metadata `kueue.patch`, `config-diff-vs-default.md` (`w3-rebal-befifo`). |
| `artifacts/option-4-zero-eviction-befifo/` | Zero-ellipsis `01..03-*.yaml`, metadata `kueue.patch`, `config-diff-vs-default.md` (`w2-nopreempt-befifo`). |

---

## 4. Iteration History & Ablation Progression

- **Wave 1 (`12:38Z`–`12:53Z`, `5` chambers — Control + Single-Factor Ablations):** Tested `w1-base`, `w1-befifo`, `w1-preempt`, `w1-nocaps`, and `w1-weights`. In single runs (`n=1`), `lendingLimit`/`borrowingLimit` removal (`+23.46 pp` `5.4 EFF`, `-62.5%` evictions) and preemption tightening (`+13.58 pp` `5.4 EFF`, `-60.8%` evictions, `0` hero/high evictions) produced the largest gains; `w1-weights` sharply raised `high` AVG wait (`39.9m` vs. `12.2m`–`16.1m` baseline), while `w1-befifo` exposed `herojob` starvation (`1` adm) and `w1-nocaps` exposed survivorship bias (`5` queues at `P50=0%`).
- **Wave 2 (`12:52Z`–`13:05Z`, `5` chambers — Combined Policy Families):** Combined `nocaps` + low-churn preemption + demand-aligned weights (`6 / 2.5 / 1`, CQ `1`) under `StrictFIFO` (`w2-combo-strict`: `75.41%` EFF, `50` evictions, `8/0` heroes), `BestEffortFIFO` (`w2-combo-befifo`: `76.16%` EFF, `254` evictions, `2/0` heroes), `BestEffortFIFO` + `borrowWithinCohort.maxPriorityThreshold: 500` (`w2-hero-borrow`: `73.15%` EFF, `305` evictions, `3/0` heroes — later identified as an unintentional A/A repeat of `w2-combo-befifo` because Kueue ignores `borrowWithinCohort` under Fair Sharing), zero-preemption `BestEffortFIFO` (`w2-nopreempt-befifo`: `76.67%` EFF, `0` evictions, `2/0` cold-start heroes), and demand-proportional quota rebalancing under `StrictFIFO` (`w2-rebal-strict`: `71.28%` EFF, `34` evictions, `13/0` heroes).
- **Wave 3 (`13:06Z`–`13:19Z`, `5` chambers — Pareto Frontier Tuning):** Tested rebalanced quotas (`200 / 82 / 38n`, equal weights `1:1:1`) with `BestEffortFIFO` (`w3-rebal-befifo`: `69.67%` EFF, `10/0` heroes, `0` zero-P50 CQs), Classical Preemption + `maxPriorityThreshold: 500` (`w3-rebal-classical`: `73.61%` EFF, `10/0` heroes, `0` zero-P50 CQs, `210` evictions), `withinClusterQueue: LowerPriority` only (`w3-rebal-icqonly`: `64.01%` EFF, `68` evictions), hybrid per-CQ `queueingStrategy` (`w3-hybrid-qs-rebal`: `67.26%` EFF, `94` evictions), and `AdmissionFairSharing` (`w3-rebal-afs`: `74.32%` EFF, `449` evictions, `5/0` heroes; run with `--afs-usage-half-life 60s --afs-sampling-interval 10s`, inadvertently pre-divided).
- **Wave 4 (`13:19Z`–`13:33Z`, `5` chambers — Repeatability & Final Check):** Replicated baseline (`w4-rep-base`: `53.41%` EFF), Option 1 (`w4-rep-combo-strict`: `73.89%` EFF, `1.52 pp` spread), Option 2 (`w4-rep-rebal-classical`: `63.08%` EFF, `10.53 pp` spread), and Option 4 (`w4-rep-nopreempt-befifo`: `79.31%` EFF, `2.64 pp` spread), plus tested unrebalanced `icqonly` (`w4-befifo-icqonly`: `59.88%` EFF, `70` evictions), independently reproducing the lower `icqonly` saturation observed in Wave 3.

---

## 5. Catalog of Failed / Exploratory / Repeat Arms & Root-Cause Postmortems

1. **`w1-weights` (`n=1`, isolated Fair Sharing weight fix):** `high` evictions rose to `95` (vs. `34`–`56` across the `3` baseline runs) and `high` AVG wait rose to **`39.9m`** (`P90 186.4m`, vs. `12.2m`–`16.1m` baseline). Total evictions (`831`: `ICQ 313`, `RCL 174`, `FS 344`) were `+28.8%` above `w1-base` (`645`) but only `+6.0%` above `cal-base` (`784`), so the total eviction count sits near the upper edge of baseline variance (`622`–`784`) while the `high`-priority latency regression looks distinct. *Postmortem:* Raising `cohort-alpha`'s weight (`0.5 -> 6`) without lifting `lendingLimit`/`borrowingLimit` caps or disabling `reclaimWithinCohort: Any` / `LessThanInitialShare` let `alpha` fair-share preempt `beta`/`gamma`, after which returning arrivals in `beta`/`gamma` reclaimed quota under `reclaimWithinCohort: Any`.
2. **`w1-befifo` (`n=1`, isolated `BestEffortFIFO`):** Observed only `1` `herojob` admission and `374` unique evicted workloads (vs. `288`–`321` baseline; `high` AVG wait `20.7m`). *Postmortem:* Small jobs continuously filled residual slice fragments inside `4x4x4` cubes, starving multi-cube requests once the cluster filled while leaving baseline preemption churn active.
3. **`w2-hero-borrow` (unintentional A/A repeat of `w2-combo-befifo` — `borrowWithinCohort` ignored under Fair Sharing):** Differs from `w2-combo-befifo` solely in `borrowWithinCohort` (`Never` -> `{policy: LowerPriority, maxPriorityThreshold: 500}`), with both arms keeping Preemption-Based Fair Sharing enabled and `reclaimWithinCohort: LowerPriority`. In upstream Kueue, `borrowWithinCohort` is read **only** under Classical Preemption (`canPreemptWhileBorrowing` is already active whenever Fair Sharing is on and `reclaimWithinCohort` is not `Never`). Consequently, both arms executed the same scheduling behavior, and the observed delta (`5.4 EFF` `76.16% -> 73.15%`, `-3.01 pp`; evictions `254 -> 305`, `+20.1%`; `RCL 122 -> 170`; `herojob` adm `2 -> 3`) represents **run-to-run A/A noise** for a `BestEffortFIFO` Fair Sharing configuration rather than an effect of `maxPriorityThreshold`.
4. **`w3-rebal-afs` (`n=1`, `AdmissionFairSharing` — misconfigured timer):** Launched with `--admission-fair-sharing --afs-usage-half-life 60s --afs-sampling-interval 10s`. Because `testrunner.py` already divides AFS controller-timer flags by `--speedup 36`, the chamber actually ran with `usageHalfLifeTime=1667ms` (**`60s` / `1.0m` original trace time**) and clamped `usageSamplingInterval` to its `500ms` wall-clock floor (**`18s` effective original trace time**, vs. `10s` requested flag) — unintentionally pre-divided relative to the intended `36m` / `6m` window. Relative to `w3-rebal-befifo` (`n=1`), evictions rose `284 -> 449` (`+58.1%`; `FS 62 -> 144`, `RCL 144 -> 197`, `ICQ 78 -> 108`), `herojob` admissions dropped `10 -> 5` (`P50 123.4m -> 224.0m`), `low` AVG wait rose `36.6m -> 50.8m`, and `5.4 EFF` moved `69.67% -> 74.32%` (`+4.65 pp`, within single-run noise). *Postmortem:* A `1.0m` original-time half-life decays far faster than the `5m`–`2h` job durations in this trace, causing bursty admission throttling followed by reclamation/Fair Sharing churn; testing AFS with properly scaled `36m`/`6m` flags (`--afs-usage-half-life 36m --afs-sampling-interval 6m`) or without concurrent Preemption-Based Fair Sharing remains future work.
5. **`w3-hybrid-qs-rebal` (`n=1`, partial `StrictFIFO` on `cq-alpha-01..03`):** Scored `67.26%` `5.4 EFF`, `94` evictions, `49.2m` `ALL` AVG wait, `15.9m` `high` AVG wait, and `8/0` `herojob` adm — trailing Option 1 (`74.65%` EFF, `57` evictions, `35.6m` `ALL` AVG, `7.7m` `high` AVG, `7.5/0` `herojob` adm) on saturation, evictions, and wait times in a single run (`-7.4 pp` gap; un-replicated). *Postmortem:* Rebalanced `cq-alpha-01..03` hold `47.5%` of total cluster quota (`152n`), so HoL-blocking them with `StrictFIFO` penalized throughput without matching `w2-rebal-strict`'s `13/0` `herojob` admissions.
6. **`w3-rebal-icqonly` and `w4-befifo-icqonly` (`n=1` each, `withinClusterQueue: LowerPriority` with `reclaimWithinCohort: Never`):** Both independent configs fell below full zero-preemption `Option 4` (`64.01%` and `59.88%` vs. `77.99%` `5.4 EFF`), even though `5.1` reserved quota stayed high (`90.13%` and `87.87%`) and total evictions were low (`68` and `70`). Mean live running KWOK pods dropped to `68.4%` and `67.0%` (vs. `78.3%` in Option 4), and `high` AVG wait degraded (`16.9m` and `25.4m`). *Postmortem:* Disabling reclamation while permitting unbounded borrowing prevents owning queues from recovering borrowed capacity; instead, arriving `high`/`medium` jobs repeatedly preempt in-queue running `low`/`medium` jobs within the remaining sliver of quota, amplifying pod-creation/teardown churn inside `TAS` without resolving cross-queue fragmentation.

---

## 6. Complete Per-Chamber & Per-Reason Quantitative Dataset (`20` + `1` Runs)

All runs used `testscenarios/sample-scrape` (`4,000` workloads, `1,280` TPUs) with `--speedup 36 --duration 600s --scrape-interval 10s`. Every completed chamber recorded **`0` failed KWOK pods** and **`0` log errors/warnings**.

### 6.1 Utilization, Throughput, & Section 5.4 Accounting (Original Trace Time = `raw × 36`)

*`Window (h)` is the effective evaluation window in original trace hours (`raw_wall_clock_seconds × 36 / 3,600`; multiply by `100` to recover raw chamber wall-clock seconds).*

| Run | Wave | Window (`h`) | Sub | Fin WLs | Succ Pods | `5.1` P50 / P90 / P99 / AVG | Avg Run Pods | `5.4` EFF | `5.4` COMP | `5.4` ACT | `5.4` FULL | CPU EFF | Mem EFF | `P50=0%` CQs |
| :--- | :---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| `cal-base` *(ref)* | Pre | 6.14h | 3,992 | 1,389 | 3,354 | 77.50 / 88.12 / 91.56 / **76.82%** | — | **53.48%** | 51.01% | 2.47% | 57.57% | 52.53% | 50.14% | — |
| `w1-base` | W1 | 6.15h | 3,963 | 1,179 | 2,906 | 77.19 / 87.50 / 93.44 / **77.62%** | 62.8% | **46.70%** | 43.36% | 3.34% | 48.59% | 45.86% | 43.78% | 3 |
| `w1-befifo` | W1 | 6.14h | 3,999 | 1,379 | 3,398 | 90.31 / 94.69 / 99.06 / **87.13%** | 66.1% | **58.53%** | 55.46% | 3.07% | 61.17% | 57.48% | 54.87% | 0 |
| `w1-preempt` | W1 | 6.13h | 3,939 | 1,314 | 3,379 | 74.69 / 87.50 / 92.19 / **74.96%** | 67.1% | **60.28%** | 56.74% | 3.54% | 63.00% | 59.20% | 56.51% | 4 |
| `w1-nocaps` | W1 | 6.07h | 3,954 | 2,027 | 4,564 | 90.62 / 97.50 / 100.31 / **87.20%** | 75.8% | **70.16%** | 66.78% | 3.38% | 73.42% | 68.91% | 65.77% | 5 |
| `w1-weights` | W1 | 6.08h | 3,963 | 1,328 | 3,358 | 77.19 / 85.94 / 93.12 / **76.11%** | 68.5% | **57.20%** | 54.53% | 2.67% | 60.33% | 56.18% | 53.62% | 5 |
| `w2-combo-strict` | W2 | 6.13h | 3,943 | 1,818 | 4,491 | 88.12 / 96.56 / 99.69 / **85.51%** | 77.1% | **75.41%** | 73.05% | 2.37% | 79.51% | 74.07% | 70.70% | 3 |
| `w2-combo-befifo` | W2 | 6.16h | 3,991 | 1,991 | 4,545 | 92.81 / 99.06 / 100.31 / **90.83%** | 81.5% | **76.16%** | 73.73% | 2.43% | 80.18% | 74.80% | 71.40% | 0 |
| `w2-nopreempt-befifo` | W2 | 6.14h | 3,961 | 2,085 | 4,690 | 94.06 / 98.75 / 100.00 / **89.81%** | 76.8% | **76.67%** | 72.91% | 3.76% | 80.68% | 75.30% | 71.87% | 0 |
| `w2-hero-borrow` | W2 | 6.17h | 3,988 | 1,871 | 4,349 | 95.00 / 98.75 / 100.00 / **92.61%** | 78.5% | **73.15%** | 69.95% | 3.20% | 75.71% | 71.84% | 68.58% | 0 |
| `w2-rebal-strict` | W2 | 6.07h | 3,969 | 1,237 | 3,593 | 84.69 / 97.81 / 100.31 / **81.55%** | 73.7% | **71.28%** | 68.69% | 2.59% | 76.42% | 70.01% | 66.83% | 3 |
| `w3-rebal-befifo` | W3 | 6.15h | 3,895 | 1,387 | 3,680 | 94.38 / 98.75 / 102.50 / **91.63%** | 78.9% | **69.67%** | 63.43% | 6.24% | 71.69% | 68.43% | 65.31% | 0 |
| `w3-rebal-classical` | W3 | 6.08h | 3,999 | 1,338 | 3,610 | 94.06 / 98.44 / 100.31 / **90.57%** | 79.6% | **73.61%** | 68.80% | 4.82% | 77.58% | 72.30% | 69.01% | 0 |
| `w3-rebal-icqonly` | W3 | 6.12h | 3,991 | 1,254 | 3,326 | 93.75 / 98.44 / 100.00 / **90.13%** | 68.4% | **64.01%** | 61.60% | 2.41% | 67.85% | 62.87% | 60.01% | 0 |
| `w3-hybrid-qs-rebal` | W3 | 6.13h | 3,963 | 1,320 | 3,575 | 90.94 / 97.50 / 99.69 / **86.67%** | 69.0% | **67.26%** | 62.27% | 4.99% | 69.61% | 66.06% | 63.05% | 2 |
| `w3-rebal-afs` | W3 | 6.08h | 3,995 | 1,675 | 4,146 | 94.06 / 99.69 / 100.31 / **91.37%** | 81.7% | **74.32%** | 70.34% | 3.99% | 78.34% | 73.00% | 69.68% | 0 |
| `w4-rep-base` | W4 | 6.08h | 3,949 | 1,360 | 3,298 | 75.31 / 88.44 / 92.81 / **75.82%** | 66.5% | **53.41%** | 51.32% | 2.08% | 55.84% | 52.45% | 50.07% | 4 |
| `w4-rep-combo-strict` | W4 | 6.10h | 3,973 | 1,821 | 4,436 | 88.44 / 98.75 / 101.56 / **85.40%** | 76.7% | **73.89%** | 70.78% | 3.10% | 76.90% | 72.57% | 69.27% | 3 |
| `w4-rep-rebal-classical` | W4 | 6.22h | 3,981 | 1,078 | 3,032 | 91.88 / 97.81 / 100.00 / **89.30%** | 71.5% | **63.08%** | 61.82% | 1.26% | 68.45% | 61.96% | 59.14% | 0 |
| `w4-rep-nopreempt-befifo` | W4 | 6.14h | 3,969 | 2,171 | 4,882 | 95.00 / 99.69 / 100.31 / **92.68%** | 79.8% | **79.31%** | 75.83% | 3.47% | 83.08% | 77.89% | 74.35% | 0 |
| `w4-befifo-icqonly` | W4 | 6.17h | 3,976 | 1,452 | 3,502 | 92.19 / 98.44 / 100.00 / **87.87%** | 67.0% | **59.88%** | 56.82% | 3.06% | 60.72% | 58.81% | 56.14% | 0 |

*(Note: Occasional `5.1 P99` values of `100.31%`–`102.50%` reflect brief Prometheus scrape overlap during atomic quota handoff between finishing and newly admitted workloads.)*

### 6.2 Wait Times (`Section 5.2`, Original Trace Time = `raw × 36`) & Evictions by Reason and Priority (`Section 5.3`)

*All wait times below are scaled back to original (uncompressed) trace time (`raw_chamber_wait_seconds × 36`, shown in minutes where `1.0m = 60s` simulated = `1.67s` chamber wall clock; raw Prometheus seconds equal `minutes / 0.6`). Sub-`2m` values primarily reflect uncompressed controller/scheduler reconciliation lag amplified by `36x`, and `P99` values near `360m–380m` reflect the `6h` (`360m`) window plus Prometheus histogram bucket interpolation.*

| Run | `ALL` P50 / P90 / P99 / AVG | `herojob` Adm (`P50 / P90 / AVG`) | `high` P50 / P90 / AVG | `med` AVG | `low` AVG | Evict (`uniq`) | By Reason `ICQ / RCL / FS` | By Priority `hero / hi / med / low` |
| :--- | :---: | :---: | :---: | ---: | ---: | ---: | :---: | :---: |
| `cal-base` *(ref)* | 3.0 / 88.4 / 188.6 / 25.0m | 64 (`69.3 / 247.5 / 86.9m`) | 1.7 / 46.1 / 13.8m | 16.2m | 28.5m | 784 (`313`) | `291 / 235 / 258` | `60 / 56 / 205 / 463` |
| `w1-base` | 4.8 / 135.9 / 351.4 / 34.9m | 50 (`122.2 / 277.3 / 119.5m`) | 2.6 / 43.0 / 12.2m | 23.5m | 42.2m | 645 (`321`) | `236 / 137 / 272` | `48 / 34 / 210 / 353` |
| `w1-befifo` | 4.3 / 76.9 / 183.2 / 21.5m | 1 (`0.3 / 0.5 / 0.3m`) | 4.1 / 74.6 / 20.7m | 23.9m | 19.3m | 594 (`374`) | `219 / 213 / 162` | `0 / 35 / 248 / 311` |
| `w1-preempt` | 3.0 / 94.1 / 326.0 / 28.8m | 7 (`44.0 / 158.4 / 77.0m`) | 2.2 / 28.2 / 7.8m | 21.6m | 36.3m | 253 (`187`) | `154 / 55 / 44` | `0 / 0 / 68 / 185` |
| `w1-nocaps` | 1.3 / 23.3 / 94.8 / 8.3m | 8 (`24.0 / 332.8 / 125.5m`) | 1.2 / 10.5 / 4.0m | 7.3m | 8.6m | 242 (`192`) | `49 / 71 / 122` | `3 / 7 / 65 / 167` |
| `w1-weights` | 4.2 / 92.0 / 322.1 / 28.1m | 27 (`63.3 / 159.4 / 67.7m`) | 3.1 / 186.4 / 39.9m | 17.5m | 31.1m | 831 (`371`) | `313 / 174 / 344` | `21 / 95 / 208 / 507` |
| `w2-combo-strict` | 3.5 / 149.1 / 351.0 / 36.5m | 8 (`48.0 / 230.4 / 99.5m`) | 2.5 / 19.3 / 6.6m | 12.9m | 52.1m | 50 (`45`) | `21 / 25 / 4` | `0 / 1 / 19 / 30` |
| `w2-combo-befifo` | 2.9 / 94.9 / 340.1 / 28.1m | 2 (`0.3 / 0.5 / 0.1m`) | 2.9 / 50.4 / 17.8m | 26.8m | 31.3m | 254 (`160`) | `79 / 122 / 53` | `0 / 0 / 97 / 157` |
| `w2-nopreempt-befifo` | 4.4 / 135.7 / 350.9 / 35.4m | 2 (`0.3 / 0.5 / 0.1m`) | 4.9 / 76.8 / 23.9m | 25.4m | 44.7m | 0 (`0`) | `0 / 0 / 0` | `0 / 0 / 0 / 0` |
| `w2-hero-borrow` | 4.1 / 86.0 / 327.3 / 27.0m | 3 (`0.5 / 20.4 / 6.2m`) | 3.2 / 44.2 / 15.8m | 27.7m | 28.8m | 305 (`228`) | `81 / 170 / 54` | `0 / 0 / 128 / 177` |
| `w2-rebal-strict` | 12.7 / 177.9 / 360.8 / 48.8m | 13 (`120.0 / 259.2 / 113.5m`) | 2.3 / 31.5 / 12.8m | 26.7m | 73.2m | 34 (`27`) | `11 / 18 / 5` | `0 / 1 / 10 / 23` |
| `w3-rebal-befifo` | 9.0 / 116.7 / 279.6 / 33.5m | 10 (`123.4 / 178.3 / 113.0m`) | 3.4 / 39.7 / 13.8m | 35.8m | 36.6m | 284 (`206`) | `78 / 144 / 62` | `0 / 12 / 88 / 184` |
| `w3-rebal-classical` | 11.4 / 101.6 / 309.3 / 34.2m | 10 (`48.0 / 192.0 / 100.8m`) | 2.1 / 19.1 / 9.8m | 35.4m | 44.3m | 210 (`157`) | `51 / 159 / 0` | `0 / 8 / 88 / 114` |
| `w3-rebal-icqonly` | 11.8 / 144.9 / 262.1 / 41.9m | 4 (`0.6 / 307.2 / 81.1m`) | 4.5 / 42.1 / 16.9m | 49.3m | 43.8m | 68 (`59`) | `68 / 0 / 0` | `0 / 0 / 25 / 43` |
| `w3-hybrid-qs-rebal` | 15.8 / 171.2 / 359.1 / 49.2m | 8 (`115.2 / 176.6 / 99.1m`) | 4.8 / 45.8 / 15.9m | 35.3m | 70.2m | 94 (`75`) | `19 / 43 / 32` | `0 / 0 / 29 / 65` |
| `w3-rebal-afs` | 9.1 / 127.4 / 332.5 / 36.7m | 5 (`224.0 / 352.0 / 162.5m`) | 2.6 / 24.8 / 12.3m | 28.4m | 50.8m | 449 (`292`) | `108 / 197 / 144` | `0 / 2 / 128 / 319` |
| `w4-rep-base` | 2.9 / 96.9 / 315.1 / 26.8m | 57 (`92.0 / 181.2 / 95.2m`) | 2.4 / 58.3 / 16.1m | 15.6m | 31.7m | 622 (`288`) | `288 / 146 / 188` | `53 / 40 / 185 / 344` |
| `w4-rep-combo-strict` | 3.7 / 141.5 / 334.5 / 34.7m | 7 (`112.0 / 249.6 / 100.4m`) | 2.6 / 23.5 / 8.8m | 12.3m | 48.4m | 64 (`61`) | `28 / 25 / 11` | `0 / 2 / 13 / 49` |
| `w4-rep-rebal-classical` | 11.6 / 130.6 / 303.0 / 36.7m | 9 (`88.0 / 211.2 / 86.6m`) | 4.0 / 40.2 / 15.1m | 45.1m | 33.9m | 199 (`137`) | `42 / 157 / 0` | `0 / 16 / 82 / 101` |
| `w4-rep-nopreempt-befifo` | 4.5 / 149.7 / 359.3 / 36.7m | 2 (`0.3 / 0.5 / 0.5m`) | 4.5 / 46.2 / 18.0m | 25.7m | 47.3m | 0 (`0`) | `0 / 0 / 0` | `0 / 0 / 0 / 0` |
| `w4-befifo-icqonly` | 7.2 / 90.6 / 186.1 / 26.7m | 2 (`0.3 / 0.5 / 0.3m`) | 7.2 / 76.2 / 25.4m | 27.6m | 26.4m | 70 (`63`) | `70 / 0 / 0` | `0 / 0 / 29 / 41` |

---

## 7. Critical Assessment, Regressions, Threats to Validity, & Reproduction Reference

1. **Wait-time goal only partially met (and sensitive to survivorship bias):** Because the trace submits `200%` offered load with no drain tail across the `6h` evaluation window (CLI `--duration 600s` at `36x`), roughly `1,700`–`2,830` workloads remain unadmitted at cutoff. On `ALL` admitted workloads, `w1-nocaps` (`8.3m`), `w1-befifo` (`21.5m`), `w2-hero-borrow` (`27.0m`), and `w2-combo-befifo` (`28.1m`) dropped below baseline (`30.8m` mean), while Options 1, 2, 3, and 4 landed at `33.5m`–`36.0m`. However, Option 1 lowered `high` AVG wait by **`-45%`** (`14.1m -> 7.7m`) and `medium` AVG wait by **`-36%`** (`19.5m -> 12.6m`) while completing **`+43%` more workloads** (`1,820` vs. `1,270` in `6h`). Lowering `ALL` AVG wait *without* either leaving `herojob` queues HoL-blocked or starving large jobs is fundamentally constrained when arrival rate is `2x` service capacity.
2. **Run-to-run variance is non-trivial on churn-prone configurations:**
   - Baseline (`n=2` in-campaign): `46.70%` vs. `53.41%` (`6.71 pp` spread); `n=3` range `46.70%–53.48%` (`6.78 pp`).
   - Option 1 (`n=2`): `73.89%` vs. `75.41%` (`1.52 pp` spread) — tightly reproducible.
   - Option 4 (`n=2`): `76.67%` vs. `79.31%` (`2.64 pp` spread) — tightly reproducible. Note that its `2` `herojob` admissions per run (`wait <= 0.5m`) reflect a cold-start effect matching the first two `herojob` arrivals (`job-0040` at `4.9m`, `32n`; `job-0090` at `9.8m`, `64n`) before cumulative arrivals fill `320` nodes (`10.7m`, `job-0101`); no `herojob` is admitted once the cluster is full.
   - `w2-combo-befifo` / `w2-hero-borrow` (`n=2` unintentional A/A pair under Fair Sharing): `76.16%` vs. `73.15%` (`3.01 pp` spread), `254` vs. `305` evictions (`+20.1%`).
   - Option 2 (`n=2`): `63.08%` vs. `73.61%` (**`10.53 pp` spread**) — sensitive to multi-cube `herojob` timing and `TAS` packing interactions.
   - Consequently, single-run deltas (`n=1`, e.g., `w3-rebal-befifo` `69.67%` vs. `w2-rebal-strict` `71.28%` vs. `w3-rebal-afs` `74.32%`) within `~5–10 pp` should be treated as **inconclusive** without `n >= 3` replicates.
3. **Time compression (`36x`) distortion:** At `36x`, pod lifetimes (`8.3s`–`200s`, mean `24.2s`) are only `3`–`10x` larger than `JobSet`/Pod/KWOK scheduling and completion reconciliation lag (`~2–3s`). This inflates the gap between reserved quota (`5.1`) and physical running pods (`~13 pp` even at `0` evictions) and penalizes configurations with higher pod turnover.
4. **Synthetic trace assumptions & zero-failure environment:** All `320` nodes remained `HEALTHY` and `Ready` throughout; there are no spot/maintenance preemptions, no checkpoint/restore overheads (meaning `Section 5.4` treats any evicted run as `0%` effective credit — pessimistic for checkpointed training, realistic for non-checkpointed jobs), no arrival-rate lull/drain window, and `0` initial in-flight pods at `t0` (cold start).
5. **Untested levers left for follow-up:** `AdmissionFairSharing` with properly scaled original-time flags (`--afs-usage-half-life 36m --afs-sampling-interval 6m`) and without concurrent Preemption-Based Fair Sharing, `Option 2` vs. `Option 3` at `n >= 3` replicates and lower `--speedup` (`12x` or `6x`), `Option 1` combined with a dedicated `herojob`-only `ClusterQueue` (separating `herojob`s from small jobs eliminates HoL blocking without `BestEffortFIFO` backfill starvation, though it changes queue taxonomy), and upstream Kueue scheduler patches for topology-aware multi-cube reservation/packing.
6. **Reproduction:** See [`SETUP.md`](./SETUP.md), [`config/versions.env`](./config/versions.env), [`config/arms/README.md`](./config/arms/README.md), and [`artifacts/README.md`](./artifacts/README.md). *(Raw per-chamber stdout logs were deleted during workspace cleanup after metric extraction and are not committed.)*
