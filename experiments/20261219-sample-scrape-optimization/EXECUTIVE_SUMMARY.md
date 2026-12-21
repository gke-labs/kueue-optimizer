# Executive Summary — `20261219-sample-scrape-optimization`

**Status / Verdict:** `Effective with trade-offs`  
**Scenario Type:** Synthetic benchmark (`testscenarios/sample-scrape`: `320` TPU v7x nodes / `1,280` TPUs, `4,000` workloads over `6h` at `200.00%` offered TPU load, intentionally configured with suboptimal baseline Kueue policies)  
**Evaluation Basis:** `20` isolated **`kueue-optimizer` chambers** (`15m` wall clock each at `--speedup 24`, `--single-pod` `1:1` host-node isolation, `--scrape-interval 10s`; `n = 3` replicates per primary arm plus `5` single-factor/AFS ablations). All reported durations, wait times, and completion intervals below are expressed in **original `6h` trace time** (`raw_chamber_time × 24`).

---

## 1. Summary & Key Metric Scorecard

Pure declarative Kueue configuration edits — with zero Kueue Go code changes — raised uninterrupted TPU goodput (Section 5.4 Effective Saturation) on the synthetic `testscenarios/sample-scrape` benchmark from **`55.93%`** to **`81.41%–87.70%`** (`+25.48` to `+31.77 pp`), increased `6h` workload completions by **`+45.9%` to `+178.5%`**, and cut evictions by **`41.6%` to `100%`**.

No single configuration wins every metric. Every option sits on an explicit trade-off curve between eviction churn, large superslice (`herojob`) progress, head-of-line queue blocking, `high`-priority admission latency, and whether tenant nominal quotas must be renegotiated.

| Metric (`n = 3` Mean ± SD, `6h` Original Trace Scale) | Baseline (`sample-scrape`) | Option 1: Policy-Only `StrictFIFO` *(Recommended Default)* | Option 2: Rebalanced Classical `BestEffortFIFO` *(Phase 2)* | Option 3: Rebalanced Fair Sharing `BestEffortFIFO` | Option 4: Zero-Eviction `BestEffortFIFO` |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Nominal Quota Renegotiation Required?** | — | **No** | Yes (`20` CQs) | Yes (`20` CQs) | **No** |
| **Effective TPU Saturation (Sec 5.4, Uninterrupted)** | `55.93% ± 0.57` | **`81.41% ± 0.88`** (`+25.48 pp`) | **`83.38% ± 1.05`** (`+27.45 pp`) | `81.99% ± 0.96` (`+26.06 pp`) | **`87.70% ± 0.20`** (`+31.77 pp`) |
| **Raw Reserved TPU Utilization (Sec 5.1 AVG)** | `75.69%` | `85.92%` | **`94.66%`** | `94.48%` | `92.52%` |
| **Jain's Fairness Index (Per-CQ TPU Share)** | `0.7834` | `0.8049` | **`0.9432`** | `0.8932` | `0.8789` |
| **Queues Stuck at `P50 = 0%` Utilization** | `5` of `20` | `3` of `20` *(regression vs. Opt 2–4)* | **`0` of `20`** | **`0` of `20`** | **`0` of `20`** |
| **Completed Workloads (in `6h`)** | `1,221.0 ± 6.6` | `1,781.7 ± 52.0` (`+45.9%`) | `1,902.3 ± 190.4` (`+55.8%`) | `2,091.3 ± 26.5` (`+71.3%`) | **`3,401.0 ± 222.3`** (`+178.5%`) |
| **Total Evictions (in `6h`)** | `987.7 ± 125.5` | **`28.0 ± 6.2`** (`-97.2%`) | `432.0 ± 54.8` (`-56.3%`) | `577.0 ± 65.5` (`-41.6%`) | **`0.0`** (`-100%`) |
| **`herojob` Evictions / `high` Evictions** | `65.7` / `59.0` | **`0.0` / `0.0`** | `0.0` / `10.3` | `0.0` / `2.7` | **`0.0` / `0.0`** |
| **Uninterrupted `herojob`s (`5.2b` Count of `36`)** | `0.3` (`0–1`) | **`9.0`** (`8–10`) | `7.3` (`3–11`, high variance) | `3.3` (`2–4`) | **`1.0`** *(cold start only)* |
| **Uninterrupted `high` WLs (`5.2b` Count of `264`)** | `130.3` | `159.0` (`+22%`) | `221.3` (`+70%`) | **`226.0`** (`+73%`) | `179.3` (`+38%`) |
| **`high` Admitted AVG Wait (`5.2` Hist / `5.2b` Exact)** | `6.3m` / `3.2m` | `11.2m` / `11.0m` *(longer wait, `0` evictions, `+22%` served)* | `15.4m` / `10.8m` *(longer wait, `+70%` served)* | `14.8m` / `13.6m` *(longer wait, `+73%` served)* | `23.3m` / `22.3m` *(`3.7x` baseline)* |
| **`ALL` Admitted AVG Wait (`5.2` Hist)** | `28.7m` | `43.0m` *(+50%)* | `32.1m` *(+12%)* | `30.5m` *(+6%)* | **`20.0m`** *(-30%)* |
| **Maintenance / Operational Cost** | — | Low (YAML-only, no quota negotiation) | Medium (rebalance `20` CQs + disable Fair Sharing) | Medium (rebalance `20` CQs) | Low (YAML-only, but breaks large-job SLA) |

> [!IMPORTANT]
> **Interpreting the magnitude of these gains:** `testscenarios/sample-scrape` is a **synthetic benchmark** designed specifically to exercise `kueue-optimizer` against compounding misconfigurations (restrictive borrowing/lending caps, inverted cohort weights, and aggressive `reclaimWithinCohort: Any` preemption). A `+25` to `+32 pp` effective saturation jump reflects repairing intentionally broken policies under `200%` load — it should **not** be extrapolated as an expected fleet improvement or dollar savings on an already tuned production cluster.

---

## 2. The Problem in Plain Language

The baseline cluster has `320` TPU nodes (`1,280` TPUs) divided across `20` queues in `3` cohorts (`cohort-alpha`, `cohort-beta`, `cohort-gamma`) facing `200%` offered demand over `6h`. Four configuration mistakes interact to waste nearly `44%` of physical cluster capacity:

1. **Stranded capacity behind lending/borrowing caps:** Most queues cap lending at `0`–`50%` of nominal quota and borrowing at `50%`. When a queue stalls waiting for a large multi-cube `herojob` (`32`–`128` nodes), half or all of its idle TPUs sit unusable by other queues, capping cluster-wide raw utilization at `75.69%`.
2. **Preemption thrashing that destroys completed work:** Because `reclaimWithinCohort: Any` allows even `low`-priority arrivals to evict running `herojob` and `high` borrowers, and Fair Sharing enables `LessThanInitialShare`, the baseline executes **`987.7` evictions in `6h`** (`65.7` on `herojob`s and `59.0` on `high` jobs). Nearly every admitted `herojob` (`67.7` admissions) gets evicted (`65.7` evictions) before finishing, leaving an average of only **`0.3` uninterrupted `herojob`s** across the `6h` window and opening a **`19.76 pp` gap** between reserved TPUs (`75.69%`) and uninterrupted goodput (`55.93%`).
3. **Inverted Fair Sharing weights:** The busiest cohort (`cohort-alpha`, `55.04%` of TPU-second demand) has Fair Sharing weight `0.5`, while the lightest cohort (`cohort-gamma`, `10.70%` of demand) has weight `4` (`8x` higher). As a result, `cohort-alpha` receives only `39.71%` of reserved TPUs while `cohort-gamma` consumes `22.58%`.
4. **Static quota mismatch with `StrictFIFO` head-of-line blocking:** Heavy hero queues (`cq-alpha-01`, `cq-alpha-03`, `cq-beta-01`) lack enough nominal quota for `32`–`128`-node superslices, blocking smaller jobs behind them (`5` queues sit at `P50 = 0%` utilization; `cq-alpha-01` averages `3.98%` utilization).

---

## 3. How the Proposed Options Work

All four options remove the artificial `lendingLimit` and `borrowingLimit` caps and replace `reclaimWithinCohort: Any` with safer policies, differing along two organizational axes: **whether nominal quotas can be renegotiated** and **how strictly large `herojob`s are protected from backfill**:

- **Option 1 (Recommended Default — Policy-Only `StrictFIFO`):** Keeps existing tenant nominal quotas and `StrictFIFO` intact, removes lending/borrowing caps, aligns Fair Sharing cohort weights to demand (`5.1 / 3.2 / 1`), tightens Fair Sharing to `[LessThanOrEqualToFinalShare]`, and restricts reclaim to `LowerPriority`. This removes `97.2%` of evictions (`987.7 -> 28.0`), eliminates `herojob` and `high` evictions completely (`0` / `0`), delivers `9.0` uninterrupted `herojob`s, and lifts effective saturation to `81.41%` without renegotiating a single queue's quota.
- **Option 2 (Phase 2 Fairness Option — Rebalanced Classical `BestEffortFIFO`):** Reallocates nominal quotas across all `20` queues to match demand (`176 / 110 / 34` nodes), switches to `BestEffortFIFO` to eliminate head-of-line blocking (`0` queues at `P50 = 0%`), and switches from Fair Sharing to Classical Preemption with `borrowWithinCohort.maxPriorityThreshold: 500`. This achieves the highest fairness (`0.9432` Jain), aligns cohort TPU shares within `0.6 pp` of demand, and raises uninterrupted `high` admissions `+70%` (`130.3 -> 221.3`), at the cost of `432.0` evictions (`10.3` on `high`) and replicate-to-replicate variance in `herojob` admissions (`3–11`).
- **Option 3 (Rebalanced Fair Sharing `BestEffortFIFO`):** Applies the same rebalanced quotas and `BestEffortFIFO` while keeping Preemption-Based Fair Sharing (`[LessThanOrEqualToFinalShare]`). It achieves `2,091.3` completions and `226.0` uninterrupted `high` jobs with `0` `P50 = 0%` queues, but suffers `577.0` evictions and drops uninterrupted `herojob`s to `3.3`.
- **Option 4 (Zero-Eviction Batch `BestEffortFIFO`):** Removes caps and turns off all preemption (`Never`/`Never`/`Never`) under `BestEffortFIFO` without rebalancing quotas. It maximizes raw goodput (`87.70%`), completions (`3,401.0`), and zero churn (`0` evictions), but permanently starves every `herojob` arriving after the initial `11.9m` cold start (`1` of `36` admitted).

---

## 4. Trade-Offs, Limitations, What Didn't Work, & Rollout Considerations

### Explicit Regressions and Trade-Offs
- **Higher admitted `high`-priority wait times across all four options (`6.3m -> 11.2m–23.3m`):** Baseline's low `6.3m` `high` average wait (`3.2m` exact) is partly a survivorship artifact: baseline leaves `5` queues starved (`P50 = 0%`) and evicts `59.0` `high` workloads, admitting only `130.3` uninterrupted `high` jobs (mostly in over-provisioned queues where aggressive reclaim clears slots immediately). All four options serve **`+22%` to `+73%` more uninterrupted `high` workloads (`159.0–226.0`)** with far fewer (`0–10.3`) `high` evictions, so more `high` jobs from congested queues actually get admitted after waiting for running work to finish rather than being dropped or thrashing. Even after accounting for survivorship, reduced preemption genuinely lengthens admission wait for `high` arrivals when the cluster is `> 85%` full.
- **Option 1's head-of-line blocking and `low` wait regression:** Keeping `StrictFIFO` on unbalanced nominal quotas leaves `3` hero queues (`cq-alpha-01`, `cq-alpha-03`, `cq-beta-01`) at `P50 = 0%` between hero runs, caps `cohort-alpha` at `42.96%` of reserved TPUs (vs. `55.04%` demand), and raises `low` average wait from `24.6m` to `54.6m`.
- **Option 2's eviction churn and `herojob` variance:** Classical Preemption + `BestEffortFIFO` generates `15.4x` more evictions than Option 1 (`432.0` vs. `28.0`, including `10.3` `high` evictions) and varies between `3` and `11` `herojob` admissions across replicates depending on slot fragmentation timing.
- **Option 4's superslice starvation:** Without preemption, `BestEffortFIFO` immediately fills every freed `1`–`16`-node slot, preventing `32`–`128`-node `herojob`s from ever coalescing contiguous capacity after the first `11.9m`.

### What Didn't Work (Ablations Preserved in `config/arms/`)
- **Switching to `BestEffortFIFO` alone (`w1-befifo`):** Tripled evictions to `3,145` (`+218%`), wasted `17.72 pp` of reserved TPUs on evicted work, and delivered `0` uninterrupted `herojob`s. Never enable `BestEffortFIFO` while `reclaimWithinCohort: Any` and `LessThanInitialShare` remain active.
- **Fixing Fair Sharing weights alone (`w1-weights`):** Produced negligible goodput gain (`+1.70 pp`), raised Fair Sharing evictions (`286 -> 417`), reduced completions (`1,174`), and increased `P50 = 0%` queues to `6`.
- **Removing caps alone (`w1-nocaps`) or tightening preemption alone (`w1-preempt`):** Each solves only half the problem — `w1-nocaps` worsened `high` evictions (`81`) and Jain fairness (`0.7136`), while `w1-preempt` left raw utilization capped at `75.58%` and completions unchanged (`1,222`).
- **Adding `AdmissionFairSharing` on top of rebalanced Fair Sharing (`w2-rebal-afs`):** Using properly scaled `36m` half-life / `6m` sampling interval produced an inconclusive `+0.96 pp` saturation delta inside Option 3's replicate spread (`82.95%` vs. `81.04–82.96%`) while reducing completions (`-4.7%`) and lengthening `high` wait (`14.8m -> 18.3m`, `P90 50.4m -> 68.7m`).

### Simulation Limitations & When Not to Use These Options
- **Synthetic trace & idealized execution:** No hardware failures, no straggler slowdowns, no checkpoint/restore cost on preemption (so real-world preemption penalties for Options 2 and 3 would be slightly worse than simulated), and `24x` time compression introduces a `~4.8 pp` lifecycle overhead floor even at `0` evictions.
- **Do not apply Option 4** if large multi-node jobs (`>= 32` nodes) have completion SLOs or `high`-priority jobs require short wait tails.
- **Do not apply Option 1 blindly without verifying `StrictFIFO` HoL tolerance:** If tenants in hero-bearing queues also submit latency-sensitive small `high` jobs into the same queue, split `herojob`s into a dedicated queue or adopt Option 2's rebalanced `BestEffortFIFO` model.

### Recommended Staged Rollout
1. **Shadow / Chamber Validation:** Capture a `6h–24h` production trace from your target cluster via `cluster-scraper` (`--full-anonymization` if needed) and evaluate `Option 1` vs. baseline in `>= 3` isolated `kueue-optimizer` chambers per arm.
2. **Phase 1 Enforce (Policy-Only, Option 1 pattern):** Lift artificial lending/borrowing caps, remove `LessThanInitialShare`, switch `reclaimWithinCohort` from `Any` to `LowerPriority`, and align cohort weights to observed demand. Monitor `kueue_evicted_workloads_total`, per-CQ `P50` utilization, and `high`-priority wait `P90`.
3. **Phase 2 Optional Rebalance (Option 2 pattern):** Only if Phase 1 telemetry confirms unacceptable HoL blocking (`P50 = 0%`) in shared queues, renegotiate nominal quotas to match sustained cohort/queue demand before enabling `BestEffortFIFO`.
