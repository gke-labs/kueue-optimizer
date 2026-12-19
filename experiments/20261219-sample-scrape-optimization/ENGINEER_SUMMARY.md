# Engineer Summary — `20261219-sample-scrape-optimization`

**Status / Verdict:** `Effective with trade-offs`  
**Audience:** Platform Engineers, SREs, and ML Infrastructure Engineers familiar with Kueue (`ClusterQueue`, `LocalQueue`, `Cohort`, `ResourceFlavor`, Preemption, Fair Sharing, and `TAS`)  
**Evaluation Basis:** `20` isolated `--single-pod` **`kueue-optimizer` chambers** (`15m` wall clock at `--speedup 24 --duration 15m --scrape-interval 10s`; `n = 3` replicates on Baseline and Options `1–4` + `5` single-factor / `AdmissionFairSharing` ablations) against current `HEAD` `testscenarios/sample-scrape` (`4,000` workloads, `10,964` pods, `320` TPU v7x nodes across `20 × 16`-node cubes, `200.00%` offered TPU load over `6h`). All reported durations and wait times are scaled `× 24` to original `6h` trace time.

---

## 1. Context: The Kueue Scheduling Path & Baseline Bottlenecks

The synthetic `testscenarios/sample-scrape` cluster configures `320` KWOK nodes (`1,280` `google.com/tpu`) under `1` `ResourceFlavor` (`tpu-v7x-flavor`) with 7-level Topology-Aware Scheduling (`tpu-v7x-topology`: block -> `4x4x4` -> `2x4x4` -> `2x2x4` -> `2x2x2` -> `2x2x1` -> hostname), `1` root cohort (`cohort-root`), `3` child cohorts (`cohort-alpha`, `cohort-beta`, `cohort-gamma`), and `20` `ClusterQueue`s. Four priority classes arrive over `6h`: `low` (`100`, `2,600` WLs, `18.81%` TPU-s), `medium` (`500`, `1,100` WLs, `25.37%`), `high` (`1000`, `264` WLs, `25.26%`), and multi-cube superslice `herojob` (`2000`, `36` WLs spanning `32`–`128` nodes, `30.56%` TPU-s).

Four interacting misconfigurations in `testscenarios/sample-scrape/infra.json` depress baseline uninterrupted TPU goodput to **`55.93%`** (leaving a `19.76 pp` gap below `75.69%` raw reserved TPU utilization):

1. **Lending & borrowing caps (`0`–`50%`):** `cq-alpha-01..07` and `cq-beta-01..07` cap `lendingLimit` at `50%`, `cq-gamma-01..04` at `25%`, and `cq-gamma-05..06` at `0%`; all `14` non-hero CQs cap `borrowingLimit` at `50%`. When `StrictFIFO` stalls a hero queue behind a `32`–`128`-node `herojob`, half of its nominal quota is stranded, and busy queues hit a `150%` borrowing ceiling and self-preempt (`ICQ = 234.0` mean evictions) while TPUs elsewhere sit idle.
2. **`reclaimWithinCohort: Any` + `LessThanInitialShare`:** Any arrival — even a `low` (`100`) workload in an under-utilized queue — can reclaim quota out from under a running `herojob` (`2000`) or `high` (`1000`) borrower. Combined with `fairSharing.preemptionStrategies: [LessThanOrEqualToFinalShare, LessThanInitialShare]`, baseline generates **`987.7` evictions** (`234.0` `ICQ`, `467.7` `Reclaim`, `286.0` `FairSharing`), including **`65.7` `herojob` evictions** and **`59.0` `high` evictions**. `herojob`s admit `67.7` times and get evicted `65.7` times, completing only **`0.3` uninterrupted `herojob`s** across `6h`.
3. **Inverted Fair Sharing weights:** Offered TPU-second demand is `55.04%` (`cohort-alpha`) / `34.25%` (`cohort-beta`) / `10.70%` (`cohort-gamma`), yet baseline weights are `0.5` / `1` / `4` (`8x` inverted), and hero CQs have weight `0.5` vs. `2` on non-hero CQs. Under Fair Sharing, `cohort-alpha` is penalized to `39.71%` of reserved TPUs while `cohort-gamma` holds `22.58%`.
4. **Nominal quota mismatch + `StrictFIFO` HoL blocking:** `cohort-alpha` holds `128` nominal nodes (`40.0%` of capacity) against `55.04%` demand (`176.1` proportional nodes), while `cohort-gamma` holds `80` nodes (`25.0%`) against `10.70%` demand (`34.3` nodes). Only `cq-alpha-01` (`32n`) owns enough nominal quota for even the smallest `32`-node `herojob`, leaving `5` queues stuck at `P50 = 0%` (`cq-alpha-01` averages `3.98%` TPU utilization).

---

## 2. How the Optimization Options Work Under the Hood

```mermaid
flowchart TD
    A["Baseline: caps + Any reclaim + [LToFS, LIS] + inverted weights + StrictFIFO"] --> B["Remove lendingLimit / borrowingLimit caps"]
    A --> C["Tighten preemption: reclaim=LowerPriority + [LToFS]"]
    B --> D["Align weights 5.1/3.2/1 + keep StrictFIFO + baseline quotas"]
    C --> D
    D --> O1["Option 1: Policy-Only StrictFIFO (EFF 81.41%, 28 evictions, 9.0 heroes, 3 P50=0% CQs)"]

    B --> E["Rebalance nominalQuota to demand (176 / 110 / 34n) + BestEffortFIFO"]
    C --> E
    E --> O2["Option 2: Classical Preemption borrow<=500 (EFF 83.38%, Jain 0.943, 0 P50=0%, 432 evictions, 7.3 heroes)"]
    E --> O3["Option 3: Fair Sharing [LToFS] (EFF 81.99%, Jain 0.893, 0 P50=0%, 577 evictions, 3.3 heroes)"]

    B --> F["Disable all preemption (Never/Never/Never) + BestEffortFIFO"]
    F --> O4["Option 4: Zero-Eviction Batch (EFF 87.70%, 3401 WLs, 0 evictions, 1.0 cold-start hero only)"]
```

### Key Kueue Mechanics Verified in Chambers
- **`borrowWithinCohort` is ignored when Preemption-Based Fair Sharing is enabled:** Kueue evaluates `borrowWithinCohort.policy` and `borrowWithinCohort.maxPriorityThreshold` only in Classical Preemption (`Configuration.fairSharing` omitted, as in **Option 2**). In Options 1 and 3, cross-queue borrowing preemption is governed strictly by `fairSharing.preemptionStrategies` (`[LessThanOrEqualToFinalShare]`) and `Cohort`/`ClusterQueue` `fairSharing.weight`.
- **Why Option 1 reduces evictions by `97.2%` (`987.7 -> 28.0`):** Removing caps eliminates artificial `150%` borrowing-ceiling self-preemptions (`ICQ: 234.0 -> 8.7`), changing `reclaimWithinCohort` from `Any` to `LowerPriority` stops `low`/`medium` arrivals from evicting higher-priority borrowers (`Reclaim: 467.7 -> 11.3`), and dropping `LessThanInitialShare` stops marginal fair-share ping-pong (`FairSharing: 286.0 -> 8.0`). Because `StrictFIFO` keeps queued `herojob`s at the head of hero queues rather than packing their nominal quota with short `low` jobs, queues rarely need to preempt to assemble `32`–`128`-node superslices.
- **Why Options 2 and 3 still incur `432`–`577` evictions despite demand-proportional quotas:** Switching to `BestEffortFIFO` eliminates all `P50 = 0%` HoL blocking (`5 -> 0` queues) by packing idle slices with `low`/`medium` backfill. When a `high` or `herojob` workload subsequently arrives under `200%` load, the cluster is `94.5%–94.7%` full and must preempt running `low`/`medium` backfill to reclaim nominal quota (`Reclaim = 320.3` in Option 2; `324.0` in Option 3) or borrow (`ICQ = 111.7` / `142.3`). Option 2 (`Classical Preemption`, `borrowWithinCohort.maxPriorityThreshold: 500`) lets `herojob`s preempt `low`/`medium` borrowers across queues more reliably than Option 3 (`Fair Sharing`), delivering `7.3` vs. `3.3` uninterrupted `herojob`s, but still exhibits `3–11` replicate variance depending on exact TAS cube fragmentation when a `herojob` tries to schedule.
- **Why Option 4 admits exactly `1.0` `herojob` in all `3` replicates:** Cumulative workload demand reaches `320` nodes at `+11.91m` (`job-0121`). Only one `herojob` (`job-0070`, `64` nodes, `+7.04m`) arrives before saturation; the second (`job-0302`, `32` nodes) arrives at `+27.21m`. With `BestEffortFIFO` and `Never` preemption, every freed `1`–`16`-node slice is consumed immediately by smaller jobs, so `35/36` `herojob`s never coalesce enough contiguous nodes.

---

## 3. What Ideas Were Tested That Didn't Work — And Why

All `5` single-factor and `AdmissionFairSharing` ablations are preserved under [`config/arms/`](./config/arms/README.md) (`n = 1` each, `15m` `--single-pod` chambers):

| Ablation Arm | Change Tested vs. Baseline (or Option 3) | Observed Result (`6h` Scale) | Why It Failed / Was Insufficient |
| :--- | :--- | :--- | :--- |
| **`w1-befifo`** | Only change `queueingStrategy` to `BestEffortFIFO` | **`3,145` evictions (`+218%`)**, `750` unique WLs evicted, `0` uninterrupted `herojob`s, `17.72 pp` wasted compute gap (`91.51% - 73.79%`) | Backfilling small jobs into queues while `reclaimWithinCohort: Any`, caps, and `LessThanInitialShare` remain active creates a severe admit-then-evict thrashing loop (`1,507` reclaims, `859` FS, `779` ICQ). |
| **`w1-weights`** | Only set cohort weights `5.1 / 3.2 / 1` and CQ weight `1` | `57.63%` EFF (`+1.70 pp`), `1,174` completions (`-3.8%`), `927` evictions (`FS: 286 -> 417`), `6` CQs at `P50 = 0%`, `0` unint. `herojob`s | Giving `cohort-alpha` higher weight while lending caps still lock capacity simply shifts churn into Fair Sharing preemptions (`417`) without unlocking usable TPUs. |
| **`w1-nocaps`** | Only remove `lendingLimit` and `borrowingLimit` | `75.15%` EFF (`+19.22 pp`), `2,012` completions, **but `81` `high` evictions** (`+37%` vs. baseline), Jain drops to **`0.7136`**, `5` CQs still `P50 = 0%` | Unlocks idle capacity, but keeping `reclaimWithinCohort: Any` and inverted weights exposes borrowing `high` jobs to aggressive cross-cohort reclamation. |
| **`w1-preempt`** | Only tighten preemption (`reclaim: LowerPriority`, `[LToFS]`) | `68.88%` EFF (`+12.95 pp`), `197` evictions (`-80.1%`, `0` `herojob`/`high`), `7` unint. `herojob`s, **but `Q5.1` stuck at `75.58%`, `1,222` completions** | Stops eviction waste, but lending/borrowing caps still prevent idle quota in HoL-blocked queues from serving other queues. |
| **`w2-rebal-afs`** | Option 3 + `AdmissionFairSharing` (`--afs-usage-half-life 36m --afs-sampling-interval 6m` -> wall `90s`/`15s`, zero floor clamping) | `82.95%` EFF (`+0.96 pp` vs. Opt 3 mean `81.99%`, within `81.04–82.96%` range), `1,994` completions (`-4.7%`), `505` evictions, `3` heroes, **`high` AVG `18.3m` (`P90 68.7m`)** vs. Opt 3 `14.8m` (`P90 50.4m`) | Once nominal quotas already match sustained demand and Preemption-Based Fair Sharing is active, `AdmissionFairSharing` adds a decaying-usage penalty that worsens `high` tail latency and lowers completions without improving fairness (`0.8981` vs. `0.8932`) or `herojob` delivery. |

---

## 4. `kueue-optimizer` Chamber Results, Regressions & Failure Modes

### Understanding the `high`-Priority Wait Regression (Survivorship Bias + Churn Trade-Off)
Every optimized option shows a higher admitted `high`-priority average wait than Baseline (`11.2m–23.3m` vs. `6.3m` in Sec 5.2; `10.8m–22.3m` vs. `3.2m` in Sec 5.2b). Both mechanisms behind this delta matter operationally:

1. **Baseline survivorship bias:** Out of `264` arriving `high` workloads, Baseline delivers only **`130.3` uninterrupted** (`5.2b`) while evicting `high` jobs `59.0` times and starving `5` queues at `P50 = 0%`. The `130.3` surviving `high` jobs are skewed toward over-provisioned non-hero queues where `reclaimWithinCohort: Any` evicts lower-priority work on arrival.
2. **Genuine latency cost of higher utilization and lower eviction churn:**
   - **Option 1 (`159.0` uninterrupted `high`, `+22%`, `0` evicted):** `StrictFIFO` holds `high` jobs queued in `cq-alpha-01`, `cq-alpha-03`, and `cq-beta-01` behind `herojob`s (`AVG 11.2m`, `P90 25.6m`).
   - **Option 2 (`221.3` uninterrupted `high`, `+70%`, `10.3` evicted) and Option 3 (`226.0`, `+73%`, `2.7` evicted):** `BestEffortFIFO` unblocks all `20` queues and admits `~91–96` more uninterrupted `high` jobs than Baseline from congested queues, lengthening `P90` wait (`42.3m` / `50.4m`). Note that on uninterrupted exact waits (`5.2b`), Option 2 (`10.8m`) matches Option 1 (`11.0m`).
   - **Option 4 (`179.3` uninterrupted `high`, `+38%`, `0` evicted):** Zero preemption forces `high` arrivals to wait for natural completion of `low`/`medium` jobs (`AVG 23.3m`, `P90 99.9m`).

### Variance & Repeatability (`n = 3`, `15m` `--single-pod`)
- Across all `5` primary arms, `Sec 5.4` Effective Saturation spread is **`0.39–1.92 pp`** (`CV = 0.22%–1.26%`), well below the `3%` CV threshold in [`SPEEDUP.md`](../../SPEEDUP.md).
- However, **Option 2 exhibits non-trivial throughput/hero variance** (`completed: 1,683–2,025`, `SD = 190.4`; `herojob: 3, 8, 11`) even when total TPU saturation is tight (`82.17%–84.01%`). Under `BestEffortFIFO` + `TAS`, whether an early `64`–`128`-node `herojob` finds a contiguous multi-cube window shifts the workload size mix substantially between replicates.

---

## 5. Day-2 Operations & Debugging

- **No custom Kueue flags or patches required:** All options use standard `kueue.x-k8s.io/v1beta2` `ClusterQueue`/`Cohort` fields and `config.kueue.x-k8s.io/v1beta2` `Configuration`.
  - Option 1 & Option 3 controller config: `fairSharing.preemptionStrategies: [LessThanOrEqualToFinalShare]`.
  - Option 2 controller config: omit `fairSharing` (Classical Preemption) and set `borrowWithinCohort: {policy: LowerPriority, maxPriorityThreshold: 500}` on `ClusterQueue`s.
  - Option 4: set `withinClusterQueue`, `reclaimWithinCohort`, and `borrowWithinCohort.policy` to `Never`.
- **Key Prometheus metrics to alert on after rollout:**
  - `increase(kueue_evicted_workloads_total[1h])` broken down by `reason` and `priority_class` (verify `herojob` and `high` evictions stay near `0`).
  - `kueue_preempted_workloads_total` by `reason` (`InClusterQueue`, `InCohortReclamation`, `InCohortFairSharing`) to detect weight/cap regressions.
  - Per-CQ `kueue_cluster_queue_resource_usage / kueue_cluster_queue_nominal_quota` (`P50` dropping to `0%` signals `StrictFIFO` HoL blocking in Option 1).
  - `kueue_admission_wait_time_seconds` (`P50`, `P90`, `P99` by `priority_class`) alongside `kueue_pending_workloads{status="active"}` (watch pending backlog alongside wait time to avoid survivorship bias).
- **Safe rollback:** Revert `02-cohorts.yaml` and `03-clusterqueues.yaml` via `kubectl apply` and restore the prior Kueue manager ConfigMap (`01-kueue-configuration.yaml`) followed by a rolling restart of `kueue-controller-manager`. Reverting policies does not terminate running pods; preemption changes take effect on the next scheduling cycle.
- **Debugging multi-cube `herojob` stalls:** Inspect `kubectl describe workload <wl>` `Status.Conditions` (`QuotaReserved=False` message) to distinguish quota starvation (`insufficient quota`) from TAS fragmentation (`didn't match topology`) or Fair Sharing dominance rejection (`dominant resource share`).
