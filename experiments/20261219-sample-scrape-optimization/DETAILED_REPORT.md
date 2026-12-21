# Detailed Technical Report — `20261219-sample-scrape-optimization`

**Status / Verdict:** `Effective with trade-offs`  
**Audience:** Scheduler Engineers, Kueue Maintainers, and Reproducibility Reviewers  
**Repository & Harness Commit:** `b850b76ce341bd1f63e71918c45a1d1c0392e211` (unified Go CLI `./bin/kueue-optimizer testrunner`, in-cluster ephemeral `emptyDir` workspace, `--single-pod` `Deployment/kwok-chamber` over loopback `127.0.0.1`)  
**Evaluation Window & Timescale:** All `20` isolated **`kueue-optimizer` chambers** replayed the full `21,600s` (`6h`) trace in `15m` (`900s`) wall clock (`--single-pod --speedup 24 --duration 15m --scrape-interval 10s`). Every reported time, wait percentile, completion count interval, and controller timer below is expressed in **original `6h` trace time** (`raw_chamber_time × 24`); raw wall-clock figures appear strictly in CLI flags, chamber runtime diagnostics, and compression-overhead accounting.

---

## 1. Problem Statement, Queueing Behavior & Falsifiable Hypotheses

### Workload & Cluster Specification (`testscenarios/sample-scrape` at `HEAD`)
- **Physical cluster:** `320` KWOK nodes (`20` cubes × `16` nodes/cube; `71,680` CPU cores, `307,200 GiB` RAM, `1,280` `google.com/tpu` across `tpu-v7x-topology` 7-level TAS).
- **Offered load:** `4,000` `JobSet` workloads (`10,964` pods), `55,296,000` offered TPU-seconds over `21,600s` (`200.00%` of physical `1,280 × 21,600 = 27,648,000` TPU-s capacity). Execution durations range from `300s` to `7,200s` (`p50 = 631s`, `avg = 857.6s`, `p90 = 1,646s`).
- **Priority distribution:**
  - `herojob` (`value: 2000`): `36` workloads (`30.56%` of offered TPU-s), `32`–`128` nodes each (`2`–`8` cubes).
  - `high` (`value: 1000`): `264` workloads (`25.26%` of offered TPU-s).
  - `medium` (`value: 500`): `1,100` workloads (`25.37%` of offered TPU-s).
  - `low` (`value: 100`): `2,600` workloads (`18.81%` of offered TPU-s).
- **Cohort demand skew vs. baseline nominal quota & Fair Sharing weights:**
  - `cohort-alpha`: `55.04%` offered TPU-s (`176.1` proportional nodes, `19` `herojob`s across `cq-alpha-01..03`) vs. `128` nominal nodes (`40.0%`), cohort weight `0.5`.
  - `cohort-beta`: `34.25%` offered TPU-s (`109.6` proportional nodes, `15` `herojob`s across `cq-beta-01..02`) vs. `112` nominal nodes (`35.0%`), cohort weight `1`.
  - `cohort-gamma`: `10.70%` offered TPU-s (`34.3` proportional nodes, `2` `herojob`s in `cq-gamma-01`) vs. `80` nominal nodes (`25.0%`), cohort weight `4`.
- **Cold-start timeline:** Cumulative requested nodes reach `320` at `+714.6s` (`+11.91m`, `job-0121`). Exactly `1` `herojob` arrives before saturation (`job-0070` in `ns-alpha-01`, `64` nodes, `3,627s` duration, at `+422.4s` / `+7.04m`); the second arrives at `+1,632.6s` (`+27.21m`, `job-0302`, `32` nodes).

### Falsifiable Hypotheses Evaluated
- **H1 (Cap removal vs. preemption tightening):** Removing `lendingLimit`/`borrowingLimit` caps alone unlocks idle capacity (`Q5.1`) but cannot eliminate eviction waste (`Q5.1 - EFF`) while `reclaimWithinCohort: Any` and `LessThanInitialShare` remain active; conversely, tightening preemption alone reduces eviction waste but leaves `Q5.1` bounded by lending caps. Combining both yields super-additive goodput and churn reduction.
- **H2 (Policy-only `StrictFIFO` vs. rebalanced `BestEffortFIFO`):** Policy-only fixes (`Option 1`) can eliminate `> 90%` of evictions and recover `> 20 pp` effective saturation without renegotiating quotas, but will retain `StrictFIFO` head-of-line blocking (`P50 = 0%`) in hero queues whose nominal quota is smaller than `32`–`128`-node `herojob`s. Eliminating all `P50 = 0%` queues requires both demand-proportional quota rebalancing and `BestEffortFIFO` (`Options 2` & `3`), which trades off higher eviction churn (`> 10x` Option 1).
- **H3 (Zero-eviction starvation boundary):** Disabling all preemption under `BestEffortFIFO` (`Option 4`) maximizes uninterrupted batch saturation (`Sec 5.4`) and completions, but prevents any post-cold-start `herojob` (`>= 32` nodes) from entering once cumulative demand reaches `320` nodes at `+11.91m`.
- **H4 (`AdmissionFairSharing` incremental value on rebalanced quotas):** Adding `AdmissionFairSharing` (`w2-rebal-afs`) with properly scaled `36m` half-life and `6m` sampling interval (`90s` / `15s` wall clock at `24x`) on top of already demand-proportional quotas + Preemption-Based Fair Sharing (`Option 3`) will yield at most a modest/inconclusive saturation gain while potentially slowing `high`-priority admission.

---

## 2. Technical Formulation, Accounting Rules & Invariants

### Saturation Decomposition (`Sec 5.1` vs. `Sec 5.4`)
For any isolated chamber over evaluation window $T_{\text{eval}}$ (`~900.3s` wall clock = `~6.00h` trace time):

$$\text{Raw Reserved Util (Sec 5.1)} = \frac{1}{T_{\text{eval}}} \int_0^{T_{\text{eval}}} \frac{\sum_{q} \text{reserved\_tpu}(q, t)}{1280} \, dt$$

$$\text{Effective Saturation (Sec 5.4)} = \frac{\sum_{w \in \text{Completed} \cup \text{ActiveAtEnd},\,\text{uninterrupted}} \text{tpu}(w) \cdot \Delta t_{\text{in-window}}(w)}{1280 \cdot T_{\text{eval}}}$$

The gap $\Delta_{\text{waste+overhead}} = \text{Sec 5.1} - \text{Sec 5.4}$ decomposes into two components:
1. **Unavoidable control-plane & pod lifecycle overhead at `24x`:** Directly measured by **Option 4** (`0` evictions across all `3` replicates): `92.52% - 87.70% = 4.82 pp` (and `FULL-DUR` is `90.71%`, only `1.81 pp` below `Sec 5.1`).
2. **Preemption & eviction waste:** Excess gap above `~4.8 pp`. Baseline's `19.76 pp` gap (`75.69% - 55.93%`) indicates roughly `~15 pp` of physical TPU capacity burned on workloads evicted before completion. Option 1 reduces the total gap to **`4.51 pp`** (`85.92% - 81.41%`, essentially at the zero-eviction lifecycle floor), while Options 2 and 3 carry `11.28 pp` and `12.49 pp` gaps respectively due to `432`–`577` evictions of `low`/`medium` backfill.

### Quota Rebalance Allocation (Options 2 & 3, Summing to `320` Nodes / `1,280` TPUs)
Offered TPU-second share per CQ in `testscenarios/sample-scrape` (`HEAD`) maps proportionally to `320` nodes as follows (ensuring `cq-alpha-01..03` and `cq-beta-01` each own `>= 32` nodes, covering `32/36` `herojob` arrivals inside nominal quota):
- `cohort-alpha` (`55.04%` demand -> `176` nodes / `704` TPUs): `cq-alpha-01=62n`, `02=42n`, `03=32n`, `04=14n`, `05=13n`, `06=7n`, `07=6n`.
- `cohort-beta` (`34.25%` demand -> `110` nodes / `440` TPUs): `cq-beta-01=50n`, `02=22n`, `03=13n`, `04=9n`, `05=9n`, `06=5n`, `07=2n`.
- `cohort-gamma` (`10.70%` demand -> `34` nodes / `136` TPUs): `cq-gamma-01=11n`, `02=11n`, `03=4n`, `04=3n`, `05=3n`, `06=2n`.

### Cohort Fair Sharing Weights (Options 1 & 4)
Unbalanced options retain baseline nominal quotas (`128n / 112n / 80n`) and scale cohort weights to offered TPU-second demand normalized to `cohort-gamma = 1`: `55.04 / 10.70 = 5.14 -> 5.1` (`cohort-alpha`), `34.25 / 10.70 = 3.20 -> 3.2` (`cohort-beta`), and `1` (`cohort-gamma`), with all `20` `ClusterQueue`s normalized to weight `1`.

---

## 3. Configuration Architecture & Patch Inventory

Zero lines of upstream Kueue Go code or `kueue-optimizer` Go/manifest code were modified (`kueue-optimizer.patch` is omitted per `my-experiments/AGENTS.md`):
- **Baseline reference manifests:** [`config/01-kueue-configuration.yaml`](./config/01-kueue-configuration.yaml), [`config/02-topology-flavor-priorities.yaml`](./config/02-topology-flavor-priorities.yaml), [`config/03-baseline-cohorts.yaml`](./config/03-baseline-cohorts.yaml), [`config/04-baseline-clusterqueues.yaml`](./config/04-baseline-clusterqueues.yaml) (verified `0` semantic diffs against `testscenarios/sample-scrape/infra.json` ignoring `metadata.uid`).
- **Deployable option bundles (`artifacts/`):** Four self-contained directories (`option-1-policy-only-strict-fifo/`, `option-2-rebalanced-classical-befifo/`, `option-3-rebalanced-fair-sharing-befifo/`, `option-4-zero-eviction-befifo/`), each containing `01-kueue-configuration.yaml`, `02-cohorts.yaml`, `03-clusterqueues.yaml`, `config-diff-vs-default.md`, and a metadata-only `kueue.patch` verified with `git apply --check --allow-empty`.
- **Ablation overlays (`config/arms/`):** Five minimal overlay directories (`w1-nocaps/`, `w1-preempt/`, `w1-befifo/`, `w1-weights/`, `w2-rebal-afs/`) merged via `./bin/kueue-optimizer apply-option`.

---

## 4. Iteration History & Ablation Progression

Two waves of `10` parallel isolated `--single-pod` chambers were executed (`20` chambers total):
- **Wave 1 (`10` chambers):** Replicates `1` and `2` for Baseline and Options `1–4` (`base-r1/r2`, `opt1-r1/r2`, `opt2-r1/r2`, `opt3-r1/r2`, `opt4-r1/r2`). All `10/10` landed on `10` distinct `e2-standard-8` nodes and passed in `17m11s` wall clock with `0` warnings.
- **Wave 2 (`10` chambers):** Replicate `3` for Baseline and Options `1–4` (`base-r3`, `opt1-r3`, `opt2-r3`, `opt3-r3`, `opt4-r3`) plus all `5` ablations (`w1-nocaps`, `w1-preempt`, `w1-befifo`, `w1-weights`, `w2-rebal-afs`). One initial launch (`opt4-r3`) hit a host-cluster NodePort allocation race on `30579` against another concurrent chamber on the shared host cluster, cleaned up cleanly, and succeeded on immediate relaunch with explicit disjoint `--registry-port 30601`. All `20/20` runs finished with `0` warnings, `0` failed pods, and `0` leftover chamber namespaces.

### Single-Factor Attribution (Confirming H1)
- `w1-nocaps` (`+19.22 pp` EFF to `75.15%`, `Q5.1: 75.69% -> 88.76%`) accounts for the majority of the raw utilization gain, cutting `ICQ` evictions `234.0 -> 53`, while leaving `242` reclaims, `157` FS evictions, and `81` `high` evictions.
- `w1-preempt` (`+12.95 pp` EFF to `68.88%`, `EV: 987.7 -> 197`, `0` `herojob`/`high` evictions) eliminates high-priority churn and collapses the `5.1 - 5.4` gap from `19.76 pp` to `6.70 pp`, while `Q5.1` stays capped at `75.58%`.
- Combining both plus demand-aligned weights (`Option 1`) achieves **`81.41%` EFF** (`+25.48 pp`), **`28.0` evictions (`-97.2%`)**, and a `4.51 pp` gap — confirming H1.

---

## 5. Catalog of Failed / Negative / Inconclusive Arms & Root Causes

1. **`w1-befifo` (Negative — Churn Explosion):** `EV = 3,145` (`+218%` vs. baseline `987.7`: `779` `ICQ`, `1,507` `Reclaim`, `859` `FairSharing`; `750` unique WLs evicted), `0` uninterrupted `herojob`s (`1` admitted, `1` evicted). **Root cause:** `BestEffortFIFO` packs idle capacity in hero queues with small `low`/`medium` jobs while baseline `lendingLimit`/`borrowingLimit` caps, `reclaimWithinCohort: Any`, and `LessThanInitialShare` remain armed, causing immediate reclamation/borrowing thrashing (`17.72 pp` gap between `91.51%` raw util and `73.79%` effective sat).
2. **`w1-weights` (Negative — Standalone Weight Fix Backfires):** `EFF = 57.63%` (`+1.70 pp`, within modest/noise band), `COMP = 1,174` (`-3.8%`), `EV = 927` (`FairSharing` preemptions jump from `286.0` baseline mean to **`417`**, `63` `herojob` evictions, `67` `high` evictions), `6` CQs at `P50 = 0%` (adding `cq-gamma-01`), `0` uninterrupted `herojob`s. **Root cause:** Increasing `cohort-alpha` weight (`0.5 -> 5.1`) without lifting lending caps or removing `LessThanInitialShare` simply increases Fair Sharing preemption aggressiveness while leaving capacity locked.
3. **`w2-rebal-afs` (Inconclusive / Mixed — Unjustified Complexity):** `EFF = 82.95%` (`+0.96 pp` vs. Option 3 `n = 3` mean `81.99%`, inside Option 3's `81.04%–82.96%` replicate range), `Q5.1 = 95.02%`, `Jain = 0.8981` (vs. `0.8932`), `COMP = 1,994` (`-4.7%` vs. `2,091.3`), `EV = 505` (matching `opt3-r3`'s `506`), `herojob = 3` (vs. `3.3`), and slower waits (`high` AVG `18.3m` / `P90 68.7m` vs. Option 3 `14.8m` / `50.4m`; `med` AVG `31.0m` vs. `25.5m`). **Root cause:** Properly scaled `AdmissionFairSharing` (`usageHalfLifeTime=36m`, `usageSamplingInterval=6m` -> wall `90s`/`15s`, zero floor clamping) penalizes heavy queues' recent admission usage, delaying `high` arrivals in high-demand queues without improving saturation, fairness, or `herojob` admission over already-rebalanced Option 3. Confirming H4.

---

## 6. Complete Quantitative Dataset Across All 20 Isolated `kueue-optimizer` Chambers

### Table 6.1 — All 20 Individual Chamber Runs (Utilization, Throughput, Evictions & `herojob` Delivery)

| Run ID | Sec 5.4 EFF% | Comp% | Act% | Full-Dur% | Sec 5.1 Q% | Q P50% | Jain (TPU) | `P50=0%` CQs | Completed WLs (6h) | Active End | Unadmitted | Total Evict | Unique Evict | `ICQ` | `Reclaim` | `FairShare` | `herojob` Ev | `high` Ev | `herojob` Adm (`5.2` / `5.2b`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `base-r1` | `55.39%` | `53.30%` | `2.09%` | `58.33%` | `75.09%` | `76.88%` | `0.7734` | `5` | `1,214` | `66` | `2,634` | `984` | `290` | `248` | `416` | `320` | `69` | `59` | `71` / `0` |
| `base-r2` | `56.52%` | `54.42%` | `2.10%` | `59.36%` | `75.87%` | `77.81%` | `0.7822` | `5` | `1,227` | `62` | `2,632` | `1,115` | `288` | `233` | `582` | `300` | `71` | `54` | `73` / `1` |
| `base-r3` | `55.87%` | `53.70%` | `2.17%` | `58.46%` | `76.10%` | `78.12%` | `0.7946` | `5` | `1,222` | `61` | `2,651` | `864` | `275` | `221` | `405` | `238` | `57` | `64` | `59` / `0` |
| `w1-nocaps` | `75.15%` | `70.89%` | `4.26%` | `80.43%` | `88.76%` | `93.12%` | `0.7136` | `5` | `2,012` | `45` | `1,929` | `452` | `196` | `53` | `242` | `157` | `5` | `81` | `11` / `4` |
| `w1-preempt` | `68.88%` | `66.77%` | `2.11%` | `71.20%` | `75.58%` | `75.62%` | `0.7970` | `5` | `1,222` | `76` | `2,670` | `197` | `146` | `113` | `63` | `21` | `0` | `0` | `7` / `7` |
| `w1-befifo` | `73.79%` | `70.79%` | `3.00%` | `78.01%` | `91.51%` | `93.44%` | `0.9292` | `0` | `1,761` | `83` | `2,030` | `3,145` | `750` | `779` | `1,507` | `859` | `1` | `52` | `1` / `0` |
| `w1-weights` | `57.63%` | `55.53%` | `2.10%` | `59.58%` | `75.75%` | `76.25%` | `0.7658` | `6` | `1,174` | `71` | `2,652` | `927` | `339` | `239` | `271` | `417` | `63` | `67` | `66` / `0` |
| `opt1-r1` | `82.13%` | `78.73%` | `3.40%` | `84.38%` | `86.56%` | `89.38%` | `0.8031` | `3` | `1,822` | `64` | `2,110` | `21` | `18` | `9` | `6` | `6` | `0` | `0` | `9` / `9` |
| `opt1-r2` | `81.66%` | `78.45%` | `3.21%` | `85.70%` | `86.22%` | `89.06%` | `0.8021` | `3` | `1,800` | `79` | `2,116` | `30` | `27` | `8` | `12` | `10` | `0` | `0` | `10` / `10` |
| `opt1-r3` | `80.43%` | `77.13%` | `3.30%` | `82.98%` | `84.97%` | `89.69%` | `0.8094` | `3` | `1,723` | `78` | `2,194` | `33` | `30` | `9` | `16` | `8` | `0` | `0` | `8` / `8` |
| `opt2-r1` | `83.96%` | `78.84%` | `5.12%` | `88.78%` | `94.10%` | `96.56%` | `0.9412` | `0` | `1,683` | `66` | `2,191` | `370` | `222` | `110` | `260` | `0` | `0` | `11` | `11` / `11` |
| `opt2-r2` | `82.17%` | `77.09%` | `5.09%` | `86.62%` | `93.88%` | `96.56%` | `0.9448` | `0` | `1,999` | `63` | `1,884` | `474` | `266` | `112` | `362` | `0` | `0` | `11` | `3` / `3` |
| `opt2-r3` | `84.01%` | `78.53%` | `5.48%` | `88.35%` | `95.99%` | `97.81%` | `0.9434` | `0` | `2,025` | `75` | `1,846` | `452` | `269` | `113` | `339` | `0` | `0` | `9` | `8` / `8` |
| `opt3-r1` | `81.97%` | `78.64%` | `3.33%` | `87.59%` | `94.33%` | `96.56%` | `0.8985` | `0` | `2,070` | `90` | `1,789` | `590` | `307` | `165` | `311` | `114` | `0` | `1` | `2` / `2` |
| `opt3-r2` | `81.04%` | `78.32%` | `2.71%` | `85.87%` | `93.84%` | `96.88%` | `0.8808` | `0` | `2,083` | `88` | `1,766` | `635` | `341` | `144` | `371` | `120` | `0` | `4` | `4` / `4` |
| `opt3-r3` | `82.96%` | `79.98%` | `2.98%` | `88.18%` | `95.26%` | `96.88%` | `0.9001` | `0` | `2,121` | `92` | `1,738` | `506` | `283` | `118` | `290` | `98` | `0` | `3` | `4` / `4` |
| `w2-rebal-afs` | `82.95%` | `79.15%` | `3.80%` | `86.35%` | `95.02%` | `97.19%` | `0.8981` | `0` | `1,994` | `72` | `1,881` | `505` | `286` | `151` | `272` | `82` | `0` | `3` | `3` / `3` |
| `opt4-r1` | `87.49%` | `84.46%` | `3.04%` | `90.93%` | `93.07%` | `95.31%` | `0.8576` | `0` | `3,605` | `114` | `280` | `0` | `0` | `0` | `0` | `0` | `0` | `0` | `1` / `1` |
| `opt4-r2` | `87.88%` | `84.37%` | `3.52%` | `90.99%` | `92.50%` | `96.41%` | `0.8796` | `0` | `3,434` | `123` | `442` | `0` | `0` | `0` | `0` | `0` | `0` | `0` | `1` / `1` |
| `opt4-r3` | `87.72%` | `84.19%` | `3.53%` | `90.22%` | `91.98%` | `95.47%` | `0.8996` | `0` | `3,164` | `116` | `719` | `0` | `0` | `0` | `0` | `0` | `0` | `0` | `1` / `1` |

### Table 6.2 — Wait Times (`Sec 5.2` Histogram & `Sec 5.2b` Exact Uninterrupted, Scaled `× 24` to `6h` Original Trace Time)

| Run ID | `5.2 ALL` AVG | `5.2 high` AVG | `5.2 high` P90 | `5.2 med` AVG | `5.2 low` AVG | `5.2 high` `n` | `5.2b ALL` AVG | `5.2b high` AVG | `5.2b high` `n` | Max Unadmitted Wait |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `base-r1` | `28.9m` | `6.5m` | `15.0m` | `32.6m` | `23.7m` | `201` | `31.6m` | `2.4m` | `132` | `350.3m` |
| `base-r2` | `28.9m` | `6.3m` | `20.2m` | `33.2m` | `24.0m` | `198` | `33.7m` | `4.2m` | `130` | `350.4m` |
| `base-r3` | `28.3m` | `6.1m` | `18.0m` | `32.3m` | `26.1m` | `206` | `34.0m` | `3.0m` | `129` | `350.3m` |
| `w1-nocaps` | `17.1m` | `8.8m` | `27.7m` | `15.0m` | `18.5m` | `234` | `14.2m` | `1.2m` | `138` | `346.3m` |
| `w1-preempt` | `36.7m` | `10.9m` | `30.5m` | `45.9m` | `34.1m` | `153` | `39.0m` | `10.7m` | `153` | `350.8m` |
| `w1-befifo` | `33.3m` | `13.1m` | `38.4m` | `23.2m` | `40.9m` | `282` | `19.0m` | `9.3m` | `210` | `347.4m` |
| `w1-weights` | `26.5m` | `6.7m` | `13.7m` | `31.4m` | `24.7m` | `207` | `31.2m` | `2.8m` | `127` | `350.4m` |
| `opt1-r1` | `41.7m` | `11.7m` | `27.2m` | `27.5m` | `52.5m` | `159` | `41.3m` | `11.5m` | `159` | `346.3m` |
| `opt1-r2` | `43.2m` | `9.9m` | `22.5m` | `27.2m` | `55.3m` | `159` | `43.3m` | `9.7m` | `159` | `345.9m` |
| `opt1-r3` | `43.9m` | `12.0m` | `27.2m` | `29.0m` | `56.2m` | `159` | `43.1m` | `11.8m` | `159` | `345.9m` |
| `opt2-r1` | `33.7m` | `18.4m` | `53.6m` | `29.5m` | `41.4m` | `242` | `28.8m` | `11.3m` | `225` | `345.6m` |
| `opt2-r2` | `30.7m` | `11.7m` | `30.1m` | `18.1m` | `47.1m` | `240` | `23.7m` | `8.2m` | `222` | `345.2m` |
| `opt2-r3` | `32.0m` | `16.1m` | `43.2m` | `19.9m` | `46.0m` | `231` | `24.7m` | `13.1m` | `217` | `345.3m` |
| `opt3-r1` | `28.6m` | `16.1m` | `55.8m` | `23.5m` | `35.0m` | `233` | `24.6m` | `15.7m` | `231` | `346.2m` |
| `opt3-r2` | `31.9m` | `14.4m` | `49.5m` | `26.3m` | `38.7m` | `229` | `27.0m` | `12.3m` | `222` | `346.4m` |
| `opt3-r3` | `30.9m` | `13.7m` | `46.0m` | `26.9m` | `36.3m` | `230` | `27.4m` | `12.7m` | `225` | `346.2m` |
| `w2-rebal-afs` | `32.3m` | `18.3m` | `68.7m` | `31.0m` | `35.8m` | `236` | `26.2m` | `17.8m` | `229` | `346.6m` |
| `opt4-r1` | `15.4m` | `24.6m` | `107.2m` | `8.8m` | `17.4m` | `176` | `15.1m` | `24.4m` | `176` | `346.5m` |
| `opt4-r2` | `22.5m` | `21.7m` | `82.4m` | `13.5m` | `26.4m` | `177` | `21.6m` | `21.4m` | `177` | `346.4m` |
| `opt4-r3` | `22.0m` | `23.5m` | `110.1m` | `17.9m` | `23.9m` | `188` | `21.4m` | `21.2m` | `185` | `346.3m` |

### Table 6.3 — Primary Arm `n = 3` Replicate Aggregates & Cohort Share Alignment

| Arm (`n = 3`) | EFF% Mean ± SD (Range, Spread, CV) | `5.1 - 5.4` Gap | Cohort TPU Share (`alpha` / `beta` / `gamma`; Target `55.04% / 34.25% / 10.70%`) | `P50 = 0%` CQs (Identical Across All `3` Replicates) |
| :--- | :---: | :---: | :---: | :--- |
| **Baseline** | `55.93% ± 0.57` (`55.39–56.52%`, `1.13 pp`, `1.01%`) | `19.76 pp` | `39.71% / 37.71% / 22.58%` (`967.7 / 1,280`) | `5`: `cq-alpha-01`, `cq-alpha-03`, `cq-beta-01`, `cq-beta-07`, `cq-gamma-05` |
| **Option 1** | `81.41% ± 0.88` (`80.43–82.13%`, `1.70 pp`, `1.08%`) | `4.51 pp` | `42.96% / 34.48% / 22.56%` (`1,101.3 / 1,280`) | `3`: `cq-alpha-01`, `cq-alpha-03`, `cq-beta-01` |
| **Option 2** | `83.38% ± 1.05` (`82.17–84.01%`, `1.84 pp`, `1.26%`) | `11.28 pp` | `55.30% / 33.64% / 11.06%` (`1,212.5 / 1,280`) | `0`: *(none)* |
| **Option 3** | `81.99% ± 0.96` (`81.04–82.96%`, `1.92 pp`, `1.17%`) | `12.49 pp` | `54.45% / 33.76% / 11.78%` (`1,211.7 / 1,280`) | `0`: *(none)* |
| **Option 4** | `87.70% ± 0.20` (`87.49–87.88%`, `0.39 pp`, `0.22%`) | `4.82 pp` | `49.35% / 32.95% / 17.70%` (`1,183.7 / 1,280`) | `0`: *(none)* |

### Table 6.4 — Chamber Runtime Health Diagnostics (All 20 Runs)
- **Warnings / failed pods / leftover namespaces:** `0` warnings across all `20` JSON reports, `0` failed pods, `0` leftover namespaces.
- **Wall-clock eval window accuracy:** `900.25s` to `900.92s` against `900.0s` target (`<= 0.11%` overrun).
- **Status poll cadence:** Exact `3.00s` mean across all `20` chambers (`--status-interval 3s`).
- **Loopback API-server write latency (`--single-pod`):** `P50 = 3.9–6.1 ms`, `P99 = 24.9–70.5 ms` across all `20` runs (highest `P99` on high-churn `w1-weights` `70.5 ms` and `base-r1` `69.0 ms`; lowest on zero-eviction `opt4-r1/r2` `24.9 ms`).
- **Go GC STW pause during replay:** `0.35–1.28 ms` across all `20` runs.

---

## 7. Critical Assessment, Regressions, Threats to Validity & Reproduction

1. **Synthetic, intentionally suboptimal baseline:** The `+25.5` to `+31.8 pp` saturation improvements stem directly from repairing deliberate baseline misconfigurations in `testscenarios/sample-scrape` (`0`–`50%` caps, `reclaimWithinCohort: Any`, `[LessThanOrEqualToFinalShare, LessThanInitialShare]`, and `8x` inverted cohort weights) under `200%` sustained load. Well-configured production clusters will not experience gains of this magnitude; evaluate against a live `cluster-scraper` trace before drawing production conclusions.
2. **`24x` time-compression bias:** Even with `0` evictions (`Option 4`), compressed pod creation/scheduling/completion consumes `4.82 pp` between raw reserved TPUs (`92.52%`) and effective saturation (`87.70%`), and `1`–`2s` of raw controller latency amplifies to `24`–`48s` on the `6h` scale. While markedly cleaner than `36x` (`~13 pp` overhead floor), `24x` still penalizes short workloads slightly more than `1x` real time.
3. **Zero checkpoint/restore penalty:** KWOK pods incur zero checkpoint write/restore cost on preemption. On real training clusters, evicting a job after `15`–`45` minutes of training loses work since the last checkpoint plus multi-minute restart overhead, which increases the real-world advantage of low-churn **Option 1 (`28` evictions)** over higher-churn **Options 2 (`432`)** and **3 (`577`)**.
4. **Survivorship bias under `200%` load:** Between `280` (`opt4-r1`) and `2,670` (`w1-preempt`) workloads remain unadmitted at `t = 6h`. Comparing `Sec 5.2` admitted wait averages without inspecting `Sec 5.2b` uninterrupted counts (`high: 130.3` baseline vs. `159.0–226.0` options) and `P50 = 0%` starved queues misattributes Baseline's low `6.3m` `high` average wait to superior scheduling rather than queue starvation and aggressive eviction.
5. **Sample size on single-factor ablations (`n = 1`):** Primary arms have `n = 3` replicates (`CV <= 1.26%`), whereas the `5` exploratory ablations (`w1-*`, `w2-rebal-afs`) ran `n = 1`. Large effects (`w1-nocaps +19.22 pp`, `w1-preempt -80.1%` evictions, `w1-befifo +218%` evictions) are well above replicate noise (`~1–2 pp`), whereas small deltas (`w1-weights +1.70 pp`, `w2-rebal-afs +0.96 pp`) are explicitly treated as inconclusive.
6. **Reproducibility:** Follow [`SETUP.md`](./SETUP.md) with [`config/versions.env`](./config/versions.env) (`KUEUE_OPTIMIZER_COMMIT_SHA=b850b76ce341bd1f63e71918c45a1d1c0392e211`, pinned `@sha256` digests, `--single-pod --speedup 24 --duration 15m --scrape-interval 10s`).
