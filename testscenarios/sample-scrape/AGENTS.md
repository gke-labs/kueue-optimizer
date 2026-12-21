# Agent Guide — `testscenarios/sample-scrape`

## 1. Scenario Purpose & Structure

Synthetic, 100% generic 320-node TPU v7x benchmark trace designed as a realistic starting baseline (`~50%` effective uninterrupted TPU saturation) for **`kueue-optimizer` chamber** tuning experiments.

- **Cluster Topology**: `320` simulated KWOK TPU v7x nodes (`tpu-node-000`..`tpu-node-319`) arranged as `20` `4x4x4` cubes (`16` nodes/cube, `4` TPUs/node = `1,280` TPUs, `71,680` CPU cores, `300.0 TiB` RAM, `35,200` max pods). Cubes are grouped into `3` topology blocks (`block-00`: `8` cubes / `128` nodes, `block-01`: `8` cubes / `128` nodes, `block-02`: `4` cubes / `64` nodes). Every node carries the 7-level GKE TPU v7x topology labels (`gce-topology-block` down to `kubernetes.io/hostname`) and node/partition/slice/ICI health labels (`HEALTHY`).
- **Topology & Flavor**: `Topology/tpu-v7x-topology` (7 levels) referenced by `ResourceFlavor/tpu-v7x-flavor`.
- **Cohort & Queue Hierarchy**:
  - `1` root cohort (`cohort-root`, `fairSharing.weight: 1`, `0` extra unallocated quota).
  - `3` child cohorts (`cohort-alpha`: `7` CQs, `128` nominal nodes / `512` TPUs; `cohort-beta`: `7` CQs, `112` nominal nodes / `448` TPUs; `cohort-gamma`: `6` CQs, `80` nominal nodes / `320` TPUs).
  - `20` `ClusterQueue`s (`cq-alpha-01`..`07`, `cq-beta-01`..`07`, `cq-gamma-01`..`06`), each paired with `1` namespace (`ns-alpha-01`..`ns-gamma-06`) and `LocalQueue/lq-default`. Nominal quotas sum to `320` nodes (`1,280` TPUs = `100%` of cluster capacity).
  - Preemption-Based Fair Sharing is enabled via an explicit `config.kueue.x-k8s.io/v1beta2` `Configuration` object (`preemptionStrategies: [LessThanOrEqualToFinalShare, LessThanInitialShare]`).
- **Priority Tiers (`WorkloadPriorityClass`) & Workload Mix**: `4,000` `JobSet` workloads (`10,964` total pods; `4` TPUs / `220` CPU / `900Gi` RAM per pod) arriving across a `6`-hour (`21,600s`) window (`2026-09-01T00:00:00Z`..`06:00:00Z`). Execution durations span `300s` (`5.0m`) to `7,200s` (`2.00h`; `P50 = 631s`, `AVG = 858s`, `P90 = 1,646s`, `P99 = 3,738s`), increasing on average with priority while overlapping substantially across tiers:
  - `low` (`100`): `2,600` workloads (`4,346` pods), `1`–`8` nodes (avg `1.67`), duration `300s`–`3,404s` (avg `10.0m`), `18.8%` of offered TPU-seconds (`37.61%` of cluster capacity).
  - `medium` (`500`): `1,100` workloads (`3,264` pods), `1`–`16` nodes (avg `2.97`), duration `362s`–`5,181s` (avg `18.3m`), `25.4%` of offered TPU-seconds (`50.74%` of cluster capacity).
  - `high` (`1000`): `264` workloads (`1,690` pods), `1`–`16` nodes (avg `6.40`), duration `611s`–`6,600s` (avg `35.7m`), `25.3%` of offered TPU-seconds (`50.53%` of cluster capacity).
  - `herojob` (`2000`): `36` multi-cube superslicing workloads (`1,664` pods: `24 × 32` nodes / `4x4x8`, `10 × 64` nodes / `4x8x8`, `2 × 128` nodes / `8x8x8`, `podset-slice-size: "16"`, required block + `4x4x4` slice topology), duration `917s`–`7,200s` (avg `43.7m`), `30.6%` of offered TPU-seconds (`61.12%` of cluster capacity).
- **Offered Load**: Exact `55,296,000` TPU-seconds = **`200.00%`** of `1,280 TPUs × 21,600s` (`13,824,000` node-seconds). Demand is intentionally skewed across cohorts: `cohort-alpha` `55.0%` (`55.04%`, `2,160` workloads / `19` `herojob`s), `cohort-beta` `34.3%` (`34.25%`, `1,264` workloads / `15` `herojob`s), `cohort-gamma` `10.7%` (`10.70%`, `576` workloads / `2` `herojob`s).
- **Intentionally Suboptimal Baseline Settings**:
  - `queueingStrategy: StrictFIFO` on all `20` `ClusterQueue`s (large queued `herojob`s cause head-of-line blocking on `cq-alpha-01..03`, `cq-beta-01..02`, and `cq-gamma-01`).
  - `preemption`: `withinClusterQueue: LowerPriority`, `reclaimWithinCohort: Any`, `borrowWithinCohort: {policy: LowerPriority}` (borrowing workloads, including `herojob`s, are frequently reclaimed by lower-priority arrivals in lender queues; note that Kueue ignores `borrowWithinCohort` while Preemption-Based Fair Sharing is enabled, so that field only takes effect if a run switches to Classical Preemption via `--no-fair-sharing`).
  - Inverted Fair Sharing weights: `cohort-alpha: 0.5`, `cohort-beta: 1`, `cohort-gamma: 4`; hero-bearing `ClusterQueue`s use weight `0.5` while non-hero queues use weight `2`.
  - Asymmetric `lendingLimit` / `borrowingLimit` caps: `cohort-gamma` caps lending at `0%` (`cq-gamma-05..06`) or `25%` (`cq-gamma-01..04`); `cohort-alpha` and `cohort-beta` cap lending at `50%`; non-hero queues cap borrowing at `50%` (total lendable quota is `544` TPUs, keeping even `128`-node / `512`-TPU `herojob`s admissible).
  - Mismatched nominal quotas relative to offered load (`cohort-alpha` holds `40.0%` of nominal quota vs. `55.0%` of offered TPU-seconds; `cohort-gamma` holds `25.0%` vs. `10.7%`).

## 2. Isolated Execution Commands & Runtime Budget

```bash
# 0. Build the unified Go CLI binary once (./bin/kueue-optimizer):
make build-cli

# 1. Offline schema, timeline & manifest pre-check (<2s, no cluster required):
./bin/kueue-optimizer testrunner testscenarios/sample-scrape \
  --speedup 36 --duration 600s --dry-run

# 2. 10-minute baseline replay at 36x speedup (6h window -> 600s wall clock):
./bin/kueue-optimizer testrunner testscenarios/sample-scrape \
  --namespace kueue-optimizer-chamber-sample-base \
  --port 16460 \
  --speedup 36 \
  --duration 600s \
  --scrape-interval 10s
```

Always allocate a fresh isolated `--namespace` and `--port` per run (never reuse a chamber across A/B runs with `--skip-chamber-deploy`). Keep concurrent chambers within cluster capacity (`~8` vCPU and `~28–32 GiB` RAM per concurrent chamber; optionally add `--single-pod` on dedicated `>= 8`-vCPU / `>= 28 GiB` nodes for minimal high-speedup jitter — see [`SPEEDUP.md`](../../SPEEDUP.md)).

## 3. Empirical Baseline Metrics (`6h` Original Trace Window; replayed at `--speedup 36`)

Reference values captured across `n = 5` isolated `kueue-optimizer` chambers on this `10,964`-pod trace covering **`6.00h`** of original trace time (`wall ≈ 600.3s` at `--speedup 36 --duration 600s --scrape-interval 10s`; expect modest run-to-run controller timing jitter of a few percentage points):

- **Lifecycle Status (5-run mean, range in parentheses)**:
  - `Workloads Status`: `admitted=67` (`64–71`), `pending=2,726` (`2,703–2,747`), `finished=1,206` (`1,183–1,232`).
  - `KWOK Pods Status`: `running=217` (`213–222`), `pending=2` (`0–6`), `succeeded=3,182` (`3,136–3,237`), `failed=0`.
- **`Section 5.1` (Quota Utilization — `ClusterQueue Quotas (All)`, `google.com/tpu`)**:
  - `AVG`: **`75.65%`** (`74.10%–76.65%`), `P50`: `77.25%`, `P90`: `84.44%`, `P99`: `90.50%`.
  - Visible head-of-line blocking on hero queues (`cq-alpha-01..03`, `cq-beta-01..02`), borrowing-cap clipping at `150%` on heavy non-hero queues, and underused quota in `cohort-gamma`.
- **`Section 5.2` (Wait Time by Priority — original trace time `raw × 36`; includes re-admissions after preemption)**:
  - `herojob`: `AVG 112.8m` (`93.9m–128.7m`, `~59` admissions).
  - `high`: `AVG 6.2m` (`3.9m–7.1m`).
  - `medium`: `AVG 34.4m` (`33.1m–35.8m`).
  - `low`: `AVG 25.5m` (`24.6m–26.3m`).
  - `ALL`: `P50 3.5m` (`2.7m–4.5m`), `P90 104.6m` (`100.7m–110.1m`), `P99 330.1m` (`318.0m–335.8m`), `AVG 29.4m` (`28.5m–30.3m`).
- **`Section 5.3` (Evictions & Reclaims)**:
  - `Total Evictions / Preemptions`: **`836`** (`766–917`; `287` unique workloads evicted once, range `271–305`).
- **`Section 5.4` (Effective Uninterrupted Cluster Saturation)**:
  - `google.com/tpu`: **`EFFECTIVE SAT 55.15%`** (`54.40%–55.71%`; `COMPLETED ONLY 53.32%`, `ACTIVE AT END 1.83%`, `FULL-DUR SAT 57.94%`).
  - The `~20.5 pp` gap between raw allocated quota (`75.65%`) and uninterrupted effective saturation (`55.15%`) combines **both** preemption churn (`~836` evictions) **and** compressed pod-lifecycle overhead (`~6–8 pp` remains under tuned chambers even with low evictions at `--speedup 36`).

## 4. Diagnostic Red Flags

| Symptom | Likely Root Cause to Inspect |
| :--- | :--- |
| `KWOK Pods Status: failed > 0` | Unexpected pod rejection or broken KWOK `Stage` rule; inspect pod events inside the chamber |
| `herojob` `ADMISSIONS == 0` | Tightened `lendingLimit` reduced cohort lendable quota below `32`-node (`128`-TPU) superslice needs, broken TAS topology labels, or `BestEffortFIFO` backfilling starving multi-cube requests |
| `Section 5.1` cohort quota denominator appears smaller than `1,280` | Expected: `cohort-root` and child cohorts carry `0` extra `nominalQuota`, so Kueue's cohort quota gauge reflects aggregate lendable quota (`544` TPUs in baseline) rather than total cluster capacity; use `ClusterQueue Quotas (All)` and `Section 5.4` for cluster-wide percentages |
| `Workflows Submitted` far below `~3,950` at `--speedup 36 --duration 600s` | Host cluster CPU throttling or API server pressure from too many concurrent chambers |
| Startup webhook `connection refused` on `mjobset.kb.io` on the first `JobSet` | Transient startup race right after `jobset-controller-manager` rollout; retry in a fresh chamber namespace |

## 5. Regeneration & Maintenance

All three JSON files are deterministically generated from `internal/scenariogen/samplescrape/` (`SEED = 20261203`) via `./bin/kueue-optimizer gen-scenarios sample-scrape`. After any edit to the generator, regenerate both the JSON bundle and `README.md`, then verify:

```bash
make build-cli
./bin/kueue-optimizer gen-scenarios sample-scrape
./bin/kueue-optimizer gen-scenarios sample-scrape --check   # or: make sample-scrape-check
./bin/kueue-optimizer scenario-readme testscenarios/sample-scrape
./bin/kueue-optimizer scenario-readme --all --check         # or: make scenario-readmes-check
./bin/kueue-optimizer testrunner testscenarios/sample-scrape --speedup 36 --duration 600s --dry-run
```
