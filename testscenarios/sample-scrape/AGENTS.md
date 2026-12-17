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
- **Priority Tiers (`WorkloadPriorityClass`) & Workload Mix**: `4,000` `JobSet` workloads (`10,485` total pods; `4` TPUs / `220` CPU / `900Gi` RAM per pod) arriving across a `6`-hour (`21,600s`) window (`2026-09-01T00:00:00Z`..`06:00:00Z`). Execution durations span `300s` (`5` min) to `7,200s` (`2` hours), increasing on average with priority while overlapping substantially across tiers:
  - `low` (`100`): `2,600` workloads, `1`–`8` nodes (avg `1.64`), duration `300s`–`3,600s` (avg `10.3m`), `19.0%` of offered TPU-seconds.
  - `medium` (`500`): `1,100` workloads, `1`–`16` nodes (avg `2.83`), duration `371s`–`5,282s` (avg `18.8m`), `25.0%` of offered TPU-seconds.
  - `high` (`1000`): `264` workloads, `1`–`16` nodes (avg `5.47`), duration `618s`–`6,600s` (avg `33.8m`), `21.4%` of offered TPU-seconds.
  - `herojob` (`2000`): `36` multi-cube superslicing workloads (`24 × 32` nodes / `4x4x8`, `10 × 64` nodes / `4x8x8`, `2 × 128` nodes / `8x8x8`, `podset-slice-size: "16"`, required block + `4x4x4` slice topology), duration `927s`–`7,200s` (avg `47.5m`), `34.6%` of offered TPU-seconds.
- **Offered Load**: Exact `55,296,000` TPU-seconds = **`200.00%`** of `1,280 TPUs × 21,600s` (`13,824,000` node-seconds). Demand is intentionally skewed across cohorts: `cohort-alpha` `63.8%`, `cohort-beta` `25.4%`, `cohort-gamma` `10.9%`.
- **Intentionally Suboptimal Baseline Settings**:
  - `queueingStrategy: StrictFIFO` on all `20` `ClusterQueue`s (large queued `herojob`s cause head-of-line blocking on `cq-alpha-01..03`, `cq-beta-01..02`, and `cq-gamma-01`).
  - `preemption`: `withinClusterQueue: LowerPriority`, `reclaimWithinCohort: Any`, `borrowWithinCohort: {policy: LowerPriority}` (borrowing workloads, including `herojob`s, are frequently reclaimed by lower-priority arrivals in lender queues; note that Kueue ignores `borrowWithinCohort` while Preemption-Based Fair Sharing is enabled, so that field only takes effect if a run switches to Classical Preemption via `--no-fair-sharing`).
  - Inverted Fair Sharing weights: `cohort-alpha: 0.5`, `cohort-beta: 1`, `cohort-gamma: 4`; hero-bearing `ClusterQueue`s use weight `0.5` while non-hero queues use weight `2`.
  - Asymmetric `lendingLimit` / `borrowingLimit` caps: `cohort-gamma` caps lending at `0%` (`cq-gamma-05..06`) or `25%` (`cq-gamma-01..04`); `cohort-alpha` and `cohort-beta` cap lending at `50%`; non-hero queues cap borrowing at `50%` (total lendable quota is `544` TPUs, keeping even `128`-node / `512`-TPU `herojob`s admissible).
  - Mismatched nominal quotas relative to offered load (`cohort-alpha` holds `40.0%` of nominal quota vs. `63.8%` of offered TPU-seconds; `cohort-gamma` holds `25.0%` vs. `10.9%`).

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

Always allocate a fresh isolated `--namespace` and `--port` per run (never reuse a chamber across A/B runs with `--skip-chamber-deploy`). Keep concurrent chambers within cluster capacity (`<= 8` globally; `~8` vCPU and `~12 GiB` RAM per chamber).

## 3. Empirical Baseline Metrics (`6h` Original Trace Window; replayed at `--speedup 36`)

Reference values captured in a single isolated `kueue-optimizer` chamber covering **`6.14h`** of original trace time (`wall=614.2s` at `--speedup 36 --duration 600s --scrape-interval 10s`, `3,992/4,000` workloads / `10,468` pods submitted before `duration_reached`; expect modest run-to-run controller timing jitter of a few percentage points):

- **Lifecycle Status**:
  - `Workloads Status`: `admitted=67, pending=2536, finished=1389`.
  - `KWOK Pods Status`: `running=212, pending=6, succeeded=3354, failed=0`.
- **`Section 5.1` (Quota Utilization — `ClusterQueue Quotas (All)`, `google.com/tpu`)**:
  - `AVG`: **`76.82%`** (`983.29 / 1,280` TPUs), `P50`: `77.50%`, `P90`: `88.12%`, `P99`: `91.56%`.
  - Visible head-of-line blocking on hero queues (e.g., `cq-alpha-01` `AVG 10.74%`, `cq-beta-02` `AVG 18.17%`, `cq-alpha-03` `AVG 34.47%`), borrowing-cap clipping at `150%` on heavy non-hero queues, and underused quota in `cohort-gamma` (`cq-gamma-04..06` `AVG 25.98%–40.94%`).
- **`Section 5.2` (Wait Time by Priority — original trace time `raw × 36`, with raw chamber seconds in parentheses; includes re-admissions after preemption)**:
  - `herojob`: `P50 69.3m` (`115.56s`), `P90 247.5m` (`412.44s`), `P99 370.3m` (`617.24s`), `AVG 86.9m` (`144.78s`) (`ADMISSIONS=64`).
  - `high`: `P50 1.7m` (`2.81s`), `P90 46.1m` (`76.87s`), `P99 155.9m` (`259.84s`), `AVG 13.8m` (`23.03s`) (`ADMISSIONS=188`).
  - `medium`: `P50 2.1m` (`3.51s`), `P90 45.2m` (`75.36s`), `P99 172.9m` (`288.09s`), `AVG 16.2m` (`26.96s`) (`ADMISSIONS=718`).
  - `low`: `P50 4.6m` (`7.67s`), `P90 102.8m` (`171.41s`), `P99 187.8m` (`312.96s`), `AVG 28.5m` (`47.43s`) (`ADMISSIONS=1,268`).
  - `ALL`: `P50 3.0m` (`4.94s`), `P90 88.4m` (`147.25s`), `P99 188.6m` (`314.27s`), `AVG 25.0m` (`41.60s`) (`ADMISSIONS=2,238`).
- **`Section 5.3` (Evictions & Reclaims)**:
  - `Total Evictions / Preemptions`: **`784`** (`313` unique workloads evicted once).
  - By reason: `InClusterQueue=291`, `InCohortFairSharing=258`, `InCohortReclamation=235`.
  - By priority: `herojob=60`, `high=56`, `medium=205`, `low=463`.
- **`Section 5.4` (Effective Uninterrupted Cluster Saturation)**:
  - `Qualifying Workloads`: `1,433` (`completed=1,373` [`3,298` pods], `active_at_end=60` [`220` pods]); `Excluded`: `82` (`274` pods); `Unadmitted`: `2,477` (`6,676` pods).
  - `google.com/tpu`: **`EFFECTIVE SAT 53.48%`** (`COMPLETED ONLY 51.01%`, `ACTIVE AT END 2.47%`, `FULL-DUR SAT 57.57%`, `4,205 / 7,861 tpu-h` [`15.14M / 28.30M tpu-s`] original trace time; raw chamber `420.46k / 786.14k tpu-s`).
  - `cpu`: `EFFECTIVE SAT 52.53%` (`COMPLETED ONLY 50.10%`).
  - `memory`: `EFFECTIVE SAT 50.14%` (`COMPLETED ONLY 47.82%`).
  - The `~23.3 pp` gap between raw allocated quota (`76.82%`) and uninterrupted effective saturation (`53.48%`) combines **both** preemption churn (`784` evictions, including `60` `herojob` preemptions) **and** compressed pod-lifecycle overhead (`~13 pp` of the `Section 5.1`–`5.4` gap remains even with `0` evictions at `--speedup 36`, so not all `23.3 pp` is recoverable by preemption tuning).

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
