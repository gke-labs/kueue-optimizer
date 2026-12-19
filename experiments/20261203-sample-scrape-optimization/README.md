# Experiment: `20261203-sample-scrape-optimization`

**Status / Verdict:** `Effective with trade-offs`  
**Category:** Pure Declarative Kueue Configuration (`ClusterQueue`, `Cohort`, Preemption, Fair Sharing, Quota Rebalancing)  
**Target Scenario:** `testscenarios/sample-scrape` (`hybrid` baseline — synthetic `320`-node / `1,280`-TPU v7x trace, `4,000` workloads over `6h`, `200.00%` offered load; evaluated on the `2026-12-03` trace snapshot at commit `0a082a7`)  
**Evaluation Scope:** `20` isolated **`kueue-optimizer` chambers**, each evaluating the full **`6h` trace** (`4` waves × `5` parallel runs; ~`10m` wall clock per chamber at `--speedup 36 --duration 600s --scrape-interval 10s`), plus `1` pre-campaign baseline calibration run  
**Time Scale:** All reported times, evaluation windows, throughput intervals, admission wait times, and effective controller timers below are expressed in **original (uncompressed) trace time** (`raw_chamber_time × 36`). Wall-clock chamber durations are cited only where explicitly labeled (CLI flags, host runtime budget, and `36x` compression caveats).

## Audience-Tailored Report Suite

| Document | Audience | Contents |
| :--- | :--- | :--- |
| **[`EXECUTIVE_SUMMARY.md`](./EXECUTIVE_SUMMARY.md)** | Engineering Leadership, PMs, Capacity Planners | Plain-language scorecard, trade-offs, failed ideas, simulation caveats, and staged rollout path |
| **[`ENGINEER_SUMMARY.md`](./ENGINEER_SUMMARY.md)** | Platform Engineers, SREs, ML Infra | Scheduler bottleneck breakdown, Mermaid diagram, failed-ideas table, variance & Day-2 ops |
| **[`DETAILED_REPORT.md`](./DETAILED_REPORT.md)** | Scheduler Engineers, Kueue Maintainers | Hypotheses, accounting decomposition, ablation log, complete `20+1` chamber tables, threats to validity |
| **[`SETUP.md`](./SETUP.md)** | Reproducibility Reviewers, Operators | Exact pinned reproduction commands (`--infra-file` & `kubectl apply`), dry-runs, and cleanup |
| **[`artifacts/README.md`](./artifacts/README.md)** | Cluster Operators | Comparison table & zero-ellipsis `kubectl apply`-ready YAML bundles + per-option metadata `kueue.patch` for Options 1–4 |
| **[`config/versions.env`](./config/versions.env)** | Automation / Audit | Exact repository SHA, immutable `@sha256:` image digests, toolchain versions, and replay flags |

*(Multi-option pure-config experiment: per `my-experiments/AGENTS.md`, metadata-only `kueue.patch` files live inside each `artifacts/option-<N>-<slug>/` directory rather than at the experiment root, and `kueue-optimizer.patch` is omitted because zero lines of `deploy/` were modified.)*

> [!NOTE]
> **Historical trace snapshot (`0a082a7` vs. current `HEAD`):** The `20+1` chambers reported here were evaluated on `2026-12-03` against `testscenarios/sample-scrape/` at commit `0a082a7` (`10,485` pods; cohort offered TPU-s demand `63.75%` alpha / `25.36%` beta / `10.89%` gamma; `27 / 8 / 1` `herojob`s). Commit `b3152f2` subsequently migrated `internal/scenariogen/samplescrape/` to Go `math/rand/v2` (`SEED = 20261203`), regenerating the current `HEAD` trace to **`10,964` pods** and **`55.04%` alpha / `34.25%` beta / `10.70%` gamma** (`19 / 15 / 2` `herojob`s) while preserving `4,000` workloads, `36` `herojob`s, and exact `200.00%` offered TPU load. To reproduce the exact `2026-12-03` numbers bit-for-bit, check out `testscenarios/sample-scrape/` from `0a082a7` as shown in [`SETUP.md`](./SETUP.md).

## Pinned Component Versions

| Component | Pinned Reference |
| :--- | :--- |
| `kueue-optimizer` harness / trace commits | Harness `a2816c1ac1ff63c0632538cfd675f3e0c04f4db3`; trace snapshot **`0a082a7`** (`10,485` pods, cohort TPU-s skew `63.75% / 25.36% / 10.89%`) |
| Upstream `kueue` image | `us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue@sha256:df95036d15451ca77eb0f69a7a60ae32f21d6facda8c3324a797409cd90cbd85` |
| Upstream `jobset` image | `us-central1-docker.pkg.dev/k8s-staging-images/jobset/jobset@sha256:a758b7079c71f4a3946955e872017421be7035165c267491259242dca2dff3fe` |
| `kube-apiserver` / `controller-manager` / `scheduler` | `v1.36.4` (digests pinned in [`config/versions.env`](./config/versions.env)) |
| `kwok-controller` / `etcd` / `prometheus` / `registry` | `v0.8.0` / `3.6.10-0` / `v3.15.1` / `registry:2` (digests pinned in [`config/versions.env`](./config/versions.env)) |
| Replay flags | `--speedup 36 --duration 600s --scrape-interval 10s` |

## Concise Summary

1. **Goal:** Improve effective TPU saturation, lower wait times, and cut preemptions on the intentionally suboptimal `testscenarios/sample-scrape` baseline (`n=2` mean: `50.06%` Sec 5.4 TPU effective saturation, `76.72%` Sec 5.1 raw quota util, `633.5` evictions with `50.5` on `herojob`, `30.8m` `ALL` admitted AVG wait, `14.1m` `high` AVG wait).
2. **Primary single-factor observations (Wave 1, `n=1` per arm):** Removing `lendingLimit`/`borrowingLimit` caps produced the largest single-run gain (`+23.46 pp` effective sat, `-62.5%` evictions, `ICQ: 236 -> 49`), followed by tightening preemption (`reclaimWithinCohort: LowerPriority`, `[LessThanOrEqualToFinalShare]`: `+13.58 pp` effective sat, `-60.8%` evictions, `0` `herojob`/`high` evictions; `borrowWithinCohort: Never` has no effect while Preemption-Based Fair Sharing is enabled). Fixing Fair Sharing weights alone (`w1-weights`, `n=1`) raised `high` AVG wait sharply (`39.9m` vs. `12.2m`–`16.1m` across all `3` baseline runs); its `831` evictions were `+28.8%` vs. `w1-base` (`645`) but only `+6.0%` vs. `cal-base` (`784`).
3. **Recommended default — Option 1 ([`option-1-policy-only-strict-fifo`](./artifacts/option-1-policy-only-strict-fifo/)):** Zero quota rebalance, keeps `StrictFIFO` and Fair Sharing. `n=2` mean: **`74.65%` effective TPU sat** (`+24.59 pp`, tight `1.52 pp` spread), **`85.46%` raw quota util**, **`1,820` finished WLs (`+43%`)**, **`57.0` evictions (`-91.0%`)**, **`7.5` `herojob` admissions / `0` evicted**, **`high` AVG wait `7.7m` (`-45%`)**, **`medium` AVG wait `12.6m` (`-36%`)**. Trade-off: `3` hero queues remain HoL-blocked (`P50=0%`), and `low` AVG wait increases (`37.0m -> 50.3m`).
4. **Alternative — Option 2 ([`option-2-rebalanced-classical-befifo`](./artifacts/option-2-rebalanced-classical-befifo/)) & Option 3 ([`option-3-rebalanced-fair-sharing-befifo`](./artifacts/option-3-rebalanced-fair-sharing-befifo/)):** Rebalancing nominal quotas (`200 / 82 / 38n`) gives `cq-alpha-01..03` `>= 32n` so `BestEffortFIFO` eliminates all `P50=0%` queues while keeping `9–10` uninterrupted `herojob` admissions (`0` evicted). Trade-off: requires quota renegotiation, keeps `204.5`–`284` evictions, and Option 2 exhibited a `10.53 pp` run-to-run swing (`63.08%–73.61%`).
5. **Alternative — Option 4 ([`option-4-zero-eviction-befifo`](./artifacts/option-4-zero-eviction-befifo/)):** Zero preemption (`Never`/`Never`/`Never`), `BestEffortFIFO`, no caps, no rebalance. `n=2` mean: **`77.99%` effective sat** (`+27.93 pp`, `2.64 pp` spread), **`2,128` finished WLs (`+68%`)**, **`0` evictions (`-100%`)**, **`0` queues at `P50=0%`**. Trade-off: **no `herojob` is admitted once the cluster is full** (only the `2` early cold-start arrivals at `4.9m` and `9.8m` fit before cumulative requests reach `320` nodes at `10.7m`), and `high` AVG wait increases by `+48%` (`14.1m -> 20.9m`).
6. **Exploratory / negative / repeat runs preserved (`config/arms/`):** All `11` non-option arms are staged under [`config/arms/`](./config/arms/README.md) so all `20/20` runs are reproducible: isolated weight tuning (`w1-weights`, `n=1`), isolated `BestEffortFIFO` (`w1-befifo`, `n=1`), unintentional A/A repeat of `w2-combo-befifo` via `borrowWithinCohort.maxPriorityThreshold: 500` which is ignored under Fair Sharing (`w2-hero-borrow`, giving a `3.01 pp` / `51`-eviction noise estimate), `AdmissionFairSharing` with inadvertently short `60s` original-time half-life and `500ms` wall-clock sampling floor (`w3-rebal-afs`, `n=1`), hybrid per-CQ `StrictFIFO` (`w3-hybrid-qs-rebal`, `n=1`, trailed Option 1), and `withinClusterQueue`-only preemption without reclamation (`w3-rebal-icqonly` `64.01%`, `w4-befifo-icqonly` `59.88%`).
7. **Key caveats:** Synthetic trace with zero node failures or checkpointing, compressed `36x` (`~13 pp` lifecycle overhead gap between `5.1` and `5.4` even at `0` evictions), survivorship bias in `ALL` admitted wait times under `200%` load, and `n=1`–`2` sample sizes. Validate on a production-scraped trace with `n >= 3` replicates before production enforcement.
