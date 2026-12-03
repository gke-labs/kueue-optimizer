# Deployable Configuration Artifacts — `20261203-sample-scrape-optimization`

Each subdirectory below contains a standalone, zero-ellipsis `kubectl apply`-ready YAML bundle (`01-kueue-configuration.yaml`, `02-cohorts.yaml`, `03-clusterqueues.yaml`), a field-by-field `config-diff-vs-default.md` against `testscenarios/sample-scrape/infra.json`, and a metadata-only `kueue.patch` (zero upstream Kueue Go source changes; verified with `git apply --check --allow-empty`).

All `4` options keep total nominal TPU capacity at `1,280` TPUs (`320` nodes) and require zero custom Kueue controller builds.

## Option Comparison (`6h` Original Trace Window; replayed at `--speedup 36`)

Values for `Baseline`, `Option 1`, `Option 2`, and `Option 4` show the `n=2` in-campaign mean (`min`–`max` across isolated replicates). `Option 3` is `n=1` (`w3-rebal-befifo`). All reported times, evaluation windows, throughput intervals, and wait times are expressed in **original (uncompressed) trace time** (`raw_chamber_time × 36`).

| Option | Status / Role | Quota Rebalance? | Fair Sharing Preemption? | Sec 5.1 TPU AVG | Sec 5.4 TPU EFF (`range`) | Finished WLs (`6h`) | Evictions (`6h`, `vs. base`) | `high` AVG (`ev`) | `herojob` Adm / Ev | CQs w/ `P50=0%` | Primary Trade-Off |
| :--- | :--- | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: | :--- |
| **Baseline** (`w1-base`, `w4-rep-base`) | Control (`n=2`) | No | Yes (`2` strategies) | 76.72% | 50.06% (`46.70%–53.41%`) | 1,270 | 633.5 | 14.1m (`37.0`) | 53.5 / 50.5 | 3–4 | Heavy churn (`50.5` hero evictions), HoL blocking, stranded quota |
| **[Option 1](./option-1-policy-only-strict-fifo/)** (`w2-combo-strict`, `w4-rep-combo-strict`) | Recommended default (`n=2`) | **No** | **Yes** (`1` strategy) | 85.46% | **74.65%** (`73.89%–75.41%`) | 1,820 | **57.0** (`-91.0%`) | **7.7m** (`1.5`) | 7.5 / **0** | 3 | `3` hero queues HoL-blocked (`P50=0%`); `low` AVG wait rises (`37.0m -> 50.3m`) |
| **[Option 2](./option-2-rebalanced-classical-befifo/)** (`w3-rebal-classical`, `w4-rep-rebal-classical`) | Balanced hero + zero-starvation (`n=2`) | Yes | No (`--no-fair-sharing`) | 89.94% | 68.35% (`63.08%–73.61%`) | 1,208 | 204.5 (`-67.7%`) | 12.5m (`12.0`) | **9.5 / 0** | **0** | High run-to-run variance (`10.53 pp`); requires quota rebalance and drops FS preemption |
| **[Option 3](./option-3-rebalanced-fair-sharing-befifo/)** (`w3-rebal-befifo`) | Zero-starvation w/ Fair Sharing (`n=1`) | Yes | **Yes** (`1` strategy) | **91.63%** | 69.67% *(single run)* | 1,387 | 284 (`-55.2%`) | 13.8m (`12`) | **10 / 0** | **0** | Higher evictions (`284`, `FS=62`); slower `herojob` `P50` (`123.4m`); `n=1` un-replicated |
| **[Option 4](./option-4-zero-eviction-befifo/)** (`w2-nopreempt-befifo`, `w4-rep-nopreempt-befifo`) | Max throughput / zero eviction (`n=2`) | **No** | Policies `Never` | 91.25% | **77.99%** (`76.67%–79.31%`) | **2,128** | **0.0** (`-100%`) | 20.9m (`0.0`) | 2.0 / **0** *(cold start)* | **0** | No `herojob` admitted once the cluster is full (only the `2` early cold-start arrivals fit); worsens `high` AVG wait (`+48%`) |

*(Note: A pre-campaign baseline calibration run hit `53.48%` effective sat and `784` evictions; including it gives an `n=3` baseline mean of `51.20%` effective sat and `683.7` evictions.)*

## Suggested Rollout Order

1. **Start with Option 1 (`option-1-policy-only-strict-fifo`)** when tenant nominal quotas cannot be renegotiated immediately and low eviction churn (`-91%`), tight variance (`1.52 pp` spread), low `high`-priority latency (`7.7m` AVG), and Fair Sharing enforcement matter most.
2. **Evaluate Option 2 or Option 3** only if head-of-line blocking on the `3` hero queues (`cq-alpha-01/03`, `cq-beta-02`) is unacceptable and tenants agree to rebalance nominal quotas so hero queues own `>= 32` nodes (`128` TPUs). Choose Option 3 if Preemption-Based Fair Sharing is mandatory; choose Option 2 if Classical Preemption with `maxPriorityThreshold: 500` is acceptable.
3. **Use Option 4 (`option-4-zero-eviction-befifo`)** only for batch pools without multi-cube `herojob` latency SLOs or strict `high`-priority preemption requirements (for example, non-checkpointing workloads where every eviction wastes the full run).

## Artifact Index

- [`option-1-policy-only-strict-fifo/`](./option-1-policy-only-strict-fifo/config-diff-vs-default.md) — `01-kueue-configuration.yaml`, `02-cohorts.yaml`, `03-clusterqueues.yaml`, `kueue.patch`, `config-diff-vs-default.md`
- [`option-2-rebalanced-classical-befifo/`](./option-2-rebalanced-classical-befifo/config-diff-vs-default.md) — `01-kueue-configuration.yaml`, `02-cohorts.yaml`, `03-clusterqueues.yaml`, `kueue.patch`, `config-diff-vs-default.md`
- [`option-3-rebalanced-fair-sharing-befifo/`](./option-3-rebalanced-fair-sharing-befifo/config-diff-vs-default.md) — `01-kueue-configuration.yaml`, `02-cohorts.yaml`, `03-clusterqueues.yaml`, `kueue.patch`, `config-diff-vs-default.md`
- [`option-4-zero-eviction-befifo/`](./option-4-zero-eviction-befifo/config-diff-vs-default.md) — `01-kueue-configuration.yaml`, `02-cohorts.yaml`, `03-clusterqueues.yaml`, `kueue.patch`, `config-diff-vs-default.md`
