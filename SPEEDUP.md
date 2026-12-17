# Choosing Chamber Duration & Speedup (`--duration` / `--speedup`)

Time compression (`--speedup`) shrinks simulated job arrivals and durations while Kubernetes, Kueue, JobSet, and KWOK control-plane reconciliation still execute in real wall-clock seconds. Compressing a trace too aggressively adds systematic bias (fixed pod startup/teardown time consumes compressed runtime) and high run-to-run volatility (control-plane API saturation).

---

## Volatility Warning: Avoid `< 10 min` Chambers or `> 36x` Speedup on Typical Traces

Empirical sweeps across `6h` traces (including [`testscenarios/sample-scrape`](testscenarios/sample-scrape/README.md) and contrasting pod-heavy, short-job, and bursty synthetic benchmarks) show that **below `10` wall-clock minutes — or above `~36x` speedup on a typical `6h` trace — both utilization and wait times become volatile and unrepresentative**:

- **Below `5m` (`>= 72x` on a `6h` trace):** Effective cluster saturation (`Sec 5.4`) drops **`30%–50%+`** below converged values (and `80%–87%` at `1m–2m` / `180x–360x`), `ALL` average wait swings with `~30%–35%` CV, and real A/B policy gains can disappear. On `testscenarios/sample-scrape`, a true **`+25.5 pp`** saturation gain (`Option 1 StrictFIFO` vs. Baseline at `30m / 12x`) collapsed to **`+11.4 ± 7.8 pp`** at `5m (72x)` — losing over half the effect and falling below statistical significance.
- **`5m–7.5m` (`48x–72x` on a `6h` trace):** Enters the control-plane bifurcation knee with peak run-to-run variance (`~21.5 pp` saturation spread and `~35%` wait-time CV on `sample-scrape`, and up to `~35 pp` spread on bursty traces). Do not use `< 10m` chambers for quantitative comparisons; reserve `1m–5m` runs for wiring/smoke checks only.

---

## Recommended Chamber Duration & Speedup Advisory

Size each chamber's compressed wall-clock duration (`--duration = trace_span / --speedup`) and replicate count (`n`) to match your evaluation goal. The table below is calibrated for a **`6h` trace**; scale `--duration` proportionally for longer or shorter traces while keeping `--speedup` within the content limits below:

| Goal | Recommended Chamber Length (`6h` Trace) | Target `--speedup` | Replicates (`n`) | Expected Fidelity & Trade-Off |
| :--- | :---: | :---: | :---: | :--- |
| **Smoke / wiring check only** | `< 5m` | `> 72x` | `1` | Verifies manifests and replay only; scheduling metrics are not representative. |
| **Fast A/B screening** *(large gains `>= 10 pp`)* | **`10m`** | **`<= 36x`** *(short/bursty jobs: `<= 24x–26x`)* | `2–3` | Both arms typically lose `~10%` saturation individually, so the A/B delta largely cancels (`~90%` of the true `+25.5 pp` delta preserved on `sample-scrape`). Wait times and evictions remain biased. |
| **Decision-grade macro metrics** *(effective saturation, throughput, `ALL` avg wait)* | **`15m–20m`** | **`18x–24x`** *(short/bursty jobs: `15x–18x`)* | `3` | Recommended default. On `sample-scrape`, `15m (24x)` is within `-1.6%` of `30m (12x)` (`CV 3.0%`) and `20m (18x)` recovers `~99%` of the A/B delta on uncontended runs. |

---

## Adjusting `--speedup` to Your Trace Content & Host Cluster

Because control-plane load depends on trace content rather than trace length alone, pick the lowest `--speedup` (`S`) permitted by all four constraints below:

1. **Job duration (`execution-time.json`):** Keep compressed harmonic-mean job duration `HM_dur / S >= 15s` for screening and **`>= 25s`** for decision-grade runs, and keep the shortest jobs `min_dur / S >= 2.5s–5s` (well above the `0.1s` floor). Short-job traces (median `< 5m`) need **`20m–24m` chambers (`~15x–18x`)** for a `6h` trace; uniform long-job traces (median `>= 45m`) can converge as fast as **`~10m` chambers (`~36x`)** if arrival bursts stay bounded.
2. **Workload & pod arrival rate (`workflows.json`):** Keep average compressed creation rates below **`~6.5 WLs/s`** (`<= 4 WLs/s` decision-grade) and **`~35 pods/s`** (`<= 18–20 pods/s` decision-grade), and peak 5-minute burst rates below **`~140 pods/s`** (`<= 85 pods/s` decision-grade). Large-gang workloads (`20–40+` pods per workload) or `4x–5x` burst waves saturate the chamber API server at much lower workload counts.
3. **Host-cluster parallelism:** Keep concurrent `default`-profile chambers at **`<= 0.60` chambers per `8`-vCPU host node** (e.g., `4–6` parallel chambers on a `10`-node `8`-vCPU pool) and avoid node autoscaler scale-downs mid-sweep. Packing `1` chamber per `8`-vCPU node causes `95%–100%` single-node CPU spikes from co-located `kwok-kube-apiserver` pods, which can silently depress `Sec 5.4` saturation by `10–13 pp` even with zero pod restarts.
4. **Post-run sanity check:** Verify that the gap between `Sec 5.1` average quota utilization and average running pod fraction (`pods[run] / full_cluster_pods`) is small (`<= 5–6 pp` for converged uniform-pod runs; `> 15 pp` indicates compression distortion or host contention), status poll intervals stay close to nominal (`< 6s`), and eval-window overrun stays under `~2%`. When evaluating a new trace for the first time, run a quick `2`-point check at `S` and `S/2` to confirm your target metrics have plateaued.
