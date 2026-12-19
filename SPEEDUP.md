# Choosing Chamber Duration & Speedup (`--duration` / `--speedup`)

Time compression (`--speedup`) shrinks simulated job arrivals and durations while Kubernetes, Kueue, JobSet, and KWOK control-plane reconciliation still execute in real wall-clock seconds. Compressing a trace too aggressively adds systematic bias (fixed pod startup/teardown time consumes compressed runtime) and high run-to-run volatility (control-plane API saturation).

The thresholds below are calibrated from `45` replicated runs (`n = 3` per point across `5m`, `10m`, `15m`, `20m`, and `30m` at `12` parallel chambers) across [`testscenarios/sample-scrape`](testscenarios/sample-scrape/README.md) (baseline and `StrictFIFO` Option 1) and a contrasting short-duration, pod-heavy bursty synthetic GPU benchmark (`6h` original trace span).

---

## Volatility Warning: Avoid `< 10 min` Chambers or `> 36x` Speedup on Typical Traces

Empirical sweeps across `6h` traces show that **below `10` wall-clock minutes — or above `~36x` speedup on a typical `6h` trace — both utilization and wait times become volatile and unrepresentative** as internal `kwok-kube-apiserver`, JobSet, Kueue, and KWOK reconciliation queues saturate:

- **At or below `5m` (`>= 72x` on a `6h` trace):** Effective cluster saturation (`Sec 5.4`) drops **`40%–64%`** below converged `30m (12x)` values with **`20%–45%` run-to-run CV** (`16.7%–38.9%` range on `sample-scrape` baseline), and A/B policy deltas break down. On `testscenarios/sample-scrape`, a true **`+27.2 pp`** saturation gain (`Option 1 StrictFIFO` vs. Baseline at `30m / 12x`) collapsed to **`+4.3 ± 8.1 pp`** (`15.9%` recovery) at `5m (72x)`, while the finished-workload delta flipped sign (`-46` vs. `+566` at `30m`). Reserve `<= 5m` chambers strictly for smoke/wiring checks.
- **At `10m` (`36x` on a `6h` trace):** Exits the `< 10m` collapse regime (`+12` to `+40 pp` jump from `5m`), and moderate-throughput runs tighten (`sample-scrape` baseline reaches `3.8%` CV and `-7.8%` bias). However, high-throughput and short-duration bursty traces still exhibit **`~9%` CV** and **`-15%` to `-21%`** downward saturation bias, recovering **`69%`** (`+18.8 ± 3.8 pp`) of the `30m` A/B delta on `sample-scrape`.

---

## Recommended Chamber Duration & Speedup Advisory

Size each chamber's compressed wall-clock duration (`--duration = trace_span / --speedup`) and replicate count (`n`) to match your evaluation goal. The table below is calibrated for a **`6h` trace**; scale `--duration` proportionally for longer or shorter traces while keeping `--speedup` within the content limits below:

| Goal | Recommended Chamber Length (`6h` Trace) | Target `--speedup` | Replicates (`n`) | Expected Fidelity & Trade-Off |
| :--- | :---: | :---: | :---: | :--- |
| **Smoke / wiring check only** | `<= 5m` | `>= 72x` | `1` | Verifies manifests and replay only; `Sec 5.4` drops `40%–64%` (`20%–45%` CV) and A/B deltas can collapse or invert. |
| **Coarse directional screening** *(large gains `>= 15 pp`)* | **`10m`** | **`<= 36x`** *(short/bursty jobs: `<= 24x`)* | `3` | Leaves the `5m` collapse regime (`3.8%–9.1%` CV), but under-recovers high-throughput/short-job traces (`-15%` to `-21%` bias; `~69%` of the `+27.2 pp` A/B delta on `sample-scrape`). |
| **Decision-grade default** *(effective saturation, throughput, A/B deltas)* | **`15m–20m`** | **`18x–24x`** *(short/bursty jobs: `15x–18x`)* | `3` | Best accuracy-per-minute default (`~17m–23m` E2E). `15m (24x)` brings `Sec 5.4` CV to **`0.2%–3.4%`** (`-5%` to `-7%` bias, **`91.5%`** A/B delta recovery); `20m (18x)` reaches full A/B parity (**`101.0%`**, `±0.98 pp` SE; `0.8%–3.6%` CV). |
| **Tight precision & short-job/bursty validation** *(tight `ALL` wait CIs)* | **`30m`** | **`12x`** | `3` | Adds a small `+1.9` to `+3.2 pp` convergence tail over `20m` (`~33m` E2E), tightening `Sec 5.4` CV to **`0.6%–1.3%`** and `ALL` average wait CV to **`2.0%–5.3%`**. |

### Empirical Convergence & Jitter Profile (`6h` Traces, `n = 3`)

| Duration (`--speedup`) | `Sec 5.4` Run-to-Run CV | Bias vs. `30m (12x)` | Consecutive `Sec 5.4` Step Gain | `ALL` Avg Wait CV | `sample-scrape` A/B Delta Recovery |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`5m` (`72x`)** | `20.2%–44.7%` | `-40.4%` to `-63.6%` | — | `12.0%–24.4%` | `15.9%` (`+4.3 ± 8.1 pp`) |
| **`10m` (`36x`)** | `3.8%–9.1%` | `-7.8%` to `-20.8%` | `+12.1` to `+40.0 pp` *(from `5m`)* | `4.9%–15.1%` | `69.0%` (`+18.8 ± 3.8 pp`) |
| **`15m` (`24x`)** | **`0.2%–3.4%`** | **`-5.0%` to `-7.2%`** | `+1.6` to `+8.4 pp` *(from `10m`)* | `6.6%–8.5%` | **`91.5%`** (`+24.9 ± 1.4 pp`) |
| **`20m` (`18x`)** | **`0.8%–3.6%`** | **`-2.2%` to `-5.1%`** | `+0.7` to `+3.2 pp` *(from `15m`)* | `7.6%–10.1%` | **`101.0%`** (`+27.5 ± 1.0 pp`) |
| **`30m` (`12x`, Ref)** | **`0.6%–1.3%`** | `0.0%` | `+1.9` to `+3.2 pp` *(from `20m`)* | **`2.0%–5.3%`** | **`100.0%`** (`+27.2 ± 0.6 pp`) |

*Note: Even at `30m (12x)`, absolute eviction counts on aggressive preemption policies (`reclaimWithinCohort: Any`) continue drifting slightly upward (`770 -> 873 -> 1,115` across `15m -> 20m -> 30m` on `sample-scrape` baseline) because more real wall-clock scheduling cycles occur per workload duration.*

---

## Adjusting `--speedup` to Your Trace Content & Host Cluster

Because control-plane load depends on trace content rather than trace length alone, pick the lowest `--speedup` (`S`) permitted by all four constraints below:

1. **Job duration (`execution-time.json`):** Keep compressed harmonic-mean job duration `HM_dur / S >= 15s` for screening and **`>= 25s`** for decision-grade runs, and keep the shortest jobs `min_dur / S >= 2.5s–5s` (well above the `0.1s` floor). Short-job traces (harmonic mean `< 5m`) benefit from **`20m–30m` chambers (`12x–18x`)** on a `6h` trace; uniform long-job traces (median `>= 45m`) converge faster (`10m–15m` / `24x–36x`) if arrival bursts stay bounded.
2. **Workload & pod arrival rate (`workflows.json`):** Keep average compressed creation rates below **`~6.5 WLs/s`** (`<= 4.5 WLs/s` decision-grade) and **`~35 pods/s`** (`<= 20 pods/s` decision-grade), and peak 5-minute burst rates below **`~140 pods/s`** (`<= 90 pods/s` decision-grade). Large-gang workloads (`20–40+` pods per workload) or `4x–5x` burst waves saturate the chamber API server at much lower workload counts.
3. **Host-cluster parallelism & autoscaler hygiene:** Budget `1` `default`-profile chamber per dedicated `8`-vCPU host node (`7,135m` CPU request per chamber). At `1:1` chamber-to-node isolation (`12` parallel chambers on `12` `8`-vCPU nodes), `45/45` runs completed with `0` retries and `0` silent `20m` saturation dips (`~50%` mean cluster CPU; `>= 95%` single-node spikes in `15.6%` of samples). Avoid co-locating multiple chambers on the same `8`-vCPU node, assign unique `--port` values so ephemeral `kwok-registry` `NodePort`s never collide, and **balance total slot runtimes on autoscaling node pools (placing short `5m` runs last)** so idle nodes are not scaled down underneath long `20m–30m` tail chambers.
4. **Post-run sanity check (`--metrics-json-out`):** Save structured metrics with `--metrics-json-out` and verify:
   - **`warnings` is empty** (`0` Prometheus scrape or clock anomalies).
   - **Lifecycle gap** (`Sec 5.1` average quota utilization minus estimated running pod fraction) stays within **`<= 5–8 pp`** on converged uniform-pod runs (`> 15 pp` indicates compression distortion or host contention; short-job multi-pod traces can legitimately show negative gaps when pod teardown overlaps rapid quota release).
   - **Status poll cadence** stays near the `3.0s` target (`3.0s–3.3s` on healthy `10m–30m` runs; sustained `> 4.5s` indicates API or host saturation).
   - **Eval-window clock overrun** stays **`< 0.5%`** (sustained `> 1%` signals host contention or driver stalls).
   - Compare **`Sec 5.2b` exact first-admission waits** alongside `Sec 5.2` Prometheus histogram waits when short-duration workloads are affected by histogram bucket quantization, and run a `2`-point check (`S` vs. `S/2`) whenever onboarding a new trace family.
