# Choosing Chamber Duration, Speedup & Cluster Sizing (`--duration` / `--speedup` / `--single-pod`)

Time compression (`--speedup`) shrinks simulated job arrivals and durations while Kubernetes, Kueue, JobSet, and KWOK control-plane reconciliation still execute in real wall-clock seconds. Compressing a trace too aggressively adds systematic bias (fixed pod startup/teardown time consumes compressed runtime) and high run-to-run volatility (control-plane API saturation).

By default, every `kueue-optimizer` chamber runs with tuned control-plane settings — memory-only `etcd` (`emptyDir: { medium: Memory, sizeLimit: 6Gi }` with `fsync` preserved), error-only controller logging, Go GC tuning (`GOGC=600` with per-container `GOMEMLIMIT` ceilings totaling `21.0 GiB` and uncapped `limits.cpu`), and Kubernetes/KWOK/Kueue/JobSet throughput settings (`ConcurrentWatchObjectDecode=true`, `SchedulerAsyncAPICalls=true`, scheduler `parallelism: 64`, `clientConnection` `5000/10000`, expanded KCM/KWOK workers, and unused KCM controllers disabled). For maximum high-speedup repeatability on homogeneous `>= 8`-vCPU / `>= 28 GiB`-RAM nodes, pass opt-in **`--single-pod`** to co-locate all `10` chamber containers into a single `Deployment/kwok-chamber` Pod with loopback (`127.0.0.1`) traffic and strict `1:1` host-node isolation.

The thresholds below are calibrated from replicated multi-chamber sweeps across [`testscenarios/sample-scrape`](testscenarios/sample-scrape/README.md) (baseline and `StrictFIFO` Option 1, `320` nodes, `4,000` workloads) and a contrasting short-duration, pod-heavy bursty GPU benchmark (`390` nodes, `6h` original trace span) running up to `12` parallel chambers on dedicated `8`-vCPU / `32 GiB` (`29.15 GiB` allocatable) host nodes.

---

## Reproducibility: Replays Are Not Deterministic

Scenario files and the generated self-test suites are deterministic. A replay is not. Each chamber runs real `kube-apiserver`, `kube-scheduler`, `kube-controller-manager`, Kueue, and JobSet processes. Their goroutine scheduling, watch latency, and requeue backoff differ between runs, so the same trace with the same configuration gives different numbers each time.

The table shows the spread of effective saturation (`Sec 5.4`) across `n = 3` replicates per arm on [`testscenarios/sample-scrape`](testscenarios/sample-scrape/README.md) at `24x` with `--single-pod`, taken from [`experiments/20261219-sample-scrape-optimization`](experiments/20261219-sample-scrape-optimization/DETAILED_REPORT.md):

| Configuration | Replicates (`n`) | Spread of effective saturation | Range (CV) |
| :--- | :---: | :---: | :--- |
| Option 4 (zero preemption) | `3` | `0.39 pp` | `87.49–87.88%` (`CV 0.22%`) |
| Baseline | `3` | `1.13 pp` | `55.39–56.52%` (`CV 1.01%`) |
| Option 1 (`StrictFIFO`, low preemption churn) | `3` | `1.70 pp` | `80.43–82.13%` (`CV 1.08%`) |
| Option 2 (rebalanced quotas, Classical Preemption) | `3` | `1.84 pp` | `82.17–84.01%` (`CV 1.26%`) |
| Option 3 (rebalanced quotas, Fair Sharing) | `3` | `1.92 pp` | `81.04–82.96%` (`CV 1.17%`) |

Higher speedups or default multi-pod cross-node jitter widen this spread further (see the convergence table below).

- Run at least `3` replicates per arm for a decision-grade comparison. Report the spread next to the mean.
- Treat a difference that is inside the run-to-run spread as inconclusive.
- Describe results as reproducible within a measured spread. Do not describe a replay as deterministic.

---

## What `--speedup` Scales and What Stays in Wall-Clock Time

`kueue-optimizer testrunner` divides the timers in the first table by `--speedup` (`S`). Everything in the second table runs in wall-clock time, so its weight in trace time grows by `S`. For example, a `2s` control-plane delay equals `72s` of trace time at `36x`.

**Scaled by `1/S`:**

| Timer | Notes |
| :--- | :--- |
| Workflow arrival offsets and pod execution durations | Durations have a floor of `--min-pod-duration` (`0.1s`). |
| `activeDeadlineSeconds` | Rounded up to whole seconds, minimum `1s`. `kueue-optimizer testrunner` removes `ttlSecondsAfterFinished`. |
| `kueue-optimizer.gke.io/pod-startup-delay-seconds` | Minimum `50ms`. Without this annotation a bound pod becomes `Ready` immediately. |
| Kueue `waitForPodsReady` `timeout`, `recoveryTimeout`, `unscheduledTimeout` | Floor of `--wait-for-pods-ready-min-timeout` (`2s`), plus a cap of `50%` of `--duration` for explicit CLI/scenario settings. When omitted on a newly deployed chamber with `--speedup > 1`, Kueue's built-in default (`timeout=30m`) scales by `1 / --speedup` without the `--duration` cap. Reused chambers (`--skip-chamber-deploy`) keep their deployed timers. |
| Kueue `waitForPodsReady` requeue backoff (`backoffBaseSeconds`, `backoffMaxSeconds`) | Whole seconds, minimum `1s`, which is `36s` of trace time at `36x`. Scales both explicit settings and, on newly deployed chambers with `--speedup > 1`, Kueue's built-in defaults (`60s`..`3600s`) by `1 / --speedup`. |
| Kueue `AdmissionFairSharing` `usageHalfLifeTime` and `usageSamplingInterval` | Floor of `0.5s`. Preemption-based Fair Sharing compares current usage and has no time decay. |
| MultiKueue `workerLostTimeout` and `gcInterval` | Floor of `1s`. Only scales when explicitly configured via CLI flags or `management/infra.json` `Configuration`. Kueue's built-in defaults (`workerLostTimeout=15m`, `gcInterval=60s`) stay in wall-clock time when omitted. |

**Not scaled (wall-clock time):**

| Timer or delay | Notes |
| :--- | :--- |
| Control-plane latency per admission (create `Workload`, admit, remove the scheduling gate, bind, start, finish) | About `2s`–`3s` per admission wave. |
| Job controller pod-failure backoff | `10s` after the first failed pod, `20s` after the second. |
| `kube-scheduler` pod backoff and controller workqueue backoff | Kubernetes and controller-runtime defaults. |
| Kueue requeue of inadmissible workloads | Kueue batches these requeues with a `1s` period by default. |
| Pod deletion after eviction or preemption | KWOK deletes the pod immediately. The chamber does not simulate termination grace periods or checkpoint time. |
| `creationTimestamp` resolution | `1s`. Workloads that arrive within the same compressed second can tie in FIFO order. `kueue-optimizer testrunner` spaces small batches (`<= 24` workflows) one second apart. |
| Prometheus scrape interval | `10s`, or `2s` for replays planned for at most `120s`. |
| Per-workload time fields, for example `kueue.x-k8s.io/max-exec-time-seconds` | The replay keeps their original values. |

Effect on Kueue behavior that depends on time:

- **`waitForPodsReady`:** Timeout fires at the right point in trace time for both explicit settings and Kueue's built-in `30m` default on newly deployed chambers with `--speedup > 1` (`--skip-chamber-deploy` keeps the chamber's existing timers). Pods also become `Ready` immediately unless the trace sets a startup delay, and control-plane latency counts against the compressed timeout. Do not use a compressed chamber to tune a `waitForPodsReady` value that is close to the real pod startup time.
- **Backoff:** `kueue-optimizer testrunner` scales the Kueue requeue backoff. It does not scale Kubernetes backoffs. A workload that fails and retries waits longer, in trace time, than it does in production.
- **Fair-sharing decay:** `kueue-optimizer testrunner` scales the `AdmissionFairSharing` half-life, but the sampling interval has a floor of `0.5s` of wall-clock time. Keep the scaled half-life well above that floor.
- **Preemption timing:** An eviction costs less than in production because pods terminate immediately. A re-admission costs more because control-plane latency does not shrink. Configurations with a high preemption rate show the largest bias and the largest run-to-run spread.

---

## Volatility & Accuracy Guide: Multi-Pod vs. Opt-In `--single-pod`

High speedup (`>= 36x–72x` on a `6h` trace) amplifies both internal control-plane latency and host-node scheduling jitter:

- **Default multi-pod mode (best portability, MultiKueue, and multi-node scaling):**
  - **Avoid `< 10m` (`>= 72x` on a `6h` trace) for scheduling metrics:** Before tuning, untuned multi-pod chambers at `5m (72x)` collapsed `Sec 5.4` saturation by `40%–64%` (`20%–45%` CV) and recovered only `15.7%` of the `sample-scrape` A/B delta. While the default control-plane tuning (RAM `etcd`, error-only logs, `GOGC=600`, K8s throughput flags) removes disk `fsync`, log, and GC bottlenecks in multi-pod mode as well, multi-pod components still traverse cross-node cluster networking and can experience cross-chamber pod co-location on busy clusters. Reserve **`15m–20m` (`18x–24x`)** for decision-grade runs and **`30m` (`12x`)** for tight wait-time CIs and bursty short-job traces.
- **Opt-in `--single-pod` mode (best high-speedup fidelity & repeatability on `>= 8`-vCPU / `>= 28 GiB` nodes):**
  - Guarantees `1:1` chamber-to-node isolation (`6,400m` CPU request prevents two chambers from sharing an `8`-vCPU node) and eliminates cross-node network hops (`127.0.0.1` loopback).
  - **At `5m` (`72x` on a `6h` trace, `n = 5`):** `Sec 5.4` CV tightens to **`1.4%–4.3%`** (`1.4%` on `sample-scrape` Option 1 vs. `19.0%` untuned single-pod and `25.6%` untuned multi-pod), recovering **`91.5%`** (`+25.25 ± 0.89 pp` SE) of the converged `30m` A/B delta (`+27.59 pp`). However, absolute `Sec 5.4` saturation still carries **`-11%` to `-12%`** downward bias on `sample-scrape` and **`-27.4%`** bias on bursty short-job GPU workloads, and eviction counts remain compressed (`~516` vs. `1,378` at `30m`). Use `5m` with `--single-pod` for **fast directional A/B screening**, not absolute utilization reporting.
  - **At `10m` (`36x` on a `6h` trace, `n = 5`):** Reaches **`-2.3%` to `-3.5%`** bias (`0.5%–1.0%` CV) on `sample-scrape` and recovers **`94.1%`** (`+25.97 ± 0.30 pp` SE) of the `30m` A/B delta, while cutting bursty GPU bias to **`-9.3%`** (`4.3%` CV). Suitable for decision-grade A/B comparisons on moderate-duration traces.
  - **At `30m` (`12x` on a `6h` trace):** Matches untuned `30m` parity within normal replicate variance (`|z| <= 1.1`), confirming the tuning preserves Kueue scheduling semantics (TAS, Fair Sharing, Preemption, webhooks, and all `12` integration frameworks remain unmodified).

---

## Recommended Chamber Duration & Speedup Advisory

Size each chamber's compressed wall-clock duration (`--duration = trace_span / --speedup`) and replicate count (`n`) to match your evaluation goal. The table below is calibrated for a **`6h` trace**; scale `--duration` proportionally for longer or shorter traces while keeping `--speedup` within the trace-content limits below:

| Goal | Default Multi-Pod (`6h` Trace) | Opt-In `--single-pod` (`6h` Trace) | Replicates (`n`) | Expected Fidelity & Trade-Off |
| :--- | :---: | :---: | :---: | :--- |
| **Smoke / wiring check only** | `<= 5m` (`>= 72x`) | `<= 5m` (`>= 72x`) | `1` | Verifies manifests, queues, and replay wiring only. |
| **Fast directional A/B screening** *(large gains `>= 10 pp`)* | **`10m`** (`<= 36x`) | **`5m`** (`<= 72x`) | `3` | `--single-pod` at `5m (72x)` reaches `1.4%–4.3%` CV and `91.5%` A/B delta recovery on `sample-scrape`, with `-11%` to `-27%` absolute saturation bias. |
| **Decision-grade A/B & macro saturation** | **`15m–20m`** (`18x–24x`) | **`10m–15m`** (`24x–36x`) | `3` | Best accuracy-per-minute default. `--single-pod` at `10m (36x)` achieves `0.5%–1.0%` CV and `-2.3%` to `-3.5%` bias on `sample-scrape` (`94.1%` A/B recovery) and `-9.3%` on bursty GPU traces. |
| **Tight precision, exact evictions & short-job/bursty validation** | **`30m`** (`12x`) | **`20m–30m`** (`12x–18x`) | `3` | Needed when absolute `Sec 5.4` bias must stay `< 5%` on bursty short-job traces or when comparing exact preemption/eviction counts (`reclaimWithinCohort: Any`). |

### Empirical Convergence & Jitter Profile (`6h` Traces, `12` Parallel Chambers)

| Duration (`--speedup`) | Baseline Multi-Pod `Sec 5.4` CV (Bias vs. `30m`) | Tuned `--single-pod` `Sec 5.4` CV (Bias vs. `30m`) | `sample-scrape` A/B Delta Recovery (`Base MP → Tuned SP`) |
| :--- | :---: | :---: | :---: |
| **`5m` (`72x`)** | `20.2%–44.7%` (`-41.5%` to `-64.0%`) | **`1.4%–4.3%`** (`-11.1%` to `-27.4%`) | `15.7%` (`±8.1 pp`) → **`91.5%`** (`+25.25 ± 0.89 pp`) |
| **`10m` (`36x`)** | `3.8%–9.1%` (`-8.9%` to `-22.3%`) | **`0.5%–4.3%`** (`-2.3%` to `-9.3%`) | `68.0%` (`±3.8 pp`) → **`94.1%`** (`+25.97 ± 0.30 pp`) |
| **`15m` (`24x`)** | `0.2%–3.4%` (`-5.0%` to `-7.2%`) | `<= 2%–3%` | `91.5%` (`±1.4 pp`) → `>= 95%` |
| **`30m` (`12x`, Ref)** | `0.6%–1.3%` (`-1.2%` to `-1.8%`) | **`0.3%–2.6%`** (`-1.7%` to `+1.9%`) | `98.6%` (`±0.6 pp`) → **`96.0%–100.0%`** |

*Note: Even at `30m (12x)`, absolute eviction counts on aggressive preemption policies (`reclaimWithinCohort: Any`) continue drifting upward (`~516 → 836 → 1,378` across `5m → 10m → 30m` on `sample-scrape` baseline) because more real wall-clock scheduling cycles occur per workload duration.*

---

## Scaling Chamber CPU & Memory by Test Dimensions

A chamber's **CPU demand** is governed primarily by the **compressed pod and object churn rate** (`pods/s = raw_pods/s × speedup`), whereas its **memory demand** is governed primarily by **cluster size (`N_nodes`) and cumulative retained objects (`N_workloads`, `N_pods`)** — because `kueue-optimizer testrunner` strips `ttlSecondsAfterFinished` so finished workloads/pods remain queryable for the end-of-run `Section 5.4` saturation snapshot, and both `etcd` (`tmpfs`) and `kube-apiserver` watch caches hold them in RAM.

### Sizing Matrix by Test Dimensions

Use the table below to size host nodes, select `--resource-profile` / per-component overrides, and pick between default multi-pod and opt-in `--single-pod`:

| Scale Tier | Nodes (`N`) | Workloads (Cumulative) | Cumulative Pods | Compressed Creation Rate (`pods/s`) | Recommended Host Budget / Chamber | Recommended CLI Profiles & Topology |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **Tiny / CI / Self-Tests** *(e.g. `demo`, `st01–st101`, `kind`)* | `<= 50` | `<= 250` | `<= 1,000` | `<= 5 pods/s` | **`2–4 vCPU`, `4–8 GiB` RAM** *(actual: `0.5–1.5 vCPU`, `1–2.5 GiB`)* | `--resource-profile small` (`0.75 vCPU / 1.19 GiB` multi-pod; `0.85 vCPU / 1.31 GiB` with `--single-pod`) |
| **Medium Benchmarks** *(e.g. `sample-scrape`: `320` nodes, `4k` WLs)* | `50–500` | `250–5,000` | `1,000–25,000` | `5–30 pods/s` *(burst `<= 120`)* | **`8 vCPU`, `28–32 GiB` RAM** *(actual: `3.5–5.9 vCPU`, `12–18 GiB`)* | Default profile (`--resource-profile default`). Add `--single-pod` on dedicated `8`-vCPU / `32 GiB` nodes (`e2-standard-8`) for highest repeatability |
| **Large / High-Burst Traces** | `500–2,000` | `5,000–15,000` | `25,000–80,000` | `30–60 pods/s` *(burst `<= 200`)* | **`16 vCPU`, `48–64 GiB` RAM** *(actual: `8–12 vCPU`, `22–36 GiB`)* | `--apiserver-resource-profile large` (`18GiB` `GOMEMLIMIT`), `--etcd-resource-profile large`, `--kueue-resource-profile large`; or halve `--speedup` to stay on `8`-vCPU nodes |
| **Fleet-Scale Topologies** *(wide queues, multi-level TAS)* | `2,000–7,000+` | `10,000–30,000+` | `80,000–250,000+` | Keep **`<= 40 pods/s`** via lower `--speedup` (`<= 12x–18x`) | **`24–32 vCPU`, `64–128 GiB` RAM** *(or spread across multiple `16`-vCPU nodes)* | **Multi-pod mode** (spreads `apiserver`, `etcd`, and `kueue` across nodes via anti-affinity) + `--apiserver-resource-profile xlarge` (`26GiB` `GOMEMLIMIT`), `--etcd-resource-profile xlarge`, `--kueue-resource-profile xlarge` |

### Quick Sizing Formulas & Memory Accounting

Before launching a new trace (inspect its node, workload, and pod totals first with `./bin/kueue-optimizer testrunner <dir> --dry-run`):

1. **Estimated Peak CPU per Chamber (`vCPU`):**
   ```text
   peak_vCPU ≈ max(1.0,  0.8  +  0.12 * avg_pods_per_sec  +  0.04 * peak_pods_per_sec  +  0.0005 * N_nodes)
   ```
   - Target **`<= 75%` host-node CPU utilization** (`~6.0 vCPU` on an `8`-vCPU node, `~12 vCPU` on a `16`-vCPU node).
   - **Fastest lever when CPU-bound:** Halving `--speedup` cuts `pods/s` and peak control-plane CPU roughly in half without changing host infrastructure.
   - **Per-component CPU split under load:** Typically `kube-apiserver` consumes `~45%–55%`, `kueue` `~15%–25%`, `jobset` `~10%–15%`, `kube-controller-manager` `~6%–10%` (after controller trimming), `etcd` `~5%–8%`, and `kube-scheduler` + `kwok-controller` + `testrunner` + `prometheus` combined `~10%`.

2. **Estimated Peak RAM per Chamber (`GiB`, under default `GOGC=600` + `tmpfs` `etcd`):**
   ```text
   peak_RAM_GiB ≈ 2.5  +  0.002 * N_nodes  +  0.0004 * N_retained_pods  +  0.001 * N_workloads
   ```
   *(Subject to the default `21.0 GiB` combined `GOMEMLIMIT` soft ceiling across Go containers plus active `etcd` `tmpfs` and Prometheus TSDB; `tmpfs` and `GOGC` allocate memory lazily, so small traces stay at `1–2.5 GiB`.)*
   - **Per `+1,000` simulated KWOK nodes:** add `~1.5–2.5 GiB` RAM and `~0.5 vCPU` (node leases, apiserver watch cache, and Kueue cluster snapshots).
   - **Per `+10,000` cumulative retained pods (`Sec 5.4`):** add `~3–5 GiB` RAM across `etcd` `tmpfs` (`~0.3–0.6 GiB` at `10k–25k` pods; `--etcd-resource-profile large` / `xlarge` automatically scales `etcd-data` `sizeLimit` to `9Gi` / `12Gi` and `--quota-backend-bytes` to `8GiB` / `10GiB` alongside `GOMEMLIMIT`), `kube-apiserver` watch cache, and controller informer caches.
   - **Prometheus TSDB (`emptyDir: { medium: Memory, sizeLimit: 2Gi }`):** `~50–150 MiB` for `<= 20` `ClusterQueue`s; budget `~300–800 MiB` for `100+` `ClusterQueue`s with `2s` scraping.
   - **Per-chamber `kwok-registry` (`tmpfs` `3584Mi` default):** `0 MiB` for remote images; add `~150–300 MiB` per locally built/pushed Kueue image.
   - **If host nodes have `< 24 GiB` allocatable RAM:** Use `--apiserver-resource-profile small` (drops `apiserver` `GOMEMLIMIT` to `3GiB`), or reduce `GOGC` from `600` to `200–400` in custom overlays; for `kind` / `<= 8 GiB` nodes, pass `--resource-profile small` and keep workloads small.

3. **When to Choose Default Multi-Pod vs. Opt-In `--single-pod`:**
   - **Use default multi-pod** when: running on smaller/heterogeneous nodes (`< 8` vCPU or `< 28 GiB` RAM per node), running **MultiKueue** federations (required for worker outage tests that scale `kwok-kube-apiserver` independently), hot-swapping local `kwok-registry` images onto a live chamber (`--skip-chamber-deploy`), or running **fleet-scale traces** whose `apiserver` + `etcd` + `kueue` exceed a single host node's CPU/RAM (anti-affinity spreads them across nodes automatically).
   - **Use opt-in `--single-pod`** when: running high-speedup single-cluster A/B experiments (`5m–15m` / `24x–72x`) on dedicated **`>= 8`-vCPU / `>= 28 GiB`-RAM** host nodes running Kubernetes `>= 1.29` (GA Native Sidecars) and you want guaranteed `1:1` node isolation and minimal run-to-run jitter.

---

## Adjusting `--speedup` to Your Trace Content & Host Hygiene

Pick the lowest `--speedup` (`S`) permitted by all four constraints below:

1. **Job duration (`execution-time.json`):** Keep compressed harmonic-mean job duration `HM_dur / S >= 15s` for screening and **`>= 25s`** for decision-grade runs, and keep the shortest jobs `min_dur / S >= 2.5s–5s` (well above the `0.1s` floor). Short-job traces (harmonic mean `< 5m`) benefit from **`20m–30m` chambers (`12x–18x`)** on a `6h` trace; uniform long-job traces (median `>= 45m`) converge faster (`10m–15m` / `24x–36x`) if arrival bursts stay bounded.
2. **Workload & pod arrival rate (`workflows.json`):** Keep average compressed creation rates below **`~6.5 WLs/s`** (`<= 4.5 WLs/s` decision-grade) and **`~35 pods/s`** (`<= 20 pods/s` decision-grade), and peak 5-minute burst rates below **`~140 pods/s`** (`<= 90 pods/s` decision-grade) on `8`-vCPU nodes. Large-gang workloads (`20–40+` pods per workload) or `4x–5x` burst waves saturate the chamber API server at much lower workload counts — either lower `--speedup` or move up a tier in the sizing matrix above.
3. **Host-cluster parallelism & autoscaler hygiene:** Budget `1` `default`-profile chamber per dedicated `8`-vCPU / `32 GiB` host node (`6,885m` multi-pod or `6,400m` single-pod CPU request per chamber). Under `1:1` isolation (`12` parallel `--single-pod` chambers on `12` `e2-standard-8` nodes), steady-state cluster load averaged `45.8%` CPU (`0%` `>= 95%` host spikes) and `42.6%` RAM (`55.8%` peak) with zero OOMs or retries. Assign unique `--port` values so ephemeral `kwok-registry` `NodePort`s never collide; all chamber host Pods set `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"` to prevent Cluster Autoscaler evictions mid-run.
4. **Post-run sanity check (`--metrics-json-out`):** Save structured metrics with `--metrics-json-out` and verify:
   - **`warnings` is empty** (`0` Prometheus scrape, placement, or clock anomalies).
   - **Lifecycle gap** (`Sec 5.1` average quota utilization minus estimated running pod fraction) stays within **`<= 5–8 pp`** on converged uniform-pod runs (`> 15 pp` indicates compression distortion or host contention; short-job multi-pod traces can legitimately show negative gaps when pod teardown overlaps rapid quota release).
   - **Status poll cadence** stays near the `3.0s` target (`3.0s–3.3s` on healthy `10m–30m` runs; sustained `> 4.5s` indicates API or host saturation).
   - **Eval-window clock overrun** stays **`< 0.5%`** (sustained `> 1%` signals host contention or driver stalls).
   - Compare **`Sec 5.2b` exact first-admission waits** alongside `Sec 5.2` Prometheus histogram waits when short-duration workloads are affected by histogram bucket quantization, and run a `2`-point check (`S` vs. `S/2`) whenever onboarding a new trace family.
