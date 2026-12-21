# kueue-optimizer

A fast, isolated sandbox for testing, benchmarking, and optimizing Kubernetes [Kueue](https://kueue.sigs.k8s.io/), [JobSet](https://jobset.sigs.k8s.io/), Topology-Aware Scheduling (TAS), and MultiKueue — **built to be driven by an AI coding agent such as Gemini CLI, Antigravity, or Claude Code**.

Instead of experimenting on a live GPU/TPU cluster or waiting hours for real jobs to finish, `kueue-optimizer` spins up self-contained **`kueue-optimizer` chambers** inside an existing Kubernetes cluster. Each chamber runs **real** Kueue and JobSet controllers on top of simulated KWOK nodes, replays real (optionally anonymized) or synthetic cluster traffic in accelerated time, and measures quota utilization, wait times, evictions, and effective saturation (goodput).

> **Looking for architecture specs, exact container images, directory layout, per-chamber sizing, or manual CLI flags?** See [`DETAILS.md`](DETAILS.md) and [`TESTRUNNER.md`](TESTRUNNER.md).

---

## Reproducibility and Time-Compression Limits

Chamber results have three limits:

- **Results are reproducible within a spread. They are not deterministic.** Each chamber runs real Kubernetes, Kueue, and JobSet controllers, so two replays of the same trace give different numbers. In the tracked `20261219` sample experiment (`24x`, `--single-pod`), `n = 3` replicates per arm differed by `0.39`–`1.92` percentage points of effective saturation, and higher speedups or multi-pod cross-node jitter widen that spread further.
- **The realistic speedup is about `18x`–`36x`.** On a typical `6h` trace, `18x`–`24x` (`15`–`20` minutes in default multi-pod mode) or `24x`–`36x` (`10`–`15` minutes with `--single-pod`) supports decision-grade comparisons. `36x` (`10` minutes multi-pod) or `72x` (`5` minutes `--single-pod`, which carries `-11%` to `-27%` absolute saturation bias) is a fast screening ceiling for large differences. Faster replays only show that the wiring works.
- **`--speedup` does not compress every timer.** It scales trace arrivals, job durations, Kueue `waitForPodsReady` timers (including Kueue's built-in defaults when deploying a chamber), and explicitly configured `AdmissionFairSharing` and MultiKueue timers. Kubernetes backoffs, pod startup and deletion, and control-plane latency stay in wall-clock time. This distorts `waitForPodsReady`, backoff, fair-sharing decay, and preemption timing more as `--speedup` grows.

Run at least `3` replicates per arm, and treat a difference inside the run-to-run spread as inconclusive. [`SPEEDUP.md`](SPEEDUP.md) has the measurements, the list of scaled and unscaled timers, opt-in `--single-pod` guidance, chamber CPU/RAM sizing rules, and the rules for `--duration` and `--speedup`.

---

## Built for AI Coding Agents (Prompt-Driven Workflow)

`kueue-optimizer` is meant to be used with **Gemini CLI**, **Antigravity**, or **Claude Code** running on top of this repository. You describe what you want to test or optimize in plain English; the agent uses the repository's built-in [`AGENTS.md`](AGENTS.md) instructions and [`skills/`](skills/) (`chamber-evaluation`, `generate-testscenario`, `multikueue-chambers`) to:

1. Stand up separate, isolated `kueue-optimizer` chambers for each arm so Prometheus counters and controller state never bleed between runs.
2. Replay your scenario with controlled single-variable changes.
3. Build and load experimental Kueue source patches into each chamber's ephemeral in-memory registry (`kwok-registry`) without pushing to external registries.
4. Read and compare the aggregated metrics report (quota utilization, queue wait times by priority, evictions/reclaims, and uninterrupted effective saturation), highlight regressions and trade-offs, and propose the next iteration.
5. Stage the results under gitignored [`my-experiments/`](my-experiments/README.md) (`my-experiments/<YYYYMMDD>-<slug>/`) with audience-tailored reports, failed-iteration notes, pinned versions, deployable YAML artifacts, and self-contained patches (leaving `deploy/` and `kueue/` clean).
6. Clean up every chamber namespace when finished.

---

## What You Can Do

| Use Case | What It Covers |
| :--- | :--- |
| **Compare Kueue policies (side-by-side testing)** | Test different configurations in parallel isolated chambers — quota allocation, preemption settings, fair-sharing weights, `borrowingLimit` / `lendingLimit`, queueing strategies, and other queue or controller settings. |
| **Scrape and replay production traces** | Use the built-in read-only `cluster-scraper` to capture a live cluster into a 3-file trace bundle (`infra.json`, `workflows.json`, `execution-time.json`). Keep all scheduling details intact for internal analysis, or enable anonymization (`--hash-names` / `--full-anonymization`) when sharing traces externally. Replay in compressed time without real accelerators. For example, a `6`-hour trace takes `15`–`20` minutes at decision-grade fidelity (`--speedup 18`–`24`) or about `10` minutes for coarse screening (`--speedup 36`). See [`SPEEDUP.md`](SPEEDUP.md). |
| **Iteratively optimize a target metric with agents** | Let an AI agent explore what improves a specific metric on your cluster — for example, lowering the preemption rate by proposing multiple configuration options and evaluating each of them against your production scrape in isolated chambers. |
| **Certify a new version of Kueue** | Validate an upcoming Kueue release against your own environment and traffic trace to confirm it introduces no regressions compared to your previously used version. |
| **Test custom Kueue code changes** | Prototype a scheduler or preemption patch in a local `./kueue` checkout and benchmark it head-to-head against upstream Kueue using the per-chamber in-memory registry. |
| **Test Kueue extension controllers (`AdmissionCheck`)** | Deploy custom or experimental `AdmissionCheck` controllers (along with their CRDs, virtual manifests, and optional local Docker images) alongside Kueue via `--extension` (`ChamberExtension`) to benchmark admission latency and preemption/re-admission behavior under replayed traces (see [`examples/extensions/mock-admission-check/`](examples/extensions/mock-admission-check/README.md)). |
| **Evaluate MultiKueue federations** | Spin up 1 management chamber + `N` worker chambers in the same host cluster to test cross-cluster dispatching, heterogeneous worker pools, preemption, and worker outages. |

---

## Traces & Experiments (Safe Local Workspaces)

Two top-level directories are ignored by Git (via [`.gitignore`](.gitignore)) so captured production data, private metrics, dictionaries, and experiment outputs do not leak accidentally. Note that `.gitignore` only prevents accidental Git commits: in the prompt-driven flow, the AI coding agent reads the trace files, so plaintext workload, queue, namespace, node, and topology names and labels are sent to the configured model provider. Scrape with `--full-anonymization` (keeping the local dictionary file outside `--output-dir`) whenever you do not want those identifiers sent to the model provider.

- **[`my-scrapes/`](my-scrapes/README.md) — Captured cluster traces:** A trace is a portable directory of three JSON Lines files captured by the read-only Go `cluster-scraper` (or generated synthetically):
  - **`infra.json`** — Nodes, namespaces, topologies, resource flavors, cohorts, queues, optional Kueue `Configuration` (including `managedJobsNamespaceSelector`), node failures, and initial `t0` running pods (with out-of-scope namespaces' pods summed into per-node `unmanaged-pods-<node>` aggregates in `infra-pods` carrying `aggregatedPodCount`).
  - **`workflows.json`** — Workload arrivals and lifecycle updates (`JobSet`, `Job`, `Deployment`, `PodGroup`, `RayJob`, `RayCluster`, `LeaderWorkerSet`, `Pod`).
  - **`execution-time.json`** — Observed admission and full or interrupted execution durations so simulated pods run for realistic lengths.
- **[`my-experiments/`](my-experiments/README.md) — Structured, reproducible experiments:** By default, agents stage every investigation in `my-experiments/<YYYYMMDD>-<short-kebab-slug>/` following [`my-experiments/AGENTS.md`](my-experiments/AGENTS.md) and [`my-experiments/_template/`](my-experiments/_template/README.md). Each experiment folder contains:
  - **Plain-language, critical reports** — `EXECUTIVE_SUMMARY.md` (leadership scorecard & trade-offs), `ENGINEER_SUMMARY.md` (mechanism, failed ideas & Day-2 ops), `DETAILED_REPORT.md` (full run tables & threats to validity), and a navigation `README.md`. Negative and inconclusive results are preserved alongside improvements, and all reported times, durations, and evaluation windows are published in **original (uncompressed) trace time** (`chamber_time × speedup` — e.g., completions over `6h` rather than `10 min`, and a `20s` wait rather than `1s` at `20x` speedup).
  - **Reproducibility files** — `SETUP.md`, pinned commits/images/flags in `config/versions.env`, complete manifests in `config/`, and self-contained patches (`kueue.patch` and optional `kueue-optimizer.patch`) so the main repository stays clean.
  - **Deployable `artifacts/`** — When recommending configuration options, numbered `kubectl apply`-ready YAML bundles (`artifacts/option-<N>-<slug>/`) and field-by-field `config-diff-vs-default.md` tables.

---

## Sample Experiment (End-to-End Example)

To see what a completed agent-driven optimization looks like without scraping a cluster first, browse the tracked example in **[`experiments/20261219-sample-scrape-optimization/`](experiments/20261219-sample-scrape-optimization/README.md)**, run against the synthetic 320-node (`20 × 16` cube, `1,280`-TPU v7x) benchmark in **[`testscenarios/sample-scrape/`](testscenarios/sample-scrape/README.md)** (`4,000` workloads, `10,964` pods over `6h` at `200%` offered load, `4` priority classes including multi-cube superslicing `herojob`s, `20` `ClusterQueue`s across `3` cohorts under `1` root cohort with Fair Sharing enabled). Note that `testscenarios/sample-scrape/` is a **synthetic benchmark configured with intentionally suboptimal baseline policies** (restrictive `0`–`50%` lending/borrowing caps, `reclaimWithinCohort: Any`, and inverted cohort weights); the gains below show repairing those misconfigurations rather than expected uplift on an already well-tuned production cluster.

Over `20` isolated `--single-pod` `kueue-optimizer` chambers (`2` waves × `10` parallel runs, `1:1` host-node isolation, pure declarative YAML edits with zero Kueue Go code changes) — each evaluating the full **`6h` trace** in `15m` wall clock (`--speedup 24 --duration 15m --scrape-interval 10s`, `0` warnings across all `20` runs) — the study evaluated `n = 3` replicates for Baseline and Options `1–4` alongside `5` single-factor and `AdmissionFairSharing` ablations. All metrics below are reported on the original `6h` trace timescale:

- **Baseline (`testscenarios/sample-scrape`, `n = 3`):** `55.93% ± 0.57%` effective TPU saturation, `1,221.0` completed workloads (in `6h`), `987.7` evictions (`65.7` on `herojob`, `59.0` on `high`), `0.3` uninterrupted `herojob`s, `130.3` uninterrupted `high` workloads (`6.3m` admitted AVG wait), and `5` queues stuck at `P50 = 0%`.
- **Recommended default — [Option 1 (policy-only `StrictFIFO`, `n = 3`)](experiments/20261219-sample-scrape-optimization/artifacts/option-1-policy-only-strict-fifo/config-diff-vs-default.md):** `81.41% ± 0.88%` effective TPU saturation (`+25.48 pp`, `1.70 pp` spread), `1,781.7` completed workloads (`+45.9%` in `6h`), `28.0` evictions (`-97.2%`, `0` on `herojob` and `high`), `9.0` uninterrupted `herojob`s, `159.0` uninterrupted `high` workloads (`+22%`), and no nominal quota renegotiation — trading off `3` head-of-line-blocked hero queues (`P50 = 0%`) and higher admitted wait averages (`high` `11.2m` vs. `6.3m`, `low` `54.6m` vs. `24.6m`). Rebalancing quotas with `BestEffortFIFO` ([Option 2](experiments/20261219-sample-scrape-optimization/artifacts/option-2-rebalanced-classical-befifo/config-diff-vs-default.md)) eliminates all `P50 = 0%` queues (`83.38%`, `0.9432` Jain) at `432.0` evictions, while disabling preemption ([Option 4](experiments/20261219-sample-scrape-optimization/artifacts/option-4-zero-eviction-befifo/config-diff-vs-default.md)) reaches `87.70%` and `3,401` completions with `0` evictions but starves all `35/36` post-cold-start `herojob`s.
- **Start reading:** [`README.md`](experiments/20261219-sample-scrape-optimization/README.md) · [`EXECUTIVE_SUMMARY.md`](experiments/20261219-sample-scrape-optimization/EXECUTIVE_SUMMARY.md) · [`ENGINEER_SUMMARY.md`](experiments/20261219-sample-scrape-optimization/ENGINEER_SUMMARY.md) · [`DETAILED_REPORT.md`](experiments/20261219-sample-scrape-optimization/DETAILED_REPORT.md) · [`SETUP.md`](experiments/20261219-sample-scrape-optimization/SETUP.md) · [`artifacts/`](experiments/20261219-sample-scrape-optimization/artifacts/README.md)

---

## Getting Started (Prompt-Driven)

### 1. Prepare Your Tools

- **`kubectl`** and **`go` (`1.27.3+`)** (to build the unified `./bin/kueue-optimizer` CLI and `cluster-scraper`; pure-Go PKI requires zero `openssl` and zero Python). See [`DETAILS.md#prerequisites`](DETAILS.md#prerequisites) for exact versions and optional tools (`docker`).
- **An AI coding agent** — **Gemini CLI**, **Antigravity**, or **Claude Code**.

### 2. Clone the Repo & Scrape a Cluster Trace

Clone the repository, point `kubectl` at the cluster you want to analyze (read-only RBAC is sufficient; see [`scraper/README.md`](scraper/README.md)), and capture a trace into gitignored `my-scrapes/my-trace/` (or skip this step and start with `testscenarios/demo`):

```bash
git clone <repo-url>
cd kueue-optimizer

make build-cli scraper-build

# Run detached in the background so the capture survives SSH/terminal disconnects
# (log and PID files stay outside --output-dir; increase --duration, e.g. 12h, for longer traces):
nohup ./scraper/cluster-scraper \
  --duration 1h \
  --output-dir ./my-scrapes/my-trace \
  > /tmp/cluster-scraper.log 2>&1 < /dev/null &
echo $! > /tmp/cluster-scraper.pid

# Optional: anonymize workloads, queues, cohorts, flavors, nodes, topologies, nodepool/reservation labels, and tenant namespaces for external sharing
# (keep the local dictionary file outside --output-dir, e.g. in gitignored my-experiments/):
# nohup ./scraper/cluster-scraper \
#   --duration 1h \
#   --full-anonymization \
#   --dictionary-file ./my-experiments/my-trace-dict.txt \
#   --output-dir ./my-scrapes/my-trace \
#   > /tmp/cluster-scraper.log 2>&1 < /dev/null &
# echo $! > /tmp/cluster-scraper.pid

# Monitor progress or check status (to stop early and flush cleanly, use SIGTERM — not kill -9):
tail -f /tmp/cluster-scraper.log
# ps -p "$(cat /tmp/cluster-scraper.pid)"
# kill -TERM "$(cat /tmp/cluster-scraper.pid)"

# Once the scraper exits, generate the scenario summary README:
./bin/kueue-optimizer scenario-readme ./my-scrapes/my-trace
```

> **Longer captures (`12h`–`7d`)?** Deploy `cluster-scraper` directly **inside** the target Kubernetes cluster writing to a persistent disk (`PersistentVolumeClaim`) using [`scraper/Dockerfile`](scraper/Dockerfile) and [`scraper/deploy/`](scraper/deploy/README.md).

### 3. Set Up a Host Cluster for Chambers

Create or select a **separate, CPU-only host Kubernetes cluster** (do not run chambers on your production cluster; no real GPUs or TPUs are needed) and switch your `kubectl` context to it:

- Ensure your user/context can create and delete namespaces and workloads on the host cluster.
- Size the host cluster for your trace scale and concurrency — budget **`~8 vCPU` and `~28–32 GiB` RAM per concurrent medium-scale chamber** (`<= 500` nodes / `5,000` workloads under default memory-only `etcd` + `GOGC=600` tuning; pass `--resource-profile small` for smaller/CI hosts, or add `--single-pod` on dedicated `>= 8`-vCPU / `>= 28 GiB` nodes for `1:1` node isolation and minimal high-speedup jitter). See [`SPEEDUP.md#scaling-chamber-cpu--memory-by-test-dimensions`](SPEEDUP.md#scaling-chamber-cpu--memory-by-test-dimensions) and [`DETAILS.md#prerequisites`](DETAILS.md#prerequisites) for exact sizing formulas across trace sizes.

### 4. Launch Your Agent & Prompt It

Start **Gemini CLI**, **Antigravity**, or **Claude Code** inside `kueue-optimizer/`. Auto-discovery varies by tool (for example, Claude Code defaults to `CLAUDE.md`, Gemini CLI defaults to `GEMINI.md`, and nested `my-experiments/AGENTS.md` or top-level `skills/` may not load automatically at session start). If your agent does not load them automatically, tell it in your first message to read [`AGENTS.md`](AGENTS.md), [`my-experiments/AGENTS.md`](my-experiments/AGENTS.md), and the relevant workflow under [`skills/`](skills/).

Then describe your optimization goal in plain English — for example:

> "Using `my-scrapes/my-trace`, reduce the number of preemptions by changing the Kueue configuration (such as quota allocation, borrowing/lending limits, fair-sharing weights, or preemption settings), while keeping or lowering the wait time for the highest-priority jobs and keeping cluster saturation. Run up to 3 parallel chambers lasting 10 minutes each, spend up to 2 hours on optimization, and report progress every 15 minutes."

Once those instruction files are loaded, you don't need to spell out the evaluation plumbing in your prompt — guided by [`AGENTS.md`](AGENTS.md), [`my-experiments/AGENTS.md`](my-experiments/AGENTS.md), and [`skills/`](skills/), the agent automatically evaluates each candidate side by side against the baseline in separate isolated chambers, stages the full experiment (reports, failed attempts, trade-offs, pinned versions, and ready-to-apply YAML diffs) under `my-experiments/`, and cleans up the chamber namespaces when done.

### 5. Review the Experiment Output

When the agent finishes, open `my-experiments/<YYYYMMDD>-<slug>/`:

- Start with `README.md` and `EXECUTIVE_SUMMARY.md` for the metric scorecard, trade-offs, and simulation caveats.
- Read `ENGINEER_SUMMARY.md` for how the winning option works, what failed and why, and Day-2 operational notes (or `DETAILED_REPORT.md` for every chamber run).
- Inspect `artifacts/option-<N>-<slug>/` for standalone YAML manifests, `config-diff-vs-default.md`, and any option-specific `kueue.patch`.
- Use `SETUP.md` and `config/versions.env` to reproduce any run later.

Because both `my-scrapes/` and `my-experiments/<YYYYMMDD>-<slug>/` are gitignored, your traces, metrics, and dictionaries remain local and are protected from accidental commits.

### Optional: Running Directly Without an Agent

Every underlying subcommand also works directly from the command line via the unified Go CLI (`./bin/kueue-optimizer`). For example:

```bash
# Build the unified Go CLI binary (./bin/kueue-optimizer):
make build-cli

# Offline structural check (no cluster needed):
./bin/kueue-optimizer testrunner testscenarios/demo --dry-run

# Deploy a chamber, replay at 2x speed, print Sections 5.1–5.4, and clean up:
./bin/kueue-optimizer testrunner testscenarios/demo --namespace kueue-optimizer-chamber-demo --port 16450 --speedup 2
```

See [`DETAILS.md#manual-cli--makefile-workflows`](DETAILS.md#manual-cli--makefile-workflows) for custom Kueue builds, MultiKueue runs, live scraping, and test/drift-check commands.

---

## Documentation Map

| Document | Contents |
| :--- | :--- |
| [`DETAILS.md`](DETAILS.md) | Chamber architecture & container images, full directory layout, exact host prerequisites & per-chamber sizing, and full manual CLI / `Makefile` workflows |
| [`TESTRUNNER.md`](TESTRUNNER.md) | Complete `kueue-optimizer testrunner` & `metrics` CLI flags, controller-config precedence, `2s` auto-scrape behavior, and how to read report Sections `5.1`–`5.4` |
| [`SPEEDUP.md`](SPEEDUP.md) | Run-to-run reproducibility, scaled vs. wall-clock timers, volatility thresholds, recommended chamber durations and `--speedup` targets, opt-in `--single-pod` trade-offs, chamber CPU/RAM sizing by test dimensions, and post-run sanity checks |
| [`scraper/README.md`](scraper/README.md) | Live cluster trace scraper usage, CLI flags, anonymization options, and read-only RBAC |
| [`scraper/deploy/README.md`](scraper/deploy/README.md) | Deploying `cluster-scraper` inside a running Kubernetes cluster writing to a persistent disk (`Job`, `Deployment`, `--full-anonymization`, `copy-pod.yaml`, and chamber verification) |
| [`scraper/SCRAPER-SCHEMA.md`](scraper/SCRAPER-SCHEMA.md) | Field-by-field JSON Lines specification for `infra.json`, `workflows.json`, and `execution-time.json` |
| [`AGENTS.md`](AGENTS.md) | Repository engineering rules and AI agent guidelines |
| [`skills/`](skills/) | Agent workflows: [`chamber-evaluation`](skills/chamber-evaluation/SKILL.md), [`generate-testscenario`](skills/generate-testscenario/SKILL.md), and [`multikueue-chambers`](skills/multikueue-chambers/SKILL.md) |
| [`my-experiments/README.md`](my-experiments/README.md) | Default gitignored workspace, reproducibility standard ([`AGENTS.md`](my-experiments/AGENTS.md)), and `_template/` skeleton for staging experiments |
| [`my-scrapes/README.md`](my-scrapes/README.md) | Local gitignored workspace for captured cluster traces |
| [`experiments/20261219-sample-scrape-optimization/README.md`](experiments/20261219-sample-scrape-optimization/README.md) | Tracked end-to-end sample optimization experiment (`20` `15m` `--single-pod` chambers, `n=3` main arms, 3-tier reports, ablations & ready-to-apply YAML options) |
| [`testscenarios/sample-scrape/README.md`](testscenarios/sample-scrape/README.md) | Synthetic 320-node (`20 × 16`) TPU v7x benchmark trace used by the sample experiment (`4,000` workloads, `6h`, `200%` load) |
| [`testscenarios/self-tests/README.md`](testscenarios/self-tests/README.md) | 101-scenario deterministically generated single-cluster self-test suite (`st01`–`st101`) |
| [`testscenarios/self-test-multikueue/README.md`](testscenarios/self-test-multikueue/README.md) | 30-scenario deterministically generated MultiKueue self-test suite (`mk01`–`mk30`) |

---

## Contributing

This project is licensed under the [Apache 2.0 License](LICENSE).

We welcome contributions! Please see [docs/contributing.md](docs/contributing.md) for more information.

We follow [Google's Open Source Community Guidelines](https://opensource.google.com/conduct/).

## Disclaimer

This is not an officially supported Google product.

This project is not eligible for the Google Open Source Software Vulnerability Rewards Program.
