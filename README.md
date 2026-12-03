# kueue-optimizer

A fast, isolated sandbox for testing, benchmarking, and optimizing Kubernetes [Kueue](https://kueue.sigs.k8s.io/), [JobSet](https://jobset.sigs.k8s.io/), Topology-Aware Scheduling (TAS), and MultiKueue — **built to be driven by an AI coding agent such as Gemini CLI, Antigravity, or Claude Code**.

Instead of experimenting on a live GPU/TPU cluster or waiting hours for real jobs to finish, `kueue-optimizer` spins up self-contained **`kueue-optimizer` chambers** inside an existing Kubernetes cluster. Each chamber runs **real** Kueue and JobSet controllers on top of simulated KWOK nodes, replays real (optionally anonymized) or synthetic cluster traffic in accelerated time, and measures quota utilization, wait times, evictions, and effective saturation (goodput).

> **Looking for architecture specs, exact container images, directory layout, per-chamber sizing, or manual CLI flags?** See [`DETAILS.md`](DETAILS.md) and [`TESTRUNNER.md`](TESTRUNNER.md).

---

## Built for AI Coding Agents (Prompt-Driven Workflow)

`kueue-optimizer` is meant to be used with **Gemini CLI**, **Antigravity**, or **Claude Code** running on top of this repository. You describe what you want to test or optimize in plain English; the agent uses the repository's built-in [`AGENTS.md`](AGENTS.md) instructions and [`skills/`](skills/) (`chamber-evaluation`, `generate-testscenario`, `multikueue-chambers`) to:

1. Stand up separate, isolated `kueue-optimizer` chambers for each arm so Prometheus counters and controller state never bleed between runs.
2. Replay your scenario (single-cluster or MultiKueue) with controlled single-variable changes.
3. Build and load experimental Kueue source patches into each chamber's ephemeral in-memory registry (`kwok-registry`) without pushing to external registries.
4. Read and compare the aggregated metrics report (quota utilization, queue wait times by priority, evictions/reclaims, and uninterrupted effective saturation), highlight regressions and trade-offs, and propose the next iteration.
5. Clean up every chamber namespace when finished.

---

## What You Can Do

| Use Case | What It Covers |
| :--- | :--- |
| **Compare Kueue policies (side-by-side testing)** | Test different configurations in parallel isolated chambers — quota allocation, preemption settings, configurable preemptions, fair-sharing weights, `borrowingLimit` / `lendingLimit`, queueing strategies, and other queue or controller settings. |
| **Scrape and replay production traces** | Use the built-in read-only `cluster-scraper` to capture a live cluster into a 3-file trace bundle (`infra.json`, `workflows.json`, `execution-time.json`). Keep all scheduling details intact for internal analysis, or enable anonymization (`--hash-names` / `--full-anonymization`) when sharing traces externally. Replay accelerated without real accelerators — for example, a **12-hour trace in ~20 minutes** (`--speedup`). |
| **Iteratively optimize a target metric with agents** | Let an AI agent explore what improves a specific metric on your cluster — for example, lowering the preemption rate by proposing multiple configuration options and evaluating each of them against your production scrape in isolated chambers. |
| **Certify a new version of Kueue** | Validate an upcoming Kueue release against your own environment and traffic trace to confirm it introduces no regressions compared to your previously used version. |
| **Test custom Kueue code changes** | Prototype a scheduler or preemption patch in a local `./kueue` checkout and benchmark it head-to-head against upstream Kueue using the per-chamber in-memory registry. |
| **Evaluate MultiKueue federations** | Spin up 1 management chamber + `N` worker chambers in the same host cluster to test cross-cluster dispatching, heterogeneous worker pools, preemption, and worker outages. |

---

## From Production Cluster to Replayable Chamber

A trace is a portable directory of three JSON Lines files captured by the read-only Go `cluster-scraper` (or generated synthetically):

- **`infra.json`** — Nodes, namespaces, topologies, resource flavors, cohorts, queues, optional Kueue `Configuration`, node failures, and initial `t0` running pods.
- **`workflows.json`** — Workload arrivals and lifecycle updates (`JobSet`, `Job`, `Deployment`, `PodGroup`, `RayJob`, `RayCluster`, `LeaderWorkerSet`, `Pod`).
- **`execution-time.json`** — Observed admission and full or interrupted execution durations so simulated pods run for realistic lengths.

---

## Getting Started (Prompt-Driven)

### 1. Prepare Your Tools

- **`kubectl`**, **`python3` (3.12+)** with **`PyYAML`**, **`openssl`**, and **`go`** (to build `cluster-scraper`). See [`DETAILS.md#prerequisites`](DETAILS.md#prerequisites) for exact versions and optional tools (`docker`, `ruff`).
- **An AI coding agent** — **Gemini CLI**, **Antigravity**, or **Claude Code**.

### 2. Clone the Repo & Scrape a Cluster Trace

Clone the repository, point `kubectl` at the cluster you want to analyze (read-only RBAC is sufficient; see [`scraper/README.md`](scraper/README.md)), and capture a trace into `testscenarios/my-trace/` (or skip this step and start with `testscenarios/demo`):

```bash
git clone <repo-url>
cd kueue-optimizer

make scraper-build

# Run detached in the background so the capture survives SSH/terminal disconnects
# (log and PID files stay outside --output-dir; increase --duration, e.g. 12h, for longer traces):
nohup ./scraper/cluster-scraper \
  --duration 1h \
  --output-dir ./testscenarios/my-trace \
  > /tmp/cluster-scraper.log 2>&1 < /dev/null &
echo $! > /tmp/cluster-scraper.pid

# Optional: anonymize workloads, queues, cohorts, flavors, and tenant namespaces for external sharing
# (keep the local dictionary file outside --output-dir):
# nohup ./scraper/cluster-scraper \
#   --duration 1h \
#   --full-anonymization \
#   --dictionary-file /tmp/anon-dict.txt \
#   --output-dir ./testscenarios/my-trace \
#   > /tmp/cluster-scraper.log 2>&1 < /dev/null &
# echo $! > /tmp/cluster-scraper.pid

# Monitor progress or check status (to stop early and flush cleanly, use SIGTERM — not kill -9):
tail -f /tmp/cluster-scraper.log
# ps -p "$(cat /tmp/cluster-scraper.pid)"
# kill -TERM "$(cat /tmp/cluster-scraper.pid)"

# Once the scraper exits, generate the scenario summary README:
python3 deploy/scripts/generate_scenario_readme.py ./testscenarios/my-trace
```

### 3. Set Up a Host Cluster for Chambers

Create or select a **separate, CPU-only host Kubernetes cluster** (do not run chambers on your production cluster; no real GPUs or TPUs are needed) and switch your `kubectl` context to it:

- Ensure your user/context can create and delete namespaces and workloads on the host cluster.
- Size the host cluster for the number of chambers you want to run in parallel — budget **`~8 vCPU` and `~12 GiB` RAM per concurrent chamber** (up to `8` concurrent chambers; exact `deploy/base/*.yaml` requests are listed in [`DETAILS.md#prerequisites`](DETAILS.md#prerequisites)). For example, running 4 parallel chambers works well on a `32+ vCPU / 48+ GiB` cluster (or an autoscaling node pool).

### 4. Launch Your Agent & Prompt It

Start **Gemini CLI**, **Antigravity**, or **Claude Code** inside `kueue-optimizer/`. The agent automatically reads [`AGENTS.md`](AGENTS.md) and discovers the workflows under [`skills/`](skills/).

Then describe your optimization goal in plain English — for example:

> "Using `testscenarios/my-trace`, reduce the number of preemptions by changing the Kueue configuration (such as quota allocation, borrowing/lending limits, fair-sharing weights, or preemption settings) or introducing a preemption configuration, while keeping or lowering the wait time for the highest-priority jobs and keeping cluster saturation. Evaluate each candidate side by side against the baseline in separate isolated chambers, summarize the metrics and trade-offs, and provide the resulting YAML diff."

### Optional: Running Directly Without an Agent

Every underlying script also works directly from the command line. For example:

```bash
# Offline structural check (no cluster needed):
python3 deploy/scripts/testrunner.py testscenarios/demo --dry-run

# Deploy a chamber, replay at 2x speed, print Sections 5.1–5.4, and clean up:
python3 deploy/scripts/testrunner.py testscenarios/demo --namespace kueue-optimizer-chamber-demo --port 16450 --speedup 2
```

See [`DETAILS.md#manual-cli--makefile-workflows`](DETAILS.md#manual-cli--makefile-workflows) for custom Kueue builds, MultiKueue runs, live scraping, and test/drift-check commands.

---

## Documentation Map

| Document | Contents |
| :--- | :--- |
| [`DETAILS.md`](DETAILS.md) | Chamber architecture & container images, full directory layout, exact host prerequisites & per-chamber sizing, and full manual CLI / `Makefile` workflows |
| [`TESTRUNNER.md`](TESTRUNNER.md) | Complete `testrunner.py` CLI flags, controller-config precedence, `2s` auto-scrape behavior, and how to read report Sections `5.1`–`5.4` |
| [`scraper/README.md`](scraper/README.md) | Live cluster trace scraper usage, CLI flags, anonymization options, and read-only RBAC |
| [`scraper/SCRAPER-SCHEMA.md`](scraper/SCRAPER-SCHEMA.md) | Field-by-field JSON Lines specification for `infra.json`, `workflows.json`, and `execution-time.json` |
| [`AGENTS.md`](AGENTS.md) | Repository engineering rules and AI agent guidelines |
| [`skills/`](skills/) | Agent workflows: [`chamber-evaluation`](skills/chamber-evaluation/SKILL.md), [`generate-testscenario`](skills/generate-testscenario/SKILL.md), and [`multikueue-chambers`](skills/multikueue-chambers/SKILL.md) |
| [`testscenarios/self-tests/README.md`](testscenarios/self-tests/README.md) | 98-scenario deterministic single-cluster self-test suite (`st01`–`st98`) |
| [`testscenarios/self-test-multikueue/README.md`](testscenarios/self-test-multikueue/README.md) | 30-scenario deterministic MultiKueue self-test suite (`mk01`–`mk30`) |

---

## Contributing

This project is licensed under the [Apache 2.0 License](LICENSE).

We welcome contributions! Please see [docs/contributing.md](docs/contributing.md) for more information.

We follow [Google's Open Source Community Guidelines](https://opensource.google.com/conduct/).

## Disclaimer

This is not an officially supported Google product.

This project is not eligible for the Google Open Source Software Vulnerability Rewards Program.
