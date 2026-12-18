# `kueue-optimizer` Technical Details & Manual Reference

> Looking for a high-level overview, use cases, and prompt-driven usage with Gemini CLI, Antigravity, or Claude Code? Start with [`README.md`](README.md).

This document is the canonical reference for `kueue-optimizer`'s chamber architecture, container images, repository directory structure, host cluster prerequisites and per-chamber resource sizing, and manual CLI / `Makefile` workflows.

---

## Architecture

Every **`kueue-optimizer` chamber** runs a complete, isolated virtual cluster control plane inside a single host Kubernetes namespace (default: `kueue-optimizer-chamber-01`):

| Host Cluster Resource | Image | Role |
| :--- | :--- | :--- |
| `Deployment/kwok-registry` & `Service/kwok-registry` (`Service/registry`) | `mirror.gcr.io/library/registry:2` | Ephemeral per-chamber OCI Distribution v2 registry backed by kernel `tmpfs` RAM (`emptyDir: { medium: Memory, sizeLimit: 4Gi }`) on `NodePort 30500 + (port - 16443)` for isolated ad-hoc Kueue builds |
| `Deployment/kwok-etcd` & `Service/kwok-etcd` | `registry.k8s.io/etcd:3.6.10-0` | Backing datastore for `kwok-kube-apiserver` |
| `Deployment/kwok-kube-apiserver` & `Service/kwok-kube-apiserver` | `registry.k8s.io/kube-apiserver:v1.36.4` | Virtual cluster API server (`:6443`) |
| `Deployment/kwok-kube-controller-manager` | `registry.k8s.io/kube-controller-manager:v1.36.4` | Reconciles Deployments, ReplicaSets, Jobs, Pods, Namespaces, ServiceAccounts, and garbage collection inside the chamber |
| `Deployment/kwok-kube-scheduler` | `registry.k8s.io/kube-scheduler:v1.36.4` | Schedules Pods onto simulated KWOK `Node`s inside the chamber |
| `Deployment/kwok-controller` & `Service/kwok-controller` | `registry.k8s.io/kwok/kwok:v0.8.0` | Bootstraps KWOK CRDs, Node/Pod `Stage` rules (finite pods run for `kueue-optimizer.gke.io/pod-execution-time-seconds` and exit with code `0`; pods that fail first, for example on a failed node, stay `Failed`; finite `t0` pods start their countdown when the replay clock starts; serving pods carrying `kueue-optimizer.gke.io/long-running-pod: "true"` stay running until scaled down, upgraded, preempted, or deleted), and simulated `Node`s |
| `Deployment/jobset-controller-manager` & `Service/kwok-jobset` | `us-central1-docker.pkg.dev/k8s-staging-images/jobset/jobset:main` | Bootstraps JobSet CRDs and webhooks into `kwok-kube-apiserver`, then runs JobSet `/manager` |
| `Deployment/kueue-controller-manager` & `Service/kwok-kueue` | `us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue:main` | Bootstraps Kueue CRDs, visibility `APIService`, and webhooks into `kwok-kube-apiserver`, then runs Kueue `/manager` with Preemption-Based Fair Sharing enabled by default (`--no-fair-sharing` to switch to Classical Preemption, or any custom image pushed into the chamber's `kwok-registry`) |
| `Deployment/prometheus` & `Service/prometheus` (`Service/kwok-prometheus`) | `quay.io/prometheus/prometheus:v3.15.1` | Scrapes Kueue metrics (`https://kwok-kueue:8443/metrics`) and any configured `--extension` metrics targets every `10s` by default into an in-memory TSDB and exposes an HTTP query API (`:9090`). `testrunner.py` auto-selects `2s` for planned replays `<= 120s` on both single-chamber and MultiKueue scenario directories when neither `--scrape-interval` nor `PROMETHEUS_SCRAPE_INTERVAL` is set and `--skip-chamber-deploy` is not used (reused chambers keep their deployed interval; longer replays, `demo.py`, and `multikueue_demo.py` keep `10s`; see [`TESTRUNNER.md`](TESTRUNNER.md)) |
| Extension Deployments (`--extension`) | User-supplied (`kwok-registry` if local) | Optional single-cluster `ChamberExtension` controller Deployment(s) and Service(s) injected with `Secret/kwok-pki` (`KUBECONFIG=/etc/kubernetes/pki/kubeconfig`, `automountServiceAccountToken: false`), TLS certs, and CRD initContainers against `kwok-kube-apiserver` |

---

## Directory Structure

```text
.
├── .github/                                       # GitHub Actions CI & dependency automation
│   ├── actions/
│   │   ├── setup-kind/action.yml                  # Composite action installing pinned kind (SHA256-verified) & creating a cluster
│   │   └── setup-python-env/action.yml            # Composite action for Python 3.12 & pinned script dependencies
│   ├── dependabot.yml                             # Dependabot update configuration
│   └── workflows/
│       ├── ci.yml                                 # Tier 1 CI pipeline (unit tests, lint, vet & drift checks)
│       └── e2e-kind.yml                           # Tier 2 E2E CI pipeline on kind (single-cluster + scraper & MultiKueue 1+2)
├── .gitignore                                     # Ignore rules (local checkouts, PKI, kubeconfigs, my-experiments/*, my-scrapes/*)
├── AGENTS.md                                      # Repository engineering & AI agent instructions
├── DETAILS.md                                     # Architecture, directory structure, prerequisites & manual CLI reference
├── README.md                                      # Plain-language overview, use cases & prompt-driven guide
├── SPEEDUP.md                                     # Chamber duration & --speedup limits, scaled vs. wall-clock timers & run-to-run reproducibility
├── TESTRUNNER.md                                  # Reference guide for testrunner.py & kueue_metrics_report.py (Sections 5.1–5.4)
├── Makefile                                       # Chamber deployment, scenario replay, demo, scraper & test targets
├── LICENSE                                        # Apache 2.0 license
├── go.work                                        # Go workspace configuration (scraper/)
├── go.work.sum                                    # Go workspace dependency checksums
├── pyproject.toml                                 # Ruff lint & Python 3.12+ configuration
├── deploy/                                        # Chamber Kustomize manifests & Python orchestration tooling
│   ├── kustomization.yaml                         # Default entrypoint (namespace: kueue-optimizer-chamber-01 + sample queues)
│   ├── base/                                      # Core per-chamber control-plane manifests, configs & bootstrap CRDs
│   ├── overlays/with-sample-queues/               # Sample Namespace, ResourceFlavor, ClusterQueue & LocalQueue
│   └── scripts/
│       ├── chamber/                               # Shared chamber package (constants, parsers, YAML, PKI, manifests, extensions, upstream manifests, k8s client, registry, lifecycle, multikueue, scenario helpers, CLI)
│       ├── metrics/                               # Prometheus client, catalog, table formatting, Sections 5.1–5.3 aggregations, Section 5.4 saturation & MultiKueue fleet aggregation
│       ├── runner/                                # Scenario validation, single/MultiKueue loaders, per-chamber controller config, MultiKueue t0 bootstrap, cluster-scraper control, terminal outlines & timed replay engines
│       ├── scenario_readme/                       # Scenario analysis, histograms & Markdown README section renderers
│       ├── chamber_common.py                      # CLI entrypoint & backwards-compatible re-export facade for chamber/
│       ├── chamber_registry.py                    # Per-chamber in-memory OCI registry CLI (status/push/build-kueue/delete/gc)
│       ├── testrunner.py                          # End-to-end single & MultiKueue scenario replay & evaluation CLI entrypoint
│       ├── kueue_metrics_report.py                # Aggregated Prometheus & physical saturation reporter CLI (Sections 5.1–5.4)
│       ├── multikueue_metrics_report.py           # Aggregated MultiKueue worker fleet & management metrics reporter CLI
│       ├── demo.py                                # Synthetic 10-node, 20-JobSet smoke test & demo runner
│       ├── multikueue_demo.py                     # MultiKueue federation orchestrator & demo (1 manager + N workers x 8 nodes, 60 JobSets)
│       ├── generate_scenario_readme.py            # Auto-generates & drift-checks per-scenario README.md summaries (--all, --check, or single cluster dir)
│       ├── generate.sh                            # Regenerates embedded manifests from ./kwok, ./kueue, and ./jobset
│       ├── test_chamber_extensions.py             # Unit tests for ChamberExtension loading, AdmissionCheck preservation/attachment, PKI/Prometheus injection & dry-run
│       ├── test_chamber_orchestration.py          # Unit tests for chamber orchestration, PKI, YAML, signals & registry checks
│       ├── test_chamber_r2_fixes.py               # Regression tests for chamber lifecycle, k8s client, PKI, registry & MultiKueue demo fixes
│       ├── test_chamber_registry.py               # Unit tests for per-chamber OCI registry & NodePort allocation
│       ├── test_kueue_metrics_report.py           # Unit tests for Sections 5.1–5.4 metrics & saturation accounting
│       ├── test_loader.py                         # Focused unit tests for scenario loader invariants & time scaling
│       ├── test_loader_r2_fixes.py                # Regression tests for loader, MultiKueue loader, bootstrap, validation & controller config fixes
│       ├── test_metrics_r2_fixes.py               # Regression tests for saturation, aggregations, MultiKueue metrics & report CLI fixes
│       ├── test_multikueue.py                     # Unit tests for MultiKueue federation wiring, demo CLI & worker stats aggregation
│       ├── test_multikueue_testrunner.py          # Unit tests for MultiKueue testrunner loader, t0 bootstrap, replay & 30-scenario suite
│       ├── test_refactor_packages.py              # Unit tests for chamber, metrics, runner & scenario_readme package boundaries
│       ├── test_replay_reliability.py             # Unit tests for replay reliability, Node updates, fail-fast HTTP, signals & duration parsing
│       ├── test_replay_timing_and_health.py       # Unit tests for TTL/deadline scaling, FIFO tier spacing, t0 lag compensation & control-plane health
│       ├── test_testrunner_and_readme.py          # Unit tests for testrunner, generate_scenario_readme & shared helpers
│       └── test_tooling_r4_fixes.py               # Regression tests for scenario_readme, generator fixes & CI/Makefile drift guards
├── examples/                                      # Example ChamberExtension bundles and runnable extension setups
│   └── extensions/
│       └── mock-admission-check/                  # Self-contained mock AdmissionCheck CRD + controller + Prometheus metrics example
├── testscenarios/
│   ├── scenario_gen_common.py                     # Shared deterministic node, configuration, timestamp & JSONL builders across generators
│   ├── demo/                                      # Baseline 3-file scenario bundle (infra.json, workflows.json, execution-time.json, README.md, AGENTS.md)
│   ├── sample-scrape/                             # Synthetic 320-node (20x16) TPU v7x benchmark trace (4,000 workloads, 6h, 200% load, 20 CQs / 3 cohorts / 1 root cohort, Fair Sharing, superslicing) + generate_scenario.py, README.md & AGENTS.md
│   ├── self-tests/                                # 101-scenario deterministically generated self-test suite (st01–st101) & generators
│   │   ├── AGENTS.md                              # Paired cross-examination instructions for st01–st101
│   │   ├── README.md                              # Catalog & pairing matrix for all 101 self-test scenarios
│   │   ├── generate_self_test_suite.py            # Main generator & --check drift verifier (make self-tests / make self-tests-check)
│   │   ├── scale_scenarios.py                     # Scale & live-scraper scenario definitions (st46–st60)
│   │   ├── failure_preemption_scenarios.py        # Node failure, waitForPodsReady & partial-execution definitions (st61–st75)
│   │   ├── kueue_config_scenarios.py              # Declarative Kueue Configuration scenario definitions (st76–st80)
│   │   ├── deployment_scenarios.py                # Deployment lifecycle scraping/replay scenario definitions (st81–st90)
│   │   ├── hashing_scenarios.py                   # Anonymization & sensitive-data hashing (--hash-names) definitions (st91–st95)
│   │   ├── full_anonymization_scenarios.py        # Full infrastructure & queue anonymization (--full-anonymization) round-trip definitions (st96–st98)
│   │   ├── label_anonymization_scenarios.py       # Enhanced label allowlist & label-key anonymization (--hash-all-labels / --hash-label-keys) definitions (st99–st101)
│   │   └── st01-... .. st101-.../                 # Generated 3-file bundles + README.md + AGENTS.md per scenario
│   └── self-test-multikueue/                      # 30-scenario deterministically generated MultiKueue self-test suite (mk01–mk30) & generators
│       ├── AGENTS.md                              # Paired cross-examination instructions & 8-chamber concurrency guide for mk01–mk30
│       ├── README.md                              # Catalog & cluster topology index for all 30 MultiKueue scenarios
│       ├── generate_multikueue_self_test_suite.py # Main MultiKueue generator & --check drift verifier (make self-tests-multikueue)
│       ├── mk_advanced_scenarios.py               # Management preemption, TAS vs No-TAS, Fair Sharing & failure/scraper definitions (mk16–mk30)
│       ├── mk_helpers.py                          # Deterministic MultiKueue event builders (management/worker/t0/Pod/TAS/Configuration)
│       └── mk01-... .. mk30-.../                  # Generated 1+N cluster subdirectories + README.md + AGENTS.md per scenario
├── scraper/                                       # Live Kubernetes & Kueue cluster trace scraper & sanitizer (Go)
│   ├── .go-version                                # Pinned Go toolchain version for scraper/
│   ├── .dockerignore                              # Excludes local binaries, tests, docs & manifests from image builds
│   ├── Dockerfile                                 # Multi-stage static Go build -> distroless/static:nonroot container image
│   ├── go.mod                                     # Go module definition & dependencies
│   ├── go.sum                                     # Go module dependency checksums
│   ├── main.go                                    # CLI flags & entrypoint for cluster-scraper
│   ├── scraper.go                                 # Periodic + watch recorder, t0 barrier & workload/Deployment tracking
│   ├── sanitize.go                                # Spec/config sanitization & per-run HMAC-SHA256 anonymization
│   ├── types.go                                   # NDJSON event envelopes & payload types
│   ├── contract.json                              # Shared Go/Python schema contract (enums, system namespaces & leaked annotations)
│   ├── contract.go                                # Embedded contract.json loader for the Go scraper & sanitizer
│   ├── contract_test.go                           # Go parity tests against contract.json
│   ├── label_anonymization_test.go                # Go unit tests for label allowlist patterns, label-key hashing & nodeAffinity Gt/Lt validation
│   ├── scraper_test.go                            # Go unit tests for scraping, sanitization & anonymization
│   ├── deploy/                                    # In-cluster Kubernetes deployment manifests (Kustomize + PVC + least-privilege RBAC)
│   │   ├── README.md                              # In-cluster deployment, PVC export, anonymization & chamber verification guide
│   │   ├── kustomization.yaml                     # Default entrypoint (bounded Job + PVC + RBAC + Namespace)
│   │   ├── copy-pod.yaml                          # Read-only helper Pod for exporting traces off the PVC
│   │   ├── base/                                  # Namespace, ServiceAccount, read-only ClusterRole/Role & PersistentVolumeClaim
│   │   └── overlays/                              # Workload modes: job/, deployment/, and full-anonymization/
│   ├── README.md                                  # Scraper usage, CLI flags & read-only RBAC guide
│   └── SCRAPER-SCHEMA.md                          # Field-by-field JSON Lines schema specification
├── skills/                                        # Repository agent skills
│   ├── chamber-evaluation/SKILL.md                # Chamber execution, per-chamber registry & controlled A/B testing protocol
│   ├── generate-testscenario/SKILL.md             # Parametric scenario authoring & validation workflow
│   └── multikueue-chambers/SKILL.md               # MultiKueue multi-chamber federation setup & worker metrics aggregation
├── experiments/                                   # Tracked public sample experiments
│   └── 20261203-sample-scrape-optimization/       # End-to-end 20-chamber pure-config optimization of testscenarios/sample-scrape/ (3-tier reports, SETUP.md, config/ & artifacts/)
├── my-experiments/                                # Default gitignored workspace for user experiments & dictionaries (only README.md, AGENTS.md & _template/ tracked)
│   ├── AGENTS.md                                  # Experiment naming, patch isolation, version-pinning & critical reporting standard
│   ├── README.md                                  # Standard experiment folder structure, template index & reproduction workflow
│   └── _template/                                 # Starter skeleton copied into my-experiments/<YYYYMMDD>-<short-kebab-slug>/
│       ├── DETAILED_REPORT.md                     # Complete technical & quantitative report stub
│       ├── ENGINEER_SUMMARY.md                    # Technical guide & failed-ideas summary stub
│       ├── EXECUTIVE_SUMMARY.md                   # Leadership plain-language summary & scorecard stub
│       ├── README.md                              # Experiment overview & report-suite hub template
│       ├── SETUP.md                               # Step-by-step chamber reproduction runbook template
│       ├── kueue.patch                            # Patch header template against pinned upstream Kueue commit
│       └── config/
│           ├── experiment-config.yaml             # Example Kueue manifest template
│           └── versions.env                       # Pinned commit SHAs, container images/digests & testrunner parameters template
├── my-scrapes/                                    # Local gitignored space for scraped cluster traces (only README.md tracked)
│   └── README.md                                  # Placeholder documenting gitignore isolation
└── docs/
    └── contributing.md                            # Contribution guidelines & CLA instructions
```

---

## Prerequisites

- **`kubectl`** (`v1.30+` with built-in `kubectl kustomize`) configured against a host Kubernetes cluster (each chamber requests `6,885m` / `6.89 vCPU` and `10,366Mi` / `10.12 GiB` in `deploy/base/*.yaml`; budget `~8` vCPUs and `~12 GiB` free per concurrent chamber and keep at most `8` concurrent active chambers total. On smaller host clusters such as local `kind` or 4-vCPU CI runners, pass `--resource-profile small` or set `CHAMBER_RESOURCE_PROFILE=small` to scale per-chamber requests down to `750m` / `0.75 vCPU` and `1,216Mi` / `1.19 GiB` while keeping full container limits).
- **`python3`** (`3.12+`) with **`PyYAML`** (`pip install pyyaml`, required by `deploy/scripts/`), and **`openssl`** (used to generate ephemeral per-chamber TLS PKI at deploy time).
- **`go`** (`1.27.3+`, optional — required when building/testing/vetting `scraper/` or building custom Kueue binaries), **`ruff`** (optional — used by `make lint` / `make check` for Python linting under `deploy/scripts/` and `testscenarios/`, `pip install ruff`), and **`docker`** (optional — required only when pushing custom Kueue images to a chamber's in-memory `kwok-registry`).

---

## Manual CLI & `Makefile` Workflows

All workflows below are invoked automatically when you drive the repository through an AI coding agent (Gemini CLI, Antigravity, or Claude Code), and can also be run directly from the shell. For complete CLI flags, controller-config precedence, and metrics interpretation, see [`TESTRUNNER.md`](TESTRUNNER.md).

### 1. Replay a 3-File Scenario Bundle (`deploy/scripts/testrunner.py`)

`deploy/scripts/testrunner.py` deploys an isolated **`kueue-optimizer` chamber**, recreates the cluster topology and queues from `infra.json`, replays `workflows.json` with durations from `execution-time.json`, prints the **Sections `5.1`–`5.4`** evaluation report via `deploy/scripts/kueue_metrics_report.py`, and cleans up the chamber namespace automatically:

```bash
# Inspect scenario timeline, node capacity, and queue hierarchy offline (no cluster needed):
python3 deploy/scripts/testrunner.py testscenarios/demo --dry-run

# Deploy an isolated chamber, replay testscenarios/demo at 2x speedup, evaluate, and clean up:
python3 deploy/scripts/testrunner.py testscenarios/demo \
  --namespace kueue-optimizer-chamber-demo \
  --port 16450 \
  --speedup 2

# Compare StrictFIFO (Arm A) vs. BestEffortFIFO (Arm B) in separate isolated chambers:
python3 deploy/scripts/testrunner.py testscenarios/demo \
  --namespace kueue-optimizer-chamber-arm-a --port 16451 --speedup 2 --strict-fifo

python3 deploy/scripts/testrunner.py testscenarios/demo \
  --namespace kueue-optimizer-chamber-arm-b --port 16452 --speedup 2 --best-effort-fifo
```

### 2. Evaluate Custom or Patched Kueue Builds via Per-Chamber In-Memory Registry

Every chamber includes an ephemeral in-memory OCI registry (`kwok-registry`) backed by kernel `tmpfs` RAM so custom Kueue images never need to be pushed to external registries:

```bash
# Evaluate a local Docker image in an isolated chamber:
python3 deploy/scripts/testrunner.py testscenarios/demo \
  --namespace kueue-optimizer-chamber-exp1 --port 16453 \
  --kueue-image my-local-kueue:dev --speedup 2

# Or build Kueue directly from a local ./kueue checkout, push to kwok-registry, and evaluate:
python3 deploy/scripts/testrunner.py testscenarios/demo \
  --namespace kueue-optimizer-chamber-exp2 --port 16454 \
  --kueue-build-dir ./kueue --speedup 2
```

For hot-swapping, inspecting, or reclaiming RAM in a live chamber registry, see `deploy/scripts/chamber_registry.py` and [`AGENTS.md`](AGENTS.md).

### 2b. Deploy Kueue Extension Controllers (`--extension` / `--extension-image`)

Single-cluster chambers can run additional Kueue extension controllers (such as custom `AdmissionCheck` controllers) alongside Kueue via repeatable `--extension <path>` (`ChamberExtension` YAML or directory containing `extension.yaml`) and `--extension-image [EXT:]DEPLOYMENT[/CONTAINER]=IMAGE` flags:

```bash
# Replay a saturation scenario with the self-contained mock AdmissionCheck extension:
python3 deploy/scripts/testrunner.py \
  testscenarios/self-tests/st02-100pct-full-cluster-saturation \
  --extension examples/extensions/mock-admission-check \
  --resource-profile small --speedup 2

# Override an extension controller image with a local Docker build (auto-staged into kwok-registry):
python3 deploy/scripts/testrunner.py testscenarios/demo \
  --extension /path/to/my-extension \
  --extension-image my-controller=my-local-controller:dev
```

Notes when reusing a chamber (`--skip-chamber-deploy`):
- `--extension-image` cannot be combined with `--skip-chamber-deploy`: a reused chamber keeps the extension images it was deployed with, so re-run without `--skip-chamber-deploy` to swap an extension image.
- `--cleanup-workloads` deletes non-system virtual namespaces and `AdmissionCheck` objects created by `spec.bootstrapManifests`, and `--skip-chamber-deploy` does not re-apply `spec.bootstrapManifests` (initContainers only run when deploying the chamber), so redeploy the chamber afterwards rather than reusing it with `--skip-chamber-deploy`.

See [`examples/extensions/mock-admission-check/README.md`](examples/extensions/mock-admission-check/README.md) and [`TESTRUNNER.md`](TESTRUNNER.md) for the `ChamberExtension` schema (`crds`, `bootstrapManifests`, `manifests`, `deployments`, `admissionChecks`, `metrics`).

### 3. Run the Standalone Synthetic Demo (`deploy/scripts/demo.py`)

```bash
# Deploy a chamber, create 10 simulated KWOK nodes (4 CPU / 16Gi), submit 20 JobSets,
# print the Kueue metrics report, and tear down the chamber:
python3 deploy/scripts/demo.py

# Or via Make:
make demo NAMESPACE=kueue-optimizer-chamber-01
```

### 4. Run a MultiKueue Multi-Chamber Federation (`deploy/scripts/multikueue_demo.py`)

See [`skills/multikueue-chambers/SKILL.md`](skills/multikueue-chambers/SKILL.md) for the full MultiKueue federation setup, cross-chamber networking, standalone metrics aggregation, and troubleshooting guide:

```bash
# Deploy 1 management chamber + 3 worker chambers (8x 4 CPU / 16Gi nodes each),
# wire cross-chamber MultiKueue connectivity, submit 60 JobSets to management for worker execution,
# aggregate fleet & per-worker statistics via multikueue_metrics_report.py, and clean up:
python3 deploy/scripts/multikueue_demo.py

# Or via Make:
make multikueue-demo WORKERS=3 NODES=8 JOBSETS=60

# Spin up & connect 1 manager + N worker chambers only (keeps chambers running for custom JobSets):
python3 deploy/scripts/multikueue_demo.py --setup-only --workers 3 --nodes 8

# Both multikueue_demo.py --setup-only and testrunner.py --no-cleanup close their background
# port-forwards on exit; restart port-forwarding in another terminal before running kubectl:
make port-forward NAMESPACE=kueue-optimizer-mk-mgr LOCAL_APISERVER_PORT=16443

# Tear down the federation chambers when finished:
make multikueue-demo-clean WORKERS=3

# Replay a multi-cluster MultiKueue scenario bundle (auto-detected via management/infra.json + workers):
python3 deploy/scripts/testrunner.py \
  testscenarios/self-test-multikueue/mk01-greenfield-2w-symmetric-baseline \
  --namespace-prefix mk01 --base-port 16450
```

### 5. Scrape a Live Cluster into a Replayable Scenario (`scraper/`)

See [`scraper/README.md`](scraper/README.md) and [`scraper/SCRAPER-SCHEMA.md`](scraper/SCRAPER-SCHEMA.md) for capturing sanitized `infra.json`, `workflows.json`, and `execution-time.json` traces from an existing Kubernetes + Kueue cluster:

```bash
make scraper-build
./scraper/cluster-scraper --duration 30m --hash-names --output-dir ./my-scrapes/captured-run
# Or anonymize ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Nodes, Topologies,
# nodepool/reservation labels, and tenant Namespaces too, saving a local confidential
# deanonymization dictionary outside --output-dir:
./scraper/cluster-scraper --duration 30m --full-anonymization --dictionary-file ./my-experiments/captured-run-dict.txt --output-dir ./my-scrapes/captured-run
python3 deploy/scripts/generate_scenario_readme.py ./my-scrapes/captured-run

# Or build the container image and deploy in-cluster writing to a PersistentVolumeClaim (see scraper/deploy/README.md):
make scraper-image SCRAPER_IMAGE=kueue-cluster-scraper:local
make scraper-manifests-check
```

### 6. Run Unit Tests, Lint & Drift Checks

```bash
# Run all Python and Go unit tests:
make test

# Run Ruff lint checks over deploy/scripts/ and testscenarios/:
make lint

# Verify single-pass suite/README drift checks (all 101 self-tests, 30 MultiKueue scenarios, sample-scrape, and 213 READMEs):
make drift-check

# Verify Go formatting and offline Kustomize manifest rendering (matching Tier 1 CI):
make scraper-fmt-check
make kustomize-check

# Or run targeted suite drift checks individually:
# make self-tests-check
# make self-tests-multikueue-check
# make sample-scrape-check
# make scenario-readmes-check

# Run the full aggregate check pipeline (tests + lint + gofmt/go vet + drift-check + kustomize-check):
make check
```

---

## Further Reading

- [`README.md`](README.md) — Project overview, use cases, and prompt-driven agent workflow.
- [`TESTRUNNER.md`](TESTRUNNER.md) — `testrunner.py` flags, controller-config precedence, `2s` auto-scrape rules, and Sections `5.1`–`5.4` metric formulas.
- [`SPEEDUP.md`](SPEEDUP.md): Chamber duration and `--speedup` limits, run-to-run reproducibility, and the timers that `--speedup` scales.
- [`scraper/README.md`](scraper/README.md), [`scraper/deploy/README.md`](scraper/deploy/README.md) & [`scraper/SCRAPER-SCHEMA.md`](scraper/SCRAPER-SCHEMA.md) — `cluster-scraper` flags, in-cluster persistent-disk deployment, read-only RBAC, sanitization, anonymization, and NDJSON schemas.
- [`testscenarios/self-tests/README.md`](testscenarios/self-tests/README.md) — 101-scenario deterministically generated single-cluster self-test suite (`st01`–`st101`).
- [`testscenarios/self-test-multikueue/README.md`](testscenarios/self-test-multikueue/README.md) — 30-scenario deterministically generated MultiKueue self-test suite (`mk01`–`mk30`).
- [`AGENTS.md`](AGENTS.md) — Repository engineering and AI agent instructions.
