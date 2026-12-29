# `kueue-optimizer` Technical Details & Manual Reference

> Looking for a high-level overview, use cases, and prompt-driven usage with Gemini CLI, Antigravity, or Claude Code? Start with [`README.md`](README.md).

This document is the canonical reference for `kueue-optimizer`'s chamber architecture, container images, repository directory structure, host cluster prerequisites and per-chamber resource sizing, and manual CLI / `Makefile` workflows.

---

## Architecture

Every **`kueue-optimizer` chamber** runs a complete, isolated virtual cluster control plane inside a single host Kubernetes namespace (default: `kueue-optimizer-chamber-01`). All chamber host Pods (all 9 base Deployments — or `Deployment/kwok-chamber` under opt-in `--single-pod` — the sample-queues bootstrap Job, the ephemeral in-cluster testrunner Pod, and any `--extension` Deployments) set `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"` so Cluster Autoscaler scale-down never evicts active control-plane or runner pods mid-experiment.

### Default High-Throughput Control-Plane Tuning

Both default multi-pod mode and opt-in `--single-pod` mode ship with production-compatible control-plane tuning (keeping Kueue TAS, Fair Sharing, Preemption, all `12` `integrations.frameworks`, and all Kueue/JobSet webhooks unmodified):

- **Memory-only `etcd` (`fsync` preserved):** `etcd-data` uses `emptyDir: { medium: Memory, sizeLimit: 6Gi }` (`--auto-compaction-mode=periodic`, `--auto-compaction-retention=2m`, `--quota-backend-bytes=5368709120` [`5GiB`], staying below `sizeLimit` so etcd's quota alarm triggers before `tmpfs` `ENOSPC`), keeping `fsync` enabled while cutting WAL `fsync` latency from milliseconds on virtual disks to single-digit microseconds.
- **Error-only logging:** `etcd --log-level=error`, `kube-apiserver` / `kube-controller-manager` / `kube-scheduler` `--v=0`, `kwok-controller --v=ERROR`, and `kueue` / `jobset` `--zap-devel=false --zap-log-level=error --zap-stacktrace-level=panic`.
- **Go GC tuning & uncapped CPU bursts:** `GOGC=600` with OOM-safe per-container `GOMEMLIMIT` soft ceilings totaling `21.0 GiB` (`kube-apiserver: 9GiB`, `etcd: 3GiB`, `kueue: 2560MiB`, `jobset`/`kcm`/`testrunner`: `1536MiB`, `kube-scheduler`/`kwok-controller`: `768MiB`, `prometheus: 512MiB`) and uncapped `limits.cpu` (preserving `requests.cpu` and `limits.memory`).
- **Kubernetes, KWOK, Kueue & JobSet throughput flags:** `kube-apiserver` enables `--feature-gates=ConcurrentWatchObjectDecode=true`, `--http2-max-streams-per-connection=2000`, `--profiling=false`, and `--event-ttl=10m`; `kube-scheduler` mounts `ConfigMap/kube-scheduler-config` (`parallelism: 64`, `qps: 5000`, `burst: 10000`) with `--feature-gates=SchedulerAsyncAPICalls=true`; `kube-controller-manager` raises `--concurrent-job-syncs=96`, `--concurrent-gc-syncs=64`, and `--concurrent-{deployment,replicaset,statefulset,ttl-after-finished}-syncs=20` while disabling `27` unused non-scheduling controllers (including `endpoints`/`endpointslice` — re-enable those controllers in `deploy/base/kube-controller-manager.yaml` or `deploy/single-pod/chamber.yaml` if a workload queries Service `Endpoints`); `kwok-controller` sets `podPlayStageParallelism: 256`, `podsOnNodeSyncParallelism: 64`, `enableDebuggingHandlers: false`, and `enableCRDs: [Stage]`; `kueue` and `jobset` configure `clientConnection: { qps: 5000, burst: 10000 }`.

### Default Multi-Pod Chamber Components

| Host Cluster Resource | Image | Role |
| :--- | :--- | :--- |
| `Deployment/kwok-registry` & `Service/kwok-registry` (`Service/registry`) | `mirror.gcr.io/library/registry:2@sha256:a3d8aaa...` | Ephemeral per-chamber OCI Distribution v2 registry backed by kernel `tmpfs` RAM (`emptyDir: { medium: Memory, sizeLimit: 3584Mi }`) on `NodePort 30500 + (port - 16443)` for isolated ad-hoc Kueue builds |
| `Deployment/kwok-etcd` & `Service/kwok-etcd` | `registry.k8s.io/etcd:3.6.10-0` | Memory-backed (`tmpfs` `6Gi`, `fsync` enabled) datastore for `kwok-kube-apiserver` (`--log-level=error`, `GOGC=600`, `GOMEMLIMIT=3GiB`; preferred `podAntiAffinity` separates it from `kueue-controller-manager` and `kwok-kube-apiserver`; independently tunable via `--etcd-resource-profile`) |
| `Deployment/kwok-kube-apiserver` & `Service/kwok-kube-apiserver` | `registry.k8s.io/kube-apiserver:v1.36.4` | Virtual cluster API server (`:6443`, `ConcurrentWatchObjectDecode=true`, `http2-max-streams=2000`, expanded watch caches, `--v=0`, `GOGC=600`, `GOMEMLIMIT=9GiB`; preferred `podAntiAffinity` separates it from `kueue-controller-manager` and `kwok-etcd`; independently tunable via `--apiserver-resource-profile`) |
| `Deployment/kwok-kube-controller-manager` | `registry.k8s.io/kube-controller-manager:v1.36.4` | Reconciles Deployments, ReplicaSets, StatefulSets, Jobs, Pods, Namespaces, ServiceAccounts, and garbage collection inside the chamber (`concurrent-job-syncs=96`, `concurrent-gc-syncs=64`, unused non-scheduling controllers disabled, `--v=0`, `GOGC=600`, `GOMEMLIMIT=1536MiB`) |
| `Deployment/kwok-kube-scheduler` | `registry.k8s.io/kube-scheduler:v1.36.4` | Schedules Pods onto simulated KWOK `Node`s via `ConfigMap/kube-scheduler-config` (`parallelism: 64`, `qps/burst: 5000/10000`, `SchedulerAsyncAPICalls=true`, `--v=0`, `GOGC=600`, `GOMEMLIMIT=768MiB`) |
| `Deployment/kwok-controller` & `Service/kwok-controller` | `registry.k8s.io/kwok/kwok:v0.8.0` | Bootstraps KWOK CRDs, Node/Pod `Stage` rules (`podPlayStageParallelism: 256`, `podsOnNodeSyncParallelism: 64`, `enableCRDs: [Stage]`, `--v=ERROR`, `GOGC=600`, `GOMEMLIMIT=768MiB`), and simulated `Node`s |
| `Deployment/jobset-controller-manager` & `Service/kwok-jobset` | `us-central1-docker.pkg.dev/k8s-staging-images/jobset/jobset:main@sha256:92fdd95...` | Bootstraps JobSet CRDs and webhooks into `kwok-kube-apiserver`, then runs JobSet `/manager` (`qps/burst: 5000/10000`, error-only logs, `GOGC=600`, `GOMEMLIMIT=1536MiB`) |
| `Deployment/kueue-controller-manager` & `Service/kwok-kueue` | `us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue:main@sha256:689c862...` | Bootstraps Kueue CRDs, visibility `APIService` (CA-verified via `caBundle`), and webhooks into `kwok-kube-apiserver`, then runs Kueue `/manager` (`qps/burst: 5000/10000`, `groupKindConcurrency: 20`, error-only logs, `GOGC=600`, `GOMEMLIMIT=2560MiB`, Preemption-Based Fair Sharing enabled by default, optional `:6060` internal `pprof` via `--pprof-dir` / `chamber --enable-pprof`; independently tunable via `--kueue-resource-profile`) |
| `Deployment/prometheus` & `Service/prometheus` (`Service/kwok-prometheus`) | `quay.io/prometheus/prometheus:v3.15.1` | Scrapes Kueue metrics (`https://kwok-kueue:8443/metrics`), `kwok-kube-apiserver` mutating write-latency/inflight metrics (`https://kwok-kube-apiserver:6443/metrics`, relabel-filtered for low cardinality), and any configured `--extension` metrics targets (all authenticated via per-chamber random `metrics-reader-token` mounted at `0440`) every `10s` by default into an in-memory TSDB (`GOGC=600`, `GOMEMLIMIT=512MiB`) and exposes an HTTP query API (`:9090`). `kueue-optimizer testrunner` auto-selects `2s` for planned replays `<= 120s` when neither `--scrape-interval` nor `PROMETHEUS_SCRAPE_INTERVAL` is set and `--skip-chamber-deploy` is not used (see [`TESTRUNNER.md`](TESTRUNNER.md)) |
| Extension Deployments (`--extension`) | User-supplied (`kwok-registry` if local) | Optional single-cluster `ChamberExtension` controller Deployment(s) and Service(s) injected with `Secret/kwok-pki` (`KUBECONFIG=/etc/kubernetes/pki/kubeconfig`, `automountServiceAccountToken: false`), TLS certs, and CRD initContainers against `kwok-kube-apiserver` |

### Opt-In Single-Pod Chamber Mode (`--single-pod`)

Passing `--single-pod` (or `CHAMBER_SINGLE_POD=true`) to `kueue-optimizer testrunner` or `kueue-optimizer chamber render|apply` deploys **`Deployment/kwok-chamber`** (`deploy/single-pod/chamber.yaml`), packing all `10` containers (`etcd` and `kube-apiserver` as Kubernetes Native Sidecar `initContainers` with `restartPolicy: Always`, followed by one-shot CRD/bootstrap initContainers and steady-state `kube-controller-manager`, `kube-scheduler`, `kwok-controller`, `jobset`, `manager`, `prometheus`, `registry`, and `testrunner` containers) into a single Pod:

- **Loopback networking & port separation:** All intra-chamber traffic runs over `127.0.0.1` (`Secret/kwok-pki` mounts `loopback-kubeconfig` as `/etc/kubernetes/pki/kubeconfig` inside `kwok-chamber`, while keeping `kubeconfig` at `https://kwok-kube-apiserver:6443` for external Pods such as `--extension` controllers or `overlays/with-sample-queues`). JobSet binds ports `9444`/`8444`/`8083` to avoid colliding with Kueue (`9443`/`8443`/`8081`), and `Service/kwok-jobset` maps `9443 → 9444` and `8443 → 8444`.
- **Least-privilege ServiceAccount isolation:** The Pod sets `automountServiceAccountToken: false` and mounts a projected ServiceAccount token **only** on the `testrunner` container (so virtual `kube-controller-manager` never probes the host cluster).
- **Requirements & limitations:** Requires host Kubernetes **`>= 1.29`** (GA Native Sidecars) and single-cluster chambers only (incompatible with MultiKueue scenario directories). Requests **`6,400m` (`6.40 vCPU`) / `10,622Mi` (`10.37 GiB`)** under `--resource-profile default` (enforcing strict `1:1` placement on `8`-vCPU nodes) or **`850m` (`0.85 vCPU`) / `1,344Mi` (`1.31 GiB`)** under `--resource-profile small`. If a local Kueue image is staged before deploy (`--kueue-build-dir` or local `--kueue-image`), `Deployment/kwok-registry` stays standalone so `Deployment/kwok-chamber` can pull the staged image cleanly on startup.

---

## Directory Structure

```text
.
├── .github/                                       # GitHub Actions CI & dependency automation
│   ├── actions/
│   │   └── setup-kind/action.yml                  # Composite action installing pinned kind (SHA256-verified) & creating a cluster
│   ├── dependabot.yml                             # Dependabot update configuration
│   └── workflows/
│       ├── ci.yml                                 # Tier 1 CI pipeline (gofmt, go vet, CLI & scraper builds, race unit tests, drift checks & offline Kustomize render)
│       └── e2e-kind.yml                           # Tier 2 E2E CI pipeline on kind (single-cluster + Deployment + scraper + mock extension, A/B FIFO/preemption/Fair Sharing pairs & MultiKueue 1+2)
├── .gitignore                                     # Ignore rules (local checkouts, PKI, kubeconfigs, bin/, my-experiments/*, my-scrapes/*)
├── AGENTS.md                                      # Repository engineering & AI agent instructions
├── DETAILS.md                                     # Architecture, directory structure, prerequisites & manual CLI reference
├── README.md                                      # Plain-language overview, use cases & prompt-driven guide
├── SPEEDUP.md                                     # Chamber duration & --speedup limits, scaled vs. wall-clock timers & run-to-run reproducibility
├── TESTRUNNER.md                                  # Reference guide for kueue-optimizer testrunner & metrics (Sections 5.1–5.4)
├── Makefile                                       # CLI/scraper builds, chamber deployment, scenario replay, tests & drift checks
├── LICENSE                                        # Apache 2.0 license
├── go.mod                                         # Root Go module (github.com/gke-labs/kueue-optimizer, Go 1.27.3)
├── go.sum                                         # Root Go module dependency checksums
├── go.work                                        # Go workspace configuration (. and ./scraper)
├── go.work.sum                                    # Go workspace dependency checksums
├── cmd/
│   └── kueue-optimizer/                           # Unified Go CLI binary entrypoint (./bin/kueue-optimizer, built via make build-cli)
│       ├── main.go                                # Top-level subcommand router (testrunner, chamber, registry, metrics, multikueue-metrics, scenario-readme, upstream-manifests, gen-scenarios, apply-option, verify)
│       ├── flags.go                               # Shared CLI flag parsing & environment-variable precedence helpers
│       ├── signals_unix.go                        # Unix two-stage SIGINT/SIGTERM & broken-pipe signal handling
│       ├── signals_other.go                       # Non-Unix signal handling stub
│       ├── cmd_testrunner.go                      # testrunner subcommand (single-cluster & MultiKueue scenario replay)
│       ├── cmd_chamber.go                         # chamber subcommand (render, apply, delete/cleanup, local-kubeconfig)
│       ├── cmd_registry.go                        # registry subcommand (status, stage, push, build-kueue, delete, gc, port-forward)
│       ├── cmd_metrics.go                         # metrics & multikueue-metrics subcommands
│       ├── cmd_scenario_readme.go                 # scenario-readme subcommand (--all, --check, single scenario)
│       ├── cmd_gen_scenarios.go                   # gen-scenarios subcommand (sample-scrape, self-tests, self-tests-multikueue)
│       ├── cmd_apply_option.go                    # apply-option subcommand (merges staged option YAML onto baseline infra.json)
│       ├── cmd_upstream_manifests.go              # upstream-manifests subcommand (used by deploy/scripts/generate.sh & make set-namespace)
│       ├── cmd_verify.go                          # verify subcommand (offline kustomize & scraper-manifests checks, self-test & e2e-* router)
│       ├── cmd_verify_e2e.go                      # verify e2e-* checks (e2e-st02, e2e-st96, e2e-ext-st96, e2e-mk01)
│       ├── cmd_verify_selftest.go                 # verify self-test & verify self-test-pair subcommands (all 131 scenarios & 25 A/B pairs)
│       ├── cli_test.go                            # CLI subcommand dispatch & flag unit tests
│       └── cli_fixes_test.go                      # CLI regression tests (signal handling, broken pipe, registry status, apply-option)
├── pkg/                                           # Core Go packages for chamber orchestration, scenario replay & metrics
│   ├── schema/                                    # Shared schema contract (contract.json, contract.go), typed event decoders/loaders (events.go), unstructured conversion, condition & YAML helpers (unstructured.go), parsers, YAML/JSON utils, PodSpec resources, execution-time & initial-pod models
│   ├── k8sclient/                                 # Host & chamber Kubernetes clients (client-go typed/dynamic + SharedInformer watch cache), port-forwarding, snapshot capture, redaction & cluster sync helpers
│   ├── chamber/                                   # Pure-Go TLS PKI & per-chamber metrics token (zero openssl), Kustomize manifest staging, opt-in --single-pod staging (singlepod.go), independent component resource profiles, host-node placement checks (placement.go), controller config & strict/AST feature gates, pprof enablement, ChamberExtension injection, per-chamber kwok-registry, lifecycle, upstream transforms & MultiKueue wiring
│   ├── metrics/                                   # Prometheus client (with HTTP 422 and request-timeout step-backoff, plus HTTP 422 chunking fallback), 68-metric KueueMetricsCatalog, control-plane fidelity & GC STW diagnostics (diagnostics.go), formatting, Sections 5.1–5.3 aggregations, exact wait-time/starvation/fairness & typed Section 5.4 saturation + MultiKueue fleet aggregation
│   ├── scenarioreadme/                            # Scenario analysis, histograms & auto-generated Markdown README.md renderers
│   └── runner/                                    # Scenario validation, single/MultiKueue loaders, t0 bootstrap (with wide-cluster scaled timeouts & dangling-LQ tolerance), controller config, steady-state pprof capture (pprof.go), cluster-scraper control, terminal outlines & SharedInformer-backed timed replay engines
├── internal/
│   ├── scenariogen/                               # Deterministic Go scenario suite generators (invoked via kueue-optimizer gen-scenarios)
│   │   ├── common/                                # Shared deterministic node, configuration, timestamp & JSONL builders
│   │   ├── samplescrape/                          # Generator & --check verifier for testscenarios/sample-scrape/ (320-node TPU v7x benchmark)
│   │   ├── selftests/                             # Generator & --check verifier for the 101-scenario single-cluster self-test suite (st01–st101)
│   │   └── multikueue/                            # Generator & --check verifier for the 30-scenario MultiKueue self-test suite (mk01–mk30)
│   └── selftestverify/                            # Deterministic machine-checkable expectations & evaluators for all 131 self-test scenarios (st01–st101, mk01–mk30) and 25 A/B pairs
├── deploy/                                        # Chamber Kustomize manifests & upstream manifest refresh helper
│   ├── kustomization.yaml                         # Default entrypoint (namespace: kueue-optimizer-chamber-01 + sample queues)
│   ├── base/                                      # Core multi-pod control-plane manifests, tuned configs (incl. kube-scheduler-config.yaml) & bootstrap CRDs
│   ├── single-pod/                                # Opt-in single-pod chamber manifest (chamber.yaml: Deployment/kwok-chamber with Native Sidecars & loopback 127.0.0.1)
│   ├── overlays/with-sample-queues/               # Sample Namespace, ResourceFlavor, ClusterQueue & LocalQueue
│   └── scripts/
│       └── generate.sh                            # Regenerates embedded manifests from ./kwok, ./kueue, and ./jobset via ./bin/kueue-optimizer upstream-manifests
├── examples/                                      # Example ChamberExtension bundles and runnable extension setups
│   └── extensions/
│       └── mock-admission-check/                  # Self-contained pure-Go mock AdmissionCheck CRD + controller + Prometheus metrics example
├── testscenarios/
│   ├── demo/                                      # Baseline 3-file scenario bundle (infra.json, workflows.json, execution-time.json, README.md, AGENTS.md)
│   ├── sample-scrape/                             # Synthetic 320-node (20x16) TPU v7x benchmark trace (4,000 workloads, 6h, 200% load, 20 CQs / 3 cohorts / 1 root cohort, Fair Sharing, superslicing) generated from internal/scenariogen/samplescrape/ + README.md & AGENTS.md
│   ├── self-tests/                                # 101-scenario deterministically generated self-test suite (st01–st101) generated via make self-tests from internal/scenariogen/selftests/
│   │   ├── AGENTS.md                              # Paired cross-examination instructions for st01–st101
│   │   ├── README.md                              # Catalog & pairing matrix for all 101 self-test scenarios
│   │   └── st01-... .. st101-.../                 # Generated 3-file bundles + README.md + AGENTS.md per scenario
│   └── self-test-multikueue/                      # 30-scenario deterministically generated MultiKueue self-test suite (mk01–mk30) generated via make self-tests-multikueue from internal/scenariogen/multikueue/
│       ├── AGENTS.md                              # Paired cross-examination instructions & 8-chamber concurrency guide for mk01–mk30
│       ├── README.md                              # Catalog & cluster topology index for all 30 MultiKueue scenarios
│       └── mk01-... .. mk30-.../                  # Generated 1+N cluster subdirectories + README.md + AGENTS.md per scenario
├── scraper/                                       # Live Kubernetes & Kueue cluster trace scraper & sanitizer (Go)
│   ├── .go-version                                # Pinned Go toolchain version for scraper/ (1.27.3)
│   ├── .dockerignore                              # Excludes local binaries, tests, docs & manifests from image builds
│   ├── Dockerfile                                 # Multi-stage static Go build -> distroless/static:nonroot container image
│   ├── go.mod                                     # Go module definition & dependencies
│   ├── go.sum                                     # Go module dependency checksums
│   ├── main.go                                    # CLI flags & entrypoint for cluster-scraper
│   ├── types.go                                   # NDJSON event envelopes & payload types
│   ├── contract.json                              # Shared schema contract mirrored in pkg/schema/contract.json (enums, system namespaces & leaked annotations)
│   ├── contract.go                                # Embedded contract.json loader for the Go scraper & sanitizer
│   ├── scraper_*.go                               # Modular scraper implementation (core, types, startup barrier, watch engine/loops, infra/Kueue config, nodes/namespaces, pods, workflows & workloads/exec-time)
│   ├── sanitize_*.go                              # Modular sanitization & anonymization implementation (policy, HMAC-SHA256 hasher, dictionary, labels, infra, workflows, PodSpec & pod payloads)
│   ├── leak_report.go                             # Streaming post-scrape anonymization leak scanner & report formatter (--strict-anonymization / --leak-report-file)
│   ├── *_test.go                                  # Unit tests covering contract parity, CLI flags, startup barrier, t0 pods, watch relists, infra/config/deployments/workflows/workloads, namespace scoping, MultiKueue linkage/failover & sanitization/anonymization/leak-report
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
│   └── 20261219-sample-scrape-optimization/       # End-to-end 20-chamber (15m --single-pod, n=3) pure-config optimization of testscenarios/sample-scrape/ (3-tier reports, SETUP.md, config/ & artifacts/)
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

- **`kubectl`** (`v1.30+` with built-in `kubectl kustomize`) configured against a host Kubernetes cluster (host cluster K8s `>= 1.29` with GA Native Sidecars required when opting into `--single-pod`):
  - **Default multi-pod requests:** `6,885m` (`6.89 vCPU`) and `10,366Mi` (`10.12 GiB`) across `deploy/base/*.yaml` (`750m` / `1,216Mi` with `--resource-profile small` for `kind` / CI).
  - **Opt-in `--single-pod` requests:** `6,400m` (`6.40 vCPU`) and `10,622Mi` (`10.37 GiB`) in `Deployment/kwok-chamber` (`850m` / `1,344Mi` with `--resource-profile small`).
  - **Actual host node sizing under default tuning (`GOGC=600` + memory-only `etcd`):** Because `GOGC=600` trades idle RAM for reduced GC pauses (`21.0 GiB` combined `GOMEMLIMIT` soft ceiling; allocated lazily), budget **`1` dedicated `8`-vCPU / `28–32 GiB` node per concurrent medium-scale chamber** (up to `500` nodes, `5,000` workloads, `25,000` pods — peak `~3.5–5.9 vCPU` and `~12–18 GiB` RSS). For larger topologies (`500–7,000+` nodes or `> 25,000` retained pods), scale host nodes to `16–32 vCPU / 48–128 GiB` RAM and combine `--apiserver-resource-profile`, `--etcd-resource-profile`, and `--kueue-resource-profile` (`large` / `xlarge`). See [`SPEEDUP.md#scaling-chamber-cpu--memory-by-test-dimensions`](SPEEDUP.md#scaling-chamber-cpu--memory-by-test-dimensions) for the full node/workload/pod sizing matrix and formulas.
- **`go`** (`1.27.3+`, pinned in `go.mod`, `go.work`, and `scraper/.go-version`) — builds the unified `./bin/kueue-optimizer` CLI (`make build-cli`) and `scraper/cluster-scraper` (`make scraper-build`), and runs all unit tests, formatting, and vet checks. Chamber orchestration and ephemeral per-chamber TLS PKI generation (`pkg/chamber/pki.go`) are pure Go and require **zero `openssl`** and **zero Python**.
- **`docker`** (optional — required only when building/pushing custom Kueue or extension container images into a chamber's in-memory `kwok-registry`, or building the in-cluster `cluster-scraper` container image).

---

## Manual CLI & `Makefile` Workflows

All workflows below are invoked automatically when you drive the repository through an AI coding agent (Gemini CLI, Antigravity, or Claude Code), and can also be run directly from the shell via the unified Go CLI binary (`make build-cli` produces `./bin/kueue-optimizer`). For complete CLI flags, controller-config precedence, and metrics interpretation, see [`TESTRUNNER.md`](TESTRUNNER.md).

> **Invoking `kueue-optimizer` outside the repository directory:** The CLI locates its `deploy/` directory and default repository root in order: `KUEUE_OPTIMIZER_ROOT` (if set), ancestors of the executable path (`bin/kueue-optimizer` -> repo root), and ancestors of the current working directory. If you copy or install the binary elsewhere (for example on `$PATH`), export `KUEUE_OPTIMIZER_ROOT=/path/to/kueue-optimizer` so chamber rendering, verification, and default scraper paths resolve cleanly.

### 1. Replay a 3-File Scenario Bundle (`kueue-optimizer testrunner`)

`./bin/kueue-optimizer testrunner` deploys an isolated **`kueue-optimizer` chamber**, recreates the cluster topology and queues from `infra.json`, replays `workflows.json` with durations from `execution-time.json`, prints the **Sections `5.1`–`5.4`** evaluation report via `pkg/metrics/` (also invocable standalone via `./bin/kueue-optimizer metrics`), and cleans up the chamber namespace automatically:

```bash
# Build the unified Go CLI binary once (or run via make testrunner):
make build-cli

# Inspect scenario timeline, node capacity, and queue hierarchy offline (no cluster needed):
./bin/kueue-optimizer testrunner testscenarios/demo --dry-run

# Deploy an isolated chamber, replay testscenarios/demo at 2x speedup, evaluate, and clean up:
./bin/kueue-optimizer testrunner testscenarios/demo \
  --namespace kueue-optimizer-chamber-demo \
  --port 16450 \
  --speedup 2

# Compare StrictFIFO (Arm A) vs. BestEffortFIFO (Arm B) in separate isolated chambers
# (optionally add --single-pod on >=8-vCPU / >=28 GiB K8s>=1.29 nodes for 1:1 isolation,
# capture steady-state Kueue Go pprof profiles, and fail fast on unexpected feature gates):
./bin/kueue-optimizer testrunner testscenarios/demo \
  --namespace kueue-optimizer-chamber-arm-a --port 16451 --speedup 2 --strict-fifo \
  --single-pod --strict-feature-gates --pprof-dir /tmp/pprof-arm-a

./bin/kueue-optimizer testrunner testscenarios/demo \
  --namespace kueue-optimizer-chamber-arm-b --port 16452 --speedup 2 --best-effort-fifo \
  --single-pod --strict-feature-gates --pprof-dir /tmp/pprof-arm-b
```

### 2. Evaluate Custom or Patched Kueue Builds via Per-Chamber In-Memory Registry

Every chamber includes an ephemeral in-memory OCI registry (`kwok-registry`) backed by kernel `tmpfs` RAM so custom Kueue images never need to be pushed to external registries:

```bash
# Evaluate a local Docker image in an isolated chamber:
./bin/kueue-optimizer testrunner testscenarios/demo \
  --namespace kueue-optimizer-chamber-exp1 --port 16453 \
  --kueue-image my-local-kueue:dev --speedup 2

# Or build Kueue directly from a local ./kueue checkout, push to kwok-registry, and evaluate:
./bin/kueue-optimizer testrunner testscenarios/demo \
  --namespace kueue-optimizer-chamber-exp2 --port 16454 \
  --kueue-build-dir ./kueue --speedup 2
```

For hot-swapping, inspecting, or reclaiming RAM in a live chamber registry, see `./bin/kueue-optimizer registry --help` and [`AGENTS.md`](AGENTS.md).

### 2b. Deploy Kueue Extension Controllers (`--extension` / `--extension-image`)

Single-cluster chambers can run additional Kueue extension controllers (such as custom `AdmissionCheck` controllers) alongside Kueue via repeatable `--extension <path>` (`ChamberExtension` YAML or directory containing `extension.yaml`) and `--extension-image [EXT:]DEPLOYMENT[/CONTAINER]=IMAGE` flags:

```bash
# Replay a saturation scenario with the self-contained mock AdmissionCheck extension:
./bin/kueue-optimizer testrunner \
  testscenarios/self-tests/st02-100pct-full-cluster-saturation \
  --extension examples/extensions/mock-admission-check \
  --resource-profile small --speedup 2

# Override an extension controller image with a local Docker build (auto-staged into kwok-registry):
./bin/kueue-optimizer testrunner testscenarios/demo \
  --extension /path/to/my-extension \
  --extension-image my-controller=my-local-controller:dev
```

Notes when reusing a chamber (`--skip-chamber-deploy`):
- `--extension-image` cannot be combined with `--skip-chamber-deploy`: a reused chamber keeps the extension images it was deployed with, so re-run without `--skip-chamber-deploy` to swap an extension image.
- `--cleanup-workloads` deletes non-system virtual namespaces and `AdmissionCheck` objects created by `spec.bootstrapManifests`, and `--skip-chamber-deploy` does not re-apply `spec.bootstrapManifests` (initContainers only run when deploying the chamber), so redeploy the chamber afterwards rather than reusing it with `--skip-chamber-deploy`.

See [`examples/extensions/mock-admission-check/README.md`](examples/extensions/mock-admission-check/README.md) and [`TESTRUNNER.md`](TESTRUNNER.md) for the `ChamberExtension` schema (`crds`, `bootstrapManifests`, `manifests`, `deployments`, `admissionChecks`, `metrics`).

### 3. Run a MultiKueue Multi-Chamber Federation (`kueue-optimizer testrunner`)

See [`skills/multikueue-chambers/SKILL.md`](skills/multikueue-chambers/SKILL.md) for the full MultiKueue federation setup, cross-chamber networking, standalone metrics aggregation, and troubleshooting guide:

```bash
# Replay a multi-cluster MultiKueue scenario bundle (auto-detected via management/infra.json + workers):
./bin/kueue-optimizer testrunner \
  testscenarios/self-test-multikueue/mk01-greenfield-2w-symmetric-baseline \
  --namespace-prefix mk01 --base-port 16450

# Keep chambers running after replay for inspection (note: in-process port-forwards close on exit;
# restart `make port-forward` in another terminal before running `kubectl`):
./bin/kueue-optimizer testrunner \
  testscenarios/self-test-multikueue/mk01-greenfield-2w-symmetric-baseline \
  --namespace-prefix mk01 --base-port 16450 --no-cleanup

make port-forward NAMESPACE=mk01-mgr LOCAL_APISERVER_PORT=16450

# Tear down the federation chambers when finished:
./bin/kueue-optimizer testrunner --cleanup \
  testscenarios/self-test-multikueue/mk01-greenfield-2w-symmetric-baseline \
  --namespace-prefix mk01 --base-port 16450
```

### 4. Scrape a Live Cluster into a Replayable Scenario (`scraper/`)

See [`scraper/README.md`](scraper/README.md) and [`scraper/SCRAPER-SCHEMA.md`](scraper/SCRAPER-SCHEMA.md) for capturing sanitized `infra.json`, `workflows.json`, and `execution-time.json` traces from an existing Kubernetes + Kueue cluster:

```bash
make build-cli scraper-build
./scraper/cluster-scraper --duration 30m --hash-names --output-dir ./my-scrapes/captured-run
# Or anonymize ClusterQueues, Cohorts, LocalQueues, ResourceFlavors, Nodes, Topologies,
# nodepool/reservation labels, and tenant Namespaces too, saving a local confidential
# deanonymization dictionary outside --output-dir:
./scraper/cluster-scraper --duration 30m --full-anonymization --dictionary-file ./my-experiments/captured-run-dict.txt --output-dir ./my-scrapes/captured-run
./bin/kueue-optimizer scenario-readme ./my-scrapes/captured-run

# Or build the container image and deploy in-cluster writing to a PersistentVolumeClaim (see scraper/deploy/README.md):
make scraper-image SCRAPER_IMAGE=kueue-cluster-scraper:local
make scraper-manifests-check
```

### 5. Run Unit Tests, Formatting, Vet & Drift Checks

```bash
# Run all Go unit tests (root module ./cmd, ./pkg, ./internal and ./scraper with -race):
make test

# Verify Go formatting (gofmt) and static analysis (go vet) across both Go modules:
make fmt-check
make vet

# Verify single-pass suite/README drift checks (all 101 self-tests, 30 MultiKueue scenarios, sample-scrape, all scenario READMEs & scraper manifests):
make drift-check

# Verify offline Kustomize manifest rendering (matching Tier 1 CI):
make kustomize-check

# Or run targeted suite drift checks individually:
# make self-tests-check
# make self-tests-multikueue-check
# make sample-scrape-check
# make scenario-readmes-check

# Run the full aggregate check pipeline (test + fmt-check + mod-tidy-check + vet + drift-check + kustomize-check):
make check
```

---

## Further Reading

- [`README.md`](README.md) — Project overview, use cases, and prompt-driven agent workflow.
- [`TESTRUNNER.md`](TESTRUNNER.md) — `kueue-optimizer testrunner` & `metrics` flags, controller-config precedence, `2s` auto-scrape rules, and Sections `5.1`–`5.4` metric formulas.
- [`SPEEDUP.md`](SPEEDUP.md) — Chamber duration and `--speedup` limits, run-to-run reproducibility, and the timers that `--speedup` scales.
- [`scraper/README.md`](scraper/README.md), [`scraper/deploy/README.md`](scraper/deploy/README.md) & [`scraper/SCRAPER-SCHEMA.md`](scraper/SCRAPER-SCHEMA.md) — `cluster-scraper` flags, in-cluster persistent-disk deployment, read-only RBAC, sanitization, anonymization, and NDJSON schemas.
- [`testscenarios/self-tests/README.md`](testscenarios/self-tests/README.md) — 101-scenario deterministically generated single-cluster self-test suite (`st01`–`st101`).
- [`testscenarios/self-test-multikueue/README.md`](testscenarios/self-test-multikueue/README.md) — 30-scenario deterministically generated MultiKueue self-test suite (`mk01`–`mk30`).
- [`AGENTS.md`](AGENTS.md) — Repository engineering and AI agent instructions.
