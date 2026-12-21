# Repository Agent Instructions

## Keep Test Scenario `README.md` Summaries in Sync

Every test scenario directory under `testscenarios/` (any directory containing `infra.json`, `workflows.json`, and/or `execution-time.json`) has an auto-generated `README.md` summary produced by `./bin/kueue-optimizer scenario-readme` (built via `make build-cli`, implemented in `pkg/scenarioreadme/`).

**Mandatory rule:** You MUST regenerate the scenario `README.md` file(s) whenever ANY of the following occurs:

1. **Direct test scenario edits:** You create, edit, or regenerate `infra.json`, `workflows.json`, or `execution-time.json` in any scenario directory.
2. **Generator changes:** You modify or run any scenario generator (for example `internal/scenariogen/samplescrape/`, `internal/scenariogen/selftests/`, or `internal/scenariogen/multikueue/` via `./bin/kueue-optimizer gen-scenarios`).
3. **Summary generator changes:** You modify `cmd/kueue-optimizer/cmd_scenario_readme.go` or `pkg/scenarioreadme/` (in this case, always re-run with `--all` so all scenario `README.md` files stay consistent).
4. **New scenarios or drift detected:** You add a new scenario directory, notice a missing `README.md`, or have any reason to suspect a scenario's `README.md` is out of sync with its JSON inputs.

### How to Regenerate & Verify

Build the unified Go CLI binary (`make build-cli`, producing `./bin/kueue-optimizer`) if not already built:

- **Single cluster scenario directory** (must directly contain `infra.json` — for a MultiKueue scenario root whose `infra.json` files live under `management/` and `<worker>/`, `scenario-readme` fails fast; pass a cluster subdirectory or use `--all --root`):
  ```bash
  # Single-cluster scenario:
  ./bin/kueue-optimizer scenario-readme testscenarios/<path/to/scenario>

  # MultiKueue multi-cluster scenario (regenerates management/README.md + every <worker>/README.md):
  ./bin/kueue-optimizer scenario-readme --all --root testscenarios/<path/to/mk-scenario>
  ```
- **All scenario directories across the repository** (when multiple scenarios, `cmd/kueue-optimizer/cmd_scenario_readme.go`, or `pkg/scenarioreadme/` changed):
  ```bash
  ./bin/kueue-optimizer scenario-readme --all   # or: make scenario-readmes
  ```
- **Drift verification (`--check`)**:
  ```bash
  ./bin/kueue-optimizer scenario-readme --all --check   # or: make scenario-readmes-check / make check
  ```

Always include the updated `README.md` file(s) alongside your scenario or generator changes (and in the same commit when committing). Never hand-edit the auto-generated sections of a scenario `README.md` without updating the generator (`pkg/scenarioreadme/`) and re-running it.

---

## Keep the 101-Scenario Self-Test Suite (`testscenarios/self-tests/`) Synchronized & Cross-Examined

All 101 scenarios in `testscenarios/self-tests/` (`st01`–`st101`, covering baseline calibration, queueing & TAS, intra-CQ preemption, Cohort borrowing/reclaim, Fair Sharing, resource/admission edge cases, `t0` initial-workload bootstrap/preemption/Fair Sharing/Cohort reclaims, `>100`-node `>1,000`-workload scale + live `cluster-scraper` validation, mid-scenario node failures & TAS placement hot-swap, `waitForPodsReady` `--speedup`/`--duration` scaling, interrupted-workload `PartialExecution` multiplier/override replay, declarative Kueue controller `Configuration` statements covering `FairSharing` and `AdmissionFairSharing`, `Deployment` scraping and replaying across scale-up, scale-down, rolling upgrades, pauses, `t0` readiness status, and deletion/re-creation, `--hash-names` anonymization and sensitive-data hashing across `JobSet`, `t0` mixed `infra-pods`, salted `Deployment` upgrades, and TAS `PodGroup` preemption, `--full-anonymization` + `--dictionary-file` round-trip scenarios covering Node/Topology/queue/namespace anonymization across multi-namespace Cohort reclaim, dual-flavor TAS `t0` `PodGroup` + preserved `infra-pods` per-node unmanaged pod aggregation (`unmanaged-pods-<hashed-node>`), and `ClusterQueue.spec.namespaceSelector` + `Deployment` upgrades, and enhanced label allowlist `--hash-all-labels` / `--allow-plain-labels`, `--hash-label-keys`, and `nodeAffinity` `Gt`/`Lt` validation) are deterministically generated via `make self-tests` (`./bin/kueue-optimizer gen-scenarios self-tests`) from `internal/scenariogen/selftests/` (with shared builders in `internal/scenariogen/common/`).

1. **Always pair and cross-examine runs programmatically in separate isolated chambers**: Follow `testscenarios/self-tests/AGENTS.md` and each scenario's local `AGENTS.md` — execute each test side-by-side with its designated paired counterpart(s) in **separate isolated `kueue-optimizer` chambers** (`--namespace kueue-optimizer-chamber-stXX --port 164XX --metrics-json-out /tmp/results/stXX-metrics.json` per scenario, keeping at most `8` total concurrent active chambers across single-cluster and MultiKueue runs; see [`DETAILS.md#prerequisites`](DETAILS.md#prerequisites) for per-chamber `6.89 vCPU / 10.12 GiB` sizing) and verify results deterministically via `./bin/kueue-optimizer verify self-test` / `verify self-test-pair` (`internal/selftestverify/`, covering all `101` single-cluster + `30` MultiKueue scenarios and `25` controlled A/B pairs).
2. **Never allow drift**: Whenever `internal/scenariogen/selftests/`, any scenario definition, or any pairing rule is modified (or suspected of drift), run the full synchronization and check pipeline:
   ```bash
   make self-tests
   make self-tests-check
   ```

---

## Keep the 30-Scenario MultiKueue Self-Test Suite (`testscenarios/self-test-multikueue/`) Synchronized & Cross-Examined

All 30 multi-cluster scenarios in `testscenarios/self-test-multikueue/` (`mk01`–`mk30`, each pairing `1` management chamber with `2`–`4` worker chambers and covering greenfield dispatch, heterogeneous pools, `StrictFIFO` vs. `BestEffortFIFO`, consistent `t0` MultiKueue/`infra-pods`/TAS rack bootstrap, worker-level preemption and cohort reclamation, management-level preemption and seniority, 7-level TAS vs. No-TAS, Fair Sharing + `AdmissionFairSharing`, total worker cluster outages via `workerLostTimeout`, accelerated `waitForPodsReady`, and live 5-chamber `cluster-scraper` plain & `--hash-names` capture) are deterministically generated via `make self-tests-multikueue` (`./bin/kueue-optimizer gen-scenarios self-tests-multikueue`) from `internal/scenariogen/multikueue/` (with shared builders in `internal/scenariogen/common/`).

1. **Always isolate multi-chamber runs and verify metrics programmatically**: Follow `testscenarios/self-test-multikueue/AGENTS.md` — assign each run a disjoint `--namespace-prefix`, `--base-port` (stride `>= 1 + workers`, keeping at most `8` total concurrent `kueue-optimizer` chambers active across single-cluster and MultiKueue runs; see [`DETAILS.md#prerequisites`](DETAILS.md#prerequisites)), and `--metrics-json-out`, then validate with `./bin/kueue-optimizer verify self-test` or `verify self-test-pair`.
2. **Never allow drift**: Whenever `internal/scenariogen/multikueue/` changes or drift is suspected, regenerate and check:
   ```bash
   make self-tests-multikueue
   make self-tests-multikueue-check
   ```

---

## Use "`kueue-optimizer` Chambers" (Never "KWOK Chambers") & Enforce Per-Run Isolation

**Mandatory rule:** Across all documentation, reports, commit messages, code comments, and agent responses, always refer to the isolated evaluation environments as **`kueue-optimizer` chambers** (or **`kueue-optimizer` evaluation chambers**, e.g. `--namespace kueue-optimizer-chamber-<id>`) — **never** refer to them as `"KWOK chambers"` or `"KWOK + Kueue + JobSet chambers"`.

- **Whole environment:** Always call the isolated evaluation namespace/environment a **`kueue-optimizer` chamber** (`kueue-optimizer-chamber-<id>`).
- **Individual components only:** Use `KWOK` strictly when referring to specific KWOK components or CRDs inside a `kueue-optimizer` chamber — such as `kwok-kube-apiserver`, `kwok-etcd`, `kwok-controller`, `kwok-kube-scheduler`, `kwok-kube-controller-manager`, `kwok-registry`, KWOK `Stage` rules, or simulated KWOK `Node` objects.
- **Strict per-run isolation:** Always execute scenarios, self-tests, and A/B arms in **separate isolated chambers** (`--namespace kueue-optimizer-chamber-<id> --port 164XX` per run). Although `./bin/kueue-optimizer metrics` (`pkg/metrics/`) subtracts pre-run baselines for Counters and Histograms (see [`TESTRUNNER.md`](TESTRUNNER.md#block-b-kueue-optimizer-chamber-summary-report-header)), reusing a chamber via `--skip-chamber-deploy` does **not** isolate Kueue controller `Configuration`, Prometheus scrape intervals, or residual Gauge/TSDB series from prior runs — reserve `--skip-chamber-deploy` strictly for iterative debugging of the exact same queue/controller setup. Check for leftover chambers across all prefixes via `kubectl get ns -l kueue-optimizer.gke.io/chamber=true`.

---

## Store All Ad-Hoc Kueue Images & Custom Builds in the Per-Chamber In-Memory Registry

Every isolated evaluation chamber (`--namespace kueue-optimizer-chamber-<id>`) runs its own dedicated, ephemeral OCI Distribution v2 registry (`deployment/kwok-registry`, `Service/kwok-registry` on `NodePort 30500 + (port - 16443)`, backed strictly by kernel `tmpfs` RAM at `/var/lib/registry` as defined in `deploy/base/registry.yaml`).

**Mandatory rule:** Whenever you build, test, compare, or deploy any ad-hoc, locally modified, experimental, or custom-version Kueue controller image (or any other ad-hoc chamber container image), you MUST store and serve it through the target chamber's in-memory registry via `./bin/kueue-optimizer testrunner` or `./bin/kueue-optimizer registry`:

1. **Always push ad-hoc Kueue builds/tags into the target chamber's `kwok-registry`:**
   - **Run a local Docker image in an isolated chamber** (automatically stages `kwok-registry`, pushes `localhost:<registry-port>/kueue:<tag>`, pins `@sha256:<digest>`, and rolls out `deployment/kueue-controller-manager`):
     ```bash
     make build-cli
     ./bin/kueue-optimizer testrunner testscenarios/<path/to/scenario> \
       --namespace kueue-optimizer-chamber-exp1 --port 16451 \
       --kueue-image <local-kueue-image>:<tag>
     ```
   - **Build Kueue directly from a local source checkout and push into the chamber registry**:
     ```bash
     ./bin/kueue-optimizer testrunner testscenarios/<path/to/scenario> \
       --namespace kueue-optimizer-chamber-exp2 --port 16452 \
       --kueue-build-dir ./kueue
     ```
   - **Push, build, hot-swap, inspect, or reclaim RAM in a live chamber** via `./bin/kueue-optimizer registry`:
     ```bash
     ./bin/kueue-optimizer registry push <local-image> --namespace kueue-optimizer-chamber-exp1 --port 16451 --tag adhoc --set-kueue
     ./bin/kueue-optimizer registry build-kueue ./kueue --namespace kueue-optimizer-chamber-exp1 --port 16451 --tag adhoc --set-kueue
     ./bin/kueue-optimizer registry status --namespace kueue-optimizer-chamber-exp1 --port 16451
     ./bin/kueue-optimizer registry delete kueue:adhoc --namespace kueue-optimizer-chamber-exp1 --port 16451
     ```
2. **Never push ad-hoc or experimental Kueue images to external remote registries:** Do not push temporary/development Kueue images to shared external registries (`gcr.io`, `*.pkg.dev` / Artifact Registry, Docker Hub, etc.) for chamber evaluation.
3. **Never bypass the chamber registry with manual node mutations or manifest edits:** Never run manual `ctr -n k8s.io images import` on worker nodes, never deploy privileged node DaemonSets or modify node `containerd` configs, and never hardcode ad-hoc tags or `localhost:<port>/...` digests into `deploy/base/kueue.yaml` or other tracked manifests under `deploy/`.
4. **Maintain strict per-chamber image isolation across A/B arms:** When comparing two Kueue versions (`Arm A` vs. `Arm B`), push each arm's image into its own chamber's isolated registry (`kueue-optimizer-chamber-arm-a` vs. `kueue-optimizer-chamber-arm-b`). Deleting the chamber namespace automatically frees 100% of its `tmpfs` registry pages in RAM.

---

## Stage All Experiments in `my-experiments/` with Critical, Plain-Language Reporting

All Kueue scheduler code patches, admission/preemption policy designs, topology/sectioning studies, and experimental hypotheses evaluated in **`kueue-optimizer` chambers** — covering positive, mixed, conditional, and negative ("what didn't work") outcomes — MUST by default be staged under the top-level [`my-experiments/`](my-experiments/README.md) directory following [`my-experiments/AGENTS.md`](my-experiments/AGENTS.md). Because `.gitignore` ignores everything inside `my-experiments/` except `README.md`, `AGENTS.md`, and `_template/`, local experiment runs and private trace metrics stay out of Git unless explicitly published:

1. **Date-prefixed directory per experiment (`my-experiments/<YYYYMMDD>-<short-kebab-slug>/`):**
   - Prefix every experiment folder with its 8-digit UTC start date `YYYYMMDD` (never sequential `01-`, `02-` numbers) for chronological ordering and to avoid branch collisions: start from `cp -r my-experiments/_template "my-experiments/$(date -u +%Y%m%d)-<short-kebab-slug>"` and include all required artifacts:
     - **Mandatory Three-Report Suite (Audience-Tailored Documentation)**:
       - `EXECUTIVE_SUMMARY.md` — Sober, plain-language summary for leadership (not a sales pitch). Covers what was tested, main metric changes, regressions and trade-offs, operational/maintenance costs, simulation limitations (synthetic vs. production-scraped traces, time compression), lessons from failed iterations, and when the change should *not* be used. Never invent speculative fleet-ROI dollar figures or claim guaranteed production wins from chamber runs.
       - `ENGINEER_SUMMARY.md` — Straightforward technical guide written for engineers or SREs with basic Kueue knowledge (`ClusterQueue`, `LocalQueue`, `Cohort`, `ResourceFlavor`, Preemption, `TAS`): explains how the mechanism works with clear diagrams, documents every idea tested that did not work and why, summarizes `kueue-optimizer` chamber A/B metrics alongside a dedicated **Limitations, Regressions & Failure Modes** section, and provides Day-2 flags, Prometheus metrics, and debugging steps.
       - `DETAILED_REPORT.md` — Complete technical and quantitative report written in plain technical English (no theatrical framing): covers the problem formulation and invariants, file-by-file symbol breakdown, iteration history, full per-chamber and per-reason tables across all `kueue-optimizer` chambers, complexity/concurrency analysis, a dedicated **Critical Assessment & Threats to Validity** section, and failure postmortems.
     - `README.md` — Top-level experiment overview and navigation hub linking directly to `EXECUTIVE_SUMMARY.md`, `ENGINEER_SUMMARY.md`, `DETAILED_REPORT.md`, `SETUP.md`, `artifacts/` (when present), and patches.
     - `SETUP.md` — Copy-paste step-by-step reproduction guide with exact pinned versions, patch verification & unit test commands, per-chamber in-memory `kwok-registry` build/push commands, isolated `kueue-optimizer` chamber launch commands (`Arm A` vs. `Arm B`), and cleanup verification.
     - `kueue.patch` *(for single-variant experiments)* — Unified git patch against the pinned `KUEUE_BASE_COMMIT_SHA` (or comment-only metadata header for pure-config experiments), verified with `git apply --check --allow-empty` (Git `>= 2.35`; skip `git apply` when no `diff --git ` hunks exist). For multi-option experiments, place option-specific patches under `artifacts/option-<N>-<slug>/kueue.patch` instead of duplicating at the root.
     - `kueue-optimizer.patch` *(when any `cmd/`, `pkg/`, `internal/`, `deploy/`, or manifest file was modified for the experiment)* — Single unified git patch against the base `kueue-optimizer` commit SHA (`git apply --allow-empty my-experiments/<YYYYMMDD>-<slug>/kueue-optimizer.patch`), verified with `git apply --check --allow-empty`.
     - `config/` — `versions.env` (exact commit SHAs, container images/digests, Go version, and `kueue-optimizer testrunner` flags) + complete zero-ellipsis YAML manifests used in the experiment.
     - `artifacts/` *(whenever an experiment or report recommends one or more deployable configuration options/profiles, custom manifests, or config changes)* — Self-contained `artifacts/README.md` index plus one subdirectory per recommended option/profile (e.g., `artifacts/option-1-.../`, `artifacts/option-2-.../`, `artifacts/option-3-.../`) containing complete, zero-ellipsis `kubectl apply`-ready YAML bundles, a field-by-field `config-diff-vs-default.md` against the baseline configuration, and any option-specific Kueue code patch (`artifacts/option-<N>-<slug>/kueue.patch` verified with `git apply --check --allow-empty`).
2. **Write critical, plain-language experiment reports (never overhype):**
   - **Use plain language without exaggerated superlatives:** Across all generated reports (`EXECUTIVE_SUMMARY.md`, `ENGINEER_SUMMARY.md`, `DETAILED_REPORT.md`, `README.md`, and `artifacts/README.md`), write in a neutral, matter-of-fact engineering tone. Do not use promotional buzzwords, inflated labels, or superlatives (never use terms like `"breakthrough"`, `"champion"`, `"universal"`, `"massive"`, `"dramatic"`, `"revolutionary"`, `"unbreakable"`, `"flawless"`, `"zero-trust"`, `"100% proven"`, `"forensic dossier"`, or exclamation points in prose, headings, or tables). Do not label empirical observations, heuristics, or basic accounting properties as `"Theorems"` or `"Laws"`. Use measured status labels: `Effective with trade-offs`, `Conditional improvement`, `Mixed / inconclusive`, or `Negative result` (plus `In progress` for drafts).
   - **Give trade-offs, regressions, and failure modes equal weight to positive metrics:** Every generated report MUST explicitly examine what got worse or became more fragile—such as tail wait times (`P90`/`P99`/`MAX`), starvation of specific job sizes or priority tiers, eviction churn and wasted compute, fairness drift, parameter sensitivity, or added code/configuration complexity. If a simpler baseline or declarative config achieves most of the benefit without custom code, state that clearly.
   - **Publish all reported times in original (uncompressed) trace time (`raw_chamber_time × speedup`):** Across all experiment reports and summaries, scale every reported time metric, evaluation window, throughput interval (for example, `"Completed Workloads (in 6h)"`, not `"(in 10 min)"`), admission wait time (`P50`/`P90`/`P99`/`AVG`/`MAX`), execution/makespan duration, timeout/backoff, and effective controller time parameter back to the original trace timescale (`raw_chamber_time × speedup`, so a `1s` wait at `--speedup 20` is reported as `20s`, not `1s`). Reserve compressed chamber wall-clock durations strictly for wall-clock CLI flags (`--duration`, `--scrape-interval`, `--speedup`), chamber execution-cost notes, and simulation-fidelity caveats (explicitly labeled as wall-clock chamber time). By contrast, controller-timer CLI flags (`--afs-usage-half-life`, `--afs-sampling-interval`, `--wait-for-pods-ready-*`, `--worker-lost-timeout`, `--multikueue-gc-interval`) already accept **original trace time** and are divided by `--speedup` by `kueue-optimizer testrunner` (subject to any lower floor) — do **not** pre-divide them when launching chambers or re-multiply them when reporting.
   - **Be critical of simulation fidelity, sample size, and small deltas:** `kueue-optimizer` chambers replay synthetic or historical traces under time compression (`--speedup`). Every report must state upfront whether the tested scenario is synthetic or production-scraped, explain how time compression or scenario assumptions limit generalizability, and avoid extrapolating chamber numbers into guaranteed production fleet wins. Describe small improvements (e.g., 1–2 percentage points or deltas within run-to-run controller timing jitter) as modest or inconclusive rather than decisive wins. Replays are not deterministic. Run at least `3` replicates per arm for decision-grade claims and report the run-to-run spread. Follow the chamber-length and `--speedup` limits in [`SPEEDUP.md`](SPEEDUP.md).
3. **Never commit experiment-specific code or manifest changes outside `my-experiments/<YYYYMMDD>-<slug>/`:** Never leave or commit experiment-specific code, custom report sections, flags, or ad-hoc hooks in `cmd/`, `pkg/`, `internal/`, `deploy/`, `kueue/`, or any shared repository file outside the experiment's own directory. Always check `git status --short` and `git -C kueue status --short` before making edits, prefer temporary detached `git worktree`s for `kueue/` (so both arms pin cleanly to `KUEUE_BASE_COMMIT_SHA` without modifying the user's primary `./kueue` checkout), stash all experiment-specific Kueue changes into root `kueue.patch` (single-variant) or `artifacts/option-<N>-<slug>/kueue.patch` (multi-option) and all experiment-specific repository changes into `my-experiments/<YYYYMMDD>-<slug>/kueue-optimizer.patch`, verify with `git apply --check --allow-empty` (Git `>= 2.35`; skip comment-only patches without `diff --git ` hunks), and remove only the temporary worktrees or revert **only** the specific files the agent itself modified (never run blanket `git -C kueue checkout -- .`, `git -C kueue clean -fd`, or `git checkout -- deploy/` over unrelated user work).
4. **Never discard negative results:** Whenever an idea, heuristic, or configuration fails, causes flapping/starvation, or underperforms in `kueue-optimizer` chambers, stage its exact configuration/patch, failure metrics, and root-cause explanation in `my-experiments/` so future engineers and agents do not repeat the same dead end.
5. **Respect Gitignore privacy boundaries for local experiments & scrapes (vs. tracked `experiments/`):** Store local scraped traces under `my-scrapes/` and new experiment outputs (plus any confidential `--dictionary-file` mappings) under gitignored `my-experiments/` by default unless the user explicitly asks to stage a curated, anonymized/generic public example under tracked `experiments/` (which follows the exact same directory layout, patch isolation, and plain-language reporting standard). Never force-add (`git add -f`) private files in `my-experiments/` or `my-scrapes/`, and keep any personal experiment index in an untracked `my-experiments/CATALOG.md` rather than writing private metrics or identifiers into the tracked `my-experiments/README.md`.

---

## Licensing & Path Hygiene

1. **Copyright headers:** Every authored source file, script, Makefile, and YAML configuration in this repository MUST include the Apache 2.0 `Copyright 2026 Google LLC` license header (`// Copyright 2026 Google LLC` for Go files; `# Copyright 2026 Google LLC` for Shell, Makefile, and YAML files).
2. **Never hardcode machine-specific absolute paths:** Never write machine- or user-specific absolute filesystem paths (such as `/usr/local/...` or `/home/<user>/...`) into any Markdown documentation (`README.md`, `DETAILS.md`, `AGENTS.md`, `TESTRUNNER.md`, `SKILL.md`), generator source, or configuration file. Always use portable repository-relative paths (e.g., `./bin/kueue-optimizer`, `cmd/kueue-optimizer/`, `pkg/runner/`, `testscenarios/demo`, `skills/chamber-evaluation/SKILL.md`).

---

## Keep Repository Documentation & Project Structure in Sync (`README.md`, `DETAILS.md`, `TESTRUNNER.md`, `scraper/`)

**Mandatory rule:** Whenever you add, move, rename, or remove files, directories, packages, Make targets, CLI flags, chamber components, or test scenario suites, you MUST update the repository documentation — **especially `DETAILS.md` and its `Directory Structure` / project layout sections** — in the same change/commit so documentation never drifts from the codebase. Keep each topic in its **canonical doc home** and link across documents rather than duplicating CLI flag tables, host sizing numbers, or chamber-reuse rules across multiple files:

1. **`README.md` (Keep simple, understandable, and use-case-first — agent/prompt-driven entrypoint):**
   - Keep the top-level `README.md` concise, easy for newcomers to read, and centered on **what you can do with `kueue-optimizer` (use cases first)** and the **prompt-driven workflow using an AI coding agent (Gemini CLI, Antigravity, or Claude Code)** on top of this repository, supported by clear example prompts.
   - Do **not** bloat `README.md` with per-file directory trees, container image/component tables, detailed host sizing math, exhaustive CLI flag lists, or low-level manual recipes — put those details in `DETAILS.md` (or `TESTRUNNER.md` / `scraper/README.md`) and link to them from `README.md`.
   - Update `README.md` only when major user-facing capabilities, example prompts, or top-level documentation links change (for example, adding a new suite or top-level doc).
2. **`DETAILS.md` (Canonical home for architecture, `Directory Structure`, host prerequisites/per-chamber sizing, and manual CLI / `Makefile` workflows):**
   - Put all advanced and implementation-level project details here rather than in `README.md`.
   - Always update the `Directory Structure` tree in `DETAILS.md` whenever top-level files, Go packages under `cmd/kueue-optimizer/`, `pkg/`, or `internal/`, `deploy/` manifests, `scraper/` source/doc/module files, `testscenarios/` suites, `examples/`, `skills/`, or `docs/` entries are added, moved, renamed, or deleted.
   - Keep the chamber `Architecture` table, default control-plane tuning, opt-in `--single-pod` docs, image versions, `Prerequisites` (exact `deploy/base/*.yaml` `6,885m / 10,366Mi` and `deploy/single-pod/chamber.yaml` `6,400m / 10,622Mi` requests, plus `go.mod` / `scraper/.go-version`), and manual CLI / `Makefile` commands aligned with `deploy/base/`, `deploy/single-pod/`, `Makefile`, `go.mod`, and `cmd/kueue-optimizer/`.
   - Before committing, cross-check the `Directory Structure` tree in `DETAILS.md` against tracked files (`git ls-files`) to confirm nothing new is omitted and no removed paths remain listed.
3. **`TESTRUNNER.md` (Canonical home for `kueue-optimizer testrunner` & `metrics` CLI flags, controller-config precedence, `2s` auto-scrape rules, `--skip-chamber-deploy` reuse semantics, and metrics interpretation):** Update CLI flags, replay mechanics, or output section descriptions (`1`–`4`, `5.1`–`5.4`, and MultiKueue differences) whenever `cmd/kueue-optimizer/`, `pkg/runner/`, or `pkg/metrics/` change user-facing behavior.
4. **`scraper/README.md` & `scraper/SCRAPER-SCHEMA.md` (Canonical home for `cluster-scraper` CLI flags, RBAC, sanitization, and NDJSON schemas):** Update whenever `scraper/` changes.
5. **`SPEEDUP.md` (Canonical home for chamber duration and `--speedup` limits, run-to-run reproducibility, and the list of timers that `--speedup` scales):** Update it whenever `kueue-optimizer testrunner` changes how it scales a timer, or new fidelity measurements change the recommended ranges. Link to it from `README.md`, `TESTRUNNER.md`, and `skills/` instead of repeating its thresholds.

---

## Keep Repository Agent Skills (`skills/*/SKILL.md`) in Sync

**Mandatory rule:** Whenever you make significant changes to chamber orchestration, MultiKueue federation, scenario schemas, scenario generation/README tooling, or metrics evaluation, you MUST review and update **all three** repository skills — `skills/chamber-evaluation/SKILL.md`, `skills/multikueue-chambers/SKILL.md`, and `skills/generate-testscenario/SKILL.md` — in the same change/commit (linking to `DETAILS.md` and `TESTRUNNER.md` for canonical sizing/flag tables rather than duplicating them):

1. **Testrunner, MultiKueue, or Chamber Manager changes:** CLI flags, time-compression/duration logic, port-forwarding rules, prerequisite CR synthesis (`RuntimeClass`, `Topology`, `ResourceFlavor`, `Cohort`, `WorkloadPriorityClass`), `infra-pods` handling, or MultiKueue federation orchestration in `cmd/kueue-optimizer/`, `pkg/runner/`, `pkg/chamber/`, or `pkg/k8sclient/`.
2. **Chamber deployment or manifest changes:** Control-plane topology, component versions, KWOK stage rules, or bootstrap manifests in `deploy/base/`, `deploy/overlays/`, or `deploy/scripts/generate.sh`.
3. **Metrics report changes:** Formulas, columns, single-chamber sections (`5.1`–`5.4`), MultiKueue fleet/management sections (`1`–`5`, including Section 1 `MGR ADM` `SHARE` basis, Section `2b` `managerQuotaRows`, `3d`, and `4b`), subtitles, or workload classification rules in `cmd/kueue-optimizer/cmd_metrics.go` or `pkg/metrics/`.
4. **Scenario schema, generator, or methodology changes:** `scraper/SCRAPER-SCHEMA.md`, `pkg/schema/`, `pkg/scenarioreadme/`, `internal/scenariogen/`, scenario directory conventions, per-scenario `AGENTS.md` requirements, `testscenarios/self-tests/`, or `testscenarios/self-test-multikueue/`.

---

## Always Commit with High-Verbosity, Structured Messages

**Mandatory rule:** Every Git commit MUST include a clear subject line followed by a detailed, multi-section body covering all three of the following:

1. **Goal & Motivation (`Why`):** Explain the underlying objective, problem statement, or benchmark/engineering requirement that motivated the change.
2. **Detailed Summary of Changes (`What` & `How`):** Provide a concrete technical breakdown of every meaningful code, configuration, schema, generator, or documentation modification (including key formulas, parameters, flags, data structures, and any regenerated files).
3. **Side Effects, Trade-offs & Implications:** Explicitly document potential side effects, behavioral shifts, impact on benchmark results or scheduler metrics, interactions with existing scenarios/scripts, backward-compatibility considerations, and operational caveats.
