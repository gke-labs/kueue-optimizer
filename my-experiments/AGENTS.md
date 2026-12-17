# Agent Instructions — `my-experiments/` Archive & Reproducibility Standard

This directory is the default engineering archive for **all Kueue and scheduler experiments** evaluated in **`kueue-optimizer` chambers** — covering **positive, mixed, conditional, and negative ("what didn't work") results**. Preserving negative results and honest trade-offs with exact patches, configurations, versions, and quantitative failure root causes prevents future engineers and agents from repeating dead ends.

Everything inside `my-experiments/` **except** `README.md`, `AGENTS.md`, and `_template/` is ignored by Git via the root [`.gitignore`](../.gitignore) so local experiments, private cluster metrics, logs, and confidential `--dictionary-file` mappings do not leak accidentally.

---

## Mandatory Rule 1: Directory Naming (`<YYYYMMDD>-<slug>`) & Required File Layout

By default, every experiment MUST live in its own self-contained subdirectory under `my-experiments/` prefixed with the experiment's **start date in `YYYYMMDD` format**:

```text
my-experiments/<YYYYMMDD>-<short-kebab-slug>/
```

where `<YYYYMMDD>` is the 8-digit UTC start date of the experiment (for example `20261203`) — ensuring natural chronological sorting and zero numbering conflicts across parallel branches — and `<short-kebab-slug>` concisely identifies the hypothesis or mechanism under test. Never prefix experiment folders with sequential numbers (`01-`, `02-`, etc.).

Every experiment directory MUST contain all of the following standardized artifacts (including the **mandatory 3-tier audience report suite**: `EXECUTIVE_SUMMARY.md`, `ENGINEER_SUMMARY.md`, and `DETAILED_REPORT.md`):

```text
my-experiments/<YYYYMMDD>-<short-kebab-slug>/
├── EXECUTIVE_SUMMARY.md   # Plain-language summary for leadership (metrics, trade-offs, limitations, risks & rollout)
├── ENGINEER_SUMMARY.md    # Straightforward technical guide for engineers (mechanism, regressions, failed ideas & ops)
├── DETAILED_REPORT.md     # Complete technical & quantitative report (formulation, code map, all chamber runs & validity limits)
├── README.md              # Top-level experiment overview & navigation hub linking all three reports + artifacts
├── SETUP.md               # Copy-paste step-by-step reproduction guide with exact pinned versions & kueue-optimizer chamber commands
├── kueue.patch            # Single-variant unified git patch against pinned upstream Kueue commit SHA (omit here when using per-option patches under artifacts/)
├── kueue-optimizer.patch  # Optional single unified git patch when any cmd/, pkg/, internal/, or deploy/ file was modified for the experiment
├── config/
│   ├── versions.env       # Machine-readable exact commit SHAs, container image tags/digests, Go version, and testrunner parameters
│   └── *.yaml             # Complete, zero-ellipsis Kubernetes / Kueue / ClusterQueue / Cohort / controller configuration manifests
└── artifacts/             # Required whenever an experiment or report recommends deployable configuration options/profiles or YAML changes:
    ├── README.md          # Comparison table, trade-offs, rollout order, and links across all recommended options
    └── option-<N>-<slug>/
        ├── 01-*.yaml      # Numbered, standalone, zero-ellipsis `kubectl apply`-ready YAML manifests for that option
        ├── kueue.patch    # Option-specific unified git patch against pinned upstream Kueue commit SHA (use here for multi-option experiments instead of duplicating at the root)
        └── config-diff-vs-default.md  # Field-by-field diff table comparing baseline vs. this option
```

Whenever an experiment or report evaluates or recommends concrete configuration options, profiles, or manifest changes (for example `Option 1 / Profile A`, `Option 2 / Profile B`, `Option 3 / Profile C`), you MUST create `my-experiments/<YYYYMMDD>-<short-kebab-slug>/artifacts/` containing `artifacts/README.md` plus a dedicated subdirectory per option (`option-1-.../`, `option-2-.../`, etc.) with numbered, zero-ellipsis `kubectl apply`-ready YAML files and `config-diff-vs-default.md` so operators can adopt any option directly without piecing snippets together from prose reports.

Use `my-experiments/_template/` as the starting skeleton whenever creating a new experiment directory (`cp -r my-experiments/_template "my-experiments/$(date -u +%Y%m%d)-<short-kebab-slug>"`).

- **Documented Custom Exceptions via Directory-Scoped `AGENTS.md`**: When the user explicitly requests packaging an experiment with a custom layout (for example, a direct upstream `kubernetes-sigs/kueue` PR cross-check packaged as a single consolidated report `README.md` + root `kueue.patch`), the experiment directory MUST include its own dedicated `AGENTS.md` explaining why it is an exception and defining its local invariants. Agents MUST respect any directory-scoped `my-experiments/<YYYYMMDD>-<slug>/AGENTS.md` and never overwrite or split a documented single-report exception.

---

## Mandatory Rule 2: Self-Contained Patch Isolation (`kueue.patch` & `kueue-optimizer.patch` — Never Commit Experiment Code Outside `my-experiments/`)

1. **Zero experiment-specific code outside `my-experiments/<YYYYMMDD>-<slug>/`:** Never leave or commit experiment-specific code, flags, custom report sections, or ad-hoc hooks in `cmd/`, `pkg/`, `internal/`, `deploy/`, `kueue/`, or any shared repository file outside the experiment's own folder. Always capture all experiment-specific changes as unified git patch files inside `my-experiments/<YYYYMMDD>-<slug>/` — place `kueue.patch` at the experiment root for single-variant experiments, or at `artifacts/option-<N>-<slug>/kueue.patch` when recommending multiple options — and isolate or revert only your own changes so unrelated user work is never lost:
   - **Check status first & prefer temporary worktrees:** Before modifying `kueue/` or repository files, run `git status --short` and `git -C kueue status --short` to record any pre-existing user edits. For `kueue/`, prefer temporary detached `git worktree` checkouts (`WT_ROOT="$(mktemp -d)"`, `git -C kueue worktree add --detach "${WT_ROOT}/kueue-base" <KUEUE_BASE_COMMIT_SHA>`, and a second worktree for the patched arm) so both arms are pinned to the same base commit and the user's primary `./kueue` checkout is never overwritten.
   - **`kueue.patch`** — Single unified git patch against the exact pinned `KUEUE_BASE_COMMIT_SHA` in `kueue/` (including both modified tracked files and any newly created files via `git diff --no-index /dev/null <new-file>`):
     ```bash
     git -C "${WT_ROOT}/kueue-patched" apply --check --allow-empty "${REPO_ROOT}/my-experiments/<YYYYMMDD>-<slug>/kueue.patch"
     git -C "${WT_ROOT}/kueue-patched" apply --allow-empty "${REPO_ROOT}/my-experiments/<YYYYMMDD>-<slug>/kueue.patch"
     ```
     *(Use `--allow-empty` with Git `>= 2.35` so header-only pure-config patches succeed; on older Git, skip `git apply` when the patch has no `diff --git ` hunks.)*
   - **`kueue-optimizer.patch`** *(whenever any `cmd/`, `pkg/`, `internal/`, or `deploy/` file was modified for the experiment)* — Single unified git patch against `KUEUE_OPTIMIZER_COMMIT_SHA` capturing all experiment-specific repository changes:
     ```bash
     git apply --check --allow-empty my-experiments/<YYYYMMDD>-<slug>/kueue-optimizer.patch
     git apply --allow-empty my-experiments/<YYYYMMDD>-<slug>/kueue-optimizer.patch
     ```
   - **Safe cleanup (never wipe unrelated user work):** After generating and verifying the patch(es), remove only the temporary worktrees (`git -C kueue worktree remove --force "${WT_ROOT}/..."`) or revert **only** the specific files the agent itself modified (for example via `git apply -R` of the generated patch or `git stash push` on explicit paths). Never run blanket `git -C kueue checkout -- .`, `git -C kueue clean -fd`, or `git checkout -- deploy/` when unrelated uncommitted or untracked files may exist.
2. **Verify patch applicability before finishing:** Always run `git apply --check --allow-empty` (or skip when comment-only on Git `< 2.35`) on every patch file in the experiment folder to guarantee zero corrupt hunks or missing context lines.
3. **Pure configuration / policy experiments:** If an experiment modifies zero lines of Kueue Go source code (testing pure `ClusterQueue`, `Cohort`, `ResourceFlavor`, `Topology`, or `WorkloadPriorityClass` manifests against upstream Kueue), `kueue.patch` MUST still exist with a structured metadata header recording the exact tested `KUEUE_BASE_COMMIT_SHA` (`git describe` version) or immutable image `@sha256:` digest and any `deploy/base/kueue.yaml` flag/env overrides. Pass `--allow-empty` when checking/applying header-only patches (Git `>= 2.35`), or exempt comment-only files containing no `diff --git ` hunks from `git apply`.

---

## Mandatory Rule 3: Exact Version Pinning (`config/versions.env` & `SETUP.md`)

Every experiment's `config/versions.env` and `SETUP.md` MUST record the exact software versions used during evaluation so anyone can recreate the identical environment months or years later:

- `KUEUE_OPTIMIZER_COMMIT_SHA` — Git commit SHA of this repository at evaluation time.
- `KUEUE_BASE_COMMIT_SHA` & `KUEUE_GIT_DESCRIBE` — Exact upstream `kubernetes-sigs/kueue` base commit SHA and `git describe --tags --always` string against which `kueue.patch` applies cleanly. Pin **both** Control (`Arm A`) and Treatment (`Arm B`) to this exact base commit (via `--kueue-build-dir` from clean worktrees) or to the same immutable `@sha256:` image digest (`--kueue-image`) — never compare a patched local build against a floating `:main` tag.
- `JOBSET_COMMIT_SHA` & `JOBSET_GIT_DESCRIBE` — Exact upstream `kubernetes-sigs/jobset` commit SHA and version.
- `K8S_APISERVER_IMAGE`, `ETCD_IMAGE`, `KWOK_CONTROLLER_IMAGE`, `PROMETHEUS_IMAGE`, `REGISTRY_IMAGE`, `UPSTREAM_KUEUE_IMAGE`, `UPSTREAM_JOBSET_IMAGE` — Exact control-plane container image refs used in the `kueue-optimizer` chamber (`deploy/base/*.yaml`); resolve floating `:main` tags to immutable `@sha256:` digests in `config/versions.env`.
- `GO_VERSION` — Exact Go compiler version (`go version`) used when building custom Kueue binaries/images.
- `SCENARIO_PATH` *(or a `SCENARIO_PATHS` array when evaluating multiple scenarios)*, `SPEEDUP`, `DURATION`, `SCRAPE_INTERVAL` — Exact `./bin/kueue-optimizer testrunner` invocation flags (always pass `--scrape-interval "${SCRAPE_INTERVAL}"` explicitly on every arm).

---

## Mandatory Rule 4: Critical, Plain-Language Experiment Reports (`EXECUTIVE_SUMMARY.md`, `ENGINEER_SUMMARY.md`, `DETAILED_REPORT.md`, `README.md`)

Every experiment MUST generate three distinct, standalone audience-tailored Markdown reports inside `my-experiments/<YYYYMMDD>-<slug>/` (plus `README.md` linking all three prominently at the top). All generated reports MUST follow a **critical, plain-language engineering style without overhyping or exaggerated superlatives**:

### Report Tone, Vocabulary, and Critical Analysis Standards (Applies to All Reports)
1. **Plain language, zero exaggerated superlatives:**
   - Write in a neutral, direct, matter-of-fact engineering tone. Never write reports like a sales pitch or press release.
   - Do **not** use promotional buzzwords, inflated labels, or superlatives such as `"breakthrough"`, `"champion"`, `"universal"`, `"massive"`, `"dramatic"`, `"revolutionary"`, `"unbreakable"`, `"flawless"`, `"zero-trust"`, `"100% proven"`, `"unanimous win"`, `"forensic dossier"`, or exclamation marks (`!`) in prose, headings, or metric tables.
   - Do **not** call empirical observations, heuristics, or basic accounting properties `"Theorems"` or `"Laws"` — refer to them plainly as observations, properties, or mechanisms.
   - Use measured status/verdict labels (`Effective with trade-offs`, `Conditional improvement`, `Mixed / inconclusive`, `Negative result`, plus `In progress` for drafts) rather than `"PROVEN — CHAMPION"`.
2. **Mandatory critical scrutiny of trade-offs, regressions, and complexity:**
   - Give negative effects and caveats equal prominence to positive metrics. In every report, explicitly identify what regressed or traded off when another metric improved — such as tail wait times (`P90`/`P99`/`MAX`), starvation of specific job sizes or priority tiers, eviction churn and wasted compute from preempted jobs, fairness drift across queues, parameter sensitivity, or controller CPU/memory overhead.
   - Weigh the size of the improvement against the maintenance and operational cost (custom Kueue patch size, alpha feature flags, fragile threshold tuning, or extra CRDs/queues). If a simpler declarative configuration achieves most of the benefit without code changes, state that plainly.
3. **Honest assessment of simulation fidelity, sample size, and small deltas:**
   - State upfront whether each tested scenario is **synthetic** (e.g., constructed from a rough description or parameter sweep) or **derived from a production trace**, along with the sample size, duration, and `--speedup` compression factor.
   - **Publish all reported times in original (uncompressed) trace time (`raw_chamber_time × speedup`):** `kueue-optimizer metrics` prints raw chamber wall-clock times compressed by `--speedup`. In all experiment reports (`README.md`, `EXECUTIVE_SUMMARY.md`, `ENGINEER_SUMMARY.md`, `DETAILED_REPORT.md`, and `artifacts/README.md`), scale **every** reported time value back to original scenario time by multiplying by `--speedup` — including evaluation window lengths, completion/throughput intervals (for example, `"Completed Workloads (in 6h)"`, not `"(in 10 min)"`, when a `6h` trace is replayed in `10m` at `36x`), admission wait times (`P50`, `P90`, `P99`, `AVG`, `MAX` — e.g., `1s` measured at `--speedup 100` is published as `100s` / `1.7m`, never as `1s`), execution durations, makespans, timeouts/backoffs, TPU-hours/seconds, and effective controller time parameters (such as `AdmissionFairSharing` half-life and sampling interval). State the `--speedup` factor explicitly, reserve compressed chamber wall-clock durations strictly for wall-clock CLI flags (`--duration`, `--scrape-interval`, `--speedup`), chamber runtime-budget notes, and simulation-fidelity caveats (explicitly labeled as wall-clock chamber time), and note that tiny raw waits (`~1–2s` wall clock) include uncompressed controller reconciliation latency amplified by `× speedup`. Note that controller-timer CLI flags (`--afs-usage-half-life`, `--afs-sampling-interval`, `--wait-for-pods-ready-*`, `--worker-lost-timeout`, `--multikueue-gc-interval`) already accept **original trace time** and are automatically scaled by `1 / --speedup` in `kueue-optimizer testrunner` — do **not** pre-divide them when launching chambers or re-multiply them when reporting (verify the actual scaled value printed by `--dry-run` in case a minimum floor clamped it).
   - Explain how time compression (`--speedup`) and simulated KWOK execution limit the findings (for example, controller reconciliation latency represents a larger fraction of compressed pod runtime, and node/network failures or real workload variance are absent).
   - Never extrapolate chamber metrics into speculative fleet dollar savings or guaranteed production wins.
   - Treat small improvements (e.g., `1–2` percentage points of saturation or a few seconds of wait time within run-to-run timing jitter) as modest or inconclusive rather than decisive.

### Required Report Structure & Contents
1. **`EXECUTIVE_SUMMARY.md` — Plain-Language Summary & Trade-Off Assessment for Leadership**:
   - **Audience**: Engineering Leadership, Product Managers, and Capacity Planners.
   - **Style**: Clear, sober, jargon-free plain English focused on what was tested, what changed, what traded off, and whether the complexity is justified.
   - **Required Sections**:
     1. *Summary & Key Metric Scorecard* (Before vs. After table showing both improvements and regressions across throughput, utilization, wait times, evictions, and complexity).
     2. *The Problem in Plain Language* (clear explanation of the scheduling bottleneck and under what conditions it occurs).
     3. *How the Proposed Change Works* (plain-language explanation without dense code or math).
     4. *Trade-Offs, Limitations, What Didn't Work, & Rollout Considerations* (explicitly covering regressions, synthetic vs. production simulation limits, operational risks, when **not** to use this approach, and staged validation steps `off -> shadow -> enforce`).
2. **`ENGINEER_SUMMARY.md` — Straightforward Technical Guide for Engineers**:
   - **Audience**: Software Engineers, SREs, and Platform/ML Infrastructure Engineers who understand basic Kueue concepts (`Workload`, `LocalQueue`, `ClusterQueue`, `Cohort`, `ResourceFlavor`, Preemption, and `TAS`).
   - **Style**: Direct technical prose with clear Mermaid diagrams — easy to understand and critically evaluate without reading source files first.
   - **Required Sections**:
     1. *Context on the Relevant Kueue Path & Bottleneck*.
     2. *How the Mechanism Works Under the Hood* (Mermaid flow diagram + clear explanation of each step and assumption).
     3. *What Ideas Were Tested That Didn't Work — And Why* (table and walkthrough pairing failed attempts with observed regressions and root causes).
     4. *`kueue-optimizer` Chamber A/B Results, Regressions, & Edge-Case Failure Modes* (balanced summary of where the change helps, where it hurts, and sensitivity to workload mix or tuning parameters).
     5. *Day-2 Operations & Debugging* (CLI flags, env vars, Prometheus metrics, log lines, overhead bounds, and rollback/disable steps).
3. **`DETAILED_REPORT.md` — Complete Technical & Quantitative Report**:
   - **Audience**: Scheduler Engineers, Kueue Maintainers, and Reproducibility Reviewers.
   - **Style**: Thorough, objective technical documentation preserving formulas, code symbols, iteration history, and full run tables in plain technical English.
   - **Required Sections**:
     1. *Problem Statement, Queueing Behavior, & Falsifiable Hypotheses*.
     2. *Technical Formulation, Accounting Rules, & Invariants*.
     3. *Code Architecture & File-by-File Symbol Breakdown* (`kueue.patch` & `kueue-optimizer.patch`).
     4. *Iteration History & Ablation Progression*.
     5. *Catalog of Failed / Disproven Ideas & Root-Cause Postmortems*.
     6. *Complete Per-Chamber & Per-Reason Quantitative Dataset Across All Isolated `kueue-optimizer` Chamber Runs*.
     7. *Critical Assessment, Regressions, Threats to Validity, & Reproduction Reference* (analyzing tail regressions, run-to-run variance, `--speedup` distortion, synthetic trace assumptions, and conditions where the hypothesis fails).
4. **`README.md` — Top-Level Experiment Index & Overview**:
   - Opens with an **Audience-Tailored Report Suite** table linking directly to `EXECUTIVE_SUMMARY.md`, `ENGINEER_SUMMARY.md`, `DETAILED_REPORT.md`, `SETUP.md`, `kueue.patch`, and `kueue-optimizer.patch`, followed by the pinned component versions table and a concise, balanced 7-section summary (including limitations and trade-offs).

---

## Mandatory Rule 5: `kueue-optimizer` Chamber Naming, In-Memory Registry, Data Privacy & Path Hygiene

Every file under `my-experiments/` MUST strictly obey all repository-wide rules from root `AGENTS.md`:

1. **Always call evaluation environments "`kueue-optimizer` chambers" (never "KWOK chambers"):** Refer to the isolated evaluation environments as **`kueue-optimizer` chambers** (or **`kueue-optimizer` evaluation chambers**, `--namespace kueue-optimizer-chamber-<id>`). Use `KWOK` strictly for individual components (`kwok-kube-apiserver`, `kwok-etcd`, `kwok-controller`, `kwok-kube-scheduler`, `kwok-kube-controller-manager`, `kwok-registry`, KWOK `Stage` rules, or simulated KWOK `Node`s).
2. **Always push ad-hoc Kueue builds into the per-chamber in-memory `kwok-registry`:** Every reproduction guide in `SETUP.md` and `README.md` that builds or evaluates a custom Kueue image MUST use `./bin/kueue-optimizer testrunner --kueue-build-dir ./kueue` / `--kueue-image <local-tag>` or `./bin/kueue-optimizer registry` (`build-kueue` / `push`), and MUST NEVER instruct pushing ad-hoc images to external registries (`gcr.io`, `*.pkg.dev`, Docker Hub) or running manual node-level `ctr` imports.
3. **Enforce strict per-arm chamber isolation:** Control (`Arm A`) and treatment (`Arm B`) runs MUST always use distinct namespaces and ports (`--namespace kueue-optimizer-chamber-expXX-a --port 16451` vs. `--namespace kueue-optimizer-chamber-expXX-b --port 16452`) — never `--skip-chamber-deploy` across arms.
4. **Zero machine-specific absolute paths:** Use strictly portable repository-relative paths (`./bin/kueue-optimizer`, `my-experiments/<YYYYMMDD>-.../kueue.patch`, `my-scrapes/...`, `testscenarios/...`) across all Markdown files, patches, and configs.
5. **Respect Gitignore privacy boundaries (vs. tracked `experiments/`):** Keep private/local experiment folders ignored under `my-experiments/<YYYYMMDD>-<short-kebab-slug>/` and never force-add (`git add -f`) them. Curated, generic public examples may live under the tracked top-level `experiments/` directory following this same standard; continue staging new work under `my-experiments/` unless the user asks otherwise. Record a local catalog in an untracked `my-experiments/CATALOG.md` rather than writing private experiment details into the tracked `my-experiments/README.md`.
