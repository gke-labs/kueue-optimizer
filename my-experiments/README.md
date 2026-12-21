# `kueue-optimizer` Experiments Workspace (`my-experiments/`)

This directory is the default location for staging **all Kueue scheduler, admission control, topology packing, and cluster policy experiments** evaluated inside isolated **`kueue-optimizer` chambers** — preserving **positive, mixed, conditional, and negative ("what didn't work") results** so any engineer or agent can inspect, critically evaluate, and re-run any experiment from scratch, with results that are reproducible within run-to-run variance.

> **Gitignore Protection (Private Data Safety):** Everything inside `my-experiments/` (including all `<YYYYMMDD>-<short-kebab-slug>/` experiment folders, subdirectories, logs, confidential `--dictionary-file` mappings, and dotfiles) is **ignored by Git** via the root [`.gitignore`](../.gitignore) except `README.md`, `AGENTS.md`, and `_template/`. Do not force-add (`git add -f`) private experiments, and do not record confidential cluster names or metrics in this tracked `README.md` (use a local gitignored `my-experiments/CATALOG.md` for a personal index).

See [`my-experiments/AGENTS.md`](AGENTS.md) for the mandatory structure, patch format, version-pinning rules, and critical, plain-language reporting standard required for every experiment directory.

---

## Standard Experiment Folder Structure

Every experiment folder (`my-experiments/<YYYYMMDD>-<short-kebab-slug>/`) contains the standardized 3-tier audience report suite plus reproduction artifacts:

| Artifact | Purpose |
| :--- | :--- |
| **`EXECUTIVE_SUMMARY.md`** | Plain-language summary for leadership: metric scorecard, trade-offs and regressions, operational/maintenance cost, simulation limitations, lessons from failed iterations, and rollout considerations (`off -> shadow -> enforce`). |
| **`ENGINEER_SUMMARY.md`** | Straightforward technical guide for engineers & SREs with basic Kueue familiarity: Kueue path context, Mermaid diagrams, what didn't work & why, `kueue-optimizer` chamber A/B metrics, regressions/failure modes, and Day-2 flags/metrics/debugging. |
| **`DETAILED_REPORT.md`** | Complete technical & quantitative report: problem formulation & invariants, file-by-file symbol breakdown, iteration history, full per-chamber & per-reason tables across all `kueue-optimizer` chambers, complexity/concurrency bounds, and threats to validity. |
| **`README.md`** | Top-level experiment overview & navigation hub linking directly to `EXECUTIVE_SUMMARY.md`, `ENGINEER_SUMMARY.md`, `DETAILED_REPORT.md`, `SETUP.md`, and patch files. |
| **`SETUP.md`** | Copy-paste step-by-step setup & reproduction runbook: exact pinned commit SHAs & toolchain versions, patch verification & unit test commands, per-chamber in-memory `kwok-registry` build/push commands, isolated `kueue-optimizer` chamber A/B commands, and post-run cleanup checks. |
| **`kueue.patch`** | Single self-contained unified git patch against the exact pinned upstream `kubernetes-sigs/kueue` base commit SHA. Place at the experiment root for single-variant experiments, or at `artifacts/option-<N>-<slug>/kueue.patch` when recommending multiple options. |
| **`kueue-optimizer.patch`** | Optional single unified git patch (`git apply --allow-empty my-experiments/<YYYYMMDD>-<slug>/kueue-optimizer.patch`) when any experiment-specific `cmd/`, `pkg/`, `internal/`, or `deploy/` file was modified — keeping the main repository 100% clean. |
| **`config/`** | `versions.env` (exact commit SHAs, container images/digests, Go version, and `kueue-optimizer testrunner` flags) + complete zero-ellipsis YAML manifests (`ClusterQueue`, `Cohort`, `ResourceFlavor`, `Topology`, `WorkloadPriorityClass`, and controller configuration). |
| **`artifacts/`** | Self-contained deployable bundle (`artifacts/README.md` + per-option subdirectories `option-<N>-<slug>/` containing numbered, zero-ellipsis `kubectl apply`-ready YAML manifests, option-specific `kueue.patch` when needed, and field-by-field `config-diff-vs-default.md` summaries) whenever an experiment or report recommends concrete configuration options or manifest changes. |

To stage a new experiment, copy the canonical template skeleton using the UTC start date (`YYYYMMDD`):

```bash
cp -r my-experiments/_template "my-experiments/$(date -u +%Y%m%d)-<short-kebab-slug>"
```

---

## Starter Template & Catalog Format

| Start Date | Experiment Directory | Status / Verdict | Category | Kueue Code Patch | Summary of Key Quantitative Result, Trade-Offs & Disproven Alternatives Preserved |
| :---: | :--- | :--- | :--- | :--- | :--- |
| **`_template`** | [`_template/`](_template/README.md) | **CANONICAL TEMPLATE** | Starter Skeleton for New Experiments | [`_template/kueue.patch`](_template/kueue.patch) | Ready-to-copy directory skeleton (`README.md`, `EXECUTIVE_SUMMARY.md`, `ENGINEER_SUMMARY.md`, `DETAILED_REPORT.md`, `SETUP.md`, `kueue.patch`, `config/versions.env`, `config/experiment-config.yaml`) following all rules in [`my-experiments/AGENTS.md`](AGENTS.md). |

*Keep rows for private/local experiments in an untracked `my-experiments/CATALOG.md` using the same column layout so private metadata is never committed to this tracked `README.md`.*

---

## Quick-Start Reproduction Workflow (Any Experiment)

Every experiment staged here can be reproduced cleanly in isolated **`kueue-optimizer` chambers** (with both arms pinned to `KUEUE_BASE_COMMIT_SHA` via temporary detached `git worktree`s so your `./kueue` checkout stays untouched and custom Kueue images are pushed strictly into each chamber's dedicated in-memory `kwok-registry`):

```bash
# 1. Inspect the experiment's exact pinned versions & configuration
REPO_ROOT="$(pwd)"
source my-experiments/<YYYYMMDD>-<slug>/config/versions.env
PATCH_FILE="${REPO_ROOT}/my-experiments/<YYYYMMDD>-<slug>/kueue.patch"

# 2. Prepare clean detached worktrees for Arm A (baseline) and Arm B (patched)
#    (--allow-empty requires Git >= 2.35 for header-only pure-config patches; skip apply if no diff hunks exist)
WT_ROOT="$(mktemp -d)"
git -C kueue worktree add --detach "${WT_ROOT}/kueue-base" "${KUEUE_BASE_COMMIT_SHA}"
git -C kueue worktree add --detach "${WT_ROOT}/kueue-patched" "${KUEUE_BASE_COMMIT_SHA}"
git -C "${WT_ROOT}/kueue-patched" apply --check --allow-empty "${PATCH_FILE}"
git -C "${WT_ROOT}/kueue-patched" apply --allow-empty "${PATCH_FILE}"
go -C "${WT_ROOT}/kueue-patched" test ./pkg/scheduler/... ./pkg/cache/... ./pkg/metrics/...

# 3. Build the unified CLI and launch Control (Arm A) and Treatment (Arm B) in separate isolated kueue-optimizer chambers
#    (for pure-config runs, you may instead pass a digest-pinned --kueue-image "${UPSTREAM_KUEUE_IMAGE}" on both arms)
make build-cli

./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --namespace kueue-optimizer-chamber-exp-arm-a --port 16451 \
  --kueue-build-dir "${WT_ROOT}/kueue-base" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}"

./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --namespace kueue-optimizer-chamber-exp-arm-b --port 16452 \
  --kueue-build-dir "${WT_ROOT}/kueue-patched" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}"

# 4. Remove temporary worktrees and verify zero residual kueue-optimizer chamber namespaces remain
git -C kueue worktree remove --force "${WT_ROOT}/kueue-base"
git -C kueue worktree remove --force "${WT_ROOT}/kueue-patched"
rmdir "${WT_ROOT}"
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```
