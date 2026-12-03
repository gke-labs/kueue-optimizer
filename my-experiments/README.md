# `kueue-optimizer` Experiments Workspace (`my-experiments/`)

This directory is the default location for staging **all Kueue scheduler, admission control, topology packing, and cluster policy experiments** evaluated inside isolated **`kueue-optimizer` chambers** — preserving **positive, mixed, conditional, and negative ("what didn't work") results** so any engineer or agent can inspect, critically evaluate, and deterministically re-run any experiment from scratch.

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
| **`kueue.patch`** | Single self-contained unified git patch (`git -C kueue apply ../my-experiments/<YYYYMMDD>-<slug>/kueue.patch`) generated against the exact pinned upstream `kubernetes-sigs/kueue` base commit SHA (or option-specific `artifacts/option-<N>-<slug>/kueue.patch` when recommending multiple options). |
| **`kueue-optimizer.patch`** | Optional single unified git patch (`git apply my-experiments/<YYYYMMDD>-<slug>/kueue-optimizer.patch`) when any experiment-specific `deploy/` script, test, or manifest was modified — keeping `deploy/` 100% clean. |
| **`config/`** | `versions.env` (exact commit SHAs, container images, Go version, and `testrunner.py` flags) + complete zero-ellipsis YAML manifests (`ClusterQueue`, `Cohort`, `ResourceFlavor`, `Topology`, `WorkloadPriorityClass`, `PreemptionConfig`, and controller configuration). |
| **`artifacts/`** | Self-contained deployable bundle (`artifacts/README.md` + per-option subdirectories `option-<N>-<slug>/` containing numbered, zero-ellipsis `kubectl apply`-ready YAML manifests, option-specific `kueue.patch` when needed, and field-by-field `config-diff-vs-default.md` summaries) whenever an experiment or report recommends concrete configuration options or manifest changes. |

To stage a new experiment, copy the canonical template skeleton using the UTC start date (`YYYYMMDD`):

```bash
cp -r my-experiments/_template "my-experiments/$(date -u +%Y%m%d)-<short-kebab-slug>"
```

---

## Starter Template & Catalog Format

| Start Date | Experiment Directory | Status / Verdict | Category | Kueue Code Patch | Summary of Key Quantitative Result, Trade-Offs & Disproven Alternatives Preserved |
| :---: | :--- | :--- | :--- | :--- | :--- |
| **`_template`** | [`_template/`](_template/README.md) | **CANONICAL TEMPLATE** | Starter Skeleton for New Experiments | [`_template/kueue.patch`](_template/kueue.patch) | Ready-to-copy directory skeleton (`README.md`, `SETUP.md`, `kueue.patch`, `config/versions.env`, `config/experiment-config.yaml`) following all rules in [`my-experiments/AGENTS.md`](AGENTS.md). |

*Keep rows for private/local experiments in an untracked `my-experiments/CATALOG.md` using the same column layout so private metadata is never committed to this tracked `README.md`.*

---

## Quick-Start Reproduction Workflow (Any Experiment)

Every experiment staged here can be reproduced cleanly in isolated **`kueue-optimizer` chambers** (with all custom Kueue images built and pushed strictly into each chamber's dedicated in-memory `kwok-registry` — zero external registry pushes and zero cross-run contamination):

```bash
# 1. Inspect the experiment's exact pinned versions & configuration
source my-experiments/<YYYYMMDD>-<slug>/config/versions.env

# 2. Apply the single-file Kueue patch onto the exact base commit (if non-empty) and run Go unit tests
git -C kueue checkout "${KUEUE_BASE_COMMIT_SHA}"
git -C kueue apply --check "../my-experiments/<YYYYMMDD>-<slug>/kueue.patch"
git -C kueue apply "../my-experiments/<YYYYMMDD>-<slug>/kueue.patch"
go -C kueue test ./pkg/scheduler/... ./pkg/cache/... ./pkg/metrics/...

# 3. Launch Control (Arm A) and Treatment (Arm B) in separate isolated kueue-optimizer chambers
#    (testrunner.py automatically stages each chamber's in-memory kwok-registry on NodePort 30500 + port - 16443)
python3 deploy/scripts/testrunner.py "${SCENARIO_PATH}" \
  --namespace kueue-optimizer-chamber-exp-arm-a --port 16451 \
  --speedup "${SPEEDUP}" --duration "${DURATION}"

python3 deploy/scripts/testrunner.py "${SCENARIO_PATH}" \
  --namespace kueue-optimizer-chamber-exp-arm-b --port 16452 \
  --kueue-build-dir ./kueue \
  --speedup "${SPEEDUP}" --duration "${DURATION}"

# 4. Verify zero residual kueue-optimizer chamber namespaces remain
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```
