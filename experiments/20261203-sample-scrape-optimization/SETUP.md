# Setup & Reproduction Runbook — `20261203-sample-scrape-optimization`

Every command below uses portable repository-relative paths executed from the `kueue-optimizer` repository root.

## 1. Prerequisites & Pinned Environment

- `kubectl` (`v1.30+` with built-in `kubectl kustomize`) targeting a host Kubernetes cluster with roughly `8` vCPU and `12 GiB` RAM free per concurrent **`kueue-optimizer` chamber** (`~40` vCPU / `~60 GiB` RAM for `5` parallel chambers).
- `go` (`1.27.3+`) to build the unified `./bin/kueue-optimizer` CLI (`make build-cli`; pure-Go PKI requires zero `openssl` and zero Python).
- `git` (`>= 2.35` for `git apply --check --allow-empty` on metadata-only pure-config patches; evaluated on `git 2.56.1`).

Build the unified CLI and source the exact pinned image digests and replay flags:

```bash
make build-cli
source experiments/20261203-sample-scrape-optimization/config/versions.env
echo "Scenario: ${SCENARIO_PATH} (historical trace commit: ${SCENARIO_TRACE_COMMIT_SHA}) | Speedup: ${SPEEDUP}x | Duration: ${DURATION} | Scrape: ${SCRAPE_INTERVAL}"
echo "Kueue image: ${UPSTREAM_KUEUE_IMAGE}"
```

> [!NOTE]
> **Exact `2026-12-03` Trace Snapshot (`0a082a7` vs. Current `HEAD`):** The `20+1` chambers reported in this study were evaluated against `testscenarios/sample-scrape/` at commit **`0a082a7`** (`10,485` pods; cohort offered TPU-s demand `63.75% / 25.36% / 10.89%`). Commit `b3152f2` subsequently migrated `internal/scenariogen/samplescrape/` to Go `math/rand/v2`, regenerating current `HEAD` to `10,964` pods and `55.04% / 34.25% / 10.70%` cohort shares (still `4,000` workloads and exact `200.00%` offered TPU load). To reproduce the exact `2026-12-03` trace bit-for-bit without modifying your working tree, extract `0a082a7`'s trace into a temporary directory and point `SCENARIO_PATH` at it:
> ```bash
> HIST_SCENARIO="$(mktemp -d)"
> git archive "${SCENARIO_TRACE_COMMIT_SHA}" testscenarios/sample-scrape | tar -x --strip-components=2 -C "${HIST_SCENARIO}"
> SCENARIO_PATH="${HIST_SCENARIO}"
> ```

This is a **pure declarative configuration experiment** — zero lines of upstream Kueue or JobSet Go source code were modified, and no local `./kueue` build or custom image push into `kwok-registry` is required. Pass `--kueue-image "${UPSTREAM_KUEUE_IMAGE}"` to pin the exact immutable `@sha256:` digest evaluated in this study (if you later evaluate a custom Kueue Go patch on top of any option, push it strictly into each chamber's ephemeral in-memory `kwok-registry` using `--kueue-build-dir ./kueue` or `./bin/kueue-optimizer registry` — never to an external remote registry).

## 2. Verify Metadata-Only Patch Headers & Offline Dry-Run

```bash
EXP_DIR="experiments/20261203-sample-scrape-optimization"

for opt in \
  option-1-policy-only-strict-fifo \
  option-2-rebalanced-classical-befifo \
  option-3-rebalanced-fair-sharing-befifo \
  option-4-zero-eviction-befifo; do
  git apply --check --allow-empty "${EXP_DIR}/artifacts/${opt}/kueue.patch"
done

# Materialize temporary infra.json overlays from the staged kubectl-apply YAML bundles
WORK_DIR="$(mktemp -d)"
for opt in \
  option-1-policy-only-strict-fifo \
  option-2-rebalanced-classical-befifo \
  option-3-rebalanced-fair-sharing-befifo \
  option-4-zero-eviction-befifo; do
  ./bin/kueue-optimizer apply-option \
    --base-infra "${SCENARIO_PATH}/infra.json" \
    --option-dir "${EXP_DIR}/artifacts/${opt}" \
    --output "${WORK_DIR}/${opt}.json"
done

# Offline schema & timeline pre-check (no cluster required)
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --dry-run > /dev/null
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-1-policy-only-strict-fifo.json" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --dry-run > /dev/null
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-2-rebalanced-classical-befifo.json" \
  --no-fair-sharing \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --dry-run > /dev/null
```

## 3. Side-by-Side Isolated `kueue-optimizer` Chamber Reproduction

Always run baseline (`Arm A`) and each candidate option in **separate isolated `kueue-optimizer` chambers** with disjoint `--namespace` and `--port` values (never pass `--skip-chamber-deploy` across arms). All five commands below can run in parallel (`~11–13 min` wall clock total on a `5`-node `e2-standard-8` pool):

```bash
# Baseline (unmodified testscenarios/sample-scrape)
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --namespace kueue-optimizer-chamber-rep-base \
  --port 16460 \
  --kueue-image "${UPSTREAM_KUEUE_IMAGE}" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  > "${WORK_DIR}/base.log" 2>&1 &

# Option 1: Policy-only StrictFIFO (no quota rebalance, Fair Sharing retained)
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-1-policy-only-strict-fifo.json" \
  --namespace kueue-optimizer-chamber-rep-opt1 \
  --port 16461 \
  --kueue-image "${UPSTREAM_KUEUE_IMAGE}" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  > "${WORK_DIR}/opt1.log" 2>&1 &

# Option 2: Rebalanced Classical BestEffortFIFO (note --no-fair-sharing)
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-2-rebalanced-classical-befifo.json" \
  --no-fair-sharing \
  --namespace kueue-optimizer-chamber-rep-opt2 \
  --port 16462 \
  --kueue-image "${UPSTREAM_KUEUE_IMAGE}" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  > "${WORK_DIR}/opt2.log" 2>&1 &

# Option 3: Rebalanced Fair Sharing BestEffortFIFO
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-3-rebalanced-fair-sharing-befifo.json" \
  --namespace kueue-optimizer-chamber-rep-opt3 \
  --port 16463 \
  --kueue-image "${UPSTREAM_KUEUE_IMAGE}" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  > "${WORK_DIR}/opt3.log" 2>&1 &

# Option 4: Zero-Eviction BestEffortFIFO (no quota rebalance)
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-4-zero-eviction-befifo.json" \
  --namespace kueue-optimizer-chamber-rep-opt4 \
  --port 16464 \
  --kueue-image "${UPSTREAM_KUEUE_IMAGE}" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  > "${WORK_DIR}/opt4.log" 2>&1 &

wait
```

Note: Because the baseline `hybrid` profile experiences heavy eviction churn (`~622–784` evictions per `6h` trace window), run at least `2`–`3` replicates when evaluating small deltas (`<= 5 pp`). If a chamber encounters a transient `mjobset.kb.io` webhook `connection refused` error immediately after `jobset-controller-manager` rollout, retry that arm in a fresh namespace.

### Reproducing the 11 Exploratory / Ablation Arms (`config/arms/`)

Exact YAML overlays for all `11` non-option arms (`w1-befifo`, `w1-preempt`, `w1-nocaps`, `w1-weights`, `w2-combo-befifo`, `w2-hero-borrow`, `w2-rebal-strict`, `w3-rebal-icqonly`, `w3-hybrid-qs-rebal`, `w3-rebal-afs`, and `w4-befifo-icqonly`) are staged under [`config/arms/`](./config/arms/README.md). Every arm merges onto `testscenarios/sample-scrape/infra.json` using the same subcommand:

```bash
ARM="w1-nocaps"  # see config/arms/README.md for all 11 arm IDs
./bin/kueue-optimizer apply-option \
  --base-infra "${SCENARIO_PATH}/infra.json" \
  --option-dir "${EXP_DIR}/config/arms/${ARM}" \
  --output "${WORK_DIR}/${ARM}.json"

./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/${ARM}.json" \
  --namespace "kueue-optimizer-chamber-${ARM}" \
  --port 16470 \
  --kueue-image "${UPSTREAM_KUEUE_IMAGE}" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}"

# For w3-rebal-afs specifically, append the exact AFS flags used during the study
# (note: kueue-optimizer testrunner divides these original-time flags by --speedup 36, resulting in
# usageHalfLifeTime=1667ms [raw 60s] and usageSamplingInterval=500ms floor [raw 10s]):
#   --admission-fair-sharing --afs-usage-half-life 60s --afs-sampling-interval 10s
```

## 4. Direct Cluster Application of a Chosen Option (Live Kubernetes Cluster)

Each option directory under `artifacts/` contains complete, zero-ellipsis YAML manifests using the synthetic names and nominal quotas of `testscenarios/sample-scrape` (`cq-alpha-01`..`cq-gamma-06`, `cohort-root`/`cohort-alpha`/`cohort-beta`/`cohort-gamma`, `tpu-v7x-flavor`). **Direct `kubectl apply` below applies only to a cluster that mirrors `sample-scrape`.** On any other cluster, running `kubectl apply` directly will create `4` new `Cohort`s and `20` new `ClusterQueue`s without modifying your existing queues — instead, port the relevant policy fields from each option's `config-diff-vs-default.md` onto your own manifests.

```bash
OPT_DIR="experiments/20261203-sample-scrape-optimization/artifacts/option-1-policy-only-strict-fifo"

# Dry-run server-side before applying (only on a cluster mirroring sample-scrape)
kubectl apply --dry-run=server -f "${OPT_DIR}/02-cohorts.yaml"
kubectl apply --dry-run=server -f "${OPT_DIR}/03-clusterqueues.yaml"

# Apply Cohort and ClusterQueue policy updates
kubectl apply -f "${OPT_DIR}/02-cohorts.yaml"
kubectl apply -f "${OPT_DIR}/03-clusterqueues.yaml"
```

Controller-level `Configuration` changes (`01-kueue-configuration.yaml`) contain **only** the `fairSharing` stanza (or omit it for Option 2). **Merge** that stanza into your existing Kueue controller manager `ConfigMap` (typically `kueue-manager-config` in `kueue-system`) rather than replacing the entire file — replacing it resets all other fields (such as `integrations.frameworks`, which defaults to `batch/job` only) back to defaults. Follow the `ConfigMap` update with a rolling restart of `deployment/kueue-controller-manager`. Roll back by re-applying `config/03-baseline-cohorts.yaml` and `config/04-baseline-clusterqueues.yaml`, and restoring the previous `fairSharing` stanza from `config/01-kueue-configuration.yaml` (then restarting `deployment/kueue-controller-manager`).

## 5. Cleanup Verification

`./bin/kueue-optimizer testrunner` removes chamber namespaces automatically on exit. Confirm zero leftover chambers and remove temporary files:

```bash
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
rm -rf "${WORK_DIR}"
```
