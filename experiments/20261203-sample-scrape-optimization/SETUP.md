# Setup & Reproduction Runbook — `20261203-sample-scrape-optimization`

Every command below uses portable repository-relative paths executed from the `kueue-optimizer` repository root.

## 1. Prerequisites & Pinned Environment

- `kubectl` (`v1.30+` with built-in `kubectl kustomize`) targeting a host Kubernetes cluster with roughly `8` vCPU and `12 GiB` RAM free per concurrent **`kueue-optimizer` chamber** (`~40` vCPU / `~60 GiB` RAM for `5` parallel chambers).
- `python3` (`3.12+`, evaluated on `Python 3.13.18`) with `PyYAML` (`pip install pyyaml`).
- `openssl` for ephemeral per-chamber TLS PKI generation.
- `git` (`>= 2.35` for `git apply --check --allow-empty` on metadata-only pure-config patches; evaluated on `git 2.56.1`).

Source the exact pinned image digests and replay flags:

```bash
source experiments/20261203-sample-scrape-optimization/config/versions.env
echo "Scenario: ${SCENARIO_PATH} | Speedup: ${SPEEDUP}x | Duration: ${DURATION} | Scrape: ${SCRAPE_INTERVAL}"
echo "Kueue image: ${UPSTREAM_KUEUE_IMAGE}"
```

This is a **pure declarative configuration experiment** — zero lines of upstream Kueue or JobSet Go source code were modified, and no local `./kueue` build or custom image push into `kwok-registry` is required. Pass `--kueue-image "${UPSTREAM_KUEUE_IMAGE}"` to pin the exact immutable `@sha256:` digest evaluated in this study (if you later evaluate a custom Kueue Go patch on top of any option, push it strictly into each chamber's ephemeral in-memory `kwok-registry` using `--kueue-build-dir ./kueue` or `deploy/scripts/chamber_registry.py` — never to an external remote registry).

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
  python3 "${EXP_DIR}/config/apply_option_to_infra.py" \
    --base-infra "${SCENARIO_PATH}/infra.json" \
    --option-dir "${EXP_DIR}/artifacts/${opt}" \
    --output "${WORK_DIR}/${opt}.json"
done

# Offline schema & timeline pre-check (no cluster required)
python3 deploy/scripts/testrunner.py "${SCENARIO_PATH}" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --dry-run > /dev/null
python3 deploy/scripts/testrunner.py "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-1-policy-only-strict-fifo.json" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --dry-run > /dev/null
python3 deploy/scripts/testrunner.py "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-2-rebalanced-classical-befifo.json" \
  --no-fair-sharing \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --dry-run > /dev/null
```

## 3. Side-by-Side Isolated `kueue-optimizer` Chamber Reproduction

Always run baseline (`Arm A`) and each candidate option in **separate isolated `kueue-optimizer` chambers** with disjoint `--namespace` and `--port` values (never pass `--skip-chamber-deploy` across arms). All five commands below can run in parallel (`~11–13 min` wall clock total on a `5`-node `e2-standard-8` pool):

```bash
# Baseline (unmodified testscenarios/sample-scrape)
python3 deploy/scripts/testrunner.py "${SCENARIO_PATH}" \
  --namespace kueue-optimizer-chamber-rep-base \
  --port 16460 \
  --kueue-image "${UPSTREAM_KUEUE_IMAGE}" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  > "${WORK_DIR}/base.log" 2>&1 &

# Option 1: Policy-only StrictFIFO (no quota rebalance, Fair Sharing retained)
python3 deploy/scripts/testrunner.py "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-1-policy-only-strict-fifo.json" \
  --namespace kueue-optimizer-chamber-rep-opt1 \
  --port 16461 \
  --kueue-image "${UPSTREAM_KUEUE_IMAGE}" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  > "${WORK_DIR}/opt1.log" 2>&1 &

# Option 2: Rebalanced Classical BestEffortFIFO (note --no-fair-sharing)
python3 deploy/scripts/testrunner.py "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-2-rebalanced-classical-befifo.json" \
  --no-fair-sharing \
  --namespace kueue-optimizer-chamber-rep-opt2 \
  --port 16462 \
  --kueue-image "${UPSTREAM_KUEUE_IMAGE}" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  > "${WORK_DIR}/opt2.log" 2>&1 &

# Option 3: Rebalanced Fair Sharing BestEffortFIFO
python3 deploy/scripts/testrunner.py "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-3-rebalanced-fair-sharing-befifo.json" \
  --namespace kueue-optimizer-chamber-rep-opt3 \
  --port 16463 \
  --kueue-image "${UPSTREAM_KUEUE_IMAGE}" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  > "${WORK_DIR}/opt3.log" 2>&1 &

# Option 4: Zero-Eviction BestEffortFIFO (no quota rebalance)
python3 deploy/scripts/testrunner.py "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-4-zero-eviction-befifo.json" \
  --namespace kueue-optimizer-chamber-rep-opt4 \
  --port 16464 \
  --kueue-image "${UPSTREAM_KUEUE_IMAGE}" \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  > "${WORK_DIR}/opt4.log" 2>&1 &

wait
```

Note: Because the baseline `hybrid` profile experiences heavy eviction churn (`~622–784` evictions per `6h` trace window), run at least `2`–`3` replicates when evaluating small deltas (`<= 5 pp`). If a chamber encounters a transient `mjobset.kb.io` webhook `connection refused` error immediately after `jobset-controller-manager` rollout, retry that arm in a fresh namespace.

## 4. Direct Cluster Application of a Chosen Option (Live Kubernetes Cluster)

Each option directory under `artifacts/` contains complete, zero-ellipsis YAML manifests:

```bash
OPT_DIR="experiments/20261203-sample-scrape-optimization/artifacts/option-1-policy-only-strict-fifo"

# Dry-run server-side before applying
kubectl apply --dry-run=server -f "${OPT_DIR}/02-cohorts.yaml"
kubectl apply --dry-run=server -f "${OPT_DIR}/03-clusterqueues.yaml"

# Apply Cohort and ClusterQueue policy updates
kubectl apply -f "${OPT_DIR}/02-cohorts.yaml"
kubectl apply -f "${OPT_DIR}/03-clusterqueues.yaml"
```

Controller-level `Configuration` changes (`01-kueue-configuration.yaml`) must be updated in the Kueue controller manager `ConfigMap` (typically `kueue-manager-config` in `kueue-system`) followed by a rolling restart of `deployment/kueue-controller-manager`. Roll back by re-applying `config/03-baseline-cohorts.yaml`, `config/04-baseline-clusterqueues.yaml`, and `config/01-kueue-configuration.yaml`.

## 5. Cleanup Verification

`deploy/scripts/testrunner.py` removes chamber namespaces automatically on exit. Confirm zero leftover chambers and remove temporary files:

```bash
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
rm -rf "${WORK_DIR}"
```
