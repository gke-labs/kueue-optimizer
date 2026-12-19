# Setup & Reproduction Runbook — `20261219-sample-scrape-optimization`

Every command below uses portable repository-relative paths executed from the `kueue-optimizer` repository root.

## 1. Prerequisites & Pinned Environment

- `kubectl` (`v1.30+` with built-in `kubectl kustomize`) targeting a CPU-only host Kubernetes cluster with at least `1` dedicated `e2-standard-8` (or equivalent `>= 8` vCPU / `>= 28 GiB` RAM) node per concurrent `--single-pod` **`kueue-optimizer` chamber** (`deploy/single-pod/chamber.yaml` requests `6,400m` CPU / `10,622Mi` RAM per chamber pod; see [`DETAILS.md`](../../DETAILS.md#prerequisites) and [`SPEEDUP.md`](../../SPEEDUP.md)).
- `go` (`1.27.3+`, evaluated on `go1.27.4 linux/amd64`) to build the unified `./bin/kueue-optimizer` CLI (`make build-cli`; pure-Go PKI requires zero `openssl` and zero Python).
- `git` (`>= 2.35` for `git apply --check --allow-empty` on metadata-only pure-config patches).

Build the unified CLI and source the exact pinned image digests and replay flags:

```bash
make build-cli
source experiments/20261219-sample-scrape-optimization/config/versions.env
echo "Scenario: ${SCENARIO_PATH} | Speedup: ${SPEEDUP}x | Duration: ${DURATION} | Single-Pod: ${SINGLE_POD} | Scrape: ${SCRAPE_INTERVAL}"
echo "Kueue image: ${UPSTREAM_KUEUE_IMAGE}"
```

This is a **pure declarative configuration experiment** — zero lines of upstream Kueue or JobSet Go source code were modified, and no local `./kueue` build or custom image push into `kwok-registry` is required. The default chamber manifests (`deploy/single-pod/chamber.yaml` and `deploy/base/kueue.yaml` at commit `b850b76`) already pin `UPSTREAM_KUEUE_IMAGE` and `UPSTREAM_JOBSET_IMAGE` by immutable `@sha256` digest; pass `--kueue-image "${UPSTREAM_KUEUE_IMAGE}"` if reproducing from a newer repository revision where `deploy/` has moved forward. If you later evaluate a custom Kueue Go patch on top of any option, push it strictly into each chamber's ephemeral in-memory `kwok-registry` via `--kueue-build-dir ./kueue` or `./bin/kueue-optimizer registry` — never to an external remote registry.

## 2. Verify Metadata-Only Patch Headers & Offline Dry-Run

```bash
EXP_DIR="experiments/20261219-sample-scrape-optimization"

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
  --single-pod --speedup "${SPEEDUP}" --duration "${DURATION}" --dry-run > /dev/null
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-1-policy-only-strict-fifo.json" \
  --single-pod --speedup "${SPEEDUP}" --duration "${DURATION}" --dry-run > /dev/null
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-2-rebalanced-classical-befifo.json" \
  --single-pod --speedup "${SPEEDUP}" --duration "${DURATION}" --dry-run > /dev/null
```

Note that `option-2-rebalanced-classical-befifo/01-kueue-configuration.yaml` omits `fairSharing`, so `apply-option` automatically switches the chamber Kueue controller to `disabled (Classical Preemption) [from scenario Configuration]` without needing `--no-fair-sharing` on the CLI.

## 3. Side-by-Side Isolated `kueue-optimizer` Chamber Reproduction

Always run baseline (`Arm A`) and each candidate option in **separate isolated `kueue-optimizer` chambers** with disjoint `--namespace` and `--port` values (never pass `--skip-chamber-deploy` across arms). All five commands below can run in parallel (`~16–18 min` wall clock total on a `5`-node `e2-standard-8` pool; stagger launches by `3s` and pass explicit disjoint `--registry-port` values if other chambers share the same host cluster):

```bash
# Baseline (unmodified testscenarios/sample-scrape)
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --namespace kueue-optimizer-chamber-rep-base \
  --port 16501 --registry-port 30558 \
  --single-pod \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  --metrics-json-out "${WORK_DIR}/base.metrics.json" \
  > "${WORK_DIR}/base.log" 2>&1 &
sleep 3

# Option 1: Policy-only StrictFIFO (no quota rebalance, Fair Sharing retained)
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-1-policy-only-strict-fifo.json" \
  --namespace kueue-optimizer-chamber-rep-opt1 \
  --port 16502 --registry-port 30559 \
  --single-pod \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  --metrics-json-out "${WORK_DIR}/opt1.metrics.json" \
  > "${WORK_DIR}/opt1.log" 2>&1 &
sleep 3

# Option 2: Rebalanced Classical BestEffortFIFO (Classical Preemption from Configuration)
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-2-rebalanced-classical-befifo.json" \
  --namespace kueue-optimizer-chamber-rep-opt2 \
  --port 16503 --registry-port 30560 \
  --single-pod \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  --metrics-json-out "${WORK_DIR}/opt2.metrics.json" \
  > "${WORK_DIR}/opt2.log" 2>&1 &
sleep 3

# Option 3: Rebalanced Fair Sharing BestEffortFIFO
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-3-rebalanced-fair-sharing-befifo.json" \
  --namespace kueue-optimizer-chamber-rep-opt3 \
  --port 16504 --registry-port 30561 \
  --single-pod \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  --metrics-json-out "${WORK_DIR}/opt3.metrics.json" \
  > "${WORK_DIR}/opt3.log" 2>&1 &
sleep 3

# Option 4: Zero-Eviction BestEffortFIFO (no quota rebalance)
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/option-4-zero-eviction-befifo.json" \
  --namespace kueue-optimizer-chamber-rep-opt4 \
  --port 16505 --registry-port 30562 \
  --single-pod \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  --metrics-json-out "${WORK_DIR}/opt4.metrics.json" \
  > "${WORK_DIR}/opt4.log" 2>&1 &

wait
```

Repeat across `n = 3` independent chambers per arm (using fresh `--namespace` and `--port` values) to reproduce the `n = 3` replicate means, standard deviations, and spreads reported in `DETAILED_REPORT.md`.

### Reproducing the 5 Single-Factor & `AdmissionFairSharing` Ablations (`config/arms/`)

Exact YAML overlays for `w1-nocaps`, `w1-preempt`, `w1-befifo`, `w1-weights`, and `w2-rebal-afs` are staged under [`config/arms/`](./config/arms/README.md). Each merges onto `testscenarios/sample-scrape/infra.json` via `apply-option`:

```bash
ARM="w1-nocaps"  # one of: w1-nocaps, w1-preempt, w1-befifo, w1-weights, w2-rebal-afs
./bin/kueue-optimizer apply-option \
  --base-infra "${SCENARIO_PATH}/infra.json" \
  --option-dir "${EXP_DIR}/config/arms/${ARM}" \
  --output "${WORK_DIR}/${ARM}.json"

./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --infra-file "${WORK_DIR}/${ARM}.json" \
  --namespace "kueue-optimizer-chamber-${ARM}" \
  --port 16516 --registry-port 30573 \
  --single-pod \
  --speedup "${SPEEDUP}" --duration "${DURATION}" --scrape-interval "${SCRAPE_INTERVAL}" \
  --metrics-json-out "${WORK_DIR}/${ARM}.metrics.json"

# For w2-rebal-afs specifically, append the exact original-time AFS flags
# (scaled by 1/24 to wall-clock usageHalfLifeTime=90s, usageSamplingInterval=15s with zero floor clamping):
#   --admission-fair-sharing --afs-usage-half-life 36m --afs-sampling-interval 6m
```

## 4. Cleanup Verification

`kueue-optimizer testrunner` tears down each chamber namespace automatically on completion. Confirm zero leftover namespaces and remove the temporary overlay directory:

```bash
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
rm -rf "${WORK_DIR}"
```

## 5. Direct Cluster Application of a Chosen Option (Live Kubernetes Cluster)

Each option directory under `artifacts/` contains complete, zero-ellipsis YAML manifests using the synthetic names and nominal quotas of `testscenarios/sample-scrape` (`cq-alpha-01`..`cq-gamma-06`, `cohort-root`/`cohort-alpha`/`cohort-beta`/`cohort-gamma`, `tpu-v7x-flavor`). **Direct `kubectl apply` below applies only to a cluster that mirrors `sample-scrape`.** On any other cluster, port the relevant policy fields from each option's `config-diff-vs-default.md` onto your own manifests instead.

```bash
OPT_DIR="experiments/20261219-sample-scrape-optimization/artifacts/option-1-policy-only-strict-fifo"

# Dry-run server-side before applying (only on a cluster mirroring sample-scrape)
kubectl apply --dry-run=server -f "${OPT_DIR}/02-cohorts.yaml"
kubectl apply --dry-run=server -f "${OPT_DIR}/03-clusterqueues.yaml"

# Apply Cohort and ClusterQueue policy updates
kubectl apply -f "${OPT_DIR}/02-cohorts.yaml"
kubectl apply -f "${OPT_DIR}/03-clusterqueues.yaml"

# Controller Configuration (01-kueue-configuration.yaml) is updated in the Kueue manager ConfigMap
# followed by a controlled rollout restart of kueue-controller-manager.
```
