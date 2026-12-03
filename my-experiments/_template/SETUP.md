# Setup & Reproduction Guide — Experiment `<YYYYMMDD>`: `<Title>`

All evaluations run inside strictly isolated **`kueue-optimizer` chambers** (`--namespace kueue-optimizer-chamber-<id>`) with all custom Kueue builds pushed exclusively into each chamber's dedicated in-memory `kwok-registry` (`NodePort 30500 + port - 16443`).

---

## 1. Prerequisites & Exact Pinned Versions

```bash
source my-experiments/<YYYYMMDD>-<slug>/config/versions.env
go version
kubectl version --client
docker version --format '{{.Client.Version}}'
```

---

## 2. Prepare `kueue/` Checkout & Apply `kueue.patch`

```bash
# Ensure clean upstream base commit
git -C kueue fetch --all --tags
git -C kueue checkout "${KUEUE_BASE_COMMIT_SHA}"
git -C kueue status --short

# Verify and apply the single-file patch
git -C kueue apply --check "../my-experiments/<YYYYMMDD>-<slug>/kueue.patch"
git -C kueue apply "../my-experiments/<YYYYMMDD>-<slug>/kueue.patch"

# Run targeted Go unit tests before launching kueue-optimizer chambers
go -C kueue test ./pkg/scheduler/... ./pkg/cache/... ./pkg/metrics/...
```

---

## 3. Run Control (`Arm A`) & Treatment (`Arm B`) in Isolated `kueue-optimizer` Chambers

```bash
# Control Arm A (upstream Kueue image in isolated chamber kueue-optimizer-chamber-exp-a)
python3 deploy/scripts/testrunner.py "${SCENARIO_PATH}" \
  --namespace "kueue-optimizer-chamber-exp-a" \
  --port 16451 \
  --speedup "${SPEEDUP}" \
  --duration "${DURATION}"

# Treatment Arm B (patched Kueue built from ./kueue & pushed into kueue-optimizer-chamber-exp-b's in-memory kwok-registry)
python3 deploy/scripts/testrunner.py "${SCENARIO_PATH}" \
  --namespace "kueue-optimizer-chamber-exp-b" \
  --port 16452 \
  --kueue-build-dir ./kueue \
  --speedup "${SPEEDUP}" \
  --duration "${DURATION}"
```

---

## 4. Verify Expected Outcomes & Post-Run Cleanup

```bash
# Restore clean upstream kueue/ checkout when finished
git -C kueue apply -R "../my-experiments/<YYYYMMDD>-<slug>/kueue.patch"
git -C kueue checkout -- .
git -C kueue clean -fd

# Verify zero leftover kueue-optimizer chamber namespaces on the host cluster
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```
