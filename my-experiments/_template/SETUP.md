# Setup & Reproduction Guide — Experiment `<YYYYMMDD>`: `<Title>`

All evaluations run inside strictly isolated **`kueue-optimizer` chambers** (`--namespace kueue-optimizer-chamber-<id>`) with all custom Kueue builds pushed exclusively into each chamber's dedicated in-memory `kwok-registry` (`NodePort 30500 + port - 16443`).

Both Control (`Arm A`) and Treatment (`Arm B`) are pinned to the same `KUEUE_BASE_COMMIT_SHA` (or the same immutable `@sha256:` image digest for pure-config experiments) using temporary detached `git worktree` checkouts under `mktemp -d` so:

- `Arm A` never drifts on a floating `:main` tag.
- Uncommitted or untracked work in your primary `./kueue` checkout is never overwritten or wiped.

---

## 1. Prerequisites & Exact Pinned Versions

```bash
REPO_ROOT="$(pwd)"
source my-experiments/<YYYYMMDD>-<slug>/config/versions.env
PATCH_FILE="${REPO_ROOT}/my-experiments/<YYYYMMDD>-<slug>/kueue.patch"
go version
kubectl version --client
docker version --format '{{.Client.Version}}'
```

*(For multi-option experiments, point `PATCH_FILE` to `${REPO_ROOT}/my-experiments/<YYYYMMDD>-<slug>/artifacts/option-<N>-<slug>/kueue.patch`.)*

---

## 2. Prepare Pinned Worktrees & Apply `kueue.patch`

> **Pure-config / header-only patches:** `--allow-empty` (Git `>= 2.35`) accepts comment-only `kueue.patch` files without failing. If your `git` is older than `2.35` and the patch contains no `diff --git ` hunks, skip the `git apply` commands (or run both arms against the same digest-pinned `--kueue-image "${UPSTREAM_KUEUE_IMAGE}"`).

```bash
# Confirm repo status before starting so unrelated local changes are never touched
git status --short
git -C kueue status --short

# Fetch the pinned commit without modifying your working ./kueue checkout
git -C kueue fetch --all --tags

# Create isolated temporary worktrees for Arm A (clean baseline) and Arm B (patched)
WT_ROOT="$(mktemp -d)"
git -C kueue worktree add --detach "${WT_ROOT}/kueue-base" "${KUEUE_BASE_COMMIT_SHA}"
git -C kueue worktree add --detach "${WT_ROOT}/kueue-patched" "${KUEUE_BASE_COMMIT_SHA}"

# Verify and apply the patch inside the Arm B worktree only
git -C "${WT_ROOT}/kueue-patched" apply --check --allow-empty "${PATCH_FILE}"
git -C "${WT_ROOT}/kueue-patched" apply --allow-empty "${PATCH_FILE}"

# Run targeted Go unit tests before launching kueue-optimizer chambers (skip if patch has no Go edits)
go -C "${WT_ROOT}/kueue-patched" test ./pkg/scheduler/... ./pkg/cache/... ./pkg/metrics/...
```

---

## 3. Run Control (`Arm A`) & Treatment (`Arm B`) in Isolated `kueue-optimizer` Chambers

```bash
# Build the unified Go CLI binary once (./bin/kueue-optimizer)
make build-cli

# Control Arm A (clean pinned KUEUE_BASE_COMMIT_SHA built & pushed to kueue-optimizer-chamber-exp-a's kwok-registry)
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --namespace "kueue-optimizer-chamber-exp-a" \
  --port 16451 \
  --kueue-build-dir "${WT_ROOT}/kueue-base" \
  --speedup "${SPEEDUP}" \
  --duration "${DURATION}" \
  --scrape-interval "${SCRAPE_INTERVAL}"

# Treatment Arm B (KUEUE_BASE_COMMIT_SHA + kueue.patch built & pushed to kueue-optimizer-chamber-exp-b's kwok-registry)
./bin/kueue-optimizer testrunner "${SCENARIO_PATH}" \
  --namespace "kueue-optimizer-chamber-exp-b" \
  --port 16452 \
  --kueue-build-dir "${WT_ROOT}/kueue-patched" \
  --speedup "${SPEEDUP}" \
  --duration "${DURATION}" \
  --scrape-interval "${SCRAPE_INTERVAL}"
```

*For pure-config experiments with zero Kueue source changes, you may replace `--kueue-build-dir ...` on both arms with `--kueue-image "${UPSTREAM_KUEUE_IMAGE}"` once `UPSTREAM_KUEUE_IMAGE` is pinned to an immutable `@sha256:<digest>` (not a floating `:main` tag).*

---

## 4. Verify Expected Outcomes & Post-Run Cleanup

```bash
# Reverse-check patch cleanliness (optional) and remove only the temporary worktrees
git -C "${WT_ROOT}/kueue-patched" apply -R --check --allow-empty "${PATCH_FILE}"
git -C kueue worktree remove --force "${WT_ROOT}/kueue-base"
git -C kueue worktree remove --force "${WT_ROOT}/kueue-patched"
rmdir "${WT_ROOT}"

# Confirm primary checkouts were left in their original state
git status --short
git -C kueue status --short

# Verify zero leftover kueue-optimizer chamber namespaces on the host cluster
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```
