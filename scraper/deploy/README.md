# Deploying `cluster-scraper` Inside a Running Kubernetes Cluster

This directory contains container build files and Kustomize manifests to run `cluster-scraper` **inside** a target Kubernetes + Kueue cluster, authenticating via an in-cluster read-only `ServiceAccount` (`rest.InClusterConfig()`) and streaming sanitized NDJSON traces (`infra.json`, `workflows.json`, `execution-time.json`) onto a `PersistentVolumeClaim` (persistent disk).

Running `cluster-scraper` in-cluster is recommended for multi-hour or multi-day captures (such as `12h`–`7d` production traces) because recording survives laptop sleep, VPN drops, and short-lived workstation credentials, while keeping network watch traffic local to the cluster.

---

## Artifacts Overview

| Path | Role |
| :--- | :--- |
| [`../Dockerfile`](../Dockerfile) | Multi-stage static Go build producing a minimal `gcr.io/distroless/static:nonroot` (`UID/GID 65532`) image with zero shell or package manager |
| [`../.dockerignore`](../.dockerignore) | Excludes local binaries, tests, docs, and manifests from the Docker build context |
| [`base/`](base/) | `Namespace/kueue-scraper` (Restricted Pod Security Standards), `ServiceAccount`, least-privilege read-only `ClusterRole` + `ClusterRoleBinding`, namespace-scoped `Role` + `RoleBinding` in `kueue-system` for `ConfigMap/kueue-manager-config`, and `PersistentVolumeClaim/kueue-scraper-data` (`10Gi`, `ReadWriteOnce`) |
| [`overlays/job/`](overlays/job/) *(default via [`kustomization.yaml`](kustomization.yaml))* | Bounded-duration `batch/v1` `Job` (`--duration=24h`, `backoffLimit: 0`, `restartPolicy: Never`, `--session-subdir`). Recommended default for fixed-window captures |
| [`overlays/deployment/`](overlays/deployment/) | Continuous `apps/v1` `Deployment` (`--duration=0`, `replicas: 1`, `strategy: Recreate`, `--session-subdir`) that records until manually scaled to `0` |
| [`overlays/full-anonymization/`](overlays/full-anonymization/) | Extends `overlays/job` with `--full-anonymization`, a **separate** `PersistentVolumeClaim/kueue-scraper-dictionary` (`1Gi` mounted at `/dict`) for `--dictionary-file=/dict/dictionary.txt`, and an optional `KUEUE_OPTIMIZER_HASH_SALT` `Secret` example for MultiKueue |
| [`copy-pod.yaml`](copy-pod.yaml) | Minimal `mirror.gcr.io/library/busybox:1.37` utility Pod (`automountServiceAccountToken: false`, `readOnly: true` PVC mount, UID `65532`) for downloading completed traces off the persistent disk |

---

## Choosing `Job` vs. `Deployment`

`cluster-scraper` truncates its output files at startup if pointed at an existing directory. Both overlays pass `--session-subdir`, which creates a unique UTC timestamped subdirectory (`/data/traces/scrape-<YYYYMMDDTHHMMSSZ>`) on every startup (falling back to `-1`, `-2`, ... on same-second collisions) so a restart or subsequent capture on the same PVC **never overwrites previous traces**.

| Mode | Overlay | Best For | Behavior on Exit / Restart |
| :--- | :--- | :--- | :--- |
| **Bounded `Job` (recommended)** | `scraper/deploy` (`overlays/job`) | Fixed-length traces (`1h`, `6h`, `24h`, `7d`) and anonymized runs with `--dictionary-file` | Exits `0` automatically after `--duration`, flushes `ScrapeEnded` + `fsync()`, releases the `ReadWriteOnce` PVC immediately for export, and never auto-restarts (`backoffLimit: 0`) |
| **Continuous `Deployment`** | `scraper/deploy/overlays/deployment` | Open-ended captures stopped manually at an arbitrary time | Runs until scaled to `0` (`SIGTERM` triggers `ScrapeEnded` + `fsync()`). Uses `strategy: Recreate` for `ReadWriteOnce` PVC safety and `--session-subdir` so unexpected node evacuations preserve prior captures in separate subdirectories |

---

## 1. Build and Push the Container Image

Build the static container image from the repository root (`scraper/Dockerfile` matches the pinned Go version in `scraper/.go-version`):

```bash
# Build locally (linux/amd64 by default):
export SCRAPER_IMAGE="us-central1-docker.pkg.dev/<PROJECT>/<REPO>/kueue-cluster-scraper:v1"
make scraper-image SCRAPER_IMAGE="${SCRAPER_IMAGE}"
docker push "${SCRAPER_IMAGE}"

# Or multi-arch (linux/amd64 + linux/arm64) via buildx:
docker buildx build --platform linux/amd64,linux/arm64 \
  -t "${SCRAPER_IMAGE}" \
  --push \
  ./scraper
```

> **Note:** When testing inside a **`kueue-optimizer` chamber**, never push temporary images to external registries — push into the chamber's ephemeral in-memory `kwok-registry` via `./bin/kueue-optimizer registry push` instead (see [Testing the Setup in a `kueue-optimizer` Chamber](#8-testing-the-setup-in-a-kueue-optimizer-chamber)).

---

## 2. Configure Image, StorageClass, and Capture Flags

Create a small local Kustomize overlay (outside tracked repo files, for example in `/tmp/my-scraper-deploy/kustomization.yaml`) that points at one of the overlays under `scraper/deploy/` and sets your image, `storageClassName`, PVC size, and scrape flags:

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization

resources:
- <path-to-repo>/scraper/deploy/overlays/job
# Or: overlays/deployment, or overlays/full-anonymization

images:
- name: kueue-cluster-scraper
  newName: us-central1-docker.pkg.dev/<PROJECT>/<REPO>/kueue-cluster-scraper
  newTag: v1

patches:
# Optional: select a specific persistent disk StorageClass and size
- target:
    kind: PersistentVolumeClaim
    name: kueue-scraper-data
  patch: |-
    apiVersion: v1
    kind: PersistentVolumeClaim
    metadata:
      name: kueue-scraper-data
      namespace: kueue-scraper
    spec:
      storageClassName: standard-rwo   # GKE: standard-rwo / premium-rwo; EKS: gp3; kind: standard
      resources:
        requests:
          storage: 20Gi

# Optional: customize capture duration, interval, or cluster name
- target:
    kind: Job
    name: kueue-cluster-scraper
  patch: |-
    apiVersion: batch/v1
    kind: Job
    metadata:
      name: kueue-cluster-scraper
      namespace: kueue-scraper
    spec:
      template:
        spec:
          containers:
          - name: scraper
            args:
            - --interval=60s
            - --duration=12h
            - --output-dir=/data/traces
            - --session-subdir
            # - --cluster-name=prod-cluster-a
            # - --hash-names
```

### Storage Sizing & Persistent Disk Permissions

- **Default `StorageClass` check:** Run `kubectl get storageclass` before deploying. If no `StorageClass` is marked `(default)`, set `spec.storageClassName` in your overlay patch above (otherwise the PVC stays `Pending`).
- **Sizing guide:** Typical traces grow at roughly `5–30 MiB/hour` on small-to-medium clusters and `50–250 MiB/hour` on high-churn clusters with thousands of workloads and pods. The default `10Gi` PVC comfortably covers most `24h` captures; increase to `20Gi–50Gi` for multi-day high-churn captures.
- **Non-root volume ownership (`fsGroup: 65532`):** The container runs as UID/GID `65532` (`distroless/static:nonroot`) with `readOnlyRootFilesystem: true`. The Pod `securityContext` sets `fsGroup: 65532` (`fsGroupChangePolicy: OnRootMismatch`) so CSI-provisioned persistent disks (`ext4`/`xfs`) are writable by UID `65532`. If your storage driver does not support `fsGroup` (certain NFS setups), ensure the exported directory grants write access to UID/GID `65532`.
- **Kueue namespace scoping:** `Namespace/kueue-scraper` enforces Kubernetes `restricted` Pod Security Standards. The scraper `Job`/`Deployment` carries no `kueue.x-k8s.io/queue-name` label, so it is never recorded as a workflow in `workflows.json`. Its pod appears as a single small non-Kueue pod unless `kueue-scraper` is excluded by your cluster's `managedJobsNamespaceSelector`.

---

## 3. Security & Least-Privilege RBAC

[`base/rbac.yaml`](base/rbac.yaml) grants strictly **read-only** (`get`, `list`, `watch`) permissions:

- **`ClusterRole/kueue-cluster-scraper`:** Reads `nodes`, `namespaces`, `pods`, `runtimeclasses`, `priorityclasses`, `deployments`, `replicasets`, `jobs`, `jobsets`, `leaderworkersets`, `rayjobs`, `rayclusters`, and the `kueue.x-k8s.io` scheduling resources (`admissionchecks`, `clusterqueues`, `cohorts`, `localqueues`, `multikueueclusters`, `multikueueconfigs`, `resourceflavors`, `topologies`, `workloadpriorityclasses`, `workloads`).
- **`Role/kueue-cluster-scraper-config` (scoped strictly to `namespace: kueue-system`):** Grants `get` only on `ConfigMap/kueue-manager-config`. No cluster-wide `ConfigMap` read access is granted.
- **Zero credential access:** `secrets` and `clusterprofiles` are **never** requested and never read.
- **Custom Kueue namespace or ConfigMap:** If Kueue runs outside `kueue-system` or uses a non-default `--config` ConfigMap name, update `metadata.namespace` / `resourceNames` on `Role/kueue-cluster-scraper-config` + `RoleBinding/kueue-cluster-scraper-config` and pass `--kueue-namespace` / `--kueue-configmap` (or pass `--kueue-namespace=""` to disable Configuration scraping).

### Full Anonymization & MultiKueue Shared Salt

When deploying [`overlays/full-anonymization/`](overlays/full-anonymization/):

- The confidential deanonymization dictionary (`--dictionary-file=/dict/dictionary.txt`, written with file mode `0600`, automatically suffixed per session as `/dict/dictionary-scrape-<YYYYMMDDTHHMMSSZ>.txt` because `--session-subdir` is enabled so Pod restarts never overwrite earlier session dictionaries) lives on its **own** `PersistentVolumeClaim/kueue-scraper-dictionary` mounted at `/dict`, completely separate from `/data/traces`. Copying `/data/traces` can never accidentally export the dictionary.
- To also switch label anonymization to allowlist mode (Level 3: `--hash-all-labels`, or Level 4 Maximum: `--hash-label-keys`, hashing every non-allowlisted label across all domains including `kubernetes.io`, `k8s.io`, and `x-k8s.io` and failing fast on non-allowlisted `nodeAffinity` `Gt`/`Lt` keys), append `--hash-all-labels`, `--hash-label-keys`, and any needed `--allow-plain-labels=<pattern>` arguments in your local overlay patch (see commented examples in [`overlays/full-anonymization/patch-anonymization.yaml`](overlays/full-anonymization/patch-anonymization.yaml) and the full level-by-level guide in [`../README.md`](../README.md#anonymization-scenarios--profiles)).
- For MultiKueue multi-cluster captures where management and worker scrapers must emit matching `h-<32-hex>` digests, create a `Secret` in `kueue-scraper` on each cluster using the same 256-bit random salt and mount it via `KUEUE_OPTIMIZER_HASH_SALT` (`secretKeyRef`, see comments in [`overlays/full-anonymization/patch-anonymization.yaml`](overlays/full-anonymization/patch-anonymization.yaml)):

```bash
SALT="$(openssl rand -hex 32)"
kubectl -n kueue-scraper create secret generic kueue-scraper-hash-salt \
  --from-literal=salt="${SALT}"
```

---

## 4. Deploy and Monitor

Inspect the rendered YAML first, then apply:

```bash
kubectl kustomize /tmp/my-scraper-deploy
kubectl apply -k /tmp/my-scraper-deploy
```

Wait for initial `t0` sync and watchers to become ready (the `readinessProbe` invokes `/cluster-scraper --check-ready-file=/tmp/kueue-scraper-ready.json`, which verifies `KUEUE_OPTIMIZER_READY_FILE` reports `{"ready": true}` without requiring a shell):

```bash
# Watch PVC binding and Pod startup:
kubectl -n kueue-scraper get pvc,jobs,deployments,pods

# Wait for t0 sync + initial watchers to complete (readinessProbe passes):
kubectl -n kueue-scraper wait --for=condition=Ready pod -l app.kubernetes.io/component=scraper --timeout=120s

# Inspect startup banner (includes the exact /data/traces/scrape-<timestamp>/ paths):
kubectl -n kueue-scraper logs -l app.kubernetes.io/component=scraper -f
```

---

## 5. Stop Cleanly (Graceful Flush)

Always allow graceful termination (`SIGTERM`, covered by `terminationGracePeriodSeconds: 60`) so `cluster-scraper` emits `ScrapeEnded` `PartialExecution` events for in-flight workloads, calls `fsync()` on all three NDJSON files, and closes cleanly. **Never force-delete with `--grace-period=0 --force`.**

- **Job mode:** Wait for `--duration` to finish automatically:
  ```bash
  kubectl -n kueue-scraper wait --for=condition=Complete job/kueue-cluster-scraper --timeout=25h
  ```
  To stop a `Job` early while still flushing cleanly, delete the `Job` with normal grace period (`kubectl -n kueue-scraper delete job/kueue-cluster-scraper`; the PVC `kueue-scraper-data` is preserved).
- **Deployment mode:** Scale to `0` and wait for the Pod to exit cleanly so the `ReadWriteOnce` disk detaches before exporting:
  ```bash
  kubectl -n kueue-scraper scale deployment/kueue-cluster-scraper --replicas=0
  kubectl -n kueue-scraper wait --for=delete pod -l app.kubernetes.io/component=scraper --timeout=90s
  ```

---

## 6. Download Traces from the Persistent Disk

Because the scraper container uses `gcr.io/distroless/static:nonroot` (no `tar` or shell) and `ReadWriteOnce` persistent disks should be read after the writer exits, mount the PVC read-only with [`copy-pod.yaml`](copy-pod.yaml):

```bash
kubectl apply -f scraper/deploy/copy-pod.yaml
kubectl -n kueue-scraper wait --for=condition=Ready pod/kueue-scraper-export --timeout=120s

# List captured session directories and file sizes on the persistent disk:
kubectl -n kueue-scraper exec kueue-scraper-export -- ls -lh /data/traces
SESSION="$(kubectl -n kueue-scraper exec kueue-scraper-export -- sh -c 'ls -1 /data/traces | tail -n 1')"
echo "Exporting session: ${SESSION}"

# Stream the session directory into gitignored my-scrapes/ (never commit private traces):
mkdir -p "my-scrapes/${SESSION}"
kubectl -n kueue-scraper exec kueue-scraper-export -- \
  tar czf - -C "/data/traces/${SESSION}" . | tar xzf - -C "my-scrapes/${SESSION}"

# Remove the temporary export Pod:
kubectl -n kueue-scraper delete pod/kueue-scraper-export

# Verify locally (offline dry-run + scenario summary README):
make build-cli
ls -lh "my-scrapes/${SESSION}"
./bin/kueue-optimizer testrunner "my-scrapes/${SESSION}" --dry-run
./bin/kueue-optimizer scenario-readme "my-scrapes/${SESSION}"
```

If you used `overlays/full-anonymization`, download the matching per-session dictionary (`dictionary-${SESSION}.txt`, as logged in the startup banner) separately from `kueue-scraper-dictionary` into a confidential local directory **outside** `my-scrapes/` (for example `my-experiments/<session>-dict.txt`, `chmod 600`) by running a temporary export Pod mounting `kueue-scraper-dictionary` at `/dict` (`readOnly: true`, `runAsUser: 65532` so UID `65532` can read the mode `0600` file), then delete the dictionary PVC once safely archived locally.

---

## 7. Cleanup

To keep the PVC for additional captures while removing only the completed `Job`:

```bash
kubectl -n kueue-scraper delete job/kueue-cluster-scraper --ignore-not-found
```

To remove everything — including RBAC in `kueue-system`, the `kueue-scraper` namespace, and the persistent disk (`PersistentVolumeClaim`):

```bash
kubectl -n kueue-scraper delete pod/kueue-scraper-export --ignore-not-found
kubectl delete -k /tmp/my-scraper-deploy
```

---

## 8. Testing the Setup in a `kueue-optimizer` Chamber

Inside a `kueue-optimizer` chamber, simulated KWOK nodes inside `kwok-kube-apiserver` do not run real containers; instead, real controller Pods (`kueue-controller-manager`, `jobset-controller-manager`, `kwok-controller`) run in the host cluster's chamber namespace and connect to `svc/kwok-kube-apiserver:6443`.

You can test the **complete** in-cluster scraper stack — `scraper/Dockerfile`, chamber in-memory `kwok-registry`, `rest.InClusterConfig()`, the exact `ClusterRole` + `kueue-system` `Role` RBAC enforced by `kwok-kube-apiserver` (`--authorization-mode=Node,RBAC`), a real `PersistentVolumeClaim` persistent disk on the host cluster, `readinessProbe` (`--check-ready-file`), `--session-subdir`, graceful `SIGTERM` flush, and `copy-pod.yaml` trace extraction — in one isolated chamber without pushing images to any external registry:

```bash
set -euo pipefail
NS="kueue-optimizer-chamber-scraper-test"
PORT="16480"
STORAGE_CLASS=""   # Optional: set e.g. "standard-rwo" if your cluster has no default StorageClass

# 1. Build the unified CLI and scraper image locally:
make build-cli scraper-image SCRAPER_IMAGE="kueue-cluster-scraper:chamber-test"

# 2. Deploy an isolated chamber (use --resource-profile small on kind/small clusters),
#    wait for all chamber control-plane Deployments to become Available,
#    and push the scraper image into the chamber's ephemeral in-memory kwok-registry:
./bin/kueue-optimizer chamber apply --namespace "${NS}" --port "${PORT}"
make wait NAMESPACE="${NS}"
./bin/kueue-optimizer registry push kueue-cluster-scraper:chamber-test \
  --namespace "${NS}" --port "${PORT}" --repo cluster-scraper --tag chamber-test
REG_ENDPOINT="$(./bin/kueue-optimizer registry status --namespace "${NS}" --port "${PORT}" --json \
  | jq -r '.endpoint')"

# 3. Generate chamber kubeconfig and open a temporary port-forward to kwok-kube-apiserver:
./bin/kueue-optimizer chamber local-kubeconfig --namespace "${NS}" --port "${PORT}"
kubectl -n "${NS}" port-forward svc/kwok-kube-apiserver "${PORT}:6443" >/tmp/scraper-test-pf.log 2>&1 &
PF_PID=$!
trap 'kill "${PF_PID}" 2>/dev/null || true' EXIT
sleep 2
CHAMBER_KC="kwok-${NS}.kubeconfig"

# 4. Seed ConfigMap/kueue-manager-config in the chamber's kueue-system namespace and apply
#    the exact base Namespace, ServiceAccount, ClusterRole, Role, and Bindings inside kwok-kube-apiserver:
kubectl --kubeconfig "${CHAMBER_KC}" -n kueue-system create configmap kueue-manager-config \
  --from-file=controller_manager_config.yaml=deploy/base/config/controller_manager_config.yaml \
  --dry-run=client -o yaml | kubectl --kubeconfig "${CHAMBER_KC}" apply -f -
kubectl --kubeconfig "${CHAMBER_KC}" apply \
  -f scraper/deploy/base/namespace.yaml \
  -f scraper/deploy/base/serviceaccount.yaml \
  -f scraper/deploy/base/rbac.yaml

# 5. Mint a real ServiceAccount token from kwok-kube-apiserver, bundle it with the chamber CA
#    as a Secret in the host chamber namespace, and close the temporary port-forward before testrunner runs:
SA_TOKEN="$(kubectl --kubeconfig "${CHAMBER_KC}" -n kueue-scraper create token kueue-cluster-scraper --duration=1h)"
kubectl -n "${NS}" get secret kwok-pki -o jsonpath='{.data.ca\.crt}' | base64 -d > /tmp/scraper-test-ca.crt
kubectl -n "${NS}" create secret generic chamber-scraper-sa \
  --from-literal=token="${SA_TOKEN}" \
  --from-file=ca.crt=/tmp/scraper-test-ca.crt \
  --from-literal=namespace=kueue-scraper \
  --dry-run=client -o yaml | kubectl apply -f -
kill "${PF_PID}" 2>/dev/null || true
wait "${PF_PID}" 2>/dev/null || true
PF_PID=""

# 6. Provision a real PersistentVolumeClaim in the host chamber namespace and launch the Job
#    rendered from scraper/deploy/overlays/job pointing at the chamber image & kwok-kube-apiserver:
TEST_OVERLAY_DIR="$(mktemp -d)"
cp scraper/deploy/base/pvc.yaml scraper/deploy/overlays/job/job.yaml "${TEST_OVERLAY_DIR}/"
cat > "${TEST_OVERLAY_DIR}/kustomization.yaml" <<EOF
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: ${NS}
resources:
- pvc.yaml
- job.yaml
images:
- name: kueue-cluster-scraper
  newName: ${REG_ENDPOINT}/cluster-scraper
  newTag: chamber-test
patches:
- target:
    kind: Job
    name: kueue-cluster-scraper
  patch: |-
    - op: remove
      path: /spec/template/spec/serviceAccountName
    - op: replace
      path: /spec/template/spec/automountServiceAccountToken
      value: false
    - op: replace
      path: /spec/template/spec/containers/0/args
      value:
      - --interval=5s
      - --duration=75s
      - --output-dir=/data/traces
      - --session-subdir
    - op: add
      path: /spec/template/spec/containers/0/env/-
      value:
        name: KUBERNETES_SERVICE_HOST
        value: kwok-kube-apiserver
    - op: add
      path: /spec/template/spec/containers/0/env/-
      value:
        name: KUBERNETES_SERVICE_PORT
        value: "6443"
    - op: add
      path: /spec/template/spec/containers/0/volumeMounts/-
      value:
        name: chamber-sa
        mountPath: /var/run/secrets/kubernetes.io/serviceaccount
        readOnly: true
    - op: add
      path: /spec/template/spec/volumes/-
      value:
        name: chamber-sa
        secret:
          secretName: chamber-scraper-sa
EOF
if [[ -n "${STORAGE_CLASS}" ]]; then
  cat >> "${TEST_OVERLAY_DIR}/kustomization.yaml" <<EOF
- target:
    kind: PersistentVolumeClaim
    name: kueue-scraper-data
  patch: |-
    - op: add
      path: /spec/storageClassName
      value: ${STORAGE_CLASS}
EOF
fi
kubectl apply -k "${TEST_OVERLAY_DIR}"

# 7. Wait for readinessProbe (--check-ready-file), replay a workload scenario in the chamber,
#    then wait for the scraper Job to finish cleanly:
kubectl -n "${NS}" wait --for=condition=Ready pod -l job-name=kueue-cluster-scraper --timeout=120s
./bin/kueue-optimizer testrunner testscenarios/self-tests/st02-100pct-full-cluster-saturation \
  --skip-chamber-deploy --no-cleanup --namespace "${NS}" --port "${PORT}" --speedup 2
kubectl -n "${NS}" wait --for=condition=Complete job/kueue-cluster-scraper --timeout=120s
kubectl -n "${NS}" logs job/kueue-cluster-scraper

# 8. Mount the PVC read-only with copy-pod.yaml, export traces, and validate with testrunner --dry-run:
sed "s/namespace: kueue-scraper/namespace: ${NS}/" scraper/deploy/copy-pod.yaml | kubectl apply -f -
kubectl -n "${NS}" wait --for=condition=Ready pod/kueue-scraper-export --timeout=120s
OUT_DIR="$(mktemp -d)"
SESSION="$(kubectl -n "${NS}" exec kueue-scraper-export -- sh -c 'ls -1 /data/traces | tail -n 1')"
kubectl -n "${NS}" exec kueue-scraper-export -- \
  tar czf - -C "/data/traces/${SESSION}" . | tar xzf - -C "${OUT_DIR}"
./bin/kueue-optimizer testrunner "${OUT_DIR}" --dry-run
./bin/kueue-optimizer scenario-readme "${OUT_DIR}"

# 9. Tear down the entire chamber (deletes namespace, PVC/PV, and in-memory kwok-registry):
kill "${PF_PID}" 2>/dev/null || true
rm -rf "${OUT_DIR}" "${TEST_OVERLAY_DIR}" /tmp/scraper-test-ca.crt /tmp/scraper-test-pf.log "${CHAMBER_KC}"
./bin/kueue-optimizer chamber delete --namespace "${NS}"
```
