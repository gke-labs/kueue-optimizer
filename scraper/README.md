# Kubernetes & Kueue Cluster Scraper

`cluster-scraper` connects to a Kubernetes + [Kueue](https://kueue.sigs.k8s.io/) cluster and records infrastructure state, submitted workflows, and workload execution timings into streaming JSON Lines (NDJSON) event logs. All captured workflow specs are automatically sanitized of business-specific details (container images, commands, arguments, environment variables, volumes, secrets, and non-Kubernetes annotations) so traces can be safely shared and replayed in deterministic testing environments such as `kueue-optimizer` chambers.

> **Note:** Throughout this documentation and codebase, **workflow** refers to any job-like Kubernetes object managed by Kueue (e.g., `Job`, `JobSet`, `LeaderWorkerSet`, `Deployment`, `RayJob`, `RayCluster`, or standalone Kueue-managed `Pod`). The name "workflow" is chosen deliberately to differentiate these user-submitted objects from Kueue's own `Workload` API resource (`kueue.x-k8s.io`).

For the complete output format, event envelope, `workloadState` state machine, and payload specifications, see [`SCRAPER-SCHEMA.md`](SCRAPER-SCHEMA.md).

---

## Features

- **Hybrid Periodic + Watch Recording**:
  - Snapshots sanitized `Node`s (scheduling-relevant spec & status), `Namespace`s, `RuntimeClass`es, `PriorityClass`es (`scheduling.k8s.io/v1`), Kueue controller `Configuration` (`ConfigMap/kueue-manager-config` plus `Deployment/kueue-controller-manager` `--feature-gates` CLI overrides, custom `--config` ConfigMap discovery in `--kueue-namespace`, and sanitized scheduling-only `multiKueue` policy), and Kueue `ClusterQueue`s, `Cohort`s, `LocalQueue`s, `ResourceFlavor`s, `Topology` objects, `WorkloadPriorityClass`es, `AdmissionCheck`s, `MultiKueueConfig`s, and `MultiKueueCluster`s (worker cluster name and sanitized metadata only) at `t0`, then periodically refreshes non-watched resources (`Namespace`, `RuntimeClass`, `PriorityClass`, `Configuration`) while emitting events only when canonical object state changes (ignoring volatile `metadata.resourceVersion`, `metadata.generation`, `status.conditions[].lastHeartbeatTime`, `status.conditions[].lastTransitionTime`, `spec.taints[].timeAdded`, and taint/condition slice ordering).
  - Watches `Node`s, `Pod`s, Kueue-managed `Job`s, `JobSet`s, `LeaderWorkerSet`s, `Deployment`s, `RayJob`s, `RayCluster`s, Kueue `ClusterQueue`s/`Cohort`s/`LocalQueue`s/`ResourceFlavor`s/`Topology`/`WorkloadPriorityClass`es/`AdmissionCheck`s/`MultiKueueConfig`s/`MultiKueueCluster`s, and Kueue `Workload`s in real time (preserving `ResourceVersion`s across watch reconnects and reconciling deletions on `410 Gone` relists) to capture exact mid-run node/queue/quota/MultiKueue changes, workload creation, admission, scheduling, interruptions (`PartialExecution` across `Preempted`, `NodeFailure`, `PodsReadyTimeout`, `Evicted`, `Failed`, `Deleted`, `WorkloadSliceReplaced`, and shutdown `ScrapeEnded`), `unhealthyNodes` TAS hot-swaps, MultiKueue cluster assignments (`assignedClusterName`, `nominatedClusterNames`, `multiKueueOrigin`, `prebuiltWorkloadName`, `multiKueueOriginUID`), completion (`FullExecution`), and deletion timestamps.
  - Gracefully handles optional CRDs (`JobSet`, `LeaderWorkerSet`, `RayJob`, `RayCluster`, MultiKueue / Kueue APIs) if they are not installed on the target cluster, retrying periodically without failing.
- **Strict Data Sanitization & Zero Cluster Credential Access** (see [`SCRAPER-SCHEMA.md`](SCRAPER-SCHEMA.md) for the full field-by-field specification):
  - **MultiKueue Credentials & Connections Strictly Excluded**: `cluster-scraper` **never reads, lists, or watches Secrets, ClusterProfiles, tokens, or connection ConfigMaps**. `MultiKueueCluster` records strip `spec.clusterSource` (`kubeConfig.location`, `kubeConfig.locationType`, `clusterProfileRef`) and `.status`, preserving only the worker cluster name and sanitized metadata; `Configuration.multiKueue` keeps only scheduling/dispatcher/origin fields and strips `multiKueue.clusterProfile`; `AdmissionCheck` uses a fail-closed parameter allowlist (`kueue.x-k8s.io/MultiKueueConfig` and `kueue.x-k8s.io/ProvisioningRequestConfig` only) and strips `Secret`, `ConfigMap`, `ClusterProfile`, and any unknown or third-party parameter references.
  - **Nodes (`infra.json`)**: Retains only scheduling-relevant spec (`taints`, `unschedulable`) and status (`capacity`, `allocatable`, `conditions`, `phase`), stripping node network/system metadata (`nodeInfo`, `daemonEndpoints`, `addresses`), cached images, attached volumes, cloud/cluster-identifying node labels, and disallowed annotations.
  - **Queues, Cohorts, MultiKueue CRs, RuntimeClasses, PriorityClasses & Topology (`infra.json`)**: `Namespace`, `RuntimeClass`, `PriorityClass`, `ClusterQueue`, `Cohort`, `LocalQueue`, `ResourceFlavor`, `Topology`, `WorkloadPriorityClass`, `AdmissionCheck`, `MultiKueueConfig`, and `MultiKueueCluster` records omit `.status` (and free-form `WorkloadPriorityClass.description`, `PriorityClass.description`, `Namespace.spec.finalizers`), `metadata.managedFields`, cloud/cluster-identifying labels (stripped consistently across all infrastructure and workflow objects/selectors and `PodSetAssignments`), and disallowed/sensitive annotations.
  - **Scheduled Pods (`infra.json`)**: For in-scope namespaces, stores **only** node placement, effective resource requests, scheduling time, first notice time, deletion time, and optional sanitized Kueue workload/owner linkage (`workloadName`, `ownerKind`, `ownerName`, `podSetName`, `isTAS`, `multiKueueOrigin`). For out-of-scope namespaces, emits one anonymous per-node aggregate `Pod` record (`unmanaged-pods-<node>` in `infra-pods` with `aggregatedPodCount`) holding summed resource requests so node occupancy stays accurate without exposing out-of-scope pod names or namespaces.
- **Kueue-Managed Namespace Scope & Out-of-Scope Pod Aggregation**:
  - Filters `Namespace`, `LocalQueue`, `Workload`, workflows, and individual `Pod` records to namespaces matching Kueue's `managedJobsNamespaceSelector` (when unset or unreadable, defaults to Kueue's built-in `kubernetes.io/metadata.name notin (kube-system, <kueue-namespace>)`; `{}` matches all namespaces). Scope is latched per namespace once matched during a run.
  - Scheduled running pods in out-of-scope namespaces are aggregated per node (`aggregatedPodCount` > 0 in `infra-pods`); note that replay holds initial node aggregates constant (Pod `Update` events are ignored during replay) and each aggregate occupies one pod slot.
  - **Workflow Specs (`workflows.json`)**:
    - Replaces container and Ray sidecar images with a pause image (`registry.k8s.io/pause:3.10` by default) and clears commands, arguments, `workingDir`, `ports`, `terminationMessagePath`, DRA `resourceClaims`, `readinessGates`, non-Kueue `schedulingGates`, Kueue admission-injected template fields (`kueue.x-k8s.io/topology` gate and `kueue.x-k8s.io/{workload,cluster-queue-name,local-queue-name,podset}` template metadata), and environment variables (`env` / `envFrom`).
    - Strips probes, lifecycle hooks, localhost `seccompProfile`/`appArmorProfile` paths, `seLinuxOptions`, `sysctls`, `windowsOptions`, volumes, secrets, credentials, pod/service/network identity fields, `onJobFailureMessagePatterns`, `RayCluster` `workersToDelete`/`loadBalancerClass`, `kueue-optimizer.gke.io/long-running-pod` and `kueue-optimizer.gke.io/infinite-duration` on non-`Deployment` workflows, `.status`, `metadata.finalizers`, and `metadata.managedFields`.
    - Retains only official Kubernetes/Kueue domain annotations (`kubernetes.io`, `k8s.io`, `x-k8s.io`, `kueue-optimizer.gke.io`, and their subdomains, excluding `cluster.x-k8s.io` and `multicluster.x-k8s.io`) that are not on the sensitive/chamber-internal annotation denylist (`last-applied-configuration`, `default-*container`, `created-by`, `change-cause`, `description`, `kueue.x-k8s.io/multikueue-origin-uid`, `kueue.x-k8s.io/podset-topology-spreading`, LWS `group-restart-counts`/`group-recreate-pending`, chamber hold/original-name annotations `kueue-optimizer.gke.io/{t0-completion-hold,hold-pod-completion,bootstrap-lag-compensation-sec,t0-released,t0-bootstrap-hold,testrunner,preempted-t0-resubmit,original-name,original-namespace,original-owner-name,original-owner-kind}` defined in [`contract.json`](contract.json), `scheduler.alpha.kubernetes.io/node-selector`, `provreq.kueue.x-k8s.io/*`, `seccomp`/`apparmor`, etc.). Note that while raw `kueue.x-k8s.io/multikueue-origin-uid` is stripped from `metadata.annotations`, its value is extracted into the top-level `multiKueueOriginUID` correlation field (and hashed under `--hash-names`).
- **Optional Name & Label Anonymization (`--hash-names`)**:
  - Disabled by default (names and label values remain unchanged; **always enable `--hash-names` before sharing traces externally**).
  - When enabled, uses a per-run 256-bit CSPRNG `HMAC-SHA256` key (or an explicit shared `KUEUE_OPTIMIZER_HASH_SALT`; see [Environment Variables Reference](#environment-variables-reference)) to deterministically hash:
    - **Resource names & references**: Workload, Pod, container (including `podFailurePolicy.rules[].onExitCodes.containerName`), `schedulingGroup.podGroupName`, `AdmissionCheck` `ProvisioningRequestConfig` parameter names, Job, JobSet, Deployment, LeaderWorkerSet, and Ray object names (`h-<32-hex>`), user-chosen `JobSet` `replicatedJobs[].name` / Ray `workerGroupSpecs[].groupName` / `PodSet` names (`r-<8-hex>`), along with `ownerReferences` (on both workflow and infrastructure objects) and name-holding labels/annotations (`kueue.x-k8s.io/podset-group-name`, `kueue.x-k8s.io/job-uid`, `leaderworkerset.sigs.k8s.io/{group-key,subgroup-key}`, `ray.io/originated-from-cr-name`, etc.).
    - **Label, taint & toleration values (keys are never hashed)**: Values of built-in organizational/identity labels & matching taints/tolerations across infrastructure and workflows (e.g. `owner`, `team`, `customer`, `project`, `cost-center`, `tenant`), workflow-only app/service/ML labels (`app.kubernetes.io/part-of`, `app.kubernetes.io/component`, `service`, `model`, `experiment`, `workload`, `run-id`, etc. — keeping Node hardware labels like `gpu.nvidia.com/model` plain), workload/PodSet-referencing labels (including `kueue.x-k8s.io/multikueue-origin-uid` and `ray.io/originated-from-cr-name`), and any additional keys or `<domain>/*` patterns passed via `--extra-hash-labels` across metadata, selectors, taints, tolerations, and affinities.
    - **Free-form messages & UIDs**: Redacts free-form `ExecutionTimePayload.message` and `Node.status.conditions[].message` strings completely (preserving structured `reason` / `interruptionReason`), and clears `metadata.uid` / `ownerReferences[].uid`. Even when `--hash-names` is disabled, embedded URLs, IPv4 addresses, and bearer/key tokens in condition messages are scrubbed to `[REDACTED]`.
  - **Intentionally plaintext infrastructure & topology identifiers under `--hash-names=true`**: Infrastructure object names (`Node.metadata.name`, `Namespace`, `RuntimeClass`, `PriorityClass`, `ClusterQueue`, `Cohort`, `LocalQueue`, `ResourceFlavor`, `Topology`, `WorkloadPriorityClass`, `AdmissionCheck`, `MultiKueueConfig`, `MultiKueueCluster.metadata.name`) as well as `cloud.google.com/gke-nodepool` and `topology.kubernetes.io/{region,zone}` remain in plain text under plain `--hash-names=true` so cluster topology, nodepool layout, queue hierarchy, and worker cluster names stay inspectable.
- **Full Infrastructure & Queue Anonymization (`--full-anonymization`)**:
  - Implies `--hash-names` and additionally replaces **`ClusterQueue`**, **`Cohort`**, **`LocalQueue`**, **`ResourceFlavor`**, **`Node`**, **`Topology`**, and **non-system `Namespace`** names — plus `kubernetes.io/hostname`, `cloud.google.com/gke-nodepool`, and `cloud.google.com/reservation-name` label/taint/toleration/selector values — with the same deterministic `h-<32-hex>` HMAC-SHA256 digests while keeping Kubernetes/chamber system namespaces (`default`, `kube-system`, `kube-public`, `kube-node-lease`, `kueue-system`, `jobset-system`, `infra-pods`), `WorkloadPriorityClass`, `RuntimeClass`, `PriorityClass`, `AdmissionCheck`, `MultiKueueConfig`, and `MultiKueueCluster` names (as well as `topology.kubernetes.io/{region,zone}`) intact.
  - Consistently rewrites every cross-reference (`LocalQueue.metadata.namespace`, `LocalQueue.spec.clusterQueue`, `ClusterQueue.spec.{cohortName,resourceGroups[].flavors[].name,admissionChecksStrategy.admissionChecks[].onFlavors[],namespaceSelector}`, `Cohort.spec.{parentName,resourceGroups[].flavors[].name}`, `ResourceFlavor.spec.{topologyName,nodeLabels,nodeTaints,tolerations}`, `WorkflowPayload.{namespace,localQueueName}`, `Pod`/`PodTemplate` `spec.nodeName`, Pod `nodeSelector`/`nodeAffinity` (`matchExpressions` and `matchFields` on `metadata.name`), `ExecutionTimePayload.{namespace,localQueueName,clusterQueueName,podSetAssignments[].flavors,podSetAssignments[].topologyAssignment,unhealthyNodes}`, `ScrapedPodPayload.{namespace,placement}`, `PodAffinityTerm.namespaces`, `kubernetes.io/metadata.name`, `kustomize.toolkit.fluxcd.io/namespace`, `name` / `app.kubernetes.io/name` on `Namespace`s and `namespaceSelector`s, `kueue.x-k8s.io/{queue-name,local-queue-name,cluster-queue-name}` labels/annotations/selectors, and any unmapped label, selector, annotation, taint, toleration, or affinity value matching a registered protected infrastructure/namespace name such as `dedicated: <ns>`) so anonymized captures replay identically inside `kueue-optimizer` chambers without plaintext leakage.
- **Optional Deanonymization Dictionary Export (`--dictionary-file <path>`)**:
  - Available whenever `--hash-names` or `--full-anonymization` is active. Resolved relative to the current working directory and **must not reside inside `--output-dir`** (or any custom trace output directory). Atomically creates a mode `0600` lookup table at startup (`syncLogs`, refusing symlinks) and incrementally appends newly observed valid `<anonymized> <original>` entries (`O_APPEND` with `0600` enforcement, rejecting newline/control characters) across the run so post-replay analysis and metrics reports can be mapped back to original names locally. Keep the dictionary file confidential and never store it inside `--output-dir` or share it alongside traces.
- **Multi-Cluster Correlation**:
  - Pass `--cluster-name <name>` (e.g., `management`, `worker-01`) to stamp `clusterName` onto event envelopes and link worker cluster workloads/jobs cleanly back to management workloads via `(namespace, workloadName)` + `assignedClusterName` / `multiKueueOrigin` / `prebuiltWorkloadName` (see [Environment Variables Reference](#environment-variables-reference) for configuring `KUEUE_OPTIMIZER_HASH_SALT` across multi-cluster captures under `--hash-names`).
- **Streaming NDJSON Output & Two-Phase `t0` Startup Barrier**:
  - Executes startup in two phases against a single unified `t0` timestamp: Phase A lists `Configuration`, `Namespace`s, workflows, `Pod`s, and `Workload`s into memory to pre-index all cross-reference maps (`managedJobsNamespaceSelector`, `prebuiltWorkloadToOwner`, duration hints, `Deployment`/`ReplicaSet` ownership), and Phase B emits all `t0` events once maps are warm (skipping pre-`t0` already-terminal historical tombstones while capturing bound non-terminal pods in both `Running` and `Pending`/`ContainerCreating` phases, and emitting `Deleted` events when pods reach `Succeeded`/`Failed` or are deleted), flushes via `fsync`, opens real-time watchers, and optionally writes an atomic readiness marker to `KUEUE_OPTIMIZER_READY_FILE`.

---

## Prerequisites

- **Go**: Go `1.27.3` or newer (as specified in [`.go-version`](.go-version) and [`go.mod`](go.mod)). If you have an earlier Go version with toolchain management enabled (`GOTOOLCHAIN=auto`), Go will download the required toolchain automatically.
- **Kubernetes Cluster Access**: A valid kubeconfig file (`--kubeconfig`, `$KUBECONFIG`, or `~/.kube/config`) or an in-cluster ServiceAccount when running inside a Pod.
- **Read-Only RBAC Permissions**: The scraper never mutates cluster state; it requires read-only `get`, `list`, and `watch` permissions across the scraped resource types (see [RBAC Permissions](#rbac-permissions) below).

---

## Building

From the repository root:

```bash
cd scraper
go build -o cluster-scraper .
```

To cross-compile a static binary for a Linux amd64 host or container:

```bash
cd scraper
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o cluster-scraper .
```

### Building a Container Image

To build the minimal non-root container image (`gcr.io/distroless/static:nonroot`) for in-cluster deployment:

```bash
make scraper-image SCRAPER_IMAGE=kueue-cluster-scraper:local
# Or directly:
docker build -t kueue-cluster-scraper:local ./scraper
```

### Deploying Inside a Kubernetes Cluster

For multi-hour or multi-day captures, deploy `cluster-scraper` directly inside the target cluster writing to a `PersistentVolumeClaim` (persistent disk) using the Kustomize manifests under [`deploy/`](deploy/README.md) — covering bounded `Job` mode (recommended default), continuous `Deployment` mode (`strategy: Recreate` + `--session-subdir`), `--full-anonymization` with a separate dictionary PVC, read-only trace download (`copy-pod.yaml`), and chamber verification.

### Running Tests

```bash
cd scraper
go test -v ./...
```

---

## Usage

At startup, `cluster-scraper` prints a configuration banner summarizing the scrape interval, target output files, scraped resource kinds, sanitization rules, and SHA-256 hashing status, runs an immediate initial scrape, and continues recording until `--duration` elapses or it receives `SIGINT` (`Ctrl+C`) / `SIGTERM`.

> **Note:** Output files (`infra.json`, `workflows.json`, `execution-time.json`) are created or **truncated** at startup. Point `--output-dir` to a dedicated directory per capture session to avoid overwriting previous traces.

### Basic Run (Default Kubeconfig, Run Until `Ctrl+C`)

Write captures under the repository's gitignored [`../my-scrapes/`](../my-scrapes/README.md) directory so production cluster data is not accidentally committed:

```bash
./cluster-scraper --output-dir ../my-scrapes/run-01
```

### Bounded Scrape with Custom Interval and Anonymized Names

Scrape every `30s` for `1h` using a specific kubeconfig and anonymize all workload/pod names with SHA-256:

```bash
./cluster-scraper \
  --kubeconfig ~/.kube/config \
  --interval 30s \
  --duration 1h \
  --hash-names \
  --output-dir ../my-scrapes/prod-capture
```

### Running Directly via `go run`

```bash
cd scraper
go run . -n 15s --duration 10m --output-dir /tmp/kueue-trace
```

### CLI Flags Reference

| Flag | Shorthand / Alias | Default | Description |
| :--- | :--- | :--- | :--- |
| `--kubeconfig` | — | `""` | Path to kubeconfig file. Falls back to `$KUBECONFIG`, `~/.kube/config`, and finally in-cluster config. |
| `--cluster-name` | — | `""` | Optional logical cluster name stamped onto scraped events (e.g., `management`, `worker-01`; omitted when unset and never read from cloud/host metadata). |
| `--interval` | `-n` | `60s` | Periodic infrastructure scrape interval. Accepts Go duration strings (e.g. `30s`, `2m`) or plain positive seconds (e.g. `60`). |
| `--duration` | — | `0` | Total run duration (e.g. `5m`, `2h`). When `0`, runs until interrupted (`SIGINT` / `SIGTERM`). |
| `--output-dir` | — | `.` | Directory where output JSON Lines files are written (created automatically if it does not exist). |
| `--session-subdir` | — | `false` | Create a unique UTC timestamped subdirectory (`scrape-YYYYMMDDTHHMMSSZ`, with `-1`, `-2`, ... fallback on same-second collisions) inside `--output-dir` for each run so Pod restarts or repeated runs on a persistent volume never truncate earlier traces. |
| `--check-ready-file` | — | `""` | Probe whether the readiness marker file written via `KUEUE_OPTIMIZER_READY_FILE` exists as a regular non-symlink JSON file reporting `ready: true`, then exit `0` (ready) or `1` (not ready) without connecting to Kubernetes. Intended for Kubernetes `readinessProbe` on shell-less (`distroless`) containers. |
| `--infra-file` | — | `infra.json` | Filename (relative to `--output-dir`) or absolute path for infrastructure and scheduled/running pod events. |
| `--workflows-file` | — | `workflows.json` | Filename (relative to `--output-dir`) or absolute path for sanitized workflow creation, update, and deletion events. |
| `--execution-time-file` | — | `execution-time.json` | Filename (relative to `--output-dir`) or absolute path for Kueue `Workload` admission and partial/full execution events. |
| `--hash-names` | `--sha256-names` | `false` | Replace names of `Workload`s, `Pod`s, `Job`s, `JobSet`s, `LeaderWorkerSet`s, `Deployment`s, `RayJob`s, and `RayCluster`s, and also enable hashing of sensitive, workload-referencing, and `--extra-hash-labels` label values across scraped objects and selectors using per-run HMAC-SHA256 digests. |
| `--full-anonymization` | — | `false` | Implies `--hash-names` and additionally anonymizes `ClusterQueue`, `Cohort`, `LocalQueue`, `ResourceFlavor`, `Node`, `Topology`, and non-system `Namespace` names (preserving `default`, `kube-system`, `kube-public`, `kube-node-lease`, `kueue-system`, `jobset-system`, and `infra-pods`), plus `kubernetes.io/hostname`, `cloud.google.com/gke-nodepool`, and `cloud.google.com/reservation-name` label values, along with all cross-references across `infra.json`, `workflows.json`, and `execution-time.json`. |
| `--dictionary-file` | — | `""` | Optional output path (resolved relative to the current working directory; must not reside inside `--output-dir` or trace output directories) where `<anonymized> <original>` mappings (one pair per line, file mode `0600`) are atomically initialized and incrementally appended for later local deanonymization (requires `--hash-names` or `--full-anonymization`). |
| `--pause-image` | — | `registry.k8s.io/pause:3.10` | Pause container image substituted into all sanitized workflow container specs. |
| `--kueue-namespace` | — | `kueue-system` | Namespace containing the Kueue controller `ConfigMap` (when non-empty, must be a valid DNS-1123 Kubernetes namespace name; `""` disables `Configuration` scraping). |
| `--kueue-configmap` | — | `kueue-manager-config` | Name of the Kueue controller `ConfigMap` holding `controller_manager_config.yaml` (`""` disables `Configuration` scraping). |
| `--extra-hash-labels` | — | `""` | Comma-separated additional list of label keys or `<domain>/*` patterns (matched case-insensitively; flag may also be repeated) to deterministically hash across scraped objects and selectors in addition to the built-in sensitive label list (requires `--hash-names`). |
| `--qps` | — | `200` | Kubernetes API client QPS rate limit. |
| `--burst` | — | `400` | Kubernetes API client burst limit. |

### Environment Variables Reference

| Variable | Required | Description |
| :--- | :--- | :--- |
| `KUEUE_OPTIMIZER_HASH_SALT` | Optional | Shared HMAC-SHA256 salt used when `--hash-names` is enabled so separate management and worker `cluster-scraper` processes produce identical `h-<32-hex>` / `r-<8-hex>` digests across clusters. Must contain at least **16 non-whitespace characters** (recommended: generate 256-bit random entropy such as `export KUEUE_OPTIMIZER_HASH_SALT="$(openssl rand -hex 32)"`). Never printed to stdout/stderr or written to trace files. Ignored with a warning when `--hash-names=false`. |
| `KUEUE_OPTIMIZER_READY_FILE` | Optional | File path outside `--output-dir` where `cluster-scraper` atomically writes a small JSON readiness marker (`t0`, `clusterName`, `ready: true`) after completing startup Phase A + Phase B initial sync, calling `fsync`, and opening initial watchers. Useful for deterministic orchestration without polling mid-sync. |
| `KUBECONFIG` | Optional | Standard kubeconfig path fallback when `--kubeconfig` is omitted. |

---

## Output Files

Each run produces three append-only **JSON Lines (NDJSON)** files (one compact JSON event per line):

| File | Recorded Resources & Events |
| :--- | :--- |
| `infra.json` | `"New"`, `"Update"`, and `"Deleted"` events for sanitized `Node`s (scheduling-relevant `.spec` + `.status`), `Namespace`s, `RuntimeClass`es, `PriorityClass`es, Kueue `Configuration`, `ClusterQueue`s, `Cohort`s, `LocalQueue`s, `ResourceFlavor`s, `Topology` objects, `WorkloadPriorityClass`es, `AdmissionCheck`s, `MultiKueueConfig`s, `MultiKueueCluster`s (worker cluster name only, without credentials/status), and scheduled/running `Pod` placements and resource requests. |
| `workflows.json` | Watch-driven `"New"`, `"Update"`, and `"Deleted"` events for `Job`, `JobSet`, `LeaderWorkerSet`, Kueue-managed `Deployment`, `RayJob`, `RayCluster`, and standalone Kueue-managed `Pod` specs, annotated with top-level `workloadState` (`"NotAdmitted"`, `"AdmissionInProgress"`, `"Admitted"`). |
| `execution-time.json` | Watch-driven `"Admitted"`, `"PartialExecution"` (interrupted execution slices across `Preempted`, `NodeFailure`, `PodsReadyTimeout`, `Evicted`, `Failed`, `Deleted`, and shutdown `ScrapeEnded`), and `"FullExecution"` (uninterrupted completion) timing records for Kueue `Workload` objects. |

### Inspecting Traces with `jq`

Count events by type in each log:

```bash
jq -r '.eventType' traces/run-01/infra.json | sort | uniq -c
jq -r '[.payload.objectKind, .eventType, .workloadState] | @tsv' traces/run-01/workflows.json | sort | uniq -c
jq -r '.eventType' traces/run-01/execution-time.json | sort | uniq -c
```

Filter full execution durations from `execution-time.json`:

```bash
jq -c 'select(.eventType == "FullExecution") | {workload: .payload.workloadName, queue: .payload.localQueueName, duration: .payload.executionDuration}' \
  traces/run-01/execution-time.json
```

See [`SCRAPER-SCHEMA.md`](SCRAPER-SCHEMA.md) for detailed field-by-field documentation and streaming reader examples in Go and Python.

---

## RBAC Permissions

When running `cluster-scraper` with a dedicated Kubernetes `ServiceAccount` (either via kubeconfig or in-cluster), bind it to a read-only `ClusterRole` with `get`, `list`, and `watch` access, plus a namespace-scoped `Role` in `kueue-system` for `ConfigMap/kueue-manager-config` so cluster-wide `ConfigMap` read access is never needed (ready-to-apply manifests live in [`deploy/base/rbac.yaml`](deploy/base/rbac.yaml); RBAC permissions are unchanged by namespace scoping because `cluster-scraper` lists and watches cluster-wide before filtering out-of-scope namespaces in memory):

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: kueue-cluster-scraper
rules:
  - apiGroups: [""]
    resources: ["nodes", "namespaces", "pods"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["node.k8s.io"]
    resources: ["runtimeclasses"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["scheduling.k8s.io"]
    resources: ["priorityclasses"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["apps"]
    resources: ["deployments", "replicasets"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["batch"]
    resources: ["jobs"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["kueue.x-k8s.io"]
    resources:
      - "admissionchecks"
      - "clusterqueues"
      - "cohorts"
      - "localqueues"
      - "multikueueclusters"
      - "multikueueconfigs"
      - "resourceflavors"
      - "topologies"
      - "workloadpriorityclasses"
      - "workloads"
    verbs: ["get", "list", "watch"]
# Note: `secrets` and `clusterprofiles` are intentionally NOT requested and never read.
  - apiGroups: ["jobset.x-k8s.io"]
    resources: ["jobsets"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["leaderworkerset.x-k8s.io"]
    resources: ["leaderworkersets"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["ray.io"]
    resources: ["rayjobs", "rayclusters"]
    verbs: ["get", "list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: kueue-cluster-scraper-config
  namespace: kueue-system
rules:
  - apiGroups: [""]
    resources: ["configmaps"]
    # If your cluster passes a custom --kueue-configmap name (or Kueue Deployment --config
    # mounts a non-default ConfigMap), add that ConfigMap name here — or pass
    # --kueue-namespace "" / --kueue-configmap "" to disable ConfigMap/Deployment reads.
    resourceNames: ["kueue-manager-config"]
    verbs: ["get"]
```
