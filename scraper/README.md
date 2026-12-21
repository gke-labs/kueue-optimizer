# Kubernetes & Kueue Cluster Scraper

`cluster-scraper` connects to a Kubernetes + [Kueue](https://kueue.sigs.k8s.io/) cluster and records infrastructure state, submitted workflows, and workload execution timings into streaming JSON Lines (NDJSON) event logs. All captured workflow specs are automatically sanitized of business-specific details (container images, commands, arguments, environment variables, volumes, secrets, and non-Kubernetes annotations) so traces can be safely shared and replayed in isolated testing environments such as `kueue-optimizer` chambers.

> **Note:** Throughout this documentation and codebase, **workflow** refers to any job-like Kubernetes object managed by Kueue (e.g., `Job`, `JobSet`, `LeaderWorkerSet`, `Deployment`, `RayJob`, `RayCluster`, or standalone Kueue-managed `Pod`). The name "workflow" is chosen deliberately to differentiate these user-submitted objects from Kueue's own `Workload` API resource (`kueue.x-k8s.io`).

For the complete output format, event envelope, `workloadState` state machine, and payload specifications, see [`SCRAPER-SCHEMA.md`](SCRAPER-SCHEMA.md).

---

## Features

- **Hybrid Periodic + Watch Recording**:
  - Snapshots sanitized `Node`s (scheduling-relevant spec & status), `Namespace`s, `RuntimeClass`es, `PriorityClass`es (`scheduling.k8s.io/v1`, skipping built-in `system-cluster-critical` and `system-node-critical`), Kueue controller `Configuration` (`ConfigMap/kueue-manager-config` plus `Deployment/kueue-controller-manager` `--feature-gates` CLI overrides, custom `--config` ConfigMap discovery in `--kueue-namespace`, and sanitized scheduling-only `multiKueue` policy), and Kueue `ClusterQueue`s, `Cohort`s, `LocalQueue`s, `ResourceFlavor`s, `Topology` objects, `WorkloadPriorityClass`es, `AdmissionCheck`s, `MultiKueueConfig`s, and `MultiKueueCluster`s (worker cluster name and sanitized metadata only) at `t0`, then periodically refreshes non-watched resources (`RuntimeClass`, `PriorityClass`, `Configuration`) while emitting events only when canonical object state changes (ignoring volatile `metadata.resourceVersion`, `metadata.generation`, `status.conditions[].lastHeartbeatTime`, `status.conditions[].lastTransitionTime`, `spec.taints[].timeAdded`, and taint/condition slice ordering).
  - Watches `Node`s, `Namespace`s, `Pod`s, Kueue-managed `Job`s, `JobSet`s, `LeaderWorkerSet`s, `Deployment`s, `RayJob`s, `RayCluster`s, Kueue `ClusterQueue`s/`Cohort`s/`LocalQueue`s/`ResourceFlavor`s/`Topology`/`WorkloadPriorityClass`es/`AdmissionCheck`s/`MultiKueueConfig`s/`MultiKueueCluster`s, and Kueue `Workload`s in real time (preserving `ResourceVersion`s across watch reconnects and reconciling deletions on `410 Gone` relists) to capture exact mid-run node/namespace/queue/quota/MultiKueue changes, workload creation, admission, scheduling, interruptions (`PartialExecution` across `Preempted`, `NodeFailure`, `PodsReadyTimeout`, `Evicted`, `Failed`, `Deleted`, `WorkloadSliceReplaced`, and shutdown `ScrapeEnded`), `unhealthyNodes` TAS hot-swaps, MultiKueue cluster assignments (`assignedClusterName`, `nominatedClusterNames`, `multiKueueOrigin`, `prebuiltWorkloadName`, `multiKueueOriginUID`), completion (`FullExecution`), and deletion timestamps.
  - Gracefully handles optional CRDs (`JobSet`, `LeaderWorkerSet`, `RayJob`, `RayCluster`, MultiKueue / Kueue APIs) if they are not installed on the target cluster, retrying periodically without failing.
- **Strict Data Sanitization & Zero Cluster Credential Access** (see [`SCRAPER-SCHEMA.md`](SCRAPER-SCHEMA.md) for the full field-by-field specification):
  - **MultiKueue Credentials & Connections Strictly Excluded**: `cluster-scraper` **never reads, lists, or watches Secrets, ClusterProfiles, tokens, or connection ConfigMaps**. `MultiKueueCluster` records strip `spec.clusterSource` (`kubeConfig.location`, `kubeConfig.locationType`, `clusterProfileRef`) and `.status`, preserving only the worker cluster name and sanitized metadata; `Configuration.multiKueue` keeps only scheduling/dispatcher/origin fields and strips `multiKueue.clusterProfile`; `AdmissionCheck` uses a fail-closed parameter allowlist (`kueue.x-k8s.io/MultiKueueConfig` and `kueue.x-k8s.io/ProvisioningRequestConfig` only) and strips `Secret`, `ConfigMap`, `ClusterProfile`, and any unknown or third-party parameter references.
  - **Nodes (`infra.json`)**: Retains only scheduling-relevant spec (`taints`, `unschedulable`) and status (`capacity`, `allocatable`, `conditions`, `phase`), stripping node network/system metadata (`nodeInfo`, `daemonEndpoints`, `addresses`), cached images, attached volumes, cloud/cluster-identifying node labels, and disallowed annotations.
  - **Queues, Cohorts, MultiKueue CRs, RuntimeClasses, PriorityClasses & Topology (`infra.json`)**: `Namespace`, `RuntimeClass`, `PriorityClass` (excluding built-in `system-cluster-critical` and `system-node-critical`), `ClusterQueue`, `Cohort`, `LocalQueue`, `ResourceFlavor`, `Topology` (stripping denied cloud/cluster levels from `spec.levels`), `WorkloadPriorityClass`, `AdmissionCheck`, `MultiKueueConfig`, and `MultiKueueCluster` records omit `.status` (and free-form `WorkloadPriorityClass.description`, `PriorityClass.description`, `Namespace.spec.finalizers`), `metadata.managedFields`, cloud/cluster-identifying labels (stripped consistently across all infrastructure and workflow objects/selectors and `PodSetAssignments`), and disallowed/sensitive annotations.
  - **Scheduled Pods (`infra.json`)**: For in-scope namespaces, stores **only** node placement, effective resource requests, scheduling time, first notice time, deletion time, and optional sanitized Kueue workload/owner linkage (`workloadName`, `ownerKind`, `ownerName`, `podSetName`, `isTAS`, `multiKueueOrigin`). For out-of-scope namespaces, emits one anonymous per-node aggregate `Pod` record (`unmanaged-pods-<node>` in `infra-pods` with `aggregatedPodCount`) holding summed resource requests so node occupancy stays accurate without exposing out-of-scope pod names or namespaces.
- **Kueue-Managed Namespace Scope & Out-of-Scope Pod Aggregation**:
  - Filters `Namespace`, `LocalQueue`, `Workload`, workflows, and individual `Pod` records to namespaces matching Kueue's `managedJobsNamespaceSelector` (when unset or unreadable, defaults to Kueue's built-in `kubernetes.io/metadata.name notin (kube-system, <kueue-namespace>)`; `{}` matches all namespaces). Scope is watched in real time and latched per live namespace once matched during a run (and unlatched if the namespace is deleted with no remaining tracked objects).
  - Scheduled running pods in out-of-scope namespaces are aggregated per node (`aggregatedPodCount` > 0 in `infra-pods`); note that replay holds initial node aggregates constant (Pod `Update` events are ignored during replay) and each aggregate occupies one pod slot.
  - **Workflow Specs (`workflows.json`)**:
    - Replaces container and Ray sidecar images with a pause image (`registry.k8s.io/pause:3.10` by default) and clears commands, arguments, `workingDir`, `ports`, `terminationMessagePath`, DRA `resourceClaims`, `readinessGates`, `evictionResponders`, non-Kueue `schedulingGates`, Kueue admission-injected template fields (`kueue.x-k8s.io/topology` gate and `kueue.x-k8s.io/{workload,cluster-queue-name,local-queue-name,podset}` template metadata, stripped before hashing so discarded values never enter `--dictionary-file`), and environment variables (`env` / `envFrom`).
    - Strips probes, lifecycle hooks, localhost `seccompProfile`/`appArmorProfile` paths, `seLinuxOptions`, `sysctls`, `windowsOptions`, volumes, secrets, credentials, pod/service/network identity fields, `onJobFailureMessagePatterns`, `RayCluster` `workerGroupSpecs[].scaleStrategy` (`workersToDelete` + `scaleGate`), `workerGroupSpecs[].labelRefs`, `historyServerOptions.collectorOptions.securityContext`, `headService.status`, and `loadBalancerClass`, `kueue-optimizer.gke.io/long-running-pod` and `kueue-optimizer.gke.io/infinite-duration` on non-`Deployment` workflows, `.status`, `metadata.finalizers`, and `metadata.managedFields`.
    - Retains only official Kubernetes/Kueue domain annotations (`kubernetes.io`, `k8s.io`, `x-k8s.io`, `kueue-optimizer.gke.io`, and their subdomains, excluding `cluster.x-k8s.io` and `multicluster.x-k8s.io`) that are not on the sensitive/chamber-internal annotation denylist (`last-applied-configuration`, `default-*container`, `created-by`, `change-cause`, `description`, `kueue.x-k8s.io/multikueue-origin-uid`, `kueue.x-k8s.io/podset-topology-spreading`, `kueue.x-k8s.io/admission-gated-by` — stripped to avoid leaking third-party gate domains and prevent `kueue-optimizer` chamber admission deadlocks — LWS `group-restart-counts`/`group-recreate-pending`, chamber hold/original-name annotations `kueue-optimizer.gke.io/{t0-completion-hold,hold-pod-completion,bootstrap-lag-compensation-sec,t0-released,t0-bootstrap-hold,testrunner,preempted-t0-resubmit,original-name,original-namespace,original-owner-name,original-owner-kind}` defined in [`contract.json`](contract.json), `scheduler.alpha.kubernetes.io/node-selector`, `provreq.kueue.x-k8s.io/*`, `seccomp`/`apparmor`, etc.). Note that while raw `kueue.x-k8s.io/multikueue-origin-uid` is stripped from `metadata.annotations`, its value is extracted into the top-level `multiKueueOriginUID` correlation field (and hashed under `--hash-names`).
- **Optional Name & Label Anonymization (`--hash-names`)**:
  - Disabled by default (names and label values remain unchanged; **always enable `--hash-names` before sharing traces externally**).
  - When enabled, uses a per-run 256-bit CSPRNG `HMAC-SHA256` key (or an explicit shared `KUEUE_OPTIMIZER_HASH_SALT`; see [Environment Variables Reference](#environment-variables-reference)) to deterministically hash:
    - **Resource names & references**: Workload, Pod, container (including `podFailurePolicy.rules[].onExitCodes.containerName`), `schedulingGroup.podGroupName`, `AdmissionCheck` `ProvisioningRequestConfig` parameter names, Job, JobSet, Deployment, LeaderWorkerSet, and Ray object names (`h-<32-hex>`), user-chosen `JobSet` `replicatedJobs[].name` / Ray `workerGroupSpecs[].groupName` / `PodSet` names (`r-<8-hex>`), along with `ownerReferences` (on both workflow and infrastructure objects) and name-holding labels/annotations (`kueue.x-k8s.io/podset-group-name`, `kueue.x-k8s.io/job-uid`, `leaderworkerset.sigs.k8s.io/{group-key,subgroup-key}`, `ray.io/{originated-from-cr-name,identifier,headless-worker-svc,worker-group-replica-name,cronjob-name}`, non-boolean `ray.io/serve`, `disaggregatedset.x-k8s.io/name`, `k8s-app`, etc.).
    - **Label, taint & toleration values (denylist default vs. allowlist & key hashing)**:
      - **Denylist mode (default under `--hash-names` / `--full-anonymization`)**: Values of built-in organizational/identity labels & matching taints/tolerations across infrastructure and workflows (e.g. `owner`, `team`, `customer`, `project`, `cost-center`, `tenant`), app/Helm labels (`k8s-app`, `app`, `app.kubernetes.io/{part-of,instance,component,managed-by}`, `helm.sh/chart`, `service`, `release`) on workflows, `Namespace`s (matching `namespaceSelector`s), and Kueue queue/cohort CRs (`ClusterQueue`, `Cohort`, `LocalQueue`), workflow-only ML/run labels (`model`, `experiment`, `workload`, `run`, `run-id`, etc. — keeping Node hardware labels like `gpu.nvidia.com/model` plain), workload/PodSet-referencing labels (including `alpha.jobset.sigs.k8s.io/namespaced-job` across `Node` labels, `nodeSelector`, and `nodeAffinity`, `kueue.x-k8s.io/multikueue-origin-uid`, and KubeRay workload-name labels), and any additional keys or `<domain>/*` patterns passed via `--extra-hash-labels` across metadata, selectors, taints, tolerations, and affinities (preserving `kubernetes.io/metadata.name` under plain `--hash-names`).
      - **Allowlist mode (`--hash-all-labels`, `--allow-plain-labels`, `--hash-label-keys`)**: Anonymizes the value of **every** label across every domain (including `kubernetes.io`, `k8s.io`, and `x-k8s.io` — no blanket domain exemption) except minimal built-in control labels (`kueue.x-k8s.io/{priority-class,managed,exclude,multikueue-origin,multikueue-worker-pod,pod-group-total-count,pod-group-fast-admission,pod-group-pod-index,max-exec-time-seconds}`, `kwok.x-k8s.io/node`, exact domain `kueue-optimizer.gke.io/*`, built-in `node.kubernetes.io/*` node-condition taints, and controller numeric/enum index labels) plus user-specified `--allow-plain-labels` entries. Allowlist patterns distinguish apex domains from subdomains explicitly: exact keys (`pool`, `topology.kubernetes.io/zone`), exact-domain wildcards (`hnc.x-k8s.io/*` does **not** match `<ns>.tree.hnc.x-k8s.io/depth`), or explicit subdomain wildcards (`*.tree.hnc.x-k8s.io/*`, `*.tree.hnc.x-k8s.io/depth`). Fails the scrape immediately if any `nodeAffinity` `Gt` or `Lt` comparison references a non-allowlisted key. Adding `--hash-label-keys` additionally anonymizes every non-allowlisted label key to a domain-separated `k-<32-hex>` identifier (recorded in `--dictionary-file`) identically across labels, `nodeSelector`, `nodeAffinity`, label selectors, taints/tolerations, `ResourceFlavor.spec.nodeLabels`, `Topology.spec.levels`, `TopologyAssignment.levels`, `topologyKey`, `matchLabelKeys`/`mismatchLabelKeys`, and label-key annotations (`kueue.x-k8s.io/podset-{required,preferred,slice-required}-topology`, `kueue.x-k8s.io/podset-slice-required-topology-constraints` JSON `topology` fields, `kueue.x-k8s.io/pod-group-pod-index-label`, and JobSet/LeaderWorkerSet `exclusive-topology` / `subgroup-exclusive-topology` annotations), while keeping required system keys (`kubernetes.io/hostname`, `kubernetes.io/metadata.name`, queue/controller workload/PodSet keys) plain so Kueue TAS and Kubernetes apiserver validation succeed.
    - **Free-form messages & UIDs**: Redacts free-form `ExecutionTimePayload.message` and `Node.status.conditions[].message` strings completely (preserving structured `reason` / `interruptionReason`), and clears `metadata.uid` / `ownerReferences[].uid`. Even when `--hash-names` is disabled, embedded URLs, IPv4/IPv6 addresses, and bearer/key/secret tokens in condition messages are scrubbed to `[REDACTED]`.
  - **Intentionally plaintext infrastructure & topology identifiers under `--hash-names=true`**: Infrastructure object names (`Node.metadata.name`, `Namespace`, `RuntimeClass`, `PriorityClass`, `ClusterQueue`, `Cohort`, `LocalQueue`, `ResourceFlavor`, `Topology`, `WorkloadPriorityClass`, `AdmissionCheck`, `MultiKueueConfig`, `MultiKueueCluster.metadata.name`) as well as `cloud.google.com/gke-nodepool` and `topology.kubernetes.io/{region,zone}` remain in plain text under plain `--hash-names=true` so cluster topology, nodepool layout, queue hierarchy, and worker cluster names stay inspectable.
- **Full Infrastructure & Queue Anonymization (`--full-anonymization`)**:
  - Implies `--hash-names` and additionally replaces **`ClusterQueue`**, **`Cohort`**, **`LocalQueue`**, **`ResourceFlavor`**, **`Node`**, **`Topology`**, and **non-system `Namespace`** names — plus `kubernetes.io/hostname`, `cloud.google.com/gke-nodepool`, `cloud.google.com/gke-np-default-subnet`, and `cloud.google.com/reservation-name` label/taint/toleration/selector values — with the same deterministic `h-<32-hex>` HMAC-SHA256 digests while keeping Kubernetes/chamber system namespaces (`default`, `kube-system`, `kube-public`, `kube-node-lease`, `kueue-system`, `jobset-system`, `infra-pods`), `WorkloadPriorityClass`, `RuntimeClass`, `PriorityClass`, `AdmissionCheck`, `MultiKueueConfig`, and `MultiKueueCluster` names (as well as `topology.kubernetes.io/{region,zone}`) intact.
  - Consistently rewrites every cross-reference (`LocalQueue.metadata.namespace`, `LocalQueue.spec.clusterQueue`, `ClusterQueue.spec.{cohortName,resourceGroups[].flavors[].name,admissionChecksStrategy.admissionChecks[].onFlavors[],namespaceSelector}`, `Cohort.spec.{parentName,resourceGroups[].flavors[].name}`, `ResourceFlavor.spec.{topologyName,nodeLabels,nodeTaints,tolerations}`, `WorkflowPayload.{namespace,localQueueName}`, `Pod`/`PodTemplate` `spec.nodeName`, Pod `nodeSelector`/`nodeAffinity` (`matchExpressions` and `matchFields` on `metadata.name`), `ExecutionTimePayload.{namespace,localQueueName,clusterQueueName,podSetAssignments[].flavors,podSetAssignments[].topologyAssignment,unhealthyNodes}`, `ScrapedPodPayload.{namespace,placement}`, `PodAffinityTerm.namespaces`, `kubernetes.io/metadata.name`, `kustomize.toolkit.fluxcd.io/namespace`, `name` / `app.kubernetes.io/name` on `Namespace`s and `namespaceSelector`s, `kueue.x-k8s.io/workload-allowed-resource-flavors` CSV values, `kueue.x-k8s.io/{queue-name,local-queue-name,cluster-queue-name}` across labels/annotations/selectors/taints/tolerations/`nodeAffinity`/`TopologyAssignment`, and any unmapped label, selector, annotation, taint, toleration, or affinity value matching a registered protected infrastructure/namespace name such as `dedicated: <ns>`, while keeping TAS/JobSet/LWS label-key annotations, hardware/role labels, and numeric markers plain) so anonymized captures replay identically inside `kueue-optimizer` chambers without plaintext leakage.
- **Strict Default-Deny Anonymization & Post-Scrape Leak Report (`--strict-anonymization`)**:
  - Designed for external trace sharing: implies `--full-anonymization` and `--hash-all-labels`, hashes **all** non-allowlisted label values (explicitly including `cloud.google.com/gke-np-default-subnet` and `Cohort` names), hashes custom label/taint/toleration/topology keys outside `kubernetes.io/` and `kueue.x-k8s.io/` to `k-<32-hex>` (while keeping standard `kubernetes.io/*` and `kueue.x-k8s.io/*` keys readable unless `--hash-label-keys` is also passed), hashes `WorkloadPriorityClass`, non-system `PriorityClass`, and `RuntimeClass` names (and `RuntimeClass.handler`) across `infra.json`, `workflows.json`, and `execution-time.json`, and automatically emits a **Post-Scrape Anonymization Leak Report** listing every remaining unhashed string outside standard Kubernetes/Kueue prefixes (printed to stdout and optionally saved via `--leak-report-file`).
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

---

## Anonymization Scenarios & Profiles

`cluster-scraper` supports six progressive anonymization levels so you can match the trace's privacy boundary to where it will be stored or shared — while keeping every name mapping 1-to-1, so the anonymized trace replays the same objects inside `kueue-optimizer` chambers at every level.

> **Always stripped at every level (including Level 0):** Container images, commands, args, `env`/`envFrom`, volumes, secrets, probes, lifecycle hooks, pod/service network endpoints, non-Kubernetes annotations, cloud/cluster-identifying node labels (`cloud.google.com/gke-cluster-name`, `cloud.google.com/project`, `project.cloud.google.com/id`, `iam.gke.io/node-service-account`, `topology.gke.io/cluster`, EKS/AKS cluster/subscription labels), MultiKueue credentials (`spec.clusterSource`, `clusterProfile`, Secrets), `.status` subresources, and URLs/IPs/tokens embedded in condition messages.

### Quick Comparison Matrix

| Level | Profile | Required Flags | Workload / Pod / Container Names | Queues, Cohorts, Flavors, Nodes, Topologies, Classes & Tenant Namespaces | Label / Taint / Selector Values | Label / Taint / Topology Keys | Typical Use Case |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **0** | **Sanitization Only** *(None)* | *(none)* | Plain | Plain | Plain *(cloud/cluster labels still stripped)* | Plain | Local debugging, synthetic clusters, or non-sensitive lab traces |
| **1** | **Standard Workload Anonymization** *(Light)* | `--hash-names` *(optional: `--extra-hash-labels`)* | Hashed (`h-` / `r-`) | Plain | Built-in sensitive + workload + `--extra-hash-labels` hashed *(denylist)* | Plain | Internal sharing where queue/nodepool/hardware topology should stay readable |
| **2** | **Full Infrastructure & Queue Anonymization** *(Broad)* | `--full-anonymization` *(optional: `--extra-hash-labels`)* | Hashed (`h-` / `r-`) | Hashed (`h-`) *(system namespaces & classes kept plain)* | Level 1 + `hostname`, `gke-nodepool`, `gke-np-default-subnet`, `reservation-name`, & protected-name matches *(denylist)* | Plain | External sharing when tenant/queue/node/topology names are confidential, but standard K8s/hardware labels can stay readable |
| **3** | **Strict Allowlist Label-Value Anonymization** *(Strict Allowlist)* | `--full-anonymization --hash-all-labels` *(optional: `--allow-plain-labels`)* | Hashed (`h-` / `r-`) | Hashed (`h-`) *(system namespaces & classes kept plain)* | **All** values across **all** domains (`kubernetes.io`, `k8s.io`, `x-k8s.io`, custom) hashed unless allowlisted *(allowlist)* | Plain | External sharing where no unapproved label value may leak, while keys remain readable for analysis |
| **4** | **Default-Deny External Sharing** *(Strict + Leak Report)* | `--strict-anonymization` *(optional: `--allow-plain-labels`, `--leak-report-file`)* | Hashed (`h-` / `r-`) | Hashed (`h-`), **plus `WorkloadPriorityClass`, non-system `PriorityClass`, and `RuntimeClass`** | **All** non-allowlisted values hashed (`h-`), including `gke-np-default-subnet` and `Cohort` | **Custom keys outside `kubernetes.io/` & `kueue.x-k8s.io/`** hashed (`k-`) + **post-scrape leak report** | Recommended default for sharing production traces externally with automated post-scrape verification |
| **5** | **Maximum Anonymization — All Keys & Values** *(Maximum)* | `--strict-anonymization --hash-label-keys` *(or `--full-anonymization --hash-label-keys`)* | Hashed (`h-` / `r-`) | Hashed (`h-`) *(plus classes when combined with `--strict-anonymization`)* | **All** non-allowlisted values hashed (`h-`) | **All** non-allowlisted keys hashed (`k-`) everywhere *(including `kubernetes.io/*`)* | Highest-confidentiality production captures where even standard non-structural keys must be opaque |

> **Optional add-ons for Levels 1–5:**
> - **Local deanonymization lookup table**: Add `--dictionary-file /path/outside-output-dir/dict.txt` (written with mode `0600`; rejected if inside `--output-dir`) to map `h-`, `k-`, and `r-` digests back to original names/keys locally.
> - **Post-scrape leak audit**: Automatically printed to stdout under `--strict-anonymization`, or enabled on any level via `--leak-report-file /path/to/leak-report.txt`.
> - **Multi-cluster (MultiKueue) correlation**: Export a shared random 256-bit `KUEUE_OPTIMIZER_HASH_SALT` (`export KUEUE_OPTIMIZER_HASH_SALT="$(openssl rand -hex 32)"`) on management and every worker scraper so identical objects/labels produce matching digests across clusters.
> - **Chamber replay scraping (`kueue-optimizer testrunner`)**: Mirror any level with `--scrape-hash-names`, `--scrape-full-anonymization`, `--scrape-strict-anonymization`, `--scrape-leak-report-file`, `--scrape-hash-all-labels`, `--scrape-allow-plain-labels`, `--scrape-hash-label-keys`, and `--scrape-dictionary-file`.

### Level 0: Sanitization Only (No Name or Label Hashing)

Strips application payloads, secrets, credentials, cloud/cluster IDs, and disallowed annotations while keeping all Kubernetes/Kueue object names and remaining labels readable. Suitable only for synthetic benchmarks or strictly private local debugging.

```bash
./cluster-scraper \
  --interval 30s \
  --duration 1h \
  --output-dir ../my-scrapes/level0-local
```

### Level 1: Standard Workload Anonymization (`--hash-names`)

Hides who submitted what (Jobs, JobSets, Deployments, LeaderWorkerSets, Ray workloads, Pods, containers, PodSet names, UIDs, free-form condition messages, and organizational/ML labels like `owner`, `team`, `project`, `model`, `experiment`), while keeping `Namespace`, `ClusterQueue`, `Cohort`, `LocalQueue`, `ResourceFlavor`, `Node`, `Topology`, and hardware/region/zone labels readable.

```bash
./cluster-scraper \
  --interval 30s \
  --duration 1h \
  --hash-names \
  --extra-hash-labels "corp.example.com/*,billing-code" \
  --dictionary-file ../my-experiments/level1-dict.txt \
  --output-dir ../my-scrapes/level1-workloads
```

### Level 2: Full Infrastructure & Queue Anonymization (`--full-anonymization`)

Adds full anonymization of cluster tenancy and queue topology — hashing `ClusterQueue`, `Cohort`, `LocalQueue`, `ResourceFlavor`, `Node`, `Topology`, and non-system `Namespace` names, plus `kubernetes.io/hostname`, `cloud.google.com/gke-nodepool`, `cloud.google.com/reservation-name`, and any unmapped label/annotation/taint/selector value repeating a protected infrastructure/namespace name. Label keys and non-denylist hardware/region/zone label values remain plain.

```bash
./cluster-scraper \
  --interval 30s \
  --duration 1h \
  --full-anonymization \
  --extra-hash-labels "corp.example.com/*" \
  --dictionary-file ../my-experiments/level2-dict.txt \
  --output-dir ../my-scrapes/level2-full-infra
```

### Level 3: Strict Allowlist Label-Value Anonymization (`--full-anonymization --hash-all-labels`)

Switches label handling from a denylist to a **fail-closed allowlist**: the value of **every** label across **every** domain (including `kubernetes.io`, `k8s.io`, and `x-k8s.io`) is hashed unless it is a minimal built-in Kueue/KWOK/controller control label or explicitly listed in `--allow-plain-labels`. Label keys stay plain so operators can still inspect which label families exist without seeing any values. *(Note: `--hash-all-labels` can also be combined with `--hash-names` instead of `--full-anonymization` if you want allowlist label values while keeping infrastructure/queue names plain.)*

```bash
./cluster-scraper \
  --interval 30s \
  --duration 1h \
  --full-anonymization \
  --hash-all-labels \
  --allow-plain-labels "topology.kubernetes.io/zone,hnc.x-k8s.io/*,hw.example.com/gpu-gen" \
  --dictionary-file ../my-experiments/level3-dict.txt \
  --output-dir ../my-scrapes/level3-strict-allowlist
```

### Level 4: Default-Deny External Sharing (`--strict-anonymization`)

Recommended single-flag default-deny profile for external trace sharing. Implies `--full-anonymization` and `--hash-all-labels`, and additionally:
- Hashes **all** non-allowlisted label/taint/toleration/selector values (specifically including `cloud.google.com/gke-np-default-subnet` and `Cohort` names).
- Hashes **all custom label, taint, toleration, selector, `Topology`, and `TopologyAssignment` keys outside `kubernetes.io/` and `kueue.x-k8s.io/`** to `k-<32-hex>`, while keeping standard `kubernetes.io/*` and `kueue.x-k8s.io/*` keys readable (combine with `--hash-label-keys` for Level 5 to hash non-structural `kubernetes.io/*` keys as well).
- Hashes **`WorkloadPriorityClass`**, non-system **`PriorityClass`**, and **`RuntimeClass`** names (including `RuntimeClass.handler`) consistently across `infra.json`, `workflows.json` (`kueue.x-k8s.io/priority-class`, `spec.priorityClassName`, `spec.runtimeClassName`), and `execution-time.json` (`priorityClassName`), while preserving built-in `system-cluster-critical` and `system-node-critical`.
- Emits a **Post-Scrape Anonymization Leak Report** upon clean exit listing every remaining unhashed string outside standard Kubernetes/Kueue prefixes (counts and sample JSON paths) so operators can audit the trace before sharing.

```bash
./cluster-scraper \
  --interval 60s \
  --duration 1h \
  --strict-anonymization \
  --leak-report-file ../my-experiments/level4-leak-report.txt \
  --dictionary-file ../my-experiments/level4-dict.txt \
  --output-dir ../my-scrapes/level4-strict
```

### Level 5: Maximum Anonymization — All Keys & Values (`--strict-anonymization --hash-label-keys`)

Near-complete opacity while staying 100% replayable. `--hash-label-keys` implies `--hash-all-labels` and uses the exact same allowlist to hash **both** the key (`k-<32-hex>`) and value (`h-<32-hex>`) of every non-allowlisted label everywhere it is referenced — including `Node` labels/taints, `Namespace` labels, `ClusterQueue.spec.namespaceSelector`, `ResourceFlavor` `nodeLabels`/`nodeTaints`/`tolerations`, `RuntimeClass`, `Topology.spec.levels`, `TopologyAssignment.levels`, `nodeSelector`, `nodeAffinity`, `PodAffinity`/`PodAntiAffinity` (`topologyKey`, `matchLabelKeys`, `mismatchLabelKeys`), `TopologySpreadConstraint`, and label-key annotations (Kueue TAS `podset-*-topology`, `podset-slice-required-topology-constraints` JSON, `pod-group-pod-index-label`, and JobSet/LeaderWorkerSet `exclusive-topology`). Combining with `--strict-anonymization` also hashes `WorkloadPriorityClass`/`PriorityClass`/`RuntimeClass` names and emits the post-scrape leak report.

```bash
./cluster-scraper \
  --interval 30s \
  --duration 1h \
  --strict-anonymization \
  --hash-label-keys \
  --allow-plain-labels "hw.example.com/gpu-gen,hw.example.com/rack-power-kw" \
  --dictionary-file ../my-experiments/level5-dict.txt \
  --output-dir ../my-scrapes/level5-max-keys-and-values
```

**What remains plaintext even at Level 5 (irreducible scheduling/API minimum):**
- Structural Kubernetes/Kueue label **keys** required by apiserver/TAS/controller validation (their **values** are still hashed): `kubernetes.io/hostname`, `kubernetes.io/metadata.name`, `kueue.x-k8s.io/{queue-name,local-queue-name,cluster-queue-name}`, and controller-owned workload/PodSet keys (`job-name`, `jobset.sigs.k8s.io/replicatedjob-name`, etc.).
- Minimal built-in control flags & numeric/enum controller labels (`kueue.x-k8s.io/{managed,exclude,multikueue-origin,multikueue-worker-pod,pod-group-total-count,pod-group-fast-admission,pod-group-pod-index,max-exec-time-seconds}`, `kwok.x-k8s.io/node`, exact domain `kueue-optimizer.gke.io/*`, built-in `node.kubernetes.io/*` node-condition taints, and controller index labels such as `batch.kubernetes.io/job-completion-index`; `kueue.x-k8s.io/priority-class` value is hashed under `--strict-anonymization`).
- Built-in system namespaces (`default`, `kube-system`, `kube-public`, `kube-node-lease`, `kueue-system`, `jobset-system`, `infra-pods`), built-in system PriorityClasses (`system-cluster-critical`, `system-node-critical`), MultiKueue/AdmissionCheck names (`AdmissionCheck`, `MultiKueueConfig`, `MultiKueueCluster`), numeric resource quantities/timestamps, and any patterns you explicitly pass via `--allow-plain-labels` (all non-standard strings remain visible in the post-scrape leak report for explicit review).

### Operational Notes & Allowlist Rules (Levels 3–4)

- **Denylist vs. allowlist are mutually exclusive:** `--extra-hash-labels` (Levels 1–2) cannot be combined with `--hash-all-labels`, `--allow-plain-labels`, or `--hash-label-keys` (Levels 3–4).
- **Explicit apex vs. subdomain matching in `--allow-plain-labels`:**
  - Exact key: `pool` or `topology.kubernetes.io/zone` (matches only that key).
  - Exact-domain wildcard: `hnc.x-k8s.io/*` matches `hnc.x-k8s.io/included-namespace`, and **never** matches subdomains such as `<namespace>.tree.hnc.x-k8s.io/depth`.
  - Explicit subdomain wildcard: `*.public.example.com/*` or `*.tree.hnc.x-k8s.io/depth` matches subdomains **only**, and never matches the apex domain (`public.example.com/*`).
- **Numeric `nodeAffinity` (`Gt` / `Lt`) fail-fast protection:** In allowlist mode (Levels 3–4), if any workload compares a non-allowlisted label key with `Gt` or `Lt` in `nodeAffinity`, `cluster-scraper` terminates immediately with an error naming the key rather than hashing integers into strings. Add that key to `--allow-plain-labels` and re-run.
- **In-cluster captures:** For long-running in-cluster captures at Levels 2–4, start from [`deploy/overlays/full-anonymization/`](deploy/README.md#full-anonymization--multikueue-shared-salt) (which keeps `--dictionary-file` on a separate PVC from traces) and append `--hash-all-labels`, `--hash-label-keys`, and `--allow-plain-labels=...` to your local overlay patch.

### CLI Flags Reference

| Flag | Shorthand / Alias | Default | Description |
| :--- | :--- | :--- | :--- |
| `--kubeconfig` | — | `""` | Path to kubeconfig file. Falls back to `$KUBECONFIG`, `~/.kube/config`, and finally in-cluster config. |
| `--cluster-name` | — | `""` | Optional logical cluster name stamped onto scraped events (e.g., `management`, `worker-01`; omitted when unset and never read from cloud/host metadata). |
| `--interval` | `-n` | `60s` | Periodic infrastructure scrape interval. Accepts Go duration strings (e.g. `30s`, `2m`) or plain positive seconds (e.g. `60`). |
| `--duration` | — | `0` | Total run duration (e.g. `5m`, `2h`). When `0`, runs until interrupted (`SIGINT` / `SIGTERM`). |
| `--output-dir` | — | `.` | Directory where output JSON Lines files are written (created automatically if it does not exist). |
| `--session-subdir` | — | `false` | Create a unique UTC timestamped subdirectory (`scrape-YYYYMMDDTHHMMSSZ`, with `-1`, `-2`, ... fallback on same-second collisions) inside `--output-dir` — and suffix `--dictionary-file` with the same session name (e.g., `dictionary-scrape-YYYYMMDDTHHMMSSZ.txt`) — for each run so Pod restarts or repeated runs on persistent volumes never truncate earlier traces or dictionaries. |
| `--check-ready-file` | — | `""` | Probe whether the readiness marker file written via `KUEUE_OPTIMIZER_READY_FILE` exists as a regular non-symlink JSON file reporting `ready: true`, then exit `0` (ready) or `1` (not ready) without connecting to Kubernetes. Intended for Kubernetes `readinessProbe` on shell-less (`distroless`) containers. |
| `--infra-file` | — | `infra.json` | Filename (relative to `--output-dir`) or absolute path for infrastructure and scheduled/running pod events. |
| `--workflows-file` | — | `workflows.json` | Filename (relative to `--output-dir`) or absolute path for sanitized workflow creation, update, and deletion events. |
| `--execution-time-file` | — | `execution-time.json` | Filename (relative to `--output-dir`) or absolute path for Kueue `Workload` admission and partial/full execution events. |
| `--hash-names` | `--sha256-names` | `false` | Replace names of `Workload`s, `Pod`s, `Job`s, `JobSet`s, `LeaderWorkerSet`s, `Deployment`s, `RayJob`s, and `RayCluster`s, and also enable hashing of sensitive, workload-referencing, and `--extra-hash-labels` label values across scraped objects and selectors using per-run HMAC-SHA256 digests. |
| `--full-anonymization` | — | `false` | Implies `--hash-names` and additionally anonymizes `ClusterQueue`, `Cohort`, `LocalQueue`, `ResourceFlavor`, `Node`, `Topology`, and non-system `Namespace` names (preserving `default`, `kube-system`, `kube-public`, `kube-node-lease`, `kueue-system`, `jobset-system`, and `infra-pods`), plus `kubernetes.io/hostname`, `cloud.google.com/gke-nodepool`, `cloud.google.com/gke-np-default-subnet`, and `cloud.google.com/reservation-name` label values, along with all cross-references across `infra.json`, `workflows.json`, and `execution-time.json`. |
| `--strict-anonymization` | — | `false` | Default-deny anonymization mode for external trace sharing: implies `--full-anonymization` and `--hash-all-labels`, hashes all non-allowlisted label values (including `cloud.google.com/gke-np-default-subnet` and `Cohort` names), hashes custom label/taint/toleration/topology keys outside `kubernetes.io/` and `kueue.x-k8s.io/`, hashes `WorkloadPriorityClass`, non-system `PriorityClass`, and `RuntimeClass` names (and `RuntimeClass.handler`), and automatically emits a post-scrape leak report listing every remaining unhashed string outside standard Kubernetes/Kueue prefixes (incompatible with `--extra-hash-labels`). |
| `--leak-report-file` | — | `""` | Optional output path writing the post-scrape anonymization leak report (file mode `0600`; automatically generated and printed to stdout whenever `--strict-anonymization` is enabled, or generated on demand when `--leak-report-file` is set). |
| `--hash-all-labels` | — | `false` | Switches label anonymization from denylist to allowlist mode: anonymizes values of every label across all domains (including `kubernetes.io`, `k8s.io`, `x-k8s.io`) except minimal built-in control labels and `--allow-plain-labels`; fails the scrape if `nodeAffinity` `Gt`/`Lt` references a non-allowlisted key (requires `--hash-names` or `--full-anonymization`; incompatible with `--extra-hash-labels`). |
| `--allow-plain-labels` | — | `""` | Comma-separated allowlist of label keys or explicit patterns to keep plain in allowlist mode (implies `--hash-all-labels`; may be repeated; incompatible with `--extra-hash-labels`). Entries must be exact keys (`pool`, `topology.kubernetes.io/zone`), exact-domain wildcards (`<domain>/*`, **no** subdomains), or explicit subdomain wildcards (`*.<domain>/*`, `*.<domain>/<name>`). |
| `--hash-label-keys` | — | `false` | Implies `--hash-all-labels` and anonymizes both label keys (`k-<32-hex>`) and values (`h-<32-hex>`) for every non-allowlisted label consistently across labels, selectors, affinities, taints, tolerations, `ResourceFlavor`s, `Topology` levels, `TopologyAssignment`s, `topologyKey`, `matchLabelKeys`/`mismatchLabelKeys`, and label-key annotations (requires `--hash-names` or `--full-anonymization`; incompatible with `--extra-hash-labels`). |
| `--dictionary-file` | — | `""` | Optional output path (resolved relative to the current working directory; must not reside inside `--output-dir` or trace output directories) where `<anonymized> <original>` mappings (one pair per line, file mode `0600`) are atomically initialized and incrementally appended for later local deanonymization (requires `--hash-names` or `--full-anonymization`). |
| `--pause-image` | — | `registry.k8s.io/pause:3.10` | Pause container image substituted into all sanitized workflow container specs. |
| `--kueue-namespace` | — | `kueue-system` | Namespace containing the Kueue controller `ConfigMap` (when non-empty, must be a valid DNS-1123 Kubernetes namespace name; `""` disables `Configuration` scraping). |
| `--kueue-configmap` | — | `kueue-manager-config` | Name of the Kueue controller `ConfigMap` holding `controller_manager_config.yaml` (`""` disables `Configuration` scraping). |
| `--extra-hash-labels` | — | `""` | Comma-separated additional list of label keys or `<domain>/*` patterns (matched case-insensitively; flag may also be repeated) to deterministically hash in denylist mode across scraped objects and selectors in addition to the built-in sensitive label list (requires `--hash-names` or `--full-anonymization`; incompatible with `--hash-all-labels` / `--allow-plain-labels` / `--hash-label-keys`). |
| `--qps` | — | `200` | Kubernetes API client QPS rate limit (must be finite and `> 0`). |
| `--burst` | — | `400` | Kubernetes API client burst limit (must be `> 0`). |

### Environment Variables Reference

| Variable | Required | Description |
| :--- | :--- | :--- |
| `KUEUE_OPTIMIZER_HASH_SALT` | Optional | Shared HMAC-SHA256 salt used when `--hash-names` is enabled so separate management and worker `cluster-scraper` processes produce identical `h-<32-hex>` / `r-<8-hex>` digests across clusters. Must contain at least **16 non-whitespace characters** (recommended: generate 256-bit random entropy such as `export KUEUE_OPTIMIZER_HASH_SALT="$(openssl rand -hex 32)"`). Never printed to stdout/stderr or written to trace files. Ignored with a warning when `--hash-names=false`. |
| `KUEUE_OPTIMIZER_READY_FILE` | Optional | File path (recommended outside `--output-dir`) where `cluster-scraper` atomically writes a small JSON readiness marker (`t0`, `clusterName`, `ready: true`) after completing startup Phase A + Phase B initial sync, calling `fsync`, and opening initial watchers. Useful for deterministic orchestration without polling mid-sync. |
| `KUBECONFIG` | Optional | Standard kubeconfig path fallback when `--kubeconfig` is omitted. |

---

## Kubernetes API Server Impact & Production Tuning

`cluster-scraper` is strictly **read-only** and designed to minimize load on production Kubernetes API servers:

1. **One-Time Startup List + Long-Lived Watches (Zero Periodic Full Lists)**:
   - At startup (Phase A), `cluster-scraper` lists `Pod`s, `Node`s, `Namespace`s, Kueue `Workload`s, all workflow kinds (`Job`, `JobSet`, `Deployment`, `ReplicaSet`, `LeaderWorkerSet`, `RayJob`, `RayCluster`), and all Kueue infrastructure CRs (`ClusterQueue`, `Cohort`, `LocalQueue`, `ResourceFlavor`, `Topology`, `WorkloadPriorityClass`, `AdmissionCheck`, `MultiKueueConfig`, `MultiKueueCluster`) **only once** to capture the initial `t0` snapshot and `ResourceVersion`.
   - After Phase A, all of those resources are tracked exclusively via streaming Kubernetes **`WATCH`** connections resuming from their captured `ResourceVersion` (re-listing only if an individual watch stream hits `410 Gone` after a network partition or apiserver restart).
   - Missing optional CRDs (`JobSet`, `LeaderWorkerSet`, `RayJob`, `RayCluster`) or RBAC-forbidden kinds (`403`/`404`) enter a `5m` backoff so they do not spam the API server.
2. **What `--interval` Actually Polls (4 Lightweight Metadata Kinds Only)**:
   - Every `--interval` tick (`scrapePeriodicOnly`, default `60s`), `cluster-scraper` **only** polls up to **4 lightweight metadata resources** that do not maintain watch streams:
     1. **Kueue `Configuration`**: `GET ConfigMap/kueue-manager-config` + `GET Deployment/kueue-controller-manager` in `--kueue-namespace` (skipped entirely when `--kueue-namespace ""` or `--kueue-configmap ""`).
     2. **`Namespace`**: Only when the `Namespace` watch stream is inactive or Kueue's `managedJobsNamespaceSelector` changed.
     3. **`RuntimeClass`** (`node.k8s.io/v1`): Typically 0–10 tiny cluster-scoped objects.
     4. **`PriorityClass`** (`scheduling.k8s.io/v1`): Typically 5–30 tiny cluster-scoped objects.
   - Each tick also flushes in-memory out-of-scope per-node aggregates, prunes expired deletion tombstones, and calls `fsync` on the NDJSON logs — **no `Pod`, `Node`, `Workload`, `LocalQueue`, or `ClusterQueue` list calls occur on `--interval` ticks**.
3. **Recommended `--qps` / `--burst` / `--interval` Settings for Production Clusters**:
   - The CLI defaults (`--qps 200 --burst 400 --interval 60s`) are tuned for isolated `kueue-optimizer` chambers and small staging clusters.
   - On **large shared production clusters** (hundreds of namespaces, thousands of LocalQueues/Pods), pass conservative client-side rate limits so the one-time startup Phase A list burst stays well below API Priority & Fairness (`APF`) concurrency limits:
     - **Standard production cluster (up to ~1,000 nodes / ~10k pods)**: `--qps 25 --burst 50 --interval 60s`
     - **Very large / APF-sensitive production cluster (1,000+ nodes, 500+ namespaces, 3,000+ LocalQueues)**: `--qps 10 --burst 20 --interval 120s`
     - If Kueue `Configuration` is static during your capture window, you can also keep `--interval 300s` (watch-tracked resources still record sub-second real-time timestamps regardless of `--interval`).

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
