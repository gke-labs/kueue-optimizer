# kueue-optimizer Scenario Test Runner (`kueue-optimizer testrunner`) — Complete Operator & Output Interpretation Guide

This document provides comprehensive reference documentation for [`kueue-optimizer testrunner`](cmd/kueue-optimizer/cmd_testrunner.go) (`pkg/runner/`) and its end-of-run metrics & cluster saturation analyzer [`kueue-optimizer metrics`](cmd/kueue-optimizer/cmd_metrics.go) (`pkg/metrics/`), with special focus on:

1. How `kueue-optimizer testrunner` loads, compresses, replays, and monitors scraped or synthetic scenarios inside an isolated `kueue-optimizer` chamber.
2. Every banner, status line, and summary block printed **before**, **during**, and **at the end** of a test run.
3. Exact mathematical definitions of every reported metric and aggregation (Sections `1`–`4` and `5.1`–`5.4`).
4. **Healthy cluster target values vs. red-flag warning signs** for every section, plus a structured root-cause diagnostic playbook.

---

## Table of Contents

1. [End-to-End Execution Pipeline](#1-end-to-end-execution-pipeline)
2. [CLI Flags & Common Usage Recipes](#2-cli-flags--common-usage-recipes)
3. [Pre-Run Output: Scenario & Infrastructure Description (`[1]`–`[5]`)](#3-pre-run-output-scenario--infrastructure-description-15)
4. [Live Replay Output: Periodic Cluster & Queue Ticker](#4-live-replay-output-periodic-cluster--queue-ticker)
5. [End-of-Test Output: Complete Section-by-Section Guide](#5-end-of-test-output-complete-section-by-section-guide)
   - [Block A: `KUEUE-OPTIMIZER TESTRUNNER — EXECUTION SUMMARY`](#block-a-kueue-optimizer-testrunner--execution-summary)
   - [Block B: `KUEUE-OPTIMIZER CHAMBER SUMMARY` (Report Header)](#block-b-kueue-optimizer-chamber-summary-report-header)
   - [Block C: `=== 1. Kueue Gauge Metrics ===`](#block-c--1-kueue-gauge-metrics-)
   - [Block D: `=== 2. Kueue Counter Metrics ===`](#block-d--2-kueue-counter-metrics-)
   - [Block E: `=== 3. Kueue Histogram Metrics ===`](#block-e--3-kueue-histogram-metrics-)
   - [Block F: `=== 4. Catalog Metrics Not Emitted in This Run ===`](#block-f--4-catalog-metrics-not-emitted-in-this-run-)
   - [Block G: `AGGREGATED KUEUE METRICS SUMMARY` (`5.1`–`5.4`)](#block-g-aggregated-kueue-metrics-summary-5154)
     - [`5.1` ClusterQueue & Cohort Quota Utilization per Resource Type](#section-51-clusterqueue--cohort-quota-utilization-per-resource-type)
     - [`5.2` Wait Time Across All ClusterQueues per Workload Priority](#section-52-wait-time-across-all-clusterqueues-per-workload-priority)
     - [`5.3` Total Evictions and Reclaims](#section-53-total-evictions-and-reclaims)
     - [`5.4` Effective Uninterrupted Cluster Saturation](#section-54-effective-uninterrupted-cluster-saturation)
6. [Master Diagnostic Matrix: Healthy Values vs. Warning Signs](#6-master-diagnostic-matrix-healthy-values-vs-warning-signs)
7. [Common Failure & Bottleneck Patterns (Playbook)](#7-common-failure--bottleneck-patterns-playbook)

---

## 1. End-to-End Execution Pipeline

`kueue-optimizer testrunner` (built via `make build-cli` as `./bin/kueue-optimizer`) reads a scenario directory containing three JSON Lines files conforming to [`scraper/SCRAPER-SCHEMA.md`](scraper/SCRAPER-SCHEMA.md) (`infra.json`, `workflows.json`, `execution-time.json`) and executes a fixed 6-stage benchmark pipeline:

```mermaid
flowchart TD
    A["1. Index Execution Durations (execution-time.json)"] --> B["2. Build ScenarioBundle (infra.json + workflows.json)"]
    B --> C["3. Print Pre-Run Outline ([1] Timeline .. [5] Workflows)"]
    C --> D["4. Deploy/Sync Chamber (KWOK Nodes, Topologies, Flavors, Cohorts, CQs, LQs)"]
    D --> E["5. Place Initial t0 Pods + Replay Workflows at Compressed Offsets"]
    E --> F["6. Capture Cluster Snapshot & Run Kueue Prometheus Metrics Report (1-4 & 5.1-5.4)"]
```

### Key Replay Mechanics to Keep in Mind When Reading Output

- **In-Cluster Execution Only**: After deploying chamber(s) from the host, `kueue-optimizer testrunner` always runs the replay, optional `cluster-scraper`, and Prometheus metrics report inside the chamber (an ephemeral Pod in the chamber namespace in multi-pod mode, the management chamber namespace for MultiKueue, or the co-located `testrunner` container in `Deployment/kwok-chamber` under `--single-pod`), annotated with `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"` alongside all chamber control-plane and extension Deployments so Cluster Autoscaler cannot evict active chamber pods during scale-down. The runner mounts `Secret/kwok-pki` read-only at `/etc/kubernetes/pki`, uses an ephemeral `emptyDir: {}` volume (container temporary storage, never a persistent disk/PVC) at `/workspace`, and stages the static Linux binary, scenario traces, staged manifests, and worker config via tar-over-exec before writing `/workspace/test-upload-complete`. When `--scrape-output-dir`, `--scrape-dictionary-file`, `--scrape-leak-report-file`, `--pprof-dir`, or `--metrics-json-out` is set, outputs are downloaded back to the host before the container exits (preserving mode `0600` for dictionary files). Local workstation/desktop replay execution is not supported (`--dry-run` still validates scenarios offline on the host).
- **Time Compression (`--speedup S`)**: Every arrival offset $\Delta t_{\text{raw}}$ and every pod execution duration $d_{\text{raw}}$ from `execution-time.json` is divided by $S$ (floored at `--min-pod-duration`, default `0.1s`). Both arrivals and durations scale by $1/S$, so cluster saturation and queue utilization are ratios that do not depend on $S$ in theory. In practice, these ratios stay close to their uncompressed values only while compressed job durations stay far above the fixed control-plane latency (about `2s`–`3s` per admission). Above about `36x` on a typical `6h` trace in default multi-pod mode (`72x` with `--single-pod`), utilization carries systematic bias and varies more between runs. Chambers around `1 min` are only for short smoke checks or short native scenarios. [`SPEEDUP.md`](SPEEDUP.md) lists the measured limits and the timers that `--speedup` does not scale.
- **Initial Jump (`--skip-initial-offset`, default `true`)**: If `infra.json` begins minutes before the first new workflow submission in `workflows.json`, `kueue-optimizer testrunner` fast-forwards immediately to the timestamp of the first workflow (`effective_start_epoch`), deducts that elapsed jump from the remaining lifetime of initial running pods from `t0`, and skips initial pods that already finished during the jump.
- **Initial `t0` Cluster & Quota Synchronization (`InitialWorkloadPodGroup`s + `infra-pods`)**: Running pods present at `effective_start_epoch` are partitioned into two synchronized classes before `ClusterQueue`s and `LocalQueue`s activate:
  1. **Already-admitted Kueue workloads (`InitialWorkloadPodGroup`s)**: Instantiated in their real workload namespaces as pre-admitted Kueue `PodGroup` (`ComposableJob`) `Workload` CRs (`kueue.x-k8s.io/is-group-workload: "true"`, `QuotaReserved=True`, `Admitted=True`, exact `status.admission.podSetAssignments` and TAS `topologyAssignment` when applicable) paired with pre-bound member `Pod`s (`spec.nodeName = payload.placement`, `kueue-optimizer.gke.io/initial-pod: "true"`, and `kueue.x-k8s.io/podset-unconstrained-topology: "true"` on TAS flavors so Kueue's `PodUsageReconciler` never double-counts them in `nonTasUsage`). When `ClusterQueue`s activate, `Cache.AddClusterQueue` atomically loads their quota, Cohort FairSharing usage, and TAS domain occupancy. If Kueue preempts an initial `PodGroup` `Workload` during replay (`Evicted=True`), `kueue-optimizer testrunner` dynamically re-submits its suspended parent workflow (`JobSet`/`Job`/etc.) so it queues and re-runs naturally.
  2. **True non-Kueue infrastructure/system pods (`infra-pods` namespace)**: Remaining unmatched `t0` pods (DaemonSets, system agents, unmanaged pods — including per-node out-of-scope aggregate records `unmanaged-pods-<node>` emitted by `cluster-scraper` with summed `resourceRequest` and `aggregatedPodCount`) are placed onto their recorded nodes inside the dedicated namespace `infra-pods` (`kueue.x-k8s.io/exclude=true`), occupying physical node capacity (`nonTasUsage`) without consuming Kueue `ClusterQueue` quota. Note that during replay, per-node `unmanaged-pods-*` aggregates stay fixed at their `t0` level (subsequent `Pod` `Update` events are ignored) and each aggregate record occupies `1` simulated pod slot on its KWOK node (while `kueue-optimizer scenario-readme` accounts for the full `aggregatedPodCount` and reports both aggregate record count and total unmanaged pods).
  - **Unified `t0` completion hold**: All finite `t0` bootstrap pods across **both** classes (`InitialWorkloadPodGroup` member pods and finite `infra-pods`) are created with hold annotations (`kueue-optimizer.gke.io/t0-completion-hold: "true"` and `kueue-optimizer.gke.io/hold-pod-completion: "true"`), which `Stage/pod-complete` skips while preserving exact `pod-execution-time-seconds`. `kueue-optimizer testrunner` removes the hold annotations from all of them immediately before the replay clock starts, so each pod's remaining lifetime is counted from replay `t=0` rather than from the earlier bootstrap creation time (several seconds earlier when `cluster-scraper` is attached).
- **Pod Duration Injection, TTL Stripping & Deadline Scaling**: Every pod template receives `metadata.annotations["kueue-optimizer.gke.io/pod-execution-time-seconds"]` formatted as plain numeric seconds without a unit suffix (e.g., `"10"`, `"5.5"`, `"0.1"`), instructing the KWOK pod stage controller to transition the pod from `Running` to `Succeeded` (exit code `0`) after that exact number of wall-clock seconds. The no-op `Stage/pod-terminal` matches every `Failed` or `Succeeded` pod, which makes `kwok-controller` cancel any `pod-complete` transition that is still queued for it. A pod that fails first (for example because its simulated node failed) therefore keeps phase `Failed` instead of being overwritten with `Succeeded`, and a pod that has completed keeps the `finishedAt` of its first completion instead of having its status rewritten one execution time later by a stale queued transition. To keep replay faithful under `--speedup`, `kueue-optimizer testrunner` also strips `ttlSecondsAfterFinished` (`Job`, `JobSet`, `replicatedJobs[].template`, and `RayJob`) so finished workloads are preserved for Section `5.4` snapshots, and scales positive `activeDeadlineSeconds` by `ceil(raw / speedup)` with a `>= 1s` floor (preserving explicit `0`, carrying `RayJob.spec.activeDeadlineSeconds` across `JobSet` translation, and flooring healthy deadlines that originally exceeded raw execution duration above `ceil(compressed_duration_sec) + 1` so `--min-pod-duration` never triggers false `DeadlineExceeded`).
- **Legacy & Historical Scrape Backward Compatibility**: `kueue-optimizer testrunner` and `scenario-readme` remain backward-compatible with older scraped traces (including traces captured prior to namespace scoping / `aggregatedPodCount`, traces with `clusterName` inside event payloads, `kueue.x-k8s.io/v1beta1` / `v1alpha1` infrastructure CRDs and legacy `TopologyAssignment.domains`, `workflows.json` traces omitting `workloadState`, `PartialExecution` events omitting `interruptionReason`, and pre-hardening workflow manifests carrying `kueue.x-k8s.io/admission-gated-by`, `kueue.x-k8s.io/multikueue-origin-uid`, K8s v1.37 `spec.evictionResponders`, or DRA `resourceClaims` — all upgraded or sanitized automatically at load time).
- **Wide-Cluster Scale Resilience**: For wide production topologies (hundreds of namespaces, thousands of `LocalQueue`s, hundreds of `t0` `Deployment`s), `kueue-optimizer testrunner` scales `t0` `Deployment` bootstrap deadlines (`max(120s, 30s + 50ms * totalDesiredReplicas)`), `t0` pod-readiness deadlines (`max(120s, 60s + 50ms * podCount)`), and `LocalQueue` readiness timeouts (`max(timeout, 60s + 50ms * len(activeLQs))`), skips dangling `LocalQueue`s pointing at non-existent `ClusterQueue`s from `Active=True` waits with an explicit `WARNING` (instead of hanging indefinitely), syncs serving `Deployment` `Workload`s from the in-memory `WatchCache` (with cluster-wide single-LIST fallback across multi-namespace runs), and retries Prometheus HTTP `422` (`too many samples`) and per-request timeout errors via automatic `5x` step backoff (up to 4 tries), with catalog-section and per-metric chunking fallback for HTTP `422` errors.
- **Signal Handling, Control-Plane Health & Exit Codes**: `SIGINT` (`Ctrl+C`) and `SIGTERM` stop replay gracefully, skip the end-of-run metrics report (avoiding partial numbers), perform chamber cleanup unless `--no-cleanup` / `--skip-chamber-deploy` is set, and exit with POSIX signal codes (`130` for `SIGINT`, `143` for `SIGTERM`). During replay, `kueue-optimizer testrunner` also verifies host-cluster health of all 8 runtime-critical `kueue-optimizer` chamber deployments (`kwok-etcd`, `kwok-kube-apiserver`, `kwok-kube-controller-manager`, `kwok-kube-scheduler`, `kwok-controller`, `jobset-controller-manager`, `kueue-controller-manager`, `prometheus` — or `Deployment/kwok-chamber` when deployed with `--single-pod`) plus any loaded `--extension` `Deployment`s before replay start (baseline), periodically every `15s`, and at replay end; if any component becomes unready, restarts (`restartCount` increases), or has its pod replaced, replay aborts with `stop_reason=control_plane_unhealthy`, skips final cluster queries and the Prometheus metrics report, and exits with code `1`. Right after chamber deployment, the host runner also checks host-node pod placement (`CheckChamberPodPlacement`) and warns whenever `kueue-controller-manager` shares a host node with `kwok-kube-apiserver`, `kwok-etcd`, or another active chamber (in `--single-pod` mode, intra-chamber co-location is intentional and only cross-chamber node sharing triggers a warning).

---

## 2. CLI Flags & Common Usage Recipes

### Core Flags

| Flag | Default | Purpose |
| :--- | :--- | :--- |
| `<scenario_pos>` / `--scenario-dir` (`-d`) | `testscenarios/demo` | Path to a single-cluster scenario directory (`infra.json`, `workflows.json`, `execution-time.json`) or a MultiKueue scenario root (`management/infra.json` + worker subdirectories). |
| `--infra-file` / `--workflows-file` / `--execution-time-file` | `<scenario-dir>/{infra,workflows,execution-time}.json` | Explicit paths for individual JSONL trace files (passing any of these selects single-chamber mode). |
| `--namespace` | `kueue-optimizer-chamber-01` (`NAMESPACE` env) | Host Kubernetes namespace for a single `kueue-optimizer` chamber (also used as the MultiKueue `--namespace-prefix` fallback whenever `--namespace` or `NAMESPACE` is explicitly set and `--namespace-prefix` is omitted; `make testrunner` / `make testrunner-clean` forward `--namespace` only when `NAMESPACE` is explicitly passed via command line or environment). |
| `--workload-namespace` | Scenario primary namespace (`WORKLOAD_NAMESPACE` env) | Overrides the target workload namespace inside the KWOK cluster. |
| `--infra-pods-namespace` | `infra-pods` (`INFRA_PODS_NAMESPACE` env) | Dedicated namespace (explicitly excluded from Kueue webhooks/management) for initial running non-Kueue `Pod`s from `infra.json`. |
| `--pause-image` | `registry.k8s.io/pause:3.10` (`PAUSE_IMAGE` env) | Container image assigned to simulated KWOK pods. |
| `--port` | `16443` (`LOCAL_APISERVER_PORT` env) | Local port for port-forwarding `kwok-kube-apiserver` (and default `--base-port` for MultiKueue). |
| `--prometheus-port` / `--base-prometheus-port` | `19090 + (port - 16443)` (`LOCAL_PROMETHEUS_PORT` env) | Local port for port-forwarding chamber Prometheus (`--base-prometheus-port` is the MultiKueue alias; worker `i` uses `+i`). |
| `--registry-port` / `--base-registry-port` | `30500 + (port - 16443)` (`LOCAL_REGISTRY_PORT` env, in `30000..32767`) | Kubernetes `NodePort` and local port-forward for `svc/kwok-registry` (`--base-registry-port` is the MultiKueue alias; worker `i` uses `+i`). |
| `--registry-memory-limit` | `4Gi` (`REGISTRY_MEMORY_LIMIT` env) | `tmpfs` `sizeLimit` and container memory limit for each chamber's in-memory `kwok-registry`. |
| `--resource-profile` | `default` (`CHAMBER_RESOURCE_PROFILE` env) | Host-cluster container request profile for chamber control-plane Deployments: `default` (`6.89 vCPU / 10.12 GiB` multi-pod or `6.40 vCPU / 10.37 GiB` `--single-pod`) or `small` (`0.75 vCPU / 1.19 GiB` multi-pod or `0.85 vCPU / 1.31 GiB` `--single-pod` for local `kind` and CI runners, keeping container memory limits). |
| `--single-pod` | `false` (`CHAMBER_SINGLE_POD` env) | Opt-in: co-locates all chamber control-plane components and the in-cluster `testrunner` container into a single `Deployment/kwok-chamber` Pod (`deploy/single-pod/chamber.yaml`) using Kubernetes Native Sidecars (`K8s >= 1.29`) and `127.0.0.1` loopback traffic for strict `1:1` node isolation and lower high-speedup jitter. Single-cluster chambers only (rejected on MultiKueue scenario directories). |
| `--apiserver-resource-profile` | Unset (`APISERVER_RESOURCE_PROFILE` env) | Independently overrides `kwok-kube-apiserver` requests, limits, and `GOMEMLIMIT` (`small`, `default`, `large`, or `xlarge`), keeping `kueue-controller-manager` sizing unchanged so apiserver bottlenecks can be isolated from scheduler performance. |
| `--etcd-resource-profile` | Unset (`ETCD_RESOURCE_PROFILE` env) | Independently overrides `kwok-etcd` requests, memory limit, `GOMEMLIMIT`, `etcd-data` tmpfs `sizeLimit`, and `--quota-backend-bytes` (`small`, `default`, `large`, or `xlarge`). |
| `--kueue-resource-profile` | Unset (`KUEUE_RESOURCE_PROFILE` env) | Independently overrides `kueue-controller-manager` requests, limits, and `GOMEMLIMIT` (`small`, `default`, `large`, or `xlarge`). |
| `--runner-image` | Pinned `busybox:1.37` (`TESTRUNNER_RUNNER_IMAGE` env) | Container image used for the in-cluster testrunner Pod's `stage-files` init container and `testrunner` container (must provide `/bin/sh` and `tar`). |
| `--kueue-image` | Upstream default (`KUEUE_IMAGE` env) | Custom image for `kueue-controller-manager` (local Docker tags are automatically pushed into the chamber's in-memory `kwok-registry` and pinned by digest). |
| `--kueue-build-dir` | `None` (`KUEUE_BUILD_DIR` env) | Local Kueue source checkout to docker-build and push into the chamber's in-memory `kwok-registry` before deploying `kueue-controller-manager`. |
| `--extension` | `[]` | Repeatable path to a `ChamberExtension` YAML file (or directory containing `extension.yaml`, `apiVersion: kueue-optimizer.gke.io/v1alpha1`) defining extra virtual CRDs (`spec.crds`), pre-readiness virtual bootstrap manifests (`spec.bootstrapManifests`, applied via an initContainer so controllers/cert-rotators blocking `/readyz` on virtual `Namespace`/`Secret`/`WebhookConfiguration` objects start cleanly), post-deploy virtual-cluster manifests (`spec.manifests`, with `__KWOK_CA_BUNDLE__` webhook CA substitution), host-namespace controller Deployments/Services (`spec.deployments`, automatically wired with `Secret/kwok-pki` `KUBECONFIG=/etc/kubernetes/pki/kubeconfig`, TLS certs, `automountServiceAccountToken: false`, and control-plane health checks), `AdmissionCheck` preservation/CQ attachment rules (`spec.admissionChecks`), and optional Prometheus scrape targets (`spec.metrics`). Single-cluster chambers only. |
| `--extension-image` | `[]` | Repeatable `TARGET=IMAGE` (`[EXT:]DEPLOYMENT[/CONTAINER]=IMAGE`) override swapping a container image inside a loaded `--extension` Deployment. Local Docker images (unqualified, `imagePullPolicy: Never`, or explicitly overridden) are automatically pushed into the chamber's in-memory `kwok-registry` and pinned by digest. Requires `--extension` and cannot be combined with `--skip-chamber-deploy` (a reused chamber keeps the extension images it was deployed with; re-run without `--skip-chamber-deploy`). |
| `--speedup` / `--time-compression` (`-s`) | `1.0` | Divides all arrival offsets and pod durations by $S > 0$. Large speedups are not recommended for optimization or fine-tuning; see [`SPEEDUP.md`](SPEEDUP.md). |
| `--duration` / `--run-duration` / `--max-run-seconds` | `None` (run until done) | Hard wall-clock cap on replay loop (e.g., `15m`, `20m`, `30m`; short `~1m`–`5m` caps are for sanity/coarse checks only — see [`SPEEDUP.md`](SPEEDUP.md)). Non-positive values (such as `0` or `0s`) are rejected with exit code `2`. |
| `--wait-for-completion` / `--no-wait-for-completion` | `true` | When `true`, waits for all submitted workflows to finish after the last submission (up to `--duration` if set). |
| `--skip-initial-offset` / `--no-skip-initial-offset` | `true` | Jumps directly from `t0` to the timestamp of the first scheduled workflow. |
| `--status-interval` | `3s` | Interval between live progress lines during replay. |
| `--default-exec-seconds` | `10s` | Fallback raw pod duration when a workflow has no entry in `execution-time.json` and `--missing-duration-policy fallback` is used (or zero peer durations exist). |
| `--missing-duration-policy` | `impute` | Policy for never-admitted/unindexed workflows missing from `execution-time.json`: `impute` (peer median from same queue/shape with warning), `fallback` (`--default-exec-seconds` with warning), or `error` (fail fast). |
| `--interrupted-duration-multiplier` | `1.5` (external interruptions) | Multiplier (`> 1.0`) applied to observed `PartialExecution` duration for workloads interrupted by preemption, node failure, `PodsReadyTimeout`, or scrape cutoff that lack a `FullExecution` entry (`Failed`/`Deleted`-only partials default to `1.0x` unless explicitly overridden). |
| `--interrupted-duration-override` | `None` | Explicit true uninterrupted duration (`> observed partial duration`) for `PartialExecution`-only workloads: scalar (`45s`), `name=dur` pairs (`job-a=40s,job-b=60s`), or JSON map file (`@overrides.json`). |
| `--wait-for-pods-ready` / `--no-wait-for-pods-ready` | Kueue default (`30m`) | Configures or disables Kueue `waitForPodsReady` in `controller_manager_config.yaml` (in Kueue `> v0.19`, `waitForPodsReady` is enabled by default at `timeout=30m`; `--no-wait-for-pods-ready` sets `featureGates.DisableWaitForPodsReady=true`). Automatically scales `timeout`, `recoveryTimeout`, `unscheduledTimeout`, and `requeuingStrategy` backoffs by `1 / --speedup` and clamps to `<= 50%` of `--duration` (`--no-wait-for-pods-ready-cap-to-duration` disables clamping). When omitted from both the scenario `Configuration` and CLI flags on a newly deployed chamber with `--speedup > 1`, Kueue's built-in defaults (`timeout=30m`, backoff `60s`..`3600s`) scale by `1 / --speedup` without clamping to `--duration` (skipped with `--skip-chamber-deploy`). |
| `--wait-for-pods-ready-timeout` | `30m` (raw) | Raw trace `waitForPodsReady.timeout`, scaled by `1 / --speedup` (floored at `--wait-for-pods-ready-min-timeout`, default `2s`) and clamped to `--duration`. |
| `--wait-for-pods-ready-min-timeout` | `2s` | Minimum wall-clock `waitForPodsReady` timeout floor after `--speedup` scaling. |
| `--wait-for-pods-ready-cap-to-duration` / `--no-wait-for-pods-ready-cap-to-duration` | `true` | Clamps scaled `waitForPodsReady` timeouts to `<= 50%` of `--duration` when `--duration` is set (`--no-wait-for-pods-ready-cap-to-duration` disables clamping). Applies to explicitly configured `waitForPodsReady` settings; omitted built-in defaults scaled by `1 / --speedup` are not clamped to `--duration`. |
| `--wait-for-pods-ready-recovery-timeout` | Unset | Raw trace `waitForPodsReady.recoveryTimeout` after pod/node failure (`0s` disables; scaled by `1 / --speedup` and clamped to `--duration`). |
| `--wait-for-pods-ready-unscheduled-timeout` | Unset | Raw trace `waitForPodsReady.unscheduledTimeout` (`<= timeout`; `0s` disables scheduling timeouts; automatically enables `featureGates.WaitForPodsReadyUnscheduledTimeout=true`). |
| `--wait-for-pods-ready-block-admission` / `--no-wait-for-pods-ready-block-admission` | Unset | Configures `waitForPodsReady.blockAdmission` in Kueue controller config. |
| `--wait-for-pods-ready-requeue-timestamp` | Scenario default (`Eviction`) | Configures `waitForPodsReady.requeuingStrategy.timestamp` (`Eviction` or `Creation`). |
| `--wait-for-pods-ready-backoff-limit` | Unset | Configures `waitForPodsReady.requeuingStrategy.backoffLimitCount` before workload deactivation (`spec.active=false`). |
| `--wait-for-pods-ready-backoff-base` / `--wait-for-pods-ready-backoff-max` | Unset | Raw trace `backoffBaseSeconds` / `backoffMaxSeconds` (scaled by `1 / --speedup`). |
| `--kueue-feature-gates` | `""` (`KUEUE_FEATURE_GATES` env) | Comma-separated Kueue feature gate overrides rendered into `controller_manager_config.yaml` (e.g., `TASReplaceMultipleFailedNodes=true`). Merged on top of any `featureGates` in scenario `infra.json` `Configuration`. Acts at CLI precedence (also triggers `--skip-chamber-deploy` rejection). Any automatically stripped gates are printed prominently in both the execution summary and metrics report header. |
| `--strict-feature-gates` | `false` (`STRICT_FEATURE_GATES` env) | Fail fast on any unrecognized, deprecated, GA-locked-conflicting, dependency-conflicting, or runtime-rejected Kueue feature gate instead of silently stripping it for forward compatibility (prevents A/B arms from accidentally running mismatched gate sets). |
| `--pprof-dir` | `""` | Enables Kueue `pprofBindAddress: :6060` (on `Service/kwok-kueue` only, never exposed outside the cluster) and captures steady-state Go `pprof` profiles (`cpu.pprof`, `heap.pprof`, `allocs.pprof`, `goroutine.pprof`, and `pprof-summary.json`) during replay inside the chamber runner and downloads them back to the host directory (MultiKueue writes per-cluster subdirectories `<dir>/<cluster>/`). Incompatible with `--skip-chamber-deploy`. |
| `--pprof-duration` | `60s` | CPU profile sampling window used when `--pprof-dir` is set (automatically capped to fit within `--duration` when `--duration` is shorter). |
| `--pprof-delay` | Auto (`min(15s, 20% of duration)`) | Warm-up delay after replay `t=0` before starting `--pprof-dir` CPU profiling so captures focus on steady-state scheduling rather than initial burst setup. |
| `--min-pod-duration` | `0.1s` | Floor on compressed pod duration `max(min_pod_duration, raw_duration / speedup)`. |
| `--infinite-pod-duration` | `864000` (`10d`) | Execution duration for initial running pods present at $t_0$ that have no `deletionTime` in `infra.json`. |
| `--initial-window` | `1.0s` | Window after $t_0$ within which `Pod` `New` events in `infra.json` are treated as initial pods. |
| `--queueing-mode` / `--strict-fifo` / `--best-effort` / `--best-effort-fifo` | Scenario default | Overrides `ClusterQueue.spec.queueingStrategy` (`StrictFIFO` or `BestEffortFIFO`; `--strict-fifo` and `--best-effort` / `--best-effort-fifo` are shorthand aliases). |
| `--fair-sharing` / `--no-fair-sharing` | Scenario `Configuration` (else `true`) | Overrides Preemption-Based Fair Sharing in `controller_manager_config.yaml` (precedence: CLI flag > `FAIR_SHARING` env > scenario `Configuration`, where omitting `fairSharing` disables Fair Sharing / enables Classical Preemption > `true`). The flag and a non-empty `FAIR_SHARING` env var are both incompatible with `--skip-chamber-deploy`. |
| `--fair-sharing-strategies` | Scenario `Configuration` (else `LessThanOrEqualToFinalShare,LessThanInitialShare`; `FAIR_SHARING_STRATEGIES` env) | Overrides `fairSharing.preemptionStrategies` in `controller_manager_config.yaml` (`LessThanOrEqualToFinalShare`, `LessThanInitialShare`, or `LessThanOrEqualToFinalShare,LessThanInitialShare`). Env var acts at CLI precedence and triggers `--skip-chamber-deploy` rejection. |
| `--admission-fair-sharing` / `--no-admission-fair-sharing` | Scenario `Configuration` (else `false`) | Enables or disables Kueue `admissionFairSharing` in `controller_manager_config.yaml` (auto-enabled when `infra.json` `Configuration` specifies `admissionFairSharing` or when any `--afs-*` flag / `AFS_*` env var is set; durations scale by `1 / --speedup`). |
| `--afs-usage-half-life` / `--afs-sampling-interval` / `--afs-resource-weights` | Scenario `Configuration` (else `0s` / `5m` / `{}`; `AFS_USAGE_HALF_LIFE`, `AFS_SAMPLING_INTERVAL`, `AFS_RESOURCE_WEIGHTS` env) | Raw trace `admissionFairSharing.usageHalfLifeTime`, `usageSamplingInterval`, and comma-separated `resource=weight` pairs (`cpu=0,google.com/tpu=1`). Env vars act at CLI precedence and trigger `--skip-chamber-deploy` rejection. |
| `--cq-fair-sharing-preemption` | `false` | Opts scraped `infra.json` `ClusterQueue`s into Preemption-Based Fair Sharing (`fairSharing.weight=1` when unset, `withinClusterQueue=LowerPriority`, `reclaimWithinCohort=Any`); `false` replays `infra.json` `ClusterQueue` specs verbatim. |
| `--metrics-report` / `--no-metrics-report` | `true` | Runs the single-chamber metrics report (`pkg/metrics/`, equivalent to `kueue-optimizer metrics`) or `kueue-optimizer multikueue-metrics` in MultiKueue mode automatically at test end. |
| `--no-cleanup` / `--keep` | `false` | Leaves the chamber(s) running after completion for post-mortem inspection. In-process port-forwards close on exit, so restart `make port-forward` before running post-exit `kubectl` or standalone report commands. |
| `--skip-chamber-deploy` / `--reuse-chamber` | `false` | Reuses already-deployed chamber(s) instead of deploying from scratch, and preserves them after completion unless `--cleanup-after` is passed. Rejected on **both** single-chamber and MultiKueue runs when any scenario `Configuration` or controller-config CLI flag/env override is present, because Kueue controller configuration is only applied at deploy time. |
| `--cleanup-after` | `false` | Explicitly tears down a chamber (including a reused chamber under `--skip-chamber-deploy`) when the run completes. Overrides the `NO_CLEANUP` environment variable, and fails with exit code `2` when combined with explicit `--no-cleanup` / `--keep` or `--no-wait-for-completion` / `--no-watch`. |
| `--dry-run` | `false` | Prints the full scenario outline and generated YAML manifests without touching any cluster (always takes precedence over `--cleanup` / `--cleanup-workloads`). |
| `--dry-run-limit` | `5` | Number of sample Nodes, Initial Pods, and Workflows to print in `--dry-run` mode (`0` prints all). |
| `--scrape-output-dir` | `""` | Attaches `scraper/cluster-scraper` at exact chamber `t0` (right after queues and initial `t0` workloads/pods are active) and flushes live `infra.json`, `workflows.json`, and `execution-time.json` cleanly when replay finishes (in MultiKueue mode, scrapes management and every active worker in parallel into `<dir>/management/` and `<dir>/<worker>/`). `cluster-scraper` scopes `Namespace`/`LocalQueue`/workflow/per-pod capture to Kueue's `managedJobsNamespaceSelector` (read from `ConfigMap/kueue-manager-config` in `--kueue-namespace`, defaulting to `kueue-system`) and aggregates out-of-scope running pods per node into `infra-pods/unmanaged-pods-<node>` records carrying `aggregatedPodCount` (which replay holds fixed at `t0` using `1` pod slot per node). |
| `--scrape-interval` | `2s` when the replay is planned to last at most `120s`, otherwise `10s` | Prometheus scrape interval for Kueue metrics. When neither this flag nor `PROMETHEUS_SCRAPE_INTERVAL` is set and `--skip-chamber-deploy` is not used, `kueue-optimizer testrunner` picks `2s` on **both** single-chamber and MultiKueue scenario directories if the compressed trace span (capped by `--duration`) is at most `120s`, so quota utilization gets enough samples in short chambers. Longer replays (`> 120s`) keep `10s`. Reused chambers (`--skip-chamber-deploy`) keep whatever interval they were deployed with — do not pass a shorter `--scrape-interval` on a reused chamber. |
| `--scrape-interval-sec` | `30s` | Periodic infrastructure reconciliation interval passed to `cluster-scraper --interval` when `--scrape-output-dir` is set. |
| `--scrape-hash-names` | `false` | Passes `--hash-names` to `cluster-scraper` when `--scrape-output-dir` is set (in MultiKueue mode all management + worker scrapers of one run share a single random `KUEUE_OPTIMIZER_HASH_SALT`, generated per run and kept only in the scraper processes' environment, so `h-...` hashes link across clusters but not across runs; a value already exported by the operator is reused). |
| `--scrape-full-anonymization` | `false` | Passes `--full-anonymization` to `cluster-scraper` when `--scrape-output-dir` is set (implies `--hash-names` and additionally anonymizes `ClusterQueue`, `Cohort`, `LocalQueue`, `ResourceFlavor`, `Node`, `Topology`, and non-system `Namespace` names plus `kubernetes.io/hostname`, `cloud.google.com/gke-nodepool`, `cloud.google.com/gke-np-default-subnet`, and `cloud.google.com/reservation-name` values and all queue/selector/flavor/node/topology references while preserving `default`, `kube-system`, `kube-public`, `kube-node-lease`, `kueue-system`, `jobset-system`, and `infra-pods`; shares `KUEUE_OPTIMIZER_HASH_SALT` across MultiKueue chambers). |
| `--scrape-strict-anonymization` | `false` | Passes `--strict-anonymization` to `cluster-scraper` when `--scrape-output-dir` is set (default-deny label values including `cloud.google.com/gke-np-default-subnet` and `Cohort` names, hashes custom label/taint/toleration keys outside `kubernetes.io/` and `kueue.x-k8s.io/`, hashes `WorkloadPriorityClass`/`PriorityClass`/`RuntimeClass` names, and runs the post-scrape leak report). |
| `--scrape-leak-report-file` | `""` | Passes `--leak-report-file` to `cluster-scraper` when `--scrape-output-dir` is set to write the post-scrape anonymization leak report (downloaded back to the host; MultiKueue writes `<stem>.<cluster><suffix>`). |
| `--scrape-hash-all-labels` | `false` | Passes `--hash-all-labels` to `cluster-scraper` when `--scrape-output-dir` is set (switches label anonymization to allowlist mode across every domain including `kubernetes.io`, `k8s.io`, and `x-k8s.io`, failing fast if `nodeAffinity` `Gt`/`Lt` uses a non-allowlisted key; requires `--scrape-hash-names` or `--scrape-full-anonymization`). |
| `--scrape-allow-plain-labels` | `[]` | Passes `--allow-plain-labels <entry>` to `cluster-scraper` (implies allowlist mode; may be repeated or comma-separated; accepts exact keys, exact-domain wildcards `<domain>/*`, or explicit subdomain wildcards `*.<domain>/*` / `*.<domain>/<name>`; requires `--scrape-output-dir` and `--scrape-hash-names` or `--scrape-full-anonymization`). |
| `--scrape-hash-label-keys` | `false` | Passes `--hash-label-keys` to `cluster-scraper` when `--scrape-output-dir` is set (implies allowlist mode and anonymizes both label keys `k-<32-hex>` and values `h-<32-hex>` consistently across labels, selectors, affinities, taints, tolerations, `ResourceFlavor`s, `Topology` levels, `TopologyAssignment`s, `topologyKey`, `matchLabelKeys`/`mismatchLabelKeys`, and label-key annotations; requires `--scrape-hash-names` or `--scrape-full-anonymization`). |
| `--scrape-dictionary-file` | `""` | Passes `--dictionary-file` to `cluster-scraper` to write a local `<anonymized> <original>` lookup table (mode `0600`, incremental append); resolved relative to the current working directory and must not reside inside `--scrape-output-dir` (requires `--scrape-output-dir` and either `--scrape-hash-names` or `--scrape-full-anonymization`; in MultiKueue mode writes `<stem>.<cluster><suffix>` next to the resolved dictionary path outside `--scrape-output-dir`). |
| `--scraper-bin` | `scraper/cluster-scraper` | Path to compiled `cluster-scraper` binary used when `--scrape-output-dir` is set. |
| `--namespace-prefix` | Explicit `--namespace` / `NAMESPACE` if set, else `kueue-optimizer-mk` | Host namespace prefix for MultiKueue scenario directories: management runs in `<prefix>-mgr` and each worker subdirectory `<dir>` runs in `<prefix>-<dir>` (for example `<prefix>-worker-01` or `<prefix>-gpu-pool`). |
| `--base-port` | Value of `--port` (`16443`) | Starting localhost API-server port when deploying a multi-cluster MultiKueue federation (`<base-port>` for management, `<base-port> + i` for workers). |
| `--worker-lost-timeout` | Scenario `Configuration` (else Kueue default) | Overrides `Configuration.multiKueue.workerLostTimeout` on the MultiKueue management chamber (scaled by `1 / --speedup`). |
| `--multikueue-gc-interval` | Scenario `Configuration` (else Kueue default) | Overrides `Configuration.multiKueue.gcInterval` on the MultiKueue management chamber (scaled by `1 / --speedup`). |
| `--metrics-json-out` | `""` | Writes the structured JSON metrics report for both single-cluster scenarios (including exact wait times, saturation, starvation, and Jain's fairness index) and MultiKueue scenarios (`metadata.collectionWarnings` lists every chamber whose Prometheus data was missing or partial). |
| `--cleanup-workloads` | `false` | Deletes only scenario workloads/queues/namespaces inside `kwok-kube-apiserver` while keeping the chamber running. Not supported for MultiKueue scenario directories (use `--cleanup`). |
| `--cleanup` | `false` | Tears down the host chamber namespace (verified strictly via `kueue-optimizer.gke.io/chamber=true`) and local kubeconfig (or all `management + workers` chambers for a MultiKueue scenario directory; passing MultiKueue flags without a scenario directory fails instead of falling back to `testscenarios/demo`). |

### MultiKueue Scenario Directories: Differences from Single-Chamber Runs

A scenario directory with `management/infra.json` plus worker subdirectories is replayed as `1 + N` chambers (unless `--infra-file`, `--workflows-file`, or `--execution-time-file` is passed). The same flags apply, with these differences:

- **Controller configuration:** every chamber resolves its Kueue controller settings with the same precedence as single-chamber runs: CLI flags — including environment variables wired as CLI defaults (`FAIR_SHARING_STRATEGIES`, `AFS_USAGE_HALF_LIFE`, `AFS_SAMPLING_INTERVAL`, `AFS_RESOURCE_WEIGHTS`, `KUEUE_FEATURE_GATES`) — take highest precedence (and trigger `--skip-chamber-deploy` rejection), followed by `FAIR_SHARING` (Fair Sharing toggle only), then that cluster's own scenario `Configuration`, then chamber defaults. `--worker-lost-timeout` and `--multikueue-gc-interval` apply to the management chamber only.
- **`--skip-chamber-deploy`:** just as in single-chamber runs, rejected whenever **any** cluster carries a scenario `Configuration` or any controller-config flag/env override (including `--worker-lost-timeout` / `--multikueue-gc-interval`) is set, because controller configuration is only applied at deploy time.
- **`--cleanup`:** requires the MultiKueue scenario directory path (passing MultiKueue flags with `--cleanup` without a scenario directory fails instead of falling back to `testscenarios/demo`). Chamber namespaces (`<prefix>-mgr`, `<prefix>-<worker-dir-name>`) are derived from `--namespace-prefix` (or explicitly passed `--namespace` / `NAMESPACE`, else `kueue-optimizer-mk`) and the worker subdirectory names, while `--base-port` / `--base-prometheus-port` / `--base-registry-port` validate port assignments. A run started with `--no-cleanup` prints the exact teardown command.
- **Not replayed:** scheduled workflow `Update` events (`Deployment` scale, upgrade, pause) are skipped with a warning, and `--cleanup-workloads` is rejected.
- **Worker outages:** while a worker cluster is down, workflow creations and infra events targeting it are skipped and logged, and its workloads are not awaited.
- **Completion:** replay waits for every submitted workflow and every finite `t0` workload to reach `Finished` or become deactivated while not admitted (`spec.active == false` and `Admitted != True`, e.g., `RequeuingLimitExceeded`). A tracked `Workload` that stays absent for `10s` wall is treated as terminal (its parent was deleted); shorter gaps, such as Kueue re-creating a `Workload`, are ignored.
- **Usage errors vs. failures:** invalid flags or scenario files exit with code `2` before any chamber is deployed; an error raised while chambers are running is reported as a failure, never as a usage error.

### Common Commands

```bash
# 0. Build the unified Go CLI binary once (./bin/kueue-optimizer):
make build-cli

# 1. Inspect scenario structure, node capacity, queue hierarchy, and compressed timings without deploying:
./bin/kueue-optimizer testrunner testscenarios/sample-scrape --speedup 20 --dry-run

# 2. Run the short demo scenario to completion at native speed and print the full Kueue metrics & saturation report:
./bin/kueue-optimizer testrunner testscenarios/demo

# 3. Replay the 6h sample trace in 18 minutes (20x, within the decision-grade range in SPEEDUP.md) and keep the chamber alive after:
./bin/kueue-optimizer testrunner testscenarios/sample-scrape --speedup 20 --duration 18m --no-cleanup

# 4. Run a multi-cluster MultiKueue scenario directory (auto-detected when management/infra.json + workers exist):
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk01-greenfield-2w-symmetric-baseline \
  --namespace-prefix mk01 --base-port 16450

# 5. Re-run just the standalone Prometheus & saturation report against a running --no-cleanup chamber.
#    Note: kueue-optimizer testrunner closes its background port-forwards on exit, so first restart API-server
#    port-forwarding in another terminal (needed for Section 5.4 live snapshot fetch via kubeconfig):
#      make port-forward NAMESPACE=kueue-optimizer-chamber-01 LOCAL_APISERVER_PORT=16443
./bin/kueue-optimizer metrics \
  --namespace kueue-optimizer-chamber-01 \
  --kubeconfig ./kwok-kueue-optimizer-chamber-01.kubeconfig \
  --start-epoch <START_EPOCH> \
  --end-epoch <END_EPOCH> \
  --jobset-count <N_WORKFLOWS> \
  --total-pods <N_PODS>
```

---

## 3. Pre-Run Output: Scenario & Infrastructure Description (`[1]`–`[5]`)

Before deploying or modifying any cluster state, `kueue-optimizer testrunner` prints `KUEUE-OPTIMIZER TESTRUNNER — SCENARIO & INFRASTRUCTURE DESCRIPTION` containing 5 numbered subsections:

1. **`[1] TEST CASE LENGTH & TIMELINE`**:
   - Shows `Scenario Start (t0)`, `First Workload Start` (if fast-forwarded), `Scenario End (t_end)`, `Total Scraped Span`, `Workflow Arrival Span`, and `Active Execution Span` in both raw trace seconds and compressed wall-clock seconds at `--speedup`.
   - **Sanity check**: Verify that `Active Execution Span` at your chosen `--speedup` matches your evaluation goal. A chamber of around `1 min` (`>= 15s`, where even the `2s` scrape interval captures only a handful of samples) applies only to short synthetic scenarios near native speed or basic checks; large `--speedup` values are not recommended for optimization or fine-tuning. For a compressed multi-hour trace, use the chamber lengths in [`SPEEDUP.md`](SPEEDUP.md) (at least `10m` in multi-pod mode, `15m–30m` for decision-grade results, or `5m–15m` with opt-in `--single-pod`).
2. **`[2] WORKLOAD EXECUTION TIME INDEX`**:
   - Reports total indexed workloads and event counts (`Admitted`, `PartialExecution`, `FullExecution`) plus `min / p50 / avg / p90 / max` durations both raw and at `--speedup`.
   - **Sanity check**: Large `--speedup` values are not recommended for optimization or fine-tuning: when compressed job durations shrink near Kubernetes/Kueue/JobSet controller reconciliation latency, fixed overhead artificially lowers effective saturation (`Section 5.4`) and increases run-to-run volatility. Lower `--speedup` until the harmonic-mean compressed duration is at least `15s` for coarse screening (`25s` for decision-grade results) and the shortest jobs run for at least `2.5s`–`5s` (see [`SPEEDUP.md`](SPEEDUP.md)).
3. **`[3] CLUSTER NODES & INITIAL USAGE AT START`**:
   - Lists node pools (`ROLE`, `NODE TYPE`, `NODES`, `PER-NODE CAPACITY`, `POOL TOTAL CAPACITY`, `NODE LABELS / SELECTORS`) and initial background load from `t0` running pods in `infra-pods`.
4. **`[4] KUEUE QUEUES — QUOTA, PREEMPTION, FAIR SHARING & RECLAIM SETTINGS`**:
   - Displays all `ResourceFlavor`s, `Topology` levels, `Cohort`s, and every `ClusterQueue`'s `queueingStrategy`, `fairSharing.weight`, preemption policies (`within`, `reclaim`, `borrow`), nominal/borrowing/lending limits per flavor, and mapped `LocalQueue`s + planned workload demand per queue.
5. **`[5] WORKFLOWS TO CREATE`**:
   - Summarizes total scheduled top-level `NotAdmitted` workflows, pod counts, total CPU/memory demand, breakdown by Kubernetes `Kind` (`JobSet`, `Job`, `Pod`, `Deployment`), trigger reason (`initial_not_admitted` vs. `preempted_after_initial_admission`), and skipped already-admitted / controller-child objects.

---

## 4. Live Replay Output: Periodic Cluster & Queue Ticker

During execution, `kueue-optimizer testrunner` prints a single-line status snapshot every `--status-interval` (default `3s`):

```text
[12:04:15] wall=00:01:30 sim=180.0s | submitted=42/50 queued=8 (next_in=1.40s) | workloads[adm=12,pend=6,done=24/50] | pods[run=48,pend=0,succ=96] | cqs: cq-team-a(adm=6,pend=4) cq-team-b(adm=6,pend=2)
```

| Field | Meaning | Healthy Sign vs. Immediate Red Flag |
| :--- | :--- | :--- |
| `wall` / `sim` | Elapsed wall-clock time (`HH:MM:SS`) and simulated trace time (`wall * speedup`). | `sim` advances smoothly at `speedup * wall`. |
| `submitted=X/Y queued=Z` | Top-level workflows submitted so far vs. remaining in the arrival heap (`next_in=...`). | Once `queued=0 (next_in=none)`, all arrivals have been injected and the drain phase begins. |
| `workloads[adm,pend,done]` | Live Kueue `Workload` states: currently `Admitted`, waiting in queue (`pend`), and `Finished` (`done`). | **Healthy**: `done` climbs steadily as pods finish; `adm > 0` whenever `pend > 0`. **Bad sign**: `adm=0` while `pend > 0` for multiple intervals (admission deadlock, stopped queue, or unmatchable resource flavor). |
| `pods[run,pend,succ]` | Live KWOK `Pod` phases across scenario namespaces. | **Healthy**: `run > 0`, `pend = 0` (or transient `pend` clearing within 1 tick), `succ` climbing steadily. **Bad sign**: persistent `pods[pend > 0]` while `workloads[adm > 0]` means Kueue admitted a workload whose pods `kube-scheduler` **cannot bind** to any KWOK node (taint/label/topology/port mismatch)! |
| `cqs: ...` | Compact per-`ClusterQueue` admitted & pending counts. | Shows real-time queue balance, borrowing, and backlog drainage per queue. |

---

## 5. End-of-Test Output: Complete Section-by-Section Guide

When the replay finishes (either because all submitted workflows completed or `--duration` was reached), `kueue-optimizer testrunner` prints **two top-level banners** containing **7 distinct output blocks** in exact sequence:

1. **Block A**: `KUEUE-OPTIMIZER TESTRUNNER — EXECUTION SUMMARY` (printed directly by [`kueue-optimizer testrunner`](cmd/kueue-optimizer/cmd_testrunner.go))
2. **Block B**: `KUEUE-OPTIMIZER CHAMBER SUMMARY` (header banner printed by [`kueue-optimizer metrics`](cmd/kueue-optimizer/cmd_metrics.go) / [`pkg/metrics/`](pkg/metrics/))
3. **Block C**: `=== 1. Kueue Gauge Metrics (P50, P90, P99, AVG over eval window) ===`
4. **Block D**: `=== 2. Kueue Counter Metrics (P50, P90, P99, AVG of 30s-window increase) ===`
5. **Block E**: `=== 3. Kueue Histogram Metrics (P50, P90, MAX_BOUND, AVG, COUNT, Bucket Distribution) ===`
6. **Block F**: `=== 4. Catalog Metrics Not Emitted in This Run (Inactive Features / Zero Events) ===`
7. **Block G**: `AGGREGATED KUEUE METRICS SUMMARY` (`=== 5.1 ===`, `=== 5.2 ===`, `=== 5.3 ===`, `=== 5.4 ===`)

Below is the detailed interpretation guide for every single block.

---

### Block A: `KUEUE-OPTIMIZER TESTRUNNER — EXECUTION SUMMARY`

```text
================================================================================
  KUEUE-OPTIMIZER TESTRUNNER — EXECUTION SUMMARY
================================================================================
  Scenario Directory      : <repo-root>/testscenarios/demo
  Chamber Registry        : localhost:30500 (in-memory tmpfs 4Gi)
  Wall-Clock Duration     : 64.2s (00:01:04)
  Initial Infra Pods      : 0
  Workflows Submitted     : 20/20 (40 total pods)
  Workloads Status        : admitted=0, pending=0, finished=20
  KWOK Pods Status        : running=0, pending=0, succeeded=40, failed=0
  ClusterQueues Status    : cluster-queue(adm=0,pend=0)
================================================================================
```

#### Field-by-Field Interpretation

| Line | What It Measures | Healthy Cluster Value | Bad Sign / What Went Wrong |
| :--- | :--- | :--- | :--- |
| `Wall-Clock Duration` | Exact wall-clock runtime `[start_epoch, end_epoch]` of the replay & wait loop. | Matches expected compressed span (`Active Execution Span / speedup`) within a few seconds when run to completion, or equals `--duration` when time-capped. | Much longer than expected (`>2x` expected duration) indicates queue starvation, head-of-line blocking under `StrictFIFO`, or unschedulable pods holding quota until timeout. |
| `Initial Infra Pods` | Count of non-Kueue background `t0` pods placed into `infra-pods` (when `t0` Kueue workloads or Deployments exist, `Initial Deployments` and `Initial Kueue Workloads` lines appear immediately above it). | Matches `[3] Initial Usage at Start` from the pre-run outline (`0` if scenario starts on an empty cluster). | N/A (informational). |
| `Workflows Submitted` | `submitted / total_planned (total_pods)`. | **`submitted == total_planned`** (`100%` of scenario arrivals submitted) when run to completion or when `--duration` covers the arrival window. | `submitted < total_planned` means `--duration` cut off the test **before** all workflow arrivals were submitted (either increase `--speedup` or increase `--duration`). |
| `Workloads Status` | Final Kueue `Workload` snapshot: `admitted`, `pending`, `finished`. | - **Run-to-completion mode**: `admitted=0, pending=0, finished=<all>`.<br>- **Time-capped (`--duration`) saturated mode**: `admitted > 0` (cluster full at test end), `finished > 0`, `pending >= 0`. | - `finished == 0` after a non-trivial run: no workloads completed at all.<br>- `admitted == 0` while `pending > 0` at test end: scheduler stuck or cluster capacity smaller than smallest pending workload. |
| `KWOK Pods Status` | Final Kubernetes `Pod` phases across workload namespaces: `running`, `pending`, `succeeded`, `failed`. | - **`failed == 0`** unless the scenario injects node failures. A pod that was running on a failed node stays `Failed` and is counted here until it is deleted; in chambers longer than about `5 min` the node taint manager has usually removed it (default `300s` `NoExecute` toleration), so the count can read `0` again.<br>- **`pending == 0`** (every admitted pod immediately scheduled onto a KWOK node).<br>- `succeeded` equals total pods of all finished workloads (+ `running` pods if time-capped). | - **`failed > 0`** in a scenario without injected node failures: Pod/JobSet failure or eviction race.<br>- **`pending > 0`** while `Workloads Status` shows `admitted > 0`: **Critical mismatch between Kueue quota and Kubernetes scheduler** (e.g., node selector / taint / topology block mismatch where Kueue admitted the workload but `kube-scheduler` could not bind its pods). |
| `ClusterQueues Status` | Final per-queue summary `cq(adm=X,pend=Y)`. | All queues active; `adm=0, pend=0` on full drain. | One queue stuck with `adm=0, pend>0` while sibling queues are completely idle (`adm=0, pend=0`) indicates missing `ResourceFlavor`, `stopPolicy` halt, or nominal quota < minimum workload size without cohort borrowing enabled. |
| `Bootstrap Setup Lag` *(shown when `>= 0.05s`)* | Wall-clock time elapsed between finite `t0` pods reaching `Running` and replay start (`start_epoch`), plus `(compensated on N finite t0 pod(s))` when finite `t0` pods were released/compensated. | Small (`< 2s`) with finite `t0` pods held via completion-hold annotations during bootstrap (preserving exact `pod-execution-time-seconds`) and released at `t0`. | Multi-second lag with warnings about already-finished finite `t0` pods (only possible on non-held fallback paths) indicates `t0` pods expired before replay started. |
| `Stop Reason` *(shown when `!= completed`)* | Non-default replay termination reason: `duration_reached`, `interrupted` (with signal number), or `control_plane_unhealthy`. | Omitted on normal completion, or `duration_reached` when `--duration` was explicitly configured. | `control_plane_unhealthy` (exits `1`) means a core `kueue-optimizer` chamber component restarted, was replaced, or became unready during the run, invalidating metrics. |
| `Stripped Feature Gates` *(shown when non-empty)* | Any Kueue feature gates automatically stripped during pre-deploy sanitization or runtime rollout recovery (e.g. deprecated/unrecognized gates). | Omitted (exact requested gate set active). | Unexpected stripped gates in an A/B comparison mean one arm ran a different effective gate set than requested; re-run with `--strict-feature-gates` to fail fast instead. |
| `Placement Warnings` *(shown when co-location detected)* | Host-node co-location warnings whenever `kueue-controller-manager` shares a host node with `kwok-kube-apiserver`, `kwok-etcd`, or another active chamber's `kueue-controller-manager`. | Omitted (control-plane pods spread across separate host nodes via `podAntiAffinity`). | Co-location on an 8-vCPU host node can skew Kueue STW GC pauses and replay CPU; check host cluster node capacity or run A/B arms with spare nodes. |
| `Pprof Profiles` *(shown when `--pprof-dir` is set)* | Output directory containing captured `cpu.pprof`, `heap.pprof`, `allocs.pprof`, `goroutine.pprof`, and `pprof-summary.json`. | All 4 profiles + summary written cleanly. | Partial or error status indicates Kueue `pprof` endpoint (`:6060`) was unreachable or replay finished before `--pprof-delay` elapsed. |
| `Control Plane Health` *(shown on health failure)* | Semicolon-separated list of detected host-cluster chamber component health issues (unready pods, `restartCount` increases, pod UID replacements, or failed host API (`client-go`) queries). | Omitted (all 8 core `kueue-optimizer` chamber deployments remained `Ready` with zero restarts/replacements). | Any line printed here indicates control-plane instability (for example, OOMKill or eviction of `kwok-etcd`, `kwok-kube-apiserver`, `kwok-controller`, `kueue-controller-manager`, or `prometheus`); inspect host pod logs and re-run in a fresh isolated chamber. |

---

### Block B: `KUEUE-OPTIMIZER CHAMBER SUMMARY` (Report Header)

Printed by [`kueue-optimizer metrics`](cmd/kueue-optimizer/cmd_metrics.go) (`pkg/metrics/`) immediately after waiting for one final Prometheus scrape after `end_epoch` (`query_end >= end_epoch`):

- Confirms `Chamber Namespace`, `Workload Namespace`, `Queueing Strategy` (`StrictFIFO` vs. `BestEffortFIFO`), exact UTC & Unix epoch timestamps (`Start Time` = `start_epoch`, `End Time` = `end_epoch`), `Total Duration`, `Total Workloads/JobSets`, and `Total Pods Executed`.
- **Host-Node Placement Warnings & Stripped Feature Gates**: Whenever `kueue-controller-manager` shared a host node with `kwok-kube-apiserver`, `kwok-etcd`, or another chamber's `kueue-controller-manager`, or whenever any Kueue feature gate was stripped during pre-deploy sanitization or runtime rollout recovery, prominent `WARNING` lines appear directly in the header and in the `--metrics-json-out` JSON report (`metadata.placementWarnings`, `diagnostics.warnings`, and `metadata.strippedFeatureGates`; advisory host co-location and control-plane contention notices stay in `metadata.placementWarnings` and `diagnostics.warnings` rather than polluting data-collection `warnings` / `metadata.collectionWarnings`).
- **Control-Plane Fidelity & Host Contention Diagnostics**: Using Prometheus data bundled into the existing instant queries (`go_gc_duration_seconds_*` from Kueue and mutating `apiserver_request_duration_seconds_*` / `apiserver_current_inflight_requests` from `kwok-kube-apiserver:6443/metrics`), the header also reports:
  - `Kueue GC STW Pause` — bootstrap `t0` (`<= start_epoch`) and replay (`start_epoch..query_end`) mean Go Stop-The-World GC pause per cycle (quick sanity check for host CPU contention; co-located control-plane pods commonly show `3x–5x` higher STW pause per cycle).
  - `APIServer Write Latency` — `kwok-kube-apiserver` mutating (`POST|PUT|PATCH|DELETE`) request `P50` / `P90` / `P99` / `AVG`, total write count, and active inflight requests (highlights when `kwok-kube-apiserver` or `kwok-etcd` sizing — configurable via `--apiserver-resource-profile` / `--etcd-resource-profile` — is the bottleneck rather than Kueue).
  - `Admission Attempt Rate` — chamber `kueue_admission_attempts_total` rate (`attempts/s`) compared against the expected scraped admission rate (`raw_scraped_rate * speedup`) when `execution-time.json` contains `Admitted` events.
- **Important timing, sample-cap & chamber-reuse detail**: `kueue-optimizer metrics` queries Prometheus range vectors over `[start_epoch - max(30s, effective_step), query_end]` at `--step` (default `1.0s`, automatically scaled upward for long multi-hour windows so inclusive point counts stay `<= 10,000`, below Prometheus's 11,000-point cap; on very wide clusters with thousands of `LocalQueue`s where Prometheus returns HTTP `422` `too many samples` or hits the per-request timeout, `pkg/metrics/` automatically retries with `5x` step backoff up to 4 times, and falls back to section-level / per-metric chunking on HTTP `422` errors) and subtracts the pre-run baseline at `baseline_time = start_epoch - 1.0s` for every Counter and Histogram. That baseline subtraction isolates **Counters and Histograms** during iterative debugging on a reused chamber (`--no-cleanup` + `--skip-chamber-deploy`), **but reusing a chamber does not isolate Kueue controller `Configuration`, Prometheus scrape intervals, or residual Gauge/TSDB label series from earlier runs** — for controlled evaluations, self-tests, and A/B comparisons, always deploy separate fresh isolated chambers (see [`AGENTS.md`](AGENTS.md)). Note also that histogram deltas use 2-snapshot instant queries (`baseline_time` and `query_end`): if a mid-run controller restart causes `end < start`, per-replica reset detection preserves post-restart observations (`end`) and emits a warning because pre-restart observations after `start_epoch` are lost (and a reset where post-restart counts exceed `start` cannot be detected from two snapshots alone).

---

### Block C: `=== 1. Kueue Gauge Metrics ===`

Reports `P50`, `P90`, `P99`, and `AVG` over `[start_epoch, end_epoch]` for every active Gauge in `KueueMetricsCatalog`. Raw series sharing the same normalized labels (e.g., across a controller Pod restart) are merged by timestamp, and non-static gauges that Kueue deletes at zero (such as `kueue_cohort_subtree_resource_reservations`) are zero-filled only for missing timestamps on the observed Kueue scrape grid (preventing pre-first-scrape startup bias). Memory and ephemeral-storage gauges are formatted in binary SI units (`Ki` / `Mi` / `Gi` / `Ti`).

| Gauge Metric | What It Measures | Healthy Cluster Value | Bad Sign & Root Cause |
| :--- | :--- | :--- | :--- |
| `kueue_cluster_queue_status` | Indicator (`1` for active status label `status="active"`, `0` for `pending`/`terminating`). | `status=active`: `P50 = P90 = P99 = AVG = 1.00`.<br>`status=pending` / `terminating`: `0.00`. | `status=pending` has `AVG > 0`: a `ClusterQueue` was inactive because a referenced `ResourceFlavor` or `AdmissionCheck` was missing or invalid. |
| `kueue_local_queue_status` | Indicator (`1` for `active="True"`). | `active=True`: `1.00`. | `active=False` or `Unknown > 0`: `LocalQueue` points to a non-existent or inactive `ClusterQueue`. |
| `kueue_admitted_active_workloads` / `kueue_reserving_active_workloads` | Number of workloads currently admitted / holding quota in each `ClusterQueue`. | Tracks active concurrency (`> 0` during load; `AVG` proportional to arrival rate $\times$ runtime). `admitted_active` and `reserving_active` should closely track each other when no slow external `AdmissionCheck`s are configured. | Large persistent gap `reserving_active >> admitted_active`: workloads reserved quota but are stuck waiting on `AdmissionCheck`s or `WaitForPodsReady`, wasting cluster capacity while holding quota locks! |
| `kueue_pending_workloads` | Pending queue depth split by `status="active"` (eligible for scheduling cycle) vs. `status="inadmissible"` (parked after failing fit/preemption check until cluster state changes). | - Under `<100%` offered load: `AVG` small, returning to `0` at end of run.<br>- Under `>100%` saturation: non-zero queue depth that drains smoothly once arrivals stop. | - High `status=inadmissible` while cluster resources are **idle** (`Section 5.1 < 50%`): workloads cannot fit due to topology fragmentation, flavor mismatch, or single-job demand exceeding `nominalQuota + borrowingLimit`.<br>- Unbounded growth of `status=active` with slow admission rate: Kueue scheduler loop bottleneck. |
| `kueue_cluster_queue_resource_usage` & `kueue_cluster_queue_nominal_quota` | Instantaneous resource usage vs. configured nominal quota per `(cohort, cluster_queue, flavor, resource)`. | Usage approaches nominal quota (or exceeds it when borrowing from idle cohort peers). | `usage = 0.00` throughout the entire run despite submitted workloads: workloads never ran in this queue/flavor. |
| `kueue_admission_cycle_preemption_skips` | Number of workloads in a scheduling cycle that had preemption candidates but were skipped due to overlapping preemption targets. | `P50 = 0.00`, `AVG ≈ 0` (occasionally small positive spikes under heavy concurrent multi-queue contention). | High sustained `P50` / `P90` (`>> 5`): severe preemption target contention where many queues repeatedly target the same victim pods in every cycle; consider tuning priorities or `borrowWithinCohort`. |
| `kueue_cluster_queue_weighted_share` / `kueue_cohort_weighted_share` | Fair-sharing weighted share ratio of borrowed usage above nominal quota. | Balanced values across equally weighted active queues borrowing from the same cohort. | Extreme skew between queues with identical `fairSharing.weight` and continuous pending backlogs indicates fair-sharing preemption (`InCohortFairSharing`) is disabled or blocked by priority thresholds. |

---

### Block D: `=== 2. Kueue Counter Metrics ===`

Reports 30-second sliding-window increments (`P50(30s)`, `P90(30s)`, `P99(30s)`, `AVG(30s)`) plus cumulative run total (`TOTAL_INC`, reset-adjusted across controller restarts) for every active Counter:

| Counter Metric | What It Measures | Healthy Cluster Value | Bad Sign & Root Cause |
| :--- | :--- | :--- | :--- |
| `kueue_admission_attempts_total` (`result="success"` vs `result="inadmissible"`) | Number of scheduler admission attempts that succeeded vs. could not admit. | `result=success` has `TOTAL_INC >=` total admitted workloads. Under saturated load, `result=inadmissible` is non-zero as queued jobs wait for running jobs to finish. | `result=success` has `TOTAL_INC = 0` while `result=inadmissible` has hundreds/thousands of attempts: **0% admission success rate** (quota/flavor/topology misconfiguration). Extreme `inadmissible / success` ratio (`> 50:1`) indicates excessive requeue churn. |
| `kueue_quota_reserved_workloads_total` & `kueue_admitted_workloads_total` | Cumulative workloads that reserved quota and became `Admitted`. | `TOTAL_INC` equals the number of initial admissions + re-admissions after preemption (`>=` completed workloads). Both counters should match `1:1` unless AdmissionChecks rejected reservations. | `admitted_workloads_total` much lower than `quota_reserved_workloads_total`: workloads are failing or timing out during admission checks (`WaitForPodsReady` / provisioning). |
| `kueue_finished_workloads_total` | Cumulative workloads reaching `Finished=True` during the run. | In a run-to-completion test with `0` evictions, `TOTAL_INC` matches total submitted workloads (`100%` completion). | `TOTAL_INC <<` expected completions or `0.00`: workloads are hanging, starving in queue, or getting repeatedly preempted before they can finish. |
| `kueue_evicted_workloads_total` & `kueue_evicted_workloads_once_total` | Total workload eviction events vs. unique workloads evicted at least once. | - `0` when running within quota without higher-priority arrivals.<br>- When preemption/reclamation is tested, `TOTAL_INC(evicted_total) / TOTAL_INC(evicted_once_total)` is close to **`1.0`–`1.2`**. | `evicted_workloads_total >> evicted_workloads_once_total` (e.g., ratio `> 2.0`): the **same workloads are being evicted over and over again** (preemption ping-pong / thrashing)! |
| `kueue_preempted_workloads_total` | Workloads preempted per `preempting_cluster_queue` and `reason` (`InClusterQueue`, `InCohortReclamation`, `InCohortReclaimWhileBorrowing`, `InCohortFairSharing`). | Matches the intentional preemption/reclamation events driven by high-priority arrivals or lending queues reclaiming their nominal quota. | High `InClusterQueue` or `InCohortReclamation` counts accompanied by low `Section 5.4` effective saturation means preemptions are killing long-running jobs right before completion. |
| `kueue_preemption_target_recomputations_total` | Times Kueue had to recompute preemption targets within a cycle (`new_targets`, `deferred_fit`, `skipped`). | Low counts (`result=new_targets` or `deferred_fit` succeeding cleanly). | High `result=skipped` count: scheduler repeatedly unable to find non-overlapping victim sets across concurrent queues. |

---

### Block E: `=== 3. Kueue Histogram Metrics ===`

Reports latency & duration distributions from Prometheus histograms (`_bucket`, `_sum`, `_count`) over `[start_epoch, query_end]`:

- **`P50`, `P90`**: Standard Prometheus `histogram_quantile(0.50)` and `histogram_quantile(0.90)` linear interpolation over cumulative bucket deltas (clamped for cumulative monotonicity).
- **`MAX_BOUND`**: Upper populated Prometheus histogram bucket bound (`<=Xs`, or `>max_le` when observations overflow into `+Inf`), not an exact sample maximum.
- **`AVG`**: Exact sample mean $\Delta\text{\_sum} / \Delta\text{\_count}$.
- **`COUNT`**: Exact number of observations recorded during `[start_epoch, query_end]`.
- **`POPULATED_BUCKETS`**: Non-empty differential bucket counts (e.g., `<=1s:18, <=2.5s:2`), showing the exact histogram bins where observations landed.

| Histogram Metric | What It Measures | Healthy Cluster Value (`kueue-optimizer` Chamber) | Bad Sign & Root Cause |
| :--- | :--- | :--- | :--- |
| `kueue_admission_attempt_duration_seconds` | Latency of a single Kueue scheduling/admission cycle (`result=success` / `inadmissible`). | **`P50 < 0.05s` (`50ms`), `P90 < 0.25s`, `AVG < 0.10s`** (even on 1,000+ node topologies). | `P90 > 1.0s` or `MAX_BOUND > 5.0s`: severe scheduler algorithm slowdown (e.g., combinatorial TAS topology search explosion, large cohort tree traversal, or CPU throttling on `kueue-controller-manager` pod). |
| `kueue_workload_creation_latency_seconds` | Time from `JobSet`/`Job` creation to Kueue `Workload` object creation. | **`P50 < 0.20s`, `P90 < 1.0s`**. | `P90 > 2.0s` or `MAX_BOUND > 10s`: Kubernetes API server throttling (client-side QPS/Burst saturation on `kueue-controller-manager`) or webhook latency. |
| `kueue_pod_scheduling_gate_removal_seconds` | Time from `Workload` admission (`Admitted=True`) until Kueue removes the `kueue.x-k8s.io/admission` scheduling gate from pods. | **`P50 < 0.25s`, `P90 < 1.0s`**. | `P90 > 2.0s`–`5.0s`: controller workqueue backlog or API server patch latency delaying actual pod startup after quota is already reserved (directly reduces `Section 5.4` saturation at high `--speedup`!). |
| `kueue_quota_reserved_wait_time_seconds` & `kueue_admission_wait_time_seconds` | Total queueing wait time from `Workload` creation/requeue until quota reservation / admission. | - **Uncongested cluster (`<80%` load)**: `P50 < 1.0s`, `P90 < 2.5s` (immediate admission on arrival).<br>- **Saturated cluster (`>=100%` load)**: non-zero wait times that strictly obey priority ordering (`hero < high < mid < low`). | - High wait times (`>10s–60s+`) when cluster utilization (`Section 5.1` & `5.4`) is **low (`<60%`)**: classic signature of **head-of-line blocking** (`StrictFIFO` behind a giant multi-slice job) or **topology fragmentation**.<br>- Lower priority having shorter wait time than higher priority: **priority inversion**! |
| `kueue_execution_time_seconds` | Wall-clock duration from `Admitted=True` to `Finished=True` per completed workload. | `AVG` closely matches `compressed_pod_duration` (`raw_duration / speedup`) plus small scheduling/controller overhead (`~0.2s–0.8s`). | `AVG >> compressed_pod_duration + 2s`: pods spent significant time stuck in `Pending` after `Admitted=True` waiting for `kube-scheduler` or KWOK pod controller. |
| `kueue_workload_eviction_latency_seconds` | Time from setting `Evicted=True` until all victim pods terminate and release their quota back to Pending. | **`P50 < 0.5s`, `P90 < 1.5s`** in KWOK. | `P90 > 5.0s`: slow pod termination/finalizer cleanup delaying quota handoff to the preempting high-priority workload. |
| `kueue_pods_ready_to_evicted_time_seconds` | How long a victim workload's pods ran (`Ready` -> `Evicted`) before being killed by preemption/reclamation. | Short relative to total job duration (if preempted early) or zero evictions altogether. | Large `AVG` combined with high eviction `COUNT`: workloads ran for a long time (consuming huge GPU/TPU-hours) only to be killed before completion, directly destroying `Section 5.4` effective saturation! |

---

### Block F: `=== 4. Catalog Metrics Not Emitted in This Run ===`

Lists every metric in `KueueMetricsCatalog` that emitted zero time series during `[start_epoch, query_end]`.

- **Completely normal & healthy to see here**:
  - `multikueue_*` metrics (in single-chamber runs where MultiKueue is not configured).
  - `WaitForPodsReady (Optional)` histograms (`kueue_ready_wait_time_seconds`, `kueue_workload_recovery_wait_time_seconds`, etc.) when `waitForPodsReady` is disabled.
  - `kueue_evicted_workloads_total` / `kueue_preempted_workloads_total` / `kueue_workload_eviction_latency_seconds` in runs where zero evictions or preemptions occurred (a **good sign** in non-preemption tests!).
- **Bad sign if seen in Section 4**:
  - `kueue_cluster_queue_nominal_quota` or `kueue_cluster_queue_resource_usage` appearing in Section 4 means optional ClusterQueue resource metrics were not emitted (`metrics.enableClusterQueueResources: true` missing from `controller_manager_config.yaml`), which will leave Section `5.1` empty.
  - `kueue_admitted_workloads_total` or `kueue_admission_wait_time_seconds` appearing in Section 4 means **zero workloads were admitted** during the entire test window!

---

### Block G: `AGGREGATED KUEUE METRICS SUMMARY` (`5.1`–`5.4`)

This final four-part executive summary distills the entire benchmark run into four high-signal engineering tables:

1. **`5.1` ClusterQueue & Cohort Quota Utilization per Resource Type** — *How much quota did Kueue allocate?*
2. **`5.2` Wait Time Across All ClusterQueues per Workload Priority** — *How long did each priority tier wait?*
3. **`5.3` Total Evictions and Reclaims** — *How much preemption/reclamation churn occurred?*
4. **`5.4` Effective Uninterrupted Cluster Saturation** — *How much physical cluster capacity actually delivered uninterrupted, non-wasted compute (goodput)?*

---

#### Section `5.1`: ClusterQueue & Cohort Quota Utilization per Resource Type

```text
=== 5.1 ClusterQueue & Cohort Quota Utilization per Resource Type (P50, P90, P99, AVG, MAX) ===

  QUOTA SCOPE                      | RESOURCE       | P50     | P90     | P99     | AVG    | MAX     | AVG USED / QUOTA
  ---------------------------------+----------------+---------+---------+---------+--------+---------+--------------------
  ClusterQueue Quotas (All)        | google.com/tpu | 93.75%  | 100.00% | 100.00% | 91.20% | 100.00% | 933.89 / 1024
  ClusterQueue Quotas (Per-CQ, n=4)| google.com/tpu | 87.50%  | 150.00% | 200.00% | 94.10% | 200.00% | per-queue ratio
  Cohort Quotas (All)              | google.com/tpu | 93.75%  | 100.00% | 100.00% | 91.20% | 100.00% | 933.89 / 1024
```

- **How it is computed**:
  - At every scrape timestamp $t \ge \text{start\_epoch}$:
    - **`ClusterQueue Quotas (All)`**: Sums `usage` across all `(cluster_queue, flavor)` pairs divided by the total effective quota at timestamp $t$ (standalone ClusterQueue nominal quotas plus root-cohort `kueue_cohort_subtree_quota` for ClusterQueues belonging to a Cohort tree so cohort-owned nominal quota is included without double-counting):
      $$U_{\text{all}}(t) = \frac{\sum_{cq, f} \text{usage}_{cq, f}(t)}{Q_{\text{effective}}(t)} \times 100\%$$
    - **`ClusterQueue Quotas (Per-CQ, n=K)`** *(shown when $K > 1$ queues have positive nominal quota)*: Computes each individual queue's ratio $\text{usage}_{cq}(t) / \text{nominal\_quota}_{cq}(t) \times 100\%$ across all $(cq, t)$ pairs. **Note**: Individual queues actively borrowing quota from a Cohort will legitimately exceed `100.00%` (e.g., `150.00%` or `200.00%`)!
    - **`Cohort Quotas (All)`**: Sums quota & reservations across **root cohorts only** (using `kueue_cohort_info` `parent_cohort` hierarchy so child cohorts inside a multi-level Cohort tree are never double-counted; falls back to grouping ClusterQueue metrics by `cohort` label if `kueue_cohort_subtree_quota` is absent).
- **Healthy values**:
  - Under a 100%-saturation benchmark: `ClusterQueue Quotas (All)` and `Cohort Quotas (All)` show **`P50 >= 90%`, `P90 = 98%–100%`, `AVG = 85%–98%`**, and `ClusterQueue Quotas (All)` never exceeds `100.00%` (total usage across the whole cluster cannot exceed total physical quota).
  - In multi-tenant borrowing scenarios: `Per-CQ` `P90`/`P99 > 100%` proves idle quota lending & cohort borrowing are actively working!
- **Bad signs**:
  - **`AVG < 70%`** during a heavy backlog run (`kueue_pending_workloads > 0`): severe quota stranded/fragmented (e.g., `StrictFIFO` head-of-line blocking, restrictive `borrowingLimit`, or unschedulable topology slices).
  - **`Per-CQ` capped at `<= 100.00%`** when one queue has a massive backlog and sibling queues in the same Cohort sit at `0%`: cohort borrowing is broken or disabled (`cohortName` missing or `lendingLimit`/`borrowingLimit` set to `0`).
  - Large gap where **`Section 5.1 AVG` is high (`95%`) while `Section 5.4 EFFECTIVE SAT` is low (`50%`)**: quota was reserved by jobs that were later preempted/evicted (wasted compute churn) or stuck without running pods!

---

#### Section `5.2`: Wait Time Across All ClusterQueues per Workload Priority

```text
=== 5.2 Wait Time Across All ClusterQueues per Workload Priority (P50, P90, P99, AVG) ===
    Note: ADMISSIONS counts every admission observation (including re-admissions after preemption/eviction), not unique workloads.

  PRIORITY CLASS              | P50    | P90    | P99     | AVG    | ADMISSIONS
  ----------------------------+--------+--------+---------+--------+-----------
  hero-prod                   | 0.45s  | 1.10s  | 2.20s   | 0.62s  | 12
  high-prio                   | 1.80s  | 6.40s  | 11.50s  | 3.15s  | 38
  low-spot                    | 14.20s | 48.00s | 82.10s  | 21.40s | 95
  ALL (Across All Priorities) | 5.60s  | 36.80s | 78.50s  | 14.90s | 145
```

- **How it is computed**:
  - Aggregates reset-aware histogram bucket deltas (`end - start` per raw replica series, or full `end` when a controller counter reset is detected, then summed across all `ClusterQueue`s) and exact `_sum` / `_count` deltas grouped by `priority_class` label (using `kueue_admission_wait_time_seconds`, with automatic fallback to `kueue_quota_reserved_wait_time_seconds`), ordered from highest priority tier (`hero`/`urgent`/`critical` $\to$ `high` $\to$ `med`/`mid`/`normal` $\to$ `low`/`bg`/`background` $\to$ other) plus the combined `ALL (Across All Priorities)` rollup row. The `ADMISSIONS` column reports total admission observations (including re-admissions after preemption or eviction), not unique workloads.
- **Healthy values**:
  - **Strict priority monotonicity invariant**:
    $$\text{P50}(\text{hero}) \le \text{P50}(\text{high}) \le \text{P50}(\text{mid}) \le \text{P50}(\text{low}) \quad \text{and} \quad \text{P90}(\text{hero}) \le \text{P90}(\text{high}) \le \dots$$
  - High/hero priority workloads exhibit near-instant admission (`P50 < 1s–3s`, `P90 < 5s–10s`) even under heavy low-priority background load because preemption/reclamation clears space immediately.
- **Bad signs**:
  - **Priority inversion** (`AVG` or `P90` of `hero`/`high` **higher** than `low`): `withinClusterQueue: LowerPriority` or `reclaimWithinCohort: Any` preemption is disabled, or `StrictFIFO` is blocking a high-priority job behind a lower/equal-priority unschedulable job.
  - **`ADMISSIONS` count far below submitted count** in a run-to-completion test: many workloads were never admitted at all.
  - **Massive tail divergence (`P99 >> 20 * P50`)** in `high` priority: isolated starvation or topology-block deadlock for large multi-host slices.

---

#### Section `5.3`: Total Evictions and Reclaims

```text
=== 5.3 Total Evictions and Reclaims ===

  CATEGORY          | METRIC                         | TOTAL | DETAILS
  ------------------+--------------------------------+-------+----------------------------------------------------------
  Total Evictions   | kueue_evicted_workloads_total  | 6     | Unique workloads evicted once: 6
  Total Reclaims    | kueue_preempted_workloads_total| 4     | InCohortReclamation=4, InCohortReclaimWhileBorrowing=0
  Total Preemptions | kueue_preempted_workloads_total| 6     | InClusterQueue=2, Reclaims=4, FairSharing=0
```

Followed by a detailed per-label breakdown table (`Eviction (by reason/priority)` and `Preemption / Reclaim (by reason)`).

- **How to interpret each row**:
  - **`Total Evictions` vs. `Unique workloads evicted once`**:
    - Define the **Eviction Amplification Ratio**:
      $$R_{\text{evict}} = \frac{\text{Total Evictions}}{\text{Unique workloads evicted once}}$$
    - **Healthy**: $R_{\text{evict}} = 1.00$ (or $1.0\text{–}1.2$): each preempted workload was evicted once cleanly and when re-admitted ran to completion.
    - **Bad sign**: $R_{\text{evict}} > 1.5\text{–}2.0+$: workloads are caught in **eviction-requeue thrashing loops** (admitted $\to$ evicted $\to$ re-admitted $\to$ evicted again!).
  - **`Total Reclaims`**:
    - Counts cross-queue cohort reclamations where a lending `ClusterQueue` reclaimed its own `nominalQuota` back from a borrowing `ClusterQueue` (`InCohortReclamation` and `InCohortReclaimWhileBorrowing`).
    - **Healthy**: Non-zero whenever a scenario intentionally tests borrow-then-reclaim dynamics; `0` when all queues stay within their own `nominalQuota`.
  - **`Total Preemptions`**:
    - Decomposes all scheduler preemptions into:
      1. `InClusterQueue`: higher-priority workload preempted lower-priority workload inside the **same** `ClusterQueue`.
      2. `Reclaims`: lending queue reclaimed borrowed quota from another queue in the **same Cohort** (matched strictly on canonical `InCohortReclamation` and `InCohortReclaimWhileBorrowing` causes).
      3. `FairSharing`: cohort fair-sharing evicted over-share borrower workloads (`InCohortFairSharing`).
      4. `ConfigurablePreemption` (and any other custom preemption reason, displayed whenever non-zero so the breakdown always adds up to `Total Preemptions`).
    - Also inspect the breakdown table's `priority_class` label: victims should overwhelmingly be `low` / `spot` / `bg` priority classes, **never** `hero` / `critical` production workloads.

---

#### Section `5.4`: Effective Uninterrupted Cluster Saturation

```text
=== 5.4 Effective Uninterrupted Cluster Saturation ===
    Eval Window: 3600.0s | Qualifying Workloads: 1 (completed=1 [2 pods], active_at_end=0 [0 pods]) | Excluded (preempted/reclaimed/failed): 0 [0 pods] | Unadmitted: 0

  RESOURCE       | CLUSTER CAP | EFFECTIVE SAT | COMPLETED ONLY | ACTIVE AT END | FULL-DUR SAT | EFFECTIVE / EVAL CAP
  ---------------+-------------+---------------+----------------+---------------+--------------+------------------------
  google.com/tpu | 8           | 100.00%       | 100.00%        | 0.00%         | 100.00%      | 28.80k / 28.80k tpu-s
  cpu            | 360 cores   | 100.00%       | 100.00%        | 0.00%         | 100.00%      | 1.30M / 1.30M core-s
  memory         | 1,440 GiB   | 100.00%       | 100.00%        | 0.00%         | 100.00%      | 5.18M / 5.18M GiB-s
  pods           | 220         | 0.91%         | 0.91%          | 0.00%         | 0.91%        | 7200.0 / 792.00k pods-s
```

##### Exact Mathematical Definition ("Cluster Goodput")

Section `5.4` measures **strict uninterrupted useful cluster utilization ("goodput")** across every physical resource $r$ (`google.com/tpu`, `nvidia.com/gpu`, `cpu`, `memory`, `pods`):

$$\text{EFFECTIVE SAT}_r = \frac{\sum_{w \in \mathcal{W}_{\text{completed}} \cup \mathcal{W}_{\text{active\_end}}} \sum_{p \in \text{PodSets}(w)} \text{Size}_r(w, p) \cdot d_{\text{eff}}(w, p)}{\int_{t_{\text{start}}}^{t_{\text{end}}} C_r(t)\,dt} \times 100\%$$

where:

- **$T_{\text{eval}} = t_{\text{end}} - t_{\text{start}}$** (`Eval Window`): Total wall-clock duration of the evaluation window in seconds.
- **$\int_{t_{\text{start}}}^{t_{\text{end}}} C_r(t)\,dt$** (and time-averaged **$\bar{C}_r = \frac{1}{T_{\text{eval}}}\int_{t_{\text{start}}}^{t_{\text{end}}} C_r(t)\,dt$**, displayed as `CLUSTER CAP`): Physical allocatable cluster capacity integrated over `[start_epoch, end_epoch]`. When dynamic `Node` additions or deletions occur during replay, `RunScenarioReplay` (`pkg/runner/replay.go`) records a piecewise-constant `nodeCapacityTimeline` on the saturation snapshot and Section `5.4` integrates it over the evaluation window; when no timeline is present, each surviving node's allocatable capacity is clipped to its `[creationTimestamp, deletionTimestamp]` overlap with `[start_epoch, end_epoch]` (reducing to static $C_r \cdot T_{\text{eval}}$ when nodes do not change).
- **$\text{Size}_r(w, p)$**: Concurrent resource footprint of PodSet $p$ of workload $w$ (`per_pod_resource * eff_count`), evaluated per PodSet so heterogeneous roles keep independent durations and `count: 0` PodSets contribute `0` pods and `0` resources. Per-pod requests merge container `requests` + `limits` (following exact Kubernetes defaulting where extended resources like `google.com/tpu` specified in `limits` apply to `requests`), counting `initContainers`, restartable init containers (sidecars), and pod-level `spec.resources` as `resource.PodRequests` from `k8s.io/component-helpers` does, and adding `spec.overhead`.
  - When `status.admission.podSetAssignments` maps 1-to-1 to `spec.podSets` (including under **Partial Admission** where an admitted `count` is smaller than `spec.podSets[].count`, or when Kueue reserves a pod-level limit per [kubernetes-sigs/kueue#15702](https://github.com/kubernetes-sigs/kueue/issues/15702)), the admitted `podSetAssignments[].count` and `resourceUsage` are authoritative for that PodSet.
  - For multi-wave `batch/v1` `Job`s (including partially admitted Jobs where `completions > admitted_count` and distinct pods run across sequential waves), completed PodSets scale per-pod configured duration by `distinct_pods / admitted_count` (deduplicating Indexed hot-swap retries by `batch.kubernetes.io/job-completion-index`), while `active_at_end` multi-wave PodSets sum each `Succeeded` and `Running` pod's individual in-window contribution so uneven final waves and inter-wave gaps are never over-credited.
  - *Concrete sanity example*: A `2`-pod workload requesting `4` `google.com/tpu` in each pod has $\text{Size}_{\text{tpu}}(w, p) = 2 \times 4 = 8\text{ TPUs}$. Running on two `4`-TPU nodes ($\bar{C}_{\text{tpu}} = 2 \times 4 = 8\text{ TPUs}$) for $T_{\text{eval}} = 3600\text{s}$ produces $(8 \times 3600) / (8 \times 3600) = 28,800 / 28,800 = \mathbf{100.00\%}$.
- **Strict Qualification Rules**:
  1. **$\mathcal{W}_{\text{completed}}$ (`COMPLETED ONLY`)**: Workloads that **fully completed (`Finished=True` without failure, or all pods `Succeeded`) during `[start_epoch, end_epoch]`**. A workload that finished with reason `Succeeded` qualifies even when one of its pods is `Failed`: the failed pod was replaced (node failure with TAS hot-swap or Job controller re-creation) and Kueue never interrupted the workload. Each PodSet's in-window execution duration $d_{\text{eff}}(w, p)$ is bounded by both its own configured duration and actual in-window runtime.
  2. **$\mathcal{W}_{\text{active\_end}}$ (`ACTIVE AT END`)**: Workloads with **`Admitted=True`** (not merely `QuotaReserved=True` waiting on `AdmissionChecks`) that are **actively running uninterrupted at the exact end of the test (`end_epoch`)** with at least one `Running`/`Succeeded` pod (or no pod objects yet in synthetic snapshots). Each PodSet's $d_{\text{eff}}(w, p)$ equals its uninterrupted in-window elapsed runtime $t_{\text{end}} - \max(t_{\text{start}}, t_{\text{admit}})$ (capped at its own configured duration, or summed per pod for multi-wave later waves). A workload that Kueue kept admitted while a failed pod was replaced also qualifies; its pods are then credited one by one, so the replacement counts only from its own start time and the failed pod's lost work is not credited.
  3. **Excluded Workloads (`Excluded (preempted/reclaimed/failed)` — `0%` contribution)**: Any workload that was preempted, evicted due to cohort reclamation, requeued, or failed without completing and is not actively running at `end_epoch` contributes **exact `0`** to `EFFECTIVE SAT`. All compute cycles spent before its interruption are treated as **wasted work ("badput")**.
  4. **Admitted with Pending Pods (`Admitted (pending pods)` — `0%` contribution, shown when `> 0`)**: Non-interrupted workloads with `Admitted=True` whose instantiated pods all remain `Pending` at `end_epoch` (e.g., node-selector, taint, or TAS mismatch) contribute `0%` without inflating `Excluded` or contradicting `Unadmitted`.
  5. **Unadmitted Workloads (`Unadmitted` — `0%` contribution)**: Workloads never admitted (`Admitted != True`, including `QuotaReserved=True` workloads still blocked on unsatisfied `AdmissionChecks` and `Inadmissible` workloads).

##### Column-by-Column Meaning

| Column | Formula & Meaning |
| :--- | :--- |
| `RESOURCE` | Resource name, ordered with accelerators first (`google.com/tpu`, `nvidia.com/gpu`), then `cpu`, `memory`, `pods`. |
| `CLUSTER CAP` | Time-averaged physical allocatable capacity $\bar{C}_r$ over `[start_epoch, end_epoch]` (equals static $C_r$ when cluster nodes do not change). |
| `EFFECTIVE SAT` | **Primary headline metric**: `(COMPLETED ONLY + ACTIVE AT END)` uninterrupted resource-seconds divided by $\int_{t_{\text{start}}}^{t_{\text{end}}} C_r(t)\,dt$. |
| `COMPLETED ONLY` | Portion of `EFFECTIVE SAT` delivered by workloads that finished completely before `end_epoch`. |
| `ACTIVE AT END` | Portion of `EFFECTIVE SAT` delivered so far by workloads still actively running at `end_epoch`. |
| `FULL-DUR SAT` | Total full-run resource-seconds ($\sum_{w,p} \text{Size}_r(w, p) \cdot d_{\text{full}}(w, p) / \int C_r(t)\,dt$) including the remaining future tail of `active_at_end` workloads (can exceed `100%` in `--duration` time-capped runs when long jobs are in flight at `end_epoch`). |
| `EFFECTIVE / EVAL CAP` | Raw numerator and integrated denominator in compact SI units (`28.80k / 28.80k tpu-s`, `core-s`, `GiB-s`, `pods-s`). |

##### Healthy Values vs. Red Flags in Section `5.4`

- **Healthy values**:
  - **Bottleneck accelerator (`google.com/tpu` / `nvidia.com/gpu`)**:
    - On a 100%-offered-saturation benchmark run at a decision-grade duration and speedup (see [`SPEEDUP.md`](SPEEDUP.md), e.g., `15m–30m` chambers on a `6h` trace rather than short sanity windows): **`EFFECTIVE SAT = 85%–99%`** for single-host/small-slice workloads, or **`75%–95%`** for heterogeneous multi-slice (`4x4x4` + `2x4x4` + `2x2x2`) packing scenarios.
    - On an under-saturated trace (e.g., a raw 6-hour trace whose offered load is `42%` of cluster capacity): **`EFFECTIVE SAT` should match the scenario's theoretical offered saturation (`~40%–42%`) within `1%–3%`**.
  - **Secondary resources (`pods`, `memory`, `cpu`)**: `pods` saturation is naturally low (`0.5%–5%`) on TPU/GPU clusters because each node allows `110` pods while a single TPU pod consumes all `4` or `8` chips on the node — **this is completely normal and expected**. Always judge cluster saturation by the **primary constrained resource** (`google.com/tpu` / `nvidia.com/gpu` on accelerator clusters, or `cpu` / `memory` on CPU-only clusters).
- **Bad signs**:
  - **`EFFECTIVE SAT` is `>10%–20%` below `Section 5.1 Quota Utilization AVG`**: High wasted work from preemptions/evictions (`Excluded (preempted/reclaimed/failed)` count in the subtitle will be high) or pods sitting in `Pending` after Kueue admission (the subtitle then shows a non-zero `Admitted (pending pods)` count).
  - **`COMPLETED ONLY = 0.00%`** in a run that was supposed to complete jobs: `--duration` was shorter than the shortest compressed workload duration, or pods never transitioned to `Succeeded`.
  - **`EFFECTIVE SAT = 0.00%`** with high `Unadmitted`: zero workloads ran.

---

## 6. Master Diagnostic Matrix: Healthy Values vs. Warning Signs

Use this quick-reference scorecard at the end of any `kueue-optimizer testrunner` run:

| Output Section / Metric | Healthy Cluster Range | Warning / Bad Sign | Primary Root Cause to Check |
| :--- | :--- | :--- | :--- |
| **Execution Summary: `KWOK Pods Status`** | `failed=0`, `pending=0` | `failed > 0` in a scenario without injected node failures, or persistent `pending > 0` while `admitted > 0` | Node selector / taint / topology block mismatch between Kueue `ResourceFlavor` and KWOK `Node` labels. |
| **Sec 1 Gauge: `kueue_cluster_queue_status`** | `status=active`: `1.00` | `status=pending`: `> 0.00` | Missing `ResourceFlavor`, `Topology`, or inactive `AdmissionCheck`. |
| **Sec 3 Hist: `kueue_admission_attempt_duration_seconds`** | `P50 < 0.05s`, `P90 < 0.25s` | `P90 > 1.0s` or `MAX > 5.0s` | Scheduler cycle bottleneck (TAS topology search complexity or controller CPU throttling). |
| **Sec 3 Hist: `kueue_pod_scheduling_gate_removal_seconds`** | `P50 < 0.25s`, `P90 < 1.0s` | `P90 > 2.0s` | API server QPS/Burst throttling or controller workqueue backlog. |
| **Sec 5.1: `ClusterQueue Quotas (All)` (`AVG`)** | `85%–99%` (under 100% offered load) | `< 70%` while `kueue_pending_workloads > 0` | `StrictFIFO` head-of-line blocking, restrictive `borrowingLimit`, or slice fragmentation. |
| **Sec 5.2: `Wait Time` across Priority Classes** | Strict monotonicity: `hero < high < mid < low` | `hero`/`high` wait time $\ge$ `low` wait time | Priority inversion (`withinClusterQueue` / `reclaimWithinCohort` preemption disabled). |
| **Sec 5.3: `Total Evictions / Unique Evicted Once`** | `0` evictions, or ratio `1.0–1.2x` | Ratio `> 1.5x–2.0x+` | Preemption/requeue thrashing loop (same jobs repeatedly evicted and re-admitted). |
| **Sec 5.4: `EFFECTIVE SAT` (Primary Accelerator / CPU)** | Matches offered saturation (`85%–99%` when saturated); within `2%–5%` of `Sec 5.1 AVG` | Gap `(Sec 5.1 AVG - Sec 5.4 EFFECTIVE SAT) > 15%` | Preemption wasted compute ("badput" from long-running jobs killed before completion) or post-admission pod scheduling delay. |

---

## 7. Common Failure & Bottleneck Patterns (Playbook)

### Pattern 1: High Quota Utilization (`Sec 5.1 ≈ 95%`), Low Effective Saturation (`Sec 5.4 ≈ 45%`)

- **Signature**: `Section 5.1` shows the cluster quota was almost 100% full all run, yet `Section 5.4` reports low `EFFECTIVE SAT` and a high `Excluded (preempted/reclaimed/failed)` workload/pod count, alongside high `Section 5.3 Total Evictions` and high `kueue_pods_ready_to_evicted_time_seconds`.
- **Meaning**: **Preemption goodput collapse ("badput")**. Long-running borrowing or low-priority workloads ran for most of their duration before being preempted right before finishing, so all their GPU/TPU-seconds produced zero completed output.
- **Remediation**: Enable fair-sharing weights, cap `borrowingLimit` on long non-checkpointable jobs, set `maxPriorityThreshold` on `borrowWithinCohort`, or lower `--speedup` if artificial arrival bursts triggered unnecessary preemptions.

### Pattern 2: Both `Sec 5.1` (`~52%`) and `Sec 5.4` (`~50%`) Are Low Despite Large Pending Queue

- **Signature**: `kueue_pending_workloads{status="active"|"inadmissible"}` stays high all run, `Section 5.2` wait times are large, yet nearly half the cluster sits idle (`AVG USED / QUOTA` around half of capacity).
- **Meaning**: **Head-of-line blocking or topology fragmentation**. A large multi-slice job (e.g., a 64-chip or 128-chip slice) at the head of a `StrictFIFO` queue is waiting for contiguous topology capacity while blocking smaller jobs behind it that could immediately fill the idle nodes.
- **Remediation**: Compare `--queueing-mode StrictFIFO` vs. `--queueing-mode BestEffortFIFO` directly on the exact same scenario to quantify the exact utilization & wait-time gain of out-of-order admission.

### Pattern 3: `Workloads Status: admitted > 0` While `KWOK Pods Status: pending > 0, running = 0`

- **Signature**: `Section 5.1` shows positive quota usage, `Section 5.4` shows low/zero completed saturation, and `KUEUE-OPTIMIZER TESTRUNNER — EXECUTION SUMMARY` shows pods stuck in `pending`.
- **Meaning**: Kueue reserved quota and removed scheduling gates, but Kubernetes `kube-scheduler` could not bind pods onto KWOK nodes (typically missing `kwok.x-k8s.io/node=fake:NoSchedule` toleration, missing node label required by `nodeSelector`, or missing extended resource on `Node.status.allocatable`).
- **Remediation**: Re-run with `--no-cleanup`, restart port-forwarding (`make port-forward NAMESPACE=<ns> LOCAL_APISERVER_PORT=<port>`, since `kueue-optimizer testrunner` closes background port-forwards on exit), and inspect `kubectl --kubeconfig ./kwok-<ns>.kubeconfig describe pod <pending-pod>` to see the exact `FailedScheduling` event message.

### Pattern 4: Effective Saturation Drops Under High `--speedup` (e.g., from `96%` at `--speedup 18` to `72%` at `--speedup 200+`)

- **Signature**: Zero evictions, zero pending pods, everything completes (`100%` `finished`), yet `Section 5.4 EFFECTIVE SAT` declines and run-to-run variance spikes when `--speedup` is pushed high.
- **Meaning**: **Compression overhead dilution and control-plane saturation**. Job durations shrink with `--speedup`, while fixed real wall-clock latency per job across Kubernetes + JobSet + Kueue + KWOK reconciliation (`Create JobSet -> Create Workload -> Admit -> Remove Gate -> Schedule Pod -> KWOK Stage -> Complete JobSet -> Finish Workload`, typically `~2s`–`3s` per admission) stays constant, consuming a large share of runtime and saturating internal queues.
- **Remediation**: Lower `--speedup` to stay within the calibrated duration, speedup, arrival-rate, and volatility limits in [`SPEEDUP.md`](SPEEDUP.md) (`15m–20m` in multi-pod mode or `10m–15m` with `--single-pod` for decision-grade runs on a `6h` trace; `5m` `--single-pod` only for coarse screening). Do not rely on fixed `5m` / `10m` `100%`-saturation settings in generated scenario `README.md` files when they exceed [`SPEEDUP.md`](SPEEDUP.md) limits.

### Pattern 5: Metrics Miss Their Expected Bands in a Chamber of About `1 min`, but Not in a Longer One

- **Signature**: The run completes cleanly (`rc=0`, all workloads `finished`, expected eviction counts), yet `Section 5.1 AVG`, `Section 5.2` wait times, or `Section 5.4 EFFECTIVE SAT` are a few points to tens of points away from the scenario's documented values. Re-running the same scenario slower (`--speedup 0.5` or lower, or in a longer chamber window) moves the numbers towards the documented values.
- **Meaning**: **Fixed wall-clock costs that `--speedup` does not compress.** A chamber of around `1 min` may be acceptable for short sanity runs and basic checks, and—unless the test trace itself is very short—short chambers are useful only for coarse-grained tests rather than optimization or fine-tuning (see [`SPEEDUP.md`](SPEEDUP.md)). Measured in the self-test suite: (a) about `2s` of control-plane latency per admission wave (`Workload` creation, admission, gate removal, pod binding, Job status sync), which lengthens the makespan and so lowers `Section 5.4`; (b) the Job controller's pod-failure back-off (`10s` after the first failed pod, `20s` after the second) before a replacement pod is created; (c) Prometheus sampling: between two scrapes the report can only repeat the last sample. When the first successful scrape of Kueue lands within about a second after the replay starts, it still reads zero usage (Kueue publishes usage about `1s` after the first admissions), and `Section 5.1` holds that value for one full scrape interval. With a `10s` interval this reported `100%` as `73%` in a `37s` run, in about one in five documented-length validation runs, which is why `kueue-optimizer testrunner` scrapes every `2s` when the replay is planned to last at most `120s` and bounds the effect to about `2s`; (d) apiserver and controller load in scenarios with hundreds of workloads. `Section 5.2` `P50`/`P90` are interpolated from histogram buckets and can be off by one bucket; `AVG` is exact.
- **Remediation**: For optimization or fine-tuning on typical multi-hour traces, use `15m–30m` chambers at lower `--speedup` as detailed in [`SPEEDUP.md`](SPEEDUP.md). On inherently short self-test scenarios, re-run in a longer fresh chamber (e.g., `--speedup 0.5`, or a smaller value) and compare against the documented bands with waits divided by the slow-down factor. If `Section 5.1` alone is off and the chamber scraped every `10s` (explicit `--scrape-interval`, a reused chamber deployed at `10s`, or a replay planned for more than `120s` that finished early), re-run in a **fresh chamber** (without `--skip-chamber-deploy`) with `--scrape-interval 2s`. Do **not** pass `--scrape-interval 2s` with `--skip-chamber-deploy` on a reused `10s` chamber: Prometheus stays at `10s` while the post-run scrape wait (`WaitForPrometheusScrape`) shrinks from `15s` to `7s`, which can clip trailing metrics. Self-test scenarios for which this was measured carry a *Chamber length warning* block at the top of their `AGENTS.md` and `README.md` with the measured short-run and longer-run values.
