---
name: chamber-evaluation
description: >-
  Design, execute, and analyze isolated kueue-optimizer evaluation chambers
  using `deploy/scripts/testrunner.py` and `deploy/scripts/kueue_metrics_report.py`.
  Use this skill whenever running scenario replays (`testscenarios/*`), formulating
  falsifiable scheduling hypotheses, conducting controlled A/B or multi-arm experiments,
  calibrating time-compression (`--speedup`) and wall-clock budgets (`--duration`),
  or interpreting Sections 5.1–5.4 of the aggregated Kueue and physical saturation report.
---

# `kueue-optimizer` Evaluation Chamber & `testrunner.py` Methodology

This skill defines the standard engineering workflow for validating Kueue, Kubernetes scheduler, and workload behavior inside isolated **`kueue-optimizer` evaluation chambers** using `deploy/scripts/testrunner.py`, `deploy/scripts/chamber_common.py`, and `deploy/scripts/kueue_metrics_report.py`.

---

## 1. What a `kueue-optimizer` Chamber Is & How It Works

Each **`kueue-optimizer` chamber** (never called a `"KWOK chamber"`; use `KWOK` strictly for individual components such as `kwok-kube-apiserver`, `kwok-etcd`, `kwok-controller`, `kwok-registry`, KWOK `Stage` CRs, or simulated KWOK `Node`s) is a self-contained, ephemeral Kubernetes + Kueue control plane deployed into its own host-cluster namespace (`--namespace kueue-optimizer-chamber-<id>`):

- **Control-Plane Components**: Dedicated per-chamber in-memory container image registry (`kwok-registry`, `emptyDir: { medium: Memory, sizeLimit: 4Gi }` on `NodePort 30500 + port - 16443`), `kwok-etcd`, `kwok-kube-apiserver` (`v1.36.4`), `kwok-kube-controller-manager`, `kwok-kube-scheduler`, `kwok-controller` (simulating node heartbeats and timed pod execution via `Stage` CRs), `jobset-controller-manager`, `kueue-controller-manager` (Preemption-Based Fair Sharing enabled by default via `fairSharing.preemptionStrategies: [LessThanOrEqualToFinalShare, LessThanInitialShare]`, toggleable at deploy time via `--fair-sharing` / `--no-fair-sharing` [incompatible with `--skip-chamber-deploy`], plus `enableClusterQueueResources: true`), and `prometheus` scraping Kueue `/metrics` every `10s` by default (`testrunner.py` auto-selects `2s` on both single-chamber and MultiKueue scenario directories when the planned replay is `<= 120s`, neither `--scrape-interval` nor `PROMETHEUS_SCRAPE_INTERVAL` is set, and `--skip-chamber-deploy` is not used; reused chambers keep their deployed interval, and longer replays plus `demo.py`/`multikueue_demo.py` keep `10s`; see [`TESTRUNNER.md`](../../TESTRUNNER.md)). Every chamber namespace carries the ownership label `kueue-optimizer.gke.io/chamber: "true"`, which `deploy_chamber`, `stage_registry_only`, `cleanup_chamber`, and `make undeploy` verify strictly before applying to or deleting an existing namespace.
- **Deterministic Trace & Scenario Inputs** (per [`scraper/SCRAPER-SCHEMA.md`](../../scraper/SCRAPER-SCHEMA.md) and [`TESTRUNNER.md`](../../TESTRUNNER.md)):
  1. `infra.json` — Nodes (initial `t0` healthy and `NotReady` nodes plus dynamic post-`t0` `Node` `New`/`Update`/`Deleted` failure, `NoExecute` taint [respecting pod tolerations], recovery, and scale-up events), `Namespace`s, `RuntimeClass`es (`node.k8s.io/v1`), `PriorityClass`es (`scheduling.k8s.io/v1`, auto-synthesized when referenced by pods), optional declarative Kueue controller `Configuration` (`config.kueue.x-k8s.io/v1beta2` or `v1beta1`, configuring `fairSharing`, `admissionFairSharing`, `waitForPodsReady` [including `unscheduledTimeout` and `DisableWaitForPodsReady`], `featureGates`, `resources`, `manageJobsWithoutQueueName`, `managedJobsNamespaceSelector`, and scheduling-only `multiKueue` fields), `Topology` CRs, `ResourceFlavor`s, `Cohort`s, `WorkloadPriorityClass`es, `AdmissionCheck`s / `MultiKueueConfig`s / credential-free `MultiKueueCluster`s (ignored during single-chamber replay alongside `ClusterQueue` `admissionChecks` and `spec.managedBy: kueue.x-k8s.io/multikueue` stripping), `ClusterQueue`s (stripping external `admissionChecks` so queues activate cleanly, replaying dynamic post-`t0` quota/queue updates, and deferring queue/flavor/cohort `Deleted` events until dependent workloads finish), `LocalQueue`s, and `t0` / post-`t0` non-Kueue `Pod`s (including per-node out-of-scope unmanaged aggregates `infra-pods/unmanaged-pods-<node>` carrying `aggregatedPodCount`). Event envelopes also accept optional `clusterName`.
  2. `workflows.json` — Chronological workload arrivals, updates (including `Deployment` `ScaleUp`, `ScaleDown`, `Upgrade` via `kueue-optimizer.gke.io/template-hash`, `Paused`, and `Resumed`), cancellations/deletions (`Deleted`), and same-name re-creations (`JobSet`, `Job`, `Deployment` [with `restartPolicy: Always`, `kueue-optimizer.gke.io/long-running-pod: "true"`, and `t0` full/partial `readyReplicas` bootstrap], `LeaderWorkerSet` / `RayJob` / `RayCluster` [automatically translated into gang-scheduled `JobSet`s], `Pod`), preserving `creationTime` FIFO backlog order and dividing multi-wave `Job`/`JobSet` (`completions > parallelism`) workload durations by `ceil(completions / parallelism)`.
  3. `execution-time.json` — Indexed per-workload ground-truth execution durations (`FullExecution` and interrupted `PartialExecution` with `interruptionReason` in `Preempted | NodeFailure | PodsReadyTimeout | Evicted | Failed | Deleted | ScrapeEnded`, plus `--missing-duration-policy {impute,fallback,error}` peer-median imputation for never-admitted workloads). Interrupted-only workloads (`Preempted`, `NodeFailure`, `PodsReadyTimeout`, `Evicted`, `ScrapeEnded`) replay strictly longer than their interrupted recording via `--interrupted-duration-override`, `trueDurationSeconds`, `--interrupted-duration-multiplier`, `missingDurationMultiplier`, or the `1.5x` default (`1.0x` for `Failed`/`Deleted` unless overridden).
  4. Declarative `Configuration` & CLI Controller Overrides — Precedence is `CLI flags (and CLI-default env vars FAIR_SHARING_STRATEGIES, AFS_USAGE_HALF_LIFE, AFS_SAMPLING_INTERVAL, AFS_RESOURCE_WEIGHTS, KUEUE_FEATURE_GATES) > FAIR_SHARING env var (Fair Sharing toggle only) > scenario infra.json Configuration > chamber defaults`: `--fair-sharing` / `--no-fair-sharing`, `--fair-sharing-strategies`, `--admission-fair-sharing` / `--no-admission-fair-sharing`, `--afs-*`, `--wait-for-pods-ready-*`, and `--kueue-feature-gates` configure `controller_manager_config.yaml` (rejected with `--skip-chamber-deploy`; see [`TESTRUNNER.md`](../../TESTRUNNER.md#2-cli-flags--common-usage-recipes)) and automatically scale durations/timeouts/backoffs by `1 / --speedup` and clamp to `--duration`.
- **End-to-End Execution Pipeline**:
  1. Indexes `execution-time.json` and parses `infra.json` + `workflows.json` into a `ScenarioBundle` (printing the pre-flight infrastructure, queue, and workload outline).
  2. Deploys the isolated chamber in `--namespace` with auto-generated TLS PKI and opens local port-forwards (`--port <P>` for `kwok-kube-apiserver`, `19090 + (P - 16443)` by default for `prometheus` unless overridden via `--prometheus-port`, and `30500 + (P - 16443)` by default for the per-chamber in-memory image registry `svc/kwok-registry` unless overridden via `--registry-port`).
  3. If `--kueue-build-dir <dir>` or a local Docker image `--kueue-image <tag>` is provided, stages the per-chamber in-memory `kwok-registry` first, pushes the ad-hoc Kueue image into `localhost:<registry-port>/kueue:<tag>` (verifying the manifest `sha256` digest in RAM), and deploys `kueue-controller-manager` pulling directly over each worker node's loopback `NodePort`.
  4. Applies KWOK `Node`s and waits for all nodes to reach `Ready`, and when `--extension <path>` (`ChamberExtension`) is passed on a single-cluster chamber, deploys the extension `Deployment`s wired to `Secret/kwok-pki` (`KUBECONFIG=/etc/kubernetes/pki/kubeconfig`), installs extension CRDs/virtual manifests into `kwok-kube-apiserver`, preserves/attaches configured `AdmissionCheck`s onto scenario `ClusterQueue`s, and waits for those `AdmissionCheck`s to become `Active`.
  5. Applies base prerequisite CRs (`Namespace`, `RuntimeClass`, `Topology`, `ResourceFlavor`, `Cohort`, `WorkloadPriorityClass`), bootstraps any `t0`-admitted Kueue workloads as pre-admitted `PodGroup` `Workload`s (prefixed `t0pg-<owner>` when paired with a `workflows.json` parent so resubmitted controller `Workload` names never collide, coalescing native/scraped `PodGroup` member `Pod`s without duplication and synthesizing any partially unscheduled vanilla-K8s `t0` pods onto their `topologyAssignment` domains) + pre-bound member `Pod`s in their workload namespaces alongside non-Kueue `t0` pods in `--infra-pods-namespace infra-pods` (`kueue.x-k8s.io/exclude=true`), waits for all initial pods to reach `Running`, stamps fresh bootstrap transition times (finite `t0` pods carry `kueue-optimizer.gke.io/t0-completion-hold: "true"` until the replay clock starts, so their remaining lifetime is counted from replay `t=0`), and then applies `ClusterQueue`s and `LocalQueue`s so Kueue's `Cache.AddClusterQueue` loads initial quota, Cohort FairSharing, and TAS usage atomically before replay begins. If `--scrape-output-dir <dir>` is passed, `testrunner.py` attaches `cluster-scraper` (`--scrape-hash-names`, `--scrape-full-anonymization`, `--scrape-hash-all-labels`, `--scrape-allow-plain-labels`, `--scrape-hash-label-keys`, and `--scrape-dictionary-file` resolved relative to `cwd` outside `--scrape-output-dir` optional) right after queue activation and waits for its unified `t0` barrier before submitting arrivals.
  6. Replays `workflows.json` arrivals at `(raw_offset_sec / speedup)` in parallel batches up to `200`, polls completion and `t0` `PodGroup` preemption/GC every `min(--status-interval, 0.5s)` (`1.5s` floor when `>200` total workloads to keep apiserver list overhead low at `>1,000`-workload scale; dynamically re-submitting any preempted `t0` `PodGroup` parent workflow with `kueue-optimizer.gke.io/preempted-t0-resubmit: "true"` and waiting for finite `t0` `PodGroup`s while letting infinite `t0` workloads run until `--duration` or scheduled drain), flushes `cluster-scraper` if attached, executes `deploy/scripts/kueue_metrics_report.py` (clipping Gauge & Section `5.1` samples at `end_epoch` while querying cumulative Counters and Histograms through the post-run Prometheus flush `query_end`), and tears down the chamber cleanly inside a `try/finally` block (wiping all `tmpfs` registry pages in RAM on completion, and on error only when the current run created the namespace, unless `--no-cleanup` / `--keep` is set or `--skip-chamber-deploy` is used without `--cleanup-after`).

### 1.1 Per-Chamber In-Memory Container Registry (`kwok-registry`)

Every chamber namespace (`kueue-optimizer-chamber-<id>`) runs its own isolated OCI Distribution v2 registry (`deploy/base/registry.yaml`) backed strictly by kernel RAM (`emptyDir: { medium: Memory, sizeLimit: 4Gi }`, configurable via `--registry-memory-limit`) and exposed via `Service/kwok-registry` (`type: NodePort`, default `30500 + (port - 16443)` inside `30000..32767`).

**Mandatory rule:** All ad-hoc, patched, experimental, or custom-version Kueue controller images (and any other ad-hoc chamber container images) MUST be pushed into and served from the target chamber's in-memory registry (`kwok-registry`). Never push ad-hoc Kueue builds to shared external remote registries, never manually import images onto worker nodes, and never hardcode ad-hoc tags or `localhost:<port>/...` digests into `deploy/base/kueue.yaml`.

- **Single-command evaluation of local or source-built Kueue images**:
  ```bash
  # Evaluate a locally built Docker image inside an isolated chamber:
  python3 deploy/scripts/testrunner.py testscenarios/<scenario> \
    --namespace kueue-optimizer-chamber-exp1 --port 16451 \
    --kueue-image my-local-kueue:dev

  # Build Kueue from a source checkout, push to the chamber's RAM registry, and run:
  python3 deploy/scripts/testrunner.py testscenarios/<scenario> \
    --namespace kueue-optimizer-chamber-exp2 --port 16452 \
    --kueue-build-dir ./kueue
  ```
- **Standalone per-chamber registry management (`deploy/scripts/chamber_registry.py`)**:
  - `python3 deploy/scripts/chamber_registry.py status --namespace <ns> [--port <P>]` — inspect registry readiness, `NodePort`, live `tmpfs` RAM usage, and stored image tags/digests.
  - `python3 deploy/scripts/chamber_registry.py push <local-image> --namespace <ns> [--port <P>] [--tag <tag>] [--set-kueue]` — tag & push into the chamber's in-memory registry and optionally hot-swap `deployment/kueue-controller-manager`.
  - `python3 deploy/scripts/chamber_registry.py build-kueue <kueue-dir> --namespace <ns> [--port <P>] [--tag <tag>] [--set-kueue]` — build Kueue from source, push into the chamber's RAM registry, and optionally roll out `deployment/kueue-controller-manager`.
  - `python3 deploy/scripts/chamber_registry.py delete <repo:tag> --namespace <ns>` / `gc` — delete manifests and run `registry garbage-collect` to free `tmpfs` pages immediately.

---

## 2. What Can Be Checked in an Evaluation Chamber

Use the matrix below to choose or construct the right scenario(s) for any scheduling, quota, topology, or accounting question:

| Evaluation Dimension | Key Configuration / Mechanism | Primary Ground-Truth Signals |
| :--- | :--- | :--- |
| **Queueing Strategy & Backfilling** | `ClusterQueue.spec.queueingStrategy` (`StrictFIFO` vs `BestEffortFIFO`), CLI override `--strict-fifo` / `--best-effort-fifo` | `Sec 5.1` quota utilization jump when small jobs bypass HoL blocker; `Sec 5.2` tail vs median wait shift; `Sec 5.4` makespan & uninterrupted saturation |
| **Multi-Priority Queue Ordering** | `WorkloadPriorityClass` (`value`), non-preemptive priority ordering (`withinClusterQueue: Never`) | `Sec 5.2` strict priority monotonicity (`AVG(p-urgent) < AVG(p-high) < AVG(p-low)`); `Sec 5.3` `Total Evictions == 0` |
| **Intra-CQ Preemption & Timestamp Protection** | `preemption.withinClusterQueue`: `Never` vs `LowerPriority` vs `LowerOrNewerEqualPriority` (`V.CreationTimestamp > P.CreationTimestamp`) | `Sec 5.3` `InClusterQueue` preemption count & `Unique workloads evicted once` (zero ping-pong loops); `Sec 5.1 - Sec 5.4` preemption badput gap |
| **Cohort Borrowing, Lending Limits & Reclamation** | `cohortName`, `borrowingLimit`, `lendingLimit`, `reclaimWithinCohort` (`Any` vs `Never`), `borrowWithinCohort` priority threshold | `Sec 5.1` per-CQ usage (`> 100%` of nominal quota when borrowing, capped at `(nominal + borrowingLimit)/nominal`); `Sec 5.3` `InCohortReclamation` vs `0` |
| **Cohort Fair Sharing, Rule Selection & Admission Fair Sharing (`Configuration`)** | Declarative `kind: Configuration` in `infra.json` (or CLI `--fair-sharing` / `--no-fair-sharing` / `--fair-sharing-strategies` / `--admission-fair-sharing` / `--afs-*`), `Cohort` nominal quota + `ClusterQueue.spec.fairSharing.weight`, `ClusterQueue.spec.admissionScope.admissionMode: UsageBasedAdmissionFairSharing` | `Sec 5.3` `InCohortFairSharing` (`0` when globally disabled vs `LessThanOrEqualToFinalShare` protecting oversized incumbents vs full fallback); `Sec 1` `kueue_local_queue_admission_fair_sharing_usage` + `Sec 5.2` light-tenant queue jump under `AdmissionFairSharing` |
| **Topology-Aware Scheduling (TAS) & Node Failure Hot-Swap** | `Topology` hierarchy levels + `ResourceFlavor.spec.topologyName` + workload topology annotations (`required` / `preferred`); post-`t0` `Node` `Update` (`Ready=False`, `NoExecute`) / `Deleted` / `New`; `--kueue-feature-gates TASReplaceMultipleFailedNodes=true` | In-place TAS hot-swap (`Sec 5.3 Evictions == 0` when healthy spare exists in domain) vs `TASFailedNodeReplacementFailFast` `NodeFailures` eviction (`0` spares) |
| **`waitForPodsReady` & Interrupted Replay** | `--no-wait-for-pods-ready`, `--wait-for-pods-ready-timeout`, `--wait-for-pods-ready-recovery-timeout`, `--wait-for-pods-ready-unscheduled-timeout`, `--wait-for-pods-ready-block-admission`, `--interrupted-duration-multiplier`, `--interrupted-duration-override` | `DisableWaitForPodsReady=true` vs. scaled/clamped `PodsReadyTimeout` / `Deactivated` evictions (`Sec 5.3`); follower startup gating (`Sec 5.2`); `PartialExecution`-only replay strictly `> observed_partial` |
| **Multi-Resource Bottleneck Inversion** | Independent `cpu`, `memory` (binary IEC `Gi`), `pods`, and accelerator (`google.com/tpu`, `nvidia.com/gpu`) quotas & node capacities | `Sec 5.1` & `Sec 5.4` per-resource rows showing secondary resource bottleneck while accelerators remain underutilized |
| **Pod Resource Formula Edge Cases** | Kubernetes `resource.PodRequests`: `max(sum(containers) + sum(sidecars), max(init + sidecars listed before it))`, pod-level requests replacing that total for the resources they set (a missing one defaulted as for a created Pod), plus overhead, with `node.k8s.io/v1` `RuntimeClass` & `runtimeClassName` | Exact ratio agreement between `Sec 5.1` (Kueue admission accounting) and `Sec 5.4` (physical node saturation accounting) across all resource types |
| **Heterogeneous Multi-Role Workloads & Admission Guards** | Multi-`replicatedJobs` `JobSet` (e.g., CPU-only coordinator + accelerator workers); permanently `Inadmissible` oversized requests | `Sec 5.4` per-resource accounting across heterogeneous roles; `Unadmitted: <N> [<M> pods]` vs `Excluded: 0` when oversized jobs do not starve valid jobs |
| **Initial `t0` Cluster State & Scraped Trace Replay** | Pre-existing `t0` pods in `infra-pods` (`kueue.x-k8s.io/exclude=true`); multi-queue traces scraped via `scraper/` | Execution Summary `Initial Infra Pods: K`; `Sec 5.4` `Initial Infra Pods: K` + full physical cluster saturation; end-to-end throughput & wait distributions |

---

## 3. Recommended Duration Budget (Short Scenarios vs. Compressed Traces)

Choose the chamber length by scenario type (add `~45s–90s` per chamber for control-plane rollout and teardown):

| Scenario type | `--speedup` | Active wall-clock window | Replicates per arm |
| :--- | :---: | :---: | :---: |
| Short synthetic scenario or self-test (`30s–180s` raw span) | `1` (up to `2x–5x`) | `1–5 minutes` | `1` |
| Compressed multi-hour trace, decision-grade comparison | `18x–24x` (`15x–18x` for short or bursty jobs) | `15m–20m` for a `6h` trace | `3` |
| Compressed multi-hour trace, screening for large differences (`>= 10 pp`) | `<= 36x` | `10m` for a `6h` trace | `2–3` |
| Wiring or smoke check only | `> 72x` | `< 5m` | `1` |

[`SPEEDUP.md`](../../SPEEDUP.md) is the canonical reference for the compressed-trace rows. It lists the measured bias and run-to-run spread, the trace-content limits, host-cluster parallelism, post-run sanity checks, and the timers that `--speedup` does not scale. Do not use a chamber shorter than `10` minutes, or faster than the screening limit, for a quantitative comparison of a compressed trace. Replays are not deterministic. Run the replicates in the table, report the spread next to the mean, and treat a difference inside the run-to-run spread as inconclusive.

1. **Always inspect the scenario timeline first (zero-cost offline check)**:
   ```bash
   python3 deploy/scripts/testrunner.py testscenarios/demo --dry-run
   ```
   Inspect `Total Scraped Span`, `Active Execution Span`, `Execution Durations` (`min`, `p50`, `avg`, `p90`, `max`), and total workflows/pods.
2. **How to choose `--speedup` and `--duration`**:
   - **Short synthetic scenarios (`30s–180s` raw span)**: Run at native **`--speedup 1`** (or modest `2x–5x` speedup) so compressed pod runtimes remain well above Kubernetes reconciliation latency (`~0.5s–1.2s`).
   - **Medium & large traces (`10 min` to multi-hour raw span)**: Use the largest `--speedup` that the trace-content limits in [`SPEEDUP.md`](../../SPEEDUP.md) allow for your goal. Set `--duration` to the arrival window divided by `--speedup`. Do not blindly copy the fixed `5m` / `10m` `100%`-saturation settings from a generated scenario `README.md` when they exceed those limits. Keep the compressed harmonic-mean job duration at or above `25s` for decision-grade runs (`15s` for screening).
   - **Scenarios with intentionally non-completing / `Inadmissible` / infinite backlog workloads**: Always pass an explicit `--duration <sec>` so `testrunner.py` terminates deterministically.
3. **Know what a chamber of about `1 min` cannot resolve**: some wall-clock costs do not shrink with `--speedup` — about `2s` of control-plane latency per admission wave, the Job controller's `10s` pod-failure back-off, and Prometheus sampling (between two scrapes `Sec 5.1` repeats the last sample, so a sample taken just after the replay starts is held for a whole interval: with `10s` this reported `100%` as `73%` in a `37s` run). `testrunner.py` therefore scrapes every `2s` on both single-chamber and MultiKueue scenario directories when the replay is planned to last at most `120s`, neither `--scrape-interval` nor `PROMETHEUS_SCRAPE_INTERVAL` is set, and `--skip-chamber-deploy` is not used; reused chambers (`--skip-chamber-deploy`) keep whatever interval they were deployed with, and longer replays (`> 120s`) keep `10s`. **Never pass `--scrape-interval 2s` with `--skip-chamber-deploy` on a reused `10s` chamber**: Prometheus stays at `10s` while `wait_for_prometheus_scrape` shrinks `max_wait` from `15s` to `7s`, clipping trailing metrics. When a short run misses a documented band, re-run slower (`--speedup 0.5` or lower) in a fresh chamber before concluding anything (dividing waits by the slow-down factor when comparing), or re-run in a **fresh chamber** with `--scrape-interval 2s` if the earlier run scraped at `10s`. Self-test scenarios for which this was measured carry a *Chamber length warning* block at the top of their `AGENTS.md` and `README.md` (see [`TESTRUNNER.md`](../../TESTRUNNER.md#pattern-5-metrics-miss-their-expected-bands-in-a-chamber-of-about-1-min-but-not-in-a-longer-one)).

---

## 4. Scientific Validation Workflow: Hypotheses & Controlled A/B Testing

Follow this 5-step protocol for every investigation, bug fix, scheduler tuning experiment, or feature validation:

### Step 1: Formulate Explicit, Falsifiable Hypotheses *Before* Launching
1. **Primary Hypothesis**: Exact expected directional and quantitative shift across `Sections 5.1–5.4`.
2. **Conservation & Sanity Invariants**:
   - `Workloads Status`: `admitted + pending + finished == total_submitted_top_level_workloads`.
   - `KWOK Pods Status`: `failed == 0` (unless the scenario injects node or pod failures: a pod lost to a simulated node failure stays `Failed`, and `Sec 5.4` still counts its workload as completed when the replacement pod finishes).
   - `Sec 5.4`: `Qualifying Workloads + Excluded + Admitted (pending pods) + Unadmitted == total_top_level_kueue_workloads`.

### Step 2: Enforce Strict Chamber Isolation per Run / Arm (Mandatory)
- **Never** run two scenarios or A/B arms back-to-back in the same chamber via `--skip-chamber-deploy`.
- Always give every scenario / arm its own **unique host namespace and unique local port**:
  ```bash
  # Control Arm A (isolated chamber + port 16401 -> Prometheus port 19048)
  python3 deploy/scripts/testrunner.py testscenarios/<arm-a> \
    --namespace kueue-optimizer-chamber-arm-a \
    --port 16401 \
    --speedup 10 \
    --duration 300s

  # Treatment Arm B (isolated chamber + port 16402 -> Prometheus port 19049)
  python3 deploy/scripts/testrunner.py testscenarios/<arm-b> \
    --namespace kueue-optimizer-chamber-arm-b \
    --port 16402 \
    --speedup 10 \
    --duration 300s
  ```

### Step 3: Change Exactly One Independent Variable per A/B Pair
Hold `infra.json`, `workflows.json`, `execution-time.json`, `--speedup`, `--duration`, and `--scrape-interval` (pass it explicitly when the two arms could fall on different sides of the `120s` auto-selection threshold) constant across `Arm A` and `Arm B`, varying only the single policy or Kueue image under test.

### Step 4: Execute Chambers in Parallel & Guarantee Cleanup
Run up to **`8` total concurrent isolated chambers** across single-cluster and MultiKueue runs on distinct `--namespace` and `--port` values (each chamber requests `6,885m` / `6.89 vCPU` and `10,366Mi` / `10.12 GiB` under `--resource-profile default`, or `750m` / `0.75 vCPU` and `1,216Mi` / `1.19 GiB` under `--resource-profile small` for `kind` / constrained hosts; see [`DETAILS.md#prerequisites`](../../DETAILS.md#prerequisites)), and wrap runs so chamber namespaces are always cleaned up (`kubectl delete ns <ns> --ignore-not-found`).

### Step 5: Cross-Examine Sections `5.1`–`5.4`
> **Time-scale rule for all published reports:** Always scale **every** reported time value — evaluation windows, throughput/completion intervals (for example, `"Completed Workloads (in 6h)"`, not `"(in 10 min)"`), admission wait times (`P50`/`P90`/`P99`/`AVG`/`MAX`), execution durations, makespans, timeouts/backoffs, and effective controller time parameters (such as `AdmissionFairSharing` half-life and sampling interval) — back to **original (uncompressed) trace time** (`raw_chamber_time × speedup`, so `1s` at `--speedup 20` is reported as `20s`, and a `10m` run at `--speedup 36` is a `6h` window). Keep compressed chamber wall-clock time strictly for wall-clock CLI flags (`--duration`, `--scrape-interval`, `--speedup`), host-cluster runtime-budget notes, and simulation-fidelity discussions (clearly labeled as wall-clock chamber time). By contrast, controller-timer CLI flags (`--afs-usage-half-life`, `--afs-sampling-interval`, `--wait-for-pods-ready-*`, `--worker-lost-timeout`, `--multikueue-gc-interval`) already take **original trace time** and are scaled by `1 / --speedup` by `testrunner.py` — do **not** pre-divide them or re-multiply them when reporting (check `--dry-run` output for any lower floor clamp).

1. **`Section 5.1` — ClusterQueue & Cohort Quota Utilization**: Inspect aggregate and per-queue/cohort `P50 / P90 / P99 / AVG` and `AVG USED / QUOTA`.
2. **`Section 5.2` — Wait Time Across All ClusterQueues per Workload Priority**: Compare `P50`, `P90`, `P99`, `AVG`, and `ADMISSIONS` (total admission observations, including re-admissions) across priority classes, reported in **original (uncompressed) trace time** (`raw_chamber_wait × speedup`). State the `--speedup` factor next to the table and note that very small raw waits (`~1–2s` wall clock) contain uncompressed controller/scheduler reconciliation lag that scales linearly when multiplied by `speedup`. (Optionally note raw chamber seconds in parentheses in detailed audit tables when cross-referencing Prometheus stdout.)
3. **`Section 5.3` — Total Evictions and Reclaims**: Cross-check `Total Evictions` vs `Unique workloads evicted once` and separate `InClusterQueue`, `InCohortReclamation` / `InCohortReclaimWhileBorrowing` reclaims, `FairSharing`, and `ConfigurablePreemption` reasons.
4. **`Section 5.4` — Effective Uninterrupted Physical Cluster Saturation**: Compare `Sec 5.4 EFFECTIVE SAT` against `Sec 5.1 AVG`; in heavy preemption runs, `Sec 5.1 - Sec 5.4` measures wasted compute (badput) from aborted executions.
5. **Post-Run Hygiene**: Confirm `kubectl get ns -l kueue-optimizer.gke.io/chamber=true` returns no leftover chambers across any prefix, and run `make test` (or `make check`) when modifying scripts.

### Step 6: Stage the Experiment Under `my-experiments/`
Save local captured traces in the gitignored [`my-scrapes/`](../../my-scrapes/README.md) workspace (and any confidential `--dictionary-file` outside the trace directory, e.g. in `my-experiments/`). Stage every new experiment's reports, pinned `config/versions.env`, `SETUP.md`, deployable YAML `artifacts/`, and self-contained patches under `my-experiments/<YYYYMMDD>-<short-kebab-slug>/` (also gitignored) following [`my-experiments/AGENTS.md`](../../my-experiments/AGENTS.md) and [`my-experiments/_template/`](../../my-experiments/_template/README.md). The tracked top-level `experiments/` directory holds curated, generic public examples following that same standard — keep staging new work under `my-experiments/` unless the user asks otherwise.

---

## 5. Multi-Cluster / MultiKueue Evaluations Across Chambers

When testing **MultiKueue** scheduling across `1` management chamber and `N` worker chambers — either via `deploy/scripts/testrunner.py` (which auto-detects multi-cluster scenario directories containing `management/infra.json` and worker subdirectories such as `testscenarios/self-test-multikueue/`) or via `deploy/scripts/multikueue_demo.py` and `deploy/scripts/multikueue_metrics_report.py` — follow [`skills/multikueue-chambers/SKILL.md`](../multikueue-chambers/SKILL.md) for cross-chamber `external-kubeconfig` wiring, per-chamber port offsets, synchronized `t0` bootstrapping, and fleet-wide worker metric aggregation.
