---
name: multikueue-chambers
description: >-
  Spin up, connect, operate, and aggregate statistics across a MultiKueue
  federation of isolated kueue-optimizer chambers (1 management chamber + N worker
  chambers) using `./bin/kueue-optimizer multikueue-demo`, `pkg/chamber`, and
  `./bin/kueue-optimizer multikueue-metrics`. Use whenever setting up or
  testing MultiKueue job dispatching across management and worker clusters,
  verifying cross-chamber kubeconfig connectivity, submitting custom JobSets
  through a management LocalQueue to worker chambers, or aggregating worker
  fleet metrics.
---

# MultiKueue Multi-Chamber Federation (`kueue-optimizer`)

This skill defines how to deploy, wire together, operate, and evaluate **MultiKueue across multiple isolated `kueue-optimizer` chambers** (`1` management chamber + `N` worker chambers) running concurrently in the same host Kubernetes cluster using `./bin/kueue-optimizer` (built via `make build-cli`).

---

## 1. Federation Topology & Cross-Chamber Networking

Every **`kueue-optimizer` chamber** runs a complete virtual control plane in its own host namespace (carrying ownership label `kueue-optimizer.gke.io/chamber: "true"`). By assigning distinct sequential namespaces and local port-forwards, `1` management chamber connects cleanly to `N` worker chambers over host-cluster Kubernetes Service DNS:

| Role | Default Host Namespace | Default Ports (`base=16443`) | Virtual Cluster Responsibilities |
| :--- | :--- | :--- | :--- |
| **Management (`mgr`)** | `kueue-optimizer-mk-mgr` | API `16443`, Prom `19090`, Reg `30500` | Holds worker `external-kubeconfig` `Secret`s in `kueue-system`, `MultiKueueCluster`s, `MultiKueueConfig`, `AdmissionCheck` (`kueue.x-k8s.io/multikueue`), fleet `ClusterQueue` (`nominalQuota = sum(workers)` + `admissionChecksStrategy`), `LocalQueue`, and accepts submitted `JobSet`s |
| **Worker `i` (`1..N`)** | `kueue-optimizer-mk-worker-01..NN` | API `16443+i`, Prom `19090+i`, Reg `30500+i` | Hosts simulated KWOK `Node`s (`8 x 4` CPU / `16Gi` each by default), mirrored `Namespace` (`ai-lab`) + `LocalQueue` (`ai-lab-lq`), worker `ResourceFlavor`, worker `ClusterQueue` (`nominalQuota = single-worker capacity`, no MultiKueue `AdmissionCheck`), and executes dispatched `JobSet`s + `Pod`s |

### How Cross-Chamber Connectivity Works Automatically

1. **TLS SANs & Internal `external-kubeconfig`**: At deploy time (`pkg/chamber/pki.go`), every chamber's `Secret/kwok-pki` signs its `kwok-kube-apiserver` certificate in pure Go with SANs covering `kwok-kube-apiserver.<chamber-namespace>.svc` and `.svc.cluster.local`, and generates an `external-kubeconfig` (`certificate-authority-data` + mTLS `client-certificate-data` / `client-key-data`) pointing to `https://kwok-kube-apiserver.<chamber-namespace>.svc:6443`.
2. **Management Secrets & MultiKueue CRs**: `kueue-controller-manager` in the management chamber reconciles `MultiKueueCluster` CRs by reading the referenced `Secret` (key `kubeconfig`) from namespace `kueue-system` inside the management virtual cluster (`pkg/chamber/multikueue_ops.go`).
3. **Installed-CRD Framework Scoping**: MultiKueue requires establishing remote API watches on every worker cluster for all enabled `integrations.frameworks`. Because `kueue-optimizer` chambers install core workload APIs and `JobSet` CRDs (without external CRDs such as `TrainJob`, `RayCluster`, or `LeaderWorkerSet`), `CreateMultiKueueFederation` configures `schema.ChamberInstalledIntegrationFrameworks` (`batch/job`, `jobset.x-k8s.io/jobset`, `pod`, `deployment`, `statefulset`) in each chamber's rendered `controller_manager_config.yaml` while leaving single-chamber defaults untouched.
4. **Workload Dispatch Requirements (`kueue.sigs.k8s.io` MultiKueue Contract)**:
   - Every worker chamber MUST define the **same workload `Namespace`** (e.g., `ai-lab`) and **same `LocalQueue` name** (e.g., `ai-lab-lq`) as the management chamber.
   - Each single `JobSet` MUST fit within at least one individual worker cluster's node & ClusterQueue capacity (the management `ClusterQueue` quota sums fleet capacity, while each worker `ClusterQueue` enforces that worker's local capacity).
   - Submitted `JobSet`s do not need a manual `managedBy` override when targeting a MultiKueue-backed `LocalQueue`: Kueue's `mjobset.kb.io` webhook defaults `spec.managedBy: kueue.x-k8s.io/multikueue` on creation.
   - When a remote `Workload` finishes on a worker chamber, MultiKueue syncs `Finished=True` (and keeps `status.clusterName` populated) on the management `Workload`, then deletes the finished remote `Workload`/`JobSet`/`Pod` from the worker cluster.

---

## 2. Spin Up & Wire 1 Management + N Worker Chambers

### Option A: Single-Command Setup (`--setup-only`) for Custom Experiments

Use `--setup-only` to deploy all `1 + N` chambers in parallel, configure nodes/queues on workers, connect all workers to management, verify `Active=True` connectivity, and keep the chambers running so you can submit custom `JobSet`s to the management cluster:

```bash
make build-cli

# Deploy & connect 1 management chamber + 3 worker chambers (8 x 4 CPU nodes each):
./bin/kueue-optimizer multikueue-demo \
  --setup-only \
  --workers 3 \
  --nodes 8 \
  --node-cpu 4 \
  --node-memory-gb 16 \
  --namespace-prefix kueue-optimizer-mk \
  --base-port 16443

# Or via Make:
make multikueue-setup WORKERS=3 NODES=8
```

Verify connectivity and inspect the management & worker clusters. Because `multikueue-demo --setup-only` (and `testrunner --no-cleanup`) calls `federation.Close()` on exit, it closes its background `kubectl port-forward` processes when the command finishes — **restart `make port-forward` for each chamber you want to reach locally** (in separate terminals) before running `kubectl`:

```bash
# 1. Restart API-server port-forwards for management (and any worker you inspect locally):
make port-forward NAMESPACE=kueue-optimizer-mk-mgr LOCAL_APISERVER_PORT=16443
# (in another terminal, if inspecting worker-01 directly):
make port-forward NAMESPACE=kueue-optimizer-mk-worker-01 LOCAL_APISERVER_PORT=16444

# 2. Check MultiKueueClusters (Active=True, Reason=Active, Message=Connected), AdmissionCheck, and ClusterQueue:
kubectl --kubeconfig=kwok-kueue-optimizer-mk-mgr.kubeconfig \
  get multikueueclusters,multikueueconfigs,admissionchecks,clusterqueues

# 3. Check worker nodes and worker ClusterQueue:
kubectl --kubeconfig=kwok-kueue-optimizer-mk-worker-01.kubeconfig get nodes,clusterqueues
kubectl --kubeconfig=kwok-kueue-optimizer-mk-worker-01.kubeconfig -n ai-lab get localqueues

# 4. Submit any JobSet to the management cluster and watch MultiKueue push it to a worker:
kubectl --kubeconfig=kwok-kueue-optimizer-mk-mgr.kubeconfig apply -f my-jobset.yaml
kubectl --kubeconfig=kwok-kueue-optimizer-mk-mgr.kubeconfig -n ai-lab get jobsets,workloads -w
```

### Option B: Programmatic Go API (`pkg/chamber`)

For Go test harnesses or custom federation tools inside this repository, import `github.com/gke-labs/kueue-optimizer/pkg/chamber`:

```go
topology, err := chamber.BuildMultiKueueTopology(chamber.MultiKueueTopologyOptions{
    WorkerCount:    3,
    NodesPerWorker: 8,
    NodeCPU:        4,
    NodeMemoryGB:   16,
})
federation, err := chamber.CreateMultiKueueFederation(topology, chamber.CreateMultiKueueFederationOptions{})
defer federation.Close()

workerNodes := make(map[string][]map[string]any, len(topology.Workers))
for _, w := range topology.Workers {
    nodes, _ := chamber.BuildWorkerChamberManifests(topology, w)
    workerNodes[w.ClusterName] = nodes
}

_, err = chamber.DeployMultiKueueFederation(ctx, federation, chamber.DeployFederationOptions{
    WorkerInitialNodes: workerNodes,
})
defer federation.CleanupChambers(ctx, true, 0)

conn, err := chamber.ConfigureMultiKueueFederation(ctx, federation, chamber.ConfigureFederationOptions{})
// Submit JobSets via federation.Manager.ApplyManifestsParallel(...)
// Monitor dispatch across workers via chamber.QueryMultiKueueStatus(ctx, federation, ...)
```

---

## 3. Run `kueue-optimizer multikueue-demo` & Aggregate Worker Statistics

### Synthetic MultiKueue Demo (`3` Workers × `8 × 4` CPU Nodes, `60` JobSets)

```bash
# Preview generated topology, MultiKueue CRs, worker nodes, and 60 JobSets offline:
./bin/kueue-optimizer multikueue-demo --dry-run

# Run full end-to-end MultiKueue demo (spins up 1 manager + 3 workers, submits 60 JobSets to manager,
# watches execution across workers, aggregates worker + manager stats, and cleans up):
./bin/kueue-optimizer multikueue-demo

# Or via Make (customizing worker count, nodes, or JobSets):
make multikueue-demo WORKERS=3 NODES=8 JOBSETS=60
```

Customizing images or cluster scale:

```bash
# Test a custom Kueue image on manager only vs. all chambers (pushed to each chamber's kwok-registry):
./bin/kueue-optimizer multikueue-demo --manager-kueue-image my-kueue:dev --workers 3 --jobsets 60
./bin/kueue-optimizer multikueue-demo --kueue-build-dir ./kueue --workers 3 --jobsets 60
```

### Standalone Worker Statistics Aggregation (`./bin/kueue-optimizer multikueue-metrics`)

When running workloads manually against an active `--setup-only` or `--no-cleanup` federation, record `start_epoch` before submitting and `end_epoch` once workloads finish, then aggregate statistics across all worker chambers and the management chamber.

> **Port-forwarding requirement for Section 5:** `kueue-optimizer multikueue-metrics` auto-port-forwards each chamber's Prometheus when `--*-prometheus-url` is omitted, **but** Section 5 physical saturation fetches live `Node`/`Workload`/`Pod` snapshots via `client-go` using each chamber's `./kwok-<ns>.kubeconfig`. Because `--setup-only` / `--no-cleanup` stops API-server port-forwards on exit, either keep `make port-forward` running for the management and every worker chamber (`NAMESPACE=<ns> LOCAL_APISERVER_PORT=<port>`) before invoking `kueue-optimizer multikueue-metrics`, or supply pre-captured `--manager-snapshot-json` and `--worker-snapshot-jsons` — otherwise snapshot fetches fail silently and Section 5 reports empty saturation.

```bash
# Ensure `make port-forward` is active for mgr and each worker (or pass --*-snapshot-json):
./bin/kueue-optimizer multikueue-metrics \
  --namespace-prefix kueue-optimizer-mk \
  --workers 3 \
  --workload-namespace ai-lab \
  --start-epoch <START_EPOCH> \
  --end-epoch <END_EPOCH> \
  --json-out /tmp/multikueue-stats.json
```

Report sections produced:
1. **Section 1 — MultiKueue Dispatch & Per-Worker Load Balance**: per-worker dispatched (`multikueue_workloads_dispatched_total`), manager-admitted (`multikueue_workloads_admitted_total`), worker-admitted (`kueue_admitted_workloads_total`), worker-finished (`kueue_finished_workloads_total`), evictions, percentage `SHARE`, and min/avg/max skew across workers. Because `WRK ADMITTED` includes speculative `AllAtOnce` worker admissions later deleted by MultiKueue, `SHARE` and min/avg/max skew use manager-confirmed admissions (`MGR ADM`, falling back to `WRK FINISHED`, then `WRK ADMITTED`) when available.
2. **Section 2 — Aggregated Worker & Management ClusterQueue & Cohort Quota Utilization**: aligns timestamps across all worker Prometheus instances onto a shared step grid, reporting `Worker Fleet Total (All)`, per-queue distribution (`Worker ClusterQueues (Per-CQ, n=N)`), and per-worker rows (`Worker: <cluster>/<cq>`), followed by **Section `2b` — Management Cluster ClusterQueue & Cohort Quota Utilization** (JSON key `managerQuotaRows`) whenever management quota series are recorded.
3. **Section 3 — Aggregated Wait & Execution Latency Across Workers & Manager**: merges worker histogram delta buckets (`3a` worker admission wait `kueue_admission_wait_time_seconds`, `3b` worker execution time `kueue_execution_time_seconds`, and `3c` per-worker admission wait) alongside `3d` management MultiKueue dispatch wait (`kueue_admission_checks_wait_time_seconds`) and management total admission wait (`kueue_admission_wait_time_seconds`, JSON key `managerAdmissionWait`). When publishing experiment reports under `my-experiments/` (or tracked `experiments/` for curated public examples), scale **all** reported times, durations, evaluation windows, throughput intervals (e.g., completions over the original `6h` trace window rather than `10m` wall clock), and effective controller timers back to original (uncompressed) trace time (`raw_chamber_time × speedup`); reserve compressed wall-clock time strictly for wall-clock CLI flags (`--duration`, `--scrape-interval`, `--speedup`), chamber runtime budgets, and `--speedup` fidelity notes. Note that controller-timer CLI flags (`--afs-usage-half-life`, `--afs-sampling-interval`, `--wait-for-pods-ready-*`, `--worker-lost-timeout`, `--multikueue-gc-interval`) already accept original trace time and are divided by `--speedup` by `kueue-optimizer testrunner` — do not pre-divide them.
4. **Section 4 — Aggregated Worker & Management Evictions, Reclaims & Preemptions**: sums `kueue_evicted_workloads_total`, `kueue_evicted_workloads_once_total`, and `kueue_preempted_workloads_total` across all workers (fleet total, per-worker table, and label breakdown) plus **Section `4b` — Management Cluster Evictions, Reclaims & Preemptions** (`managerEvictionsSummary` / `managerEvictionsBreakdown`).
5. **Section 5 — Fleet & Per-Worker Effective Uninterrupted Physical Saturation**: combines each worker's physical KWOK `Node` capacities with live worker workloads/pods AND manager `Workload`s matched by `status.clusterName` (recovering workloads that MultiKueue deleted from worker clusters upon completion without double-counting live workloads).

### Scraping Management & Worker Federation Traces (`cluster-scraper`)

When capturing traces from a live MultiKueue federation (`scraper/`), pass `--cluster-name` per cluster (`management`, `worker-01`, ...) and `--kueue-namespace` if Kueue runs outside `kueue-system`. `cluster-scraper` scrapes `AdmissionCheck`, `MultiKueueConfig`, credential-free `MultiKueueCluster` (worker cluster name and sanitized metadata only — `spec.clusterSource` and `.status` are stripped, and Secrets, ClusterProfiles, tokens, and connection ConfigMaps are never read), scheduling-only `Configuration.multiKueue`, and cross-cluster workload linkage (`workloadName`, `prebuiltWorkloadName`, `assignedClusterName`, `nominatedClusterNames`, `multiKueueOrigin`, `multiKueueOriginUID`), while scoping `Namespace`/`LocalQueue`/workflow/per-pod output to Kueue's `managedJobsNamespaceSelector` and aggregating out-of-scope running pods per node into `infra-pods/unmanaged-pods-<node>` records with `aggregatedPodCount` per [`scraper/SCRAPER-SCHEMA.md`](../../scraper/SCRAPER-SCHEMA.md).

If scraping chambers left alive by `--setup-only` or `--no-cleanup`, restart `make port-forward` for each target chamber first (e.g., `make port-forward NAMESPACE=kueue-optimizer-mk-mgr LOCAL_APISERVER_PORT=16443` and `NAMESPACE=kueue-optimizer-mk-worker-01 LOCAL_APISERVER_PORT=16444`):

```bash
./scraper/cluster-scraper --kubeconfig kwok-kueue-optimizer-mk-mgr.kubeconfig --cluster-name management --output-dir ./traces/mgr
./scraper/cluster-scraper --kubeconfig kwok-kueue-optimizer-mk-worker-01.kubeconfig --cluster-name worker-01 --output-dir ./traces/worker-01
```

### Replaying Multi-Cluster Scenarios with `kueue-optimizer testrunner` (`testscenarios/self-test-multikueue/`)

Pass any multi-cluster scenario directory (containing `management/infra.json` plus `2`–`4` worker subdirectories such as `testscenarios/self-test-multikueue/mk01-...`) directly to `./bin/kueue-optimizer testrunner`. It automatically detects MultiKueue layout, deploys `1 + N` isolated `kueue-optimizer` chambers, accepts `--base-prometheus-port` and `--base-registry-port` aliases matching `kueue-optimizer multikueue-demo`, bootstraps `t0` paired workloads/pods across management and workers, replays timed arrivals/outages/node failures, optionally captures synchronized scrapes (`--scrape-output-dir` alongside `--scrape-hash-names`, `--scrape-full-anonymization`, `--scrape-hash-all-labels`, `--scrape-allow-plain-labels`, `--scrape-hash-label-keys`, plus optional per-cluster `--scrape-dictionary-file` resolved relative to `cwd` outside `--scrape-output-dir` as `<stem>.<cluster><suffix>`), and reports fleet + per-worker metrics (`--metrics-json-out`).

- **Prometheus scrape interval**: Just like single-chamber runs, `kueue-optimizer testrunner` auto-selects `2s` scraping on MultiKueue scenario directories when the planned replay is `<= 120s`, neither `--scrape-interval` nor `PROMETHEUS_SCRAPE_INTERVAL` is explicitly set, and `--skip-chamber-deploy` is not used (longer replays and `kueue-optimizer multikueue-demo` keep `10s`; reused chambers keep their deployed interval).

```bash
./bin/kueue-optimizer testrunner \
  testscenarios/self-test-multikueue/mk30-fullstack-4w-scraper-hash-and-failures \
  --namespace-prefix mk30 --base-port 16740 --speedup 2 --no-skip-initial-offset \
  --scrape-output-dir /tmp/mk30-scrape --scrape-hash-names \
  --metrics-json-out /tmp/mk30-report.json

# Tear down chambers left by --no-cleanup or an interrupted run (pass the scenario path, same prefix, and base port):
./bin/kueue-optimizer testrunner --cleanup \
  testscenarios/self-test-multikueue/mk30-fullstack-4w-scraper-hash-and-failures \
  --namespace-prefix mk30 --base-port 16740

# Verify the 30-scenario MultiKueue self-test suite and all per-cluster READMEs are in sync:
make self-tests-multikueue-check
```

For full CLI flags, controller-config precedence, `--no-cleanup` port-forwarding, and MultiKueue replay limitations, see the canonical guide in [`TESTRUNNER.md`](../../TESTRUNNER.md#multikueue-scenario-directories-differences-from-single-chamber-runs).

---

## 4. Host Resource Sizing, Cleanup & Troubleshooting

- **Host Cluster Resource Budget**: Each `kueue-optimizer` chamber requests exact **`6,885m` (`6.89 vCPU`)** and **`10,366Mi` (`10.12 GiB`)** under `--resource-profile default` (`1` manager + `3` workers = `4` chambers = `27.54 vCPU` / `40.49 GiB` requested), or **`750m` (`0.75 vCPU`)** and **`1,216Mi` (`1.19 GiB`)** under `--resource-profile small` for local `kind` / CI host clusters (see [`DETAILS.md#prerequisites`](../../DETAILS.md#prerequisites)). Keep at most **`8` total concurrent active chambers** across single-cluster and MultiKueue runs within host allocatable CPU/memory.
- **Registry Port Range**: Ensure **both** Kubernetes `NodePort` bounds hold: `30000 <= 30500 + (base_port - 16443)` and `30500 + (base_port - 16443) + workers <= 32767` so every chamber receives a unique `NodePort` for `svc/kwok-registry`.
- **Local Workspaces (`my-scrapes/` & `my-experiments/`)**: Store local multi-cluster captures in gitignored [`my-scrapes/`](../../my-scrapes/README.md) (with per-cluster `--scrape-dictionary-file` outputs placed outside `--scrape-output-dir`, e.g. in `my-experiments/`), and stage multi-cluster experiment reports, configs, and patches under `my-experiments/<YYYYMMDD>-<short-kebab-slug>/` following [`my-experiments/AGENTS.md`](../../my-experiments/AGENTS.md).
- **Mandatory Post-Run Hygiene**:

  ```bash
  # Tear down federation chambers if left running (--setup-only / --no-cleanup):
  ./bin/kueue-optimizer multikueue-demo --cleanup \
    --namespace-prefix kueue-optimizer-mk --workers 3 --base-port 16443
  # Or when custom namespaces were used:
  ./bin/kueue-optimizer multikueue-demo --cleanup --workers 3 \
    --manager-namespace <mgr-ns> --worker-namespaces <w1-ns>,<w2-ns>,<w3-ns>
  # Or via Make:
  make multikueue-demo-clean WORKERS=3
  # Verify zero leftover chambers across all prefixes (including custom prefixes like mk01..mk30):
  kubectl get ns -l kueue-optimizer.gke.io/chamber=true
  ```

| Symptom | Likely Cause | Fix |
| :--- | :--- | :--- |
| `MultiKueueCluster` `Active=False` (`no matches for kind ...`) | Manager `integrations.frameworks` enabled a CRD (`TrainJob`, `RayCluster`, `LeaderWorkerSet`) not installed in worker chambers | Use `schema.ChamberInstalledIntegrationFrameworks` via `CreateMultiKueueFederation` / `ChamberManagerOptions{KueueIntegrationsFrameworks: ...}` |
| `MultiKueueCluster` `Active=False` (`ClientConnectionFailed`) | Secret `kubeconfig` missing/malformed or points to `127.0.0.1` instead of service DNS | Confirm worker `external-kubeconfig` targets `https://kwok-kube-apiserver.<worker-ns>.svc:6443` and Secret key is `kubeconfig` in `kueue-system` |
| Workloads admitted on manager then stuck / evicted remotely | Missing mirrored `Namespace` or `LocalQueue` name mismatch on worker | Ensure worker chamber defines identical `--workload-namespace` (`ai-lab`) and `--local-queue` (`ai-lab-lq`) |
| JobSets remain `Pending` on all workers | Single JobSet requests exceed a worker's total CPU/RAM or single-node capacity | Keep each JobSet `<= min(worker_total_cpu, ...)` and each pod `<= node_cpu` / `node_memory_gb` |
| Section 5 saturation shows `mgr_gc_recovered=0` and empty completed count | Missing `--manager-snapshot-json` / `--manager-kubeconfig` after MultiKueue deleted remote worker workloads, or closed port-forwards after `--setup-only` / `--no-cleanup` | Pass both `--manager-snapshot-json` / `--manager-kubeconfig` and worker snapshots/kubeconfigs to `kueue-optimizer multikueue-metrics`; when using `--*-kubeconfig`, first restart `make port-forward` for the management and every worker chamber (`NAMESPACE=<ns> LOCAL_APISERVER_PORT=<port>`) |
