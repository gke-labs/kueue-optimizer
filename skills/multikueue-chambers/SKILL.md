---
name: multikueue-chambers
description: >-
  Spin up, connect, operate, and aggregate statistics across a MultiKueue
  federation of isolated kueue-optimizer chambers (1 management chamber + N worker
  chambers) using `deploy/scripts/multikueue_demo.py`, `chamber.multikueue`, and
  `deploy/scripts/multikueue_metrics_report.py`. Use whenever setting up or
  testing MultiKueue job dispatching across management and worker clusters,
  verifying cross-chamber kubeconfig connectivity, submitting custom JobSets
  through a management LocalQueue to worker chambers, or aggregating worker
  fleet metrics.
---

# MultiKueue Multi-Chamber Federation (`kueue-optimizer`)

This skill defines how to deploy, wire together, operate, and evaluate **MultiKueue across multiple isolated `kueue-optimizer` chambers** (`1` management chamber + `N` worker chambers) running concurrently in the same host Kubernetes cluster.

---

## 1. Federation Topology & Cross-Chamber Networking

Every **`kueue-optimizer` chamber** runs a complete virtual control plane in its own host namespace (carrying ownership label `kueue-optimizer.gke.io/chamber: "true"`). By assigning distinct sequential namespaces and local port-forwards, `1` management chamber connects cleanly to `N` worker chambers over host-cluster Kubernetes Service DNS:

| Role | Default Host Namespace | Default Ports (`base=16443`) | Virtual Cluster Responsibilities |
| :--- | :--- | :--- | :--- |
| **Management (`mgr`)** | `kueue-optimizer-mk-mgr` | API `16443`, Prom `19090`, Reg `30500` | Holds worker `external-kubeconfig` `Secret`s in `kueue-system`, `MultiKueueCluster`s, `MultiKueueConfig`, `AdmissionCheck` (`kueue.x-k8s.io/multikueue`), fleet `ClusterQueue` (`nominalQuota = sum(workers)` + `admissionChecksStrategy`), `LocalQueue`, and accepts submitted `JobSet`s |
| **Worker `i` (`1..N`)** | `kueue-optimizer-mk-worker-01..NN` | API `16443+i`, Prom `19090+i`, Reg `30500+i` | Hosts simulated KWOK `Node`s (`8 x 4` CPU / `16Gi` each by default), mirrored `Namespace` (`ai-lab`) + `LocalQueue` (`ai-lab-lq`), worker `ResourceFlavor`, worker `ClusterQueue` (`nominalQuota = single-worker capacity`, no MultiKueue `AdmissionCheck`), and executes dispatched `JobSet`s + `Pod`s |

### How Cross-Chamber Connectivity Works Automatically

1. **TLS SANs & Internal `external-kubeconfig`**: At deploy time (`deploy/scripts/chamber/pki.py`), every chamber's `Secret/kwok-pki` signs its `kwok-kube-apiserver` certificate with SANs covering `kwok-kube-apiserver.<chamber-namespace>.svc` and `.svc.cluster.local`, and generates an `external-kubeconfig` (`certificate-authority-data` + mTLS `client-certificate-data` / `client-key-data`) pointing to `https://kwok-kube-apiserver.<chamber-namespace>.svc:6443`.
2. **Management Secrets & MultiKueue CRs**: `kueue-controller-manager` in the management chamber reconciles `MultiKueueCluster` CRs by reading the referenced `Secret` (key `kubeconfig`) from namespace `kueue-system` inside the management virtual cluster (`deploy/scripts/chamber/multikueue.py`).
3. **Installed-CRD Framework Scoping**: MultiKueue requires establishing remote API watches on every worker cluster for all enabled `integrations.frameworks`. Because `kueue-optimizer` chambers install core workload APIs and `JobSet` CRDs (without external CRDs such as `TrainJob`, `RayCluster`, or `LeaderWorkerSet`), `create_multikueue_federation` configures `CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS` (`batch/job`, `jobset.x-k8s.io/jobset`, `pod`, `deployment`, `statefulset`) in each chamber's rendered `controller_manager_config.yaml` while leaving single-chamber defaults untouched.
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
# Deploy & connect 1 management chamber + 3 worker chambers (8 x 4 CPU nodes each):
python3 deploy/scripts/multikueue_demo.py \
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

Verify connectivity and inspect the management & worker clusters:

```bash
# Check MultiKueueClusters (Active=True, Reason=Active, Message=Connected), AdmissionCheck, and ClusterQueue:
kubectl --kubeconfig=kwok-kueue-optimizer-mk-mgr.kubeconfig \
  get multikueueclusters,multikueueconfigs,admissionchecks,clusterqueues

# Check worker nodes and worker ClusterQueue:
kubectl --kubeconfig=kwok-kueue-optimizer-mk-worker-01.kubeconfig get nodes,clusterqueues
kubectl --kubeconfig=kwok-kueue-optimizer-mk-worker-01.kubeconfig -n ai-lab get localqueues

# Submit any JobSet to the management cluster and watch MultiKueue push it to a worker:
kubectl --kubeconfig=kwok-kueue-optimizer-mk-mgr.kubeconfig apply -f my-jobset.yaml
kubectl --kubeconfig=kwok-kueue-optimizer-mk-mgr.kubeconfig -n ai-lab get jobsets,workloads -w
```

### Option B: Programmatic Python API (`chamber.multikueue`)

For scripted workflows or custom test harnesses, import `chamber.multikueue` (also re-exported by `chamber_common`):

```python
from chamber.multikueue import (
    build_multikueue_topology,
    build_worker_chamber_manifests,
    configure_multikueue_federation,
    create_multikueue_federation,
    managed_multikueue_chambers,
    query_multikueue_status,
)

topology = build_multikueue_topology(worker_count=3, nodes_per_worker=8, node_cpu=4, node_memory_gb=16)
federation = create_multikueue_federation(topology)
worker_nodes = {
    w.cluster_name: build_worker_chamber_manifests(topology, w)[0]
    for w in topology.workers
}

with managed_multikueue_chambers(
    federation,
    skip_deploy=False,
    should_cleanup=True,
    worker_initial_nodes=worker_nodes,
):
    conn = configure_multikueue_federation(federation)
    # Submit JobSets via federation.manager.apply_manifests_parallel(...)
    # Monitor dispatch across workers via query_multikueue_status(federation)
```

---

## 3. Run `multikueue_demo.py` & Aggregate Worker Statistics

### Synthetic MultiKueue Demo (`3` Workers × `8 × 4` CPU Nodes, `60` JobSets)

```bash
# Preview generated topology, MultiKueue CRs, worker nodes, and 60 JobSets offline:
python3 deploy/scripts/multikueue_demo.py --dry-run

# Run full end-to-end MultiKueue demo (spins up 1 manager + 3 workers, submits 60 JobSets to manager,
# watches execution across workers, aggregates worker + manager stats, and cleans up):
python3 deploy/scripts/multikueue_demo.py

# Or via Make (customizing worker count, nodes, or JobSets):
make multikueue-demo WORKERS=3 NODES=8 JOBSETS=60
```

Customizing images or cluster scale:

```bash
# Test a custom Kueue image on manager only vs. all chambers (pushed to each chamber's kwok-registry):
python3 deploy/scripts/multikueue_demo.py --manager-kueue-image my-kueue:dev --workers 3 --jobsets 60
python3 deploy/scripts/multikueue_demo.py --kueue-build-dir ./kueue --workers 3 --jobsets 60
```

### Standalone Worker Statistics Aggregation (`deploy/scripts/multikueue_metrics_report.py`)

When running workloads manually against an active `--setup-only` or `--no-cleanup` federation, record `start_epoch` before submitting and `end_epoch` once workloads finish, then aggregate statistics across all worker chambers and the management chamber:

```bash
python3 deploy/scripts/multikueue_metrics_report.py \
  --namespace-prefix kueue-optimizer-mk \
  --workers 3 \
  --workload-namespace ai-lab \
  --start-epoch <START_EPOCH> \
  --end-epoch <END_EPOCH> \
  --json-out /tmp/multikueue-stats.json
```

Report sections produced:
1. **Section 1 — MultiKueue Dispatch & Per-Worker Load Balance**: per-worker dispatched (`multikueue_workloads_dispatched_total`), manager-admitted (`multikueue_workloads_admitted_total`), worker-admitted (`kueue_admitted_workloads_total`), worker-finished (`kueue_finished_workloads_total`), evictions, percentage share, and min/avg/max skew across workers.
2. **Section 2 — Aggregated Worker ClusterQueue & Cohort Quota Utilization**: aligns timestamps across all worker Prometheus instances onto a shared step grid, reporting `Worker Fleet Total (All)`, per-queue distribution (`Worker ClusterQueues (Per-CQ, n=N)`), and per-worker rows (`Worker: <cluster>/<cq>`).
3. **Section 3 — Aggregated Wait & Execution Latency Across Workers & Manager**: merges worker histogram delta buckets (`P50 / P90 / P99 / AVG` for worker admission wait & execution time, plus per-worker breakdown) alongside management `kueue_admission_checks_wait_time_seconds` (MultiKueue dispatch + remote admission latency).
4. **Section 4 — Aggregated Worker Evictions, Reclaims & Preemptions**: sums `kueue_evicted_workloads_total`, `kueue_evicted_workloads_once_total`, and `kueue_preempted_workloads_total` across all workers and breaks down by worker and reason.
5. **Section 5 — Fleet & Per-Worker Effective Uninterrupted Physical Saturation**: combines each worker's physical KWOK `Node` capacities with live worker workloads/pods AND manager `Workload`s matched by `status.clusterName` (recovering workloads that MultiKueue deleted from worker clusters upon completion without double-counting live workloads).

### Scraping Management & Worker Federation Traces (`cluster-scraper`)

When capturing traces from a live MultiKueue federation (`scraper/`), pass `--cluster-name` per cluster (`management`, `worker-01`, ...). `cluster-scraper` scrapes `AdmissionCheck`, `MultiKueueConfig`, credential-free `MultiKueueCluster` (worker cluster name and sanitized metadata only — `spec.clusterSource` and `.status` are stripped, and Secrets, ClusterProfiles, tokens, and connection ConfigMaps are never read), scheduling-only `Configuration.multiKueue`, and cross-cluster workload linkage (`workloadName`, `prebuiltWorkloadName`, `assignedClusterName`, `nominatedClusterNames`, `multiKueueOrigin`, `multiKueueOriginUID`) per [`scraper/SCRAPER-SCHEMA.md`](../../scraper/SCRAPER-SCHEMA.md).

```bash
./scraper/cluster-scraper --kubeconfig kwok-kueue-optimizer-mk-mgr.kubeconfig --cluster-name management --output-dir ./traces/mgr
./scraper/cluster-scraper --kubeconfig kwok-kueue-optimizer-mk-worker-01.kubeconfig --cluster-name worker-01 --output-dir ./traces/worker-01
```

### Replaying Multi-Cluster Scenarios with `testrunner.py` (`testscenarios/self-test-multikueue/`)

Pass any multi-cluster scenario directory (containing `management/infra.json` plus `2`–`4` worker subdirectories such as `testscenarios/self-test-multikueue/mk01-...`) directly to `deploy/scripts/testrunner.py`. It automatically detects MultiKueue layout, deploys `1 + N` isolated `kueue-optimizer` chambers, bootstraps `t0` paired workloads/pods across management and workers, replays timed arrivals/outages/node failures, optionally captures synchronized scrapes (`--scrape-output-dir` / `--scrape-hash-names`), and reports fleet + per-worker metrics (`--metrics-json-out`).

```bash
python3 deploy/scripts/testrunner.py \
  testscenarios/self-test-multikueue/mk30-fullstack-4w-scraper-hash-and-failures \
  --namespace-prefix mk30 --base-port 16740 --speedup 2 \
  --worker-lost-timeout 36s --multikueue-gc-interval 8s \
  --scrape-output-dir /tmp/mk30-scrape --scrape-hash-names \
  --metrics-json-out /tmp/mk30-report.json

# Tear down chambers left by --no-cleanup or an interrupted run (same prefix and base port as the run):
python3 deploy/scripts/testrunner.py --cleanup \
  testscenarios/self-test-multikueue/mk30-fullstack-4w-scraper-hash-and-failures \
  --namespace-prefix mk30 --base-port 16740

# Verify the 30-scenario MultiKueue self-test suite is in sync:
make self-tests-multikueue-check
```

Limits of MultiKueue replay (see `TESTRUNNER.md`): scheduled workflow `Update` events are not replayed (a warning is printed), `--cleanup-workloads` is rejected, and `--skip-chamber-deploy` cannot be combined with a scenario `Configuration` or controller flags. With `--scrape-hash-names`, all scrapers of one run share a random per-run salt, so hashed names link across the run's clusters but not across runs.

---

## 4. Host Resource Sizing, Cleanup & Troubleshooting

- **Host Cluster Resource Budget**: Each `kueue-optimizer` chamber requests `~7` vCPUs and `~10.4Gi` RAM on the host cluster (`1` manager + `3` workers = `4` chambers ≈ `28` vCPUs requested). Keep total concurrent chambers well within host allocatable CPU/memory.
- **Registry Port Range**: Ensure `30500 + (base_port - 16443) + workers <= 32767` so every chamber receives a unique `NodePort` for `svc/kwok-registry`.
- **Mandatory Post-Run Hygiene**:

  ```bash
  # Tear down federation chambers if left running (--setup-only / --no-cleanup):
  python3 deploy/scripts/multikueue_demo.py --cleanup --namespace-prefix kueue-optimizer-mk --workers 3
  # Or via Make:
  make multikueue-demo-clean WORKERS=3
  # Verify zero leftover chambers:
  kubectl get ns | grep kueue-optimizer || true
  ```

| Symptom | Likely Cause | Fix |
| :--- | :--- | :--- |
| `MultiKueueCluster` `Active=False` (`no matches for kind ...`) | Manager `integrations.frameworks` enabled a CRD (`TrainJob`, `RayCluster`, `LeaderWorkerSet`) not installed in worker chambers | Use `CHAMBER_INSTALLED_INTEGRATION_FRAMEWORKS` via `create_multikueue_federation` / `ChamberManager(..., kueue_integrations_frameworks=...)` |
| `MultiKueueCluster` `Active=False` (`ClientConnectionFailed`) | Secret `kubeconfig` missing/malformed or points to `127.0.0.1` instead of service DNS | Confirm worker `external-kubeconfig` targets `https://kwok-kube-apiserver.<worker-ns>.svc:6443` and Secret key is `kubeconfig` in `kueue-system` |
| Workloads admitted on manager then stuck / evicted remotely | Missing mirrored `Namespace` or `LocalQueue` name mismatch on worker | Ensure worker chamber defines identical `--workload-namespace` (`ai-lab`) and `--local-queue` (`ai-lab-lq`) |
| JobSets remain `Pending` on all workers | Single JobSet requests exceed a worker's total CPU/RAM or single-node capacity | Keep each JobSet `<= min(worker_total_cpu, ...)` and each pod `<= node_cpu` / `node_memory_gb` |
| Section 5 saturation shows `mgr_gc_recovered=0` and empty completed count | Missing `--manager-snapshot-json` or manager kubeconfig after MultiKueue deleted remote worker workloads | Pass both `--manager-snapshot-json` / `--manager-kubeconfig` and worker snapshots/kubeconfigs to `multikueue_metrics_report.py` |
