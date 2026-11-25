# Test Scenario Summary: `worker-01`

> **Auto-generated scenario analysis** from [`testscenarios/self-test-multikueue/mk30-fullstack-4w-scraper-hash-and-failures/worker-01/infra.json`](./infra.json), [`testscenarios/self-test-multikueue/mk30-fullstack-4w-scraper-hash-and-failures/worker-01/workflows.json`](./workflows.json), and [`testscenarios/self-test-multikueue/mk30-fullstack-4w-scraper-hash-and-failures/worker-01/execution-time.json`](./execution-time.json) via [`deploy/scripts/generate_scenario_readme.py`](../../../../deploy/scripts/generate_scenario_readme.py).

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/self-test-multikueue/mk30-fullstack-4w-scraper-hash-and-failures/worker-01` |
| **Raw Event Counts** | `infra.json`: **23** events · `workflows.json`: **1** events · `execution-time.json`: **2** events |
| **Cluster Capacity** | **4 nodes** · `64 cores` · `256 GiB` · `16` `google.com/tpu` (1 distinct node group; +1 post-$t_0$ `Node` event(s): 1 `Update`) |
| **Topology Configuration** | **1** `Topology` CRD(s) (`mk-slice-topology`) |
| **Initial In-Flight Pods at $t_0$** | **3** pods across **3** / 4 nodes (initial `google.com/tpu` utilization: **75.00%**) |
| **Kueue Objects** | **1** `ResourceFlavor`(s) · **1** `Cohort`(s) · **2** `ClusterQueue`(s) · **2** `LocalQueue`(s) · **3** `WorkloadPriorityClass`(es) |
| **Kueue Controller `Configuration`** | `fairSharing`: **disabled globally** (`Classical Preemption`) · `admissionFairSharing`: disabled |
| **Test Arrival Window ($T_{\text{test}}$)** | **0s** (`2026-07-01T00:00:00Z` $\rightarrow$ `2026-07-01T00:00:00Z`) |
| **Unadmitted Workloads** | **0** `NotAdmitted` arrivals (0 total pods; gang size min=0, p50=0, p90=0, max=0) + **1** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=0.0s`, `P50=0.0s`, `AVG=0.0s`, `P90=0.0s`, `P99=0.0s`, `max=0.0s` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | n/a (instantaneous $t=0$ burst: $T_{\text{test}} = 0$) *(over $T_{\text{test}} = 0.0s$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | `google.com/tpu`: **0.00%** · `cpu`: **0.00%** · `memory`: **0.00%** *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. Recommended `100%` Saturation Settings (`5m` & `10m`)** | n/a |

---

## 2. Cluster Nodes & Distinct Node Groups

The cluster contains **4** `v1/Node` objects partitioned into **1** distinct hardware/label configuration group(s).

### 2.1 Aggregate Physical Cluster Capacity & Allocatable Resources

| Resource | Total Capacity | Total Allocatable | Per-Node Average (Capacity) |
| :--- | ---: | ---: | ---: |
| `nodes` | **4** | **4** | `1` |
| `cpu` | **64 cores** | **64 cores** | 16 cores |
| `memory` | **256 GiB** | **256 GiB** | 64 GiB |
| `pods` | **440** | **440** | 110 |
| `google.com/tpu` | **16** | **16** | 4 |

### 2.2 Summary of Distinct Node Groups

| Group | Node Count | Share | Sample Node Name | `cpu` / Node | `memory` / Node | `pods` / Node | `google.com/tpu` / Node | Key Identifying Labels |
| :--- | ---: | ---: | :--- | ---: | ---: | ---: | ---: | :--- |
| **Group 1: accel=`tpu-v7x-mk`** | **4** | 100.0% | `w01-node-00` | `16` | `64Gi` | `110` | 4 | `cloud.google.com/gke-tpu-accelerator=tpu-v7x-mk`, `kubernetes.io/role=agent`, `kueue-optimizer.gke.io/node-role=agent`, `type=kwok` |

### 2.3 Sample Node Manifest (YAML) from Each Distinct Group

#### Group 1: accel=`tpu-v7x-mk` — Sample Node `w01-node-00` (4 nodes in group)

```yaml
apiVersion: v1
kind: Node
metadata:
  name: w01-node-00
  uid: 34135622-8afb-0ee7-13a0-5e5163ef9969
  labels:
    type: kwok
    kubernetes.io/arch: amd64
    kubernetes.io/os: linux
    kubernetes.io/role: agent
    node-role.kubernetes.io/agent: ""
    kueue-optimizer.gke.io/node-role: agent
    kubernetes.io/hostname: w01-node-00
    cloud.google.com/gke-tpu-accelerator: tpu-v7x-mk
    cloud.google.com/gce-topology-block: w01-blk-00
    cloud.google.com/gke-tpu-partition-4x4x4-id: w01-c00
    cloud.google.com/gke-tpu-partition-2x4x4-id: w01-c00-p244-0
    cloud.google.com/gke-tpu-partition-2x2x4-id: w01-c00-p224-0
    cloud.google.com/gke-tpu-partition-2x2x2-id: w01-c00-p222-0
    cloud.google.com/gke-tpu-partition-2x2x1-id: w01-c00-p221-00
  annotations:
    kwok.x-k8s.io/node: fake
    node.alpha.kubernetes.io/ttl: "0"
    kueue-optimizer.gke.io/node-cpu: "16"
    kueue-optimizer.gke.io/node-memory: 64Gi
    kueue-optimizer.gke.io/node-pods: "110"
    kueue-optimizer.gke.io/node-accel-resource: google.com/tpu
    kueue-optimizer.gke.io/node-accel-count: "4"
spec: {}
status:
  capacity:
    cpu: "16"
    memory: 64Gi
    pods: "110"
    google.com/tpu: "4"
  allocatable:
    cpu: "16"
    memory: 64Gi
    pods: "110"
    google.com/tpu: "4"
  conditions:
  - type: Ready
    status: "True"
    reason: KubeletReady
    message: "kwok kubelet is posting ready status"
```

---

## 3. Cluster Topology & Node Distribution

This scenario defines **1** Kueue `Topology` resource(s) for Topology-Aware Scheduling (`TAS`):

### 3.1 Topology `mk-slice-topology` (7 Hierarchy Levels)

```yaml
apiVersion: kueue.x-k8s.io/v1beta2
kind: Topology
metadata:
  name: mk-slice-topology
  uid: c7edc38e-7d58-4251-16a9-48058bb5c750
spec:
  levels:
  - nodeLabel: cloud.google.com/gce-topology-block
  - nodeLabel: cloud.google.com/gke-tpu-partition-4x4x4-id
  - nodeLabel: cloud.google.com/gke-tpu-partition-2x4x4-id
  - nodeLabel: cloud.google.com/gke-tpu-partition-2x2x4-id
  - nodeLabel: cloud.google.com/gke-tpu-partition-2x2x2-id
  - nodeLabel: cloud.google.com/gke-tpu-partition-2x2x1-id
  - nodeLabel: kubernetes.io/hostname
```

#### Node Distribution Across `mk-slice-topology` Hierarchy Levels

| Level | Topology Label (`nodeLabel`) | Distinct Domains | Nodes w/ Label | Min Nodes/Domain | Median (P50) | Mean Nodes/Domain | Max Nodes/Domain | Domain Balance | Sample Domain Counts |
| :---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- | :--- |
| `L1` | `cloud.google.com/gce-topology-block` | **1** | `4 / 4` | `4` | `4` | `4.0` | `4` | Uniform | `w01-blk-00` (4) |
| `L2` | `cloud.google.com/gke-tpu-partition-4x4x4-id` | **1** | `4 / 4` | `4` | `4` | `4.0` | `4` | Uniform | `w01-c00` (4) |
| `L3` | `cloud.google.com/gke-tpu-partition-2x4x4-id` | **1** | `4 / 4` | `4` | `4` | `4.0` | `4` | Uniform | `w01-c00-p244-0` (4) |
| `L4` | `cloud.google.com/gke-tpu-partition-2x2x4-id` | **1** | `4 / 4` | `4` | `4` | `4.0` | `4` | Uniform | `w01-c00-p224-0` (4) |
| `L5` | `cloud.google.com/gke-tpu-partition-2x2x2-id` | **2** | `4 / 4` | `2` | `2` | `2.0` | `2` | Uniform | `w01-c00-p222-0` (2), `w01-c00-p222-1` (2) |
| `L6` | `cloud.google.com/gke-tpu-partition-2x2x1-id` | **4** | `4 / 4` | `1` | `1` | `1.0` | `1` | Uniform | `w01-c00-p221-00` (1), `w01-c00-p221-01` (1), `w01-c00-p221-02` (1), … (4x `1` nodes) |
| `L7` | `kubernetes.io/hostname` | **4** | `4 / 4` | `1` | `1` | `1.0` | `1` | Uniform | `w01-node-00` (1), `w01-node-01` (1), `w01-node-02` (1), … (4x `1` nodes) |

#### Hierarchical Tree Branching Summary (`mk-slice-topology`)

```text
Cluster Total: 4 nodes
  └── L1 [cloud.google.com/gce-topology-block]: 1 total domains (1 domain(s) of 4 node(s))
    └── L2 [cloud.google.com/gke-tpu-partition-4x4x4-id]: 1 total domains (1 domain(s) of 4 node(s))
      └── L3 [cloud.google.com/gke-tpu-partition-2x4x4-id]: 1 total domains (1 domain(s) of 4 node(s))
        └── L4 [cloud.google.com/gke-tpu-partition-2x2x4-id]: 1 total domains (1 domain(s) of 4 node(s))
          └── L5 [cloud.google.com/gke-tpu-partition-2x2x2-id]: 2 total domains (2 domain(s) of 2 node(s))
            └── L6 [cloud.google.com/gke-tpu-partition-2x2x1-id]: 4 total domains (4 domain(s) of 1 node(s))
              └── L7 [kubernetes.io/hostname]: 4 total domains (4 domain(s) of 1 node(s))
```

---

## 4. Initial Running Pods & Initial Cluster Utilization at $t_0$

At scenario start ($t_0 = 2026-07-01T00:00:00Z$), **`3`** running `Pod` objects are pre-placed across **`3`** of the **`4`** cluster nodes (`75.0%` of nodes occupied; `1` nodes completely free).
Additionally, `workflows.json` records **`1`** pre-existing `Admitted` `JobSet` warmup workflow object(s) at $t_0$.

### 4.1 Initial Cluster Utilization Breakdown

| Resource | Initial Pods Requested | Cluster Allocatable | Free Allocatable at $t_0$ | Initial Utilization (% Allocatable) | Initial Utilization (% Capacity) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `cpu` | **12 cores** | 64 cores | 52 cores | **18.75%** | 18.75% |
| `memory` | **48 GiB** | 256 GiB | 208 GiB | **18.75%** | 18.75% |
| `pods` | **3** | 440 | 437 | **0.68%** | 0.68% |
| `google.com/tpu` | **12** | 16 | 4 | **75.00%** | 75.00% |

### 4.2 Initial Pod Remaining Lifetimes & Request Profiles

- **Pods with Finite Remaining Lifetime (`deletionTime - t0`)**: **3** pods — `min=60s (1.0m)`, `P50=60s (1.0m)`, `AVG=60s (1.0m)`, `P90=60s (1.0m)`, `P99=60s (1.0m)`, `max=60s (1.0m)`
- **Pods per Occupied Node (`3` active nodes)**: `min=1`, `P50=1`, `AVG=1.00`, `P90=1`, `max=1`

| Rank | Initial Pod Resource Request Profile | Pod Count | Share of Initial Pods |
| :---: | :--- | ---: | ---: |
| `1` | `cpu: 4`, `google.com/tpu: 4`, `memory: 16Gi` | **3** | 100.0% |

---

## 5. Kueue Setup: ResourceFlavors, Cohorts, ClusterQueues, Namespaces & LocalQueues

### 5.0 Kueue Controller `Configuration` (`infra.json`)

When replaying this scenario, `testrunner.py` applies the following declarative Kueue `Configuration` statement into `ConfigMap/kueue-manager-config` when deploying the `kueue-optimizer` chamber:

```yaml
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
featureGates:
  TASFailedNodeReplacement: true
  TASFailedNodeReplacementFailFast: false
waitForPodsReady:
  enable: true
  timeout: 64s
  recoveryTimeout: 40s
  blockAdmission: false
  requeuingStrategy:
    timestamp: Eviction
    backoffLimitCount: 3
    backoffBaseSeconds: 2
    backoffMaxSeconds: 4
```

### 5.1 ResourceFlavors (`ResourceFlavor`) & Topology Binding

| ResourceFlavor Name | Bound `topologyName` | Node Selector Labels (`spec.nodeLabels`) | Node Taints / Tolerations |
| :--- | :--- | :--- | :--- |
| `mk-tpu-flavor` | `mk-slice-topology` | `cloud.google.com/gke-tpu-accelerator=tpu-v7x-mk`, `type=kwok` | none |

### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)

| Priority Class Name | Priority `value` | API Version | Description |
| :--- | ---: | :--- | :--- |
| `p-gold` | **`400`** | `kueue.x-k8s.io/v1beta2` | — |
| `p-silver` | **`200`** | `kueue.x-k8s.io/v1beta2` | — |
| `p-bronze` | **`100`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### Cohort Configuration

| Cohort Name | Explicit CRD in `infra.json` | Parent Cohort | Fair-Sharing Weight | Member ClusterQueues | Direct Cohort Remainder Quota |
| :--- | :---: | :--- | :---: | :---: | :--- |
| `wrk-full` | Yes | `*(root)*` | `1 (default)` | **2** (`cq-gold`, `cq-silver`) | `cpu`: 0 cores, `memory`: 0 GiB, `google.com/tpu`: 0 |

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-gold` | `wrk-full` | `BestEffortFIFO` | `1` | `mk-tpu-flavor` | **32 cores** | **128 GiB** | **8** | unbounded (default) | `LowerPriority` / `Never` / `Never` |
| `cq-silver` | `wrk-full` | `BestEffortFIFO` | `1` | `mk-tpu-flavor` | **32 cores** | **128 GiB** | **8** | unbounded (default) | `LowerPriority` / `Never` / `Never` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **64 cores** (100.0% of cluster) | **256 GiB** (100.0% of cluster) | **16** (100.0% of cluster) | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`1`)**: `mk-workloads`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `mk-workloads` | `lq-gold` | `cq-gold` | Yes | `wrk-full` | **0** |
| `mk-workloads` | `lq-silver` | `cq-silver` | Yes | `wrk-full` | **0** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-07-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-07-01T00:00:00Z` (offset `+0.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-07-01T00:00:00Z` (offset `+0.00s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **0s** |
| **Unadmitted Workload Submission Count** | **0** workloads (plus **1** pre-admitted at $t_0$) |

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 0.0s$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`google.com/tpu`** *(bottleneck)* | 16 | `0.00` `google.com/tpu`-h | `0s` | n/a ($T_{\text{test}}=0$) | **0.00%** |
| `cpu` | 64 cores | `0.00` core-h | `0s` | n/a ($T_{\text{test}}=0$) | 0.00% |
| `memory` | 256 GiB | `0.00` GiB-h | `0s` | n/a ($T_{\text{test}}=0$) | 0.00% |

#### Part 3 — Recommended `testrunner.py` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-Hours | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-h | Cluster `google.com/tpu` Saturation | Target CQ Nominal Quota Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `mk-workloads/lq-gold` | `cq-gold` | **0** | 0.0% | 0 | — | 0.0 | n/a | n/a | none |
| `mk-workloads/lq-silver` | `cq-silver` | **0** | 0.0% | 0 | — | 0.0 | n/a | n/a | none |

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) (count=0) ===
  (no workloads)
```
