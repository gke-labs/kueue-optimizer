# Test Scenario Summary: `st97-full-anonymization-dual-flavor-tas-t0`

> **Auto-generated scenario analysis** from [`testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0/infra.json`](./infra.json), [`testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0/workflows.json`](./workflows.json), and [`testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0/execution-time.json`](./execution-time.json) via [`deploy/scripts/generate_scenario_readme.py`](../../../deploy/scripts/generate_scenario_readme.py).

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0` |
| **Raw Event Counts** | `infra.json`: **25** events · `workflows.json`: **8** events · `execution-time.json`: **14** events |
| **Cluster Capacity** | **8 nodes** · `192 cores` · `768 GiB` · `16` `google.com/tpu` (2 distinct node groups) |
| **Topology Configuration** | **1** `Topology` CRD(s) (`tas-7level-tree`) |
| **Initial In-Flight Pods at $t_0$** | **3** pods across **3** / 8 nodes (initial `google.com/tpu` utilization: **50.00%**) |
| **Kueue Objects** | **2** `ResourceFlavor`(s) · **0** `Cohort`(s) · **2** `ClusterQueue`(s) · **2** `LocalQueue`(s) · **1** `WorkloadPriorityClass`(es) |
| **Test Arrival Window ($T_{\text{test}}$)** | **3.0s** (`2026-08-01T00:00:01Z` $\rightarrow$ `2026-08-01T00:00:04Z`) |
| **Unadmitted Workloads** | **6** `NotAdmitted` arrivals (12 total pods; gang size min=2, p50=2, p90=2, max=2) + **1** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=12s`, `P50=12s`, `AVG=12s`, `P90=12s`, `P99=12s`, `max=12s` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | `google.com/tpu`: **400.00%** · `cpu`: **400.00%** · `memory`: **400.00%** *(over $T_{\text{test}} = 3.0s$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | `google.com/tpu`: **0.06%** · `cpu`: **0.06%** · `memory`: **0.06%** *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. Recommended `100%` Saturation Settings (`5m` & `10m`)** | **5m (`300s`)**: `--speedup 0.040 --duration 5m` · **10m (`600s`)**: `--speedup 0.020 --duration 10m` *(bottleneck: `google.com/tpu`, $T_{100\%} = 12.0s$)* |

---

## 2. Cluster Nodes & Distinct Node Groups

The cluster contains **8** `v1/Node` objects partitioned into **2** distinct hardware/label configuration group(s).

### 2.1 Aggregate Physical Cluster Capacity & Allocatable Resources

| Resource | Total Capacity | Total Allocatable | Per-Node Average (Capacity) |
| :--- | ---: | ---: | ---: |
| `nodes` | **8** | **8** | `1` |
| `cpu` | **192 cores** | **192 cores** | 24 cores |
| `memory` | **768 GiB** | **768 GiB** | 96 GiB |
| `pods` | **880** | **880** | 110 |
| `google.com/tpu` | **16** | **16** | 2 |

### 2.2 Summary of Distinct Node Groups

| Group | Node Count | Share | Sample Node Name | `cpu` / Node | `memory` / Node | `pods` / Node | `google.com/tpu` / Node | Key Identifying Labels |
| :--- | ---: | ---: | :--- | ---: | ---: | ---: | ---: | :--- |
| **Group 1: 4x google.com/tpu (16 CPU, 64Gi RAM)** | **4** | 50.0% | `kwok-node-0` | `16` | `64Gi` | `110` | 4 | `kubernetes.io/role=agent`, `kueue-optimizer.gke.io/node-role=agent`, `pool-hw=tpu-v7x`, `type=kwok` |
| **Group 2: CPU Node (32 CPU, 128Gi RAM)** | **4** | 50.0% | `kwok-node-4` | `32` | `128Gi` | `110` | 0 | `kubernetes.io/role=agent`, `kueue-optimizer.gke.io/node-role=agent`, `pool-hw=cpu-gen4`, `type=kwok` |

### 2.3 Sample Node Manifest (YAML) from Each Distinct Group

#### Group 1: 4x google.com/tpu (16 CPU, 64Gi RAM) — Sample Node `kwok-node-0` (4 nodes in group)

```yaml
apiVersion: v1
kind: Node
metadata:
  name: kwok-node-0
  uid: 507ef871-205b-f548-c76b-3f25e6371bb9
  labels:
    beta.kubernetes.io/arch: amd64
    beta.kubernetes.io/os: linux
    kubernetes.io/arch: amd64
    kubernetes.io/hostname: kwok-node-0
    kubernetes.io/os: linux
    kubernetes.io/role: agent
    node-role.kubernetes.io/agent: ""
    type: kwok
    kueue-optimizer.gke.io/node-role: agent
    pool-hw: tpu-v7x
    cloud.google.com/gce-topology-block: st-block-00
    cloud.google.com/gke-tpu-partition-4x4x4-id: b00-c00
    cloud.google.com/gke-tpu-partition-2x4x4-id: b00-c00-p244-0
    cloud.google.com/gke-tpu-partition-2x2x4-id: b00-c00-p224-0
    cloud.google.com/gke-tpu-partition-2x2x2-id: b00-c00-p222-0
    cloud.google.com/gke-tpu-partition-2x2x1-id: b00-c00-p221-00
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
  phase: Running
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

#### Group 2: CPU Node (32 CPU, 128Gi RAM) — Sample Node `kwok-node-4` (4 nodes in group)

```yaml
apiVersion: v1
kind: Node
metadata:
  name: kwok-node-4
  uid: 81e9102a-d33c-eba5-81e9-72fa4690fce3
  labels:
    beta.kubernetes.io/arch: amd64
    beta.kubernetes.io/os: linux
    kubernetes.io/arch: amd64
    kubernetes.io/hostname: kwok-node-4
    kubernetes.io/os: linux
    kubernetes.io/role: agent
    node-role.kubernetes.io/agent: ""
    type: kwok
    kueue-optimizer.gke.io/node-role: agent
    pool-hw: cpu-gen4
  annotations:
    kwok.x-k8s.io/node: fake
    node.alpha.kubernetes.io/ttl: "0"
    kueue-optimizer.gke.io/node-cpu: "32"
    kueue-optimizer.gke.io/node-memory: 128Gi
    kueue-optimizer.gke.io/node-pods: "110"
spec: {}
status:
  phase: Running
  capacity:
    cpu: "32"
    memory: 128Gi
    pods: "110"
  allocatable:
    cpu: "32"
    memory: 128Gi
    pods: "110"
  conditions:
  - type: Ready
    status: "True"
    reason: KubeletReady
    message: "kwok kubelet is posting ready status"
```

---

## 3. Cluster Topology & Node Distribution

This scenario defines **1** Kueue `Topology` resource(s) for Topology-Aware Scheduling (`TAS`):

### 3.1 Topology `tas-7level-tree` (7 Hierarchy Levels)

```yaml
apiVersion: kueue.x-k8s.io/v1beta2
kind: Topology
metadata:
  name: tas-7level-tree
  uid: 77f2400f-0a03-6db3-27b9-cbd681338907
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

#### Node Distribution Across `tas-7level-tree` Hierarchy Levels

| Level | Topology Label (`nodeLabel`) | Distinct Domains | Nodes w/ Label | Min Nodes/Domain | Median (P50) | Mean Nodes/Domain | Max Nodes/Domain | Domain Balance | Sample Domain Counts |
| :---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- | :--- |
| `L1` | `cloud.google.com/gce-topology-block` | **1** | `4 / 8` | `4` | `4` | `4.0` | `4` | Uniform | `st-block-00` (4) |
| `L2` | `cloud.google.com/gke-tpu-partition-4x4x4-id` | **1** | `4 / 8` | `4` | `4` | `4.0` | `4` | Uniform | `b00-c00` (4) |
| `L3` | `cloud.google.com/gke-tpu-partition-2x4x4-id` | **1** | `4 / 8` | `4` | `4` | `4.0` | `4` | Uniform | `b00-c00-p244-0` (4) |
| `L4` | `cloud.google.com/gke-tpu-partition-2x2x4-id` | **1** | `4 / 8` | `4` | `4` | `4.0` | `4` | Uniform | `b00-c00-p224-0` (4) |
| `L5` | `cloud.google.com/gke-tpu-partition-2x2x2-id` | **2** | `4 / 8` | `2` | `2` | `2.0` | `2` | Uniform | `b00-c00-p222-0` (2), `b00-c00-p222-1` (2) |
| `L6` | `cloud.google.com/gke-tpu-partition-2x2x1-id` | **4** | `4 / 8` | `1` | `1` | `1.0` | `1` | Uniform | `b00-c00-p221-00` (1), `b00-c00-p221-01` (1), `b00-c00-p221-02` (1), … (4x `1` nodes) |
| `L7` | `kubernetes.io/hostname` | **8** | `8 / 8` | `1` | `1` | `1.0` | `1` | Uniform | `kwok-node-0` (1), `kwok-node-1` (1), `kwok-node-2` (1), … (8x `1` nodes) |

#### Hierarchical Tree Branching Summary (`tas-7level-tree`)

```text
Cluster Total: 8 nodes
  └── L1 [cloud.google.com/gce-topology-block]: 1 total domains (1 domain(s) of 4 node(s))
    └── L2 [cloud.google.com/gke-tpu-partition-4x4x4-id]: 1 total domains (1 domain(s) of 4 node(s))
      └── L3 [cloud.google.com/gke-tpu-partition-2x4x4-id]: 1 total domains (1 domain(s) of 4 node(s))
        └── L4 [cloud.google.com/gke-tpu-partition-2x2x4-id]: 1 total domains (1 domain(s) of 4 node(s))
          └── L5 [cloud.google.com/gke-tpu-partition-2x2x2-id]: 2 total domains (2 domain(s) of 2 node(s))
            └── L6 [cloud.google.com/gke-tpu-partition-2x2x1-id]: 4 total domains (4 domain(s) of 1 node(s))
              └── L7 [kubernetes.io/hostname]: 8 total domains (8 domain(s) of 1 node(s))
```

---

## 4. Initial Running Pods & Initial Cluster Utilization at $t_0$

At scenario start ($t_0 = 2026-08-01T00:00:00Z$), **`3`** running `Pod` objects are pre-placed across **`3`** of the **`8`** cluster nodes (`37.5%` of nodes occupied; `5` nodes completely free).
Additionally, `workflows.json` records **`1`** pre-existing `Admitted` `PodGroup` warmup workflow object(s) at $t_0$.

### 4.1 Initial Cluster Utilization Breakdown

| Resource | Initial Pods Requested | Cluster Allocatable | Free Allocatable at $t_0$ | Initial Utilization (% Allocatable) | Initial Utilization (% Capacity) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `cpu` | **64 cores** | 192 cores | 128 cores | **33.33%** | 33.33% |
| `memory` | **192 GiB** | 768 GiB | 576 GiB | **25.00%** | 25.00% |
| `pods` | **3** | 880 | 877 | **0.34%** | 0.34% |
| `google.com/tpu` | **8** | 16 | 8 | **50.00%** | 50.00% |

### 4.2 Initial Pod Remaining Lifetimes & Request Profiles

- **Pods with Finite Remaining Lifetime (`deletionTime - t0`)**: **3** pods — `min=14s`, `P50=14s`, `AVG=16s`, `P90=19s`, `P99=20s`, `max=20s`
- **Pods per Occupied Node (`3` active nodes)**: `min=1`, `P50=1`, `AVG=1.00`, `P90=1`, `max=1`
- **Initial Pods by Namespace**: `tenant-vision-tas`: **2**, `infra-pods`: **1**

| Rank | Initial Pod Resource Request Profile | Pod Count | Share of Initial Pods |
| :---: | :--- | ---: | ---: |
| `1` | `cpu: 16`, `google.com/tpu: 4`, `memory: 64Gi` | **2** | 66.7% |
| `2` | `cpu: 32`, `memory: 64Gi` | **1** | 33.3% |

---

## 5. Kueue Setup: ResourceFlavors, Cohorts, ClusterQueues, Namespaces & LocalQueues

### 5.1 ResourceFlavors (`ResourceFlavor`) & Topology Binding

| ResourceFlavor Name | Bound `topologyName` | Node Selector Labels (`spec.nodeLabels`) | Node Taints / Tolerations |
| :--- | :--- | :--- | :--- |
| `rf-cpu-gen4` | *(none)* | `pool-hw=cpu-gen4` | none |
| `rf-tpu-tas` | `tas-7level-tree` | `pool-hw=tpu-v7x` | none |

### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)

| Priority Class Name | Priority `value` | API Version | Description |
| :--- | ---: | :--- | :--- |
| `prio-std` | **`500`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-cpu-etl` | *(standalone)* | `BestEffortFIFO` | `1` | `rf-cpu-gen4` | **96 cores** | **384 GiB** | **0** | unbounded (default) | `Never` / `Never` / `Never` |
| `cq-vision-tas` | *(standalone)* | `StrictFIFO` | `1` | `rf-tpu-tas` | **64 cores** | **256 GiB** | **16** | unbounded (default) | `Never` / `Never` / `Never` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **160 cores** (83.3% of cluster) | **640 GiB** (83.3% of cluster) | **16** (100.0% of cluster) | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`3`)**: `infra-pods`, `tenant-cpu-batch`, `tenant-vision-tas`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `tenant-cpu-batch` | `lq-etl-jobs` | `cq-cpu-etl` | Yes | *(standalone)* | **4** |
| `tenant-vision-tas` | `lq-vision-jobs` | `cq-vision-tas` | Yes | *(standalone)* | **2** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-08-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-08-01T00:00:01Z` (offset `+1.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-08-01T00:00:04Z` (offset `+4.00s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **3.0s** |
| **Unadmitted Workload Submission Count** | **6** workloads (plus **1** pre-admitted at $t_0$) |
| **Mean Arrival Rate ($\lambda$)** | **120.00 workloads/min** (**7200.0 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=0.20s`, `P50=0.20s`, `AVG=0.60s`, `P90=1.28s`, `P99=1.57s`, `max=1.60s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=6, span=3.0s) ===
  [   0.0s -    0.2s] |     2 ( 33.3%) | ████████████████████████████████
  [   0.2s -    0.5s] |     0 (  0.0%) | 
  [   0.5s -    0.8s] |     0 (  0.0%) | 
  [   0.8s -    1.0s] |     0 (  0.0%) | 
  [   1.0s -    1.2s] |     2 ( 33.3%) | ████████████████████████████████
  [   1.2s -    1.5s] |     1 ( 16.7%) | ████████████████
  [   1.5s -    1.8s] |     0 (  0.0%) | 
  [   1.8s -    2.0s] |     0 (  0.0%) | 
  [   2.0s -    2.2s] |     0 (  0.0%) | 
  [   2.2s -    2.5s] |     0 (  0.0%) | 
  [   2.5s -    2.8s] |     0 (  0.0%) | 
  [   2.8s -    3.0s] |     1 ( 16.7%) | ████████████████
```

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 3.0s$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`google.com/tpu`** *(bottleneck)* | 16 | `0.05` `google.com/tpu`-h | `12.0s` | **400.00%** | **0.06%** |
| `cpu` | 192 cores | `0.64` core-h | `12.0s` | 400.00% | 0.06% |
| `memory` | 768 GiB | `2.56` GiB-h | `12.0s` | 400.00% | 0.06% |

#### Part 3 — Recommended `testrunner.py` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)

| Target Wall-Clock Window ($T_{\text{target}}$) | Bottleneck Resource ($r^*$) | Recommended `--speedup` ($N_{100\%}$) | Recommended `--duration` | Compressed Arrival Span ($T_{\text{test}} / N_{100\%}$) | Execution & Drain Behavior |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`5m` (`300s`)** | `google.com/tpu` | **`--speedup 0.040`** | **`--duration 5m`** | `75.0s` | All arrivals submit within `75.0s` (≤ `300s`); `--duration 5m` captures `100%` of arrivals and `100.0%` full-cluster work in `5m`. |
| **`10m` (`600s`)** | `google.com/tpu` | **`--speedup 0.020`** | **`--duration 10m`** | `150.0s` | All arrivals submit within `150.0s` (≤ `600s`); `--duration 10m` captures `100%` of arrivals and `100.0%` full-cluster work in `10m`. |

```bash
# Run at 100% offered google.com/tpu saturation in a 5-minute (300s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 --speedup 0.040 --duration 5m

# Run at 100% offered google.com/tpu saturation in a 10-minute (600s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 --speedup 0.020 --duration 10m
```

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-Hours | `google.com/tpu` Saturation | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: |
| `prio-std` | `500` | 6 | 100.0% | 12 | `2 / 2 / 2 / 2` | `12s / 12s / 12s / 12s` | 0.1 | **400.00%** | 400.00% | 400.00% |
| **ALL (Total)** | — | **6** | 100.0% | 12 | `2 / 2 / 2 / 2` | `12s / 12s / 12s / 12s` | 0.1 | **400.00%** | **400.00%** | **400.00%** |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-h | Cluster `google.com/tpu` Saturation | Target CQ Nominal Quota Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `tenant-cpu-batch/lq-etl-jobs` | `cq-cpu-etl` | **4** | 66.7% | 8 | `12s / 12s / 12s / 12s` | 0.0 | **0.00%** | n/a | `prio-std`:4 |
| `tenant-vision-tas/lq-vision-jobs` | `cq-vision-tas` | **2** | 33.3% | 4 | `12s / 12s / 12s / 12s` | 0.1 | **400.00%** | **400.00%** | `prio-std`:2 |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>tenant-cpu-batch/lq-etl-jobs</code> → ClusterQueue <code>cq-cpu-etl</code></b> (4 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `prio-std` | `500` | **4** | 100.0% | 8 | `12s / 12s / 12s / 12s` | 0.00% | 266.67% |

</details>

<details>
<summary><b>LocalQueue <code>tenant-vision-tas/lq-vision-jobs</code> → ClusterQueue <code>cq-vision-tas</code></b> (2 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `prio-std` | `500` | **2** | 100.0% | 4 | `12s / 12s / 12s / 12s` | 400.00% | 133.33% |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=6 | min=12s, p50=12s (0.2m), avg=12.0s (0.2m), p90=12s (0.2m), p99=12s (0.2m), max=12s ===
  < 1m   (0-60s)       |     6 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```

#### Per-Priority Duration Histograms

```text
=== Priority: prio-std (value=500) | count=6 | min=12s, p50=12s (0.2m), avg=12.0s (0.2m), p90=12s (0.2m), p99=12s (0.2m), max=12s ===
  < 1m   (0-60s)       |     6 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```
