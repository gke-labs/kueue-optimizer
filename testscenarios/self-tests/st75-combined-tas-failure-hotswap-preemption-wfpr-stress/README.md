# Test Scenario Summary: `st75-combined-tas-failure-hotswap-preemption-wfpr-stress`

> **Auto-generated scenario analysis** from [`testscenarios/self-tests/st75-combined-tas-failure-hotswap-preemption-wfpr-stress/infra.json`](./infra.json), [`testscenarios/self-tests/st75-combined-tas-failure-hotswap-preemption-wfpr-stress/workflows.json`](./workflows.json), and [`testscenarios/self-tests/st75-combined-tas-failure-hotswap-preemption-wfpr-stress/execution-time.json`](./execution-time.json) via [`deploy/scripts/generate_scenario_readme.py`](../../../deploy/scripts/generate_scenario_readme.py).

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/self-tests/st75-combined-tas-failure-hotswap-preemption-wfpr-stress` |
| **Raw Event Counts** | `infra.json`: **41** events · `workflows.json`: **7** events · `execution-time.json`: **14** events |
| **Cluster Capacity** | **16 nodes** · `256 cores` · `1,024 GiB` · `64` `google.com/tpu` (1 distinct node group; +1 post-$t_0$ `Node` event(s): 1 `Update`) |
| **Topology Configuration** | **1** `Topology` CRD(s) (`st-slice-topology`) |
| **Initial In-Flight Pods at $t_0$** | **8** pods across **8** / 16 nodes (initial `google.com/tpu` utilization: **50.00%**) |
| **Kueue Objects** | **1** `ResourceFlavor`(s) · **0** `Cohort`(s) · **1** `ClusterQueue`(s) · **1** `LocalQueue`(s) · **3** `WorkloadPriorityClass`(es) |
| **Test Arrival Window ($T_{\text{test}}$)** | **6.0s** (`2026-06-01T00:00:00Z` $\rightarrow$ `2026-06-01T00:00:06Z`) |
| **Unadmitted Workloads** | **5** `NotAdmitted` arrivals (16 total pods; gang size min=2, p50=3, p90=4, max=4) + **2** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=10s`, `P50=12s`, `AVG=12s`, `P90=14s`, `P99=14s`, `max=14s` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | `google.com/tpu`: **195.83%** · `cpu`: **97.92%** · `memory`: **97.92%** *(over $T_{\text{test}} = 6.0s$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | `google.com/tpu`: **0.05%** · `cpu`: **0.03%** · `memory`: **0.03%** *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. Recommended `100%` Saturation Settings (`5m` & `10m`)** | **5m (`300s`)**: `--speedup 0.039 --duration 5m` · **10m (`600s`)**: `--speedup 0.020 --duration 10m` *(bottleneck: `google.com/tpu`, $T_{100\%} = 11.8s$)* |

---

## 2. Cluster Nodes & Distinct Node Groups

The cluster contains **16** `v1/Node` objects partitioned into **1** distinct hardware/label configuration group(s).

### 2.1 Aggregate Physical Cluster Capacity & Allocatable Resources

| Resource | Total Capacity | Total Allocatable | Per-Node Average (Capacity) |
| :--- | ---: | ---: | ---: |
| `nodes` | **16** | **16** | `1` |
| `cpu` | **256 cores** | **256 cores** | 16 cores |
| `memory` | **1,024 GiB** | **1,024 GiB** | 64 GiB |
| `pods` | **1,760** | **1,760** | 110 |
| `google.com/tpu` | **64** | **64** | 4 |

### 2.2 Summary of Distinct Node Groups

| Group | Node Count | Share | Sample Node Name | `cpu` / Node | `memory` / Node | `pods` / Node | `google.com/tpu` / Node | Key Identifying Labels |
| :--- | ---: | ---: | :--- | ---: | ---: | ---: | ---: | :--- |
| **Group 1: accel=`tpu-v7x-st`** | **16** | 100.0% | `st-node-00` | `16` | `64Gi` | `110` | 4 | `cloud.google.com/gke-tpu-accelerator=tpu-v7x-st`, `kubernetes.io/role=agent`, `kueue-optimizer.gke.io/node-role=agent`, `type=kwok` |

### 2.3 Sample Node Manifest (YAML) from Each Distinct Group

#### Group 1: accel=`tpu-v7x-st` — Sample Node `st-node-00` (16 nodes in group)

```yaml
apiVersion: v1
kind: Node
metadata:
  name: st-node-00
  uid: 16751fe1-f5c4-cfa8-517e-0eb6a9ba0d70
  labels:
    type: kwok
    kubernetes.io/arch: amd64
    kubernetes.io/os: linux
    kubernetes.io/role: agent
    node-role.kubernetes.io/agent: ""
    kueue-optimizer.gke.io/node-role: agent
    kubernetes.io/hostname: st-node-00
    cloud.google.com/gke-tpu-accelerator: tpu-v7x-st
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

### 3.1 Topology `st-slice-topology` (7 Hierarchy Levels)

```yaml
apiVersion: kueue.x-k8s.io/v1beta2
kind: Topology
metadata:
  name: st-slice-topology
  uid: 0cd5b908-2180-912b-496d-01327038d8c0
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

#### Node Distribution Across `st-slice-topology` Hierarchy Levels

| Level | Topology Label (`nodeLabel`) | Distinct Domains | Nodes w/ Label | Min Nodes/Domain | Median (P50) | Mean Nodes/Domain | Max Nodes/Domain | Domain Balance | Sample Domain Counts |
| :---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- | :--- |
| `L1` | `cloud.google.com/gce-topology-block` | **1** | `16 / 16` | `16` | `16` | `16.0` | `16` | Uniform | `st-block-00` (16) |
| `L2` | `cloud.google.com/gke-tpu-partition-4x4x4-id` | **1** | `16 / 16` | `16` | `16` | `16.0` | `16` | Uniform | `b00-c00` (16) |
| `L3` | `cloud.google.com/gke-tpu-partition-2x4x4-id` | **2** | `16 / 16` | `8` | `8` | `8.0` | `8` | Uniform | `b00-c00-p244-0` (8), `b00-c00-p244-1` (8) |
| `L4` | `cloud.google.com/gke-tpu-partition-2x2x4-id` | **4** | `16 / 16` | `4` | `4` | `4.0` | `4` | Uniform | `b00-c00-p224-0` (4), `b00-c00-p224-1` (4), `b00-c00-p224-2` (4), … (4x `4` nodes) |
| `L5` | `cloud.google.com/gke-tpu-partition-2x2x2-id` | **8** | `16 / 16` | `2` | `2` | `2.0` | `2` | Uniform | `b00-c00-p222-0` (2), `b00-c00-p222-1` (2), `b00-c00-p222-2` (2), … (8x `2` nodes) |
| `L6` | `cloud.google.com/gke-tpu-partition-2x2x1-id` | **16** | `16 / 16` | `1` | `1` | `1.0` | `1` | Uniform | `b00-c00-p221-00` (1), `b00-c00-p221-01` (1), `b00-c00-p221-02` (1), … (16x `1` nodes) |
| `L7` | `kubernetes.io/hostname` | **16** | `16 / 16` | `1` | `1` | `1.0` | `1` | Uniform | `st-node-00` (1), `st-node-01` (1), `st-node-02` (1), … (16x `1` nodes) |

#### Hierarchical Tree Branching Summary (`st-slice-topology`)

```text
Cluster Total: 16 nodes
  └── L1 [cloud.google.com/gce-topology-block]: 1 total domains (1 domain(s) of 16 node(s))
    └── L2 [cloud.google.com/gke-tpu-partition-4x4x4-id]: 1 total domains (1 domain(s) of 16 node(s))
      └── L3 [cloud.google.com/gke-tpu-partition-2x4x4-id]: 2 total domains (2 domain(s) of 8 node(s))
        └── L4 [cloud.google.com/gke-tpu-partition-2x2x4-id]: 4 total domains (4 domain(s) of 4 node(s))
          └── L5 [cloud.google.com/gke-tpu-partition-2x2x2-id]: 8 total domains (8 domain(s) of 2 node(s))
            └── L6 [cloud.google.com/gke-tpu-partition-2x2x1-id]: 16 total domains (16 domain(s) of 1 node(s))
              └── L7 [kubernetes.io/hostname]: 16 total domains (16 domain(s) of 1 node(s))
```

---

## 4. Initial Running Pods & Initial Cluster Utilization at $t_0$

At scenario start ($t_0 = 2026-06-01T00:00:00Z$), **`8`** running `Pod` objects are pre-placed across **`8`** of the **`16`** cluster nodes (`50.0%` of nodes occupied; `8` nodes completely free).
Additionally, `workflows.json` records **`2`** pre-existing `Admitted` `JobSet` warmup workflow object(s) at $t_0$.

### 4.1 Initial Cluster Utilization Breakdown

| Resource | Initial Pods Requested | Cluster Allocatable | Free Allocatable at $t_0$ | Initial Utilization (% Allocatable) | Initial Utilization (% Capacity) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `cpu` | **32 cores** | 256 cores | 224 cores | **12.50%** | 12.50% |
| `memory` | **128 GiB** | 1,024 GiB | 896 GiB | **12.50%** | 12.50% |
| `pods` | **8** | 1,760 | 1,752 | **0.45%** | 0.45% |
| `google.com/tpu` | **32** | 64 | 32 | **50.00%** | 50.00% |

### 4.2 Initial Pod Remaining Lifetimes & Request Profiles

- **Pods with Finite Remaining Lifetime (`deletionTime - t0`)**: **8** pods — `min=8.0s`, `P50=8.0s`, `AVG=8.0s`, `P90=8.0s`, `P99=8.0s`, `max=8.0s`
- **Pods per Occupied Node (`8` active nodes)**: `min=1`, `P50=1`, `AVG=1.00`, `P90=1`, `max=1`
- **Initial Pods by Namespace**: `st-workloads`: **8**

| Rank | Initial Pod Resource Request Profile | Pod Count | Share of Initial Pods |
| :---: | :--- | ---: | ---: |
| `1` | `cpu: 4`, `google.com/tpu: 4`, `memory: 16Gi` | **8** | 100.0% |

---

## 5. Kueue Setup: ResourceFlavors, Cohorts, ClusterQueues, Namespaces & LocalQueues

### 5.1 ResourceFlavors (`ResourceFlavor`) & Topology Binding

| ResourceFlavor Name | Bound `topologyName` | Node Selector Labels (`spec.nodeLabels`) | Node Taints / Tolerations |
| :--- | :--- | :--- | :--- |
| `st-tpu-flavor` | `st-slice-topology` | `cloud.google.com/gke-tpu-accelerator=tpu-v7x-st`, `type=kwok` | none |

### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)

| Priority Class Name | Priority `value` | API Version | Description |
| :--- | ---: | :--- | :--- |
| `p-high` | **`1000`** | `kueue.x-k8s.io/v1beta2` | — |
| `p-med` | **`500`** | `kueue.x-k8s.io/v1beta2` | — |
| `p-low` | **`100`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-combo` | *(standalone)* | `BestEffortFIFO` | `1` | `st-tpu-flavor` | **256 cores** | **1,024 GiB** | **64** | unbounded (default) | `LowerPriority` / `Never` / `Never` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **256 cores** (100.0% of cluster) | **1,024 GiB** (100.0% of cluster) | **64** (100.0% of cluster) | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`1`)**: `st-workloads`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `st-workloads` | `lq-combo` | `cq-combo` | Yes | *(standalone)* | **5** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-06-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-06-01T00:00:00Z` (offset `+0.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-06-01T00:00:06Z` (offset `+6.00s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **6.0s** |
| **Unadmitted Workload Submission Count** | **5** workloads (plus **2** pre-admitted at $t_0$) |
| **Mean Arrival Rate ($\lambda$)** | **50.00 workloads/min** (**3000.0 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=0.00s`, `P50=0.50s`, `AVG=1.50s`, `P90=3.80s`, `P99=4.88s`, `max=5.00s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=5, span=6.0s) ===
  [   0.0s -    0.5s] |     2 ( 40.0%) | ████████████████████████████████
  [   0.5s -    1.0s] |     0 (  0.0%) | 
  [   1.0s -    1.5s] |     0 (  0.0%) | 
  [   1.5s -    2.0s] |     0 (  0.0%) | 
  [   2.0s -    2.5s] |     0 (  0.0%) | 
  [   2.5s -    3.0s] |     0 (  0.0%) | 
  [   3.0s -    3.5s] |     0 (  0.0%) | 
  [   3.5s -    4.0s] |     0 (  0.0%) | 
  [   4.0s -    4.5s] |     0 (  0.0%) | 
  [   4.5s -    5.0s] |     0 (  0.0%) | 
  [   5.0s -    5.5s] |     2 ( 40.0%) | ████████████████████████████████
  [   5.5s -    6.0s] |     1 ( 20.0%) | ████████████████
```

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 6.0s$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`google.com/tpu`** *(bottleneck)* | 64 | `0.21` `google.com/tpu`-h | `11.8s` | **195.83%** | **0.05%** |
| `cpu` | 256 cores | `0.42` core-h | `5.9s` | 97.92% | 0.03% |
| `memory` | 1,024 GiB | `1.67` GiB-h | `5.9s` | 97.92% | 0.03% |

#### Part 3 — Recommended `testrunner.py` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)

| Target Wall-Clock Window ($T_{\text{target}}$) | Bottleneck Resource ($r^*$) | Recommended `--speedup` ($N_{100\%}$) | Recommended `--duration` | Compressed Arrival Span ($T_{\text{test}} / N_{100\%}$) | Execution & Drain Behavior |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`5m` (`300s`)** | `google.com/tpu` | **`--speedup 0.039`** | **`--duration 5m`** | `153.2s` | All arrivals submit within `153.2s` (≤ `300s`); `--duration 5m` captures `100%` of arrivals and `100.0%` full-cluster work in `5m`. |
| **`10m` (`600s`)** | `google.com/tpu` | **`--speedup 0.020`** | **`--duration 10m`** | `306.4s` | All arrivals submit within `306.4s` (≤ `600s`); `--duration 10m` captures `100%` of arrivals and `100.0%` full-cluster work in `10m`. |

```bash
# Run at 100% offered google.com/tpu saturation in a 5-minute (300s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st75-combined-tas-failure-hotswap-preemption-wfpr-stress --speedup 0.039 --duration 5m

# Run at 100% offered google.com/tpu saturation in a 10-minute (600s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st75-combined-tas-failure-hotswap-preemption-wfpr-stress --speedup 0.020 --duration 10m
```

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-Hours | `google.com/tpu` Saturation | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: |
| `p-high` | `1000` | 2 | 40.0% | 8 | `4 / 4 / 4 / 4` | `10s / 10s / 10s / 10s` | 0.1 | **83.33%** | 41.67% | 41.67% |
| `p-med` | `500` | 2 | 40.0% | 6 | `3 / 3 / 3 / 3` | `14s / 14s / 14s / 14s` | 0.1 | **87.50%** | 43.75% | 43.75% |
| `p-low` | `100` | 1 | 20.0% | 2 | `2 / 2 / 2 / 2` | `12s / 12s / 12s / 12s` | 0.0 | **25.00%** | 12.50% | 12.50% |
| **ALL (Total)** | — | **5** | 100.0% | 16 | `2 / 3 / 4 / 4` | `12s / 12s / 14s / 14s` | 0.2 | **195.83%** | **97.92%** | **97.92%** |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-h | Cluster `google.com/tpu` Saturation | Target CQ Nominal Quota Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `st-workloads/lq-combo` | `cq-combo` | **5** | 100.0% | 16 | `12s / 12s / 14s / 14s` | 0.2 | **195.83%** | **195.83%** | `p-high`:2, `p-med`:2, `p-low`:1 |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>st-workloads/lq-combo</code> → ClusterQueue <code>cq-combo</code></b> (5 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `p-high` | `1000` | **2** | 40.0% | 8 | `10s / 10s / 10s / 10s` | 83.33% | 41.67% |
| `p-med` | `500` | **2** | 40.0% | 6 | `14s / 14s / 14s / 14s` | 87.50% | 43.75% |
| `p-low` | `100` | **1** | 20.0% | 2 | `12s / 12s / 12s / 12s` | 25.00% | 12.50% |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=5 | min=10s, p50=12s (0.2m), avg=12.0s (0.2m), p90=14s (0.2m), p99=14s (0.2m), max=14s ===
  < 1m   (0-60s)       |     5 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```

#### Per-Priority Duration Histograms

```text
=== Priority: p-high (value=1000) | count=2 | min=10s, p50=10s (0.2m), avg=10.0s (0.2m), p90=10s (0.2m), p99=10s (0.2m), max=10s ===
  < 1m   (0-60s)       |     2 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 

=== Priority: p-med (value=500) | count=2 | min=14s, p50=14s (0.2m), avg=14.0s (0.2m), p90=14s (0.2m), p99=14s (0.2m), max=14s ===
  < 1m   (0-60s)       |     2 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 

=== Priority: p-low (value=100) | count=1 | min=12s, p50=12s (0.2m), avg=12.0s (0.2m), p90=12s (0.2m), p99=12s (0.2m), max=12s ===
  < 1m   (0-60s)       |     1 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```
