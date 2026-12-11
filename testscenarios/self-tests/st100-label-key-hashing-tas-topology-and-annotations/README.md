# Test Scenario Summary: `st100-label-key-hashing-tas-topology-and-annotations`

> **Auto-generated scenario analysis** from [`testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations/infra.json`](./infra.json), [`testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations/workflows.json`](./workflows.json), and [`testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations/execution-time.json`](./execution-time.json) via [`deploy/scripts/generate_scenario_readme.py`](../../../deploy/scripts/generate_scenario_readme.py).

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations` |
| **Raw Event Counts** | `infra.json`: **17** events · `workflows.json`: **5** events · `execution-time.json`: **12** events |
| **Cluster Capacity** | **8 nodes** · `128 cores` · `512 GiB` · `32` `google.com/tpu` (2 distinct node groups) |
| **Topology Configuration** | **1** `Topology` CRD(s) (`topo-corp-fabric`) |
| **Initial In-Flight Pods at $t_0$** | **2** pods across **2** / 8 nodes (initial `google.com/tpu` utilization: **25.00%**) |
| **Kueue Objects** | **1** `ResourceFlavor`(s) · **0** `Cohort`(s) · **1** `ClusterQueue`(s) · **1** `LocalQueue`(s) · **1** `WorkloadPriorityClass`(es) |
| **Kueue Controller `Configuration`** | `fairSharing`: **disabled globally** (`Classical Preemption`) · `admissionFairSharing`: disabled |
| **Test Arrival Window ($T_{\text{test}}$)** | **14.0s** (`2026-09-01T00:00:01Z` $\rightarrow$ `2026-09-01T00:00:15Z`) |
| **Unadmitted Workloads** | **5** `NotAdmitted` arrivals (10 total pods; gang size min=2, p50=2, p90=2, max=2) + **0** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=10s`, `P50=12s`, `AVG=12s`, `P90=12s`, `P99=12s`, `max=12s` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | `google.com/tpu`: **103.57%** · `cpu`: **103.57%** · `memory`: **103.57%** *(over $T_{\text{test}} = 14s$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | `google.com/tpu`: **0.07%** · `cpu`: **0.07%** · `memory`: **0.07%** *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. Recommended `100%` Saturation Settings (`5m` & `10m`)** | **5m (`300s`)**: `--speedup 0.048 --duration 5m` · **10m (`600s`)**: `--speedup 0.024 --duration 10m` *(bottleneck: `google.com/tpu`, $T_{100\%} = 14.5s$)* |

---

## 2. Cluster Nodes & Distinct Node Groups

The cluster contains **8** `v1/Node` objects partitioned into **2** distinct hardware/label configuration group(s).

### 2.1 Aggregate Physical Cluster Capacity & Allocatable Resources

| Resource | Total Capacity | Total Allocatable | Per-Node Average (Capacity) |
| :--- | ---: | ---: | ---: |
| `nodes` | **8** | **8** | `1` |
| `cpu` | **128 cores** | **128 cores** | 16 cores |
| `memory` | **512 GiB** | **512 GiB** | 64 GiB |
| `pods` | **880** | **880** | 110 |
| `google.com/tpu` | **32** | **32** | 4 |

### 2.2 Summary of Distinct Node Groups

| Group | Node Count | Share | Sample Node Name | `cpu` / Node | `memory` / Node | `pods` / Node | `google.com/tpu` / Node | Key Identifying Labels |
| :--- | ---: | ---: | :--- | ---: | ---: | ---: | ---: | :--- |
| **Group 1: 4x google.com/tpu (16 CPU, 64Gi RAM)** | **4** | 50.0% | `kwok-node-0` | `16` | `64Gi` | `110` | 4 | `corp.internal/fabric-block=blk-0`, `kubernetes.io/role=agent`, `kueue-optimizer.gke.io/node-role=agent`, `public.example.com/internal-fleet=secret-fleet-9`, `tier1.public.example.com/hw-class=tpu-v7x` |
| **Group 2: 4x google.com/tpu (16 CPU, 64Gi RAM)** | **4** | 50.0% | `kwok-node-4` | `16` | `64Gi` | `110` | 4 | `corp.internal/fabric-block=blk-1`, `kubernetes.io/role=agent`, `kueue-optimizer.gke.io/node-role=agent`, `public.example.com/internal-fleet=secret-fleet-9`, `tier1.public.example.com/hw-class=tpu-v7x` |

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
    corp.internal/fabric-block: blk-0
    corp.internal/rack-slice: rack-0
    tier1.public.example.com/hw-class: tpu-v7x
    public.example.com/internal-fleet: secret-fleet-9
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

#### Group 2: 4x google.com/tpu (16 CPU, 64Gi RAM) — Sample Node `kwok-node-4` (4 nodes in group)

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
    corp.internal/fabric-block: blk-1
    corp.internal/rack-slice: rack-2
    tier1.public.example.com/hw-class: tpu-v7x
    public.example.com/internal-fleet: secret-fleet-9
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

---

## 3. Cluster Topology & Node Distribution

This scenario defines **1** Kueue `Topology` resource(s) for Topology-Aware Scheduling (`TAS`):

### 3.1 Topology `topo-corp-fabric` (3 Hierarchy Levels)

```yaml
apiVersion: kueue.x-k8s.io/v1beta2
kind: Topology
metadata:
  name: topo-corp-fabric
  uid: 39640552-faf0-bd28-3834-0ff267b53ffa
spec:
  levels:
  - nodeLabel: corp.internal/fabric-block
  - nodeLabel: corp.internal/rack-slice
  - nodeLabel: kubernetes.io/hostname
```

#### Node Distribution Across `topo-corp-fabric` Hierarchy Levels

| Level | Topology Label (`nodeLabel`) | Distinct Domains | Nodes w/ Label | Min Nodes/Domain | Median (P50) | Mean Nodes/Domain | Max Nodes/Domain | Domain Balance | Sample Domain Counts |
| :---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- | :--- |
| `L1` | `corp.internal/fabric-block` | **2** | `8 / 8` | `4` | `4` | `4.0` | `4` | Uniform | `blk-0` (4), `blk-1` (4) |
| `L2` | `corp.internal/rack-slice` | **4** | `8 / 8` | `2` | `2` | `2.0` | `2` | Uniform | `rack-0` (2), `rack-1` (2), `rack-2` (2), … (4x `2` nodes) |
| `L3` | `kubernetes.io/hostname` | **8** | `8 / 8` | `1` | `1` | `1.0` | `1` | Uniform | `kwok-node-0` (1), `kwok-node-1` (1), `kwok-node-2` (1), … (8x `1` nodes) |

#### Hierarchical Tree Branching Summary (`topo-corp-fabric`)

```text
Cluster Total: 8 nodes
  └── L1 [corp.internal/fabric-block]: 2 total domains (2 domain(s) of 4 node(s))
    └── L2 [corp.internal/rack-slice]: 4 total domains (4 domain(s) of 2 node(s))
      └── L3 [kubernetes.io/hostname]: 8 total domains (8 domain(s) of 1 node(s))
```

---

## 4. Initial Running Pods & Initial Cluster Utilization at $t_0$

At scenario start ($t_0 = 2026-09-01T00:00:00Z$), **`2`** running `Pod` objects are pre-placed across **`2`** of the **`8`** cluster nodes (`25.0%` of nodes occupied; `6` nodes completely free).

### 4.1 Initial Cluster Utilization Breakdown

| Resource | Initial Pods Requested | Cluster Allocatable | Free Allocatable at $t_0$ | Initial Utilization (% Allocatable) | Initial Utilization (% Capacity) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `cpu` | **32 cores** | 128 cores | 96 cores | **25.00%** | 25.00% |
| `memory` | **128 GiB** | 512 GiB | 384 GiB | **25.00%** | 25.00% |
| `pods` | **2** | 880 | 878 | **0.23%** | 0.23% |
| `google.com/tpu` | **8** | 32 | 24 | **25.00%** | 25.00% |

### 4.2 Initial Pod Remaining Lifetimes & Request Profiles

- **Pods with No Deletion Event (Run Entire Scenario / Infinite Duration)**: **2** pods
- **Pods per Occupied Node (`2` active nodes)**: `min=1`, `P50=1`, `AVG=1.00`, `P90=1`, `max=1`
- **Initial Pods by Namespace**: `ns-corp-tas`: **2**

| Rank | Initial Pod Resource Request Profile | Pod Count | Share of Initial Pods |
| :---: | :--- | ---: | ---: |
| `1` | `cpu: 16`, `google.com/tpu: 4`, `memory: 64Gi` | **2** | 100.0% |

---

## 5. Kueue Setup: ResourceFlavors, Cohorts, ClusterQueues, Namespaces & LocalQueues

### 5.0 Kueue Controller `Configuration` (`infra.json`)

When replaying this scenario, `testrunner.py` applies the following declarative Kueue `Configuration` statement into `ConfigMap/kueue-manager-config` when deploying the `kueue-optimizer` chamber:

```yaml
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
```

### 5.1 ResourceFlavors (`ResourceFlavor`) & Topology Binding

| ResourceFlavor Name | Bound `topologyName` | Node Selector Labels (`spec.nodeLabels`) | Node Taints / Tolerations |
| :--- | :--- | :--- | :--- |
| `rf-corp-tas` | `topo-corp-fabric` | `public.example.com/internal-fleet=secret-fleet-9`, `tier1.public.example.com/hw-class=tpu-v7x` | none |

### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)

| Priority Class Name | Priority `value` | API Version | Description |
| :--- | ---: | :--- | :--- |
| `prio-tas-std` | **`500`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-corp-tas` | *(standalone)* | `StrictFIFO` | `1` | `rf-corp-tas` | **128 cores** | **512 GiB** | **32** | unbounded (default) | `Never` / `Never` / `Never` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **128 cores** (100.0% of cluster) | **512 GiB** (100.0% of cluster) | **32** (100.0% of cluster) | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`1`)**: `ns-corp-tas`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `ns-corp-tas` | `lq-corp-tas` | `cq-corp-tas` | Yes | *(standalone)* | **5** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-09-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-09-01T00:00:01Z` (offset `+1.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-09-01T00:00:15Z` (offset `+15.00s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **14.0s** |
| **Unadmitted Workload Submission Count** | **5** workloads (plus **0** pre-admitted at $t_0$) |
| **Mean Arrival Rate ($\lambda$)** | **21.43 workloads/min** (**1285.7 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=0.20s`, `P50=0.40s`, `AVG=3.50s`, `P90=9.28s`, `P99=12.63s`, `max=13.00s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=5, span=14.0s) ===
  [   0.0s -    1.2s] |     4 ( 80.0%) | ████████████████████████████████
  [   1.2s -    2.3s] |     0 (  0.0%) | 
  [   2.3s -    3.5s] |     0 (  0.0%) | 
  [   3.5s -    4.7s] |     0 (  0.0%) | 
  [   4.7s -    5.8s] |     0 (  0.0%) | 
  [   5.8s -    7.0s] |     0 (  0.0%) | 
  [   7.0s -    8.2s] |     0 (  0.0%) | 
  [   8.2s -    9.3s] |     0 (  0.0%) | 
  [   9.3s -   10.5s] |     0 (  0.0%) | 
  [  10.5s -   11.7s] |     0 (  0.0%) | 
  [  11.7s -   12.8s] |     0 (  0.0%) | 
  [  12.8s -   14.0s] |     1 ( 20.0%) | ████████
```

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 14s$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`google.com/tpu`** *(bottleneck)* | 32 | `0.13` `google.com/tpu`-h | `14.5s` | **103.57%** | **0.07%** |
| `cpu` | 128 cores | `0.52` core-h | `14.5s` | 103.57% | 0.07% |
| `memory` | 512 GiB | `2.06` GiB-h | `14.5s` | 103.57% | 0.07% |

#### Part 3 — Recommended `testrunner.py` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)

| Target Wall-Clock Window ($T_{\text{target}}$) | Bottleneck Resource ($r^*$) | Recommended `--speedup` ($N_{100\%}$) | Recommended `--duration` | Compressed Arrival Span ($T_{\text{test}} / N_{100\%}$) | Execution & Drain Behavior |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`5m` (`300s`)** | `google.com/tpu` | **`--speedup 0.048`** | **`--duration 5m`** | `289.7s` | All arrivals submit within `289.7s` (≤ `300s`); `--duration 5m` captures `100%` of arrivals and `100.0%` full-cluster work in `5m`. |
| **`10m` (`600s`)** | `google.com/tpu` | **`--speedup 0.024`** | **`--duration 10m`** | `579.3s` | All arrivals submit within `579.3s` (≤ `600s`); `--duration 10m` captures `100%` of arrivals and `100.0%` full-cluster work in `10m`. |

```bash
# Run at 100% offered google.com/tpu saturation in a 5-minute (300s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations --speedup 0.048 --duration 5m

# Run at 100% offered google.com/tpu saturation in a 10-minute (600s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations --speedup 0.024 --duration 10m
```

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-Hours | `google.com/tpu` Saturation | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: |
| `prio-tas-std` | `500` | 5 | 100.0% | 10 | `2 / 2 / 2 / 2` | `12s / 12s / 12s / 12s` | 0.1 | **103.57%** | 103.57% | 103.57% |
| **ALL (Total)** | — | **5** | 100.0% | 10 | `2 / 2 / 2 / 2` | `12s / 12s / 12s / 12s` | 0.1 | **103.57%** | **103.57%** | **103.57%** |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-h | Cluster `google.com/tpu` Saturation | Target CQ Nominal Quota Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `ns-corp-tas/lq-corp-tas` | `cq-corp-tas` | **5** | 100.0% | 10 | `12s / 12s / 12s / 12s` | 0.1 | **103.57%** | **103.57%** | `prio-tas-std`:5 |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>ns-corp-tas/lq-corp-tas</code> → ClusterQueue <code>cq-corp-tas</code></b> (5 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `prio-tas-std` | `500` | **5** | 100.0% | 10 | `12s / 12s / 12s / 12s` | 103.57% | 103.57% |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=5 | min=10s, p50=12s (0.2m), avg=11.6s (0.2m), p90=12s (0.2m), p99=12s (0.2m), max=12s ===
  < 1m   (0-60s)       |     5 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```

#### Per-Priority Duration Histograms

```text
=== Priority: prio-tas-std (value=500) | count=5 | min=10s, p50=12s (0.2m), avg=11.6s (0.2m), p90=12s (0.2m), p99=12s (0.2m), max=12s ===
  < 1m   (0-60s)       |     5 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```
