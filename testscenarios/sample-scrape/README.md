# Test Scenario Summary: `sample-scrape`

> **Auto-generated scenario analysis** from [`testscenarios/sample-scrape/infra.json`](./infra.json), [`testscenarios/sample-scrape/workflows.json`](./workflows.json), and [`testscenarios/sample-scrape/execution-time.json`](./execution-time.json) via [`cmd/kueue-optimizer`](../../cmd/kueue-optimizer).

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/sample-scrape` |
| **Raw Event Counts** | `infra.json`: **391** events · `workflows.json`: **4,000** events · `execution-time.json`: **8,000** events |
| **Cluster Capacity** | **320 nodes** · `71,680 cores` · `307,200 GiB (300.0 TiB)` · `1,280` `google.com/tpu` (1 distinct node group) |
| **Topology Configuration** | **1** `Topology` CRD(s) (`tpu-v7x-topology`) |
| **Initial In-Flight Pods at $t_0$** | **0** pods across **0** / 320 nodes (initial `google.com/tpu` utilization: **0.00%**) |
| **Kueue Objects** | **1** `ResourceFlavor`(s) · **4** `Cohort`(s) · **20** `ClusterQueue`(s) · **20** `LocalQueue`(s) · **4** `WorkloadPriorityClass`(es) |
| **Kueue Controller `Configuration`** | `fairSharing`: enabled (`[LessThanOrEqualToFinalShare, LessThanInitialShare]`) · `admissionFairSharing`: disabled |
| **Test Arrival Window ($T_{\text{test}}$)** | **21,600.0s (6.00h / 06:00:00)** (`2026-09-01T00:00:00Z` $\rightarrow$ `2026-09-01T06:00:00Z`) |
| **Unadmitted Workloads** | **4,000** `NotAdmitted` arrivals (10,964 total pods; gang size min=1, p50=1, p90=4, max=128) + **0** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=300s (5.0m)`, `P50=631s (10.5m)`, `AVG=858s (14.3m)`, `P90=1646s (27.4m)`, `P99=3738s (1.04h)`, `max=7200s (2.00h)` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | `google.com/tpu`: **200.00%** · `cpu`: **196.43%** · `memory`: **187.50%** *(over $T_{\text{test}} = 21600s (6.00h)$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | `google.com/tpu`: **200.00%** · `cpu`: **196.43%** · `memory`: **187.50%** *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. `100%`-Saturation Replay Settings (`5m` & `10m`)** | **5m (`300s`)**: `--speedup 144.0 --duration 5m` *(smoke-only)* · **10m (`600s`)**: `--speedup 72.00 --duration 10m` *(smoke-only)* *(bottleneck: `google.com/tpu`, $T_{100\%} = 43,200.0s (12.00h / 12:00:00)$)* |
| **4. Time-Compression Fidelity Limits (`SPEEDUP.md`)** | decision-grade: `--speedup <= 23` *(limited by harmonic-mean job duration)* · screening: `--speedup <= 35` *(limited by workload arrival rate)*. Faster replays are smoke-only. |

---

## 2. Cluster Nodes & Distinct Node Groups

The cluster contains **320** `v1/Node` objects partitioned into **1** distinct hardware/label configuration group(s).

### 2.1 Aggregate Physical Cluster Capacity & Allocatable Resources

| Resource | Total Capacity | Total Allocatable | Per-Node Average (Capacity) |
| :--- | ---: | ---: | ---: |
| `nodes` | **320** | **320** | `1` |
| `cpu` | **71,680 cores** | **71,680 cores** | 224 cores |
| `memory` | **307,200 GiB (300.0 TiB)** | **307,200 GiB (300.0 TiB)** | 960 GiB |
| `pods` | **35,200** | **35,200** | 110 |
| `google.com/tpu` | **1,280** | **1,280** | 4 |

### 2.2 Summary of Distinct Node Groups

| Group | Node Count | Share | Sample Node Name | `cpu` / Node | `memory` / Node | `pods` / Node | `google.com/tpu` / Node | Key Identifying Labels |
| :--- | ---: | ---: | :--- | ---: | ---: | ---: | ---: | :--- |
| **Group 1: `tpu7x-standard-4t` / pool=`tpu-v7x-pool-*` (20 pools)** | **320** | 100.0% | `tpu-node-000` | `224` | `960Gi` | `110` | 4 | `cloud.google.com/gce-machine-type=tpu7x-standard-4t`, `cloud.google.com/gke-nodepool=tpu-v7x-pool-00`, `cloud.google.com/gke-tpu-accelerator=tpu7x`, `cloud.google.com/gke-tpu-ici-health=HEALTHY`, `cloud.google.com/gke-tpu-node-health=HEALTHY` |

### 2.3 Sample Node Manifest (YAML) from Each Distinct Group

#### Group 1: `tpu7x-standard-4t` / pool=`tpu-v7x-pool-*` (20 pools) — Sample Node `tpu-node-000` (320 nodes in group)

```yaml
apiVersion: v1
kind: Node
metadata:
  name: tpu-node-000
  uid: 828d9667-a19b-37d4-20e6-d674f28cb475
  labels:
    cloud.google.com/gce-machine-type: tpu7x-standard-4t
    cloud.google.com/gce-topology-block: block-00
    cloud.google.com/gke-nodepool: tpu-v7x-pool-00
    cloud.google.com/gke-tpu-accelerator: tpu7x
    cloud.google.com/gke-tpu-ici-health: HEALTHY
    cloud.google.com/gke-tpu-node-health: HEALTHY
    cloud.google.com/gke-tpu-partition-2x2x1-id: b00-c00-p221-00
    cloud.google.com/gke-tpu-partition-2x2x1-state: HEALTHY
    cloud.google.com/gke-tpu-partition-2x2x2-id: b00-c00-p222-0
    cloud.google.com/gke-tpu-partition-2x2x2-state: HEALTHY
    cloud.google.com/gke-tpu-partition-2x2x4-id: b00-c00-p224-0
    cloud.google.com/gke-tpu-partition-2x2x4-state: HEALTHY
    cloud.google.com/gke-tpu-partition-2x4x4-id: b00-c00-p244-0
    cloud.google.com/gke-tpu-partition-2x4x4-state: HEALTHY
    cloud.google.com/gke-tpu-partition-4x4x4-id: b00-c00
    cloud.google.com/gke-tpu-partition-4x4x4-state: HEALTHY
    cloud.google.com/gke-tpu-slice-health: HEALTHY
    kubernetes.io/arch: amd64
    kubernetes.io/hostname: tpu-node-000
    kubernetes.io/os: linux
    kubernetes.io/role: agent
    kueue-optimizer.gke.io/node-role: agent
    node-role.kubernetes.io/agent: ""
    type: kwok
  annotations:
    kueue-optimizer.gke.io/node-accel-count: "4"
    kueue-optimizer.gke.io/node-accel-resource: google.com/tpu
    kueue-optimizer.gke.io/node-cpu: "224"
    kueue-optimizer.gke.io/node-memory: 960Gi
    kueue-optimizer.gke.io/node-pods: "110"
    kwok.x-k8s.io/node: fake
    node.alpha.kubernetes.io/ttl: "0"
spec: {}
status:
  allocatable:
    cpu: "224"
    google.com/tpu: "4"
    memory: 960Gi
    pods: "110"
  capacity:
    cpu: "224"
    google.com/tpu: "4"
    memory: 960Gi
    pods: "110"
  conditions:
    - message: kwok kubelet is posting ready status
      reason: KubeletReady
      status: "True"
      type: Ready
  phase: Running
```

---

## 3. Cluster Topology & Node Distribution

This scenario defines **1** Kueue `Topology` resource(s) for Topology-Aware Scheduling (`TAS`):

### 3.1 Topology `tpu-v7x-topology` (7 Hierarchy Levels)

```yaml
apiVersion: kueue.x-k8s.io/v1beta2
kind: Topology
metadata:
  name: tpu-v7x-topology
  uid: 5ad45bfc-9c36-e5f7-e604-9076c481db65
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

#### Node Distribution Across `tpu-v7x-topology` Hierarchy Levels

| Level | Topology Label (`nodeLabel`) | Distinct Domains | Nodes w/ Label | Min Nodes/Domain | Median (P50) | Mean Nodes/Domain | Max Nodes/Domain | Domain Balance | Sample Domain Counts |
| :---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- | :--- |
| `L1` | `cloud.google.com/gce-topology-block` | **3** | `320 / 320` | `64` | `128` | `106.7` | `128` | Asymmetric (`64..128`) | 2 domains × 128 nodes, 1 domain × 64 nodes |
| `L2` | `cloud.google.com/gke-tpu-partition-4x4x4-id` | **20** | `320 / 320` | `16` | `16` | `16.0` | `16` | Uniform | `b00-c00` (16), `b00-c01` (16), `b00-c02` (16), … (20x `16` nodes) |
| `L3` | `cloud.google.com/gke-tpu-partition-2x4x4-id` | **40** | `320 / 320` | `8` | `8` | `8.0` | `8` | Uniform | `b00-c00-p244-0` (8), `b00-c00-p244-1` (8), `b00-c01-p244-0` (8), … (40x `8` nodes) |
| `L4` | `cloud.google.com/gke-tpu-partition-2x2x4-id` | **80** | `320 / 320` | `4` | `4` | `4.0` | `4` | Uniform | `b00-c00-p224-0` (4), `b00-c00-p224-1` (4), `b00-c00-p224-2` (4), … (80x `4` nodes) |
| `L5` | `cloud.google.com/gke-tpu-partition-2x2x2-id` | **160** | `320 / 320` | `2` | `2` | `2.0` | `2` | Uniform | `b00-c00-p222-0` (2), `b00-c00-p222-1` (2), `b00-c00-p222-2` (2), … (160x `2` nodes) |
| `L6` | `cloud.google.com/gke-tpu-partition-2x2x1-id` | **320** | `320 / 320` | `1` | `1` | `1.0` | `1` | Uniform | `b00-c00-p221-00` (1), `b00-c00-p221-01` (1), `b00-c00-p221-02` (1), … (320x `1` nodes) |
| `L7` | `kubernetes.io/hostname` | **320** | `320 / 320` | `1` | `1` | `1.0` | `1` | Uniform | `tpu-node-000` (1), `tpu-node-001` (1), `tpu-node-002` (1), … (320x `1` nodes) |

#### Hierarchical Tree Branching Summary (`tpu-v7x-topology`)

```text
Cluster Total: 320 nodes
  └── L1 [cloud.google.com/gce-topology-block]: 3 total domains (2 domain(s) of 128 node(s), 1 domain(s) of 64 node(s))
    └── L2 [cloud.google.com/gke-tpu-partition-4x4x4-id]: 20 total domains (20 domain(s) of 16 node(s))
      └── L3 [cloud.google.com/gke-tpu-partition-2x4x4-id]: 40 total domains (40 domain(s) of 8 node(s))
        └── L4 [cloud.google.com/gke-tpu-partition-2x2x4-id]: 80 total domains (80 domain(s) of 4 node(s))
          └── L5 [cloud.google.com/gke-tpu-partition-2x2x2-id]: 160 total domains (160 domain(s) of 2 node(s))
            └── L6 [cloud.google.com/gke-tpu-partition-2x2x1-id]: 320 total domains (320 domain(s) of 1 node(s))
              └── L7 [kubernetes.io/hostname]: 320 total domains (320 domain(s) of 1 node(s))
```

---

## 4. Initial Running Pods & Initial Cluster Utilization at $t_0$

- **Initial Running Pods in `infra.json`**: **`0`** (the cluster starts completely empty at $t_0 = 2026-09-01T00:00:00Z$).
- **Initial Cluster Utilization**: **`0.00%`** across all resources (`cpu`, `memory`, `pods`, accelerators).

---

## 5. Kueue Setup: ResourceFlavors, Cohorts, ClusterQueues, Namespaces & LocalQueues

### 5.0 Kueue Controller `Configuration` (`infra.json`)

When replaying this scenario, `kueue-optimizer testrunner` applies the following declarative Kueue `Configuration` statement into `ConfigMap/kueue-manager-config` when deploying the `kueue-optimizer` chamber:

```yaml
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
fairSharing:
  preemptionStrategies:
    - LessThanOrEqualToFinalShare
    - LessThanInitialShare
```

### 5.1 ResourceFlavors (`ResourceFlavor`) & Topology Binding

| ResourceFlavor Name | Bound `topologyName` | Node Selector Labels (`spec.nodeLabels`) | Node Taints / Tolerations |
| :--- | :--- | :--- | :--- |
| `tpu-v7x-flavor` | `tpu-v7x-topology` | `cloud.google.com/gke-tpu-accelerator=tpu7x`, `type=kwok` | none |

### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)

| Priority Class Name | Priority `value` | API Version | Description |
| :--- | ---: | :--- | :--- |
| `herojob` | **`2000`** | `kueue.x-k8s.io/v1beta2` | — |
| `high` | **`1000`** | `kueue.x-k8s.io/v1beta2` | — |
| `medium` | **`500`** | `kueue.x-k8s.io/v1beta2` | — |
| `low` | **`100`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### Cohort Configuration

| Cohort Name | Explicit CRD in `infra.json` | Parent Cohort | Fair-Sharing Weight | Member ClusterQueues | Direct Cohort Remainder Quota |
| :--- | :---: | :--- | :---: | :---: | :--- |
| `cohort-alpha` | Yes | `cohort-root` | `0.5` | **7** (`cq-alpha-01`, `cq-alpha-02`, `cq-alpha-03`, `cq-alpha-04`, `cq-alpha-05`, `cq-alpha-06`, `cq-alpha-07`) | `cpu`: 0 cores, `memory`: 0 GiB, `google.com/tpu`: 0 |
| `cohort-beta` | Yes | `cohort-root` | `1` | **7** (`cq-beta-01`, `cq-beta-02`, `cq-beta-03`, `cq-beta-04`, `cq-beta-05`, `cq-beta-06`, `cq-beta-07`) | `cpu`: 0 cores, `memory`: 0 GiB, `google.com/tpu`: 0 |
| `cohort-gamma` | Yes | `cohort-root` | `4` | **6** (`cq-gamma-01`, `cq-gamma-02`, `cq-gamma-03`, `cq-gamma-04`, `cq-gamma-05`, `cq-gamma-06`) | `cpu`: 0 cores, `memory`: 0 GiB, `google.com/tpu`: 0 |
| `cohort-root` | Yes | *(root)* | `1` | **0** (none) | `cpu`: 0 cores, `memory`: 0 GiB, `google.com/tpu`: 0 |

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-alpha-01` | `cohort-alpha` | `StrictFIFO` | `0.5` | `tpu-v7x-flavor` | **7,168 cores** | **30,720 GiB (30.0 TiB)** | **128** | lend: `cpu=3584`, `google.com/tpu=64`, `memory=15360Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-alpha-02` | `cohort-alpha` | `StrictFIFO` | `0.5` | `tpu-v7x-flavor` | **5,376 cores** | **23,040 GiB (22.5 TiB)** | **96** | lend: `cpu=2688`, `google.com/tpu=48`, `memory=11520Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-alpha-03` | `cohort-alpha` | `StrictFIFO` | `0.5` | `tpu-v7x-flavor` | **3,584 cores** | **15,360 GiB (15.0 TiB)** | **64** | lend: `cpu=1792`, `google.com/tpu=32`, `memory=7680Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-alpha-04` | `cohort-alpha` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **3,584 cores** | **15,360 GiB (15.0 TiB)** | **64** | borrow: `cpu=1792`, `google.com/tpu=32`, `memory=7680Gi`; lend: `cpu=1792`, `google.com/tpu=32`, `memory=7680Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-alpha-05` | `cohort-alpha` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **3,584 cores** | **15,360 GiB (15.0 TiB)** | **64** | borrow: `cpu=1792`, `google.com/tpu=32`, `memory=7680Gi`; lend: `cpu=1792`, `google.com/tpu=32`, `memory=7680Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-alpha-06` | `cohort-alpha` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **2,688 cores** | **11,520 GiB** | **48** | borrow: `cpu=1344`, `google.com/tpu=24`, `memory=5760Gi`; lend: `cpu=1344`, `google.com/tpu=24`, `memory=5760Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-alpha-07` | `cohort-alpha` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **2,688 cores** | **11,520 GiB** | **48** | borrow: `cpu=1344`, `google.com/tpu=24`, `memory=5760Gi`; lend: `cpu=1344`, `google.com/tpu=24`, `memory=5760Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-beta-01` | `cohort-beta` | `StrictFIFO` | `0.5` | `tpu-v7x-flavor` | **5,376 cores** | **23,040 GiB (22.5 TiB)** | **96** | lend: `cpu=2688`, `google.com/tpu=48`, `memory=11520Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-beta-02` | `cohort-beta` | `StrictFIFO` | `0.5` | `tpu-v7x-flavor` | **4,480 cores** | **19,200 GiB** | **80** | lend: `cpu=2240`, `google.com/tpu=40`, `memory=9600Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-beta-03` | `cohort-beta` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **3,584 cores** | **15,360 GiB (15.0 TiB)** | **64** | borrow: `cpu=1792`, `google.com/tpu=32`, `memory=7680Gi`; lend: `cpu=1792`, `google.com/tpu=32`, `memory=7680Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-beta-04` | `cohort-beta` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **3,584 cores** | **15,360 GiB (15.0 TiB)** | **64** | borrow: `cpu=1792`, `google.com/tpu=32`, `memory=7680Gi`; lend: `cpu=1792`, `google.com/tpu=32`, `memory=7680Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-beta-05` | `cohort-beta` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **3,584 cores** | **15,360 GiB (15.0 TiB)** | **64** | borrow: `cpu=1792`, `google.com/tpu=32`, `memory=7680Gi`; lend: `cpu=1792`, `google.com/tpu=32`, `memory=7680Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-beta-06` | `cohort-beta` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **2,688 cores** | **11,520 GiB** | **48** | borrow: `cpu=1344`, `google.com/tpu=24`, `memory=5760Gi`; lend: `cpu=1344`, `google.com/tpu=24`, `memory=5760Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-beta-07` | `cohort-beta` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **1,792 cores** | **7,680 GiB** | **32** | borrow: `cpu=896`, `google.com/tpu=16`, `memory=3840Gi`; lend: `cpu=896`, `google.com/tpu=16`, `memory=3840Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-gamma-01` | `cohort-gamma` | `StrictFIFO` | `0.5` | `tpu-v7x-flavor` | **4,480 cores** | **19,200 GiB** | **80** | lend: `cpu=1120`, `google.com/tpu=20`, `memory=4800Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-gamma-02` | `cohort-gamma` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **3,584 cores** | **15,360 GiB (15.0 TiB)** | **64** | borrow: `cpu=1792`, `google.com/tpu=32`, `memory=7680Gi`; lend: `cpu=896`, `google.com/tpu=16`, `memory=3840Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-gamma-03` | `cohort-gamma` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **3,584 cores** | **15,360 GiB (15.0 TiB)** | **64** | borrow: `cpu=1792`, `google.com/tpu=32`, `memory=7680Gi`; lend: `cpu=896`, `google.com/tpu=16`, `memory=3840Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-gamma-04` | `cohort-gamma` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **2,688 cores** | **11,520 GiB** | **48** | borrow: `cpu=1344`, `google.com/tpu=24`, `memory=5760Gi`; lend: `cpu=672`, `google.com/tpu=12`, `memory=2880Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-gamma-05` | `cohort-gamma` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **1,792 cores** | **7,680 GiB** | **32** | borrow: `cpu=896`, `google.com/tpu=16`, `memory=3840Gi`; lend: `cpu=0`, `google.com/tpu=0`, `memory=0Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| `cq-gamma-06` | `cohort-gamma` | `StrictFIFO` | `2` | `tpu-v7x-flavor` | **1,792 cores** | **7,680 GiB** | **32** | borrow: `cpu=896`, `google.com/tpu=16`, `memory=3840Gi`; lend: `cpu=0`, `google.com/tpu=0`, `memory=0Gi` | `LowerPriority` / `Any` / `LowerPriority` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **71,680 cores** (100.0% of cluster) | **307,200 GiB (300.0 TiB)** (100.0% of cluster) | **1,280** (100.0% of cluster) | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`20`)**: `ns-alpha-01`, `ns-alpha-02`, `ns-alpha-03`, `ns-alpha-04`, `ns-alpha-05`, `ns-alpha-06`, `ns-alpha-07`, `ns-beta-01`, `ns-beta-02`, `ns-beta-03`, `ns-beta-04`, `ns-beta-05`, `ns-beta-06`, `ns-beta-07`, `ns-gamma-01`, `ns-gamma-02`, `ns-gamma-03`, `ns-gamma-04`, `ns-gamma-05`, `ns-gamma-06`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `ns-alpha-01` | `lq-default` | `cq-alpha-01` | Yes | `cohort-alpha` | **565** |
| `ns-alpha-02` | `lq-default` | `cq-alpha-02` | Yes | `cohort-alpha` | **459** |
| `ns-alpha-03` | `lq-default` | `cq-alpha-03` | Yes | `cohort-alpha` | **359** |
| `ns-alpha-04` | `lq-default` | `cq-alpha-04` | Yes | `cohort-alpha` | **272** |
| `ns-alpha-05` | `lq-default` | `cq-alpha-05` | Yes | `cohort-alpha` | **243** |
| `ns-alpha-06` | `lq-default` | `cq-alpha-06` | Yes | `cohort-alpha` | **139** |
| `ns-alpha-07` | `lq-default` | `cq-alpha-07` | Yes | `cohort-alpha` | **123** |
| `ns-beta-01` | `lq-default` | `cq-beta-01` | Yes | `cohort-beta` | **362** |
| `ns-beta-02` | `lq-default` | `cq-beta-02` | Yes | `cohort-beta` | **294** |
| `ns-beta-03` | `lq-default` | `cq-beta-03` | Yes | `cohort-beta` | **198** |
| `ns-beta-04` | `lq-default` | `cq-beta-04` | Yes | `cohort-beta` | **160** |
| `ns-beta-05` | `lq-default` | `cq-beta-05` | Yes | `cohort-beta` | **138** |
| `ns-beta-06` | `lq-default` | `cq-beta-06` | Yes | `cohort-beta` | **79** |
| `ns-beta-07` | `lq-default` | `cq-beta-07` | Yes | `cohort-beta` | **33** |
| `ns-gamma-01` | `lq-default` | `cq-gamma-01` | Yes | `cohort-gamma` | **194** |
| `ns-gamma-02` | `lq-default` | `cq-gamma-02` | Yes | `cohort-gamma` | **155** |
| `ns-gamma-03` | `lq-default` | `cq-gamma-03` | Yes | `cohort-gamma` | **95** |
| `ns-gamma-04` | `lq-default` | `cq-gamma-04` | Yes | `cohort-gamma` | **66** |
| `ns-gamma-05` | `lq-default` | `cq-gamma-05` | Yes | `cohort-gamma` | **35** |
| `ns-gamma-06` | `lq-default` | `cq-gamma-06` | Yes | `cohort-gamma` | **31** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-09-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-09-01T00:00:00Z` (offset `+0.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-09-01T06:00:00Z` (offset `+21600.00s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **21,600.0s (6.00h / 06:00:00)** |
| **Unadmitted Workload Submission Count** | **4,000** workloads (plus **0** pre-admitted at $t_0$) |
| **Mean Arrival Rate ($\lambda$)** | **11.11 workloads/min** (**666.5 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=0.00s`, `P50=3.63s`, `AVG=5.40s`, `P90=12.16s`, `P99=26.19s`, `max=58.83s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=4,000, span=21,600.0s (6.00h / 06:00:00)) ===
  [ 0.00h -  0.50h] |   336 (  8.4%) | █████████████████████
  [ 0.50h -  1.00h] |   377 (  9.4%) | ████████████████████████
  [ 1.00h -  1.50h] |   351 (  8.8%) | ██████████████████████
  [ 1.50h -  2.00h] |   380 (  9.5%) | ████████████████████████
  [ 2.00h -  2.50h] |   507 ( 12.7%) | ████████████████████████████████
  [ 2.50h -  3.00h] |   459 ( 11.5%) | █████████████████████████████
  [ 3.00h -  3.50h] |   315 (  7.9%) | ████████████████████
  [ 3.50h -  4.00h] |   266 (  6.7%) | █████████████████
  [ 4.00h -  4.50h] |   300 (  7.5%) | ███████████████████
  [ 4.50h -  5.00h] |   280 (  7.0%) | ██████████████████
  [ 5.00h -  5.50h] |   199 (  5.0%) | █████████████
  [ 5.50h -  6.00h] |   230 (  5.8%) | ███████████████
```

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 21600s (6.00h)$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`google.com/tpu`** *(bottleneck)* | 1,280 | `15,360.00` `google.com/tpu`-h | `43,200.0s (12.00h / 12:00:00)` | **200.00%** | **200.00%** |
| `cpu` | 71,680 cores | `844,800.00` core-h | `42,428.6s (11.79h / 11:47:09)` | 196.43% | 196.43% |
| `memory` | 307,200 GiB (300.0 TiB) | `3,456,000.00` GiB-h | `40,500.0s (11.25h / 11:15:00)` | 187.50% | 187.50% |

#### Part 3 — `kueue-optimizer testrunner` Settings for `100%` Offered Saturation in `5m` (`300s`) & `10m` (`600s`)

| Target Wall-Clock Window ($T_{\text{target}}$) | Bottleneck Resource ($r^*$) | `--speedup` ($N_{100\%}$) | `--duration` | Compressed Arrival Span ($T_{\text{test}} / N_{100\%}$) | Execution & Drain Behavior |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`5m` (`300s`)** | `google.com/tpu` | **`--speedup 144.0`** | **`--duration 5m`** | `150.0s` | All arrivals submit within `150.0s` (≤ `300s`); `--duration 5m` captures `100%` of arrivals and `100.0%` full-cluster work in `5m`. **Time-compression fidelity (`SPEEDUP.md`): smoke-only, it exceeds the screening limits and scheduling metrics are not representative.** |
| **`10m` (`600s`)** | `google.com/tpu` | **`--speedup 72.00`** | **`--duration 10m`** | `300.0s` | All arrivals submit within `300.0s` (≤ `600s`); `--duration 10m` captures `100%` of arrivals and `100.0%` full-cluster work in `10m`. **Time-compression fidelity (`SPEEDUP.md`): smoke-only, it exceeds the screening limits and scheduling metrics are not representative.** |

```bash
# Run at 100% offered google.com/tpu saturation in a 5m (300s) wall-clock window:
./bin/kueue-optimizer testrunner testscenarios/sample-scrape --speedup 144.0 --duration 5m

# Run at 100% offered google.com/tpu saturation in a 10m (600s) wall-clock window:
./bin/kueue-optimizer testrunner testscenarios/sample-scrape --speedup 72.00 --duration 10m
```

#### `SPEEDUP.md` Trace-Content Limits: Largest `--speedup` for This Trace

Part 3 only matches offered work to cluster capacity. The limits below apply rules 1 and 2 of `SPEEDUP.md` to this trace: harmonic-mean job duration `578s (9.6m)`, shortest job `300s (5.0m)`, and average arrival rates `0.185` workloads/s and `0.508` pods/s. They do not cover peak arrival bursts, host-cluster parallelism, or the post-run sanity checks. Replays are not deterministic, so run the listed number of replicates per arm.

| Evaluation Goal | Largest `--speedup` | Limited By | `--duration` for the Full Arrival Window | Replicates per Arm |
| :--- | :---: | :--- | :---: | :---: |
| **decision-grade** | `--speedup 23` | harmonic-mean job duration | `--duration 940s` (`15.7m`) | 3 |
| **screening** | `--speedup 35` | workload arrival rate | `--duration 618s` (`10.3m`) | 3 |

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-Hours | `google.com/tpu` Saturation | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: |
| `herojob` | `2000` | 36 | 0.9% | 1,664 | `32 / 32 / 64 / 128` | `2471s / 2624s / 4446s / 6311s` | 4,694.3 | **61.12%** | 60.03% | 57.30% |
| `high` | `1000` | 264 | 6.6% | 1,690 | `1 / 4 / 16 / 16` | `1886s / 2142s / 3722s / 6478s` | 3,880.5 | **50.53%** | 49.63% | 47.37% |
| `medium` | `500` | 1,100 | 27.5% | 3,264 | `1 / 2 / 8 / 16` | `938s / 1099s / 1877s / 3453s` | 3,896.6 | **50.74%** | 49.83% | 47.57% |
| `low` | `100` | 2,600 | 65.0% | 4,346 | `1 / 1 / 4 / 8` | `500s / 601s / 1022s / 1924s` | 2,888.5 | **37.61%** | 36.94% | 35.26% |
| **ALL (Total)** | — | **4,000** | 100.0% | 10,964 | `1 / 1 / 4 / 128` | `631s / 858s / 1646s / 3738s` | 15,360.0 | **200.00%** | **196.43%** | **187.50%** |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-h | Cluster `google.com/tpu` Saturation | Target CQ Nominal Quota Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `ns-alpha-01/lq-default` | `cq-alpha-01` | **565** | 14.1% | 1,838 | `637s / 858s / 1604s / 3725s` | 3,141.0 | **40.90%** | **408.99%** | `herojob`:12, `high`:37, `medium`:156, `low`:360 |
| `ns-alpha-02/lq-default` | `cq-alpha-02` | **459** | 11.5% | 1,267 | `648s / 873s / 1687s / 3250s` | 2,092.1 | **27.24%** | **363.21%** | `herojob`:4, `high`:31, `medium`:113, `low`:311 |
| `ns-beta-01/lq-default` | `cq-beta-01` | **362** | 9.1% | 1,418 | `636s / 901s / 1768s / 4596s` | 2,383.8 | **31.04%** | **413.86%** | `herojob`:13, `high`:19, `medium`:106, `low`:224 |
| `ns-alpha-03/lq-default` | `cq-alpha-03` | **359** | 9.0% | 943 | `635s / 878s / 1725s / 3608s` | 1,272.2 | **16.57%** | **331.30%** | `herojob`:3, `high`:23, `medium`:99, `low`:234 |
| `ns-beta-02/lq-default` | `cq-beta-02` | **294** | 7.3% | 771 | `620s / 837s / 1548s / 3001s` | 1,022.2 | **13.31%** | **212.96%** | `herojob`:2, `high`:21, `medium`:86, `low`:185 |
| `ns-alpha-04/lq-default` | `cq-alpha-04` | **272** | 6.8% | 629 | `557s / 767s / 1352s / 3323s` | 666.0 | **8.67%** | **173.43%** | `high`:15, `medium`:60, `low`:197 |
| `ns-alpha-05/lq-default` | `cq-alpha-05` | **243** | 6.1% | 596 | `680s / 838s / 1477s / 3523s` | 651.1 | **8.48%** | **169.57%** | `high`:12, `medium`:81, `low`:150 |
| `ns-beta-03/lq-default` | `cq-beta-03` | **198** | 5.0% | 492 | `664s / 880s / 1613s / 3720s` | 649.1 | **8.45%** | **169.04%** | `high`:16, `medium`:62, `low`:120 |
| `ns-gamma-01/lq-default` | `cq-gamma-01` | **194** | 4.8% | 496 | `628s / 792s / 1522s / 2354s` | 539.1 | **7.02%** | **112.32%** | `herojob`:2, `high`:8, `medium`:47, `low`:137 |
| `ns-beta-04/lq-default` | `cq-beta-04` | **160** | 4.0% | 362 | `602s / 859s / 1556s / 4100s` | 433.1 | **5.64%** | **112.79%** | `high`:10, `medium`:44, `low`:106 |
| `ns-gamma-02/lq-default` | `cq-gamma-02` | **155** | 3.9% | 420 | `685s / 951s / 1853s / 3998s` | 560.7 | **7.30%** | **146.01%** | `high`:16, `medium`:48, `low`:91 |
| `ns-alpha-06/lq-default` | `cq-alpha-06` | **139** | 3.5% | 346 | `638s / 812s / 1609s / 3003s` | 361.9 | **4.71%** | **125.66%** | `high`:12, `medium`:34, `low`:93 |
| `ns-beta-05/lq-default` | `cq-beta-05` | **138** | 3.5% | 314 | `637s / 911s / 1775s / 4288s` | 439.1 | **5.72%** | **114.34%** | `high`:10, `medium`:46, `low`:82 |
| `ns-alpha-07/lq-default` | `cq-alpha-07` | **123** | 3.1% | 265 | `597s / 867s / 1493s / 4439s` | 270.3 | **3.52%** | **93.87%** | `high`:7, `medium`:30, `low`:86 |
| `ns-gamma-03/lq-default` | `cq-gamma-03` | **95** | 2.4% | 226 | `618s / 765s / 1298s / 2612s` | 200.8 | **2.61%** | **52.29%** | `high`:8, `medium`:19, `low`:68 |
| `ns-beta-06/lq-default` | `cq-beta-06` | **79** | 2.0% | 196 | `594s / 832s / 1802s / 2687s` | 251.4 | **3.27%** | **87.30%** | `high`:6, `medium`:23, `low`:50 |
| `ns-gamma-04/lq-default` | `cq-gamma-04` | **66** | 1.6% | 144 | `672s / 933s / 1623s / 4039s` | 145.8 | **1.90%** | **50.62%** | `high`:3, `medium`:21, `low`:42 |
| `ns-gamma-05/lq-default` | `cq-gamma-05` | **35** | 0.9% | 104 | `711s / 977s / 1761s / 3259s` | 158.2 | **2.06%** | **82.41%** | `high`:7, `medium`:11, `low`:17 |
| `ns-beta-07/lq-default` | `cq-beta-07` | **33** | 0.8% | 81 | `668s / 967s / 1728s / 3708s` | 82.5 | **1.07%** | **42.94%** | `high`:3, `medium`:9, `low`:21 |
| `ns-gamma-06/lq-default` | `cq-gamma-06` | **31** | 0.8% | 56 | `587s / 685s / 1190s / 1757s` | 39.6 | **0.52%** | **20.61%** | `medium`:5, `low`:26 |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>ns-alpha-01/lq-default</code> → ClusterQueue <code>cq-alpha-01</code></b> (565 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `herojob` | `2000` | **12** | 2.1% | 544 | `2781s / 2731s / 4008s / 4268s` | 22.49% | 22.09% |
| `high` | `1000` | **37** | 6.5% | 220 | `1611s / 1954s / 3242s / 5036s` | 6.28% | 6.17% |
| `medium` | `500` | **156** | 27.6% | 478 | `898s / 1052s / 1899s / 3142s` | 6.97% | 6.85% |
| `low` | `100` | **360** | 63.7% | 596 | `504s / 599s / 975s / 1745s` | 5.16% | 5.07% |

</details>

<details>
<summary><b>LocalQueue <code>ns-alpha-02/lq-default</code> → ClusterQueue <code>cq-alpha-02</code></b> (459 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `herojob` | `2000` | **4** | 0.9% | 256 | `2610s / 3677s / 5864s / 7066s` | 11.13% | 10.93% |
| `high` | `1000` | **31** | 6.8% | 208 | `2066s / 2277s / 2860s / 5026s` | 6.93% | 6.80% |
| `medium` | `500` | **113** | 24.6% | 303 | `915s / 1099s / 1898s / 3480s` | 4.81% | 4.72% |
| `low` | `100` | **311** | 67.8% | 500 | `509s / 614s / 1050s / 1766s` | 4.37% | 4.30% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-01/lq-default</code> → ClusterQueue <code>cq-beta-01</code></b> (362 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `herojob` | `2000` | **13** | 3.6% | 608 | `2056s / 2436s / 4600s / 4652s` | 19.22% | 18.87% |
| `high` | `1000` | **19** | 5.2% | 124 | `2082s / 2667s / 4626s / 6565s` | 4.17% | 4.09% |
| `medium` | `500` | **106** | 29.3% | 305 | `966s / 1075s / 1770s / 3061s` | 4.53% | 4.45% |
| `low` | `100` | **224** | 61.9% | 381 | `468s / 580s / 946s / 2123s` | 3.13% | 3.07% |

</details>

<details>
<summary><b>LocalQueue <code>ns-alpha-03/lq-default</code> → ClusterQueue <code>cq-alpha-03</code></b> (359 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `herojob` | `2000` | **3** | 0.8% | 96 | `1839s / 2141s / 2990s / 3249s` | 2.97% | 2.92% |
| `high` | `1000` | **23** | 6.4% | 164 | `2255s / 2156s / 3619s / 3904s` | 5.29% | 5.19% |
| `medium` | `500` | **99** | 27.6% | 311 | `985s / 1159s / 2122s / 3575s` | 4.98% | 4.90% |
| `low` | `100` | **234** | 65.2% | 372 | `484s / 617s / 1077s / 2099s` | 3.32% | 3.26% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-02/lq-default</code> → ClusterQueue <code>cq-beta-02</code></b> (294 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `herojob` | `2000` | **2** | 0.7% | 96 | `2797s / 2797s / 2976s / 3017s` | 3.78% | 3.71% |
| `high` | `1000` | **21** | 7.1% | 126 | `1895s / 2025s / 3000s / 4038s` | 3.50% | 3.44% |
| `medium` | `500` | **86** | 29.3% | 241 | `886s / 1061s / 1803s / 2588s` | 3.45% | 3.39% |
| `low` | `100` | **185** | 62.9% | 308 | `500s / 577s / 943s / 1535s` | 2.58% | 2.53% |

</details>

<details>
<summary><b>LocalQueue <code>ns-alpha-04/lq-default</code> → ClusterQueue <code>cq-alpha-04</code></b> (272 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **15** | 5.5% | 117 | `2257s / 2193s / 3154s / 3303s` | 3.35% | 3.29% |
| `medium` | `500` | **60** | 22.1% | 163 | `896s / 1045s / 1564s / 4018s` | 2.45% | 2.41% |
| `low` | `100` | **197** | 72.4% | 349 | `493s / 574s / 961s / 1365s` | 2.87% | 2.82% |

</details>

<details>
<summary><b>LocalQueue <code>ns-alpha-05/lq-default</code> → ClusterQueue <code>cq-alpha-05</code></b> (243 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **12** | 4.9% | 75 | `1387s / 1690s / 2458s / 4225s` | 1.89% | 1.86% |
| `medium` | `500` | **81** | 33.3% | 260 | `950s / 1151s / 2052s / 4026s` | 4.30% | 4.22% |
| `low` | `100` | **150** | 61.7% | 261 | `506s / 602s / 1039s / 1759s` | 2.29% | 2.25% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-03/lq-default</code> → ClusterQueue <code>cq-beta-03</code></b> (198 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **16** | 8.1% | 103 | `1330s / 1903s / 3866s / 6213s` | 3.35% | 3.29% |
| `medium` | `500` | **62** | 31.3% | 195 | `1024s / 1076s / 1774s / 2501s` | 3.35% | 3.29% |
| `low` | `100` | **120** | 60.6% | 194 | `516s / 642s / 1201s / 1895s` | 1.75% | 1.72% |

</details>

<details>
<summary><b>LocalQueue <code>ns-gamma-01/lq-default</code> → ClusterQueue <code>cq-gamma-01</code></b> (194 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `herojob` | `2000` | **2** | 1.0% | 64 | `1656s / 1656s / 2209s / 2333s` | 1.53% | 1.51% |
| `high` | `1000` | **8** | 4.1% | 43 | `1268s / 1462s / 2347s / 2433s` | 0.87% | 0.85% |
| `medium` | `500` | **47** | 24.2% | 151 | `996s / 1175s / 2178s / 2540s` | 2.46% | 2.42% |
| `low` | `100` | **137** | 70.6% | 238 | `527s / 609s / 1083s / 1597s` | 2.15% | 2.12% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-04/lq-default</code> → ClusterQueue <code>cq-beta-04</code></b> (160 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **10** | 6.2% | 51 | `2209s / 2600s / 4864s / 5518s` | 1.80% | 1.77% |
| `medium` | `500` | **44** | 27.5% | 132 | `828s / 1035s / 1769s / 2550s` | 2.18% | 2.14% |
| `low` | `100` | **106** | 66.2% | 179 | `482s / 622s / 1176s / 2217s` | 1.65% | 1.62% |

</details>

<details>
<summary><b>LocalQueue <code>ns-gamma-02/lq-default</code> → ClusterQueue <code>cq-gamma-02</code></b> (155 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **16** | 10.3% | 136 | `1684s / 2138s / 4010s / 4242s` | 3.75% | 3.68% |
| `medium` | `500` | **48** | 31.0% | 128 | `1206s / 1262s / 2020s / 2915s` | 2.30% | 2.26% |
| `low` | `100` | **91** | 58.7% | 156 | `431s / 578s / 872s / 2095s` | 1.25% | 1.22% |

</details>

<details>
<summary><b>LocalQueue <code>ns-alpha-06/lq-default</code> → ClusterQueue <code>cq-alpha-06</code></b> (139 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **12** | 8.6% | 60 | `1813s / 2183s / 3225s / 4749s` | 1.95% | 1.92% |
| `medium` | `500` | **34** | 24.5% | 126 | `786s / 814s / 1266s / 1769s` | 1.30% | 1.28% |
| `low` | `100` | **93** | 66.9% | 160 | `552s / 634s / 1032s / 1769s` | 1.46% | 1.43% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-05/lq-default</code> → ClusterQueue <code>cq-beta-05</code></b> (138 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **10** | 7.2% | 74 | `2013s / 2426s / 4524s / 4872s` | 2.69% | 2.64% |
| `medium` | `500` | **46** | 33.3% | 119 | `1039s / 1199s / 1904s / 3386s` | 2.00% | 1.97% |
| `low` | `100` | **82** | 59.4% | 121 | `436s / 565s / 1007s / 1684s` | 1.02% | 1.00% |

</details>

<details>
<summary><b>LocalQueue <code>ns-alpha-07/lq-default</code> → ClusterQueue <code>cq-alpha-07</code></b> (123 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **7** | 5.7% | 18 | `2265s / 3003s / 5491s / 6489s` | 0.60% | 0.59% |
| `medium` | `500` | **30** | 24.4% | 94 | `945s / 1106s / 2001s / 3007s` | 1.57% | 1.54% |
| `low` | `100` | **86** | 69.9% | 153 | `498s / 610s / 1092s / 1884s` | 1.34% | 1.32% |

</details>

<details>
<summary><b>LocalQueue <code>ns-gamma-03/lq-default</code> → ClusterQueue <code>cq-gamma-03</code></b> (95 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **8** | 8.4% | 36 | `1632s / 1791s / 2868s / 3539s` | 0.79% | 0.77% |
| `medium` | `500` | **19** | 20.0% | 65 | `733s / 895s / 1339s / 1973s` | 0.74% | 0.72% |
| `low` | `100` | **68** | 71.6% | 125 | `524s / 607s / 960s / 1438s` | 1.09% | 1.07% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-06/lq-default</code> → ClusterQueue <code>cq-beta-06</code></b> (79 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **6** | 7.6% | 54 | `1405s / 1457s / 2179s / 2391s` | 1.34% | 1.31% |
| `medium` | `500` | **23** | 29.1% | 65 | `1265s / 1351s / 2346s / 2858s` | 1.34% | 1.32% |
| `low` | `100` | **50** | 63.3% | 77 | `494s / 518s / 752s / 1212s` | 0.59% | 0.58% |

</details>

<details>
<summary><b>LocalQueue <code>ns-gamma-04/lq-default</code> → ClusterQueue <code>cq-gamma-04</code></b> (66 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **3** | 4.5% | 13 | `2859s / 2543s / 3561s / 3719s` | 0.34% | 0.33% |
| `medium` | `500` | **21** | 31.8% | 51 | `1076s / 1284s / 1760s / 4205s` | 0.84% | 0.82% |
| `low` | `100` | **42** | 63.6% | 80 | `546s / 642s / 1154s / 1690s` | 0.72% | 0.71% |

</details>

<details>
<summary><b>LocalQueue <code>ns-gamma-05/lq-default</code> → ClusterQueue <code>cq-gamma-05</code></b> (35 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **7** | 20.0% | 50 | `1878s / 2073s / 3139s / 3388s` | 1.37% | 1.35% |
| `medium` | `500` | **11** | 31.4% | 34 | `1010s / 942s / 1570s / 1584s` | 0.53% | 0.52% |
| `low` | `100` | **17** | 48.6% | 20 | `452s / 550s / 875s / 1069s` | 0.16% | 0.16% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-07/lq-default</code> → ClusterQueue <code>cq-beta-07</code></b> (33 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **3** | 9.1% | 18 | `2738s / 2547s / 3879s / 4135s` | 0.27% | 0.27% |
| `medium` | `500` | **9** | 27.3% | 29 | `1057s / 1068s / 1496s / 1774s` | 0.43% | 0.42% |
| `low` | `100` | **21** | 63.6% | 34 | `586s / 698s / 1156s / 1978s` | 0.38% | 0.37% |

</details>

<details>
<summary><b>LocalQueue <code>ns-gamma-06/lq-default</code> → ClusterQueue <code>cq-gamma-06</code></b> (31 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `medium` | `500` | **5** | 16.1% | 14 | `770s / 1086s / 1754s / 1763s` | 0.19% | 0.19% |
| `low` | `100` | **26** | 83.9% | 42 | `531s / 608s / 989s / 1230s` | 0.33% | 0.32% |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=4,000 | min=300s, p50=631s (10.5m), avg=857.6s (14.3m), p90=1646s (27.4m), p99=3738s (62.3m), max=7200s ===
  < 1m   (0-60s)       |     0 (  0.0%) | 
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    | 1,873 ( 46.8%) | ████████████████████████████████
  10-15m (600-900s)    |   883 ( 22.1%) | ███████████████
  15-20m (900-1200s)   |   462 ( 11.6%) | ████████
  20-30m (1200-1800s)  |   467 ( 11.7%) | ████████
  30-45m (1800-2700s)  |   198 (  5.0%) | ███
  45-60m (2700-3600s)  |    67 (  1.7%) | █
  1-2h   (3600-7200s)  |    49 (  1.2%) | █
  >= 2h  (7200s+)      |     1 (  0.0%) | █
```

#### Per-Priority Duration Histograms

```text
=== Priority: herojob (value=2000) | count=36 | min=917s, p50=2471s (41.2m), avg=2624.4s (43.7m), p90=4446s (74.1m), p99=6311s (105.2m), max=7200s ===
  < 1m   (0-60s)       |     0 (  0.0%) | 
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     5 ( 13.9%) | █████████████
  20-30m (1200-1800s)  |     5 ( 13.9%) | █████████████
  30-45m (1800-2700s)  |    12 ( 33.3%) | ████████████████████████████████
  45-60m (2700-3600s)  |     6 ( 16.7%) | ████████████████
  1-2h   (3600-7200s)  |     7 ( 19.4%) | ███████████████████
  >= 2h  (7200s+)      |     1 (  2.8%) | ███

=== Priority: high (value=1000) | count=264 | min=611s, p50=1886s (31.4m), avg=2142.0s (35.7m), p90=3722s (62.0m), p99=6478s (108.0m), max=6600s ===
  < 1m   (0-60s)       |     0 (  0.0%) | 
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |    24 (  9.1%) | ██████████
  15-20m (900-1200s)   |    25 (  9.5%) | ██████████
  20-30m (1200-1800s)  |    78 ( 29.5%) | ████████████████████████████████
  30-45m (1800-2700s)  |    73 ( 27.7%) | ██████████████████████████████
  45-60m (2700-3600s)  |    30 ( 11.4%) | ████████████
  1-2h   (3600-7200s)  |    34 ( 12.9%) | ██████████████

=== Priority: medium (value=500) | count=1,100 | min=362s, p50=938s (15.6m), avg=1098.8s (18.3m), p90=1877s (31.3m), p99=3453s (57.6m), max=5181s ===
  < 1m   (0-60s)       |     0 (  0.0%) | 
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |   246 ( 22.4%) | █████████████████████████████
  10-15m (600-900s)    |   267 ( 24.3%) | ████████████████████████████████
  15-20m (900-1200s)   |   206 ( 18.7%) | █████████████████████████
  20-30m (1200-1800s)  |   258 ( 23.5%) | ███████████████████████████████
  30-45m (1800-2700s)  |    93 (  8.5%) | ███████████
  45-60m (2700-3600s)  |    22 (  2.0%) | ███
  1-2h   (3600-7200s)  |     8 (  0.7%) | █

=== Priority: low (value=100) | count=2,600 | min=300s, p50=500s (8.3m), avg=600.7s (10.0m), p90=1022s (17.0m), p99=1924s (32.1m), max=3404s ===
  < 1m   (0-60s)       |     0 (  0.0%) | 
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    | 1,627 ( 62.6%) | ████████████████████████████████
  10-15m (600-900s)    |   592 ( 22.8%) | ████████████
  15-20m (900-1200s)   |   226 (  8.7%) | ████
  20-30m (1200-1800s)  |   126 (  4.8%) | ██
  30-45m (1800-2700s)  |    20 (  0.8%) | █
  45-60m (2700-3600s)  |     9 (  0.3%) | █
```
