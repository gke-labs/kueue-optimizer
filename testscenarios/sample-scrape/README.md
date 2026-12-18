# Test Scenario Summary: `sample-scrape`

> **Auto-generated scenario analysis** from [`testscenarios/sample-scrape/infra.json`](./infra.json), [`testscenarios/sample-scrape/workflows.json`](./workflows.json), and [`testscenarios/sample-scrape/execution-time.json`](./execution-time.json) via [`deploy/scripts/generate_scenario_readme.py`](../../deploy/scripts/generate_scenario_readme.py).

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
| **Unadmitted Workloads** | **4,000** `NotAdmitted` arrivals (10,485 total pods; gang size min=1, p50=1, p90=4, max=128) + **0** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=300s (5.0m)`, `P50=652s (10.9m)`, `AVG=871s (14.5m)`, `P90=1648s (27.5m)`, `P99=3697s (1.03h)`, `max=7200s (2.00h)` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | `google.com/tpu`: **200.00%** · `cpu`: **196.43%** · `memory`: **187.50%** *(over $T_{\text{test}} = 21600s (6.00h)$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | `google.com/tpu`: **200.00%** · `cpu`: **196.43%** · `memory`: **187.50%** *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. `100%`-Saturation Replay Settings (`5m` & `10m`)** | **5m (`300s`)**: `--speedup 144.0 --duration 5m` *(smoke-only)* · **10m (`600s`)**: `--speedup 72.00 --duration 10m` *(smoke-only)* *(bottleneck: `google.com/tpu`, $T_{100\%} = 43,200.0s (12.00h / 12:00:00)$)* |
| **4. Time-Compression Fidelity Limits (`SPEEDUP.md`)** | decision-grade: `--speedup <= 21` *(limited by workload arrival rate)* · screening: `--speedup <= 35` *(limited by workload arrival rate)*. Faster replays are smoke-only. |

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
    type: kwok
    kubernetes.io/arch: amd64
    kubernetes.io/os: linux
    kubernetes.io/role: agent
    node-role.kubernetes.io/agent: ""
    kueue-optimizer.gke.io/node-role: agent
    kubernetes.io/hostname: tpu-node-000
    cloud.google.com/gce-machine-type: tpu7x-standard-4t
    cloud.google.com/gke-tpu-accelerator: tpu7x
    cloud.google.com/gke-nodepool: tpu-v7x-pool-00
    cloud.google.com/gce-topology-block: block-00
    cloud.google.com/gke-tpu-partition-4x4x4-id: b00-c00
    cloud.google.com/gke-tpu-partition-2x4x4-id: b00-c00-p244-0
    cloud.google.com/gke-tpu-partition-2x2x4-id: b00-c00-p224-0
    cloud.google.com/gke-tpu-partition-2x2x2-id: b00-c00-p222-0
    cloud.google.com/gke-tpu-partition-2x2x1-id: b00-c00-p221-00
    cloud.google.com/gke-tpu-node-health: HEALTHY
    cloud.google.com/gke-tpu-partition-4x4x4-state: HEALTHY
    cloud.google.com/gke-tpu-partition-2x4x4-state: HEALTHY
    cloud.google.com/gke-tpu-partition-2x2x4-state: HEALTHY
    cloud.google.com/gke-tpu-partition-2x2x2-state: HEALTHY
    cloud.google.com/gke-tpu-partition-2x2x1-state: HEALTHY
    cloud.google.com/gke-tpu-slice-health: HEALTHY
    cloud.google.com/gke-tpu-ici-health: HEALTHY
  annotations:
    kwok.x-k8s.io/node: fake
    node.alpha.kubernetes.io/ttl: "0"
    kueue-optimizer.gke.io/node-cpu: "224"
    kueue-optimizer.gke.io/node-memory: 960Gi
    kueue-optimizer.gke.io/node-pods: "110"
    kueue-optimizer.gke.io/node-accel-resource: google.com/tpu
    kueue-optimizer.gke.io/node-accel-count: "4"
spec: {}
status:
  phase: Running
  capacity:
    cpu: "224"
    memory: 960Gi
    pods: "110"
    google.com/tpu: "4"
  allocatable:
    cpu: "224"
    memory: 960Gi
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

When replaying this scenario, `testrunner.py` applies the following declarative Kueue `Configuration` statement into `ConfigMap/kueue-manager-config` when deploying the `kueue-optimizer` chamber:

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
| `ns-alpha-01` | `lq-default` | `cq-alpha-01` | Yes | `cohort-alpha` | **573** |
| `ns-alpha-02` | `lq-default` | `cq-alpha-02` | Yes | `cohort-alpha` | **443** |
| `ns-alpha-03` | `lq-default` | `cq-alpha-03` | Yes | `cohort-alpha` | **333** |
| `ns-alpha-04` | `lq-default` | `cq-alpha-04` | Yes | `cohort-alpha` | **280** |
| `ns-alpha-05` | `lq-default` | `cq-alpha-05` | Yes | `cohort-alpha` | **236** |
| `ns-alpha-06` | `lq-default` | `cq-alpha-06` | Yes | `cohort-alpha` | **159** |
| `ns-alpha-07` | `lq-default` | `cq-alpha-07` | Yes | `cohort-alpha` | **137** |
| `ns-beta-01` | `lq-default` | `cq-beta-01` | Yes | `cohort-beta` | **344** |
| `ns-beta-02` | `lq-default` | `cq-beta-02` | Yes | `cohort-beta` | **271** |
| `ns-beta-03` | `lq-default` | `cq-beta-03` | Yes | `cohort-beta` | **234** |
| `ns-beta-04` | `lq-default` | `cq-beta-04` | Yes | `cohort-beta` | **165** |
| `ns-beta-05` | `lq-default` | `cq-beta-05` | Yes | `cohort-beta` | **146** |
| `ns-beta-06` | `lq-default` | `cq-beta-06` | Yes | `cohort-beta` | **71** |
| `ns-beta-07` | `lq-default` | `cq-beta-07` | Yes | `cohort-beta` | **40** |
| `ns-gamma-01` | `lq-default` | `cq-gamma-01` | Yes | `cohort-gamma` | **194** |
| `ns-gamma-02` | `lq-default` | `cq-gamma-02` | Yes | `cohort-gamma` | **140** |
| `ns-gamma-03` | `lq-default` | `cq-gamma-03` | Yes | `cohort-gamma` | **104** |
| `ns-gamma-04` | `lq-default` | `cq-gamma-04` | Yes | `cohort-gamma` | **52** |
| `ns-gamma-05` | `lq-default` | `cq-gamma-05` | Yes | `cohort-gamma` | **52** |
| `ns-gamma-06` | `lq-default` | `cq-gamma-06` | Yes | `cohort-gamma` | **26** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-09-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-09-01T00:00:00Z` (offset `+0.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-09-01T06:00:00Z` (offset `+21600.00s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **21,600.0s (6.00h / 06:00:00)** |
| **Unadmitted Workload Submission Count** | **4,000** workloads (plus **0** pre-admitted at $t_0$) |
| **Mean Arrival Rate ($\lambda$)** | **11.11 workloads/min** (**666.7 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=0.00s`, `P50=3.59s`, `AVG=5.40s`, `P90=12.67s`, `P99=26.76s`, `max=77.95s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=4,000, span=21,600.0s (6.00h / 06:00:00)) ===
  [ 0.00h -  0.50h] |   321 (  8.0%) | █████████████████████
  [ 0.50h -  1.00h] |   384 (  9.6%) | █████████████████████████
  [ 1.00h -  1.50h] |   388 (  9.7%) | █████████████████████████
  [ 1.50h -  2.00h] |   340 (  8.5%) | ██████████████████████
  [ 2.00h -  2.50h] |   487 ( 12.2%) | ████████████████████████████████
  [ 2.50h -  3.00h] |   440 ( 11.0%) | █████████████████████████████
  [ 3.00h -  3.50h] |   325 (  8.1%) | █████████████████████
  [ 3.50h -  4.00h] |   301 (  7.5%) | ████████████████████
  [ 4.00h -  4.50h] |   319 (  8.0%) | █████████████████████
  [ 4.50h -  5.00h] |   278 (  7.0%) | ██████████████████
  [ 5.00h -  5.50h] |   200 (  5.0%) | █████████████
  [ 5.50h -  6.00h] |   217 (  5.4%) | ██████████████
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

#### Part 3 — `testrunner.py` Settings for `100%` Offered Saturation in `5m` (`300s`) & `10m` (`600s`)

| Target Wall-Clock Window ($T_{\text{target}}$) | Bottleneck Resource ($r^*$) | `--speedup` ($N_{100\%}$) | `--duration` | Compressed Arrival Span ($T_{\text{test}} / N_{100\%}$) | Execution & Drain Behavior |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`5m` (`300s`)** | `google.com/tpu` | **`--speedup 144.0`** | **`--duration 5m`** | `150.0s` | All arrivals submit within `150.0s` (≤ `300s`); `--duration 5m` captures `100%` of arrivals and `100.0%` full-cluster work in `5m`. **Time-compression fidelity (`SPEEDUP.md`): smoke-only, it exceeds the screening limits and scheduling metrics are not representative.** |
| **`10m` (`600s`)** | `google.com/tpu` | **`--speedup 72.00`** | **`--duration 10m`** | `300.0s` | All arrivals submit within `300.0s` (≤ `600s`); `--duration 10m` captures `100%` of arrivals and `100.0%` full-cluster work in `10m`. **Time-compression fidelity (`SPEEDUP.md`): smoke-only, it exceeds the screening limits and scheduling metrics are not representative.** |

```bash
# Run at 100% offered google.com/tpu saturation in a 5-minute (300s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/sample-scrape --speedup 144.0 --duration 5m

# Run at 100% offered google.com/tpu saturation in a 10-minute (600s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/sample-scrape --speedup 72.00 --duration 10m
```

#### `SPEEDUP.md` Trace-Content Limits: Largest `--speedup` for This Trace

Part 3 only matches offered work to cluster capacity. The limits below apply rules 1 and 2 of `SPEEDUP.md` to this trace: harmonic-mean job duration `592s (9.9m)`, shortest job `300s (5.0m)`, and average arrival rates `0.185` workloads/s and `0.485` pods/s. They do not cover peak arrival bursts, host-cluster parallelism, or the post-run sanity checks. Replays are not deterministic, so run the listed number of replicates per arm.

| Evaluation Goal | Largest `--speedup` | Limited By | `--duration` for the Full Arrival Window | Replicates per Arm |
| :--- | :---: | :--- | :---: | :---: |
| **decision-grade** | `--speedup 21` | workload arrival rate | `--duration 1029s` (`17.1m`) | 3 |
| **screening** | `--speedup 35` | workload arrival rate | `--duration 618s` (`10.3m`) | 2–3 |

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-Hours | `google.com/tpu` Saturation | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: |
| `herojob` | `2000` | 36 | 0.9% | 1,664 | `32 / 32 / 64 / 128` | `2749s / 2850s / 4544s / 7200s` | 5,315.7 | **69.21%** | 67.98% | 64.89% |
| `high` | `1000` | 264 | 6.6% | 1,443 | `1 / 4 / 16 / 16` | `1728s / 2026s / 3585s / 6364s` | 3,286.8 | **42.80%** | 42.03% | 40.12% |
| `medium` | `500` | 1,100 | 27.5% | 3,118 | `1 / 2 / 8 / 16` | `962s / 1129s / 2028s / 3663s` | 3,835.3 | **49.94%** | 49.05% | 46.82% |
| `low` | `100` | 2,600 | 65.0% | 4,260 | `1 / 1 / 4 / 8` | `524s / 617s / 1038s / 1777s` | 2,922.3 | **38.05%** | 37.37% | 35.67% |
| **ALL (Total)** | — | **4,000** | 100.0% | 10,485 | `1 / 1 / 4 / 128` | `652s / 871s / 1648s / 3697s` | 15,360.0 | **200.00%** | **196.43%** | **187.50%** |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-h | Cluster `google.com/tpu` Saturation | Target CQ Nominal Quota Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `ns-alpha-01/lq-default` | `cq-alpha-01` | **573** | 14.3% | 1,743 | `671s / 886s / 1698s / 3592s` | 2,756.5 | **35.89%** | **358.92%** | `herojob`:12, `high`:34, `medium`:169, `low`:358 |
| `ns-alpha-02/lq-default` | `cq-alpha-02` | **443** | 11.1% | 1,493 | `672s / 892s / 1558s / 4320s` | 2,873.4 | **37.41%** | **498.85%** | `herojob`:8, `high`:32, `medium`:122, `low`:281 |
| `ns-beta-01/lq-default` | `cq-beta-01` | **344** | 8.6% | 842 | `709s / 906s / 1702s / 3776s` | 1,179.8 | **15.36%** | **204.82%** | `herojob`:4, `high`:26, `medium`:87, `low`:227 |
| `ns-alpha-03/lq-default` | `cq-alpha-03` | **333** | 8.3% | 1,012 | `662s / 881s / 1645s / 3837s` | 1,951.5 | **25.41%** | **508.20%** | `herojob`:7, `high`:25, `medium`:78, `low`:223 |
| `ns-alpha-04/lq-default` | `cq-alpha-04` | **280** | 7.0% | 642 | `626s / 828s / 1506s / 3304s` | 721.6 | **9.40%** | **187.91%** | `high`:19, `medium`:68, `low`:193 |
| `ns-beta-02/lq-default` | `cq-beta-02` | **271** | 6.8% | 766 | `603s / 889s / 1600s / 4305s` | 1,183.2 | **15.41%** | **246.50%** | `herojob`:4, `high`:17, `medium`:67, `low`:183 |
| `ns-alpha-05/lq-default` | `cq-alpha-05` | **236** | 5.9% | 563 | `618s / 879s / 1752s / 3766s` | 732.3 | **9.54%** | **190.70%** | `high`:21, `medium`:65, `low`:150 |
| `ns-beta-03/lq-default` | `cq-beta-03` | **234** | 5.8% | 480 | `659s / 843s / 1605s / 2789s` | 493.6 | **6.43%** | **128.55%** | `high`:10, `medium`:71, `low`:153 |
| `ns-gamma-01/lq-default` | `cq-gamma-01` | **194** | 4.8% | 504 | `718s / 957s / 1689s / 5078s` | 721.6 | **9.40%** | **150.33%** | `herojob`:1, `high`:7, `medium`:56, `low`:130 |
| `ns-beta-04/lq-default` | `cq-beta-04` | **165** | 4.1% | 355 | `636s / 784s / 1512s / 2842s` | 406.3 | **5.29%** | **105.80%** | `high`:10, `medium`:47, `low`:108 |
| `ns-alpha-06/lq-default` | `cq-alpha-06` | **159** | 4.0% | 391 | `645s / 867s / 1695s / 3548s` | 466.8 | **6.08%** | **162.09%** | `high`:17, `medium`:49, `low`:93 |
| `ns-beta-05/lq-default` | `cq-beta-05` | **146** | 3.6% | 314 | `608s / 807s / 1466s / 3377s` | 340.5 | **4.43%** | **88.67%** | `high`:9, `medium`:38, `low`:99 |
| `ns-gamma-02/lq-default` | `cq-gamma-02` | **140** | 3.5% | 301 | `568s / 828s / 1441s / 4405s` | 368.9 | **4.80%** | **96.06%** | `high`:10, `medium`:34, `low`:96 |
| `ns-alpha-07/lq-default` | `cq-alpha-07` | **137** | 3.4% | 323 | `648s / 778s / 1454s / 2382s` | 290.7 | **3.78%** | **100.92%** | `high`:7, `medium`:45, `low`:85 |
| `ns-gamma-03/lq-default` | `cq-gamma-03` | **104** | 2.6% | 234 | `648s / 763s / 1298s / 2447s` | 233.3 | **3.04%** | **60.76%** | `high`:2, `medium`:34, `low`:68 |
| `ns-beta-06/lq-default` | `cq-beta-06` | **71** | 1.8% | 153 | `743s / 981s / 2281s / 3666s` | 203.9 | **2.65%** | **70.79%** | `high`:6, `medium`:20, `low`:45 |
| `ns-gamma-04/lq-default` | `cq-gamma-04` | **52** | 1.3% | 94 | `604s / 857s / 1730s / 3161s` | 85.7 | **1.12%** | **29.76%** | `high`:3, `medium`:13, `low`:36 |
| `ns-gamma-05/lq-default` | `cq-gamma-05` | **52** | 1.3% | 121 | `724s / 1038s / 2340s / 2883s` | 191.2 | **2.49%** | **99.59%** | `high`:6, `medium`:20, `low`:26 |
| `ns-beta-07/lq-default` | `cq-beta-07` | **40** | 1.0% | 86 | `554s / 900s / 1568s / 3743s` | 87.8 | **1.14%** | **45.74%** | `high`:2, `medium`:8, `low`:30 |
| `ns-gamma-06/lq-default` | `cq-gamma-06` | **26** | 0.7% | 68 | `621s / 795s / 1298s / 1959s` | 71.5 | **0.93%** | **37.23%** | `high`:1, `medium`:9, `low`:16 |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>ns-alpha-01/lq-default</code> → ClusterQueue <code>cq-alpha-01</code></b> (573 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `herojob` | `2000` | **12** | 2.1% | 576 | `2170s / 2352s / 3917s / 4926s` | 19.63% | 19.28% |
| `high` | `1000` | **34** | 5.9% | 151 | `1638s / 1886s / 3174s / 4719s` | 3.94% | 3.87% |
| `medium` | `500` | **169** | 29.5% | 448 | `1017s / 1162s / 2012s / 3556s` | 7.29% | 7.16% |
| `low` | `100` | **358** | 62.5% | 568 | `510s / 612s / 1040s / 1719s` | 5.03% | 4.94% |

</details>

<details>
<summary><b>LocalQueue <code>ns-alpha-02/lq-default</code> → ClusterQueue <code>cq-alpha-02</code></b> (443 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `herojob` | `2000` | **8** | 1.8% | 480 | `2746s / 2779s / 4446s / 4755s` | 21.71% | 21.33% |
| `high` | `1000` | **32** | 7.2% | 177 | `1890s / 2195s / 4248s / 6065s` | 5.98% | 5.87% |
| `medium` | `500` | **122** | 27.5% | 385 | `873s / 1086s / 2038s / 3570s` | 5.85% | 5.75% |
| `low` | `100` | **281** | 63.4% | 451 | `542s / 606s / 999s / 1489s` | 3.87% | 3.80% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-01/lq-default</code> → ClusterQueue <code>cq-beta-01</code></b> (344 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `herojob` | `2000` | **4** | 1.2% | 128 | `2047s / 2073s / 3023s / 3092s` | 3.84% | 3.77% |
| `high` | `1000` | **26** | 7.6% | 122 | `1853s / 2158s / 3860s / 6104s` | 3.87% | 3.80% |
| `medium` | `500` | **87** | 25.3% | 238 | `999s / 1189s / 2123s / 3219s` | 4.40% | 4.32% |
| `low` | `100` | **227** | 66.0% | 354 | `557s / 634s / 1020s / 1641s` | 3.25% | 3.20% |

</details>

<details>
<summary><b>LocalQueue <code>ns-alpha-03/lq-default</code> → ClusterQueue <code>cq-alpha-03</code></b> (333 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `herojob` | `2000` | **7** | 2.1% | 288 | `3608s / 3933s / 5287s / 7009s` | 15.84% | 15.55% |
| `high` | `1000` | **25** | 7.5% | 118 | `1539s / 1893s / 3230s / 3854s` | 3.10% | 3.05% |
| `medium` | `500` | **78** | 23.4% | 246 | `812s / 965s / 1714s / 2484s` | 3.15% | 3.10% |
| `low` | `100` | **223** | 67.0% | 360 | `544s / 643s / 1088s / 1921s` | 3.32% | 3.26% |

</details>

<details>
<summary><b>LocalQueue <code>ns-alpha-04/lq-default</code> → ClusterQueue <code>cq-alpha-04</code></b> (280 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **19** | 6.8% | 115 | `1932s / 2136s / 3496s / 4644s` | 3.71% | 3.64% |
| `medium` | `500` | **68** | 24.3% | 202 | `884s / 1033s / 1727s / 2915s` | 2.87% | 2.82% |
| `low` | `100` | **193** | 68.9% | 325 | `550s / 627s / 1058s / 1709s` | 2.82% | 2.77% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-02/lq-default</code> → ClusterQueue <code>cq-beta-02</code></b> (271 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `herojob` | `2000` | **4** | 1.5% | 160 | `2672s / 3483s / 6050s / 7085s` | 7.09% | 6.96% |
| `high` | `1000` | **17** | 6.3% | 88 | `1642s / 2010s / 3049s / 6069s` | 2.20% | 2.16% |
| `medium` | `500` | **67** | 24.7% | 205 | `999s / 1183s / 1951s / 4334s` | 3.27% | 3.21% |
| `low` | `100` | **183** | 67.5% | 313 | `482s / 620s / 1127s / 2168s` | 2.85% | 2.80% |

</details>

<details>
<summary><b>LocalQueue <code>ns-alpha-05/lq-default</code> → ClusterQueue <code>cq-alpha-05</code></b> (236 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **21** | 8.9% | 157 | `1902s / 2035s / 3128s / 3965s` | 4.97% | 4.88% |
| `medium` | `500` | **65** | 27.5% | 178 | `1036s / 1189s / 2044s / 3973s` | 2.61% | 2.57% |
| `low` | `100` | **150** | 63.6% | 228 | `517s / 583s / 894s / 1651s` | 1.95% | 1.92% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-03/lq-default</code> → ClusterQueue <code>cq-beta-03</code></b> (234 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **10** | 4.3% | 48 | `1321s / 1792s / 3047s / 4523s` | 1.07% | 1.05% |
| `medium` | `500` | **71** | 30.3% | 169 | `1005s / 1143s / 2085s / 2843s` | 2.97% | 2.92% |
| `low` | `100` | **153** | 65.4% | 263 | `545s / 642s / 1047s / 2041s` | 2.38% | 2.34% |

</details>

<details>
<summary><b>LocalQueue <code>ns-gamma-01/lq-default</code> → ClusterQueue <code>cq-gamma-01</code></b> (194 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `herojob` | `2000` | **1** | 0.5% | 32 | `2391s / 2391s / 2391s / 2391s` | 1.11% | 1.09% |
| `high` | `1000` | **7** | 3.6% | 41 | `2050s / 3333s / 6160s / 6556s` | 2.44% | 2.39% |
| `medium` | `500` | **56** | 28.9% | 195 | `1110s / 1200s / 2064s / 2748s` | 3.25% | 3.20% |
| `low` | `100` | **130** | 67.0% | 236 | `586s / 713s / 1242s / 2119s` | 2.60% | 2.55% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-04/lq-default</code> → ClusterQueue <code>cq-beta-04</code></b> (165 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **10** | 6.1% | 75 | `1703s / 1672s / 2514s / 2904s` | 1.94% | 1.90% |
| `medium` | `500` | **47** | 28.5% | 127 | `840s / 1119s / 1721s / 3327s` | 2.10% | 2.06% |
| `low` | `100` | **108** | 65.5% | 153 | `507s / 557s / 882s / 1168s` | 1.25% | 1.23% |

</details>

<details>
<summary><b>LocalQueue <code>ns-alpha-06/lq-default</code> → ClusterQueue <code>cq-alpha-06</code></b> (159 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **17** | 10.7% | 88 | `1705s / 1881s / 3544s / 4101s` | 2.41% | 2.37% |
| `medium` | `500` | **49** | 30.8% | 158 | `881s / 1008s / 1793s / 2732s` | 2.35% | 2.31% |
| `low` | `100` | **93** | 58.5% | 145 | `513s / 608s / 958s / 1708s` | 1.32% | 1.29% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-05/lq-default</code> → ClusterQueue <code>cq-beta-05</code></b> (146 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **9** | 6.2% | 67 | `1633s / 2199s / 3783s / 4836s` | 1.86% | 1.83% |
| `medium` | `500` | **38** | 26.0% | 70 | `973s / 1091s / 1643s / 2816s` | 1.04% | 1.03% |
| `low` | `100` | **99** | 67.8% | 177 | `458s / 571s / 953s / 1404s` | 1.53% | 1.50% |

</details>

<details>
<summary><b>LocalQueue <code>ns-gamma-02/lq-default</code> → ClusterQueue <code>cq-gamma-02</code></b> (140 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **10** | 7.1% | 65 | `2048s / 2239s / 3776s / 4536s` | 2.14% | 2.10% |
| `medium` | `500` | **34** | 24.3% | 84 | `940s / 1191s / 2050s / 4701s` | 1.42% | 1.39% |
| `low` | `100` | **96** | 68.6% | 152 | `496s / 553s / 908s / 1301s` | 1.24% | 1.22% |

</details>

<details>
<summary><b>LocalQueue <code>ns-alpha-07/lq-default</code> → ClusterQueue <code>cq-alpha-07</code></b> (137 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **7** | 5.1% | 38 | `1452s / 1345s / 1981s / 2230s` | 0.72% | 0.71% |
| `medium` | `500` | **45** | 32.8% | 117 | `764s / 967s / 1645s / 2762s` | 1.66% | 1.63% |
| `low` | `100` | **85** | 62.0% | 168 | `563s / 631s / 1018s / 1764s` | 1.40% | 1.37% |

</details>

<details>
<summary><b>LocalQueue <code>ns-gamma-03/lq-default</code> → ClusterQueue <code>cq-gamma-03</code></b> (104 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **2** | 1.9% | 16 | `976s / 976s / 1244s / 1304s` | 0.23% | 0.22% |
| `medium` | `500` | **34** | 32.7% | 113 | `1010s / 1076s / 1717s / 3052s` | 1.94% | 1.90% |
| `low` | `100` | **68** | 65.4% | 105 | `538s / 600s / 939s / 1303s` | 0.88% | 0.86% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-06/lq-default</code> → ClusterQueue <code>cq-beta-06</code></b> (71 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **6** | 8.5% | 21 | `1831s / 2005s / 3227s / 3473s` | 0.63% | 0.62% |
| `medium` | `500` | **20** | 28.2% | 53 | `1118s / 1381s / 2512s / 3825s` | 1.28% | 1.26% |
| `low` | `100` | **45** | 63.4% | 79 | `549s / 667s / 1151s / 2164s` | 0.74% | 0.73% |

</details>

<details>
<summary><b>LocalQueue <code>ns-gamma-04/lq-default</code> → ClusterQueue <code>cq-gamma-04</code></b> (52 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **3** | 5.8% | 12 | `944s / 1065s / 1494s / 1618s` | 0.15% | 0.14% |
| `medium` | `500` | **13** | 25.0% | 22 | `1728s / 1747s / 2677s / 3544s` | 0.51% | 0.50% |
| `low` | `100` | **36** | 69.2% | 60 | `436s / 518s / 832s / 1145s` | 0.46% | 0.46% |

</details>

<details>
<summary><b>LocalQueue <code>ns-gamma-05/lq-default</code> → ClusterQueue <code>cq-gamma-05</code></b> (52 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **6** | 11.5% | 27 | `2322s / 2091s / 2883s / 2895s` | 0.90% | 0.89% |
| `medium` | `500` | **20** | 38.5% | 54 | `1394s / 1354s / 2378s / 2730s` | 1.24% | 1.22% |
| `low` | `100` | **26** | 50.0% | 40 | `516s / 552s / 857s / 1136s` | 0.34% | 0.34% |

</details>

<details>
<summary><b>LocalQueue <code>ns-beta-07/lq-default</code> → ClusterQueue <code>cq-beta-07</code></b> (40 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **2** | 5.0% | 9 | `3330s / 3330s / 4100s / 4273s` | 0.34% | 0.33% |
| `medium` | `500` | **8** | 20.0% | 30 | `905s / 938s / 1395s / 1460s` | 0.31% | 0.30% |
| `low` | `100` | **30** | 75.0% | 47 | `507s / 728s / 1455s / 2680s` | 0.50% | 0.49% |

</details>

<details>
<summary><b>LocalQueue <code>ns-gamma-06/lq-default</code> → ClusterQueue <code>cq-gamma-06</code></b> (26 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `high` | `1000` | **1** | 3.8% | 8 | `1789s / 1789s / 1789s / 1789s` | 0.21% | 0.20% |
| `medium` | `500` | **9** | 34.6% | 24 | `1091s / 1153s / 1510s / 1965s` | 0.41% | 0.40% |
| `low` | `100` | **16** | 61.5% | 36 | `509s / 531s / 848s / 1063s` | 0.31% | 0.31% |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=4,000 | min=300s, p50=652s (10.9m), avg=870.8s (14.5m), p90=1648s (27.5m), p99=3697s (61.6m), max=7200s ===
  < 1m   (0-60s)       |     0 (  0.0%) | 
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    | 1,784 ( 44.6%) | ████████████████████████████████
  10-15m (600-900s)    |   944 ( 23.6%) | █████████████████
  15-20m (900-1200s)   |   499 ( 12.5%) | █████████
  20-30m (1200-1800s)  |   449 ( 11.2%) | ████████
  30-45m (1800-2700s)  |   209 (  5.2%) | ████
  45-60m (2700-3600s)  |    66 (  1.6%) | █
  1-2h   (3600-7200s)  |    47 (  1.2%) | █
  >= 2h  (7200s+)      |     2 (  0.1%) | █
```

#### Per-Priority Duration Histograms

```text
=== Priority: herojob (value=2000) | count=36 | min=927s, p50=2749s (45.8m), avg=2850.0s (47.5m), p90=4544s (75.7m), p99=7200s (120.0m), max=7200s ===
  < 1m   (0-60s)       |     0 (  0.0%) | 
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     5 ( 13.9%) | ████████████████
  20-30m (1200-1800s)  |     6 ( 16.7%) | ███████████████████
  30-45m (1800-2700s)  |     6 ( 16.7%) | ███████████████████
  45-60m (2700-3600s)  |    10 ( 27.8%) | ████████████████████████████████
  1-2h   (3600-7200s)  |     7 ( 19.4%) | ██████████████████████
  >= 2h  (7200s+)      |     2 (  5.6%) | ██████

=== Priority: high (value=1000) | count=264 | min=618s, p50=1728s (28.8m), avg=2026.5s (33.8m), p90=3585s (59.8m), p99=6364s (106.1m), max=6600s ===
  < 1m   (0-60s)       |     0 (  0.0%) | 
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |    36 ( 13.6%) | █████████████████
  15-20m (900-1200s)   |    35 ( 13.3%) | ████████████████
  20-30m (1200-1800s)  |    68 ( 25.8%) | ████████████████████████████████
  30-45m (1800-2700s)  |    67 ( 25.4%) | ████████████████████████████████
  45-60m (2700-3600s)  |    32 ( 12.1%) | ███████████████
  1-2h   (3600-7200s)  |    26 (  9.8%) | ████████████

=== Priority: medium (value=500) | count=1,100 | min=371s, p50=962s (16.0m), avg=1129.0s (18.8m), p90=2028s (33.8m), p99=3663s (61.1m), max=5282s ===
  < 1m   (0-60s)       |     0 (  0.0%) | 
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |   236 ( 21.5%) | ████████████████████████████
  10-15m (600-900s)    |   269 ( 24.5%) | ████████████████████████████████
  15-20m (900-1200s)   |   206 ( 18.7%) | █████████████████████████
  20-30m (1200-1800s)  |   241 ( 21.9%) | █████████████████████████████
  30-45m (1800-2700s)  |   114 ( 10.4%) | ██████████████
  45-60m (2700-3600s)  |    21 (  1.9%) | ██
  1-2h   (3600-7200s)  |    13 (  1.2%) | ██

=== Priority: low (value=100) | count=2,600 | min=300s, p50=524s (8.7m), avg=616.7s (10.3m), p90=1038s (17.3m), p99=1777s (29.6m), max=3600s ===
  < 1m   (0-60s)       |     0 (  0.0%) | 
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    | 1,548 ( 59.5%) | ████████████████████████████████
  10-15m (600-900s)    |   639 ( 24.6%) | █████████████
  15-20m (900-1200s)   |   253 (  9.7%) | █████
  20-30m (1200-1800s)  |   134 (  5.2%) | ███
  30-45m (1800-2700s)  |    22 (  0.8%) | █
  45-60m (2700-3600s)  |     3 (  0.1%) | █
  1-2h   (3600-7200s)  |     1 (  0.0%) | █
```
