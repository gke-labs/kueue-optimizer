# Test Scenario Summary: `management`

> **Auto-generated scenario analysis** from [`testscenarios/self-test-multikueue/mk23-tas-4w-fragmented-t0-preferred-vs-required/management/infra.json`](./infra.json), [`testscenarios/self-test-multikueue/mk23-tas-4w-fragmented-t0-preferred-vs-required/management/workflows.json`](./workflows.json), and [`testscenarios/self-test-multikueue/mk23-tas-4w-fragmented-t0-preferred-vs-required/management/execution-time.json`](./execution-time.json) via [`deploy/scripts/generate_scenario_readme.py`](../../../../deploy/scripts/generate_scenario_readme.py).

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/self-test-multikueue/mk23-tas-4w-fragmented-t0-preferred-vs-required/management` |
| **Raw Event Counts** | `infra.json`: **14** events · `workflows.json`: **9** events · `execution-time.json`: **16** events |
| **Cluster Capacity** | **0 nodes** · `0 cores` · `0 GiB` (0 distinct node groups) |
| **Topology Configuration** | **1** `Topology` CRD(s) (`mk-slice-topology`) |
| **Initial In-Flight Pods at $t_0$** | **10** pods across **0** / 0 nodes (initial `cpu` utilization: **0.00%**; includes 10 synthesized from pre-admitted $t_0$ workloads) |
| **Kueue Objects** | **1** `ResourceFlavor`(s) · **0** `Cohort`(s) · **1** `ClusterQueue`(s) · **1** `LocalQueue`(s) · **3** `WorkloadPriorityClass`(es) |
| **Test Arrival Window ($T_{\text{test}}$)** | **1.0s** (`2026-07-01T00:00:01Z` $\rightarrow$ `2026-07-01T00:00:02Z`) |
| **Unadmitted Workloads** | **2** `NotAdmitted` arrivals (8 total pods; gang size min=4, p50=4, p90=4, max=4) + **7** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=8.0s`, `P50=8.0s`, `AVG=8.0s`, `P90=8.0s`, `P99=8.0s`, `max=8.0s` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | n/a (instantaneous $t=0$ burst: $T_{\text{test}} = 0$) *(over $T_{\text{test}} = 1.0s$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | n/a *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. Recommended `100%` Saturation Settings (`5m` & `10m`)** | n/a |

---

## 2. Cluster Nodes & Distinct Node Groups

The cluster contains **0** `v1/Node` objects partitioned into **0** distinct hardware/label configuration group(s).

### 2.1 Aggregate Physical Cluster Capacity & Allocatable Resources

| Resource | Total Capacity | Total Allocatable | Per-Node Average (Capacity) |
| :--- | ---: | ---: | ---: |
| `nodes` | **0** | **0** | `1` |

### 2.2 Summary of Distinct Node Groups

| Group | Node Count | Share | Sample Node Name | `cpu` / Node | `memory` / Node | `pods` / Node | Accelerators | Key Identifying Labels |
| :--- | ---: | ---: | :--- | ---: | ---: | ---: | :---: | :--- |

### 2.3 Sample Node Manifest (YAML) from Each Distinct Group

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
| `L1` | `cloud.google.com/gce-topology-block` | `0` | `0 / 0` | — | — | — | — | Unused | *(label absent on nodes)* |
| `L2` | `cloud.google.com/gke-tpu-partition-4x4x4-id` | `0` | `0 / 0` | — | — | — | — | Unused | *(label absent on nodes)* |
| `L3` | `cloud.google.com/gke-tpu-partition-2x4x4-id` | `0` | `0 / 0` | — | — | — | — | Unused | *(label absent on nodes)* |
| `L4` | `cloud.google.com/gke-tpu-partition-2x2x4-id` | `0` | `0 / 0` | — | — | — | — | Unused | *(label absent on nodes)* |
| `L5` | `cloud.google.com/gke-tpu-partition-2x2x2-id` | `0` | `0 / 0` | — | — | — | — | Unused | *(label absent on nodes)* |
| `L6` | `cloud.google.com/gke-tpu-partition-2x2x1-id` | `0` | `0 / 0` | — | — | — | — | Unused | *(label absent on nodes)* |
| `L7` | `kubernetes.io/hostname` | `0` | `0 / 0` | — | — | — | — | Unused | *(label absent on nodes)* |

#### Hierarchical Tree Branching Summary (`mk-slice-topology`)

```text
Cluster Total: 0 nodes
  └── L1 [cloud.google.com/gce-topology-block]: 0 domains (not labeled on nodes)
    └── L2 [cloud.google.com/gke-tpu-partition-4x4x4-id]: 0 domains (not labeled on nodes)
      └── L3 [cloud.google.com/gke-tpu-partition-2x4x4-id]: 0 domains (not labeled on nodes)
        └── L4 [cloud.google.com/gke-tpu-partition-2x2x4-id]: 0 domains (not labeled on nodes)
          └── L5 [cloud.google.com/gke-tpu-partition-2x2x2-id]: 0 domains (not labeled on nodes)
            └── L6 [cloud.google.com/gke-tpu-partition-2x2x1-id]: 0 domains (not labeled on nodes)
              └── L7 [kubernetes.io/hostname]: 0 domains (not labeled on nodes)
```

---

## 4. Initial Running Pods & Initial Cluster Utilization at $t_0$

At scenario start ($t_0 = 2026-07-01T00:00:00Z$), **`10`** running `Pod` objects are pre-placed across **`0`** of the **`0`** cluster nodes (`0.0%` of nodes occupied; `0` nodes completely free).
Additionally, `workflows.json` records **`7`** pre-existing `Admitted` `JobSet` warmup workflow object(s) at $t_0$.

### 4.1 Initial Cluster Utilization Breakdown

| Resource | Initial Pods Requested | Cluster Allocatable | Free Allocatable at $t_0$ | Initial Utilization (% Allocatable) | Initial Utilization (% Capacity) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `cpu` | **40 cores** | 0 cores | 0 cores | **0.00%** | 0.00% |
| `memory` | **160 GiB** | 0 GiB | 0 GiB | **0.00%** | 0.00% |
| `pods` | **10** | 0 | 0 | **0.00%** | 0.00% |

### 4.2 Initial Pod Remaining Lifetimes & Request Profiles

- **Pods with Finite Remaining Lifetime (`deletionTime - t0`)**: **10** pods — `min=14s`, `P50=14s`, `AVG=14s`, `P90=14s`, `P99=14s`, `max=14s`

| Rank | Initial Pod Resource Request Profile | Pod Count | Share of Initial Pods |
| :---: | :--- | ---: | ---: |
| `1` | `cpu: 4`, `google.com/tpu: 4`, `memory: 16Gi` | **10** | 100.0% |

---

## 5. Kueue Setup: ResourceFlavors, Cohorts, ClusterQueues, Namespaces & LocalQueues

### 5.1 ResourceFlavors (`ResourceFlavor`) & Topology Binding

| ResourceFlavor Name | Bound `topologyName` | Node Selector Labels (`spec.nodeLabels`) | Node Taints / Tolerations |
| :--- | :--- | :--- | :--- |
| `mk-tpu-flavor` | `mk-slice-topology` | `cloud.google.com/gke-tpu-accelerator=tpu-v7x-mk`, `type=kwok` | none |

### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)

| Priority Class Name | Priority `value` | API Version | Description |
| :--- | ---: | :--- | :--- |
| `p-req` | **`300`** | `kueue.x-k8s.io/v1beta2` | — |
| `p-pref` | **`200`** | `kueue.x-k8s.io/v1beta2` | — |
| `p-bg` | **`100`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-mk` | `*(standalone)*` | `BestEffortFIFO` | `1` | `mk-tpu-flavor` | **512 cores** | **2,048 GiB** | **128** | unbounded (default) | `Never` / `Never` / `Never` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **512 cores** | **2,048 GiB** | **128** | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`1`)**: `mk-workloads`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `mk-workloads` | `lq-mk` | `cq-mk` | Yes | `*(standalone)*` | **2** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-07-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-07-01T00:00:01Z` (offset `+1.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-07-01T00:00:02Z` (offset `+2.00s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **1.0s** |
| **Unadmitted Workload Submission Count** | **2** workloads (plus **7** pre-admitted at $t_0$) |
| **Mean Arrival Rate ($\lambda$)** | **120.00 workloads/min** (**7200.0 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=1.00s`, `P50=1.00s`, `AVG=1.00s`, `P90=1.00s`, `P99=1.00s`, `max=1.00s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=2, span=1.0s) ===
  [   0.0s -    0.1s] |     1 ( 50.0%) | ████████████████████████████████
  [   0.1s -    0.2s] |     0 (  0.0%) | 
  [   0.2s -    0.2s] |     0 (  0.0%) | 
  [   0.2s -    0.3s] |     0 (  0.0%) | 
  [   0.3s -    0.4s] |     0 (  0.0%) | 
  [   0.4s -    0.5s] |     0 (  0.0%) | 
  [   0.5s -    0.6s] |     0 (  0.0%) | 
  [   0.6s -    0.7s] |     0 (  0.0%) | 
  [   0.7s -    0.8s] |     0 (  0.0%) | 
  [   0.8s -    0.8s] |     0 (  0.0%) | 
  [   0.8s -    0.9s] |     0 (  0.0%) | 
  [   0.9s -    1.0s] |     1 ( 50.0%) | ████████████████████████████████
```

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 1.0s$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |

#### Part 3 — Recommended `testrunner.py` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered Core-Hours | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: |
| `p-req` | `300` | 1 | 50.0% | 4 | `4 / 4 / 4 / 4` | `8s / 8s / 8s / 8s` | 0.0 | n/a | n/a |
| `p-pref` | `200` | 1 | 50.0% | 4 | `4 / 4 / 4 / 4` | `8s / 8s / 8s / 8s` | 0.0 | n/a | n/a |
| **ALL (Total)** | — | **2** | 100.0% | 8 | `4 / 4 / 4 / 4` | `8s / 8s / 8s / 8s` | 0.1 | n/a | n/a |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered Core-Hours | Cluster `cpu` Saturation | Target CQ Nominal `cpu` Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `mk-workloads/lq-mk` | `cq-mk` | **2** | 100.0% | 8 | `8s / 8s / 8s / 8s` | 0.1 | n/a | **50.00%** | `p-req`:1, `p-pref`:1 |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>mk-workloads/lq-mk</code> → ClusterQueue <code>cq-mk</code></b> (2 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `cpu` Saturation | Cluster `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `p-req` | `300` | **1** | 50.0% | 4 | `8s / 8s / 8s / 8s` | n/a | n/a |
| `p-pref` | `200` | **1** | 50.0% | 4 | `8s / 8s / 8s / 8s` | n/a | n/a |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=2 | min=8s, p50=8s (0.1m), avg=8.0s (0.1m), p90=8s (0.1m), p99=8s (0.1m), max=8s ===
  < 1m   (0-60s)       |     2 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```

#### Per-Priority Duration Histograms

```text
=== Priority: p-req (value=300) | count=1 | min=8s, p50=8s (0.1m), avg=8.0s (0.1m), p90=8s (0.1m), p99=8s (0.1m), max=8s ===
  < 1m   (0-60s)       |     1 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 

=== Priority: p-pref (value=200) | count=1 | min=8s, p50=8s (0.1m), avg=8.0s (0.1m), p90=8s (0.1m), p99=8s (0.1m), max=8s ===
  < 1m   (0-60s)       |     1 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```
