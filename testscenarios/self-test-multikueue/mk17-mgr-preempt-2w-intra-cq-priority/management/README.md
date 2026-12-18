# Test Scenario Summary: `mk17-mgr-preempt-2w-intra-cq-priority — management`

> **Auto-generated scenario analysis** from [`testscenarios/self-test-multikueue/mk17-mgr-preempt-2w-intra-cq-priority/management/infra.json`](./infra.json), [`testscenarios/self-test-multikueue/mk17-mgr-preempt-2w-intra-cq-priority/management/workflows.json`](./workflows.json), and [`testscenarios/self-test-multikueue/mk17-mgr-preempt-2w-intra-cq-priority/management/execution-time.json`](./execution-time.json) via [`cmd/kueue-optimizer`](../../../../cmd/kueue-optimizer).

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/self-test-multikueue/mk17-mgr-preempt-2w-intra-cq-priority/management` |
| **Raw Event Counts** | `infra.json`: **10** events · `workflows.json`: **12** events · `execution-time.json`: **12** events |
| **Cluster Capacity** | **0 nodes** · `0 cores` · `0 GiB` (0 distinct node groups) |
| **Topology Configuration** | **0** `Topology` CRD(s) (none) |
| **Initial In-Flight Pods at $t_0$** | **0** pods across **0** / 0 nodes (initial `cpu` utilization: **0.00%**) |
| **Kueue Objects** | **1** `ResourceFlavor`(s) · **0** `Cohort`(s) · **1** `ClusterQueue`(s) · **1** `LocalQueue`(s) · **2** `WorkloadPriorityClass`(es) |
| **Test Arrival Window ($T_{\text{test}}$)** | **4.0s** (`2026-07-01T00:00:00Z` $\rightarrow$ `2026-07-01T00:00:04Z`) |
| **Unadmitted Workloads** | **12** `NotAdmitted` arrivals (12 total pods; gang size min=1, p50=1, p90=1, max=1) + **0** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=8.0s`, `P50=16s`, `AVG=13s`, `P90=16s`, `P99=16s`, `max=16s` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | n/a (instantaneous $t=0$ burst: $T_{\text{test}} = 0$) *(over $T_{\text{test}} = 4.0s$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | n/a *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. Recommended `100%` Saturation Settings (`5m` & `10m`)** | n/a |

---

## 2. Cluster Nodes & Distinct Node Groups

The cluster contains **0** `v1/Node` objects partitioned into **0** distinct hardware/label configuration group(s).

### 2.1 Aggregate Physical Cluster Capacity & Allocatable Resources

| Resource | Total Capacity | Total Allocatable | Per-Node Average (Capacity) |
| :--- | ---: | ---: | ---: |
| `nodes` | **0** | **0** | `0` |

### 2.2 Summary of Distinct Node Groups

| Group | Node Count | Share | Sample Node Name | `cpu` / Node | `memory` / Node | `pods` / Node | Accelerators | Key Identifying Labels |
| :--- | ---: | ---: | :--- | ---: | ---: | ---: | :---: | :--- |

### 2.3 Sample Node Manifest (YAML) from Each Distinct Group

---

## 3. Cluster Topology & Node Distribution

No `kueue.x-k8s.io/Topology` CRD is defined in `infra.json` (Topology-Aware Scheduling is not explicitly configured via a `Topology` object).

---

## 4. Initial Running Pods & Initial Cluster Utilization at $t_0$

- **Initial Running Pods in `infra.json`**: **`0`** (the cluster starts completely empty at $t_0 = 2026-07-01T00:00:00Z$).
- **Initial Cluster Utilization**: **`0.00%`** across all resources (`cpu`, `memory`, `pods`, accelerators).

---

## 5. Kueue Setup: ResourceFlavors, Cohorts, ClusterQueues, Namespaces & LocalQueues

### 5.1 ResourceFlavors (`ResourceFlavor`) & Topology Binding

| ResourceFlavor Name | Bound `topologyName` | Node Selector Labels (`spec.nodeLabels`) | Node Taints / Tolerations |
| :--- | :--- | :--- | :--- |
| `mk-tpu-flavor` | *(none)* | `cloud.google.com/gke-tpu-accelerator=tpu-v7x-mk`, `type=kwok` | none |

### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)

| Priority Class Name | Priority `value` | API Version | Description |
| :--- | ---: | :--- | :--- |
| `p-high` | **`300`** | `kueue.x-k8s.io/v1beta2` | — |
| `p-low` | **`100`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-mk` | *(standalone)* | `BestEffortFIFO` | `1` | `mk-tpu-flavor` | **512 cores** | **2,048 GiB** | **32** | unbounded (default) | `LowerPriority` / `Never` / `Never` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **512 cores** | **2,048 GiB** | **32** | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`1`)**: `mk-workloads`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `mk-workloads` | `lq-mk` | `cq-mk` | Yes | *(standalone)* | **12** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-07-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-07-01T00:00:00Z` (offset `+0.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-07-01T00:00:04Z` (offset `+4.00s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **4.0s** |
| **Unadmitted Workload Submission Count** | **12** workloads (plus **0** pre-admitted at $t_0$) |
| **Mean Arrival Rate ($\lambda$)** | **165.00 workloads/min** (**9900.0 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=0.00s`, `P50=0.00s`, `AVG=0.36s`, `P90=0.00s`, `P99=3.60s`, `max=4.00s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=12, span=4.0s) ===
  [   0.0s -    0.3s] |     8 ( 66.7%) | ████████████████████████████████
  [   0.3s -    0.7s] |     0 (  0.0%) | 
  [   0.7s -    1.0s] |     0 (  0.0%) | 
  [   1.0s -    1.3s] |     0 (  0.0%) | 
  [   1.3s -    1.7s] |     0 (  0.0%) | 
  [   1.7s -    2.0s] |     0 (  0.0%) | 
  [   2.0s -    2.3s] |     0 (  0.0%) | 
  [   2.3s -    2.7s] |     0 (  0.0%) | 
  [   2.7s -    3.0s] |     0 (  0.0%) | 
  [   3.0s -    3.3s] |     0 (  0.0%) | 
  [   3.3s -    3.7s] |     0 (  0.0%) | 
  [   3.7s -    4.0s] |     4 ( 33.3%) | ████████████████
```

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 4.0s$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |

#### Part 3 — Recommended `kueue-optimizer testrunner` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)

*(Not applicable — no finite offered workload duration on non-zero cluster capacity.)*

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered Core-Hours | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: |
| `p-high` | `300` | 4 | 33.3% | 4 | `1 / 1 / 1 / 1` | `8s / 8s / 8s / 8s` | 0.0 | n/a | n/a |
| `p-low` | `100` | 8 | 66.7% | 8 | `1 / 1 / 1 / 1` | `16s / 16s / 16s / 16s` | 0.1 | n/a | n/a |
| **ALL (Total)** | — | **12** | 100.0% | 12 | `1 / 1 / 1 / 1` | `16s / 13s / 16s / 16s` | 0.2 | n/a | n/a |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered Core-Hours | Cluster `cpu` Saturation | Target CQ Nominal `cpu` Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `mk-workloads/lq-mk` | `cq-mk` | **12** | 100.0% | 12 | `16s / 13s / 16s / 16s` | 0.2 | n/a | **31.25%** | `p-high`:4, `p-low`:8 |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>mk-workloads/lq-mk</code> → ClusterQueue <code>cq-mk</code></b> (12 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `cpu` Saturation | Cluster `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `p-high` | `300` | **4** | 33.3% | 4 | `8s / 8s / 8s / 8s` | n/a | n/a |
| `p-low` | `100` | **8** | 66.7% | 8 | `16s / 16s / 16s / 16s` | n/a | n/a |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=12 | min=8s, p50=16s (0.3m), avg=13.3s (0.2m), p90=16s (0.3m), p99=16s (0.3m), max=16s ===
  < 1m   (0-60s)       |    12 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```

#### Per-Priority Duration Histograms

```text
=== Priority: p-high (value=300) | count=4 | min=8s, p50=8s (0.1m), avg=8.0s (0.1m), p90=8s (0.1m), p99=8s (0.1m), max=8s ===
  < 1m   (0-60s)       |     4 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 

=== Priority: p-low (value=100) | count=8 | min=16s, p50=16s (0.3m), avg=16.0s (0.3m), p90=16s (0.3m), p99=16s (0.3m), max=16s ===
  < 1m   (0-60s)       |     8 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```
