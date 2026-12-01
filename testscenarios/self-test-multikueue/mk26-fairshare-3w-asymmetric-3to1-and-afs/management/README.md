# Test Scenario Summary: `management`

> **Auto-generated scenario analysis** from [`testscenarios/self-test-multikueue/mk26-fairshare-3w-asymmetric-3to1-and-afs/management/infra.json`](./infra.json), [`testscenarios/self-test-multikueue/mk26-fairshare-3w-asymmetric-3to1-and-afs/management/workflows.json`](./workflows.json), and [`testscenarios/self-test-multikueue/mk26-fairshare-3w-asymmetric-3to1-and-afs/management/execution-time.json`](./execution-time.json) via [`deploy/scripts/generate_scenario_readme.py`](../../../../deploy/scripts/generate_scenario_readme.py).

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/self-test-multikueue/mk26-fairshare-3w-asymmetric-3to1-and-afs/management` |
| **Raw Event Counts** | `infra.json`: **17** events · `workflows.json`: **34** events · `execution-time.json`: **46** events |
| **Cluster Capacity** | **0 nodes** · `0 cores` · `0 GiB` (0 distinct node groups) |
| **Topology Configuration** | **0** `Topology` CRD(s) (none) |
| **Initial In-Flight Pods at $t_0$** | **12** pods across **0** / 0 nodes (initial `cpu` utilization: **0.00%**; includes 12 synthesized from pre-admitted $t_0$ workloads) |
| **Kueue Objects** | **1** `ResourceFlavor`(s) · **1** `Cohort`(s) · **2** `ClusterQueue`(s) · **3** `LocalQueue`(s) · **3** `WorkloadPriorityClass`(es) |
| **Kueue Controller `Configuration`** | `fairSharing`: enabled (`[LessThanOrEqualToFinalShare, LessThanInitialShare]`) · `admissionFairSharing`: enabled (`usageHalfLifeTime=20s`, `usageSamplingInterval=1s`) |
| **Test Arrival Window ($T_{\text{test}}$)** | **3.0s** (`2026-07-01T00:00:02Z` $\rightarrow$ `2026-07-01T00:00:05Z`) |
| **Unadmitted Workloads** | **22** `NotAdmitted` arrivals (22 total pods; gang size min=1, p50=1, p90=1, max=1) + **12** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=8.0s`, `P50=8.0s`, `AVG=8.0s`, `P90=8.0s`, `P99=8.0s`, `max=8.0s` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | n/a (instantaneous $t=0$ burst: $T_{\text{test}} = 0$) *(over $T_{\text{test}} = 3.0s$)* |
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

No `kueue.x-k8s.io/Topology` CRD is defined in `infra.json` (Topology-Aware Scheduling is not explicitly configured via a `Topology` object).

---

## 4. Initial Running Pods & Initial Cluster Utilization at $t_0$

At scenario start ($t_0 = 2026-07-01T00:00:00Z$), **`12`** running `Pod` objects are pre-placed across **`0`** of the **`0`** cluster nodes (`0.0%` of nodes occupied; `0` nodes completely free).
Additionally, `workflows.json` records **`12`** pre-existing `Admitted` `JobSet` warmup workflow object(s) at $t_0$.

### 4.1 Initial Cluster Utilization Breakdown

| Resource | Initial Pods Requested | Cluster Allocatable | Free Allocatable at $t_0$ | Initial Utilization (% Allocatable) | Initial Utilization (% Capacity) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `cpu` | **48 cores** | 0 cores | 0 cores | **0.00%** | 0.00% |
| `memory` | **192 GiB** | 0 GiB | 0 GiB | **0.00%** | 0.00% |
| `pods` | **12** | 0 | 0 | **0.00%** | 0.00% |

### 4.2 Initial Pod Remaining Lifetimes & Request Profiles

- **Pods with Finite Remaining Lifetime (`deletionTime - t0`)**: **12** pods — `min=28s`, `P50=28s`, `AVG=28s`, `P90=28s`, `P99=28s`, `max=28s`

| Rank | Initial Pod Resource Request Profile | Pod Count | Share of Initial Pods |
| :---: | :--- | ---: | ---: |
| `1` | `cpu: 4`, `google.com/tpu: 4`, `memory: 16Gi` | **12** | 100.0% |

---

## 5. Kueue Setup: ResourceFlavors, Cohorts, ClusterQueues, Namespaces & LocalQueues

### 5.0 Kueue Controller `Configuration` (`infra.json`)

When replaying this scenario, `testrunner.py` applies the following declarative Kueue `Configuration` statement into `ConfigMap/kueue-manager-config` when deploying the `kueue-optimizer` chamber:

```yaml
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
admissionFairSharing:
  usageHalfLifeTime: 20s
  usageSamplingInterval: 1s
  resourceWeights:
    cpu: 0
    memory: 0
    google.com/tpu: 1
fairSharing:
  preemptionStrategies:
  - LessThanOrEqualToFinalShare
  - LessThanInitialShare
```

### 5.1 ResourceFlavors (`ResourceFlavor`) & Topology Binding

| ResourceFlavor Name | Bound `topologyName` | Node Selector Labels (`spec.nodeLabels`) | Node Taints / Tolerations |
| :--- | :--- | :--- | :--- |
| `mk-tpu-flavor` | `*(none)*` | `cloud.google.com/gke-tpu-accelerator=tpu-v7x-mk`, `type=kwok` | none |

### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)

| Priority Class Name | Priority `value` | API Version | Description |
| :--- | ---: | :--- | :--- |
| `p-gold-a` | **`200`** | `kueue.x-k8s.io/v1beta2` | — |
| `p-gold-b` | **`200`** | `kueue.x-k8s.io/v1beta2` | — |
| `p-silver` | **`100`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### Cohort Configuration

| Cohort Name | Explicit CRD in `infra.json` | Parent Cohort | Fair-Sharing Weight | Member ClusterQueues | Direct Cohort Remainder Quota |
| :--- | :---: | :--- | :---: | :---: | :--- |
| `mgr-3to1` | Yes | `*(root)*` | `1 (default)` | **2** (`cq-gold`, `cq-silver`) | `cpu`: 192 cores, `memory`: 768 GiB, `google.com/tpu`: 48 |

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-gold` | `mgr-3to1` | `BestEffortFIFO` | `3` | `mk-tpu-flavor` | **0 cores** | **0 GiB** | **0** | unbounded (default) | `Never` / `Any` / `Never` |
| `cq-silver` | `mgr-3to1` | `BestEffortFIFO` | `1` | `mk-tpu-flavor` | **0 cores** | **0 GiB** | **0** | unbounded (default) | `Never` / `Any` / `Never` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **192 cores** | **768 GiB** | **48** | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`1`)**: `mk-workloads`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `mk-workloads` | `lq-gold-a` | `cq-gold` | Yes | `mgr-3to1` | **18** |
| `mk-workloads` | `lq-gold-b` | `cq-gold` | Yes | `mgr-3to1` | **4** |
| `mk-workloads` | `lq-silver` | `cq-silver` | Yes | `mgr-3to1` | **0** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-07-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-07-01T00:00:02Z` (offset `+2.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-07-01T00:00:05Z` (offset `+5.00s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **3.0s** |
| **Unadmitted Workload Submission Count** | **22** workloads (plus **12** pre-admitted at $t_0$) |
| **Mean Arrival Rate ($\lambda$)** | **440.00 workloads/min** (**26400.0 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=0.00s`, `P50=0.00s`, `AVG=0.14s`, `P90=0.00s`, `P99=2.40s`, `max=3.00s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=22, span=3.0s) ===
  [   0.0s -    0.2s] |    18 ( 81.8%) | ████████████████████████████████
  [   0.2s -    0.5s] |     0 (  0.0%) | 
  [   0.5s -    0.8s] |     0 (  0.0%) | 
  [   0.8s -    1.0s] |     0 (  0.0%) | 
  [   1.0s -    1.2s] |     0 (  0.0%) | 
  [   1.2s -    1.5s] |     0 (  0.0%) | 
  [   1.5s -    1.8s] |     0 (  0.0%) | 
  [   1.8s -    2.0s] |     0 (  0.0%) | 
  [   2.0s -    2.2s] |     0 (  0.0%) | 
  [   2.2s -    2.5s] |     0 (  0.0%) | 
  [   2.5s -    2.8s] |     0 (  0.0%) | 
  [   2.8s -    3.0s] |     4 ( 18.2%) | ███████
```

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 3.0s$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |

#### Part 3 — Recommended `testrunner.py` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered Core-Hours | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: |
| `p-gold-a` | `200` | 18 | 81.8% | 18 | `1 / 1 / 1 / 1` | `8s / 8s / 8s / 8s` | 0.2 | n/a | n/a |
| `p-gold-b` | `200` | 4 | 18.2% | 4 | `1 / 1 / 1 / 1` | `8s / 8s / 8s / 8s` | 0.0 | n/a | n/a |
| **ALL (Total)** | — | **22** | 100.0% | 22 | `1 / 1 / 1 / 1` | `8s / 8s / 8s / 8s` | 0.2 | n/a | n/a |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered Core-Hours | Cluster `cpu` Saturation | Target CQ Nominal `cpu` Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `mk-workloads/lq-gold-a` | `cq-gold` | **18** | 81.8% | 18 | `8s / 8s / 8s / 8s` | 0.2 | n/a | n/a | `p-gold-a`:18 |
| `mk-workloads/lq-gold-b` | `cq-gold` | **4** | 18.2% | 4 | `8s / 8s / 8s / 8s` | 0.0 | n/a | n/a | `p-gold-b`:4 |
| `mk-workloads/lq-silver` | `cq-silver` | **0** | 0.0% | 0 | — | 0.0 | n/a | n/a | none |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>mk-workloads/lq-gold-a</code> → ClusterQueue <code>cq-gold</code></b> (18 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `cpu` Saturation | Cluster `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `p-gold-a` | `200` | **18** | 100.0% | 18 | `8s / 8s / 8s / 8s` | n/a | n/a |

</details>

<details>
<summary><b>LocalQueue <code>mk-workloads/lq-gold-b</code> → ClusterQueue <code>cq-gold</code></b> (4 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `cpu` Saturation | Cluster `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `p-gold-b` | `200` | **4** | 100.0% | 4 | `8s / 8s / 8s / 8s` | n/a | n/a |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=22 | min=8s, p50=8s (0.1m), avg=8.0s (0.1m), p90=8s (0.1m), p99=8s (0.1m), max=8s ===
  < 1m   (0-60s)       |    22 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```

#### Per-Priority Duration Histograms

```text
=== Priority: p-gold-a (value=200) | count=18 | min=8s, p50=8s (0.1m), avg=8.0s (0.1m), p90=8s (0.1m), p99=8s (0.1m), max=8s ===
  < 1m   (0-60s)       |    18 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 

=== Priority: p-gold-b (value=200) | count=4 | min=8s, p50=8s (0.1m), avg=8.0s (0.1m), p90=8s (0.1m), p99=8s (0.1m), max=8s ===
  < 1m   (0-60s)       |     4 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```
