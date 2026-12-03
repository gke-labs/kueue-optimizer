# Test Scenario Summary: `st96-full-anonymization-cohort-reclaim`

> **Auto-generated scenario analysis** from [`testscenarios/self-tests/st96-full-anonymization-cohort-reclaim/infra.json`](./infra.json), [`testscenarios/self-tests/st96-full-anonymization-cohort-reclaim/workflows.json`](./workflows.json), and [`testscenarios/self-tests/st96-full-anonymization-cohort-reclaim/execution-time.json`](./execution-time.json) via [`deploy/scripts/generate_scenario_readme.py`](../../../deploy/scripts/generate_scenario_readme.py).

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/self-tests/st96-full-anonymization-cohort-reclaim` |
| **Raw Event Counts** | `infra.json`: **19** events · `workflows.json`: **12** events · `execution-time.json`: **24** events |
| **Cluster Capacity** | **8 nodes** · `128 cores` · `512 GiB` · `32` `google.com/tpu` (1 distinct node group) |
| **Topology Configuration** | **0** `Topology` CRD(s) (none) |
| **Initial In-Flight Pods at $t_0$** | **0** pods across **0** / 8 nodes (initial `google.com/tpu` utilization: **0.00%**) |
| **Kueue Objects** | **1** `ResourceFlavor`(s) · **1** `Cohort`(s) · **2** `ClusterQueue`(s) · **2** `LocalQueue`(s) · **2** `WorkloadPriorityClass`(es) |
| **Kueue Controller `Configuration`** | `fairSharing`: **disabled globally** (`Classical Preemption`) · `admissionFairSharing`: disabled |
| **Test Arrival Window ($T_{\text{test}}$)** | **8.2s** (`2026-08-01T00:00:00Z` $\rightarrow$ `2026-08-01T00:00:08.150Z`) |
| **Unadmitted Workloads** | **12** `NotAdmitted` arrivals (12 total pods; gang size min=1, p50=1, p90=1, max=1) + **0** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=10s`, `P50=24s`, `AVG=19s`, `P90=24s`, `P99=24s`, `max=24s` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | `google.com/tpu`: **355.83%** · `cpu`: **355.83%** · `memory`: **355.83%** *(over $T_{\text{test}} = 8.2s$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | `google.com/tpu`: **0.13%** · `cpu`: **0.13%** · `memory`: **0.13%** *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. Recommended `100%` Saturation Settings (`5m` & `10m`)** | **5m (`300s`)**: `--speedup 0.097 --duration 5m` · **10m (`600s`)**: `--speedup 0.048 --duration 10m` *(bottleneck: `google.com/tpu`, $T_{100\%} = 29.0s$)* |

---

## 2. Cluster Nodes & Distinct Node Groups

The cluster contains **8** `v1/Node` objects partitioned into **1** distinct hardware/label configuration group(s).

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
| **Group 1: 4x google.com/tpu (16 CPU, 64Gi RAM)** | **8** | 100.0% | `kwok-node-0` | `16` | `64Gi` | `110` | 4 | `kubernetes.io/role=agent`, `kueue-optimizer.gke.io/node-role=agent`, `pool=pool-prod-tpu`, `type=kwok` |

### 2.3 Sample Node Manifest (YAML) from Each Distinct Group

#### Group 1: 4x google.com/tpu (16 CPU, 64Gi RAM) — Sample Node `kwok-node-0` (8 nodes in group)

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
    pool: pool-prod-tpu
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

No `kueue.x-k8s.io/Topology` CRD is defined in `infra.json` (Topology-Aware Scheduling is not explicitly configured via a `Topology` object).

---

## 4. Initial Running Pods & Initial Cluster Utilization at $t_0$

- **Initial Running Pods in `infra.json`**: **`0`** (the cluster starts completely empty at $t_0 = 2026-08-01T00:00:00Z$).
- **Initial Cluster Utilization**: **`0.00%`** across all resources (`cpu`, `memory`, `pods`, accelerators).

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
| `rf-v7x-shared` | `*(none)*` | `pool=pool-prod-tpu`, `type=kwok` | none |

### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)

| Priority Class Name | Priority `value` | API Version | Description |
| :--- | ---: | :--- | :--- |
| `prio-train-high` | **`1000`** | `kueue.x-k8s.io/v1beta2` | — |
| `prio-batch-low` | **`100`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### Cohort Configuration

| Cohort Name | Explicit CRD in `infra.json` | Parent Cohort | Fair-Sharing Weight | Member ClusterQueues | Direct Cohort Remainder Quota |
| :--- | :---: | :--- | :---: | :---: | :--- |
| `cohort-enterprise-ai` | Yes | `*(root)*` | `1 (default)` | **2** (`cq-ads-serving`, `cq-research-gpu`) | `cpu`: 0 cores, `memory`: 0 GiB, `google.com/tpu`: 0 |

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-ads-serving` | `cohort-enterprise-ai` | `BestEffortFIFO` | `1` | `rf-v7x-shared` | **64 cores** | **256 GiB** | **16** | unbounded (default) | `LowerPriority` / `Any` / `Never` |
| `cq-research-gpu` | `cohort-enterprise-ai` | `BestEffortFIFO` | `1` | `rf-v7x-shared` | **64 cores** | **256 GiB** | **16** | unbounded (default) | `LowerPriority` / `Any` / `Never` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **128 cores** (100.0% of cluster) | **512 GiB** (100.0% of cluster) | **32** (100.0% of cluster) | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`2`)**: `org-ads-ranking`, `org-ml-research`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `org-ads-ranking` | `lq-ads-prod` | `cq-ads-serving` | Yes | `cohort-enterprise-ai` | **4** |
| `org-ml-research` | `lq-research-main` | `cq-research-gpu` | Yes | `cohort-enterprise-ai` | **8** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-08-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-08-01T00:00:00Z` (offset `+0.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-08-01T00:00:08.150Z` (offset `+8.15s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **8.2s** |
| **Unadmitted Workload Submission Count** | **12** workloads (plus **0** pre-admitted at $t_0$) |
| **Mean Arrival Rate ($\lambda$)** | **88.34 workloads/min** (**5300.6 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=0.00s`, `P50=0.00s`, `AVG=0.74s`, `P90=0.50s`, `P99=6.80s`, `max=7.50s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=12, span=8.2s) ===
  [   0.0s -    0.7s] |     8 ( 66.7%) | ████████████████████████████████
  [   0.7s -    1.4s] |     0 (  0.0%) | 
  [   1.4s -    2.0s] |     0 (  0.0%) | 
  [   2.0s -    2.7s] |     0 (  0.0%) | 
  [   2.7s -    3.4s] |     0 (  0.0%) | 
  [   3.4s -    4.1s] |     0 (  0.0%) | 
  [   4.1s -    4.8s] |     0 (  0.0%) | 
  [   4.8s -    5.4s] |     0 (  0.0%) | 
  [   5.4s -    6.1s] |     0 (  0.0%) | 
  [   6.1s -    6.8s] |     0 (  0.0%) | 
  [   6.8s -    7.5s] |     0 (  0.0%) | 
  [   7.5s -    8.2s] |     4 ( 33.3%) | ████████████████
```

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 8.2s$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`google.com/tpu`** *(bottleneck)* | 32 | `0.26` `google.com/tpu`-h | `29.0s` | **355.83%** | **0.13%** |
| `cpu` | 128 cores | `1.03` core-h | `29.0s` | 355.83% | 0.13% |
| `memory` | 512 GiB | `4.12` GiB-h | `29.0s` | 355.83% | 0.13% |

#### Part 3 — Recommended `testrunner.py` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)

| Target Wall-Clock Window ($T_{\text{target}}$) | Bottleneck Resource ($r^*$) | Recommended `--speedup` ($N_{100\%}$) | Recommended `--duration` | Compressed Arrival Span ($T_{\text{test}} / N_{100\%}$) | Execution & Drain Behavior |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`5m` (`300s`)** | `google.com/tpu` | **`--speedup 0.097`** | **`--duration 5m`** | `84.3s` | All arrivals submit within `84.3s` (≤ `300s`); `--duration 5m` captures `100%` of arrivals and `100.0%` full-cluster work in `5m`. |
| **`10m` (`600s`)** | `google.com/tpu` | **`--speedup 0.048`** | **`--duration 10m`** | `168.6s` | All arrivals submit within `168.6s` (≤ `600s`); `--duration 10m` captures `100%` of arrivals and `100.0%` full-cluster work in `10m`. |

```bash
# Run at 100% offered google.com/tpu saturation in a 5-minute (300s) wall-clock window:
python3 deploy/scripts/testrunner.py --scenario testscenarios/self-tests/st96-full-anonymization-cohort-reclaim --speedup 0.097 --duration 5m

# Run at 100% offered google.com/tpu saturation in a 10-minute (600s) wall-clock window:
python3 deploy/scripts/testrunner.py --scenario testscenarios/self-tests/st96-full-anonymization-cohort-reclaim --speedup 0.048 --duration 10m
```

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-Hours | `google.com/tpu` Saturation | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: |
| `prio-train-high` | `1000` | 4 | 33.3% | 4 | `1 / 1 / 1 / 1` | `10s / 10s / 10s / 10s` | 0.0 | **61.35%** | 61.35% | 61.35% |
| `prio-batch-low` | `100` | 8 | 66.7% | 8 | `1 / 1 / 1 / 1` | `24s / 24s / 24s / 24s` | 0.2 | **294.48%** | 294.48% | 294.48% |
| **ALL (Total)** | — | **12** | 100.0% | 12 | `1 / 1 / 1 / 1` | `24s / 19s / 24s / 24s` | 0.3 | **355.83%** | **355.83%** | **355.83%** |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-h | Cluster `google.com/tpu` Saturation | Target CQ Nominal Quota Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `org-ml-research/lq-research-main` | `cq-research-gpu` | **8** | 66.7% | 8 | `24s / 24s / 24s / 24s` | 0.2 | **294.48%** | **588.96%** | `prio-batch-low`:8 |
| `org-ads-ranking/lq-ads-prod` | `cq-ads-serving` | **4** | 33.3% | 4 | `10s / 10s / 10s / 10s` | 0.0 | **61.35%** | **122.70%** | `prio-train-high`:4 |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>org-ml-research/lq-research-main</code> → ClusterQueue <code>cq-research-gpu</code></b> (8 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `prio-batch-low` | `100` | **8** | 100.0% | 8 | `24s / 24s / 24s / 24s` | 294.48% | 294.48% |

</details>

<details>
<summary><b>LocalQueue <code>org-ads-ranking/lq-ads-prod</code> → ClusterQueue <code>cq-ads-serving</code></b> (4 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `prio-train-high` | `1000` | **4** | 100.0% | 4 | `10s / 10s / 10s / 10s` | 61.35% | 61.35% |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=12 | min=10s, p50=24s (0.4m), avg=19.3s (0.3m), p90=24s (0.4m), p99=24s (0.4m), max=24s ===
  < 1m   (0-60s)       |    12 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```

#### Per-Priority Duration Histograms

```text
=== Priority: prio-train-high (value=1000) | count=4 | min=10s, p50=10s (0.2m), avg=10.0s (0.2m), p90=10s (0.2m), p99=10s (0.2m), max=10s ===
  < 1m   (0-60s)       |     4 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 

=== Priority: prio-batch-low (value=100) | count=8 | min=24s, p50=24s (0.4m), avg=24.0s (0.4m), p90=24s (0.4m), p99=24s (0.4m), max=24s ===
  < 1m   (0-60s)       |     8 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```
