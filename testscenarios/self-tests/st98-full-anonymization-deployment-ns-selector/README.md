# Test Scenario Summary: `st98-full-anonymization-deployment-ns-selector`

> **Auto-generated scenario analysis** from [`testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector/infra.json`](./infra.json), [`testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector/workflows.json`](./workflows.json), and [`testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector/execution-time.json`](./execution-time.json) via [`deploy/scripts/generate_scenario_readme.py`](../../../deploy/scripts/generate_scenario_readme.py).

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector` |
| **Raw Event Counts** | `infra.json`: **11** events · `workflows.json`: **5** events · `execution-time.json`: **2** events |
| **Cluster Capacity** | **4 nodes** · `64 cores` · `256 GiB` · `16` `google.com/tpu` (1 distinct node group) |
| **Topology Configuration** | **0** `Topology` CRD(s) (none) |
| **Initial In-Flight Pods at $t_0$** | **0** pods across **0** / 4 nodes (initial `google.com/tpu` utilization: **0.00%**) |
| **Kueue Objects** | **1** `ResourceFlavor`(s) · **0** `Cohort`(s) · **1** `ClusterQueue`(s) · **2** `LocalQueue`(s) · **1** `WorkloadPriorityClass`(es) |
| **Test Arrival Window ($T_{\text{test}}$)** | **26.0s** (`2026-08-01T00:00:00Z` $\rightarrow$ `2026-08-01T00:00:26Z`) |
| **Unadmitted Workloads** | **2** `NotAdmitted` arrivals (5 total pods; gang size min=1, p50=2, p90=3, max=4) + **0** pre-admitted at $t_0$ + **3** `Deployment` `Update` event(s) (2 `ScaleDown`, 1 `StateTransition`, 1 `Upgrade`) |
| **Execution Duration Quantiles** | `min=6.0s`, `P50=6.0s`, `AVG=6.0s`, `P90=6.0s`, `P99=6.0s`, `max=6.0s` *(excludes 1 long-running `Deployment` workload(s))* |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | `google.com/tpu`: **5.77%** · `cpu`: **5.77%** · `memory`: **5.77%** *(over $T_{\text{test}} = 26s$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | `google.com/tpu`: **0.01%** · `cpu`: **0.01%** · `memory`: **0.01%** *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. Recommended `100%` Saturation Settings (`5m` & `10m`)** | **5m (`300s`)**: `--speedup 0.005 --duration 5m` · **10m (`600s`)**: `--speedup 0.003 --duration 10m` *(bottleneck: `google.com/tpu`, $T_{100\%} = 1.5s$)* |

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
| **Group 1: 4x google.com/tpu (16 CPU, 64Gi RAM)** | **4** | 100.0% | `kwok-node-0` | `16` | `64Gi` | `110` | 4 | `kubernetes.io/role=agent`, `kueue-optimizer.gke.io/node-role=agent`, `type=kwok` |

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

### 5.1 ResourceFlavors (`ResourceFlavor`) & Topology Binding

| ResourceFlavor Name | Bound `topologyName` | Node Selector Labels (`spec.nodeLabels`) | Node Taints / Tolerations |
| :--- | :--- | :--- | :--- |
| `rf-finance-tpu` | *(none)* | `type=kwok` | none |

### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)

| Priority Class Name | Priority `value` | API Version | Description |
| :--- | ---: | :--- | :--- |
| `prio-prod` | **`500`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-finance-prod` | *(standalone)* | `StrictFIFO` | `1` | `rf-finance-tpu` | **32 cores** | **128 GiB** | **8** | unbounded (default) | `Never` / `Never` / `Never` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **32 cores** (50.0% of cluster) | **128 GiB** (50.0% of cluster) | **8** (50.0% of cluster) | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`2`)**: `app-finance-batch`, `app-finance-serving`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `app-finance-batch` | `lq-finance-batch` | `cq-finance-prod` | Yes | *(standalone)* | **1** |
| `app-finance-serving` | `lq-finance-serving` | `cq-finance-prod` | Yes | *(standalone)* | **1** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-08-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-08-01T00:00:00Z` (offset `+0.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-08-01T00:00:26Z` (offset `+26.00s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **26.0s** |
| **Unadmitted Workload Submission Count** | **2** workloads (plus **0** pre-admitted at $t_0$) |
| **Deployment Lifecycle Updates** | **3** `Update` event(s) (2 `ScaleDown`, 1 `StateTransition`, 1 `Upgrade`) |
| **Mean Arrival Rate ($\lambda$)** | **4.62 workloads/min** (**276.9 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=16.00s`, `P50=16.00s`, `AVG=16.00s`, `P90=16.00s`, `P99=16.00s`, `max=16.00s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=2, span=26.0s) ===
  [   0.0s -    2.2s] |     1 ( 50.0%) | ████████████████████████████████
  [   2.2s -    4.3s] |     0 (  0.0%) | 
  [   4.3s -    6.5s] |     0 (  0.0%) | 
  [   6.5s -    8.7s] |     0 (  0.0%) | 
  [   8.7s -   10.8s] |     0 (  0.0%) | 
  [  10.8s -   13.0s] |     0 (  0.0%) | 
  [  13.0s -   15.2s] |     0 (  0.0%) | 
  [  15.2s -   17.3s] |     1 ( 50.0%) | ████████████████████████████████
  [  17.3s -   19.5s] |     0 (  0.0%) | 
  [  19.5s -   21.7s] |     0 (  0.0%) | 
  [  21.7s -   23.8s] |     0 (  0.0%) | 
  [  23.8s -   26.0s] |     0 (  0.0%) | 
```

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 26s$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`google.com/tpu`** *(bottleneck)* | 16 | `0.01` `google.com/tpu`-h | `1.5s` | **5.77%** | **0.01%** |
| `cpu` | 64 cores | `0.03` core-h | `1.5s` | 5.77% | 0.01% |
| `memory` | 256 GiB | `0.11` GiB-h | `1.5s` | 5.77% | 0.01% |

#### Part 3 — Recommended `testrunner.py` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)

| Target Wall-Clock Window ($T_{\text{target}}$) | Bottleneck Resource ($r^*$) | Recommended `--speedup` ($N_{100\%}$) | Recommended `--duration` | Compressed Arrival Span ($T_{\text{test}} / N_{100\%}$) | Execution & Drain Behavior |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`5m` (`300s`)** | `google.com/tpu` | **`--speedup 0.005`** | **`--duration 5m`** | `5200.0s` | Offered work equals `100.0%` of `5m` (`300s`), while compressed arrivals span `5200.0s` (since arrival-window saturation < `100%`); use `--duration 5m` for a hard `5m` wall-clock window or `--duration 6400s` to admit all late arrivals. |
| **`10m` (`600s`)** | `google.com/tpu` | **`--speedup 0.003`** | **`--duration 10m`** | `10400.0s` | Offered work equals `100.0%` of `10m` (`600s`), while compressed arrivals span `10400.0s` (since arrival-window saturation < `100%`); use `--duration 10m` for a hard `10m` wall-clock window or `--duration 12800s` to admit all late arrivals. |

```bash
# Run at 100% offered google.com/tpu saturation in a 5-minute (300s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector --speedup 0.005 --duration 5m

# Run at 100% offered google.com/tpu saturation in a 10-minute (600s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector --speedup 0.003 --duration 10m
```

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-Hours | `google.com/tpu` Saturation | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: |
| `prio-prod` | `500` | 2 | 100.0% | 5 | `1 / 2 / 3 / 4` | `6s / 6s / 6s / 6s` | 0.0 | **5.77%** | 5.77% | 5.77% |
| **ALL (Total)** | — | **2** | 100.0% | 5 | `1 / 2 / 3 / 4` | `6s / 6s / 6s / 6s` | 0.0 | **5.77%** | **5.77%** | **5.77%** |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-h | Cluster `google.com/tpu` Saturation | Target CQ Nominal Quota Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `app-finance-batch/lq-finance-batch` | `cq-finance-prod` | **1** | 50.0% | 1 | `6s / 6s / 6s / 6s` | 0.0 | **5.77%** | **11.54%** | `prio-prod`:1 |
| `app-finance-serving/lq-finance-serving` | `cq-finance-prod` | **1** | 50.0% | 4 | *(long-running)* | 0.0 | **0.00%** | **0.00%** | `prio-prod`:1 |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>app-finance-batch/lq-finance-batch</code> → ClusterQueue <code>cq-finance-prod</code></b> (1 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `prio-prod` | `500` | **1** | 100.0% | 1 | `6s / 6s / 6s / 6s` | 5.77% | 5.77% |

</details>

<details>
<summary><b>LocalQueue <code>app-finance-serving/lq-finance-serving</code> → ClusterQueue <code>cq-finance-prod</code></b> (1 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `prio-prod` | `500` | **1** | 100.0% | 4 | *(long-running)* | 0.00% | 0.00% |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=1 | min=6s, p50=6s (0.1m), avg=6.0s (0.1m), p90=6s (0.1m), p99=6s (0.1m), max=6s ===
  < 1m   (0-60s)       |     1 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```

#### Per-Priority Duration Histograms

```text
=== Priority: prio-prod (value=500) | count=1 | min=6s, p50=6s (0.1m), avg=6.0s (0.1m), p90=6s (0.1m), p99=6s (0.1m), max=6s ===
  < 1m   (0-60s)       |     1 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```
