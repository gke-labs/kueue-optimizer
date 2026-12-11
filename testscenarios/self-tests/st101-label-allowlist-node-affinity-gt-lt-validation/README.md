# Test Scenario Summary: `st101-label-allowlist-node-affinity-gt-lt-validation`

> **Auto-generated scenario analysis** from [`testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation/infra.json`](./infra.json), [`testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation/workflows.json`](./workflows.json), and [`testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation/execution-time.json`](./execution-time.json) via [`deploy/scripts/generate_scenario_readme.py`](../../../deploy/scripts/generate_scenario_readme.py).

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation` |
| **Raw Event Counts** | `infra.json`: **14** events · `workflows.json`: **8** events · `execution-time.json`: **16** events |
| **Cluster Capacity** | **8 nodes** · `128 cores` · `512 GiB` · `32` `google.com/tpu` (2 distinct node groups) |
| **Topology Configuration** | **0** `Topology` CRD(s) (none) |
| **Initial In-Flight Pods at $t_0$** | **0** pods across **0** / 8 nodes (initial `google.com/tpu` utilization: **0.00%**) |
| **Kueue Objects** | **1** `ResourceFlavor`(s) · **0** `Cohort`(s) · **1** `ClusterQueue`(s) · **1** `LocalQueue`(s) · **1** `WorkloadPriorityClass`(es) |
| **Kueue Controller `Configuration`** | `fairSharing`: **disabled globally** (`Classical Preemption`) · `admissionFairSharing`: disabled |
| **Test Arrival Window ($T_{\text{test}}$)** | **15.2s** (`2026-09-01T00:00:00Z` $\rightarrow$ `2026-09-01T00:00:15.200Z`) |
| **Unadmitted Workloads** | **8** `NotAdmitted` arrivals (8 total pods; gang size min=1, p50=1, p90=1, max=1) + **0** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=12s`, `P50=14s`, `AVG=14s`, `P90=14s`, `P99=14s`, `max=14s` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | `google.com/tpu`: **88.82%** · `cpu`: **88.82%** · `memory`: **88.82%** *(over $T_{\text{test}} = 15s$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | `google.com/tpu`: **0.06%** · `cpu`: **0.06%** · `memory`: **0.06%** *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. Recommended `100%` Saturation Settings (`5m` & `10m`)** | **5m (`300s`)**: `--speedup 0.045 --duration 5m` · **10m (`600s`)**: `--speedup 0.022 --duration 10m` *(bottleneck: `google.com/tpu`, $T_{100\%} = 13.5s$)* |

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
| **Group 1: 4x google.com/tpu (16 CPU, 64Gi RAM)** | **4** | 50.0% | `kwok-node-0` | `16` | `64Gi` | `110` | 4 | `corp.internal/fleet-id=fleet-gtlt`, `hw.example.com/gpu-gen=8`, `kubernetes.io/role=agent`, `kueue-optimizer.gke.io/node-role=agent`, `type=kwok` |
| **Group 2: 4x google.com/tpu (16 CPU, 64Gi RAM)** | **4** | 50.0% | `kwok-node-4` | `16` | `64Gi` | `110` | 4 | `corp.internal/fleet-id=fleet-gtlt`, `hw.example.com/gpu-gen=6`, `kubernetes.io/role=agent`, `kueue-optimizer.gke.io/node-role=agent`, `type=kwok` |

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
    corp.internal/fleet-id: fleet-gtlt
    corp.internal/rack-zone: secret-rack-a
    hw.example.com/gpu-gen: "8"
    hw.example.com/rack-power-kw: "90"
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
    corp.internal/fleet-id: fleet-gtlt
    corp.internal/rack-zone: secret-rack-b
    hw.example.com/gpu-gen: "6"
    hw.example.com/rack-power-kw: "150"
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

### Additional Node Placement / Topology Labels on Nodes

| Node Label Key | Distinct Values | Min Nodes/Value | Median (P50) | Mean Nodes/Value | Max Nodes/Value | Distribution Summary |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `corp.internal/rack-zone` | **2** | `4` | `4` | `4.0` | `4` | 2 × 4 nodes |
| `hw.example.com/rack-power-kw` | **2** | `4` | `4` | `4.0` | `4` | 2 × 4 nodes |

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
```

### 5.1 ResourceFlavors (`ResourceFlavor`) & Topology Binding

| ResourceFlavor Name | Bound `topologyName` | Node Selector Labels (`spec.nodeLabels`) | Node Taints / Tolerations |
| :--- | :--- | :--- | :--- |
| `rf-hw-pool` | `*(none)*` | `corp.internal/fleet-id=fleet-gtlt` | none |

### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)

| Priority Class Name | Priority `value` | API Version | Description |
| :--- | ---: | :--- | :--- |
| `prio-hw-std` | **`500`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-hw-gtlt` | `*(standalone)*` | `BestEffortFIFO` | `1` | `rf-hw-pool` | **128 cores** | **512 GiB** | **32** | unbounded (default) | `Never` / `Never` / `Never` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **128 cores** (100.0% of cluster) | **512 GiB** (100.0% of cluster) | **32** (100.0% of cluster) | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`1`)**: `ns-hw-gtlt`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `ns-hw-gtlt` | `lq-hw-gtlt` | `cq-hw-gtlt` | Yes | `*(standalone)*` | **8** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-09-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-09-01T00:00:00Z` (offset `+0.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-09-01T00:00:15.200Z` (offset `+15.20s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **15.2s** |
| **Unadmitted Workload Submission Count** | **8** workloads (plus **0** pre-admitted at $t_0$) |
| **Mean Arrival Rate ($\lambda$)** | **31.58 workloads/min** (**1894.7 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=0.10s`, `P50=0.10s`, `AVG=2.17s`, `P90=5.88s`, `P99=13.55s`, `max=14.40s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=8, span=15.2s) ===
  [   0.0s -    1.3s] |     6 ( 75.0%) | ████████████████████████████████
  [   1.3s -    2.5s] |     0 (  0.0%) | 
  [   2.5s -    3.8s] |     0 (  0.0%) | 
  [   3.8s -    5.1s] |     0 (  0.0%) | 
  [   5.1s -    6.3s] |     0 (  0.0%) | 
  [   6.3s -    7.6s] |     0 (  0.0%) | 
  [   7.6s -    8.9s] |     0 (  0.0%) | 
  [   8.9s -   10.1s] |     0 (  0.0%) | 
  [  10.1s -   11.4s] |     0 (  0.0%) | 
  [  11.4s -   12.7s] |     0 (  0.0%) | 
  [  12.7s -   13.9s] |     0 (  0.0%) | 
  [  13.9s -   15.2s] |     2 ( 25.0%) | ███████████
```

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 15s$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`google.com/tpu`** *(bottleneck)* | 32 | `0.12` `google.com/tpu`-h | `13.5s` | **88.82%** | **0.06%** |
| `cpu` | 128 cores | `0.48` core-h | `13.5s` | 88.82% | 0.06% |
| `memory` | 512 GiB | `1.92` GiB-h | `13.5s` | 88.82% | 0.06% |

#### Part 3 — Recommended `testrunner.py` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)

| Target Wall-Clock Window ($T_{\text{target}}$) | Bottleneck Resource ($r^*$) | Recommended `--speedup` ($N_{100\%}$) | Recommended `--duration` | Compressed Arrival Span ($T_{\text{test}} / N_{100\%}$) | Execution & Drain Behavior |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`5m` (`300s`)** | `google.com/tpu` | **`--speedup 0.045`** | **`--duration 5m`** | `337.8s` | Offered work equals `100.0%` of `5m` (`300s`), while compressed arrivals span `337.8s` (since arrival-window saturation < `100%`); use `--duration 5m` for a hard `5m` wall-clock window or `--duration 649s` to admit all late arrivals. |
| **`10m` (`600s`)** | `google.com/tpu` | **`--speedup 0.022`** | **`--duration 10m`** | `675.6s` | Offered work equals `100.0%` of `10m` (`600s`), while compressed arrivals span `675.6s` (since arrival-window saturation < `100%`); use `--duration 10m` for a hard `10m` wall-clock window or `--duration 1298s` to admit all late arrivals. |

```bash
# Run at 100% offered google.com/tpu saturation in a 5-minute (300s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation --speedup 0.045 --duration 5m

# Run at 100% offered google.com/tpu saturation in a 10-minute (600s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation --speedup 0.022 --duration 10m
```

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-Hours | `google.com/tpu` Saturation | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: |
| `prio-hw-std` | `500` | 8 | 100.0% | 8 | `1 / 1 / 1 / 1` | `14s / 14s / 14s / 14s` | 0.1 | **88.82%** | 88.82% | 88.82% |
| **ALL (Total)** | — | **8** | 100.0% | 8 | `1 / 1 / 1 / 1` | `14s / 14s / 14s / 14s` | 0.1 | **88.82%** | **88.82%** | **88.82%** |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-h | Cluster `google.com/tpu` Saturation | Target CQ Nominal Quota Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `ns-hw-gtlt/lq-hw-gtlt` | `cq-hw-gtlt` | **8** | 100.0% | 8 | `14s / 14s / 14s / 14s` | 0.1 | **88.82%** | **88.82%** | `prio-hw-std`:8 |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>ns-hw-gtlt/lq-hw-gtlt</code> → ClusterQueue <code>cq-hw-gtlt</code></b> (8 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `prio-hw-std` | `500` | **8** | 100.0% | 8 | `14s / 14s / 14s / 14s` | 88.82% | 88.82% |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=8 | min=12s, p50=14s (0.2m), avg=13.5s (0.2m), p90=14s (0.2m), p99=14s (0.2m), max=14s ===
  < 1m   (0-60s)       |     8 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```

#### Per-Priority Duration Histograms

```text
=== Priority: prio-hw-std (value=500) | count=8 | min=12s, p50=14s (0.2m), avg=13.5s (0.2m), p90=14s (0.2m), p99=14s (0.2m), max=14s ===
  < 1m   (0-60s)       |     8 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```
