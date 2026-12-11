# Test Scenario Summary: `st99-label-allowlist-hnc-and-selector-key-hashing`

> **Auto-generated scenario analysis** from [`testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing/infra.json`](./infra.json), [`testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing/workflows.json`](./workflows.json), and [`testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing/execution-time.json`](./execution-time.json) via [`deploy/scripts/generate_scenario_readme.py`](../../../deploy/scripts/generate_scenario_readme.py).

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing` |
| **Raw Event Counts** | `infra.json`: **17** events · `workflows.json`: **6** events · `execution-time.json`: **12** events |
| **Cluster Capacity** | **8 nodes** · `128 cores` · `512 GiB` · `32` `google.com/tpu` (2 distinct node groups) |
| **Topology Configuration** | **0** `Topology` CRD(s) (none) |
| **Initial In-Flight Pods at $t_0$** | **0** pods across **0** / 8 nodes (initial `google.com/tpu` utilization: **0.00%**) |
| **Kueue Objects** | **1** `ResourceFlavor`(s) · **0** `Cohort`(s) · **2** `ClusterQueue`(s) · **2** `LocalQueue`(s) · **1** `WorkloadPriorityClass`(es) |
| **Kueue Controller `Configuration`** | `fairSharing`: **disabled globally** (`Classical Preemption`) · `admissionFairSharing`: disabled |
| **Test Arrival Window ($T_{\text{test}}$)** | **1.1s** (`2026-09-01T00:00:00Z` $\rightarrow$ `2026-09-01T00:00:01.100Z`) |
| **Unadmitted Workloads** | **6** `NotAdmitted` arrivals (12 total pods; gang size min=2, p50=2, p90=2, max=2) + **0** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=12s`, `P50=14s`, `AVG=13s`, `P90=14s`, `P99=14s`, `max=14s` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | `google.com/tpu`: **1818.18%** · `cpu`: **1818.18%** · `memory`: **1818.18%** *(over $T_{\text{test}} = 1.1s$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | `google.com/tpu`: **0.09%** · `cpu`: **0.09%** · `memory`: **0.09%** *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. Recommended `100%` Saturation Settings (`5m` & `10m`)** | **5m (`300s`)**: `--speedup 0.067 --duration 5m` · **10m (`600s`)**: `--speedup 0.033 --duration 10m` *(bottleneck: `google.com/tpu`, $T_{100\%} = 20.0s$)* |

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
| **Group 1: 4x google.com/tpu (16 CPU, 64Gi RAM)** | **4** | 50.0% | `kwok-node-0` | `16` | `64Gi` | `110` | 4 | `corp.internal/pool-class=tpu-alpha`, `corp.internal/spread-ring=ring-0`, `custom.k8s.io/cluster-tier=tier-gold`, `kubernetes.io/role=agent`, `kueue-optimizer.gke.io/node-role=agent` |
| **Group 2: 4x google.com/tpu (16 CPU, 64Gi RAM)** | **4** | 50.0% | `kwok-node-4` | `16` | `64Gi` | `110` | 4 | `corp.internal/pool-class=tpu-alpha`, `corp.internal/spread-ring=ring-1`, `custom.k8s.io/cluster-tier=tier-gold`, `kubernetes.io/role=agent`, `kueue-optimizer.gke.io/node-role=agent` |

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
    topology.kubernetes.io/zone: secret-zone-west
    custom.k8s.io/cluster-tier: tier-gold
    corp.internal/pool-class: tpu-alpha
    corp.internal/spread-ring: ring-0
  annotations:
    kwok.x-k8s.io/node: fake
    node.alpha.kubernetes.io/ttl: "0"
    kueue-optimizer.gke.io/node-cpu: "16"
    kueue-optimizer.gke.io/node-memory: 64Gi
    kueue-optimizer.gke.io/node-pods: "110"
    kueue-optimizer.gke.io/node-accel-resource: google.com/tpu
    kueue-optimizer.gke.io/node-accel-count: "4"
spec:
  taints:
  - key: corp.internal/dedicated-pool
    value: alpha-reserved
    effect: NoSchedule
  - key: corp.internal/rf-injected-taint
    value: injected-val
    effect: NoSchedule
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
    topology.kubernetes.io/zone: secret-zone-west
    custom.k8s.io/cluster-tier: tier-gold
    corp.internal/pool-class: tpu-alpha
    corp.internal/spread-ring: ring-1
  annotations:
    kwok.x-k8s.io/node: fake
    node.alpha.kubernetes.io/ttl: "0"
    kueue-optimizer.gke.io/node-cpu: "16"
    kueue-optimizer.gke.io/node-memory: 64Gi
    kueue-optimizer.gke.io/node-pods: "110"
    kueue-optimizer.gke.io/node-accel-resource: google.com/tpu
    kueue-optimizer.gke.io/node-accel-count: "4"
spec:
  taints:
  - key: corp.internal/dedicated-pool
    value: alpha-reserved
    effect: NoSchedule
  - key: corp.internal/rf-injected-taint
    value: injected-val
    effect: NoSchedule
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
| `rf-hnc-tpu` | `*(none)*` | `corp.internal/pool-class=tpu-alpha`, `custom.k8s.io/cluster-tier=tier-gold`, `topology.kubernetes.io/zone=secret-zone-west` | 1 taint(s), 1 toleration(s) |

### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)

| Priority Class Name | Priority `value` | API Version | Description |
| :--- | ---: | :--- | :--- |
| `prio-hnc-std` | **`500`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-hnc-alpha` | `*(standalone)*` | `StrictFIFO` | `1` | `rf-hnc-tpu` | **64 cores** | **256 GiB** | **16** | unbounded (default) | `Never` / `Never` / `Never` |
| `cq-hnc-beta` | `*(standalone)*` | `StrictFIFO` | `1` | `rf-hnc-tpu` | **64 cores** | **256 GiB** | **16** | unbounded (default) | `Never` / `Never` / `Never` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **128 cores** (100.0% of cluster) | **512 GiB** (100.0% of cluster) | **32** (100.0% of cluster) | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`2`)**: `org-alpha-hnc`, `org-beta-hnc`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `org-alpha-hnc` | `lq-hnc-alpha` | `cq-hnc-alpha` | Yes | `*(standalone)*` | **4** |
| `org-beta-hnc` | `lq-hnc-beta` | `cq-hnc-beta` | Yes | `*(standalone)*` | **2** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-09-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-09-01T00:00:00Z` (offset `+0.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-09-01T00:00:01.100Z` (offset `+1.10s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **1.1s** |
| **Unadmitted Workload Submission Count** | **6** workloads (plus **0** pre-admitted at $t_0$) |
| **Mean Arrival Rate ($\lambda$)** | **327.27 workloads/min** (**19636.4 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=0.00s`, `P50=0.10s`, `AVG=0.22s`, `P90=0.46s`, `P99=0.50s`, `max=0.50s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=6, span=1.1s) ===
  [   0.0s -    0.1s] |     2 ( 33.3%) | ████████████████████████████████
  [   0.1s -    0.2s] |     0 (  0.0%) | 
  [   0.2s -    0.3s] |     0 (  0.0%) | 
  [   0.3s -    0.4s] |     0 (  0.0%) | 
  [   0.4s -    0.5s] |     0 (  0.0%) | 
  [   0.5s -    0.5s] |     1 ( 16.7%) | ████████████████
  [   0.5s -    0.6s] |     1 ( 16.7%) | ████████████████
  [   0.6s -    0.7s] |     0 (  0.0%) | 
  [   0.7s -    0.8s] |     0 (  0.0%) | 
  [   0.8s -    0.9s] |     0 (  0.0%) | 
  [   0.9s -    1.0s] |     1 ( 16.7%) | ████████████████
  [   1.0s -    1.1s] |     1 ( 16.7%) | ████████████████
```

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 1.1s$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`google.com/tpu`** *(bottleneck)* | 32 | `0.18` `google.com/tpu`-h | `20.0s` | **1818.18%** | **0.09%** |
| `cpu` | 128 cores | `0.71` core-h | `20.0s` | 1818.18% | 0.09% |
| `memory` | 512 GiB | `2.84` GiB-h | `20.0s` | 1818.18% | 0.09% |

#### Part 3 — Recommended `testrunner.py` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)

| Target Wall-Clock Window ($T_{\text{target}}$) | Bottleneck Resource ($r^*$) | Recommended `--speedup` ($N_{100\%}$) | Recommended `--duration` | Compressed Arrival Span ($T_{\text{test}} / N_{100\%}$) | Execution & Drain Behavior |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`5m` (`300s`)** | `google.com/tpu` | **`--speedup 0.067`** | **`--duration 5m`** | `16.5s` | All arrivals submit within `16.5s` (≤ `300s`); `--duration 5m` captures `100%` of arrivals and `100.0%` full-cluster work in `5m`. |
| **`10m` (`600s`)** | `google.com/tpu` | **`--speedup 0.033`** | **`--duration 10m`** | `33.0s` | All arrivals submit within `33.0s` (≤ `600s`); `--duration 10m` captures `100%` of arrivals and `100.0%` full-cluster work in `10m`. |

```bash
# Run at 100% offered google.com/tpu saturation in a 5-minute (300s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing --speedup 0.067 --duration 5m

# Run at 100% offered google.com/tpu saturation in a 10-minute (600s) wall-clock window:
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing --speedup 0.033 --duration 10m
```

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-Hours | `google.com/tpu` Saturation | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: |
| `prio-hnc-std` | `500` | 6 | 100.0% | 12 | `2 / 2 / 2 / 2` | `14s / 13s / 14s / 14s` | 0.2 | **1818.18%** | 1818.18% | 1818.18% |
| **ALL (Total)** | — | **6** | 100.0% | 12 | `2 / 2 / 2 / 2` | `14s / 13s / 14s / 14s` | 0.2 | **1818.18%** | **1818.18%** | **1818.18%** |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-h | Cluster `google.com/tpu` Saturation | Target CQ Nominal Quota Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `org-alpha-hnc/lq-hnc-alpha` | `cq-hnc-alpha` | **4** | 66.7% | 8 | `13s / 13s / 14s / 14s` | 0.1 | **1181.82%** | **2363.64%** | `prio-hnc-std`:4 |
| `org-beta-hnc/lq-hnc-beta` | `cq-hnc-beta` | **2** | 33.3% | 4 | `14s / 14s / 14s / 14s` | 0.1 | **636.36%** | **1272.73%** | `prio-hnc-std`:2 |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>org-alpha-hnc/lq-hnc-alpha</code> → ClusterQueue <code>cq-hnc-alpha</code></b> (4 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `prio-hnc-std` | `500` | **4** | 100.0% | 8 | `13s / 13s / 14s / 14s` | 1181.82% | 1181.82% |

</details>

<details>
<summary><b>LocalQueue <code>org-beta-hnc/lq-hnc-beta</code> → ClusterQueue <code>cq-hnc-beta</code></b> (2 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `prio-hnc-std` | `500` | **2** | 100.0% | 4 | `14s / 14s / 14s / 14s` | 636.36% | 636.36% |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=6 | min=12s, p50=14s (0.2m), avg=13.3s (0.2m), p90=14s (0.2m), p99=14s (0.2m), max=14s ===
  < 1m   (0-60s)       |     6 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```

#### Per-Priority Duration Histograms

```text
=== Priority: prio-hnc-std (value=500) | count=6 | min=12s, p50=14s (0.2m), avg=13.3s (0.2m), p90=14s (0.2m), p99=14s (0.2m), max=14s ===
  < 1m   (0-60s)       |     6 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```
