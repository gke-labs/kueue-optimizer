# Test Scenario Summary: `st25-borrow-within-cohort-priority-threshold`

> **Auto-generated scenario analysis** from [`testscenarios/self-tests/st25-borrow-within-cohort-priority-threshold/infra.json`](./infra.json), [`testscenarios/self-tests/st25-borrow-within-cohort-priority-threshold/workflows.json`](./workflows.json), and [`testscenarios/self-tests/st25-borrow-within-cohort-priority-threshold/execution-time.json`](./execution-time.json) via [`deploy/scripts/generate_scenario_readme.py`](../../../deploy/scripts/generate_scenario_readme.py).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Not reliable in a ~1 min chamber.** The documented command runs for about `60s`. In live validation the result(s) below fell outside or at the edge of the documented band at that length and landed inside (or within timing jitter of) the documented band when the chamber ran for about `115s`:
>
> | Report section | Documented | Documented length | Longer chamber |
> | :--- | :--- | :--- | :--- |
> | `Section 5.2` | `p-vip < 3.0s vs p-high ~16s` | `AVG p-vip 1.4s, p-high 19.3s` | `AVG p-vip 0.7s, p-high 17.7s` |
>
> Cause: each admission wave costs about `2s` of fixed control-plane latency (pod completion -> `Job` -> `JobSet` -> Kueue quota release -> next admission -> pod start), which is a larger share of a short run.
>
> Wait times in the table are scenario seconds. The report of a slowed-down run prints wall-clock seconds, which are `1 / --speedup` times larger, so divide them by that factor before comparing.
>
> When you check these sections, run the longer command in its own isolated chamber instead:
> `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st25-borrow-within-cohort-priority-threshold --no-fair-sharing --speedup 0.5 --namespace kueue-optimizer-chamber-st25 --port 16425`
>
> Eviction counts (`Section 5.3`) and workload completion counts did not depend on the chamber length in validation.
<!-- chamber-length-warning:end -->

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/self-tests/st25-borrow-within-cohort-priority-threshold` |
| **Raw Event Counts** | `infra.json`: **19** events · `workflows.json`: **14** events · `execution-time.json`: **28** events |
| **Cluster Capacity** | **8 nodes** · `128 cores` · `512 GiB` · `32` `google.com/tpu` (1 distinct node group) |
| **Topology Configuration** | **0** `Topology` CRD(s) (none) |
| **Initial In-Flight Pods at $t_0$** | **0** pods across **0** / 8 nodes (initial `google.com/tpu` utilization: **0.00%**) |
| **Kueue Objects** | **1** `ResourceFlavor`(s) · **1** `Cohort`(s) · **2** `ClusterQueue`(s) · **2** `LocalQueue`(s) · **4** `WorkloadPriorityClass`(es) |
| **Test Arrival Window ($T_{\text{test}}$)** | **10.0s** (`2026-06-01T00:00:00Z` $\rightarrow$ `2026-06-01T00:00:10Z`) |
| **Unadmitted Workloads** | **14** `NotAdmitted` arrivals (14 total pods; gang size min=1, p50=1, p90=1, max=1) + **0** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=18s`, `P50=28s`, `AVG=24s`, `P90=28s`, `P99=28s`, `max=28s` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | `google.com/tpu`: **415.00%** · `cpu`: **103.75%** · `memory`: **103.75%** *(over $T_{\text{test}} = 10s$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | `google.com/tpu`: **0.19%** · `cpu`: **0.05%** · `memory`: **0.05%** *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. Recommended `100%` Saturation Settings (`5m` & `10m`)** | **5m (`300s`)**: `--speedup 0.138 --duration 5m` · **10m (`600s`)**: `--speedup 0.069 --duration 10m` *(bottleneck: `google.com/tpu`, $T_{100\%} = 41.5s$)* |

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
| **Group 1: accel=`tpu-v7x-st`** | **8** | 100.0% | `st-node-00` | `16` | `64Gi` | `110` | 4 | `cloud.google.com/gke-tpu-accelerator=tpu-v7x-st`, `kubernetes.io/role=agent`, `kueue-optimizer.gke.io/node-role=agent`, `type=kwok` |

### 2.3 Sample Node Manifest (YAML) from Each Distinct Group

#### Group 1: accel=`tpu-v7x-st` — Sample Node `st-node-00` (8 nodes in group)

```yaml
apiVersion: v1
kind: Node
metadata:
  name: st-node-00
  uid: 16751fe1-f5c4-cfa8-517e-0eb6a9ba0d70
  labels:
    type: kwok
    kubernetes.io/arch: amd64
    kubernetes.io/os: linux
    kubernetes.io/role: agent
    node-role.kubernetes.io/agent: ""
    kueue-optimizer.gke.io/node-role: agent
    kubernetes.io/hostname: st-node-00
    cloud.google.com/gke-tpu-accelerator: tpu-v7x-st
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

- **Initial Running Pods in `infra.json`**: **`0`** (the cluster starts completely empty at $t_0 = 2026-06-01T00:00:00Z$).
- **Initial Cluster Utilization**: **`0.00%`** across all resources (`cpu`, `memory`, `pods`, accelerators).

---

## 5. Kueue Setup: ResourceFlavors, Cohorts, ClusterQueues, Namespaces & LocalQueues

### 5.1 ResourceFlavors (`ResourceFlavor`) & Topology Binding

| ResourceFlavor Name | Bound `topologyName` | Node Selector Labels (`spec.nodeLabels`) | Node Taints / Tolerations |
| :--- | :--- | :--- | :--- |
| `st-tpu-flavor` | `*(none)*` | `cloud.google.com/gke-tpu-accelerator=tpu-v7x-st`, `type=kwok` | none |

### 5.2 Workload Priority Classes (`WorkloadPriorityClass`)

| Priority Class Name | Priority `value` | API Version | Description |
| :--- | ---: | :--- | :--- |
| `p-vip` | **`900`** | `kueue.x-k8s.io/v1beta2` | — |
| `p-high` | **`800`** | `kueue.x-k8s.io/v1beta2` | — |
| `p-mid` | **`600`** | `kueue.x-k8s.io/v1beta2` | — |
| `p-low` | **`100`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### Cohort Configuration

| Cohort Name | Explicit CRD in `infra.json` | Parent Cohort | Fair-Sharing Weight | Member ClusterQueues | Direct Cohort Remainder Quota |
| :--- | :---: | :--- | :---: | :---: | :--- |
| `cohort-thresh` | Yes | `*(root)*` | `1 (default)` | **2** (`cq-main`, `cq-peer`) | `cpu`: 64 cores, `memory`: 256 GiB, `google.com/tpu`: 16 |

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-main` | `cohort-thresh` | `BestEffortFIFO` | `1` | `st-tpu-flavor` | **32 cores** | **128 GiB** | **8** | unbounded (default) | `LowerPriority` / `LowerPriority` / `LowerPriority` |
| `cq-peer` | `cohort-thresh` | `BestEffortFIFO` | `1` | `st-tpu-flavor` | **32 cores** | **128 GiB** | **8** | unbounded (default) | `LowerPriority` / `LowerPriority` / `LowerPriority` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **128 cores** (100.0% of cluster) | **512 GiB** (100.0% of cluster) | **32** (100.0% of cluster) | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`1`)**: `st-workloads`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `st-workloads` | `lq-main` | `cq-main` | Yes | `cohort-thresh` | **6** |
| `st-workloads` | `lq-peer` | `cq-peer` | Yes | `cohort-thresh` | **8** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-06-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-06-01T00:00:00Z` (offset `+0.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-06-01T00:00:10Z` (offset `+10.00s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **10.0s** |
| **Unadmitted Workload Submission Count** | **14** workloads (plus **0** pre-admitted at $t_0$) |
| **Mean Arrival Rate ($\lambda$)** | **84.00 workloads/min** (**5040.0 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=0.00s`, `P50=0.00s`, `AVG=0.77s`, `P90=1.60s`, `P99=7.28s`, `max=8.00s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=14, span=10.0s) ===
  [   0.0s -    0.8s] |     8 ( 57.1%) | ████████████████████████████████
  [   0.8s -    1.7s] |     0 (  0.0%) | 
  [   1.7s -    2.5s] |     0 (  0.0%) | 
  [   2.5s -    3.3s] |     0 (  0.0%) | 
  [   3.3s -    4.2s] |     0 (  0.0%) | 
  [   4.2s -    5.0s] |     0 (  0.0%) | 
  [   5.0s -    5.8s] |     0 (  0.0%) | 
  [   5.8s -    6.7s] |     0 (  0.0%) | 
  [   6.7s -    7.5s] |     0 (  0.0%) | 
  [   7.5s -    8.3s] |     4 ( 28.6%) | ████████████████
  [   8.3s -    9.2s] |     0 (  0.0%) | 
  [   9.2s -   10.0s] |     2 ( 14.3%) | ████████
```

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 10s$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`google.com/tpu`** *(bottleneck)* | 32 | `0.37` `google.com/tpu`-h | `41.5s` | **415.00%** | **0.19%** |
| `cpu` | 128 cores | `0.37` core-h | `10.4s` | 103.75% | 0.05% |
| `memory` | 512 GiB | `1.48` GiB-h | `10.4s` | 103.75% | 0.05% |

#### Part 3 — Recommended `testrunner.py` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)

| Target Wall-Clock Window ($T_{\text{target}}$) | Bottleneck Resource ($r^*$) | Recommended `--speedup` ($N_{100\%}$) | Recommended `--duration` | Compressed Arrival Span ($T_{\text{test}} / N_{100\%}$) | Execution & Drain Behavior |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`5m` (`300s`)** | `google.com/tpu` | **`--speedup 0.138`** | **`--duration 5m`** | `72.3s` | All arrivals submit within `72.3s` (≤ `300s`); `--duration 5m` captures `100%` of arrivals and `100.0%` full-cluster work in `5m`. |
| **`10m` (`600s`)** | `google.com/tpu` | **`--speedup 0.069`** | **`--duration 10m`** | `144.6s` | All arrivals submit within `144.6s` (≤ `600s`); `--duration 10m` captures `100%` of arrivals and `100.0%` full-cluster work in `10m`. |

```bash
# Run at 100% offered google.com/tpu saturation in a 5-minute (300s) wall-clock window:
python3 deploy/scripts/testrunner.py --scenario testscenarios/self-tests/st25-borrow-within-cohort-priority-threshold --speedup 0.138 --duration 5m

# Run at 100% offered google.com/tpu saturation in a 10-minute (600s) wall-clock window:
python3 deploy/scripts/testrunner.py --scenario testscenarios/self-tests/st25-borrow-within-cohort-priority-threshold --speedup 0.069 --duration 10m
```

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-Hours | `google.com/tpu` Saturation | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: |
| `p-vip` | `900` | 4 | 28.6% | 4 | `1 / 1 / 1 / 1` | `18s / 18s / 18s / 18s` | 0.1 | **90.00%** | 22.50% | 22.50% |
| `p-high` | `800` | 2 | 14.3% | 2 | `1 / 1 / 1 / 1` | `18s / 18s / 18s / 18s` | 0.0 | **45.00%** | 11.25% | 11.25% |
| `p-mid` | `600` | 4 | 28.6% | 4 | `1 / 1 / 1 / 1` | `28s / 28s / 28s / 28s` | 0.1 | **140.00%** | 35.00% | 35.00% |
| `p-low` | `100` | 4 | 28.6% | 4 | `1 / 1 / 1 / 1` | `28s / 28s / 28s / 28s` | 0.1 | **140.00%** | 35.00% | 35.00% |
| **ALL (Total)** | — | **14** | 100.0% | 14 | `1 / 1 / 1 / 1` | `28s / 24s / 28s / 28s` | 0.4 | **415.00%** | **103.75%** | **103.75%** |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-h | Cluster `google.com/tpu` Saturation | Target CQ Nominal Quota Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `st-workloads/lq-peer` | `cq-peer` | **8** | 57.1% | 8 | `28s / 28s / 28s / 28s` | 0.2 | **280.00%** | **1120.00%** | `p-mid`:4, `p-low`:4 |
| `st-workloads/lq-main` | `cq-main` | **6** | 42.9% | 6 | `18s / 18s / 18s / 18s` | 0.1 | **135.00%** | **540.00%** | `p-vip`:4, `p-high`:2 |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>st-workloads/lq-peer</code> → ClusterQueue <code>cq-peer</code></b> (8 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `p-mid` | `600` | **4** | 50.0% | 4 | `28s / 28s / 28s / 28s` | 140.00% | 35.00% |
| `p-low` | `100` | **4** | 50.0% | 4 | `28s / 28s / 28s / 28s` | 140.00% | 35.00% |

</details>

<details>
<summary><b>LocalQueue <code>st-workloads/lq-main</code> → ClusterQueue <code>cq-main</code></b> (6 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `p-vip` | `900` | **4** | 66.7% | 4 | `18s / 18s / 18s / 18s` | 90.00% | 22.50% |
| `p-high` | `800` | **2** | 33.3% | 2 | `18s / 18s / 18s / 18s` | 45.00% | 11.25% |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=14 | min=18s, p50=28s (0.5m), avg=23.7s (0.4m), p90=28s (0.5m), p99=28s (0.5m), max=28s ===
  < 1m   (0-60s)       |    14 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```

#### Per-Priority Duration Histograms

```text
=== Priority: p-vip (value=900) | count=4 | min=18s, p50=18s (0.3m), avg=18.0s (0.3m), p90=18s (0.3m), p99=18s (0.3m), max=18s ===
  < 1m   (0-60s)       |     4 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 

=== Priority: p-high (value=800) | count=2 | min=18s, p50=18s (0.3m), avg=18.0s (0.3m), p90=18s (0.3m), p99=18s (0.3m), max=18s ===
  < 1m   (0-60s)       |     2 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 

=== Priority: p-mid (value=600) | count=4 | min=28s, p50=28s (0.5m), avg=28.0s (0.5m), p90=28s (0.5m), p99=28s (0.5m), max=28s ===
  < 1m   (0-60s)       |     4 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 

=== Priority: p-low (value=100) | count=4 | min=28s, p50=28s (0.5m), avg=28.0s (0.5m), p90=28s (0.5m), p99=28s (0.5m), max=28s ===
  < 1m   (0-60s)       |     4 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```
