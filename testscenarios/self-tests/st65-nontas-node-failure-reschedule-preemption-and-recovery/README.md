# Test Scenario Summary: `st65-nontas-node-failure-reschedule-preemption-and-recovery`

> **Auto-generated scenario analysis** from [`testscenarios/self-tests/st65-nontas-node-failure-reschedule-preemption-and-recovery/infra.json`](./infra.json), [`testscenarios/self-tests/st65-nontas-node-failure-reschedule-preemption-and-recovery/workflows.json`](./workflows.json), and [`testscenarios/self-tests/st65-nontas-node-failure-reschedule-preemption-and-recovery/execution-time.json`](./execution-time.json) via [`deploy/scripts/generate_scenario_readme.py`](../../../deploy/scripts/generate_scenario_readme.py).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Not reliable in a ~1 min chamber.** The documented command runs for about `35s`. In live validation the result(s) below were outside or at the edge of the documented band at that length and inside it when the chamber ran for about `13 min`:
>
> | Report section | Documented | Documented length | Longer chamber |
> | :--- | :--- | :--- | :--- |
> | `Section 5.4` | `~52%–56% (54.5% theoretical: 560 / 1,027 TPU-s; 10 completed)` | `48.7%` | `54.4%` |
>
> Cause: the Kubernetes `Job` controller waits a fixed `10s` before it replaces a failed pod (`20s` after a second failure), and that delay is not compressed by `--speedup`.
>
> Wait times in the table are scenario seconds. The report of a slowed-down run prints wall-clock seconds, which are `1 / --speedup` times larger, so divide them by that factor before comparing.
>
> When you check these sections, run the longer command in its own isolated chamber instead:
> `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st65-nontas-node-failure-reschedule-preemption-and-recovery --speedup 0.04 --namespace kueue-optimizer-chamber-st65 --port 16465`
>
> Eviction counts (`Section 5.3`) and workload completion counts did not depend on the chamber length in validation.
<!-- chamber-length-warning:end -->

## 1. Scenario Overview

| Dimension | Summary |
| :--- | :--- |
| **Scenario Directory** | `testscenarios/self-tests/st65-nontas-node-failure-reschedule-preemption-and-recovery` |
| **Raw Event Counts** | `infra.json`: **16** events · `workflows.json`: **10** events · `execution-time.json`: **24** events |
| **Cluster Capacity** | **8 nodes** · `128 cores` · `512 GiB` · `32` `google.com/tpu` (1 distinct node group) |
| **Topology Configuration** | **0** `Topology` CRD(s) (none) |
| **Initial In-Flight Pods at $t_0$** | **0** pods across **0** / 8 nodes (initial `google.com/tpu` utilization: **0.00%**) |
| **Kueue Objects** | **1** `ResourceFlavor`(s) · **0** `Cohort`(s) · **1** `ClusterQueue`(s) · **1** `LocalQueue`(s) · **2** `WorkloadPriorityClass`(es) |
| **Test Arrival Window ($T_{\text{test}}$)** | **9.0s** (`2026-06-01T00:00:00Z` $\rightarrow$ `2026-06-01T00:00:09Z`) |
| **Unadmitted Workloads** | **10** `NotAdmitted` arrivals (10 total pods; gang size min=1, p50=1, p90=1, max=1) + **0** pre-admitted at $t_0$ |
| **Execution Duration Quantiles** | `min=11s`, `P50=16s`, `AVG=14s`, `P90=16s`, `P99=16s`, `max=16s` |
| **1. Saturation (Arrival Window $T_{\text{test}}$)** | `google.com/tpu`: **194.44%** · `cpu`: **97.22%** · `memory`: **97.22%** *(over $T_{\text{test}} = 9.0s$)* |
| **2. Saturation (Reference `6h` / `21,600s` Window)** | `google.com/tpu`: **0.08%** · `cpu`: **0.04%** · `memory`: **0.04%** *(over $T_{6\text{h}} = 21{,}600\text{s}$)* |
| **3. Recommended `100%` Saturation Settings (`5m` & `10m`)** | **5m (`300s`)**: `--speedup 0.058 --duration 5m` · **10m (`600s`)**: `--speedup 0.029 --duration 10m` *(bottleneck: `google.com/tpu`, $T_{100\%} = 17.5s$)* |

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
| `p-high` | **`1000`** | `kueue.x-k8s.io/v1beta2` | — |
| `p-low` | **`100`** | `kueue.x-k8s.io/v1beta2` | — |

### 5.3 Cohorts & ClusterQueues — Quotas, Preemption & Fair Sharing

#### ClusterQueue Quotas, Preemption & Fair-Sharing Configuration

| ClusterQueue | Cohort | Queueing Strategy | FS Weight | Flavors | Nominal `cpu` | Nominal `memory` | Nominal `google.com/tpu` | Borrowing / Lending Limits | Preemption Policy (`withinCQ` / `reclaim` / `borrow`) |
| :--- | :--- | :--- | :---: | :--- | ---: | ---: | ---: | :--- | :--- |
| `cq-nontas-nf` | `*(standalone)*` | `BestEffortFIFO` | `1` | `st-tpu-flavor` | **128 cores** | **512 GiB** | **32** | unbounded (default) | `LowerPriority` / `Never` / `Never` |
| **Total Nominal Quota (CQs + Cohort)** | — | — | — | — | **128 cores** (100.0% of cluster) | **512 GiB** (100.0% of cluster) | **32** (100.0% of cluster) | — | — |

### 5.4 Namespaces & LocalQueues (`Namespace` & `LocalQueue`)

- **Namespaces (`1`)**: `st-workloads`

| Namespace | LocalQueue Name | Target `ClusterQueue` (`spec.clusterQueue`) | Target CQ Exists? | Target Cohort | Unadmitted Workloads Submitted |
| :--- | :--- | :--- | :---: | :--- | ---: |
| `st-workloads` | `lq-nontas-nf` | `cq-nontas-nf` | Yes | `*(standalone)*` | **10** |

---

## 6. Scenario Timeline & Arrival Dynamics

| Timeline Metric | Value |
| :--- | :--- |
| **Infrastructure Bootstrap Timestamp ($t_0$)** | `2026-06-01T00:00:00Z` |
| **First Unadmitted Workload Arrival ($t_{\text{first}}$)** | `2026-06-01T00:00:00Z` (offset `+0.00s` from $t_0$) |
| **Last Unadmitted Workload Arrival ($t_{\text{last}}$)** | `2026-06-01T00:00:09Z` (offset `+9.00s` from $t_0$) |
| **Active Test Arrival Duration ($T_{\text{test}} = t_{\text{last}} - t_{\text{first}}$)** | **9.0s** |
| **Unadmitted Workload Submission Count** | **10** workloads (plus **0** pre-admitted at $t_0$) |
| **Mean Arrival Rate ($\lambda$)** | **66.67 workloads/min** (**4000.0 workloads/hour**) |
| **Inter-Arrival Time ($\Delta t_i$) Distribution** | `min=0.00s`, `P50=0.00s`, `AVG=1.00s`, `P90=1.80s`, `P99=8.28s`, `max=9.00s` |

```text
=== Unadmitted Workload Arrival Distribution Across 12 Equal Time Windows (total=10, span=9.0s) ===
  [   0.0s -    0.8s] |     6 ( 60.0%) | ████████████████████████████████
  [   0.8s -    1.5s] |     0 (  0.0%) | 
  [   1.5s -    2.2s] |     0 (  0.0%) | 
  [   2.2s -    3.0s] |     0 (  0.0%) | 
  [   3.0s -    3.8s] |     0 (  0.0%) | 
  [   3.8s -    4.5s] |     0 (  0.0%) | 
  [   4.5s -    5.2s] |     0 (  0.0%) | 
  [   5.2s -    6.0s] |     0 (  0.0%) | 
  [   6.0s -    6.8s] |     0 (  0.0%) | 
  [   6.8s -    7.5s] |     0 (  0.0%) | 
  [   7.5s -    8.2s] |     0 (  0.0%) | 
  [   8.2s -    9.0s] |     4 ( 40.0%) | █████████████████████
```

---

## 7. Workload Priorities, Cluster Saturation, Per-LocalQueue Dissection & Duration Histograms

### 7.0 Three-Part Offered Cluster Saturation & Recommended `5m` / `10m` Replay Settings

For any resource $r \in \{\text{accelerators}, \text{cpu}, \text{memory}\}$ with physical cluster capacity $C_{\text{cluster}}(r)$ and total offered resource-seconds $W(r) = \sum_{w} \left(\text{size}_w(r) \times \text{duration}_w\right)$, let $T_{100\%}(r) = W(r) / C_{\text{cluster}}(r)$ denote the ideal `1.0x` full-cluster service time required at continuous `100%` utilization:

$$\text{Sat}_{\text{window}}(r) = \frac{W(r)}{T_{\text{window}} \times C_{\text{cluster}}(r)} \times 100\% = \frac{T_{100\%}(r)}{T_{\text{window}}} \times 100\%, \qquad N_{100\%}(T_{\text{target}}) = \frac{T_{100\%}(r^*)}{T_{\text{target}}}$$

#### Parts 1 & 2 — Offered Saturation: Active Arrival Window ($T_{\text{test}}$) vs. Default `6h` (`21,600s`) Duration

| Resource ($r$) | Physical Cluster Capacity $C_{\text{cluster}}(r)$ | Total Offered Work ($1.0\text{x}$) | Ideal `100%`-Util Service Time $T_{100\%}(r)$ | (1) Saturation over Arrival Window ($T_{\text{test}} = 9.0s$) | (2) Saturation over Default `6h` ($21{,}600\text{s}$) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **`google.com/tpu`** *(bottleneck)* | 32 | `0.16` `google.com/tpu`-h | `17.5s` | **194.44%** | **0.08%** |
| `cpu` | 128 cores | `0.31` core-h | `8.8s` | 97.22% | 0.04% |
| `memory` | 512 GiB | `1.24` GiB-h | `8.8s` | 97.22% | 0.04% |

#### Part 3 — Recommended `testrunner.py` Settings for `100%` Saturation in `5m` (`300s`) & `10m` (`600s`)

| Target Wall-Clock Window ($T_{\text{target}}$) | Bottleneck Resource ($r^*$) | Recommended `--speedup` ($N_{100\%}$) | Recommended `--duration` | Compressed Arrival Span ($T_{\text{test}} / N_{100\%}$) | Execution & Drain Behavior |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`5m` (`300s`)** | `google.com/tpu` | **`--speedup 0.058`** | **`--duration 5m`** | `154.3s` | All arrivals submit within `154.3s` (≤ `300s`); `--duration 5m` captures `100%` of arrivals and `100.0%` full-cluster work in `5m`. |
| **`10m` (`600s`)** | `google.com/tpu` | **`--speedup 0.029`** | **`--duration 10m`** | `308.6s` | All arrivals submit within `308.6s` (≤ `600s`); `--duration 10m` captures `100%` of arrivals and `100.0%` full-cluster work in `10m`. |

```bash
# Run at 100% offered google.com/tpu saturation in a 5-minute (300s) wall-clock window:
python3 deploy/scripts/testrunner.py --scenario testscenarios/self-tests/st65-nontas-node-failure-reschedule-preemption-and-recovery --speedup 0.058 --duration 5m

# Run at 100% offered google.com/tpu saturation in a 10-minute (600s) wall-clock window:
python3 deploy/scripts/testrunner.py --scenario testscenarios/self-tests/st65-nontas-node-failure-reschedule-preemption-and-recovery --speedup 0.029 --duration 10m
```

### 7.1 Workload Breakdown & Cluster Saturation by Priority Class

| Priority Class | Priority Value | Workloads | Share | Total Pods | Gang Size (`min / P50 / P90 / max`) | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-Hours | `google.com/tpu` Saturation | `cpu` Saturation | `memory` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: | ---: |
| `p-high` | `1000` | 4 | 40.0% | 4 | `1 / 1 / 1 / 1` | `11s / 11s / 11s / 11s` | 0.0 | **61.11%** | 30.56% | 30.56% |
| `p-low` | `100` | 6 | 60.0% | 6 | `1 / 1 / 1 / 1` | `16s / 16s / 16s / 16s` | 0.1 | **133.33%** | 66.67% | 66.67% |
| **ALL (Total)** | — | **10** | 100.0% | 10 | `1 / 1 / 1 / 1` | `16s / 14s / 16s / 16s` | 0.2 | **194.44%** | **97.22%** | **97.22%** |

### 7.2 Workload Dissection per `LocalQueue` (and Target `ClusterQueue`)

| LocalQueue (`ns/name`) | Target `ClusterQueue` | Workloads | Share | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Offered `google.com/tpu`-h | Cluster `google.com/tpu` Saturation | Target CQ Nominal Quota Saturation | Priority Breakdown (Count) |
| :--- | :--- | ---: | ---: | ---: | :---: | ---: | ---: | ---: | :--- |
| `st-workloads/lq-nontas-nf` | `cq-nontas-nf` | **10** | 100.0% | 10 | `16s / 14s / 16s / 16s` | 0.2 | **194.44%** | **194.44%** | `p-high`:4, `p-low`:6 |

#### Detailed Per-`LocalQueue` × Priority Dissection

<details>
<summary><b>LocalQueue <code>st-workloads/lq-nontas-nf</code> → ClusterQueue <code>cq-nontas-nf</code></b> (10 workloads)</summary>

| Priority Class | Priority Value | Workloads | Share of LQ | Total Pods | Duration (`P50 / AVG / P90 / P99`) | Cluster `google.com/tpu` Saturation | Cluster `cpu` Saturation |
| :--- | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| `p-high` | `1000` | **4** | 40.0% | 4 | `11s / 11s / 11s / 11s` | 61.11% | 30.56% |
| `p-low` | `100` | **6** | 60.0% | 6 | `16s / 16s / 16s / 16s` | 133.33% | 66.67% |

</details>

### 7.3 Workload Execution Duration Histograms (Aggregated & Per Priority)

#### Aggregated Duration Histogram (All Unadmitted Workloads)

```text
=== ALL PRIORITIES (Aggregated) | count=10 | min=11s, p50=16s (0.3m), avg=14.0s (0.2m), p90=16s (0.3m), p99=16s (0.3m), max=16s ===
  < 1m   (0-60s)       |    10 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```

#### Per-Priority Duration Histograms

```text
=== Priority: p-high (value=1000) | count=4 | min=11s, p50=11s (0.2m), avg=11.0s (0.2m), p90=11s (0.2m), p99=11s (0.2m), max=11s ===
  < 1m   (0-60s)       |     4 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 

=== Priority: p-low (value=100) | count=6 | min=16s, p50=16s (0.3m), avg=16.0s (0.3m), p90=16s (0.3m), p99=16s (0.3m), max=16s ===
  < 1m   (0-60s)       |     6 (100.0%) | ████████████████████████████████
  1-5m   (60-300s)     |     0 (  0.0%) | 
  5-10m  (300-600s)    |     0 (  0.0%) | 
  10-15m (600-900s)    |     0 (  0.0%) | 
  15-20m (900-1200s)   |     0 (  0.0%) | 
  20-30m (1200-1800s)  |     0 (  0.0%) | 
```
