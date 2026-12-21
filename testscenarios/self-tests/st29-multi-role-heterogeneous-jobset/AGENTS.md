# `st29-multi-role-heterogeneous-jobset` — Multi-Role Heterogeneous `JobSet` (`1` CPU Coordinator + `4` TPU Workers per JobSet)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 6. Tricky Accounting & Edge Cases
- **Focus**: Accumulation across multiple `spec.podSets` (`coord` with `0` TPUs + `w` with `4×4=16` TPUs) inside a single Kueue `Workload`
- **Run** (chamber `kueue-optimizer-chamber-st29`, API port `16429`, Prom `19076`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st29-multi-role-heterogeneous-jobset --namespace kueue-optimizer-chamber-st29 --port 16429
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st34-t0-multi-role-heterogeneous-podgroup`](../st34-t0-multi-role-heterogeneous-podgroup/AGENTS.md) *(Scheduled Multi-Role `JobSet` (`st29`) vs. Pre-Admitted `t0` Multi-Role `PodGroup` (`st34`) Pair)* | `st29` submits 2 multi-role JobSets (`coord` + `w`) as `NotAdmitted` at `t=0s`, whereas `st34` bootstraps them as pre-admitted `t0` `PodGroup`s and queues a 3rd multi-role arrival behind them. | Both scenarios preserve exact multi-PodSet resource totals (`16` TPUs + `20` CPUs across `5` pods per JobSet) without `WorkloadWebhook` errors. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU, `128`-CPU) cluster. 2 multi-role `JobSet`s (`js-dist-train-0`, `js-dist-train-1`, `35s` duration), each containing two `replicatedJobs`: `coord` (`1` pod × `0` TPUs, `4` CPUs) and `w` (`4` pods × `4` TPUs, `4` CPUs). Total across both JobSets: `2` workloads, `10` pods (`2` coordinators + `8` workers), `32/32` TPUs (`100%`), `40/128` CPUs (`31.25%`).
- **Expected Behavior**: Both JobSets admit immediately at `t=0s`, launching all `10` pods across the 8 nodes and running to completion at `t=35s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `tpu ~93%–100%, cpu ~29%–31.25%` |
| `5.2` Queue Wait Time | `< 1.0s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `tpu ~96% (2 workloads, 10 pods)` |

**Checkpoints:**
- `Execution Summary`: `Workflows Submitted: 2/2`, `Workloads Status: ... finished=2`, `KWOK Pods Status: ... succeeded=10`.
- `Section 5.4`: Subtitle shows `Qualifying Workloads: 2 (completed=2 [10 pods] ...)`. `google.com/tpu` = **`93%–100%`** (`32/32` TPUs), `cpu` = **`~29%–32%`** (`40/128` CPUs).

**Must Not Happen:**
- ❌ `Section 5.4` reading only `podSets[0]` (`coord` = `0` TPUs) and reporting **`0.00%` TPU saturation**.
- ❌ `Section 5.4` multiplying `coord` resources by `10` pods (`0` TPUs) or `w` resources by `10` pods (`40` TPUs > `32` cluster cap = `125%`).
