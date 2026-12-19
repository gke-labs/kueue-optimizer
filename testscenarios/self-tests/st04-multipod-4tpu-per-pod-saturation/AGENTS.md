# `st04-multipod-4tpu-per-pod-saturation` — Multi-Pod Per-Pod Resource Scaling Verification (2-Pod & 4-Pod JobSets)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 1. Baseline Saturation & Accounting
- **Focus**: Exact `num_pods × per_pod_tpu` accounting in `Section 5.4` + child Job/JobSet deduplication
- **Run** (chamber `kueue-optimizer-chamber-st04`, API port `16404`, Prom `19051`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st04-multipod-4tpu-per-pod-saturation --namespace kueue-optimizer-chamber-st04 --port 16404
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st02-100pct-full-cluster-saturation`](../st02-100pct-full-cluster-saturation/AGENTS.md) *(Multi-Pod (`2x4` + `4x4` TPUs) vs. Single-Pod (`8x4` TPUs) Iso-Capacity Pair)* | `3` multi-pod JobSets totaling `8` pods (`32` TPUs, `st04`) vs. `8` single-pod JobSets totaling `8` pods (`32` TPUs, `st02`). | `Sec 5.4 EFFECTIVE SAT` for `google.com/tpu` MUST be `93%–100%` in BOTH `st04` and `st02`, proving per-pod TPU requests are multiplied by `num_pods` and parent/child JobSet workloads are never double-counted. |
| [`st29-multi-role-heterogeneous-jobset`](../st29-multi-role-heterogeneous-jobset/AGENTS.md) *(Homogeneous Multi-Pod (`st04`) vs. Heterogeneous Multi-Role (`st29`) JobSet Pair)* | Single `replicatedJob` (`w`) per JobSet in `st04` vs. dual `replicatedJobs` (`coord` with `0` TPUs + `w` with `4` TPUs/pod) in `st29`. | Both scenarios pack `32/32` cluster TPUs (`Sec 5.4 ≈ 93%–100%`), while `st29` reports `10` total succeeded pods (`2` CPU coordinators + `8` TPU workers) vs. `8` pods in `st04`. |

## Mechanics & Expected Metrics

- **Setup**: 8-node cluster (`32` TPUs = `8 × 4` TPUs). Only 3 `JobSet` objects submitted at `t=0s`: two 2-pod JobSets (`2 pods × 4 TPUs = 8 TPUs` each) and one 4-pod JobSet (`4 pods × 4 TPUs = 16 TPUs`), totaling `8 + 8 + 16 = 32 TPUs` (`8` pods across `3` workloads) for `35s`.
- **Expected Behavior**: All 3 multi-pod JobSets admit together at `t=0s`, launching `2 + 2 + 4 = 8` pods that fill all 8 nodes (`32/32` TPUs) at 100% saturation.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `94%–100% (32/32 TPUs)` |
| `5.2` Queue Wait Time | `< 1.0s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `93%–100% (3 workloads, 8 pods)` |

**Checkpoints:**
- `Execution Summary`: `Workflows Submitted: 3/3`, `Workloads Status: ... finished=3`, `KWOK Pods Status: ... succeeded=8`.
- `Section 5.1 (cq-mpod)`: `P50 = P90 = P99 = 100%` and `AVG ≈ 94%–100%` (`32 / 32` TPUs; the first `~2s` of the run are sampled before Kueue has published the first admissions).
- `Section 5.4 (Effective Saturation)`: Subtitle reports `Qualifying Workloads: 3 (completed=3 [8 pods] ...)`. `EFFECTIVE SAT` for `google.com/tpu` MUST be **`93%–100%`** (`1,120 / 1,120 TPU-s`).

**Must Not Happen:**
- ❌ `Section 5.4` reporting `37.5%` (`12/32` TPUs — classic bug of counting 1 pod per JobSet instead of `num_pods × per_pod_tpu`).
- ❌ `Section 5.4` reporting `>100%` / `200%` (classic bug of double-counting both parent `JobSet` Workload and child `batch/v1 Job` Workload).
