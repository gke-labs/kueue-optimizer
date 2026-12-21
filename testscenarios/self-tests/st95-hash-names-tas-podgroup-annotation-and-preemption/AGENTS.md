# `st95-hash-names-tas-podgroup-annotation-and-preemption` — `--hash-names` 7-Level TAS, Annotation-Only `t0` `PodGroup` & `LowerPriority` Preemption

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 19. Anonymization & Sensitive-Data Hashing (--hash-names)
- **Focus**: Verifies `--hash-names` works end-to-end with 7-level TAS topology placement, annotation-only `kueue.x-k8s.io/pod-group-name: h-<32hex>` `t0` `PodGroup`s, and `LowerPriority` preemption of hashed workloads
- **Run** (chamber `kueue-optimizer-chamber-st95`, API port `16495`, Prom `19142`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st95-hash-names-tas-podgroup-annotation-and-preemption --no-skip-initial-offset --namespace kueue-optimizer-chamber-st95 --port 16495
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st40-t0-tas-topology-domain-occupancy`](../st40-t0-tas-topology-domain-occupancy/AGENTS.md) *(Hashed TAS + Annotation-Only `t0` `PodGroup` + Preemption (`st95`) vs. Plaintext `t0` TAS Baseline (`st40`))* | Annotation-only `kueue.x-k8s.io/pod-group-name: h-<32hex>` `t0` `PodGroup`s + hashed TAS `JobSet`s with `LowerPriority` preemption (`st95`) vs. plaintext `t0` TAS (`st40`). | `st95` groups both annotation-only hashed `PodGroup`s into `[TAS]` `InitialWorkloadPodGroup`s (`Initial Infra Pods: 0`) and triggers `1` `Preempted` eviction so `p-high` admits in `< 2.5s`. |

## Mechanics & Expected Metrics

- **Setup**: 4 TAS nodes (`16` TPUs, `st-slice-topology`), `cq-hash-tas` (`16` TPUs, `withinClusterQueue: LowerPriority`). At `t0`: 2 annotation-only hashed `PodGroup`s (`p-low`, `4` TPUs × `12s`, `st-node-00..01`). At `t=0s`: 2 hashed `p-low` TAS `JobSet`s (`4` TPUs × `16s`) fill `16/16` TPUs. At `t=+4s`: 1 hashed `p-high` TAS `JobSet` (`4` TPUs × `8s`) arrives.
- **Expected Behavior**: Loader groups the 2 annotation-only hashed `Pod`s into 2 pre-admitted TAS `InitialWorkloadPodGroup`s (occupying `st-node-00..01`). At `t=+4s`, the `p-high` hashed TAS `JobSet` preempts 1 `p-low` hashed workload (`wait < 2.5s`), runs for `8s`, and the preempted `p-low` workload re-admits and completes cleanly.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~58%–64% (60.7% theoretical; P90 100% = 16/16 TAS TPUs)` |
| `5.2` Queue Wait Time | `p-high < 2.5s; p-low re-admits` |
| `5.3` Evictions & Reclaims | `1 Preempted (p-low)` |
| `5.4` Effective Saturation | `5 completed (TAS + annotation PG)` |

**Checkpoints:**
- `Pre-Run Outline`: `Initial Kueue Workloads: 2 (2 pods)` (both `[TAS]`), `Initial Infra Pods: 0`.
- `Section 5.1`: `P90 = 100%` (`16/16` TPUs while the preemption plays out) and `AVG ≈ 58%–64%` over the whole `28s` run (`272 / 448` TPU-s = `60.7%`: `16/16` until `t=12s`, `8/16` until `t=16s`, then `4/16` while the re-admitted `p-low` workload finishes).
- `Section 5.2`: `p-high` `wait < 2.5s` (1 WL); `p-low` records the 2 initial arrivals + 1 re-admission.
- `Section 5.3`: **`1`** `Preempted` eviction (`p-low`).
- `Section 5.4`: all `5` hashed workloads complete (`0` unadmitted).

**Must Not Happen:**
- ❌ Failing to group annotation-only `kueue.x-k8s.io/pod-group-name: h-<32hex>` pods into `InitialWorkloadPodGroup`s (`Initial Infra Pods` MUST be `0`).
- ❌ `p-high` waiting `>= 8s` instead of preempting a `p-low` hashed workload.
