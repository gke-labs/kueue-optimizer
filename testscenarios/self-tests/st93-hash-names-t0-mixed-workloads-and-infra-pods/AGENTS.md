# `st93-hash-names-t0-mixed-workloads-and-infra-pods` — `--hash-names` `t0` Mixed Kueue `JobSet`s & Unmanaged `infra-pods` Separation

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 19. Anonymization & Sensitive-Data Hashing (--hash-names)
- **Focus**: Verifies hashed `t0` workflow pods (`h-<32hex>` linked via `ownerName`/`workloadName`) are filtered out of `infra-pods` and bootstrapped as `InitialWorkloadPodGroup`s while hashed non-Kueue pods remain in `infra-pods`
- **Run** (chamber `kueue-optimizer-chamber-st93`, API port `16493`, Prom `19140`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st93-hash-names-t0-mixed-workloads-and-infra-pods --no-skip-initial-offset --namespace kueue-optimizer-chamber-st93 --port 16493
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st32-t0-mixed-kueue-workloads-and-infra-pods`](../st32-t0-mixed-kueue-workloads-and-infra-pods/AGENTS.md) *(Hashed `t0` Hybrid `JobSet` + `infra-pods` (`st93`) vs. Plaintext `t0` Hybrid Baseline (`st32`))* | All `t0` workflow, workload, and unmanaged pod names replaced with independent `h-<32hex>` digests (`st93`) vs. plaintext names (`st32`). | `st93` MUST separate exact `2` `InitialWorkloadPodGroup`s and `2` `Initial Infra Pods` (zero leakage of hashed workflow pods into `infra-pods`), matching `st32`'s hybrid separation behavior. |

## Mechanics & Expected Metrics

- **Setup**: 4 nodes (`16` TPUs), `cq-hash-t0` (`12` TPUs). At `t0`: 2 pre-admitted hashed `JobSet`s (`4` TPUs × `12s` = `8` TPUs on `st-node-00..01`) + 2 hashed non-Kueue unmanaged pods (`2` TPUs each = `4` TPUs packed on `st-node-02`, leaving `st-node-03` free). At `t=+2s`: 2 hashed `JobSet`s (`4` TPUs × `12s`) arrive.
- **Expected Behavior**: Loader produces exact `2` `InitialWorkloadPodGroup`s (occupying `8/12` CQ TPUs) and `2` `InitialPodSpec`s in `infra-pods` (occupying `4` physical TPUs on `st-node-02` without CQ quota). Post-`t0` job 0 admits immediately (`8+4=12/12`, schedules onto `st-node-03`); job 1 waits `~10s` until a `t0` `JobSet` finishes at `t=12s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~75%–95% (12/12 CQ TPUs)` |
| `5.2` Queue Wait Time | `p-std AVG ~5s (0s / ~10s)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `4 completed + 2 infra pods` |

**Checkpoints:**
- `Pre-Run Outline`: `Initial Kueue Workloads: 2 (2 pods)`, `Initial Infra Pods: 2`.
- `Section 5.1`: `AVG ~75%–95%` (`12/12` TPUs during `t=2..10s`).
- `Section 5.2`: `p-std` `ADMISSIONS=2` (post-`t0`), job 0 `wait < 2s`, job 1 `wait ~10s`, `AVG ~5s`.
- `Section 5.3`: **`0`** evictions.
- `Section 5.4`: `4` Kueue completed workloads + `2` `Initial Infra Pods` (`active_at_end`), `0` double-counted pods.

**Must Not Happen:**
- ❌ Leaking the 2 hashed `t0` `JobSet` pods into `infra-pods` (`Initial Infra Pods` MUST be `2`, never `4`).
- ❌ Dropping the 2 genuine hashed unmanaged pods from `infra-pods`.
