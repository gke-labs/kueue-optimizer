# `st90-deployment-t0-delete-and-recreate-lifecycle` — `t0` `Deployment` Deletion, Same-Name Incarnation-`1` Re-Creation & Canary Creation/Deletion

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 18. Deployment Pauses, `t0` Status & Lifecycle
- **Focus**: Verifies full `Deployment` deletion & creation lifecycle: `t0` `ephemeral-srv` (`4/4` = `8` TPUs) is deleted at `t=+8s` (freeing `100%` of its ReplicaSet/Pods/Workloads), re-created with the same name at `t=+12s` (`replicas: 6` = `12` TPUs) alongside new `canary-srv` (`replicas: 2` = `4` TPUs -> `16/16` TPUs), and `canary-srv` is deleted at `t=+26s` without touching `ephemeral-srv`
- **Run** (chamber `kueue-optimizer-chamber-st90`, API port `16490`, Prom `19137`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st90-deployment-t0-delete-and-recreate-lifecycle --no-skip-initial-offset --duration 38s --namespace kueue-optimizer-chamber-st90 --port 16490
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st89-deployment-t0-partial-status-and-preemption`](../st89-deployment-t0-partial-status-and-preemption/AGENTS.md) *(`t0` `Deployment` Deletion & Re-Creation (`st90`) vs. `t0` `Deployment` Preemption & Self-Healing (`st89`))* | Explicit `Deleted` + `New` re-creation (`st90`, `0` evictions) vs. `LowerPriority` preemption by `urgent-eval` (`st89`, `4` evictions). | `st90` retires `6` serving replicas cleanly (`completed=6, Excluded=0`) and ends with `6` `ephemeral-srv` inc-`1` replicas (`12/16` TPUs), whereas `st89` excludes `4` preempted serving replicas (`Excluded=4`) and heals back to `16/16` TPUs. |

## Mechanics & Expected Metrics

- **Setup**: 4 nodes (`16` TPUs), `cq-dep-lifecycle` (`16` TPUs), `--no-skip-initial-offset --duration 38s`. `t0`: `ephemeral-srv` inc `0` (`4/4` = `8` TPUs); `t=+8s`: `Deleted` `ephemeral-srv` inc `0`; `t=+12s`: `New` `ephemeral-srv` inc `1` (`replicas: 6` = `12` TPUs) + `New` `canary-srv` (`replicas: 2` = `4` TPUs); `t=+26s`: `Deleted` `canary-srv`.
- **Expected Behavior**: At `t=+8s`, `_execute_workflow_deletion` deletes `ephemeral-srv` inc `0`, its `ReplicaSet`, and its `4` pods (`wait_gone=True`), dropping usage `8 -> 0` TPUs and crediting `4` cleanly retired serving replicas. At `t=+12s`, `ephemeral-srv` inc `1` (`6` pods) and `canary-srv` (`2` pods) admit cleanly (`16/16` TPUs = `100%`). At `t=+26s`, deleting `canary-srv` removes only `canary-srv`'s `ReplicaSet`/pods (`16 -> 12` TPUs = `75%`), leaving `ephemeral-srv` inc `1`'s `6` pods running (`completed=6`, `active_at_end=6`, `Excluded=0`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `50% (t0..8s) -> 0% -> 100% (12..26s) -> 75%` |
| `5.2` Queue Wait Time | `p-std < 2.5s (8 post-t0 replica Workloads)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `62%–76% (completed=6 retired + active_at_end=6)` |

**Checkpoints:**
- `Execution Summary`: `Initial Deployments: 1 Deployment(s) (4/4 replica(s) ready at t0)`, `Workflows Submitted: 2/2`, `admitted=6, pending=0`, `pods running=6` at `t=38s`.
- `Section 1 (kueue_admitted_workloads_total)`: **`8`** post-`t0` admissions (`6` `ephemeral-srv` inc `1` + `2` `canary-srv`; `t0` inc `0` adds `0` counter increments).
- `Section 5.3`: **`0`** evictions (graceful `Deployment` deletions are NOT Kueue evictions).
- `Section 5.4`: `Qualifying Workloads: 12 (completed=6, active_at_end=6)` (`4` inc-`0` + `2` `canary-srv` retired + `6` inc-`1` active), `Excluded: 0`.

**Must Not Happen:**
- ❌ Stale `ReplicaSet` or pods from `ephemeral-srv` inc `0` surviving `t=+8s` deletion and blocking inc `1`'s `12` + `canary-srv`'s `4` = `16` TPUs.
- ❌ Deleting `canary-srv` at `t=+26s` accidentally killing any pod of `ephemeral-srv` inc `1`.
- ❌ Misclassifying deleted `t0` or `canary-srv` serving replicas as `Excluded (Interrupted)` (`Excluded` MUST be `0`).
