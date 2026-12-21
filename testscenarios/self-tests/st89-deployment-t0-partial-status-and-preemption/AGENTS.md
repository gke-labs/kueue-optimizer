# `st89-deployment-t0-partial-status-and-preemption` — `t0` `Deployment` Full (`2/2`) & Partial (`4/6`) Readiness + `LowerPriority` Preemption & Recovery

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 18. Deployment Pauses, `t0` Status & Lifecycle
- **Focus**: Verifies `InitialDeploymentBootstrap` pre-admits exact `readyReplicas` (`steady-srv` `2/2`, `bg-embed` `2/2`, `partial-api` `4/6` with `2` gated in `LocalQueue`) at `t0` with `0` extra `admitted_workloads_total`, then preempts `4` `p-low` serving replicas when `p-high` `urgent-eval` (`8` TPUs, `10s`) arrives at `t=+8s`, and automatically heals via `ReplicaSet` after `t=+18s`
- **Run** (chamber `kueue-optimizer-chamber-st89`, API port `16489`, Prom `19136`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st89-deployment-t0-partial-status-and-preemption --no-skip-initial-offset --duration 38s --namespace kueue-optimizer-chamber-st89 --port 16489
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st90-deployment-t0-delete-and-recreate-lifecycle`](../st90-deployment-t0-delete-and-recreate-lifecycle/AGENTS.md) *(`t0` `Deployment` Partial Status & Preemption Healing (`st89`) vs. `t0` `Deployment` Deletion & Re-Creation Lifecycle (`st90`))* | `st89` tests `t0` partial readiness (`4/6`) + `LowerPriority` preemption (`4` evictions) + `ReplicaSet` self-healing; `st90` tests graceful `t0` `Deployment` `Deleted` (`t=+8s`), incarnation-`1` same-name re-creation (`t=+12s`), and `canary-srv` creation/deletion (`0` evictions). | `Sec 5.3` records **`4` preemptions (`Excluded=4`) in `st89`** vs. **`0` evictions (`Excluded=0`, `completed=6` cleanly retired serving replicas) in `st90`**, proving `pkg/metrics` separates preempted serving pods from cleanly deleted/retired serving pods. |

## Mechanics & Expected Metrics

- **Setup**: 4 nodes (`16` TPUs), `cq-dep-t0-preempt` (`16` TPUs, `withinClusterQueue: LowerPriority`), `--no-skip-initial-offset --duration 38s`. At `t0`: `steady-srv` (`p-std=100`, `2/2` = `4` TPUs), `bg-embed` (`p-low=50`, `2/2` = `4` TPUs), and partially admitted `partial-api` (`p-low=50`, `4/6` = `8` TPUs running + `2` pending = `16/16` TPUs full). At `t=+8s`: `urgent-eval` (`p-high=200`, `8` TPUs, `10s` `Job`) arrives.
- **Expected Behavior**: At `t0`, `8` replica `Workload`s are pre-admitted (`8/10` desired replicas) and `partial-api`'s remaining `2` replicas stay queued in `LocalQueue`. At `t=+8s`, `urgent-eval` (`p-high=200`) preempts `4` `p-low` serving replicas (`8` TPUs) while protecting `steady-srv` (`p-std=100`); `ReplicaSet` immediately creates `4` replacement gated pods. Once `urgent-eval` finishes at `~t=18.5s`, `4` queued `p-low` serving replicas re-admit (`admitted=8, pending=2` restored).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `92%–100% (16/16 TPUs across t0, preemption & heal)` |
| `5.2` Queue Wait Time | `p-high < 2.5s; 4 healed p-low admit post-18s` |
| `5.3` Evictions & Reclaims | `4 InClusterQueue preemptions (p-low)` |
| `5.4` Effective Saturation | `72%–86% (completed=1, active_at_end=8, Excluded=4)` |

**Checkpoints:**
- `Execution Summary`: `Initial Deployments: 3 Deployment(s) (8/10 replica(s) ready at t0)`, `Initial Infra Pods: 0`.
- `Section 5.2`: `p-high` (`urgent-eval`) waits **`< 2.5s`**; `4` `p-low` serving replicas admit after `t=18.5s`.
- `Section 5.3`: **`Total Evictions == 4`** (`InClusterQueue` preemptions of `p-low` serving replicas; `0` `p-std` evictions).
- `Section 5.4`: `completed=1` (`urgent-eval`), `active_at_end=8`, `Excluded: 4` (the `4` preempted `t0` serving replicas), `Unadmitted: 2` (`2` excess `p-low` replicas exceeding `16`-TPU quota).

**Must Not Happen:**
- ❌ Pre-admitting all `6/6` `partial-api` replicas at `t0` (`readyReplicas: 4` MUST keep `2` gated).
- ❌ Duplicating `t0` `Deployment` pods into `Initial Infra Pods` (`Initial Infra Pods` MUST be `0`).
- ❌ Evicting `p-std` `steady-srv` instead of `p-low` replicas.
