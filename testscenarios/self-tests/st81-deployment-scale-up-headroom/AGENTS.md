# `st81-deployment-scale-up-headroom` — `Deployment` Scale-Up (`2 -> 6` Replicas) With Full `ClusterQueue` Headroom

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 17. Deployment Scaling & Rolling Upgrades
- **Focus**: Verifies post-`t0` `Deployment` `ScaleUp` (`updateTypes: ['ScaleUp']`, `replicas: 2 -> 6` at `t=+10s`) creates `4` additional per-pod Kueue `Workload`s that admit immediately onto `16`-TPU `ClusterQueue` (`0` pending, long-running pods never prematurely terminated by KWOK `Stage/pod-complete`)
- **Run** (chamber `kueue-optimizer-chamber-st81`, API port `16481`, Prom `19128`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st81-deployment-scale-up-headroom --duration 36s --namespace kueue-optimizer-chamber-st81 --port 16481
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st82-deployment-scale-up-quota-cap`](../st82-deployment-scale-up-quota-cap/AGENTS.md) *(Exact `Deployment` Scale-Up A/B Twin (`16`-TPU Full Headroom `st81` vs. `8`-TPU Quota Cap `st82`))* | `ClusterQueue` `google.com/tpu` `nominalQuota` changes from `16` (`st81`) to `8` (`st82`) on identical `infer-api` `ScaleUp 2 -> 6` (`2` TPUs/pod) at `t=+10s`. | `st81` admits all `6` replicas (`admitted=6, pending=0`, `Sec 5.4 active_at_end=6`), whereas `st82` caps admission at `4` replicas (`admitted=4, pending=2`, `Sec 5.1 = 100%` of `8`-TPU CQ, `Sec 5.4 Unadmitted=2`). |

## Mechanics & Expected Metrics

- **Setup**: 4 nodes (`16` TPUs), `cq-dep-scaleup` (`16` TPUs), `--duration 36s`. `Deployment` `infer-api` (`2` TPUs/pod, `restartPolicy: Always`) arrives at `t=0s` with `replicas: 2` (`4` TPUs) and scales up to `replicas: 6` (`12` TPUs) at `t=+10s`.
- **Expected Behavior**: At `t=0s`, `2` replica `Workload`s admit (`4/16` TPUs = `25%`). At `t=+10s`, `ScheduledWorkflowUpdate` applies `replicas: 6`; `replicaset-controller` creates `4` new pods, `mpod.kb.io` gates them, and Kueue admits all `4` (`12/16` TPUs = `75%`). All `6` serving pods remain `Running` until `36s` (`succeeded=0`, `pending=0`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Steps 25% -> 75% (12/16 TPUs, AVG ~60%)` |
| `5.2` Queue Wait Time | `p-std < 2.0s (6 replica Workloads)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `54%–64% (active_at_end=6, pending=0)` |

**Checkpoints:**
- `Execution Summary`: `Workflows Submitted: 1/1`, `admitted=6, pending=0`, `pods running=6, succeeded=0`.
- `Section 5.1`: `cq-dep-scaleup` `google.com/tpu` steps from `25%` (`4/16`) to **`75%` (`12/16` TPUs, `AVG ≈ 55%–65%`)**.
- `Section 5.3`: **`0`** evictions.
- `Section 5.4`: `Qualifying Workloads: 6 (completed=0, active_at_end=6)`, `EFFECTIVE SAT ≈ 54%–64%` (`16` physical TPUs).

**Must Not Happen:**
- ❌ KWOK `Stage/pod-complete` terminating `Deployment` pods after `10s` (`pods succeeded` MUST stay `0`).
- ❌ Ignoring the `t=+10s` `Update` event and staying stuck at `2` replicas (`admitted=2`).
