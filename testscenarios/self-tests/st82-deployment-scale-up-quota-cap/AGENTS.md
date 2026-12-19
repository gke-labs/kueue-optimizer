# `st82-deployment-scale-up-quota-cap` — `Deployment` Scale-Up (`2 -> 6` Replicas) Capped at `8`-TPU `ClusterQueue` Ceiling (Twin of st81)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 17. Deployment Scaling & Rolling Upgrades
- **Focus**: Direct A/B twin of `st81` halving `ClusterQueue` quota from `16` to `8` TPUs: `ScaleUp 2 -> 6` at `t=+10s` admits `2` new replicas (`4/6` running = `8/8` TPUs) while holding exact `2` excess replica `Workload`s gated in `LocalQueue` (`pending=2`, `Unadmitted: 2`)
- **Run** (chamber `kueue-optimizer-chamber-st82`, API port `16482`, Prom `19129`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st82-deployment-scale-up-quota-cap --duration 36s --namespace kueue-optimizer-chamber-st82 --port 16482
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st81-deployment-scale-up-headroom`](../st81-deployment-scale-up-headroom/AGENTS.md) *(Exact `Deployment` Scale-Up A/B Twin (`8`-TPU Quota Cap `st82` vs. `16`-TPU Full Headroom `st81`))* | `ClusterQueue` `google.com/tpu` `nominalQuota` (`8` in `st82` vs. `16` in `st81`). | Proves Kueue gates individual `Deployment` scale-up pods at the `ClusterQueue` quota boundary (`4` running + `2` gated in `st82` vs. `6` running in `st81`, `0` evictions in both). |

## Mechanics & Expected Metrics

- **Setup**: Identical 4 nodes (`16` physical TPUs) and `infer-api` `Deployment` (`2 -> 6` replicas at `t=+10s`, `2` TPUs/pod) as `st81`, changing ONLY `cq-dep-scaleup-cap` `nominalQuota` from `16` to `8` TPUs (`--duration 36s`).
- **Expected Behavior**: At `t=0s`, `2` replicas admit (`4/8` CQ TPUs = `50%`). At `t=+10s`, `infer-api` scales to `6` replicas: Kueue admits `2` more replicas (`8/8` CQ TPUs = `100%`) and keeps the remaining `2` pods gated (`schedulingGates: [kueue.x-k8s.io/admission]`, `pending=2`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Steps 50% -> 100% (8/8 CQ TPUs, AVG ~85%)` |
| `5.2` Queue Wait Time | `p-std < 2.0s (4 admitted; 2 pending)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `38%–45% (active_at_end=4, Unadmitted=2)` |

**Checkpoints:**
- `Execution Summary`: `admitted=4, pending=2`, `pods running=4, pending=2, succeeded=0`.
- `Section 5.1`: `cq-dep-scaleup-cap` `google.com/tpu` hits **`100%` (`8/8` CQ TPUs)** after `t=+10s` (`AVG ≈ 80%–90%`).
- `Section 5.3`: **`0`** evictions.
- `Section 5.4`: `Qualifying Workloads: 4 (completed=0, active_at_end=4)`, `Unadmitted: 2 [2 pods]`, physical `EFFECTIVE SAT ≈ 38%–45%` (`8/16` cluster TPUs after `t=10s`).

**Must Not Happen:**
- ❌ Admitting more than `4` replicas (`> 8` TPUs) or scheduling gated pods onto idle physical nodes.
- ❌ Counting the `2` gated pending replica `Workload`s in `Section 5.4` saturation.
