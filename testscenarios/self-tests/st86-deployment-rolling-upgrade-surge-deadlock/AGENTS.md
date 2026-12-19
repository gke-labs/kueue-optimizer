# `st86-deployment-rolling-upgrade-surge-deadlock` — `Deployment` Rolling Upgrade Surge Quota Deadlock (`maxUnavailable: 0, maxSurge: 2` — Twin of st85)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 18. Deployment Pauses, `t0` Status & Lifecycle
- **Focus**: Direct A/B twin of `st85` changing ONLY `rollingUpdate` to `{maxUnavailable: 0, maxSurge: 2}` in the same `8`-TPU `ClusterQueue`: `2` surge `v2` pods block on Kueue admission gate while `4` `v1` pods hold `8/8` TPUs, reproducing the classic Kueue surge rollout deadlock
- **Run** (chamber `kueue-optimizer-chamber-st86`, API port `16486`, Prom `19133`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st86-deployment-rolling-upgrade-surge-deadlock --duration 40s --namespace kueue-optimizer-chamber-st86 --port 16486
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st85-deployment-rolling-upgrade-max-unavailable`](../st85-deployment-rolling-upgrade-max-unavailable/AGENTS.md) *(Exact `Deployment` Rolling-Upgrade Strategy A/B Twin (Surge Deadlock `st86` vs. Clean `maxUnavailable: 1` Rollout `st85`))* | `{maxUnavailable: 0, maxSurge: 2}` (`st86`) vs. `{maxUnavailable: 1, maxSurge: 0}` (`st85`). | Demonstrates why Kueue-managed `Deployment`s in tight `ClusterQueue`s need `maxUnavailable >= 1` (or spare surge quota): `admitted_workloads_total` is `4` (`pending=2`) in `st86` vs. `8` (`pending=0`) in `st85`. |

## Mechanics & Expected Metrics

- **Setup**: Identical 4 nodes (`16` physical TPUs), `8`-TPU `ClusterQueue`, and `model-server` `v1 -> v2` `Upgrade` at `t=+12s` as `st85`, changing ONLY `strategy.rollingUpdate` from `{maxUnavailable: 1, maxSurge: 0}` to `{maxUnavailable: 0, maxSurge: 2}` (`--duration 40s`).
- **Expected Behavior**: At `t=0s`, `4` `v1` pods fill `8/8` CQ TPUs. At `t=+12s`, `deployment-controller` creates `2` surge `v2` pods WITHOUT terminating any `v1` pod (`maxUnavailable: 0`). Because `8/8` CQ TPUs are already held by `v1`, both `v2` surge `Workload`s stay `QuotaReserved=False` (`pending=2`), freezing the rollout at `4` `v1` running + `2` `v2` gated (`4` total admissions vs. `8` in `st85`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `95%–100% (8/8 CQ TPUs held by v1)` |
| `5.2` Queue Wait Time | `p-std < 2.0s (4 v1 admitted; 2 v2 pending)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `45%–50% (active_at_end=4 v1, Unadmitted=2 v2)` |

**Checkpoints:**
- `Execution Summary`: `admitted=4, pending=2` (`4` total admissions vs. `8` in `st85`).
- `Section 5.1`: `cq-dep-upgrade-surge` holds **`95%–100%` (`8/8` CQ TPUs)**.
- `Section 5.3`: **`0`** evictions.
- `Section 5.4`: `Qualifying Workloads: 4 (completed=0, active_at_end=4)`, `Unadmitted: 2 [2 pods]`, physical `EFFECTIVE SAT ≈ 45%–50%`.

**Must Not Happen:**
- ❌ Completing the `v2` rollout when `maxUnavailable: 0` and `0` spare CQ quota exists (`pending` MUST be `2` at `t=40s`).
