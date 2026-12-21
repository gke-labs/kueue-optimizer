# `st85-deployment-rolling-upgrade-max-unavailable` — `Deployment` Rolling Upgrade (`templateHash` `v1 -> v2`) With `maxUnavailable: 1, maxSurge: 0`

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 17. Deployment Scaling & Rolling Upgrades
- **Focus**: Verifies privacy-preserving `kueue-optimizer.gke.io/template-hash` rolling `Upgrade` at `t=+12s` completes all `4` `v2` replicas inside a tight `8`-TPU `ClusterQueue` when `maxUnavailable: 1, maxSurge: 0` releases `1` `v1` pod before creating each `v2` pod
- **Run** (chamber `kueue-optimizer-chamber-st85`, API port `16485`, Prom `19132`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st85-deployment-rolling-upgrade-max-unavailable --duration 40s --namespace kueue-optimizer-chamber-st85 --port 16485
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st86-deployment-rolling-upgrade-surge-deadlock`](../st86-deployment-rolling-upgrade-surge-deadlock/AGENTS.md) *(Exact `Deployment` Rolling-Upgrade Strategy A/B Twin (`maxUnavailable: 1, maxSurge: 0` `st85` vs. `maxUnavailable: 0, maxSurge: 2` `st86`))* | ONLY `spec.strategy.rollingUpdate` changes (`{maxUnavailable: 1, maxSurge: 0}` in `st85` vs. `{maxUnavailable: 0, maxSurge: 2}` in `st86`) on identical `4`-replica `v1 -> v2` `templateHash` upgrade inside a tight `8`-TPU `ClusterQueue`. | `st85` completes all `4` `v2` replacements (`8` total admissions = `4` retired `v1` + `4` active `v2`, `pending=0`), whereas `st86` deadlocks with `2` surge `v2` pods gated (`4` total admissions, `pending=2`, `Unadmitted=2`). |

## Mechanics & Expected Metrics

- **Setup**: 4 nodes (`16` physical TPUs), `cq-dep-upgrade-clean` (`8`-TPU quota = exact `4` pods × `2` TPUs), `--duration 40s`. `model-server` (`replicas: 4`, `maxUnavailable: 1, maxSurge: 0`) starts on `th-0000000000000001` at `t=0s` and upgrades to `th-0000000000000002` at `t=+12s`.
- **Expected Behavior**: At `t=0s`, `4` `v1` pods fill `8/8` CQ TPUs. At `t=+12s`, `template-hash` changes to `th-0000000000000002`: `deployment-controller` scales down `v1` by `1` -> freeing `2` TPUs -> `1` `v2` pod admits and becomes `Ready` -> repeating 4 times until all `4` `v2` pods are `Running` (`8` total Kueue admissions = `4` cleanly retired `v1` + `4` active `v2`, `pending=0`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `88%–100% (~8/8 CQ TPUs across rollout)` |
| `5.2` Queue Wait Time | `p-std < 2.5s (8 total admitted: 4 v1 + 4 v2)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `44%–50% (completed=4 v1 + active_at_end=4 v2)` |

**Checkpoints:**
- `Section 1 (kueue_admitted_workloads_total)` & `Section 5.2`: **`8`** total admitted replica `Workload`s (`4` `v1` + `4` `v2`), `pending=0` at test end.
- `Section 5.1`: `cq-dep-upgrade-clean` stays near **`88%–100%` (`~7.5–8 / 8` CQ TPUs)**.
- `Section 5.3`: **`0`** evictions.
- `Section 5.4`: `Qualifying Workloads: 8 (completed=4, active_at_end=4)`, `Excluded: 0`, `Unadmitted: 0`, physical `EFFECTIVE SAT ≈ 44%–50%` (`8/16` cluster TPUs).

**Must Not Happen:**
- ❌ Sanitization stripping the `v1 -> v2` template diff (`admitted_workloads_total` MUST be `8`, never `4`).
- ❌ Rollout stalling with `pending > 0` at `t=40s`.
