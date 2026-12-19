# `st77-config-fair-sharing-disabled-globally` — Declarative Kueue `Configuration` Disabling Fair Sharing Globally (Classical Preemption — Twin of st76)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 16. Kueue Controller Configuration (`FairSharing` & `AdmissionFairSharing`)
- **Focus**: Declarative `kind: Configuration` (with `fairSharing` omitted) automatically deploying the `kueue-optimizer` chamber with global Fair Sharing disabled — without `--no-fair-sharing` CLI flags — switching Kueue to Classical Preemption (`0` evictions, `~19s–23s` wait)
- **Run** (chamber `kueue-optimizer-chamber-st77`, API port `16477`, Prom `19124`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st77-config-fair-sharing-disabled-globally --namespace kueue-optimizer-chamber-st77 --port 16477
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st76-config-fair-sharing-enabled-default`](../st76-config-fair-sharing-enabled-default/AGENTS.md) *(Exact Global Fair-Sharing A/B Twin (`fairSharing` Disabled Globally `st77` vs. Enabled `st76`))* | `Configuration` omits `fairSharing` (`st77`) vs. enables `fairSharing` (`st76`). | `st77` proves the `Configuration` statement in `infra.json` disables Fair Sharing in the deployed chamber (`0` evictions, `p-alpha` wait `~19s`) even when `ClusterQueue`s specify `reclaimWithinCohort: Any` and `fairSharing.weight: 1`. |
| [`st78-config-fair-sharing-final-share-rule-only`](../st78-config-fair-sharing-final-share-rule-only/AGENTS.md) *(Global Fair-Sharing Disabled (`st77`) vs. Strict `LessThanOrEqualToFinalShare` Only (`st78`))* | `fairSharing` omitted (`0` strategies, `st77`) vs. `preemptionStrategies: [LessThanOrEqualToFinalShare]` (`st78`). | Across `st77 -> st78 -> st76`, `FairSharing` preemptions step monotonically **`0 -> 2 -> 3`** and immediate `p-alpha` admissions step **`0/4 -> 2/4 -> 4/4`**. |

## Mechanics & Expected Metrics

- **Setup**: Identical 8-node (`32`-TPU) cluster, `cohort-fs-cfg`, `ClusterQueue`s (`reclaimWithinCohort: Any`, `fairSharing.weight: 1`), and 7 workloads as `st76`, changing ONLY `kind: Configuration` in `infra.json` to omit `fairSharing` (`cfg.FairSharing == nil`).
- **Expected Behavior**: `kueue-optimizer testrunner` reads `Configuration` from `infra.json` and deploys `kueue-controller-manager` with `fairSharing` removed from `ConfigMap/kueue-manager-config`. Under Classical Preemption, `cq-alpha` (`nominalQuota: 0`, `borrowWithinCohort.policy: Never`) cannot preempt while borrowing even with `reclaimWithinCohort: Any` and `p-alpha=300`, so `0` jobs are evicted and all `4` `p-alpha` jobs wait `~19s` until `t=24s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Cohort ~75%–92%` |
| `5.2` Queue Wait Time | `p-alpha AVG ~19s–23s (0/4 immediate)` |
| `5.3` Evictions & Reclaims | `0 evictions (Classical Preemption)` |
| `5.4` Effective Saturation | `~72%–85% (Excluded: 0)` |

**Checkpoints:**
- `Section 5.3 (Total Evictions & Preemptions)`: Strictly **`0`** (`Total Evictions = 0, FairSharing = 0`, vs. `3` in `st76`).
- `Section 5.2 (Wait Time)`: `p-alpha` wait jumps from `< 2.5s` (`st76`) to **`AVG ≈ 19s–23s`** (`P50 ≈ 30s` bucket interpolation over `[20s, 40s]`).
- `Section 4 (Not Emitted)`: `kueue_cluster_queue_weighted_share` is absent because global Fair Sharing is disabled.
- `Section 5.4 (Effective Saturation)`: **`~72%–85%`** (`Excluded: 0`, zero wasted compute).
- `cluster-scraper`: Records `kind: Configuration` without `fairSharing` in `infra.json`.

**Must Not Happen:**
- ❌ Any `FairSharing` eviction (`Section 5.3 > 0`), which would prove the chamber deployed with default `fairSharing` instead of obeying the scenario's `Configuration` statement.
