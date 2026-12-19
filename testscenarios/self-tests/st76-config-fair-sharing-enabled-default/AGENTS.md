# `st76-config-fair-sharing-enabled-default` — Declarative Kueue `Configuration` Enabling Global Fair Sharing (`[LessThanOrEqualToFinalShare, LessThanInitialShare]`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 16. Kueue Controller Configuration (`FairSharing` & `AdmissionFairSharing`)
- **Focus**: Declarative `kind: Configuration` in `infra.json` enabling global Fair Sharing with both `LessThanOrEqualToFinalShare` (S2-a) and `LessThanInitialShare` (S2-b), evicting all `3` `cq-beta` incumbents (`2×4` TPUs + `1×24` TPUs) so all `4` `cq-alpha` challengers start immediately
- **Run** (chamber `kueue-optimizer-chamber-st76`, API port `16476`, Prom `19123`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st76-config-fair-sharing-enabled-default --namespace kueue-optimizer-chamber-st76 --port 16476
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st77-config-fair-sharing-disabled-globally`](../st77-config-fair-sharing-disabled-globally/AGENTS.md) *(Exact Global Fair-Sharing A/B Twin (`fairSharing` Enabled `st76` vs. Disabled Globally `st77` via `Configuration`))* | `Configuration.fairSharing` enabled (`[LessThanOrEqualToFinalShare, LessThanInitialShare]`, `st76`) vs. omitted (`cfg.FairSharing == nil`, `st77`) in `infra.json` on identical queues (`reclaimWithinCohort: Any`) and workloads. | `Sec 5.3` flips from **`3` `FairSharing` preemptions (`st76`)** to **`0` evictions (`st77`)**, and `Sec 5.2` `p-alpha` wait jumps from **`< 2.5s` (`st76`)** to **`~19s` (`st77`)** without any CLI flags. |
| [`st78-config-fair-sharing-final-share-rule-only`](../st78-config-fair-sharing-final-share-rule-only/AGENTS.md) *(Exact Fair-Sharing Strategy Rule Twin (`[LessThanOrEqualToFinalShare, LessThanInitialShare]` `st76` vs. `[LessThanOrEqualToFinalShare]` Only `st78`))* | Removing `LessThanInitialShare` from `Configuration.fairSharing.preemptionStrategies` in `st78`. | `Sec 5.3` drops from **`3` preemptions (`st76`)** to **`2` preemptions (`st78`)**, protecting `cq-beta`'s `24`-TPU job (`TargetNewShare=0.00 < PreemptorNewShare=0.375`) while shifting `p-alpha` wait from `< 2.5s` (`4/4` immediate) to bimodal `AVG ~10.5s` (`2/4` immediate, `2/4` `~19s`). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster with `kind: Configuration` (`fairSharing.preemptionStrategies: [LessThanOrEqualToFinalShare, LessThanInitialShare]`). `cohort-fs-cfg` holds `32` TPUs; `cq-beta` and `cq-alpha` both have `nominalQuota: 0`, `fairSharing.weight: 1`, `reclaimWithinCohort: Any`, `borrowWithinCohort.policy: Never`. At `t=0s`, `cq-beta` starts `2` `4`-TPU jobs (`p-beta-small=100`, `24s`) + `1` `24`-TPU job (`p-beta-large=200`, `24s`). At `t=5s`, `cq-alpha` submits `4` `4`-TPU jobs (`p-alpha=300`, `20s`).
- **Expected Behavior**: `kueue-optimizer testrunner` reads `Configuration` from `infra.json` and deploys `kueue-controller-manager` with both S2-a and S2-b active. At `t=5s`, `js-alpha-0` and `js-alpha-1` evict `js-beta-small-0/1` via `LessThanOrEqualToFinalShare`, while `js-alpha-2` falls back to `LessThanInitialShare` (`0.375 < 0.75`) to evict `js-beta-large-0`, admitting all `4/4` `p-alpha` jobs in `< 2.5s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Cohort 78%–100%` |
| `5.2` Queue Wait Time | `p-alpha AVG < 2.5s (4/4 immediate)` |
| `5.3` Evictions & Reclaims | `3 evictions (FairSharing=3)` |
| `5.4` Effective Saturation | `~60%–78% (all 7 jobs finish)` |

**Checkpoints:**
- `Section 5.3 (Total Evictions & Preemptions)`: **`3` `FairSharing` preemptions** (`Total Evictions = 3`, `Unique workloads evicted once = 3`, `FairSharing = 3`: `2` `p-beta-small` + `1` `p-beta-large`).
- `Section 5.2 (Wait Time)`: `p-alpha` admits immediately (**`P50 < 2.5s, P90 < 3.5s, AVG < 2.5s`**).
- `Section 1 Gauge`: `kueue_cluster_queue_weighted_share` actively emitted for `cq-alpha` and `cq-beta`.
- `cluster-scraper`: Records sanitized `kind: Configuration` (`fairSharing.preemptionStrategies: [LessThanOrEqualToFinalShare, LessThanInitialShare]`) in `infra.json`.

**Must Not Happen:**
- ❌ `p-alpha` waiting `~19s–23s` (would mean `Configuration` failed to enable Fair Sharing).
- ❌ Fewer than `3` `FairSharing` preemptions (would mean `LessThanInitialShare` fallback was not configured).
