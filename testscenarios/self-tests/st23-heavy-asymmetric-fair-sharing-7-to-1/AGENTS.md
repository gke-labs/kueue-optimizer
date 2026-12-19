# `st23-heavy-asymmetric-fair-sharing-7-to-1` — Heavy Asymmetric `7 : 1` Fair Sharing (`cq-gold = 28 TPUs [87.5%]` vs `cq-bronze = 4 TPUs [12.5%]`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~55s` vs. `~105s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `73.4%` (`~55s`) -> `78.0%` (`~105s`; target: `~76%–85%`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st23-heavy-asymmetric-fair-sharing-7-to-1 --speedup 0.5 --namespace kueue-optimizer-chamber-st23 --port 16423`
<!-- chamber-length-warning:end -->

- **Category**: 5. Fair Sharing & Priority Thresholds
- **Focus**: Exact `7 : 1` weight ratio mapping onto 8 physical nodes (`7` nodes for `cq-gold`, `1` node for `cq-bronze`)
- **Run** (chamber `kueue-optimizer-chamber-st23`, API port `16423`, Prom `19070`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st23-heavy-asymmetric-fair-sharing-7-to-1 --namespace kueue-optimizer-chamber-st23 --port 16423
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st22-equal-fair-sharing-50-50-split`](../st22-equal-fair-sharing-50-50-split/AGENTS.md) *(Skewed `7:1` (`st23`) vs. Equal `1:1` (`st22`) Fair-Sharing Pair)* | CQ weights `7 : 1` (`st23`) vs. `1 : 1` (`st22`). | `cq-gold` (`weight 7`) runs `7x` as many concurrent jobs as `cq-bronze` (`weight 1`) during `0s–32s`, then `cq-bronze` work-conserves all 8 nodes from `32s–48s`. |
| [`st24-geometric-6cq-fair-sharing-hierarchy`](../st24-geometric-6cq-fair-sharing-hierarchy/AGENTS.md) *(2-CQ `7:1` Skew (`st23`) vs. 6-CQ Geometric `1..32` Hierarchy (`st24`) Pair)* | Scales from 2 weighted CQs on 8 nodes (`32` TPUs, `st23`) to 6 geometrically weighted CQs (`1, 2, 4, 8, 16, 32`) on 16 nodes (`64` TPUs, `st24`). | Both scenarios preserve inverse correlation between `fairSharing.weight` and mean queue wait time without starving the cluster. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `cohort-fs-skew` (`32` Cohort TPUs). `cq-gold` has `fairSharing.weight: 7` (exact integer `7/8 = 28` TPUs = `7` nodes); `cq-bronze` has `fairSharing.weight: 1` (`1/8 = 4` TPUs = `1` node). At `t=0s`, `cq-gold` submits 14 jobs (`2` waves of `7`) and `cq-bronze` submits 6 jobs (`6` waves; `1` active during `0s–32s`, then `4` concurrent in `32s–48s`).
- **Expected Behavior**: Because `7 + 1 = 8` matches the 8-node cluster with zero rounding error, Kueue converges immediately (`< 1s`, using at most a few sub-second `InCohortFairSharing` convergence preemptions if parallel `t=0s` `JobSet` creation reconciles a `cq-bronze` job ahead of `cq-gold`) so `cq-gold` holds `7` nodes (`28` TPUs, `87.5%`) and finishes all 14 of its jobs in two clean waves (`~32s`). Meanwhile, `cq-bronze` holds `1` node (`4` TPUs, `12.5%`) during `0s–32s` and then inherits the idle cohort from `t=32s` onward to drain its remaining 4 jobs concurrently (`32s–48s`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Cohort ~80%–92% (87.5% vs 12.5% in 0s–32s)` |
| `5.2` Queue Wait Time | `cq-gold finishes all 14 in 2 waves (~32s)` |
| `5.3` Evictions & Reclaims | `0 steady-state (<= 6 t=0s convergence FairSharing)` |
| `5.4` Effective Saturation | `~76%–85%` |

**Checkpoints:**
- `Section 1 Gauge (kueue_admitted_active_workloads)` & `Section 5.1`: During `0s–32s`, `cq-gold` holds `P50 = 87.50% (cohort)` (`7` jobs) while `cq-bronze` holds `P50 = 12.50% (cohort)` (`1` job).
- `Section 5.1 (Cohort: cohort-fs-skew)`: `P50 = 100.00%`, `AVG ≈ 80%–92%`.
- `Section 5.4 (Effective Saturation)`: `20 × 4 × 16 = 1,280 TPU-s` over `~49s–52s` → **`EFFECTIVE SAT ≈ 76%–85%`**.

**Must Not Happen:**
- ❌ `cq-bronze` holding `4` nodes (`50%`) throughout `0s–32s` despite having `1/7th` the weight of `cq-gold`.
