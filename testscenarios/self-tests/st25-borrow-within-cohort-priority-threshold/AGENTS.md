# `st25-borrow-within-cohort-priority-threshold` — Classical Cohort Borrowing Preemption With `maxPriorityThreshold: 500` (`--no-fair-sharing`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~60s` vs. `~115s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.2` (scenario seconds): `AVG p-vip 1.4s, p-high 19.3s` (`~60s`) -> `AVG p-vip 0.7s, p-high 17.7s` (`~115s`; target: `p-vip < 3.0s vs p-high ~16s`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st25-borrow-within-cohort-priority-threshold --no-fair-sharing --speedup 0.5 --namespace kueue-optimizer-chamber-st25 --port 16425`
<!-- chamber-length-warning:end -->

- **Category**: 5. Fair Sharing & Priority Thresholds
- **Focus**: Tests Classical Preemption (`--no-fair-sharing`) `InCohortReclaimWhileBorrowing` + `maxPriorityThreshold: 500` ceiling across peer ClusterQueues
- **Run** (chamber `kueue-optimizer-chamber-st25`, API port `16425`, Prom `19072`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st25-borrow-within-cohort-priority-threshold --no-fair-sharing --namespace kueue-optimizer-chamber-st25 --port 16425
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st18-cohort-reclaim-on-lender-arrival`](../st18-cohort-reclaim-on-lender-arrival/AGENTS.md) *(Classical Priority-Threshold Cohort Preemption (`st25`) vs. Nominal Quota Reclaim (`st18`) Pair)* | In `st18`, `cq-lender` reclaims only its own `16` nominal TPUs (`InCohortReclamation = 4`); in `st25` (`--no-fair-sharing`), `cq-main` (`8` nominal TPUs + `16` shared Cohort TPUs) uses `borrowWithinCohort: {policy: LowerPriority, maxPriorityThreshold: 500}` to reclaim `8` nominal TPUs (`InCohortReclamation = 2`) AND preempt 2 `p-low (100 <= 500)` jobs while borrowing (`InCohortReclaimWhileBorrowing = 2`), while `maxPriorityThreshold: 500` protects `cq-peer`'s `p-mid (600 > 500)` jobs from borrowing preemption by `p-high (800)`. | `cq-main` reaches `P90/P99 = 200.00%` (`16/8` TPUs), `p-vip (900)` achieves `< 3.0s` wait (`4` jobs) while `p-high (800)` waits `~16s` (`2` jobs), and `p-mid (600)` suffers `0` evictions. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `cohort-thresh` (`16` shared Cohort TPUs + `cq-main`: `8` TPUs + `cq-peer`: `8` TPUs = `32` TPUs) configured with `borrowWithinCohort: {policy: LowerPriority, maxPriorityThreshold: 500}` under `--no-fair-sharing`. At `t=0s`, `cq-peer` starts 4 `p-mid (600 > 500)` + 4 `p-low (100 <= 500)` jobs (`32` TPUs = `400%` of `cq-peer` nominal, `28s`). At `t=8s`, `cq-main` submits 4 `p-vip (900)` jobs (`16` TPUs = `200%` of `cq-main` nominal, `18s`), followed at `t=10s` by 2 `p-high (800)` jobs (`8` TPUs, `18s`).
- **Expected Behavior**: At `t=8s`, `cq-main`'s first 2 `p-vip` jobs reclaim `cq-main`'s `8` nominal TPUs (`InCohortReclamation = 2`), AND its next 2 `p-vip` jobs borrow `8` shared Cohort TPUs (`cq-main = 200%`) by preempting `cq-peer`'s remaining 2 `p-low (100 <= 500)` jobs via **`InCohortReclaimWhileBorrowing = 2`**. At `t=10s`, `cq-main`'s 2 `p-high (800)` jobs attempt to borrow further (`24/8 = 300%`) against `cq-peer` (`16/8 = 200%`), but because `p-mid (600) > maxPriorityThreshold (500)`, `p-mid` is protected from preemption while `cq-main` borrows — forcing `p-high (800)` to wait `~16s` until `t=26s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cq-main P90/P99 = 200%, Cohort ~78%–88%` |
| `5.2` Queue Wait Time | `p-vip < 3.0s vs p-high ~16s` |
| `5.3` Evictions & Reclaims | `4 p-low evictions (2 Reclaim + 2 ReclaimWhileBorrowing), 0 p-mid` |
| `5.4` Effective Saturation | `~67%–75% (74.1% theoretical: 1,328 / 1,792 TPU-s)` |

**Checkpoints:**
- `Section 5.1 (ClusterQueue: cq-main)`: Reaches **`P90 / P99 = 200.00%`** (`16/8` TPUs = `8` nominal + `8` borrowed via preemption).
- `Section 5.2`: `p-vip (900)` wait `< 3.0s` across all 4 jobs, whereas `p-high (800)` waits `~15s–19s` behind threshold-protected `p-mid (600)`.
- `Section 5.3 (Evictions)`: **`4`** evictions of `p-low` (`2` `InCohortReclamation` + `2` `InCohortReclaimWhileBorrowing`) and **`0`** evictions of `p-mid`.
- `Section 5.4`: **`~67%–75%`**. The 4 evicted `p-low` jobs restart their full `28s` at `t=26s–28s`, so the makespan is `56s` and the ceiling is `1,328 / (32 × 56) = 74.1%`.

**Must Not Happen:**
- ❌ `cq-main` capped at `100%` (`8` TPUs) failing to emit `InCohortReclaimWhileBorrowing` against `p-low (100)`.
- ❌ Any `p-mid (600 > 500)` workload being evicted while `cq-main` is borrowing.
