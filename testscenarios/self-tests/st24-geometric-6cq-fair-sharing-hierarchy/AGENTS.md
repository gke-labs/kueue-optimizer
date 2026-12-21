# `st24-geometric-6cq-fair-sharing-hierarchy` — Heavy 6-ClusterQueue Geometric Fair-Sharing Hierarchy (`Weights 1, 2, 4, 8, 16, 32`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~50s` vs. `~95s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `65.3%` (`~50s`) -> `70.0%` (`~95s`; target: `~68%–80% (2,160 TPU-s work)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st24-geometric-6cq-fair-sharing-hierarchy --speedup 0.5 --namespace kueue-optimizer-chamber-st24 --port 16424`
<!-- chamber-length-warning:end -->

- **Category**: 5. Fair Sharing & Priority Thresholds
- **Focus**: Multi-queue DRF stress test across 6 simultaneously backlogged ClusterQueues spanning a 32x weight range
- **Run** (chamber `kueue-optimizer-chamber-st24`, API port `16424`, Prom `19071`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st24-geometric-6cq-fair-sharing-hierarchy --namespace kueue-optimizer-chamber-st24 --port 16424
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st23-heavy-asymmetric-fair-sharing-7-to-1`](../st23-heavy-asymmetric-fair-sharing-7-to-1/AGENTS.md) *(6-CQ Geometric Hierarchy (`st24`) vs. 2-CQ `7:1` Baseline (`st23`) Pair)* | 6 CQs (`cq-geo-0..5`, weights `1, 2, 4, 8, 16, 32`, `36` jobs on `16` nodes) vs. 2 CQs (`weights 7, 1`, `20` jobs on `8` nodes). | All 6 `cq-geo-*` queues appear in `Sec 1` & `Sec 5.1`, completion order follows descending weight (`32 -> 16 -> 8 -> 4 -> 2 -> 1`), and `Sec 5.4 EFFECTIVE SAT` lands at `~75%` (`2,160 / 2,880 TPU-s`). |

## Mechanics & Expected Metrics

- **Setup**: 16-node (`64`-TPU) cluster, `cohort-geo6` (`64` Cohort TPUs). Six ClusterQueues `cq-geo-0` .. `cq-geo-5` with geometric weights `1, 2, 4, 8, 16, 32` each submit 6 single-node (`4`-TPU, `15s`) jobs simultaneously at `t=0s` (`36` jobs = `144` TPUs = `2.25` cluster waves).
- **Expected Behavior**: Highest-weight queues (`cq-geo-5` weight `32`: `6` jobs, `cq-geo-4` weight `16`: `6` jobs, `cq-geo-3` weight `8`: `3` jobs, `cq-geo-2` weight `4`: `1` job = `16` nodes) saturate Wave 1 (`0s–15s`), medium/lower weights (`cq-geo-3`, `cq-geo-2`, `cq-geo-1`, `cq-geo-0`) fill all 16 nodes in Wave 2 (`15s–30s`), and the remaining 4 lowest-weight jobs (`cq-geo-0`, `cq-geo-1`) drain in Wave 3 (`30s–45s`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Cohort P50=100%, AVG ~70%–86%` |
| `5.2` Queue Wait Time | `Wait inversely proportional to weight` |
| `5.3` Evictions & Reclaims | `0 steady-state (<= 6 t=0s convergence FairSharing)` |
| `5.4` Effective Saturation | `~68%–80% (2,160 TPU-s work)` |

**Checkpoints:**
- `Section 1 Gauge`: All 6 `cq-geo-*` queues appear in `kueue_cluster_queue_status{status='active'} = 1` and `kueue_cluster_queue_weighted_share`.
- `Section 5.1 (Cohort: cohort-geo6)`: `P50 = 100.00%`, `AVG ≈ 70%–86%` across the 3-wave drain (`100%` in Waves 1 & 2, `25%` in final 4-job tail Wave 3).
- `Section 5.4 (Effective Saturation)`: **`~68%–80%`** (`36 × 4 × 15 = 2,160 TPU-s` over `~46s–49s × 64 TPUs`; `75.0%` ideal zero-overhead theoretical).

**Must Not Happen:**
- ❌ `cq-geo-0` (`weight 1`) completing all 6 jobs ahead of `cq-geo-5` (`weight 32`).
- ❌ Any of the 6 CQs missing from `Section 1` or `Section 5.1` tables.
