# `st03-25pct-light-underloaded-cluster` — 25% Under-Saturated Cluster with Unrestricted Queue Quota

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 1. Baseline Saturation & Accounting
- **Focus**: Demand-limited (not quota-limited) 25% cluster utilization (`8/32` TPUs)
- **Run** (chamber `kueue-optimizer-chamber-st03`, API port `16403`, Prom `19050`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st03-25pct-light-underloaded-cluster --namespace kueue-optimizer-chamber-st03 --port 16403
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st02-100pct-full-cluster-saturation`](../st02-100pct-full-cluster-saturation/AGENTS.md) *(Demand-Limited `25%` vs. Full `100%` Baseline Pair)* | Submitted job count (`2` vs. `8` single-node `35s` jobs) with identical `32`-TPU cluster and CQ quota. | In both `st03` and `st02`, `\|Sec 5.1 AVG - Sec 5.4 EFFECTIVE SAT\| <= 4%`, confirming agreement between Prometheus quota gauges and snapshot-based saturation when `quota == cluster_capacity` and `evictions == 0`. |
| [`st01-50pct-single-cq-quota-cap`](../st01-50pct-single-cq-quota-cap/AGENTS.md) *(Demand-Limited (`st03`) vs. Quota-Limited (`st01`) Contrast Pair)* | `st03` has `32`-TPU quota with `8`-TPU demand (`Sec 5.1 ≈ Sec 5.4 ≈ 25%`); `st01` has `16`-TPU quota with `32`-TPU demand (`Sec 5.1 ≈ 100%`, `Sec 5.4 ≈ 50%`). | Cross-examining `st03` vs. `st01` verifies whether an idle cluster is starved of incoming demand (`Sec 5.1` low) or bottlenecked by CQ quota configuration (`Sec 5.1 ≈ 100%` while `Sec 5.4` low). |

## Mechanics & Expected Metrics

- **Setup**: 8-node cluster (`32` TPUs) and unrestricted `cq-light` (`32`-TPU quota), but only 2 single-node (`4`-TPU, `35s`) workloads submitted at `t=0s`.
- **Expected Behavior**: Both jobs admit immediately (`8/32` TPUs used) while 6 nodes (`24` TPUs) remain idle throughout the `35s` run.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `23%–26% (8/32 TPUs)` |
| `5.2` Queue Wait Time | `< 1.0s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `23%–25%` |

**Checkpoints:**
- `Section 5.1 (cq-light)`: `AVG ≈ 23%–26%` (`8 / 32` TPUs).
- `Section 5.2 (Wait Time)`: `< 1.0s`.
- `Section 5.3 (Evictions)`: `0`.
- `Section 5.4 (Effective Saturation)`: **`EFFECTIVE SAT ≈ 23%–25%`** (`280 / 1,120 TPU-s`), matching `Section 5.1` within `~2%`.

**Must Not Happen:**
- ❌ Discrepancy `|Sec 5.1 AVG - Sec 5.4 EFFECTIVE SAT| > 3%` when CQ quota equals full cluster capacity and zero evictions occurred.
