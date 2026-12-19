# `st02-100pct-full-cluster-saturation` — 100% Full Cluster Saturation in a Single Immediate Wave

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 1. Baseline Saturation & Accounting
- **Focus**: Full `32/32` TPU saturation with zero queueing delay and zero evictions
- **Run** (chamber `kueue-optimizer-chamber-st02`, API port `16402`, Prom `19049`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st02-100pct-full-cluster-saturation --namespace kueue-optimizer-chamber-st02 --port 16402
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st01-50pct-single-cq-quota-cap`](../st01-50pct-single-cq-quota-cap/AGENTS.md) *(Linear Saturation Scaling Ladder (`100%` vs. `50%`))* | `32`-TPU full-cluster quota (`st02`) vs. `16`-TPU half-cluster quota (`st01`). | `Sec 5.4(st02) / Sec 5.4(st01) ≈ 2.0x` (`~96%` vs. `~50%`) with `0` evictions in both. |
| [`st03-25pct-light-underloaded-cluster`](../st03-25pct-light-underloaded-cluster/AGENTS.md) *(Linear Saturation Scaling Ladder (`100%` vs. `25%`))* | `8` single-node jobs (`32` TPUs, `st02`) vs. `2` single-node jobs (`8` TPUs, `st03`) under the same unrestricted `32`-TPU quota. | `Sec 5.4(st02) / Sec 5.4(st03) ≈ 4.0x` (`~96%` vs. `~24%`) and `Sec 5.1(st02) / Sec 5.1(st03) ≈ 4.0x`. |

## Mechanics & Expected Metrics

- **Setup**: 8-node cluster (`32` TPUs). Single `ClusterQueue` `cq-full` with full `32`-TPU quota. 8 single-node (`4`-TPU, `35s`) workloads submitted at `t=0s`.
- **Expected Behavior**: All 8 workloads admit immediately at `t=0s`, occupy all 8 nodes (`32/32` TPUs) continuously for `35s`, and finish together at `t=35s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `94%–100% (32/32 TPUs)` |
| `5.2` Queue Wait Time | `< 1.0s (immediate)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `93%–100%` |

**Checkpoints:**
- `Section 5.1 (cq-full)`: `P50 = P90 = P99 = 100%` and `AVG ≈ 94%–100%` (`32 / 32` TPUs; the first `~2s` of the run are sampled before Kueue has published the first admissions).
- `Section 5.2 (Wait Time)`: `P50 < 0.5s`, `P99 < 1.5s` (pure controller admission latency).
- `Section 5.3 (Evictions)`: `0`.
- `Section 5.4 (Effective Saturation)`: `8 × 4 × 35 = 1,120 TPU-s` over `~35s` → **`EFFECTIVE SAT ≈ 93%–100%`** (`COMPLETED ONLY ≈ 93%–100%`, `ACTIVE AT END = 0.00%`).

**Must Not Happen:**
- ❌ `EFFECTIVE SAT` exceeding `100.00%` (would indicate wall-clock evaluation window under-measurement or duplicate pod counting).
- ❌ Any workload waiting in `kueue_pending_workloads` after initial admission cycle.
