# `st01-50pct-single-cq-quota-cap` — 50% Cluster Saturation Limited by Single ClusterQueue Quota

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~45s` vs. `~85s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `45.5%` (`~45s`) -> `47.6%` (`~85s`; target: `~47%–50% (50.0% theoretical: 640 / 1,280 TPU-s)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st01-50pct-single-cq-quota-cap --speedup 0.5 --namespace kueue-optimizer-chamber-st01 --port 16401`
<!-- chamber-length-warning:end -->

- **Category**: 1. Baseline Saturation & Accounting
- **Focus**: Single CQ quota ceiling (`16/32` TPUs = 50% of physical cluster) across 2 back-to-back waves
- **Run** (chamber `kueue-optimizer-chamber-st01`, API port `16401`, Prom `19048`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st01-50pct-single-cq-quota-cap --namespace kueue-optimizer-chamber-st01 --port 16401
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st02-100pct-full-cluster-saturation`](../st02-100pct-full-cluster-saturation/AGENTS.md) *(Quota Ceiling vs. Full Cluster Capacity Pair)* | `cq-half` nominal quota (`16` TPUs = `50%` of cluster) in `st01` vs. `cq-full` (`32` TPUs = `100%` of cluster) in `st02`. | `Sec 5.1 AVG` MUST be `~94%–100%` in BOTH `st01` (`16/16`) and `st02` (`32/32`), whereas `Sec 5.4 EFFECTIVE SAT` MUST drop by half from `~93%–100%` (`st02`) to `~47%–50%` (`st01`), proving `Sec 5.1` normalizes by CQ nominal quota while `Sec 5.4` normalizes by physical cluster capacity. |
| [`st16-multi-cq-isolated-no-cohort`](../st16-multi-cq-isolated-no-cohort/AGENTS.md) *(Single Quota-Capped CQ vs. Two Isolated CQs Equivalence Pair)* | Single `16`-TPU CQ (`st01`) vs. two isolated `16`-TPU CQs (`cq-alpha`, `cq-beta`, no cohort) where only `cq-alpha` receives load (`st16`). | Both runs execute the exact same 2 waves of 4 jobs (`40s` total) and MUST yield virtually identical `Sec 5.4 EFFECTIVE SAT ≈ 47%–50%` (`50.0%` theoretical) and `Sec 5.2 AVG ≈ 10s`. |

## Mechanics & Expected Metrics

- **Setup**: 8-node cluster (`32` TPUs total). Single `ClusterQueue` `cq-half` configured with `nominalQuota = 16` TPUs (`50%` of cluster) and no cohort. 8 single-node (`4`-TPU, `20s`) jobs arrive simultaneously at `t=0s`.
- **Expected Behavior**: Wave 1 (4 jobs = `16` TPUs) admits at `t=0s` and runs from `0s` to `20s` while 4 physical nodes sit completely idle due to the CQ quota ceiling. Wave 2 (remaining 4 jobs = `16` TPUs) waits `20s` in queue, admits at `t=20s`, and finishes at `t=40s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `94%–100% (16/16 TPUs)` |
| `5.2` Queue Wait Time | `P50 <=1s, AVG ~0.5*T_wave (~10s @1x)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~47%–50% (50.0% theoretical: 640 / 1,280 TPU-s)` |

**Checkpoints:**
- `Execution Summary`: `Workflows Submitted: 8/8`, `Workloads Status: ... finished=8`, `KWOK Pods Status: ... succeeded=8, failed=0`.
- `Section 5.1 (ClusterQueue: cq-half / All)`: `P50 = P90 = P99 = 100.00%`, `AVG ≈ 94%–100%` (`16 / 16` TPUs) because the CQ's own `16`-TPU quota is 100% full across both waves.
- `Section 5.2 (Wait Time)`: Exact 4+4 bimodal wave split (`<=1s: 4` from Wave 1, `~T_wave` for Wave 2 where `T_wave = 20s / speedup`): Prometheus `P50 <= 1.00s` (exact `4/8 = 50%` cumulative count at `le="1.0"`), while `AVG ≈ 0.5 * T_wave` (`~10s` at `1.0x`) and `P90 ≈ 0.9 * T_wave` (`~19s` at `1.0x`).
- `Section 5.3 (Evictions)`: `0` total evictions, `0` unique workloads evicted.
- `Section 5.4 (Effective Saturation)`: `8 jobs × 4 TPUs × T_wave` divided by `32 cluster TPUs × 2 * T_wave` → **`EFFECTIVE SAT ≈ 47%–50%`** (`50.0%` zero-overhead ceiling; ~`45.5%` in a `45s` run because wave-transition latency is a larger share of a short chamber), proving `Sec 5.1` (quota-relative = `100%`) and `Sec 5.4` (cluster-relative = `50%`) use their distinct denominators accurately.

**Must Not Happen:**
- ❌ `Section 5.4 EFFECTIVE SAT` MUST NOT report `100%` (which would mean dividing by CQ quota `16` instead of physical cluster capacity `32`).
- ❌ `Section 5.1 AVG` MUST NOT report `50%` (which would mean dividing CQ usage `16` by cluster capacity `32` instead of `cq-half` nominal quota `16`).
- ❌ Zero workloads may be preempted or fail (`Evictions == 0`, `failed == 0`).
