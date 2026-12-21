# `st16-multi-cq-isolated-no-cohort` — Multi-ClusterQueue Strict Quota Isolation Without a Cohort

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~45s` vs. `~85s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `45.5%` (`~45s`) -> `47.4%` (`~85s`; target: `~47%–50% (50.0% theoretical)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st16-multi-cq-isolated-no-cohort --speedup 0.5 --namespace kueue-optimizer-chamber-st16 --port 16416`
<!-- chamber-length-warning:end -->

- **Category**: 4. Multi-CQ & Cohort Borrowing/Reclaim
- **Focus**: Per-CQ breakdown in `Section 5.1` when `cq-alpha` is 200% overloaded and `cq-beta` is 0% idle with no shared Cohort
- **Run** (chamber `kueue-optimizer-chamber-st16`, API port `16416`, Prom `19063`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st16-multi-cq-isolated-no-cohort --namespace kueue-optimizer-chamber-st16 --port 16416
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st17-cohort-borrowing-idle-peer-no-reclaim`](../st17-cohort-borrowing-idle-peer-no-reclaim/AGENTS.md) *(Exact A/B Twin (Isolated Multi-CQ vs. Shared Cohort Borrowing))* | ONLY `cohortName: cohort-shared` is added on `cq-alpha` and `cq-beta` in `st17`; both CQs keep `16`-TPU nominal quota and identical 8 jobs in `cq-alpha` (`0` in `cq-beta`). | Adding the cohort flips `cq-alpha` `Sec 5.1` usage from `~100%` (`16/16` TPUs in `st16`) to `~200%` (`32/16` TPUs in `st17`), cuts total makespan in half, and doubles `Sec 5.4 EFFECTIVE SAT` from `~50%` (`st16`) to `~96%` (`st17`). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster partitioned into two standalone `ClusterQueue`s (`cq-alpha`: `16` TPUs, `cq-beta`: `16` TPUs, **no `cohortName`**). 8 jobs (`32` TPUs total, `20s` each) arrive in `cq-alpha`; `0` jobs arrive in `cq-beta`.
- **Expected Behavior**: Because `cq-alpha` and `cq-beta` do not belong to a cohort, `cq-alpha` CANNOT borrow a single TPU from idle `cq-beta`. `cq-alpha` runs 2 waves of 4 jobs (`16` TPUs) over `40s` while `cq-beta` sits at `0%`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `ClusterQueue: cq-alpha ~94%–100%, cq-beta 0%, All ~50%` |
| `5.2` Queue Wait Time | `P50 <=1s, AVG ~0.5*T_wave (~10s @1x)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~47%–50% (50.0% theoretical)` |

**Checkpoints:**
- `Section 5.1`: Named rows `ClusterQueue: cq-alpha` = **`94%–100%`** (`16/16` TPUs) and `ClusterQueue: cq-beta` = **`0.00%`** (`0/16` TPUs), alongside `ClusterQueue Quotas (All)` = **`~50%`** (`16/32` TPUs).
- `Section 5.2`: Exact 4+4 bimodal wave split (`<=1s: 4` for Wave 1, `~T_wave` for Wave 2 where `T_wave = 20s / speedup`): `P50 <= 1.00s`, `AVG ≈ 0.5 * T_wave` (`~10s` at `1.0x`), `P90 ≈ 0.9 * T_wave` — matching `st01` identically because zero borrowing occurs.
- `Section 5.4`: **`EFFECTIVE SAT ≈ 47%–50%`** (`50.0%` zero-overhead ceiling; ~`45.5%` in a `45s` run because of wave-transition latency).

**Must Not Happen:**
- ❌ `cq-alpha` using `> 16` TPUs (`> 100%` of its nominal quota) without a Cohort.
- ❌ `cq-beta` showing non-zero resource usage.
