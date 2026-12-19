# `st17-cohort-borrowing-idle-peer-no-reclaim` — 100% Cohort Borrowing From Idle Sister ClusterQueue (`200%` of Nominal Quota — Twin of st16)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 4. Multi-CQ & Cohort Borrowing/Reclaim
- **Focus**: Direct A/B twin of `st16` adding `cohortName: cohort-shared`: verifies `cq-alpha` reports `200%` of nominal quota while Cohort and Cluster report `100%`
- **Run** (chamber `kueue-optimizer-chamber-st17`, API port `16417`, Prom `19064`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st17-cohort-borrowing-idle-peer-no-reclaim --namespace kueue-optimizer-chamber-st17 --port 16417
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st16-multi-cq-isolated-no-cohort`](../st16-multi-cq-isolated-no-cohort/AGENTS.md) *(Exact A/B Twin (Full Cohort Borrowing `200%` vs. Strict No-Cohort Isolation `100%`))* | Shared `cohort-shared` (`st17`) vs. standalone CQs with no cohort (`st16`). | `cq-alpha` in `Sec 5.1` MUST report `~200%` (`32/16` nominal TPUs — never clamped to `100%`), while `Sec 5.4` reports `~96%` (`32/32` physical cluster TPUs — never `200%`). |
| [`st20-borrowing-and-lending-limits-enforced`](../st20-borrowing-and-lending-limits-enforced/AGENTS.md) *(Unrestricted Borrowing (`200%` in `st17`) vs. Capped `borrowingLimit` (`150%` in `st20`) Pair)* | No `borrowingLimit` (`st17` borrows all `+16` TPUs -> `32/16 = 200%`) vs. `borrowingLimit: 8` (`st20` borrows max `+8` TPUs -> `24/16 = 150%`). | `cq` peak utilization in `Sec 5.1` steps down from `200.0%` (`st17`) to exact `150.0%` (`st20`) to `100.0%` (`st16`). |

## Mechanics & Expected Metrics

- **Setup**: Identical two `16`-TPU CQs (`cq-alpha`, `cq-beta`) as `st16`, now joined in `cohort-shared`. 8 jobs (`32` TPUs total, `30s`) arrive in `cq-alpha` at `t=0s`; `0` jobs in `cq-beta`.
- **Expected Behavior**: `cq-alpha` immediately uses its own `16` nominal TPUs PLUS borrows all `16` idle TPUs from `cq-beta` (`32` TPUs total), admitting all 8 jobs at `t=0s` in a single `30s` wave with zero waiting and zero evictions.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cq-alpha ~200%, Cohort ~100%` |
| `5.2` Queue Wait Time | `< 1.0s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `93%–100%` |

**Checkpoints:**
- `Section 5.1`: `cq-alpha` = **`~190%–200%`** (`32 / 16` nominal TPUs — proves `Section 5.1` does NOT falsely clamp individual borrowing CQs at `100%`), `cq-beta` = **`0.00%`**, and `Cohort: cohort-shared` / `ClusterQueue Quotas (All)` = **`~94%–100%`** (`32 / 32` TPUs).
- `Section 5.2`: `< 1.0s` (all 8 jobs admit immediately).
- `Section 5.4`: **`EFFECTIVE SAT ≈ 93%–100%`** (double `st16`'s `50%`).

**Must Not Happen:**
- ❌ `Section 5.1` clamping `cq-alpha` at `100%` when it is actively borrowing `32/16` TPUs (`200%`).
- ❌ `Section 5.4` exceeding `100%` (`200%` is per-CQ nominal ratio only; physical cluster saturation is `32/32 = 100%`).
