# `st43-t0-borrowing-limit-enforced-with-initial-load` — Asymmetric `borrowingLimit: 12` vs. `lendingLimit: 8` Enforced on Top of `t0` Nominal Quota Load (`150%` Ceiling)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 9. Initial t0 Workloads — Reclaims, Limits & Fair Sharing
- **Focus**: Verifies `16` TPUs of `t0` nominal usage + `8` TPUs capped strictly by donor `lendingLimit: 8` (below `borrowingLimit: 12`) hit the exact `24`-TPU (`150.0%`) ceiling while keeping 2 nodes idle and 2 arrivals queued
- **Run** (chamber `kueue-optimizer-chamber-st43`, API port `16443`, Prom `19090`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st43-t0-borrowing-limit-enforced-with-initial-load --namespace kueue-optimizer-chamber-st43 --port 16443
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st20-borrowing-and-lending-limits-enforced`](../st20-borrowing-and-lending-limits-enforced/AGENTS.md) *(`t0`-Loaded `lendingLimit: 8` (`st43`, `borrowingLimit: 12`) vs. Fresh `borrowingLimit: 8` (`st20`, `lendingLimit: 12`) Pair)* | `st43` binds on `lendingLimit: 8` (`< borrowingLimit: 12`) with 4 `t0` `PodGroup`s pre-filling `cq-capped`'s `16` nominal TPUs before 4 arrivals submit at `t=0s`, whereas `st20` binds on `borrowingLimit: 8` (`< lendingLimit: 12`) with all 8 jobs submitted as `NotAdmitted` at `t=0s`. | Both enforce the exact `24`-TPU (`150.0%`) ceiling in `Sec 5.1` and yield `Sec 5.4 EFFECTIVE SAT ≈ 47%–50%` (`50.0%` theoretical; `2` arrivals admitted immediately + `2` queued `~22s` in `st43`), verifying independent enforcement of both `lendingLimit` and `borrowingLimit`. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `cohort-t0-lim`. `cq-capped` (`nominalQuota=16, borrowingLimit=12`); `cq-donor` (`nominalQuota=16, lendingLimit=8`, asymmetric so `lendingLimit=8` is strictly the binding cap). At `t0`, 4 `Admitted` `init-cap-*` jobs (`16` TPUs, `22s`) already fill `cq-capped`'s nominal quota. At `t=0s`, 4 `NotAdmitted` `arr-cap-*` jobs (`16` TPUs, `22s`) arrive.
- **Expected Behavior**: Kueue accounts for `init-cap-0..3`'s `16` TPUs, admits **only 2** of the 4 `arr-cap-*` arrivals at `t=0s` (`16 + 8 = 24` TPUs = `150.0%` of nominal, capped strictly by `cq-donor`'s `lendingLimit: 8` below `cq-capped`'s `borrowingLimit: 12`, leaving 2 nodes idle), queues the other 2 `arr-cap-*` jobs for `~22s`, and drains them in `22s–44s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cq-capped P90/P99 = 150.0% (24/16 TPUs)` |
| `5.2` Queue Wait Time | `2 jobs ~0s, 2 jobs ~22s (AVG ~11s)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~46%–52% (Wave 1: 75%, Wave 2: 25%)` |

**Checkpoints:**
- `Section 5.1 (cq-capped)`: Peak utilization hits **exact `150.0%`** (`24 / 16` TPUs) and NEVER reaches `175%` (`28 / 16`) or `200%` (`32 / 16`).
- `Section 5.2`: 2 immediate arrivals (`<= 1.0s`) + 2 queued arrivals (`~22s`), `AVG ≈ 10s–12s`.
- `Section 5.4`: `Qualifying Workloads: 8 (completed=8 [8 pods])`, **`EFFECTIVE SAT ≈ 46%–52%`** (`704 / 1,408 TPU-s = 50.0%`).

**Must Not Happen:**
- ❌ `cq-capped` admitting 3 or 4 `arr-cap-*` jobs at `t=0s` (`28` or `32` TPUs = `175%`–`200%`, which would happen if `lendingLimit: 8` were ignored in favor of `borrowingLimit: 12` or `init-cap-*`'s `16` TPUs were missing from `cq-capped` quota accounting).
