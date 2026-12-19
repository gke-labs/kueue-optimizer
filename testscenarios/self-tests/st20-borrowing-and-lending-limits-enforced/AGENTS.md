# `st20-borrowing-and-lending-limits-enforced` — Explicit Asymmetric `borrowingLimit: 8` vs. `lendingLimit: 12` Cap Verification

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~50s` vs. `~90s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `45.7%` (`~50s`) -> `47.6%` (`~90s`; target: `~47%–50% (50.0% theoretical; Wave 1: 75%, Wave 2: 25%)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st20-borrowing-and-lending-limits-enforced --speedup 0.5 --namespace kueue-optimizer-chamber-st20 --port 16420`
<!-- chamber-length-warning:end -->

- **Category**: 4. Multi-CQ & Cohort Borrowing/Reclaim
- **Focus**: Verifies `cq-capped` stops at exact `borrowingLimit: 8` (`16 + 8 = 24` TPUs = `150%` of nominal) even though `cq-donor` permits `lendingLimit: 12`
- **Run** (chamber `kueue-optimizer-chamber-st20`, API port `16420`, Prom `19067`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st20-borrowing-and-lending-limits-enforced --namespace kueue-optimizer-chamber-st20 --port 16420
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st43-t0-borrowing-limit-enforced-with-initial-load`](../st43-t0-borrowing-limit-enforced-with-initial-load/AGENTS.md) *(Greenfield `borrowingLimit: 8` (`st20`, `lendingLimit: 12`) vs. `t0`-Occupied `lendingLimit: 8` (`st43`, `borrowingLimit: 12`) Pair)* | `st20` binds on `borrowingLimit: 8` (`< lendingLimit: 12`) with 8 `NotAdmitted` jobs at `t=0s`, whereas `st43` binds on `lendingLimit: 8` (`< borrowingLimit: 12`) with 4 `t0` `Admitted` jobs (`16` nominal TPUs) + 4 `NotAdmitted` jobs at `t=0s`. | Both runs cap `cq-capped` at **exact `150.0%` (`24/16` TPUs)** in Wave 1 (`6` concurrent jobs = `4` `t0` + `2` arriving in `st43`), leaving 2 nodes idle and 2 jobs queued, proving independent enforcement of both `borrowingLimit` and `lendingLimit`. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `cohort-limits`. `cq-capped` has `nominalQuota=16, borrowingLimit=8`; `cq-donor` has `nominalQuota=16, lendingLimit=12` (asymmetric so `borrowingLimit=8` is strictly the binding cap). 8 single-node (`4`-TPU, `22s`) jobs submitted to `cq-capped` at `t=0s`; `0` jobs in `cq-donor`.
- **Expected Behavior**: Wave 1 admits **6 jobs** (`24` TPUs = `16` nominal + `8` borrowed = `150%` of nominal quota) because `cq-capped`'s `borrowingLimit: 8` binds strictly below `cq-donor`'s `lendingLimit: 12`, leaving 2 physical nodes (`8` TPUs) idle and keeping 2 jobs queued for `22s`. Wave 2 runs those last 2 jobs (`8` TPUs) from `22s` to `44s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cq-capped P90/P99 = 150.0% (24/16 TPUs)` |
| `5.2` Queue Wait Time | `6 jobs ~0s, 2 jobs ~22s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~47%–50% (50.0% theoretical; Wave 1: 75%, Wave 2: 25%)` |

**Checkpoints:**
- `Section 5.1 (cq-capped)`: Peak utilization hits **exact `150.0%`** (`24 / 16` TPUs) during Wave 1 and never exceeds `150%`.
- `Section 5.4 (Effective Saturation)`: `8 × 4 × 22 = 704 TPU-s` over `44s × 32 = 1,408 TPU-s` → **`EFFECTIVE SAT ≈ 47%–50%`** (Wave 1 = `75%`, Wave 2 = `25%`, average = `50%`).

**Must Not Happen:**
- ❌ `cq-capped` utilization exceeding `150%` (`> 24` TPUs) in `Section 5.1` (would mean `borrowingLimit: 8` was ignored in favor of `lendingLimit: 12`).
