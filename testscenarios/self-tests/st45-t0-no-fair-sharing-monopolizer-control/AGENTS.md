# `st45-t0-no-fair-sharing-monopolizer-control` — Zero-Nominal Cohort Monopolized at `t0` Without Fair-Sharing Preemption (`reclaimWithinCohort: Never` — Twin of st44)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 9. Initial t0 Workloads — Reclaims, Limits & Fair Sharing
- **Focus**: Direct A/B control twin of `st44` with `reclaimWithinCohort: Never`: `cq-hog`'s 8 `t0` `PodGroup`s hold `32/32` Cohort TPUs uninterrupted while all 6 `cq-victim` arrivals wait `~19s`
- **Run** (chamber `kueue-optimizer-chamber-st45`, API port `16445`, Prom `19092`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st45-t0-no-fair-sharing-monopolizer-control --no-skip-initial-offset --namespace kueue-optimizer-chamber-st45 --port 16445
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st44-t0-fair-sharing-preemption-over-monopolizer`](../st44-t0-fair-sharing-preemption-over-monopolizer/AGENTS.md) *(Exact A/B Twin (`t0` Monopolizer Control `st45` vs. `1:1` Fair-Sharing Preemption `st44`))* | `reclaimWithinCohort: Never` without weights (`st45`) vs. `1:1` Fair Sharing with `reclaimWithinCohort: Any` (`st44`). | `Sec 5.3 Evictions` flips from `0` (`st45`) to `4` (`st44`), proving `t0` `PodGroup`s participate in both Cohort quota blocking (`st45`) and DRS Fair-Sharing preemption (`st44`). |

## Mechanics & Expected Metrics

- **Setup**: Identical `32`-TPU zero-nominal Cohort, 8 `t0` `Admitted` `JobSet`s (`30s`), and 6 peer arrivals at `t=11s` (`18s`) as `st44`, changing `reclaimWithinCohort` from `Any` to `Never` (and omitting explicit weights).
- **Expected Behavior**: Zero `t0` `PodGroup`s are evicted (`Sec 5.3 = 0` vs `4` in `st44`). All 6 `arr-vic-*` jobs wait until `init-hog-*` finish at `t=30s` (`wait ≈ 19s`), then execute in `30s–48s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Cohort ~85%–93%` |
| `5.2` Queue Wait Time | `cq-victim waits ~18s–20s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~82%–92% (14 completed, Excluded: 0)` |

**Checkpoints:**
- `Section 5.2`: `arr-vic-*` wait **`~16s–21s`** (vs `< 2.5s` for the first 4 jobs in `st44`).
- `Section 5.3`: Strictly **`0`** evictions (vs `4` in `st44`).
- `Section 5.4`: `Qualifying Workloads: 14 (completed=14 [14 pods])`, `Excluded: 0`, **`EFFECTIVE SAT ≈ 82%–92%`** (`(32×30 + 24×18) / (32×48) = 1,392 / 1,536 = 90.6%`).

**Must Not Happen:**
- ❌ Any eviction (`Section 5.3 > 0`) when `reclaimWithinCohort: Never`.
- ❌ `arr-vic-*` admitting before `t=30s` while `init-hog-*` occupy `32/32` Cohort TPUs.
