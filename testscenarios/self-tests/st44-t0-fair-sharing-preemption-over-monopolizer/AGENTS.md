# `st44-t0-fair-sharing-preemption-over-monopolizer` — Cohort Fair-Sharing Preemption (`1 : 1` Weights) Evicting **Exact 4** of 8 `t0` Monopolizer `PodGroup`s

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 9. Initial t0 Workloads — Reclaims, Limits & Fair Sharing
- **Focus**: Proves both (1) `t0` `PodGroup`s are preemptible via Fair Sharing and (2) `cq-team-a`'s remaining `16` `t0` TPUs anchor its DRS at `0.5` so `cq-team-b` (`6`-job demand) stops at **exact 4** evictions (`50/50` split)
- **Run** (chamber `kueue-optimizer-chamber-st44`, API port `16444`, Prom `19091`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st44-t0-fair-sharing-preemption-over-monopolizer --no-skip-initial-offset --namespace kueue-optimizer-chamber-st44 --port 16444
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st45-t0-no-fair-sharing-monopolizer-control`](../st45-t0-no-fair-sharing-monopolizer-control/AGENTS.md) *(Exact A/B Twin (`t0` Cohort Monopolizer With `1:1` Fair-Sharing Preemption `st44` vs. Without Preemption `st45`))* | `fairSharing.weight: '1'` + `reclaimWithinCohort: Any` (`st44`) vs. unweighted `reclaimWithinCohort: Never` (`st45`) against identical 8 `t0` monopolizer `PodGroup`s and 6 peer arrivals at `t=11s`. | In `st44`, Fair Sharing evicts **exact 4** (never `0` and never `6`) of `cq-team-a`'s `t0` `PodGroup`s so `cq-team-b` immediately gets its `16`-TPU (`50%`) share while 2 of `cq-team-b`'s 6 jobs wait; in `st45`, `0` evictions occur and all 6 peer jobs wait `~19s`. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `cohort-t0-fs` (`32` Cohort TPUs). `cq-team-a` (`nominalQuota=0, weight=1, reclaimWithinCohort=Any`) starts at `t0` with 8 `Admitted` `JobSet`s (`32/32` TPUs, `34s` remaining, `20s` restart). At `t=11s`, `cq-team-b` (`nominalQuota=0, weight=1, reclaimWithinCohort=Any`) submits **6** `JobSet`s (`24` TPUs = `75%` demand, `18s`).
- **Expected Behavior**: At `t=11s`, Preemption-Based Fair Sharing (`LessThanOrEqualToFinalShare`) evicts **exact 4** of `cq-team-a`'s `t0` `PodGroup`s (`16` TPUs = `50%` fair share — refusing to evict a 5th or 6th `t0` job because `cq-team-a` and `cq-team-b` have equal `1 : 1` weights). 4 of `cq-team-b`'s jobs admit immediately while its 5th & 6th jobs wait; the 4 evicted `init-ta-*` `JobSet`s are dynamically resubmitted and all 14 workloads complete.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Cohort ~85%–98% (100% -> 50/50 split)` |
| `5.2` Queue Wait Time | `4 arr-tb < 2.5s, 2 arr-tb ~18s` |
| `5.3` Evictions & Reclaims | `4 FairSharing evictions (never 6)` |
| `5.4` Effective Saturation | `~72%–90% (14 completed)` |

**Checkpoints:**
- `Execution Summary`: `Workflows Submitted: 10/10 [+4 preempted-t0 resubmit]`.
- `Section 5.3`: **`4`** evictions (`4` unique, `FairSharing` / cohort preemption) — strictly `4`, NEVER `6`.
- `Section 5.2`: 4 of `cq-team-b`'s jobs admit in `< 2.5s` while 2 wait `~18s`.
- `Section 5.4`: `Qualifying Workloads: 14 (completed=14 [14 pods])`, **`EFFECTIVE SAT ≈ 72%–90%`**.

**Must Not Happen:**
- ❌ `Section 5.3 Total Evictions == 0` (would mean Fair Sharing failed to preempt `t0` `PodGroup` monopolizers).
- ❌ `Section 5.3 Total Evictions == 6` (would mean `cq-team-a`'s surviving `t0` `PodGroup`s were missing from `DominantResourceShare` calculation).
