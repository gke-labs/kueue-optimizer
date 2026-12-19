# `st21-no-fair-sharing-fcfs-hogging` — Zero-Nominal Shared Pool Without Fair Sharing (First-Mover Monopolization, `--no-fair-sharing`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~50s` vs. `~95s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `73.3%` (`~50s`) -> `76.9%` (`~95s`; target: `~75%–81% (80.4% theoretical: 1,184 / 1,472 TPU-s)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st21-no-fair-sharing-fcfs-hogging --speedup 0.5 --namespace kueue-optimizer-chamber-st21 --port 16421`
<!-- chamber-length-warning:end -->

- **Category**: 5. Fair Sharing & Priority Thresholds
- **Focus**: Baseline control for `st22`: global Fair Sharing disabled (`Configuration` omitting `fairSharing` + `--no-fair-sharing`) on a shared `32`-TPU Cohort pool (`0` CQ nominal quotas, `reclaimWithinCohort: Never`)
- **Run** (chamber `kueue-optimizer-chamber-st21`, API port `16421`, Prom `19068`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st21-no-fair-sharing-fcfs-hogging --no-fair-sharing --namespace kueue-optimizer-chamber-st21 --port 16421
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st22-equal-fair-sharing-50-50-split`](../st22-equal-fair-sharing-50-50-split/AGENTS.md) *(No Fair Sharing (`st21`, `--no-fair-sharing`) vs. Equal `1:1` Fair Sharing (`st22`) Pair)* | Global Fair Sharing disabled via declarative `Configuration` + `--no-fair-sharing` (`reclaimWithinCohort: Never` in `st21`) vs. global Fair Sharing enabled with `fairSharing: {weight: '1'}` and `reclaimWithinCohort: Any` on both CQs (`st22`). | In `st21`, first-mover `cq-hog` monopolizes `32/32` TPUs while `cq-victim` waits `~24s`; in `st22`, both teams split the `32`-TPU pool `50/50` (`16` vs. `16` TPUs) across every wave. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster with global Fair Sharing disabled (`kind: Configuration` omitting `fairSharing` + `--no-fair-sharing`). All `32` TPUs live on `Cohort: cohort-nofs`; both `cq-hog` and `cq-victim` have `nominalQuota: 0` and `reclaimWithinCohort: Never`. `cq-hog` submits 8 jobs (`32` TPUs, `28s`) at `t=0s`; `cq-victim` submits 4 jobs (`16` TPUs, `18s`) at `t=4s`.
- **Expected Behavior**: `kueue-optimizer testrunner` deploys `kueue-controller-manager` with Fair Sharing disabled. `cq-hog` grabs 100% of the shared `32`-TPU cohort pool at `t=0s`. When `cq-victim` arrives at `t=4s`, both disabled Fair Sharing and `reclaimWithinCohort: Never` prevent cohort preemption, so `cq-victim` waits (`0` TPUs) for `24s` until `cq-hog` finishes at `t=28s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Cohort ~75%–80% (80.4% ceiling)` |
| `5.2` Queue Wait Time | `cq-victim waits ~24s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~75%–81% (80.4% theoretical: 1,184 / 1,472 TPU-s)` |

**Checkpoints:**
- `Section 5.1 (Cohort: cohort-nofs)`: `AVG ≈ 75%–80%` (`80.4%` ceiling: `32/32` from `0s–28s`, `16/32` from `28s–46s`).
- `Section 5.2`: `cq-victim` jobs wait **`~24s`** while `cq-hog` jobs wait `~0s`.
- `Section 5.3`: **`0`** evictions.

**Must Not Happen:**
- ❌ `cq-victim` preempting `cq-hog` when global Fair Sharing is disabled and both CQs have `0` nominal quota and `reclaimWithinCohort: Never`.
