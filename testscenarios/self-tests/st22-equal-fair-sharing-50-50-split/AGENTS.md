# `st22-equal-fair-sharing-50-50-split` — Equal-Weight (`1 : 1`) Cohort Fair Sharing Convergence Under Heavy Dual Backlog

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~55s` vs. `~100s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `87.4%` (`~55s`) -> `93.9%` (`~100s`; target: `90%–99%`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st22-equal-fair-sharing-50-50-split --speedup 0.5 --namespace kueue-optimizer-chamber-st22 --port 16422`
<!-- chamber-length-warning:end -->

- **Category**: 5. Fair Sharing & Priority Thresholds
- **Focus**: Equal `fairSharing.weight: '1'` across `cq-team-a` and `cq-team-b` splitting `32` Cohort TPUs symmetrically (`16` vs `16`)
- **Run** (chamber `kueue-optimizer-chamber-st22`, API port `16422`, Prom `19069`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st22-equal-fair-sharing-50-50-split --namespace kueue-optimizer-chamber-st22 --port 16422
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st23-heavy-asymmetric-fair-sharing-7-to-1`](../st23-heavy-asymmetric-fair-sharing-7-to-1/AGENTS.md) *(Symmetric `1:1` (`st22`) vs. Heavy Asymmetric `7:1` (`st23`) Fair-Sharing Pair)* | Weight ratio changes from `1 : 1` (`4` nodes vs. `4` nodes in `st22`) to `7 : 1` (`7` nodes vs. `1` node in `st23`). | Active workload split across the two CQs shifts from `4 : 4` (`st22`) to `7 : 1` (`28` TPUs vs. `4` TPUs in `st23`) while keeping total Cohort utilization `~85%–100%`. |
| [`st44-t0-fair-sharing-preemption-over-monopolizer`](../st44-t0-fair-sharing-preemption-over-monopolizer/AGENTS.md) *(Simultaneous `1:1` Fair Sharing (`st22`) vs. Preemptive `1:1` Fair Sharing Over `t0` Monopolizer (`st44`) Pair)* | `st22` submits dual backlogs at `t=0s` (`0` evictions), whereas `st44` starts `cq-team-a` at `32/32` TPUs at `t0` and arrives `cq-team-b` at `t=11s` (`4` FairSharing evictions). | Both converge to the exact `50/50` (`16` vs. `16` TPUs) Cohort split. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `cohort-fs-eq` (`32` Cohort TPUs). `cq-team-a` (`weight: 1`) and `cq-team-b` (`weight: 1`) each submit 12 single-node (`4`-TPU, `16s`) jobs simultaneously at `t=0s` (24 jobs = `96` TPUs = 3 full cluster waves).
- **Expected Behavior**: Across all 3 waves (`0s–48s`), Kueue DRF fair sharing allocates `16` TPUs (`4` nodes) to `cq-team-a` and `16` TPUs (`4` nodes) to `cq-team-b` in every wave, producing balanced wait-time distributions and `kueue_cluster_queue_weighted_share` values.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Cohort 92%–100% (50/50 split)` |
| `5.2` Queue Wait Time | `Symmetric across both CQs (AVG ~16s)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `90%–99%` |

**Checkpoints:**
- `Section 1 Gauge (kueue_cluster_queue_weighted_share)`: `cq-team-a` and `cq-team-b` report balanced `AVG` weighted share.
- `Section 5.1 (Cohort: cohort-fs-eq)`: **`92%–100%`** (`32/32` TPUs full across all 3 waves).
- `Section 5.4 (Effective Saturation)`: **`90%–99%`** (all 24 jobs complete in `~48s`).

**Must Not Happen:**
- ❌ Severe starvation of either team (one team taking `>75%` of cluster capacity across the run despite identical weights and simultaneous arrivals).
