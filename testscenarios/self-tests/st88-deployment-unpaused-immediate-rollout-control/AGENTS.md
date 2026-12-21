# `st88-deployment-unpaused-immediate-rollout-control` — Unpaused `Deployment` Immediate `1 -> 4` TPU Upgrade at `t=+11s` (Control Twin of st87)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 18. Deployment Pauses, `t0` Status & Lifecycle
- **Focus**: Direct A/B control twin of `st87` omitting `Paused`/`Resumed`: the `t=+11s` `1 -> 4` TPU/pod `Upgrade` rolls out `13s` earlier (`t=11s` vs. `t=24s`), lifting time-weighted TPU utilization and `Section 5.4` saturation by `~16–20pp`
- **Run** (chamber `kueue-optimizer-chamber-st88`, API port `16488`, Prom `19135`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st88-deployment-unpaused-immediate-rollout-control --duration 40s --namespace kueue-optimizer-chamber-st88 --port 16488
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st87-deployment-pause-defers-rollout-and-resume`](../st87-deployment-pause-defers-rollout-and-resume/AGENTS.md) *(Exact `Deployment` Pause/Resume A/B Twin (Immediate Unpaused Upgrade `st88` vs. Paused/Resumed Rollout `st87`))* | Immediate rollout at `t=+11s` (`st88`) vs. paused rollout until `t=+24s` (`st87`). | `Sec 5.4 EFFECTIVE SAT` rises by `~16–20pp` in `st88` because `3 x 4` TPU `v2` pods run for `~29s` (`t=11..40s`) instead of `~16s` (`t=24..40s`). |

## Mechanics & Expected Metrics

- **Setup**: Identical 4 nodes (`16` TPUs), `cq-dep-unpaused` (`16` TPUs), `embed-svc` (`replicas: 3`, `1` TPU/pod at `t=0s`), and `4`-TPU/pod `Upgrade` at `t=+11s` as `st87`, omitting the `t=+8s` `Paused` and `t=+24s` `Resumed` events (`--duration 40s`).
- **Expected Behavior**: At `t=+11s`, `embed-svc` immediately rolls from `3 x 1` TPU (`18.75%`) to `3 x 4` TPUs (`12/16 = 75%`) and runs at `12` TPUs for `~29s` (`t=11..40s`) instead of `~16s` (`t=24..40s` in `st87`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `18.75% (t=0..11s) -> 75% (t=11..40s, AVG ~59%)` |
| `5.2` Queue Wait Time | `p-std < 2.5s (6 total admitted: 3 v1 + 3 v2)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `54%–63% (completed=3 v1 + active_at_end=3 v2)` |

**Checkpoints:**
- `Section 1 (kueue_admitted_workloads_total)`: **`6`** admitted replica `Workload`s (`3` `v1` + `3` `v2`).
- `Section 5.1`: `cq-dep-unpaused` `google.com/tpu` jumps to `75%` (`12/16`) at `t=+11s` (**`AVG ≈ 54%–65%`** > `st87` `~35%–46%`).
- `Section 5.3`: **`0`** evictions.
- `Section 5.4`: `Qualifying Workloads: 6 (completed=3, active_at_end=3)`, `EFFECTIVE SAT ≈ 54%–63%` (`+16–20pp` above `st87`).

**Must Not Happen:**
- ❌ `Section 5.4 EFFECTIVE SAT` in `st88` being lower than or equal to paused `st87`.
