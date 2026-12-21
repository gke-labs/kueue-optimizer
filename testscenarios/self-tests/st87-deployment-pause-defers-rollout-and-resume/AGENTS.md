# `st87-deployment-pause-defers-rollout-and-resume` — `Deployment` Pause (`spec.paused: true`) Deferring `1 -> 4` TPU Upgrade Until Resume

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 18. Deployment Pauses, `t0` Status & Lifecycle
- **Focus**: Verifies `Paused` (`t=+8s`) freezes `Deployment` rollout when a `1 -> 4` TPU/pod `Upgrade` arrives at `t=+11s` (keeping usage at `3/16` TPUs across `t=0..24s`), and `Resumed` (`spec.paused: false` via Server-Side Apply at `t=+24s`) triggers the `12`-TPU rollout
- **Run** (chamber `kueue-optimizer-chamber-st87`, API port `16487`, Prom `19134`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st87-deployment-pause-defers-rollout-and-resume --duration 40s --namespace kueue-optimizer-chamber-st87 --port 16487
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st88-deployment-unpaused-immediate-rollout-control`](../st88-deployment-unpaused-immediate-rollout-control/AGENTS.md) *(Exact `Deployment` Pause/Resume A/B Twin (`Paused` at `t=+8s` + `Resumed` at `t=+24s` `st87` vs. Immediate Unpaused Upgrade `st88`))* | Wrapping the `t=+11s` `1 -> 4` TPU/pod `Upgrade` in `Paused` (`t=+8s`) and `Resumed` (`t=+24s`) in `st87` vs. unpaused rollout at `t=+11s` in `st88`. | Both admit `6` total replica `Workload`s (`3` `v1` + `3` `v2`), but deferring rollout by `13s` in `st87` keeps `Sec 5.1 AVG` (`~41%` vs. `~59%`) and `Sec 5.4 EFFECTIVE SAT` (`~36%–45%` vs. `~54%–63%`) strictly lower than `st88`. |

## Mechanics & Expected Metrics

- **Setup**: 4 nodes (`16` TPUs), `cq-dep-paused` (`16` TPUs), `--duration 40s`. `embed-svc` (`replicas: 3`, `1` TPU/pod = `3` TPUs) starts at `t=0s`, pauses at `t=+8s`, upgrades template to `4` TPUs/pod (`12` TPUs) at `t=+11s` while paused, and resumes at `t=+24s`.
- **Expected Behavior**: During `t=0..24s`, `embed-svc` consumes only `3/16` TPUs (`18.75%`) because `spec.paused: true` blocks `deployment-controller` from rolling out the `t=+11s` `4`-TPU template. At `t=+24s`, `spec.paused: false` unblocks the rollout, jumping quota usage to `12/16` TPUs (`75%`) for `t=24..40s` (`AVG ≈ 35%–46%`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `18.75% (t=0..24s) -> 75% (t=24..40s, AVG ~41%)` |
| `5.2` Queue Wait Time | `p-std < 2.5s (6 total admitted: 3 v1 + 3 v2)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `36%–45% (completed=3 v1 + active_at_end=3 v2)` |

**Checkpoints:**
- `Section 1 (kueue_admitted_workloads_total)`: **`6`** admitted replica `Workload`s (`3` `1`-TPU `v1` + `3` `4`-TPU `v2`).
- `Section 5.1`: `cq-dep-paused` `google.com/tpu` stays at `18.75%` (`3/16`) until `t=24s`, then jumps to `75%` (`12/16`, **`AVG ≈ 35%–46%`**).
- `Section 5.3`: **`0`** evictions.
- `Section 5.4`: `Qualifying Workloads: 6 (completed=3, active_at_end=3)`, `EFFECTIVE SAT ≈ 36%–45%` (strictly lower than `st88`'s `~54%–63%`).

**Must Not Happen:**
- ❌ Rolling out `4`-TPU pods at `t=+11s` while `spec.paused: true`.
- ❌ Server-Side Apply failing to clear `spec.paused` back to `false` at `t=+24s` (leaving usage stuck at `3` TPUs).
