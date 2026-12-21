# `st83-deployment-scale-down-unblocks-batch-and-zero` — `Deployment` Scale-Down (`8 -> 4 -> 0`) Unblocking Batch `Job`s & Scale-to-Zero

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 17. Deployment Scaling & Rolling Upgrades
- **Focus**: Verifies `ScaleDown` (`8 -> 4` at `t=+10s`) releases `8` TPUs of `ClusterQueue` quota so `2` queued `4`-TPU batch `Job`s admit and complete, followed by full scale-to-zero (`4 -> 0` at `t=+26s`) crediting all `8` retired serving replicas + `2` batch `Job`s in `Section 5.4`
- **Run** (chamber `kueue-optimizer-chamber-st83`, API port `16483`, Prom `19130`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st83-deployment-scale-down-unblocks-batch-and-zero --duration 34s --namespace kueue-optimizer-chamber-st83 --port 16483
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st84-deployment-unscaled-blocks-batch-control`](../st84-deployment-unscaled-blocks-batch-control/AGENTS.md) *(Exact `Deployment` Scale-Down A/B Twin (`ScaleDown 8 -> 4 -> 0` `st83` vs. Unscaled `8`-Replica Blocker `st84`))* | Replaying post-`t0` `ScaleDown` updates (`8 -> 4` at `t=+10s`, `4 -> 0` at `t=+26s` in `st83`) vs. omitting `ScaleDown` updates (`st84`) on identical `srv-pool` + `2` `4`-TPU batch `Job`s. | `st83` unblocks both `batch-0` and `batch-1` at `t=+10s` (`pods succeeded=4`, `Unadmitted=0`) and scales cleanly to `0` at `t=+26s` (`completed=10, active_at_end=0`), whereas `st84` starves both batch `Job`s (`pods succeeded=0`, `Unadmitted=2`, `active_at_end=8`). |

## Mechanics & Expected Metrics

- **Setup**: 4 nodes (`16` TPUs), `cq-dep-scaledown` (`16` TPUs), `--duration 34s`. `srv-pool` (`replicas: 8`, `2` TPUs/pod = `16` TPUs) saturates quota at `t=0s`; `batch-0` & `batch-1` (`4` TPUs each, `8s`) queue at `t=+2s`; `srv-pool` scales `8 -> 4` at `t=+10s` and `4 -> 0` at `t=+26s`.
- **Expected Behavior**: `batch-0` and `batch-1` stay queued (`t=2..10s`) while `srv-pool` holds `16/16` TPUs. At `t=+10s`, `ScaleDown 8 -> 4` terminates `4` serving pods (`8` TPUs freed), unblocking both batch `Job`s (`wait ≈ 8s–10.5s`, finishing at `~t=19s`). At `t=+26s`, `ScaleDown 4 -> 0` retires the last `4` serving pods (`replicas: 0` preserved, never coerced to `1`), and replay completes cleanly with `10` completed Qualifying Workloads (`8` retired serving + `2` batch).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `100% (t=0..19s) -> 50% (t=19..26s) -> 0%` |
| `5.2` Queue Wait Time | `batch wait ~8s–11s (10 total admitted)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `75%–92% (completed=10, active_at_end=0)` |

**Checkpoints:**
- `Execution Summary`: `Workflows Submitted: 3/3`, `pods running=0, succeeded=4` (`batch-0`, `batch-1`).
- `Section 5.2`: `p-std` records `10` admitted workloads (`8` initial `t=0s` serving replicas + `2` batch `Job`s waiting `~8s–11s`).
- `Section 5.3`: **`0`** evictions (clean `ScaleDown` retirement is NOT counted as Kueue eviction/badput).
- `Section 5.4`: `Qualifying Workloads: 10 (completed=10 [12 pods], active_at_end=0 [0 pods])`, `Excluded: 0`, `Unadmitted: 0`.

**Must Not Happen:**
- ❌ Coercing `replicas: 0` to `1` (`pods running` at end MUST be `0`).
- ❌ Dropping retired `srv-pool` replicas from `Section 5.4` or misclassifying clean scale-down as `Excluded (Interrupted)`.
