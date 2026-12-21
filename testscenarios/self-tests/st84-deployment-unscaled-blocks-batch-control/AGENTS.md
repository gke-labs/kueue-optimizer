# `st84-deployment-unscaled-blocks-batch-control` — Unscaled `8`-Replica `Deployment` Blocking Queued Batch `Job`s (Control Twin of st83)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 17. Deployment Scaling & Rolling Upgrades
- **Focus**: Direct A/B control twin of `st83` omitting `ScaleDown` updates: `srv-pool` holds `16/16` TPUs continuously, keeping both `batch-0` and `batch-1` `Unadmitted: 2` for the entire `34s` window
- **Run** (chamber `kueue-optimizer-chamber-st84`, API port `16484`, Prom `19131`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st84-deployment-unscaled-blocks-batch-control --duration 34s --namespace kueue-optimizer-chamber-st84 --port 16484
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st83-deployment-scale-down-unblocks-batch-and-zero`](../st83-deployment-scale-down-unblocks-batch-and-zero/AGENTS.md) *(Exact `Deployment` Scale-Down A/B Twin (Unscaled Control `st84` vs. `ScaleDown 8 -> 4 -> 0` `st83`))* | Omitting `ScaleDown` updates (`st84`) vs. applying `8 -> 4 -> 0` (`st83`). | Confirms `srv-pool`'s `8` long-running pods (`restartPolicy: Always`) never prematurely complete and permanently hold `16/16` TPUs until an explicit `ScaleDown` or `Deleted` event frees quota. |

## Mechanics & Expected Metrics

- **Setup**: Identical 4 nodes (`16` TPUs), `cq-dep-unscaled` (`16` TPUs), `srv-pool` (`replicas: 8`, `16` TPUs at `t=0s`), and `2` `4`-TPU batch `Job`s (`t=+2s`) as `st83`, omitting the `t=+10s` and `t=+26s` `ScaleDown` updates (`--duration 34s`).
- **Expected Behavior**: `srv-pool` occupies `16/16` TPUs (`100%`) across the full `34s` window (`withinClusterQueue: Never`), so `batch-0` and `batch-1` never admit (`pending=2`, `pods succeeded=0`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `95%–100% (16/16 TPUs steady)` |
| `5.2` Queue Wait Time | `p-std < 2.0s (8 serving; 2 batch unadmitted)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `92%–99% (active_at_end=8, Unadmitted=2)` |

**Checkpoints:**
- `Execution Summary`: `Workflows Submitted: 3/3`, `admitted=8, pending=2`, `pods running=8, succeeded=0`.
- `Section 5.1`: `cq-dep-unscaled` `google.com/tpu` stays at **`~95%–100%` (`16/16` TPUs)**.
- `Section 5.3`: **`0`** evictions.
- `Section 5.4`: `Qualifying Workloads: 8 (completed=0, active_at_end=8)`, `Unadmitted: 2 [4 pods]`, `EFFECTIVE SAT ≈ 92%–99%`.

**Must Not Happen:**
- ❌ Either `batch-0` or `batch-1` admitting while `srv-pool` holds `16/16` TPUs.
