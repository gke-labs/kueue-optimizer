# `st34-t0-multi-role-heterogeneous-podgroup` — Heterogeneous Multi-PodSet `t0` `PodGroup` (`1` CPU Coordinator + `4` TPU Workers per Workload)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 7. Initial t0 Workloads — Handling & Accounting
- **Focus**: Homogeneous-per-PodSet grouping (`resourceUsage % count == 0` Kueue `WorkloadWebhook` invariant) and multi-role `t0` quota/saturation math
- **Run** (chamber `kueue-optimizer-chamber-st34`, API port `16434`, Prom `19081`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st34-t0-multi-role-heterogeneous-podgroup --namespace kueue-optimizer-chamber-st34 --port 16434
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st29-multi-role-heterogeneous-jobset`](../st29-multi-role-heterogeneous-jobset/AGENTS.md) *(Bootstrapped `t0` Multi-Role `PodGroup` (`st34`) vs. Scheduled Multi-Role `JobSet` (`st29`) Pair)* | `st34` bootstraps the two `1 coord + 4 worker` JobSets at `t0` (`24s`) and queues `arr-mrole-after` (`16s`) behind them. | `st34` passes `WorkloadWebhook` validation (`2` PodSets per `t0` `PodGroup`), holds `arr-mrole-after` for `~24s`, and finishes `15` total pods (`3` workloads) cleanly. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU, `128`-CPU) cluster, `cq-t0-mrole` (`32` TPUs, `128` CPUs). At `t0`, 2 multi-role `Admitted` `JobSet`s (`init-mrole-0..1`, `24s` remaining) run `1` CPU `coord` pod (`0` TPUs, `4` CPUs) + `4` TPU `w` pods (`16` TPUs, `16` CPUs) each = `10` initial pods (`32/32` TPUs, `40/128` CPUs). At `t=0s`, 1 `NotAdmitted` multi-role `JobSet` (`arr-mrole-after`, `5` pods = `16` TPUs, `16s`) arrives.
- **Expected Behavior**: Both `init-mrole-*` `PodGroup` `Workload`s pass Kueue's `WorkloadWebhook` with 2 distinct `podSets` (`count=1` and `count=4`), hold `32/32` TPUs + `40/128` CPUs, block `arr-mrole-after` for `~24s`, and finish cleanly before `arr-mrole-after` runs `24s–40s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `tpu ~75%–82% (100% w1, 50% w2)` |
| `5.2` Queue Wait Time | `arr-mrole-after waits ~24s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `tpu ~75%–82% (3 workloads, 15 pods)` |

**Checkpoints:**
- `Execution Summary`: `Initial Kueue Workloads: 2 PodGroup(s) (10 pod(s))`, `Workflows Submitted: 1/1`, `KWOK Pods Status: ... succeeded=15, failed=0`.
- `Section 5.2`: `arr-mrole-after` waits **`~22s–26s`** behind the `32/32` TPU `t0` multi-role workloads.
- `Section 5.4`: `Qualifying Workloads: 3 (completed=3 [15 pods])`, `google.com/tpu` **`EFFECTIVE SAT ≈ 72%–82%`** (`(32×24 + 16×16) / (32×40) = 1,024 / 1,280 = 80.0%`).

**Must Not Happen:**
- ❌ Kueue `WorkloadWebhook` rejecting `init-mrole-*` with `resourceUsage is not a multiple of count` (would happen if `0`-TPU `coord` and `4`-TPU `w` pods were merged into one `count=5` PodSet with `16` TPUs).
