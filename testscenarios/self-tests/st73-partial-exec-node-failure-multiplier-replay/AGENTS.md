# `st73-partial-exec-node-failure-multiplier-replay` — Node-Failure Interrupted TAS Workloads (`PartialExecution = 7s`, `missingDurationMultiplier = 2.5`) Replayed Alongside `FullExecution` Peers

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 15. Interrupted-Workload Recording, Multiplier & True-Length Replay
- **Focus**: Schema `interruptionReason: 'NodeFailure'` + `missingDurationMultiplier: 2.5` scaling interrupted TAS `JobSet`s from `7.0s -> 17.5s` while leaving `FullExecution = 14.0s` peer `JobSet`s untouched
- **Run** (chamber `kueue-optimizer-chamber-st73`, API port `16473`, Prom `19120`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st73-partial-exec-node-failure-multiplier-replay --namespace kueue-optimizer-chamber-st73 --port 16473
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st71-partial-exec-preempted-multiplier-replay`](../st71-partial-exec-preempted-multiplier-replay/AGENTS.md) *(Schema `NodeFailure` `missingDurationMultiplier` + `FullExecution` Mix (`st73`) vs. CLI `Preempted` Multiplier (`st71`))* | `NodeFailure` `PartialExecution` (`7s * 2.5 = 17.5s`) mixed with `FullExecution` (`14s`) peers (`st73`) vs. all-`Preempted` `PartialExecution` (`8s * 2.5 = 20s`, `st71`). | In `st73`, `FullExecution` peers stay at exact `14.0s` while `NodeFailure` interrupted jobs expand to `17.5s` (`> 7.0s`). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) 7-level TAS cluster with 4 `2`-node (`8`-TPU, `2x2x2-id`) `JobSet`s at `t=0s`: `js-nf-interrupted-0..1` have ONLY `PartialExecution` (`7.0s`, `interruptionReason='NodeFailure'`, `missingDurationMultiplier=2.5`), while `js-full-peer-0..1` have `FullExecution` (`14.0s`).
- **Expected Behavior**: On the healthy replay cluster, `js-nf-interrupted-0..1` run for **`7.0s * 2.5 = 17.5s`** (`> 7.0s`), while `js-full-peer-0..1` run for their exact **`14.0s`** `FullExecution` duration.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~86%–96%` |
| `5.2` Queue Wait Time | `< 1.5s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~84%–95% (90.0% theoretical)` |

**Checkpoints:**
- `Pre-Run Outline`: `Execution Durations: min=14.0s, max=17.5s` (`2 PartialExecution-only [NodeFailure=2]`).
- `Section 5.3`: `0` evictions on healthy replay cluster.
- `Section 5.4`: **`EFFECTIVE SAT ≈ 84%–95%`** (`(2*14 + 2*17.5) / (4*17.5) = 63 / 70 = 90.0%`).

**Must Not Happen:**
- ❌ `missingDurationMultiplier` altering `FullExecution` workloads (`js-full-peer-0..1` must stay `14.0s`).
- ❌ `js-nf-interrupted-0..1` terminating at `7.0s`.
