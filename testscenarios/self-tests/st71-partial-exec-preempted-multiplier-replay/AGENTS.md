# `st71-partial-exec-preempted-multiplier-replay` — Preemption-Interrupted Workloads (`PartialExecution = 8s` Only) Replayed With `--interrupted-duration-multiplier 2.5` (`20s`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 15. Interrupted-Workload Recording, Multiplier & True-Length Replay
- **Focus**: Workloads scraped from admission to preemption (`PartialExecution = 8.0s`, no `FullExecution`) replayed without preemption using `--interrupted-duration-multiplier 2.5` so each runs for `20.0s` (`> 8.0s` interrupted recording)
- **Run** (chamber `kueue-optimizer-chamber-st71`, API port `16471`, Prom `19118`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st71-partial-exec-preempted-multiplier-replay --interrupted-duration-multiplier 2.5 --namespace kueue-optimizer-chamber-st71 --port 16471
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st72-partial-exec-preempted-true-length-override`](../st72-partial-exec-preempted-true-length-override/AGENTS.md) *(Exact Interrupted-Workload Replay A/B Twin (`--interrupted-duration-multiplier 2.5` `st71` vs. Explicit True-Length Override `st72`))* | Uniform `2.5x` multiplier (`8s -> 20s` in `st71`) vs. schema `trueDurationSeconds: 16s` + CLI `--interrupted-duration-override ...=24s` (`st72`) on the exact same `8.0s` preempted `PartialExecution`-only trace. | Both replay strictly longer than the `8.0s` interrupted recording (`20s` uniform in `st71`, `Sec 5.4 ≈ 95%`; `16s` + `24s` two-tier in `st72`, `Sec 5.4 ≈ 83%`). |

## Mechanics & Expected Metrics

- **Setup**: 4-node (`16`-TPU) cluster where 4 `1`-node (`4`-TPU) `JobSet`s (`js-preempted-rec-0..3`) have ONLY `Admitted` (`t=0s`) + `PartialExecution` (`endTime=8s`, `executionDurationSeconds=8.0`, `interruptionReason='Preempted'`, no `FullExecution`, no pod annotation fallback). Replayed with `--interrupted-duration-multiplier 2.5`.
- **Expected Behavior**: Because `FullExecution` is absent and no preemption occurs during replay, `kueue-optimizer testrunner` multiplies each job's observed `8.0s` partial duration by `2.5x` -> **`20.0s`** (`> 8.0s`). All 4 `JobSet`s run uninterrupted for `20s` across all `16` TPUs.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~92%–100% (16/16 TPUs for 20s)` |
| `5.2` Queue Wait Time | `< 1.5s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~90%–100% (20s > 8s partial)` |

**Checkpoints:**
- `Pre-Run Outline`: Reports `4 PartialExecution-only [Preempted=4] -> replay policy: CLI multiplier 2.5x` and `Execution Durations: min=20.0s, max=20.0s`.
- `Wall-Clock Duration`: **`~20s–23s`** (strictly longer than the `8s` interrupted recording!).
- `Section 5.4`: **`EFFECTIVE SAT ≈ 90%–100%`** over the `~20s` run (`4` completed).
- `cluster-scraper`: Records `FullExecution ≈ 20s` (`> 8s`) for all 4 jobs.

**Must Not Happen:**
- ❌ Workloads terminating after only `8s` (`<= interrupted recording`) when replayed without preemption.
- ❌ Workloads falling back to `30s` default instead of `8.0s * 2.5 = 20.0s`.
