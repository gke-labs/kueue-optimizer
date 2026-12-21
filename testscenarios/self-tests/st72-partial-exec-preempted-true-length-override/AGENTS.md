# `st72-partial-exec-preempted-true-length-override` — Preemption-Interrupted Workloads Replayed With Schema `trueDurationSeconds` & CLI `--interrupted-duration-override` (Twin of st71)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 15. Interrupted-Workload Recording, Multiplier & True-Length Replay
- **Focus**: Direct A/B twin of `st71`: explicit true lengths via schema `trueDurationSeconds` (`16s` on `js-0..1`) and CLI `--interrupted-duration-override js-preempted-rec-2=24s,js-preempted-rec-3=24s` (`> 8s` interrupted recording)
- **Run** (chamber `kueue-optimizer-chamber-st72`, API port `16472`, Prom `19119`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st72-partial-exec-preempted-true-length-override --interrupted-duration-override js-preempted-rec-2=24s,js-preempted-rec-3=24s --namespace kueue-optimizer-chamber-st72 --port 16472
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st71-partial-exec-preempted-multiplier-replay`](../st71-partial-exec-preempted-multiplier-replay/AGENTS.md) *(Exact Interrupted-Workload Replay A/B Twin (True-Length Override `st72` vs. Multiplier `st71`))* | Per-workload `trueDurationSeconds` (`16s`) + CLI `--interrupted-duration-override` (`24s`) in `st72` vs. `--interrupted-duration-multiplier 2.5` (`20s`) in `st71`. | Outline & live `cluster-scraper` confirm `min=16s, max=24s` in `st72` vs. `min=20s, max=20s` in `st71`. |

## Mechanics & Expected Metrics

- **Setup**: Identical 4-node (`16`-TPU) cluster and `8.0s` `PartialExecution`-only `JobSet`s as `st71`. `execution-time.json` carries `trueDurationSeconds: 16.0` on `js-0..1` and `22.0` on `js-2..3`, while CLI `--interrupted-duration-override` overrides `js-2..3` to `24s`.
- **Expected Behavior**: `js-preempted-rec-0..1` run for exact **`16.0s`** (from schema `trueDurationSeconds`), while `js-preempted-rec-2..3` run for exact **`24.0s`** (CLI override taking highest precedence over schema `22.0s`), creating a clean two-step (`16s` -> `24s`) completion profile (`avg = 20s`, `~83%` cluster saturation over `24s`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~80%–90% (16 TPUs 0-16s, 8 TPUs 16-24s)` |
| `5.2` Queue Wait Time | `< 1.5s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~78%–88% (83.3% theoretical)` |

**Checkpoints:**
- `Pre-Run Outline`: `Execution Durations: min=16.0s, max=24.0s` (`avg=20.0s`, strictly `> 8.0s` partial).
- `Section 5.4`: **`EFFECTIVE SAT ≈ 78%–88%`** (`(2*16 + 2*24) / (4*24) = 80 / 96 = 83.3%`, vs `~95%` uniform `20s` in `st71`).
- `cluster-scraper`: Records `FullExecution ≈ 16s` for `js-0..1` and `FullExecution ≈ 24s` for `js-2..3`.

**Must Not Happen:**
- ❌ CLI `--interrupted-duration-override` failing to override `js-2..3` or affecting `js-0..1`.
- ❌ Any workload replaying for `<= 8.0s`.
