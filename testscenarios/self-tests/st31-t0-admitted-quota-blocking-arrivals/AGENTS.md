# `st31-t0-admitted-quota-blocking-arrivals` — Pre-Admitted `t0` Kueue `PodGroup` Workloads Holding Quota & Blocking New Arrivals

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 7. Initial t0 Workloads — Handling & Accounting
- **Focus**: Bootstraps 8 `t0`-admitted `PodGroup` `Workload`s (`32/32` TPUs) before CQ activation, jumps `+6s` to first arrival (`remaining = 20s`), and blocks 4 arriving jobs in Kueue until `t0` quota frees
- **Run** (chamber `kueue-optimizer-chamber-st31`, API port `16431`, Prom `19078`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st31-t0-admitted-quota-blocking-arrivals --namespace kueue-optimizer-chamber-st31 --port 16431
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st32-t0-mixed-kueue-workloads-and-infra-pods`](../st32-t0-mixed-kueue-workloads-and-infra-pods/AGENTS.md) *(Full-Quota `t0` Kueue `PodGroup`s (`st31`) vs. Hybrid `t0` `PodGroup`s + `infra-pods` (`st32`) Pair)* | `st31` fills `32/32` CQ TPUs with 8 `t0` Kueue `PodGroup`s (blocking 4 arrivals for `~20s`), whereas `st32` puts 2 pods in `infra-pods` (`8` TPUs) and 4 in `cq-hybrid` (`16/24` TPUs, admitting 2 arrivals immediately). | `Sec 5.2 AVG` drops from `~18s–20s` (`st31`, blocked behind full `t0` CQ quota) to `< 1.5s` (`st32`, `8` free CQ TPUs). |
| [`st01-50pct-single-cq-quota-cap`](../st01-50pct-single-cq-quota-cap/AGENTS.md) *(Bootstrapped `t0` Wave-1 Occupancy (`st31`) vs. Quota-Capped Two-Wave Run (`st01`) Pair)* | `st31` blocks Wave 2 behind 8 pre-admitted `t0` `PodGroup`s (`32/32` TPUs), whereas `st01` blocks Wave 2 behind a `16`-TPU CQ ceiling. | In `st31`, all 4 queued arrivals wait the full `~20s` Wave-1 remainder (`Sec 5.4 ≈ 75%` across 12 total workloads vs. `~50%` in `st01`). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `cq-t0-cap` (`32` TPUs). At `t=0s`, 8 `Admitted` `JobSet`s (`init-js-00..07`, `deletionTime = 26s`) occupy all 8 nodes (`32/32` TPUs). At `t=6s`, 4 `NotAdmitted` `JobSet`s (`arr-js-00..03`, `16` TPUs, `20s`) arrive.
- **Expected Behavior**: `kueue-optimizer testrunner` jumps `+6s` to `t=6s` (adjusting `init-js-*` remaining runtime to `26 - 6 = 20s`), bootstraps all 8 as pre-admitted `PodGroup` `Workload`s (`Initial Kueue Workloads: 8 PodGroup(s) (8 pod(s))`, `Initial Infra Pods: 0`), and activates `cq-t0-cap` at `32/32` TPUs. All 4 `arr-js-*` arrivals are held `Pending` in Kueue for `~20s` (never admitted prematurely onto full nodes), then run from `wall=20s` to `wall=40s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~70%–78% (100% w1, 50% w2)` |
| `5.2` Queue Wait Time | `AVG ~18s–20s (blocked by t0 quota)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~70%–77% (12 completed workloads)` |

**Checkpoints:**
- `Execution Summary`: `Initial Kueue Workloads: 8 PodGroup(s) (8 pod(s))`, `Initial Infra Pods: 0`, `Workflows Submitted: 4/4`, `Workloads Status: ... finished=12`, `KWOK Pods Status: ... succeeded=12, pending=0, failed=0`.
- `Section 5.1 (cq-t0-cap)`: `AVG ≈ 70%–78%` (`32/32 = 100%` during `0s–20s`, `16/32 = 50%` during `20s–40s`, theoretical mean `75.0%`).
- `Section 5.2 (Wait Time)`: `AVG ≈ 17s–21s` across the 4 arriving workloads (proving `t0` `PodGroup`s genuinely held `32/32` CQ quota).
- `Section 5.3 (Evictions)`: `0`.
- `Section 5.4 (Effective Saturation)`: `Qualifying Workloads: 12 (completed=12 [12 pods])` with `Initial Infra Pods` absent (`0`) and **`EFFECTIVE SAT ≈ 70%–77%`** (`960 / 1,280 TPU-s = 75.0%`).

**Must Not Happen:**
- ❌ `Section 5.2 AVG < 3s` (the pre-Option-1 bug where `t0` pods went to `infra-pods` with zero `Workload`s, letting Kueue admit `arr-js-*` at `wall=0s` into node scheduling collisions).
- ❌ `Initial Infra Pods > 0` when all 8 `t0` pods belong to Kueue-admitted workloads.
