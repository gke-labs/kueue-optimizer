# `st15-preemption-badput-collapse-stress` — Adversarial Late-Preemption Goodput Collapse (`Sec 5.1 ≈ 98%` vs `Sec 5.4 ≈ 35%`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 3. Intra-CQ Preemption Matrix
- **Focus**: Stress-tests the gap between raw quota occupancy (`Sec 5.1`) and uninterrupted effective saturation (`Sec 5.4`)
- **Run** (chamber `kueue-optimizer-chamber-st15`, API port `16415`, Prom `19062`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st15-preemption-badput-collapse-stress --duration 41s --namespace kueue-optimizer-chamber-st15 --port 16415
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st39-t0-late-preemption-badput-accounting`](../st39-t0-late-preemption-badput-accounting/AGENTS.md) *(Scheduled Late-Preemption Badput (`st15`) vs. `t0` `PodGroup` Late-Preemption Badput (`st39`) Pair)* | `st15` kills 8 scheduled `t=0s` batch JobSets at `t=26s`, whereas `st39` kills 8 bootstrapped `t0` `PodGroup`s at `t=24s` (triggering GC + resubmission). | Both runs expose `~55–60pp` badput gap (`Sec 5.1 ≈ 93%–99%` vs. `Sec 5.4 ≈ 32%–41%`), `8` evictions, and `Excluded: 8` (`Unadmitted: 0`). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `withinClusterQueue: LowerPriority`. 8 `p-batch (100)` jobs (`30s` duration) occupy `100%` of the cluster from `t=0s` to `t=26s` (`87%` done), when 8 `p-urgent (1000)` jobs (`14s` duration) arrive at `t=26s`, preempt ALL 8 batch jobs, and finish at `t=40s` (window cut at `--duration 41s`).
- **Expected Behavior**: For `26s` out of `41s` (`63%` of wall-clock time), the cluster runs work that is killed right before completion. Only the 8 `p-urgent` jobs (`14s / 41s ≈ 34%` of wall-clock time) complete uninterrupted.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `93%–99% (raw occupancy)` |
| `5.2` Queue Wait Time | `p-urgent wait < 1.5s` |
| `5.3` Evictions & Reclaims | `8 evictions` |
| `5.4` Effective Saturation | `~32%–40% (~60pp badput gap)` |

**Checkpoints:**
- `Section 5.1 (cq-badput)`: **`AVG ≈ 93%–99%`** (Kueue quota was allocated nearly 100% of the time).
- `Section 5.3 (Evictions)`: **`8`** evictions.
- `Section 5.4 (Effective Saturation)`: **`EFFECTIVE SAT ≈ 32%–40%`** (`448 / 1,312 TPU-s`), creating an intentional **`~55–60 percentage-point` gap** below `Section 5.1` that flags severe preemption badput.

**Must Not Happen:**
- ❌ `Section 5.4` exceeding `45%` when evaluated with `--duration 41s` (would mean evicted workloads leaked into completed/active goodput).
