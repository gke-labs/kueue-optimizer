# `st39-t0-late-preemption-badput-accounting` — Adversarial Late Preemption of `t0` `PodGroup`s (`Sec 5.1 ≈ 97%` vs `Sec 5.4 ≈ 36%`, `Excluded: 8`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 8. Initial t0 Workloads — Preemption & TAS
- **Focus**: Verifies aborted `t0` `PodGroup` compute (`0s–24s`) is excluded from `Sec 5.4` goodput and pending resubmitted workflows classify under `Excluded (preempted/reclaimed/failed): 8`
- **Run** (chamber `kueue-optimizer-chamber-st39`, API port `16439`, Prom `19086`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st39-t0-late-preemption-badput-accounting --no-skip-initial-offset --duration 38s --namespace kueue-optimizer-chamber-st39 --port 16439
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st15-preemption-badput-collapse-stress`](../st15-preemption-badput-collapse-stress/AGENTS.md) *(`t0` Late-Preemption Badput Collapse (`st39`) vs. Scheduled Late-Preemption Badput Collapse (`st15`) Pair)* | 8 `t0` `PodGroup` victims killed at `t=24s` (`--duration 38s`, `st39`) vs. 8 scheduled `JobSet` victims killed at `t=26s` (`--duration 41s`, `st15`). | Both report `Sec 5.1 ≈ 93%–99%`, `Sec 5.3 = 8` evictions, `Sec 5.4 EFFECTIVE SAT ≈ 31%–41%` (`~55–60pp` badput gap), and `Excluded: 8` (`Unadmitted: 0`). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `withinClusterQueue: LowerPriority`. At `t0`, 8 `p-batch (100)` `Admitted` `JobSet`s (`32s` remaining) occupy `32/32` TPUs. At `t=24s`, 8 `p-urgent (1000)` `JobSet`s (`18s` duration) arrive and preempt ALL 8 `t0` `PodGroup`s; window ends at `--duration 38s` while `arr-urgent-*` are actively running (`14s` elapsed) and all 8 resubmitted `init-victim-*` sit queued.
- **Expected Behavior**: All 8 `t0` `PodGroup`s are killed at `t=24s` (`8` evictions) and GC'd; `kueue-optimizer testrunner` resubmits all 8 `init-victim-*` `JobSet`s (`kueue-optimizer.gke.io/preempted-t0-resubmit: 'true'`). At `t=38s`, `Section 5.4` credits ONLY the `~14s` of uninterrupted `arr-urgent-*` execution (`14/38 ≈ 36.8%`) and reports `Excluded (preempted/reclaimed/failed): 8 [8 pods] | Unadmitted: 0`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `92%–99% (raw occupancy)` |
| `5.2` Queue Wait Time | `p-urgent wait < 2.0s` |
| `5.3` Evictions & Reclaims | `8 evictions` |
| `5.4` Effective Saturation | `~31%–41% (Excluded: 8, Unadmitted: 0)` |

**Checkpoints:**
- `Section 5.1 (cq-t0-badput)`: **`AVG ≈ 92%–99%`**.
- `Section 5.3`: **`8`** evictions (`InClusterQueue = 8`, `priority_class=p-batch`).
- `Section 5.4`: **`EFFECTIVE SAT ≈ 31%–41%`** (`ACTIVE AT END ≈ 31%–41%`, `COMPLETED ONLY = 0.00%`), `Excluded (preempted/reclaimed/failed): 8 [8 pods]`, `Unadmitted: 0`.

**Must Not Happen:**
- ❌ `Section 5.4` exceeding `46%` (would mean preempted `t0` `PodGroup` runtime leaked into goodput).
- ❌ Resubmitted `init-victim-*` workloads misreported as `Unadmitted: 8` (`Excluded: 0`) despite having been preempted at `t=24s`.
