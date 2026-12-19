# `st09-multi-priority-non-preemptive-ordering` — Multi-Priority Queue Reordering Without Preemption (`withinClusterQueue: Never`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~60s` vs. `~110s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `85.8%` (`~60s`) -> `92.2%` (`~110s`; target: `92%–99%`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st09-multi-priority-non-preemptive-ordering --speedup 0.5 --namespace kueue-optimizer-chamber-st09 --port 16409`
<!-- chamber-length-warning:end -->

- **Category**: 2. Queueing, Backfill & Topology
- **Focus**: Per-priority wait-time breakdown in `Section 5.2` when `withinClusterQueue: Never`
- **Run** (chamber `kueue-optimizer-chamber-st09`, API port `16409`, Prom `19056`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st09-multi-priority-non-preemptive-ordering --namespace kueue-optimizer-chamber-st09 --port 16409
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st08-single-priority-deep-backlog-waves`](../st08-single-priority-deep-backlog-waves/AGENTS.md) *(Multi-Priority Non-Preemptive Reordering (`st09`) vs. Single-Priority Staircase (`st08`) Pair)* | Introduces `WorkloadPriorityClass` tiers arriving in reverse priority order while keeping `withinClusterQueue: Never`. | `Sec 5.3 Evictions` MUST remain `0` (matching `st08`), while `Sec 5.2` proves `p-critical (1000)` (`wait ~11s`) overtakes both `p-high (500)` (`wait ~24s`) and queued `p-low (50)` (`wait ~37s`). |
| [`st12-preempt-within-cq-lower-priority`](../st12-preempt-within-cq-lower-priority/AGENTS.md) *(Non-Preemptive Queue Reordering (`st09`) vs. Active Intra-CQ Preemption (`st12`) Pair)* | `withinClusterQueue: Never` (`st09`) vs. `withinClusterQueue: LowerPriority` (`st12`). | In `st09`, high-priority jobs wait for the running `t=0` wave to finish naturally (`wait ~11s`, `0` evictions); in `st12`, high-priority jobs evict running low-priority incumbents immediately (`wait < 2s`, `4` evictions). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `withinClusterQueue: Never`. Initial wave of 4 `p-low (50)` jobs (`15s`) occupies `32/32` TPUs at `t=0s`. While full, 4 `p-low (50)` arrive at `t=2s`, 4 `p-high (500)` arrive at `t=3s`, and 4 `p-critical (1000)` arrive at `t=4s`.
- **Expected Behavior**: Zero running `t=0` jobs are preempted (`withinClusterQueue: Never`). When the initial wave finishes at `t=15s`, `p-critical (1000)` jumps ahead of `p-high` and `p-low` (`wait ≈ 11s`), followed by `p-high (500)` at `t=27s` (`wait ≈ 24s`), and finally the queued `p-low (50)` jobs at `t=39s` (`wait ≈ 37s`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `93%–100%` |
| `5.2` Queue Wait Time | `Wait(p-critical)<Wait(p-high)<Wait(p-low,queued)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `92%–99%` |

**Checkpoints:**
- `Section 5.2 (Wait Time per Priority)`: Strict monotonic ordering: **`Wait(p-critical) ≈ 11s < Wait(p-high) ≈ 24s`**, and queued `p-low` finishes last (`AVG(p-low) ≈ 18.5s` across 4 immediate + 4 `~37s` queued jobs).
- `Section 5.3 (Evictions)`: Strictly **`0`** (non-preemptive queue reordering only).
- `Section 5.4 (Effective Saturation)`: **`~92%–99%`** (100% uninterrupted execution across all 4 waves, zero wasted work).

**Must Not Happen:**
- ❌ Any eviction (`Section 5.3 > 0`) when `withinClusterQueue == Never`.
- ❌ Queued `p-low` jobs admitting ahead of `p-critical` or `p-high` after `t=15s`.
