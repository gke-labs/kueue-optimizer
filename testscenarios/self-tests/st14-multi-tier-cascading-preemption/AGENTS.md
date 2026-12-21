# `st14-multi-tier-cascading-preemption` — 4-Tier Cascading Preemption Chain (`tier-1 -> tier-2 -> tier-3 -> tier-4`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 3. Intra-CQ Preemption Matrix
- **Focus**: Multi-wave cascading preemptions (`12` total evictions across 3 distinct priority transitions) and time-to-eviction histogram accuracy
- **Run** (chamber `kueue-optimizer-chamber-st14`, API port `16414`, Prom `19061`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st14-multi-tier-cascading-preemption --duration 42s --namespace kueue-optimizer-chamber-st14 --port 16414
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st12-preempt-within-cq-lower-priority`](../st12-preempt-within-cq-lower-priority/AGENTS.md) *(Multi-Tier 3-Cascade Preemption Chain (`st14`) vs. Single-Step Preemption (`st12`) Pair)* | 4 ascending priority tiers arriving every `7s` (`tier-1 -> tier-2 -> tier-3 -> tier-4`, `st14`) vs. a single `p-low -> p-high` step at `t=8s` (`st12`). | `Sec 5.3 Total Evictions` scales `3x` from `4` (`st12`) to `~12` (`3` cascades × `4` jobs in `st14`), while `Sec 5.4 EFFECTIVE SAT` drops to `~48%` (`st14`) as aborted intermediate tiers are excluded. |
| [`st15-preemption-badput-collapse-stress`](../st15-preemption-badput-collapse-stress/AGENTS.md) *(Cascading Mid-Life Preemptions (`st14`) vs. Late 87%-Complete Preemption Collapse (`st15`) Pair)* | Preemptions at `7s` intervals (`st14`) vs. simultaneous preemption of all 8 jobs at `t=26s` out of `30s` (`st15`). | Both scenarios keep raw `Sec 5.1` occupancy `>90%` while `Sec 5.4` accurately tracks uninterrupted goodput (`~48%` in `st14`, `~35%` in `st15`). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `withinClusterQueue: LowerPriority`. Four 4-job (`32`-TPU) waves arrive every `7s` with strictly ascending priority: `tier-1 (100)` at `t=0s`, `tier-2 (300)` at `t=7s`, `tier-3 (600)` at `t=14s`, `tier-4 (1000)` at `t=21s` (`18s` duration), evaluated over `--duration 42s`.
- **Expected Behavior**: `tier-1` runs `0s–7s` and gets evicted by `tier-2`; `tier-2` runs `7s–14s` and gets evicted by `tier-3`; `tier-3` runs `14s–21s` and gets evicted by `tier-4`; `tier-4` runs `21s–39s` to full completion.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `90%–99% (cluster busy all run)` |
| `5.2` Queue Wait Time | `tier-4 wait < 2.0s` |
| `5.3` Evictions & Reclaims | `~12 evictions (3 cascades x 4)` |
| `5.4` Effective Saturation | `~44%–54% (only tier-4 + active t=42s)` |

**Checkpoints:**
- `Section 5.3 (Total Evictions)`: **`~12` evictions** across `tier-1` (`4`), `tier-2` (`4`), and `tier-3` (`4`).
- `Section 3 Histogram (kueue_pods_ready_to_evicted_time_seconds)`: Tightly clustered around **`~7s`** (every preempted tier ran for `7s` before the next tier arrived).
- `Section 5.2`: `tier-4 (1000)` wait time `< 2.0s`.
- `Section 5.4`: Only `tier-4` (plus whichever `tier-3` jobs re-admit at `t=39s–42s` and remain active at `t=42s`) contributes to `EFFECTIVE SAT` (`~44%–54%`), while the `21s` (`0s–21s`) of preempted `tier-1/2/3` compute is accurately excluded as wasted badput.

**Must Not Happen:**
- ❌ `Section 5.4 EFFECTIVE SAT` reporting `95%–100%` (which would mean crediting the aborted `0s–21s` runs of `tier-1`, `tier-2`, and `tier-3` that were killed before completing).
