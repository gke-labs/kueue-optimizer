# `st08-single-priority-deep-backlog-waves` — Deterministic 4-Wave Backlog Wait-Time Staircase (`0s, 12s, 24s, 36s`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~55s` vs. `~105s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.2` (scenario seconds): `AVG 21.7s` (`~55s`) -> `AVG 19.8s` (`~105s`; target: `AVG ~18s, P90 ~36s`)
> - `Section 5.4`: `85.0%` (`~55s`) -> `91.8%` (`~105s`; target: `91%–99%`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st08-single-priority-deep-backlog-waves --speedup 0.5 --namespace kueue-optimizer-chamber-st08 --port 16408`
<!-- chamber-length-warning:end -->

- **Category**: 2. Queueing, Backfill & Topology
- **Focus**: Histogram percentile accuracy (`P50`, `P90`, `P99`, `AVG`) in Section 5.2 across 4 discrete admission waves
- **Run** (chamber `kueue-optimizer-chamber-st08`, API port `16408`, Prom `19055`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st08-single-priority-deep-backlog-waves --namespace kueue-optimizer-chamber-st08 --port 16408
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st09-multi-priority-non-preemptive-ordering`](../st09-multi-priority-non-preemptive-ordering/AGENTS.md) *(Single-Priority FIFO Waves (`st08`) vs. Multi-Priority Reordered Waves (`st09`) Pair)* | All 16 jobs share `p-standard (100)` in `st08`, whereas queued waves in `st09` carry ascending priorities `p-low (50)`, `p-high (500)`, `p-critical (1000)` in reverse arrival order. | Both scenarios maintain `Sec 5.4 ≈ 91%–99%` and `Sec 5.3 Evictions == 0`, while `Sec 5.2` displays a single row (`AVG ~18s`, `P90 ~36s`) in `st08` vs. 3 priority rows ordered `Wait(p-critical) < Wait(p-high)` in `st09`. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster. 16 identical 2-node (`8`-TPU, `12s`) workloads with priority `p-standard (100)` submitted simultaneously at `t=0s` (4x cluster capacity).
- **Expected Behavior**: Exactly 4 jobs (`32` TPUs) execute per wave across 4 crisp waves: Wave 1 waits `0s`, Wave 2 waits `12s`, Wave 3 waits `24s`, Wave 4 waits `36s`. All 16 complete at `t≈48s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `92%–100%` |
| `5.2` Queue Wait Time | `AVG ~18s, P90 ~36s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `91%–99%` |

**Checkpoints:**
- `Section 5.1` & `Section 5.4`: `~92%–100%` continuous cluster utilization across all 4 waves.
- `Section 5.2 (Wait Time for p-standard)`: Mean wait time `AVG = (0 + 12 + 24 + 36) / 4 ≈ 18s`, `P50 ≈ 18s–24s`, `P90/P99 ≈ 36s`.
- `Section 5.3`: `0` evictions.

**Must Not Happen:**
- ❌ More than 4 workloads (`>32` TPUs) running concurrently at any instant.
- ❌ `Section 5.2 AVG` deviating dramatically from `~18s` (within Prometheus histogram bucket interpolation bounds).
