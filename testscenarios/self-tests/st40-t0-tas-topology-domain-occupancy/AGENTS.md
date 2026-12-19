# `st40-t0-tas-topology-domain-occupancy` — 7-Level TAS `t0` Domain Occupancy (`p244-0` + `p224-2` Occupied at `t0`, Disjoint `p224-3` Fit + `p244` Queueing)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 8. Initial t0 Workloads — Preemption & TAS
- **Focus**: Verifies `build_topology_assignment` populates Kueue's TAS cache at `t0` so `arr-tas-4n-fit` lands on disjoint `st-node-12..15` (`<2s`) while `arr-tas-8n-wait` waits `~26s`
- **Run** (chamber `kueue-optimizer-chamber-st40`, API port `16440`, Prom `19087`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st40-t0-tas-topology-domain-occupancy --namespace kueue-optimizer-chamber-st40 --port 16440
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st10-tas-subslice-and-cube-packing`](../st10-tas-subslice-and-cube-packing/AGENTS.md) *(`t0`-Occupied 7-Level TAS Cube (`st40`) vs. Greenfield 7-Level TAS Cube (`st10`) Pair)* | `st40` pre-occupies `p244-0` (`8` nodes) and `p224-2` (`4` nodes) with `t0` `PodGroup`s (`topologyAssignment` populated), leaving only `p224-3` (`st-node-12..15`) free at `t=0s`. | `arr-tas-4n-fit` schedules immediately (`< 2s`) onto `st-node-12..15` while `arr-tas-8n-wait` waits `~26s` for `p244-0`, with `0` node collisions. |

## Mechanics & Expected Metrics

- **Setup**: 16-node (`64`-TPU) v7x cube with 7-level `Topology`. At `t0`, `init-tas-8n` occupies `p244-0` (`st-node-00..07`, `26s`) and `init-tas-4n` occupies `p224-2` (`st-node-08..11`, `26s`), leaving ONLY `p224-3` (`st-node-12..15`, `16` TPUs) free. At `t=0s`, `arr-tas-4n-fit` (`2x2x4`, `20s`) and `arr-tas-8n-wait` (`2x4x4`, `18s`) arrive.
- **Expected Behavior**: `arr-tas-4n-fit` admits immediately (`< 2s`) onto `st-node-12..15` (`64/64` TPUs = `100%` cube pack during `0s–20s`) with zero TAS collision against `st-node-00..11`. `arr-tas-8n-wait` waits `~26s` until `init-tas-8n` finishes, then runs `26s–44s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~72%–82% (100% during 0s–20s)` |
| `5.2` Queue Wait Time | `4n < 1.5s, 8n ~26s (AVG ~13s)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~70%–82% (4 TAS workloads, 24 pods)` |

**Checkpoints:**
- `Execution Summary`: `Initial Kueue Workloads: 2 PodGroup(s) (12 pod(s))` (`[TAS]`), `KWOK Pods Status: ... succeeded=24, pending=0, failed=0`.
- `Section 5.2`: Bimodal 2-workload split (`arr-tas-4n-fit <= 1.5s`, `arr-tas-8n-wait ≈ 26s`, `AVG ≈ 12s–15s`).
- `Section 5.4`: `Qualifying Workloads: 4 (completed=4 [24 pods])`, **`EFFECTIVE SAT ≈ 70%–82%`** (`(48×26 + 16×20 + 32×18) / (64×44) = 2,144 / 2,816 = 76.1%`).

**Must Not Happen:**
- ❌ Kueue TAS assigning `arr-tas-4n-fit` onto `p224-0/1/2` (`st-node-00..11`, causing `Pending` pod collisions) because `topologyAssignment` was missing on `t0` `PodGroup`s.
- ❌ `arr-tas-8n-wait` admitting before `init-tas-8n` finishes.
