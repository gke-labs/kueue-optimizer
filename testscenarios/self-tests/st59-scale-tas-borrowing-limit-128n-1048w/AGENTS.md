# `st59-scale-tas-borrowing-limit-128n-1048w` — 128-Node, 1,048-Workload TAS `borrowingLimit: 256` & `lendingLimit: 256` (`150.0%` Ceiling)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 12. Large-Scale TAS Preemption, Reclaim, Fair Sharing & Hybrid (>100 Nodes, >1,000 Workloads)
- **Focus**: Verifies `cq-tas-capped` (`512` nominal + `256` `borrowingLimit`) never exceeds **`768` TPUs (`150.0%`)** across `128` TAS nodes even with `64` `t0` TAS jobs (`512` TPUs) + `984` queued TAS arrivals
- **Run** (chamber `kueue-optimizer-chamber-st59`, API port `16459`, Prom `19106`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st59-scale-tas-borrowing-limit-128n-1048w --no-skip-initial-offset --namespace kueue-optimizer-chamber-st59 --port 16459
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st57-scale-tas-cohort-borrow-reclaim-128n-1088w`](../st57-scale-tas-cohort-borrow-reclaim-128n-1088w/AGENTS.md) *(TAS `borrowingLimit` `150%` Ceiling (`st59`) vs. `200%` Full Cohort Borrowing (`st57`))* | `borrowingLimit: 256` (`st59`) vs. unlimited Cohort borrowing (`st57`). | `cq-tas-capped` `Sec 5.1 P90/P99` stays `<= 150.0%` (`768/512`) and `Sec 5.4 <= 75.0%` in `st59`, vs. `200.0%` peak in `st57`. |

## Mechanics & Expected Metrics

- **Setup**: 128 nodes (`32` racks, `1,024` TPUs) with TAS, `cohort-tas-limit`: `cq-tas-capped` (`nominalQuota=512, borrowingLimit=256`) + `cq-tas-donor` (`nominalQuota=512, lendingLimit=256`, idle). At `t0`, `cq-tas-capped` runs `64` `8`-TPU TAS jobs (`512` TPUs = `100%` nominal, `14s` remaining). `984` `4`-TPU TAS jobs (`8s`) arrive on `cq-tas-capped` across `t=1s..17s` (**`1,048` workloads**).
- **Expected Behavior**: `cq-tas-capped` borrows **at most `256` TPUs** on top of its `512`-TPU `t0` load (`768 / 512 = 150.0%`, leaving `256` TPUs = `32` full nodes idle throughout the run!) and drains all `1,048` workloads cleanly.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cq-tas-capped P90/P99 = 150.0% (768/512 TPUs)` |
| `5.2` Queue Wait Time | `Capped at 768 TPUs (32 nodes idle)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~50%–75% (<= 75% physical cap, 1,048 completed)` |

**Checkpoints:**
- `Section 5.1 (cq-tas-capped)`: `P90 / P99 = 150.0%` (`768 / 512` TPUs) and NEVER `> 150.0%`.
- `Section 5.4`: Cluster `EFFECTIVE SAT <= 75.0%` (`768 / 1,024` physical TPUs ceiling), `1,048` completed.

**Must Not Happen:**
- ❌ `cq-tas-capped` exceeding `150.0%` (`768` TPUs) at `t=1s` (which would occur if `t0` TAS `PodGroup`s were missing from CQ quota accounting).
