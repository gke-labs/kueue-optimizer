# `st47-scale-quota-preemption-128n-1080w` — 128-Node, 1,080-Workload Quota-Only Intra-CQ Preemption & `t0` Resubmission

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 10. Large-Scale Quota-Only Admission (>100 Nodes, >1,000 Workloads — No TAS)
- **Focus**: Stress-tests `withinClusterQueue: LowerPriority` evicting `64` `t0` `p-low` `PodGroup`s (`512` TPUs) at `t=3s` and dynamically resubmitting all `64` parent `Job`s alongside `888` arrivals
- **Run** (chamber `kueue-optimizer-chamber-st47`, API port `16447`, Prom `19094`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st47-scale-quota-preemption-128n-1080w --no-skip-initial-offset --namespace kueue-optimizer-chamber-st47 --port 16447
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st46-scale-quota-saturation-128n-1056w`](../st46-scale-quota-saturation-128n-1056w/AGENTS.md) *(128-Node Intra-CQ Preemption vs. Non-Preemptive Baseline Pair)* | `withinClusterQueue: LowerPriority` with `64` `t0` `p-low` victims (`st47`) vs. `withinClusterQueue: Never` (`st46`). | `st47` records `>= 64` `InClusterQueue` evictions and gives zero credit to the `64` aborted `t0` `PodGroup` runs while their resubmitted `Job`s complete (`Excluded: 0`), whereas `st46` has `0` evictions and `0` excluded. |
| [`st56-scale-tas-preempt-within-cq-128n-1060w`](../st56-scale-tas-preempt-within-cq-128n-1060w/AGENTS.md) *(Quota-Only vs. TAS 128-Node Intra-CQ Preemption Pair)* | Quota-only preemption (`st47`) vs. 7-level TAS `2x2x2-id` node-pair preemption (`st56`). | Both evict `>= 64` `t0` `p-low` `PodGroup`s (`512` TPUs) and dynamically resubmit all `64` parent `Job`s to full completion. |

## Mechanics & Expected Metrics

- **Setup**: 128 nodes (`1,024` TPUs, no TAS), `cq-scale-preempt` (`withinClusterQueue: LowerPriority`). At `t0`, `64` `p-low (100)` `8`-TPU `Job`s (`512` TPUs, `34s` remaining) + `128` `p-high (1000)` `4`-TPU `Job`s (`512` TPUs, `20s` remaining) fill `100%` of quota (`192` `t0` workloads). At `t=3s`, `64` `p-high` `8`-TPU `Job`s arrive, followed by `824` `4`-TPU `p-high`/`p-low` `Job`s across `t=8s..18s` (**`1,080` configured workloads**).
- **Expected Behavior**: At `t=3s`, Kueue evicts `64` `t0` `p-low` `PodGroup`s (`InClusterQueue`), admits the `64` `p-high` `8`-TPU burst jobs immediately, dynamically resubmits the `64` preempted `t0` `Job`s (`[+64 preempted-t0 resubmit]`), and drains all `1,080` workloads to completion.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Peak 100% (1,024/1,024 TPUs), AVG ~70%–92%` |
| `5.2` Queue Wait Time | `p-high < p-low wait` |
| `5.3` Evictions & Reclaims | `>= 64 InClusterQueue evictions` |
| `5.4` Effective Saturation | `~60%–90% (1,080 completed)` |

**Checkpoints:**
- `Execution Summary`: `Initial Kueue Workloads: 192 PodGroup(s)`, `[+64 preempted-t0 resubmit]`.
- `Section 5.3`: **`>= 64`** evictions (`InClusterQueue` on `p-low`).
- `Section 5.4`: `Qualifying Workloads: 1080 (completed=1080)`, `Excluded: 0`. The `64` aborted `t0` `PodGroup` runs earn no credit, but their resubmitted `Job`s complete, so no workload stays excluded. At the documented length, `1–4` of the workloads were reported as `Excluded` in some validation runs although every workload finished; this did not occur in the 15-minute runs.

**Must Not Happen:**
- ❌ Any `t0-qhigh-*` (`p-high`) workload evicted.
- ❌ `Workload` name collision when dynamically resubmitting `64` `t0-qlow-*` `Job`s.
