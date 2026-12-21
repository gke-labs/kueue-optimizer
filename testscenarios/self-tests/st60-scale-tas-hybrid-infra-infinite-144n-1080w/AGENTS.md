# `st60-scale-tas-hybrid-infra-infinite-144n-1080w` — 144-Node, 1,080-Workload Hybrid Multi-API TAS + `infra-pods` + Infinite `Deployment` Scraper Stress

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 12. Large-Scale TAS Preemption, Reclaim, Fair Sharing & Hybrid (>100 Nodes, >1,000 Workloads)
- **Focus**: End-to-end TAS + `cluster-scraper` (`--hash-names` & plain) capstone combining `144` TAS nodes, `16` `infra-pods`, `64` multi-API `t0` TAS workloads (`JobSet`, `Job`, `PodGroup`, infinite `Deployment`), and `1,016` multi-API TAS arrivals
- **Run** (chamber `kueue-optimizer-chamber-st60`, API port `16460`, Prom `19107`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st60-scale-tas-hybrid-infra-infinite-144n-1080w --no-skip-initial-offset --duration 85s --namespace kueue-optimizer-chamber-st60 --port 16460
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st50-scale-quota-mixed-apis-infra-128n-1064w`](../st50-scale-quota-mixed-apis-infra-128n-1064w/AGENTS.md) *(144-Node TAS Hybrid Multi-API (`st60`) vs. 128-Node Quota-Only Hybrid Multi-API (`st50`) Pair)* | 7-level TAS on `144` nodes (`st60`, `1,080` Kueue workloads) vs. quota-only on `128` nodes (`st50`, `1,064` Kueue workloads). | Both cleanly separate `16` `infra-pods` from `48` multi-API `t0` `PodGroup(s)` (`64` pod(s)) + `16` infinite `Deployment(s)` (`64` Kueue `t0` workloads / `80` pods total), complete all finite arrivals, keep `16` infinite `Deployment`s `active_at_end`, and round-trip through `cluster-scraper` without phantom pod duplication. |

## Mechanics & Expected Metrics

- **Setup**: 144 nodes (`36` racks, `1,152` TPUs) with TAS, `cq-tas-hybrid` (`1,152` TPUs), `--duration 85s`. At `t0`: `16` unmanaged `infra-pods` (`64` TPUs, `14s`) + `64` TAS `t0` workloads (`16` `JobSet`s, `16` `Job`s, `16` `2`-pod vanilla `PodGroup`s, `16` infinite `Deployment`s = `256` TPUs, `80` `t0` Kueue pods). Arrivals: `816` TAS `Job`s + `100` TAS `JobSet`s + `100` standalone TAS `Pod`s (**`1,080` Kueue workloads** + `16` `infra-pods`).
- **Expected Behavior**: Separates `16` `infra-pods` (`infra-pods` namespace) from the `64` TAS `t0` workloads (`48` `InitialWorkloadPodGroup`s + `16` `Deployment`s, `80` Kueue `t0` pods with TAS `topologyAssignment`), completes all `1,064` finite TAS workloads within `85s`, retains `16` infinite `t0` TAS `Deployment`s as `ACTIVE AT END`, and round-trips cleanly through `cluster-scraper` (`--hash-names` & plain).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Peak ~100% (1,152/1,152 TPUs), floor 5.56% (64/1,152)` |
| `5.2` Queue Wait Time | `Multi-API TAS drain < 70s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `1,064 completed + 16 active_at_end (FULL-DUR <= 100%)` |

**Checkpoints:**
- `Execution Summary`: `Initial Deployments: 16 Deployment(s) (16/16 replica(s) ready at t0)`, `Initial Kueue Workloads: 48 PodGroup(s) (64 pod(s))` (together the `64` TAS `t0` workloads with `80` pods), `Initial Infra Pods: 16`, `Workflows Submitted: 1016/1016`.
- `Section 5.4`: `Qualifying Workloads: 1080 (completed=1064, active_at_end=16)` and `FULL-DUR SAT <= 100%`.

**Must Not Happen:**
- ❌ Any `infra-pod` assigned a Kueue `PodGroup` or any `PodGroup` doubled on `cluster-scraper` round-trip.
- ❌ `FULL-DUR SAT` exceeding `100%` due to the `16` infinite `t0` TAS `Deployment`s.
