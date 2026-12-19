# `st50-scale-quota-mixed-apis-infra-128n-1064w` — 128-Node, 1,064-Workload Multi-API Quota-Only (`JobSet` + `Job` + `PodGroup` + `Deployment` + `infra-pods`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 10. Large-Scale Quota-Only Admission (>100 Nodes, >1,000 Workloads — No TAS)
- **Focus**: Validates vanilla K8s & chamber `t0` parity across 4 `t0` API kinds (`JobSet`, `Job`, native `PodGroup`, infinite `Deployment`) + `16` unmanaged `infra-pods` + `1,000` multi-API arrivals
- **Run** (chamber `kueue-optimizer-chamber-st50`, API port `16450`, Prom `19097`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st50-scale-quota-mixed-apis-infra-128n-1064w --no-skip-initial-offset --duration 85s --namespace kueue-optimizer-chamber-st50 --port 16450
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st60-scale-tas-hybrid-infra-infinite-144n-1080w`](../st60-scale-tas-hybrid-infra-infinite-144n-1080w/AGENTS.md) *(Multi-API + `infra-pods` + Infinite `Deployment` Quota-Only (`st50`) vs. TAS (`st60`) Pair)* | 128-node quota-only (`st50`, `1,064` Kueue workloads) vs. 144-node TAS (`st60`, `1,080` Kueue workloads) with identical `64` `t0` multi-API workloads (`48` `PodGroup(s)` (`64` pod(s)) + `16` infinite `Deployment(s)`) + `16` `infra-pods`. | Both report exact `Initial Kueue Workloads: 48 PodGroup(s) (64 pod(s))` + `Initial Deployments: 16 Deployment(s)` (`64` Kueue `t0` workloads / `80` pods total), `Initial Infra Pods: 16`, `active_at_end=16`, and `FULL-DUR SAT <= 100%`. |

## Mechanics & Expected Metrics

- **Setup**: 128 nodes (`1,024` TPUs, no TAS), `cq-scale-mixed` (`1,024` TPUs), `--duration 85s`. At `t0`: `16` unmanaged `infra-pods` (`64` TPUs, `14s`) + `64` Kueue `t0` workloads (`16` `JobSet`s, `16` `Job`s, `16` `2`-pod vanilla `PodGroup`s, and `16` infinite `Deployment`s = `256` TPUs, `80` Kueue `t0` pods). Arrivals: `800` `Job`s + `100` `JobSet`s + `100` standalone `Pod`s (**`1,064` Kueue workloads** + `16` `infra-pods`).
- **Expected Behavior**: Loader coalesces the `16` `2`-pod vanilla `PodGroup`s without phantom pod duplication (`48` `InitialWorkloadPodGroup`s with `64` pods + `16` `Deployment`s with `16` pods = `64` Kueue `t0` workloads and `80` Kueue `t0` pods, plus `16` `infra-pods`), drains all `1,048` finite Kueue workloads well before `85s`, and keeps the `16` infinite `t0` `Deployment`s active at `85s` (`ACTIVE AT END` without `864,000s` `FULL-DUR SAT` inflation).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Peak 100% (1,024/1,024 TPUs), steady floor 6.25% (64/1,024)` |
| `5.2` Queue Wait Time | `Multi-wave drain < 70s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `1,048 completed + 16 active_at_end (FULL-DUR <= 100%)` |

**Checkpoints:**
- `Execution Summary`: `Initial Deployments: 16 Deployment(s) (16/16 replica(s) ready at t0)`, `Initial Kueue Workloads: 48 PodGroup(s) (64 pod(s))` (together the `64` Kueue `t0` workloads with `80` pods), `Initial Infra Pods: 16`, `Workflows Submitted: 1000/1000`.
- `Section 5.4`: `Qualifying Workloads: 1064 (completed=1048, active_at_end=16)` and `FULL-DUR SAT <= 100%`.

**Must Not Happen:**
- ❌ Doubling of the `16` `2`-pod `PodGroup`s into `16 + 32` candidates or phantom Tier 4 pods.
- ❌ `FULL-DUR SAT` exploding `> 1,000%` from the `16` infinite `t0` `Deployment`s.
