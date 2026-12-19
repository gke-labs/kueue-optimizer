# `st26-t0-initial-running-pods-baseline` — Coexistence With Pre-Existing `t0` Unmanaged Pods (`infra-pods` Namespace)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 6. Tricky Accounting & Edge Cases
- **Focus**: Verifies `infra-pods` (`kueue.x-k8s.io/exclude=true`) placement on `st-node-00..03` alongside Kueue jobs on `st-node-04..07`
- **Run** (chamber `kueue-optimizer-chamber-st26`, API port `16426`, Prom `19073`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st26-t0-initial-running-pods-baseline --namespace kueue-optimizer-chamber-st26 --port 16426
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st32-t0-mixed-kueue-workloads-and-infra-pods`](../st32-t0-mixed-kueue-workloads-and-infra-pods/AGENTS.md) *(Pure Non-Kueue `infra-pods` (`st26`) vs. Hybrid `t0` Kueue `PodGroup`s + `infra-pods` (`st32`) Pair)* | `st26` places 4 unmanaged `infra-pods` (`16` TPUs) alongside 4 `t=0s` Kueue jobs (`16` TPUs), whereas `st32` places 2 unmanaged `infra-pods` (`8` TPUs) + 4 `t0` Kueue `PodGroup`s (`16` TPUs) + 2 `t=0s` Kueue jobs (`8` TPUs). | Both scenarios pack `32/32` physical TPUs (`Sec 5.4 ≈ 88%–98%`) with zero node collisions, while `Sec 5.1` reflects `16/16` CQ TPUs in `st26` vs. `24/24` CQ TPUs (`16` `t0` + `8` arriving) in `st32`. |
| [`st01-50pct-single-cq-quota-cap`](../st01-50pct-single-cq-quota-cap/AGENTS.md) *(Unmanaged `t0` `infra-pods` Coexistence (`st26`) vs. Half-Cluster CQ Cap (`st01`) Pair)* | `st26` occupies `st-node-00..03` with 4 `infra-pods` (`16` TPUs) while `cq-coexist` (`16` TPUs) runs 4 jobs on `st-node-04..07`; `st01` leaves 4 nodes idle. | `Sec 5.1 AVG` is `~94%–100%` (`16/16`) in both, while `Sec 5.4 EFFECTIVE SAT` jumps from `~47%–50%` (`st01`) to `~88%–96%` (`st26`) because `pkg/metrics` accounts for `Initial Infra Pods: 4`. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster. At `t0`, 4 pre-existing unmanaged pods (`legacy-pod-0..3`, `4` TPUs each = `16` TPUs, `28s` remaining runtime) occupy `st-node-00..03`. `cq-coexist` (`16` TPUs) receives 4 Kueue jobs (`16` TPUs, `32s`) at `t=0s`.
- **Expected Behavior**: `kueue-optimizer testrunner` creates namespace `infra-pods` with label `kueue.x-k8s.io/exclude: 'true'`, places all 4 `legacy-pod-*` onto `st-node-00..03` (`Initial Infra Pods: 4`), and schedules all 4 Kueue `JobSet` pods onto `st-node-04..07` with zero node resource collisions. In `Section 5.4`, both the 4 Kueue-managed workloads (`Qualifying Workloads: 4`) and the 4 pre-existing `infra-pods` (`Initial Infra Pods: 4`) are accounted for (`32/32` TPUs = **`~88%–96%`** effective uninterrupted cluster saturation).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `94%–100% (16/16 CQ TPUs)` |
| `5.2` Queue Wait Time | `< 1.0s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~88%–96% (4 Kueue + 4 infra-pods = 32/32 TPUs)` |

**Checkpoints:**
- `Execution Summary`: `Initial Infra Pods: 4` and `KWOK Pods Status: ... succeeded=8` (`4` initial + `4` JobSet pods).
- `Section 5.1 (cq-coexist)`: **`94%–100%`** (`16/16` TPUs; the first `~2s` of the run are sampled before Kueue has published the first admissions).
- `Section 5.4 (Effective Saturation)`: **`~88%–96%`** (`8` total pods × `4` TPUs / `32` cluster TPUs = `4` Kueue workloads + `4` initial `infra-pods`), with `Qualifying Workloads: 4` and `Initial Infra Pods: 4` confirming zero rogue Kueue `Workload` objects were created for `infra-pods` while full physical cluster occupancy is captured.

**Must Not Happen:**
- ❌ `Initial Infra Pods: 0` or Kueue pods colliding onto `st-node-00..03` while `legacy-pod-*` hold all `4` TPUs on those nodes.
- ❌ Kueue creating rogue `Workload` objects for pods in `infra-pods`.
