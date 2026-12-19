# `st27-cpu-memory-secondary-bottleneck` — Multi-Resource Bottleneck Inversion (`cpu` & `memory` at `100%`, `google.com/tpu` at `25%`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 6. Tricky Accounting & Edge Cases
- **Focus**: Per-resource reporting across `cpu`, `memory`, `pods`, and `google.com/tpu` in Sections `5.1` and `5.4` when non-TPU host memory/CPU saturates the cluster
- **Run** (chamber `kueue-optimizer-chamber-st27`, API port `16427`, Prom `19074`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st27-cpu-memory-secondary-bottleneck --namespace kueue-optimizer-chamber-st27 --port 16427
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st03-25pct-light-underloaded-cluster`](../st03-25pct-light-underloaded-cluster/AGENTS.md) *(Host CPU/Memory `100%` Bottleneck (`st27`) vs. Unconstrained `25%` TPU Load (`st03`) Pair)* | Both `st27` (`16/64` TPUs) and `st03` (`8/32` TPUs) use exact `25.0%` of cluster TPUs, but `st27` consumes `100%` of node `cpu` (`128/128`) and `memory` (`512Gi/512Gi`). | `google.com/tpu` is `~24%–26%` in BOTH `st27` and `st03`, while `cpu` and `memory` jump from `~25%` (`st03`) to `~93%–100%` (`st27`), proving independent per-resource normalization. |

## Mechanics & Expected Metrics

- **Setup**: 8-node cluster where each node has `8` TPUs (`64` total), `16` CPUs (`128` total), and `64Gi` RAM (`512Gi` total). 8 jobs arrive at `t=0s` requesting `16` CPU + `64Gi` RAM (`100%` of host CPU/RAM) but only `2` TPUs (`25%` of host TPUs) for `35s`.
- **Expected Behavior**: All 8 jobs admit at `t=0s` (1 pod per node), saturating **100%** of cluster `cpu` (`128/128`) and `memory` (`512Gi/512Gi`) while utilizing **exact 25.0%** (`16/64`) of `google.com/tpu`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cpu/mem ~93%–100%, tpu ~23%–26%` |
| `5.2` Queue Wait Time | `< 1.0s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `cpu/mem ~96%, tpu ~24%–25%` |

**Checkpoints:**
- `Section 5.1` & `Section 5.4` per-resource rows: `cpu` = **`93%–100%`**, `memory` = **`93%–100%`**, `google.com/tpu` = **`23%–26%`** (`16/64` TPUs), and `pods` = **`~0.9%`** (`8/880` pods).

**Must Not Happen:**
- ❌ `memory` (binary `Gi` IEC units: `512Gi = 549,755,813,888` bytes) or `cpu` mis-scaled by `1000x` or `1024/1000` unit conversion bugs.
- ❌ All resource rows reporting identical percentages when `cpu/memory = 100%` and `tpu = 25%`.
