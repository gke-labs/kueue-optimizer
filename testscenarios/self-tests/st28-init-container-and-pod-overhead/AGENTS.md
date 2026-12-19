# `st28-init-container-and-pod-overhead` — Kubernetes `initContainers` High-Water Mark & `spec.overhead` Resource Formula

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 6. Tricky Accounting & Edge Cases
- **Focus**: Verifies `effective_req = max(max(initContainers), sum(containers)) + overhead` in `Section 5.4` matches Kueue `Section 5.1`
- **Run** (chamber `kueue-optimizer-chamber-st28`, API port `16428`, Prom `19075`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st28-init-container-and-pod-overhead --namespace kueue-optimizer-chamber-st28 --port 16428
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st02-100pct-full-cluster-saturation`](../st02-100pct-full-cluster-saturation/AGENTS.md) *(`initContainers` High-Water Mark + `spec.overhead` (`st28`) vs. Standard Container Spec (`st02`) Pair)* | `st28` splits the `4`-TPU request between `initContainer` (`4` TPUs) and main `container` (`2` TPUs) and adds `spec.overhead.cpu: 2`, whereas `st02` puts `4` TPUs directly on `container`. | `Sec 5.4` TPU saturation MUST be `93%–100%` in BOTH `st28` and `st02` (`max(4, 2) = 4` TPUs, never `50%` and never `150%`), and `cpu` in `st28` MUST be `~46%–50%` (`64 / 128` CPUs). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU, `128`-CPU) cluster. Each of 8 jobs (`35s`) defines an `initContainer` requesting `4` TPUs + a main `container` requesting only `2` TPUs (`effective = max(4, 2) = 4` TPUs), plus `6` container CPUs + `2` `spec.overhead.cpu` (`effective = 6 + 2 = 8` CPUs = `50%` of node's `16` CPUs).
- **Expected Behavior**: Both Kueue (`Section 5.1`) and `pkg/metrics` (`Section 5.4`) apply the exact Kubernetes pod resource formula (`max(initContainers, sum(containers)) + overhead`), reporting **`100%` TPU saturation** (`8 × 4 = 32` TPUs, NOT `8 × 2 = 16` = `50%`) and **`50%` CPU saturation** (`8 × (6+2) = 64 / 128` CPUs, NOT `48/128 = 37.5%`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `tpu ~93%–100%, cpu ~46%–50%` |
| `5.2` Queue Wait Time | `< 1.0s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `tpu ~96% (32/32), cpu ~48% (64/128)` |

**Checkpoints:**
- `Section 5.1` & `Section 5.4`: `google.com/tpu` = **`93%–100%`** (`32/32` TPUs), `cpu` = **`46%–50%`** (`64/128` CPUs).

**Must Not Happen:**
- ❌ `Section 5.4` ignoring `initContainers` and reporting only `50%` TPU saturation (`16/32` from main container alone) while `Section 5.1` reports `100%`.
- ❌ `Section 5.4` summing `initContainer + container` (`4 + 2 = 6` TPUs = `150%`) instead of taking `max(4, 2) = 4`.
