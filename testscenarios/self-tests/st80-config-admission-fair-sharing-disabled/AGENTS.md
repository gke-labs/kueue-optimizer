# `st80-config-admission-fair-sharing-disabled` — Declarative Kueue `Configuration` Without Admission-Based Fair Sharing (FIFO Control — Twin of st79)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 16. Kueue Controller Configuration (`FairSharing` & `AdmissionFairSharing`)
- **Focus**: Direct A/B twin of `st79` omitting `admissionFairSharing` in `kind: Configuration`: even though `cq-afs` declares `UsageBasedAdmissionFairSharing`, Kueue disables AFS globally and falls back to FIFO (`p-light` waits `~27s–28s` in Wave 4)
- **Run** (chamber `kueue-optimizer-chamber-st80`, API port `16480`, Prom `19127`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st80-config-admission-fair-sharing-disabled --namespace kueue-optimizer-chamber-st80 --port 16480
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st79-config-admission-fair-sharing-enabled`](../st79-config-admission-fair-sharing-enabled/AGENTS.md) *(Exact Admission-Based Fair Sharing A/B Twin (`admissionFairSharing` Disabled `st80` vs. Enabled `st79` via `Configuration`))* | `Configuration` omits `admissionFairSharing` (`st80`) vs. enables `admissionFairSharing` (`st79`). | Proves `ClusterQueue.spec.admissionScope.admissionMode: UsageBasedAdmissionFairSharing` is inert without `Configuration.admissionFairSharing`: `p-light` waits `~21s–24s` (`st80`) vs. `~5s–6.5s` (`st79`). |

## Mechanics & Expected Metrics

- **Setup**: Identical 4-node (`16`-TPU) cluster, `cq-afs` (`admissionScope.admissionMode: UsageBasedAdmissionFairSharing`), `lq-heavy` / `lq-light` (`weight: 1`), and 16 workloads (`12` `p-heavy` at `t=0s`, `4` `p-light` at `t=3s`) as `st79`, changing ONLY `kind: Configuration` in `infra.json` to omit `admissionFairSharing`.
- **Expected Behavior**: Because `cfg.AdmissionFairSharing == nil` in the chamber's deployed `Configuration`, Kueue ignores `LocalQueue` AFS usage and orders equal-priority (`100 == 100`) workloads strictly by creation timestamp (`t=0s < t=3s`). All `12` `lq-heavy` jobs run first across Waves 1–3 (`0s–24s`), pushing all `4` `lq-light` jobs to Wave 4 (`24s–32s`, `AVG ≈ 27s–28s`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `75%–100% (16/16 TPUs across 4 waves)` |
| `5.2` Queue Wait Time | `p-light AVG ~27.8s > p-heavy AVG ~10.4s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `75%–92% (16 completed)` |

**Checkpoints:**
- `Section 5.2 (Wait Time)` & `Section 3 (kueue_local_queue_admission_wait_time_seconds)`: **`p-light` (`lq-light`) wait jumps from `~7.5s` (`st79`) to `AVG ≈ 25s–29s` (`P50 ≈ 30s`)**, while `p-heavy` `AVG` wait drops to `~9.5s–11.5s`.
- `Section 4 (Not Emitted)`: `kueue_local_queue_admission_fair_sharing_usage` is unrecorded (AFS sampling inactive).
- `Section 5.3`: **`0`** evictions.
- `Section 5.4`: **`~75%–92%`** (`16/16` jobs complete in `~38s–45s`).

**Must Not Happen:**
- ❌ `p-light` jumping ahead of `t=0s` `p-heavy` jobs into Wave 2 (`wait < 12s`) when `admissionFairSharing` is omitted from `Configuration`.
