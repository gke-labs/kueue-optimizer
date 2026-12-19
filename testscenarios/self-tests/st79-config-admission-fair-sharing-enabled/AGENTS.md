# `st79-config-admission-fair-sharing-enabled` — Declarative Kueue `Configuration` Enabling Admission-Based Fair Sharing (`AdmissionFairSharing`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 16. Kueue Controller Configuration (`FairSharing` & `AdmissionFairSharing`)
- **Focus**: Declarative `kind: Configuration` enabling `admissionFairSharing` (`usageHalfLifeTime: 20s`, `usageSamplingInterval: 1s`, `google.com/tpu: 1`): `lq-light` (`t=3s`, `0` prior usage) jumps ahead of `8` older `t=0s` `lq-heavy` backlog jobs at Wave 2 (`t=8s`, `wait ≈ 5s`)
- **Run** (chamber `kueue-optimizer-chamber-st79`, API port `16479`, Prom `19126`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st79-config-admission-fair-sharing-enabled --namespace kueue-optimizer-chamber-st79 --port 16479
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st80-config-admission-fair-sharing-disabled`](../st80-config-admission-fair-sharing-disabled/AGENTS.md) *(Exact Admission-Based Fair Sharing A/B Twin (`admissionFairSharing` Enabled `st79` vs. Disabled `st80` via `Configuration`))* | `Configuration.admissionFairSharing` configured (`usageHalfLifeTime: 20s, usageSamplingInterval: 1s, google.com/tpu: 1`, `st79`) vs. omitted (`st80`) on identical `cq-afs` (`UsageBasedAdmissionFairSharing`), `LocalQueue`s, and 16 workloads. | In `st79`, `kueue_local_queue_admission_fair_sharing_usage` is `> 0` and all `4` `lq-light` (`p-light`) jobs jump into Wave 2 (**`wait ≈ 5s–6.5s`**); in `st80`, FIFO holds `p-light` until Wave 4 (**`wait ≈ 21s–24s`**, `+16s` delta) with `0` evictions in both. |

## Mechanics & Expected Metrics

- **Setup**: 4-node (`16`-TPU) cluster with `kind: Configuration` setting `admissionFairSharing` (`usageHalfLifeTime: 20s`, `usageSamplingInterval: 1s`, `resourceWeights: {google.com/tpu: 1, cpu: 0, memory: 0}`). `cq-afs` (`16` TPUs) sets `admissionScope.admissionMode: UsageBasedAdmissionFairSharing`; `lq-heavy` (`weight: 1`, `p-heavy=100`) submits `12` `4`-TPU `8s` jobs at `t=0s`; `lq-light` (`weight: 1`, `p-light=100`) submits `4` `4`-TPU `8s` jobs at `t=3s`.
- **Expected Behavior**: During Wave 1 (`0s–8s`), `lq-heavy` consumes `16` TPUs (`kueue_local_queue_admission_fair_sharing_usage{name='lq-heavy'} > 0`) while `lq-light` usage stays `0`. When Wave 1 finishes at `t=8s`, `AdmissionFairSharing` orders `lq-light` ahead of `lq-heavy`'s `8` older `t=0s` jobs (`0.0 + penalty < ~3.88`), running all `4` `lq-light` jobs in Wave 2 (`8s–16s`, `wait ≈ 5s`) before `lq-heavy` finishes in Waves 3–4 (`16s–32s`).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `75%–100% (16/16 TPUs across 4 waves)` |
| `5.2` Queue Wait Time | `p-light AVG ~7.5s < p-heavy AVG ~17.3s` |
| `5.3` Evictions & Reclaims | `0 evictions (admission-time ordering)` |
| `5.4` Effective Saturation | `75%–92% (16 completed)` |

**Checkpoints:**
- `Section 1 Gauge (kueue_local_queue_admission_fair_sharing_usage)`: Actively emitted (`> 0`) for `lq-heavy` and `lq-light`.
- `Section 5.2 (Wait Time)` & `Section 3 (kueue_local_queue_admission_wait_time_seconds)`: **`p-light` (`lq-light`) waits `~5.5s–9s`** (`P50 ≈ 7.5s, AVG ≈ 7s–9s`), overtaking `p-heavy` (`AVG ≈ 16s–19.5s`).
- `Section 5.3`: **`0`** evictions (pure admission-time ordering, zero preemptions).
- `Section 5.4`: **`~75%–92%`** (`16/16` jobs complete in `~38s–45s`).

**Must Not Happen:**
- ❌ `p-light` waiting `~25s–28s` behind all `12` `lq-heavy` jobs (would mean `admissionFairSharing` in `Configuration` was not applied).
- ❌ `kueue_local_queue_admission_fair_sharing_usage` missing or remaining `0` for `lq-heavy`.
