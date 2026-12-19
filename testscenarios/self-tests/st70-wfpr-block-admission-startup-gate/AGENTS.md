# `st70-wfpr-block-admission-startup-gate` — `waitForPodsReady.blockAdmission` Serializes Follower Admissions Behind `8s` Pod Startup Delay

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~20s` vs. `~12 min`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `34.1%` (`~20s`) -> `41.4%` (`~12 min`; target: `~39%–42% (41.7% theoretical: 240 / 576 TPU-s; 3 completed)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st70-wfpr-block-admission-startup-gate --wait-for-pods-ready-timeout 25s --wait-for-pods-ready-block-admission --speedup 0.025 --namespace kueue-optimizer-chamber-st70 --port 16470`
<!-- chamber-length-warning:end -->

- **Category**: 14. waitForPodsReady Timeout Scaling (`--speedup` & `--duration`)
- **Focus**: `--wait-for-pods-ready-block-admission` holding follower `JobSet` admissions for `~7s` until `js-slow-startup-head` (`pod-startup-delay-seconds: 8`) reaches `PodsReady=True` despite `75%` free cluster quota
- **Run** (chamber `kueue-optimizer-chamber-st70`, API port `16470`, Prom `19117`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st70-wfpr-block-admission-startup-gate --wait-for-pods-ready-timeout 25s --wait-for-pods-ready-block-admission --namespace kueue-optimizer-chamber-st70 --port 16470
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st66-wfpr-timeout-evicts-stuck-pods-native`](../st66-wfpr-timeout-evicts-stuck-pods-native/AGENTS.md) *(Sub-Timeout `blockAdmission` Startup Gate (`st70`) vs. Over-Timeout Eviction (`st66`))* | `8s` pod startup delay `< 25s` timeout with `--wait-for-pods-ready-block-admission` (`st70`) vs. `60s` startup delay `> 8s` timeout (`st66`). | `st70` records **`0` evictions** while holding followers for `~7s` (`Sec 5.2 AVG >= 4.5s` despite `75%` free quota), whereas `st66` records `1` eviction. |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster with `--wait-for-pods-ready-timeout 25s --wait-for-pods-ready-block-admission`. `js-slow-startup-head` (`2` pods = `8` TPUs, `pod-startup-delay-seconds: 8`, `10s` run) arrives at `t=0s`; two `2`-pod (`8`-TPU, `0s` delay, `10s` run) followers arrive at `t=1s` (`24` TPUs of quota sit free).
- **Expected Behavior**: `js-slow-startup-head` admits at `t=0s` (`8/32` TPUs) and stays `PodsReady=False` for `8s` (`< 25s` timeout, so `0` evictions). Because `blockAdmission=true`, Kueue blocks `js-follower-0` and `js-follower-1` until `t≈8s` when `js-slow-startup-head` transitions to `PodsReady=True`, after which both followers admit (`wait ≈ 7s`) and all `3` jobs succeed.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~50%–55% (52.8% theoretical: 304 / 576 TPU-s; 24/32 TPUs peak)` |
| `5.2` Queue Wait Time | `followers gated ~7s (AVG over all 3 jobs ~4.7s–6.5s)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~39%–42% (41.7% theoretical: 240 / 576 TPU-s; 3 completed)` |

**Checkpoints:**
- `Section 5.2 (Wait Time)`: Follower jobs wait **`~7s`** despite `24/32` idle TPUs (`AVG` over all 3 jobs `≈ 4.7s–6.5s`; `P50/P90` are interpolated from histogram buckets and read `5s–9s`).
- `Section 5.4`: **`~39%–42%`** in a long chamber (`3 × 8 × 10 = 240` TPU-s over the `18s` makespan = `41.7%` ceiling); about `34%` at the documented length.
- `Section 5.3 (Total Evictions)`: Strictly **`0`** (`8s` startup delay `< 25s` timeout).
- `Execution Summary`: All **`3/3` `JobSet`s** succeed.

**Must Not Happen:**
- ❌ Follower jobs admitting at `t=1s` (`wait < 2s`) while `js-slow-startup-head` is still `PodsReady=False` under `blockAdmission=true`.
