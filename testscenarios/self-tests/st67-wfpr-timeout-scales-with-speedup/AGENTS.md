# `st67-wfpr-timeout-scales-with-speedup` — `waitForPodsReady` Timeout Scaled by `--speedup 5` (`40s` Raw -> `8s` Wall — Exact Twin of st66)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 14. waitForPodsReady Timeout Scaling (`--speedup` & `--duration`)
- **Focus**: Direct `5x` time-compressed twin of `st66`: `--speedup 5 --wait-for-pods-ready-timeout 40s` automatically compresses `waitForPodsReady.timeout` (`40s -> 8s`), `backoffBaseSeconds` (`10s -> 2s`), and `pod-startup-delay-seconds` (`300s -> 60s`) to match `st66` wall-for-wall
- **Run** (chamber `kueue-optimizer-chamber-st67`, API port `16467`, Prom `19114`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st67-wfpr-timeout-scales-with-speedup --speedup 5 --wait-for-pods-ready-timeout 40s --wait-for-pods-ready-backoff-limit 0 --wait-for-pods-ready-backoff-base 10s --namespace kueue-optimizer-chamber-st67 --port 16467
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st66-wfpr-timeout-evicts-stuck-pods-native`](../st66-wfpr-timeout-evicts-stuck-pods-native/AGENTS.md) *(Exact Time-Compression A/B Twin (`5.0x` Speedup `st67` vs. `1.0x` Native `st66`))* | `--speedup 5 --wait-for-pods-ready-timeout 40s` (`st67`) vs. `--speedup 1 --wait-for-pods-ready-timeout 8s` (`st66`). | Wall-clock duration (`~18s–22s`), `Sec 5.3 = 1` eviction, and `Sec 5.4 ≈ 48%–62%` match `st66` within timing jitter. |

## Mechanics & Expected Metrics

- **Setup**: Identical 4-node (`16`-TPU) cluster as `st66` with all raw trace timings multiplied by `5x` (`timeout=40s`, `startup-delay=300s`, healthy arrival `5s`, healthy duration `50s`), replayed at `--speedup 5`.
- **Expected Behavior**: `ResolveWaitForPodsReadyConfig` divides `40s / 5 = 8s` wall timeout (`10s / 5 = 2s` backoff) and `pkg/runner` divides `300s / 5 = 60s` pod startup delay and `50s / 5 = 10s` execution — reproducing `st66`'s `~8s` wall eviction and `~18s` total wall runtime instead of stalling `40s`!

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~85%–98% (matches st66)` |
| `5.2` Queue Wait Time | `AVG ~5s–7s wall (matches st66)` |
| `5.3` Evictions & Reclaims | `1 eviction (matches st66)` |
| `5.4` Effective Saturation | `~48%–62% (matches st66)` |

**Checkpoints:**
- `Chamber Banner`: Prints `WaitForPodsReady: [timeout=8s (raw 40s), backoffBase=2s, backoffLimit=0]`.
- `Section 5.3 (Total Evictions)`: **`1` eviction**, matching `st66`.
- `Wall-Clock Duration`: **`~18s–22s`** (matching `st66`, NOT `50s+` as would happen if `40s` timeout were left unscaled).

**Must Not Happen:**
- ❌ Wall-clock runtime exceeding `35s` (which would indicate `waitForPodsReady.timeout=40s` was NOT divided by `--speedup 5`).
