# `st68-wfpr-timeout-clamped-to-duration` — `waitForPodsReady` Long `10m` Timeout Clamped to `--duration 24s` (`effective = 12s`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~20s` vs. `~40s`, cause: Prometheus sampling — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.1`: `AVG 81.0%` (`~20s`) -> `AVG 100.0%` (`~40s`; target: `~85%–100%`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st68-wfpr-timeout-clamped-to-duration --duration 48s --wait-for-pods-ready-timeout 10m --wait-for-pods-ready-backoff-limit 0 --speedup 0.5 --namespace kueue-optimizer-chamber-st68 --port 16468`
<!-- chamber-length-warning:end -->

- **Category**: 14. waitForPodsReady Timeout Scaling (`--speedup` & `--duration`)
- **Focus**: Automatic clamping of `--wait-for-pods-ready-timeout 10m` to `50%` of `--duration 24s` (`12s`) so `PodsReadyTimeout` fires inside bounded chamber runs and unblocks healthy peers before test cutoff
- **Run** (chamber `kueue-optimizer-chamber-st68`, API port `16468`, Prom `19115`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st68-wfpr-timeout-clamped-to-duration --duration 24s --wait-for-pods-ready-timeout 10m --wait-for-pods-ready-backoff-limit 0 --namespace kueue-optimizer-chamber-st68 --port 16468
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st66-wfpr-timeout-evicts-stuck-pods-native`](../st66-wfpr-timeout-evicts-stuck-pods-native/AGENTS.md) *(`--duration`-Clamped `waitForPodsReady` Timeout (`st68`) vs. Native `8s` Timeout (`st66`))* | `--wait-for-pods-ready-timeout 10m` clamped by `--duration 24s` to `12s` (`st68`) vs. native `8s` (`st66`). | `st68` banner shows `timeout=12s (raw 600s), clamped-to-duration`, healthy peers wait `~11s–12s` (`+4s` vs. `st66`), and `Sec 5.3 = 1`. |

## Mechanics & Expected Metrics

- **Setup**: 4-node (`16`-TPU) cluster run with `--duration 24s --wait-for-pods-ready-timeout 10m --wait-for-pods-ready-backoff-limit 0`. `js-stuck-unready` (`pod-never-ready: true`, `16` TPUs) arrives at `t=0s`; two healthy `2`-pod (`8`-TPU, `8s`) `JobSet`s arrive at `t=1s`.
- **Expected Behavior**: `resolve_wait_for_pods_ready_config` clamps `600s` (`10m`) down to `0.5 * 24s = 12s` (`clamped-to-duration`). At `t≈12s`, Kueue evicts and deactivates `js-stuck-unready`, and both `8s` healthy `JobSet`s admit at `t≈12s` and finish at `t≈20s` (well inside the `24s` test budget).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~85%–100%` |
| `5.2` Queue Wait Time | `healthy wait ~11s–12s` |
| `5.3` Evictions & Reclaims | `1 eviction (clamped 12s timeout)` |
| `5.4` Effective Saturation | `~35%–50% (2 healthy 8s jobs)` |

**Checkpoints:**
- `Chamber Banner`: Prints `WaitForPodsReady: [timeout=12s (raw 600s), clamped-to-duration, backoffLimit=0]`.
- `Section 5.3 (Total Evictions)`: **`1` eviction** (would be `0` if `10m` were left unclamped over `24s`).
- `Execution Summary`: Both healthy `JobSet`s finish (`workloads finished = 3` including deactivated stuck workload).

**Must Not Happen:**
- ❌ `Section 5.3` reporting `0` evictions or `Section 5.4` reporting `0.0%` goodput over the `24s` window.
