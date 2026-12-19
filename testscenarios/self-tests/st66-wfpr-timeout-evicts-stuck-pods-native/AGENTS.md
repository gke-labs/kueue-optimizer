# `st66-wfpr-timeout-evicts-stuck-pods-native` — `waitForPodsReady` Timeout Evicts Unready Stuck Workload at Native `1.0x` Speedup

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 14. waitForPodsReady Timeout Scaling (`--speedup` & `--duration`)
- **Focus**: Baseline `waitForPodsReady.timeout = 8s` (`--wait-for-pods-ready-backoff-limit 0`) evicting & deactivating a slow-starting `60s`-delay `JobSet` at `t≈8s` so healthy queued `JobSet`s admit and complete
- **Run** (chamber `kueue-optimizer-chamber-st66`, API port `16466`, Prom `19113`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st66-wfpr-timeout-evicts-stuck-pods-native --wait-for-pods-ready-timeout 8s --wait-for-pods-ready-backoff-limit 0 --wait-for-pods-ready-backoff-base 2s --namespace kueue-optimizer-chamber-st66 --port 16466
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st67-wfpr-timeout-scales-with-speedup`](../st67-wfpr-timeout-scales-with-speedup/AGENTS.md) *(Exact Time-Compression A/B Twin (`1.0x` Native `timeout=8s` `st66` vs. `5.0x` Speedup `timeout=40s -> 8s` `st67`))* | All raw trace timings and `--wait-for-pods-ready-timeout` scaled by `5x` (`8s -> 40s`) and replayed with `--speedup 5` in `st67`. | Both `st66` and `st67` evict the stuck head `JobSet` at **`~8s` wall clock**, admit both healthy peers at `~8s` wall, and finish in **`~18s–22s` wall clock** with `1` eviction. |
| [`st68-wfpr-timeout-clamped-to-duration`](../st68-wfpr-timeout-clamped-to-duration/AGENTS.md) *(Explicit Short Timeout (`st66`) vs. `--duration`-Clamped `10m -> 12s` Timeout (`st68`))* | Raw `--wait-for-pods-ready-timeout 8s` (`st66`) vs. `--wait-for-pods-ready-timeout 10m --duration 24s` auto-clamped to `12s` (`st68`). | Both evict the stuck head job (`~8s` in `st66` vs. `~12s` in `st68`) and complete both healthy peer jobs within the run window. |

## Mechanics & Expected Metrics

- **Setup**: 4-node (`16`-TPU) cluster with `--wait-for-pods-ready-timeout 8s --wait-for-pods-ready-backoff-limit 0`. `js-stuck-1x` (`4` pods = `16` TPUs, `pod-startup-delay-seconds: 60`) arrives at `t=0s`; two healthy `2`-pod (`8`-TPU, `10s`) `JobSet`s arrive at `t=1s`.
- **Expected Behavior**: `js-stuck-1x` reserves `16/16` TPUs at `t=0s` but stays `PodsReady=False` past `8s`. At `t≈8s`, Kueue evicts and deactivates `js-stuck-1x` (`RequeuingLimitExceeded` / `PodsReadyTimeout`), freeing all `16` TPUs so `js-healthy-1x-0` and `js-healthy-1x-1` admit at `t≈8s` (`wait ≈ 7s–9s`) and finish at `t≈18s`.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~85%–98% (quota reserved during stuck + healthy)` |
| `5.2` Queue Wait Time | `AVG ~5s–7s (healthy wait ~7.5s)` |
| `5.3` Evictions & Reclaims | `1 eviction (PodsReadyTimeout/Deactivated)` |
| `5.4` Effective Saturation | `~48%–62% (only healthy 10s wave counts)` |

**Checkpoints:**
- `Section 5.3 (Total Evictions)`: **`1` eviction** (`Deactivated` / `PodsReadyTimeout`).
- `Section 5.2`: Healthy jobs wait `~7s–9s` (`AVG` across all 3 admissions `~5s–6.5s`).
- `cluster-scraper`: Records `PartialExecution` (`interruptionReason: 'PodsReadyTimeout'`, `preempted: false`) for `js-stuck-1x` and `FullExecution` (`~10s`) for both healthy jobs.

**Must Not Happen:**
- ❌ `js-stuck-1x` holding `16/16` TPUs for `60s` instead of getting evicted at `~8s`.
- ❌ `run_scenario_replay` hanging forever waiting for deactivated `js-stuck-1x` (`spec.active=false`).
