# `st69-wfpr-recovery-timeout-after-node-failure` — `waitForPodsReady.recoveryTimeout` Eviction After Mid-Run Node Failure Frees Healthy Nodes for Peers

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 14. waitForPodsReady Timeout Scaling (`--speedup` & `--duration`)
- **Focus**: `waitForPodsReady.recoveryTimeout = 6s` evicting a running `4`-node `Job` whose replacement pod stalls `Pending` after `st-node-00` fails at `t=4s`, freeing the `3` healthy nodes for `1`-node peer jobs before `st-node-00` recovers at `t=18s`
- **Run** (chamber `kueue-optimizer-chamber-st69`, API port `16469`, Prom `19116`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st69-wfpr-recovery-timeout-after-node-failure --wait-for-pods-ready-timeout 20s --wait-for-pods-ready-recovery-timeout 6s --wait-for-pods-ready-backoff-limit 2 --wait-for-pods-ready-backoff-base 2s --namespace kueue-optimizer-chamber-st69 --port 16469
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st66-wfpr-timeout-evicts-stuck-pods-native`](../st66-wfpr-timeout-evicts-stuck-pods-native/AGENTS.md) *(Post-Running `recoveryTimeout` Eviction (`st69`) vs. Initial-Startup `timeout` Eviction (`st66`))* | Workload reaches `PodsReady=True` first and loses 1 node at `t=4s` (`recoveryTimeout=6s` in `st69`) vs. never reaching `PodsReady=True` (`timeout=8s` in `st66`). | In `st69`, `recoveryTimeout` evicts `job-4n-recover` at `t≈10s` (`4s + 6s`), unblocking `2` `1`-node peers before `st-node-00` recovers at `t=18s` so all `3/3` jobs succeed. |

## Mechanics & Expected Metrics

- **Setup**: 4-node (`16`-TPU) non-TAS cluster with `timeout=20s`, `recoveryTimeout=6s`, `backoffLimit=2`, `backoffBase=2s`. `job-4n-recover` (`4` pods = `16` TPUs, `12s`) reaches `PodsReady=True` at `t=0s`; two `1`-node (`4`-TPU, `7s`) peer `Job`s arrive at `t=1s`. `st-node-00` fails at `t=4s` and recovers at `t=18s`.
- **Expected Behavior**: At `t=4s`, `st-node-00` fails, killing 1 pod of `job-4n-recover`; its replacement pod stays `Pending` (`3` healthy nodes < `4` needed), flipping `PodsReady` to `False`. At `t≈10s` (`4s + 6s recoveryTimeout`), Kueue evicts `job-4n-recover` (`PodsReadyTimeout`), allowing both `1`-node peer `Job`s to run (`10s–17s`) on healthy nodes! Once `st-node-00` recovers at `t=18s`, `job-4n-recover` re-admits across all 4 nodes and succeeds.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~65%–88%` |
| `5.2` Queue Wait Time | `peers admit right after ~10s recoveryTimeout` |
| `5.3` Evictions & Reclaims | `1–2 evictions (PodsReadyTimeout)` |
| `5.4` Effective Saturation | `~40%–70% (all 3 jobs succeed)` |

**Checkpoints:**
- `Section 5.3 (Total Evictions)`: **`>= 1` eviction** (`PodsReadyTimeout` triggered by `recoveryTimeout`).
- `Execution Summary`: All **`3/3` `Job`s** succeed (`workloads finished = 3`). Note: in a slowed-down chamber where `st-node-00` stays `NotReady` for `> 5 min` of wall clock (or once evicted pods are GC'd), the node taint manager deletes the failed pod and `pods failed` can read `0`.
- `cluster-scraper`: Captures `st-node-00` failure (`t=4s`), `PodsReadyTimeout` `PartialExecution` (`t≈10s`), `st-node-00` recovery (`t=18s`), and `3` `FullExecution` records.

**Must Not Happen:**
- ❌ `job-4n-recover` holding `3` healthy nodes idle from `t=4s` to `t=18s` without `recoveryTimeout` firing.
