# MK28: Worker Node Failure: Accelerated `waitForPodsReady.recoveryTimeout` Failover vs. In-Place TAS Hot-Swap

- **Category:** 7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper
- **Cluster Topology:** `1` Management (`management/`) + `3` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md))
- **Feature Focus:** Simultaneous node failures on `worker-01` (no spare -> accelerated `recoveryTimeout` triggers `PodsReadyTimeout` eviction + MultiKueue failover to `worker-03`) and `worker-02` (spare node `w02-node-03` hot-swaps TAS pod inside `14s` wall `recoveryTimeout` with `0` evictions)

## Scenario Setup

3 TAS workers (`4n × 4 TPU` each = `1` rack/worker). Workers configure `waitForPodsReady: {timeout: 80s, recoveryTimeout: 56s}` (`20s / 14s` wall at `--speedup 4`, exceeding Kubernetes `batch/v1` `Job`'s `10s` pod-failure backoff) + `TASFailedNodeReplacement: true`, `TASFailedNodeReplacementFailFast: false`. `t0` (`remaining=88s` / `22s` wall): `js-failover-w1` (`4` pods) fills `worker-01`; `js-hotswap-w2` (`3` pods) leaves `w02-node-03` spare on `worker-02`; `worker-03` is idle. At `t=4s` (`1s` wall), `w01-node-00` and `w02-node-00` fail (`NoExecute`).

## Expected Behavior

`worker-02` hot-swaps `js-hotswap-w2` onto `w02-node-03` in place after `Job` backoff (`~10s` < `14s` `recoveryTimeout`, `0` `worker-02` evictions). `worker-01` has `0` spares, so accelerated `recoveryTimeout` (`14s` wall) evicts `js-failover-w1` (`PodsReadyTimeout`), Management resets `AdmissionCheck=Retry`, and fails `js-failover-w1` over to `worker-03` (`2/2` complete).

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk28-failure-3w-node-failure-accelerated-wfpr-tas --speedup 4
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
- [`worker-03/README.md`](worker-03/README.md)
