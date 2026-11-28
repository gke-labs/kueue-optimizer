# MK29: Stuck `pod-never-ready` + Node `NoExecute` Taint Triggering Accelerated `waitForPodsReady`

- **Category:** 7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper
- **Cluster Topology:** `1` Management (`management/`) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Exercises accelerated `waitForPodsReady` across both layers: `worker-01` `recoveryTimeout` (`3s` wall) evicts `init-w1-taint-victim` for failover while Management `timeout` (`5s` wall, `backoffLimitCount: 0`, `blockAdmission: true`) evicts & deactivates `js-stuck-never-ready`

## Scenario Setup

2 workers (`worker-01`: `4n`, `worker-02`: `6n`, `4 TPU` per node = `40 TPUs`). Management `waitForPodsReady`: `timeout=20s` (`5s` wall at `4x`), `blockAdmission=true`, `backoffLimitCount=0`. Workers: `recoveryTimeout=12s` (`3s` wall). `t0`: `init-w1-taint-victim` fills `worker-01`; `t=0s`: `js-stuck-never-ready` (`16 TPUs`) lands on `worker-02`; `t=4s` (`1s` wall): `w01-node-00` gets `NoExecute` taint and `worker-01`'s ClusterQueue quota drops to `3` nodes (`12 TPUs`); `t=8s`: `js-healthy-after` (`8 TPUs`) arrives.

## Expected Behavior

`worker-01` evicts `init-w1-taint-victim` via `recoveryTimeout` (`~4s` wall). At `~5s` wall, Management `waitForPodsReady.timeout` evicts and deactivates `js-stuck-never-ready`, lifting `blockAdmission` and freeing `worker-02`. `init-w1-taint-victim` (`16 TPUs`) no longer fits `worker-01`'s reduced quota, so it fails over to `worker-02`, while `js-healthy-after` runs on either worker; both run to completion (`workloads finished = 3` including deactivated `js-stuck-never-ready`).

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk29-failure-2w-stuck-pods-and-node-taint-wfpr --speedup 4
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
