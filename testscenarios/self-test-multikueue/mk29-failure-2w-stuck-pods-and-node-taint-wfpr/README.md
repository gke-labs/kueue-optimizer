# MK29: Stuck `pod-never-ready` + Node `NoExecute` Taint Triggering Accelerated `waitForPodsReady`

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Exercises accelerated `waitForPodsReady` across both layers: taint-only `NoExecute` (`TaintManagerEviction`) triggers `worker-01` `recoveryTimeout` (`3s` wall) to fail over `init-w1-taint-victim` while Management `timeout` (`7s` wall, `backoffLimitCount: 1`, `blockAdmission: true`) evicts & deactivates `js-stuck-never-ready`
- **Setup:** 2 workers (`worker-01`: `4n`, `worker-02`: `6n`, `4 TPU` per node = `40 TPUs`). Management `waitForPodsReady`: `timeout=28s` (`7s` wall at `4x`), `blockAdmission=true`, `backoffLimitCount=1`. Workers: `recoveryTimeout=12s` (`3s` wall). `t0`: `init-w1-taint-victim` (`remaining=32s` / `8s` wall) fills `worker-01`; `t=0s`: `js-stuck-never-ready` (`16 TPUs`, `pod-never-ready: true`) lands on `worker-02`; `t=4s` (`1s` wall): `w01-node-00` gets a taint-only `NoExecute` update (`Ready=True`, exercising `TaintManagerEviction`) and `worker-01`'s ClusterQueue quota drops to `3` nodes (`12 TPUs`); `t=8s`: `js-healthy-after` (`8 TPUs`) arrives.
- **Expected Behavior:** `worker-01` evicts `init-w1-taint-victim` via `TaintManagerEviction` + `recoveryTimeout` (`~4s` wall). At `~7s` wall, Management `waitForPodsReady.timeout` evicts `js-stuck-never-ready` (attempt 1, entering requeue backoff), lifting `blockAdmission` and freeing `worker-02`. `init-w1-taint-victim` (`16 TPUs`) no longer fits `worker-01`'s reduced quota so it fails over to `worker-02` alongside `js-healthy-after` (both complete cleanly with `7s` timeout + `backoffLimitCount=1` headroom), and `js-stuck-never-ready` is deactivated on its second `PodsReadyTimeout` (`workloads finished = 3` including deactivated `js-stuck-never-ready`).

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk29-failure-2w-stuck-pods-and-node-taint-wfpr --speedup 4
```
