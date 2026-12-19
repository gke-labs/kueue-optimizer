# `mk28-failure-3w-node-failure-accelerated-wfpr-tas` — Worker Node Failure: Accelerated `waitForPodsReady.recoveryTimeout` Failover vs. In-Place TAS Hot-Swap

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `3` workers (`worker-01, worker-02, worker-03`; `4` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk28-failure-3w-node-failure-accelerated-wfpr-tas --speedup 4 --no-skip-initial-offset --namespace-prefix mk28 --base-port 16720
  ```

## Expected Metrics & Invariants

- `Worker Evictions (Section 4)`: `worker-01` records **`1` `PodsReadyTimeout` eviction** while `worker-02` records **`0` evictions**.
- `Completions`: Both `js-failover-w1` (on `worker-03`) and `js-hotswap-w2` (on `worker-02`) finish cleanly.

## Failure Signals (Must Not Happen)

- `js-failover-w1` hanging indefinitely on degraded `worker-01` instead of triggering `recoveryTimeout` failover.
- `js-hotswap-w2` unnecessarily evicted on `worker-02` despite healthy spare `w02-node-03`.
