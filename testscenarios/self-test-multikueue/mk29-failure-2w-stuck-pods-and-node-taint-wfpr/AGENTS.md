# Agent Execution & Verification Guide — `mk29-failure-2w-stuck-pods-and-node-taint-wfpr`

> **Stuck `pod-never-ready` + Node `NoExecute` Taint Triggering Accelerated `waitForPodsReady`**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (up to `8` total active chambers fit safely on the 10-node cluster).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk29-failure-2w-stuck-pods-and-node-taint-wfpr --speedup 4 --namespace-prefix mk29 --base-port 16450
  ```


## Expected Metrics & Invariants

- `Management & Worker Evictions`: `1` `PodsReadyTimeout` on `worker-01` (`recoveryTimeout`) and `1` `PodsReadyTimeout` on Management (`timeout` + deactivation).
- `Completions`: `init-w1-taint-victim` + `js-healthy-after` complete cleanly on `worker-02`.

## Failure Signals (Must Not Happen)

- `js-stuck-never-ready` looping forever or permanently blocking `js-healthy-after`.
