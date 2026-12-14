# Agent Execution & Verification Guide — `mk29-failure-2w-stuck-pods-and-node-taint-wfpr`

> **Stuck `pod-never-ready` + Node `NoExecute` Taint Triggering Accelerated `waitForPodsReady`**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk29-failure-2w-stuck-pods-and-node-taint-wfpr --speedup 4 --namespace-prefix mk29 --base-port 16730
  ```

## Expected Metrics & Invariants

- `Management & Worker Evictions`: `1` `PodsReadyTimeout` on `worker-01` (`recoveryTimeout`), plus `3` Management evictions: `1` `PodsReadyTimeout` (attempt 1 of `js-stuck-never-ready`), `1` `AdmissionCheck` (failover of `init-w1-taint-victim`), and exactly `1` `Deactivated` (attempt 2 of `js-stuck-never-ready` after `backoffLimitCount=1`).
- `Completions`: `init-w1-taint-victim` completes on `worker-02` and `js-healthy-after` completes on either worker (`2` worker completions).

## Failure Signals (Must Not Happen)

- `js-stuck-never-ready` looping forever or permanently blocking `js-healthy-after`.
- `init-w1-taint-victim` being re-dispatched to degraded `worker-01` or deactivated (`Deactivated` evictions on Management `> 1`).
