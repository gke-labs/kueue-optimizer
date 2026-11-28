# Agent Execution & Verification Guide — `mk03-greenfield-4w-dual-pool-isolation`

> **4-Worker Dual-Pool Isolation via Distinct `MultiKueueConfig`s & `AdmissionCheck`s**

## Isolation & Run Instructions

- **Worker Count:** `4` workers (`worker-01, worker-02, worker-03, worker-04`) + `1` management cluster (`5` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (up to `8` total active chambers fit safely on the 10-node cluster).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk03-greenfield-4w-dual-pool-isolation --namespace-prefix mk03 --base-port 16450
  ```


## Expected Metrics & Invariants

- `Dispatch Table`: `worker-01 + worker-02 == 6` and `worker-03 + worker-04 == 4`.
- `Completions`: `10/10` finish.

## Failure Signals (Must Not Happen)

- Any `pool-a` workload dispatched to `worker-03/04` or vice versa.
