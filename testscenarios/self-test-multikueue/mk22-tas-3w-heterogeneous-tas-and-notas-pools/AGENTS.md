# Agent Execution & Verification Guide — `mk22-tas-3w-heterogeneous-tas-and-notas-pools`

> **Heterogeneous Federation: 2 TAS Worker Clusters + 1 No-TAS Worker Cluster**

## Isolation & Run Instructions

- **Worker Count:** `3` workers (`worker-01, worker-02, worker-03`) + `1` management cluster (`4` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk22-tas-3w-heterogeneous-tas-and-notas-pools --namespace-prefix mk22 --base-port 16660
  ```

## Expected Metrics & Invariants

- `Dispatch Table`: `worker-01 + worker-02 == 4` (TAS) and `worker-03 == 4` (No-TAS).
- `Completions`: `8/8` finish.

## Failure Signals (Must Not Happen)

- TAS job dispatched to No-TAS `worker-03` or vice versa.
