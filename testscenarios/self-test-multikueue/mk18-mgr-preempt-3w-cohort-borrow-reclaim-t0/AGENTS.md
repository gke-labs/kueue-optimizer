# Agent Execution & Verification Guide — `mk18-mgr-preempt-3w-cohort-borrow-reclaim-t0`

> **Management Cohort Reclaim of Borrowing `t0` MultiKueue Workloads Across 3 Workers**

## Isolation & Run Instructions

- **Worker Count:** `3` workers (`worker-01, worker-02, worker-03`) + `1` management cluster (`4` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk18-mgr-preempt-3w-cohort-borrow-reclaim-t0 --namespace-prefix mk18 --base-port 16620
  ```

## Expected Metrics & Invariants

- `Management Evictions (4b)`: **`4` `InCohortReclamation` preemptions**.
- `Manager Admission Wait (3d)`: `cq-team-b` `AVG < 3.0s`.
- `Completions`: All `16/16` complete.

## Failure Signals (Must Not Happen)

- Cohort reclamation failing on `t0` MultiKueue workloads.
