# Agent Execution & Verification Guide — `mk09-t0-3w-infinite-t0-duration-cutoff`

> **Infinite `t0` MultiKueue Incumbents (`24/48` TPUs) With `--duration 20s` Cutoff**

## Isolation & Run Instructions

- **Worker Count:** `3` workers (`worker-01, worker-02, worker-03`) + `1` management cluster (`4` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk09-t0-3w-infinite-t0-duration-cutoff --duration 20s --namespace-prefix mk09 --base-port 16530
  ```

## Expected Metrics & Invariants

- `Fleet Saturation (Section 5a)`: `ACTIVE AT END ≈ 45%–55%`, `COMPLETED ONLY ≈ 18%–25%`, `EFFECTIVE SAT ≈ 65%–78%`.
- `Manager Status`: `6` finished + `6` admitted active at cutoff.

## Failure Signals (Must Not Happen)

- Infinite `t0` workloads terminating early before `--duration 20s` cutoff.
