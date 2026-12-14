# Agent Execution & Verification Guide — `mk10-t0-4w-tas-occupied-racks-and-arrivals`

> **Consistent 4-Worker TAS `t0` Rack Occupancy (`DelayedTopologyRequest`) & Rack-1 Arrivals**

## Isolation & Run Instructions

- **Worker Count:** `4` workers (`worker-01, worker-02, worker-03, worker-04`) + `1` management cluster (`5` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk10-t0-4w-tas-occupied-racks-and-arrivals --namespace-prefix mk10 --base-port 16540
  ```

## Expected Metrics & Invariants

- `Dispatch Table`: `worker-01..04` each run `1` `t0` workload (Rack 0) + `1` arriving workload (Rack 1).
- `Manager Wait Time`: `arr-tas-r1-*` `AVG < 3.0s`.

## Failure Signals (Must Not Happen)

- `OutOfSync` deletes on Management for `t0` TAS workloads missing `DelayedTopologyRequest` sync.
