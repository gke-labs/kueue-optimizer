# Agent Execution & Verification Guide — `mk27-failure-3w-total-worker-outage-failover`

> **Total Worker Cluster Failure (`workerLostTimeout`) Eviction & MultiKueue Failover (3 Workers)**

## Isolation & Run Instructions

- **Worker Count:** `3` workers (`worker-01, worker-02, worker-03`) + `1` management cluster (`4` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk27-failure-3w-total-worker-outage-failover --speedup 4 --no-skip-initial-offset --namespace-prefix mk27 --base-port 16710
  ```

## Expected Metrics & Invariants

- `Management Evictions (4b)`: **`4` `AdmissionCheck` evictions** when `worker-01` outage exceeds `workerLostTimeout` (note `~45s` GKE Dataplane V2 0-endpoint `ClusterIP` stall floor before failover fires).
- `Fleet Saturation (Section 5)`: Uses pre-outage `worker-01` node snapshot fallback without crashing.
- `Completions`: All `6/6` finish cleanly on `worker-02`/`worker-03`.

## Failure Signals (Must Not Happen)

- Testrunner hanging indefinitely on dead `worker-01` API server or crashing during `kueue-optimizer multikueue-metrics`.
- `worker-01` workloads orphaned forever instead of failing over after `workerLostTimeout`.
