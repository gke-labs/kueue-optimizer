# Agent Execution & Verification Guide — `mk13-worker-preempt-2w-evict-t0-and-failover`

> **Worker Preemption of `t0` MultiKueue Workloads With Cross-Worker Failover to `worker-02`**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk13-worker-preempt-2w-evict-t0-and-failover --namespace-prefix mk13 --base-port 16570
  ```

## Expected Metrics & Invariants

- `Worker Evictions (Section 4)`: `worker-01` `InClusterQueue = 2`.
- `Dispatch Table`: `worker-02` receives the `2` failed-over `t0` workloads.
- `Completions`: All `6/6` complete.

## Failure Signals (Must Not Happen)

- Preempted `t0` workload unable to move to `worker-02` because of stale worker `nodeSelector` on Management.
