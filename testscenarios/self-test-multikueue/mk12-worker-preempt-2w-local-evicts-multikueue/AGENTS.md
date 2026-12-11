# Agent Execution & Verification Guide — `mk12-worker-preempt-2w-local-evicts-multikueue`

> **Worker `LowerPriority` Preempts MultiKueue Workloads & Management Re-Dispatches (Twin of mk11)**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk12-worker-preempt-2w-local-evicts-multikueue --namespace-prefix mk12 --base-port 16560
  ```

- **Paired Cross-Examination Counterpart:** [`mk11-worker-preempt-2w-disabled-control`](../mk11-worker-preempt-2w-disabled-control/AGENTS.md)

## Expected Metrics & Invariants

- `Worker Evictions (Section 4)`: **`worker-01` `InClusterQueue = 2`** (vs. `0` in `mk11`).
- `Per-Worker Wait (Section 3c)`: `worker-01` `p-high` `< 3.0s` (vs. `~12s` in `mk11`).
- `Completions`: All `10/10` workloads (`8` MultiKueue + `2` worker-local) complete.

## Failure Signals (Must Not Happen)

- Preempted MultiKueue workloads remaining stuck instead of retrying on Management.
