# Agent Execution & Verification Guide — `mk16-mgr-preempt-2w-disabled-control`

> **Management Preemption Disabled Control (`withinClusterQueue: Never` — Twin of mk17)**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk16-mgr-preempt-2w-disabled-control --namespace-prefix mk16 --base-port 16600
  ```

- **Paired Cross-Examination Counterpart:** [`mk17-mgr-preempt-2w-intra-cq-priority`](../mk17-mgr-preempt-2w-intra-cq-priority/AGENTS.md)

## Expected Metrics & Invariants

- `Management Evictions (4b)`: `0`.
- `Manager Admission Wait (3d)`: `p-high` waits `~11s–14s`.
- `Completions`: `12/12` finished across workers.

## Failure Signals (Must Not Happen)

- Any management or worker eviction when `withinClusterQueue: Never`.
