# Agent Execution & Verification Guide — `mk17-mgr-preempt-2w-intra-cq-priority`

> **Management Intra-CQ Priority Preemption & Remote Worker Cleanup (`LowerPriority` — Twin of mk16)**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk17-mgr-preempt-2w-intra-cq-priority --namespace-prefix mk17 --base-port 16610
  ```

- **Paired Cross-Examination Counterpart:** [`mk16-mgr-preempt-2w-disabled-control`](../mk16-mgr-preempt-2w-disabled-control/AGENTS.md)

## Expected Metrics & Invariants

- `Management Evictions (4b)`: **`4` `InClusterQueue` preemptions** (contrasting with `0` in `mk16`).
- `Manager Admission Wait (3d)`: `p-high` `AVG < 3.0s` (vs. `~12s` in `mk16`).
- `Completions`: All `12/12` complete.

## Failure Signals (Must Not Happen)

- Orphaned `p-low` Pods left running on workers after management preemption.
