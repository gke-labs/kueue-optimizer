# Agent Execution & Verification Guide — `mk11-worker-preempt-2w-disabled-control`

> **Worker Preemption Disabled Control (`worker-01` `withinClusterQueue: Never` — Twin of mk12)**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (up to `8` total active chambers fit safely on the 10-node cluster).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk11-worker-preempt-2w-disabled-control --namespace-prefix mk11 --base-port 16450
  ```

- **Paired Cross-Examination Counterpart:** [`mk12-worker-preempt-2w-local-evicts-multikueue`](../mk12-worker-preempt-2w-local-evicts-multikueue/AGENTS.md)

## Expected Metrics & Invariants

- `Worker Evictions (Section 4)`: `worker-01 = 0`.
- `Per-Worker Wait (Section 3c)`: `worker-01` `p-high` waits `~11s–14s`.

## Failure Signals (Must Not Happen)

- Any worker eviction on `worker-01` when `withinClusterQueue: Never`.
