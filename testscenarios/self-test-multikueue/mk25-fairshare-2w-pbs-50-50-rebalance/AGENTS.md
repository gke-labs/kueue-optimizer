# Agent Execution & Verification Guide — `mk25-fairshare-2w-pbs-50-50-rebalance`

> **Management Preemption-Based Fair Sharing `50/50` Fleet Rebalance Across 2 Workers (Twin of mk24)**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk25-fairshare-2w-pbs-50-50-rebalance --namespace-prefix mk25 --base-port 16690
  ```

- **Paired Cross-Examination Counterpart:** [`mk24-fairshare-2w-disabled-monopolization-control`](../mk24-fairshare-2w-disabled-monopolization-control/AGENTS.md)

## Expected Metrics & Invariants

- `Management Evictions (4b)`: **`4` `FairSharing` preemptions** (vs. `0` in `mk24`).
- `Manager Wait Time`: `p-victim` drops from `~15s` (`mk24`) to **`< 3.0s`**.

## Failure Signals (Must Not Happen)

- `cq-victim` starving behind `cq-greedy` `t0` workloads.
