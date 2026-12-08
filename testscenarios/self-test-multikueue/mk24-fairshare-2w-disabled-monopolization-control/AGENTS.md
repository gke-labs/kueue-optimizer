# Agent Execution & Verification Guide — `mk24-fairshare-2w-disabled-monopolization-control`

> **Management Fair Sharing Disabled Control (`nominalQuota: 0` Classical Preemption — Twin of mk25)**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk24-fairshare-2w-disabled-monopolization-control --namespace-prefix mk24 --base-port 16680
  ```

- **Paired Cross-Examination Counterpart:** [`mk25-fairshare-2w-pbs-50-50-rebalance`](../mk25-fairshare-2w-pbs-50-50-rebalance/AGENTS.md)

## Expected Metrics & Invariants

- `Management Evictions (4b)`: Strictly **`0`**.
- `Manager Wait Time`: `p-victim` waits `~14s–17s`.

## Failure Signals (Must Not Happen)

- Any `FairSharing` eviction when `fairSharing` is omitted in Management `Configuration`.
