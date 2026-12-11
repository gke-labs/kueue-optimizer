# Agent Execution & Verification Guide — `mk21-tas-2w-7level-rack-packing`

> **MultiKueue 7-Level TAS Rack Contiguity Constraint (Twin of mk20)**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk21-tas-2w-7level-rack-packing --namespace-prefix mk21 --base-port 16650
  ```

- **Paired Cross-Examination Counterpart:** [`mk20-tas-2w-notas-quota-only-control`](../mk20-tas-2w-notas-quota-only-control/AGENTS.md)

## Expected Metrics & Invariants

- `Manager Wait Time`: `p-low` wait jumps from `< 3s` (`mk20`) to **`~10s–13s`**.
- `cluster-scraper`: Preserves `Topology` CR and `podSetAssignments[].topologyAssignment` on `t0` and arriving TAS workloads.
- `Completions`: `5/5` complete.

## Failure Signals (Must Not Happen)

- `arr-rack-4n` admitting at `t=1s` across two split racks (`node-01..03 + node-05`).
