# Agent Execution & Verification Guide — `mk20-tas-2w-notas-quota-only-control`

> **MultiKueue No-TAS Quota-Only Control (`arr-rack-4n` Packs Immediately — Twin of mk21)**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk20-tas-2w-notas-quota-only-control --namespace-prefix mk20 --base-port 16640
  ```

- **Paired Cross-Examination Counterpart:** [`mk21-tas-2w-7level-rack-packing`](../mk21-tas-2w-7level-rack-packing/AGENTS.md)

## Expected Metrics & Invariants

- `Manager Wait Time`: `p-low` (`arr-rack-4n`) admits immediately (`< 3s`).
- `Completions`: `5/5` finish.

## Failure Signals (Must Not Happen)

- `arr-rack-4n` waiting `~11s` without TAS constraints.
