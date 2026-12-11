# Agent Execution & Verification Guide — `mk01-greenfield-2w-symmetric-baseline`

> **Greenfield Symmetric 2-Worker MultiKueue Saturation Baseline**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk01-greenfield-2w-symmetric-baseline --namespace-prefix mk01 --base-port 16450
  ```

## Expected Metrics & Invariants

- `Dispatch Table (Section 1)`: `FLEET TOTAL = 12`, both workers actively receive admissions.
- `Manager & Worker Wait (Section 3)`: Wave 1 `< 2s`, Wave 2 `~8s`.
- `Evictions (Section 4 & 4b)`: `0` across management and workers.

## Failure Signals (Must Not Happen)

- All `12` workloads funneling exclusively to 1 worker when both are idle, or any stuck workload.
