# Agent Execution & Verification Guide — `mk06-t0-2w-saturated-worker1-overflow-worker2`

> **Saturated `t0` `worker-01` (`16/16`) Forcing Immediate Overflow to Idle `worker-02`**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk06-t0-2w-saturated-worker1-overflow-worker2 --namespace-prefix mk06 --base-port 16500
  ```

## Expected Metrics & Invariants

- `Dispatch Table`: All `4` post-`t0` arrivals run on `worker-02` while `init-w1-*` run on `worker-01` (`4` each).
- `Manager Wait Time`: `arr-spill-*` `< 3.0s`.

## Failure Signals (Must Not Happen)

- `arr-spill-*` sent to saturated `worker-01` or `t0` workloads double-counted.
