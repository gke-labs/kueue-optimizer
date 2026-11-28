# Agent Execution & Verification Guide — `mk07-t0-3w-all-workers-busy-quota-release`

> **Full 3-Worker `t0` Saturation Blocking Arrivals Until `t0` Quota Releases**

## Isolation & Run Instructions

- **Worker Count:** `3` workers (`worker-01, worker-02, worker-03`) + `1` management cluster (`4` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (up to `8` total active chambers fit safely on the 10-node cluster).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk07-t0-3w-all-workers-busy-quota-release --namespace-prefix mk07 --base-port 16450
  ```


## Expected Metrics & Invariants

- `Manager Wait Time`: `arr-wait-*` `AVG ≈ 13s–16s` (proving `t0` quota genuinely held all `48` TPUs).
- `Completions`: `18/18` complete with `0` evictions.

## Failure Signals (Must Not Happen)

- `arr-wait-*` admitting at `wall ≈ 0s` (`wait < 3s`), which would mean Management `t0` quota wasn't held.
