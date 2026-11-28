# Agent Execution & Verification Guide — `mk26-fairshare-3w-asymmetric-3to1-and-afs`

> **Management `3:1` Asymmetric Fair Sharing + `AdmissionFairSharing` Across 3 Workers**

## Isolation & Run Instructions

- **Worker Count:** `3` workers (`worker-01, worker-02, worker-03`) + `1` management cluster (`4` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (up to `8` total active chambers fit safely on the 10-node cluster).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk26-fairshare-3w-asymmetric-3to1-and-afs --namespace-prefix mk26 --base-port 16450
  ```


## Expected Metrics & Invariants

- `Management Evictions (4b)`: **`9` `FairSharing` preemptions** (`3:1` asymmetric DRS split across `48` TPUs).
- `Manager Wait Time`: `p-gold` `AVG < 3.0s`.
- `Completions`: `21/21` finish.

## Failure Signals (Must Not Happen)

- `cq-gold` restricted to `50%` (`6` jobs) instead of `75%` (`9` jobs), or `Configuration.admissionFairSharing` rejected on chamber startup.
