# Agent Execution & Verification Guide — `mk23-tas-4w-fragmented-t0-preferred-vs-required`

> **4-Worker Fragmented `t0` TAS: `required` Lands on Intact Rack (`worker-04`) While `preferred` Falls Back**

## Isolation & Run Instructions

- **Worker Count:** `4` workers (`worker-01, worker-02, worker-03, worker-04`) + `1` management cluster (`5` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (up to `8` total active chambers fit safely on the 10-node cluster).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk23-tas-4w-fragmented-t0-preferred-vs-required --namespace-prefix mk23 --base-port 16450
  ```


## Expected Metrics & Invariants

- `Manager Wait Time`: Both `p-req` and `p-pref` admit immediately (`< 3s` wait).
- `Completions`: All `9/9` complete (`7 t0 + 2 arrivals`).

## Failure Signals (Must Not Happen)

- `arr-req-rack` stalling behind fragmented `worker-01..03` instead of choosing `worker-04`.
