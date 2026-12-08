# Agent Execution & Verification Guide — `mk15-worker-preempt-3w-worker-fair-sharing`

> **Worker-Level Preemption-Based Fair Sharing (`50/50`) Rebalancing MultiKueue vs. Local Queues**

## Isolation & Run Instructions

- **Worker Count:** `3` workers (`worker-01, worker-02, worker-03`) + `1` management cluster (`4` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk15-worker-preempt-3w-worker-fair-sharing --namespace-prefix mk15 --base-port 16590
  ```

## Expected Metrics & Invariants

- `Worker Evictions (Section 4)`: `worker-01` `Total Evictions = 2` (`FairSharing = 2`).
- `Completions`: `6/6` finish (`2` local on `worker-01` + `2` `t0` stayed on `worker-01` + `2` failed over to `worker-02`/`03`).

## Failure Signals (Must Not Happen)

- Per-worker `Configuration.fairSharing` ignored by chamber deployer.
