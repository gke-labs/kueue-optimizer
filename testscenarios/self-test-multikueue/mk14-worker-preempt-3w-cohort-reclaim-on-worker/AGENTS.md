# Agent Execution & Verification Guide — `mk14-worker-preempt-3w-cohort-reclaim-on-worker`

> **Worker-Level Cohort Borrow & Reclaim Preempting MultiKueue With Sibling Failover**

## Isolation & Run Instructions

- **Worker Count:** `3` workers (`worker-01, worker-02, worker-03`) + `1` management cluster (`4` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk14-worker-preempt-3w-cohort-reclaim-on-worker --namespace-prefix mk14 --base-port 16580
  ```

## Expected Metrics & Invariants

- `Worker Evictions (Section 4)`: `worker-01` `Total Reclaims = 1` (`InCohortReclamation = 1`).
- `Completions`: All `5/5` workloads finish cleanly.

## Failure Signals (Must Not Happen)

- `cq-local` blocked on `worker-01` while `cq-mk` holds borrowed quota.
- `t0-w1-mk-small-*` (`p-keep=200`, older) evicted ahead of `t0-w1-mk-borrow-2n` (`p-borrow=100`, newer).
