# `mk14-worker-preempt-3w-cohort-reclaim-on-worker` — Worker-Level Cohort Borrow & Reclaim Preempting MultiKueue With Sibling Failover

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `3` workers (`worker-01, worker-02, worker-03`; `4` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk14-worker-preempt-3w-cohort-reclaim-on-worker --namespace-prefix mk14 --base-port 16580
  ```

## Expected Metrics & Invariants

- `Worker Evictions (Section 4)`: `worker-01` `Total Reclaims = 1` (`InCohortReclamation = 1`).
- `Completions`: All `5/5` workloads finish cleanly.

## Failure Signals (Must Not Happen)

- `cq-local` blocked on `worker-01` while `cq-mk` holds borrowed quota.
- `t0-w1-mk-small-*` (`p-keep=200`, older) evicted ahead of `t0-w1-mk-borrow-2n` (`p-borrow=100`, newer).
