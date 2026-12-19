# `mk18-mgr-preempt-3w-cohort-borrow-reclaim-t0` — Management Cohort Reclaim of Borrowing `t0` MultiKueue Workloads Across 3 Workers

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `3` workers (`worker-01, worker-02, worker-03`; `4` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk18-mgr-preempt-3w-cohort-borrow-reclaim-t0 --namespace-prefix mk18 --base-port 16620
  ```

## Expected Metrics & Invariants

- `Management Evictions (4b)`: **`4` `InCohortReclamation` preemptions**.
- `Manager Admission Wait (3d)`: `cq-team-b` `AVG < 3.0s`.
- `Completions`: All `16/16` complete.

## Failure Signals (Must Not Happen)

- Cohort reclamation failing on `t0` MultiKueue workloads.
