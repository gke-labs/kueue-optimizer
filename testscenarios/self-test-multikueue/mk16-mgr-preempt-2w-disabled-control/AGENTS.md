# `mk16-mgr-preempt-2w-disabled-control` — Management Preemption Disabled Control (`withinClusterQueue: Never` — Twin of mk17)

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Paired Counterpart:** [`mk17-mgr-preempt-2w-intra-cq-priority`](../mk17-mgr-preempt-2w-intra-cq-priority/AGENTS.md)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk16-mgr-preempt-2w-disabled-control --namespace-prefix mk16 --base-port 16600
  ```

## Expected Metrics & Invariants

- `Management Evictions (4b)`: `0`.
- `Manager Admission Wait (3d)`: `p-high` waits `~11s–14s`.
- `Completions`: `12/12` finished across workers.

## Failure Signals (Must Not Happen)

- Any management or worker eviction when `withinClusterQueue: Never`.
