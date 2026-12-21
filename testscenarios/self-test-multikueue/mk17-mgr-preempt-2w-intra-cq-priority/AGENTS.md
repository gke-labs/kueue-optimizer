# `mk17-mgr-preempt-2w-intra-cq-priority` — Management Intra-CQ Priority Preemption & Remote Worker Cleanup (`LowerPriority` — Twin of mk16)

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Paired Counterpart:** [`mk16-mgr-preempt-2w-disabled-control`](../mk16-mgr-preempt-2w-disabled-control/AGENTS.md)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk17-mgr-preempt-2w-intra-cq-priority --namespace-prefix mk17 --base-port 16610
  ```

## Expected Metrics & Invariants

- `Management Evictions (4b)`: **`4` `InClusterQueue` preemptions** (contrasting with `0` in `mk16`).
- `Manager Admission Wait (3d)`: `p-high` `AVG < 3.0s` (vs. `~12s` in `mk16`).
- `Completions`: All `12/12` complete.

## Failure Signals (Must Not Happen)

- Orphaned `p-low` Pods left running on workers after management preemption.
