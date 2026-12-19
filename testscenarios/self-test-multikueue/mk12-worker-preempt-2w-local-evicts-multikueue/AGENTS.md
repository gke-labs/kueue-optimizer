# `mk12-worker-preempt-2w-local-evicts-multikueue` — Worker `LowerPriority` Preempts MultiKueue Workloads & Management Re-Dispatches (Twin of mk11)

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Paired Counterpart:** [`mk11-worker-preempt-2w-disabled-control`](../mk11-worker-preempt-2w-disabled-control/AGENTS.md)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk12-worker-preempt-2w-local-evicts-multikueue --namespace-prefix mk12 --base-port 16560
  ```

## Expected Metrics & Invariants

- `Worker Evictions (Section 4)`: **`worker-01` `InClusterQueue = 2`** (vs. `0` in `mk11`).
- `Per-Worker Wait (Section 3c)`: `worker-01` `p-high` `< 3.0s` (vs. `~12s` in `mk11`).
- `Completions`: All `10/10` workloads (`8` MultiKueue + `2` worker-local) complete.

## Failure Signals (Must Not Happen)

- Preempted MultiKueue workloads remaining stuck instead of retrying on Management.
