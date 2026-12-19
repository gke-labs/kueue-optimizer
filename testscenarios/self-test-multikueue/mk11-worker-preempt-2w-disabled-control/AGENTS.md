# `mk11-worker-preempt-2w-disabled-control` — Worker Preemption Disabled Control (`worker-01` `withinClusterQueue: Never` — Twin of mk12)

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Paired Counterpart:** [`mk12-worker-preempt-2w-local-evicts-multikueue`](../mk12-worker-preempt-2w-local-evicts-multikueue/AGENTS.md)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk11-worker-preempt-2w-disabled-control --namespace-prefix mk11 --base-port 16550
  ```

## Expected Metrics & Invariants

- `Worker Evictions (Section 4)`: `worker-01 = 0`.
- `Per-Worker Wait (Section 3c)`: `worker-01` `p-high` waits `~11s–14s`.

## Failure Signals (Must Not Happen)

- Any worker eviction on `worker-01` when `withinClusterQueue: Never`.
