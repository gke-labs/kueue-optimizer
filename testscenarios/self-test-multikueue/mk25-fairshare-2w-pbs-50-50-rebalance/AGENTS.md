# `mk25-fairshare-2w-pbs-50-50-rebalance` — Management Preemption-Based Fair Sharing `50/50` Fleet Rebalance Across 2 Workers (Twin of mk24)

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Paired Counterpart:** [`mk24-fairshare-2w-disabled-monopolization-control`](../mk24-fairshare-2w-disabled-monopolization-control/AGENTS.md)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk25-fairshare-2w-pbs-50-50-rebalance --namespace-prefix mk25 --base-port 16690
  ```

## Expected Metrics & Invariants

- `Management Evictions (4b)`: **`4` `FairSharing` preemptions** (vs. `0` in `mk24`).
- `Manager Wait Time`: `p-victim` drops from `~15s` (`mk24`) to **`< 3.0s`**.

## Failure Signals (Must Not Happen)

- `cq-victim` starving behind `cq-greedy` `t0` workloads.
