# `mk24-fairshare-2w-disabled-monopolization-control` — Management Fair Sharing Disabled Control (`nominalQuota: 0` Classical Preemption — Twin of mk25)

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Paired Counterpart:** [`mk25-fairshare-2w-pbs-50-50-rebalance`](../mk25-fairshare-2w-pbs-50-50-rebalance/AGENTS.md)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk24-fairshare-2w-disabled-monopolization-control --namespace-prefix mk24 --base-port 16680
  ```

## Expected Metrics & Invariants

- `Management Evictions (4b)`: Strictly **`0`**.
- `Manager Wait Time`: `p-victim` waits `~14s–17s`.

## Failure Signals (Must Not Happen)

- Any `FairSharing` eviction when `fairSharing` is omitted in Management `Configuration`.
