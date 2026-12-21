# `mk10-t0-4w-tas-occupied-racks-and-arrivals` — Consistent 4-Worker TAS `t0` Rack Occupancy (`DelayedTopologyRequest`) & Rack-1 Arrivals

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `4` workers (`worker-01, worker-02, worker-03, worker-04`; `5` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk10-t0-4w-tas-occupied-racks-and-arrivals --namespace-prefix mk10 --base-port 16540
  ```

## Expected Metrics & Invariants

- `Dispatch Table`: `worker-01..04` each run `1` `t0` workload (Rack 0) + `1` arriving workload (Rack 1).
- `Manager Wait Time`: `arr-tas-r1-*` `AVG < 3.0s`.

## Failure Signals (Must Not Happen)

- `OutOfSync` deletes on Management for `t0` TAS workloads missing `DelayedTopologyRequest` sync.
