# `mk21-tas-2w-7level-rack-packing` — MultiKueue 7-Level TAS Rack Contiguity Constraint (Twin of mk20)

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Paired Counterpart:** [`mk20-tas-2w-notas-quota-only-control`](../mk20-tas-2w-notas-quota-only-control/AGENTS.md)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk21-tas-2w-7level-rack-packing --namespace-prefix mk21 --base-port 16650
  ```

## Expected Metrics & Invariants

- `Manager Wait Time`: `p-low` wait jumps from `< 3s` (`mk20`) to **`~10s–13s`**.
- `cluster-scraper`: Preserves `Topology` CR and `podSetAssignments[].topologyAssignment` on `t0` and arriving TAS workloads.
- `Completions`: `5/5` complete.

## Failure Signals (Must Not Happen)

- `arr-rack-4n` admitting at `t=1s` across two split racks (`node-01..03 + node-05`).
