# `mk20-tas-2w-notas-quota-only-control` — MultiKueue No-TAS Quota-Only Control (`arr-rack-4n` Packs Immediately — Twin of mk21)

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Paired Counterpart:** [`mk21-tas-2w-7level-rack-packing`](../mk21-tas-2w-7level-rack-packing/AGENTS.md)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk20-tas-2w-notas-quota-only-control --namespace-prefix mk20 --base-port 16640
  ```

## Expected Metrics & Invariants

- `Manager Wait Time`: `p-low` (`arr-rack-4n`) admits immediately (`< 3s`).
- `Completions`: `5/5` finish.

## Failure Signals (Must Not Happen)

- `arr-rack-4n` waiting `~11s` without TAS constraints.
