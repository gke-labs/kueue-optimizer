# `mk22-tas-3w-heterogeneous-tas-and-notas-pools` — Heterogeneous Federation: 2 TAS Worker Clusters + 1 No-TAS Worker Cluster

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `3` workers (`worker-01, worker-02, worker-03`; `4` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk22-tas-3w-heterogeneous-tas-and-notas-pools --namespace-prefix mk22 --base-port 16660
  ```

## Expected Metrics & Invariants

- `Dispatch Table`: `worker-01 + worker-02 == 4` (TAS) and `worker-03 == 4` (No-TAS).
- `Completions`: `8/8` finish.

## Failure Signals (Must Not Happen)

- TAS job dispatched to No-TAS `worker-03` or vice versa.
