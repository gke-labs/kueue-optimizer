# `mk03-greenfield-4w-dual-pool-isolation` — 4-Worker Dual-Pool Isolation via Distinct `MultiKueueConfig`s & `AdmissionCheck`s

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `4` workers (`worker-01, worker-02, worker-03, worker-04`; `5` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk03-greenfield-4w-dual-pool-isolation --namespace-prefix mk03 --base-port 16470
  ```

## Expected Metrics & Invariants

- `Dispatch Table`: `worker-01 + worker-02 == 6` and `worker-03 + worker-04 == 4`.
- `Completions`: `10/10` finish.

## Failure Signals (Must Not Happen)

- Any `pool-a` workload dispatched to `worker-03/04` or vice versa.
