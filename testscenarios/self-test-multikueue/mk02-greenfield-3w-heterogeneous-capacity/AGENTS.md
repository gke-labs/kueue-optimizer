# `mk02-greenfield-3w-heterogeneous-capacity` — Heterogeneous 3-Worker Fitness Routing (`2n / 4n / 6n` Workers)

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `3` workers (`worker-01, worker-02, worker-03`; `4` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk02-greenfield-3w-heterogeneous-capacity --namespace-prefix mk02 --base-port 16460
  ```

## Expected Metrics & Invariants

- `Dispatch Table`: `worker-01` admits only `4-TPU` small jobs; all `16-TPU` jobs finish cleanly via `worker-02`/`03`.
- `Completions`: `8/8` complete.

## Failure Signals (Must Not Happen)

- `gf-big16-*` admitted onto `2`-node `worker-01` and deadlocking in `Pending` pods.
