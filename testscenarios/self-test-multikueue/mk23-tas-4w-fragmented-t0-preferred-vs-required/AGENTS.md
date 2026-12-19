# `mk23-tas-4w-fragmented-t0-preferred-vs-required` — 4-Worker Fragmented `t0` TAS: `required` Lands on Intact Rack (`worker-04`) While `preferred` Falls Back

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `4` workers (`worker-01, worker-02, worker-03, worker-04`; `5` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk23-tas-4w-fragmented-t0-preferred-vs-required --namespace-prefix mk23 --base-port 16670
  ```

## Expected Metrics & Invariants

- `Manager Wait Time`: Both `p-req` and `p-pref` admit immediately (`< 3s` wait).
- `Completions`: All `9/9` complete (`7 t0 + 2 arrivals`).

## Failure Signals (Must Not Happen)

- `arr-req-rack` stalling behind fragmented `worker-01..03` instead of choosing `worker-04`.
