# `mk08-t0-2w-hybrid-infra-pods-and-kueue` — Hybrid `t0` Worker Partitioning: Non-Kueue `infra-pods` + MultiKueue `t0` Workloads + Arrivals

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk08-t0-2w-hybrid-infra-pods-and-kueue --namespace-prefix mk08 --base-port 16520
  ```

## Expected Metrics & Invariants

- `Completions`: All `6/6` MultiKueue workloads finish cleanly without Pod scheduling errors on `worker-01`.

## Failure Signals (Must Not Happen)

- `worker-01` `infra-pods` treated as MultiKueue workloads or leaking onto Management.
