# `mk09-t0-3w-infinite-t0-duration-cutoff` — Infinite `t0` MultiKueue Incumbents (`24/48` TPUs) With `--duration 20s` Cutoff

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `3` workers (`worker-01, worker-02, worker-03`; `4` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk09-t0-3w-infinite-t0-duration-cutoff --duration 20s --namespace-prefix mk09 --base-port 16530
  ```

## Expected Metrics & Invariants

- `Fleet Saturation (Section 5a)`: `ACTIVE AT END ≈ 45%–55%`, `COMPLETED ONLY ≈ 18%–25%`, `EFFECTIVE SAT ≈ 65%–78%`.
- `Manager Status`: `6` finished + `6` admitted active at cutoff.

## Failure Signals (Must Not Happen)

- Infinite `t0` workloads terminating early before `--duration 20s` cutoff.
