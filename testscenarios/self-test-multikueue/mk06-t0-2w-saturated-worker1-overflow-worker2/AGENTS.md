# `mk06-t0-2w-saturated-worker1-overflow-worker2` — Saturated `t0` `worker-01` (`16/16`) Forcing Immediate Overflow to Idle `worker-02`

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk06-t0-2w-saturated-worker1-overflow-worker2 --namespace-prefix mk06 --base-port 16500
  ```

## Expected Metrics & Invariants

- `Dispatch Table`: All `4` post-`t0` arrivals run on `worker-02` while `init-w1-*` run on `worker-01` (`4` each).
- `Manager Wait Time`: `arr-spill-*` `< 3.0s`.

## Failure Signals (Must Not Happen)

- `arr-spill-*` sent to saturated `worker-01` or `t0` workloads double-counted.
