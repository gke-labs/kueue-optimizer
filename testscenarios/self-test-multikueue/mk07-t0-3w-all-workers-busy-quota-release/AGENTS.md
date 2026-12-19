# `mk07-t0-3w-all-workers-busy-quota-release` — Full 3-Worker `t0` Saturation Blocking Arrivals Until `t0` Quota Releases

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `3` workers (`worker-01, worker-02, worker-03`; `4` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk07-t0-3w-all-workers-busy-quota-release --namespace-prefix mk07 --base-port 16510
  ```

## Expected Metrics & Invariants

- `Manager Wait Time`: `arr-wait-*` `AVG ≈ 13s–16s` (proving `t0` quota genuinely held all `48` TPUs).
- `Completions`: `18/18` complete with `0` evictions.

## Failure Signals (Must Not Happen)

- `arr-wait-*` admitting at `wall ≈ 0s` (`wait < 3s`), which would mean Management `t0` quota wasn't held.
