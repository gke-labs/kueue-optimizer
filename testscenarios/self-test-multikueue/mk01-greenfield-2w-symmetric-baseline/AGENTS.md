# `mk01-greenfield-2w-symmetric-baseline` — Greenfield Symmetric 2-Worker MultiKueue Saturation Baseline

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk01-greenfield-2w-symmetric-baseline --namespace-prefix mk01 --base-port 16450
  ```

## Expected Metrics & Invariants

- `Dispatch Table (Section 1)`: `FLEET TOTAL = 12`, both workers actively receive admissions.
- `Manager & Worker Wait (Section 3)`: Wave 1 `< 2s`, Wave 2 `~8s`.
- `Evictions (Section 4 & 4b)`: `0` across management and workers.

## Failure Signals (Must Not Happen)

- All `12` workloads funneling exclusively to 1 worker when both are idle, or any stuck workload.
