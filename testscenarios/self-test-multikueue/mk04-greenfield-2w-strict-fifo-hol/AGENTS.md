# `mk04-greenfield-2w-strict-fifo-hol` — Management `StrictFIFO` Head-of-Line Blocking Control (Twin of mk05)

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Paired Counterpart:** [`mk05-greenfield-2w-best-effort-fifo-mixed-apis`](../mk05-greenfield-2w-best-effort-fifo-mixed-apis/AGENTS.md)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk04-greenfield-2w-strict-fifo-hol --namespace-prefix mk04 --base-port 16480
  ```

## Expected Metrics & Invariants

- `Manager Wait Time (3d)`: Tail (`P90`/`P99`) exceeds `10s` because `q-small-bf-*` wait behind `q-big-blocker`.
- `Completions`: `9/9` complete.

## Failure Signals (Must Not Happen)

- `q-small-bf-*` admitting at `t=2s` under `StrictFIFO`.
