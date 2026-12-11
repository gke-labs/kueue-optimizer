# Agent Execution & Verification Guide — `mk04-greenfield-2w-strict-fifo-hol`

> **Management `StrictFIFO` Head-of-Line Blocking Control (Twin of mk05)**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk04-greenfield-2w-strict-fifo-hol --namespace-prefix mk04 --base-port 16480
  ```

- **Paired Cross-Examination Counterpart:** [`mk05-greenfield-2w-best-effort-fifo-mixed-apis`](../mk05-greenfield-2w-best-effort-fifo-mixed-apis/AGENTS.md)

## Expected Metrics & Invariants

- `Manager Wait Time (3d)`: Tail (`P90`/`P99`) exceeds `10s` because `q-small-bf-*` wait behind `q-big-blocker`.
- `Completions`: `9/9` complete.

## Failure Signals (Must Not Happen)

- `q-small-bf-*` admitting at `t=2s` under `StrictFIFO`.
