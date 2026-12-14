# Agent Execution & Verification Guide — `mk02-greenfield-3w-heterogeneous-capacity`

> **Heterogeneous 3-Worker Fitness Routing (`2n / 4n / 6n` Workers)**

## Isolation & Run Instructions

- **Worker Count:** `3` workers (`worker-01, worker-02, worker-03`) + `1` management cluster (`4` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk02-greenfield-3w-heterogeneous-capacity --namespace-prefix mk02 --base-port 16460
  ```

## Expected Metrics & Invariants

- `Dispatch Table`: `worker-01` admits only `4-TPU` small jobs; all `16-TPU` jobs finish cleanly via `worker-02`/`03`.
- `Completions`: `8/8` complete.

## Failure Signals (Must Not Happen)

- `gf-big16-*` admitted onto `2`-node `worker-01` and deadlocking in `Pending` pods.
