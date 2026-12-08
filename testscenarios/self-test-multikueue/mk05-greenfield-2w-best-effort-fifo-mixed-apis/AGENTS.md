# Agent Execution & Verification Guide — `mk05-greenfield-2w-best-effort-fifo-mixed-apis`

> **Management `BestEffortFIFO` Backfill With Mixed `JobSet` + `batch/v1 Job` APIs (Twin of mk04)**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk05-greenfield-2w-best-effort-fifo-mixed-apis --namespace-prefix mk05 --base-port 16490
  ```

- **Paired Cross-Examination Counterpart:** [`mk04-greenfield-2w-strict-fifo-hol`](../mk04-greenfield-2w-strict-fifo-hol/AGENTS.md)

## Expected Metrics & Invariants

- `Manager Wait Time`: Only `q-big-blocker` waits (`~11s`); all other `8` jobs (`6` `JobSet` + `2` `Job`) admit `< 3s` (`AVG` strictly lower than `mk04`).
- `Completions`: `9/9` finish (`7` `JobSet` + `2` `batch/v1 Job`).

## Failure Signals (Must Not Happen)

- `batch/v1 Job` rejected or stuck in MultiKueue federation.
