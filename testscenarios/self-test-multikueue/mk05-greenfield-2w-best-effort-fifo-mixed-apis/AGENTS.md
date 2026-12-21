# `mk05-greenfield-2w-best-effort-fifo-mixed-apis` — Management `BestEffortFIFO` Backfill With Mixed `JobSet` + `batch/v1 Job` APIs (Twin of mk04)

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Paired Counterpart:** [`mk04-greenfield-2w-strict-fifo-hol`](../mk04-greenfield-2w-strict-fifo-hol/AGENTS.md)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk05-greenfield-2w-best-effort-fifo-mixed-apis --namespace-prefix mk05 --base-port 16490
  ```

## Expected Metrics & Invariants

- `Manager Wait Time`: Only `q-big-blocker` waits (`~11s`); all other `8` jobs (`6` `JobSet` + `2` `Job`) admit `< 3s` (`AVG` strictly lower than `mk04`).
- `Completions`: `9/9` finish (`7` `JobSet` + `2` `batch/v1 Job`).

## Failure Signals (Must Not Happen)

- `batch/v1 Job` rejected or stuck in MultiKueue federation.
