# MK05: Management `BestEffortFIFO` Backfill With Mixed `JobSet` + `batch/v1 Job` APIs (Twin of mk04)

- **Category:** 1. Greenfield MultiKueue Dispatch & Queueing
- **Cluster Topology:** `1` Management (`management/`) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Identical traffic to `mk04` with `BestEffortFIFO` and `batch/v1 Job` backfill jobs: verifies both `JobSet` & `Job` MultiKueue adapters in one run and eliminates HOL blocking for `q-small-bf-*`

## Scenario Setup

Identical capacity & timings to `mk04`, switching `queueingStrategy: BestEffortFIFO` and submitting `q-small-bf-*` (`t=2s`) as `batch/v1 Job`s (`managedBy: kueue.x-k8s.io/multikueue`).

## Expected Behavior

`q-small-bf-*` (`Job`) backfill immediately (`wait < 3s`) into the `8` free TPUs across `worker-01/02` while `q-big-blocker` (`JobSet`) waits for Wave 1; `9/9` complete with lower average wait than `mk04`.

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk05-greenfield-2w-best-effort-fifo-mixed-apis
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
