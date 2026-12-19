# MK05: Management `BestEffortFIFO` Backfill With Mixed `JobSet` + `batch/v1 Job` APIs (Twin of mk04)

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 1. Greenfield MultiKueue Dispatch & Queueing
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Same traffic and timing geometry as `mk04`, switching `queueingStrategy` to `BestEffortFIFO` and submitting `q-small-bf-*` as `batch/v1 Job`s (verifying both `BestEffortFIFO` backfill and mixed `JobSet` + `Job` MultiKueue adapters in one run; note the `JobSet` -> `Job` kind change alongside `StrictFIFO` -> `BestEffortFIFO`)
- **Setup:** Same capacity & timings as `mk04`, switching `queueingStrategy: BestEffortFIFO` and submitting `q-small-bf-*` (`t=2s`) as `batch/v1 Job`s (`managedBy: kueue.x-k8s.io/multikueue`). Note: two properties change relative to `mk04` (`queueingStrategy` and backfill API kind), so compare aggregate wait-time relief against `mk04` while also verifying `batch/v1 Job` adapter parity.
- **Expected Behavior:** `q-small-bf-*` (`Job`) backfill immediately (`wait < 3s`) into the `8` free TPUs across `worker-01/02` while `q-big-blocker` (`JobSet`) waits for Wave 1; `9/9` complete with lower average wait than `mk04`.

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk05-greenfield-2w-best-effort-fifo-mixed-apis
```
