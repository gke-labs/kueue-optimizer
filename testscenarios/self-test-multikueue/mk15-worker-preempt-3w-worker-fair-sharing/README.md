# MK15: Worker-Level Preemption-Based Fair Sharing (`50/50`) Rebalancing MultiKueue vs. Local Queues

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 3. Worker-Level Preemption
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `3` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md))
- **Feature Focus:** Per-chamber `Configuration.fairSharing` enabled specifically on `worker-01` (and explicitly disabled on `management`, `worker-02`, and `worker-03`) evicts `2` `t0` MultiKueue workloads for `2` local `cq-local` challengers (`FairSharing = 2` on `worker-01`), failing evicted jobs over to `worker-02`/`03`
- **Setup:** 3 workers (`48 TPUs`). `management`, `worker-02`, and `worker-03` explicitly disable `fairSharing` via `Configuration`; ONLY `worker-01` enables `fairSharing` across `w1-fs-cohort` (`cq-mk` weight `1`, `cq-local` weight `1`). `t0`: `4` MultiKueue workloads (`16/16` TPUs) occupy `worker-01`; `worker-02`/`03` are idle. `t=3s`: `2` `4-TPU` `lq-local` jobs arrive on `worker-01`.
- **Expected Behavior:** `worker-01` Fair Sharing evicts `2` MultiKueue `t0` workloads (`FairSharing = 2` on `worker-01`), admitting `w1-fs-local-*` `< 3s` while Management immediately fails those `2` jobs over to `worker-02`/`03` (`6/6` finish).

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk15-worker-preempt-3w-worker-fair-sharing
```
