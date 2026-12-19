# MK16: Management Preemption Disabled Control (`withinClusterQueue: Never` — Twin of mk17)

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 4. Management-Level Preemption
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Baseline control where management `withinClusterQueue: Never` protects `8` running `p-low` MultiKueue workloads across `2` workers while `4` `p-high` challengers queue `~12s`
- **Setup:** 2 workers (`4n × 4 TPU` each = `32 TPUs`). Management `cq-mk` (`32 TPUs`, `withinClusterQueue: Never`). At `t=0s`, `8` `p-low (100)` `JobSet`s (`16s`) saturate `32/32` TPUs. At `t=4s`, `4` `p-high (300)` `JobSet`s (`8s`) arrive on management.
- **Expected Behavior:** Zero evictions occur on either management or workers; `p-high` waits `~12s` until `t=16s`, and all `12/12` finish cleanly.

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk16-mgr-preempt-2w-disabled-control
```
