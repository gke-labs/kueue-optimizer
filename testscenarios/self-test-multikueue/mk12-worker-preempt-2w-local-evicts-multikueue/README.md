# MK12: Worker `LowerPriority` Preempts MultiKueue Workloads & Management Re-Dispatches (Twin of mk11)

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 3. Worker-Level Preemption
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Worker `withinClusterQueue: LowerPriority` evicts `2` running MultiKueue workloads for local `p-high` (`worker-01`), propagates remote eviction to Management (`AdmissionCheck=Retry`), and Management re-admits victims afterward
- **Setup:** Identical to `mk11` except `worker-01` `cq-mk` sets `withinClusterQueue: LowerPriority`.
- **Expected Behavior:** At `t=4s`, `worker-01` preempts `2` MultiKueue `p-low` workloads (`InClusterQueue = 2`), admits `w1-local-high-*` immediately (`< 3s` wait), Management detects remote `Evicted=True`, resets `AdmissionCheck=Retry`, and re-admits both victims cleanly (`10/10` complete).

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk12-worker-preempt-2w-local-evicts-multikueue
```
