# MK17: Management Intra-CQ Priority Preemption & Remote Worker Cleanup (`LowerPriority` — Twin of mk16)

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 4. Management-Level Preemption
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Management `withinClusterQueue: LowerPriority` preempts `4` running `p-low` workloads on management (`InClusterQueue = 4`), garbage-collects their remote worker objects, admits `4` `p-high` immediately, and re-admits all `4` victims
- **Setup:** Identical to `mk16` except Management `cq-mk` sets `withinClusterQueue: LowerPriority` (`workers` keep `withinClusterQueue: Never`).
- **Expected Behavior:** At `t=4s`, Management Kueue preempts `4` `p-low` workloads (`4` `InClusterQueue` evictions on management), deletes their remote `JobSet`/`Workload` pairs on `worker-01`/`worker-02`, runs all `4` `p-high` jobs immediately (`wait < 3s`), then re-admits the `4` `p-low` victims after `p-high` completes (`12/12` total completions).

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk17-mgr-preempt-2w-intra-cq-priority
```
