# MK18: Management Cohort Reclaim of Borrowing `t0` MultiKueue Workloads Across 3 Workers

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 4. Management-Level Preemption
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `3` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md))
- **Feature Focus:** Management `Cohort` (`fairSharing` disabled via `Configuration`) enables `cq-team-a` to borrow `24` nominal TPUs across `3` workers at `t0`, then `cq-team-b` arrivals reclaim nominal quota (`InCohortReclamation = 4` on management)
- **Setup:** 3 workers (`48 TPUs`). Management `Configuration` omits `fairSharing` (Classical Preemption) with `mgr-cohort` (`cq-team-a` nominal `24`, `cq-team-b` nominal `24`, `reclaimWithinCohort: Any`). At `t0`, `cq-team-a` runs `12` `t0` MultiKueue `JobSet`s (`48/48` TPUs, `remaining=16s`). At `t=3s`, `cq-team-b` submits `4` `4-TPU` `JobSet`s (`8s`).
- **Expected Behavior:** Management immediately triggers `InCohortReclamation` (`4` evictions of `cq-team-a` `t0` workloads), deletes their remote worker pods, admits `cq-team-b` in `< 3s`, and re-admits all `4` evicted `t0` `JobSet`s once `cq-team-b` finishes (`16/16` total complete).

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk18-mgr-preempt-3w-cohort-borrow-reclaim-t0
```
