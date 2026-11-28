# MK19: Management Seniority Preemption Protecting `t0` Incumbents (`LowerOrNewerEqualPriority`, 4 Workers)

- **Category:** 4. Management-Level Preemption
- **Cluster Topology:** `1` Management (`management/`) + `4` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md), [`worker-04`](worker-04/README.md))
- **Feature Focus:** Management `withinClusterQueue: LowerOrNewerEqualPriority` across `4` workers protects all `12` older `t0` MultiKueue incumbents while preempting newer `t=2s` equal-priority backfills for `arr-older-big` (`t=1s`)

## Scenario Setup

4 workers (`4n × 4 TPU` each = `64 TPUs`). `t0`: `12` long (`18s`) + `1` short (`4s`) `p-eq (100)` `JobSet`s (`52 TPUs`). At `t=1s`, `arr-older-big` (`16 TPUs`) arrives; at `t=2s`, `3` `arr-newer-small-*` (`4 TPUs` each) backfill into `12` free TPUs (`64/64`). At `t=4s`, `init-short-00` finishes.

## Expected Behavior

When `init-short-00` finishes at `t=4s` on `worker-04`, `arr-older-big` (`t=1s`) cannot fit in `4` free TPUs and either preempts newer `arr-newer-small-*` (`NewerEqualPriority`, `<= 3` evictions) once `worker-04` frees or runs when `t0` finishes — NEVER preempting any of the `12` `init-long-*` `t0` workloads (`0` `t0` evictions).

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk19-mgr-preempt-4w-seniority-lower-or-newer
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
- [`worker-03/README.md`](worker-03/README.md)
- [`worker-04/README.md`](worker-04/README.md)
