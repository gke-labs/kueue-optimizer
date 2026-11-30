# MK19: Management Seniority Preemption Protecting `t0` Incumbents (`LowerOrNewerEqualPriority`, 4 Workers)

- **Category:** 4. Management-Level Preemption
- **Cluster Topology:** `1` Management (`management/`) + `4` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md), [`worker-04`](worker-04/README.md))
- **Feature Focus:** Management `withinClusterQueue: LowerOrNewerEqualPriority` across `4` workers protects all `12` older `t0` MultiKueue incumbents while preempting `3` newer `t=3s` equal-priority backfills on `worker-04` so `arr-older-big` (`t=1s`) admits immediately without stalling

## Scenario Setup

4 workers (`4n × 4 TPU` each = `64 TPUs`). `t0`: `12` long (`18s`) `p-eq (100)` `JobSet`s fill `worker-01..03` (`48 TPUs`) and `1` short (`6s`) `init-short-00` sits on `worker-04` (`52 TPUs` total, `12` free on `worker-04`). At `t=1s`, `arr-older-big` (`16 TPUs`) arrives; at `t=3s` (`+2s`), `3` `arr-newer-small-*` (`4 TPUs` each) backfill `worker-04` (`64/64`). At `t=6s`, `init-short-00` finishes on `worker-04`.

## Expected Behavior

When `init-short-00` finishes at `t=6s` on `worker-04`, `arr-older-big` (`t=1s`) preempts all `3` newer `arr-newer-small-*` (`NewerEqualPriority`, `3` evictions) without touching any `init-long-*` `t0` incumbent (`0` `t0` evictions), immediately freeing all `4` nodes (`16 TPUs`) of `worker-04` so `arr-older-big` admits cleanly with zero `AdmissionCheck=Pending` stall (`17/17` complete).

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
