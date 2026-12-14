# Agent Execution & Verification Guide — `mk19-mgr-preempt-4w-seniority-lower-or-newer`

> **Management Seniority Preemption Protecting `t0` Incumbents (`LowerOrNewerEqualPriority`, 4 Workers)**

## Isolation & Run Instructions

- **Worker Count:** `4` workers (`worker-01, worker-02, worker-03, worker-04`) + `1` management cluster (`5` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk19-mgr-preempt-4w-seniority-lower-or-newer --namespace-prefix mk19 --base-port 16630
  ```

## Expected Metrics & Invariants

- `Management Evictions (4b)`: **`3` `NewerEqualPriority` evictions** (only `arr-newer-small-*`; strictly `0` `init-long-*` `t0` evictions).
- `Manager AdmissionCheck Wait`: `arr-older-big` dispatches onto freed `worker-04` without waiting for `t=18s` `init-long-*` completion.
- `Completions`: All `17/17` complete.

## Failure Signals (Must Not Happen)

- Any `init-long-*` `t0` MultiKueue workload preempted by an equal-priority newcomer.
- `arr-older-big` stalling `~12s+` in `AdmissionCheck=Pending` after preempting `arr-newer-small-*`.
