# `mk19-mgr-preempt-4w-seniority-lower-or-newer` — Management Seniority Preemption Protecting `t0` Incumbents (`LowerOrNewerEqualPriority`, 4 Workers)

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `4` workers (`worker-01, worker-02, worker-03, worker-04`; `5` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk19-mgr-preempt-4w-seniority-lower-or-newer --namespace-prefix mk19 --base-port 16630
  ```

## Expected Metrics & Invariants

- `Management Evictions (4b)`: **`3` `NewerEqualPriority` evictions** (only `arr-newer-small-*`; strictly `0` `init-long-*` `t0` evictions).
- `Manager AdmissionCheck Wait`: `arr-older-big` dispatches onto freed `worker-04` without waiting for `t=18s` `init-long-*` completion.
- `Completions`: All `17/17` complete.

## Failure Signals (Must Not Happen)

- Any `init-long-*` `t0` MultiKueue workload preempted by an equal-priority newcomer.
- `arr-older-big` stalling `~12s+` in `AdmissionCheck=Pending` after preempting `arr-newer-small-*`.
