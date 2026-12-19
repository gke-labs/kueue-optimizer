# `mk13-worker-preempt-2w-evict-t0-and-failover` — Worker Preemption of `t0` MultiKueue Workloads With Cross-Worker Failover to `worker-02`

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `2` workers (`worker-01, worker-02`; `3` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk13-worker-preempt-2w-evict-t0-and-failover --namespace-prefix mk13 --base-port 16570
  ```

## Expected Metrics & Invariants

- `Worker Evictions (Section 4)`: `worker-01` `InClusterQueue = 2`.
- `Dispatch Table`: `worker-02` receives the `2` failed-over `t0` workloads.
- `Completions`: All `6/6` complete.

## Failure Signals (Must Not Happen)

- Preempted `t0` workload unable to move to `worker-02` because of stale worker `nodeSelector` on Management.
