# `mk15-worker-preempt-3w-worker-fair-sharing` — Worker-Level Preemption-Based Fair Sharing (`50/50`) Rebalancing MultiKueue vs. Local Queues

> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).

- **Topology:** `1` management + `3` workers (`worker-01, worker-02, worker-03`; `4` chambers total)
- **Run:**
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk15-worker-preempt-3w-worker-fair-sharing --namespace-prefix mk15 --base-port 16590
  ```

## Expected Metrics & Invariants

- `Worker Evictions (Section 4)`: `worker-01` `Total Evictions = 2` (`FairSharing = 2`).
- `Completions`: `6/6` finish (`2` local on `worker-01` + `2` `t0` stayed on `worker-01` + `2` failed over to `worker-02`/`03`).

## Failure Signals (Must Not Happen)

- Per-worker `Configuration.fairSharing` ignored by chamber deployer.
