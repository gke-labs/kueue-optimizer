# MK13: Worker Preemption of `t0` MultiKueue Workloads With Cross-Worker Failover to `worker-02`

- **Category:** 3. Worker-Level Preemption
- **Cluster Topology:** `1` Management (`management/`) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Local `p-high` job on `worker-01` preempts `2` pre-admitted `t0` MultiKueue workloads, triggering Management `AdmissionCheck=Retry` and immediate cross-worker failover onto idle `worker-02`

## Scenario Setup

2 workers (`32 TPUs`). `t0`: `worker-01` holds `4` `t0` MultiKueue `p-low (100)` jobs (`remaining=16s`); `worker-02` is idle (`0/16` TPUs). `t=3s`: `worker-01` submits `2` local `p-high (300)` jobs (`10s`).

## Expected Behavior

`worker-01` preempts `2` `t0-w1-low-*` jobs (`InClusterQueue = 2` on `worker-01`); Management catches the remote eviction and fails both `t0-w1-low-*` jobs over to idle `worker-02`, finishing `6/6` cleanly.

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk13-worker-preempt-2w-evict-t0-and-failover
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
