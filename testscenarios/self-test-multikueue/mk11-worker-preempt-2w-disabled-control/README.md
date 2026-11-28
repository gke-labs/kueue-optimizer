# MK11: Worker Preemption Disabled Control (`worker-01` `withinClusterQueue: Never` — Twin of mk12)

- **Category:** 3. Worker-Level Preemption
- **Cluster Topology:** `1` Management (`management/`) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Baseline control: `worker-01` keeps `withinClusterQueue: Never`, so `w1-local-high-*` (`t=4s`) wait `~12s` behind saturated MultiKueue `p-low` jobs (`0` evictions)

## Scenario Setup

2 workers (`32 TPUs`). `t=0s`: `8` `p-low (100)` MultiKueue `JobSet`s (`16s`) saturate both workers. `t=4s`: `worker-01` receives `2` local `p-high (300)` `JobSet`s (`8s`) while `worker-01` has `withinClusterQueue: Never`.

## Expected Behavior

Zero evictions occur; `w1-local-high-*` wait `~12s` until `mk-low-*` complete (`10/10` total finish).

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk11-worker-preempt-2w-disabled-control
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
