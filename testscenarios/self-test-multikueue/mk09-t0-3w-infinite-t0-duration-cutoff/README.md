# MK09: Infinite `t0` MultiKueue Incumbents (`24/48` TPUs) With `--duration 20s` Cutoff

- **Category:** 2. Consistent t0 State Across Management & Workers
- **Cluster Topology:** `1` Management (`management/`) + `3` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md))
- **Feature Focus:** Infinite (`864000s` placeholder with `infinite-duration: "true"`) `t0` MultiKueue `JobSet`s stay running across the `20s` eval window (`ACTIVE AT END ≈ 50%`) while `6` finite `8s` arrivals share the remaining `24` TPUs (`COMPLETED ONLY > 0%`)

## Scenario Setup

3 workers (`48 TPUs`). `6` infinite `t0` MultiKueue workloads hold `2` nodes per worker (`24/48` TPUs). `6` finite `4-TPU` (`8s`) arrivals run in the free `24` TPUs under `--duration 20s`.

## Expected Behavior

All `6` finite arrivals complete in `< 12s`; the `6` infinite `t0` workloads remain active until `--duration 20s` cutoff, where `Section 5` reports `~50%` `ACTIVE AT END` plus completed arrivals.

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk09-t0-3w-infinite-t0-duration-cutoff --duration 20s
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
- [`worker-03/README.md`](worker-03/README.md)
