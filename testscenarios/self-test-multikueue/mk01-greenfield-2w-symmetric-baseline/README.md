# MK01: Greenfield Symmetric 2-Worker MultiKueue Saturation Baseline

- **Category:** 1. Greenfield MultiKueue Dispatch & Queueing
- **Cluster Topology:** `1` Management (`management/`) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** End-to-end 1+2 chamber federation, secret wiring, balanced `JobSet` dispatch across `2` symmetric workers (`8` in Wave 1 + `4` in Wave 2), `0` evictions, and fleet metrics aggregation

## Scenario Setup

2 symmetric workers (`4n × 4 TPU` each = `32 TPUs` total). At `t=0s`, `12` single-pod (`4-TPU`, `8s`) `JobSet`s arrive on Management.

## Expected Behavior

`8` `JobSet`s admit immediately (`4` on `worker-01`, `4` on `worker-02` = `32/32` TPUs) in Wave 1 (`t=0s–8s`), and the remaining `4` run in Wave 2 (`t=8s–16s`); `12/12` complete.

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk01-greenfield-2w-symmetric-baseline
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
