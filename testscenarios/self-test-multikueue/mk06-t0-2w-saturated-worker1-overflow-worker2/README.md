# MK06: Saturated `t0` `worker-01` (`16/16`) Forcing Immediate Overflow to Idle `worker-02`

- **Category:** 2. Consistent t0 State Across Management & Workers
- **Cluster Topology:** `1` Management (`management/`) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Consistent `t0` MultiKueue bootstrap on `management` + `worker-01` holds `worker-01` at `16/16` TPUs so `t=2s` arrivals dispatch strictly onto idle `worker-02` with `< 3s` wait and `0` collisions

## Scenario Setup

2 workers (`32 TPUs`). `4` `t0` MultiKueue `JobSet`s (`remaining=16s`) fill `worker-01` (`16/16`); `worker-02` starts idle. At `t=2s`, `4` new `4-TPU` `JobSet`s (`8s`) arrive.

## Expected Behavior

`t=2s` offset shifts remaining runtime to `14s`; `4` `arr-spill-*` admit immediately onto `worker-02` (`< 3s` wait) while `init-w1-*` finish undisturbed on `worker-01` (`8/8` finish).

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk06-t0-2w-saturated-worker1-overflow-worker2
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
