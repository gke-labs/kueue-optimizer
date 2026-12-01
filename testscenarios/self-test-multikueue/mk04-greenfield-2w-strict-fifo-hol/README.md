# MK04: Management `StrictFIFO` Head-of-Line Blocking Control (Twin of mk05)

- **Category:** 1. Greenfield MultiKueue Dispatch & Queueing
- **Cluster Topology:** `1` Management (`management/`) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Baseline control verifying `StrictFIFO` holds small `t=2s` `4-TPU` MultiKueue jobs behind unschedulable `t=1s` `q-big-blocker` (`12 TPUs`) until `q-head-*` finish at `t=12s`

## Scenario Setup

2 workers (`32 TPUs`), `StrictFIFO` on management + workers. `t=0s`: `6` × `4-TPU` (`12s`) occupy `24/32` TPUs. `t=1s`: `q-big-blocker` (`12 TPUs`, `8s`) queues. `t=2s`: `2` `q-small-bf-*` (`4 TPU` each, `8s`) arrive.

## Expected Behavior

Under `StrictFIFO`, `q-big-blocker` blocks `q-small-bf-*` from backfilling into the `8` free TPUs (`q-small-bf-*` wait `~10s–12s` alongside `q-big-blocker`); all `9/9` complete.

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk04-greenfield-2w-strict-fifo-hol
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
