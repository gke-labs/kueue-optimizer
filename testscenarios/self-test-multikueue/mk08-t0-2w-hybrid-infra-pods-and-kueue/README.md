# MK08: Hybrid `t0` Worker Partitioning: Non-Kueue `infra-pods` + MultiKueue `t0` Workloads + Arrivals

- **Category:** 2. Consistent t0 State Across Management & Workers
- **Cluster Topology:** `1` Management (`management/`) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Separates non-Kueue `infra-pods` (`8 TPUs` on `worker-01`) from `t0` MultiKueue workloads (`8` on `worker-01`, `8` on `worker-02`), routing `2` new arrivals onto free `worker-02` nodes with zero node collisions

## Scenario Setup

2 workers (`32 TPUs`). `worker-01` holds `2` non-Kueue `infra-pods` (`8 TPUs`) + `2` `t0` MultiKueue jobs (`8 TPUs`, CQ quota `8`). `worker-02` holds `2` `t0` MultiKueue jobs (`8 TPUs`) + `8` free TPUs. `2` `4-TPU` arrivals (`8s`) arrive at `t=0s`.

## Expected Behavior

`infra-pods` consume `0` Kueue quota while physically pinning `w01-node-00..01`; `arr-hyb-*` land on `worker-02`'s free `w02-node-02..03` (`6/6` Kueue jobs complete, `0` evictions).

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk08-t0-2w-hybrid-infra-pods-and-kueue
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
