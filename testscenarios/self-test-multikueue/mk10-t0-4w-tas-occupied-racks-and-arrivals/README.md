# MK10: Consistent 4-Worker TAS `t0` Rack Occupancy (`DelayedTopologyRequest`) & Rack-1 Arrivals

- **Category:** 2. Consistent t0 State Across Management & Workers
- **Cluster Topology:** `1` Management (`management/`) + `4` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md), [`worker-04`](worker-04/README.md))
- **Feature Focus:** Synchronizes `topologyAssignment` and `delayedTopologyRequest: Ready` for `4` full-rack `t0` TAS workloads across `4` workers while `4` new full-rack TAS arrivals immediately pack onto free Rack 1

## Scenario Setup

4 TAS workers (`8n × 4 TPU` each = `2` racks/worker, `128 TPUs`). `t0`: `4` `4`-pod TAS workloads (`remaining=16s`) occupy Rack 0 (`node-00..03`) on each worker. `t=1s`: `4` new `4`-pod TAS `JobSet`s (`8s`) arrive.

## Expected Behavior

`arr-tas-r1-*` immediately place onto intact Rack 1 (`node-04..07`) of all `4` workers (`< 3s` wait, `0` evictions, `8/8` TAS completions).

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk10-t0-4w-tas-occupied-racks-and-arrivals
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
- [`worker-03/README.md`](worker-03/README.md)
- [`worker-04/README.md`](worker-04/README.md)
