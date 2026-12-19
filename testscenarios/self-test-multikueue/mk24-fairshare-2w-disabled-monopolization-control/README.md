# MK24: Management Fair Sharing Disabled Control (`nominalQuota: 0` Classical Preemption — Twin of mk25)

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 6. Fair Sharing at Management & Fleet Level
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Management `Configuration` omits `fairSharing`: under Classical Preemption with `nominalQuota: 0`, greedy `t0` monopolizer holds `32/32` fleet TPUs while `cq-victim` starves `~15s` (`0` evictions)
- **Setup:** 2 workers (`32 TPUs`), Cohort `mgr-fs-cohort (32 TPUs)`, `cq-greedy (nominal: 0)` and `cq-victim (nominal: 0)`. At `t0`, `cq-greedy` holds all `32/32` TPUs (`18s` remaining). At `t=3s`, `cq-victim` submits `4` `4-TPU` jobs (`8s`).
- **Expected Behavior:** Because global Fair Sharing is disabled and `cq-victim` has `nominalQuota: 0`, Classical Preemption issues `0` evictions; `cq-victim` waits `~15s` until `t=18s` (`12/12` complete).

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk24-fairshare-2w-disabled-monopolization-control
```
