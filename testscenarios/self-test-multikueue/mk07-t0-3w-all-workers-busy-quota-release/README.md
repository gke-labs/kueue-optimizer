# MK07: Full 3-Worker `t0` Saturation Blocking Arrivals Until `t0` Quota Releases

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 2. Consistent t0 State Across Management & Workers
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `3` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md))
- **Feature Focus:** Verifies Management & all `3` worker chambers enforce `48/48` `t0` quota occupancy (`12` paired `t0` workloads) and hold `6` `t=2s` arrivals `Pending` for `~14s` until `t0` finishes cleanly
- **Setup:** 3 workers (`48 TPUs`). `t0`: `12` MultiKueue `JobSet`s (`remaining=16s`, `4` per worker) fill `48/48` TPUs. `t=2s` (jumps `+2s` -> remaining `14s`): `6` new `4-TPU` `JobSet`s (`8s`) arrive.
- **Expected Behavior:** `arr-wait-*` stay `Pending` on Management for `~13s–15s` until `init-full-*` finish cleanly, then admit across all `3` workers (`18/18` finish, `0` evictions).

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk07-t0-3w-all-workers-busy-quota-release
```
