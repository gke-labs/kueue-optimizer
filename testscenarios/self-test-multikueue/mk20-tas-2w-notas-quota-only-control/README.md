# MK20: MultiKueue No-TAS Quota-Only Control (`arr-rack-4n` Packs Immediately — Twin of mk21)

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 5. TAS vs. No-TAS in MultiKueue
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Baseline No-TAS control: without `Topology`, `arr-rack-4n` (`16 TPUs`) admits immediately across fragmented nodes (`< 3s` wait) on a `2`-worker fleet
- **Setup:** 2 workers (`8n × 4 TPU` each = `64 TPUs`), NO `Topology`. `t0`: `4` single-node `JobSet`s occupy `1` node in each half (`16/64` TPUs used, `12s` remaining). `t=1s`: `arr-rack-4n` (`4` pods = `16 TPUs`, `8s`) arrives without topology constraints.
- **Expected Behavior:** Because No-TAS only checks quota, `arr-rack-4n` packs immediately (`wait < 3s`) onto `3+1` free nodes on one worker; all `5/5` complete.

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk20-tas-2w-notas-quota-only-control
```
