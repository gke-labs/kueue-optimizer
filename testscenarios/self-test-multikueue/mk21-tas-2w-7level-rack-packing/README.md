# MK21: MultiKueue 7-Level TAS Rack Contiguity Constraint (Twin of mk20)

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 5. TAS vs. No-TAS in MultiKueue
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** 7-level TAS across Management + `2` workers (`DelayedTopologyRequest`) blocks `arr-rack-4n` (`podset-required-topology: 2x2x4-id`) `~11s` until a `4`-node rack frees completely
- **Setup:** Identical fragmented `t0` occupancy (`2` racks × `4` nodes per worker, `1` node busy per rack for `12s`) as `mk20`, adding 7-level `Topology` on management & workers plus `podset-required-topology: cloud.google.com/gke-tpu-partition-2x2x4-id`.
- **Expected Behavior:** Even though `48/64` TPUs are free across the fleet (`24` per worker), neither worker has `4` free contiguous nodes in a single rack. MultiKueue workers reject/queue `arr-rack-4n` for `~11s` until `frag-*` completes at `t=12s`, then admit onto an intact `4`-node rack.

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk21-tas-2w-7level-rack-packing
```
