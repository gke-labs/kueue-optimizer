# MK22: Heterogeneous Federation: 2 TAS Worker Clusters + 1 No-TAS Worker Cluster

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 5. TAS vs. No-TAS in MultiKueue
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `3` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md))
- **Feature Focus:** Separate `ResourceFlavor` (`rf-tas` vs `rf-notas`), `AdmissionCheck`, and `MultiKueueConfig` pools routing TAS jobs strictly to `worker-01`/`02` and No-TAS jobs strictly to `worker-03`
- **Setup:** 3 workers (`worker-01`, `worker-02` = 7-level TAS `tpu-tas`, `worker-03` = No-TAS `tpu-notas`). `4` 2-pod TAS `JobSet`s target `lq-tas`; `4` 1-pod No-TAS `JobSet`s target `lq-notas`.
- **Expected Behavior:** `worker-01` + `worker-02` admit the `4` TAS jobs (`topologyAssignment` populated), `worker-03` admits all `4` No-TAS jobs (`8/8` total finish, `0` cross-flavor errors).

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk22-tas-3w-heterogeneous-tas-and-notas-pools
```
