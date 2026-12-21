# MK03: 4-Worker Dual-Pool Isolation via Distinct `MultiKueueConfig`s & `AdmissionCheck`s

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 1. Greenfield MultiKueue Dispatch & Queueing
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `4` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md), [`worker-04`](worker-04/README.md))
- **Feature Focus:** Multiple `AdmissionCheck` / `MultiKueueConfig` pairs strictly isolate `cq-pool-a -> [worker-01, worker-02]` (`6` jobs) and `cq-pool-b -> [worker-03, worker-04]` (`4` jobs) in a single management federation
- **Setup:** 4 workers (`4n × 4 TPU` each = `64 TPUs`). `cq-pool-a` binds `ac-a -> [worker-01, worker-02]`; `cq-pool-b` binds `ac-b -> [worker-03, worker-04]`. `6` jobs target `lq-pool-a` and `4` jobs target `lq-pool-b`.
- **Expected Behavior:** `pool-a-js-*` run only on `worker-01/02` (`sum=6`) and `pool-b-js-*` run only on `worker-03/04` (`sum=4`); `10/10` complete with `0` cross-pool leakage.

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk03-greenfield-4w-dual-pool-isolation
```
