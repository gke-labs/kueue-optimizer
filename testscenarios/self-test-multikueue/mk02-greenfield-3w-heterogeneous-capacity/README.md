# MK02: Heterogeneous 3-Worker Fitness Routing (`2n / 4n / 6n` Workers)

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 1. Greenfield MultiKueue Dispatch & Queueing
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `3` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md))
- **Feature Focus:** MultiKueue worker-side admissibility filtering ensures `16-TPU` (`4`-pod) `JobSet`s only admit on `worker-02` (`16`) and `worker-03` (`24`), never stalling on `2`-node `worker-01` (`8 TPUs`), while small `4-TPU` jobs utilize `worker-01`
- **Setup:** 3 heterogeneous workers: `worker-01` (`2n = 8 TPUs`), `worker-02` (`4n = 16 TPUs`), `worker-03` (`6n = 24 TPUs`, total `48 TPUs`). `4` large `16-TPU` + `4` small `4-TPU` `JobSet`s (`8s`) arrive at `t=0s`.
- **Expected Behavior:** `gf-big16-*` exclusively admit onto `worker-02`/`worker-03`, while `worker-01` runs `gf-sml4-*`; all `8/8` complete with `0` evictions.

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk02-greenfield-3w-heterogeneous-capacity
```
