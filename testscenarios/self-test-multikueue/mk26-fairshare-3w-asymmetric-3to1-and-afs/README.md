# MK26: Management `3:1` Asymmetric Fair Sharing + `AdmissionFairSharing` Across 3 Workers

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 6. Fair Sharing at Management & Fleet Level
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `3` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md))
- **Feature Focus:** Combines `fairSharing.weight: 3 vs 1` (`cq-gold` claims `36/48 = 75%` fleet share by evicting `9` of `12` `cq-silver` `t0` workloads) with active `UsageBasedAdmissionFairSharing` queueing competition (`lq-gold-b` overtakes `lq-gold-a`'s older backlog in Wave 2)
- **Setup:** 3 workers (`48 TPUs`). Management `Configuration` enables `fairSharing` and `admissionFairSharing` (`20s` half-life, `1s` sampling, TPU weight `1`). `cq-gold (weight: 3)` uses `UsageBasedAdmissionFairSharing` across `lq-gold-a` / `lq-gold-b` (equal weight `1`, equal priority `200`); `cq-silver (weight: 1)` starts with `12/12` `t0` workloads (`48 TPUs`, `28s`). At `t=2s`, `lq-gold-a` submits `18` `4-TPU` (`8s`) jobs (`9` run in Wave 1, `9` queue); at `t=5s`, `lq-gold-b` submits `4` `4-TPU` (`8s`) jobs.
- **Expected Behavior:** Management `FairSharing` evicts **`9` of `12`** `cq-silver` `t0` workloads (`9` `FairSharing` evictions), giving `cq-gold` `36/48` TPUs (`75%`) in Wave 1 while `lq-gold-a` accumulates AFS usage. When Wave 1 finishes (`~t=10s` trace time / `~8s` wall after default `+2s` `--skip-initial-offset` jump), `UsageBasedAdmissionFairSharing` prioritizes zero-usage `lq-gold-b` ahead of `lq-gold-a`'s `9` older queued jobs, running all `4` `lq-gold-b` jobs in Wave 2 (`wait ≈ 5s–8s` vs. `lq-gold-a`'s Wave 3 tail `~16s`), and all `34/34` workloads finish cleanly.

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk26-fairshare-3w-asymmetric-3to1-and-afs
```
