# MK26: Management `3:1` Asymmetric Fair Sharing + `AdmissionFairSharing` Across 3 Workers

- **Category:** 6. Fair Sharing at Management & Fleet Level
- **Cluster Topology:** `1` Management (`management/`) + `3` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md))
- **Feature Focus:** Combines `fairSharing.weight: 3 vs 1` (`cq-gold` claims `36/48 = 75%` fleet share by evicting `9` of `12` `cq-silver` `t0` workloads) with `Configuration.admissionFairSharing` (`UsageBasedAdmissionFairSharing`)

## Scenario Setup

3 workers (`48 TPUs`). Management `Configuration` enables `fairSharing` and `admissionFairSharing` (`60s` half-life). `cq-gold (weight: 3)` uses `UsageBasedAdmissionFairSharing` across `lq-gold-a`/`lq-gold-b`; `cq-silver (weight: 1)` starts with `12/12` `t0` workloads (`48 TPUs`, `18s`). At `t=3s`, `cq-gold` submits `9` `4-TPU` jobs (`36 TPUs`).

## Expected Behavior

Management `FairSharing` evicts **`9` of `12`** `cq-silver` `t0` workloads (`9` `FairSharing` evictions), leaving `3` `cq-silver` (`25%`) + admitting all `9` `cq-gold` (`75%`) immediately (`< 3s`), then finishes all `21/21` cleanly.

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk26-fairshare-3w-asymmetric-3to1-and-afs
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
- [`worker-03/README.md`](worker-03/README.md)
