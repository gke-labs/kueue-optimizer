# MK30: Full-Stack 4-Worker MultiKueue Stress + Live `cluster-scraper` (`--hash-names` & Plain)

- **Category:** 7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper
- **Cluster Topology:** `1` Management (`management/`) + `4` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md), [`worker-04`](worker-04/README.md))
- **Feature Focus:** End-to-end integration test combining `t0` MultiKueue TAS state, `Configuration` (`fairSharing`, `waitForPodsReady`, `TASFailedNodeReplacement`), `worker-01` TAS spare hot-swap (`0` worker evictions), Management Cohort/FairSharing preemption (`2` `p-bronze` victims), and live `5`-chamber `cluster-scraper` plain & `--scrape-hash-names` capture

## Scenario Setup

4 TAS workers (`4n × 4 TPU` each = `64 TPUs`). `waitForPodsReady`: `timeout=64s`, `recoveryTimeout=40s` (`32s / 20s` wall at `--speedup 2 --no-skip-initial-offset`, `10s` headroom above `Job` backoff). `t0` (`remaining=60s` / `30s` wall): `t0-w1-tas` (`p-silver=200`, `3` pods, leaving `w01-node-03` spare) + `3` `p-bronze=100` `4`-pod jobs on `worker-02..04` (`60/64` TPUs in `cq-silver`). At `t=4s` (`2s` wall), `w01-node-00` fails and hot-swaps onto `w01-node-03` (`~12s` wall). At `t=40s` (`20s` wall), `2` `4`-pod `cq-gold` `JobSet`s (`32 TPUs`, `p-gold=400`) preempt `2` `p-bronze` `cq-silver` workloads on healthy workers via Management Cohort/FairSharing.

## Expected Behavior

All `6/6` workloads finish cleanly (`worker-01` hot-swaps `t0-w1-tas` with `0` worker evictions and is protected by `p-silver > p-bronze`; Management triggers `2` Cohort/FairSharing preemptions against `p-bronze` jobs when `arr-gold-*` arrive at `t=40s`); `5` `cluster-scraper` streams (`management` + `worker-01..04`) capture zero `Secret`/credential leaks, exact `MultiKueueCluster`/`MultiKueueConfig`/`AdmissionCheck` events, matching salted `h-...` workload linkage (`management` <-> `workers`), and `Node` `Update` failure events.

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk30-fullstack-4w-scraper-hash-and-failures --speedup 2 --no-skip-initial-offset --scrape-output-dir /tmp/mk30-scrape --scrape-hash-names
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
- [`worker-03/README.md`](worker-03/README.md)
- [`worker-04/README.md`](worker-04/README.md)
