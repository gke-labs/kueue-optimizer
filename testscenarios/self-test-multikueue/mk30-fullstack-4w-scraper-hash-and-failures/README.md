# MK30: Full-Stack 4-Worker MultiKueue Stress + Live `cluster-scraper` (`--hash-names` & Plain)

- **Category:** 7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper
- **Cluster Topology:** `1` Management (`management/`) + `4` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md), [`worker-04`](worker-04/README.md))
- **Feature Focus:** End-to-end integration test combining `t0` MultiKueue TAS state, `Configuration` (`fairSharing`, `waitForPodsReady`, `multiKueue`), `worker-01` TAS spare hot-swap (`0` worker evictions), Management Cohort/FairSharing preemption (`>= 2`), and live `5`-chamber `cluster-scraper` plain & `--scrape-hash-names` capture

## Scenario Setup

4 TAS workers (`4n × 4 TPU` each = `64 TPUs`). `t0` (`remaining=44s` / `22s` wall at `2x`): `4` `JobSet`s in `cq-silver` (`nominal=32`, borrowing `28` in `mgr-full`) occupy `60/64` TPUs (`w01-node-03` free on `worker-01`). At `t=4s` (`2s` wall), `w01-node-00` fails (hot-swapped in place onto `w01-node-03` inside `14s` wall `recoveryTimeout`). At `t=28s` (`14s` wall), `2` `4`-pod `cq-gold` `JobSet`s (`32 TPUs`, `p-gold=400`) preempt `2` `t0` `cq-silver` workloads across healthy workers via Management Cohort/FairSharing.

## Expected Behavior

All `6/6` workloads finish cleanly (`worker-01` hot-swaps with `0` worker evictions; Management triggers `>= 2` Cohort/FairSharing preemptions when `arr-gold-*` arrive); `5` `cluster-scraper` streams (`management` + `worker-01..04`) capture zero `Secret`/credential leaks, exact `MultiKueueCluster`/`MultiKueueConfig`/`AdmissionCheck` events, matching salted `h-...` workload linkage (`management` <-> `workers`), and `Node` `Update` failure events.

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk30-fullstack-4w-scraper-hash-and-failures --speedup 2 --scrape-output-dir /tmp/mk30-scrape --scrape-hash-names
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
- [`worker-03/README.md`](worker-03/README.md)
- [`worker-04/README.md`](worker-04/README.md)
