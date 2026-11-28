# MK27: Total Worker Cluster Failure (`workerLostTimeout`) Eviction & MultiKueue Failover (3 Workers)

- **Category:** 7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper
- **Cluster Topology:** `1` Management (`management/`) + `3` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md))
- **Feature Focus:** Total worker outage (`kwok-kube-apiserver` scaled to `0` on `worker-01`) triggers Management `MultiKueueCluster Active=False`, `workerLostTimeout` eviction (`AdmissionCheck`), and automatic failover of all `4` running `t0` `Pod` workloads (`MultiKueueLocalStatusResetter`) onto `worker-02`/`worker-03`

## Scenario Setup

3 workers (`4n × 4 TPU` each = `48 TPUs`). Management `Configuration.multiKueue: {workerLostTimeout: 20s, gcInterval: 4s}` (`5s` / `1s` wall at `--speedup 4`). At `t0`, `4` `t0` MultiKueue standalone `Pod` workloads (`remaining=48s` / `12s` wall) run on `worker-01`; `2` peer `JobSet`s arrive at `t=1s` (`8s`). At `t=4s` (`1s` wall), `worker-01` suffers a total API-server outage.

## Expected Behavior

`worker-01` loses its API server at `wall=1s`. Management marks `worker-01` `Active=False (ClientConnectionFailed)`, waits `workerLostTimeout=5s` wall, evicts all `4` `worker-01` `Workload`s (`reason: AdmissionCheck`, `Admitting remote lost`), resets Management `Pod` status, and immediately fails them over onto healthy `worker-02`/`worker-03` (`6/6` total finish cleanly).

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk27-failure-3w-total-worker-outage-failover --speedup 4
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
- [`worker-03/README.md`](worker-03/README.md)
