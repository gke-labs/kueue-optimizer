# MK27: Total Worker Cluster Failure (`workerLostTimeout`) Eviction & MultiKueue Failover (3 Workers)

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `3` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md))
- **Feature Focus:** Total worker outage (`kwok-kube-apiserver` scaled to `0` on `worker-01`) triggers Management `MultiKueueCluster Active=False`, `workerLostTimeout` eviction (`AdmissionCheck`), and automatic failover of all `4` running `t0` `Pod` workloads (`MultiKueueLocalStatusResetter`) onto `worker-02`/`worker-03`
- **Setup:** 3 workers (`4n × 4 TPU` each = `48 TPUs`). Management `Configuration.multiKueue: {workerLostTimeout: 20s, gcInterval: 4s}` (`5s` / `1s` wall at `--speedup 4 --no-skip-initial-offset`). At `t0`, `4` `t0` MultiKueue standalone `Pod` workloads (`remaining=48s` / `12s` wall) run on `worker-01`; `2` peer `JobSet`s arrive at `t=1s` (`0.25s` wall, `8s` / `2s` wall). At `t=4s` (`1s` wall), `worker-01` suffers a total API-server outage.
- **Expected Behavior:** `worker-01` loses its API server at `wall=1s`. Management marks `worker-01` `Active=False (ClientConnectionFailed)`, waits `workerLostTimeout=5s` wall, evicts all `4` `worker-01` `Workload`s (`reason: AdmissionCheck`, `Admitting remote lost`), resets Management `Pod` status, and fails them over onto healthy `worker-02`/`worker-03` (`6/6` total finish cleanly). Note on GKE Dataplane V2: scaling `worker-01`'s `kwok-kube-apiserver` to `0` leaves a 0-endpoint `ClusterIP` that stalls Management's MultiKueue client TCP/watch connections for a `~45s` network floor before `ClientConnectionFailed` triggers (extending failover to `~48s` and `Eval Window` to `~60s` despite `workerLostTimeout=5s`).

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk27-failure-3w-total-worker-outage-failover --speedup 4 --no-skip-initial-offset
```
