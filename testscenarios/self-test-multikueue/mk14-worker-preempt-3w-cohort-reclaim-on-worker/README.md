# MK14: Worker-Level Cohort Borrow & Reclaim Preempting MultiKueue With Sibling Failover

> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.

- **Category:** 3. Worker-Level Preemption
- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `3` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md))
- **Feature Focus:** On `worker-01` (`Configuration` omits `fairSharing` -> Classical Preemption), `cq-mk` (`8` nominal TPUs) borrows `8` nominal TPUs from `cq-local` at `t0`; `cq-local` arrivals deterministically trigger `InCohortReclamation = 1` (`t0-w1-mk-borrow-2n`, lowest priority & newest) and fail it over to `worker-02`/`03`
- **Setup:** 3 workers (`48 TPUs`). `worker-01` sets `Configuration` with `fairSharing` disabled and runs `w1-cohort` (`cq-mk` nominal `8`, `cq-local` nominal `8`, `reclaimWithinCohort: Any`); `t0` MultiKueue jobs fill `16/16` TPUs on `worker-01` (`2` older `p-keep=200` `4-TPU` jobs + `1` newer `p-borrow=100` `8-TPU` `t0-w1-mk-borrow-2n`). At `t=3s`, `2` `4-TPU` `lq-local` (`p-local=150`) jobs arrive on `worker-01`.
- **Expected Behavior:** `worker-01` deterministically reclaims `8` TPUs (`InCohortReclamation = 1`) by evicting lowest-priority newest `t0-w1-mk-borrow-2n` (preserving both `t0-w1-mk-small-*`), runs `w1-reclaim-local-*` immediately (`< 2s`), and Management re-dispatches `t0-w1-mk-borrow-2n` onto idle `worker-02`/`03` (`5/5` complete).

```bash
./bin/kueue-optimizer testrunner testscenarios/self-test-multikueue/mk14-worker-preempt-3w-cohort-reclaim-on-worker
```
