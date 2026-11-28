# MK14: Worker-Level Cohort Borrow & Reclaim Preempting MultiKueue With Sibling Failover

- **Category:** 3. Worker-Level Preemption
- **Cluster Topology:** `1` Management (`management/`) + `3` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md), [`worker-03`](worker-03/README.md))
- **Feature Focus:** On `worker-01`, `cq-mk` (`8` nominal TPUs) borrows `8` nominal TPUs from `cq-local` at `t0`; `cq-local` arrivals trigger `InCohortReclamation` on `worker-01` and fail over the reclaimed MultiKueue workload to `worker-02`/`03`

## Scenario Setup

3 workers (`48 TPUs`). `worker-01` runs `w1-cohort` (`cq-mk` nominal `8`, `cq-local` nominal `8`, `reclaimWithinCohort: Any`); `t0` MultiKueue jobs fill `16/16` TPUs on `worker-01` (`2` × `4 TPU` + `1` × `8 TPU`). At `t=3s`, `2` `4-TPU` `lq-local` jobs arrive on `worker-01`.

## Expected Behavior

`worker-01` reclaims `8` TPUs (`InCohortReclamation = 1`) by evicting `t0-w1-mk-borrow-2n`, runs `w1-reclaim-local-*` immediately (`< 2s`), and Management re-dispatches `t0-w1-mk-borrow-2n` onto idle `worker-02`/`03` (`5/5` complete).

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk14-worker-preempt-3w-cohort-reclaim-on-worker
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
- [`worker-03/README.md`](worker-03/README.md)
