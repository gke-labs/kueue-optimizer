# MK25: Management Preemption-Based Fair Sharing `50/50` Fleet Rebalance Across 2 Workers (Twin of mk24)

- **Category:** 6. Fair Sharing at Management & Fleet Level
- **Cluster Topology:** `1` Management (`management/`) + `2` Workers ([`worker-01`](worker-01/README.md), [`worker-02`](worker-02/README.md))
- **Feature Focus:** Management `Configuration.fairSharing` rebalances `32` fleet TPUs `50/50` at `t=3s` by evicting `4` greedy `t0` MultiKueue workloads across the `2` workers (`FairSharing = 4`)

## Scenario Setup

Identical cluster, `t0` MultiKueue greedy monopolization (`32/32` TPUs), and `cq-victim` arrivals as `mk24`, with Management `Configuration` enabling `fairSharing`.

## Expected Behavior

At `t=3s`, Management Kueue triggers **`4` `FairSharing` preemptions** against `cq-greedy` `t0` workloads across `worker-01`/`worker-02`, admits all `4` `cq-victim` jobs immediately (`< 3s` wait -> `50/50` share = `16/16` TPUs), and re-admits the `4` evicted `cq-greedy` jobs once `cq-victim` completes (`12/12` complete).

## Quick Run

```bash
python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk25-fairshare-2w-pbs-50-50-rebalance
```

## Cluster Summaries

- [`management/README.md`](management/README.md)
- [`worker-01/README.md`](worker-01/README.md)
- [`worker-02/README.md`](worker-02/README.md)
