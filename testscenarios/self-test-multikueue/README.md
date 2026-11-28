# MultiKueue Self-Test Suite (`mk01`–`mk30`)

Deterministic **30-scenario** multi-cluster benchmark & regression suite (`2–4` worker clusters + `1` management cluster each) generated from `testscenarios/self-test-multikueue/generate_multikueue_self_test_suite.py`.

## Regeneration & Drift Check

```bash
python3 testscenarios/self-test-multikueue/generate_multikueue_self_test_suite.py
python3 deploy/scripts/generate_scenario_readme.py --all --root ./testscenarios/self-test-multikueue
python3 testscenarios/self-test-multikueue/generate_multikueue_self_test_suite.py --check
```

## Scenario Catalog (`30` MultiKueue Scenarios)

| ID | Workers | Category | Focus | Directory |
| :--- | :---: | :--- | :--- | :--- |
| `mk01` | `2` | 1. Greenfield MultiKueue Dispatch & Queueing | Greenfield Symmetric 2-Worker MultiKueue Saturation Baseline | [`mk01-greenfield-2w-symmetric-baseline`](mk01-greenfield-2w-symmetric-baseline/README.md) |
| `mk02` | `3` | 1. Greenfield MultiKueue Dispatch & Queueing | Heterogeneous 3-Worker Fitness Routing (`2n / 4n / 6n` Workers) | [`mk02-greenfield-3w-heterogeneous-capacity`](mk02-greenfield-3w-heterogeneous-capacity/README.md) |
| `mk03` | `4` | 1. Greenfield MultiKueue Dispatch & Queueing | 4-Worker Dual-Pool Isolation via Distinct `MultiKueueConfig`s & `AdmissionCheck`s | [`mk03-greenfield-4w-dual-pool-isolation`](mk03-greenfield-4w-dual-pool-isolation/README.md) |
| `mk04` | `2` | 1. Greenfield MultiKueue Dispatch & Queueing | Management `StrictFIFO` Head-of-Line Blocking Control (Twin of mk05) | [`mk04-greenfield-2w-strict-fifo-hol`](mk04-greenfield-2w-strict-fifo-hol/README.md) |
| `mk05` | `2` | 1. Greenfield MultiKueue Dispatch & Queueing | Management `BestEffortFIFO` Backfill With Mixed `JobSet` + `batch/v1 Job` APIs (Twin of mk04) | [`mk05-greenfield-2w-best-effort-fifo-mixed-apis`](mk05-greenfield-2w-best-effort-fifo-mixed-apis/README.md) |
| `mk06` | `2` | 2. Consistent t0 State Across Management & Workers | Saturated `t0` `worker-01` (`16/16`) Forcing Immediate Overflow to Idle `worker-02` | [`mk06-t0-2w-saturated-worker1-overflow-worker2`](mk06-t0-2w-saturated-worker1-overflow-worker2/README.md) |
| `mk07` | `3` | 2. Consistent t0 State Across Management & Workers | Full 3-Worker `t0` Saturation Blocking Arrivals Until `t0` Quota Releases | [`mk07-t0-3w-all-workers-busy-quota-release`](mk07-t0-3w-all-workers-busy-quota-release/README.md) |
| `mk08` | `2` | 2. Consistent t0 State Across Management & Workers | Hybrid `t0` Worker Partitioning: Non-Kueue `infra-pods` + MultiKueue `t0` Workloads + Arrivals | [`mk08-t0-2w-hybrid-infra-pods-and-kueue`](mk08-t0-2w-hybrid-infra-pods-and-kueue/README.md) |
| `mk09` | `3` | 2. Consistent t0 State Across Management & Workers | Infinite `t0` MultiKueue Incumbents (`24/48` TPUs) With `--duration 20s` Cutoff | [`mk09-t0-3w-infinite-t0-duration-cutoff`](mk09-t0-3w-infinite-t0-duration-cutoff/README.md) |
| `mk10` | `4` | 2. Consistent t0 State Across Management & Workers | Consistent 4-Worker TAS `t0` Rack Occupancy (`DelayedTopologyRequest`) & Rack-1 Arrivals | [`mk10-t0-4w-tas-occupied-racks-and-arrivals`](mk10-t0-4w-tas-occupied-racks-and-arrivals/README.md) |
| `mk11` | `2` | 3. Worker-Level Preemption | Worker Preemption Disabled Control (`worker-01` `withinClusterQueue: Never` — Twin of mk12) | [`mk11-worker-preempt-2w-disabled-control`](mk11-worker-preempt-2w-disabled-control/README.md) |
| `mk12` | `2` | 3. Worker-Level Preemption | Worker `LowerPriority` Preempts MultiKueue Workloads & Management Re-Dispatches (Twin of mk11) | [`mk12-worker-preempt-2w-local-evicts-multikueue`](mk12-worker-preempt-2w-local-evicts-multikueue/README.md) |
| `mk13` | `2` | 3. Worker-Level Preemption | Worker Preemption of `t0` MultiKueue Workloads With Cross-Worker Failover to `worker-02` | [`mk13-worker-preempt-2w-evict-t0-and-failover`](mk13-worker-preempt-2w-evict-t0-and-failover/README.md) |
| `mk14` | `3` | 3. Worker-Level Preemption | Worker-Level Cohort Borrow & Reclaim Preempting MultiKueue With Sibling Failover | [`mk14-worker-preempt-3w-cohort-reclaim-on-worker`](mk14-worker-preempt-3w-cohort-reclaim-on-worker/README.md) |
| `mk15` | `3` | 3. Worker-Level Preemption | Worker-Level Preemption-Based Fair Sharing (`50/50`) Rebalancing MultiKueue vs. Local Queues | [`mk15-worker-preempt-3w-worker-fair-sharing`](mk15-worker-preempt-3w-worker-fair-sharing/README.md) |
| `mk16` | `2` | 4. Management-Level Preemption | Management Preemption Disabled Control (`withinClusterQueue: Never` — Twin of mk17) | [`mk16-mgr-preempt-2w-disabled-control`](mk16-mgr-preempt-2w-disabled-control/README.md) |
| `mk17` | `2` | 4. Management-Level Preemption | Management Intra-CQ Priority Preemption & Remote Worker Cleanup (`LowerPriority` — Twin of mk16) | [`mk17-mgr-preempt-2w-intra-cq-priority`](mk17-mgr-preempt-2w-intra-cq-priority/README.md) |
| `mk18` | `3` | 4. Management-Level Preemption | Management Cohort Reclaim of Borrowing `t0` MultiKueue Workloads Across 3 Workers | [`mk18-mgr-preempt-3w-cohort-borrow-reclaim-t0`](mk18-mgr-preempt-3w-cohort-borrow-reclaim-t0/README.md) |
| `mk19` | `4` | 4. Management-Level Preemption | Management Seniority Preemption Protecting `t0` Incumbents (`LowerOrNewerEqualPriority`, 4 Workers) | [`mk19-mgr-preempt-4w-seniority-lower-or-newer`](mk19-mgr-preempt-4w-seniority-lower-or-newer/README.md) |
| `mk20` | `2` | 5. TAS vs. No-TAS in MultiKueue | MultiKueue No-TAS Quota-Only Control (`arr-rack-4n` Packs Immediately — Twin of mk21) | [`mk20-tas-2w-notas-quota-only-control`](mk20-tas-2w-notas-quota-only-control/README.md) |
| `mk21` | `2` | 5. TAS vs. No-TAS in MultiKueue | MultiKueue 7-Level TAS Rack Contiguity Constraint (Twin of mk20) | [`mk21-tas-2w-7level-rack-packing`](mk21-tas-2w-7level-rack-packing/README.md) |
| `mk22` | `3` | 5. TAS vs. No-TAS in MultiKueue | Heterogeneous Federation: 2 TAS Worker Clusters + 1 No-TAS Worker Cluster | [`mk22-tas-3w-heterogeneous-tas-and-notas-pools`](mk22-tas-3w-heterogeneous-tas-and-notas-pools/README.md) |
| `mk23` | `4` | 5. TAS vs. No-TAS in MultiKueue | 4-Worker Fragmented `t0` TAS: `required` Lands on Intact Rack (`worker-04`) While `preferred` Falls Back | [`mk23-tas-4w-fragmented-t0-preferred-vs-required`](mk23-tas-4w-fragmented-t0-preferred-vs-required/README.md) |
| `mk24` | `2` | 6. Fair Sharing at Management & Fleet Level | Management Fair Sharing Disabled Control (`nominalQuota: 0` Classical Preemption — Twin of mk25) | [`mk24-fairshare-2w-disabled-monopolization-control`](mk24-fairshare-2w-disabled-monopolization-control/README.md) |
| `mk25` | `2` | 6. Fair Sharing at Management & Fleet Level | Management Preemption-Based Fair Sharing `50/50` Fleet Rebalance Across 2 Workers (Twin of mk24) | [`mk25-fairshare-2w-pbs-50-50-rebalance`](mk25-fairshare-2w-pbs-50-50-rebalance/README.md) |
| `mk26` | `3` | 6. Fair Sharing at Management & Fleet Level | Management `3:1` Asymmetric Fair Sharing + `AdmissionFairSharing` Across 3 Workers | [`mk26-fairshare-3w-asymmetric-3to1-and-afs`](mk26-fairshare-3w-asymmetric-3to1-and-afs/README.md) |
| `mk27` | `3` | 7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper | Total Worker Cluster Failure (`workerLostTimeout`) Eviction & MultiKueue Failover (3 Workers) | [`mk27-failure-3w-total-worker-outage-failover`](mk27-failure-3w-total-worker-outage-failover/README.md) |
| `mk28` | `3` | 7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper | Worker Node Failure: Accelerated `waitForPodsReady.recoveryTimeout` Failover vs. In-Place TAS Hot-Swap | [`mk28-failure-3w-node-failure-accelerated-wfpr-tas`](mk28-failure-3w-node-failure-accelerated-wfpr-tas/README.md) |
| `mk29` | `2` | 7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper | Stuck `pod-never-ready` + Node `NoExecute` Taint Triggering Accelerated `waitForPodsReady` | [`mk29-failure-2w-stuck-pods-and-node-taint-wfpr`](mk29-failure-2w-stuck-pods-and-node-taint-wfpr/README.md) |
| `mk30` | `4` | 7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper | Full-Stack 4-Worker MultiKueue Stress + Live `cluster-scraper` (`--hash-names` & Plain) | [`mk30-fullstack-4w-scraper-hash-and-failures`](mk30-fullstack-4w-scraper-hash-and-failures/README.md) |
