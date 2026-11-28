# Agent Execution & Verification Guide — `mk08-t0-2w-hybrid-infra-pods-and-kueue`

> **Hybrid `t0` Worker Partitioning: Non-Kueue `infra-pods` + MultiKueue `t0` Workloads + Arrivals**

## Isolation & Run Instructions

- **Worker Count:** `2` workers (`worker-01, worker-02`) + `1` management cluster (`3` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (up to `8` total active chambers fit safely on the 10-node cluster).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk08-t0-2w-hybrid-infra-pods-and-kueue --namespace-prefix mk08 --base-port 16450
  ```


## Expected Metrics & Invariants

- `Completions`: All `6/6` MultiKueue workloads finish cleanly without Pod scheduling errors on `worker-01`.

## Failure Signals (Must Not Happen)

- `worker-01` `infra-pods` treated as MultiKueue workloads or leaking onto Management.
