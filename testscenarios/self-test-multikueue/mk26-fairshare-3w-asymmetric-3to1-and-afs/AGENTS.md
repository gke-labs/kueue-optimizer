# Agent Execution & Verification Guide — `mk26-fairshare-3w-asymmetric-3to1-and-afs`

> **Management `3:1` Asymmetric Fair Sharing + `AdmissionFairSharing` Across 3 Workers**

## Isolation & Run Instructions

- **Worker Count:** `3` workers (`worker-01, worker-02, worker-03`) + `1` management cluster (`4` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk26-fairshare-3w-asymmetric-3to1-and-afs --namespace-prefix mk26 --base-port 16700
  ```

## Expected Metrics & Invariants

- `Management Evictions (4b)`: **`9` `FairSharing` preemptions** (`3:1` asymmetric DRS split across `48` TPUs).
- `Manager Admission Wait (3d)`: `p-gold-b` (`lq-gold-b`, `t=5s`) overtakes `lq-gold-a`'s Wave-3 tail (`p-gold-b` `P90 < p-gold-a` `P90`, and `kueue_local_queue_admission_fair_sharing_usage` emitted for `lq-gold-a`).
- `Completions`: `34/34` finish (`12` `cq-silver` + `18` `lq-gold-a` + `4` `lq-gold-b`).

## Failure Signals (Must Not Happen)

- `cq-gold` restricted to `50%` (`6` jobs) instead of `75%` (`9` jobs), or `Configuration.admissionFairSharing` rejected on chamber startup.
- `lq-gold-b` pushed strictly behind all `9` queued `lq-gold-a` jobs into Wave 3 (`p-gold-b` `P50 > 12s`, which would indicate FIFO fallback instead of AFS).
