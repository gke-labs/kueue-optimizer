# Agent Execution & Verification Guide — `mk30-fullstack-4w-scraper-hash-and-failures`

> **Full-Stack 4-Worker MultiKueue Stress + Live `cluster-scraper` (`--hash-names` & Plain)**

## Isolation & Run Instructions

- **Worker Count:** `4` workers (`worker-01, worker-02, worker-03, worker-04`) + `1` management cluster (`5` isolated `kueue-optimizer` chambers total).
- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (keep at most `8` total concurrent active chambers within host cluster capacity; see `DETAILS.md#prerequisites`).
- **Recommended Command:**
  ```bash
  python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk30-fullstack-4w-scraper-hash-and-failures --speedup 2 --no-skip-initial-offset --scrape-output-dir /tmp/mk30-scrape --scrape-hash-names --namespace-prefix mk30 --base-port 16740
  ```

## Expected Metrics & Invariants

- `Management Evictions (4b)`: `>= 2` preemptions (`InCohortReclamation` / `FairSharing`) targeting `p-bronze` workloads when `arr-gold-*` arrive.
- `cluster-scraper (--scrape-hash-names)`: `0` raw `Secret`s, `0` leaked server URLs, and 100% consistent Management <-> Worker hashed `workloadName` / `prebuiltWorkloadName` pairs.
- `Completions`: All `6/6` finish (`0` `worker-01` evictions).

## Failure Signals (Must Not Happen)

- Any credential/URL/Secret leak in scraped JSONL files.
- Mismatched hashed workload names between Management and Worker scrapes.
- `t0-w1-tas` (`p-silver=200`) preempted ahead of `p-bronze=100` jobs or evicted during hot-swap.
