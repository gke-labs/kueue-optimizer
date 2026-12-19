# MultiKueue Self-Test Suite Agent Instructions

> Auto-generated via `make self-tests-multikueue` from `internal/scenariogen/multikueue/`. See [`README.md`](README.md) for the 30-scenario catalog.

## Rules

1. Always refer to isolated environments as **`kueue-optimizer` chambers** (never `KWOK chambers`).
2. **Chamber Isolation, Naming & Concurrency:** Always pass a unique `--namespace-prefix` (e.g. `mkXX`) and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`, starting at `16450 + (XX-1)*10`) when running concurrently. Never reuse chambers across paired scenarios, and keep at most **8 concurrent active chambers** running simultaneously within host cluster capacity (see [`DETAILS.md#prerequisites`](../../DETAILS.md#prerequisites)).
3. **Automated Verification & Paired Cross-Examination:** Always pass `--metrics-json-out /tmp/mk-results/mkXX-metrics.json` and validate single runs, paired A/B controls (`mk04:mk05`, `mk11:mk12`, `mk16:mk17`, `mk20:mk21`, `mk24:mk25`), or a full results directory deterministically via `./bin/kueue-optimizer verify self-test` / `verify self-test-pair` (`internal/selftestverify/`):
   ```bash
   ./bin/kueue-optimizer verify self-test --scenario mk01 --metrics-json /tmp/mk-results/mk01-metrics.json --log /tmp/mk-results/mk01.log
   ./bin/kueue-optimizer verify self-test-pair --pair mk16:mk17 --a-metrics /tmp/mk-results/mk16-metrics.json --b-metrics /tmp/mk-results/mk17-metrics.json
   ./bin/kueue-optimizer verify self-test --results-dir /tmp/mk-results
   ```
4. **Zero-Drift Regeneration:** After any change to `internal/scenariogen/multikueue/`, regenerate and verify:
   ```bash
   make self-tests-multikueue
   make self-tests-multikueue-check
   ```

## Paired A/B Control Verification Pairs

| Control | Experimental | Property Under Test |
| :--- | :--- | :--- |
| `mk04` | `mk05` | Management `StrictFIFO` Head-of-Line Blocking Control |
| `mk11` | `mk12` | Worker Preemption Disabled Control (`worker-01` `withinClusterQueue: Never`) |
| `mk16` | `mk17` | Management Preemption Disabled Control (`withinClusterQueue: Never`) |
| `mk20` | `mk21` | MultiKueue No-TAS Quota-Only Control (`arr-rack-4n` Packs Immediately) |
| `mk24` | `mk25` | Management Fair Sharing Disabled Control (`nominalQuota: 0` Classical Preemption) |
