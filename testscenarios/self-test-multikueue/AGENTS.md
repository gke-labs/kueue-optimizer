# MultiKueue Self-Test Suite Agent Instructions

## Rules

1. Always refer to isolated environments as **`kueue-optimizer` chambers** (never `KWOK chambers`).
2. Run each MultiKueue scenario with its own disjoint `--namespace-prefix` and `--base-port` stride (`>= 1 + worker_count`, e.g. `10`). Keep at most **8 concurrent active chambers** running simultaneously within host cluster capacity (see `DETAILS.md#prerequisites`).
3. After any change to `generate_multikueue_self_test_suite.py`, `mk_advanced_scenarios.py`, or `mk_helpers.py`, regenerate and verify:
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
