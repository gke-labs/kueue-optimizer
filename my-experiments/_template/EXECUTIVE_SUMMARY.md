# Executive Summary — Experiment `<YYYYMMDD>`: `<Title of Experiment>`

> **Status / Verdict**: `Effective with trade-offs` | `Conditional improvement` | `Mixed / inconclusive` | `Negative result` | `In progress`
> **Scenario Type**: `Production-scraped trace` | `Synthetic scenario` (`<path>`, `<original trace duration>`, replayed at `--speedup <S>`)
> **Time Scale**: All reported times, evaluation windows, throughput intervals, and durations are in original (uncompressed) trace time (`raw_chamber_time × speedup`).

---

## 1. Summary & Key Metric Scorecard

| Metric (over `<original trace window>`) | Baseline (`Arm A`) | Candidate (`Arm B`) | Delta |
| :--- | ---: | ---: | ---: |
| Quota Utilization (`Sec 5.1`, `AVG / P90`) | `...` | `...` | `...` |
| Admission Wait Time (`Sec 5.2`, `P50 / P90 / P99 / AVG`, original time) | `...` | `...` | `...` |
| Completed Workloads (in `<original trace window>`) | `...` | `...` | `...` |
| Total Evictions / Unique Evicted (`Sec 5.3`) | `...` | `...` | `...` |
| Effective Saturation (`Sec 5.4`) | `...` | `...` | `...` |
| Added Complexity / Maintenance Cost | `Baseline` | `...` | `...` |

---

## 2. The Problem in Plain Language

Describe the scheduling bottleneck and the conditions under which it occurs.

---

## 3. How the Proposed Change Works

Explain the change in plain language without dense code or math.

---

## 4. Trade-Offs, Limitations, What Didn't Work, & Rollout Considerations

- **Regressions and trade-offs**:
- **Simulation fidelity and sample-size limits** (synthetic vs. production trace, `--speedup` distortion, timing jitter):
- **Lessons from failed or rejected iterations**:
- **When not to use this approach**:
- **Staged rollout considerations (`off -> shadow -> enforce`)**:
