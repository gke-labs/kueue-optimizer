# Engineer Summary — Experiment `<YYYYMMDD>`: `<Title of Experiment>`

> **Status / Verdict**: `Effective with trade-offs` | `Conditional improvement` | `Mixed / inconclusive` | `Negative result` | `In progress`
> **Scenario Type**: `Production-scraped trace` | `Synthetic scenario` (`<path>`, `<original trace duration>`, replayed at `--speedup <S>`)
> **Time Scale**: Express all reported times, windows, throughput intervals, wait/execution durations, and effective controller timers in original (uncompressed) trace time (`raw_chamber_time × speedup`). Keep compressed wall-clock values strictly for CLI flags and `--speedup` fidelity caveats.

---

## 1. Context on the Relevant Kueue Path & Bottleneck

Summarize the relevant `Workload`, `LocalQueue`, `ClusterQueue`, `Cohort`, `ResourceFlavor`, Preemption, or `TAS` path and why the bottleneck arises.

---

## 2. How the Mechanism Works Under the Hood

Add a concise flow diagram (for example, Mermaid) and step-by-step explanation of the mechanism and its assumptions.

---

## 3. What Ideas Were Tested That Didn't Work — And Why

| Iteration / Idea | Observed Regression / Failure | Technical Root Cause |
| :--- | :--- | :--- |
| `<idea>` | `...` | `...` |

---

## 4. `kueue-optimizer` Chamber A/B Results, Regressions, & Edge-Case Failure Modes

Present balanced results showing where the change helps, where it regresses (tail wait `P90`/`P99`/`MAX`, starvation, eviction churn, fairness drift), and sensitivity to workload mix or tuning parameters.

---

## 5. Day-2 Operations & Debugging

- **CLI flags / feature gates / environment variables**:
- **Prometheus metrics & log lines to watch**:
- **Controller overhead bounds**:
- **Rollback / disable steps**:
