# Detailed Technical Report — Experiment `<YYYYMMDD>`: `<Title of Experiment>`

> **Status / Verdict**: `Effective with trade-offs` | `Conditional improvement` | `Mixed / inconclusive` | `Negative result` | `In progress`
> **Scenario Type**: `Production-scraped trace` | `Synthetic scenario` (`<path>`, `<duration>`, `--speedup <S>`)

---

## 1. Problem Statement, Queueing Behavior, & Falsifiable Hypotheses

State the queueing behavior, baseline observations, and falsifiable hypotheses formulated before running chambers.

---

## 2. Technical Formulation, Accounting Rules, & Invariants

Document formulas, accounting rules, complexity/concurrency bounds, and sanity invariants verified across runs.

---

## 3. Code Architecture & File-by-File Symbol Breakdown

Summarize modified/added files and symbols in `kueue.patch` (or `artifacts/option-<N>-<slug>/kueue.patch`) and optional `kueue-optimizer.patch`.

---

## 4. Iteration History & Ablation Progression

Document each tested iteration chronologically and isolate what changed between arms.

---

## 5. Catalog of Failed / Disproven Ideas & Root-Cause Postmortems

Record every disproven idea, exact regression metrics, and root-cause analysis.

---

## 6. Complete Per-Chamber & Per-Reason Quantitative Dataset

Include per-chamber and per-reason tables covering Sections `5.1`–`5.4` across all isolated `kueue-optimizer` chamber runs. Express **all** reported time values — evaluation window lengths, throughput intervals (e.g., completions over the original trace hours rather than compressed chamber minutes), Section `5.2` admission wait times, execution durations, makespans, and effective controller timers — in original (uncompressed) trace time (`raw_chamber_time × speedup`), stating the `--speedup` factor clearly. Keep compressed wall-clock values strictly for CLI flags, chamber runtime budgets, and `--speedup` fidelity notes (or in parentheses for Prometheus cross-checking).

---

## 7. Critical Assessment, Regressions, Threats to Validity, & Reproduction Reference

Analyze tail regressions (`P90`/`P99`/`MAX`), run-to-run timing variance, `--speedup` distortion, synthetic trace assumptions, and conditions under which the hypothesis fails. Link to [`SETUP.md`](SETUP.md) and [`config/versions.env`](config/versions.env).
