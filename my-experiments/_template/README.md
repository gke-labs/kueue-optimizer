# Experiment `<YYYYMMDD>`: `<Title of Experiment>`

> **Status / Verdict**: `Effective with trade-offs` | `Conditional improvement` | `Mixed / inconclusive` | `Negative result` | `In progress`
> **Date Staged**: `YYYY-MM-DD`
> **Primary Author(s)**: `<name>`
> **Summary**: `<2–3 plain-language sentences stating the observed metric changes, main trade-offs or regressions, and scenario/simulation limitations>`

---

## Audience-Tailored Report Suite

| Document | Audience | Contents |
| :--- | :--- | :--- |
| [`EXECUTIVE_SUMMARY.md`](EXECUTIVE_SUMMARY.md) | Leadership / PM / Capacity Planning | Plain-language scorecard, trade-offs, limitations, and rollout considerations |
| [`ENGINEER_SUMMARY.md`](ENGINEER_SUMMARY.md) | Engineers / SREs | Mechanism overview, Mermaid diagrams, failed ideas, A/B metrics, and Day-2 operations |
| [`DETAILED_REPORT.md`](DETAILED_REPORT.md) | Scheduler Engineers / Reviewers | Full formulation, code map, iteration history, all chamber tables, and threats to validity |
| [`SETUP.md`](SETUP.md) | Reproducibility | Step-by-step pinned versions, patch commands, and isolated chamber runs |
| [`kueue.patch`](kueue.patch) | Source Diff | Unified git patch against pinned upstream Kueue (or option-specific `artifacts/option-<N>-<slug>/kueue.patch`) |
| `kueue-optimizer.patch` *(optional)* | Harness Diff | Unified git patch against `cmd/`, `pkg/`, `internal/`, or `deploy/` when harness changes were needed |

---

## Pinned Component & Environment Versions

| Component | Exact Version / Commit / Image |
| :--- | :--- |
| **`kueue-optimizer` Repository Commit** | `<git rev-parse HEAD>` |
| **Upstream Kueue Base Commit** | `<git -C kueue rev-parse HEAD>` (`<git -C kueue describe --tags --always>`) |
| **Kueue Patch File** | [`kueue.patch`](kueue.patch) |
| **Upstream JobSet Commit** | `<git -C jobset rev-parse HEAD>` (`<git -C jobset describe --tags --always>`) |
| **`kwok-kube-apiserver` / K8s Control Plane** | `registry.k8s.io/kube-apiserver:v1.36.4` |
| **`kwok-etcd`** | `registry.k8s.io/etcd:3.6.10-0` |
| **`kwok-controller`** | `registry.k8s.io/kwok/kwok:v0.8.0` |
| **`prometheus`** | `quay.io/prometheus/prometheus:v3.15.1` |
| **Per-Chamber In-Memory Registry (`kwok-registry`)** | `mirror.gcr.io/library/registry:2` (`tmpfs`, `NodePort 30500 + port - 16443`) |
| **Go Toolchain** | `<go version>` |

---

## 1. Purpose, Problem Statement & Falsifiable Hypothesis

- **Problem / Bottleneck Observed**:
- **Primary Falsifiable Hypothesis (Formulated Before Running Chambers)**:
- **Conservation & Sanity Invariants Checked**:

---

## 2. Technical Design & Configuration Summary

- **Code Changes ([`kueue.patch`](kueue.patch))**:
- **Configuration & Manifests ([`config/`](config/))**:
- **Feature Gates / Flags / Environment Variables**:

---

## 3. Quick Setup & One-Command Reproduction

See [`SETUP.md`](SETUP.md) for the complete step-by-step reproduction guide, unit test commands, per-chamber in-memory `kwok-registry` image build/push workflow, and isolated `kueue-optimizer` chamber launch commands.

---

## 4. What Was Tested & How It Was Tested (Experimental Matrix & Methodology)

| Run ID | `kueue-optimizer` Chamber Namespace & Port | Arm / Variant | Scenario Path | `--speedup` | `--duration` | Key Independent Variable |
| :--- | :--- | :--- | :--- | ---: | ---: | :--- |
| `arm-a` | `kueue-optimizer-chamber-exp-a` (`16451`) | Control (Baseline) | `my-scrapes/...` | `...` | `...` | Unmodified baseline |
| `arm-b` | `kueue-optimizer-chamber-exp-b` (`16452`) | Treatment (Candidate) | `my-scrapes/...` | `...` | `...` | Patched Kueue / new config |

---

## 5. Quantitative Results (`Sections 5.1`–`5.4`)

*Report all times, evaluation windows, throughput intervals (e.g., completions over `<original trace window>`), and `Sec 5.2` admission wait times in **original (uncompressed) trace time** (`raw_chamber_time × speedup`), stating the `--speedup` factor clearly.*

| Metric (`kueue-optimizer metrics` Section, `<original trace window>`) | Control (`Arm A`) | Treatment (`Arm B`) | Delta (`Arm B` vs. `Arm A`) |
| :--- | ---: | ---: | ---: |
| `Sec 5.1` Quota Utilization (`AVG / P50 / P90`) | `...` | `...` | `...` |
| `Sec 5.2` Admission Wait Time (`P50 / P90 / P99 / AVG`, original time) | `...` | `...` | `...` |
| `Sec 5.3` Total Evictions & Unique Evicted Workloads | `...` | `...` | `...` |
| `Sec 5.4` Effective Uninterrupted Physical Saturation | `...` | `...` | `...` |
| Custom Experiment Telemetry *(if applicable)* | `...` | `...` | `...` |

---

## 6. What Didn't Work (Failed Iterations, Disproven Ideas & Root-Cause Analysis)

Document every failed or suboptimal iteration honestly with exact numbers so future engineers/agents never repeat dead ends:

### 6.1 Failed Idea #1: `<Short Title>`
- **What Was Tried**:
- **Observed Failure / Metric Regression**:
- **Technical Root Cause & Lesson Learned**:

---

## 7. Trade-Offs, Limitations & Recommendations

- **Summary of Findings**:
- **Trade-Offs, Regressions & Threats to Validity (Synthetic vs. Production Trace, `--speedup`, Edge Cases)**:
- **Rollout Considerations & When Not to Use**:
- **Follow-Up Experiments / Open Questions**:
