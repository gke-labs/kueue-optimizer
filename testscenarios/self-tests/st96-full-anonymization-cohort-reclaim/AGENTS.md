# Agent Execution & Cross-Examination Guide — `st96-full-anonymization-cohort-reclaim`

> **AUTO-GENERATED FILE — DO NOT HAND-EDIT.**
> This file is generated via `make self-tests` from [`../generate_self_test_suite.py`](../generate_self_test_suite.py).
> If you change any scenario definition, pairing rule, or expected metric band, update `generate_self_test_suite.py` and run:
> ```bash
> make self-tests
> make self-tests-check
> ```

## 1. Scenario Identity & Dedicated Chamber Isolation

- **Scenario ID / Directory**: `st96-full-anonymization-cohort-reclaim`
- **Category**: 20. Full Infrastructure & Queue Anonymization (--full-anonymization)
- **Title**: `--full-anonymization` Round-Trip: Multi-Namespace `Cohort` Borrowing & Reclaim
- **Primary Verification Target**: End-to-end `--full-anonymization` + `--dictionary-file` round-trip covering `Cohort`, `ResourceFlavor`, `ClusterQueue`, `LocalQueue`, non-system `Namespace`s, custom `ReplicatedJob` names, and sensitive org labels under classical cohort reclamation
- **Dedicated `kueue-optimizer` Chamber Namespace**: `kueue-optimizer-chamber-st96` (`--namespace kueue-optimizer-chamber-st96`)
- **Dedicated Local Port Allocation**: KWOK API `--port 16496` | Prometheus `19143` (collision-free across all 101 scenarios `st01`–`st101`)
- **Mandatory Paired Counterpart(s)**: [`st18-cohort-reclaim-on-lender-arrival`](../st18-cohort-reclaim-on-lender-arrival/AGENTS.md), [`st92-hash-names-jobset-batch-plaintext-control`](../st92-hash-names-jobset-batch-plaintext-control/AGENTS.md)
- **Suite Master Protocol**: See [`../AGENTS.md`](../AGENTS.md) and [`../README.md`](../README.md); auto-generated static stats in [`README.md`](README.md).

---

## 2. How to Fire This Test (Strict Separate-Chamber Isolation)

**CRITICAL METRIC-ISOLATION RULE**: Never run paired scenarios in the same `kueue-optimizer` chamber with `--skip-chamber-deploy`. Kueue Prometheus counters (`kueue_admitted_workloads_total`, `kueue_evicted_workloads_total`), cumulative histogram buckets (`kueue_admission_wait_time_seconds_bucket`, `kueue_pods_ready_to_evicted_time_seconds_bucket`), and chamber Prometheus TSDB series persist inside a running chamber and will contaminate subsequent runs. **Always fire each scenario in its own dedicated `kueue-optimizer` chamber namespace (`--namespace kueue-optimizer-chamber-stXX --port 164XX`)** so every run starts with a brand-new `etcd`, `kueue-controller-manager`, and `prometheus` instance at exact zero baseline.

### Option A: Parallel Side-by-Side Execution in Separate `kueue-optimizer` Chambers

Because every scenario in `testscenarios/self-tests/` has its own unique `kueue-optimizer` chamber namespace (`kueue-optimizer-chamber-st01` .. `kueue-optimizer-chamber-st101`) and non-overlapping port pair (`16401/19048` .. `16501/19148`), you can fire this scenario and its paired counterpart(s) **concurrently in separate chambers** with zero cross-contamination:

```bash
# Launch ST96 in dedicated kueue-optimizer chamber 'kueue-optimizer-chamber-st96' (API port 16496, Prom port 19143):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st96-full-anonymization-cohort-reclaim --namespace kueue-optimizer-chamber-st96 --port 16496 > /tmp/st96.log 2>&1 &
PID_ST96=$!

# Simultaneously launch paired ST18 in its own separate kueue-optimizer chamber 'kueue-optimizer-chamber-st18' (API port 16418, Prom port 19065):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st18-cohort-reclaim-on-lender-arrival --namespace kueue-optimizer-chamber-st18 --port 16418 > /tmp/st18.log 2>&1 &
PID_ST18=$!

# Simultaneously launch paired ST92 in its own separate kueue-optimizer chamber 'kueue-optimizer-chamber-st92' (API port 16492, Prom port 19139):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st92-hash-names-jobset-batch-plaintext-control --namespace kueue-optimizer-chamber-st92 --port 16492 > /tmp/st92.log 2>&1 &
PID_ST92=$!

# Wait for all isolated kueue-optimizer chambers to finish and tear down cleanly:
wait "$PID_ST96" "$PID_ST18" "$PID_ST92"
```

### Option B: Sequential Execution in Separate Fresh `kueue-optimizer` Chambers

Run from the repository root:

```bash
# 1. Run ST96 in its own isolated kueue-optimizer chamber 'kueue-optimizer-chamber-st96' (auto-deployed & auto-cleaned):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st96-full-anonymization-cohort-reclaim --namespace kueue-optimizer-chamber-st96 --port 16496 | tee /tmp/st96.log

# 2. Run paired ST18 in its own separate fresh kueue-optimizer chamber 'kueue-optimizer-chamber-st18':
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st18-cohort-reclaim-on-lender-arrival --namespace kueue-optimizer-chamber-st18 --port 16418 | tee /tmp/st18.log

# 3. Run paired ST92 in its own separate fresh kueue-optimizer chamber 'kueue-optimizer-chamber-st92':
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st92-hash-names-jobset-batch-plaintext-control --namespace kueue-optimizer-chamber-st92 --port 16492 | tee /tmp/st92.log

# Fast offline manifest & timeline sanity check (<1s, no cluster required):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st96-full-anonymization-cohort-reclaim --dry-run
```

---

## 3. Mandatory Side-by-Side Paired Cross-Examination Protocol

Never evaluate this scenario in isolation when validating scheduler behavior or `kueue_metrics_report.py` changes. Always execute it in its dedicated `kueue-optimizer` chamber (`kueue-optimizer-chamber-st96`) alongside its paired counterpart(s) in their dedicated chamber(s) below and verify every cross-scenario delta:

### Pair: `st96-full-anonymization-cohort-reclaim` (`kueue-optimizer-chamber-st96`) ↔ [`st18-cohort-reclaim-on-lender-arrival`](../st18-cohort-reclaim-on-lender-arrival/AGENTS.md) (`kueue-optimizer-chamber-st18`) — Full-Anonymization Multi-NS `Cohort` Reclaim (`st96`) vs. Single-NS `Cohort` Reclaim Baseline (`st18`)

- **Controlled Variable Changed**: Adds multi-namespace org labels, custom `ReplicatedJob` names, explicit `Configuration`, and named `Cohort`/`ResourceFlavor`/`ClusterQueue`/`LocalQueue` identifiers targeting `--scrape-full-anonymization` (`st96`) vs. core `Cohort` reclaim baseline (`st18`).
- **Isolated Peer Command**: `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st18-cohort-reclaim-on-lender-arrival --namespace kueue-optimizer-chamber-st18 --port 16418`
- **Cross-Examination Assertion**: Both `st96` (Original Chamber A and anonymized Chamber B) and `st18` trigger exact `4` Cohort reclaims (`reclaimWithinCohort: Any`) with `< 2.5s` high-priority wait and `0` failed pods.
- **Expected Target Shift**:
  - `Sec 5.1 Quota Util`: `Cohort AVG ~70%–85% (cq-research 200% peak, cq-ads 100%)` (`st96`) vs. `Cohort ~70%–79% AVG (100% until t=35s, then 50%; 77.3% theoretical)` (`st18`)
  - `Sec 5.2 Wait Time`: `prio-train-high < 2.5s; prio-batch-low 12 admissions` (`st96`) vs. `cq-lender wait < 2.0s` (`st18`)
  - `Sec 5.3 Evictions`: `4 Cohort reclaims (Preempted = 4)` (`st96`) vs. `4 reclaims (4 unique)` (`st18`)
  - `Sec 5.4 Effective Sat`: `~60%–75% (12 completed, 0 excluded)` (`st96`) vs. `~64%–71% (70.3% theoretical: 1,440 / 2,048 TPU-s)` (`st18`)

### Pair: `st96-full-anonymization-cohort-reclaim` (`kueue-optimizer-chamber-st96`) ↔ [`st92-hash-names-jobset-batch-plaintext-control`](../st92-hash-names-jobset-batch-plaintext-control/AGENTS.md) (`kueue-optimizer-chamber-st92`) — Full Queue/Infra Anonymization Capture Target (`st96`, `--full-anonymization`) vs. Workload-Only Hashing Capture Target (`st92`, `--hash-names`)

- **Controlled Variable Changed**: `--scrape-full-anonymization` additionally anonymizes `Cohort`, `ResourceFlavor`, `ClusterQueue`, `LocalQueue`, and non-system `Namespace`s (`st96`) vs. `--scrape-hash-names` leaving infrastructure/queue names plaintext (`st92`).
- **Isolated Peer Command**: `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st92-hash-names-jobset-batch-plaintext-control --namespace kueue-optimizer-chamber-st92 --port 16492`
- **Cross-Examination Assertion**: Scraping `st96` with `--scrape-full-anonymization --scrape-dictionary-file` strips every org/queue/flavor/cohort/namespace token and replays identically in Chamber B, with a mode `0600` dictionary mapping them back.
- **Expected Target Shift**:
  - `Sec 5.1 Quota Util`: `Cohort AVG ~70%–85% (cq-research 200% peak, cq-ads 100%)` (`st96`) vs. `~95%–100% (16/16 TPUs)` (`st92`)
  - `Sec 5.2 Wait Time`: `prio-train-high < 2.5s; prio-batch-low 12 admissions` (`st96`) vs. `p-std AVG ~5.0s–6.5s (8 WLs)` (`st92`)
  - `Sec 5.3 Evictions`: `4 Cohort reclaims (Preempted = 4)` (`st96`) vs. `0 evictions` (`st92`)
  - `Sec 5.4 Effective Sat`: `~60%–75% (12 completed, 0 excluded)` (`st96`) vs. `~90%–100% (8 completed, == st91)` (`st92`)

---

## 4. Scenario Mechanics & Expected Live Metrics

- **Setup**: `8` KWOK TPU nodes (`kwok-node-0`..`7`, `4` TPU / `16` CPU / `64Gi`, `pool=pool-prod-tpu`). Explicit `config.kueue.x-k8s.io/v1beta2` `Configuration` omitting `fairSharing` (classical cohort preemption). `rf-v7x-shared`, `cohort-enterprise-ai`, `cq-research-gpu` & `cq-ads-serving` (`16` TPU each, `BestEffortFIFO`, `withinClusterQueue: LowerPriority`, `reclaimWithinCohort: Any`), `org-ml-research/lq-research-main` (`team=research, department=ai-research`), and `org-ads-ranking/lq-ads-prod` (`team=ads-ranking, department=monetization`). `8` `prio-batch-low` (`100`) `JobSet`s (`res-pretrain-00..07`, `t=0s..0.5s`, `4` TPU × `24s`, `rj-pretrain-worker`) and `4` `prio-train-high` (`1000`) `JobSet`s (`ads-eval-00..03`, `t=8.0s..8.15s`, `4` TPU × `10s`, `rj-ads-eval`).
- **Expected Runtime Behavior**: `res-pretrain-00..07` borrow `cq-ads-serving`'s idle `16` TPUs (`cq-research-gpu` at `200%` during `0s..8s`). At `t=8s`, `ads-eval-00..03` trigger `4` Cohort reclaims (`reclaimWithinCohort: Any`), leaving `cq-research-gpu`'s `16` nominal TPUs running; reclaimed jobs re-admit once `ads-eval-*` finish at `t=18s`. Scraping with `--scrape-full-anonymization --scrape-dictionary-file` must anonymize every queue, cohort, flavor, node (`kwok-node-*`), non-system namespace, workload, PodSet, and sensitive label while preserving priority classes, system namespaces, hardware node labels, and replay metrics in Chamber B.

### Target Metric Scorecard

| Report Section | Expected Healthy Band |
| :--- | :--- |
| **Section `5.1` Quota Utilization** | `Cohort AVG ~70%–85% (cq-research 200% peak, cq-ads 100%)` |
| **Section `5.2` Queue Wait Time** | `prio-train-high < 2.5s; prio-batch-low 12 admissions` |
| **Section `5.3` Evictions & Reclaims** | `4 Cohort reclaims (Preempted = 4)` |
| **Section `5.4` Effective Saturation** | `~60%–75% (12 completed, 0 excluded)` |

### Detailed Metric Checkpoints

- `Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=12`; `KWOK Pods Status: failed=0` in both Original Chamber A and Anonymized Chamber B.
- `Section 5.1`: `cq-research-gpu` peaks at `200%` (`0s..8s`), `cq-ads-serving` runs at `100%` (`8s..18s`), and `cohort-enterprise-ai` aggregate `AVG ~70%–85%` (dropping to `0` at completion), matching across Chamber A and Chamber B via the dictionary.
- `Section 5.2`: `prio-train-high` (`ads-eval-*`) wait **`< 2.5s`**; `prio-batch-low` records `8` initial admissions + `4` re-admissions (`12` total admissions).
- `Section 5.3`: **`4` Cohort reclaims** (`Preempted = 4` across the 12 workloads, evicting only the `4` borrowed slots).
- `Section 5.4`: `Qualifying Workloads: 12 (completed: 12, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~60%–75%`, matching across Chamber A and Chamber B.

### Hard Failure Invariants (What Definitely MUST NOT Happen)

- ❌ Plaintext leakage of `cohort-enterprise-ai`, `rf-v7x-shared`, `cq-research-gpu`, `cq-ads-serving`, `org-ml-research`, `org-ads-ranking`, `lq-research-main`, `lq-ads-prod`, `res-pretrain`, `ads-eval`, `rj-pretrain-worker`, `rj-ads-eval`, `kwok-node-`, `alice`, `research`, `ai-research`, `llm-pretrain-secret`, `cc-4201`, `bob`, `ads-ranking`, `monetization`, `ctr-ranker-secret`, or `cc-7100` in the anonymized scrape.
- ❌ Dictionary missing `ClusterQueue`/`Cohort`/`ResourceFlavor`/`LocalQueue`/`Namespace` entries or file permissions `!= 0600`.
- ❌ Chamber B failing `Workload`/`LocalQueue`/`ClusterQueue` lookup due to mismatched cross-reference anonymization.
- ❌ `Total Evictions = 0` or `prio-train-high` wait `> 10s` in Chamber B due to mismatched `Cohort.spec.resourceGroups[].flavors[].name` or `ClusterQueue.spec.cohortName`.

### Round-Trip `--scrape-full-anonymization` & Dictionary Verification Protocol

Run Chamber A with `--scrape-full-anonymization` and `--scrape-dictionary-file`, verify zero plaintext leaks across all three trace files and mode `0600` dictionary permissions, then replay the anonymized trace in a separate fresh Chamber B (`--port 16596`):

```bash
# 1. Run Original Chamber A and scrape with --scrape-full-anonymization + dictionary export:
rm -rf /tmp/st96-anon /tmp/st96-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st96-full-anonymization-cohort-reclaim \
  --namespace kueue-optimizer-chamber-st96 \
  --port 16496 \
  --scrape-output-dir /tmp/st96-anon \
  --scrape-full-anonymization \
  --scrape-dictionary-file /tmp/st96-dict.txt | tee /tmp/st96-orig.log

# 2. Verify zero plaintext leaks, mode 0600 permissions & the '<anonymized> <original>' dictionary:
python3 - <<'PY'
from pathlib import Path
dict_path = Path("/tmp/st96-dict.txt")
mode = oct(dict_path.stat().st_mode & 0o777)
assert mode == "0o600", f"Expected 0600 permissions on {dict_path}, got {mode}"
tokens = [
    "cohort-enterprise-ai", "rf-v7x-shared", "cq-research-gpu", "cq-ads-serving",
    "org-ml-research", "org-ads-ranking", "lq-research-main", "lq-ads-prod",
    "res-pretrain", "ads-eval", "rj-pretrain-worker", "rj-ads-eval",
    "kwok-node-",
    "alice", "research", "ai-research", "llm-pretrain-secret", "cc-4201",
    "bob", "ads-ranking", "monetization", "ctr-ranker-secret", "cc-7100",
]
anon_text = "\n".join(
    (Path("/tmp/st96-anon") / f).read_text(encoding="utf-8")
    for f in ("infra.json", "workflows.json", "execution-time.json")
)
leaks = [t for t in tokens if t in anon_text]
assert not leaks, f"Plaintext leak(s) found: {leaks}"
dict_lines = dict_path.read_text(encoding="utf-8").splitlines()
mapped = {line.split(" ", 1)[1] for line in dict_lines if " " in line}
assert {
    "cohort-enterprise-ai", "rf-v7x-shared", "cq-research-gpu",
    "org-ml-research", "lq-research-main", "kwok-node-0",
} <= mapped
print(f"OK: mode {mode}; 0 leaks across anonymized trace; dictionary has {len(dict_lines)} mappings.")
PY

# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/st96-anon --dry-run
python3 deploy/scripts/testrunner.py /tmp/st96-anon \
  --namespace kueue-optimizer-chamber-st96-anon \
  --port 16596 | tee /tmp/st96-anon.log

# 4. Verify zero leftover chambers on the host cluster:
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```

---

## 5. Synchronization & Anti-Drift Rule

If `infra.json`, `workflows.json`, `execution-time.json`, `README.md`, or this `AGENTS.md` gets out of sync with `generate_self_test_suite.py` or `deploy/scripts/generate_scenario_readme.py`, immediately synchronize all artifacts and verify zero drift:

```bash
make self-tests
make self-tests-check
```
