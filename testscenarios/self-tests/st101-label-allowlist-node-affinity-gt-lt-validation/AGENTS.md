# Agent Execution & Cross-Examination Guide — `st101-label-allowlist-node-affinity-gt-lt-validation`

> **AUTO-GENERATED FILE — DO NOT HAND-EDIT.**
> This file is generated via `make self-tests` from [`../generate_self_test_suite.py`](../generate_self_test_suite.py).
> If you change any scenario definition, pairing rule, or expected metric band, update `generate_self_test_suite.py` and run:
> ```bash
> make self-tests
> make self-tests-check
> ```

## 1. Scenario Identity & Dedicated Chamber Isolation

- **Scenario ID / Directory**: `st101-label-allowlist-node-affinity-gt-lt-validation`
- **Category**: 21. Enhanced Label Allowlist & Key Anonymization (--hash-all-labels / --hash-label-keys)
- **Title**: Label Allowlist `nodeAffinity` `Gt`/`Lt` Fail-Fast Rejection & Allowlisted Replay
- **Primary Verification Target**: Strict fail-fast scrape error when `nodeAffinity` uses `Gt`/`Lt` on a non-allowlisted label key (`hw.example.com/gpu-gen`, `hw.example.com/rack-power-kw`), paired with positive allowlisted `--hash-label-keys` round-trip preserving numeric `Gt`/`Lt` labels while hashing confidential `corp.internal/*` keys/values
- **Dedicated `kueue-optimizer` Chamber Namespace**: `kueue-optimizer-chamber-st101` (`--namespace kueue-optimizer-chamber-st101`)
- **Dedicated Local Port Allocation**: KWOK API `--port 16501` | Prometheus `19148` (collision-free across all 101 scenarios `st01`–`st101`)
- **Mandatory Paired Counterpart(s)**: [`st99-label-allowlist-hnc-and-selector-key-hashing`](../st99-label-allowlist-hnc-and-selector-key-hashing/AGENTS.md)
- **Suite Master Protocol**: See [`../AGENTS.md`](../AGENTS.md) and [`../README.md`](../README.md); auto-generated static stats in [`README.md`](README.md).

---

## 2. How to Fire This Test (Strict Separate-Chamber Isolation)

**CRITICAL METRIC-ISOLATION RULE**: Never run paired scenarios in the same `kueue-optimizer` chamber with `--skip-chamber-deploy`. Kueue Prometheus counters (`kueue_admitted_workloads_total`, `kueue_evicted_workloads_total`), cumulative histogram buckets (`kueue_admission_wait_time_seconds_bucket`, `kueue_pods_ready_to_evicted_time_seconds_bucket`), and chamber Prometheus TSDB series persist inside a running chamber and will contaminate subsequent runs. **Always fire each scenario in its own dedicated `kueue-optimizer` chamber namespace (`--namespace kueue-optimizer-chamber-stXX --port 164XX`)** so every run starts with a brand-new `etcd`, `kueue-controller-manager`, and `prometheus` instance at exact zero baseline.

### Option A: Parallel Side-by-Side Execution in Separate `kueue-optimizer` Chambers

Because every scenario in `testscenarios/self-tests/` has its own unique `kueue-optimizer` chamber namespace (`kueue-optimizer-chamber-st01` .. `kueue-optimizer-chamber-st101`) and non-overlapping port pair (`16401/19048` .. `16501/19148`), you can fire this scenario and its paired counterpart(s) **concurrently in separate chambers** with zero cross-contamination:

```bash
# Launch ST101 in dedicated kueue-optimizer chamber 'kueue-optimizer-chamber-st101' (API port 16501, Prom port 19148):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation --namespace kueue-optimizer-chamber-st101 --port 16501 > /tmp/st101.log 2>&1 &
PID_ST101=$!

# Simultaneously launch paired ST99 in its own separate kueue-optimizer chamber 'kueue-optimizer-chamber-st99' (API port 16499, Prom port 19146):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing --namespace kueue-optimizer-chamber-st99 --port 16499 > /tmp/st99.log 2>&1 &
PID_ST99=$!

# Wait for all isolated kueue-optimizer chambers to finish and tear down cleanly:
wait "$PID_ST101" "$PID_ST99"
```

### Option B: Sequential Execution in Separate Fresh `kueue-optimizer` Chambers

Run from the repository root:

```bash
# 1. Run ST101 in its own isolated kueue-optimizer chamber 'kueue-optimizer-chamber-st101' (auto-deployed & auto-cleaned):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation --namespace kueue-optimizer-chamber-st101 --port 16501 | tee /tmp/st101.log

# 2. Run paired ST99 in its own separate fresh kueue-optimizer chamber 'kueue-optimizer-chamber-st99':
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing --namespace kueue-optimizer-chamber-st99 --port 16499 | tee /tmp/st99.log

# Fast offline manifest & timeline sanity check (<1s, no cluster required):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation --dry-run
```

---

## 3. Mandatory Side-by-Side Paired Cross-Examination Protocol

Never evaluate this scenario in isolation when validating scheduler behavior or `kueue_metrics_report.py` changes. Always execute it in its dedicated `kueue-optimizer` chamber (`kueue-optimizer-chamber-st101`) alongside its paired counterpart(s) in their dedicated chamber(s) below and verify every cross-scenario delta:

### Pair: `st101-label-allowlist-node-affinity-gt-lt-validation` (`kueue-optimizer-chamber-st101`) ↔ [`st99-label-allowlist-hnc-and-selector-key-hashing`](../st99-label-allowlist-hnc-and-selector-key-hashing/AGENTS.md) (`kueue-optimizer-chamber-st99`) — Numeric `nodeAffinity` `Gt`/`Lt` Validation (`st101`) vs. Equality/Existence Selector Key Hashing (`st99`)

- **Controlled Variable Changed**: Introduces numeric `nodeAffinity` `Gt`/`Lt` operators (`st101`) that must fail fast unless explicitly allowlisted, compared to equality/existence selectors (`st99`) that safely hash both keys and values.
- **Isolated Peer Command**: `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing --namespace kueue-optimizer-chamber-st99 --port 16499`
- **Cross-Examination Assertion**: `st101` fails non-zero without `--scrape-allow-plain-labels`, succeeds with allowlisted `hw.example.com/{gpu-gen,rack-power-kw}`, and replays `8/8` Jobs cleanly in Chamber B while keeping all `corp.internal/*` keys/values anonymized.
- **Expected Target Shift**:
  - `Sec 5.1 Quota Util`: `cq-hw-gtlt 75% (0.6s..14s) -> 25% (15.2s..27s), AVG ~42%–55%` (`st101`) vs. `cq-hnc-alpha ~85%–100% (2 waves); cq-hnc-beta ~45%–55%` (`st99`)
  - `Sec 5.2 Wait Time`: `All 8 jobs < 2s` (`st101`) vs. `Wave 1 < 2s; alpha Wave 2 ~12s–14s (6 admissions)` (`st99`)
  - `Sec 5.3 Evictions`: `0 evictions` (`st101`) vs. `0 evictions` (`st99`)
  - `Sec 5.4 Effective Sat`: `~42%–55% (8 completed, 0 excluded)` (`st101`) vs. `~65%–75% (6 completed, 0 excluded)` (`st99`)

---

## 4. Scenario Mechanics & Expected Live Metrics

- **Setup**: `8` KWOK TPU nodes (`kwok-node-0..7`, `4` TPU / `16` CPU / `64Gi`) carrying `corp.internal/fleet-id=fleet-gtlt`: nodes `0..3` have `hw.example.com/gpu-gen=8`, `hw.example.com/rack-power-kw=90`, `corp.internal/rack-zone=secret-rack-a`; nodes `4..7` have `hw.example.com/gpu-gen=6`, `hw.example.com/rack-power-kw=150`, `corp.internal/rack-zone=secret-rack-b`. `rf-hw-pool` -> `cq-hw-gtlt` (`32` TPU, `BestEffortFIFO`) <- `ns-hw-gtlt/lq-hw-gtlt`. `8` `Job`s (`1×4` TPU each): `job-gen8-00..03` (`t=0..0.3s`, `14s`, required `gpu-gen Gt 7` & `rack-power-kw Lt 120`, preferred `rack-zone In [secret-rack-a]`), `job-gen6-00..01` (`t=0.5..0.6s`, `14s`, required `gpu-gen Lt 7`, preferred `rack-zone In [secret-rack-b]`), and `job-gen8-w2-00..01` (`t=15.0..15.2s`, `12s`, required `gpu-gen Gt 7`).
- **Expected Runtime Behavior**: Wave 1 places `4` `gen8` jobs on nodes `0..3` and `2` `gen6` jobs on nodes `4..7` (`24/32` TPUs = `75%`, `0s..14s`); Wave 2 places `2` `gen8` jobs on nodes `0..3` (`8/32` TPUs = `25%`, `15s..27s`). Scraping in allowlist mode WITHOUT allowlisting `hw.example.com/gpu-gen` & `hw.example.com/rack-power-kw` MUST abort immediately with a non-zero exit code citing `nodeAffinity uses Gt/Lt operator on non-allowlisted label key`. Scraping WITH `--scrape-allow-plain-labels 'hw.example.com/gpu-gen,hw.example.com/rack-power-kw'` keeps those numeric labels plain while hashing all `corp.internal/*` keys/values and replays cleanly in Chamber B.

### Target Metric Scorecard

| Report Section | Expected Healthy Band |
| :--- | :--- |
| **Section `5.1` Quota Utilization** | `cq-hw-gtlt 75% (0.6s..14s) -> 25% (15.2s..27s), AVG ~42%–55%` |
| **Section `5.2` Queue Wait Time** | `All 8 jobs < 2s` |
| **Section `5.3` Evictions & Reclaims** | `0 evictions` |
| **Section `5.4` Effective Saturation** | `~42%–55% (8 completed, 0 excluded)` |

### Detailed Metric Checkpoints

- `Negative Fail-Fast Gate`: Running with `--scrape-full-anonymization --scrape-hash-label-keys` (without `--scrape-allow-plain-labels`) MUST exit non-zero and log `nodeAffinity uses Gt` (or `Lt`) `operator on non-allowlisted label key`.
- `Lifecycle Completion (Positive)`: `Workloads Status: admitted=0, pending=0, finished=8`; `KWOK Pods Status: succeeded=8, failed=0` in both Chamber A and Chamber B.
- `Section 5.1`: `cq-hw-gtlt` runs at `75%` (`24/32` TPUs, `0.6s..14s`) then `25%` (`8/32` TPUs, `15.2s..27s`), AVG `~42%–55%`.
- `Section 5.2`: All `8` Jobs admit immediately (`< 2.0s`).
- `Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).
- `Section 5.4`: `Qualifying Workloads: 8 (completed: 8, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~42%–55%`, matching across Chamber A and Chamber B.

### Hard Failure Invariants (What Definitely MUST NOT Happen)

- ❌ Scraper succeeding (exit `0`) when `hw.example.com/gpu-gen` or `hw.example.com/rack-power-kw` is omitted from `--scrape-allow-plain-labels`, or silently hashing `Gt`/`Lt` integer values into `h-<32-hex>` strings.
- ❌ Any plaintext leak of `corp.internal/fleet-id`, `fleet-gtlt`, `corp.internal/rack-zone`, `secret-rack-a`, `secret-rack-b`, or `gtlt-probe` in the positive anonymized scrape.
- ❌ Chamber B `kube-scheduler` rejecting or stalling `Gt`/`Lt` pods due to corrupted numeric label values.

### Negative (`Gt`/`Lt` Fail-Fast) & Positive Allowlisted Round-Trip Verification Protocol

First verify that scraping `st101` in allowlist mode **without** allowlisting `hw.example.com/gpu-gen` / `hw.example.com/rack-power-kw` fails loudly because `nodeAffinity` uses `Gt`/`Lt`. Then run Chamber A with `--scrape-allow-plain-labels "hw.example.com/gpu-gen,hw.example.com/rack-power-kw"`, verify numeric labels stay plain while `corp.internal/*` keys/values are anonymized, and replay in a separate fresh Chamber B (`--port 16601`):

```bash
# 1. Negative check: omit Gt/Lt keys from --scrape-allow-plain-labels -> MUST exit non-zero:
rm -rf /tmp/st101-neg
if python3 deploy/scripts/testrunner.py testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation \
  --namespace kueue-optimizer-chamber-st101-neg \
  --port 16502 \
  --scrape-output-dir /tmp/st101-neg \
  --scrape-full-anonymization \
  --scrape-hash-label-keys > /tmp/st101-neg.log 2>&1; then
  echo "ERROR: expected scrape to fail on non-allowlisted nodeAffinity Gt/Lt!" >&2
  exit 1
fi
grep -E "nodeAffinity uses (Gt|Lt) operator on non-allowlisted label key" /tmp/st101-neg/scraper.log

# 2. Positive check: allowlist the numeric Gt/Lt keys and scrape cleanly:
rm -rf /tmp/st101-anon /tmp/st101-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation \
  --namespace kueue-optimizer-chamber-st101 \
  --port 16501 \
  --scrape-output-dir /tmp/st101-anon \
  --scrape-full-anonymization \
  --scrape-hash-label-keys \
  --scrape-allow-plain-labels "hw.example.com/gpu-gen,hw.example.com/rack-power-kw" \
  --scrape-dictionary-file /tmp/st101-dict.txt | tee /tmp/st101-orig.log

# 3. Verify plain Gt/Lt numeric keys/values + anonymized corp.internal/* keys/values + 0600 dictionary:
python3 - <<'PY'
from pathlib import Path
dict_path = Path("/tmp/st101-dict.txt")
assert oct(dict_path.stat().st_mode & 0o777) == "0o600"
infra_txt = Path("/tmp/st101-anon/infra.json").read_text(encoding="utf-8")
wf_txt = Path("/tmp/st101-anon/workflows.json").read_text(encoding="utf-8")
exec_txt = Path("/tmp/st101-anon/execution-time.json").read_text(encoding="utf-8")
all_txt = "\n".join((infra_txt, wf_txt, exec_txt))

leaked = ["corp.internal/fleet-id", "fleet-gtlt", "corp.internal/rack-zone", "secret-rack-a", "secret-rack-b", "corp.internal/workload-class", "gtlt-probe"]
found = [t for t in leaked if t in all_txt]
assert not found, f"Plaintext leak(s) found: {found}"
assert '"hw.example.com/gpu-gen":"8"' in infra_txt and '"hw.example.com/rack-power-kw":"90"' in infra_txt
assert '"operator":"Gt","values":["7"]' in wf_txt and '"operator":"Lt","values":["120"]' in wf_txt
print("OK: Gt/Lt numeric keys/values preserved; all confidential corp.internal/* keys/values hashed.")
PY

# 4. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/st101-anon --dry-run
python3 deploy/scripts/testrunner.py /tmp/st101-anon \
  --namespace kueue-optimizer-chamber-st101-anon \
  --port 16601 | tee /tmp/st101-anon.log

# 5. Verify zero leftover chambers:
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```

---

## 5. Synchronization & Anti-Drift Rule

If `infra.json`, `workflows.json`, `execution-time.json`, `README.md`, or this `AGENTS.md` gets out of sync with `generate_self_test_suite.py` or `deploy/scripts/generate_scenario_readme.py`, immediately synchronize all artifacts and verify zero drift:

```bash
make self-tests
make self-tests-check
```
