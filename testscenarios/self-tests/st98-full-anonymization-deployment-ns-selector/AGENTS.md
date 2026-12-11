# Agent Execution & Cross-Examination Guide — `st98-full-anonymization-deployment-ns-selector`

> **AUTO-GENERATED FILE — DO NOT HAND-EDIT.**
> This file is generated via `make self-tests` from [`../generate_self_test_suite.py`](../generate_self_test_suite.py).
> If you change any scenario definition, pairing rule, or expected metric band, update `generate_self_test_suite.py` and run:
> ```bash
> make self-tests
> make self-tests-check
> ```

## 1. Scenario Identity & Dedicated Chamber Isolation

- **Scenario ID / Directory**: `st98-full-anonymization-deployment-ns-selector`
- **Category**: 20. Full Infrastructure & Queue Anonymization (--full-anonymization)
- **Title**: `--full-anonymization` Round-Trip: `namespaceSelector`, `Deployment` Upgrade & Batch `Job`
- **Primary Verification Target**: End-to-end `--full-anonymization` + `--dictionary-file` round-trip verifying `ClusterQueue.spec.namespaceSelector` (`matchLabels` + `matchExpressions` on `kubernetes.io/metadata.name`), salted `th-<16hex>` `Deployment` rolling `Upgrade` + `ScaleDown`, and cross-namespace batch `Job` admission
- **Dedicated `kueue-optimizer` Chamber Namespace**: `kueue-optimizer-chamber-st98` (`--namespace kueue-optimizer-chamber-st98`)
- **Dedicated Local Port Allocation**: KWOK API `--port 16498` | Prometheus `19145` (collision-free across all 101 scenarios `st01`–`st101`)
- **Mandatory Paired Counterpart(s)**: [`st94-hash-names-deployment-salted-upgrade-and-scale`](../st94-hash-names-deployment-salted-upgrade-and-scale/AGENTS.md)
- **Suite Master Protocol**: See [`../AGENTS.md`](../AGENTS.md) and [`../README.md`](../README.md); auto-generated static stats in [`README.md`](README.md).

---

## 2. How to Fire This Test (Strict Separate-Chamber Isolation)

**CRITICAL METRIC-ISOLATION RULE**: Never run paired scenarios in the same `kueue-optimizer` chamber with `--skip-chamber-deploy`. Kueue Prometheus counters (`kueue_admitted_workloads_total`, `kueue_evicted_workloads_total`), cumulative histogram buckets (`kueue_admission_wait_time_seconds_bucket`, `kueue_pods_ready_to_evicted_time_seconds_bucket`), and chamber Prometheus TSDB series persist inside a running chamber and will contaminate subsequent runs. **Always fire each scenario in its own dedicated `kueue-optimizer` chamber namespace (`--namespace kueue-optimizer-chamber-stXX --port 164XX`)** so every run starts with a brand-new `etcd`, `kueue-controller-manager`, and `prometheus` instance at exact zero baseline.

### Option A: Parallel Side-by-Side Execution in Separate `kueue-optimizer` Chambers

Because every scenario in `testscenarios/self-tests/` has its own unique `kueue-optimizer` chamber namespace (`kueue-optimizer-chamber-st01` .. `kueue-optimizer-chamber-st101`) and non-overlapping port pair (`16401/19048` .. `16501/19148`), you can fire this scenario and its paired counterpart(s) **concurrently in separate chambers** with zero cross-contamination:

```bash
# Launch ST98 in dedicated kueue-optimizer chamber 'kueue-optimizer-chamber-st98' (API port 16498, Prom port 19145):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector --duration 34s --namespace kueue-optimizer-chamber-st98 --port 16498 > /tmp/st98.log 2>&1 &
PID_ST98=$!

# Simultaneously launch paired ST94 in its own separate kueue-optimizer chamber 'kueue-optimizer-chamber-st94' (API port 16494, Prom port 19141):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st94-hash-names-deployment-salted-upgrade-and-scale --duration 34s --namespace kueue-optimizer-chamber-st94 --port 16494 > /tmp/st94.log 2>&1 &
PID_ST94=$!

# Wait for all isolated kueue-optimizer chambers to finish and tear down cleanly:
wait "$PID_ST98" "$PID_ST94"
```

### Option B: Sequential Execution in Separate Fresh `kueue-optimizer` Chambers

Run from the repository root:

```bash
# 1. Run ST98 in its own isolated kueue-optimizer chamber 'kueue-optimizer-chamber-st98' (auto-deployed & auto-cleaned):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector --duration 34s --namespace kueue-optimizer-chamber-st98 --port 16498 | tee /tmp/st98.log

# 2. Run paired ST94 in its own separate fresh kueue-optimizer chamber 'kueue-optimizer-chamber-st94':
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st94-hash-names-deployment-salted-upgrade-and-scale --duration 34s --namespace kueue-optimizer-chamber-st94 --port 16494 | tee /tmp/st94.log

# Fast offline manifest & timeline sanity check (<1s, no cluster required):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector --dry-run
```

---

## 3. Mandatory Side-by-Side Paired Cross-Examination Protocol

Never evaluate this scenario in isolation when validating scheduler behavior or `kueue_metrics_report.py` changes. Always execute it in its dedicated `kueue-optimizer` chamber (`kueue-optimizer-chamber-st98`) alongside its paired counterpart(s) in their dedicated chamber(s) below and verify every cross-scenario delta:

### Pair: `st98-full-anonymization-deployment-ns-selector` (`kueue-optimizer-chamber-st98`) ↔ [`st94-hash-names-deployment-salted-upgrade-and-scale`](../st94-hash-names-deployment-salted-upgrade-and-scale/AGENTS.md) (`kueue-optimizer-chamber-st94`) — Full-Anonymization `namespaceSelector` + `Deployment` Upgrade (`st98`) vs. Pre-Hashed `Deployment` Salted Upgrade (`st94`)

- **Controlled Variable Changed**: Adds dual-namespace `ClusterQueue.spec.namespaceSelector` (`matchLabels` + `matchExpressions` on `kubernetes.io/metadata.name`) targeting live `--scrape-full-anonymization` round-trip (`st98`) vs. single-namespace pre-hashed `--hash-names` `Deployment` upgrade (`st94`).
- **Isolated Peer Command**: `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st94-hash-names-deployment-salted-upgrade-and-scale --duration 34s --namespace kueue-optimizer-chamber-st94 --port 16494`
- **Cross-Examination Assertion**: Both `st98` Chamber A and anonymized Chamber B keep `namespaceSelector` aligned with the anonymized `Namespace` names/labels, roll `4` v1 -> `4` v2 pods across salted `th-<16hex>` hashes (`0` evictions), and unblock `job-eod-reconcile` at `t=18s`.
- **Expected Target Shift**:
  - `Sec 5.1 Quota Util`: `100% (8/8 TPUs, 0s..24s) -> 0% after t=26s` (`st98`) vs. `~90%–100% (8/8 CQ TPUs)` (`st94`)
  - `Sec 5.2 Wait Time`: `v1 < 2s; batch Job ~1.5s–3.5s` (`st98`) vs. `9 WLs (batch wait ~2s)` (`st94`)
  - `Sec 5.3 Evictions`: `0 evictions` (`st98`) vs. `0 evictions` (`st94`)
  - `Sec 5.4 Effective Sat`: `9+ completed (active=0, excluded=0)` (`st98`) vs. `completed=9, active=0, excluded=0` (`st94`)

---

## 4. Scenario Mechanics & Expected Live Metrics

- **Setup**: `4` KWOK nodes (`kwok-node-0..3`, `4` TPU / `16` CPU / `64Gi`, `type=kwok`). `rf-finance-tpu`, `app-finance-serving` & `app-finance-batch` (`team=finance-core`), `cq-finance-prod` (`StrictFIFO`, `8` TPU / `32` CPU / `128Gi`) with `namespaceSelector` requiring `matchLabels: {team: finance-core}` AND `matchExpressions: kubernetes.io/metadata.name In [app-finance-serving, app-finance-batch]`. `t=0s`: `Deployment` `dep-risk-scorer` (`replicas: 4`, `2` TPU/pod = `8` TPUs, `maxUnavailable: 1, maxSurge: 0`, `th-0000000000000001`). `t=8s`: rolling `Upgrade` (`th-0000000000000002`). `t=16s`: batch `Job` `job-eod-reconcile` (`1×4` TPU, `6s`) in `app-finance-batch`. `t=18s`: `ScaleDown` (`4 -> 2`). `t=26s`: `ScaleDown` (`2 -> 0`). `--duration 34s`.
- **Expected Runtime Behavior**: `dep-risk-scorer` fills `8/8` TPUs at `t=0s` and performs a rolling `Upgrade` at `t=8s` (`4` v1 pods -> `4` v2 pods). `job-eod-reconcile` queues at `t=16s` and admits upon `ScaleDown 4 -> 2` at `t=18s` (`wait ~1.5s–3.5s`, runs `6s`). `ScaleDown 2 -> 0` retires remaining serving pods at `t=26s`. Under `--scrape-full-anonymization`, `namespaceSelector.matchLabels.team` and `matchExpressions[].values` for `kubernetes.io/metadata.name` must match the anonymized `Namespace` labels and names identically, and `templateHash` values must be re-keyed by HMAC salt without collapsing.

### Target Metric Scorecard

| Report Section | Expected Healthy Band |
| :--- | :--- |
| **Section `5.1` Quota Utilization** | `100% (8/8 TPUs, 0s..24s) -> 0% after t=26s` |
| **Section `5.2` Queue Wait Time** | `v1 < 2s; batch Job ~1.5s–3.5s` |
| **Section `5.3` Evictions & Reclaims** | `0 evictions` |
| **Section `5.4` Effective Saturation** | `9+ completed (active=0, excluded=0)` |

### Detailed Metric Checkpoints

- `Rollout & Lifecycle`: both Chamber A and Chamber B roll `dep-risk-scorer` across `4` v1 -> `4` v2 pods (`maxUnavailable: 1, maxSurge: 0`), unblock `job-eod-reconcile` on `ScaleDown 4 -> 2` (`t=18s`), and scale to `0` (`t=26s`).
- `Section 5.1`: `cq-finance-prod` (or its `h-<32hex>` alias) holds `100%` (`8/8` TPUs) during `0s..18s` (and `18s..24s` alongside `job-eod-reconcile`) and `0%` after `t=26s`.
- `Section 5.2`: `job-eod-reconcile` waits **`~1.5s–3.5s`** (`t=16s -> ~t=18s`); initial `dep-risk-scorer` v1 replicas admit immediately (`< 2s`).
- `Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).
- `Section 5.4`: `active-at-end: 0`, `Excluded: 0`, `Unadmitted: 0`, matching `Completed Workloads` (`9+`: `4` v1 + `4` v2 + `1` batch `Job`) and TPU saturation across Chamber A and Chamber B.

### Hard Failure Invariants (What Definitely MUST NOT Happen)

- ❌ `job-eod-reconcile` or `dep-risk-scorer` staying `Pending` (`Inadmissible` due to `NamespaceSelector`) because `ClusterQueue.spec.namespaceSelector` diverged from anonymized `Namespace` names/labels.
- ❌ Rolling `Upgrade` in Chamber B creating `0` new `ReplicaSet` pods due to collapsed salted `templateHash` or mismatched `selector.matchLabels` / `spec.template.metadata.labels`.
- ❌ Batch `Job` admitting before `t=18s` `ScaleDown` because `Deployment` replicas failed admission.
- ❌ Plaintext leakage of `rf-finance-tpu`, `cq-finance-prod`, `app-finance-serving`, `app-finance-batch`, `lq-finance-serving`, `lq-finance-batch`, `finance-core`, `dep-risk-scorer`, `job-eod-reconcile`, `kwok-node-`, `carol`, `dave`, or `eod-ledger-close`.

### Round-Trip `--scrape-full-anonymization` & Dictionary Verification Protocol

Always pass matching `--duration 34s` in both Chamber A and Chamber B because `Deployment` workloads are long-running/event-driven. Verify zero plaintext leaks, consistent `ClusterQueue.spec.namespaceSelector` hashes, salted `templateHash`, and dictionary entries before replaying in Chamber B (`--port 16598`):

```bash
# 1. Run Original Chamber A and scrape with --scrape-full-anonymization + dictionary export:
rm -rf /tmp/st98-anon /tmp/st98-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector \
  --duration 34s \
  --namespace kueue-optimizer-chamber-st98 \
  --port 16498 \
  --scrape-output-dir /tmp/st98-anon \
  --scrape-full-anonymization \
  --scrape-dictionary-file /tmp/st98-dict.txt | tee /tmp/st98-orig.log

# 2. Verify zero plaintext leaks, consistent namespaceSelector hashes, salted templateHash & dictionary:
python3 - <<'PY'
import json
from pathlib import Path

leaked = [
    "rf-finance-tpu", "cq-finance-prod", "app-finance-serving", "app-finance-batch",
    "lq-finance-serving", "lq-finance-batch", "finance-core", "dep-risk-scorer",
    "job-eod-reconcile", "kwok-node-", "carol", "dave", "eod-ledger-close",
]
infra_path = Path("/tmp/st98-anon/infra.json")
wf_path = Path("/tmp/st98-anon/workflows.json")
exec_path = Path("/tmp/st98-anon/execution-time.json")
all_txt = "\n".join(p.read_text(encoding="utf-8") for p in (infra_path, wf_path, exec_path))
found = [t for t in leaked if t in all_txt]
assert not found, f"Plaintext leak(s) found: {found}"

infra_recs = [json.loads(line) for line in infra_path.read_text(encoding="utf-8").splitlines() if line.strip()]
ns_docs = {
    rec["payload"]["metadata"]["name"]: rec["payload"]["metadata"].get("labels", {})
    for rec in infra_recs
    if rec.get("eventType") == "New" and rec.get("payload", {}).get("kind") == "Namespace"
}
cq_docs = [
    rec["payload"]
    for rec in infra_recs
    if rec.get("eventType") == "New" and rec.get("payload", {}).get("kind") == "ClusterQueue"
]
assert len(cq_docs) == 1
nsel = cq_docs[0]["spec"]["namespaceSelector"]
team_hash = nsel["matchLabels"]["team"]
in_vals = set(nsel["matchExpressions"][0]["values"])
assert in_vals <= set(ns_docs), f"namespaceSelector In values {in_vals} missing from Namespace names {set(ns_docs)}"
for ns_name in in_vals:
    assert ns_docs[ns_name].get("team") == team_hash
    assert ns_docs[ns_name].get("kubernetes.io/metadata.name") == ns_name

dict_lines = Path("/tmp/st98-dict.txt").read_text(encoding="utf-8").splitlines()
mapped = {line.split(" ", 1)[1] for line in dict_lines if " " in line}
assert {
    "cq-finance-prod", "app-finance-serving", "app-finance-batch",
    "finance-core", "dep-risk-scorer", "job-eod-reconcile", "kwok-node-0",
} <= mapped
print(f"OK: 0 leaks; namespaceSelector & {len(dict_lines)} dictionary entries verified.")
PY

# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/st98-anon --duration 34s --dry-run
python3 deploy/scripts/testrunner.py /tmp/st98-anon \
  --duration 34s \
  --namespace kueue-optimizer-chamber-st98-anon \
  --port 16598 | tee /tmp/st98-anon.log

# 4. Verify zero leftover chambers:
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```

---

## 5. Synchronization & Anti-Drift Rule

If `infra.json`, `workflows.json`, `execution-time.json`, `README.md`, or this `AGENTS.md` gets out of sync with `generate_self_test_suite.py` or `deploy/scripts/generate_scenario_readme.py`, immediately synchronize all artifacts and verify zero drift:

```bash
make self-tests
make self-tests-check
```
