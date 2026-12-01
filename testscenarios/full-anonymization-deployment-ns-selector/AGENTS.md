# Agent Execution Guide — `testscenarios/full-anonymization-deployment-ns-selector`

## 1. Scenario Purpose & Anonymization Coverage

End-to-end **`--full-anonymization` scrape-and-replay round-trip** test scenario validating **`ClusterQueue.spec.namespaceSelector` consistency across anonymized `Namespace`s, continuous Kueue-managed `Deployment` rolling upgrades (salted `th-<16hex>` `templateHash`) + `ScaleDown`, and unblocked cross-namespace batch `Job`s**:

- **Cluster Topology**: `4` simulated KWOK nodes (`kwok-node-0`..`kwok-node-3`), `4` `google.com/tpu`, `16` CPU, `64Gi` memory each (`type=kwok`).
- **Protected Infrastructure, Selectors & Workload Entities (MUST all be anonymized & stay mutually consistent)**:
  - **`ResourceFlavor`**: `rf-finance-tpu` (`nodeLabels: {type: kwok}`).
  - **Two `Namespace`s with Sensitive & System Metadata Labels**:
    - `app-finance-serving` (`labels: {kubernetes.io/metadata.name: app-finance-serving, team: finance-core}`)
    - `app-finance-batch` (`labels: {kubernetes.io/metadata.name: app-finance-batch, team: finance-core}`)
  - **`ClusterQueue` with Dual `namespaceSelector` (`matchLabels` + `matchExpressions`)**:
    - `cq-finance-prod` (`StrictFIFO`, `rf-finance-tpu`: `8` TPU / `32` CPU / `128Gi`), selecting ONLY namespaces matching:
      - `matchLabels: {team: finance-core}` (sensitive `team` value anonymized identically on `Namespace` and `ClusterQueue`), AND
      - `matchExpressions: kubernetes.io/metadata.name In [app-finance-serving, app-finance-batch]` (anonymized identically to the anonymized `Namespace` names!).
  - **`LocalQueue`s**: `app-finance-serving/lq-finance-serving` and `app-finance-batch/lq-finance-batch` -> `cq-finance-prod`.
  - **Workload Timeline (`--duration 34s`)**:
    - `t=0s`: Kueue-managed `Deployment` `dep-risk-scorer` (`replicas: 4`, `2` TPU / `8` CPU / `32Gi` per pod = `8` TPUs saturating `cq-finance-prod`; `maxUnavailable: 1, maxSurge: 0`; `selector.matchLabels: {app: dep-risk-scorer}`; labels `owner=carol, team=finance-core`).
    - `t=8s`: Rolling `Upgrade` (`th-0000000000000001 -> th-0000000000000002`, re-keyed by HMAC salt in Chamber A's anonymized trace).
    - `t=16s`: Batch `Job` `job-eod-reconcile` in `app-finance-batch/lq-finance-batch` (`1` pod × `4` TPU, `6s` execution time, labels `owner=dave, team=finance-core, project=eod-ledger-close`) arrives while `cq-finance-prod` is at `8/8` TPUs.
    - `t=18s`: `dep-risk-scorer` `ScaleDown` (`4 -> 2` replicas) frees `4` TPUs -> unblocks `job-eod-reconcile` (`wait ~2s`, runs `6s`).
    - `t=26s`: `dep-risk-scorer` `ScaleDown` (`2 -> 0` replicas) retires remaining serving replicas before `--duration 34s`.

---

## 2. Step-by-Step Round-Trip Protocol (Two Isolated `kueue-optimizer` Chambers)

> **Chamber Isolation & Host Scaling Note**: Always pass matching `--duration 34s` in both Chamber A and Chamber B because `Deployment` workloads are long-running/event-driven. Allow extra time if the autoscaled GKE host cluster scales out nodes.

```bash
# 0. Fast offline schema, namespaceSelector & Deployment lifecycle check (<1s):
python3 deploy/scripts/testrunner.py testscenarios/full-anonymization-deployment-ns-selector \
  --duration 34s --dry-run

# 1. Run Original Chamber A and scrape with --scrape-full-anonymization + dictionary export:
rm -rf /tmp/fa-deploy-anon /tmp/fa-deploy-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/full-anonymization-deployment-ns-selector \
  --duration 34s \
  --namespace kueue-optimizer-chamber-fa-dep-orig \
  --port 16505 \
  --scrape-output-dir /tmp/fa-deploy-anon \
  --scrape-full-anonymization \
  --scrape-dictionary-file /tmp/fa-deploy-dict.txt | tee /tmp/fa-deploy-orig.log

# 2. Verify zero plaintext leaks, consistent namespaceSelector hashes, salted templateHash & dictionary:
python3 - <<'PY'
import json
from pathlib import Path

leaked = [
    "rf-finance-tpu", "cq-finance-prod", "app-finance-serving", "app-finance-batch",
    "lq-finance-serving", "lq-finance-batch", "finance-core", "dep-risk-scorer",
    "job-eod-reconcile", "carol", "dave", "eod-ledger-close",
]
infra_path = Path("/tmp/fa-deploy-anon/infra.json")
wf_path = Path("/tmp/fa-deploy-anon/workflows.json")
exec_path = Path("/tmp/fa-deploy-anon/execution-time.json")
all_txt = "\n".join(p.read_text(encoding="utf-8") for p in (infra_path, wf_path, exec_path))
found = [t for t in leaked if t in all_txt]
assert not found, f"Plaintext leak(s) found: {found}"

# Verify ClusterQueue.spec.namespaceSelector hashes match the anonymized Namespace metadata:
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

dict_lines = Path("/tmp/fa-deploy-dict.txt").read_text(encoding="utf-8").splitlines()
mapped = {line.split(" ", 1)[1] for line in dict_lines if " " in line}
assert {"cq-finance-prod", "app-finance-serving", "app-finance-batch", "finance-core", "dep-risk-scorer", "job-eod-reconcile"} <= mapped
print(f"OK: 0 leaks; namespaceSelector & {len(dict_lines)} dictionary entries verified.")
PY

# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/fa-deploy-anon --duration 34s --dry-run
python3 deploy/scripts/testrunner.py /tmp/fa-deploy-anon \
  --duration 34s \
  --namespace kueue-optimizer-chamber-fa-dep-anon \
  --port 16506 | tee /tmp/fa-deploy-anon.log

# 4. Verify zero leftover chambers:
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```

---

## 3. Expected Metrics & A/B Consistency Criteria (`Original` vs. `Anonymized Replay`)

| Metric / Report Section | Expected Healthy Band (Chamber A Original ≈ Chamber B Anonymized Replay) |
| :--- | :--- |
| **Rollout & Lifecycle** | Both Chamber A and Chamber B create `dep-risk-scorer` (or `h-<32hex>`), perform the rolling `Upgrade` across salted `th-<16hex>` hashes (`4` v1 pods -> `4` v2 pods under `maxUnavailable: 1, maxSurge: 0`), unblock `job-eod-reconcile` upon `ScaleDown 4 -> 2` (`t=18s`), and scale to `0` (`t=26s`) |
| **`Section 5.1` Quota Util** | `cq-finance-prod` (or its `h-<32hex>` alias) maintains `100%` (`8/8` TPUs) during `0s..18s` (and `18s..24s` alongside the batch `Job`) and `0%` after `t=26s` |
| **`Section 5.2` Wait Time** | `job-eod-reconcile` waits **`~1.5s–3.5s`** after arrival (`t=16s -> ~t=18s` scale-down); initial `dep-risk-scorer` v1 replicas admit immediately (`< 2s`) |
| **`Section 5.3` Evictions** | **`0`** evictions (`withinClusterQueue: Never`) |
| **`Section 5.4` Effective Saturation** | Both runs finish cleanly with `active-at-end: 0`, `Excluded: 0`, `Unadmitted: 0`, matching `Completed Workloads` (`9+`: `4` v1 replicas + `4` v2 replicas + `1` batch `Job`, accounting for rolling steps) and matching TPU saturation |

---

## 4. Diagnostic Red Flags

| Symptom | Likely Root Cause to Inspect |
| :--- | :--- |
| `job-eod-reconcile` or `dep-risk-scorer` stays `Pending` (`Inadmissible` due to `NamespaceSelector`) | `ClusterQueue.spec.namespaceSelector` (`team` or `kubernetes.io/metadata.name`) did not match anonymized `Namespace` name/labels |
| Rolling `Upgrade` in Chamber B creates `0` new `ReplicaSet` pods | Salted `templateHash` collapsed identical hashes or `selector.matchLabels` diverged from `spec.template.metadata.labels` |
| Batch `Job` admits before `t=18s` `ScaleDown` | `Deployment` replicas (`8` TPUs) failed admission due to missing `LocalQueue` / `Namespace` binding |

---

## 5. Regeneration & Maintenance

```bash
python3 deploy/scripts/generate_scenario_readme.py testscenarios/full-anonymization-deployment-ns-selector
python3 deploy/scripts/testrunner.py testscenarios/full-anonymization-deployment-ns-selector --duration 34s --dry-run
```
