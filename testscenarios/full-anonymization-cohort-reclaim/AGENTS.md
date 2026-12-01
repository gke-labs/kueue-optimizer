# Agent Execution Guide — `testscenarios/full-anonymization-cohort-reclaim`

## 1. Scenario Purpose & Anonymization Coverage

End-to-end **`--full-anonymization` scrape-and-replay round-trip** test scenario combining **multi-namespace Kubernetes isolation, shared `Cohort` borrowing & reclamation, and user/team metadata protection**:

- **Cluster Topology**: `8` simulated KWOK TPU nodes (`kwok-node-0`..`kwok-node-7`), each with `4` `google.com/tpu`, `16` CPU, `64Gi` memory, `110` max pods, and node label `pool=pool-prod-tpu`.
- **Controller `Configuration`**: Explicit `config.kueue.x-k8s.io/v1beta2` `Configuration` disabling global `fairSharing` (classical cohort preemption).
- **Protected Infrastructure & Tenant Entities (MUST all be anonymized by `--full-anonymization`)**:
  - **`Cohort`**: `cohort-enterprise-ai` (including `spec.resourceGroups[].flavors[].name` reference to `rf-v7x-shared`).
  - **`ResourceFlavor`**: `rf-v7x-shared` (`nodeLabels: {pool: pool-prod-tpu, type: kwok}` — hardware labels stay plaintext while the flavor name is anonymized).
  - **`ClusterQueue`s**: `cq-research-gpu` and `cq-ads-serving` (each `16` TPU / `64` CPU / `256Gi` nominal quota, `BestEffortFIFO`, `withinClusterQueue: LowerPriority`, `reclaimWithinCohort: Any`, `cohortName: cohort-enterprise-ai`).
  - **Non-System `Namespace`s & Sensitive Org Labels**:
    - `org-ml-research` (`labels: {team: research, department: ai-research}`)
    - `org-ads-ranking` (`labels: {team: ads-ranking, department: monetization}`)
  - **`LocalQueue`s**: `org-ml-research/lq-research-main` -> `cq-research-gpu`, `org-ads-ranking/lq-ads-prod` -> `cq-ads-serving`.
  - **Workloads, Custom PodSets & Sensitive Labels**:
    - `8` low-priority `JobSet`s (`res-pretrain-00`..`07`, `t=0s..0.5s`, `prio-batch-low` (`100`), `1` pod × `4` TPU, `24s` execution time, `ReplicatedJob` `rj-pretrain-worker`, labels `owner=alice`, `team=research`, `project=llm-pretrain-secret`, `cost-center=cc-4201`).
    - `4` high-priority `JobSet`s (`ads-eval-00`..`03`, `t=8.0s..8.15s`, `prio-train-high` (`1000`), `1` pod × `4` TPU, `10s` execution time, `ReplicatedJob` `rj-ads-eval`, labels `owner=bob`, `team=ads-ranking`, `project=ctr-ranker-secret`, `cost-center=cc-7100`).
  - **Preserved Control-Plane Names**: Priority classes (`prio-batch-low`, `prio-train-high`), system namespaces (`default`, `kube-system`, `kueue-system`, `jobset-system`, `infra-pods`), and KWOK node hardware labels (`pool-prod-tpu`, `kwok`).

---

## 2. Step-by-Step Round-Trip Protocol (Two Isolated `kueue-optimizer` Chambers)

> **Chamber Isolation & Host Scaling Note**: Always use separate fresh `kueue-optimizer` chambers (`--namespace kueue-optimizer-chamber-<id> --port <p>`) so Chamber A and Chamber B each start with clean `etcd`, `kueue-controller-manager`, and `prometheus` state. Up to 7 chambers may run in parallel across independent scenarios; an autoscaled GKE host cluster may pause briefly while warming up nodes during Chamber A deployment.

```bash
# 0. Fast offline schema & timeline check (<1s):
python3 deploy/scripts/testrunner.py testscenarios/full-anonymization-cohort-reclaim --dry-run

# 1. Run Original Chamber A and scrape with --scrape-full-anonymization + dictionary export:
rm -rf /tmp/fa-cohort-anon /tmp/fa-cohort-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/full-anonymization-cohort-reclaim \
  --namespace kueue-optimizer-chamber-fa-cohort-orig \
  --port 16501 \
  --scrape-output-dir /tmp/fa-cohort-anon \
  --scrape-full-anonymization \
  --scrape-dictionary-file /tmp/fa-cohort-dict.txt | tee /tmp/fa-cohort-orig.log

# 2. Verify zero plaintext leaks & inspect the '<anonymized> <original>' dictionary:
stat -c '%a %n' /tmp/fa-cohort-dict.txt
python3 - <<'PY'
from pathlib import Path
tokens = [
    "cohort-enterprise-ai", "rf-v7x-shared", "cq-research-gpu", "cq-ads-serving",
    "org-ml-research", "org-ads-ranking", "lq-research-main", "lq-ads-prod",
    "res-pretrain", "ads-eval", "rj-pretrain-worker", "rj-ads-eval",
    "alice", "ai-research", "llm-pretrain-secret", "cc-4201",
    "bob", "ctr-ranker-secret", "cc-7100",
]
anon_text = "\n".join(
    (Path("/tmp/fa-cohort-anon") / f).read_text(encoding="utf-8")
    for f in ("infra.json", "workflows.json", "execution-time.json")
)
leaks = [t for t in tokens if t in anon_text]
assert not leaks, f"Plaintext leak(s) found: {leaks}"
dict_lines = Path("/tmp/fa-cohort-dict.txt").read_text(encoding="utf-8").splitlines()
mapped = {line.split(" ", 1)[1] for line in dict_lines if " " in line}
assert {"cohort-enterprise-ai", "rf-v7x-shared", "cq-research-gpu", "org-ml-research", "lq-research-main"} <= mapped
print(f"OK: 0 leaks across anonymized trace; dictionary has {len(dict_lines)} mappings.")
PY

# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/fa-cohort-anon --dry-run
python3 deploy/scripts/testrunner.py /tmp/fa-cohort-anon \
  --namespace kueue-optimizer-chamber-fa-cohort-anon \
  --port 16502 | tee /tmp/fa-cohort-anon.log

# 4. Verify zero leftover chambers on the host cluster:
kubectl get ns -l kueue-optimizer.gke.io/chamber=true
```

---

## 3. Expected Metrics & A/B Consistency Criteria (`Original` vs. `Anonymized Replay`)

Use `/tmp/fa-cohort-dict.txt` to map the two `h-<32hex>` `ClusterQueue` names and the `h-<32hex>` `Cohort` name in Chamber B's report back to `cq-research-gpu`, `cq-ads-serving`, and `cohort-enterprise-ai`. Both Chamber A and Chamber B MUST align within normal controller timing jitter:

| Metric / Report Section | Expected Healthy Band (Chamber A Original ≈ Chamber B Anonymized Replay) |
| :--- | :--- |
| **Lifecycle Completion** | `Workloads Status: admitted=0, pending=0, finished=12`; `KWOK Pods Status: failed=0` |
| **`Section 5.1` Quota Util** | Both `cq-research-gpu` (`200%` peak during `0s..8s`) and `cq-ads-serving` (`100%` during `8s..18s`) + `Cohort` aggregate (`AVG ~70%–85%`, dropping to `0` at completion) match across Chamber A and Chamber B |
| **`Section 5.2` Wait Time** | `prio-train-high` (`ads-eval-*`) wait **`< 2.5s`**; `prio-batch-low` records `8` initial admissions + `4` re-admissions (`12` total admissions at low priority) |
| **`Section 5.3` Evictions & Reclaims** | **`4` Cohort reclaims** (`reclaimWithinCohort: Any` evicts only the `4` borrowed slots while leaving `cq-research-gpu`'s `16` nominal TPUs running; `Preempted = 4` across the 12 workloads) |
| **`Section 5.4` Effective Saturation** | `Qualifying Workloads: 12 (completed: 12, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; cluster-wide TPU effective saturation matches closely across Chamber A and Chamber B (`~60%–75%`) |

---

## 4. Diagnostic Red Flags

| Symptom | Likely Root Cause to Inspect |
| :--- | :--- |
| Dictionary missing `ClusterQueue`/`Cohort`/`ResourceFlavor`/`LocalQueue`/`Namespace` or mode `!= 600` | `--scrape-full-anonymization` or `--scrape-dictionary-file` not propagated, or atomic write error in `scraper` logs |
| Chamber B fails `Workload` / `LocalQueue` / `ClusterQueue` lookup | Unmatched anonymization between `LocalQueue.spec.clusterQueue`, `Workload.queueName`, or `PodTemplate` labels |
| `Total Evictions = 0` or `prio-train-high` wait `> 10s` in Chamber B | `Cohort.spec.resourceGroups[].flavors[].name` or `ClusterQueue.spec.cohortName` mismatched after anonymization |

---

## 5. Regeneration & Maintenance

Whenever `infra.json`, `workflows.json`, or `execution-time.json` changes, regenerate `README.md` and run `--dry-run`:

```bash
python3 deploy/scripts/generate_scenario_readme.py testscenarios/full-anonymization-cohort-reclaim
python3 deploy/scripts/testrunner.py testscenarios/full-anonymization-cohort-reclaim --dry-run
```
