# `st96-full-anonymization-cohort-reclaim` — `--full-anonymization` Round-Trip: Multi-Namespace `Cohort` Borrowing & Reclaim

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 20. Full Infrastructure & Queue Anonymization (--full-anonymization)
- **Focus**: End-to-end `--full-anonymization` + `--dictionary-file` round-trip covering `Cohort`, `ResourceFlavor`, `ClusterQueue`, `LocalQueue`, non-system `Namespace`s, custom `ReplicatedJob` names, and sensitive org labels under classical cohort reclamation
- **Run** (chamber `kueue-optimizer-chamber-st96`, API port `16496`, Prom `19143`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st96-full-anonymization-cohort-reclaim --namespace kueue-optimizer-chamber-st96 --port 16496
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st18-cohort-reclaim-on-lender-arrival`](../st18-cohort-reclaim-on-lender-arrival/AGENTS.md) *(Full-Anonymization Multi-NS `Cohort` Reclaim (`st96`) vs. Single-NS `Cohort` Reclaim Baseline (`st18`))* | Adds multi-namespace org labels, custom `ReplicatedJob` names, explicit `Configuration`, and named `Cohort`/`ResourceFlavor`/`ClusterQueue`/`LocalQueue` identifiers targeting `--scrape-full-anonymization` (`st96`) vs. core `Cohort` reclaim baseline (`st18`). | Both `st96` (Original Chamber A and anonymized Chamber B) and `st18` trigger exact `4` Cohort reclaims (`reclaimWithinCohort: Any`) with `< 2.5s` high-priority wait and `0` failed pods. |
| [`st92-hash-names-jobset-batch-plaintext-control`](../st92-hash-names-jobset-batch-plaintext-control/AGENTS.md) *(Full Queue/Infra Anonymization Capture Target (`st96`, `--full-anonymization`) vs. Workload-Only Hashing Capture Target (`st92`, `--hash-names`))* | `--scrape-full-anonymization` additionally anonymizes `Cohort`, `ResourceFlavor`, `ClusterQueue`, `LocalQueue`, and non-system `Namespace`s (`st96`) vs. `--scrape-hash-names` leaving infrastructure/queue names plaintext (`st92`). | Scraping `st96` with `--scrape-full-anonymization --scrape-dictionary-file` strips every org/queue/flavor/cohort/namespace token and replays identically in Chamber B, with a mode `0600` dictionary mapping them back. |

## Mechanics & Expected Metrics

- **Setup**: `8` KWOK TPU nodes (`kwok-node-0`..`7`, `4` TPU / `16` CPU / `64Gi`, `pool=pool-prod-tpu`). Explicit `config.kueue.x-k8s.io/v1beta2` `Configuration` omitting `fairSharing` (classical cohort preemption). `rf-v7x-shared`, `cohort-enterprise-ai`, `cq-research-gpu` & `cq-ads-serving` (`16` TPU each, `BestEffortFIFO`, `withinClusterQueue: LowerPriority`, `reclaimWithinCohort: Any`), `org-ml-research/lq-research-main` (`team=research, department=ai-research`), and `org-ads-ranking/lq-ads-prod` (`team=ads-ranking, department=monetization`). `8` `prio-batch-low` (`100`) `JobSet`s (`res-pretrain-00..07`, `t=0s..0.5s`, `4` TPU × `24s`, `rj-pretrain-worker`) and `4` `prio-train-high` (`1000`) `JobSet`s (`ads-eval-00..03`, `t=8.0s..8.15s`, `4` TPU × `10s`, `rj-ads-eval`).
- **Expected Behavior**: `res-pretrain-00..07` borrow `cq-ads-serving`'s idle `16` TPUs (`cq-research-gpu` at `200%` during `0s..8s`). At `t=8s`, `ads-eval-00..03` trigger `4` Cohort reclaims (`reclaimWithinCohort: Any`), leaving `cq-research-gpu`'s `16` nominal TPUs running; reclaimed jobs re-admit once `ads-eval-*` finish at `t=18s`. Scraping with `--scrape-full-anonymization --scrape-dictionary-file` must anonymize every queue, cohort, flavor, node (`kwok-node-*`), non-system namespace, workload, PodSet, and sensitive label while preserving priority classes, system namespaces, hardware node labels, and replay metrics in Chamber B.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Cohort AVG ~70%–85% (cq-research 200% peak, cq-ads 100%)` |
| `5.2` Queue Wait Time | `prio-train-high < 2.5s; prio-batch-low 12 admissions` |
| `5.3` Evictions & Reclaims | `4 Cohort reclaims (Preempted = 4)` |
| `5.4` Effective Saturation | `~60%–75% (12 completed, 0 excluded)` |

**Checkpoints:**
- `Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=12`; `KWOK Pods Status: failed=0` in both Original Chamber A and Anonymized Chamber B.
- `Section 5.1`: `cq-research-gpu` peaks at `200%` (`0s..8s`), `cq-ads-serving` runs at `100%` (`8s..18s`), and `cohort-enterprise-ai` aggregate `AVG ~70%–85%` (dropping to `0` at completion), matching across Chamber A and Chamber B via the dictionary.
- `Section 5.2`: `prio-train-high` (`ads-eval-*`) wait **`< 2.5s`**; `prio-batch-low` records `8` initial admissions + `4` re-admissions (`12` total admissions).
- `Section 5.3`: **`4` Cohort reclaims** (`Preempted = 4` across the 12 workloads, evicting only the `4` borrowed slots).
- `Section 5.4`: `Qualifying Workloads: 12 (completed: 12, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~60%–75%`, matching across Chamber A and Chamber B.

**Must Not Happen:**
- ❌ Plaintext leakage of `cohort-enterprise-ai`, `rf-v7x-shared`, `cq-research-gpu`, `cq-ads-serving`, `org-ml-research`, `org-ads-ranking`, `lq-research-main`, `lq-ads-prod`, `res-pretrain`, `ads-eval`, `rj-pretrain-worker`, `rj-ads-eval`, `kwok-node-`, `alice`, `research`, `ai-research`, `llm-pretrain-secret`, `cc-4201`, `bob`, `ads-ranking`, `monetization`, `ctr-ranker-secret`, or `cc-7100` in the anonymized scrape.
- ❌ Dictionary missing `ClusterQueue`/`Cohort`/`ResourceFlavor`/`LocalQueue`/`Namespace` entries or file permissions `!= 0600`.
- ❌ Chamber B failing `Workload`/`LocalQueue`/`ClusterQueue` lookup due to mismatched cross-reference anonymization.
- ❌ `Total Evictions = 0` or `prio-train-high` wait `> 10s` in Chamber B due to mismatched `Cohort.spec.resourceGroups[].flavors[].name` or `ClusterQueue.spec.cohortName`.

### Anonymization Round-Trip Verification

Follow the 4-step workflow in [`../AGENTS.md`](../AGENTS.md#3-anonymization-round-trip-protocol-st96st101). Run Chamber A with `--scrape-full-anonymization` and `--scrape-dictionary-file`, verify zero plaintext leaks across all three trace files and mode `0600` dictionary permissions, then replay the anonymized trace in a separate fresh Chamber B (`--port 16596`):

```bash
# 1. Chamber A: scrape with --scrape-full-anonymization + dictionary:
rm -rf /tmp/st96-anon /tmp/st96-dict.txt
./bin/kueue-optimizer testrunner testscenarios/self-tests/st96-full-anonymization-cohort-reclaim \
  --namespace kueue-optimizer-chamber-st96 --port 16496 \
  --scrape-output-dir /tmp/st96-anon --scrape-full-anonymization \
  --scrape-dictionary-file /tmp/st96-dict.txt | tee /tmp/st96-orig.log

# 2. Verify zero plaintext leaks, mode 0600 permissions & the '<anonymized> <original>' dictionary:
./bin/kueue-optimizer verify e2e-st96 \
  --log /tmp/st96-orig.log \
  --scrape-dir /tmp/st96-anon \
  --dict-file /tmp/st96-dict.txt \
  --check-namespaces=false

# 3. Chamber B: dry-run and replay in an isolated chamber:
./bin/kueue-optimizer testrunner /tmp/st96-anon --dry-run
./bin/kueue-optimizer testrunner /tmp/st96-anon --namespace kueue-optimizer-chamber-st96-anon --port 16596 | tee /tmp/st96-anon.log
```
