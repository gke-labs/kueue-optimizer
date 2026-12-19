# `st98-full-anonymization-deployment-ns-selector` — `--full-anonymization` Round-Trip: `namespaceSelector`, `Deployment` Upgrade & Batch `Job`

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 20. Full Infrastructure & Queue Anonymization (--full-anonymization)
- **Focus**: End-to-end `--full-anonymization` + `--dictionary-file` round-trip verifying `ClusterQueue.spec.namespaceSelector` (`matchLabels` + `matchExpressions` on `kubernetes.io/metadata.name`), salted `th-<16hex>` `Deployment` rolling `Upgrade` + `ScaleDown`, and cross-namespace batch `Job` admission
- **Run** (chamber `kueue-optimizer-chamber-st98`, API port `16498`, Prom `19145`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector --duration 34s --namespace kueue-optimizer-chamber-st98 --port 16498
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st94-hash-names-deployment-salted-upgrade-and-scale`](../st94-hash-names-deployment-salted-upgrade-and-scale/AGENTS.md) *(Full-Anonymization `namespaceSelector` + `Deployment` Upgrade (`st98`) vs. Pre-Hashed `Deployment` Salted Upgrade (`st94`))* | Adds dual-namespace `ClusterQueue.spec.namespaceSelector` (`matchLabels` + `matchExpressions` on `kubernetes.io/metadata.name`) targeting live `--scrape-full-anonymization` round-trip (`st98`) vs. single-namespace pre-hashed `--hash-names` `Deployment` upgrade (`st94`). | Both `st98` Chamber A and anonymized Chamber B keep `namespaceSelector` aligned with the anonymized `Namespace` names/labels, roll `4` v1 -> `4` v2 pods across salted `th-<16hex>` hashes (`0` evictions), and unblock `job-eod-reconcile` at `t=18s`. |

## Mechanics & Expected Metrics

- **Setup**: `4` KWOK nodes (`kwok-node-0..3`, `4` TPU / `16` CPU / `64Gi`, `type=kwok`). `rf-finance-tpu`, `app-finance-serving` & `app-finance-batch` (`team=finance-core`), `cq-finance-prod` (`StrictFIFO`, `8` TPU / `32` CPU / `128Gi`) with `namespaceSelector` requiring `matchLabels: {team: finance-core}` AND `matchExpressions: kubernetes.io/metadata.name In [app-finance-serving, app-finance-batch]`. `t=0s`: `Deployment` `dep-risk-scorer` (`replicas: 4`, `2` TPU/pod = `8` TPUs, `maxUnavailable: 1, maxSurge: 0`, `th-0000000000000001`). `t=8s`: rolling `Upgrade` (`th-0000000000000002`). `t=16s`: batch `Job` `job-eod-reconcile` (`1×4` TPU, `6s`) in `app-finance-batch`. `t=18s`: `ScaleDown` (`4 -> 2`). `t=26s`: `ScaleDown` (`2 -> 0`). `--duration 34s`.
- **Expected Behavior**: `dep-risk-scorer` fills `8/8` TPUs at `t=0s` and performs a rolling `Upgrade` at `t=8s` (`4` v1 pods -> `4` v2 pods). `job-eod-reconcile` queues at `t=16s` and admits upon `ScaleDown 4 -> 2` at `t=18s` (`wait ~1.5s–3.5s`, runs `6s`). `ScaleDown 2 -> 0` retires remaining serving pods at `t=26s`. Under `--scrape-full-anonymization`, `namespaceSelector.matchLabels.team` and `matchExpressions[].values` for `kubernetes.io/metadata.name` must match the anonymized `Namespace` labels and names identically, and `templateHash` values must be re-keyed by HMAC salt without collapsing.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `100% (8/8 TPUs, 0s..24s) -> 0% after t=26s` |
| `5.2` Queue Wait Time | `v1 < 2s; batch Job ~1.5s–3.5s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `9+ completed (active=0, excluded=0)` |

**Checkpoints:**
- `Rollout & Lifecycle`: both Chamber A and Chamber B roll `dep-risk-scorer` across `4` v1 -> `4` v2 pods (`maxUnavailable: 1, maxSurge: 0`), unblock `job-eod-reconcile` on `ScaleDown 4 -> 2` (`t=18s`), and scale to `0` (`t=26s`).
- `Section 5.1`: `cq-finance-prod` (or its `h-<32hex>` alias) holds `100%` (`8/8` TPUs) during `0s..18s` (and `18s..24s` alongside `job-eod-reconcile`) and `0%` after `t=26s`.
- `Section 5.2`: `job-eod-reconcile` waits **`~1.5s–3.5s`** (`t=16s -> ~t=18s`); initial `dep-risk-scorer` v1 replicas admit immediately (`< 2s`).
- `Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).
- `Section 5.4`: `active-at-end: 0`, `Excluded: 0`, `Unadmitted: 0`, matching `Completed Workloads` (`9+`: `4` v1 + `4` v2 + `1` batch `Job`) and TPU saturation across Chamber A and Chamber B.

**Must Not Happen:**
- ❌ `job-eod-reconcile` or `dep-risk-scorer` staying `Pending` (`Inadmissible` due to `NamespaceSelector`) because `ClusterQueue.spec.namespaceSelector` diverged from anonymized `Namespace` names/labels.
- ❌ Rolling `Upgrade` in Chamber B creating `0` new `ReplicaSet` pods due to collapsed salted `templateHash` or mismatched `selector.matchLabels` / `spec.template.metadata.labels`.
- ❌ Batch `Job` admitting before `t=18s` `ScaleDown` because `Deployment` replicas failed admission.
- ❌ Plaintext leakage of `rf-finance-tpu`, `cq-finance-prod`, `app-finance-serving`, `app-finance-batch`, `lq-finance-serving`, `lq-finance-batch`, `finance-core`, `dep-risk-scorer`, `job-eod-reconcile`, `kwok-node-`, `carol`, `dave`, or `eod-ledger-close`.

### Anonymization Round-Trip Verification

Follow the 4-step workflow in [`../AGENTS.md`](../AGENTS.md#3-anonymization-round-trip-protocol-st96st101). Always pass matching `--duration 34s` in both Chamber A and Chamber B because `Deployment` workloads are long-running/event-driven. Verify zero plaintext leaks, consistent `ClusterQueue.spec.namespaceSelector` hashes, salted `templateHash`, and dictionary entries before replaying in Chamber B (`--port 16598`):

```bash
# 1. Chamber A: scrape with --scrape-full-anonymization + dictionary:
rm -rf /tmp/st98-anon /tmp/st98-dict.txt
./bin/kueue-optimizer testrunner testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector \
  --duration 34s \
  --namespace kueue-optimizer-chamber-st98 --port 16498 \
  --scrape-output-dir /tmp/st98-anon --scrape-full-anonymization \
  --scrape-dictionary-file /tmp/st98-dict.txt | tee /tmp/st98-orig.log

# 2. Verify zero plaintext leaks, consistent namespaceSelector hashes, salted templateHash & dictionary:
( set -euo pipefail
  for tok in rf-finance-tpu cq-finance-prod app-finance-serving app-finance-batch \
    lq-finance-serving lq-finance-batch finance-core dep-risk-scorer \
    job-eod-reconcile kwok-node- carol dave eod-ledger-close; do
    if grep -Fq "$tok" /tmp/st98-anon/infra.json /tmp/st98-anon/workflows.json /tmp/st98-anon/execution-time.json; then
      echo "ERROR: plaintext leak found: $tok" >&2; exit 1
    fi
  done
  jq -se '
    (reduce (.[] | select(.eventType=="New" and .payload.kind=="Namespace") | .payload.metadata) as $m ({}; .[$m.name] = ($m.labels // {}))) as $ns |
    [.[] | select(.eventType=="New" and .payload.kind=="ClusterQueue") | .payload] as $cqs |
    (($cqs | length) == 1) and
    ($cqs[0].spec.namespaceSelector |
      (.matchLabels.team) as $team |
      (.matchExpressions[0].values | length > 0 and
        all(.[]; ($ns[.] != null) and ($ns[.].team == $team) and ($ns[.]["kubernetes.io/metadata.name"] == .))))
  ' /tmp/st98-anon/infra.json > /dev/null
  for orig in cq-finance-prod app-finance-serving app-finance-batch \
    finance-core dep-risk-scorer job-eod-reconcile kwok-node-0; do
    awk -v want="$orig" '$2 == want { found=1 } END { exit !found }' /tmp/st98-dict.txt
  done
  echo "OK: 0 leaks; namespaceSelector & $(wc -l < /tmp/st98-dict.txt) dictionary entries verified."
)

# 3. Chamber B: dry-run and replay in an isolated chamber:
./bin/kueue-optimizer testrunner /tmp/st98-anon --duration 34s --dry-run
./bin/kueue-optimizer testrunner /tmp/st98-anon --duration 34s --namespace kueue-optimizer-chamber-st98-anon --port 16598 | tee /tmp/st98-anon.log
```
