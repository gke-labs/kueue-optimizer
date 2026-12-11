# Agent Execution & Cross-Examination Guide — `st99-label-allowlist-hnc-and-selector-key-hashing`

> **AUTO-GENERATED FILE — DO NOT HAND-EDIT.**
> This file is generated via `make self-tests` from [`../generate_self_test_suite.py`](../generate_self_test_suite.py).
> If you change any scenario definition, pairing rule, or expected metric band, update `generate_self_test_suite.py` and run:
> ```bash
> make self-tests
> make self-tests-check
> ```

## 1. Scenario Identity & Dedicated Chamber Isolation

- **Scenario ID / Directory**: `st99-label-allowlist-hnc-and-selector-key-hashing`
- **Category**: 21. Enhanced Label Allowlist & Key Anonymization (--hash-all-labels / --hash-label-keys)
- **Title**: Label Allowlist & Key Hashing: HNC Exact Domain vs. Subdomains, Taints, Selectors & Spread
- **Primary Verification Target**: End-to-end `--hash-all-labels` + `--allow-plain-labels` (exact domain `hnc.x-k8s.io/*` vs. subdomain `<ns>.tree.hnc.x-k8s.io/depth`) + `--hash-label-keys` consistency across `Node`, `Namespace`, `ClusterQueue.spec.namespaceSelector`, `ResourceFlavor` (`nodeLabels`/`nodeTaints`/`tolerations`), `nodeSelector`, `podAntiAffinity` (`topologyKey`/`matchLabelKeys`/`mismatchLabelKeys`), and `topologySpreadConstraints`
- **Dedicated `kueue-optimizer` Chamber Namespace**: `kueue-optimizer-chamber-st99` (`--namespace kueue-optimizer-chamber-st99`)
- **Dedicated Local Port Allocation**: KWOK API `--port 16499` | Prometheus `19146` (collision-free across all 101 scenarios `st01`–`st101`)
- **Mandatory Paired Counterpart(s)**: [`st98-full-anonymization-deployment-ns-selector`](../st98-full-anonymization-deployment-ns-selector/AGENTS.md), [`st100-label-key-hashing-tas-topology-and-annotations`](../st100-label-key-hashing-tas-topology-and-annotations/AGENTS.md)
- **Suite Master Protocol**: See [`../AGENTS.md`](../AGENTS.md) and [`../README.md`](../README.md); auto-generated static stats in [`README.md`](README.md).

---

## 2. How to Fire This Test (Strict Separate-Chamber Isolation)

**CRITICAL METRIC-ISOLATION RULE**: Never run paired scenarios in the same `kueue-optimizer` chamber with `--skip-chamber-deploy`. Kueue Prometheus counters (`kueue_admitted_workloads_total`, `kueue_evicted_workloads_total`), cumulative histogram buckets (`kueue_admission_wait_time_seconds_bucket`, `kueue_pods_ready_to_evicted_time_seconds_bucket`), and chamber Prometheus TSDB series persist inside a running chamber and will contaminate subsequent runs. **Always fire each scenario in its own dedicated `kueue-optimizer` chamber namespace (`--namespace kueue-optimizer-chamber-stXX --port 164XX`)** so every run starts with a brand-new `etcd`, `kueue-controller-manager`, and `prometheus` instance at exact zero baseline.

### Option A: Parallel Side-by-Side Execution in Separate `kueue-optimizer` Chambers

Because every scenario in `testscenarios/self-tests/` has its own unique `kueue-optimizer` chamber namespace (`kueue-optimizer-chamber-st01` .. `kueue-optimizer-chamber-st101`) and non-overlapping port pair (`16401/19048` .. `16501/19148`), you can fire this scenario and its paired counterpart(s) **concurrently in separate chambers** with zero cross-contamination:

```bash
# Launch ST99 in dedicated kueue-optimizer chamber 'kueue-optimizer-chamber-st99' (API port 16499, Prom port 19146):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing --namespace kueue-optimizer-chamber-st99 --port 16499 > /tmp/st99.log 2>&1 &
PID_ST99=$!

# Simultaneously launch paired ST98 in its own separate kueue-optimizer chamber 'kueue-optimizer-chamber-st98' (API port 16498, Prom port 19145):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector --duration 34s --namespace kueue-optimizer-chamber-st98 --port 16498 > /tmp/st98.log 2>&1 &
PID_ST98=$!

# Simultaneously launch paired ST100 in its own separate kueue-optimizer chamber 'kueue-optimizer-chamber-st100' (API port 16500, Prom port 19147):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations --no-skip-initial-offset --namespace kueue-optimizer-chamber-st100 --port 16500 > /tmp/st100.log 2>&1 &
PID_ST100=$!

# Wait for all isolated kueue-optimizer chambers to finish and tear down cleanly:
wait "$PID_ST99" "$PID_ST98" "$PID_ST100"
```

### Option B: Sequential Execution in Separate Fresh `kueue-optimizer` Chambers

Run from the repository root:

```bash
# 1. Run ST99 in its own isolated kueue-optimizer chamber 'kueue-optimizer-chamber-st99' (auto-deployed & auto-cleaned):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing --namespace kueue-optimizer-chamber-st99 --port 16499 | tee /tmp/st99.log

# 2. Run paired ST98 in its own separate fresh kueue-optimizer chamber 'kueue-optimizer-chamber-st98':
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector --duration 34s --namespace kueue-optimizer-chamber-st98 --port 16498 | tee /tmp/st98.log

# 3. Run paired ST100 in its own separate fresh kueue-optimizer chamber 'kueue-optimizer-chamber-st100':
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations --no-skip-initial-offset --namespace kueue-optimizer-chamber-st100 --port 16500 | tee /tmp/st100.log

# Fast offline manifest & timeline sanity check (<1s, no cluster required):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing --dry-run
```

---

## 3. Mandatory Side-by-Side Paired Cross-Examination Protocol

Never evaluate this scenario in isolation when validating scheduler behavior or `kueue_metrics_report.py` changes. Always execute it in its dedicated `kueue-optimizer` chamber (`kueue-optimizer-chamber-st99`) alongside its paired counterpart(s) in their dedicated chamber(s) below and verify every cross-scenario delta:

### Pair: `st99-label-allowlist-hnc-and-selector-key-hashing` (`kueue-optimizer-chamber-st99`) ↔ [`st98-full-anonymization-deployment-ns-selector`](../st98-full-anonymization-deployment-ns-selector/AGENTS.md) (`kueue-optimizer-chamber-st98`) — Allowlist + Label-Key Hashing `namespaceSelector` (`st99`) vs. Denylist `--full-anonymization` `namespaceSelector` (`st98`)

- **Controlled Variable Changed**: Switches from denylist `--full-anonymization` (`st98`, keeping keys plaintext) to allowlist + `--hash-label-keys` with exact-domain `--allow-plain-labels 'hnc.x-k8s.io/*'` (`st99`), hashing subdomain HNC keys, `kubernetes.io`/`k8s.io` labels, taints, tolerations, `topologyKey`, and `matchLabelKeys`.
- **Isolated Peer Command**: `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st98-full-anonymization-deployment-ns-selector --duration 34s --namespace kueue-optimizer-chamber-st98 --port 16498`
- **Cross-Examination Assertion**: Both `st99` Chamber A and anonymized Chamber B match all `Namespace` selectors, `ResourceFlavor` taints/tolerations, and `podAntiAffinity`/`topologySpreadConstraints` identically (`6` finished, `0` failed, `0` evictions).
- **Expected Target Shift**:
  - `Sec 5.1 Quota Util`: `cq-hnc-alpha ~85%–100% (2 waves); cq-hnc-beta ~45%–55%` (`st99`) vs. `100% (8/8 TPUs, 0s..24s) -> 0% after t=26s` (`st98`)
  - `Sec 5.2 Wait Time`: `Wave 1 < 2s; alpha Wave 2 ~12s–14s (6 admissions)` (`st99`) vs. `v1 < 2s; batch Job ~1.5s–3.5s` (`st98`)
  - `Sec 5.3 Evictions`: `0 evictions` (`st99`) vs. `0 evictions` (`st98`)
  - `Sec 5.4 Effective Sat`: `~65%–75% (6 completed, 0 excluded)` (`st99`) vs. `9+ completed (active=0, excluded=0)` (`st98`)

### Pair: `st99-label-allowlist-hnc-and-selector-key-hashing` (`kueue-optimizer-chamber-st99`) ↔ [`st100-label-key-hashing-tas-topology-and-annotations`](../st100-label-key-hashing-tas-topology-and-annotations/AGENTS.md) (`kueue-optimizer-chamber-st100`) — Exact-Domain Allowlist (`hnc.x-k8s.io/*`, `st99`) vs. Explicit Subdomain Allowlist (`*.public.example.com/*`, `st100`)

- **Controlled Variable Changed**: `st99` allowlists only the apex domain `hnc.x-k8s.io/*` (hashing subdomains), whereas `st100` allowlists only subdomains `*.public.example.com/*` (hashing the apex domain) and exercises TAS `Topology` level key hashing.
- **Isolated Peer Command**: `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations --no-skip-initial-offset --namespace kueue-optimizer-chamber-st100 --port 16500`
- **Cross-Examination Assertion**: Neither allowlist pattern bleeds across the apex/subdomain boundary, and both round-trip cleanly into Chamber B with matching `Sec 5.1`–`5.4` metrics.
- **Expected Target Shift**:
  - `Sec 5.1 Quota Util`: `cq-hnc-alpha ~85%–100% (2 waves); cq-hnc-beta ~45%–55%` (`st99`) vs. `cq-corp-tas 100% (1.4s..13s) -> 50% (15s..25s)` (`st100`)
  - `Sec 5.2 Wait Time`: `Wave 1 < 2s; alpha Wave 2 ~12s–14s (6 admissions)` (`st99`) vs. `js-rack-03 ~11s–13s; others < 2s` (`st100`)
  - `Sec 5.3 Evictions`: `0 evictions` (`st99`) vs. `0 evictions` (`st100`)
  - `Sec 5.4 Effective Sat`: `~65%–75% (6 completed, 0 excluded)` (`st99`) vs. `~58%–70% (6 completed, 0 excluded)` (`st100`)

---

## 4. Scenario Mechanics & Expected Live Metrics

- **Setup**: `8` KWOK TPU nodes (`kwok-node-0..7`, `4` TPU / `16` CPU / `64Gi`) carrying `topology.kubernetes.io/zone=secret-zone-west`, `custom.k8s.io/cluster-tier=tier-gold`, `corp.internal/pool-class=tpu-alpha`, `corp.internal/spread-ring=ring-0|1`, and two custom `NoSchedule` taints (`corp.internal/dedicated-pool=alpha-reserved`, `corp.internal/rf-injected-taint=injected-val`). `rf-hnc-tpu` sets `nodeLabels`, `nodeTaints`, and `tolerations`. Two HNC-style namespaces (`org-alpha-hnc`, `org-beta-hnc`) carry exact-domain `hnc.x-k8s.io/included-namespace=true` and subdomain `<ns>.tree.hnc.x-k8s.io/depth=1`, selected by `cq-hnc-alpha` and `cq-hnc-beta` (`16` TPU each, `StrictFIFO`). `4` `Job`s in `org-alpha-hnc` (`2×4` TPU each, `2` waves) and `2` `Job`s in `org-beta-hnc` (`2×4` TPU each) use `nodeSelector`, `tolerations`, `podAntiAffinity` (`topologyKey`, `matchLabelKeys`, `mismatchLabelKeys`), and `topologySpreadConstraints` (`topologyKey`, `matchLabelKeys`).
- **Expected Runtime Behavior**: Wave 1 (`alpha-job-00..01` + `beta-job-00..01`) fills `32/32` TPUs (`0s..14s`); `alpha-job-02..03` queue on `cq-hnc-alpha` and admit at `t=14s` (`wait ~13s`). Scraping with `--scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels 'hnc.x-k8s.io/*'` keeps `hnc.x-k8s.io/included-namespace=true` plain while hashing `<ns>.tree.hnc.x-k8s.io/depth`, `topology.kubernetes.io/zone`, `custom.k8s.io/cluster-tier`, and all `corp.internal/*` keys (`k-<32-hex>`) and values (`h-<32-hex>`) consistently across every object, replaying identically in Chamber B.

### Target Metric Scorecard

| Report Section | Expected Healthy Band |
| :--- | :--- |
| **Section `5.1` Quota Utilization** | `cq-hnc-alpha ~85%–100% (2 waves); cq-hnc-beta ~45%–55%` |
| **Section `5.2` Queue Wait Time** | `Wave 1 < 2s; alpha Wave 2 ~12s–14s (6 admissions)` |
| **Section `5.3` Evictions & Reclaims** | `0 evictions` |
| **Section `5.4` Effective Saturation** | `~65%–75% (6 completed, 0 excluded)` |

### Detailed Metric Checkpoints

- `Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=6`; `KWOK Pods Status: succeeded=12, failed=0` in both Chamber A and Chamber B.
- `Section 5.1`: `cq-hnc-alpha` runs `100%` (`16/16` TPUs) across both waves (`0s..26s`); `cq-hnc-beta` runs `100%` (`16/16` TPUs) during `0.5s..14.5s`.
- `Section 5.2`: Wave 1 (`4` jobs) admits immediately (`< 2.0s`); `alpha-job-02..03` wait `~12s–14s` for Wave 1 completion.
- `Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).
- `Section 5.4`: `Qualifying Workloads: 6 (completed: 6, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~65%–75%`, matching across Chamber A and Chamber B.

### Hard Failure Invariants (What Definitely MUST NOT Happen)

- ❌ Subdomain HNC key `org-alpha.tree.hnc.x-k8s.io/depth` or `org-beta.tree.hnc.x-k8s.io/depth` left plaintext by `--allow-plain-labels 'hnc.x-k8s.io/*'`.
- ❌ Any `kubernetes.io/*` (`topology.kubernetes.io/zone`), `k8s.io/*` (`custom.k8s.io/cluster-tier`), or `corp.internal/*` key/value leaking in plaintext under allowlist + key hashing.
- ❌ Chamber B jobs stuck `Pending`/`Inadmissible` due to mismatched `k-<32-hex>` keys on `namespaceSelector`, `ResourceFlavor` (`nodeLabels`/`nodeTaints`/`tolerations`), `nodeSelector`, `podAntiAffinity`, or `topologySpreadConstraints`.

### Round-Trip `--scrape-hash-label-keys` & Exact-Domain `--scrape-allow-plain-labels` Verification Protocol

Run Chamber A with `--scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels "hnc.x-k8s.io/*" --scrape-dictionary-file`, verify that `hnc.x-k8s.io/included-namespace` stays plain while `<ns>.tree.hnc.x-k8s.io/depth`, `topology.kubernetes.io/zone`, `custom.k8s.io/cluster-tier`, and all `corp.internal/*` label keys and values are anonymized consistently to `k-<32-hex>` / `h-<32-hex>`, then replay in a separate fresh Chamber B (`--port 16599`):

```bash
# 1. Run Original Chamber A and scrape with allowlist + label-key hashing:
rm -rf /tmp/st99-anon /tmp/st99-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing \
  --namespace kueue-optimizer-chamber-st99 \
  --port 16499 \
  --scrape-output-dir /tmp/st99-anon \
  --scrape-full-anonymization \
  --scrape-hash-label-keys \
  --scrape-allow-plain-labels "hnc.x-k8s.io/*" \
  --scrape-dictionary-file /tmp/st99-dict.txt | tee /tmp/st99-orig.log

# 2. Verify zero leaks, exact-domain HNC allowlist, consistent k-<32hex> keys & mode 0600 dictionary:
python3 - <<'PY'
import json
from pathlib import Path

dict_path = Path("/tmp/st99-dict.txt")
assert oct(dict_path.stat().st_mode & 0o777) == "0o600"
infra_txt = Path("/tmp/st99-anon/infra.json").read_text(encoding="utf-8")
wf_txt = Path("/tmp/st99-anon/workflows.json").read_text(encoding="utf-8")
exec_txt = Path("/tmp/st99-anon/execution-time.json").read_text(encoding="utf-8")
all_txt = "\n".join((infra_txt, wf_txt, exec_txt))

leaked = [
    "org-alpha.tree.hnc.x-k8s.io/depth", "org-beta.tree.hnc.x-k8s.io/depth",
    "topology.kubernetes.io/zone", "secret-zone-west",
    "custom.k8s.io/cluster-tier", "tier-gold",
    "corp.internal/pool-class", "tpu-alpha",
    "corp.internal/spread-ring", "ring-0",
    "corp.internal/dedicated-pool", "alpha-reserved",
    "corp.internal/rf-injected-taint", "injected-val",
    "corp.internal/workload-group", "hnc-batch",
    "corp.internal/spread-rev", "rev-1",
    "corp.internal/cohort-tag", "alpha-tag", "beta-tag",
]
found = [t for t in leaked if t in all_txt]
assert not found, f"Plaintext key/value leak(s) found: {found}"
assert '"hnc.x-k8s.io/included-namespace":"true"' in infra_txt, "Allowlisted exact-domain HNC label must stay plain"

dict_map = dict(line.split(" ", 1) for line in dict_path.read_text(encoding="utf-8").splitlines() if " " in line)
inv = {v: k for k, v in dict_map.items()}
for key in (
    "org-alpha.tree.hnc.x-k8s.io/depth",
    "topology.kubernetes.io/zone",
    "custom.k8s.io/cluster-tier",
    "corp.internal/spread-ring",
    "corp.internal/spread-rev",
    "corp.internal/dedicated-pool",
    "corp.internal/workload-group",
):
    assert key in inv and inv[key].startswith("k-"), f"Missing k-<32hex> dictionary entry for {key}"
print(f"OK: 0 leaks; HNC exact-domain preserved; {sum(1 for k in dict_map if k.startswith('k-'))} hashed keys verified.")
PY

# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/st99-anon --dry-run
python3 deploy/scripts/testrunner.py /tmp/st99-anon \
  --namespace kueue-optimizer-chamber-st99-anon \
  --port 16599 | tee /tmp/st99-anon.log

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
