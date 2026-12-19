# `st99-label-allowlist-hnc-and-selector-key-hashing` — Label Allowlist & Key Hashing: HNC Exact Domain vs. Subdomains, Taints, Selectors & Spread

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 21. Enhanced Label Allowlist & Key Anonymization (--hash-all-labels / --hash-label-keys)
- **Focus**: End-to-end `--hash-all-labels` + `--allow-plain-labels` (exact domain `hnc.x-k8s.io/*` vs. subdomain `<ns>.tree.hnc.x-k8s.io/depth`) + `--hash-label-keys` consistency across `Node`, `Namespace`, `ClusterQueue.spec.namespaceSelector`, `ResourceFlavor` (`nodeLabels`/`nodeTaints`/`tolerations`), `nodeSelector`, `podAntiAffinity` (`topologyKey`/`matchLabelKeys`/`mismatchLabelKeys`), and `topologySpreadConstraints`
- **Run** (chamber `kueue-optimizer-chamber-st99`, API port `16499`, Prom `19146`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing --namespace kueue-optimizer-chamber-st99 --port 16499
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st98-full-anonymization-deployment-ns-selector`](../st98-full-anonymization-deployment-ns-selector/AGENTS.md) *(Allowlist + Label-Key Hashing `namespaceSelector` (`st99`) vs. Denylist `--full-anonymization` `namespaceSelector` (`st98`))* | Switches from denylist `--full-anonymization` (`st98`, keeping keys plaintext) to allowlist + `--hash-label-keys` with exact-domain `--allow-plain-labels 'hnc.x-k8s.io/*'` (`st99`), hashing subdomain HNC keys, `kubernetes.io`/`k8s.io` labels, taints, tolerations, `topologyKey`, and `matchLabelKeys`. | Both `st99` Chamber A and anonymized Chamber B match all `Namespace` selectors, `ResourceFlavor` taints/tolerations, and `podAntiAffinity`/`topologySpreadConstraints` identically (`6` finished, `0` failed, `0` evictions). |
| [`st100-label-key-hashing-tas-topology-and-annotations`](../st100-label-key-hashing-tas-topology-and-annotations/AGENTS.md) *(Exact-Domain Allowlist (`hnc.x-k8s.io/*`, `st99`) vs. Explicit Subdomain Allowlist (`*.public.example.com/*`, `st100`))* | `st99` allowlists only the apex domain `hnc.x-k8s.io/*` (hashing subdomains), whereas `st100` allowlists only subdomains `*.public.example.com/*` (hashing the apex domain) and exercises TAS `Topology` level key hashing. | Neither allowlist pattern bleeds across the apex/subdomain boundary, and both round-trip cleanly into Chamber B with matching `Sec 5.1`–`5.4` metrics. |

## Mechanics & Expected Metrics

- **Setup**: `8` KWOK TPU nodes (`kwok-node-0..7`, `4` TPU / `16` CPU / `64Gi`) carrying `topology.kubernetes.io/zone=secret-zone-west`, `custom.k8s.io/cluster-tier=tier-gold`, `corp.internal/pool-class=tpu-alpha`, `corp.internal/spread-ring=ring-0|1`, and two custom `NoSchedule` taints (`corp.internal/dedicated-pool=alpha-reserved`, `corp.internal/rf-injected-taint=injected-val`). `rf-hnc-tpu` sets `nodeLabels`, `nodeTaints`, and `tolerations`. Two HNC-style namespaces (`org-alpha-hnc`, `org-beta-hnc`) carry exact-domain `hnc.x-k8s.io/included-namespace=true` and subdomain `<ns>.tree.hnc.x-k8s.io/depth=1`, selected by `cq-hnc-alpha` and `cq-hnc-beta` (`16` TPU each, `StrictFIFO`). `4` `Job`s in `org-alpha-hnc` (`2×4` TPU each, `2` waves) and `2` `Job`s in `org-beta-hnc` (`2×4` TPU each) use `nodeSelector`, `tolerations`, `podAntiAffinity` (`topologyKey`, `matchLabelKeys`, `mismatchLabelKeys`), and `topologySpreadConstraints` (`topologyKey`, `matchLabelKeys`).
- **Expected Behavior**: Wave 1 (`alpha-job-00..01` + `beta-job-00..01`) fills `32/32` TPUs (`0s..14s`); `alpha-job-02..03` queue on `cq-hnc-alpha` and admit at `t=14s` (`wait ~13s`). Scraping with `--scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels 'hnc.x-k8s.io/*'` keeps `hnc.x-k8s.io/included-namespace=true` plain while hashing `<ns>.tree.hnc.x-k8s.io/depth`, `topology.kubernetes.io/zone`, `custom.k8s.io/cluster-tier`, and all `corp.internal/*` keys (`k-<32-hex>`) and values (`h-<32-hex>`) consistently across every object, replaying identically in Chamber B.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cq-hnc-alpha ~85%–100% (2 waves); cq-hnc-beta ~45%–55%` |
| `5.2` Queue Wait Time | `Wave 1 < 2s; alpha Wave 2 ~12s–14s (6 admissions)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~65%–75% (6 completed, 0 excluded)` |

**Checkpoints:**
- `Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=6`; `KWOK Pods Status: succeeded=12, failed=0` in both Chamber A and Chamber B.
- `Section 5.1`: `cq-hnc-alpha` runs `100%` (`16/16` TPUs) across both waves (`0s..26s`); `cq-hnc-beta` runs `100%` (`16/16` TPUs) during `0.5s..14.5s`.
- `Section 5.2`: Wave 1 (`4` jobs) admits immediately (`< 2.0s`); `alpha-job-02..03` wait `~12s–14s` for Wave 1 completion.
- `Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).
- `Section 5.4`: `Qualifying Workloads: 6 (completed: 6, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~65%–75%`, matching across Chamber A and Chamber B.

**Must Not Happen:**
- ❌ Subdomain HNC key `org-alpha.tree.hnc.x-k8s.io/depth` or `org-beta.tree.hnc.x-k8s.io/depth` left plaintext by `--allow-plain-labels 'hnc.x-k8s.io/*'`.
- ❌ Any `kubernetes.io/*` (`topology.kubernetes.io/zone`), `k8s.io/*` (`custom.k8s.io/cluster-tier`), or `corp.internal/*` key/value leaking in plaintext under allowlist + key hashing.
- ❌ Chamber B jobs stuck `Pending`/`Inadmissible` due to mismatched `k-<32-hex>` keys on `namespaceSelector`, `ResourceFlavor` (`nodeLabels`/`nodeTaints`/`tolerations`), `nodeSelector`, `podAntiAffinity`, or `topologySpreadConstraints`.

### Round-Trip `--scrape-hash-label-keys` & Exact-Domain `--scrape-allow-plain-labels` Verification Protocol

Follow the 4-step workflow in [`../AGENTS.md`](../AGENTS.md#3-anonymization-round-trip-protocol-st96st101). Run Chamber A with `--scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels "hnc.x-k8s.io/*" --scrape-dictionary-file`, verify that `hnc.x-k8s.io/included-namespace` stays plain while `<ns>.tree.hnc.x-k8s.io/depth`, `topology.kubernetes.io/zone`, `custom.k8s.io/cluster-tier`, and all `corp.internal/*` label keys and values are anonymized consistently to `k-<32-hex>` / `h-<32-hex>`, then replay in a separate fresh Chamber B (`--port 16599`):

```bash
# 1. Run Original Chamber A and scrape with allowlist + label-key hashing:
rm -rf /tmp/st99-anon /tmp/st99-dict.txt
./bin/kueue-optimizer testrunner testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing \
  --namespace kueue-optimizer-chamber-st99 --port 16499 \
  --scrape-output-dir /tmp/st99-anon --scrape-full-anonymization \
  --scrape-hash-label-keys \
  --scrape-allow-plain-labels "hnc.x-k8s.io/*" \
  --scrape-dictionary-file /tmp/st99-dict.txt | tee /tmp/st99-orig.log

# 2. Verify zero leaks, exact-domain HNC allowlist, consistent k-<32hex> keys & mode 0600 dictionary:
( set -euo pipefail
  mode=$(stat -c '%a' /tmp/st99-dict.txt 2>/dev/null || stat -f '%Lp' /tmp/st99-dict.txt)
  [ "$mode" = "600" ] || { echo "ERROR: expected mode 600, got $mode" >&2; exit 1; }
  for tok in org-alpha.tree.hnc.x-k8s.io/depth org-beta.tree.hnc.x-k8s.io/depth \
    topology.kubernetes.io/zone secret-zone-west custom.k8s.io/cluster-tier tier-gold \
    corp.internal/pool-class tpu-alpha corp.internal/spread-ring ring-0 \
    corp.internal/dedicated-pool alpha-reserved corp.internal/rf-injected-taint injected-val \
    corp.internal/workload-group hnc-batch corp.internal/spread-rev rev-1 \
    corp.internal/cohort-tag alpha-tag beta-tag; do
    if grep -Fq "$tok" /tmp/st99-anon/infra.json /tmp/st99-anon/workflows.json /tmp/st99-anon/execution-time.json; then
      echo "ERROR: plaintext key/value leak found: $tok" >&2; exit 1
    fi
  done
  grep -Fq '"hnc.x-k8s.io/included-namespace":"true"' /tmp/st99-anon/infra.json
  for key in org-alpha.tree.hnc.x-k8s.io/depth topology.kubernetes.io/zone \
    custom.k8s.io/cluster-tier corp.internal/spread-ring corp.internal/spread-rev \
    corp.internal/dedicated-pool corp.internal/workload-group; do
    awk -v want="$key" '$2 == want && $1 ~ /^k-/ { found=1 } END { exit !found }' /tmp/st99-dict.txt
  done
  echo "OK: 0 leaks; HNC exact-domain preserved; $(awk '$1 ~ /^k-/ { n++ } END { print n+0 }' /tmp/st99-dict.txt) hashed keys verified."
)

# 3. Chamber B: dry-run and replay in an isolated chamber:
./bin/kueue-optimizer testrunner /tmp/st99-anon --dry-run
./bin/kueue-optimizer testrunner /tmp/st99-anon --namespace kueue-optimizer-chamber-st99-anon --port 16599 | tee /tmp/st99-anon.log
```
