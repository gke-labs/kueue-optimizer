# `st100-label-key-hashing-tas-topology-and-annotations` — Label Key Hashing: Custom TAS `Topology`, `t0` `PodGroup` & Subdomain Allowlist

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 21. Enhanced Label Allowlist & Key Anonymization (--hash-all-labels / --hash-label-keys)
- **Focus**: End-to-end `--hash-label-keys` consistency across custom TAS `Topology.spec.levels`, `t0` `PodGroup` `TopologyAssignment`, `JobSet` TAS annotations (`podset-required-topology`, `podset-preferred-topology`), preserved `kubernetes.io/hostname` lowest-level key, and explicit subdomain wildcard `--allow-plain-labels '*.public.example.com/*'` vs. apex `public.example.com/*`
- **Run** (chamber `kueue-optimizer-chamber-st100`, API port `16500`, Prom `19147`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations --no-skip-initial-offset --namespace kueue-optimizer-chamber-st100 --port 16500
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st97-full-anonymization-dual-flavor-tas-t0`](../st97-full-anonymization-dual-flavor-tas-t0/AGENTS.md) *(Custom TAS `Topology` Key Hashing (`st100`, `--hash-label-keys`) vs. Plain-Key 7-Level TAS (`st97`, `--full-anonymization`))* | Replaces default plain-key 7-level TAS (`st97`) with custom `corp.internal/*` TAS levels hashed to `k-<32-hex>` across `Node`, `Topology`, `TopologyAssignment`, and `JobSet` annotations (`st100`) while keeping lowest-level `kubernetes.io/hostname` key plain. | Both `st100` Chamber A and anonymized Chamber B bootstrap `1` `t0` TAS `PodGroup` (`2` pods), hold `js-rack-03` for `~11s–13s`, and finish `6/6` workloads with `0` evictions. |
| [`st99-label-allowlist-hnc-and-selector-key-hashing`](../st99-label-allowlist-hnc-and-selector-key-hashing/AGENTS.md) *(Explicit Subdomain Allowlist (`*.public.example.com/*`, `st100`) vs. Exact-Domain Allowlist (`hnc.x-k8s.io/*`, `st99`))* | `st100` tests subdomain-only allowlisting (`*.public.example.com/*`) + TAS `Topology`/annotation key rewriting, complementing `st99`'s exact-domain allowlisting + selector/taint/spread key rewriting. | Apex `public.example.com/internal-fleet` is hashed in `st100` while subdomain `tier1.public.example.com/hw-class` stays plain, mirroring `st99`'s exact-domain isolation. |

## Mechanics & Expected Metrics

- **Setup**: `8` KWOK TPU nodes (`kwok-node-0..7`, `4` TPU / `16` CPU / `64Gi`) organized into custom 3-level `Topology` `topo-corp-fabric` (`corp.internal/fabric-block`, `corp.internal/rack-slice`, `kubernetes.io/hostname`), plus allowlisted subdomain label `tier1.public.example.com/hw-class=tpu-v7x` and non-allowlisted apex label `public.example.com/internal-fleet=secret-fleet-9`. `rf-corp-tas` binds `topo-corp-fabric` and both `nodeLabels` to `cq-corp-tas` (`32` TPU, `StrictFIFO`). At `t0`: pre-admitted TAS `PodGroup` `pg-t0-fabric-0` occupies `rack-0` (`kwok-node-0..1`, `14s`). Arrivals: `js-rack-00..02` (`t=1.0s..1.4s`, `2×4` TPU, `12s`, `podset-required-topology: corp.internal/rack-slice`), `js-rack-03` (`t=2.0s`, `2×4` TPU, `12s`, `podset-required-topology: corp.internal/rack-slice`), and `js-block-pref` (`t=15.0s`, `2×4` TPU, `10s`, `podset-preferred-topology: corp.internal/fabric-block`).
- **Expected Behavior**: `pg-t0-fabric-0` holds `rack-0` until `t=14s`; `js-rack-00..02` fill `rack-1..3` immediately (`< 2s`), forcing `js-rack-03` to wait `~11s–13s` until a rack frees; `js-block-pref` admits immediately at `t=15s`. Under `--scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels '*.public.example.com/*'`, `tier1.public.example.com/hw-class=tpu-v7x` stays plain while apex `public.example.com/internal-fleet` and both custom TAS level keys (`corp.internal/fabric-block`, `corp.internal/rack-slice`) are hashed identically to `k-<32-hex>` across `Node`, `Topology`, `TopologyAssignment`, and `JobSet` annotations (keeping `kubernetes.io/hostname` as the plain lowest-level key with hashed hostname values).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cq-corp-tas 100% (1.4s..13s) -> 50% (15s..25s)` |
| `5.2` Queue Wait Time | `js-rack-03 ~11s–13s; others < 2s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~58%–70% (6 completed, 0 excluded)` |

**Checkpoints:**
- `t0 Bootstrapping Outline`: `Initial Kueue Workloads: 1 PodGroup(s) (2 pod(s))` in both Chamber A and Chamber B.
- `Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=6` (`1` `t0` `PodGroup` + `5` TAS `JobSet`s); `KWOK Pods Status: succeeded=12, failed=0`.
- `Section 5.1`: `cq-corp-tas` saturates `32/32` TPUs (`100%`) during `1.4s..13s`, drops to `16/32` during `15s..25s`, and returns to `0` at completion.
- `Section 5.2`: `js-rack-00..02` & `js-block-pref` admit in `< 2.0s`; `js-rack-03` waits `~11s–13s`.
- `Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).
- `Section 5.4`: `Qualifying Workloads: 6 (completed: 6, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~58%–70%` across both chambers.

**Must Not Happen:**
- ❌ Apex domain label `public.example.com/internal-fleet` accidentally matched by `--allow-plain-labels '*.public.example.com/*'`.
- ❌ Any plaintext leak of `corp.internal/fabric-block`, `corp.internal/rack-slice`, `blk-0`, `rack-0`, or `secret-fleet-9`.
- ❌ `Topology.spec.levels[-1]` hashing `kubernetes.io/hostname` (breaking Kueue `Topology` CRD CEL validation) or diverging from `JobSet` TAS annotation `k-<32-hex>` keys in Chamber B.

### Round-Trip `--scrape-hash-label-keys` TAS `Topology` & Explicit Subdomain Allowlist Verification Protocol

Follow the 4-step workflow in [`../AGENTS.md`](../AGENTS.md#3-anonymization-round-trip-protocol-st96st101). Run Chamber A with `--no-skip-initial-offset --scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels "*.public.example.com/*" --scrape-dictionary-file`, verify that `tier1.public.example.com/hw-class` stays plain while apex `public.example.com/internal-fleet`, `corp.internal/fabric-block`, and `corp.internal/rack-slice` are hashed consistently across `Node`, `Topology`, `t0` `PodGroup` `TopologyAssignment`, and `JobSet` TAS annotations (while `kubernetes.io/hostname` stays plain as the lowest `Topology` level key), then replay in a separate fresh Chamber B (`--port 16600`):

```bash
# 1. Run Original Chamber A and scrape with subdomain allowlist + label-key hashing:
rm -rf /tmp/st100-anon /tmp/st100-dict.txt
./bin/kueue-optimizer testrunner testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations \
  --no-skip-initial-offset \
  --namespace kueue-optimizer-chamber-st100 --port 16500 \
  --scrape-output-dir /tmp/st100-anon --scrape-full-anonymization \
  --scrape-hash-label-keys \
  --scrape-allow-plain-labels "*.public.example.com/*" \
  --scrape-dictionary-file /tmp/st100-dict.txt | tee /tmp/st100-orig.log

# 2. Verify zero leaks, subdomain vs apex allowlist, Topology & TAS annotation key consistency:
( set -euo pipefail
  mode=$(stat -c '%a' /tmp/st100-dict.txt 2>/dev/null || stat -f '%Lp' /tmp/st100-dict.txt)
  [ "$mode" = "600" ] || { echo "ERROR: expected mode 600, got $mode" >&2; exit 1; }
  for tok in corp.internal/fabric-block corp.internal/rack-slice \
    public.example.com/internal-fleet secret-fleet-9 blk-0 blk-1 \
    rack-0 rack-1 rack-2 rack-3 topo-corp-fabric rf-corp-tas cq-corp-tas ns-corp-tas; do
    if grep -Fq "$tok" /tmp/st100-anon/infra.json /tmp/st100-anon/workflows.json /tmp/st100-anon/execution-time.json; then
      echo "ERROR: plaintext leak found: $tok" >&2; exit 1
    fi
  done
  grep -Fq '"tier1.public.example.com/hw-class":"tpu-v7x"' /tmp/st100-anon/infra.json
  k_fabric=$(awk '$2 == "corp.internal/fabric-block" { print $1; exit }' /tmp/st100-dict.txt)
  k_rack=$(awk '$2 == "corp.internal/rack-slice" { print $1; exit }' /tmp/st100-dict.txt)
  case "$k_fabric:$k_rack" in k-*:k-*) ;; *) echo "ERROR: missing k- mappings ($k_fabric, $k_rack)" >&2; exit 1 ;; esac
  jq -se --arg kf "$k_fabric" --arg kr "$k_rack" '
    [.[] | select(.eventType=="New" and .payload.kind=="Topology") | .payload] as $topos |
    ($topos | length) == 1 and
    ([$topos[0].spec.levels[].nodeLabel] == [$kf, $kr, "kubernetes.io/hostname"])
  ' /tmp/st100-anon/infra.json > /dev/null
  grep -Fq "\"kueue.x-k8s.io/podset-required-topology\":\"$k_rack\"" /tmp/st100-anon/workflows.json
  grep -Fq "\"kueue.x-k8s.io/podset-preferred-topology\":\"$k_fabric\"" /tmp/st100-anon/workflows.json
  echo "OK: 0 leaks; TAS Topology ($k_fabric, $k_rack, kubernetes.io/hostname) & subdomain allowlist verified."
)

# 3. Chamber B: dry-run and replay in an isolated chamber:
./bin/kueue-optimizer testrunner /tmp/st100-anon --no-skip-initial-offset --dry-run
./bin/kueue-optimizer testrunner /tmp/st100-anon --no-skip-initial-offset --namespace kueue-optimizer-chamber-st100-anon --port 16600 | tee /tmp/st100-anon.log
```
