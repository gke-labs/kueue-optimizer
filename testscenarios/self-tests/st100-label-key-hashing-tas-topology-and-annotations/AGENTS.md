# Agent Execution & Cross-Examination Guide — `st100-label-key-hashing-tas-topology-and-annotations`

> **AUTO-GENERATED FILE — DO NOT HAND-EDIT.**
> This file is generated via `make self-tests` from [`../generate_self_test_suite.py`](../generate_self_test_suite.py).
> If you change any scenario definition, pairing rule, or expected metric band, update `generate_self_test_suite.py` and run:
> ```bash
> make self-tests
> make self-tests-check
> ```

## 1. Scenario Identity & Dedicated Chamber Isolation

- **Scenario ID / Directory**: `st100-label-key-hashing-tas-topology-and-annotations`
- **Category**: 21. Enhanced Label Allowlist & Key Anonymization (--hash-all-labels / --hash-label-keys)
- **Title**: Label Key Hashing: Custom TAS `Topology`, `t0` `PodGroup` & Subdomain Allowlist
- **Primary Verification Target**: End-to-end `--hash-label-keys` consistency across custom TAS `Topology.spec.levels`, `t0` `PodGroup` `TopologyAssignment`, `JobSet` TAS annotations (`podset-required-topology`, `podset-preferred-topology`), preserved `kubernetes.io/hostname` lowest-level key, and explicit subdomain wildcard `--allow-plain-labels '*.public.example.com/*'` vs. apex `public.example.com/*`
- **Dedicated `kueue-optimizer` Chamber Namespace**: `kueue-optimizer-chamber-st100` (`--namespace kueue-optimizer-chamber-st100`)
- **Dedicated Local Port Allocation**: KWOK API `--port 16500` | Prometheus `19147` (collision-free across all 101 scenarios `st01`–`st101`)
- **Mandatory Paired Counterpart(s)**: [`st97-full-anonymization-dual-flavor-tas-t0`](../st97-full-anonymization-dual-flavor-tas-t0/AGENTS.md), [`st99-label-allowlist-hnc-and-selector-key-hashing`](../st99-label-allowlist-hnc-and-selector-key-hashing/AGENTS.md)
- **Suite Master Protocol**: See [`../AGENTS.md`](../AGENTS.md) and [`../README.md`](../README.md); auto-generated static stats in [`README.md`](README.md).

---

## 2. How to Fire This Test (Strict Separate-Chamber Isolation)

**CRITICAL METRIC-ISOLATION RULE**: Never run paired scenarios in the same `kueue-optimizer` chamber with `--skip-chamber-deploy`. Kueue Prometheus counters (`kueue_admitted_workloads_total`, `kueue_evicted_workloads_total`), cumulative histogram buckets (`kueue_admission_wait_time_seconds_bucket`, `kueue_pods_ready_to_evicted_time_seconds_bucket`), and chamber Prometheus TSDB series persist inside a running chamber and will contaminate subsequent runs. **Always fire each scenario in its own dedicated `kueue-optimizer` chamber namespace (`--namespace kueue-optimizer-chamber-stXX --port 164XX`)** so every run starts with a brand-new `etcd`, `kueue-controller-manager`, and `prometheus` instance at exact zero baseline.

### Option A: Parallel Side-by-Side Execution in Separate `kueue-optimizer` Chambers

Because every scenario in `testscenarios/self-tests/` has its own unique `kueue-optimizer` chamber namespace (`kueue-optimizer-chamber-st01` .. `kueue-optimizer-chamber-st101`) and non-overlapping port pair (`16401/19048` .. `16501/19148`), you can fire this scenario and its paired counterpart(s) **concurrently in separate chambers** with zero cross-contamination:

```bash
# Launch ST100 in dedicated kueue-optimizer chamber 'kueue-optimizer-chamber-st100' (API port 16500, Prom port 19147):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations --no-skip-initial-offset --namespace kueue-optimizer-chamber-st100 --port 16500 > /tmp/st100.log 2>&1 &
PID_ST100=$!

# Simultaneously launch paired ST97 in its own separate kueue-optimizer chamber 'kueue-optimizer-chamber-st97' (API port 16497, Prom port 19144):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 --no-skip-initial-offset --namespace kueue-optimizer-chamber-st97 --port 16497 > /tmp/st97.log 2>&1 &
PID_ST97=$!

# Simultaneously launch paired ST99 in its own separate kueue-optimizer chamber 'kueue-optimizer-chamber-st99' (API port 16499, Prom port 19146):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing --namespace kueue-optimizer-chamber-st99 --port 16499 > /tmp/st99.log 2>&1 &
PID_ST99=$!

# Wait for all isolated kueue-optimizer chambers to finish and tear down cleanly:
wait "$PID_ST100" "$PID_ST97" "$PID_ST99"
```

### Option B: Sequential Execution in Separate Fresh `kueue-optimizer` Chambers

Run from the repository root:

```bash
# 1. Run ST100 in its own isolated kueue-optimizer chamber 'kueue-optimizer-chamber-st100' (auto-deployed & auto-cleaned):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations --no-skip-initial-offset --namespace kueue-optimizer-chamber-st100 --port 16500 | tee /tmp/st100.log

# 2. Run paired ST97 in its own separate fresh kueue-optimizer chamber 'kueue-optimizer-chamber-st97':
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 --no-skip-initial-offset --namespace kueue-optimizer-chamber-st97 --port 16497 | tee /tmp/st97.log

# 3. Run paired ST99 in its own separate fresh kueue-optimizer chamber 'kueue-optimizer-chamber-st99':
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing --namespace kueue-optimizer-chamber-st99 --port 16499 | tee /tmp/st99.log

# Fast offline manifest & timeline sanity check (<1s, no cluster required):
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations --dry-run
```

---

## 3. Mandatory Side-by-Side Paired Cross-Examination Protocol

Never evaluate this scenario in isolation when validating scheduler behavior or `kueue_metrics_report.py` changes. Always execute it in its dedicated `kueue-optimizer` chamber (`kueue-optimizer-chamber-st100`) alongside its paired counterpart(s) in their dedicated chamber(s) below and verify every cross-scenario delta:

### Pair: `st100-label-key-hashing-tas-topology-and-annotations` (`kueue-optimizer-chamber-st100`) ↔ [`st97-full-anonymization-dual-flavor-tas-t0`](../st97-full-anonymization-dual-flavor-tas-t0/AGENTS.md) (`kueue-optimizer-chamber-st97`) — Custom TAS `Topology` Key Hashing (`st100`, `--hash-label-keys`) vs. Plain-Key 7-Level TAS (`st97`, `--full-anonymization`)

- **Controlled Variable Changed**: Replaces default plain-key 7-level TAS (`st97`) with custom `corp.internal/*` TAS levels hashed to `k-<32-hex>` across `Node`, `Topology`, `TopologyAssignment`, and `JobSet` annotations (`st100`) while keeping lowest-level `kubernetes.io/hostname` key plain.
- **Isolated Peer Command**: `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 --no-skip-initial-offset --namespace kueue-optimizer-chamber-st97 --port 16497`
- **Cross-Examination Assertion**: Both `st100` Chamber A and anonymized Chamber B bootstrap `1` `t0` TAS `PodGroup` (`2` pods), hold `js-rack-03` for `~11s–13s`, and finish `6/6` workloads with `0` evictions.
- **Expected Target Shift**:
  - `Sec 5.1 Quota Util`: `cq-corp-tas 100% (1.4s..13s) -> 50% (15s..25s)` (`st100`) vs. `cq-vision 16/16 (1s..14s) -> 8/16; cq-cpu 96/96 (2.4s..14s)` (`st97`)
  - `Sec 5.2 Wait Time`: `js-rack-03 ~11s–13s; others < 2s` (`st100`) vs. `vis-train-1 ~12s–13s; etl-batch-3 ~10s–11s; others < 2s` (`st97`)
  - `Sec 5.3 Evictions`: `0 evictions` (`st100`) vs. `0 evictions` (`st97`)
  - `Sec 5.4 Effective Sat`: `~58%–70% (6 completed, 0 excluded)` (`st100`) vs. `7 completed + 1 infra-pods (0 excluded)` (`st97`)

### Pair: `st100-label-key-hashing-tas-topology-and-annotations` (`kueue-optimizer-chamber-st100`) ↔ [`st99-label-allowlist-hnc-and-selector-key-hashing`](../st99-label-allowlist-hnc-and-selector-key-hashing/AGENTS.md) (`kueue-optimizer-chamber-st99`) — Explicit Subdomain Allowlist (`*.public.example.com/*`, `st100`) vs. Exact-Domain Allowlist (`hnc.x-k8s.io/*`, `st99`)

- **Controlled Variable Changed**: `st100` tests subdomain-only allowlisting (`*.public.example.com/*`) + TAS `Topology`/annotation key rewriting, complementing `st99`'s exact-domain allowlisting + selector/taint/spread key rewriting.
- **Isolated Peer Command**: `python3 deploy/scripts/testrunner.py testscenarios/self-tests/st99-label-allowlist-hnc-and-selector-key-hashing --namespace kueue-optimizer-chamber-st99 --port 16499`
- **Cross-Examination Assertion**: Apex `public.example.com/internal-fleet` is hashed in `st100` while subdomain `tier1.public.example.com/hw-class` stays plain, mirroring `st99`'s exact-domain isolation.
- **Expected Target Shift**:
  - `Sec 5.1 Quota Util`: `cq-corp-tas 100% (1.4s..13s) -> 50% (15s..25s)` (`st100`) vs. `cq-hnc-alpha ~85%–100% (2 waves); cq-hnc-beta ~45%–55%` (`st99`)
  - `Sec 5.2 Wait Time`: `js-rack-03 ~11s–13s; others < 2s` (`st100`) vs. `Wave 1 < 2s; alpha Wave 2 ~12s–14s (6 admissions)` (`st99`)
  - `Sec 5.3 Evictions`: `0 evictions` (`st100`) vs. `0 evictions` (`st99`)
  - `Sec 5.4 Effective Sat`: `~58%–70% (6 completed, 0 excluded)` (`st100`) vs. `~65%–75% (6 completed, 0 excluded)` (`st99`)

---

## 4. Scenario Mechanics & Expected Live Metrics

- **Setup**: `8` KWOK TPU nodes (`kwok-node-0..7`, `4` TPU / `16` CPU / `64Gi`) organized into custom 3-level `Topology` `topo-corp-fabric` (`corp.internal/fabric-block`, `corp.internal/rack-slice`, `kubernetes.io/hostname`), plus allowlisted subdomain label `tier1.public.example.com/hw-class=tpu-v7x` and non-allowlisted apex label `public.example.com/internal-fleet=secret-fleet-9`. `rf-corp-tas` binds `topo-corp-fabric` and both `nodeLabels` to `cq-corp-tas` (`32` TPU, `StrictFIFO`). At `t0`: pre-admitted TAS `PodGroup` `pg-t0-fabric-0` occupies `rack-0` (`kwok-node-0..1`, `14s`). Arrivals: `js-rack-00..02` (`t=1.0s..1.4s`, `2×4` TPU, `12s`, `podset-required-topology: corp.internal/rack-slice`), `js-rack-03` (`t=2.0s`, `2×4` TPU, `12s`, `podset-required-topology: corp.internal/rack-slice`), and `js-block-pref` (`t=15.0s`, `2×4` TPU, `10s`, `podset-preferred-topology: corp.internal/fabric-block`).
- **Expected Runtime Behavior**: `pg-t0-fabric-0` holds `rack-0` until `t=14s`; `js-rack-00..02` fill `rack-1..3` immediately (`< 2s`), forcing `js-rack-03` to wait `~11s–13s` until a rack frees; `js-block-pref` admits immediately at `t=15s`. Under `--scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels '*.public.example.com/*'`, `tier1.public.example.com/hw-class=tpu-v7x` stays plain while apex `public.example.com/internal-fleet` and both custom TAS level keys (`corp.internal/fabric-block`, `corp.internal/rack-slice`) are hashed identically to `k-<32-hex>` across `Node`, `Topology`, `TopologyAssignment`, and `JobSet` annotations (keeping `kubernetes.io/hostname` as the plain lowest-level key with hashed hostname values).

### Target Metric Scorecard

| Report Section | Expected Healthy Band |
| :--- | :--- |
| **Section `5.1` Quota Utilization** | `cq-corp-tas 100% (1.4s..13s) -> 50% (15s..25s)` |
| **Section `5.2` Queue Wait Time** | `js-rack-03 ~11s–13s; others < 2s` |
| **Section `5.3` Evictions & Reclaims** | `0 evictions` |
| **Section `5.4` Effective Saturation** | `~58%–70% (6 completed, 0 excluded)` |

### Detailed Metric Checkpoints

- `t0 Bootstrapping Outline`: `Initial Kueue Workloads: 1 PodGroup(s) (2 pod(s))` in both Chamber A and Chamber B.
- `Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=6` (`1` `t0` `PodGroup` + `5` TAS `JobSet`s); `KWOK Pods Status: succeeded=12, failed=0`.
- `Section 5.1`: `cq-corp-tas` saturates `32/32` TPUs (`100%`) during `1.4s..13s`, drops to `16/32` during `15s..25s`, and returns to `0` at completion.
- `Section 5.2`: `js-rack-00..02` & `js-block-pref` admit in `< 2.0s`; `js-rack-03` waits `~11s–13s`.
- `Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).
- `Section 5.4`: `Qualifying Workloads: 6 (completed: 6, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~58%–70%` across both chambers.

### Hard Failure Invariants (What Definitely MUST NOT Happen)

- ❌ Apex domain label `public.example.com/internal-fleet` accidentally matched by `--allow-plain-labels '*.public.example.com/*'`.
- ❌ Any plaintext leak of `corp.internal/fabric-block`, `corp.internal/rack-slice`, `blk-0`, `rack-0`, or `secret-fleet-9`.
- ❌ `Topology.spec.levels[-1]` hashing `kubernetes.io/hostname` (breaking Kueue `Topology` CRD CEL validation) or diverging from `JobSet` TAS annotation `k-<32-hex>` keys in Chamber B.

### Round-Trip `--scrape-hash-label-keys` TAS `Topology` & Explicit Subdomain Allowlist Verification Protocol

Run Chamber A with `--no-skip-initial-offset --scrape-full-anonymization --scrape-hash-label-keys --scrape-allow-plain-labels "*.public.example.com/*" --scrape-dictionary-file`, verify that `tier1.public.example.com/hw-class` stays plain while apex `public.example.com/internal-fleet`, `corp.internal/fabric-block`, and `corp.internal/rack-slice` are hashed consistently across `Node`, `Topology`, `t0` `PodGroup` `TopologyAssignment`, and `JobSet` TAS annotations (while `kubernetes.io/hostname` stays plain as the lowest `Topology` level key), then replay in a separate fresh Chamber B (`--port 16600`):

```bash
# 1. Run Original Chamber A and scrape with subdomain allowlist + label-key hashing:
rm -rf /tmp/st100-anon /tmp/st100-dict.txt
python3 deploy/scripts/testrunner.py testscenarios/self-tests/st100-label-key-hashing-tas-topology-and-annotations \
  --no-skip-initial-offset \
  --namespace kueue-optimizer-chamber-st100 \
  --port 16500 \
  --scrape-output-dir /tmp/st100-anon \
  --scrape-full-anonymization \
  --scrape-hash-label-keys \
  --scrape-allow-plain-labels "*.public.example.com/*" \
  --scrape-dictionary-file /tmp/st100-dict.txt | tee /tmp/st100-orig.log

# 2. Verify zero leaks, subdomain vs apex allowlist, Topology & TAS annotation key consistency:
python3 - <<'PY'
import json
from pathlib import Path

dict_path = Path("/tmp/st100-dict.txt")
assert oct(dict_path.stat().st_mode & 0o777) == "0o600"
infra_txt = Path("/tmp/st100-anon/infra.json").read_text(encoding="utf-8")
wf_txt = Path("/tmp/st100-anon/workflows.json").read_text(encoding="utf-8")
exec_txt = Path("/tmp/st100-anon/execution-time.json").read_text(encoding="utf-8")
all_txt = "\n".join((infra_txt, wf_txt, exec_txt))

leaked = [
    "corp.internal/fabric-block", "corp.internal/rack-slice",
    "public.example.com/internal-fleet", "secret-fleet-9",
    "blk-0", "blk-1", "rack-0", "rack-1", "rack-2", "rack-3",
    "topo-corp-fabric", "rf-corp-tas", "cq-corp-tas", "ns-corp-tas",
]
found = [t for t in leaked if t in all_txt]
assert not found, f"Plaintext leak(s) found: {found}"
assert '"tier1.public.example.com/hw-class":"tpu-v7x"' in infra_txt, "Subdomain allowlist label must stay plain"

dict_map = dict(line.split(" ", 1) for line in dict_path.read_text(encoding="utf-8").splitlines() if " " in line)
inv = {v: k for k, v in dict_map.items()}
k_fabric = inv["corp.internal/fabric-block"]
k_rack = inv["corp.internal/rack-slice"]
assert k_fabric.startswith("k-") and k_rack.startswith("k-")

infra_recs = [json.loads(ln) for ln in infra_txt.splitlines() if ln.strip()]
topos = [r["payload"] for r in infra_recs if r.get("eventType") == "New" and r.get("payload", {}).get("kind") == "Topology"]
assert len(topos) == 1
assert [lv["nodeLabel"] for lv in topos[0]["spec"]["levels"]] == [k_fabric, k_rack, "kubernetes.io/hostname"]
assert f'"kueue.x-k8s.io/podset-required-topology":"{k_rack}"' in wf_txt
assert f'"kueue.x-k8s.io/podset-preferred-topology":"{k_fabric}"' in wf_txt
print(f"OK: 0 leaks; TAS Topology ({k_fabric}, {k_rack}, kubernetes.io/hostname) & subdomain allowlist verified.")
PY

# 3. Validate and replay the anonymized scrape in a separate fresh Chamber B:
python3 deploy/scripts/testrunner.py /tmp/st100-anon --no-skip-initial-offset --dry-run
python3 deploy/scripts/testrunner.py /tmp/st100-anon \
  --no-skip-initial-offset \
  --namespace kueue-optimizer-chamber-st100-anon \
  --port 16600 | tee /tmp/st100-anon.log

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
