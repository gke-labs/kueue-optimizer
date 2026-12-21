# `st101-label-allowlist-node-affinity-gt-lt-validation` — Label Allowlist `nodeAffinity` `Gt`/`Lt` Fail-Fast Rejection & Allowlisted Replay

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 21. Enhanced Label Allowlist & Key Anonymization (--hash-all-labels / --hash-label-keys)
- **Focus**: Strict fail-fast scrape error when `nodeAffinity` uses `Gt`/`Lt` on a non-allowlisted label key (`hw.example.com/gpu-gen`, `hw.example.com/rack-power-kw`), paired with positive allowlisted `--hash-label-keys` round-trip preserving numeric `Gt`/`Lt` labels while hashing confidential `corp.internal/*` keys/values
- **Run** (chamber `kueue-optimizer-chamber-st101`, API port `16501`, Prom `19148`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation --namespace kueue-optimizer-chamber-st101 --port 16501
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st99-label-allowlist-hnc-and-selector-key-hashing`](../st99-label-allowlist-hnc-and-selector-key-hashing/AGENTS.md) *(Numeric `nodeAffinity` `Gt`/`Lt` Validation (`st101`) vs. Equality/Existence Selector Key Hashing (`st99`))* | Introduces numeric `nodeAffinity` `Gt`/`Lt` operators (`st101`) that must fail fast unless explicitly allowlisted, compared to equality/existence selectors (`st99`) that safely hash both keys and values. | `st101` fails non-zero without `--scrape-allow-plain-labels`, succeeds with allowlisted `hw.example.com/{gpu-gen,rack-power-kw}`, and replays `8/8` Jobs cleanly in Chamber B while keeping all `corp.internal/*` keys/values anonymized. |

## Mechanics & Expected Metrics

- **Setup**: `8` KWOK TPU nodes (`kwok-node-0..7`, `4` TPU / `16` CPU / `64Gi`) carrying `corp.internal/fleet-id=fleet-gtlt`: nodes `0..3` have `hw.example.com/gpu-gen=8`, `hw.example.com/rack-power-kw=90`, `corp.internal/rack-zone=secret-rack-a`; nodes `4..7` have `hw.example.com/gpu-gen=6`, `hw.example.com/rack-power-kw=150`, `corp.internal/rack-zone=secret-rack-b`. `rf-hw-pool` -> `cq-hw-gtlt` (`32` TPU, `BestEffortFIFO`) <- `ns-hw-gtlt/lq-hw-gtlt`. `8` `Job`s (`1×4` TPU each): `job-gen8-00..03` (`t=0..0.3s`, `14s`, required `gpu-gen Gt 7` & `rack-power-kw Lt 120`, preferred `rack-zone In [secret-rack-a]`), `job-gen6-00..01` (`t=0.5..0.6s`, `14s`, required `gpu-gen Lt 7`, preferred `rack-zone In [secret-rack-b]`), and `job-gen8-w2-00..01` (`t=15.0..15.2s`, `12s`, required `gpu-gen Gt 7`).
- **Expected Behavior**: Wave 1 places `4` `gen8` jobs on nodes `0..3` and `2` `gen6` jobs on nodes `4..7` (`24/32` TPUs = `75%`, `0s..14s`); Wave 2 places `2` `gen8` jobs on nodes `0..3` (`8/32` TPUs = `25%`, `15s..27s`). Scraping in allowlist mode WITHOUT allowlisting `hw.example.com/gpu-gen` & `hw.example.com/rack-power-kw` MUST abort immediately with a non-zero exit code citing `nodeAffinity uses Gt/Lt operator on non-allowlisted label key`. Scraping WITH `--scrape-allow-plain-labels 'hw.example.com/gpu-gen,hw.example.com/rack-power-kw'` keeps those numeric labels plain while hashing all `corp.internal/*` keys/values and replays cleanly in Chamber B.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cq-hw-gtlt 75% (0.6s..14s) -> 25% (15.2s..27s), AVG ~42%–55%` |
| `5.2` Queue Wait Time | `All 8 jobs < 2s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~42%–55% (8 completed, 0 excluded)` |

**Checkpoints:**
- `Negative Fail-Fast Gate`: Running with `--scrape-full-anonymization --scrape-hash-label-keys` (without `--scrape-allow-plain-labels`) MUST exit non-zero and log `nodeAffinity uses Gt` (or `Lt`) `operator on non-allowlisted label key`.
- `Lifecycle Completion (Positive)`: `Workloads Status: admitted=0, pending=0, finished=8`; `KWOK Pods Status: succeeded=8, failed=0` in both Chamber A and Chamber B.
- `Section 5.1`: `cq-hw-gtlt` runs at `75%` (`24/32` TPUs, `0.6s..14s`) then `25%` (`8/32` TPUs, `15.2s..27s`), AVG `~42%–55%`.
- `Section 5.2`: All `8` Jobs admit immediately (`< 2.0s`).
- `Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).
- `Section 5.4`: `Qualifying Workloads: 8 (completed: 8, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; TPU effective saturation `~42%–55%`, matching across Chamber A and Chamber B.

**Must Not Happen:**
- ❌ Scraper succeeding (exit `0`) when `hw.example.com/gpu-gen` or `hw.example.com/rack-power-kw` is omitted from `--scrape-allow-plain-labels`, or silently hashing `Gt`/`Lt` integer values into `h-<32-hex>` strings.
- ❌ Any plaintext leak of `corp.internal/fleet-id`, `fleet-gtlt`, `corp.internal/rack-zone`, `secret-rack-a`, `secret-rack-b`, or `gtlt-probe` in the positive anonymized scrape.
- ❌ Chamber B `kube-scheduler` rejecting or stalling `Gt`/`Lt` pods due to corrupted numeric label values.

### Negative (`Gt`/`Lt` Fail-Fast) & Positive Allowlisted Round-Trip Verification Protocol

Follow the 4-step workflow in [`../AGENTS.md`](../AGENTS.md#3-anonymization-round-trip-protocol-st96st101). First verify that scraping `st101` in allowlist mode **without** allowlisting `hw.example.com/gpu-gen` / `hw.example.com/rack-power-kw` fails loudly because `nodeAffinity` uses `Gt`/`Lt`. Then run Chamber A with `--scrape-allow-plain-labels "hw.example.com/gpu-gen,hw.example.com/rack-power-kw"`, verify numeric labels stay plain while `corp.internal/*` keys/values are anonymized, and replay in a separate fresh Chamber B (`--port 16601`):

```bash
# 1. Negative check: omit Gt/Lt keys from --scrape-allow-plain-labels -> MUST exit non-zero:
rm -rf /tmp/st101-neg
if ./bin/kueue-optimizer testrunner testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation \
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
./bin/kueue-optimizer testrunner testscenarios/self-tests/st101-label-allowlist-node-affinity-gt-lt-validation \
  --namespace kueue-optimizer-chamber-st101 --port 16501 \
  --scrape-output-dir /tmp/st101-anon --scrape-full-anonymization \
  --scrape-hash-label-keys \
  --scrape-allow-plain-labels "hw.example.com/gpu-gen,hw.example.com/rack-power-kw" \
  --scrape-dictionary-file /tmp/st101-dict.txt | tee /tmp/st101-orig.log

# 3. Verify plain Gt/Lt numeric keys/values + anonymized corp.internal/* keys/values + 0600 dictionary:
( set -euo pipefail
  mode=$(stat -c '%a' /tmp/st101-dict.txt 2>/dev/null || stat -f '%Lp' /tmp/st101-dict.txt)
  [ "$mode" = "600" ] || { echo "ERROR: expected mode 600, got $mode" >&2; exit 1; }
  for tok in corp.internal/fleet-id fleet-gtlt corp.internal/rack-zone \
    secret-rack-a secret-rack-b corp.internal/workload-class gtlt-probe; do
    if grep -Fq "$tok" /tmp/st101-anon/infra.json /tmp/st101-anon/workflows.json /tmp/st101-anon/execution-time.json; then
      echo "ERROR: plaintext leak found: $tok" >&2; exit 1
    fi
  done
  grep -Fq '"hw.example.com/gpu-gen":"8"' /tmp/st101-anon/infra.json
  grep -Fq '"hw.example.com/rack-power-kw":"90"' /tmp/st101-anon/infra.json
  grep -Fq '"operator":"Gt","values":["7"]' /tmp/st101-anon/workflows.json
  grep -Fq '"operator":"Lt","values":["120"]' /tmp/st101-anon/workflows.json
  echo "OK: Gt/Lt numeric keys/values preserved; all confidential corp.internal/* keys/values hashed."
)

# 4. Chamber B: dry-run and replay in an isolated chamber:
./bin/kueue-optimizer testrunner /tmp/st101-anon --dry-run
./bin/kueue-optimizer testrunner /tmp/st101-anon --namespace kueue-optimizer-chamber-st101-anon --port 16601 | tee /tmp/st101-anon.log
```
