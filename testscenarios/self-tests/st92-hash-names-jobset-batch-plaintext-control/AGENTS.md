# `st92-hash-names-jobset-batch-plaintext-control` — Plaintext Batch `JobSet` Control & Live `--scrape-hash-names` Target (Twin of `st91`)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 19. Anonymization & Sensitive-Data Hashing (--hash-names)
- **Focus**: Exact plaintext counterpart of `st91` carrying realistic sensitive labels (`owner`, `team`, `project`, `corp.example.com/cost-center`) for A/B metric parity and live `--scrape-hash-names` validation
- **Run** (chamber `kueue-optimizer-chamber-st92`, API port `16492`, Prom `19139`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st92-hash-names-jobset-batch-plaintext-control --namespace kueue-optimizer-chamber-st92 --port 16492
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st91-hash-names-jobset-batch-anonymized-replay`](../st91-hash-names-jobset-batch-anonymized-replay/AGENTS.md) *(Plaintext Control Twin of `st91` & Live `--scrape-hash-names` Capture Source)* | Plaintext names & sensitive organizational labels (`st92`) vs. pre-hashed `--hash-names` bundle (`st91`). | Replay metrics MUST match `st91`, and attaching `--scrape-hash-names` to `st92` MUST strip all raw names and sensitive label values (`alice-researcher`, `ml-core`, `secret-llm-v4`, `cc-999`). |

## Mechanics & Expected Metrics

- **Setup**: Identical to `st91` (`4` nodes / `16` TPUs, `cq-hash-batch`, `8` `JobSet`s × `4` TPUs × `10s`) using plaintext names `batch-train-00..07` and sensitive organizational labels (`alice-researcher`, `ml-core`, `secret-llm-v4`, `cc-999`).
- **Expected Behavior**: Replays identically to `st91` (`2` waves, `~20s`). When run with `--scrape-output-dir /tmp/st92-scraped --scrape-hash-names`, `cluster-scraper` must replace every `batch-train-*` name and sensitive label value with deterministic `h-<32hex>` digests.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~95%–100% (16/16 TPUs)` |
| `5.2` Queue Wait Time | `p-std AVG ~5.0s–6.5s (8 WLs)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~90%–100% (8 completed, == st91)` |

**Checkpoints:**
- `Section 5.1`: `AVG ~95%–100%` (matches `st91`).
- `Section 5.2`: `p-std` `ADMISSIONS=8`, `AVG ~5.0s–6.5s` (matches `st91`).
- `Section 5.3`: **`0`** evictions (matches `st91`).
- `Section 5.4`: `Qualifying Workloads: 8 (completed=8)`, `EFFECTIVE SAT ~90%–100%` (matches `st91`).

**Must Not Happen:**
- ❌ Metric divergence between `st91` (hashed) and `st92` (plaintext) beyond normal `~1s` chamber jitter.
