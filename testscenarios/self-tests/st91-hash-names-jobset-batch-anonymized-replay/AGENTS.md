# `st91-hash-names-jobset-batch-anonymized-replay` — `--hash-names` Anonymized Batch `JobSet` Replay (Independent Hashed Names & Labels)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 19. Anonymization & Sensitive-Data Hashing (--hash-names)
- **Focus**: Verifies `kueue-optimizer testrunner` replays a `--hash-names` trace (`h-<32hex>` `JobSet` names, independent hashed `workloadName`s, hashed sensitive label values, plaintext queues/nodes) with identical metrics to its plaintext twin `st92`
- **Run** (chamber `kueue-optimizer-chamber-st91`, API port `16491`, Prom `19138`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st91-hash-names-jobset-batch-anonymized-replay --namespace kueue-optimizer-chamber-st91 --port 16491
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st92-hash-names-jobset-batch-plaintext-control`](../st92-hash-names-jobset-batch-plaintext-control/AGENTS.md) *(Exact `--hash-names` vs. Plaintext Batch `JobSet` A/B Twin (`st91` Hashed vs. `st92` Plaintext))* | HMAC-SHA256 `h-<32hex>` workflow names, independent hashed `workloadName`s, and hashed sensitive label values (`st91`) vs. plaintext names/labels (`st92`) on identical cluster, queues, and durations. | `st91` and `st92` MUST produce matching `Sec 5.1 (~95%–100%)`, `Sec 5.2 (p-std AVG ~5.0s–6.5s)`, `Sec 5.3 (0 evictions)`, and `Sec 5.4 (8 completed, ~90%–100%)`, proving `--hash-names` anonymization preserves replay fidelity. |

## Mechanics & Expected Metrics

- **Setup**: 4 nodes (`16` TPUs), `cq-hash-batch` (`16` TPUs, `StrictFIFO`). 8 hashed `JobSet`s (`h-<32hex>`, `4` TPUs × `10s`, independent hashed `workloadName`s, hashed `owner`/`team`/`project`/`cost-center` labels) arrive at `t=0s` across 2 waves (`20s` total).
- **Expected Behavior**: Loader matches every hashed `JobSet` to its independent hashed `workloadName` via `ownerName`, replays 2 waves of 4 `JobSet`s (`0..10s`, `10..20s`) identically to `st92`, and preserves plaintext queue/priority names in Prometheus metrics.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~95%–100% (16/16 TPUs)` |
| `5.2` Queue Wait Time | `p-std AVG ~5.0s–6.5s (8 WLs)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~90%–100% (8 completed, == st92)` |

**Checkpoints:**
- `Section 5.1`: `AVG ~95%–100%` (`16/16` TPUs across 2 waves).
- `Section 5.2`: `p-std` `ADMISSIONS=8`, Wave 1 `~0s–1s`, Wave 2 `~10s–11s`, `AVG ~5.0s–6.5s`.
- `Section 5.3`: **`0`** evictions.
- `Section 5.4`: `Qualifying Workloads: 8 (completed=8)`, `EFFECTIVE SAT ~90%–100%` (matching `st92`).

**Must Not Happen:**
- ❌ Falling back to default/imputed durations because hashed `workloadName` differs from hashed `JobSet` name.
- ❌ Any plaintext secret/team/project string (`alice-researcher`, `ml-core`, `secret-llm-v4`, `cc-999`) appearing in `st91` files.
