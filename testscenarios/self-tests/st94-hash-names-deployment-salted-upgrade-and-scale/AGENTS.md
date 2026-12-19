# `st94-hash-names-deployment-salted-upgrade-and-scale` — `--hash-names` `Deployment` Salted `templateHash` Rolling `Upgrade` & `ScaleDown -> 0`

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 19. Anonymization & Sensitive-Data Hashing (--hash-names)
- **Focus**: Verifies an anonymized `Deployment` (`h-<32hex>` name & matching hashed selectors) rolls over cleanly across distinct HMAC-salted `th-<16hex>` `templateHash` annotations, releases quota on `ScaleDown 4 -> 2` to unblock a hashed batch `Job`, and credits all retired replicas on `ScaleDown -> 0`
- **Run** (chamber `kueue-optimizer-chamber-st94`, API port `16494`, Prom `19141`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st94-hash-names-deployment-salted-upgrade-and-scale --duration 34s --namespace kueue-optimizer-chamber-st94 --port 16494
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st85-deployment-rolling-upgrade-max-unavailable`](../st85-deployment-rolling-upgrade-max-unavailable/AGENTS.md) *(Hashed `Deployment` Salted `templateHash` Upgrade & ScaleDown (`st94`) vs. Plaintext `Deployment` Rolling Upgrade (`st85`))* | `h-<32hex>` Deployment name/selectors + HMAC-salted `th-<16hex>` `templateHash` + `ScaleDown 4 -> 2 -> 0` with hashed batch `Job` (`st94`) vs. plaintext rolling upgrade (`st85`). | `st94` rolls all `4` v1 pods to `4` v2 pods cleanly (`0` evictions), unblocks the hashed batch `Job` at `t=+18s`, and credits all `9` workloads (`completed=9, active=0, excluded=0`). |

## Mechanics & Expected Metrics

- **Setup**: 4 nodes (`16` TPUs), `cq-hash-dep` (`8` TPUs). Hashed `Deployment` (`replicas: 4`, `2` TPUs/pod = `8` TPUs, `maxUnavailable: 1, maxSurge: 0`) rolls from salted `th-2c68b6005f729c08` to `th-51f79e685f6edc12` at `t=+8s`; hashed batch `Job` (`4` TPUs, `6s`) arrives at `t=+16s`; `ScaleDown 4 -> 2` at `t=+18s` unblocks it; `ScaleDown 2 -> 0` at `t=+26s`.
- **Expected Behavior**: Distinct salted `templateHash` triggers a real `ReplicaSet` rollover (`4` v1 pods cleanly replaced by `4` v2 pods under `8`-TPU cap). At `t=+18s`, `ScaleDown 4 -> 2` frees `4` TPUs so the hashed batch `Job` admits (`wait ~2s`) and finishes at `~t=24s`. At `t=+26s`, `ScaleDown 2 -> 0` retires the last `2` replicas cleanly (`0` evictions).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~90%–100% (8/8 CQ TPUs)` |
| `5.2` Queue Wait Time | `9 WLs (batch wait ~2s)` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `completed=9, active=0, excluded=0` |

**Checkpoints:**
- `Execution Summary`: `pods running=0, succeeded=1` (hashed batch `Job`).
- `Section 5.2`: `p-std` records `9` admitted workloads (`4` v1 + `4` v2 serving replicas + `1` hashed batch `Job`).
- `Section 5.3`: **`0`** evictions.
- `Section 5.4`: `Qualifying Workloads: 9 (completed=9 [9 pods], active_at_end=0 [0 pods])`, `Excluded: 0`, `Unadmitted: 0`.

**Must Not Happen:**
- ❌ Selector mismatch between hashed `spec.selector.matchLabels` and hashed `spec.template.metadata.labels`.
- ❌ Dropping the rolling `Upgrade` because `templateHash` was stripped or colliding.
