# `st33-t0-legacy-unlinked-and-synthesized-pods` — Legacy Unlinked Hashed `t0` Pods (Tier 3) & Synthetic Missing-Pod Placement (Tier 4)

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 7. Initial t0 Workloads — Handling & Accounting
- **Focus**: Backward-compatible Tier 3 resource-profile matching for `--hash-names` traces without `workloadName` + Tier 4 automatic pod synthesis when `infra.json` omits `t0` pod events
- **Run** (chamber `kueue-optimizer-chamber-st33`, API port `16433`, Prom `19080`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st33-t0-legacy-unlinked-and-synthesized-pods --namespace kueue-optimizer-chamber-st33 --port 16433
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st32-t0-mixed-kueue-workloads-and-infra-pods`](../st32-t0-mixed-kueue-workloads-and-infra-pods/AGENTS.md) *(Tier-3/4 Fallback Matching (`st33`) vs. Tier-1 Enriched Linkage (`st32`) Pair)* | 4 unlinked `--hash-names` pods + 2 podless `Admitted` workflows (`st33`) vs. enriched scraper pod linkage (`st32`). | `st33` bootstraps `6` `PodGroup`s (`6` pods on `st-node-00..05`), reports `Initial Infra Pods: 0`, and runs 2 arrivals on `st-node-06..07` (`32/32` TPUs, `failed=0`). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster, `cq-legacy` (`32` TPUs). At `t0`: 4 hashed `Admitted` `JobSet`s (`h-000...01..04`) accompany 4 unlinked hashed `Pod` events on `st-node-00..03` (`pod_mode='unlinked'`), plus 2 `Admitted` `JobSet`s (`init-synth-0..1`) with zero `Pod` events in `infra.json` (`pod_mode='none'`). 2 `NotAdmitted` arrivals (`arr-legacy-0..1`, `30s`) submit at `t=0s`.
- **Expected Behavior**: Tier 3 claims all 4 unlinked hashed pods into `PodGroup` `Workload`s (`Initial Infra Pods: 0`), Tier 4 synthesizes 2 non-colliding pods onto `st-node-04..05`, and `arr-legacy-0..1` schedule onto `st-node-06..07` (`32/32` TPUs).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~90%–100% (32/32 TPUs)` |
| `5.2` Queue Wait Time | `< 1.5s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~88%–98% (8 Kueue workloads, 0 infra)` |

**Checkpoints:**
- `Execution Summary`: `Initial Kueue Workloads: 6 PodGroup(s) (6 pod(s))`, `Initial Infra Pods: 0`, `Workflows Submitted: 2/2`, `KWOK Pods Status: ... succeeded=8, failed=0`.
- `Section 5.1 (cq-legacy)`: **`~90%–100%`** (`32/32` TPUs).
- `Section 5.4 (Effective Saturation)`: `Qualifying Workloads: 8 (completed=8 [8 pods])`, **`EFFECTIVE SAT ≈ 88%–98%`**.

**Must Not Happen:**
- ❌ Unlinked hashed pods falling through to `Initial Infra Pods: 4` when matching `Admitted` `workflows.json` candidates exist.
- ❌ Tier 4 synthetic pods colliding onto `st-node-00..03` (already full with `4` TPUs each).
