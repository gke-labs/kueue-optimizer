# `st32-t0-mixed-kueue-workloads-and-infra-pods` — Hybrid `t0` Partitioning: 4 Pre-Admitted Kueue `PodGroup`s + 2 Non-Kueue `infra-pods` + 2 New Arrivals

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~30s` vs. `~60s`, cause: admission-wave latency — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `87.1%` (`~30s`) -> `91.3%` (`~60s`; target: `~90%–98% (6 Kueue + 2 infra = 32/32 TPUs)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st32-t0-mixed-kueue-workloads-and-infra-pods --speedup 0.5 --namespace kueue-optimizer-chamber-st32 --port 16432`
<!-- chamber-length-warning:end -->

- **Category**: 7. Initial t0 Workloads — Handling & Accounting
- **Focus**: Simultaneous separation of Class 1 `t0` Kueue `PodGroup`s (`16` TPUs in `cq-hybrid`) and Class 2 `infra-pods` (`8` TPUs excluded from Kueue) alongside `8` TPUs of `t=0s` arrivals
- **Run** (chamber `kueue-optimizer-chamber-st32`, API port `16432`, Prom `19079`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st32-t0-mixed-kueue-workloads-and-infra-pods --namespace kueue-optimizer-chamber-st32 --port 16432
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st26-t0-initial-running-pods-baseline`](../st26-t0-initial-running-pods-baseline/AGENTS.md) *(Hybrid `t0` Kueue + `infra-pods` (`st32`) vs. Pure `infra-pods` (`st26`) Pair)* | Replaces 2 of `st26`'s unmanaged `infra-pods` and 2 `t=0s` arrivals with 4 pre-admitted `t0` Kueue `PodGroup`s (`Initial Kueue Workloads: 4`, `Initial Infra Pods: 2`). | Both pack `32/32` physical TPUs (`Sec 5.4 ≈ 90%–98%`) with `< 1.5s` wait and `0` collisions, while `cq-hybrid` `Sec 5.1` accounts for all `24` Kueue TPUs (`16` `t0` + `8` arriving). |
| [`st33-t0-legacy-unlinked-and-synthesized-pods`](../st33-t0-legacy-unlinked-and-synthesized-pods/AGENTS.md) *(Tier-1 Enriched Pod Linkage (`st32`) vs. Tier-3/4 Legacy Unlinked & Synthesized Pods (`st33`) Pair)* | `st32` uses explicit `workloadName`/`ownerName` pod linkage plus true `infra-pods`, whereas `st33` exercises Tier-3 hashed unlinked pod matching and Tier-4 missing-pod synthesis. | `Initial Infra Pods` is `2` in `st32` vs. `0` in `st33` (confirming Tier 3 claimed all 4 unlinked hashed pods). |

## Mechanics & Expected Metrics

- **Setup**: 8-node (`32`-TPU) cluster. At `t0`: `st-node-00..01` run 2 unmanaged `sys-daemon-*` pods (`8` TPUs, no `workloadName`); `st-node-02..05` run 4 `Admitted` `init-kueue-*` `JobSet`s (`16` TPUs in `cq-hybrid`, `nominalQuota = 24` TPUs). At `t=0s`, 2 `NotAdmitted` `arr-kueue-*` `JobSet`s (`8` TPUs, `30s`) arrive.
- **Expected Behavior**: `sys-daemon-0..1` are isolated in `infra-pods` (`0` CQ quota impact); `init-kueue-0..3` become pre-admitted `PodGroup` `Workload`s consuming `16/24` TPUs of `cq-hybrid`; `arr-kueue-0..1` admit immediately (`16 + 8 = 24/24` CQ TPUs) onto free `st-node-06..07` (`32/32` physical TPUs packed cleanly).

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `~92%–100% (24/24 CQ TPUs)` |
| `5.2` Queue Wait Time | `< 1.5s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~90%–98% (6 Kueue + 2 infra = 32/32 TPUs)` |

**Checkpoints:**
- `Execution Summary`: `Initial Kueue Workloads: 4 PodGroup(s) (4 pod(s))`, `Initial Infra Pods: 2`, `Workflows Submitted: 2/2`, `KWOK Pods Status: ... succeeded=8`.
- `Section 5.1 (cq-hybrid)`: **`~92%–100%`** (`24 / 24` CQ TPUs).
- `Section 5.4 (Effective Saturation)`: `Qualifying Workloads: 6 (completed=6 [6 pods])` + `Initial Infra Pods: 2 (completed=2, active_at_end=0)` → **`EFFECTIVE SAT ≈ 90%–98%`** (`32 / 32` cluster TPUs).

**Must Not Happen:**
- ❌ `sys-daemon-*` consuming `cq-hybrid` quota (which would push demand to `32 > 24` and block `arr-kueue-*`).
- ❌ `init-kueue-*` leaking into `infra-pods` (which would drop `cq-hybrid` `Sec 5.1` from `100%` to `33.3%`).
