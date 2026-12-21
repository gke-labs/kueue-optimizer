# `st54-scale-tas-preferred-and-partial-t0-144n-1104w` — 144-Node, 1,104-Workload Partial Vanilla-K8s `t0` TAS Binding + Required/Preferred/Unconstrained Modes

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

<!-- chamber-length-warning:begin -->
> [!WARNING]
> **Short-chamber caveat (`~60s` vs. `~90s`, cause: control-plane load — see [`../AGENTS.md`](../AGENTS.md#2-chamber-length-reliability)):**
> - `Section 5.4`: `56.3%` (`~60s`) -> `73.6%` (`~90s`; target: `~62%–90% (1,104 completed)`)
> - Longer command: `./bin/kueue-optimizer testrunner testscenarios/self-tests/st54-scale-tas-preferred-and-partial-t0-144n-1104w --no-skip-initial-offset --speedup 0.5 --namespace kueue-optimizer-chamber-st54 --port 16454`
<!-- chamber-length-warning:end -->

- **Category**: 11. Large-Scale TAS Packing, Slices & Multi-Pool (>100 Nodes, >1,000 Workloads)
- **Focus**: Tests vanilla K8s `t0` snapshots where `24` of `48` `2`-pod TAS jobs have only `1/2` pods bound in `infra.json` (Tier 4 synthesizes missing pods onto `topologyAssignment` domains) plus all 3 TAS constraint annotations
- **Run** (chamber `kueue-optimizer-chamber-st54`, API port `16454`, Prom `19101`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st54-scale-tas-preferred-and-partial-t0-144n-1104w --no-skip-initial-offset --namespace kueue-optimizer-chamber-st54 --port 16454
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st53-scale-tas-backfill-best-effort-128n-1056w`](../st53-scale-tas-backfill-best-effort-128n-1056w/AGENTS.md) *(Partial Vanilla-K8s `t0` TAS Synthesis + 3 TAS Modes (`st54`) vs. TAS Rack Backfill (`st53`))* | `24` partially bound `t0` TAS jobs (`1/2` pods in `infra.json`) + `preferred`/`unconstrained` TAS modes (`st54`) vs. `required`-only rack backfill (`st53`). | `st54` reports `Initial Kueue Workloads: 48 PodGroup(s) (96 pod(s))` (verifying partial-pod Tier 4 synthesis) and `1,104` completed workloads. |

## Mechanics & Expected Metrics

- **Setup**: 144 nodes (`36` racks, `1,152` TPUs) with TAS. At `t0`, `48` `Admitted` `2`-pod (`8`-TPU) TAS `Job`s (`384` TPUs): `24` have both pods bound in `infra.json` (`48` pods) and `24` have `1` bound pod + `podSetAssignments[].topologyAssignment` (`24` bound + `24` Tier-4-synthesized = `96` `t0` pods total!). Arrivals: `1,056` `4`-TPU TAS `Job`s evenly split (`352` each) across `podset-required-topology`, `podset-preferred-topology`, and `podset-unconstrained-topology` (**`1,104` workloads**).
- **Expected Behavior**: Loader reconstructs all `48` `t0` `PodGroup`s with exact **`96` `t0` pods** (`384` TPUs) placed on their exact `2x2x2-id` node pairs, and Kueue schedules all `1,056` required/preferred/unconstrained arrivals across `144` nodes with `0` failures.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `Peak 100% (1,152/1,152 TPUs), AVG ~68%–90%` |
| `5.2` Queue Wait Time | `3 TAS modes co-scheduled cleanly` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `~62%–90% (1,104 completed)` |

**Checkpoints:**
- `Execution Summary`: `Initial Kueue Workloads: 48 PodGroup(s) (96 pod(s))` (not `72` pods!), `Workflows Submitted: 1056/1056`.
- `Section 5.4`: `Qualifying Workloads: 1104 (completed=1104 [1152 pods])`.

**Must Not Happen:**
- ❌ Under-counting `t0` quota at `288` TPUs (`72` pods) when `24` vanilla-K8s `t0` pods were still unscheduled at scrape time.
- ❌ Placing synthesized `t0` TAS pods outside their `topologyAssignment` node-pair domain.
