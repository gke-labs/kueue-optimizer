# `st97-full-anonymization-dual-flavor-tas-t0` — `--full-anonymization` Round-Trip: Dual-Flavor 7-Level TAS, `t0` `PodGroup` & `infra-pods`

> Auto-generated via `make self-tests`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, parallel/sequential run templates, chamber-length caveats, and regeneration rules; static trace stats in [`README.md`](README.md).

- **Category**: 20. Full Infrastructure & Queue Anonymization (--full-anonymization)
- **Focus**: End-to-end `--full-anonymization` + `--dictionary-file` round-trip covering dual heterogeneous `ResourceFlavor`s (`TPU TAS` + `CPU-only`), pre-admitted `t0` `PodGroup` `podSetAssignments[].flavors`, 7-level `Topology`, and preserved plaintext `infra-pods` namespace
- **Run** (chamber `kueue-optimizer-chamber-st97`, API port `16497`, Prom `19144`):
  ```bash
  ./bin/kueue-optimizer testrunner testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 --no-skip-initial-offset --namespace kueue-optimizer-chamber-st97 --port 16497
  ```

## Paired Cross-Examination

| Peer | Controlled Variable | Cross-Check |
| :--- | :--- | :--- |
| [`st95-hash-names-tas-podgroup-annotation-and-preemption`](../st95-hash-names-tas-podgroup-annotation-and-preemption/AGENTS.md) *(Full-Anonymization Dual-Flavor 7-Level TAS `t0` `PodGroup` (`st97`) vs. Workload-Only Hashed TAS `t0` `PodGroup` (`st95`))* | Dual heterogeneous `ResourceFlavor`s (`rf-tpu-tas` + `rf-cpu-gen4`) + preserved `infra-pods` pod for live `--scrape-full-anonymization` round-trip (`st97`) vs. pre-hashed single-flavor TAS preemption (`st95`). | Both `st97` Chamber A and its anonymized Chamber B bootstrap `1` TAS `t0` `PodGroup` (`2` pods) + `1` non-Kueue pod in plaintext `infra-pods`, holding `vis-train-1` for `~12s–13s` and `etl-batch-3` for `~10s–11s` with `0` evictions. |
| [`st93-hash-names-t0-mixed-workloads-and-infra-pods`](../st93-hash-names-t0-mixed-workloads-and-infra-pods/AGENTS.md) *(Preserved `infra-pods` Under `--full-anonymization` (`st97`) vs. Hashed `t0` Hybrid `infra-pods` (`st93`))* | Verifies `infra-pods` stays plaintext with out-of-scope pod `bg-monitor-agent-0` aggregated into `unmanaged-pods-<hashed-node>` while tenant namespaces (`tenant-vision-tas`, `tenant-cpu-batch`), `Node`s, and `Topology` (`tas-7level-tree`) are anonymized under `--scrape-full-anonymization` (`st97`) vs. single-namespace `--hash-names` hybrid separation (`st93`). | `Initial Infra Pods` stays exact `1` in both `st97` Chamber A and anonymized Chamber B (never leaked into Kueue `PodGroup`s and never re-namespaced away from `infra-pods`). |

## Mechanics & Expected Metrics

- **Setup**: `8` KWOK nodes split into `2` pools: `kwok-node-0..3` (`pool-hw=tpu-v7x`, `4` TPU / `16` CPU / `64Gi`, 7-level `tas-7level-tree`: `b00-c00-p222-0` on `0..1`, `b00-c00-p222-1` on `2..3`) and `kwok-node-4..7` (`pool-hw=cpu-gen4`, `32` CPU / `128Gi`, `0` TPU). `rf-tpu-tas` -> `cq-vision-tas` (`16` TPU / `64` CPU / `256Gi`, `StrictFIFO`) <- `tenant-vision-tas/lq-vision-jobs`; `rf-cpu-gen4` -> `cq-cpu-etl` (`96` CPU / `384Gi`, `BestEffortFIFO`) <- `tenant-cpu-batch/lq-etl-jobs`. At `t0`: pre-admitted TAS `PodGroup` `pg-t0-vision-0` (`2` pods on `kwok-node-0..1`, `14s`, `podSetAssignments[].flavors` referencing `rf-tpu-tas`) and non-Kueue pod `bg-monitor-agent-0` in `infra-pods` on `kwok-node-7` (`32` CPU / `64Gi`, `20s`). Arrivals: `2` TAS `JobSet`s (`vis-train-0..1`, `t=1.0s, 1.2s`, `2×4` TPU, `12s`, `2x2x2-id`) and `4` CPU `Job`s (`etl-batch-0..3`, `t=2.0s, 2.2s, 2.4s, 4.0s`, `2×16` CPU, `12s`).
- **Expected Behavior**: `pg-t0-vision-0` holds `b00-c00-p222-0` until `t=14s`, so `vis-train-0` admits immediately onto `b00-c00-p222-1` while `vis-train-1` waits `~12s–13s`. `etl-batch-0..2` saturate `cq-cpu-etl` (`96/96` CPU) while `etl-batch-3` waits `~10s–11s`. `bg-monitor-agent-0` occupies `kwok-node-7` as an unmanaged `infra-pods` pod (`20s`). Under `--scrape-full-anonymization`, tenant namespaces, flavors, queues, workloads, `Node` names (`kwok-node-*`), and `Topology` (`tas-7level-tree`) are anonymized to `h-<32hex>`, while out-of-scope `infra-pods` pod `bg-monitor-agent-0` is aggregated per node into `unmanaged-pods-<hashed-node>` (`aggregatedPodCount: 1`) in plaintext `infra-pods`, and priority class `prio-std` plus hardware node labels stay plaintext.

| Section | Expected Healthy Band |
| :--- | :--- |
| `5.1` Quota Utilization | `cq-vision 16/16 (1s..14s) -> 8/16; cq-cpu 96/96 (2.4s..14s)` |
| `5.2` Queue Wait Time | `vis-train-1 ~12s–13s; etl-batch-3 ~10s–11s; others < 2s` |
| `5.3` Evictions & Reclaims | `0 evictions` |
| `5.4` Effective Saturation | `7 completed + 1 infra-pods (0 excluded)` |

**Checkpoints:**
- `t0 Bootstrapping Outline`: `Initial Usage at Start: 3 running pod(s) (1 pre-admitted Kueue PodGroup workload(s) [2 pod(s)] + 1 non-Kueue pod(s) in 'infra-pods')` across `3/8` nodes (`kwok-node-0, kwok-node-1, kwok-node-7`) in both Chamber A and Chamber B.
- `Lifecycle Completion`: `Workloads Status: admitted=0, pending=0, finished=7` (`1` `t0` `PodGroup` + `2` TAS `JobSet`s + `4` CPU `Job`s); `bg-monitor-agent-0` finishes cleanly; `failed=0`.
- `Section 5.1`: `cq-vision-tas` holds `16/16` TPUs during `1s..14s` and drops to `8/16` during `14s..26s`; `cq-cpu-etl` saturates `96/96` CPU during `2.4s..14s` before admitting `etl-batch-3`.
- `Section 5.2`: `vis-train-0` & `etl-batch-0..2` admit immediately (`< 2.0s`); `vis-train-1` waits `~12s–13s` for `pg-t0-vision-0`; `etl-batch-3` waits `~10s–11s` for `etl-batch-0`.
- `Section 5.3`: **`0`** evictions (`withinClusterQueue: Never`).
- `Section 5.4`: `Qualifying Workloads: 7 (completed: 7, active-at-end: 0) | Excluded: 0 | Unadmitted: 0`; `1` completed `infra-pods` pod (`bg-monitor-agent-0`) credited toward cluster-wide `cpu`/`memory` saturation.

**Must Not Happen:**
- ❌ `infra-pods` namespace anonymized (or listed in the dictionary), or `Initial Non-Kueue Running Pods: 0` in Chamber B.
- ❌ Plaintext leakage of `rf-tpu-tas`, `rf-cpu-gen4`, `cq-vision-tas`, `cq-cpu-etl`, `lq-vision-jobs`, `lq-etl-jobs`, `tenant-vision-tas`, `tenant-cpu-batch`, `tas-7level-tree`, `kwok-node-`, `pg-t0-vision-0`, `bg-monitor-agent-0`, `vis-train-0`, `vis-train-1`, `etl-batch-0`, `rj-vit-trainer`, `maya-vision`, `vision-lab`, `foundation-vit-v3`, `liam-data`, `data-platform`, or `clickstream-etl`.
- ❌ Chamber B `cq-cpu-etl` or `cq-vision-tas` failing admission due to `ResourceFlavor` mismatch or stripped `pool-hw` node label.
- ❌ `vis-train-1` admitting concurrently with `pg-t0-vision-0` (`wait < 3s`) due to `t0` `PodGroup` `topologyAssignment` / `podSetAssignments[].flavors` mismatch.

### Anonymization Round-Trip Verification

Follow the 4-step workflow in [`../AGENTS.md`](../AGENTS.md#3-anonymization-round-trip-protocol-st96st101). Run Chamber A with `--no-skip-initial-offset`, `--scrape-full-anonymization`, and `--scrape-dictionary-file`, verify zero plaintext leaks while `infra-pods` stays plaintext, then replay the anonymized trace in a separate fresh Chamber B (`--port 16597`):

```bash
# 1. Chamber A: scrape with --scrape-full-anonymization + dictionary:
rm -rf /tmp/st97-anon /tmp/st97-dict.txt
./bin/kueue-optimizer testrunner testscenarios/self-tests/st97-full-anonymization-dual-flavor-tas-t0 \
  --no-skip-initial-offset \
  --namespace kueue-optimizer-chamber-st97 --port 16497 \
  --scrape-output-dir /tmp/st97-anon --scrape-full-anonymization \
  --scrape-dictionary-file /tmp/st97-dict.txt | tee /tmp/st97-orig.log

# 2. Verify zero plaintext leaks, per-node unmanaged aggregate in 'infra-pods', anonymized flavors/nodes/topology, and dictionary:
( set -euo pipefail
  for tok in rf-tpu-tas rf-cpu-gen4 cq-vision-tas cq-cpu-etl \
    lq-vision-jobs lq-etl-jobs tenant-vision-tas tenant-cpu-batch \
    tas-7level-tree kwok-node- pg-t0-vision-0 bg-monitor-agent-0 \
    vis-train-0 vis-train-1 etl-batch-0 rj-vit-trainer maya-vision \
    vision-lab foundation-vit-v3 liam-data data-platform clickstream-etl; do
    if grep -Fq "$tok" /tmp/st97-anon/infra.json /tmp/st97-anon/workflows.json /tmp/st97-anon/execution-time.json; then
      echo "ERROR: plaintext leak found: $tok" >&2; exit 1
    fi
  done
  jq -se '
    ([.[] | select(.eventType=="New" and .payload.kind=="Node") | .payload.metadata.name]) as $nodes |
    any(.[] | select(.eventType=="New" and .payload.kind=="Pod" and .payload.namespace=="infra-pods") | .payload;
      .aggregatedPodCount == 1 and (.placement as $p | ($nodes | index($p)) != null) and .name == ("unmanaged-pods-" + .placement))
  ' /tmp/st97-anon/infra.json > /dev/null
  for orig in rf-tpu-tas rf-cpu-gen4 cq-vision-tas cq-cpu-etl \
    tenant-vision-tas tas-7level-tree kwok-node-0 kwok-node-7; do
    awk -v want="$orig" '$2 == want { found=1 } END { exit !found }' /tmp/st97-dict.txt
  done
  awk '$2 == "infra-pods" || $2 == "bg-monitor-agent-0" { bad=1 } END { exit bad }' /tmp/st97-dict.txt
  echo "OK: 0 leaks; infra-pods unmanaged-pods-* aggregate verified; dictionary has $(wc -l < /tmp/st97-dict.txt) mappings."
)

# 3. Chamber B: dry-run and replay in an isolated chamber:
./bin/kueue-optimizer testrunner /tmp/st97-anon --no-skip-initial-offset --dry-run
./bin/kueue-optimizer testrunner /tmp/st97-anon --no-skip-initial-offset --namespace kueue-optimizer-chamber-st97-anon --port 16597 | tee /tmp/st97-anon.log
```
