# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Categories 4–7 (`mk16`–`mk30`) of the 30-scenario MultiKueue Self-Test Suite.

Covers:
- Category 4 (`mk16`–`mk19`): Management-Level Preemption (intra-CQ, Cohort reclaim, seniority)
- Category 5 (`mk20`–`mk23`): TAS vs. No-TAS in MultiKueue (7-level racks, heterogeneous pools, preferred vs required)
- Category 6 (`mk24`–`mk26`): Fair Sharing at Management & Fleet Level (PBS 50/50, 3:1 + AFS)
- Category 7 (`mk27`–`mk30`): Total Worker Outage, Node Failure + Accelerated `waitForPodsReady`, & Full-Stack Scraper
"""

from __future__ import annotations

from mk_helpers import (
    DEFAULT_AC_NAME,
    DEFAULT_CQ,
    FAIR_SHARING_STRATEGIES,
    RACK_LEVEL,
    ZERO_QUOTA,
    ClusterEvents,
    MultiKueueScenarioSpec,
    add_manager_base_infra,
    add_node_failure,
    add_scheduled_workflow,
    add_standard_manager_infra,
    add_standard_worker_infra,
    add_t0_multikueue_workload,
    add_worker_base_infra,
    make_admission_check,
    make_cluster_queue,
    make_cohort,
    make_configuration,
    make_flavor,
    make_local_queue,
    make_multikueue_cluster,
    make_multikueue_config,
    make_namespace,
    make_priority_class,
    make_topology,
    new_clusters,
    node_quota,
)

# =============================================================================
# CATEGORY 4 (mk16 - mk19): Management-Level Preemption
# =============================================================================


def _build_mgr_preempt_twin(within_cq: str) -> tuple[ClusterEvents, dict[str, ClusterEvents]]:
    """Shared mk16/mk17 traffic; the twins differ only in the management `withinClusterQueue` policy."""
    m, wk = new_clusters(2)
    pcs = [("p-low", 100), ("p-high", 300)]
    add_standard_manager_infra(m, wk, tpu_quota=32, within_cq=within_cq, priority_classes=pcs)
    for w in wk.values():
        add_standard_worker_infra(w, num_nodes=4, priority_classes=pcs)
    for i in range(8):
        add_scheduled_workflow(m, name=f"mgr-low-{i:02d}", arrival_sec=0.0, duration_sec=16.0, prio="p-low")
    for i in range(4):
        add_scheduled_workflow(m, name=f"mgr-high-{i:02d}", arrival_sec=4.0, duration_sec=8.0, prio="p-high")
    return m, wk


def _mk16() -> MultiKueueScenarioSpec:
    """mk16: Management Preemption Disabled Control."""
    m, wk = _build_mgr_preempt_twin("Never")
    return MultiKueueScenarioSpec(
        scenario_id="mk16",
        slug="mgr-preempt-2w-disabled-control",
        category="4. Management-Level Preemption",
        title="Management Preemption Disabled Control (`withinClusterQueue: Never` — Twin of mk17)",
        feature_focus="Baseline control where management `withinClusterQueue: Never` protects `8` running `p-low` MultiKueue workloads across `2` workers while `4` `p-high` challengers queue `~12s`",
        setup_summary="2 workers (`4n × 4 TPU` each = `32 TPUs`). Management `cq-mk` (`32 TPUs`, `withinClusterQueue: Never`). At `t=0s`, `8` `p-low (100)` `JobSet`s (`16s`) saturate `32/32` TPUs. At `t=4s`, `4` `p-high (300)` `JobSet`s (`8s`) arrive on management.",
        expected_behavior="Zero evictions occur on either management or workers; `p-high` waits `~12s` until `t=16s`, and all `12/12` finish cleanly.",
        expected_metrics=[
            "`Management Evictions (4b)`: `0`.",
            "`Manager Admission Wait (3d)`: `p-high` waits `~11s–14s`.",
            "`Completions`: `12/12` finished across workers.",
        ],
        must_not_happen=["Any management or worker eviction when `withinClusterQueue: Never`."],
        paired_with="mk17",
        management=m,
        workers=wk,
    )


def _mk17() -> MultiKueueScenarioSpec:
    """mk17: Active Management Intra-CQ Priority Preemption."""
    m, wk = _build_mgr_preempt_twin("LowerPriority")
    return MultiKueueScenarioSpec(
        scenario_id="mk17",
        slug="mgr-preempt-2w-intra-cq-priority",
        category="4. Management-Level Preemption",
        title="Management Intra-CQ Priority Preemption & Remote Worker Cleanup (`LowerPriority` — Twin of mk16)",
        feature_focus="Management `withinClusterQueue: LowerPriority` preempts `4` running `p-low` workloads on management (`InClusterQueue = 4`), garbage-collects their remote worker objects, admits `4` `p-high` immediately, and re-admits all `4` victims",
        setup_summary="Identical to `mk16` except Management `cq-mk` sets `withinClusterQueue: LowerPriority` (`workers` keep `withinClusterQueue: Never`).",
        expected_behavior="At `t=4s`, Management Kueue preempts `4` `p-low` workloads (`4` `InClusterQueue` evictions on management), deletes their remote `JobSet`/`Workload` pairs on `worker-01`/`worker-02`, runs all `4` `p-high` jobs immediately (`wait < 3s`), then re-admits the `4` `p-low` victims after `p-high` completes (`12/12` total completions).",
        expected_metrics=[
            "`Management Evictions (4b)`: **`4` `InClusterQueue` preemptions** (contrasting with `0` in `mk16`).",
            "`Manager Admission Wait (3d)`: `p-high` `AVG < 3.0s` (vs. `~12s` in `mk16`).",
            "`Completions`: All `12/12` complete.",
        ],
        must_not_happen=["Orphaned `p-low` Pods left running on workers after management preemption."],
        paired_with="mk16",
        management=m,
        workers=wk,
    )


def _mk18() -> MultiKueueScenarioSpec:
    """mk18: Management Cohort Borrow + Reclaim of t0 MultiKueue Workloads Across 3 Workers."""
    m, wk = new_clusters(3)
    pcs = [("p-std", 100)]
    # Explicitly disable Fair Sharing on management so Cohort reclamation exercises pure InCohortReclamation.
    add_manager_base_infra(m, wk, priority_classes=pcs, config_obj=make_configuration(fair_sharing_strategies=None))
    m.add_infra(
        make_cohort("mgr-cohort"),
        *[
            make_cluster_queue(
                cq, **node_quota(6), cohort_name="mgr-cohort", reclaim_within_cohort="Any",
                admission_checks=[DEFAULT_AC_NAME],
            )
            for cq in ("cq-team-a", "cq-team-b")
        ],
        make_local_queue("lq-team-a", "cq-team-a"),
        make_local_queue("lq-team-b", "cq-team-b"),
    )
    for w in wk.values():
        add_worker_base_infra(w, num_nodes=4, priority_classes=pcs)
        w.add_infra(
            make_cohort("wrk-cohort"),
            *[make_cluster_queue(cq, **node_quota(2), cohort_name="wrk-cohort") for cq in ("cq-team-a", "cq-team-b")],
            make_local_queue("lq-team-a", "cq-team-a"),
            make_local_queue("lq-team-b", "cq-team-b"),
        )
    # t0: team-a holds 48/48 TPUs across 3 workers (borrowing all 24 TPUs of team-b quota).
    workers = list(wk.values())
    for idx in range(12):
        w_idx, n_idx = divmod(idx, 4)
        add_t0_multikueue_workload(
            m, workers[w_idx], name=f"init-a-{idx:02d}", remaining_sec=16.0, lq="lq-team-a", cq="cq-team-a",
            nodes=[n_idx], prio="p-std", prio_val=100,
        )
    for j in range(4):
        add_scheduled_workflow(
            m, name=f"arr-b-{j:02d}", arrival_sec=3.0, duration_sec=8.0,
            lq="lq-team-b", cq="cq-team-b", prio="p-std",
        )
    return MultiKueueScenarioSpec(
        scenario_id="mk18",
        slug="mgr-preempt-3w-cohort-borrow-reclaim-t0",
        category="4. Management-Level Preemption",
        title="Management Cohort Reclaim of Borrowing `t0` MultiKueue Workloads Across 3 Workers",
        feature_focus="Management `Cohort` (`fairSharing` disabled via `Configuration`) enables `cq-team-a` to borrow `24` nominal TPUs across `3` workers at `t0`, then `cq-team-b` arrivals reclaim nominal quota (`InCohortReclamation = 4` on management)",
        setup_summary="3 workers (`48 TPUs`). Management `Configuration` omits `fairSharing` (Classical Preemption) with `mgr-cohort` (`cq-team-a` nominal `24`, `cq-team-b` nominal `24`, `reclaimWithinCohort: Any`). At `t0`, `cq-team-a` runs `12` `t0` MultiKueue `JobSet`s (`48/48` TPUs, `remaining=16s`). At `t=3s`, `cq-team-b` submits `4` `4-TPU` `JobSet`s (`8s`).",
        expected_behavior="Management immediately triggers `InCohortReclamation` (`4` evictions of `cq-team-a` `t0` workloads), deletes their remote worker pods, admits `cq-team-b` in `< 3s`, and re-admits all `4` evicted `t0` `JobSet`s once `cq-team-b` finishes (`16/16` total complete).",
        expected_metrics=[
            "`Management Evictions (4b)`: **`4` `InCohortReclamation` preemptions**.",
            "`Manager Admission Wait (3d)`: `cq-team-b` `AVG < 3.0s`.",
            "`Completions`: All `16/16` complete.",
        ],
        must_not_happen=["Cohort reclamation failing on `t0` MultiKueue workloads."],
        management=m,
        workers=wk,
    )


def _mk19() -> MultiKueueScenarioSpec:
    """mk19: Management Seniority Protection (LowerOrNewerEqualPriority) Across 4 Workers."""
    m, wk = new_clusters(4)
    pcs = [("p-eq", 100)]
    add_standard_manager_infra(m, wk, tpu_quota=64, within_cq="LowerOrNewerEqualPriority", priority_classes=pcs)
    for w in wk.values():
        add_standard_worker_infra(w, num_nodes=4, priority_classes=pcs)
    # 12 long t0 incumbents (48 TPUs, remaining 18s) fill worker-01..03 completely;
    # 1 short t0 (4 TPUs, remaining 6s) sits on worker-04 node-00, leaving 3 nodes (12 TPUs) free on worker-04!
    # All 3 newer backfills land on worker-04 nodes 1..3, so preempting them after init-short-00 completes
    # immediately frees all 4 nodes (16 TPUs) on worker-04 for arr-older-big with zero AdmissionCheck stall.
    workers = list(wk.values())
    for idx in range(12):
        w_idx, n_idx = divmod(idx, 4)
        add_t0_multikueue_workload(
            m, workers[w_idx], name=f"init-long-{idx:02d}", remaining_sec=18.0, nodes=[n_idx],
            prio="p-eq", prio_val=100, admitted_before_t0_sec=10.0,
        )
    add_t0_multikueue_workload(
        m, wk["worker-04"], name="init-short-00", remaining_sec=6.0, nodes=[0],
        prio="p-eq", prio_val=100, admitted_before_t0_sec=10.0,
    )
    # At t=1s: arr-older-big (4 pods = 16 TPUs -> cannot fit in 12 free TPUs!) arrives and waits.
    add_scheduled_workflow(m, name="arr-older-big", arrival_sec=1.0, duration_sec=10.0, num_pods=4, prio="p-eq")
    # At t=3s (>= 2s later to guarantee a strictly newer creationTimestamp): 3 small jobs backfill worker-04 nodes 1..3.
    for idx in range(3):
        add_scheduled_workflow(
            m, name=f"arr-newer-small-{idx}", arrival_sec=3.0, duration_sec=12.0, num_pods=1, prio="p-eq"
        )
    return MultiKueueScenarioSpec(
        scenario_id="mk19",
        slug="mgr-preempt-4w-seniority-lower-or-newer",
        category="4. Management-Level Preemption",
        title="Management Seniority Preemption Protecting `t0` Incumbents (`LowerOrNewerEqualPriority`, 4 Workers)",
        feature_focus="Management `withinClusterQueue: LowerOrNewerEqualPriority` across `4` workers protects all `12` older `t0` MultiKueue incumbents while preempting `3` newer `t=3s` equal-priority backfills on `worker-04` so `arr-older-big` (`t=1s`) admits immediately without stalling",
        setup_summary="4 workers (`4n × 4 TPU` each = `64 TPUs`). `t0`: `12` long (`18s`) `p-eq (100)` `JobSet`s fill `worker-01..03` (`48 TPUs`) and `1` short (`6s`) `init-short-00` sits on `worker-04` (`52 TPUs` total, `12` free on `worker-04`). At `t=1s`, `arr-older-big` (`16 TPUs`) arrives; at `t=3s` (`+2s`), `3` `arr-newer-small-*` (`4 TPUs` each) backfill `worker-04` (`64/64`). At `t=6s`, `init-short-00` finishes on `worker-04`.",
        expected_behavior="When `init-short-00` finishes at `t=6s` on `worker-04`, `arr-older-big` (`t=1s`) preempts all `3` newer `arr-newer-small-*` (`NewerEqualPriority`, `3` evictions) without touching any `init-long-*` `t0` incumbent (`0` `t0` evictions), immediately freeing all `4` nodes (`16 TPUs`) of `worker-04` so `arr-older-big` admits cleanly with zero `AdmissionCheck=Pending` stall (`17/17` complete).",
        expected_metrics=[
            "`Management Evictions (4b)`: **`3` `NewerEqualPriority` evictions** (only `arr-newer-small-*`; strictly `0` `init-long-*` `t0` evictions).",
            "`Manager AdmissionCheck Wait`: `arr-older-big` dispatches onto freed `worker-04` without waiting for `t=18s` `init-long-*` completion.",
            "`Completions`: All `17/17` complete.",
        ],
        must_not_happen=[
            "Any `init-long-*` `t0` MultiKueue workload preempted by an equal-priority newcomer.",
            "`arr-older-big` stalling `~12s+` in `AdmissionCheck=Pending` after preempting `arr-newer-small-*`.",
        ],
        management=m,
        workers=wk,
    )


# =============================================================================
# CATEGORY 5 (mk20 - mk23): TAS vs No-TAS in MultiKueue
# =============================================================================


def _build_tas_twin(with_tas: bool) -> tuple[ClusterEvents, dict[str, ClusterEvents]]:
    """Shared mk20/mk21 traffic; the twins differ only in whether the fleet and workloads use TAS."""
    m, wk = new_clusters(2)
    pcs = [("p-high", 300), ("p-low", 100)]
    rack_level = RACK_LEVEL if with_tas else None
    add_standard_manager_infra(m, wk, tpu_quota=64, with_topology=with_tas, priority_classes=pcs)
    for w in wk.values():
        add_standard_worker_infra(w, num_nodes=8, with_topology=with_tas, priority_classes=pcs)
    # Pre-fragment BOTH racks on BOTH workers with 1 x 4-TPU t0 job in Rack 0 (node-00) & Rack 1 (node-04)!
    # That leaves 3+3 = 6 free nodes per worker (24 TPUs/worker, 48 TPUs fleet), but ZERO intact 4-node racks
    # until t=12s!
    for w in wk.values():
        for rack_i, n_idx in [(0, 0), (1, 4)]:
            add_t0_multikueue_workload(
                m, w, name=f"frag-{w.short_name}-r{rack_i}", remaining_sec=12.0, nodes=[n_idx],
                prio="p-high", prio_val=300, tas_required_level=rack_level,
            )
    # At t=1s: 4-pod (16-TPU) JobSet arrives!
    add_scheduled_workflow(
        m, name="arr-rack-4n", arrival_sec=1.0, duration_sec=8.0, num_pods=4, prio="p-low",
        tas_required_level=rack_level,
    )
    return m, wk


def _mk20() -> MultiKueueScenarioSpec:
    """mk20: No-TAS Control (Cross-Rack Quota Packing)."""
    m, wk = _build_tas_twin(with_tas=False)
    return MultiKueueScenarioSpec(
        scenario_id="mk20",
        slug="tas-2w-notas-quota-only-control",
        category="5. TAS vs. No-TAS in MultiKueue",
        title="MultiKueue No-TAS Quota-Only Control (`arr-rack-4n` Packs Immediately — Twin of mk21)",
        feature_focus="Baseline No-TAS control: without `Topology`, `arr-rack-4n` (`16 TPUs`) admits immediately across fragmented nodes (`< 3s` wait) on a `2`-worker fleet",
        setup_summary="2 workers (`8n × 4 TPU` each = `64 TPUs`), NO `Topology`. `t0`: `4` single-node `JobSet`s occupy `1` node in each half (`16/64` TPUs used, `12s` remaining). `t=1s`: `arr-rack-4n` (`4` pods = `16 TPUs`, `8s`) arrives without topology constraints.",
        expected_behavior="Because No-TAS only checks quota, `arr-rack-4n` packs immediately (`wait < 3s`) onto `3+1` free nodes on one worker; all `5/5` complete.",
        expected_metrics=[
            "`Manager Wait Time`: `p-low` (`arr-rack-4n`) admits immediately (`< 3s`).",
            "`Completions`: `5/5` finish.",
        ],
        must_not_happen=["`arr-rack-4n` waiting `~11s` without TAS constraints."],
        paired_with="mk21",
        management=m,
        workers=wk,
    )


def _mk21() -> MultiKueueScenarioSpec:
    """mk21: 7-Level TAS Rack Packing Twin of mk20."""
    m, wk = _build_tas_twin(with_tas=True)
    return MultiKueueScenarioSpec(
        scenario_id="mk21",
        slug="tas-2w-7level-rack-packing",
        category="5. TAS vs. No-TAS in MultiKueue",
        title="MultiKueue 7-Level TAS Rack Contiguity Constraint (Twin of mk20)",
        feature_focus="7-level TAS across Management + `2` workers (`DelayedTopologyRequest`) blocks `arr-rack-4n` (`podset-required-topology: 2x2x4-id`) `~11s` until a `4`-node rack frees completely",
        setup_summary="Identical fragmented `t0` occupancy (`2` racks × `4` nodes per worker, `1` node busy per rack for `12s`) as `mk20`, adding 7-level `Topology` on management & workers plus `podset-required-topology: cloud.google.com/gke-tpu-partition-2x2x4-id`.",
        expected_behavior="Even though `48/64` TPUs are free across the fleet (`24` per worker), neither worker has `4` free contiguous nodes in a single rack. MultiKueue workers reject/queue `arr-rack-4n` for `~11s` until `frag-*` completes at `t=12s`, then admit onto an intact `4`-node rack.",
        expected_metrics=[
            "`Manager Wait Time`: `p-low` wait jumps from `< 3s` (`mk20`) to **`~10s–13s`**.",
            "`cluster-scraper`: Preserves `Topology` CR and `podSetAssignments[].topologyAssignment` on `t0` and arriving TAS workloads.",
            "`Completions`: `5/5` complete.",
        ],
        must_not_happen=["`arr-rack-4n` admitting at `t=1s` across two split racks (`node-01..03 + node-05`)."],
        paired_with="mk20",
        management=m,
        workers=wk,
    )


def _mk22() -> MultiKueueScenarioSpec:
    """mk22: Mixed TAS Workers (worker-01..02) + No-TAS Worker (worker-03) in One Federation."""
    m, wk = new_clusters(3)
    pcs = [("p-std", 100)]
    m.add_infra(
        make_namespace(),
        make_topology(),
        make_flavor("rf-tas", with_topology=True, accel_label="tpu-tas"),
        make_flavor("rf-notas", accel_label="tpu-notas"),
        make_priority_class("p-std", 100),
        *[make_multikueue_cluster(wn) for wn in wk],
        make_multikueue_config("mkcfg-tas", ["worker-01", "worker-02"]),
        make_multikueue_config("mkcfg-notas", ["worker-03"]),
        make_admission_check("ac-tas", "mkcfg-tas"),
        make_admission_check("ac-notas", "mkcfg-notas"),
        make_cluster_queue("cq-tas", tpu_quota=32, flavor_name="rf-tas", admission_checks=["ac-tas"]),
        make_cluster_queue("cq-notas", tpu_quota=16, flavor_name="rf-notas", admission_checks=["ac-notas"]),
        make_local_queue("lq-tas", "cq-tas"),
        make_local_queue("lq-notas", "cq-notas"),
    )
    for wn in ["worker-01", "worker-02"]:
        add_standard_worker_infra(
            wk[wn], num_nodes=4, with_topology=True, flavor_name="rf-tas", accel_label="tpu-tas",
            cq_name="cq-tas", lq_name="lq-tas", priority_classes=pcs,
        )
    add_standard_worker_infra(
        wk["worker-03"], num_nodes=4, with_topology=False, flavor_name="rf-notas", accel_label="tpu-notas",
        cq_name="cq-notas", lq_name="lq-notas", priority_classes=pcs,
    )
    for i in range(4):
        add_scheduled_workflow(
            m, name=f"js-tas-{i}", arrival_sec=0.0, duration_sec=8.0,
            lq="lq-tas", cq="cq-tas", num_pods=2, prio="p-std", accel_label="tpu-tas",
            tas_required_level=RACK_LEVEL,
        )
    for i in range(4):
        add_scheduled_workflow(
            m, name=f"js-notas-{i}", arrival_sec=0.0, duration_sec=8.0,
            lq="lq-notas", cq="cq-notas", num_pods=1, prio="p-std", accel_label="tpu-notas",
        )
    return MultiKueueScenarioSpec(
        scenario_id="mk22",
        slug="tas-3w-heterogeneous-tas-and-notas-pools",
        category="5. TAS vs. No-TAS in MultiKueue",
        title="Heterogeneous Federation: 2 TAS Worker Clusters + 1 No-TAS Worker Cluster",
        feature_focus="Separate `ResourceFlavor` (`rf-tas` vs `rf-notas`), `AdmissionCheck`, and `MultiKueueConfig` pools routing TAS jobs strictly to `worker-01`/`02` and No-TAS jobs strictly to `worker-03`",
        setup_summary="3 workers (`worker-01`, `worker-02` = 7-level TAS `tpu-tas`, `worker-03` = No-TAS `tpu-notas`). `4` 2-pod TAS `JobSet`s target `lq-tas`; `4` 1-pod No-TAS `JobSet`s target `lq-notas`.",
        expected_behavior="`worker-01` + `worker-02` admit the `4` TAS jobs (`topologyAssignment` populated), `worker-03` admits all `4` No-TAS jobs (`8/8` total finish, `0` cross-flavor errors).",
        expected_metrics=[
            "`Dispatch Table`: `worker-01 + worker-02 == 4` (TAS) and `worker-03 == 4` (No-TAS).",
            "`Completions`: `8/8` finish.",
        ],
        must_not_happen=["TAS job dispatched to No-TAS `worker-03` or vice versa."],
        management=m,
        workers=wk,
    )


def _mk23() -> MultiKueueScenarioSpec:
    """mk23: 4 TAS Workers with Fragmented t0 — preferred vs required topology."""
    m, wk = new_clusters(4)
    pcs = [("p-req", 300), ("p-pref", 200), ("p-bg", 100)]
    add_standard_manager_infra(m, wk, tpu_quota=128, with_topology=True, priority_classes=pcs)
    for w in wk.values():
        add_standard_worker_infra(w, num_nodes=8, with_topology=True, priority_classes=pcs)
    # worker-01..03 have 1 node busy in Rack 0 AND 1 node busy in Rack 1 (no full rack!).
    for wn in ["worker-01", "worker-02", "worker-03"]:
        for r_i, n_idx in [(0, 0), (1, 4)]:
            add_t0_multikueue_workload(
                m, wk[wn], name=f"t0-{wk[wn].short_name}-r{r_i}", remaining_sec=14.0, nodes=[n_idx],
                prio="p-bg", prio_val=100, tas_required_level=RACK_LEVEL,
            )
    # worker-04 has ONLY Rack 0 occupied (nodes 00..03), leaving Rack 1 (nodes 04..07) 100% intact!
    add_t0_multikueue_workload(
        m, wk["worker-04"], name="t0-w4-r0-full", remaining_sec=14.0, nodes=range(4),
        prio="p-bg", prio_val=100, tas_required_level=RACK_LEVEL,
    )
    add_scheduled_workflow(
        m, name="arr-req-rack", arrival_sec=1.0, duration_sec=8.0, num_pods=4, prio="p-req",
        tas_required_level=RACK_LEVEL,
    )
    add_scheduled_workflow(
        m, name="arr-pref-rack", arrival_sec=2.0, duration_sec=8.0, num_pods=4, prio="p-pref",
        tas_preferred_level=RACK_LEVEL,
    )
    return MultiKueueScenarioSpec(
        scenario_id="mk23",
        slug="tas-4w-fragmented-t0-preferred-vs-required",
        category="5. TAS vs. No-TAS in MultiKueue",
        title="4-Worker Fragmented `t0` TAS: `required` Lands on Intact Rack (`worker-04`) While `preferred` Falls Back",
        feature_focus="With `worker-01..03` rack-fragmented and only `worker-04` holding an intact `4`-node rack at `t0`, `arr-req-rack` targets `worker-04` immediately (`< 3s`) and `arr-pref-rack` (`podset-preferred-topology`) degrades gracefully to split-rack on `worker-01..03`",
        setup_summary="4 TAS workers (`8n × 4 TPU` each = `128 TPUs`). `t0`: `worker-01..03` each hold `1` node in Rack 0 + `1` node in Rack 1; `worker-04` holds Rack 0 (`4` nodes) leaving Rack 1 free (`14s`). Arrivals: `arr-req-rack` (`podset-required-topology: 2x2x4`, `t=1s`) and `arr-pref-rack` (`podset-preferred-topology: 2x2x4`, `t=2s`).",
        expected_behavior="`arr-req-rack` immediately finds `worker-04` Rack 1 (`wait < 3s`), and `arr-pref-rack` falls back to `3+1` cross-rack placement on one of `worker-01..03` without waiting `14s` (`9/9` complete).",
        expected_metrics=[
            "`Manager Wait Time`: Both `p-req` and `p-pref` admit immediately (`< 3s` wait).",
            "`Completions`: All `9/9` complete (`7 t0 + 2 arrivals`).",
        ],
        must_not_happen=["`arr-req-rack` stalling behind fragmented `worker-01..03` instead of choosing `worker-04`."],
        management=m,
        workers=wk,
    )


# =============================================================================
# CATEGORY 6 (mk24 - mk26): Fair Sharing at Management & Fleet Level
# =============================================================================


def _build_mgr_fs_twin(enable_fs: bool) -> tuple[ClusterEvents, dict[str, ClusterEvents]]:
    """Shared mk24/mk25 traffic; the twins differ only in whether management `Configuration` enables fairSharing."""
    m, wk = new_clusters(2)
    pcs = [("p-greedy", 200), ("p-victim", 300)]
    cfg = make_configuration(fair_sharing_strategies=FAIR_SHARING_STRATEGIES if enable_fs else None)
    add_manager_base_infra(m, wk, priority_classes=pcs, config_obj=cfg)
    m.add_infra(
        make_cohort("mgr-fs-cohort", tpu_quota=32, cpu_quota=256, mem_gi_quota=1024),
        *[
            make_cluster_queue(
                cq, **ZERO_QUOTA, cohort_name="mgr-fs-cohort", reclaim_within_cohort="Any", fair_sharing_weight="1",
                admission_checks=[DEFAULT_AC_NAME],
            )
            for cq in ("cq-greedy", "cq-victim")
        ],
        make_local_queue("lq-greedy", "cq-greedy"),
        make_local_queue("lq-victim", "cq-victim"),
    )
    for w in wk.values():
        add_worker_base_infra(w, num_nodes=4, priority_classes=pcs)
        w.add_infra(
            make_cohort("wrk-fs-cohort", **node_quota(4)),
            *[make_cluster_queue(cq, **ZERO_QUOTA, cohort_name="wrk-fs-cohort") for cq in ("cq-greedy", "cq-victim")],
            make_local_queue("lq-greedy", "cq-greedy"),
            make_local_queue("lq-victim", "cq-victim"),
        )
    # t0: cq-greedy monopolizes all 32 TPUs across worker-01 & worker-02!
    workers = list(wk.values())
    for idx in range(8):
        w_idx, n_idx = divmod(idx, 4)
        add_t0_multikueue_workload(
            m, workers[w_idx], name=f"init-greedy-{idx:02d}", remaining_sec=18.0, lq="lq-greedy", cq="cq-greedy",
            nodes=[n_idx], prio="p-greedy", prio_val=200,
        )
    for j in range(4):
        add_scheduled_workflow(
            m, name=f"arr-victim-{j:02d}", arrival_sec=3.0, duration_sec=8.0,
            lq="lq-victim", cq="cq-victim", prio="p-victim",
        )
    return m, wk


def _mk24() -> MultiKueueScenarioSpec:
    """mk24: Management Fair Sharing Disabled Control."""
    m, wk = _build_mgr_fs_twin(enable_fs=False)
    return MultiKueueScenarioSpec(
        scenario_id="mk24",
        slug="fairshare-2w-disabled-monopolization-control",
        category="6. Fair Sharing at Management & Fleet Level",
        title="Management Fair Sharing Disabled Control (`nominalQuota: 0` Classical Preemption — Twin of mk25)",
        feature_focus="Management `Configuration` omits `fairSharing`: under Classical Preemption with `nominalQuota: 0`, greedy `t0` monopolizer holds `32/32` fleet TPUs while `cq-victim` starves `~15s` (`0` evictions)",
        setup_summary="2 workers (`32 TPUs`), Cohort `mgr-fs-cohort (32 TPUs)`, `cq-greedy (nominal: 0)` and `cq-victim (nominal: 0)`. At `t0`, `cq-greedy` holds all `32/32` TPUs (`18s` remaining). At `t=3s`, `cq-victim` submits `4` `4-TPU` jobs (`8s`).",
        expected_behavior="Because global Fair Sharing is disabled and `cq-victim` has `nominalQuota: 0`, Classical Preemption issues `0` evictions; `cq-victim` waits `~15s` until `t=18s` (`12/12` complete).",
        expected_metrics=[
            "`Management Evictions (4b)`: Strictly **`0`**.",
            "`Manager Wait Time`: `p-victim` waits `~14s–17s`.",
        ],
        must_not_happen=["Any `FairSharing` eviction when `fairSharing` is omitted in Management `Configuration`."],
        paired_with="mk25",
        management=m,
        workers=wk,
    )


def _mk25() -> MultiKueueScenarioSpec:
    """mk25: Management Fair Sharing 50/50 Fleet Rebalance."""
    m, wk = _build_mgr_fs_twin(enable_fs=True)
    return MultiKueueScenarioSpec(
        scenario_id="mk25",
        slug="fairshare-2w-pbs-50-50-rebalance",
        category="6. Fair Sharing at Management & Fleet Level",
        title="Management Preemption-Based Fair Sharing `50/50` Fleet Rebalance Across 2 Workers (Twin of mk24)",
        feature_focus="Management `Configuration.fairSharing` rebalances `32` fleet TPUs `50/50` at `t=3s` by evicting `4` greedy `t0` MultiKueue workloads across the `2` workers (`FairSharing = 4`)",
        setup_summary="Identical cluster, `t0` MultiKueue greedy monopolization (`32/32` TPUs), and `cq-victim` arrivals as `mk24`, with Management `Configuration` enabling `fairSharing`.",
        expected_behavior="At `t=3s`, Management Kueue triggers **`4` `FairSharing` preemptions** against `cq-greedy` `t0` workloads across `worker-01`/`worker-02`, admits all `4` `cq-victim` jobs immediately (`< 3s` wait -> `50/50` share = `16/16` TPUs), and re-admits the `4` evicted `cq-greedy` jobs once `cq-victim` completes (`12/12` complete).",
        expected_metrics=[
            "`Management Evictions (4b)`: **`4` `FairSharing` preemptions** (vs. `0` in `mk24`).",
            "`Manager Wait Time`: `p-victim` drops from `~15s` (`mk24`) to **`< 3.0s`**.",
        ],
        must_not_happen=["`cq-victim` starving behind `cq-greedy` `t0` workloads."],
        paired_with="mk24",
        management=m,
        workers=wk,
    )


def _mk26() -> MultiKueueScenarioSpec:
    """mk26: Asymmetric 3:1 Fair Sharing + AdmissionFairSharing Across 3 Workers."""
    m, wk = new_clusters(3)
    pcs = [("p-silver", 100), ("p-gold-a", 200), ("p-gold-b", 200)]
    cfg = make_configuration(
        fair_sharing_strategies=FAIR_SHARING_STRATEGIES,
        admission_fair_sharing={
            "usageHalfLifeTime": "20s",
            "usageSamplingInterval": "1s",
            "resourceWeights": {"cpu": 0, "memory": 0, "google.com/tpu": 1},
        },
    )
    add_manager_base_infra(m, wk, priority_classes=pcs, config_obj=cfg)
    m.add_infra(
        make_cohort("mgr-3to1", **node_quota(12)),
        make_cluster_queue(
            "cq-gold", **ZERO_QUOTA, cohort_name="mgr-3to1", reclaim_within_cohort="Any", fair_sharing_weight="3",
            admission_checks=[DEFAULT_AC_NAME], admission_mode="UsageBasedAdmissionFairSharing",
        ),
        make_cluster_queue(
            "cq-silver", **ZERO_QUOTA, cohort_name="mgr-3to1", reclaim_within_cohort="Any", fair_sharing_weight="1",
            admission_checks=[DEFAULT_AC_NAME],
        ),
        make_local_queue("lq-gold-a", "cq-gold", fair_sharing_weight="1"),
        make_local_queue("lq-gold-b", "cq-gold", fair_sharing_weight="1"),
        make_local_queue("lq-silver", "cq-silver"),
    )
    for w in wk.values():
        add_worker_base_infra(w, num_nodes=4, priority_classes=pcs)
        w.add_infra(
            make_cohort("wrk-3to1", **node_quota(4)),
            *[make_cluster_queue(cq, **ZERO_QUOTA, cohort_name="wrk-3to1") for cq in ("cq-gold", "cq-silver")],
            make_local_queue("lq-gold-a", "cq-gold"),
            make_local_queue("lq-gold-b", "cq-gold"),
            make_local_queue("lq-silver", "cq-silver"),
        )
    # t0: cq-silver occupies all 12 nodes across 3 workers (48 TPUs).
    workers = list(wk.values())
    for idx in range(12):
        w_idx, n_idx = divmod(idx, 4)
        add_t0_multikueue_workload(
            m, workers[w_idx], name=f"init-silver-{idx:02d}", remaining_sec=28.0, lq="lq-silver", cq="cq-silver",
            nodes=[n_idx], prio="p-silver", prio_val=100,
        )
    # At t=2s: lq-gold-a submits 18 x 4-TPU jobs (72 TPUs > cq-gold's 36-TPU 75% share):
    # 9 admit immediately in Wave 1 (evicting 9 of 12 cq-silver t0 jobs) and build AFS usage, while 9 stay queued.
    for j in range(18):
        add_scheduled_workflow(
            m, name=f"arr-gold-a-{j:02d}", arrival_sec=2.0, duration_sec=8.0,
            lq="lq-gold-a", cq="cq-gold", prio="p-gold-a",
        )
    # At t=5s: lq-gold-b (equal priority 200, 0 prior AFS usage) submits 4 x 4-TPU jobs while 9 older lq-gold-a
    # jobs are queued; UsageBasedAdmissionFairSharing orders lq-gold-b ahead of lq-gold-a's backlog in Wave 2.
    for j in range(4):
        add_scheduled_workflow(
            m, name=f"arr-gold-b-{j:02d}", arrival_sec=5.0, duration_sec=8.0,
            lq="lq-gold-b", cq="cq-gold", prio="p-gold-b",
        )
    return MultiKueueScenarioSpec(
        scenario_id="mk26",
        slug="fairshare-3w-asymmetric-3to1-and-afs",
        category="6. Fair Sharing at Management & Fleet Level",
        title="Management `3:1` Asymmetric Fair Sharing + `AdmissionFairSharing` Across 3 Workers",
        feature_focus="Combines `fairSharing.weight: 3 vs 1` (`cq-gold` claims `36/48 = 75%` fleet share by evicting `9` of `12` `cq-silver` `t0` workloads) with active `UsageBasedAdmissionFairSharing` queueing competition (`lq-gold-b` overtakes `lq-gold-a`'s older backlog in Wave 2)",
        setup_summary="3 workers (`48 TPUs`). Management `Configuration` enables `fairSharing` and `admissionFairSharing` (`20s` half-life, `1s` sampling, TPU weight `1`). `cq-gold (weight: 3)` uses `UsageBasedAdmissionFairSharing` across `lq-gold-a` / `lq-gold-b` (equal weight `1`, equal priority `200`); `cq-silver (weight: 1)` starts with `12/12` `t0` workloads (`48 TPUs`, `28s`). At `t=2s`, `lq-gold-a` submits `18` `4-TPU` (`8s`) jobs (`9` run in Wave 1, `9` queue); at `t=5s`, `lq-gold-b` submits `4` `4-TPU` (`8s`) jobs.",
        expected_behavior="Management `FairSharing` evicts **`9` of `12`** `cq-silver` `t0` workloads (`9` `FairSharing` evictions), giving `cq-gold` `36/48` TPUs (`75%`) in Wave 1 while `lq-gold-a` accumulates AFS usage. When Wave 1 finishes (`~t=10s` trace time / `~8s` wall after default `+2s` `--skip-initial-offset` jump), `UsageBasedAdmissionFairSharing` prioritizes zero-usage `lq-gold-b` ahead of `lq-gold-a`'s `9` older queued jobs, running all `4` `lq-gold-b` jobs in Wave 2 (`wait ≈ 5s–8s` vs. `lq-gold-a`'s Wave 3 tail `~16s`), and all `34/34` workloads finish cleanly.",
        expected_metrics=[
            "`Management Evictions (4b)`: **`9` `FairSharing` preemptions** (`3:1` asymmetric DRS split across `48` TPUs).",
            "`Manager Admission Wait (3d)`: `p-gold-b` (`lq-gold-b`, `t=5s`) overtakes `lq-gold-a`'s Wave-3 tail (`p-gold-b` `P90 < p-gold-a` `P90`, and `kueue_local_queue_admission_fair_sharing_usage` emitted for `lq-gold-a`).",
            "`Completions`: `34/34` finish (`12` `cq-silver` + `18` `lq-gold-a` + `4` `lq-gold-b`).",
        ],
        must_not_happen=[
            "`cq-gold` restricted to `50%` (`6` jobs) instead of `75%` (`9` jobs), or `Configuration.admissionFairSharing` rejected on chamber startup.",
            "`lq-gold-b` pushed strictly behind all `9` queued `lq-gold-a` jobs into Wave 3 (`p-gold-b` `P50 > 12s`, which would indicate FIFO fallback instead of AFS).",
        ],
        management=m,
        workers=wk,
    )


# =============================================================================
# CATEGORY 7 (mk27 - mk30): Worker Outages, Accelerated WFPR, & Scraper Stress
# =============================================================================


def _mk27() -> MultiKueueScenarioSpec:
    """mk27: Total Worker Cluster Outage -> workerLostTimeout Eviction + Cross-Worker Failover."""
    m, wk = new_clusters(3)
    pcs = [("p-std", 100)]
    cfg = make_configuration(multi_kueue={"workerLostTimeout": "20s", "gcInterval": "4s"})
    add_standard_manager_infra(m, wk, tpu_quota=48, priority_classes=pcs, config_obj=cfg)
    for w in wk.values():
        add_standard_worker_infra(w, num_nodes=4, priority_classes=pcs)
    # 4 t0 MultiKueue standalone Pods running on worker-01 (16/16 TPUs); worker-02 & worker-03 are idle!
    # Upstream kueue:main implements MultiKueueLocalStatusResetter + IsActive()=false specifically for standalone Pods
    # so permanent worker outage after SyncJob clears quota/status on Management and fails over cleanly.
    for i in range(4):
        add_t0_multikueue_workload(
            m, wk["worker-01"], name=f"init-w1-{i:02d}", remaining_sec=48.0, object_kind="Pod", nodes=[i],
            prio="p-std", prio_val=100,
        )
    # 2 healthy arrivals at t=1s (land on worker-02/03).
    for i in range(2):
        add_scheduled_workflow(m, name=f"arr-ok-{i:02d}", arrival_sec=1.0, duration_sec=8.0, prio="p-std")
    # At t=4s (wall = 1s at --speedup 4 with --no-skip-initial-offset): worker-01 experiences TOTAL CLUSTER OUTAGE!
    m.add_infra(make_multikueue_cluster("worker-01", outage=True), offset_sec=4.0, event_type="Update")
    return MultiKueueScenarioSpec(
        scenario_id="mk27",
        slug="failure-3w-total-worker-outage-failover",
        category="7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper",
        title="Total Worker Cluster Failure (`workerLostTimeout`) Eviction & MultiKueue Failover (3 Workers)",
        feature_focus="Total worker outage (`kwok-kube-apiserver` scaled to `0` on `worker-01`) triggers Management `MultiKueueCluster Active=False`, `workerLostTimeout` eviction (`AdmissionCheck`), and automatic failover of all `4` running `t0` `Pod` workloads (`MultiKueueLocalStatusResetter`) onto `worker-02`/`worker-03`",
        cmd_flags="--speedup 4 --no-skip-initial-offset",
        setup_summary="3 workers (`4n × 4 TPU` each = `48 TPUs`). Management `Configuration.multiKueue: {workerLostTimeout: 20s, gcInterval: 4s}` (`5s` / `1s` wall at `--speedup 4 --no-skip-initial-offset`). At `t0`, `4` `t0` MultiKueue standalone `Pod` workloads (`remaining=48s` / `12s` wall) run on `worker-01`; `2` peer `JobSet`s arrive at `t=1s` (`0.25s` wall, `8s` / `2s` wall). At `t=4s` (`1s` wall), `worker-01` suffers a total API-server outage.",
        expected_behavior="`worker-01` loses its API server at `wall=1s`. Management marks `worker-01` `Active=False (ClientConnectionFailed)`, waits `workerLostTimeout=5s` wall, evicts all `4` `worker-01` `Workload`s (`reason: AdmissionCheck`, `Admitting remote lost`), resets Management `Pod` status, and fails them over onto healthy `worker-02`/`worker-03` (`6/6` total finish cleanly). Note on GKE Dataplane V2: scaling `worker-01`'s `kwok-kube-apiserver` to `0` leaves a 0-endpoint `ClusterIP` that stalls Management's MultiKueue client TCP/watch connections for a `~45s` network floor before `ClientConnectionFailed` triggers (extending failover to `~48s` and `Eval Window` to `~60s` despite `workerLostTimeout=5s`).",
        expected_metrics=[
            "`Management Evictions (4b)`: **`4` `AdmissionCheck` evictions** when `worker-01` outage exceeds `workerLostTimeout` (note `~45s` GKE Dataplane V2 0-endpoint `ClusterIP` stall floor before failover fires).",
            "`Fleet Saturation (Section 5)`: Uses pre-outage `worker-01` node snapshot fallback without crashing.",
            "`Completions`: All `6/6` finish cleanly on `worker-02`/`worker-03`.",
        ],
        must_not_happen=[
            "Testrunner hanging indefinitely on dead `worker-01` API server or crashing during `multikueue_metrics_report`.",
            "`worker-01` workloads orphaned forever instead of failing over after `workerLostTimeout`.",
        ],
        management=m,
        workers=wk,
    )


def _mk28() -> MultiKueueScenarioSpec:
    """mk28: Worker Node Failure + Accelerated waitForPodsReady.recoveryTimeout Failover vs TAS Spare Hot-Swap."""
    m, wk = new_clusters(3)
    pcs = [("p-std", 100)]
    cfg_mgr = make_configuration(feature_gates={"TASFailedNodeReplacement": True})
    cfg_wrk = make_configuration(
        wait_for_pods_ready={
            "enable": True,
            "timeout": "96s",
            "recoveryTimeout": "72s",
            "blockAdmission": False,
            "requeuingStrategy": {
                "timestamp": "Eviction",
                "backoffLimitCount": 3,
                "backoffBaseSeconds": 2,
                "backoffMaxSeconds": 4,
            },
        },
        feature_gates={"TASFailedNodeReplacement": True, "TASFailedNodeReplacementFailFast": False},
    )
    add_standard_manager_infra(m, wk, tpu_quota=48, with_topology=True, priority_classes=pcs, config_obj=cfg_mgr)
    # Every worker has 4 nodes (1 rack):
    # - worker-01: ZERO spare nodes for its 4-pod full-rack t0 job!
    # - worker-02: HAS 1 spare node for its 3-pod t0 job!
    # - worker-03: idle target for failover when worker-01 fails a node!
    for w in wk.values():
        add_standard_worker_infra(w, num_nodes=4, with_topology=True, priority_classes=pcs, config_obj=cfg_wrk)
    # t0 on worker-01: 4-pod full-rack job (0 spare nodes on worker-01!)
    add_t0_multikueue_workload(
        m, wk["worker-01"], name="js-failover-w1", remaining_sec=104.0, nodes=range(4),
        prio="p-std", prio_val=100, tas_required_level=RACK_LEVEL,
    )
    # t0 on worker-02: 3-pod job (1 spare node w02-node-03 in Rack 0!)
    add_t0_multikueue_workload(
        m, wk["worker-02"], name="js-hotswap-w2", remaining_sec=104.0, nodes=range(3),
        prio="p-std", prio_val=100, tas_required_level=RACK_LEVEL,
    )
    # At t=4s (1s wall at 4x with --no-skip-initial-offset): BOTH w01-node-00 AND w02-node-00 fail!
    for wn in ["worker-01", "worker-02"]:
        add_node_failure(
            wk[wn], 0, offset_sec=4.0, taint_key="node.kubernetes.io/unreachable", taint_effect="NoExecute"
        )
    return MultiKueueScenarioSpec(
        scenario_id="mk28",
        slug="failure-3w-node-failure-accelerated-wfpr-tas",
        category="7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper",
        title="Worker Node Failure: Accelerated `waitForPodsReady.recoveryTimeout` Failover vs. In-Place TAS Hot-Swap",
        feature_focus="Simultaneous node failures on `worker-01` (no spare -> accelerated `recoveryTimeout` triggers `PodsReadyTimeout` eviction + MultiKueue failover to `worker-03`) and `worker-02` (spare node `w02-node-03` hot-swaps TAS pod inside `18s` wall `recoveryTimeout` with `0` evictions)",
        cmd_flags="--speedup 4 --no-skip-initial-offset",
        setup_summary="3 TAS workers (`4n × 4 TPU` each = `1` rack/worker). Workers configure `waitForPodsReady: {timeout: 96s, recoveryTimeout: 72s}` (`24s / 18s` wall at `--speedup 4 --no-skip-initial-offset`, leaving `8s` headroom above Kubernetes `batch/v1` `Job`'s unscaled `10s` pod-failure backoff) + `TASFailedNodeReplacement: true`, `TASFailedNodeReplacementFailFast: false`. `t0` (`remaining=104s` / `26s` wall): `js-failover-w1` (`4` pods) fills `worker-01`; `js-hotswap-w2` (`3` pods) leaves `w02-node-03` spare on `worker-02`; `worker-03` is idle. At `t=4s` (`1s` wall), `w01-node-00` and `w02-node-00` fail (`NoExecute`).",
        expected_behavior="`worker-02` hot-swaps `js-hotswap-w2` onto `w02-node-03` in place after `Job` backoff (`~10s–12s` < `18s` `recoveryTimeout`, `0` `worker-02` evictions). `worker-01` has `0` spares, so accelerated `recoveryTimeout` (`18s` wall, firing at `~19s` wall well before `26s` `t0` expiry) evicts `js-failover-w1` (`PodsReadyTimeout`), Management resets `AdmissionCheck=Retry`, and fails `js-failover-w1` over to `worker-03` (`2/2` complete).",
        expected_metrics=[
            "`Worker Evictions (Section 4)`: `worker-01` records **`1` `PodsReadyTimeout` eviction** while `worker-02` records **`0` evictions**.",
            "`Completions`: Both `js-failover-w1` (on `worker-03`) and `js-hotswap-w2` (on `worker-02`) finish cleanly.",
        ],
        must_not_happen=[
            "`js-failover-w1` hanging indefinitely on degraded `worker-01` instead of triggering `recoveryTimeout` failover.",
            "`js-hotswap-w2` unnecessarily evicted on `worker-02` despite healthy spare `w02-node-03`.",
        ],
        management=m,
        workers=wk,
    )


def _mk29() -> MultiKueueScenarioSpec:
    """mk29: Stuck pod-never-ready + Worker Node NoExecute Taint Triggering Accelerated waitForPodsReady.timeout."""
    m, wk = new_clusters(2)
    pcs = [("p-std", 100)]
    # Management timeout=28s (7s wall at 4x) with backoffLimitCount=1 protects failed-over init-w1-taint-victim
    # from premature deactivation while still deactivating js-stuck-never-ready after one retry.
    cfg_mgr = make_configuration(
        wait_for_pods_ready={
            "enable": True,
            "timeout": "28s",
            "blockAdmission": True,
            "requeuingStrategy": {
                "timestamp": "Eviction",
                "backoffLimitCount": 1,
                "backoffBaseSeconds": 2,
                "backoffMaxSeconds": 4,
            },
        },
    )
    cfg_wrk = make_configuration(
        wait_for_pods_ready={
            "enable": True,
            "timeout": "40s",
            "recoveryTimeout": "12s",
            "blockAdmission": False,
        },
    )
    add_standard_manager_infra(m, wk, tpu_quota=40, priority_classes=pcs, config_obj=cfg_mgr)
    # worker-02 has two spare nodes so the failed-over victim (16 TPUs) and js-healthy-after (8 TPUs) fit together.
    add_standard_worker_infra(wk["worker-01"], num_nodes=4, priority_classes=pcs, config_obj=cfg_wrk)
    add_standard_worker_infra(wk["worker-02"], num_nodes=6, priority_classes=pcs, config_obj=cfg_wrk)
    # t0 on worker-01: 4-pod job filling worker-01 (16/16 TPUs, remaining=32s / 8s wall at 4x).
    add_t0_multikueue_workload(
        m, wk["worker-01"], name="init-w1-taint-victim", remaining_sec=32.0, nodes=range(4),
        prio="p-std", prio_val=100,
    )
    # At t=0s: stuck pod-never-ready job lands on idle worker-02 (16/16 TPUs); emit PartialExecution record so
    # loader resolves trueDurationSeconds=24.0 cleanly without missing_duration_warnings.
    add_scheduled_workflow(
        m, name="js-stuck-never-ready", arrival_sec=0.0, num_pods=4, prio="p-std",
        never_ready=True, true_duration_sec=24.0, partial_timeout_sec=12.0,
    )
    # At t=4s (1s wall at 4x): taint-only NoExecute failure (Ready stays True -> TaintManagerEviction path!)
    # triggers worker-01 recoveryTimeout at ~4s wall!
    add_node_failure(
        wk["worker-01"], 0, offset_sec=4.0, taint_key="node.kubernetes.io/unreachable", taint_effect="NoExecute",
        mark_not_ready=False,
    )
    # The degraded worker also gives up the failed node's quota. Kueue admits by quota, not node health, so without
    # this the evicted victim could be re-dispatched to worker-01, where its 4th pod can never start, and Management
    # waitForPodsReady would then deactivate it (a race against js-healthy-after for worker-02).
    wk["worker-01"].add_infra(make_cluster_queue(DEFAULT_CQ, **node_quota(3)), offset_sec=4.0, event_type="Update")
    # At t=8s (2s wall): healthy job arrives; blocked while blockAdmission=true until js-stuck times out at ~7s wall.
    add_scheduled_workflow(m, name="js-healthy-after", arrival_sec=8.0, duration_sec=8.0, num_pods=2, prio="p-std")
    return MultiKueueScenarioSpec(
        scenario_id="mk29",
        slug="failure-2w-stuck-pods-and-node-taint-wfpr",
        category="7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper",
        title="Stuck `pod-never-ready` + Node `NoExecute` Taint Triggering Accelerated `waitForPodsReady`",
        feature_focus="Exercises accelerated `waitForPodsReady` across both layers: taint-only `NoExecute` (`TaintManagerEviction`) triggers `worker-01` `recoveryTimeout` (`3s` wall) to fail over `init-w1-taint-victim` while Management `timeout` (`7s` wall, `backoffLimitCount: 1`, `blockAdmission: true`) evicts & deactivates `js-stuck-never-ready`",
        cmd_flags="--speedup 4",
        setup_summary="2 workers (`worker-01`: `4n`, `worker-02`: `6n`, `4 TPU` per node = `40 TPUs`). Management `waitForPodsReady`: `timeout=28s` (`7s` wall at `4x`), `blockAdmission=true`, `backoffLimitCount=1`. Workers: `recoveryTimeout=12s` (`3s` wall). `t0`: `init-w1-taint-victim` (`remaining=32s` / `8s` wall) fills `worker-01`; `t=0s`: `js-stuck-never-ready` (`16 TPUs`, `pod-never-ready: true`) lands on `worker-02`; `t=4s` (`1s` wall): `w01-node-00` gets a taint-only `NoExecute` update (`Ready=True`, exercising `TaintManagerEviction`) and `worker-01`'s ClusterQueue quota drops to `3` nodes (`12 TPUs`); `t=8s`: `js-healthy-after` (`8 TPUs`) arrives.",
        expected_behavior="`worker-01` evicts `init-w1-taint-victim` via `TaintManagerEviction` + `recoveryTimeout` (`~4s` wall). At `~7s` wall, Management `waitForPodsReady.timeout` evicts `js-stuck-never-ready` (attempt 1, entering requeue backoff), lifting `blockAdmission` and freeing `worker-02`. `init-w1-taint-victim` (`16 TPUs`) no longer fits `worker-01`'s reduced quota so it fails over to `worker-02` alongside `js-healthy-after` (both complete cleanly with `7s` timeout + `backoffLimitCount=1` headroom), and `js-stuck-never-ready` is deactivated on its second `PodsReadyTimeout` (`workloads finished = 3` including deactivated `js-stuck-never-ready`).",
        expected_metrics=[
            "`Management & Worker Evictions`: `1` `PodsReadyTimeout` on `worker-01` (`recoveryTimeout`), plus `3` Management evictions: `1` `PodsReadyTimeout` (attempt 1 of `js-stuck-never-ready`), `1` `AdmissionCheck` (failover of `init-w1-taint-victim`), and exactly `1` `Deactivated` (attempt 2 of `js-stuck-never-ready` after `backoffLimitCount=1`).",
            "`Completions`: `init-w1-taint-victim` completes on `worker-02` and `js-healthy-after` completes on either worker (`2` worker completions).",
        ],
        must_not_happen=[
            "`js-stuck-never-ready` looping forever or permanently blocking `js-healthy-after`.",
            "`init-w1-taint-victim` being re-dispatched to degraded `worker-01` or deactivated (`Deactivated` evictions on Management `> 1`).",
        ],
        management=m,
        workers=wk,
    )


def _mk30() -> MultiKueueScenarioSpec:
    """mk30: Full-Stack 4-Worker Stress Scenario for Live cluster-scraper (--hash-names & Plain)."""
    m, wk = new_clusters(4)
    pcs = [("p-gold", 400), ("p-silver", 200), ("p-bronze", 100)]
    wait_for_pods_ready = {
        "enable": True,
        "timeout": "64s",
        "recoveryTimeout": "40s",
        "blockAdmission": False,
        "requeuingStrategy": {
            "timestamp": "Eviction",
            "backoffLimitCount": 3,
            "backoffBaseSeconds": 2,
            "backoffMaxSeconds": 4,
        },
    }
    feature_gates = {"TASFailedNodeReplacement": True, "TASFailedNodeReplacementFailFast": False}
    cfg_mgr = make_configuration(
        fair_sharing_strategies=FAIR_SHARING_STRATEGIES,
        wait_for_pods_ready=wait_for_pods_ready,
        feature_gates=feature_gates,
    )
    cfg_wrk = make_configuration(wait_for_pods_ready=wait_for_pods_ready, feature_gates=feature_gates)
    add_manager_base_infra(m, wk, with_topology=True, priority_classes=pcs, config_obj=cfg_mgr)
    m.add_infra(
        make_cohort("mgr-full"),
        make_cluster_queue(
            "cq-gold", **node_quota(8), cohort_name="mgr-full", within_cq="LowerPriority",
            reclaim_within_cohort="Any", fair_sharing_weight="2", admission_checks=[DEFAULT_AC_NAME],
        ),
        make_cluster_queue(
            "cq-silver", **node_quota(8), cohort_name="mgr-full", within_cq="LowerPriority",
            reclaim_within_cohort="Any", fair_sharing_weight="1", admission_checks=[DEFAULT_AC_NAME],
        ),
        make_local_queue("lq-gold", "cq-gold"),
        make_local_queue("lq-silver", "cq-silver"),
    )
    for w in wk.values():
        add_worker_base_infra(w, num_nodes=4, with_topology=True, priority_classes=pcs, config_obj=cfg_wrk)
        w.add_infra(
            make_cohort("wrk-full"),
            *[
                make_cluster_queue(cq, **node_quota(2), cohort_name="wrk-full", within_cq="LowerPriority")
                for cq in ("cq-gold", "cq-silver")
            ],
            make_local_queue("lq-gold", "cq-gold"),
            make_local_queue("lq-silver", "cq-silver"),
        )
    # t0: worker-01 runs 3-pod TAS JobSet at p-silver (200) with 1 spare node for hot-swap, protecting it from
    # being chosen as preemption victim ahead of the 3 lower-priority p-bronze (100) full-rack jobs on worker-02..04.
    add_t0_multikueue_workload(
        m, wk["worker-01"], name="t0-w1-tas", remaining_sec=60.0, lq="lq-silver", cq="cq-silver",
        nodes=range(3), prio="p-silver", prio_val=200, tas_required_level=RACK_LEVEL,
    )
    for wn in ["worker-02", "worker-03", "worker-04"]:
        add_t0_multikueue_workload(
            m, wk[wn], name=f"t0-{wk[wn].short_name}-full", remaining_sec=60.0, lq="lq-silver", cq="cq-silver",
            nodes=range(4), prio="p-bronze", prio_val=100, tas_required_level=RACK_LEVEL,
        )
    # At t=4s (2s wall at 2x with --no-skip-initial-offset): w01-node-00 fails; hot-swaps onto spare w01-node-03
    # (~10s unscaled Job backoff << 20s wall recoveryTimeout).
    add_node_failure(
        wk["worker-01"], 0, offset_sec=4.0, taint_key="node.kubernetes.io/not-ready", taint_effect="NoSchedule"
    )
    # At t=40s (20s wall at 2x, well after worker-01 hot-swap finishes at ~12s wall): high-priority cq-gold TAS
    # challengers preempt 2 p-bronze full-rack jobs on worker-02..04 while leaving p-silver t0-w1-tas untouched.
    for i in range(2):
        add_scheduled_workflow(
            m, name=f"arr-gold-{i}", arrival_sec=40.0, duration_sec=8.0,
            lq="lq-gold", cq="cq-gold", num_pods=4, prio="p-gold", tas_required_level=RACK_LEVEL,
        )
    return MultiKueueScenarioSpec(
        scenario_id="mk30",
        slug="fullstack-4w-scraper-hash-and-failures",
        category="7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper",
        title="Full-Stack 4-Worker MultiKueue Stress + Live `cluster-scraper` (`--hash-names` & Plain)",
        feature_focus="End-to-end integration test combining `t0` MultiKueue TAS state, `Configuration` (`fairSharing`, `waitForPodsReady`, `TASFailedNodeReplacement`), `worker-01` TAS spare hot-swap (`0` worker evictions), Management Cohort/FairSharing preemption (`2` `p-bronze` victims), and live `5`-chamber `cluster-scraper` plain & `--scrape-hash-names` capture",
        cmd_flags="--speedup 2 --no-skip-initial-offset --scrape-output-dir /tmp/mk30-scrape --scrape-hash-names",
        setup_summary="4 TAS workers (`4n × 4 TPU` each = `64 TPUs`). `waitForPodsReady`: `timeout=64s`, `recoveryTimeout=40s` (`32s / 20s` wall at `--speedup 2 --no-skip-initial-offset`, `10s` headroom above `Job` backoff). `t0` (`remaining=60s` / `30s` wall): `t0-w1-tas` (`p-silver=200`, `3` pods, leaving `w01-node-03` spare) + `3` `p-bronze=100` `4`-pod jobs on `worker-02..04` (`60/64` TPUs in `cq-silver`). At `t=4s` (`2s` wall), `w01-node-00` fails and hot-swaps onto `w01-node-03` (`~12s` wall). At `t=40s` (`20s` wall), `2` `4`-pod `cq-gold` `JobSet`s (`32 TPUs`, `p-gold=400`) preempt `2` `p-bronze` `cq-silver` workloads on healthy workers via Management Cohort/FairSharing.",
        expected_behavior="All `6/6` workloads finish cleanly (`worker-01` hot-swaps `t0-w1-tas` with `0` worker evictions and is protected by `p-silver > p-bronze`; Management triggers `2` Cohort/FairSharing preemptions against `p-bronze` jobs when `arr-gold-*` arrive at `t=40s`); `5` `cluster-scraper` streams (`management` + `worker-01..04`) capture zero `Secret`/credential leaks, exact `MultiKueueCluster`/`MultiKueueConfig`/`AdmissionCheck` events, matching salted `h-...` workload linkage (`management` <-> `workers`), and `Node` `Update` failure events.",
        expected_metrics=[
            "`Management Evictions (4b)`: `>= 2` preemptions (`InCohortReclamation` / `FairSharing`) targeting `p-bronze` workloads when `arr-gold-*` arrive.",
            "`cluster-scraper (--scrape-hash-names)`: `0` raw `Secret`s, `0` leaked server URLs, and 100% consistent Management <-> Worker hashed `workloadName` / `prebuiltWorkloadName` pairs.",
            "`Completions`: All `6/6` finish (`0` `worker-01` evictions).",
        ],
        must_not_happen=[
            "Any credential/URL/Secret leak in scraped JSONL files.",
            "Mismatched hashed workload names between Management and Worker scrapes.",
            "`t0-w1-tas` (`p-silver=200`) preempted ahead of `p-bronze=100` jobs or evicted during hot-swap.",
        ],
        management=m,
        workers=wk,
    )


def build_advanced_15_scenarios() -> list[MultiKueueScenarioSpec]:
    """Build deterministic MultiKueue scenarios `mk16` through `mk30`."""
    return [
        _mk16(), _mk17(), _mk18(), _mk19(),
        _mk20(), _mk21(), _mk22(), _mk23(),
        _mk24(), _mk25(), _mk26(),
        _mk27(), _mk28(), _mk29(), _mk30(),
    ]
