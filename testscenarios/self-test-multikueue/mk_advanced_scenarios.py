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
    DEFAULT_FLAVOR,
    DEFAULT_MK_CFG_NAME,
    DEFAULT_NS,
    DEFAULT_TOPOLOGY,
    ClusterEvents,
    MultiKueueScenarioSpec,
    add_scheduled_workflow,
    add_t0_multikueue_workload,
    build_standard_manager_infra,
    build_standard_worker_infra,
    make_admission_check,
    make_cluster_queue,
    make_cohort,
    make_configuration,
    make_flavor,
    make_infra_event,
    make_local_queue,
    make_multikueue_cluster,
    make_multikueue_config,
    make_namespace,
    make_node,
    make_priority_class,
    make_topology,
)


def build_advanced_15_scenarios() -> list[MultiKueueScenarioSpec]:
    """Build deterministic MultiKueue scenarios `mk16` through `mk30`."""
    scenarios: list[MultiKueueScenarioSpec] = []

    def _new_pair(worker_names: list[str]) -> tuple[ClusterEvents, dict[str, ClusterEvents]]:
        return ClusterEvents(), {w: ClusterEvents() for w in worker_names}

    # =========================================================================
    # CATEGORY 4 (mk16 - mk19): Management-Level Preemption
    # =========================================================================

    def _build_mgr_preempt_twin(within_cq: str) -> tuple[ClusterEvents, dict[str, ClusterEvents]]:
        w_names = ["worker-01", "worker-02"]
        m, w = _new_pair(w_names)
        pcs = [("p-low", 100), ("p-high", 300)]
        m.infra = build_standard_manager_infra(
            w_names,
            tpu_quota=32,
            within_cq=within_cq,
            priority_classes=pcs,
        )
        for wn in w_names:
            w[wn].infra = build_standard_worker_infra(wn, num_nodes=4, priority_classes=pcs)
        for i in range(8):
            add_scheduled_workflow(
                m, "management", name=f"mgr-low-{i:02d}", arrival_sec=0.0, duration_sec=16.0,
                lq="lq-mk", cq="cq-mk", prio="p-low",
            )
        for i in range(4):
            add_scheduled_workflow(
                m, "management", name=f"mgr-high-{i:02d}", arrival_sec=4.0, duration_sec=8.0,
                lq="lq-mk", cq="cq-mk", prio="p-high",
            )
        return m, w

    # mk16: Management Preemption Disabled Control
    m16, w16 = _build_mgr_preempt_twin("Never")
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk16",
            slug="mgr-preempt-2w-disabled-control",
            category="4. Management-Level Preemption",
            title="Management Preemption Disabled Control (`withinClusterQueue: Never` — Twin of mk17)",
            feature_focus="Baseline control where management `withinClusterQueue: Never` protects `8` running `p-low` MultiKueue workloads across `2` workers while `4` `p-high` challengers queue `~12s`",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk16-mgr-preempt-2w-disabled-control",
            setup_summary="2 workers (`4n × 4 TPU` each = `32 TPUs`). Management `cq-mk` (`32 TPUs`, `withinClusterQueue: Never`). At `t=0s`, `8` `p-low (100)` `JobSet`s (`16s`) saturate `32/32` TPUs. At `t=4s`, `4` `p-high (300)` `JobSet`s (`8s`) arrive on management.",
            expected_behavior="Zero evictions occur on either management or workers; `p-high` waits `~12s` until `t=16s`, and all `12/12` finish cleanly.",
            expected_metrics=[
                "`Management Evictions (4b)`: `0`.",
                "`Manager Admission Wait (3d)`: `p-high` waits `~11s–14s`.",
                "`Completions`: `12/12` finished across workers.",
            ],
            must_not_happen=["Any management or worker eviction when `withinClusterQueue: Never`."],
            paired_with="mk17-mgr-preempt-2w-intra-cq-priority",
            management=m16,
            workers=w16,
        )
    )

    # mk17: Active Management Intra-CQ Priority Preemption
    m17, w17 = _build_mgr_preempt_twin("LowerPriority")
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk17",
            slug="mgr-preempt-2w-intra-cq-priority",
            category="4. Management-Level Preemption",
            title="Management Intra-CQ Priority Preemption & Remote Worker Cleanup (`LowerPriority` — Twin of mk16)",
            feature_focus="Management `withinClusterQueue: LowerPriority` preempts `4` running `p-low` workloads on management (`InClusterQueue = 4`), garbage-collects their remote worker objects, admits `4` `p-high` immediately, and re-admits all `4` victims",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk17-mgr-preempt-2w-intra-cq-priority",
            setup_summary="Identical to `mk16` except Management `cq-mk` sets `withinClusterQueue: LowerPriority` (`workers` keep `withinClusterQueue: Never`).",
            expected_behavior="At `t=4s`, Management Kueue preempts `4` `p-low` workloads (`4` `InClusterQueue` evictions on management), deletes their remote `JobSet`/`Workload` pairs on `worker-01`/`worker-02`, runs all `4` `p-high` jobs immediately (`wait < 3s`), then re-admits the `4` `p-low` victims after `p-high` completes (`12/12` total completions).",
            expected_metrics=[
                "`Management Evictions (4b)`: **`4` `InClusterQueue` preemptions** (contrasting with `0` in `mk16`).",
                "`Manager Admission Wait (3d)`: `p-high` `AVG < 3.0s` (vs. `~12s` in `mk16`).",
                "`Completions`: All `12/12` complete.",
            ],
            must_not_happen=["Orphaned `p-low` Pods left running on workers after management preemption."],
            paired_with="mk16-mgr-preempt-2w-disabled-control",
            management=m17,
            workers=w17,
        )
    )

    # mk18: Management Cohort Borrow + Reclaim of t0 MultiKueue Workloads Across 3 Workers
    w_names18 = ["worker-01", "worker-02", "worker-03"]
    m18, w18 = _new_pair(w_names18)
    pcs18 = [("p-std", 100)]
    m18.infra = build_standard_manager_infra(w_names18, tpu_quota=48, priority_classes=pcs18, include_queues=False)
    m18.infra.append(make_infra_event("management", make_cohort("mgr-cohort", tpu_quota=0, cpu_quota=0, mem_gi_quota=0)))
    m18.infra.append(
        make_infra_event(
            "management",
            make_cluster_queue(
                "cq-team-a", tpu_quota=24, cpu_quota=256, mem_gi_quota=1024, cohort_name="mgr-cohort",
                reclaim_within_cohort="Any", admission_checks=[DEFAULT_AC_NAME],
            ),
        )
    )
    m18.infra.append(
        make_infra_event(
            "management",
            make_cluster_queue(
                "cq-team-b", tpu_quota=24, cpu_quota=256, mem_gi_quota=1024, cohort_name="mgr-cohort",
                reclaim_within_cohort="Any", admission_checks=[DEFAULT_AC_NAME],
            ),
        )
    )
    m18.infra.append(make_infra_event("management", make_local_queue("lq-team-a", "cq-team-a")))
    m18.infra.append(make_infra_event("management", make_local_queue("lq-team-b", "cq-team-b")))
    for wn in w_names18:
        w18[wn].infra = build_standard_worker_infra(wn, num_nodes=4, priority_classes=pcs18, include_queues=False)
        w18[wn].infra.append(make_infra_event(wn, make_cohort("wrk-cohort")))
        w18[wn].infra.append(make_infra_event(wn, make_cluster_queue("cq-team-a", tpu_quota=8, cpu_quota=32, mem_gi_quota=128, cohort_name="wrk-cohort")))
        w18[wn].infra.append(make_infra_event(wn, make_cluster_queue("cq-team-b", tpu_quota=8, cpu_quota=32, mem_gi_quota=128, cohort_name="wrk-cohort")))
        w18[wn].infra.append(make_infra_event(wn, make_local_queue("lq-team-a", "cq-team-a")))
        w18[wn].infra.append(make_infra_event(wn, make_local_queue("lq-team-b", "cq-team-b")))
    # t0: team-a holds 48/48 TPUs across 3 workers (borrowing all 24 TPUs of team-b quota).
    for idx in range(12):
        wn = w_names18[idx // 4]
        n_idx = idx % 4
        add_t0_multikueue_workload(
            m18, w18[wn], wn,
            name=f"init-a-{idx:02d}", remaining_sec=16.0, lq="lq-team-a", cq="cq-team-a",
            node_names=[f"{wn.replace('worker-', 'w')}-node-{n_idx:02d}"],
            prio="p-std", prio_val=100,
        )
    for j in range(4):
        add_scheduled_workflow(
            m18, "management", name=f"arr-b-{j:02d}", arrival_sec=3.0, duration_sec=8.0,
            lq="lq-team-b", cq="cq-team-b", prio="p-std",
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk18",
            slug="mgr-preempt-3w-cohort-borrow-reclaim-t0",
            category="4. Management-Level Preemption",
            title="Management Cohort Reclaim of Borrowing `t0` MultiKueue Workloads Across 3 Workers",
            feature_focus="Management `Cohort` enables `cq-team-a` to borrow `24` nominal TPUs across `3` workers at `t0`, then `cq-team-b` arrivals reclaim nominal quota (`InCohortReclamation = 4` on management)",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk18-mgr-preempt-3w-cohort-borrow-reclaim-t0",
            setup_summary="3 workers (`48 TPUs`). Management `mgr-cohort` (`cq-team-a` nominal `24`, `cq-team-b` nominal `24`, `reclaimWithinCohort: Any`). At `t0`, `cq-team-a` runs `12` `t0` MultiKueue `JobSet`s (`48/48` TPUs, `remaining=16s`). At `t=3s`, `cq-team-b` submits `4` `4-TPU` `JobSet`s (`8s`).",
            expected_behavior="Management immediately triggers `InCohortReclamation` (`4` evictions of `cq-team-a` `t0` workloads), deletes their remote worker pods, admits `cq-team-b` in `< 3s`, and re-admits all `4` evicted `t0` `JobSet`s once `cq-team-b` finishes (`16/16` total complete).",
            expected_metrics=[
                "`Management Evictions (4b)`: **`4` `InCohortReclamation` preemptions**.",
                "`Manager Admission Wait (3d)`: `cq-team-b` `AVG < 3.0s`.",
                "`Completions`: All `16/16` complete.",
            ],
            must_not_happen=["Cohort reclamation failing on `t0` MultiKueue workloads."],
            management=m18,
            workers=w18,
        )
    )

    # mk19: Management Seniority Protection (LowerOrNewerEqualPriority) Across 4 Workers
    w_names19 = [f"worker-0{i}" for i in range(1, 5)]
    m19, w19 = _new_pair(w_names19)
    m19.infra = build_standard_manager_infra(
        w_names19, tpu_quota=64, queueing_strategy="BestEffortFIFO",
        within_cq="LowerOrNewerEqualPriority", priority_classes=[("p-eq", 100)],
    )
    for wn in w_names19:
        w19[wn].infra = build_standard_worker_infra(wn, num_nodes=4, priority_classes=[("p-eq", 100)])
    # 12 long t0 incumbents (48 TPUs, remaining 18s) + 1 short t0 (4 TPUs, remaining 4s) => 52 TPUs used, 12 free!
    for idx in range(12):
        wn = w_names19[idx // 3]
        n_idx = idx % 3
        add_t0_multikueue_workload(
            m19, w19[wn], wn,
            name=f"init-long-{idx:02d}", remaining_sec=18.0, lq="lq-mk", cq="cq-mk",
            node_names=[f"{wn.replace('worker-', 'w')}-node-{n_idx:02d}"],
            prio="p-eq", prio_val=100,
        )
    add_t0_multikueue_workload(
        m19, w19["worker-04"], "worker-04",
        name="init-short-00", remaining_sec=4.0, lq="lq-mk", cq="cq-mk",
        node_names=["w04-node-03"], prio="p-eq", prio_val=100,
    )
    # At t=1s: arr-older-big (4 pods = 16 TPUs -> cannot fit in 12 free TPUs!) arrives and waits.
    add_scheduled_workflow(
        m19, "management", name="arr-older-big", arrival_sec=1.0, duration_sec=10.0,
        lq="lq-mk", cq="cq-mk", num_pods=4, prio="p-eq",
    )
    # At t=2s: 3 small jobs backfill into the 12 free TPUs on worker-01..03 node-03 (newer than arr-older-big!).
    for idx in range(3):
        add_scheduled_workflow(
            m19, "management", name=f"arr-newer-small-{idx}", arrival_sec=2.0, duration_sec=12.0,
            lq="lq-mk", cq="cq-mk", num_pods=1, prio="p-eq",
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk19",
            slug="mgr-preempt-4w-seniority-lower-or-newer",
            category="4. Management-Level Preemption",
            title="Management Seniority Preemption Protecting `t0` Incumbents (`LowerOrNewerEqualPriority`, 4 Workers)",
            feature_focus="Management `withinClusterQueue: LowerOrNewerEqualPriority` across `4` workers protects all `12` older `t0` MultiKueue incumbents while preempting newer `t=2s` equal-priority backfills for `arr-older-big` (`t=1s`)",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk19-mgr-preempt-4w-seniority-lower-or-newer",
            setup_summary="4 workers (`4n × 4 TPU` each = `64 TPUs`). `t0`: `12` long (`18s`) + `1` short (`4s`) `p-eq (100)` `JobSet`s (`52 TPUs`). At `t=1s`, `arr-older-big` (`16 TPUs`) arrives; at `t=2s`, `3` `arr-newer-small-*` (`4 TPUs` each) backfill into `12` free TPUs (`64/64`). At `t=4s`, `init-short-00` finishes.",
            expected_behavior="When `init-short-00` finishes at `t=4s` on `worker-04`, `arr-older-big` (`t=1s`) cannot fit in `4` free TPUs and either preempts newer `arr-newer-small-*` (`NewerEqualPriority`, `<= 3` evictions) once `worker-04` frees or runs when `t0` finishes — NEVER preempting any of the `12` `init-long-*` `t0` workloads (`0` `t0` evictions).",
            expected_metrics=[
                "`Management Evictions`: Only newer `arr-newer-small-*` evicted if preempted (`0` `init-long-*` `t0` evictions).",
                "`Completions`: All `17/17` complete.",
            ],
            must_not_happen=["Any `init-long-*` `t0` MultiKueue workload preempted by an equal-priority newcomer."],
            management=m19,
            workers=w19,
        )
    )

    # =========================================================================
    # CATEGORY 5 (mk20 - mk23): TAS vs No-TAS in MultiKueue
    # =========================================================================

    def _build_tas_twin(with_tas: bool) -> tuple[ClusterEvents, dict[str, ClusterEvents]]:
        w_names = ["worker-01", "worker-02"]
        m, w = _new_pair(w_names)
        pcs = [("p-high", 300), ("p-low", 100)]
        m.infra = build_standard_manager_infra(
            w_names, tpu_quota=64, with_topology=with_tas, priority_classes=pcs,
        )
        for wn in w_names:
            w[wn].infra = build_standard_worker_infra(
                wn, num_nodes=8, with_topology=with_tas, priority_classes=pcs,
            )
        # Pre-fragment BOTH racks on BOTH workers with 1 x 4-TPU t0 job in Rack 0 (node-00) & Rack 1 (node-04)!
        # That leaves 3+3 = 6 free nodes per worker (24 TPUs/worker, 48 TPUs fleet), but ZERO intact 4-node racks until t=12s!
        for wn in w_names:
            short_w = wn.replace("worker-", "w")
            for rack_i, n_idx in [(0, 0), (1, 4)]:
                add_t0_multikueue_workload(
                    m, w[wn], wn,
                    name=f"frag-{short_w}-r{rack_i}", remaining_sec=12.0, lq="lq-mk", cq="cq-mk",
                    node_names=[f"{short_w}-node-{n_idx:02d}"],
                    prio="p-high", prio_val=300,
                    tas_required_level="cloud.google.com/gke-tpu-partition-2x2x4-id" if with_tas else None,
                    with_topology=with_tas,
                )
        # At t=1s: 4-pod (16-TPU) JobSet arrives!
        add_scheduled_workflow(
            m, "management", name="arr-rack-4n", arrival_sec=1.0, duration_sec=8.0,
            lq="lq-mk", cq="cq-mk", num_pods=4, prio="p-low",
            tas_required_level="cloud.google.com/gke-tpu-partition-2x2x4-id" if with_tas else None,
        )
        return m, w

    # mk20: No-TAS Control (Cross-Rack Quota Packing)
    m20, w20 = _build_tas_twin(with_tas=False)
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk20",
            slug="tas-2w-notas-quota-only-control",
            category="5. TAS vs. No-TAS in MultiKueue",
            title="MultiKueue No-TAS Quota-Only Control (`arr-rack-4n` Packs Immediately — Twin of mk21)",
            feature_focus="Baseline No-TAS control: without `Topology`, `arr-rack-4n` (`16 TPUs`) admits immediately across fragmented nodes (`< 3s` wait) on a `2`-worker fleet",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk20-tas-2w-notas-quota-only-control",
            setup_summary="2 workers (`8n × 4 TPU` each = `64 TPUs`), NO `Topology`. `t0`: `4` single-node `JobSet`s occupy `1` node in each half (`16/64` TPUs used, `12s` remaining). `t=1s`: `arr-rack-4n` (`4` pods = `16 TPUs`, `8s`) arrives without topology constraints.",
            expected_behavior="Because No-TAS only checks quota, `arr-rack-4n` packs immediately (`wait < 3s`) onto `3+1` free nodes on one worker; all `5/5` complete.",
            expected_metrics=[
                "`Manager Wait Time`: `p-low` (`arr-rack-4n`) admits immediately (`< 3s`).",
                "`Completions`: `5/5` finish.",
            ],
            must_not_happen=["`arr-rack-4n` waiting `~11s` without TAS constraints."],
            paired_with="mk21-tas-2w-7level-rack-packing",
            management=m20,
            workers=w20,
        )
    )

    # mk21: 7-Level TAS Rack Packing Twin of mk20
    m21, w21 = _build_tas_twin(with_tas=True)
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk21",
            slug="tas-2w-7level-rack-packing",
            category="5. TAS vs. No-TAS in MultiKueue",
            title="MultiKueue 7-Level TAS Rack Contiguity Constraint (Twin of mk20)",
            feature_focus="7-level TAS across Management + `2` workers (`DelayedTopologyRequest`) blocks `arr-rack-4n` (`podset-required-topology: 2x2x4-id`) `~11s` until a `4`-node rack frees completely",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk21-tas-2w-7level-rack-packing",
            setup_summary="Identical fragmented `t0` occupancy (`2` racks × `4` nodes per worker, `1` node busy per rack for `12s`) as `mk20`, adding 7-level `Topology` on management & workers plus `podset-required-topology: cloud.google.com/gke-tpu-partition-2x2x4-id`.",
            expected_behavior="Even though `48/64` TPUs are free across the fleet (`24` per worker), neither worker has `4` free contiguous nodes in a single rack. MultiKueue workers reject/queue `arr-rack-4n` for `~11s` until `frag-*` completes at `t=12s`, then admit onto an intact `4`-node rack.",
            expected_metrics=[
                "`Manager Wait Time`: `p-low` wait jumps from `< 3s` (`mk20`) to **`~10s–13s`**.",
                "`cluster-scraper`: Preserves `Topology` CR and `podSetAssignments[].topologyAssignment` on `t0` and arriving TAS workloads.",
                "`Completions`: `5/5` complete.",
            ],
            must_not_happen=["`arr-rack-4n` admitting at `t=1s` across two split racks (`node-01..03 + node-05`)."],
            paired_with="mk20-tas-2w-notas-quota-only-control",
            management=m21,
            workers=w21,
        )
    )

    # mk22: Mixed TAS Workers (worker-01..02) + No-TAS Worker (worker-03) in One Federation
    w_names22 = ["worker-01", "worker-02", "worker-03"]
    m22, w22 = _new_pair(w_names22)
    pcs22 = [("p-std", 100)]
    m22.infra = [
        make_infra_event("management", make_namespace()),
        make_infra_event("management", make_topology(DEFAULT_TOPOLOGY)),
        make_infra_event("management", make_flavor("rf-tas", topology_name=DEFAULT_TOPOLOGY, accel_label="tpu-tas")),
        make_infra_event("management", make_flavor("rf-notas", topology_name=None, accel_label="tpu-notas")),
        make_infra_event("management", make_priority_class("p-std", 100)),
        *[make_infra_event("management", make_multikueue_cluster(wn)) for wn in w_names22],
        make_infra_event("management", make_multikueue_config("mkcfg-tas", ["worker-01", "worker-02"])),
        make_infra_event("management", make_multikueue_config("mkcfg-notas", ["worker-03"])),
        make_infra_event("management", make_admission_check("ac-tas", "mkcfg-tas")),
        make_infra_event("management", make_admission_check("ac-notas", "mkcfg-notas")),
        make_infra_event("management", make_cluster_queue("cq-tas", tpu_quota=32, flavor_name="rf-tas", admission_checks=["ac-tas"])),
        make_infra_event("management", make_cluster_queue("cq-notas", tpu_quota=16, flavor_name="rf-notas", admission_checks=["ac-notas"])),
        make_infra_event("management", make_local_queue("lq-tas", "cq-tas")),
        make_infra_event("management", make_local_queue("lq-notas", "cq-notas")),
    ]
    for wn in ["worker-01", "worker-02"]:
        w22[wn].infra = build_standard_worker_infra(
            wn, num_nodes=4, with_topology=True, flavor_name="rf-tas", accel_label="tpu-tas",
            cq_name="cq-tas", lq_name="lq-tas", priority_classes=pcs22,
        )
    w22["worker-03"].infra = build_standard_worker_infra(
        "worker-03", num_nodes=4, with_topology=False, flavor_name="rf-notas", accel_label="tpu-notas",
        cq_name="cq-notas", lq_name="lq-notas", priority_classes=pcs22,
    )
    for i in range(4):
        add_scheduled_workflow(
            m22, "management", name=f"js-tas-{i}", arrival_sec=0.0, duration_sec=8.0,
            lq="lq-tas", cq="cq-tas", num_pods=2, prio="p-std", accel_label="tpu-tas",
            tas_required_level="cloud.google.com/gke-tpu-partition-2x2x4-id",
        )
    for i in range(4):
        add_scheduled_workflow(
            m22, "management", name=f"js-notas-{i}", arrival_sec=0.0, duration_sec=8.0,
            lq="lq-notas", cq="cq-notas", num_pods=1, prio="p-std", accel_label="tpu-notas",
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk22",
            slug="tas-3w-heterogeneous-tas-and-notas-pools",
            category="5. TAS vs. No-TAS in MultiKueue",
            title="Heterogeneous Federation: 2 TAS Worker Clusters + 1 No-TAS Worker Cluster",
            feature_focus="Separate `ResourceFlavor` (`rf-tas` vs `rf-notas`), `AdmissionCheck`, and `MultiKueueConfig` pools routing TAS jobs strictly to `worker-01`/`02` and No-TAS jobs strictly to `worker-03`",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk22-tas-3w-heterogeneous-tas-and-notas-pools",
            setup_summary="3 workers (`worker-01`, `worker-02` = 7-level TAS `tpu-tas`, `worker-03` = No-TAS `tpu-notas`). `4` 2-pod TAS `JobSet`s target `lq-tas`; `4` 1-pod No-TAS `JobSet`s target `lq-notas`.",
            expected_behavior="`worker-01` + `worker-02` admit the `4` TAS jobs (`topologyAssignment` populated), `worker-03` admits all `4` No-TAS jobs (`8/8` total finish, `0` cross-flavor errors).",
            expected_metrics=[
                "`Dispatch Table`: `worker-01 + worker-02 == 4` (TAS) and `worker-03 == 4` (No-TAS).",
                "`Completions`: `8/8` finish.",
            ],
            must_not_happen=["TAS job dispatched to No-TAS `worker-03` or vice versa."],
            management=m22,
            workers=w22,
        )
    )

    # mk23: 4 TAS Workers with Fragmented t0 — preferred vs required topology
    w_names23 = [f"worker-0{i}" for i in range(1, 5)]
    m23, w23 = _new_pair(w_names23)
    pcs23 = [("p-req", 300), ("p-pref", 200), ("p-bg", 100)]
    m23.infra = build_standard_manager_infra(w_names23, tpu_quota=128, with_topology=True, priority_classes=pcs23)
    for wn in w_names23:
        w23[wn].infra = build_standard_worker_infra(wn, num_nodes=8, with_topology=True, priority_classes=pcs23)
    # worker-01..03 have 1 node busy in Rack 0 AND 1 node busy in Rack 1 (no full rack!).
    for wn in ["worker-01", "worker-02", "worker-03"]:
        sw = wn.replace("worker-", "w")
        for r_i, n_i in [(0, 0), (1, 4)]:
            add_t0_multikueue_workload(
                m23, w23[wn], wn,
                name=f"t0-{sw}-r{r_i}", remaining_sec=14.0, lq="lq-mk", cq="cq-mk",
                node_names=[f"{sw}-node-{n_i:02d}"], prio="p-bg", prio_val=100,
                tas_required_level="cloud.google.com/gke-tpu-partition-2x2x4-id", with_topology=True,
            )
    # worker-04 has ONLY Rack 0 occupied (nodes 00..03), leaving Rack 1 (nodes 04..07) 100% intact!
    add_t0_multikueue_workload(
        m23, w23["worker-04"], "worker-04",
        name="t0-w4-r0-full", remaining_sec=14.0, lq="lq-mk", cq="cq-mk",
        node_names=["w04-node-00", "w04-node-01", "w04-node-02", "w04-node-03"], prio="p-bg", prio_val=100,
        tas_required_level="cloud.google.com/gke-tpu-partition-2x2x4-id", with_topology=True,
    )
    add_scheduled_workflow(
        m23, "management", name="arr-req-rack", arrival_sec=1.0, duration_sec=8.0,
        lq="lq-mk", cq="cq-mk", num_pods=4, prio="p-req",
        tas_required_level="cloud.google.com/gke-tpu-partition-2x2x4-id",
    )
    add_scheduled_workflow(
        m23, "management", name="arr-pref-rack", arrival_sec=2.0, duration_sec=8.0,
        lq="lq-mk", cq="cq-mk", num_pods=4, prio="p-pref",
        tas_preferred_level="cloud.google.com/gke-tpu-partition-2x2x4-id",
    )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk23",
            slug="tas-4w-fragmented-t0-preferred-vs-required",
            category="5. TAS vs. No-TAS in MultiKueue",
            title="4-Worker Fragmented `t0` TAS: `required` Lands on Intact Rack (`worker-04`) While `preferred` Falls Back",
            feature_focus="With `worker-01..03` rack-fragmented and only `worker-04` holding an intact `4`-node rack at `t0`, `arr-req-rack` targets `worker-04` immediately (`< 3s`) and `arr-pref-rack` (`podset-preferred-topology`) degrades gracefully to split-rack on `worker-01..03`",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk23-tas-4w-fragmented-t0-preferred-vs-required",
            setup_summary="4 TAS workers (`8n × 4 TPU` each = `128 TPUs`). `t0`: `worker-01..03` each hold `1` node in Rack 0 + `1` node in Rack 1; `worker-04` holds Rack 0 (`4` nodes) leaving Rack 1 free (`14s`). Arrivals: `arr-req-rack` (`podset-required-topology: 2x2x4`, `t=1s`) and `arr-pref-rack` (`podset-preferred-topology: 2x2x4`, `t=2s`).",
            expected_behavior="`arr-req-rack` immediately finds `worker-04` Rack 1 (`wait < 3s`), and `arr-pref-rack` falls back to `3+1` cross-rack placement on one of `worker-01..03` without waiting `14s` (`9/9` complete).",
            expected_metrics=[
                "`Manager Wait Time`: Both `p-req` and `p-pref` admit immediately (`< 3s` wait).",
                "`Completions`: All `9/9` complete (`7 t0 + 2 arrivals`).",
            ],
            must_not_happen=["`arr-req-rack` stalling behind fragmented `worker-01..03` instead of choosing `worker-04`."],
            management=m23,
            workers=w23,
        )
    )

    # =========================================================================
    # CATEGORY 6 (mk24 - mk26): Fair Sharing at Management & Fleet Level
    # =========================================================================

    def _build_mgr_fs_twin(enable_fs: bool) -> tuple[ClusterEvents, dict[str, ClusterEvents]]:
        w_names = ["worker-01", "worker-02"]
        m, w = _new_pair(w_names)
        pcs = [("p-greedy", 200), ("p-victim", 300)]
        cfg = make_configuration(
            fair_sharing_strategies=["LessThanOrEqualToFinalShare", "LessThanInitialShare"] if enable_fs else None
        )
        m.infra = build_standard_manager_infra(
            w_names, tpu_quota=32, priority_classes=pcs, config_obj=cfg, include_queues=False,
        )
        m.infra.append(make_infra_event("management", make_cohort("mgr-fs-cohort", tpu_quota=32, cpu_quota=256, mem_gi_quota=1024)))
        m.infra.append(
            make_infra_event(
                "management",
                make_cluster_queue(
                    "cq-greedy", tpu_quota=0, cpu_quota=0, mem_gi_quota=0, cohort_name="mgr-fs-cohort",
                    reclaim_within_cohort="Any", fair_sharing_weight="1", admission_checks=[DEFAULT_AC_NAME],
                ),
            )
        )
        m.infra.append(
            make_infra_event(
                "management",
                make_cluster_queue(
                    "cq-victim", tpu_quota=0, cpu_quota=0, mem_gi_quota=0, cohort_name="mgr-fs-cohort",
                    reclaim_within_cohort="Any", fair_sharing_weight="1", admission_checks=[DEFAULT_AC_NAME],
                ),
            )
        )
        m.infra.append(make_infra_event("management", make_local_queue("lq-greedy", "cq-greedy")))
        m.infra.append(make_infra_event("management", make_local_queue("lq-victim", "cq-victim")))
        for wn in w_names:
            w[wn].infra = build_standard_worker_infra(wn, num_nodes=4, priority_classes=pcs, include_queues=False)
            w[wn].infra.append(make_infra_event(wn, make_cohort("wrk-fs-cohort", tpu_quota=16, cpu_quota=64, mem_gi_quota=256)))
            w[wn].infra.append(make_infra_event(wn, make_cluster_queue("cq-greedy", tpu_quota=0, cpu_quota=0, mem_gi_quota=0, cohort_name="wrk-fs-cohort")))
            w[wn].infra.append(make_infra_event(wn, make_cluster_queue("cq-victim", tpu_quota=0, cpu_quota=0, mem_gi_quota=0, cohort_name="wrk-fs-cohort")))
            w[wn].infra.append(make_infra_event(wn, make_local_queue("lq-greedy", "cq-greedy")))
            w[wn].infra.append(make_infra_event(wn, make_local_queue("lq-victim", "cq-victim")))
        # t0: cq-greedy monopolizes all 32 TPUs across worker-01 & worker-02!
        for idx in range(8):
            wn = w_names[idx // 4]
            n_idx = idx % 4
            add_t0_multikueue_workload(
                m, w[wn], wn,
                name=f"init-greedy-{idx:02d}", remaining_sec=18.0, lq="lq-greedy", cq="cq-greedy",
                node_names=[f"{wn.replace('worker-', 'w')}-node-{n_idx:02d}"],
                prio="p-greedy", prio_val=200,
            )
        for j in range(4):
            add_scheduled_workflow(
                m, "management", name=f"arr-victim-{j:02d}", arrival_sec=3.0, duration_sec=8.0,
                lq="lq-victim", cq="cq-victim", prio="p-victim",
            )
        return m, w

    # mk24: Management Fair Sharing Disabled Control
    m24, w24 = _build_mgr_fs_twin(enable_fs=False)
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk24",
            slug="fairshare-2w-disabled-monopolization-control",
            category="6. Fair Sharing at Management & Fleet Level",
            title="Management Fair Sharing Disabled Control (`nominalQuota: 0` Classical Preemption — Twin of mk25)",
            feature_focus="Management `Configuration` omits `fairSharing`: under Classical Preemption with `nominalQuota: 0`, greedy `t0` monopolizer holds `32/32` fleet TPUs while `cq-victim` starves `~15s` (`0` evictions)",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk24-fairshare-2w-disabled-monopolization-control",
            setup_summary="2 workers (`32 TPUs`), Cohort `mgr-fs-cohort (32 TPUs)`, `cq-greedy (nominal: 0)` and `cq-victim (nominal: 0)`. At `t0`, `cq-greedy` holds all `32/32` TPUs (`18s` remaining). At `t=3s`, `cq-victim` submits `4` `4-TPU` jobs (`8s`).",
            expected_behavior="Because global Fair Sharing is disabled and `cq-victim` has `nominalQuota: 0`, Classical Preemption issues `0` evictions; `cq-victim` waits `~15s` until `t=18s` (`12/12` complete).",
            expected_metrics=[
                "`Management Evictions (4b)`: Strictly **`0`**.",
                "`Manager Wait Time`: `p-victim` waits `~14s–17s`.",
            ],
            must_not_happen=["Any `FairSharing` eviction when `fairSharing` is omitted in Management `Configuration`."],
            paired_with="mk25-fairshare-2w-pbs-50-50-rebalance",
            management=m24,
            workers=w24,
        )
    )

    # mk25: Management Fair Sharing 50/50 Fleet Rebalance
    m25, w25 = _build_mgr_fs_twin(enable_fs=True)
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk25",
            slug="fairshare-2w-pbs-50-50-rebalance",
            category="6. Fair Sharing at Management & Fleet Level",
            title="Management Preemption-Based Fair Sharing `50/50` Fleet Rebalance Across 2 Workers (Twin of mk24)",
            feature_focus="Management `Configuration.fairSharing` rebalances `32` fleet TPUs `50/50` at `t=3s` by evicting `4` greedy `t0` MultiKueue workloads across the `2` workers (`FairSharing = 4`)",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk25-fairshare-2w-pbs-50-50-rebalance",
            setup_summary="Identical cluster, `t0` MultiKueue greedy monopolization (`32/32` TPUs), and `cq-victim` arrivals as `mk24`, with Management `Configuration` enabling `fairSharing`.",
            expected_behavior="At `t=3s`, Management Kueue triggers **`4` `FairSharing` preemptions** against `cq-greedy` `t0` workloads across `worker-01`/`worker-02`, admits all `4` `cq-victim` jobs immediately (`< 3s` wait -> `50/50` share = `16/16` TPUs), and re-admits the `4` evicted `cq-greedy` jobs once `cq-victim` completes (`12/12` complete).",
            expected_metrics=[
                "`Management Evictions (4b)`: **`4` `FairSharing` preemptions** (vs. `0` in `mk24`).",
                "`Manager Wait Time`: `p-victim` drops from `~15s` (`mk24`) to **`< 3.0s`**.",
            ],
            must_not_happen=["`cq-victim` starving behind `cq-greedy` `t0` workloads."],
            paired_with="mk24-fairshare-2w-disabled-monopolization-control",
            management=m25,
            workers=w25,
        )
    )

    # mk26: Asymmetric 3:1 Fair Sharing + AdmissionFairSharing Across 3 Workers
    w_names26 = ["worker-01", "worker-02", "worker-03"]
    m26, w26 = _new_pair(w_names26)
    pcs26 = [("p-silver", 100), ("p-gold", 200)]
    cfg26 = make_configuration(
        fair_sharing_strategies=["LessThanOrEqualToFinalShare", "LessThanInitialShare"],
        admission_fair_sharing={
            "usageHalfLifeTime": "60s",
            "usageSamplingInterval": "2s",
            "resourceWeights": {"cpu": 1, "memory": 1, "google.com/tpu": 4},
        },
    )
    m26.infra = build_standard_manager_infra(
        w_names26, tpu_quota=48, priority_classes=pcs26, config_obj=cfg26, include_queues=False,
    )
    m26.infra.append(make_infra_event("management", make_cohort("mgr-3to1", tpu_quota=48, cpu_quota=384, mem_gi_quota=1536)))
    m26.infra.append(
        make_infra_event(
            "management",
            make_cluster_queue(
                "cq-gold", tpu_quota=0, cpu_quota=0, mem_gi_quota=0, cohort_name="mgr-3to1",
                reclaim_within_cohort="Any", fair_sharing_weight="3", admission_checks=[DEFAULT_AC_NAME],
                admission_mode="UsageBasedAdmissionFairSharing",
            ),
        )
    )
    m26.infra.append(
        make_infra_event(
            "management",
            make_cluster_queue(
                "cq-silver", tpu_quota=0, cpu_quota=0, mem_gi_quota=0, cohort_name="mgr-3to1",
                reclaim_within_cohort="Any", fair_sharing_weight="1", admission_checks=[DEFAULT_AC_NAME],
            ),
        )
    )
    m26.infra.append(make_infra_event("management", make_local_queue("lq-gold-a", "cq-gold", fair_sharing_weight="1")))
    m26.infra.append(make_infra_event("management", make_local_queue("lq-gold-b", "cq-gold", fair_sharing_weight="1")))
    m26.infra.append(make_infra_event("management", make_local_queue("lq-silver", "cq-silver")))
    for wn in w_names26:
        w26[wn].infra = build_standard_worker_infra(wn, num_nodes=4, priority_classes=pcs26, include_queues=False)
        w26[wn].infra.append(make_infra_event(wn, make_cohort("wrk-3to1", tpu_quota=16, cpu_quota=64, mem_gi_quota=256)))
        w26[wn].infra.append(make_infra_event(wn, make_cluster_queue("cq-gold", tpu_quota=0, cpu_quota=0, mem_gi_quota=0, cohort_name="wrk-3to1")))
        w26[wn].infra.append(make_infra_event(wn, make_cluster_queue("cq-silver", tpu_quota=0, cpu_quota=0, mem_gi_quota=0, cohort_name="wrk-3to1")))
        w26[wn].infra.append(make_infra_event(wn, make_local_queue("lq-gold-a", "cq-gold")))
        w26[wn].infra.append(make_infra_event(wn, make_local_queue("lq-gold-b", "cq-gold")))
        w26[wn].infra.append(make_infra_event(wn, make_local_queue("lq-silver", "cq-silver")))
    # t0: cq-silver occupies all 12 nodes across 3 workers (48 TPUs).
    for idx in range(12):
        wn = w_names26[idx // 4]
        n_idx = idx % 4
        add_t0_multikueue_workload(
            m26, w26[wn], wn,
            name=f"init-silver-{idx:02d}", remaining_sec=18.0, lq="lq-silver", cq="cq-silver",
            node_names=[f"{wn.replace('worker-', 'w')}-node-{n_idx:02d}"],
            prio="p-silver", prio_val=100,
        )
    # At t=3s: cq-gold claims 9 x 4 TPU = 36 TPUs (exact 3:1 = 75% share!).
    for j in range(9):
        lq_g = "lq-gold-a" if j < 6 else "lq-gold-b"
        add_scheduled_workflow(
            m26, "management", name=f"arr-gold-{j:02d}", arrival_sec=3.0, duration_sec=8.0,
            lq=lq_g, cq="cq-gold", prio="p-gold",
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk26",
            slug="fairshare-3w-asymmetric-3to1-and-afs",
            category="6. Fair Sharing at Management & Fleet Level",
            title="Management `3:1` Asymmetric Fair Sharing + `AdmissionFairSharing` Across 3 Workers",
            feature_focus="Combines `fairSharing.weight: 3 vs 1` (`cq-gold` claims `36/48 = 75%` fleet share by evicting `9` of `12` `cq-silver` `t0` workloads) with `Configuration.admissionFairSharing` (`UsageBasedAdmissionFairSharing`)",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk26-fairshare-3w-asymmetric-3to1-and-afs",
            setup_summary="3 workers (`48 TPUs`). Management `Configuration` enables `fairSharing` and `admissionFairSharing` (`60s` half-life). `cq-gold (weight: 3)` uses `UsageBasedAdmissionFairSharing` across `lq-gold-a`/`lq-gold-b`; `cq-silver (weight: 1)` starts with `12/12` `t0` workloads (`48 TPUs`, `18s`). At `t=3s`, `cq-gold` submits `9` `4-TPU` jobs (`36 TPUs`).",
            expected_behavior="Management `FairSharing` evicts **`9` of `12`** `cq-silver` `t0` workloads (`9` `FairSharing` evictions), leaving `3` `cq-silver` (`25%`) + admitting all `9` `cq-gold` (`75%`) immediately (`< 3s`), then finishes all `21/21` cleanly.",
            expected_metrics=[
                "`Management Evictions (4b)`: **`9` `FairSharing` preemptions** (`3:1` asymmetric DRS split across `48` TPUs).",
                "`Manager Wait Time`: `p-gold` `AVG < 3.0s`.",
                "`Completions`: `21/21` finish.",
            ],
            must_not_happen=["`cq-gold` restricted to `50%` (`6` jobs) instead of `75%` (`9` jobs), or `Configuration.admissionFairSharing` rejected on chamber startup."],
            management=m26,
            workers=w26,
        )
    )

    # =========================================================================
    # CATEGORY 7 (mk27 - mk30): Worker Outages, Accelerated WFPR, & Scraper Stress
    # =========================================================================

    # mk27: Total Worker Cluster Outage -> workerLostTimeout Eviction + Cross-Worker Failover
    w_names27 = ["worker-01", "worker-02", "worker-03"]
    m27, w27 = _new_pair(w_names27)
    pcs27 = [("p-std", 100)]
    cfg27 = make_configuration(
        multi_kueue={"workerLostTimeout": "20s", "gcInterval": "4s"},
    )
    m27.infra = build_standard_manager_infra(
        w_names27, tpu_quota=48, priority_classes=pcs27, config_obj=cfg27,
    )
    for wn in w_names27:
        w27[wn].infra = build_standard_worker_infra(wn, num_nodes=4, priority_classes=pcs27)
    # 4 t0 MultiKueue standalone Pods running on worker-01 (16/16 TPUs); worker-02 & worker-03 are idle!
    # Upstream kueue:main implements MultiKueueLocalStatusResetter + IsActive()=false specifically for standalone Pods
    # so permanent worker outage after SyncJob clears quota/status on Management and fails over cleanly.
    for i in range(4):
        add_t0_multikueue_workload(
            m27, w27["worker-01"], "worker-01",
            name=f"init-w1-{i:02d}", remaining_sec=48.0, lq="lq-mk", cq="cq-mk",
            object_kind="Pod", node_names=[f"w01-node-{i:02d}"], prio="p-std", prio_val=100,
        )
    # 2 healthy arrivals at t=1s (land on worker-02/03).
    for i in range(2):
        add_scheduled_workflow(
            m27, "management", name=f"arr-ok-{i:02d}", arrival_sec=1.0, duration_sec=8.0,
            lq="lq-mk", cq="cq-mk", prio="p-std",
        )
    # At t=4s (wall = 1s at --speedup 4): worker-01 experiences TOTAL CLUSTER OUTAGE!
    m27.infra.append(
        make_infra_event(
            "management",
            make_multikueue_cluster("worker-01", outage=True),
            offset_sec=4.0,
            event_type="Update",
        )
    )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk27",
            slug="failure-3w-total-worker-outage-failover",
            category="7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper",
            title="Total Worker Cluster Failure (`workerLostTimeout`) Eviction & MultiKueue Failover (3 Workers)",
            feature_focus="Total worker outage (`kwok-kube-apiserver` scaled to `0` on `worker-01`) triggers Management `MultiKueueCluster Active=False`, `workerLostTimeout` eviction (`AdmissionCheck`), and automatic failover of all `4` running `t0` `Pod` workloads (`MultiKueueLocalStatusResetter`) onto `worker-02`/`worker-03`",
            recommended_cmd=(
                "python3 deploy/scripts/testrunner.py "
                "testscenarios/self-test-multikueue/mk27-failure-3w-total-worker-outage-failover --speedup 4"
            ),
            setup_summary="3 workers (`4n × 4 TPU` each = `48 TPUs`). Management `Configuration.multiKueue: {workerLostTimeout: 20s, gcInterval: 4s}` (`5s` / `1s` wall at `--speedup 4`). At `t0`, `4` `t0` MultiKueue standalone `Pod` workloads (`remaining=48s` / `12s` wall) run on `worker-01`; `2` peer `JobSet`s arrive at `t=1s` (`8s`). At `t=4s` (`1s` wall), `worker-01` suffers a total API-server outage.",
            expected_behavior="`worker-01` loses its API server at `wall=1s`. Management marks `worker-01` `Active=False (ClientConnectionFailed)`, waits `workerLostTimeout=5s` wall, evicts all `4` `worker-01` `Workload`s (`reason: AdmissionCheck`, `Admitting remote lost`), resets Management `Pod` status, and immediately fails them over onto healthy `worker-02`/`worker-03` (`6/6` total finish cleanly).",
            expected_metrics=[
                "`Management Evictions (4b)`: **`4` `AdmissionCheck` evictions** when `worker-01` outage exceeds `workerLostTimeout`.",
                "`Fleet Saturation (Section 5)`: Uses pre-outage `worker-01` node snapshot fallback without crashing.",
                "`Completions`: All `6/6` finish cleanly on `worker-02`/`worker-03`.",
            ],
            must_not_happen=[
                "Testrunner hanging on dead `worker-01` API server or crashing during `multikueue_metrics_report`.",
                "`worker-01` workloads orphaned forever instead of failing over after `workerLostTimeout`.",
            ],
            speedup_hint=4.0,
            management=m27,
            workers=w27,
        )
    )

    # mk28: Worker Node Failure + Accelerated waitForPodsReady.recoveryTimeout Failover vs TAS Spare Hot-Swap
    w_names28 = ["worker-01", "worker-02", "worker-03"]
    m28, w28 = _new_pair(w_names28)
    pcs28 = [("p-std", 100)]
    cfg28_mgr = make_configuration(
        feature_gates={"TASFailedNodeReplacement": True},
    )
    cfg28_wrk = make_configuration(
        wait_for_pods_ready={
            "enable": True,
            "timeout": "80s",
            "recoveryTimeout": "56s",
            "blockAdmission": False,
            "requeuingStrategy": {"timestamp": "Eviction", "backoffLimitCount": 3, "backoffBaseSeconds": 2, "backoffMaxSeconds": 4},
        },
        feature_gates={"TASFailedNodeReplacement": True, "TASFailedNodeReplacementFailFast": False},
    )
    m28.infra = build_standard_manager_infra(
        w_names28, tpu_quota=48, with_topology=True, priority_classes=pcs28, config_obj=cfg28_mgr,
    )
    # worker-01: 4 nodes (1 rack -> ZERO spare nodes for 4-pod full-rack t0 job!)
    w28["worker-01"].infra = build_standard_worker_infra(
        "worker-01", num_nodes=4, with_topology=True, priority_classes=pcs28, config_obj=cfg28_wrk,
    )
    # worker-02: 4 nodes (1 rack -> HAS 1 spare node for 3-pod t0 job!)
    w28["worker-02"].infra = build_standard_worker_infra(
        "worker-02", num_nodes=4, with_topology=True, priority_classes=pcs28, config_obj=cfg28_wrk,
    )
    # worker-03: 4 nodes (1 rack -> idle target for failover when worker-01 fails a node!)
    w28["worker-03"].infra = build_standard_worker_infra(
        "worker-03", num_nodes=4, with_topology=True, priority_classes=pcs28, config_obj=cfg28_wrk,
    )
    # t0 on worker-01: 4-pod full-rack job (0 spare nodes on worker-01!)
    add_t0_multikueue_workload(
        m28, w28["worker-01"], "worker-01",
        name="js-failover-w1", remaining_sec=88.0, lq="lq-mk", cq="cq-mk",
        node_names=[f"w01-node-{i:02d}" for i in range(4)],
        prio="p-std", prio_val=100, backoff_limit=4,
        tas_required_level="cloud.google.com/gke-tpu-partition-2x2x4-id", with_topology=True,
    )
    # t0 on worker-02: 3-pod job (1 spare node w02-node-03 in Rack 0!)
    add_t0_multikueue_workload(
        m28, w28["worker-02"], "worker-02",
        name="js-hotswap-w2", remaining_sec=88.0, lq="lq-mk", cq="cq-mk",
        node_names=[f"w02-node-{i:02d}" for i in range(3)],
        prio="p-std", prio_val=100, backoff_limit=4,
        tas_required_level="cloud.google.com/gke-tpu-partition-2x2x4-id", with_topology=True,
    )
    # At t=4s (1s wall at 4x): BOTH w01-node-00 AND w02-node-00 fail!
    for wn in ["worker-01", "worker-02"]:
        w28[wn].infra.append(
            make_infra_event(
                wn,
                make_node(
                    wn, 0, with_topology=True, ready_status="False", unschedulable=True,
                    extra_taints=[{"key": "node.kubernetes.io/unreachable", "effect": "NoExecute"}],
                ),
                offset_sec=4.0,
                event_type="Update",
            )
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk28",
            slug="failure-3w-node-failure-accelerated-wfpr-tas",
            category="7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper",
            title="Worker Node Failure: Accelerated `waitForPodsReady.recoveryTimeout` Failover vs. In-Place TAS Hot-Swap",
            feature_focus="Simultaneous node failures on `worker-01` (no spare -> accelerated `recoveryTimeout` triggers `PodsReadyTimeout` eviction + MultiKueue failover to `worker-03`) and `worker-02` (spare node `w02-node-03` hot-swaps TAS pod inside `14s` wall `recoveryTimeout` with `0` evictions)",
            recommended_cmd=(
                "python3 deploy/scripts/testrunner.py "
                "testscenarios/self-test-multikueue/mk28-failure-3w-node-failure-accelerated-wfpr-tas --speedup 4"
            ),
            setup_summary="3 TAS workers (`4n × 4 TPU` each = `1` rack/worker). Workers configure `waitForPodsReady: {timeout: 80s, recoveryTimeout: 56s}` (`20s / 14s` wall at `--speedup 4`, exceeding Kubernetes `batch/v1` `Job`'s `10s` pod-failure backoff) + `TASFailedNodeReplacement: true`, `TASFailedNodeReplacementFailFast: false`. `t0` (`remaining=88s` / `22s` wall): `js-failover-w1` (`4` pods) fills `worker-01`; `js-hotswap-w2` (`3` pods) leaves `w02-node-03` spare on `worker-02`; `worker-03` is idle. At `t=4s` (`1s` wall), `w01-node-00` and `w02-node-00` fail (`NoExecute`).",
            expected_behavior="`worker-02` hot-swaps `js-hotswap-w2` onto `w02-node-03` in place after `Job` backoff (`~10s` < `14s` `recoveryTimeout`, `0` `worker-02` evictions). `worker-01` has `0` spares, so accelerated `recoveryTimeout` (`14s` wall) evicts `js-failover-w1` (`PodsReadyTimeout`), Management resets `AdmissionCheck=Retry`, and fails `js-failover-w1` over to `worker-03` (`2/2` complete).",
            expected_metrics=[
                "`Worker Evictions (Section 4)`: `worker-01` records **`1` `PodsReadyTimeout` eviction** while `worker-02` records **`0` evictions**.",
                "`Completions`: Both `js-failover-w1` (on `worker-03`) and `js-hotswap-w2` (on `worker-02`) finish cleanly.",
            ],
            must_not_happen=[
                "`js-failover-w1` hanging indefinitely on degraded `worker-01` instead of triggering `recoveryTimeout` failover.",
                "`js-hotswap-w2` unnecessarily evicted on `worker-02` despite healthy spare `w02-node-03`.",
            ],
            speedup_hint=4.0,
            management=m28,
            workers=w28,
        )
    )

    # mk29: Stuck pod-never-ready + Worker Node NoExecute Taint Triggering Accelerated waitForPodsReady.timeout
    w_names29 = ["worker-01", "worker-02"]
    m29, w29 = _new_pair(w_names29)
    pcs29 = [("p-std", 100)]
    cfg29_mgr = make_configuration(
        wait_for_pods_ready={
            "enable": True,
            "timeout": "20s",
            "blockAdmission": True,
            "requeuingStrategy": {"timestamp": "Eviction", "backoffLimitCount": 0, "backoffBaseSeconds": 2, "backoffMaxSeconds": 4},
        },
    )
    cfg29_wrk = make_configuration(
        wait_for_pods_ready={
            "enable": True,
            "timeout": "40s",
            "recoveryTimeout": "12s",
            "blockAdmission": False,
        },
    )
    m29.infra = build_standard_manager_infra(w_names29, tpu_quota=32, priority_classes=pcs29, config_obj=cfg29_mgr)
    for wn in w_names29:
        w29[wn].infra = build_standard_worker_infra(wn, num_nodes=4, priority_classes=pcs29, config_obj=cfg29_wrk)
    # t0 on worker-01: 4-pod job filling worker-01 (16/16 TPUs).
    add_t0_multikueue_workload(
        m29, w29["worker-01"], "worker-01",
        name="init-w1-taint-victim", remaining_sec=24.0, lq="lq-mk", cq="cq-mk",
        node_names=[f"w01-node-{i:02d}" for i in range(4)],
        prio="p-std", prio_val=100, backoff_limit=4,
    )
    # At t=0s: stuck pod-never-ready job lands on idle worker-02 (16/16 TPUs).
    add_scheduled_workflow(
        m29, "management", name="js-stuck-never-ready", arrival_sec=0.0, duration_sec=12.0,
        lq="lq-mk", cq="cq-mk", num_pods=4, prio="p-std", never_ready=True, record_full=False,
        true_duration_sec=24.0,
    )
    # At t=4s (1s wall at 4x): w01-node-00 gets NoExecute taint -> triggers worker-01 recoveryTimeout at ~4s wall!
    w29["worker-01"].infra.append(
        make_infra_event(
            "worker-01",
            make_node(
                "worker-01", 0, ready_status="False", unschedulable=True,
                extra_taints=[{"key": "node.kubernetes.io/unreachable", "effect": "NoExecute"}],
            ),
            offset_sec=4.0,
            event_type="Update",
        )
    )
    # At t=8s (2s wall): healthy job arrives; blocked while blockAdmission=true until js-stuck deactivates at ~5s wall.
    add_scheduled_workflow(
        m29, "management", name="js-healthy-after", arrival_sec=8.0, duration_sec=8.0,
        lq="lq-mk", cq="cq-mk", num_pods=2, prio="p-std",
    )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk29",
            slug="failure-2w-stuck-pods-and-node-taint-wfpr",
            category="7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper",
            title="Stuck `pod-never-ready` + Node `NoExecute` Taint Triggering Accelerated `waitForPodsReady`",
            feature_focus="Exercises accelerated `waitForPodsReady` across both layers: `worker-01` `recoveryTimeout` (`3s` wall) evicts `init-w1-taint-victim` for failover while Management `timeout` (`5s` wall, `backoffLimitCount: 0`, `blockAdmission: true`) evicts & deactivates `js-stuck-never-ready`",
            recommended_cmd=(
                "python3 deploy/scripts/testrunner.py "
                "testscenarios/self-test-multikueue/mk29-failure-2w-stuck-pods-and-node-taint-wfpr --speedup 4"
            ),
            setup_summary="2 workers (`4n × 4 TPU` each = `32 TPUs`). Management `waitForPodsReady`: `timeout=20s` (`5s` wall at `4x`), `blockAdmission=true`, `backoffLimitCount=0`. Workers: `recoveryTimeout=12s` (`3s` wall). `t0`: `init-w1-taint-victim` fills `worker-01`; `t=0s`: `js-stuck-never-ready` fills `worker-02`; `t=4s` (`1s` wall): `w01-node-00` gets `NoExecute` taint; `t=8s`: `js-healthy-after` (`8 TPUs`) arrives.",
            expected_behavior="`worker-01` evicts `init-w1-taint-victim` via `recoveryTimeout` (`~4s` wall). At `~5s` wall, Management `waitForPodsReady.timeout` evicts and deactivates `js-stuck-never-ready`, lifting `blockAdmission` and freeing `worker-02` so both `init-w1-taint-victim` and `js-healthy-after` run to completion (`workloads finished = 3` including deactivated `js-stuck-never-ready`).",
            expected_metrics=[
                "`Management & Worker Evictions`: `1` `PodsReadyTimeout` on `worker-01` (`recoveryTimeout`) and `1` `PodsReadyTimeout` on Management (`timeout` + deactivation).",
                "`Completions`: `init-w1-taint-victim` + `js-healthy-after` complete cleanly on `worker-02`.",
            ],
            must_not_happen=["`js-stuck-never-ready` looping forever or permanently blocking `js-healthy-after`."],
            speedup_hint=4.0,
            management=m29,
            workers=w29,
        )
    )

    # mk30: Full-Stack 4-Worker Stress Scenario for Live cluster-scraper (--hash-names & Plain)
    w_names30 = [f"worker-0{i}" for i in range(1, 5)]
    m30, w30 = _new_pair(w_names30)
    pcs30 = [("p-gold", 400), ("p-silver", 200), ("p-bronze", 100)]
    cfg30_mgr = make_configuration(
        fair_sharing_strategies=["LessThanOrEqualToFinalShare", "LessThanInitialShare"],
        wait_for_pods_ready={"enable": True, "timeout": "48s", "recoveryTimeout": "28s"},
        multi_kueue={"workerLostTimeout": "36s", "gcInterval": "8s"},
        feature_gates={"TASFailedNodeReplacement": True, "TASFailedNodeReplacementFailFast": False},
    )
    cfg30_wrk = make_configuration(
        wait_for_pods_ready={"enable": True, "timeout": "48s", "recoveryTimeout": "28s"},
        feature_gates={"TASFailedNodeReplacement": True, "TASFailedNodeReplacementFailFast": False},
    )
    m30.infra = build_standard_manager_infra(
        w_names30, tpu_quota=64, with_topology=True, priority_classes=pcs30, config_obj=cfg30_mgr, include_queues=False,
    )
    m30.infra.append(make_infra_event("management", make_cohort("mgr-full", tpu_quota=0, cpu_quota=0, mem_gi_quota=0)))
    m30.infra.append(
        make_infra_event(
            "management",
            make_cluster_queue(
                "cq-gold", tpu_quota=32, cpu_quota=256, mem_gi_quota=1024, cohort_name="mgr-full",
                within_cq="LowerPriority", reclaim_within_cohort="Any", fair_sharing_weight="2",
                admission_checks=[DEFAULT_AC_NAME],
            ),
        )
    )
    m30.infra.append(
        make_infra_event(
            "management",
            make_cluster_queue(
                "cq-silver", tpu_quota=32, cpu_quota=256, mem_gi_quota=1024, cohort_name="mgr-full",
                within_cq="LowerPriority", reclaim_within_cohort="Any", fair_sharing_weight="1",
                admission_checks=[DEFAULT_AC_NAME],
            ),
        )
    )
    m30.infra.append(make_infra_event("management", make_local_queue("lq-gold", "cq-gold")))
    m30.infra.append(make_infra_event("management", make_local_queue("lq-silver", "cq-silver")))
    for wn in w_names30:
        w30[wn].infra = build_standard_worker_infra(
            wn, num_nodes=4, with_topology=True, priority_classes=pcs30, config_obj=cfg30_wrk, include_queues=False,
        )
        w30[wn].infra.append(make_infra_event(wn, make_cohort("wrk-full", tpu_quota=0, cpu_quota=0, mem_gi_quota=0)))
        w30[wn].infra.append(
            make_infra_event(wn, make_cluster_queue("cq-gold", tpu_quota=8, cpu_quota=32, mem_gi_quota=128, cohort_name="wrk-full", within_cq="LowerPriority"))
        )
        w30[wn].infra.append(
            make_infra_event(wn, make_cluster_queue("cq-silver", tpu_quota=8, cpu_quota=32, mem_gi_quota=128, cohort_name="wrk-full", within_cq="LowerPriority"))
        )
        w30[wn].infra.append(make_infra_event(wn, make_local_queue("lq-gold", "cq-gold")))
        w30[wn].infra.append(make_infra_event(wn, make_local_queue("lq-silver", "cq-silver")))
    # t0: worker-01 runs 3-pod TAS JobSet (1 spare node for hot-swap), worker-02..04 run bronze/silver t0 jobs.
    add_t0_multikueue_workload(
        m30, w30["worker-01"], "worker-01",
        name="t0-w1-tas", remaining_sec=44.0, lq="lq-silver", cq="cq-silver",
        node_names=["w01-node-00", "w01-node-01", "w01-node-02"], prio="p-bronze", prio_val=100,
        tas_required_level="cloud.google.com/gke-tpu-partition-2x2x4-id", with_topology=True,
    )
    for wn in ["worker-02", "worker-03", "worker-04"]:
        sw = wn.replace("worker-", "w")
        add_t0_multikueue_workload(
            m30, w30[wn], wn,
            name=f"t0-{sw}-full", remaining_sec=44.0, lq="lq-silver", cq="cq-silver",
            node_names=[f"{sw}-node-{k:02d}" for k in range(4)], prio="p-bronze", prio_val=100,
            tas_required_level="cloud.google.com/gke-tpu-partition-2x2x4-id", with_topology=True,
        )
    # At t=4s (2s wall at 2x): w01-node-00 fails; hot-swaps onto spare w01-node-03 (~10s backoff < 14s recoveryTimeout).
    w30["worker-01"].infra.append(
        make_infra_event(
            "worker-01",
            make_node("worker-01", 0, with_topology=True, ready_status="False", unschedulable=True,
                      extra_taints=[{"key": "node.kubernetes.io/not-ready", "effect": "NoSchedule"}]),
            offset_sec=4.0, event_type="Update",
        )
    )
    # At t=28s (14s wall at 2x, right after worker-01 hot-swap): high-priority cq-gold TAS challengers preempt cq-silver.
    for i in range(2):
        add_scheduled_workflow(
            m30, "management", name=f"arr-gold-{i}", arrival_sec=28.0, duration_sec=8.0,
            lq="lq-gold", cq="cq-gold", num_pods=4, prio="p-gold",
            tas_required_level="cloud.google.com/gke-tpu-partition-2x2x4-id",
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk30",
            slug="fullstack-4w-scraper-hash-and-failures",
            category="7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper",
            title="Full-Stack 4-Worker MultiKueue Stress + Live `cluster-scraper` (`--hash-names` & Plain)",
            feature_focus="End-to-end integration test combining `t0` MultiKueue TAS state, `Configuration` (`fairSharing`, `waitForPodsReady`, `multiKueue`), `worker-01` TAS spare hot-swap (`0` worker evictions), Management Cohort/FairSharing preemption (`>= 2`), and live `5`-chamber `cluster-scraper` plain & `--scrape-hash-names` capture",
            recommended_cmd=(
                "python3 deploy/scripts/testrunner.py "
                "testscenarios/self-test-multikueue/mk30-fullstack-4w-scraper-hash-and-failures "
                "--speedup 2 --scrape-output-dir /tmp/mk30-scrape --scrape-hash-names"
            ),
            setup_summary="4 TAS workers (`4n × 4 TPU` each = `64 TPUs`). `t0` (`remaining=44s` / `22s` wall at `2x`): `4` `JobSet`s in `cq-silver` (`nominal=32`, borrowing `28` in `mgr-full`) occupy `60/64` TPUs (`w01-node-03` free on `worker-01`). At `t=4s` (`2s` wall), `w01-node-00` fails (hot-swapped in place onto `w01-node-03` inside `14s` wall `recoveryTimeout`). At `t=28s` (`14s` wall), `2` `4`-pod `cq-gold` `JobSet`s (`32 TPUs`, `p-gold=400`) preempt `2` `t0` `cq-silver` workloads across healthy workers via Management Cohort/FairSharing.",
            expected_behavior="All `6/6` workloads finish cleanly (`worker-01` hot-swaps with `0` worker evictions; Management triggers `>= 2` Cohort/FairSharing preemptions when `arr-gold-*` arrive); `5` `cluster-scraper` streams (`management` + `worker-01..04`) capture zero `Secret`/credential leaks, exact `MultiKueueCluster`/`MultiKueueConfig`/`AdmissionCheck` events, matching salted `h-...` workload linkage (`management` <-> `workers`), and `Node` `Update` failure events.",
            expected_metrics=[
                "`Management Evictions (4b)`: `>= 2` preemptions (`InCohortReclamation` / `FairSharing`) when `arr-gold-*` arrive.",
                "`cluster-scraper (--scrape-hash-names)`: `0` raw `Secret`s, `0` leaked server URLs, and 100% consistent Management <-> Worker hashed `workloadName` / `prebuiltWorkloadName` pairs.",
                "`Completions`: All `6/6` finish.",
            ],
            must_not_happen=[
                "Any credential/URL/Secret leak in scraped JSONL files.",
                "Mismatched hashed workload names between Management and Worker scrapes.",
            ],
            speedup_hint=2.0,
            management=m30,
            workers=w30,
        )
    )

    return scenarios
