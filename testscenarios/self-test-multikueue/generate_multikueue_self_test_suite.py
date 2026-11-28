#!/usr/bin/env python3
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

"""Deterministic generator for the 30-scenario MultiKueue Self-Test Suite (`testscenarios/self-test-multikueue/`).

Generates 30 live-runnable 1+N cluster scenarios (`mk01`–`mk30`, each with 2–4 worker clusters) covering:
- Category 1 (`mk01`–`mk05`): Greenfield MultiKueue Dispatch, Heterogeneous Workers, & Queueing
- Category 2 (`mk06`–`mk10`): Consistent `t0` State Across Management & Worker Chambers
- Category 3 (`mk11`–`mk15`): Worker-Level Preemption & Re-Dispatch
- Category 4 (`mk16`–`mk19`): Management-Level Preemption & Remote Cleanup
- Category 5 (`mk20`–`mk23`): TAS vs. No-TAS in MultiKueue
- Category 6 (`mk24`–`mk26`): Fair Sharing at Management & Fleet Level
- Category 7 (`mk27`–`mk30`): Total Worker Outage, Node Failure + Accelerated `waitForPodsReady`, & Scraper

Usage:
    python3 testscenarios/self-test-multikueue/generate_multikueue_self_test_suite.py
    python3 deploy/scripts/generate_scenario_readme.py --all --root ./testscenarios/self-test-multikueue
    python3 testscenarios/self-test-multikueue/generate_multikueue_self_test_suite.py --check
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import shutil
import sys
from typing import Any

SUITE_DIR = Path(__file__).resolve().parent
if str(SUITE_DIR) not in sys.path:
    sys.path.insert(0, str(SUITE_DIR))

from mk_advanced_scenarios import build_advanced_15_scenarios  # noqa: E402
from mk_helpers import (  # noqa: E402
    DEFAULT_FLAVOR,
    DEFAULT_NS,
    ClusterEvents,
    MultiKueueScenarioSpec,
    add_scheduled_workflow,
    add_t0_multikueue_workload,
    add_worker_infra_pod,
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
    make_priority_class,
)


def build_core_15_scenarios() -> list[MultiKueueScenarioSpec]:
    """Build deterministic MultiKueue scenarios `mk01` through `mk15`."""
    scenarios: list[MultiKueueScenarioSpec] = []

    def _new_pair(worker_names: list[str]) -> tuple[ClusterEvents, dict[str, ClusterEvents]]:
        return ClusterEvents(), {w: ClusterEvents() for w in worker_names}

    # =========================================================================
    # CATEGORY 1 (mk01 - mk05): Greenfield MultiKueue Dispatch & Queueing
    # =========================================================================

    # mk01: Symmetric 2-Worker Greenfield Saturation & Load Balance
    w1 = ["worker-01", "worker-02"]
    m01, wk01 = _new_pair(w1)
    m01.infra = build_standard_manager_infra(w1, tpu_quota=32)
    for wn in w1:
        wk01[wn].infra = build_standard_worker_infra(wn, num_nodes=4)
    for i in range(12):
        add_scheduled_workflow(
            m01, "management", name=f"gf-sym-{i:02d}", arrival_sec=0.0, duration_sec=8.0,
            lq="lq-mk", cq="cq-mk", prio="p-standard",
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk01",
            slug="greenfield-2w-symmetric-baseline",
            category="1. Greenfield MultiKueue Dispatch & Queueing",
            title="Greenfield Symmetric 2-Worker MultiKueue Saturation Baseline",
            feature_focus="End-to-end 1+2 chamber federation, secret wiring, balanced `JobSet` dispatch across `2` symmetric workers (`8` in Wave 1 + `4` in Wave 2), `0` evictions, and fleet metrics aggregation",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk01-greenfield-2w-symmetric-baseline",
            setup_summary="2 symmetric workers (`4n × 4 TPU` each = `32 TPUs` total). At `t=0s`, `12` single-pod (`4-TPU`, `8s`) `JobSet`s arrive on Management.",
            expected_behavior="`8` `JobSet`s admit immediately (`4` on `worker-01`, `4` on `worker-02` = `32/32` TPUs) in Wave 1 (`t=0s–8s`), and the remaining `4` run in Wave 2 (`t=8s–16s`); `12/12` complete.",
            expected_metrics=[
                "`Dispatch Table (Section 1)`: `FLEET TOTAL = 12`, both workers actively receive admissions.",
                "`Manager & Worker Wait (Section 3)`: Wave 1 `< 2s`, Wave 2 `~8s`.",
                "`Evictions (Section 4 & 4b)`: `0` across management and workers.",
            ],
            must_not_happen=["All `12` workloads funneling exclusively to 1 worker when both are idle, or any stuck workload."],
            management=m01,
            workers=wk01,
        )
    )

    # mk02: Heterogeneous 3-Worker Fitness Routing (2n / 4n / 6n)
    w2 = ["worker-01", "worker-02", "worker-03"]
    m02, wk02 = _new_pair(w2)
    m02.infra = build_standard_manager_infra(w2, tpu_quota=48)
    for wn, n_cnt in [("worker-01", 2), ("worker-02", 4), ("worker-03", 6)]:
        wk02[wn].infra = build_standard_worker_infra(wn, num_nodes=n_cnt)
    for i in range(4):
        add_scheduled_workflow(
            m02, "management", name=f"gf-big16-{i:02d}", arrival_sec=0.0, duration_sec=8.0,
            lq="lq-mk", cq="cq-mk", num_pods=4, prio="p-standard",
        )
    for i in range(4):
        add_scheduled_workflow(
            m02, "management", name=f"gf-sml4-{i:02d}", arrival_sec=0.0, duration_sec=8.0,
            lq="lq-mk", cq="cq-mk", num_pods=1, prio="p-standard",
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk02",
            slug="greenfield-3w-heterogeneous-capacity",
            category="1. Greenfield MultiKueue Dispatch & Queueing",
            title="Heterogeneous 3-Worker Fitness Routing (`2n / 4n / 6n` Workers)",
            feature_focus="MultiKueue worker-side admissibility filtering ensures `16-TPU` (`4`-pod) `JobSet`s only admit on `worker-02` (`16`) and `worker-03` (`24`), never stalling on `2`-node `worker-01` (`8 TPUs`), while small `4-TPU` jobs utilize `worker-01`",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk02-greenfield-3w-heterogeneous-capacity",
            setup_summary="3 heterogeneous workers: `worker-01` (`2n = 8 TPUs`), `worker-02` (`4n = 16 TPUs`), `worker-03` (`6n = 24 TPUs`, total `48 TPUs`). `4` large `16-TPU` + `4` small `4-TPU` `JobSet`s (`8s`) arrive at `t=0s`.",
            expected_behavior="`gf-big16-*` exclusively admit onto `worker-02`/`worker-03`, while `worker-01` runs `gf-sml4-*`; all `8/8` complete with `0` evictions.",
            expected_metrics=[
                "`Dispatch Table`: `worker-01` admits only `4-TPU` small jobs; all `16-TPU` jobs finish cleanly via `worker-02`/`03`.",
                "`Completions`: `8/8` complete.",
            ],
            must_not_happen=["`gf-big16-*` admitted onto `2`-node `worker-01` and deadlocking in `Pending` pods."],
            management=m02,
            workers=wk02,
        )
    )

    # mk03: 4-Worker Dual-Pool Isolation (pool-a -> [worker-01,02], pool-b -> [worker-03,04])
    w3 = [f"worker-0{i}" for i in range(1, 5)]
    m03, wk03 = _new_pair(w3)
    m03.infra = [
        make_infra_event("management", make_namespace()),
        make_infra_event("management", make_flavor(DEFAULT_FLAVOR)),
        make_infra_event("management", make_priority_class("p-standard", 100)),
        *[make_infra_event("management", make_multikueue_cluster(wn)) for wn in w3],
        make_infra_event("management", make_multikueue_config("mkcfg-a", ["worker-01", "worker-02"])),
        make_infra_event("management", make_multikueue_config("mkcfg-b", ["worker-03", "worker-04"])),
        make_infra_event("management", make_admission_check("ac-a", "mkcfg-a")),
        make_infra_event("management", make_admission_check("ac-b", "mkcfg-b")),
        make_infra_event("management", make_cluster_queue("cq-pool-a", tpu_quota=32, admission_checks=["ac-a"])),
        make_infra_event("management", make_cluster_queue("cq-pool-b", tpu_quota=32, admission_checks=["ac-b"])),
        make_infra_event("management", make_local_queue("lq-pool-a", "cq-pool-a")),
        make_infra_event("management", make_local_queue("lq-pool-b", "cq-pool-b")),
    ]
    for wn in ["worker-01", "worker-02"]:
        wk03[wn].infra = build_standard_worker_infra(wn, num_nodes=4, cq_name="cq-pool-a", lq_name="lq-pool-a")
    for wn in ["worker-03", "worker-04"]:
        wk03[wn].infra = build_standard_worker_infra(wn, num_nodes=4, cq_name="cq-pool-b", lq_name="lq-pool-b")
    for i in range(6):
        add_scheduled_workflow(
            m03, "management", name=f"pool-a-js-{i:02d}", arrival_sec=0.0, duration_sec=8.0,
            lq="lq-pool-a", cq="cq-pool-a", prio="p-standard",
        )
    for i in range(4):
        add_scheduled_workflow(
            m03, "management", name=f"pool-b-js-{i:02d}", arrival_sec=0.0, duration_sec=8.0,
            lq="lq-pool-b", cq="cq-pool-b", prio="p-standard",
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk03",
            slug="greenfield-4w-dual-pool-isolation",
            category="1. Greenfield MultiKueue Dispatch & Queueing",
            title="4-Worker Dual-Pool Isolation via Distinct `MultiKueueConfig`s & `AdmissionCheck`s",
            feature_focus="Multiple `AdmissionCheck` / `MultiKueueConfig` pairs strictly isolate `cq-pool-a -> [worker-01, worker-02]` (`6` jobs) and `cq-pool-b -> [worker-03, worker-04]` (`4` jobs) in a single management federation",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk03-greenfield-4w-dual-pool-isolation",
            setup_summary="4 workers (`4n × 4 TPU` each = `64 TPUs`). `cq-pool-a` binds `ac-a -> [worker-01, worker-02]`; `cq-pool-b` binds `ac-b -> [worker-03, worker-04]`. `6` jobs target `lq-pool-a` and `4` jobs target `lq-pool-b`.",
            expected_behavior="`pool-a-js-*` run only on `worker-01/02` (`sum=6`) and `pool-b-js-*` run only on `worker-03/04` (`sum=4`); `10/10` complete with `0` cross-pool leakage.",
            expected_metrics=[
                "`Dispatch Table`: `worker-01 + worker-02 == 6` and `worker-03 + worker-04 == 4`.",
                "`Completions`: `10/10` finish.",
            ],
            must_not_happen=["Any `pool-a` workload dispatched to `worker-03/04` or vice versa."],
            management=m03,
            workers=wk03,
        )
    )

    def _build_queueing_twin(strategy: str, *, mixed_job_api: bool) -> tuple[ClusterEvents, dict[str, ClusterEvents]]:
        wn_l = ["worker-01", "worker-02"]
        m, wk = _new_pair(wn_l)
        m.infra = build_standard_manager_infra(wn_l, tpu_quota=32, queueing_strategy=strategy)
        for wn in wn_l:
            wk[wn].infra = build_standard_worker_infra(wn, num_nodes=4, queueing_strategy=strategy)
        # t=0s: 6 x 4-TPU (12s) => 24/32 TPUs used (4 TPUs free per worker, 8 free total in cq-mk).
        for i in range(6):
            add_scheduled_workflow(
                m, "management", name=f"q-head-{i:02d}", arrival_sec=0.0, duration_sec=12.0,
                lq="lq-mk", cq="cq-mk", prio="p-standard",
            )
        # t=1s: 12-TPU (3-pod) blocker cannot fit in 8 free TPUs -> blocks StrictFIFO, allows BestEffortFIFO backfill!
        add_scheduled_workflow(
            m, "management", name="q-big-blocker", arrival_sec=1.0, duration_sec=8.0,
            lq="lq-mk", cq="cq-mk", num_pods=3, prio="p-standard",
        )
        # t=2s: 2 small 4-TPU jobs (8 TPUs total -> fit cleanly alongside 24/32 TPUs!).
        for i in range(2):
            add_scheduled_workflow(
                m, "management", name=f"q-small-bf-{i:02d}", arrival_sec=2.0, duration_sec=8.0,
                lq="lq-mk", cq="cq-mk", num_pods=1, prio="p-standard",
                object_kind="Job" if mixed_job_api else "JobSet",
            )
        return m, wk

    # mk04: StrictFIFO HOL Blocking Control
    m04, wk04 = _build_queueing_twin("StrictFIFO", mixed_job_api=False)
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk04",
            slug="greenfield-2w-strict-fifo-hol",
            category="1. Greenfield MultiKueue Dispatch & Queueing",
            title="Management `StrictFIFO` Head-of-Line Blocking Control (Twin of mk05)",
            feature_focus="Baseline control verifying `StrictFIFO` holds small `t=2s` `4-TPU` MultiKueue jobs behind unschedulable `t=1s` `q-big-blocker` (`12 TPUs`) until `q-head-*` finish at `t=12s`",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk04-greenfield-2w-strict-fifo-hol",
            setup_summary="2 workers (`32 TPUs`), `StrictFIFO` on management + workers. `t=0s`: `6` × `4-TPU` (`12s`) occupy `24/32` TPUs. `t=1s`: `q-big-blocker` (`12 TPUs`, `8s`) queues. `t=2s`: `2` `q-small-bf-*` (`4 TPU` each, `8s`) arrive.",
            expected_behavior="Under `StrictFIFO`, `q-big-blocker` blocks `q-small-bf-*` from backfilling into the `8` free TPUs (`q-small-bf-*` wait `~10s–12s` alongside `q-big-blocker`); all `9/9` complete.",
            expected_metrics=[
                "`Manager Wait Time`: Tail (`P90`/`MAX`) exceeds `10s` because `q-small-bf-*` wait behind `q-big-blocker`.",
                "`Completions`: `9/9` complete.",
            ],
            must_not_happen=["`q-small-bf-*` admitting at `t=2s` under `StrictFIFO`."],
            paired_with="mk05-greenfield-2w-best-effort-fifo-mixed-apis",
            management=m04,
            workers=wk04,
        )
    )

    # mk05: BestEffortFIFO Backfill + Mixed JobSet & batch/v1 Job
    m05, wk05 = _build_queueing_twin("BestEffortFIFO", mixed_job_api=True)
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk05",
            slug="greenfield-2w-best-effort-fifo-mixed-apis",
            category="1. Greenfield MultiKueue Dispatch & Queueing",
            title="Management `BestEffortFIFO` Backfill With Mixed `JobSet` + `batch/v1 Job` APIs (Twin of mk04)",
            feature_focus="Identical traffic to `mk04` with `BestEffortFIFO` and `batch/v1 Job` backfill jobs: verifies both `JobSet` & `Job` MultiKueue adapters in one run and eliminates HOL blocking for `q-small-bf-*`",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk05-greenfield-2w-best-effort-fifo-mixed-apis",
            setup_summary="Identical capacity & timings to `mk04`, switching `queueingStrategy: BestEffortFIFO` and submitting `q-small-bf-*` (`t=2s`) as `batch/v1 Job`s (`managedBy: kueue.x-k8s.io/multikueue`).",
            expected_behavior="`q-small-bf-*` (`Job`) backfill immediately (`wait < 3s`) into the `8` free TPUs across `worker-01/02` while `q-big-blocker` (`JobSet`) waits for Wave 1; `9/9` complete with lower average wait than `mk04`.",
            expected_metrics=[
                "`Manager Wait Time`: Only `q-big-blocker` waits (`~11s`); all other `8` jobs (`6` `JobSet` + `2` `Job`) admit `< 3s` (`AVG` strictly lower than `mk04`).",
                "`Completions`: `9/9` finish (`7` `JobSet` + `2` `batch/v1 Job`).",
            ],
            must_not_happen=["`batch/v1 Job` rejected or stuck in MultiKueue federation."],
            paired_with="mk04-greenfield-2w-strict-fifo-hol",
            management=m05,
            workers=wk05,
        )
    )

    # =========================================================================
    # CATEGORY 2 (mk06 - mk10): Consistent t0 State Across Management & Workers
    # =========================================================================

    # mk06: t0 Saturates worker-01, New Arrivals Spill Cleanly onto worker-02
    w6 = ["worker-01", "worker-02"]
    m06, wk06 = _new_pair(w6)
    m06.infra = build_standard_manager_infra(w6, tpu_quota=32)
    for wn in w6:
        wk06[wn].infra = build_standard_worker_infra(wn, num_nodes=4)
    for i in range(4):
        add_t0_multikueue_workload(
            m06, wk06["worker-01"], "worker-01",
            name=f"init-w1-{i:02d}", remaining_sec=16.0, lq="lq-mk", cq="cq-mk",
            node_names=[f"w01-node-{i:02d}"], prio="p-standard", prio_val=100,
        )
    for i in range(4):
        add_scheduled_workflow(
            m06, "management", name=f"arr-spill-{i:02d}", arrival_sec=2.0, duration_sec=8.0,
            lq="lq-mk", cq="cq-mk", prio="p-standard",
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk06",
            slug="t0-2w-saturated-worker1-overflow-worker2",
            category="2. Consistent t0 State Across Management & Workers",
            title="Saturated `t0` `worker-01` (`16/16`) Forcing Immediate Overflow to Idle `worker-02`",
            feature_focus="Consistent `t0` MultiKueue bootstrap on `management` + `worker-01` holds `worker-01` at `16/16` TPUs so `t=2s` arrivals dispatch strictly onto idle `worker-02` with `< 3s` wait and `0` collisions",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk06-t0-2w-saturated-worker1-overflow-worker2",
            setup_summary="2 workers (`32 TPUs`). `4` `t0` MultiKueue `JobSet`s (`remaining=16s`) fill `worker-01` (`16/16`); `worker-02` starts idle. At `t=2s`, `4` new `4-TPU` `JobSet`s (`8s`) arrive.",
            expected_behavior="`t=2s` offset shifts remaining runtime to `14s`; `4` `arr-spill-*` admit immediately onto `worker-02` (`< 3s` wait) while `init-w1-*` finish undisturbed on `worker-01` (`8/8` finish).",
            expected_metrics=[
                "`Dispatch Table`: All `4` post-`t0` arrivals run on `worker-02` while `init-w1-*` run on `worker-01` (`4` each).",
                "`Manager Wait Time`: `arr-spill-*` `< 3.0s`.",
            ],
            must_not_happen=["`arr-spill-*` sent to saturated `worker-01` or `t0` workloads double-counted."],
            management=m06,
            workers=wk06,
        )
    )

    # mk07: t0 Saturates All 3 Workers -> New Arrivals Held Until Quota Release
    w7 = ["worker-01", "worker-02", "worker-03"]
    m07, wk07 = _new_pair(w7)
    m07.infra = build_standard_manager_infra(w7, tpu_quota=48)
    for wn in w7:
        wk07[wn].infra = build_standard_worker_infra(wn, num_nodes=4)
    for idx in range(12):
        wn = w7[idx // 4]
        n_i = idx % 4
        add_t0_multikueue_workload(
            m07, wk07[wn], wn,
            name=f"init-full-{idx:02d}", remaining_sec=16.0, lq="lq-mk", cq="cq-mk",
            node_names=[f"{wn.replace('worker-', 'w')}-node-{n_i:02d}"], prio="p-standard", prio_val=100,
        )
    for j in range(6):
        add_scheduled_workflow(
            m07, "management", name=f"arr-wait-{j:02d}", arrival_sec=2.0, duration_sec=8.0,
            lq="lq-mk", cq="cq-mk", prio="p-standard",
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk07",
            slug="t0-3w-all-workers-busy-quota-release",
            category="2. Consistent t0 State Across Management & Workers",
            title="Full 3-Worker `t0` Saturation Blocking Arrivals Until `t0` Quota Releases",
            feature_focus="Verifies Management & all `3` worker chambers enforce `48/48` `t0` quota occupancy (`12` paired `t0` workloads) and hold `6` `t=2s` arrivals `Pending` for `~14s` until `t0` finishes cleanly",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk07-t0-3w-all-workers-busy-quota-release",
            setup_summary="3 workers (`48 TPUs`). `t0`: `12` MultiKueue `JobSet`s (`remaining=16s`, `4` per worker) fill `48/48` TPUs. `t=2s` (jumps `+2s` -> remaining `14s`): `6` new `4-TPU` `JobSet`s (`8s`) arrive.",
            expected_behavior="`arr-wait-*` stay `Pending` on Management for `~13s–15s` until `init-full-*` finish cleanly, then admit across all `3` workers (`18/18` finish, `0` evictions).",
            expected_metrics=[
                "`Manager Wait Time`: `arr-wait-*` `AVG ≈ 13s–16s` (proving `t0` quota genuinely held all `48` TPUs).",
                "`Completions`: `18/18` complete with `0` evictions.",
            ],
            must_not_happen=["`arr-wait-*` admitting at `wall ≈ 0s` (`wait < 3s`), which would mean Management `t0` quota wasn't held."],
            management=m07,
            workers=wk07,
        )
    )

    # mk08: Hybrid Worker infra-pods + MultiKueue t0 Workloads
    w8 = ["worker-01", "worker-02"]
    m08, wk08 = _new_pair(w8)
    m08.infra = build_standard_manager_infra(w8, tpu_quota=24)
    wk08["worker-01"].infra = build_standard_worker_infra("worker-01", num_nodes=4, cq_tpu_quota=8, cq_cpu_quota=32, cq_mem_gi_quota=128)
    wk08["worker-02"].infra = build_standard_worker_infra("worker-02", num_nodes=4, cq_tpu_quota=16, cq_cpu_quota=64, cq_mem_gi_quota=256)
    for i in range(2):
        add_worker_infra_pod(
            wk08["worker-01"], "worker-01", pod_name=f"w1-sys-{i}", node_name=f"w01-node-{i:02d}", remaining_sec=16.0,
        )
        add_t0_multikueue_workload(
            m08, wk08["worker-01"], "worker-01",
            name=f"init-hyb-w1-{i}", remaining_sec=16.0, lq="lq-mk", cq="cq-mk",
            node_names=[f"w01-node-{i + 2:02d}"], prio="p-standard", prio_val=100,
        )
        add_t0_multikueue_workload(
            m08, wk08["worker-02"], "worker-02",
            name=f"init-hyb-w2-{i}", remaining_sec=16.0, lq="lq-mk", cq="cq-mk",
            node_names=[f"w02-node-{i:02d}"], prio="p-standard", prio_val=100,
        )
    for i in range(2):
        add_scheduled_workflow(
            m08, "management", name=f"arr-hyb-{i}", arrival_sec=0.0, duration_sec=8.0,
            lq="lq-mk", cq="cq-mk", prio="p-standard",
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk08",
            slug="t0-2w-hybrid-infra-pods-and-kueue",
            category="2. Consistent t0 State Across Management & Workers",
            title="Hybrid `t0` Worker Partitioning: Non-Kueue `infra-pods` + MultiKueue `t0` Workloads + Arrivals",
            feature_focus="Separates non-Kueue `infra-pods` (`8 TPUs` on `worker-01`) from `t0` MultiKueue workloads (`8` on `worker-01`, `8` on `worker-02`), routing `2` new arrivals onto free `worker-02` nodes with zero node collisions",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk08-t0-2w-hybrid-infra-pods-and-kueue",
            setup_summary="2 workers (`32 TPUs`). `worker-01` holds `2` non-Kueue `infra-pods` (`8 TPUs`) + `2` `t0` MultiKueue jobs (`8 TPUs`, CQ quota `8`). `worker-02` holds `2` `t0` MultiKueue jobs (`8 TPUs`) + `8` free TPUs. `2` `4-TPU` arrivals (`8s`) arrive at `t=0s`.",
            expected_behavior="`infra-pods` consume `0` Kueue quota while physically pinning `w01-node-00..01`; `arr-hyb-*` land on `worker-02`'s free `w02-node-02..03` (`6/6` Kueue jobs complete, `0` evictions).",
            expected_metrics=[
                "`Completions`: All `6/6` MultiKueue workloads finish cleanly without Pod scheduling errors on `worker-01`.",
            ],
            must_not_happen=["`worker-01` `infra-pods` treated as MultiKueue workloads or leaking onto Management."],
            management=m08,
            workers=wk08,
        )
    )

    # mk09: Infinite t0 MultiKueue Workloads + Bounded --duration Cutoff
    w9 = ["worker-01", "worker-02", "worker-03"]
    m09, wk09 = _new_pair(w9)
    m09.infra = build_standard_manager_infra(w9, tpu_quota=48)
    for wn in w9:
        wk09[wn].infra = build_standard_worker_infra(wn, num_nodes=4)
    for idx, wn in enumerate(w9):
        sw = wn.replace("worker-", "w")
        for n_i in range(2):
            add_t0_multikueue_workload(
                m09, wk09[wn], wn,
                name=f"init-inf-{sw}-{n_i}", remaining_sec=86400.0, lq="lq-mk", cq="cq-mk",
                node_names=[f"{sw}-node-{n_i:02d}"], prio="p-standard", prio_val=100, is_infinite=True,
            )
    for j in range(6):
        add_scheduled_workflow(
            m09, "management", name=f"arr-fin-{j:02d}", arrival_sec=0.0, duration_sec=8.0,
            lq="lq-mk", cq="cq-mk", prio="p-standard",
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk09",
            slug="t0-3w-infinite-t0-duration-cutoff",
            category="2. Consistent t0 State Across Management & Workers",
            title="Infinite `t0` MultiKueue Incumbents (`24/48` TPUs) With `--duration 20s` Cutoff",
            feature_focus="Infinite (`86400s` placeholder) `t0` MultiKueue `JobSet`s stay running across the `20s` eval window (`ACTIVE AT END ≈ 50%`) while `6` finite `8s` arrivals share the remaining `24` TPUs (`COMPLETED ONLY > 0%`)",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk09-t0-3w-infinite-t0-duration-cutoff --duration 20s",
            setup_summary="3 workers (`48 TPUs`). `6` infinite `t0` MultiKueue workloads hold `2` nodes per worker (`24/48` TPUs). `6` finite `4-TPU` (`8s`) arrivals run in the free `24` TPUs under `--duration 20s`.",
            expected_behavior="All `6` finite arrivals complete in `< 12s`; the `6` infinite `t0` workloads remain active until `--duration 20s` cutoff, where `Section 5` reports `~50%` `ACTIVE AT END` plus completed arrivals.",
            expected_metrics=[
                "`Fleet Saturation (Section 5a)`: `ACTIVE AT END ≈ 45%–55%`, `COMPLETED ONLY ≈ 18%–25%`, `EFFECTIVE SAT ≈ 65%–78%`.",
                "`Manager Status`: `6` finished + `6` admitted active at cutoff.",
            ],
            must_not_happen=["Infinite `t0` workloads terminating early before `--duration 20s` cutoff."],
            duration_hint="20s",
            management=m09,
            workers=wk09,
        )
    )

    # mk10: 4 TAS Workers with t0 Occupied Racks + Post-t0 Arrivals Landing on Free Racks
    w10 = [f"worker-0{i}" for i in range(1, 5)]
    m10, wk10 = _new_pair(w10)
    m10.infra = build_standard_manager_infra(w10, tpu_quota=128, with_topology=True)
    for wn in w10:
        wk10[wn].infra = build_standard_worker_infra(wn, num_nodes=8, with_topology=True)
        sw = wn.replace("worker-", "w")
        add_t0_multikueue_workload(
            m10, wk10[wn], wn,
            name=f"t0-tas-{sw}-r0", remaining_sec=16.0, lq="lq-mk", cq="cq-mk",
            node_names=[f"{sw}-node-0{k}" for k in range(4)],
            prio="p-standard", prio_val=100,
            tas_required_level="cloud.google.com/gke-tpu-partition-2x2x4-id", with_topology=True,
        )
    for idx in range(4):
        add_scheduled_workflow(
            m10, "management", name=f"arr-tas-r1-{idx}", arrival_sec=1.0, duration_sec=8.0,
            lq="lq-mk", cq="cq-mk", num_pods=4, prio="p-standard",
            tas_required_level="cloud.google.com/gke-tpu-partition-2x2x4-id",
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk10",
            slug="t0-4w-tas-occupied-racks-and-arrivals",
            category="2. Consistent t0 State Across Management & Workers",
            title="Consistent 4-Worker TAS `t0` Rack Occupancy (`DelayedTopologyRequest`) & Rack-1 Arrivals",
            feature_focus="Synchronizes `topologyAssignment` and `delayedTopologyRequest: Ready` for `4` full-rack `t0` TAS workloads across `4` workers while `4` new full-rack TAS arrivals immediately pack onto free Rack 1",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk10-t0-4w-tas-occupied-racks-and-arrivals",
            setup_summary="4 TAS workers (`8n × 4 TPU` each = `2` racks/worker, `128 TPUs`). `t0`: `4` `4`-pod TAS workloads (`remaining=16s`) occupy Rack 0 (`node-00..03`) on each worker. `t=1s`: `4` new `4`-pod TAS `JobSet`s (`8s`) arrive.",
            expected_behavior="`arr-tas-r1-*` immediately place onto intact Rack 1 (`node-04..07`) of all `4` workers (`< 3s` wait, `0` evictions, `8/8` TAS completions).",
            expected_metrics=[
                "`Dispatch Table`: `worker-01..04` each run `1` `t0` workload (Rack 0) + `1` arriving workload (Rack 1).",
                "`Manager Wait Time`: `arr-tas-r1-*` `AVG < 3.0s`.",
            ],
            must_not_happen=["`OutOfSync` deletes on Management for `t0` TAS workloads missing `DelayedTopologyRequest` sync."],
            management=m10,
            workers=wk10,
        )
    )

    # =========================================================================
    # CATEGORY 3 (mk11 - mk15): Worker-Level Preemption
    # =========================================================================

    def _build_worker_preempt_twin(w1_within_cq: str) -> tuple[ClusterEvents, dict[str, ClusterEvents]]:
        wn_l = ["worker-01", "worker-02"]
        m, wk = _new_pair(wn_l)
        pcs = [("p-low", 100), ("p-high", 300)]
        m.infra = build_standard_manager_infra(wn_l, tpu_quota=32, within_cq="Never", priority_classes=pcs)
        wk["worker-01"].infra = build_standard_worker_infra("worker-01", num_nodes=4, within_cq=w1_within_cq, priority_classes=pcs)
        wk["worker-02"].infra = build_standard_worker_infra("worker-02", num_nodes=4, within_cq="Never", priority_classes=pcs)
        # t=0s: 8 x 4-TPU p-low MultiKueue jobs (16s) fill BOTH worker-01 & worker-02 (4+4 = 32/32 TPUs).
        for i in range(8):
            add_scheduled_workflow(
                m, "management", name=f"mk-low-{i:02d}", arrival_sec=0.0, duration_sec=16.0,
                lq="lq-mk", cq="cq-mk", prio="p-low",
            )
        # t=4s: 2 worker-local p-high jobs arrive directly on worker-01 (managedBy omitted)!
        for j in range(2):
            add_scheduled_workflow(
                wk["worker-01"], "worker-01", name=f"w1-local-high-{j:02d}", arrival_sec=4.0, duration_sec=8.0,
                lq="lq-mk", cq="cq-mk", prio="p-high", managed_by_multikueue=False,
            )
        return m, wk

    # mk11: Worker Preemption Disabled Control
    m11, wk11 = _build_worker_preempt_twin("Never")
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk11",
            slug="worker-preempt-2w-disabled-control",
            category="3. Worker-Level Preemption",
            title="Worker Preemption Disabled Control (`worker-01` `withinClusterQueue: Never` — Twin of mk12)",
            feature_focus="Baseline control: `worker-01` keeps `withinClusterQueue: Never`, so `w1-local-high-*` (`t=4s`) wait `~12s` behind saturated MultiKueue `p-low` jobs (`0` evictions)",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk11-worker-preempt-2w-disabled-control",
            setup_summary="2 workers (`32 TPUs`). `t=0s`: `8` `p-low (100)` MultiKueue `JobSet`s (`16s`) saturate both workers. `t=4s`: `worker-01` receives `2` local `p-high (300)` `JobSet`s (`8s`) while `worker-01` has `withinClusterQueue: Never`.",
            expected_behavior="Zero evictions occur; `w1-local-high-*` wait `~12s` until `mk-low-*` complete (`10/10` total finish).",
            expected_metrics=[
                "`Worker Evictions (Section 4)`: `worker-01 = 0`.",
                "`Per-Worker Wait (Section 3c)`: `worker-01` `p-high` waits `~11s–14s`.",
            ],
            must_not_happen=["Any worker eviction on `worker-01` when `withinClusterQueue: Never`."],
            paired_with="mk12-worker-preempt-2w-local-evicts-multikueue",
            management=m11,
            workers=wk11,
        )
    )

    # mk12: Worker Local High-Priority Evicts MultiKueue + Management Re-Dispatches
    m12, wk12 = _build_worker_preempt_twin("LowerPriority")
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk12",
            slug="worker-preempt-2w-local-evicts-multikueue",
            category="3. Worker-Level Preemption",
            title="Worker `LowerPriority` Preempts MultiKueue Workloads & Management Re-Dispatches (Twin of mk11)",
            feature_focus="Worker `withinClusterQueue: LowerPriority` evicts `2` running MultiKueue workloads for local `p-high` (`worker-01`), propagates remote eviction to Management (`AdmissionCheck=Retry`), and Management re-admits victims afterward",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk12-worker-preempt-2w-local-evicts-multikueue",
            setup_summary="Identical to `mk11` except `worker-01` `cq-mk` sets `withinClusterQueue: LowerPriority`.",
            expected_behavior="At `t=4s`, `worker-01` preempts `2` MultiKueue `p-low` workloads (`InClusterQueue = 2`), admits `w1-local-high-*` immediately (`< 3s` wait), Management detects remote `Evicted=True`, resets `AdmissionCheck=Retry`, and re-admits both victims cleanly (`10/10` complete).",
            expected_metrics=[
                "`Worker Evictions (Section 4)`: **`worker-01` `InClusterQueue = 2`** (vs. `0` in `mk11`).",
                "`Per-Worker Wait (Section 3c)`: `worker-01` `p-high` `< 3.0s` (vs. `~12s` in `mk11`).",
                "`Completions`: All `10/10` workloads (`8` MultiKueue + `2` worker-local) complete.",
            ],
            must_not_happen=["Preempted MultiKueue workloads remaining stuck instead of retrying on Management."],
            paired_with="mk11-worker-preempt-2w-disabled-control",
            management=m12,
            workers=wk12,
        )
    )

    # mk13: Worker Preempts t0 MultiKueue Workload -> Management Fails Over to Idle worker-02
    w13 = ["worker-01", "worker-02"]
    m13, wk13 = _new_pair(w13)
    pcs13 = [("p-low", 100), ("p-high", 300)]
    m13.infra = build_standard_manager_infra(w13, tpu_quota=32, within_cq="Never", priority_classes=pcs13)
    wk13["worker-01"].infra = build_standard_worker_infra("worker-01", num_nodes=4, within_cq="LowerPriority", priority_classes=pcs13)
    wk13["worker-02"].infra = build_standard_worker_infra("worker-02", num_nodes=4, within_cq="Never", priority_classes=pcs13)
    for i in range(4):
        add_t0_multikueue_workload(
            m13, wk13["worker-01"], "worker-01",
            name=f"t0-w1-low-{i:02d}", remaining_sec=16.0, lq="lq-mk", cq="cq-mk",
            node_names=[f"w01-node-{i:02d}"], prio="p-low", prio_val=100,
        )
    for j in range(2):
        add_scheduled_workflow(
            wk13["worker-01"], "worker-01", name=f"w1-local-high-{j:02d}", arrival_sec=3.0, duration_sec=10.0,
            lq="lq-mk", cq="cq-mk", prio="p-high", managed_by_multikueue=False,
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk13",
            slug="worker-preempt-2w-evict-t0-and-failover",
            category="3. Worker-Level Preemption",
            title="Worker Preemption of `t0` MultiKueue Workloads With Cross-Worker Failover to `worker-02`",
            feature_focus="Local `p-high` job on `worker-01` preempts `2` pre-admitted `t0` MultiKueue workloads, triggering Management `AdmissionCheck=Retry` and immediate cross-worker failover onto idle `worker-02`",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk13-worker-preempt-2w-evict-t0-and-failover",
            setup_summary="2 workers (`32 TPUs`). `t0`: `worker-01` holds `4` `t0` MultiKueue `p-low (100)` jobs (`remaining=16s`); `worker-02` is idle (`0/16` TPUs). `t=3s`: `worker-01` submits `2` local `p-high (300)` jobs (`10s`).",
            expected_behavior="`worker-01` preempts `2` `t0-w1-low-*` jobs (`InClusterQueue = 2` on `worker-01`); Management catches the remote eviction and fails both `t0-w1-low-*` jobs over to idle `worker-02`, finishing `6/6` cleanly.",
            expected_metrics=[
                "`Worker Evictions (Section 4)`: `worker-01` `InClusterQueue = 2`.",
                "`Dispatch Table`: `worker-02` receives the `2` failed-over `t0` workloads.",
                "`Completions`: All `6/6` complete.",
            ],
            must_not_happen=["Preempted `t0` workload unable to move to `worker-02` because of stale worker `nodeSelector` on Management."],
            management=m13,
            workers=wk13,
        )
    )

    # mk14: Worker Cohort Borrow + Reclaim Evicting MultiKueue onto Healthy Sibling Workers
    w14 = ["worker-01", "worker-02", "worker-03"]
    m14, wk14 = _new_pair(w14)
    pcs14 = [("p-std", 100)]
    m14.infra = build_standard_manager_infra(w14, tpu_quota=48, priority_classes=pcs14)
    # worker-01 splits 16 TPUs into cq-mk (8 nominal, borrows 8) + cq-local (8 nominal, reclaimWithinCohort=Any)
    wk14["worker-01"].infra = build_standard_worker_infra("worker-01", num_nodes=4, priority_classes=pcs14, include_queues=False)
    wk14["worker-01"].infra.append(make_infra_event("worker-01", make_cohort("w1-cohort")))
    wk14["worker-01"].infra.append(
        make_infra_event("worker-01", make_cluster_queue("cq-mk", tpu_quota=8, cpu_quota=32, mem_gi_quota=128, cohort_name="w1-cohort", reclaim_within_cohort="Any"))
    )
    wk14["worker-01"].infra.append(
        make_infra_event("worker-01", make_cluster_queue("cq-local", tpu_quota=8, cpu_quota=32, mem_gi_quota=128, cohort_name="w1-cohort", reclaim_within_cohort="Any"))
    )
    wk14["worker-01"].infra.append(make_infra_event("worker-01", make_local_queue("lq-mk", "cq-mk")))
    wk14["worker-01"].infra.append(make_infra_event("worker-01", make_local_queue("lq-local", "cq-local")))
    for wn in ["worker-02", "worker-03"]:
        wk14[wn].infra = build_standard_worker_infra(wn, num_nodes=4, priority_classes=pcs14)
    # t0 on worker-01: 2 x 4-TPU (8 nominal) + 1 x 8-TPU (8 borrowed from cq-local) on cq-mk!
    add_t0_multikueue_workload(
        m14, wk14["worker-01"], "worker-01",
        name="t0-w1-mk-small-0", remaining_sec=16.0, lq="lq-mk", cq="cq-mk",
        node_names=["w01-node-00"], prio="p-std", prio_val=100,
    )
    add_t0_multikueue_workload(
        m14, wk14["worker-01"], "worker-01",
        name="t0-w1-mk-small-1", remaining_sec=16.0, lq="lq-mk", cq="cq-mk",
        node_names=["w01-node-01"], prio="p-std", prio_val=100,
    )
    add_t0_multikueue_workload(
        m14, wk14["worker-01"], "worker-01",
        name="t0-w1-mk-borrow-2n", remaining_sec=16.0, lq="lq-mk", cq="cq-mk",
        node_names=["w01-node-02", "w01-node-03"], prio="p-std", prio_val=100,
    )
    for j in range(2):
        add_scheduled_workflow(
            wk14["worker-01"], "worker-01", name=f"w1-reclaim-local-{j}", arrival_sec=3.0, duration_sec=8.0,
            lq="lq-local", cq="cq-local", prio="p-std", managed_by_multikueue=False,
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk14",
            slug="worker-preempt-3w-cohort-reclaim-on-worker",
            category="3. Worker-Level Preemption",
            title="Worker-Level Cohort Borrow & Reclaim Preempting MultiKueue With Sibling Failover",
            feature_focus="On `worker-01`, `cq-mk` (`8` nominal TPUs) borrows `8` nominal TPUs from `cq-local` at `t0`; `cq-local` arrivals trigger `InCohortReclamation` on `worker-01` and fail over the reclaimed MultiKueue workload to `worker-02`/`03`",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk14-worker-preempt-3w-cohort-reclaim-on-worker",
            setup_summary="3 workers (`48 TPUs`). `worker-01` runs `w1-cohort` (`cq-mk` nominal `8`, `cq-local` nominal `8`, `reclaimWithinCohort: Any`); `t0` MultiKueue jobs fill `16/16` TPUs on `worker-01` (`2` × `4 TPU` + `1` × `8 TPU`). At `t=3s`, `2` `4-TPU` `lq-local` jobs arrive on `worker-01`.",
            expected_behavior="`worker-01` reclaims `8` TPUs (`InCohortReclamation = 1`) by evicting `t0-w1-mk-borrow-2n`, runs `w1-reclaim-local-*` immediately (`< 2s`), and Management re-dispatches `t0-w1-mk-borrow-2n` onto idle `worker-02`/`03` (`5/5` complete).",
            expected_metrics=[
                "`Worker Evictions (Section 4)`: `worker-01` `Total Reclaims >= 1` (`InCohortReclamation`).",
                "`Completions`: All `5/5` workloads finish cleanly.",
            ],
            must_not_happen=["`cq-local` blocked on `worker-01` while `cq-mk` holds borrowed quota."],
            management=m14,
            workers=wk14,
        )
    )

    # mk15: Worker-Level Fair Sharing Evicts MultiKueue for Local Queue + Re-Dispatch
    w15 = ["worker-01", "worker-02", "worker-03"]
    m15, wk15 = _new_pair(w15)
    pcs15 = [("p-mk", 100), ("p-local", 200)]
    cfg15_w1 = make_configuration(fair_sharing_strategies=["LessThanOrEqualToFinalShare", "LessThanInitialShare"])
    m15.infra = build_standard_manager_infra(w15, tpu_quota=48, priority_classes=pcs15)
    wk15["worker-01"].infra = build_standard_worker_infra(
        "worker-01", num_nodes=4, priority_classes=pcs15, config_obj=cfg15_w1, include_queues=False,
    )
    wk15["worker-01"].infra.append(make_infra_event("worker-01", make_cohort("w1-fs-cohort", tpu_quota=16, cpu_quota=64, mem_gi_quota=256)))
    wk15["worker-01"].infra.append(
        make_infra_event(
            "worker-01",
            make_cluster_queue("cq-mk", tpu_quota=0, cpu_quota=0, mem_gi_quota=0, cohort_name="w1-fs-cohort",
                               reclaim_within_cohort="Any", fair_sharing_weight="1"),
        )
    )
    wk15["worker-01"].infra.append(
        make_infra_event(
            "worker-01",
            make_cluster_queue("cq-local", tpu_quota=0, cpu_quota=0, mem_gi_quota=0, cohort_name="w1-fs-cohort",
                               reclaim_within_cohort="Any", fair_sharing_weight="1"),
        )
    )
    wk15["worker-01"].infra.append(make_infra_event("worker-01", make_local_queue("lq-mk", "cq-mk")))
    wk15["worker-01"].infra.append(make_infra_event("worker-01", make_local_queue("lq-local", "cq-local")))
    for wn in ["worker-02", "worker-03"]:
        wk15[wn].infra = build_standard_worker_infra(wn, num_nodes=4, priority_classes=pcs15)
    for i in range(4):
        add_t0_multikueue_workload(
            m15, wk15["worker-01"], "worker-01",
            name=f"t0-w1-fs-mk-{i}", remaining_sec=18.0, lq="lq-mk", cq="cq-mk",
            node_names=[f"w01-node-{i:02d}"], prio="p-mk", prio_val=100,
        )
    for j in range(2):
        add_scheduled_workflow(
            wk15["worker-01"], "worker-01", name=f"w1-fs-local-{j}", arrival_sec=3.0, duration_sec=8.0,
            lq="lq-local", cq="cq-local", prio="p-local", managed_by_multikueue=False,
        )
    scenarios.append(
        MultiKueueScenarioSpec(
            scenario_id="mk15",
            slug="worker-preempt-3w-worker-fair-sharing",
            category="3. Worker-Level Preemption",
            title="Worker-Level Preemption-Based Fair Sharing (`50/50`) Rebalancing MultiKueue vs. Local Queues",
            feature_focus="Per-chamber `Configuration.fairSharing` enabled specifically on `worker-01` evicts `2` `t0` MultiKueue workloads for `2` local `cq-local` challengers (`FairSharing = 2` on `worker-01`), failing evicted jobs over to `worker-02`/`03`",
            recommended_cmd="python3 deploy/scripts/testrunner.py testscenarios/self-test-multikueue/mk15-worker-preempt-3w-worker-fair-sharing",
            setup_summary="3 workers (`48 TPUs`). `worker-01` enables `fairSharing` across `w1-fs-cohort` (`cq-mk` weight `1`, `cq-local` weight `1`). `t0`: `4` MultiKueue workloads (`16/16` TPUs) occupy `worker-01`; `worker-02`/`03` are idle. `t=3s`: `2` `4-TPU` `lq-local` jobs arrive on `worker-01`.",
            expected_behavior="`worker-01` Fair Sharing evicts `2` MultiKueue `t0` workloads (`FairSharing = 2` on `worker-01`), admitting `w1-fs-local-*` `< 3s` while Management immediately fails those `2` jobs over to `worker-02`/`03` (`6/6` finish).",
            expected_metrics=[
                "`Worker Evictions (Section 4)`: `worker-01` `Total Evictions = 2` (`FairSharing = 2`).",
                "`Completions`: `6/6` finish (`2` local on `worker-01` + `2` `t0` stayed on `worker-01` + `2` failed over to `worker-02`/`03`).",
            ],
            must_not_happen=["Per-worker `Configuration.fairSharing` ignored by chamber deployer."],
            management=m15,
            workers=wk15,
        )
    )

    return scenarios


def _write_scenario_files(spec: MultiKueueScenarioSpec, *, check_only: bool) -> list[str]:
    """Write or drift-check all cluster subdirectories + parent scenario docs for one scenario."""
    drift_errors: list[str] = []
    sc_dir = SUITE_DIR / f"{spec.scenario_id}-{spec.slug}"

    clusters: dict[str, ClusterEvents] = {"management": spec.management, **spec.workers}
    expected_subdirs = set(clusters.keys())

    if not check_only:
        sc_dir.mkdir(parents=True, exist_ok=True)
        for existing in list(sc_dir.iterdir()):
            if existing.is_dir() and existing.name not in expected_subdirs:
                shutil.rmtree(existing)

    for cname, cevs in clusters.items():
        cdir = sc_dir / cname
        files_map = {
            "infra.json": "".join(json.dumps(x, separators=(",", ":")) + "\n" for x in cevs.infra),
            "workflows.json": "".join(json.dumps(x, separators=(",", ":")) + "\n" for x in cevs.workflows),
            "execution-time.json": "".join(json.dumps(x, separators=(",", ":")) + "\n" for x in cevs.exec_times),
        }
        if not check_only:
            cdir.mkdir(parents=True, exist_ok=True)
        elif not cdir.is_dir():
            drift_errors.append(f"Missing directory: {cdir.relative_to(SUITE_DIR)}")
            continue

        for fname, content in files_map.items():
            fpath = cdir / fname
            if check_only:
                if not fpath.is_file():
                    drift_errors.append(f"Missing file: {fpath.relative_to(SUITE_DIR)}")
                elif fpath.read_text(encoding="utf-8") != content:
                    drift_errors.append(f"Drifted JSONL content: {fpath.relative_to(SUITE_DIR)}")
            else:
                fpath.write_text(content, encoding="utf-8")

    # Scenario-level AGENTS.md & README.md
    agents_md = _render_scenario_agents_md(spec)
    readme_md = _render_scenario_readme_md(spec)
    for fname, txt in (("AGENTS.md", agents_md), ("README.md", readme_md)):
        fpath = sc_dir / fname
        if check_only:
            if not fpath.is_file():
                drift_errors.append(f"Missing file: {fpath.relative_to(SUITE_DIR)}")
            elif fpath.read_text(encoding="utf-8") != txt:
                drift_errors.append(f"Drifted doc content: {fpath.relative_to(SUITE_DIR)}")
        else:
            fpath.write_text(txt, encoding="utf-8")

    return drift_errors


def _render_scenario_agents_md(spec: MultiKueueScenarioSpec) -> str:
    w_names = sorted(spec.workers.keys())
    paired_note = (
        f"\n- **Paired Cross-Examination Counterpart:** [`{spec.paired_with}`](../{spec.paired_with}/AGENTS.md)"
        if spec.paired_with
        else ""
    )
    lines = [
        f"# Agent Execution & Verification Guide — `{spec.scenario_id}-{spec.slug}`",
        "",
        f"> **{spec.title}**",
        "",
        "## Isolation & Run Instructions",
        "",
        f"- **Worker Count:** `{len(w_names)}` workers (`{', '.join(w_names)}`) + `1` management cluster (`{1 + len(w_names)}` isolated `kueue-optimizer` chambers total).",
        "- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (up to `8` total active chambers fit safely on the 10-node cluster).",
        f"- **Recommended Command:**",
        "  ```bash",
        f"  {spec.recommended_cmd} --namespace-prefix {spec.scenario_id} --base-port 16450",
        "  ```",
        paired_note,
        "",
        "## Expected Metrics & Invariants",
        "",
        *[f"- {m}" for m in spec.expected_metrics],
        "",
        "## Failure Signals (Must Not Happen)",
        "",
        *[f"- {bad}" for bad in spec.must_not_happen],
        "",
    ]
    return "\n".join(line for line in lines if line is not None)


def _render_scenario_readme_md(spec: MultiKueueScenarioSpec) -> str:
    w_names = sorted(spec.workers.keys())
    lines = [
        f"# {spec.scenario_id.upper()}: {spec.title}",
        "",
        f"- **Category:** {spec.category}",
        f"- **Cluster Topology:** `1` Management (`management/`) + `{len(w_names)}` Workers ({', '.join(f'[`{w}`]({w}/README.md)' for w in w_names)})",
        f"- **Feature Focus:** {spec.feature_focus}",
        "",
        "## Scenario Setup",
        "",
        spec.setup_summary,
        "",
        "## Expected Behavior",
        "",
        spec.expected_behavior,
        "",
        "## Quick Run",
        "",
        "```bash",
        spec.recommended_cmd,
        "```",
        "",
        "## Cluster Summaries",
        "",
        "- [`management/README.md`](management/README.md)",
        *[f"- [`{w}/README.md`]({w}/README.md)" for w in w_names],
        "",
    ]
    return "\n".join(lines)


def _render_suite_readme_md(scenarios: list[MultiKueueScenarioSpec]) -> str:
    lines = [
        "# MultiKueue Self-Test Suite (`mk01`–`mk30`)",
        "",
        "Deterministic **30-scenario** multi-cluster benchmark & regression suite (`2–4` worker clusters + `1` management cluster each) generated from `testscenarios/self-test-multikueue/generate_multikueue_self_test_suite.py`.",
        "",
        "## Regeneration & Drift Check",
        "",
        "```bash",
        "python3 testscenarios/self-test-multikueue/generate_multikueue_self_test_suite.py",
        "python3 deploy/scripts/generate_scenario_readme.py --all --root ./testscenarios/self-test-multikueue",
        "python3 testscenarios/self-test-multikueue/generate_multikueue_self_test_suite.py --check",
        "```",
        "",
        "## Scenario Catalog (`30` MultiKueue Scenarios)",
        "",
        "| ID | Workers | Category | Focus | Directory |",
        "| :--- | :---: | :--- | :--- | :--- |",
    ]
    for s in scenarios:
        w_cnt = len(s.workers)
        dname = f"{s.scenario_id}-{s.slug}"
        lines.append(f"| `{s.scenario_id}` | `{w_cnt}` | {s.category} | {s.title} | [`{dname}`]({dname}/README.md) |")
    lines.append("")
    return "\n".join(lines)


def _render_suite_agents_md(scenarios: list[MultiKueueScenarioSpec]) -> str:
    pairs = [(s.scenario_id, s.paired_with.split("-")[0], s.title) for s in scenarios if s.paired_with and s.scenario_id < s.paired_with]
    lines = [
        "# MultiKueue Self-Test Suite Agent Instructions",
        "",
        "## Rules",
        "",
        "1. Always refer to isolated environments as **`kueue-optimizer` chambers** (never `KWOK chambers`).",
        "2. Run each MultiKueue scenario with its own disjoint `--namespace-prefix` and `--base-port` stride (`>= 1 + worker_count`, e.g. `10`). At most **8 concurrent active chambers** should run simultaneously on a 10-node cluster.",
        "3. After any change to `generate_multikueue_self_test_suite.py`, `mk_advanced_scenarios.py`, or `mk_helpers.py`, regenerate and verify:",
        "   ```bash",
        "   make self-tests-multikueue",
        "   make self-tests-multikueue-check",
        "   ```",
        "",
        "## Paired A/B Control Verification Pairs",
        "",
        "| Control | Experimental | Property Under Test |",
        "| :--- | :--- | :--- |",
        *[f"| `{a}` | `{b}` | {t} |" for a, b, t in pairs],
        "",
    ]
    return "\n".join(lines)


def build_all_30_scenarios() -> list[MultiKueueScenarioSpec]:
    all_specs = build_core_15_scenarios() + build_advanced_15_scenarios()
    all_specs.sort(key=lambda s: s.scenario_id)
    assert len(all_specs) == 30, f"Expected 30 MultiKueue scenarios, got {len(all_specs)}"
    for s in all_specs:
        assert 2 <= len(s.workers) <= 4, f"{s.scenario_id}: worker count must be 2–4, got {len(s.workers)}"
        for wn, cevs in s.workers.items():
            node_names = {
                str((ev.get("payload") or {}).get("metadata", {}).get("name") or "")
                for ev in cevs.infra
                if (ev.get("payload") or {}).get("kind") == "Node"
            }
            for ev in cevs.infra:
                pl = ev.get("payload") or {}
                if pl.get("kind") == "Pod" and ev.get("eventType") == "New":
                    place = str(pl.get("placement") or "")
                    assert place in node_names, (
                        f"{s.scenario_id}/{wn}: Pod '{pl.get('name')}' placement '{place}' "
                        f"not found in worker Nodes {sorted(node_names)}"
                    )
    return all_specs


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Generate or drift-check the 30-scenario MultiKueue self-test suite."
    )
    parser.add_argument(
        "--check",
        action="store_true",
        default=False,
        help="Verify generated scenario files match deterministic suite output without writing.",
    )
    args = parser.parse_args(argv)

    specs = build_all_30_scenarios()
    expected_dirs = {f"{s.scenario_id}-{s.slug}" for s in specs}

    if not args.check:
        for child in SUITE_DIR.iterdir():
            if child.is_dir() and child.name.startswith("mk") and child.name not in expected_dirs:
                shutil.rmtree(child)

    all_errors: list[str] = []
    if args.check:
        for child in sorted(SUITE_DIR.iterdir()):
            if child.is_dir() and child.name.startswith("mk") and child.name not in expected_dirs:
                all_errors.append(f"Unexpected scenario directory: {child.name}")

    for sp in specs:
        all_errors.extend(_write_scenario_files(sp, check_only=args.check))

    suite_docs = {
        "README.md": _render_suite_readme_md(specs),
        "AGENTS.md": _render_suite_agents_md(specs),
    }
    for fname, content in suite_docs.items():
        fp = SUITE_DIR / fname
        if args.check:
            if not fp.is_file():
                all_errors.append(f"Missing suite doc: {fname}")
            elif fp.read_text(encoding="utf-8") != content:
                all_errors.append(f"Drifted suite doc: {fname}")
        else:
            fp.write_text(content, encoding="utf-8")

    if all_errors:
        print(f"ERROR: Found {len(all_errors)} drift/consistency issue(s) in MultiKueue suite:", file=sys.stderr)
        for err in all_errors[:25]:
            print(f"  - {err}", file=sys.stderr)
        return 1

    action = "verified with zero drift" if args.check else "generated cleanly"
    print(f"Successfully {action}: {len(specs)} MultiKueue scenarios under {SUITE_DIR}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
