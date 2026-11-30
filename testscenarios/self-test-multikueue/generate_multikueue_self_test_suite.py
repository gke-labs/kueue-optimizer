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
from datetime import datetime
import json
from pathlib import Path
import re
import shlex
import shutil
import sys

SUITE_DIR = Path(__file__).resolve().parent
REPO_ROOT = SUITE_DIR.parent.parent
DEPLOY_SCRIPTS_DIR = REPO_ROOT / "deploy" / "scripts"
for _p in (SUITE_DIR, DEPLOY_SCRIPTS_DIR):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from mk_advanced_scenarios import build_advanced_15_scenarios  # noqa: E402
from mk_helpers import (  # noqa: E402
    DEFAULT_NS,
    FAIR_SHARING_STRATEGIES,
    INFINITE_DURATION_SEC,
    MANAGEMENT,
    RACK_LEVEL,
    ZERO_QUOTA,
    ClusterEvents,
    JsonObj,
    MultiKueueScenarioSpec,
    add_scheduled_workflow,
    add_standard_manager_infra,
    add_standard_worker_infra,
    add_t0_multikueue_workload,
    add_worker_base_infra,
    add_worker_infra_pod,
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
    new_clusters,
    node_quota,
)

EXPECTED_SCENARIO_IDS = [f"mk{i:02d}" for i in range(1, 31)]
SLUG_RE = re.compile(r"[a-z0-9]+(-[a-z0-9]+)*")
DURATION_RE = re.compile(r"^\d+(?:\.\d+)?(ns|us|µs|ms|s|m|h)$")
VALID_FS_STRATEGY_SETS = {
    ("LessThanOrEqualToFinalShare",),
    ("LessThanInitialShare",),
    ("LessThanOrEqualToFinalShare", "LessThanInitialShare"),
}
MAX_REPORTED_ERRORS = 25

# =============================================================================
# CATEGORY 1 (mk01 - mk05): Greenfield MultiKueue Dispatch & Queueing
# =============================================================================


def _mk01() -> MultiKueueScenarioSpec:
    """mk01: Symmetric 2-Worker Greenfield Saturation & Load Balance."""
    m, wk = new_clusters(2)
    add_standard_manager_infra(m, wk, tpu_quota=32)
    for w in wk.values():
        add_standard_worker_infra(w, num_nodes=4)
    for i in range(12):
        add_scheduled_workflow(m, name=f"gf-sym-{i:02d}", arrival_sec=0.0, duration_sec=8.0, prio="p-standard")
    return MultiKueueScenarioSpec(
        scenario_id="mk01",
        slug="greenfield-2w-symmetric-baseline",
        category="1. Greenfield MultiKueue Dispatch & Queueing",
        title="Greenfield Symmetric 2-Worker MultiKueue Saturation Baseline",
        feature_focus="End-to-end 1+2 chamber federation, secret wiring, balanced `JobSet` dispatch across `2` symmetric workers (`8` in Wave 1 + `4` in Wave 2), `0` evictions, and fleet metrics aggregation",
        setup_summary="2 symmetric workers (`4n × 4 TPU` each = `32 TPUs` total). At `t=0s`, `12` single-pod (`4-TPU`, `8s`) `JobSet`s arrive on Management.",
        expected_behavior="`8` `JobSet`s admit immediately (`4` on `worker-01`, `4` on `worker-02` = `32/32` TPUs) in Wave 1 (`t=0s–8s`), and the remaining `4` run in Wave 2 (`t=8s–16s`); `12/12` complete.",
        expected_metrics=[
            "`Dispatch Table (Section 1)`: `FLEET TOTAL = 12`, both workers actively receive admissions.",
            "`Manager & Worker Wait (Section 3)`: Wave 1 `< 2s`, Wave 2 `~8s`.",
            "`Evictions (Section 4 & 4b)`: `0` across management and workers.",
        ],
        must_not_happen=["All `12` workloads funneling exclusively to 1 worker when both are idle, or any stuck workload."],
        management=m,
        workers=wk,
    )


def _mk02() -> MultiKueueScenarioSpec:
    """mk02: Heterogeneous 3-Worker Fitness Routing (2n / 4n / 6n)."""
    m, wk = new_clusters(3)
    add_standard_manager_infra(m, wk, tpu_quota=48)
    for wn, n_cnt in [("worker-01", 2), ("worker-02", 4), ("worker-03", 6)]:
        add_standard_worker_infra(wk[wn], num_nodes=n_cnt)
    for i in range(4):
        add_scheduled_workflow(
            m, name=f"gf-big16-{i:02d}", arrival_sec=0.0, duration_sec=8.0, num_pods=4, prio="p-standard"
        )
    for i in range(4):
        add_scheduled_workflow(
            m, name=f"gf-sml4-{i:02d}", arrival_sec=0.0, duration_sec=8.0, num_pods=1, prio="p-standard"
        )
    return MultiKueueScenarioSpec(
        scenario_id="mk02",
        slug="greenfield-3w-heterogeneous-capacity",
        category="1. Greenfield MultiKueue Dispatch & Queueing",
        title="Heterogeneous 3-Worker Fitness Routing (`2n / 4n / 6n` Workers)",
        feature_focus="MultiKueue worker-side admissibility filtering ensures `16-TPU` (`4`-pod) `JobSet`s only admit on `worker-02` (`16`) and `worker-03` (`24`), never stalling on `2`-node `worker-01` (`8 TPUs`), while small `4-TPU` jobs utilize `worker-01`",
        setup_summary="3 heterogeneous workers: `worker-01` (`2n = 8 TPUs`), `worker-02` (`4n = 16 TPUs`), `worker-03` (`6n = 24 TPUs`, total `48 TPUs`). `4` large `16-TPU` + `4` small `4-TPU` `JobSet`s (`8s`) arrive at `t=0s`.",
        expected_behavior="`gf-big16-*` exclusively admit onto `worker-02`/`worker-03`, while `worker-01` runs `gf-sml4-*`; all `8/8` complete with `0` evictions.",
        expected_metrics=[
            "`Dispatch Table`: `worker-01` admits only `4-TPU` small jobs; all `16-TPU` jobs finish cleanly via `worker-02`/`03`.",
            "`Completions`: `8/8` complete.",
        ],
        must_not_happen=["`gf-big16-*` admitted onto `2`-node `worker-01` and deadlocking in `Pending` pods."],
        management=m,
        workers=wk,
    )


def _mk03() -> MultiKueueScenarioSpec:
    """mk03: 4-Worker Dual-Pool Isolation (pool-a -> [worker-01,02], pool-b -> [worker-03,04])."""
    m, wk = new_clusters(4)
    m.add_infra(
        make_namespace(),
        make_flavor(),
        make_priority_class("p-standard", 100),
        *[make_multikueue_cluster(wn) for wn in wk],
        make_multikueue_config("mkcfg-a", ["worker-01", "worker-02"]),
        make_multikueue_config("mkcfg-b", ["worker-03", "worker-04"]),
        make_admission_check("ac-a", "mkcfg-a"),
        make_admission_check("ac-b", "mkcfg-b"),
        make_cluster_queue("cq-pool-a", tpu_quota=32, admission_checks=["ac-a"]),
        make_cluster_queue("cq-pool-b", tpu_quota=32, admission_checks=["ac-b"]),
        make_local_queue("lq-pool-a", "cq-pool-a"),
        make_local_queue("lq-pool-b", "cq-pool-b"),
    )
    for wn in ["worker-01", "worker-02"]:
        add_standard_worker_infra(wk[wn], num_nodes=4, cq_name="cq-pool-a", lq_name="lq-pool-a")
    for wn in ["worker-03", "worker-04"]:
        add_standard_worker_infra(wk[wn], num_nodes=4, cq_name="cq-pool-b", lq_name="lq-pool-b")
    for i in range(6):
        add_scheduled_workflow(
            m, name=f"pool-a-js-{i:02d}", arrival_sec=0.0, duration_sec=8.0,
            lq="lq-pool-a", cq="cq-pool-a", prio="p-standard",
        )
    for i in range(4):
        add_scheduled_workflow(
            m, name=f"pool-b-js-{i:02d}", arrival_sec=0.0, duration_sec=8.0,
            lq="lq-pool-b", cq="cq-pool-b", prio="p-standard",
        )
    return MultiKueueScenarioSpec(
        scenario_id="mk03",
        slug="greenfield-4w-dual-pool-isolation",
        category="1. Greenfield MultiKueue Dispatch & Queueing",
        title="4-Worker Dual-Pool Isolation via Distinct `MultiKueueConfig`s & `AdmissionCheck`s",
        feature_focus="Multiple `AdmissionCheck` / `MultiKueueConfig` pairs strictly isolate `cq-pool-a -> [worker-01, worker-02]` (`6` jobs) and `cq-pool-b -> [worker-03, worker-04]` (`4` jobs) in a single management federation",
        setup_summary="4 workers (`4n × 4 TPU` each = `64 TPUs`). `cq-pool-a` binds `ac-a -> [worker-01, worker-02]`; `cq-pool-b` binds `ac-b -> [worker-03, worker-04]`. `6` jobs target `lq-pool-a` and `4` jobs target `lq-pool-b`.",
        expected_behavior="`pool-a-js-*` run only on `worker-01/02` (`sum=6`) and `pool-b-js-*` run only on `worker-03/04` (`sum=4`); `10/10` complete with `0` cross-pool leakage.",
        expected_metrics=[
            "`Dispatch Table`: `worker-01 + worker-02 == 6` and `worker-03 + worker-04 == 4`.",
            "`Completions`: `10/10` finish.",
        ],
        must_not_happen=["Any `pool-a` workload dispatched to `worker-03/04` or vice versa."],
        management=m,
        workers=wk,
    )


def _build_queueing_twin(strategy: str, *, backfill_kind: str) -> tuple[ClusterEvents, dict[str, ClusterEvents]]:
    """Shared mk04/mk05 traffic; the twins differ only in `queueingStrategy` and the backfill jobs' API kind."""
    m, wk = new_clusters(2)
    add_standard_manager_infra(m, wk, tpu_quota=32, queueing_strategy=strategy)
    for w in wk.values():
        add_standard_worker_infra(w, num_nodes=4, queueing_strategy=strategy)
    # t=0s: 6 x 4-TPU (12s) => 24/32 TPUs used (4 TPUs free per worker, 8 free total in cq-mk).
    for i in range(6):
        add_scheduled_workflow(m, name=f"q-head-{i:02d}", arrival_sec=0.0, duration_sec=12.0, prio="p-standard")
    # t=1s: 12-TPU (3-pod) blocker cannot fit in 8 free TPUs -> blocks StrictFIFO, allows BestEffortFIFO backfill!
    add_scheduled_workflow(m, name="q-big-blocker", arrival_sec=1.0, duration_sec=8.0, num_pods=3, prio="p-standard")
    # t=2s: 2 small 4-TPU jobs (8 TPUs total -> fit cleanly alongside 24/32 TPUs!).
    for i in range(2):
        add_scheduled_workflow(
            m, name=f"q-small-bf-{i:02d}", arrival_sec=2.0, duration_sec=8.0, num_pods=1, prio="p-standard",
            object_kind=backfill_kind,
        )
    return m, wk


def _mk04() -> MultiKueueScenarioSpec:
    """mk04: StrictFIFO HOL Blocking Control."""
    m, wk = _build_queueing_twin("StrictFIFO", backfill_kind="JobSet")
    return MultiKueueScenarioSpec(
        scenario_id="mk04",
        slug="greenfield-2w-strict-fifo-hol",
        category="1. Greenfield MultiKueue Dispatch & Queueing",
        title="Management `StrictFIFO` Head-of-Line Blocking Control (Twin of mk05)",
        feature_focus="Baseline control verifying `StrictFIFO` holds small `t=2s` `4-TPU` MultiKueue jobs behind unschedulable `t=1s` `q-big-blocker` (`12 TPUs`) until `q-head-*` finish at `t=12s`",
        setup_summary="2 workers (`32 TPUs`), `StrictFIFO` on management + workers. `t=0s`: `6` × `4-TPU` (`12s`) occupy `24/32` TPUs. `t=1s`: `q-big-blocker` (`12 TPUs`, `8s`) queues. `t=2s`: `2` `q-small-bf-*` (`4 TPU` each, `8s`) arrive.",
        expected_behavior="Under `StrictFIFO`, `q-big-blocker` blocks `q-small-bf-*` from backfilling into the `8` free TPUs (`q-small-bf-*` wait `~10s–12s` alongside `q-big-blocker`); all `9/9` complete.",
        expected_metrics=[
            "`Manager Wait Time (3d)`: Tail (`P90`/`P99`) exceeds `10s` because `q-small-bf-*` wait behind `q-big-blocker`.",
            "`Completions`: `9/9` complete.",
        ],
        must_not_happen=["`q-small-bf-*` admitting at `t=2s` under `StrictFIFO`."],
        paired_with="mk05",
        management=m,
        workers=wk,
    )


def _mk05() -> MultiKueueScenarioSpec:
    """mk05: BestEffortFIFO Backfill + Mixed JobSet & batch/v1 Job."""
    m, wk = _build_queueing_twin("BestEffortFIFO", backfill_kind="Job")
    return MultiKueueScenarioSpec(
        scenario_id="mk05",
        slug="greenfield-2w-best-effort-fifo-mixed-apis",
        category="1. Greenfield MultiKueue Dispatch & Queueing",
        title="Management `BestEffortFIFO` Backfill With Mixed `JobSet` + `batch/v1 Job` APIs (Twin of mk04)",
        feature_focus="Same traffic and timing geometry as `mk04`, switching `queueingStrategy` to `BestEffortFIFO` and submitting `q-small-bf-*` as `batch/v1 Job`s (verifying both `BestEffortFIFO` backfill and mixed `JobSet` + `Job` MultiKueue adapters in one run; note the `JobSet` -> `Job` kind change alongside `StrictFIFO` -> `BestEffortFIFO`)",
        setup_summary="Same capacity & timings as `mk04`, switching `queueingStrategy: BestEffortFIFO` and submitting `q-small-bf-*` (`t=2s`) as `batch/v1 Job`s (`managedBy: kueue.x-k8s.io/multikueue`). Note: two properties change relative to `mk04` (`queueingStrategy` and backfill API kind), so compare aggregate wait-time relief against `mk04` while also verifying `batch/v1 Job` adapter parity.",
        expected_behavior="`q-small-bf-*` (`Job`) backfill immediately (`wait < 3s`) into the `8` free TPUs across `worker-01/02` while `q-big-blocker` (`JobSet`) waits for Wave 1; `9/9` complete with lower average wait than `mk04`.",
        expected_metrics=[
            "`Manager Wait Time`: Only `q-big-blocker` waits (`~11s`); all other `8` jobs (`6` `JobSet` + `2` `Job`) admit `< 3s` (`AVG` strictly lower than `mk04`).",
            "`Completions`: `9/9` finish (`7` `JobSet` + `2` `batch/v1 Job`).",
        ],
        must_not_happen=["`batch/v1 Job` rejected or stuck in MultiKueue federation."],
        paired_with="mk04",
        management=m,
        workers=wk,
    )


# =============================================================================
# CATEGORY 2 (mk06 - mk10): Consistent t0 State Across Management & Workers
# =============================================================================


def _mk06() -> MultiKueueScenarioSpec:
    """mk06: t0 Saturates worker-01, New Arrivals Spill Cleanly onto worker-02."""
    m, wk = new_clusters(2)
    add_standard_manager_infra(m, wk, tpu_quota=32)
    for w in wk.values():
        add_standard_worker_infra(w, num_nodes=4)
    for i in range(4):
        add_t0_multikueue_workload(
            m, wk["worker-01"], name=f"init-w1-{i:02d}", remaining_sec=16.0, nodes=[i],
            prio="p-standard", prio_val=100,
        )
    for i in range(4):
        add_scheduled_workflow(m, name=f"arr-spill-{i:02d}", arrival_sec=2.0, duration_sec=8.0, prio="p-standard")
    return MultiKueueScenarioSpec(
        scenario_id="mk06",
        slug="t0-2w-saturated-worker1-overflow-worker2",
        category="2. Consistent t0 State Across Management & Workers",
        title="Saturated `t0` `worker-01` (`16/16`) Forcing Immediate Overflow to Idle `worker-02`",
        feature_focus="Consistent `t0` MultiKueue bootstrap on `management` + `worker-01` holds `worker-01` at `16/16` TPUs so `t=2s` arrivals dispatch strictly onto idle `worker-02` with `< 3s` wait and `0` collisions",
        setup_summary="2 workers (`32 TPUs`). `4` `t0` MultiKueue `JobSet`s (`remaining=16s`) fill `worker-01` (`16/16`); `worker-02` starts idle. At `t=2s`, `4` new `4-TPU` `JobSet`s (`8s`) arrive.",
        expected_behavior="`t=2s` offset shifts remaining runtime to `14s`; `4` `arr-spill-*` admit immediately onto `worker-02` (`< 3s` wait) while `init-w1-*` finish undisturbed on `worker-01` (`8/8` finish).",
        expected_metrics=[
            "`Dispatch Table`: All `4` post-`t0` arrivals run on `worker-02` while `init-w1-*` run on `worker-01` (`4` each).",
            "`Manager Wait Time`: `arr-spill-*` `< 3.0s`.",
        ],
        must_not_happen=["`arr-spill-*` sent to saturated `worker-01` or `t0` workloads double-counted."],
        management=m,
        workers=wk,
    )


def _mk07() -> MultiKueueScenarioSpec:
    """mk07: t0 Saturates All 3 Workers -> New Arrivals Held Until Quota Release."""
    m, wk = new_clusters(3)
    add_standard_manager_infra(m, wk, tpu_quota=48)
    for w in wk.values():
        add_standard_worker_infra(w, num_nodes=4)
    workers = list(wk.values())
    for idx in range(12):
        w_idx, n_idx = divmod(idx, 4)
        add_t0_multikueue_workload(
            m, workers[w_idx], name=f"init-full-{idx:02d}", remaining_sec=16.0, nodes=[n_idx],
            prio="p-standard", prio_val=100,
        )
    for j in range(6):
        add_scheduled_workflow(m, name=f"arr-wait-{j:02d}", arrival_sec=2.0, duration_sec=8.0, prio="p-standard")
    return MultiKueueScenarioSpec(
        scenario_id="mk07",
        slug="t0-3w-all-workers-busy-quota-release",
        category="2. Consistent t0 State Across Management & Workers",
        title="Full 3-Worker `t0` Saturation Blocking Arrivals Until `t0` Quota Releases",
        feature_focus="Verifies Management & all `3` worker chambers enforce `48/48` `t0` quota occupancy (`12` paired `t0` workloads) and hold `6` `t=2s` arrivals `Pending` for `~14s` until `t0` finishes cleanly",
        setup_summary="3 workers (`48 TPUs`). `t0`: `12` MultiKueue `JobSet`s (`remaining=16s`, `4` per worker) fill `48/48` TPUs. `t=2s` (jumps `+2s` -> remaining `14s`): `6` new `4-TPU` `JobSet`s (`8s`) arrive.",
        expected_behavior="`arr-wait-*` stay `Pending` on Management for `~13s–15s` until `init-full-*` finish cleanly, then admit across all `3` workers (`18/18` finish, `0` evictions).",
        expected_metrics=[
            "`Manager Wait Time`: `arr-wait-*` `AVG ≈ 13s–16s` (proving `t0` quota genuinely held all `48` TPUs).",
            "`Completions`: `18/18` complete with `0` evictions.",
        ],
        must_not_happen=["`arr-wait-*` admitting at `wall ≈ 0s` (`wait < 3s`), which would mean Management `t0` quota wasn't held."],
        management=m,
        workers=wk,
    )


def _mk08() -> MultiKueueScenarioSpec:
    """mk08: Hybrid Worker infra-pods + MultiKueue t0 Workloads."""
    m, wk = new_clusters(2)
    add_standard_manager_infra(m, wk, tpu_quota=24)
    # worker-01's ClusterQueue only covers the 2 nodes left over by its non-Kueue infra-pods.
    add_standard_worker_infra(wk["worker-01"], num_nodes=4, cq_quota_nodes=2)
    add_standard_worker_infra(wk["worker-02"], num_nodes=4)
    for i in range(2):
        add_worker_infra_pod(wk["worker-01"], pod_name=f"w1-sys-{i}", node=i, remaining_sec=16.0)
        add_t0_multikueue_workload(
            m, wk["worker-01"], name=f"init-hyb-w1-{i}", remaining_sec=16.0, nodes=[i + 2],
            prio="p-standard", prio_val=100,
        )
        add_t0_multikueue_workload(
            m, wk["worker-02"], name=f"init-hyb-w2-{i}", remaining_sec=16.0, nodes=[i],
            prio="p-standard", prio_val=100,
        )
    for i in range(2):
        add_scheduled_workflow(m, name=f"arr-hyb-{i}", arrival_sec=0.0, duration_sec=8.0, prio="p-standard")
    return MultiKueueScenarioSpec(
        scenario_id="mk08",
        slug="t0-2w-hybrid-infra-pods-and-kueue",
        category="2. Consistent t0 State Across Management & Workers",
        title="Hybrid `t0` Worker Partitioning: Non-Kueue `infra-pods` + MultiKueue `t0` Workloads + Arrivals",
        feature_focus="Separates non-Kueue `infra-pods` (`8 TPUs` on `worker-01`) from `t0` MultiKueue workloads (`8` on `worker-01`, `8` on `worker-02`), routing `2` new arrivals onto free `worker-02` nodes with zero node collisions",
        setup_summary="2 workers (`32 TPUs`). `worker-01` holds `2` non-Kueue `infra-pods` (`8 TPUs`) + `2` `t0` MultiKueue jobs (`8 TPUs`, CQ quota `8`). `worker-02` holds `2` `t0` MultiKueue jobs (`8 TPUs`) + `8` free TPUs. `2` `4-TPU` arrivals (`8s`) arrive at `t=0s`.",
        expected_behavior="`infra-pods` consume `0` Kueue quota while physically pinning `w01-node-00..01`; `arr-hyb-*` land on `worker-02`'s free `w02-node-02..03` (`6/6` Kueue jobs complete, `0` evictions).",
        expected_metrics=[
            "`Completions`: All `6/6` MultiKueue workloads finish cleanly without Pod scheduling errors on `worker-01`.",
        ],
        must_not_happen=["`worker-01` `infra-pods` treated as MultiKueue workloads or leaking onto Management."],
        management=m,
        workers=wk,
    )


def _mk09() -> MultiKueueScenarioSpec:
    """mk09: Infinite t0 MultiKueue Workloads + Bounded --duration Cutoff."""
    m, wk = new_clusters(3)
    add_standard_manager_infra(m, wk, tpu_quota=48)
    for w in wk.values():
        add_standard_worker_infra(w, num_nodes=4)
    for w in wk.values():
        for n_idx in range(2):
            add_t0_multikueue_workload(
                m, w, name=f"init-inf-{w.short_name}-{n_idx}", remaining_sec=INFINITE_DURATION_SEC, nodes=[n_idx],
                prio="p-standard", prio_val=100, is_infinite=True,
            )
    for j in range(6):
        add_scheduled_workflow(m, name=f"arr-fin-{j:02d}", arrival_sec=0.0, duration_sec=8.0, prio="p-standard")
    return MultiKueueScenarioSpec(
        scenario_id="mk09",
        slug="t0-3w-infinite-t0-duration-cutoff",
        category="2. Consistent t0 State Across Management & Workers",
        title="Infinite `t0` MultiKueue Incumbents (`24/48` TPUs) With `--duration 20s` Cutoff",
        feature_focus="Infinite (`864000s` placeholder with `infinite-duration: \"true\"`) `t0` MultiKueue `JobSet`s stay running across the `20s` eval window (`ACTIVE AT END ≈ 50%`) while `6` finite `8s` arrivals share the remaining `24` TPUs (`COMPLETED ONLY > 0%`)",
        cmd_flags="--duration 20s",
        setup_summary="3 workers (`48 TPUs`). `6` infinite `t0` MultiKueue workloads hold `2` nodes per worker (`24/48` TPUs). `6` finite `4-TPU` (`8s`) arrivals run in the free `24` TPUs under `--duration 20s`.",
        expected_behavior="All `6` finite arrivals complete in `< 12s`; the `6` infinite `t0` workloads remain active until `--duration 20s` cutoff, where `Section 5` reports `~50%` `ACTIVE AT END` plus completed arrivals.",
        expected_metrics=[
            "`Fleet Saturation (Section 5a)`: `ACTIVE AT END ≈ 45%–55%`, `COMPLETED ONLY ≈ 18%–25%`, `EFFECTIVE SAT ≈ 65%–78%`.",
            "`Manager Status`: `6` finished + `6` admitted active at cutoff.",
        ],
        must_not_happen=["Infinite `t0` workloads terminating early before `--duration 20s` cutoff."],
        management=m,
        workers=wk,
    )


def _mk10() -> MultiKueueScenarioSpec:
    """mk10: 4 TAS Workers with t0 Occupied Racks + Post-t0 Arrivals Landing on Free Racks."""
    m, wk = new_clusters(4)
    add_standard_manager_infra(m, wk, tpu_quota=128, with_topology=True)
    for w in wk.values():
        add_standard_worker_infra(w, num_nodes=8, with_topology=True)
        add_t0_multikueue_workload(
            m, w, name=f"t0-tas-{w.short_name}-r0", remaining_sec=16.0, nodes=range(4),
            prio="p-standard", prio_val=100, tas_required_level=RACK_LEVEL,
        )
    for idx in range(4):
        add_scheduled_workflow(
            m, name=f"arr-tas-r1-{idx}", arrival_sec=1.0, duration_sec=8.0, num_pods=4, prio="p-standard",
            tas_required_level=RACK_LEVEL,
        )
    return MultiKueueScenarioSpec(
        scenario_id="mk10",
        slug="t0-4w-tas-occupied-racks-and-arrivals",
        category="2. Consistent t0 State Across Management & Workers",
        title="Consistent 4-Worker TAS `t0` Rack Occupancy (`DelayedTopologyRequest`) & Rack-1 Arrivals",
        feature_focus="Synchronizes `topologyAssignment` and `delayedTopologyRequest: Ready` for `4` full-rack `t0` TAS workloads across `4` workers while `4` new full-rack TAS arrivals immediately pack onto free Rack 1",
        setup_summary="4 TAS workers (`8n × 4 TPU` each = `2` racks/worker, `128 TPUs`). `t0`: `4` `4`-pod TAS workloads (`remaining=16s`) occupy Rack 0 (`node-00..03`) on each worker. `t=1s`: `4` new `4`-pod TAS `JobSet`s (`8s`) arrive.",
        expected_behavior="`arr-tas-r1-*` immediately place onto intact Rack 1 (`node-04..07`) of all `4` workers (`< 3s` wait, `0` evictions, `8/8` TAS completions).",
        expected_metrics=[
            "`Dispatch Table`: `worker-01..04` each run `1` `t0` workload (Rack 0) + `1` arriving workload (Rack 1).",
            "`Manager Wait Time`: `arr-tas-r1-*` `AVG < 3.0s`.",
        ],
        must_not_happen=["`OutOfSync` deletes on Management for `t0` TAS workloads missing `DelayedTopologyRequest` sync."],
        management=m,
        workers=wk,
    )


# =============================================================================
# CATEGORY 3 (mk11 - mk15): Worker-Level Preemption
# =============================================================================


def _build_worker_preempt_twin(w1_within_cq: str) -> tuple[ClusterEvents, dict[str, ClusterEvents]]:
    """Shared mk11/mk12 traffic; the twins differ only in `worker-01`'s `withinClusterQueue` policy."""
    m, wk = new_clusters(2)
    pcs = [("p-low", 100), ("p-high", 300)]
    add_standard_manager_infra(m, wk, tpu_quota=32, within_cq="Never", priority_classes=pcs)
    add_standard_worker_infra(wk["worker-01"], num_nodes=4, within_cq=w1_within_cq, priority_classes=pcs)
    add_standard_worker_infra(wk["worker-02"], num_nodes=4, within_cq="Never", priority_classes=pcs)
    # t=0s: 8 x 4-TPU p-low MultiKueue jobs (16s) fill BOTH worker-01 & worker-02 (4+4 = 32/32 TPUs).
    for i in range(8):
        add_scheduled_workflow(m, name=f"mk-low-{i:02d}", arrival_sec=0.0, duration_sec=16.0, prio="p-low")
    # t=4s: 2 worker-local p-high jobs arrive directly on worker-01 (managedBy omitted)!
    for j in range(2):
        add_scheduled_workflow(
            wk["worker-01"], name=f"w1-local-high-{j:02d}", arrival_sec=4.0, duration_sec=8.0, prio="p-high"
        )
    return m, wk


def _mk11() -> MultiKueueScenarioSpec:
    """mk11: Worker Preemption Disabled Control."""
    m, wk = _build_worker_preempt_twin("Never")
    return MultiKueueScenarioSpec(
        scenario_id="mk11",
        slug="worker-preempt-2w-disabled-control",
        category="3. Worker-Level Preemption",
        title="Worker Preemption Disabled Control (`worker-01` `withinClusterQueue: Never` — Twin of mk12)",
        feature_focus="Baseline control: `worker-01` keeps `withinClusterQueue: Never`, so `w1-local-high-*` (`t=4s`) wait `~12s` behind saturated MultiKueue `p-low` jobs (`0` evictions)",
        setup_summary="2 workers (`32 TPUs`). `t=0s`: `8` `p-low (100)` MultiKueue `JobSet`s (`16s`) saturate both workers. `t=4s`: `worker-01` receives `2` local `p-high (300)` `JobSet`s (`8s`) while `worker-01` has `withinClusterQueue: Never`.",
        expected_behavior="Zero evictions occur; `w1-local-high-*` wait `~12s` until `mk-low-*` complete (`10/10` total finish).",
        expected_metrics=[
            "`Worker Evictions (Section 4)`: `worker-01 = 0`.",
            "`Per-Worker Wait (Section 3c)`: `worker-01` `p-high` waits `~11s–14s`.",
        ],
        must_not_happen=["Any worker eviction on `worker-01` when `withinClusterQueue: Never`."],
        paired_with="mk12",
        management=m,
        workers=wk,
    )


def _mk12() -> MultiKueueScenarioSpec:
    """mk12: Worker Local High-Priority Evicts MultiKueue + Management Re-Dispatches."""
    m, wk = _build_worker_preempt_twin("LowerPriority")
    return MultiKueueScenarioSpec(
        scenario_id="mk12",
        slug="worker-preempt-2w-local-evicts-multikueue",
        category="3. Worker-Level Preemption",
        title="Worker `LowerPriority` Preempts MultiKueue Workloads & Management Re-Dispatches (Twin of mk11)",
        feature_focus="Worker `withinClusterQueue: LowerPriority` evicts `2` running MultiKueue workloads for local `p-high` (`worker-01`), propagates remote eviction to Management (`AdmissionCheck=Retry`), and Management re-admits victims afterward",
        setup_summary="Identical to `mk11` except `worker-01` `cq-mk` sets `withinClusterQueue: LowerPriority`.",
        expected_behavior="At `t=4s`, `worker-01` preempts `2` MultiKueue `p-low` workloads (`InClusterQueue = 2`), admits `w1-local-high-*` immediately (`< 3s` wait), Management detects remote `Evicted=True`, resets `AdmissionCheck=Retry`, and re-admits both victims cleanly (`10/10` complete).",
        expected_metrics=[
            "`Worker Evictions (Section 4)`: **`worker-01` `InClusterQueue = 2`** (vs. `0` in `mk11`).",
            "`Per-Worker Wait (Section 3c)`: `worker-01` `p-high` `< 3.0s` (vs. `~12s` in `mk11`).",
            "`Completions`: All `10/10` workloads (`8` MultiKueue + `2` worker-local) complete.",
        ],
        must_not_happen=["Preempted MultiKueue workloads remaining stuck instead of retrying on Management."],
        paired_with="mk11",
        management=m,
        workers=wk,
    )


def _mk13() -> MultiKueueScenarioSpec:
    """mk13: Worker Preempts t0 MultiKueue Workload -> Management Fails Over to Idle worker-02."""
    m, wk = new_clusters(2)
    pcs = [("p-low", 100), ("p-high", 300)]
    add_standard_manager_infra(m, wk, tpu_quota=32, within_cq="Never", priority_classes=pcs)
    add_standard_worker_infra(wk["worker-01"], num_nodes=4, within_cq="LowerPriority", priority_classes=pcs)
    add_standard_worker_infra(wk["worker-02"], num_nodes=4, within_cq="Never", priority_classes=pcs)
    for i in range(4):
        add_t0_multikueue_workload(
            m, wk["worker-01"], name=f"t0-w1-low-{i:02d}", remaining_sec=16.0, nodes=[i], prio="p-low", prio_val=100
        )
    for j in range(2):
        add_scheduled_workflow(
            wk["worker-01"], name=f"w1-local-high-{j:02d}", arrival_sec=3.0, duration_sec=10.0, prio="p-high"
        )
    return MultiKueueScenarioSpec(
        scenario_id="mk13",
        slug="worker-preempt-2w-evict-t0-and-failover",
        category="3. Worker-Level Preemption",
        title="Worker Preemption of `t0` MultiKueue Workloads With Cross-Worker Failover to `worker-02`",
        feature_focus="Local `p-high` job on `worker-01` preempts `2` pre-admitted `t0` MultiKueue workloads, triggering Management `AdmissionCheck=Retry` and immediate cross-worker failover onto idle `worker-02`",
        setup_summary="2 workers (`32 TPUs`). `t0`: `worker-01` holds `4` `t0` MultiKueue `p-low (100)` jobs (`remaining=16s`); `worker-02` is idle (`0/16` TPUs). `t=3s`: `worker-01` submits `2` local `p-high (300)` jobs (`10s`).",
        expected_behavior="`worker-01` preempts `2` `t0-w1-low-*` jobs (`InClusterQueue = 2` on `worker-01`); Management catches the remote eviction and fails both `t0-w1-low-*` jobs over to idle `worker-02`, finishing `6/6` cleanly.",
        expected_metrics=[
            "`Worker Evictions (Section 4)`: `worker-01` `InClusterQueue = 2`.",
            "`Dispatch Table`: `worker-02` receives the `2` failed-over `t0` workloads.",
            "`Completions`: All `6/6` complete.",
        ],
        must_not_happen=["Preempted `t0` workload unable to move to `worker-02` because of stale worker `nodeSelector` on Management."],
        management=m,
        workers=wk,
    )


def _mk14() -> MultiKueueScenarioSpec:
    """mk14: Worker Cohort Borrow + Reclaim Evicting MultiKueue onto Healthy Sibling Workers."""
    m, wk = new_clusters(3)
    pcs = [("p-borrow", 100), ("p-local", 150), ("p-keep", 200)]
    add_standard_manager_infra(m, wk, tpu_quota=48, priority_classes=pcs)
    # worker-01 explicitly disables Fair Sharing (Classical Cohort Reclamation) and splits 16 TPUs into
    # cq-mk (8 nominal, borrows 8) + cq-local (8 nominal, reclaimWithinCohort=Any).
    w1 = wk["worker-01"]
    add_worker_base_infra(
        w1, num_nodes=4, priority_classes=pcs,
        config_obj=make_configuration(fair_sharing_strategies=None),
    )
    w1.add_infra(
        make_cohort("w1-cohort"),
        *[
            make_cluster_queue(cq, **node_quota(2), cohort_name="w1-cohort", reclaim_within_cohort="Any")
            for cq in ("cq-mk", "cq-local")
        ],
        make_local_queue("lq-mk", "cq-mk"),
        make_local_queue("lq-local", "cq-local"),
    )
    for wn in ["worker-02", "worker-03"]:
        add_standard_worker_infra(wk[wn], num_nodes=4, priority_classes=pcs)
    # t0 on worker-01: 2 older higher-priority 4-TPU jobs (8 nominal, p-keep=200) + 1 newer lower-priority
    # 8-TPU job (8 borrowed, p-borrow=100) on cq-mk so t0-w1-mk-borrow-2n is deterministically the sole victim!
    for i in range(2):
        add_t0_multikueue_workload(
            m, w1, name=f"t0-w1-mk-small-{i}", remaining_sec=16.0, nodes=[i],
            prio="p-keep", prio_val=200, admitted_before_t0_sec=20.0 - i * 10.0,
        )
    add_t0_multikueue_workload(
        m, w1, name="t0-w1-mk-borrow-2n", remaining_sec=16.0, nodes=[2, 3],
        prio="p-borrow", prio_val=100, admitted_before_t0_sec=0.0,
    )
    for j in range(2):
        add_scheduled_workflow(
            w1, name=f"w1-reclaim-local-{j}", arrival_sec=3.0, duration_sec=8.0,
            lq="lq-local", cq="cq-local", prio="p-local",
        )
    return MultiKueueScenarioSpec(
        scenario_id="mk14",
        slug="worker-preempt-3w-cohort-reclaim-on-worker",
        category="3. Worker-Level Preemption",
        title="Worker-Level Cohort Borrow & Reclaim Preempting MultiKueue With Sibling Failover",
        feature_focus="On `worker-01` (`Configuration` omits `fairSharing` -> Classical Preemption), `cq-mk` (`8` nominal TPUs) borrows `8` nominal TPUs from `cq-local` at `t0`; `cq-local` arrivals deterministically trigger `InCohortReclamation = 1` (`t0-w1-mk-borrow-2n`, lowest priority & newest) and fail it over to `worker-02`/`03`",
        setup_summary="3 workers (`48 TPUs`). `worker-01` sets `Configuration` with `fairSharing` disabled and runs `w1-cohort` (`cq-mk` nominal `8`, `cq-local` nominal `8`, `reclaimWithinCohort: Any`); `t0` MultiKueue jobs fill `16/16` TPUs on `worker-01` (`2` older `p-keep=200` `4-TPU` jobs + `1` newer `p-borrow=100` `8-TPU` `t0-w1-mk-borrow-2n`). At `t=3s`, `2` `4-TPU` `lq-local` (`p-local=150`) jobs arrive on `worker-01`.",
        expected_behavior="`worker-01` deterministically reclaims `8` TPUs (`InCohortReclamation = 1`) by evicting lowest-priority newest `t0-w1-mk-borrow-2n` (preserving both `t0-w1-mk-small-*`), runs `w1-reclaim-local-*` immediately (`< 2s`), and Management re-dispatches `t0-w1-mk-borrow-2n` onto idle `worker-02`/`03` (`5/5` complete).",
        expected_metrics=[
            "`Worker Evictions (Section 4)`: `worker-01` `Total Reclaims = 1` (`InCohortReclamation = 1`).",
            "`Completions`: All `5/5` workloads finish cleanly.",
        ],
        must_not_happen=[
            "`cq-local` blocked on `worker-01` while `cq-mk` holds borrowed quota.",
            "`t0-w1-mk-small-*` (`p-keep=200`, older) evicted ahead of `t0-w1-mk-borrow-2n` (`p-borrow=100`, newer).",
        ],
        management=m,
        workers=wk,
    )


def _mk15() -> MultiKueueScenarioSpec:
    """mk15: Worker-Level Fair Sharing Evicts MultiKueue for Local Queue + Re-Dispatch."""
    m, wk = new_clusters(3)
    pcs = [("p-mk", 100), ("p-local", 200)]
    # Explicitly disable Fair Sharing on management, worker-02, and worker-03 while enabling it ONLY on worker-01
    # so per-chamber Configuration.fairSharing differentiation is genuinely tested (not relying on default fs=True).
    cfg_no_fs = make_configuration(fair_sharing_strategies=None)
    add_standard_manager_infra(m, wk, tpu_quota=48, priority_classes=pcs, config_obj=cfg_no_fs)
    w1 = wk["worker-01"]
    add_worker_base_infra(
        w1, num_nodes=4, priority_classes=pcs,
        config_obj=make_configuration(fair_sharing_strategies=FAIR_SHARING_STRATEGIES),
    )
    w1.add_infra(
        make_cohort("w1-fs-cohort", **node_quota(4)),
        *[
            make_cluster_queue(
                cq, **ZERO_QUOTA, cohort_name="w1-fs-cohort", reclaim_within_cohort="Any", fair_sharing_weight="1"
            )
            for cq in ("cq-mk", "cq-local")
        ],
        make_local_queue("lq-mk", "cq-mk"),
        make_local_queue("lq-local", "cq-local"),
    )
    for wn in ["worker-02", "worker-03"]:
        add_standard_worker_infra(wk[wn], num_nodes=4, priority_classes=pcs, config_obj=cfg_no_fs)
    for i in range(4):
        add_t0_multikueue_workload(
            m, w1, name=f"t0-w1-fs-mk-{i}", remaining_sec=18.0, nodes=[i], prio="p-mk", prio_val=100
        )
    for j in range(2):
        add_scheduled_workflow(
            w1, name=f"w1-fs-local-{j}", arrival_sec=3.0, duration_sec=8.0,
            lq="lq-local", cq="cq-local", prio="p-local",
        )
    return MultiKueueScenarioSpec(
        scenario_id="mk15",
        slug="worker-preempt-3w-worker-fair-sharing",
        category="3. Worker-Level Preemption",
        title="Worker-Level Preemption-Based Fair Sharing (`50/50`) Rebalancing MultiKueue vs. Local Queues",
        feature_focus="Per-chamber `Configuration.fairSharing` enabled specifically on `worker-01` (and explicitly disabled on `management`, `worker-02`, and `worker-03`) evicts `2` `t0` MultiKueue workloads for `2` local `cq-local` challengers (`FairSharing = 2` on `worker-01`), failing evicted jobs over to `worker-02`/`03`",
        setup_summary="3 workers (`48 TPUs`). `management`, `worker-02`, and `worker-03` explicitly disable `fairSharing` via `Configuration`; ONLY `worker-01` enables `fairSharing` across `w1-fs-cohort` (`cq-mk` weight `1`, `cq-local` weight `1`). `t0`: `4` MultiKueue workloads (`16/16` TPUs) occupy `worker-01`; `worker-02`/`03` are idle. `t=3s`: `2` `4-TPU` `lq-local` jobs arrive on `worker-01`.",
        expected_behavior="`worker-01` Fair Sharing evicts `2` MultiKueue `t0` workloads (`FairSharing = 2` on `worker-01`), admitting `w1-fs-local-*` `< 3s` while Management immediately fails those `2` jobs over to `worker-02`/`03` (`6/6` finish).",
        expected_metrics=[
            "`Worker Evictions (Section 4)`: `worker-01` `Total Evictions = 2` (`FairSharing = 2`).",
            "`Completions`: `6/6` finish (`2` local on `worker-01` + `2` `t0` stayed on `worker-01` + `2` failed over to `worker-02`/`03`).",
        ],
        must_not_happen=["Per-worker `Configuration.fairSharing` ignored by chamber deployer."],
        management=m,
        workers=wk,
    )


def build_core_15_scenarios() -> list[MultiKueueScenarioSpec]:
    """Build deterministic MultiKueue scenarios `mk01` through `mk15`."""
    return [
        _mk01(), _mk02(), _mk03(), _mk04(), _mk05(),
        _mk06(), _mk07(), _mk08(), _mk09(), _mk10(),
        _mk11(), _mk12(), _mk13(), _mk14(), _mk15(),
    ]


# =============================================================================
# Suite validation
# =============================================================================


def _infra_objects(cluster: ClusterEvents, kind: str) -> list[JsonObj]:
    """Payloads of every `infra.json` event of the given `kind` in a cluster (including post-t0 updates)."""
    return [ev["payload"] for ev in cluster.infra if ev["payload"].get("kind") == kind]


def _queue_and_priority_problems(cluster: ClusterEvents) -> list[str]:
    """Validate queues, flavors, topologies, cohorts, priorities, Configurations, and workflow<->exec-time parity."""
    problems: list[str] = []
    topologies = {t["metadata"]["name"] for t in _infra_objects(cluster, "Topology")}
    flavors = _infra_objects(cluster, "ResourceFlavor")
    flavor_names = {rf["metadata"]["name"] for rf in flavors}
    cohorts = _infra_objects(cluster, "Cohort")
    cohort_names = {co["metadata"]["name"] for co in cohorts}
    cqs = _infra_objects(cluster, "ClusterQueue")
    cq_names = {cq["metadata"]["name"] for cq in cqs}
    ac_names = {ac["metadata"]["name"] for ac in _infra_objects(cluster, "AdmissionCheck")}

    # Topology -> ResourceFlavor -> Cohort / ClusterQueue -> LocalQueue referential integrity.
    for rf in flavors:
        topo = (rf.get("spec") or {}).get("topologyName")
        if topo and topo not in topologies:
            problems.append(f"ResourceFlavor '{rf['metadata']['name']}' references undefined Topology '{topo}'")

    for co in cohorts:
        for rg in (co.get("spec") or {}).get("resourceGroups") or []:
            for fl in rg.get("flavors") or []:
                if fl.get("name") not in flavor_names:
                    problems.append(
                        f"Cohort '{co['metadata']['name']}' references undefined ResourceFlavor '{fl.get('name')}'"
                    )

    for cq in cqs:
        cq_name = cq["metadata"]["name"]
        cq_spec = cq.get("spec") or {}
        cohort_ref = cq_spec.get("cohortName")
        if cohort_ref and cohort_ref not in cohort_names:
            problems.append(f"ClusterQueue '{cq_name}' references undefined Cohort '{cohort_ref}'")
        for rg in cq_spec.get("resourceGroups") or []:
            for fl in rg.get("flavors") or []:
                if fl.get("name") not in flavor_names:
                    problems.append(
                        f"ClusterQueue '{cq_name}' references undefined ResourceFlavor '{fl.get('name')}'"
                    )
        ac_strat = cq_spec.get("admissionChecksStrategy") or {}
        for ac_entry in ac_strat.get("admissionChecks") or []:
            ac_name = ac_entry.get("name")
            if ac_name not in ac_names:
                problems.append(f"ClusterQueue '{cq_name}' references undefined AdmissionCheck '{ac_name}'")

    # Namespace-qualified LocalQueue -> ClusterQueue mapping.
    lq_to_cq: dict[tuple[str, str], str] = {}
    for lq in _infra_objects(cluster, "LocalQueue"):
        lq_meta = lq.get("metadata") or {}
        lq_ns = str(lq_meta.get("namespace") or DEFAULT_NS)
        lq_name = str(lq_meta.get("name") or "")
        cq_ref = str((lq.get("spec") or {}).get("clusterQueue") or "")
        lq_to_cq[(lq_ns, lq_name)] = cq_ref
        if cq_ref not in cq_names:
            problems.append(f"LocalQueue '{lq_ns}/{lq_name}' references undefined ClusterQueue '{cq_ref}'")

    priorities = {pc["metadata"]["name"]: pc["value"] for pc in _infra_objects(cluster, "WorkloadPriorityClass")}

    # Configuration payload validation.
    for cfg in _infra_objects(cluster, "Configuration"):
        api_ver = str(cfg.get("apiVersion") or "")
        if api_ver not in ("config.kueue.x-k8s.io/v1beta2", "config.kueue.x-k8s.io/v1beta1"):
            problems.append(f"Configuration has unsupported apiVersion '{api_ver}'")
        fs = cfg.get("fairSharing")
        if fs is not None:
            if not isinstance(fs, dict):
                problems.append("Configuration.fairSharing must be a mapping")
            elif fs.get("enable") is not False and "preemptionStrategies" in fs:
                strats = tuple(fs["preemptionStrategies"])
                if strats not in VALID_FS_STRATEGY_SETS:
                    problems.append(f"Configuration.fairSharing.preemptionStrategies invalid: {list(strats)!r}")
        afs = cfg.get("admissionFairSharing")
        if afs is not None:
            if not isinstance(afs, dict):
                problems.append("Configuration.admissionFairSharing must be a mapping")
            else:
                for dk in ("usageHalfLifeTime", "usageSamplingInterval"):
                    if dk in afs and not DURATION_RE.fullmatch(str(afs[dk])):
                        problems.append(f"Configuration.admissionFairSharing.{dk} invalid duration: {afs[dk]!r}")
                for rk, rv in (afs.get("resourceWeights") or {}).items():
                    if not isinstance(rv, (int, float)) or rv < 0:
                        problems.append(f"Configuration.admissionFairSharing.resourceWeights[{rk!r}] invalid: {rv!r}")
        wfpr = cfg.get("waitForPodsReady")
        if wfpr is not None:
            if not isinstance(wfpr, dict):
                problems.append("Configuration.waitForPodsReady must be a mapping")
            else:
                for dk in ("timeout", "recoveryTimeout"):
                    if dk in wfpr and not DURATION_RE.fullmatch(str(wfpr[dk])):
                        problems.append(f"Configuration.waitForPodsReady.{dk} invalid duration: {wfpr[dk]!r}")
        mk_cfg = cfg.get("multiKueue")
        if mk_cfg is not None:
            if not isinstance(mk_cfg, dict):
                problems.append("Configuration.multiKueue must be a mapping")
            else:
                for dk in ("workerLostTimeout", "gcInterval"):
                    if dk in mk_cfg and not DURATION_RE.fullmatch(str(mk_cfg[dk])):
                        problems.append(f"Configuration.multiKueue.{dk} invalid duration: {mk_cfg[dk]!r}")
        fgs = cfg.get("featureGates")
        if fgs is not None:
            if not isinstance(fgs, dict) or not all(isinstance(k, str) and isinstance(v, bool) for k, v in fgs.items()):
                problems.append("Configuration.featureGates must be a mapping of str -> bool")

    wf_keys: set[tuple[str, str, str]] = set()
    for ev in cluster.workflows:
        pl = ev["payload"]
        wf_ns = str(pl.get("namespace") or DEFAULT_NS)
        wf_kind = str(pl.get("objectKind") or "")
        wf_name = str(pl.get("name") or "")
        wf_lq = str(pl.get("localQueueName") or "")
        wf_keys.add((wf_ns, wf_kind, wf_name))
        labels = ((pl.get("object") or {}).get("metadata") or {}).get("labels") or {}
        prio = labels.get("kueue.x-k8s.io/priority-class")
        if (wf_ns, wf_lq) not in lq_to_cq:
            problems.append(f"workflow '{wf_ns}/{wf_name}' targets undefined LocalQueue '{wf_ns}/{wf_lq}'")
        if not prio:
            problems.append(f"workflow '{wf_ns}/{wf_name}' is missing label 'kueue.x-k8s.io/priority-class'")
        elif prio not in priorities:
            problems.append(f"workflow '{wf_ns}/{wf_name}' uses undefined WorkloadPriorityClass '{prio}'")

    exec_keys: set[tuple[str, str, str]] = set()
    for ev in cluster.exec_times:
        pl = ev["payload"]
        ex_ns = str(pl.get("namespace") or DEFAULT_NS)
        lq, cq, prio = str(pl["localQueueName"]), str(pl["clusterQueueName"]), str(pl["priorityClassName"])
        owner_kind = str(pl.get("ownerKind") or "")
        owner_name = str(pl.get("ownerName") or "")
        exec_keys.add((ex_ns, owner_kind, owner_name))
        if lq_to_cq.get((ex_ns, lq)) != cq:
            problems.append(
                f"execution record of '{ex_ns}/{owner_name}' pairs LocalQueue '{ex_ns}/{lq}' with ClusterQueue '{cq}'"
            )
        if prio not in priorities:
            problems.append(
                f"execution record of '{ex_ns}/{owner_name}' uses undefined WorkloadPriorityClass '{prio}'"
            )
        elif "priority" in pl and priorities.get(prio) != pl["priority"]:
            problems.append(
                f"execution record of '{ex_ns}/{owner_name}' has priority {pl['priority']}, "
                f"but WorkloadPriorityClass '{prio}' is {priorities.get(prio)}"
            )
        if (ex_ns, owner_kind, owner_name) not in wf_keys:
            problems.append(
                f"execution record references '{ex_ns}/{owner_kind}/{owner_name}' not found in workflows.json"
            )

    for missing_key in sorted(wf_keys - exec_keys):
        problems.append(
            f"workflow '{missing_key[0]}/{missing_key[1]}/{missing_key[2]}' has no record in execution-time.json"
        )
    return problems


def _pod_placement_problems(worker: ClusterEvents) -> list[str]:
    """t0 Pods pinned to nodes the worker does not have, or sharing a node (every pod requests a full node)."""
    node_names = {node["metadata"]["name"] for node in _infra_objects(worker, "Node")}
    occupant: dict[str, str] = {}
    problems: list[str] = []
    for ev in worker.infra:
        pl = ev["payload"]
        if pl.get("kind") != "Pod" or ev["eventType"] != "New":
            continue
        place = pl["placement"]
        if place not in node_names:
            problems.append(f"Pod '{pl['name']}' placement '{place}' not found in worker Nodes {sorted(node_names)}")
        elif place in occupant:
            problems.append(f"Pods '{occupant[place]}' and '{pl['name']}' are both pinned to node '{place}' at t0")
        else:
            occupant[place] = pl["name"]
    return problems


def _multikueue_cross_cluster_problems(spec: MultiKueueScenarioSpec) -> list[str]:
    """Validate MultiKueueConfig/AdmissionCheck wiring, Mgmt<->Worker LocalQueue parity, and t0 workload parity."""
    problems: list[str] = []
    mgmt = spec.management
    mkc_names = {mkc["metadata"]["name"] for mkc in _infra_objects(mgmt, "MultiKueueCluster")}
    mkcfg_clusters: dict[str, list[str]] = {}
    for cfg in _infra_objects(mgmt, "MultiKueueConfig"):
        cfg_name = cfg["metadata"]["name"]
        c_list = list((cfg.get("spec") or {}).get("clusters") or [])
        mkcfg_clusters[cfg_name] = c_list
        if not c_list:
            problems.append(f"management: MultiKueueConfig '{cfg_name}' has an empty clusters list")
        for c_name in c_list:
            if c_name not in mkc_names:
                problems.append(
                    f"management: MultiKueueConfig '{cfg_name}' references undefined MultiKueueCluster '{c_name}'"
                )

    ac_to_workers: dict[str, list[str]] = {}
    for ac in _infra_objects(mgmt, "AdmissionCheck"):
        ac_name = ac["metadata"]["name"]
        params = (ac.get("spec") or {}).get("parameters") or {}
        if params.get("kind") == "MultiKueueConfig":
            cfg_ref = str(params.get("name") or "")
            if cfg_ref not in mkcfg_clusters:
                problems.append(
                    f"management: AdmissionCheck '{ac_name}' references undefined MultiKueueConfig '{cfg_ref}'"
                )
            else:
                ac_to_workers[ac_name] = mkcfg_clusters[cfg_ref]

    # Mgmt <-> Worker LocalQueue parity: every LocalQueue feeding a MultiKueue-gated management CQ must exist
    # on every target worker cluster in that CQ's MultiKueueConfig(s).
    cq_to_workers: dict[str, set[str]] = {}
    for cq in _infra_objects(mgmt, "ClusterQueue"):
        cq_name = cq["metadata"]["name"]
        ac_strat = (cq.get("spec") or {}).get("admissionChecksStrategy") or {}
        w_set: set[str] = set()
        for ac_entry in ac_strat.get("admissionChecks") or []:
            w_set.update(ac_to_workers.get(str(ac_entry.get("name") or ""), []))
        if w_set:
            cq_to_workers[cq_name] = w_set

    worker_lqs: dict[str, set[tuple[str, str]]] = {
        wn: {
            (str((lq.get("metadata") or {}).get("namespace") or DEFAULT_NS), str((lq.get("metadata") or {}).get("name") or ""))
            for lq in _infra_objects(w, "LocalQueue")
        }
        for wn, w in spec.workers.items()
    }
    for lq in _infra_objects(mgmt, "LocalQueue"):
        lq_meta = lq.get("metadata") or {}
        lq_key = (str(lq_meta.get("namespace") or DEFAULT_NS), str(lq_meta.get("name") or ""))
        cq_ref = str((lq.get("spec") or {}).get("clusterQueue") or "")
        for wn in sorted(cq_to_workers.get(cq_ref, ())):
            if wn in worker_lqs and lq_key not in worker_lqs[wn]:
                problems.append(
                    f"{wn}: missing LocalQueue '{lq_key[0]}/{lq_key[1]}' required by management ClusterQueue '{cq_ref}'"
                )

    # t0 cross-cluster parity: every management Admitted t0 workflow must have an assignedClusterName and a matching
    # Admitted t0 workflow on that worker, and vice versa for multikueue-origin worker t0 workflows.
    mgmt_t0_assigned: dict[tuple[str, str, str], str] = {}
    for ev in mgmt.exec_times:
        if ev.get("eventType") != "Admitted":
            continue
        pl = ev["payload"]
        key = (str(pl.get("namespace") or DEFAULT_NS), str(pl.get("ownerKind") or ""), str(pl.get("ownerName") or ""))
        assigned = str(pl.get("assignedClusterName") or "")
        if assigned:
            mgmt_t0_assigned[key] = assigned

    mgmt_t0_wfs = {
        (str(ev["payload"].get("namespace") or DEFAULT_NS), str(ev["payload"].get("objectKind") or ""), str(ev["payload"].get("name") or ""))
        for ev in mgmt.workflows
        if ev.get("workloadState") == "Admitted"
    }
    worker_t0_mk_wfs: dict[str, set[tuple[str, str, str]]] = {}
    for wn, w in spec.workers.items():
        w_set_keys: set[tuple[str, str, str]] = set()
        for ev in w.workflows:
            if ev.get("workloadState") != "Admitted":
                continue
            pl = ev["payload"]
            labels = ((pl.get("object") or {}).get("metadata") or {}).get("labels") or {}
            if labels.get("kueue.x-k8s.io/multikueue-origin"):
                w_set_keys.add(
                    (str(pl.get("namespace") or DEFAULT_NS), str(pl.get("objectKind") or ""), str(pl.get("name") or ""))
                )
        worker_t0_mk_wfs[wn] = w_set_keys

    for key in sorted(mgmt_t0_wfs):
        target_w = mgmt_t0_assigned.get(key)
        if not target_w or target_w not in spec.workers:
            problems.append(f"management: t0 workload '{key[0]}/{key[1]}/{key[2]}' has invalid assignedClusterName '{target_w}'")
        elif key not in worker_t0_mk_wfs[target_w]:
            problems.append(
                f"{target_w}: missing t0 MultiKueue worker counterpart for management workload '{key[0]}/{key[1]}/{key[2]}'"
            )
    for wn, w_keys in worker_t0_mk_wfs.items():
        for key in sorted(w_keys):
            if key not in mgmt_t0_wfs or mgmt_t0_assigned.get(key) != wn:
                problems.append(
                    f"{wn}: t0 MultiKueue workload '{key[0]}/{key[1]}/{key[2]}' is not linked to management assignedClusterName='{wn}'"
                )
    return problems


def _scenario_problems(spec: MultiKueueScenarioSpec, by_id: dict[str, MultiKueueScenarioSpec]) -> list[str]:
    """Broken invariants of one scenario (empty when the scenario is consistent)."""
    problems: list[str] = []
    if not SLUG_RE.fullmatch(spec.slug):
        problems.append(f"slug '{spec.slug}' must be lowercase kebab-case")

    if spec.cmd_flags:
        try:
            shlex.split(spec.cmd_flags)
        except ValueError as exc:
            problems.append(f"invalid cmd_flags {spec.cmd_flags!r}: {exc}")

    worker_names = list(spec.workers)
    if not 2 <= len(worker_names) <= 4:
        problems.append(f"worker count must be 2-4, got {len(worker_names)}")
    if worker_names != [f"worker-{i:02d}" for i in range(1, len(worker_names) + 1)]:
        problems.append(f"workers must be named worker-01..worker-NN in order, got {worker_names}")
    if spec.management.name != MANAGEMENT:
        problems.append(f"management events are named '{spec.management.name}', expected '{MANAGEMENT}'")
    for key, worker in spec.workers.items():
        if worker.name != key:
            problems.append(f"workers['{key}'] holds events named '{worker.name}'")

    if spec.paired_with:
        twin = by_id.get(spec.paired_with)
        if twin is None or twin is spec:
            problems.append(f"paired_with '{spec.paired_with}' is not another scenario id")
        elif twin.paired_with != spec.scenario_id:
            problems.append(
                f"paired_with '{spec.paired_with}' is not reciprocal "
                f"({twin.scenario_id} is paired with '{twin.paired_with}')"
            )

    registered = sorted({mkc["metadata"]["name"] for mkc in _infra_objects(spec.management, "MultiKueueCluster")})
    if registered != sorted(worker_names):
        problems.append(f"management registers MultiKueueClusters {registered}, but workers are {sorted(worker_names)}")

    for cluster in spec.clusters:
        problems += [f"{cluster.name}: {p}" for p in _queue_and_priority_problems(cluster)]
    for worker in spec.workers.values():
        problems += [f"{worker.name}: {p}" for p in _pod_placement_problems(worker)]
    problems += _multikueue_cross_cluster_problems(spec)
    return problems


def validate_scenarios(specs: list[MultiKueueScenarioSpec]) -> None:
    """Raise `ValueError` listing every broken suite invariant instead of silently generating a broken scenario."""
    problems: list[str] = []
    ids = [s.scenario_id for s in specs]
    if ids != EXPECTED_SCENARIO_IDS:
        problems.append(f"scenario ids must be exactly mk01..mk30 with no gaps or duplicates, got {ids}")
    slugs = [s.slug for s in specs]
    duplicate_slugs = sorted({slug for slug in slugs if slugs.count(slug) > 1})
    if duplicate_slugs:
        problems.append(f"duplicate scenario slugs: {duplicate_slugs}")

    by_id = {s.scenario_id: s for s in specs}
    for spec in specs:
        problems += [f"{spec.scenario_id}: {p}" for p in _scenario_problems(spec, by_id)]
    if problems:
        raise ValueError("Invalid MultiKueue self-test suite:\n" + "\n".join(f"  - {p}" for p in problems))


def build_all_30_scenarios() -> list[MultiKueueScenarioSpec]:
    """Build and validate all 30 scenarios (`mk01`-`mk30`), sorted by scenario id."""
    all_specs = build_core_15_scenarios() + build_advanced_15_scenarios()
    all_specs.sort(key=lambda s: s.scenario_id)
    validate_scenarios(all_specs)
    return all_specs


# =============================================================================
# Rendering, writing & drift checking
# =============================================================================


def _recommended_base_port(spec: MultiKueueScenarioSpec) -> int:
    """Assign each scenario a deterministic, non-overlapping `--base-port` (stride 10 >= 1 + 4 workers)."""
    idx = int(spec.scenario_id[2:]) - 1
    return 16450 + idx * 10


def _render_scenario_agents_md(spec: MultiKueueScenarioSpec, twin: MultiKueueScenarioSpec | None) -> str:
    w_names = sorted(spec.workers)
    base_port = _recommended_base_port(spec)
    paired_block = (
        ["", f"- **Paired Cross-Examination Counterpart:** [`{twin.dir_name}`](../{twin.dir_name}/AGENTS.md)"]
        if twin
        else []
    )
    lines = [
        f"# Agent Execution & Verification Guide — `{spec.dir_name}`",
        "",
        f"> **{spec.title}**",
        "",
        "## Isolation & Run Instructions",
        "",
        f"- **Worker Count:** `{len(w_names)}` workers (`{', '.join(w_names)}`) + `1` management cluster (`{1 + len(w_names)}` isolated `kueue-optimizer` chambers total).",
        "- **Chamber Naming:** Always pass unique `--namespace-prefix` and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`) when running concurrently (up to `8` total active chambers fit safely on the 10-node cluster).",
        "- **Recommended Command:**",
        "  ```bash",
        f"  {spec.recommended_cmd} --namespace-prefix {spec.scenario_id} --base-port {base_port}",
        "  ```",
        *paired_block,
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
    return "\n".join(lines)


def _render_scenario_readme_md(spec: MultiKueueScenarioSpec) -> str:
    w_names = sorted(spec.workers)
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
        "make self-tests-multikueue",
        "make self-tests-multikueue-check",
        "```",
        "",
        "## Scenario Catalog (`30` MultiKueue Scenarios)",
        "",
        "| ID | Workers | Category | Focus | Directory |",
        "| :--- | :---: | :--- | :--- | :--- |",
    ]
    for s in scenarios:
        lines.append(
            f"| `{s.scenario_id}` | `{len(s.workers)}` | {s.category} | {s.title} "
            f"| [`{s.dir_name}`]({s.dir_name}/README.md) |"
        )
    lines.append("")
    return "\n".join(lines)


def _render_suite_agents_md(scenarios: list[MultiKueueScenarioSpec]) -> str:
    # Each pair is listed once, from its lower-numbered (control) scenario.
    pairs = [
        (s.scenario_id, s.paired_with, s.title)
        for s in scenarios
        if s.paired_with and s.scenario_id < s.paired_with
    ]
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
        "   make self-tests-multikue-check",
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


def _parse_event_ts(ev: JsonObj) -> datetime:
    return datetime.fromisoformat(str(ev["timestamp"]).replace("Z", "+00:00"))


def _to_jsonl(events: list[JsonObj]) -> str:
    ordered = sorted(events, key=_parse_event_ts)
    return "".join(json.dumps(ev, separators=(",", ":")) + "\n" for ev in ordered)


def render_suite_files(specs: list[MultiKueueScenarioSpec]) -> dict[str, str]:
    """Map every generated file (POSIX path relative to the suite directory) to its exact expected content."""
    by_id = {s.scenario_id: s for s in specs}
    files = {
        "README.md": _render_suite_readme_md(specs),
        "AGENTS.md": _render_suite_agents_md(specs),
    }
    for spec in specs:
        files[f"{spec.dir_name}/AGENTS.md"] = _render_scenario_agents_md(spec, by_id.get(spec.paired_with))
        files[f"{spec.dir_name}/README.md"] = _render_scenario_readme_md(spec)
        for cluster in spec.clusters:
            cluster_dir = f"{spec.dir_name}/{cluster.name}"
            files[f"{cluster_dir}/infra.json"] = _to_jsonl(cluster.infra)
            files[f"{cluster_dir}/workflows.json"] = _to_jsonl(cluster.workflows)
            files[f"{cluster_dir}/execution-time.json"] = _to_jsonl(cluster.exec_times)
    return files


def _find_stale_dirs(files: dict[str, str]) -> list[Path]:
    """Scenario (`mk*`) directories and per-scenario cluster subdirectories that the suite no longer generates."""
    expected_dirs = {Path(rel_path).parent for rel_path in files}
    stale: list[Path] = []
    for scenario_dir in sorted(SUITE_DIR.iterdir()):
        if not (scenario_dir.is_dir() and scenario_dir.name.startswith("mk")):
            continue
        if scenario_dir.relative_to(SUITE_DIR) not in expected_dirs:
            stale.append(scenario_dir)
            continue
        stale.extend(
            sub
            for sub in sorted(scenario_dir.iterdir())
            if sub.is_dir() and sub.relative_to(SUITE_DIR) not in expected_dirs
        )
    return stale


def _find_drift(files: dict[str, str]) -> list[str]:
    """Describe every expected file that is missing on disk or whose content differs."""
    errors: list[str] = []
    for rel_path, content in files.items():
        path = SUITE_DIR / rel_path
        if not path.is_file():
            errors.append(f"Missing file: {rel_path}")
        elif path.read_text(encoding="utf-8") != content:
            errors.append(f"Drifted content: {rel_path}")
    return errors


def _find_cluster_readme_drift(specs: list[MultiKueueScenarioSpec]) -> list[str]:
    """Verify every per-cluster `README.md` (`management/` and `worker-*`) matches `scenario_readme` output."""
    from scenario_readme import generate_readme_for_scenario

    errors: list[str] = []
    for spec in specs:
        for cluster in spec.clusters:
            rel_cluster = f"{spec.dir_name}/{cluster.name}"
            cluster_dir = SUITE_DIR / rel_cluster
            readme_path = cluster_dir / "README.md"
            if not readme_path.is_file():
                errors.append(f"Missing per-cluster README: {rel_cluster}/README.md")
                continue
            expected_md = generate_readme_for_scenario(cluster_dir)
            if readme_path.read_text(encoding="utf-8") != expected_md:
                errors.append(f"Drifted per-cluster README: {rel_cluster}/README.md")
    return errors


def _find_stray_files(specs: list[MultiKueueScenarioSpec], files: dict[str, str]) -> list[str]:
    """Detect unexpected stray files inside generated `mk*` scenario directories."""
    expected_rel_paths = set(files.keys())
    for spec in specs:
        for cluster in spec.clusters:
            expected_rel_paths.add(f"{spec.dir_name}/{cluster.name}/README.md")
    errors: list[str] = []
    for scenario_dir in sorted(SUITE_DIR.iterdir()):
        if not (scenario_dir.is_dir() and scenario_dir.name.startswith("mk")):
            continue
        for file_path in sorted(p for p in scenario_dir.rglob("*") if p.is_file()):
            rel = file_path.relative_to(SUITE_DIR).as_posix()
            if rel not in expected_rel_paths:
                errors.append(f"Unexpected stray file: {rel}")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate or drift-check the 30-scenario MultiKueue self-test suite.")
    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify generated scenario files, per-cluster READMEs, and directory hygiene with zero drift.",
    )
    args = parser.parse_args(argv)

    specs = build_all_30_scenarios()
    files = render_suite_files(specs)
    stale_dirs = _find_stale_dirs(files)

    if args.check:
        errors = [f"Unexpected directory: {d.relative_to(SUITE_DIR).as_posix()}" for d in stale_dirs]
        errors += _find_drift(files)
        errors += _find_cluster_readme_drift(specs)
        errors += _find_stray_files(specs, files)
        if errors:
            print(f"ERROR: Found {len(errors)} drift/consistency issue(s) in MultiKueue suite:", file=sys.stderr)
            for err in errors[:MAX_REPORTED_ERRORS]:
                print(f"  - {err}", file=sys.stderr)
            if len(errors) > MAX_REPORTED_ERRORS:
                print(f"  ... and {len(errors) - MAX_REPORTED_ERRORS} more", file=sys.stderr)
            return 1
        print(f"Successfully verified with zero drift: {len(specs)} MultiKueue scenarios under {SUITE_DIR}.")
        return 0

    for stale_dir in stale_dirs:
        shutil.rmtree(stale_dir)
    written = 0
    for rel_path, content in files.items():
        path = SUITE_DIR / rel_path
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.is_file() and path.read_text(encoding="utf-8") == content:
            continue
        path.write_text(content, encoding="utf-8")
        written += 1
    print(
        f"Successfully generated cleanly: {len(specs)} MultiKueue scenarios under {SUITE_DIR} "
        f"({written}/{len(files)} file(s) updated)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
