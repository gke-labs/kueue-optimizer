// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package multikueue

import (
	"fmt"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

// =============================================================================
// CATEGORY 1 (mk01 - mk05): Greenfield MultiKueue Dispatch & Queueing
// =============================================================================

func mk01() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(2)
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 32})
	for _, wn := range order {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 4})
	}
	for i := range 12 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("gf-sym-%02d", i),
			ArrivalSec:  0.0,
			DurationSec: common.Float64Ptr(8.0),
			Prio:        "p-standard",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk01",
		Slug:             "greenfield-2w-symmetric-baseline",
		Category:         "1. Greenfield MultiKueue Dispatch & Queueing",
		Title:            "Greenfield Symmetric 2-Worker MultiKueue Saturation Baseline",
		FeatureFocus:     "End-to-end 1+2 chamber federation, secret wiring, balanced `JobSet` dispatch across `2` symmetric workers (`8` in Wave 1 + `4` in Wave 2), `0` evictions, and fleet metrics aggregation",
		SetupSummary:     "2 symmetric workers (`4n × 4 TPU` each = `32 TPUs` total). At `t=0s`, `12` single-pod (`4-TPU`, `8s`) `JobSet`s arrive on Management.",
		ExpectedBehavior: "`8` `JobSet`s admit immediately (`4` on `worker-01`, `4` on `worker-02` = `32/32` TPUs) in Wave 1 (`t=0s–8s`), and the remaining `4` run in Wave 2 (`t=8s–16s`); `12/12` complete.",
		ExpectedMetrics: []string{
			"`Dispatch Table (Section 1)`: `FLEET TOTAL = 12`, both workers actively receive admissions.",
			"`Manager & Worker Wait (Section 3)`: Wave 1 `< 2s`, Wave 2 `~8s`.",
			"`Evictions (Section 4 & 4b)`: `0` across management and workers.",
		},
		MustNotHappen: []string{"All `12` workloads funneling exclusively to 1 worker when both are idle, or any stuck workload."},
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk02() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(3)
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 48})
	nodeCounts := []struct {
		wn   string
		nCnt int
	}{
		{"worker-01", 2},
		{"worker-02", 4},
		{"worker-03", 6},
	}
	for _, nc := range nodeCounts {
		AddStandardWorkerInfra(wk[nc.wn], WorkerInfraOptions{NumNodes: nc.nCnt})
	}
	for i := range 4 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("gf-big16-%02d", i),
			ArrivalSec:  0.0,
			DurationSec: common.Float64Ptr(8.0),
			NumPods:     4,
			Prio:        "p-standard",
		})
	}
	for i := range 4 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("gf-sml4-%02d", i),
			ArrivalSec:  0.0,
			DurationSec: common.Float64Ptr(8.0),
			NumPods:     1,
			Prio:        "p-standard",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk02",
		Slug:             "greenfield-3w-heterogeneous-capacity",
		Category:         "1. Greenfield MultiKueue Dispatch & Queueing",
		Title:            "Heterogeneous 3-Worker Fitness Routing (`2n / 4n / 6n` Workers)",
		FeatureFocus:     "MultiKueue worker-side admissibility filtering ensures `16-TPU` (`4`-pod) `JobSet`s only admit on `worker-02` (`16`) and `worker-03` (`24`), never stalling on `2`-node `worker-01` (`8 TPUs`), while small `4-TPU` jobs utilize `worker-01`",
		SetupSummary:     "3 heterogeneous workers: `worker-01` (`2n = 8 TPUs`), `worker-02` (`4n = 16 TPUs`), `worker-03` (`6n = 24 TPUs`, total `48 TPUs`). `4` large `16-TPU` + `4` small `4-TPU` `JobSet`s (`8s`) arrive at `t=0s`.",
		ExpectedBehavior: "`gf-big16-*` exclusively admit onto `worker-02`/`worker-03`, while `worker-01` runs `gf-sml4-*`; all `8/8` complete with `0` evictions.",
		ExpectedMetrics: []string{
			"`Dispatch Table`: `worker-01` admits only `4-TPU` small jobs; all `16-TPU` jobs finish cleanly via `worker-02`/`03`.",
			"`Completions`: `8/8` complete.",
		},
		MustNotHappen: []string{"`gf-big16-*` admitted onto `2`-node `worker-01` and deadlocking in `Pending` pods."},
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk03() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(4)
	mObjs := []common.OrderedObj{
		MakeNamespace(),
		MakeFlavor("", false, ""),
		MakePriorityClass("p-standard", 100),
	}
	for _, wn := range order {
		mObjs = append(mObjs, MakeMultiKueueCluster(wn, nil))
	}
	mObjs = append(mObjs,
		MakeMultiKueueConfig("mkcfg-a", []string{"worker-01", "worker-02"}),
		MakeMultiKueueConfig("mkcfg-b", []string{"worker-03", "worker-04"}),
		MakeAdmissionCheck("ac-a", "mkcfg-a"),
		MakeAdmissionCheck("ac-b", "mkcfg-b"),
		MakeClusterQueue(ClusterQueueOptions{Name: "cq-pool-a", TPUQuota: 32, AdmissionChecks: []string{"ac-a"}}),
		MakeClusterQueue(ClusterQueueOptions{Name: "cq-pool-b", TPUQuota: 32, AdmissionChecks: []string{"ac-b"}}),
		MakeLocalQueue("lq-pool-a", "cq-pool-a", ""),
		MakeLocalQueue("lq-pool-b", "cq-pool-b", ""),
	)
	m.AddInfra(mObjs...)
	for _, wn := range []string{"worker-01", "worker-02"} {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 4, CQName: "cq-pool-a", LQName: "lq-pool-a"})
	}
	for _, wn := range []string{"worker-03", "worker-04"} {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 4, CQName: "cq-pool-b", LQName: "lq-pool-b"})
	}
	for i := range 6 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("pool-a-js-%02d", i),
			ArrivalSec:  0.0,
			DurationSec: common.Float64Ptr(8.0),
			LQ:          "lq-pool-a",
			CQ:          "cq-pool-a",
			Prio:        "p-standard",
		})
	}
	for i := range 4 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("pool-b-js-%02d", i),
			ArrivalSec:  0.0,
			DurationSec: common.Float64Ptr(8.0),
			LQ:          "lq-pool-b",
			CQ:          "cq-pool-b",
			Prio:        "p-standard",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk03",
		Slug:             "greenfield-4w-dual-pool-isolation",
		Category:         "1. Greenfield MultiKueue Dispatch & Queueing",
		Title:            "4-Worker Dual-Pool Isolation via Distinct `MultiKueueConfig`s & `AdmissionCheck`s",
		FeatureFocus:     "Multiple `AdmissionCheck` / `MultiKueueConfig` pairs strictly isolate `cq-pool-a -> [worker-01, worker-02]` (`6` jobs) and `cq-pool-b -> [worker-03, worker-04]` (`4` jobs) in a single management federation",
		SetupSummary:     "4 workers (`4n × 4 TPU` each = `64 TPUs`). `cq-pool-a` binds `ac-a -> [worker-01, worker-02]`; `cq-pool-b` binds `ac-b -> [worker-03, worker-04]`. `6` jobs target `lq-pool-a` and `4` jobs target `lq-pool-b`.",
		ExpectedBehavior: "`pool-a-js-*` run only on `worker-01/02` (`sum=6`) and `pool-b-js-*` run only on `worker-03/04` (`sum=4`); `10/10` complete with `0` cross-pool leakage.",
		ExpectedMetrics: []string{
			"`Dispatch Table`: `worker-01 + worker-02 == 6` and `worker-03 + worker-04 == 4`.",
			"`Completions`: `10/10` finish.",
		},
		MustNotHappen: []string{"Any `pool-a` workload dispatched to `worker-03/04` or vice versa."},
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func buildQueueingTwin(strategy, backfillKind string) (*ClusterEvents, map[string]*ClusterEvents, []string) {
	m, wk, order := NewClusters(2)
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 32, QueueingStrategy: strategy})
	for _, wn := range order {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 4, QueueingStrategy: strategy})
	}
	for i := range 6 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("q-head-%02d", i),
			ArrivalSec:  0.0,
			DurationSec: common.Float64Ptr(12.0),
			Prio:        "p-standard",
		})
	}
	AddScheduledWorkflow(m, ScheduledWorkflowOptions{
		Name:        "q-big-blocker",
		ArrivalSec:  1.0,
		DurationSec: common.Float64Ptr(8.0),
		NumPods:     3,
		Prio:        "p-standard",
	})
	for i := range 2 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("q-small-bf-%02d", i),
			ArrivalSec:  2.0,
			DurationSec: common.Float64Ptr(8.0),
			NumPods:     1,
			Prio:        "p-standard",
			ObjectKind:  backfillKind,
		})
	}
	return m, wk, order
}

func mk04() *MultiKueueScenarioSpec {
	m, wk, order := buildQueueingTwin("StrictFIFO", "JobSet")
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk04",
		Slug:             "greenfield-2w-strict-fifo-hol",
		Category:         "1. Greenfield MultiKueue Dispatch & Queueing",
		Title:            "Management `StrictFIFO` Head-of-Line Blocking Control (Twin of mk05)",
		FeatureFocus:     "Baseline control verifying `StrictFIFO` holds small `t=2s` `4-TPU` MultiKueue jobs behind unschedulable `t=1s` `q-big-blocker` (`12 TPUs`) until `q-head-*` finish at `t=12s`",
		SetupSummary:     "2 workers (`32 TPUs`), `StrictFIFO` on management + workers. `t=0s`: `6` × `4-TPU` (`12s`) occupy `24/32` TPUs. `t=1s`: `q-big-blocker` (`12 TPUs`, `8s`) queues. `t=2s`: `2` `q-small-bf-*` (`4 TPU` each, `8s`) arrive.",
		ExpectedBehavior: "Under `StrictFIFO`, `q-big-blocker` blocks `q-small-bf-*` from backfilling into the `8` free TPUs (`q-small-bf-*` wait `~10s–12s` alongside `q-big-blocker`); all `9/9` complete.",
		ExpectedMetrics: []string{
			"`Manager Wait Time (3d)`: Tail (`P90`/`P99`) exceeds `10s` because `q-small-bf-*` wait behind `q-big-blocker`.",
			"`Completions`: `9/9` complete.",
		},
		MustNotHappen: []string{"`q-small-bf-*` admitting at `t=2s` under `StrictFIFO`."},
		PairedWith:    "mk05",
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk05() *MultiKueueScenarioSpec {
	m, wk, order := buildQueueingTwin("BestEffortFIFO", "Job")
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk05",
		Slug:             "greenfield-2w-best-effort-fifo-mixed-apis",
		Category:         "1. Greenfield MultiKueue Dispatch & Queueing",
		Title:            "Management `BestEffortFIFO` Backfill With Mixed `JobSet` + `batch/v1 Job` APIs (Twin of mk04)",
		FeatureFocus:     "Same traffic and timing geometry as `mk04`, switching `queueingStrategy` to `BestEffortFIFO` and submitting `q-small-bf-*` as `batch/v1 Job`s (verifying both `BestEffortFIFO` backfill and mixed `JobSet` + `Job` MultiKueue adapters in one run; note the `JobSet` -> `Job` kind change alongside `StrictFIFO` -> `BestEffortFIFO`)",
		SetupSummary:     "Same capacity & timings as `mk04`, switching `queueingStrategy: BestEffortFIFO` and submitting `q-small-bf-*` (`t=2s`) as `batch/v1 Job`s (`managedBy: kueue.x-k8s.io/multikueue`). Note: two properties change relative to `mk04` (`queueingStrategy` and backfill API kind), so compare aggregate wait-time relief against `mk04` while also verifying `batch/v1 Job` adapter parity.",
		ExpectedBehavior: "`q-small-bf-*` (`Job`) backfill immediately (`wait < 3s`) into the `8` free TPUs across `worker-01/02` while `q-big-blocker` (`JobSet`) waits for Wave 1; `9/9` complete with lower average wait than `mk04`.",
		ExpectedMetrics: []string{
			"`Manager Wait Time`: Only `q-big-blocker` waits (`~11s`); all other `8` jobs (`6` `JobSet` + `2` `Job`) admit `< 3s` (`AVG` strictly lower than `mk04`).",
			"`Completions`: `9/9` finish (`7` `JobSet` + `2` `batch/v1 Job`).",
		},
		MustNotHappen: []string{"`batch/v1 Job` rejected or stuck in MultiKueue federation."},
		PairedWith:    "mk04",
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

// =============================================================================
// CATEGORY 2 (mk06 - mk10): Consistent t0 State Across Management & Workers
// =============================================================================

func mk06() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(2)
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 32})
	for _, wn := range order {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 4})
	}
	for i := range 4 {
		AddT0MultiKueueWorkload(m, wk["worker-01"], T0MultiKueueWorkloadOptions{
			Name:         fmt.Sprintf("init-w1-%02d", i),
			RemainingSec: 16.0,
			Nodes:        []int{i},
			Prio:         "p-standard",
			PrioVal:      100,
		})
	}
	for i := range 4 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("arr-spill-%02d", i),
			ArrivalSec:  2.0,
			DurationSec: common.Float64Ptr(8.0),
			Prio:        "p-standard",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk06",
		Slug:             "t0-2w-saturated-worker1-overflow-worker2",
		Category:         "2. Consistent t0 State Across Management & Workers",
		Title:            "Saturated `t0` `worker-01` (`16/16`) Forcing Immediate Overflow to Idle `worker-02`",
		FeatureFocus:     "Consistent `t0` MultiKueue bootstrap on `management` + `worker-01` holds `worker-01` at `16/16` TPUs so `t=2s` arrivals dispatch strictly onto idle `worker-02` with `< 3s` wait and `0` collisions",
		SetupSummary:     "2 workers (`32 TPUs`). `4` `t0` MultiKueue `JobSet`s (`remaining=16s`) fill `worker-01` (`16/16`); `worker-02` starts idle. At `t=2s`, `4` new `4-TPU` `JobSet`s (`8s`) arrive.",
		ExpectedBehavior: "`t=2s` offset shifts remaining runtime to `14s`; `4` `arr-spill-*` admit immediately onto `worker-02` (`< 3s` wait) while `init-w1-*` finish undisturbed on `worker-01` (`8/8` finish).",
		ExpectedMetrics: []string{
			"`Dispatch Table`: All `4` post-`t0` arrivals run on `worker-02` while `init-w1-*` run on `worker-01` (`4` each).",
			"`Manager Wait Time`: `arr-spill-*` `< 3.0s`.",
		},
		MustNotHappen: []string{"`arr-spill-*` sent to saturated `worker-01` or `t0` workloads double-counted."},
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk07() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(3)
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 48})
	for _, wn := range order {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 4})
	}
	for idx := range 12 {
		wIdx, nIdx := idx/4, idx%4
		AddT0MultiKueueWorkload(m, wk[order[wIdx]], T0MultiKueueWorkloadOptions{
			Name:         fmt.Sprintf("init-full-%02d", idx),
			RemainingSec: 16.0,
			Nodes:        []int{nIdx},
			Prio:         "p-standard",
			PrioVal:      100,
		})
	}
	for j := range 6 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("arr-wait-%02d", j),
			ArrivalSec:  2.0,
			DurationSec: common.Float64Ptr(8.0),
			Prio:        "p-standard",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk07",
		Slug:             "t0-3w-all-workers-busy-quota-release",
		Category:         "2. Consistent t0 State Across Management & Workers",
		Title:            "Full 3-Worker `t0` Saturation Blocking Arrivals Until `t0` Quota Releases",
		FeatureFocus:     "Verifies Management & all `3` worker chambers enforce `48/48` `t0` quota occupancy (`12` paired `t0` workloads) and hold `6` `t=2s` arrivals `Pending` for `~14s` until `t0` finishes cleanly",
		SetupSummary:     "3 workers (`48 TPUs`). `t0`: `12` MultiKueue `JobSet`s (`remaining=16s`, `4` per worker) fill `48/48` TPUs. `t=2s` (jumps `+2s` -> remaining `14s`): `6` new `4-TPU` `JobSet`s (`8s`) arrive.",
		ExpectedBehavior: "`arr-wait-*` stay `Pending` on Management for `~13s–15s` until `init-full-*` finish cleanly, then admit across all `3` workers (`18/18` finish, `0` evictions).",
		ExpectedMetrics: []string{
			"`Manager Wait Time`: `arr-wait-*` `AVG ≈ 13s–16s` (proving `t0` quota genuinely held all `48` TPUs).",
			"`Completions`: `18/18` complete with `0` evictions.",
		},
		MustNotHappen: []string{"`arr-wait-*` admitting at `wall ≈ 0s` (`wait < 3s`), which would mean Management `t0` quota wasn't held."},
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk08() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(2)
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 24})
	AddStandardWorkerInfra(wk["worker-01"], WorkerInfraOptions{NumNodes: 4, CQQuotaNodes: common.IntPtr(2)})
	AddStandardWorkerInfra(wk["worker-02"], WorkerInfraOptions{NumNodes: 4})
	for i := range 2 {
		AddWorkerInfraPod(wk["worker-01"], fmt.Sprintf("w1-sys-%d", i), i, 16.0)
		AddT0MultiKueueWorkload(m, wk["worker-01"], T0MultiKueueWorkloadOptions{
			Name:         fmt.Sprintf("init-hyb-w1-%d", i),
			RemainingSec: 16.0,
			Nodes:        []int{i + 2},
			Prio:         "p-standard",
			PrioVal:      100,
		})
		AddT0MultiKueueWorkload(m, wk["worker-02"], T0MultiKueueWorkloadOptions{
			Name:         fmt.Sprintf("init-hyb-w2-%d", i),
			RemainingSec: 16.0,
			Nodes:        []int{i},
			Prio:         "p-standard",
			PrioVal:      100,
		})
	}
	for i := range 2 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("arr-hyb-%d", i),
			ArrivalSec:  0.0,
			DurationSec: common.Float64Ptr(8.0),
			Prio:        "p-standard",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk08",
		Slug:             "t0-2w-hybrid-infra-pods-and-kueue",
		Category:         "2. Consistent t0 State Across Management & Workers",
		Title:            "Hybrid `t0` Worker Partitioning: Non-Kueue `infra-pods` + MultiKueue `t0` Workloads + Arrivals",
		FeatureFocus:     "Separates non-Kueue `infra-pods` (`8 TPUs` on `worker-01`) from `t0` MultiKueue workloads (`8` on `worker-01`, `8` on `worker-02`), routing `2` new arrivals onto free `worker-02` nodes with zero node collisions",
		SetupSummary:     "2 workers (`32 TPUs`). `worker-01` holds `2` non-Kueue `infra-pods` (`8 TPUs`) + `2` `t0` MultiKueue jobs (`8 TPUs`, CQ quota `8`). `worker-02` holds `2` `t0` MultiKueue jobs (`8 TPUs`) + `8` free TPUs. `2` `4-TPU` arrivals (`8s`) arrive at `t=0s`.",
		ExpectedBehavior: "`infra-pods` consume `0` Kueue quota while physically pinning `w01-node-00..01`; `arr-hyb-*` land on `worker-02`'s free `w02-node-02..03` (`6/6` Kueue jobs complete, `0` evictions).",
		ExpectedMetrics: []string{
			"`Completions`: All `6/6` MultiKueue workloads finish cleanly without Pod scheduling errors on `worker-01`.",
		},
		MustNotHappen: []string{"`worker-01` `infra-pods` treated as MultiKueue workloads or leaking onto Management."},
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk09() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(3)
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 48})
	for _, wn := range order {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 4})
	}
	for _, wn := range order {
		w := wk[wn]
		for nIdx := range 2 {
			AddT0MultiKueueWorkload(m, w, T0MultiKueueWorkloadOptions{
				Name:         fmt.Sprintf("init-inf-%s-%d", w.ShortName(), nIdx),
				RemainingSec: InfiniteDurationSec,
				Nodes:        []int{nIdx},
				Prio:         "p-standard",
				PrioVal:      100,
				IsInfinite:   true,
			})
		}
	}
	for j := range 6 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("arr-fin-%02d", j),
			ArrivalSec:  0.0,
			DurationSec: common.Float64Ptr(8.0),
			Prio:        "p-standard",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk09",
		Slug:             "t0-3w-infinite-t0-duration-cutoff",
		Category:         "2. Consistent t0 State Across Management & Workers",
		Title:            "Infinite `t0` MultiKueue Incumbents (`24/48` TPUs) With `--duration 20s` Cutoff",
		FeatureFocus:     "Infinite (`864000s` placeholder with `infinite-duration: \"true\"`) `t0` MultiKueue `JobSet`s stay running across the `20s` eval window (`ACTIVE AT END ≈ 50%`) while `6` finite `8s` arrivals share the remaining `24` TPUs (`COMPLETED ONLY > 0%`)",
		CmdFlags:         "--duration 20s",
		SetupSummary:     "3 workers (`48 TPUs`). `6` infinite `t0` MultiKueue workloads hold `2` nodes per worker (`24/48` TPUs). `6` finite `4-TPU` (`8s`) arrivals run in the free `24` TPUs under `--duration 20s`.",
		ExpectedBehavior: "All `6` finite arrivals complete in `< 12s`; the `6` infinite `t0` workloads remain active until `--duration 20s` cutoff, where `Section 5` reports `~50%` `ACTIVE AT END` plus completed arrivals.",
		ExpectedMetrics: []string{
			"`Fleet Saturation (Section 5a)`: `ACTIVE AT END ≈ 45%–55%`, `COMPLETED ONLY ≈ 18%–25%`, `EFFECTIVE SAT ≈ 65%–78%`.",
			"`Manager Status`: `6` finished + `6` admitted active at cutoff.",
		},
		MustNotHappen: []string{"Infinite `t0` workloads terminating early before `--duration 20s` cutoff."},
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk10() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(4)
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 128, WithTopology: true})
	for _, wn := range order {
		w := wk[wn]
		AddStandardWorkerInfra(w, WorkerInfraOptions{NumNodes: 8, WithTopology: true})
		AddT0MultiKueueWorkload(m, w, T0MultiKueueWorkloadOptions{
			Name:             fmt.Sprintf("t0-tas-%s-r0", w.ShortName()),
			RemainingSec:     16.0,
			Nodes:            []int{0, 1, 2, 3},
			Prio:             "p-standard",
			PrioVal:          100,
			TASRequiredLevel: RackLevel,
		})
	}
	for idx := range 4 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:             fmt.Sprintf("arr-tas-r1-%d", idx),
			ArrivalSec:       1.0,
			DurationSec:      common.Float64Ptr(8.0),
			NumPods:          4,
			Prio:             "p-standard",
			TASRequiredLevel: RackLevel,
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk10",
		Slug:             "t0-4w-tas-occupied-racks-and-arrivals",
		Category:         "2. Consistent t0 State Across Management & Workers",
		Title:            "Consistent 4-Worker TAS `t0` Rack Occupancy (`DelayedTopologyRequest`) & Rack-1 Arrivals",
		FeatureFocus:     "Synchronizes `topologyAssignment` and `delayedTopologyRequest: Ready` for `4` full-rack `t0` TAS workloads across `4` workers while `4` new full-rack TAS arrivals immediately pack onto free Rack 1",
		SetupSummary:     "4 TAS workers (`8n × 4 TPU` each = `2` racks/worker, `128 TPUs`). `t0`: `4` `4`-pod TAS workloads (`remaining=16s`) occupy Rack 0 (`node-00..03`) on each worker. `t=1s`: `4` new `4`-pod TAS `JobSet`s (`8s`) arrive.",
		ExpectedBehavior: "`arr-tas-r1-*` immediately place onto intact Rack 1 (`node-04..07`) of all `4` workers (`< 3s` wait, `0` evictions, `8/8` TAS completions).",
		ExpectedMetrics: []string{
			"`Dispatch Table`: `worker-01..04` each run `1` `t0` workload (Rack 0) + `1` arriving workload (Rack 1).",
			"`Manager Wait Time`: `arr-tas-r1-*` `AVG < 3.0s`.",
		},
		MustNotHappen: []string{"`OutOfSync` deletes on Management for `t0` TAS workloads missing `DelayedTopologyRequest` sync."},
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}
