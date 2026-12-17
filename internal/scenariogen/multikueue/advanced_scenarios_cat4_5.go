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
// CATEGORY 4 (mk16 - mk19): Management-Level Preemption
// =============================================================================

func buildMgrPreemptTwin(withinCQ string) (*ClusterEvents, map[string]*ClusterEvents, []string) {
	m, wk, order := NewClusters(2)
	pcs := []PriorityClassDef{{Name: "p-low", Value: 100}, {Name: "p-high", Value: 300}}
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 32, WithinCQ: withinCQ, PriorityClasses: pcs})
	for _, wn := range order {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 4, PriorityClasses: pcs})
	}
	for i := range 8 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("mgr-low-%02d", i),
			ArrivalSec:  0.0,
			DurationSec: common.Float64Ptr(16.0),
			Prio:        "p-low",
		})
	}
	for i := range 4 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("mgr-high-%02d", i),
			ArrivalSec:  4.0,
			DurationSec: common.Float64Ptr(8.0),
			Prio:        "p-high",
		})
	}
	return m, wk, order
}

func mk16() *MultiKueueScenarioSpec {
	m, wk, order := buildMgrPreemptTwin("Never")
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk16",
		Slug:             "mgr-preempt-2w-disabled-control",
		Category:         "4. Management-Level Preemption",
		Title:            "Management Preemption Disabled Control (`withinClusterQueue: Never` — Twin of mk17)",
		FeatureFocus:     "Baseline control where management `withinClusterQueue: Never` protects `8` running `p-low` MultiKueue workloads across `2` workers while `4` `p-high` challengers queue `~12s`",
		SetupSummary:     "2 workers (`4n × 4 TPU` each = `32 TPUs`). Management `cq-mk` (`32 TPUs`, `withinClusterQueue: Never`). At `t=0s`, `8` `p-low (100)` `JobSet`s (`16s`) saturate `32/32` TPUs. At `t=4s`, `4` `p-high (300)` `JobSet`s (`8s`) arrive on management.",
		ExpectedBehavior: "Zero evictions occur on either management or workers; `p-high` waits `~12s` until `t=16s`, and all `12/12` finish cleanly.",
		ExpectedMetrics: []string{
			"`Management Evictions (4b)`: `0`.",
			"`Manager Admission Wait (3d)`: `p-high` waits `~11s–14s`.",
			"`Completions`: `12/12` finished across workers.",
		},
		MustNotHappen: []string{"Any management or worker eviction when `withinClusterQueue: Never`."},
		PairedWith:    "mk17",
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk17() *MultiKueueScenarioSpec {
	m, wk, order := buildMgrPreemptTwin("LowerPriority")
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk17",
		Slug:             "mgr-preempt-2w-intra-cq-priority",
		Category:         "4. Management-Level Preemption",
		Title:            "Management Intra-CQ Priority Preemption & Remote Worker Cleanup (`LowerPriority` — Twin of mk16)",
		FeatureFocus:     "Management `withinClusterQueue: LowerPriority` preempts `4` running `p-low` workloads on management (`InClusterQueue = 4`), garbage-collects their remote worker objects, admits `4` `p-high` immediately, and re-admits all `4` victims",
		SetupSummary:     "Identical to `mk16` except Management `cq-mk` sets `withinClusterQueue: LowerPriority` (`workers` keep `withinClusterQueue: Never`).",
		ExpectedBehavior: "At `t=4s`, Management Kueue preempts `4` `p-low` workloads (`4` `InClusterQueue` evictions on management), deletes their remote `JobSet`/`Workload` pairs on `worker-01`/`worker-02`, runs all `4` `p-high` jobs immediately (`wait < 3s`), then re-admits the `4` `p-low` victims after `p-high` completes (`12/12` total completions).",
		ExpectedMetrics: []string{
			"`Management Evictions (4b)`: **`4` `InClusterQueue` preemptions** (contrasting with `0` in `mk16`).",
			"`Manager Admission Wait (3d)`: `p-high` `AVG < 3.0s` (vs. `~12s` in `mk16`).",
			"`Completions`: All `12/12` complete.",
		},
		MustNotHappen: []string{"Orphaned `p-low` Pods left running on workers after management preemption."},
		PairedWith:    "mk16",
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk18() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(3)
	pcs := []PriorityClassDef{{Name: "p-std", Value: 100}}
	cfgNoFS := common.MakeKueueConfiguration(common.KueueConfigOptions{})
	AddManagerBaseInfra(m, order, ManagerInfraOptions{PriorityClasses: pcs, ConfigObj: &cfgNoFS})
	q6 := NodeQuota(6)
	m.AddInfra(
		MakeCohort("mgr-cohort", QuotaSpec{}),
		MakeClusterQueue(ClusterQueueOptions{
			Name:                "cq-team-a",
			Quota:               &q6,
			CohortName:          "mgr-cohort",
			ReclaimWithinCohort: "Any",
			AdmissionChecks:     []string{DefaultACName},
		}),
		MakeClusterQueue(ClusterQueueOptions{
			Name:                "cq-team-b",
			Quota:               &q6,
			CohortName:          "mgr-cohort",
			ReclaimWithinCohort: "Any",
			AdmissionChecks:     []string{DefaultACName},
		}),
		MakeLocalQueue("lq-team-a", "cq-team-a", ""),
		MakeLocalQueue("lq-team-b", "cq-team-b", ""),
	)
	q2 := NodeQuota(2)
	for _, wn := range order {
		w := wk[wn]
		AddWorkerBaseInfra(w, WorkerInfraOptions{NumNodes: 4, PriorityClasses: pcs})
		w.AddInfra(
			MakeCohort("wrk-cohort", QuotaSpec{}),
			MakeClusterQueue(ClusterQueueOptions{Name: "cq-team-a", Quota: &q2, CohortName: "wrk-cohort"}),
			MakeClusterQueue(ClusterQueueOptions{Name: "cq-team-b", Quota: &q2, CohortName: "wrk-cohort"}),
			MakeLocalQueue("lq-team-a", "cq-team-a", ""),
			MakeLocalQueue("lq-team-b", "cq-team-b", ""),
		)
	}
	for idx := range 12 {
		wIdx, nIdx := idx/4, idx%4
		AddT0MultiKueueWorkload(m, wk[order[wIdx]], T0MultiKueueWorkloadOptions{
			Name:         fmt.Sprintf("init-a-%02d", idx),
			RemainingSec: 16.0,
			LQ:           "lq-team-a",
			CQ:           "cq-team-a",
			Nodes:        []int{nIdx},
			Prio:         "p-std",
			PrioVal:      100,
		})
	}
	for j := range 4 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("arr-b-%02d", j),
			ArrivalSec:  3.0,
			DurationSec: common.Float64Ptr(8.0),
			LQ:          "lq-team-b",
			CQ:          "cq-team-b",
			Prio:        "p-std",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk18",
		Slug:             "mgr-preempt-3w-cohort-borrow-reclaim-t0",
		Category:         "4. Management-Level Preemption",
		Title:            "Management Cohort Reclaim of Borrowing `t0` MultiKueue Workloads Across 3 Workers",
		FeatureFocus:     "Management `Cohort` (`fairSharing` disabled via `Configuration`) enables `cq-team-a` to borrow `24` nominal TPUs across `3` workers at `t0`, then `cq-team-b` arrivals reclaim nominal quota (`InCohortReclamation = 4` on management)",
		SetupSummary:     "3 workers (`48 TPUs`). Management `Configuration` omits `fairSharing` (Classical Preemption) with `mgr-cohort` (`cq-team-a` nominal `24`, `cq-team-b` nominal `24`, `reclaimWithinCohort: Any`). At `t0`, `cq-team-a` runs `12` `t0` MultiKueue `JobSet`s (`48/48` TPUs, `remaining=16s`). At `t=3s`, `cq-team-b` submits `4` `4-TPU` `JobSet`s (`8s`).",
		ExpectedBehavior: "Management immediately triggers `InCohortReclamation` (`4` evictions of `cq-team-a` `t0` workloads), deletes their remote worker pods, admits `cq-team-b` in `< 3s`, and re-admits all `4` evicted `t0` `JobSet`s once `cq-team-b` finishes (`16/16` total complete).",
		ExpectedMetrics: []string{
			"`Management Evictions (4b)`: **`4` `InCohortReclamation` preemptions**.",
			"`Manager Admission Wait (3d)`: `cq-team-b` `AVG < 3.0s`.",
			"`Completions`: All `16/16` complete.",
		},
		MustNotHappen: []string{"Cohort reclamation failing on `t0` MultiKueue workloads."},
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk19() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(4)
	pcs := []PriorityClassDef{{Name: "p-eq", Value: 100}}
	AddStandardManagerInfra(m, order, ManagerInfraOptions{
		TPUQuota:        64,
		WithinCQ:        "LowerOrNewerEqualPriority",
		PriorityClasses: pcs,
	})
	for _, wn := range order {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 4, PriorityClasses: pcs})
	}
	for idx := range 12 {
		wIdx, nIdx := idx/4, idx%4
		AddT0MultiKueueWorkload(m, wk[order[wIdx]], T0MultiKueueWorkloadOptions{
			Name:                fmt.Sprintf("init-long-%02d", idx),
			RemainingSec:        18.0,
			Nodes:               []int{nIdx},
			Prio:                "p-eq",
			PrioVal:             100,
			AdmittedBeforeT0Sec: 10.0,
		})
	}
	AddT0MultiKueueWorkload(m, wk["worker-04"], T0MultiKueueWorkloadOptions{
		Name:                "init-short-00",
		RemainingSec:        6.0,
		Nodes:               []int{0},
		Prio:                "p-eq",
		PrioVal:             100,
		AdmittedBeforeT0Sec: 10.0,
	})
	AddScheduledWorkflow(m, ScheduledWorkflowOptions{
		Name:        "arr-older-big",
		ArrivalSec:  1.0,
		DurationSec: common.Float64Ptr(10.0),
		NumPods:     4,
		Prio:        "p-eq",
	})
	for idx := range 3 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("arr-newer-small-%d", idx),
			ArrivalSec:  3.0,
			DurationSec: common.Float64Ptr(12.0),
			NumPods:     1,
			Prio:        "p-eq",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk19",
		Slug:             "mgr-preempt-4w-seniority-lower-or-newer",
		Category:         "4. Management-Level Preemption",
		Title:            "Management Seniority Preemption Protecting `t0` Incumbents (`LowerOrNewerEqualPriority`, 4 Workers)",
		FeatureFocus:     "Management `withinClusterQueue: LowerOrNewerEqualPriority` across `4` workers protects all `12` older `t0` MultiKueue incumbents while preempting `3` newer `t=3s` equal-priority backfills on `worker-04` so `arr-older-big` (`t=1s`) admits immediately without stalling",
		SetupSummary:     "4 workers (`4n × 4 TPU` each = `64 TPUs`). `t0`: `12` long (`18s`) `p-eq (100)` `JobSet`s fill `worker-01..03` (`48 TPUs`) and `1` short (`6s`) `init-short-00` sits on `worker-04` (`52 TPUs` total, `12` free on `worker-04`). At `t=1s`, `arr-older-big` (`16 TPUs`) arrives; at `t=3s` (`+2s`), `3` `arr-newer-small-*` (`4 TPUs` each) backfill `worker-04` (`64/64`). At `t=6s`, `init-short-00` finishes on `worker-04`.",
		ExpectedBehavior: "When `init-short-00` finishes at `t=6s` on `worker-04`, `arr-older-big` (`t=1s`) preempts all `3` newer `arr-newer-small-*` (`NewerEqualPriority`, `3` evictions) without touching any `init-long-*` `t0` incumbent (`0` `t0` evictions), immediately freeing all `4` nodes (`16 TPUs`) of `worker-04` so `arr-older-big` admits cleanly with zero `AdmissionCheck=Pending` stall (`17/17` complete).",
		ExpectedMetrics: []string{
			"`Management Evictions (4b)`: **`3` `NewerEqualPriority` evictions** (only `arr-newer-small-*`; strictly `0` `init-long-*` `t0` evictions).",
			"`Manager AdmissionCheck Wait`: `arr-older-big` dispatches onto freed `worker-04` without waiting for `t=18s` `init-long-*` completion.",
			"`Completions`: All `17/17` complete.",
		},
		MustNotHappen: []string{
			"Any `init-long-*` `t0` MultiKueue workload preempted by an equal-priority newcomer.",
			"`arr-older-big` stalling `~12s+` in `AdmissionCheck=Pending` after preempting `arr-newer-small-*`.",
		},
		Management:  m,
		Workers:     wk,
		WorkerOrder: order,
	}
}

// =============================================================================
// CATEGORY 5 (mk20 - mk23): TAS vs No-TAS in MultiKueue
// =============================================================================

func buildTASTwin(withTAS bool) (*ClusterEvents, map[string]*ClusterEvents, []string) {
	m, wk, order := NewClusters(2)
	pcs := []PriorityClassDef{{Name: "p-high", Value: 300}, {Name: "p-low", Value: 100}}
	rackLevel := ""
	if withTAS {
		rackLevel = RackLevel
	}
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 64, WithTopology: withTAS, PriorityClasses: pcs})
	for _, wn := range order {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 8, WithTopology: withTAS, PriorityClasses: pcs})
	}
	for _, wn := range order {
		w := wk[wn]
		for _, pair := range [][2]int{{0, 0}, {1, 4}} {
			AddT0MultiKueueWorkload(m, w, T0MultiKueueWorkloadOptions{
				Name:             fmt.Sprintf("frag-%s-r%d", w.ShortName(), pair[0]),
				RemainingSec:     12.0,
				Nodes:            []int{pair[1]},
				Prio:             "p-high",
				PrioVal:          300,
				TASRequiredLevel: rackLevel,
			})
		}
	}
	AddScheduledWorkflow(m, ScheduledWorkflowOptions{
		Name:             "arr-rack-4n",
		ArrivalSec:       1.0,
		DurationSec:      common.Float64Ptr(8.0),
		NumPods:          4,
		Prio:             "p-low",
		TASRequiredLevel: rackLevel,
	})
	return m, wk, order
}

func mk20() *MultiKueueScenarioSpec {
	m, wk, order := buildTASTwin(false)
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk20",
		Slug:             "tas-2w-notas-quota-only-control",
		Category:         "5. TAS vs. No-TAS in MultiKueue",
		Title:            "MultiKueue No-TAS Quota-Only Control (`arr-rack-4n` Packs Immediately — Twin of mk21)",
		FeatureFocus:     "Baseline No-TAS control: without `Topology`, `arr-rack-4n` (`16 TPUs`) admits immediately across fragmented nodes (`< 3s` wait) on a `2`-worker fleet",
		SetupSummary:     "2 workers (`8n × 4 TPU` each = `64 TPUs`), NO `Topology`. `t0`: `4` single-node `JobSet`s occupy `1` node in each half (`16/64` TPUs used, `12s` remaining). `t=1s`: `arr-rack-4n` (`4` pods = `16 TPUs`, `8s`) arrives without topology constraints.",
		ExpectedBehavior: "Because No-TAS only checks quota, `arr-rack-4n` packs immediately (`wait < 3s`) onto `3+1` free nodes on one worker; all `5/5` complete.",
		ExpectedMetrics: []string{
			"`Manager Wait Time`: `p-low` (`arr-rack-4n`) admits immediately (`< 3s`).",
			"`Completions`: `5/5` finish.",
		},
		MustNotHappen: []string{"`arr-rack-4n` waiting `~11s` without TAS constraints."},
		PairedWith:    "mk21",
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk21() *MultiKueueScenarioSpec {
	m, wk, order := buildTASTwin(true)
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk21",
		Slug:             "tas-2w-7level-rack-packing",
		Category:         "5. TAS vs. No-TAS in MultiKueue",
		Title:            "MultiKueue 7-Level TAS Rack Contiguity Constraint (Twin of mk20)",
		FeatureFocus:     "7-level TAS across Management + `2` workers (`DelayedTopologyRequest`) blocks `arr-rack-4n` (`podset-required-topology: 2x2x4-id`) `~11s` until a `4`-node rack frees completely",
		SetupSummary:     "Identical fragmented `t0` occupancy (`2` racks × `4` nodes per worker, `1` node busy per rack for `12s`) as `mk20`, adding 7-level `Topology` on management & workers plus `podset-required-topology: cloud.google.com/gke-tpu-partition-2x2x4-id`.",
		ExpectedBehavior: "Even though `48/64` TPUs are free across the fleet (`24` per worker), neither worker has `4` free contiguous nodes in a single rack. MultiKueue workers reject/queue `arr-rack-4n` for `~11s` until `frag-*` completes at `t=12s`, then admit onto an intact `4`-node rack.",
		ExpectedMetrics: []string{
			"`Manager Wait Time`: `p-low` wait jumps from `< 3s` (`mk20`) to **`~10s–13s`**.",
			"`cluster-scraper`: Preserves `Topology` CR and `podSetAssignments[].topologyAssignment` on `t0` and arriving TAS workloads.",
			"`Completions`: `5/5` complete.",
		},
		MustNotHappen: []string{"`arr-rack-4n` admitting at `t=1s` across two split racks (`node-01..03 + node-05`)."},
		PairedWith:    "mk20",
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk22() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(3)
	pcs := []PriorityClassDef{{Name: "p-std", Value: 100}}
	mObjs := []common.OrderedObj{
		MakeNamespace(),
		MakeTopology(),
		MakeFlavor("rf-tas", true, "tpu-tas"),
		MakeFlavor("rf-notas", false, "tpu-notas"),
		MakePriorityClass("p-std", 100),
	}
	for _, wn := range order {
		mObjs = append(mObjs, MakeMultiKueueCluster(wn, nil))
	}
	mObjs = append(mObjs,
		MakeMultiKueueConfig("mkcfg-tas", []string{"worker-01", "worker-02"}),
		MakeMultiKueueConfig("mkcfg-notas", []string{"worker-03"}),
		MakeAdmissionCheck("ac-tas", "mkcfg-tas"),
		MakeAdmissionCheck("ac-notas", "mkcfg-notas"),
		MakeClusterQueue(ClusterQueueOptions{Name: "cq-tas", TPUQuota: 32, FlavorName: "rf-tas", AdmissionChecks: []string{"ac-tas"}}),
		MakeClusterQueue(ClusterQueueOptions{Name: "cq-notas", TPUQuota: 16, FlavorName: "rf-notas", AdmissionChecks: []string{"ac-notas"}}),
		MakeLocalQueue("lq-tas", "cq-tas", ""),
		MakeLocalQueue("lq-notas", "cq-notas", ""),
	)
	m.AddInfra(mObjs...)
	for _, wn := range []string{"worker-01", "worker-02"} {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{
			NumNodes:        4,
			WithTopology:    true,
			FlavorName:      "rf-tas",
			AccelLabel:      "tpu-tas",
			CQName:          "cq-tas",
			LQName:          "lq-tas",
			PriorityClasses: pcs,
		})
	}
	AddStandardWorkerInfra(wk["worker-03"], WorkerInfraOptions{
		NumNodes:        4,
		WithTopology:    false,
		FlavorName:      "rf-notas",
		AccelLabel:      "tpu-notas",
		CQName:          "cq-notas",
		LQName:          "lq-notas",
		PriorityClasses: pcs,
	})
	for i := range 4 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:             fmt.Sprintf("js-tas-%d", i),
			ArrivalSec:       0.0,
			DurationSec:      common.Float64Ptr(8.0),
			LQ:               "lq-tas",
			CQ:               "cq-tas",
			NumPods:          2,
			Prio:             "p-std",
			AccelLabel:       "tpu-tas",
			TASRequiredLevel: RackLevel,
		})
	}
	for i := range 4 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("js-notas-%d", i),
			ArrivalSec:  0.0,
			DurationSec: common.Float64Ptr(8.0),
			LQ:          "lq-notas",
			CQ:          "cq-notas",
			NumPods:     1,
			Prio:        "p-std",
			AccelLabel:  "tpu-notas",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk22",
		Slug:             "tas-3w-heterogeneous-tas-and-notas-pools",
		Category:         "5. TAS vs. No-TAS in MultiKueue",
		Title:            "Heterogeneous Federation: 2 TAS Worker Clusters + 1 No-TAS Worker Cluster",
		FeatureFocus:     "Separate `ResourceFlavor` (`rf-tas` vs `rf-notas`), `AdmissionCheck`, and `MultiKueueConfig` pools routing TAS jobs strictly to `worker-01`/`02` and No-TAS jobs strictly to `worker-03`",
		SetupSummary:     "3 workers (`worker-01`, `worker-02` = 7-level TAS `tpu-tas`, `worker-03` = No-TAS `tpu-notas`). `4` 2-pod TAS `JobSet`s target `lq-tas`; `4` 1-pod No-TAS `JobSet`s target `lq-notas`.",
		ExpectedBehavior: "`worker-01` + `worker-02` admit the `4` TAS jobs (`topologyAssignment` populated), `worker-03` admits all `4` No-TAS jobs (`8/8` total finish, `0` cross-flavor errors).",
		ExpectedMetrics: []string{
			"`Dispatch Table`: `worker-01 + worker-02 == 4` (TAS) and `worker-03 == 4` (No-TAS).",
			"`Completions`: `8/8` finish.",
		},
		MustNotHappen: []string{"TAS job dispatched to No-TAS `worker-03` or vice versa."},
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk23() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(4)
	pcs := []PriorityClassDef{{Name: "p-req", Value: 300}, {Name: "p-pref", Value: 200}, {Name: "p-bg", Value: 100}}
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 128, WithTopology: true, PriorityClasses: pcs})
	for _, wn := range order {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 8, WithTopology: true, PriorityClasses: pcs})
	}
	for _, wn := range []string{"worker-01", "worker-02", "worker-03"} {
		w := wk[wn]
		for _, pair := range [][2]int{{0, 0}, {1, 4}} {
			AddT0MultiKueueWorkload(m, w, T0MultiKueueWorkloadOptions{
				Name:             fmt.Sprintf("t0-%s-r%d", w.ShortName(), pair[0]),
				RemainingSec:     14.0,
				Nodes:            []int{pair[1]},
				Prio:             "p-bg",
				PrioVal:          100,
				TASRequiredLevel: RackLevel,
			})
		}
	}
	AddT0MultiKueueWorkload(m, wk["worker-04"], T0MultiKueueWorkloadOptions{
		Name:             "t0-w4-r0-full",
		RemainingSec:     14.0,
		Nodes:            []int{0, 1, 2, 3},
		Prio:             "p-bg",
		PrioVal:          100,
		TASRequiredLevel: RackLevel,
	})
	AddScheduledWorkflow(m, ScheduledWorkflowOptions{
		Name:             "arr-req-rack",
		ArrivalSec:       1.0,
		DurationSec:      common.Float64Ptr(8.0),
		NumPods:          4,
		Prio:             "p-req",
		TASRequiredLevel: RackLevel,
	})
	AddScheduledWorkflow(m, ScheduledWorkflowOptions{
		Name:              "arr-pref-rack",
		ArrivalSec:        2.0,
		DurationSec:       common.Float64Ptr(8.0),
		NumPods:           4,
		Prio:              "p-pref",
		TASPreferredLevel: RackLevel,
	})
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk23",
		Slug:             "tas-4w-fragmented-t0-preferred-vs-required",
		Category:         "5. TAS vs. No-TAS in MultiKueue",
		Title:            "4-Worker Fragmented `t0` TAS: `required` Lands on Intact Rack (`worker-04`) While `preferred` Falls Back",
		FeatureFocus:     "With `worker-01..03` rack-fragmented and only `worker-04` holding an intact `4`-node rack at `t0`, `arr-req-rack` targets `worker-04` immediately (`< 3s`) and `arr-pref-rack` (`podset-preferred-topology`) degrades gracefully to split-rack on `worker-01..03`",
		SetupSummary:     "4 TAS workers (`8n × 4 TPU` each = `128 TPUs`). `t0`: `worker-01..03` each hold `1` node in Rack 0 + `1` node in Rack 1; `worker-04` holds Rack 0 (`4` nodes) leaving Rack 1 free (`14s`). Arrivals: `arr-req-rack` (`podset-required-topology: 2x2x4`, `t=1s`) and `arr-pref-rack` (`podset-preferred-topology: 2x2x4`, `t=2s`).",
		ExpectedBehavior: "`arr-req-rack` immediately finds `worker-04` Rack 1 (`wait < 3s`), and `arr-pref-rack` falls back to `3+1` cross-rack placement on one of `worker-01..03` without waiting `14s` (`9/9` complete).",
		ExpectedMetrics: []string{
			"`Manager Wait Time`: Both `p-req` and `p-pref` admit immediately (`< 3s` wait).",
			"`Completions`: All `9/9` complete (`7 t0 + 2 arrivals`).",
		},
		MustNotHappen: []string{"`arr-req-rack` stalling behind fragmented `worker-01..03` instead of choosing `worker-04`."},
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}
