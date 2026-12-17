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
// CATEGORY 3 (mk11 - mk15): Worker-Level Preemption
// =============================================================================

func buildWorkerPreemptTwin(w1WithinCQ string) (*ClusterEvents, map[string]*ClusterEvents, []string) {
	m, wk, order := NewClusters(2)
	pcs := []PriorityClassDef{{Name: "p-low", Value: 100}, {Name: "p-high", Value: 300}}
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 32, WithinCQ: "Never", PriorityClasses: pcs})
	AddStandardWorkerInfra(wk["worker-01"], WorkerInfraOptions{NumNodes: 4, WithinCQ: w1WithinCQ, PriorityClasses: pcs})
	AddStandardWorkerInfra(wk["worker-02"], WorkerInfraOptions{NumNodes: 4, WithinCQ: "Never", PriorityClasses: pcs})
	for i := range 8 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("mk-low-%02d", i),
			ArrivalSec:  0.0,
			DurationSec: common.Float64Ptr(16.0),
			Prio:        "p-low",
		})
	}
	for j := range 2 {
		AddScheduledWorkflow(wk["worker-01"], ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("w1-local-high-%02d", j),
			ArrivalSec:  4.0,
			DurationSec: common.Float64Ptr(8.0),
			Prio:        "p-high",
		})
	}
	return m, wk, order
}

func mk11() *MultiKueueScenarioSpec {
	m, wk, order := buildWorkerPreemptTwin("Never")
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk11",
		Slug:             "worker-preempt-2w-disabled-control",
		Category:         "3. Worker-Level Preemption",
		Title:            "Worker Preemption Disabled Control (`worker-01` `withinClusterQueue: Never` — Twin of mk12)",
		FeatureFocus:     "Baseline control: `worker-01` keeps `withinClusterQueue: Never`, so `w1-local-high-*` (`t=4s`) wait `~12s` behind saturated MultiKueue `p-low` jobs (`0` evictions)",
		SetupSummary:     "2 workers (`32 TPUs`). `t=0s`: `8` `p-low (100)` MultiKueue `JobSet`s (`16s`) saturate both workers. `t=4s`: `worker-01` receives `2` local `p-high (300)` `JobSet`s (`8s`) while `worker-01` has `withinClusterQueue: Never`.",
		ExpectedBehavior: "Zero evictions occur; `w1-local-high-*` wait `~12s` until `mk-low-*` complete (`10/10` total finish).",
		ExpectedMetrics: []string{
			"`Worker Evictions (Section 4)`: `worker-01 = 0`.",
			"`Per-Worker Wait (Section 3c)`: `worker-01` `p-high` waits `~11s–14s`.",
		},
		MustNotHappen: []string{"Any worker eviction on `worker-01` when `withinClusterQueue: Never`."},
		PairedWith:    "mk12",
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk12() *MultiKueueScenarioSpec {
	m, wk, order := buildWorkerPreemptTwin("LowerPriority")
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk12",
		Slug:             "worker-preempt-2w-local-evicts-multikueue",
		Category:         "3. Worker-Level Preemption",
		Title:            "Worker `LowerPriority` Preempts MultiKueue Workloads & Management Re-Dispatches (Twin of mk11)",
		FeatureFocus:     "Worker `withinClusterQueue: LowerPriority` evicts `2` running MultiKueue workloads for local `p-high` (`worker-01`), propagates remote eviction to Management (`AdmissionCheck=Retry`), and Management re-admits victims afterward",
		SetupSummary:     "Identical to `mk11` except `worker-01` `cq-mk` sets `withinClusterQueue: LowerPriority`.",
		ExpectedBehavior: "At `t=4s`, `worker-01` preempts `2` MultiKueue `p-low` workloads (`InClusterQueue = 2`), admits `w1-local-high-*` immediately (`< 3s` wait), Management detects remote `Evicted=True`, resets `AdmissionCheck=Retry`, and re-admits both victims cleanly (`10/10` complete).",
		ExpectedMetrics: []string{
			"`Worker Evictions (Section 4)`: **`worker-01` `InClusterQueue = 2`** (vs. `0` in `mk11`).",
			"`Per-Worker Wait (Section 3c)`: `worker-01` `p-high` `< 3.0s` (vs. `~12s` in `mk11`).",
			"`Completions`: All `10/10` workloads (`8` MultiKueue + `2` worker-local) complete.",
		},
		MustNotHappen: []string{"Preempted MultiKueue workloads remaining stuck instead of retrying on Management."},
		PairedWith:    "mk11",
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk13() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(2)
	pcs := []PriorityClassDef{{Name: "p-low", Value: 100}, {Name: "p-high", Value: 300}}
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 32, WithinCQ: "Never", PriorityClasses: pcs})
	AddStandardWorkerInfra(wk["worker-01"], WorkerInfraOptions{NumNodes: 4, WithinCQ: "LowerPriority", PriorityClasses: pcs})
	AddStandardWorkerInfra(wk["worker-02"], WorkerInfraOptions{NumNodes: 4, WithinCQ: "Never", PriorityClasses: pcs})
	for i := range 4 {
		AddT0MultiKueueWorkload(m, wk["worker-01"], T0MultiKueueWorkloadOptions{
			Name:         fmt.Sprintf("t0-w1-low-%02d", i),
			RemainingSec: 16.0,
			Nodes:        []int{i},
			Prio:         "p-low",
			PrioVal:      100,
		})
	}
	for j := range 2 {
		AddScheduledWorkflow(wk["worker-01"], ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("w1-local-high-%02d", j),
			ArrivalSec:  3.0,
			DurationSec: common.Float64Ptr(10.0),
			Prio:        "p-high",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk13",
		Slug:             "worker-preempt-2w-evict-t0-and-failover",
		Category:         "3. Worker-Level Preemption",
		Title:            "Worker Preemption of `t0` MultiKueue Workloads With Cross-Worker Failover to `worker-02`",
		FeatureFocus:     "Local `p-high` job on `worker-01` preempts `2` pre-admitted `t0` MultiKueue workloads, triggering Management `AdmissionCheck=Retry` and immediate cross-worker failover onto idle `worker-02`",
		SetupSummary:     "2 workers (`32 TPUs`). `t0`: `worker-01` holds `4` `t0` MultiKueue `p-low (100)` jobs (`remaining=16s`); `worker-02` is idle (`0/16` TPUs). `t=3s`: `worker-01` submits `2` local `p-high (300)` jobs (`10s`).",
		ExpectedBehavior: "`worker-01` preempts `2` `t0-w1-low-*` jobs (`InClusterQueue = 2` on `worker-01`); Management catches the remote eviction and fails both `t0-w1-low-*` jobs over to idle `worker-02`, finishing `6/6` cleanly.",
		ExpectedMetrics: []string{
			"`Worker Evictions (Section 4)`: `worker-01` `InClusterQueue = 2`.",
			"`Dispatch Table`: `worker-02` receives the `2` failed-over `t0` workloads.",
			"`Completions`: All `6/6` complete.",
		},
		MustNotHappen: []string{"Preempted `t0` workload unable to move to `worker-02` because of stale worker `nodeSelector` on Management."},
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk14() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(3)
	pcs := []PriorityClassDef{{Name: "p-borrow", Value: 100}, {Name: "p-local", Value: 150}, {Name: "p-keep", Value: 200}}
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 48, PriorityClasses: pcs})
	w1 := wk["worker-01"]
	cfgNoFS := common.MakeKueueConfiguration(common.KueueConfigOptions{})
	AddWorkerBaseInfra(w1, WorkerInfraOptions{NumNodes: 4, PriorityClasses: pcs, ConfigObj: &cfgNoFS})
	q2 := NodeQuota(2)
	w1.AddInfra(
		MakeCohort("w1-cohort", QuotaSpec{}),
		MakeClusterQueue(ClusterQueueOptions{Name: "cq-mk", Quota: &q2, CohortName: "w1-cohort", ReclaimWithinCohort: "Any"}),
		MakeClusterQueue(ClusterQueueOptions{Name: "cq-local", Quota: &q2, CohortName: "w1-cohort", ReclaimWithinCohort: "Any"}),
		MakeLocalQueue("lq-mk", "cq-mk", ""),
		MakeLocalQueue("lq-local", "cq-local", ""),
	)
	for _, wn := range []string{"worker-02", "worker-03"} {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 4, PriorityClasses: pcs})
	}
	for i := range 2 {
		AddT0MultiKueueWorkload(m, w1, T0MultiKueueWorkloadOptions{
			Name:                fmt.Sprintf("t0-w1-mk-small-%d", i),
			RemainingSec:        16.0,
			Nodes:               []int{i},
			Prio:                "p-keep",
			PrioVal:             200,
			AdmittedBeforeT0Sec: 20.0 - float64(float64(i)*10.0),
		})
	}
	AddT0MultiKueueWorkload(m, w1, T0MultiKueueWorkloadOptions{
		Name:                "t0-w1-mk-borrow-2n",
		RemainingSec:        16.0,
		Nodes:               []int{2, 3},
		Prio:                "p-borrow",
		PrioVal:             100,
		AdmittedBeforeT0Sec: 0.0,
	})
	for j := range 2 {
		AddScheduledWorkflow(w1, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("w1-reclaim-local-%d", j),
			ArrivalSec:  3.0,
			DurationSec: common.Float64Ptr(8.0),
			LQ:          "lq-local",
			CQ:          "cq-local",
			Prio:        "p-local",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk14",
		Slug:             "worker-preempt-3w-cohort-reclaim-on-worker",
		Category:         "3. Worker-Level Preemption",
		Title:            "Worker-Level Cohort Borrow & Reclaim Preempting MultiKueue With Sibling Failover",
		FeatureFocus:     "On `worker-01` (`Configuration` omits `fairSharing` -> Classical Preemption), `cq-mk` (`8` nominal TPUs) borrows `8` nominal TPUs from `cq-local` at `t0`; `cq-local` arrivals deterministically trigger `InCohortReclamation = 1` (`t0-w1-mk-borrow-2n`, lowest priority & newest) and fail it over to `worker-02`/`03`",
		SetupSummary:     "3 workers (`48 TPUs`). `worker-01` sets `Configuration` with `fairSharing` disabled and runs `w1-cohort` (`cq-mk` nominal `8`, `cq-local` nominal `8`, `reclaimWithinCohort: Any`); `t0` MultiKueue jobs fill `16/16` TPUs on `worker-01` (`2` older `p-keep=200` `4-TPU` jobs + `1` newer `p-borrow=100` `8-TPU` `t0-w1-mk-borrow-2n`). At `t=3s`, `2` `4-TPU` `lq-local` (`p-local=150`) jobs arrive on `worker-01`.",
		ExpectedBehavior: "`worker-01` deterministically reclaims `8` TPUs (`InCohortReclamation = 1`) by evicting lowest-priority newest `t0-w1-mk-borrow-2n` (preserving both `t0-w1-mk-small-*`), runs `w1-reclaim-local-*` immediately (`< 2s`), and Management re-dispatches `t0-w1-mk-borrow-2n` onto idle `worker-02`/`03` (`5/5` complete).",
		ExpectedMetrics: []string{
			"`Worker Evictions (Section 4)`: `worker-01` `Total Reclaims = 1` (`InCohortReclamation = 1`).",
			"`Completions`: All `5/5` workloads finish cleanly.",
		},
		MustNotHappen: []string{
			"`cq-local` blocked on `worker-01` while `cq-mk` holds borrowed quota.",
			"`t0-w1-mk-small-*` (`p-keep=200`, older) evicted ahead of `t0-w1-mk-borrow-2n` (`p-borrow=100`, newer).",
		},
		Management:  m,
		Workers:     wk,
		WorkerOrder: order,
	}
}

func mk15() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(3)
	pcs := []PriorityClassDef{{Name: "p-mk", Value: 100}, {Name: "p-local", Value: 200}}
	cfgNoFS := common.MakeKueueConfiguration(common.KueueConfigOptions{})
	cfgFS := common.MakeKueueConfiguration(common.KueueConfigOptions{FairSharingStrategies: FairSharingStrategies})
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 48, PriorityClasses: pcs, ConfigObj: &cfgNoFS})
	w1 := wk["worker-01"]
	AddWorkerBaseInfra(w1, WorkerInfraOptions{NumNodes: 4, PriorityClasses: pcs, ConfigObj: &cfgFS})
	z := ZeroQuota
	w1.AddInfra(
		MakeCohort("w1-fs-cohort", NodeQuota(4)),
		MakeClusterQueue(ClusterQueueOptions{Name: "cq-mk", Quota: &z, CohortName: "w1-fs-cohort", ReclaimWithinCohort: "Any", FairSharingWeight: "1"}),
		MakeClusterQueue(ClusterQueueOptions{Name: "cq-local", Quota: &z, CohortName: "w1-fs-cohort", ReclaimWithinCohort: "Any", FairSharingWeight: "1"}),
		MakeLocalQueue("lq-mk", "cq-mk", ""),
		MakeLocalQueue("lq-local", "cq-local", ""),
	)
	for _, wn := range []string{"worker-02", "worker-03"} {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 4, PriorityClasses: pcs, ConfigObj: &cfgNoFS})
	}
	for i := range 4 {
		AddT0MultiKueueWorkload(m, w1, T0MultiKueueWorkloadOptions{
			Name:         fmt.Sprintf("t0-w1-fs-mk-%d", i),
			RemainingSec: 18.0,
			Nodes:        []int{i},
			Prio:         "p-mk",
			PrioVal:      100,
		})
	}
	for j := range 2 {
		AddScheduledWorkflow(w1, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("w1-fs-local-%d", j),
			ArrivalSec:  3.0,
			DurationSec: common.Float64Ptr(8.0),
			LQ:          "lq-local",
			CQ:          "cq-local",
			Prio:        "p-local",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk15",
		Slug:             "worker-preempt-3w-worker-fair-sharing",
		Category:         "3. Worker-Level Preemption",
		Title:            "Worker-Level Preemption-Based Fair Sharing (`50/50`) Rebalancing MultiKueue vs. Local Queues",
		FeatureFocus:     "Per-chamber `Configuration.fairSharing` enabled specifically on `worker-01` (and explicitly disabled on `management`, `worker-02`, and `worker-03`) evicts `2` `t0` MultiKueue workloads for `2` local `cq-local` challengers (`FairSharing = 2` on `worker-01`), failing evicted jobs over to `worker-02`/`03`",
		SetupSummary:     "3 workers (`48 TPUs`). `management`, `worker-02`, and `worker-03` explicitly disable `fairSharing` via `Configuration`; ONLY `worker-01` enables `fairSharing` across `w1-fs-cohort` (`cq-mk` weight `1`, `cq-local` weight `1`). `t0`: `4` MultiKueue workloads (`16/16` TPUs) occupy `worker-01`; `worker-02`/`03` are idle. `t=3s`: `2` `4-TPU` `lq-local` jobs arrive on `worker-01`.",
		ExpectedBehavior: "`worker-01` Fair Sharing evicts `2` MultiKueue `t0` workloads (`FairSharing = 2` on `worker-01`), admitting `w1-fs-local-*` `< 3s` while Management immediately fails those `2` jobs over to `worker-02`/`03` (`6/6` finish).",
		ExpectedMetrics: []string{
			"`Worker Evictions (Section 4)`: `worker-01` `Total Evictions = 2` (`FairSharing = 2`).",
			"`Completions`: `6/6` finish (`2` local on `worker-01` + `2` `t0` stayed on `worker-01` + `2` failed over to `worker-02`/`03`).",
		},
		MustNotHappen: []string{"Per-worker `Configuration.fairSharing` ignored by chamber deployer."},
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

// BuildCore15Scenarios builds deterministic MultiKueue scenarios mk01 through mk15.
func BuildCore15Scenarios() []*MultiKueueScenarioSpec {
	return []*MultiKueueScenarioSpec{
		mk01(), mk02(), mk03(), mk04(), mk05(),
		mk06(), mk07(), mk08(), mk09(), mk10(),
		mk11(), mk12(), mk13(), mk14(), mk15(),
	}
}
