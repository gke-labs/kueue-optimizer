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
// CATEGORY 6 (mk24 - mk26): Fair Sharing at Management & Fleet Level
// =============================================================================

func buildMgrFSTwin(enableFS bool) (*ClusterEvents, map[string]*ClusterEvents, []string) {
	m, wk, order := NewClusters(2)
	pcs := []PriorityClassDef{{Name: "p-greedy", Value: 200}, {Name: "p-victim", Value: 300}}
	var strategies []string
	if enableFS {
		strategies = FairSharingStrategies
	}
	cfg := common.MakeKueueConfiguration(common.KueueConfigOptions{FairSharingStrategies: strategies})
	AddManagerBaseInfra(m, order, ManagerInfraOptions{PriorityClasses: pcs, ConfigObj: &cfg})
	z := ZeroQuota
	m.AddInfra(
		MakeCohort("mgr-fs-cohort", QuotaSpec{TPU: 32, CPU: 256, MemGi: 1024}),
		MakeClusterQueue(ClusterQueueOptions{
			Name:                "cq-greedy",
			Quota:               &z,
			CohortName:          "mgr-fs-cohort",
			ReclaimWithinCohort: "Any",
			FairSharingWeight:   "1",
			AdmissionChecks:     []string{DefaultACName},
		}),
		MakeClusterQueue(ClusterQueueOptions{
			Name:                "cq-victim",
			Quota:               &z,
			CohortName:          "mgr-fs-cohort",
			ReclaimWithinCohort: "Any",
			FairSharingWeight:   "1",
			AdmissionChecks:     []string{DefaultACName},
		}),
		MakeLocalQueue("lq-greedy", "cq-greedy", ""),
		MakeLocalQueue("lq-victim", "cq-victim", ""),
	)
	for _, wn := range order {
		w := wk[wn]
		AddWorkerBaseInfra(w, WorkerInfraOptions{NumNodes: 4, PriorityClasses: pcs})
		w.AddInfra(
			MakeCohort("wrk-fs-cohort", NodeQuota(4)),
			MakeClusterQueue(ClusterQueueOptions{Name: "cq-greedy", Quota: &z, CohortName: "wrk-fs-cohort"}),
			MakeClusterQueue(ClusterQueueOptions{Name: "cq-victim", Quota: &z, CohortName: "wrk-fs-cohort"}),
			MakeLocalQueue("lq-greedy", "cq-greedy", ""),
			MakeLocalQueue("lq-victim", "cq-victim", ""),
		)
	}
	for idx := range 8 {
		wIdx, nIdx := idx/4, idx%4
		AddT0MultiKueueWorkload(m, wk[order[wIdx]], T0MultiKueueWorkloadOptions{
			Name:         fmt.Sprintf("init-greedy-%02d", idx),
			RemainingSec: 18.0,
			LQ:           "lq-greedy",
			CQ:           "cq-greedy",
			Nodes:        []int{nIdx},
			Prio:         "p-greedy",
			PrioVal:      200,
		})
	}
	for j := range 4 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("arr-victim-%02d", j),
			ArrivalSec:  3.0,
			DurationSec: common.Float64Ptr(8.0),
			LQ:          "lq-victim",
			CQ:          "cq-victim",
			Prio:        "p-victim",
		})
	}
	return m, wk, order
}

func mk24() *MultiKueueScenarioSpec {
	m, wk, order := buildMgrFSTwin(false)
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk24",
		Slug:             "fairshare-2w-disabled-monopolization-control",
		Category:         "6. Fair Sharing at Management & Fleet Level",
		Title:            "Management Fair Sharing Disabled Control (`nominalQuota: 0` Classical Preemption — Twin of mk25)",
		FeatureFocus:     "Management `Configuration` omits `fairSharing`: under Classical Preemption with `nominalQuota: 0`, greedy `t0` monopolizer holds `32/32` fleet TPUs while `cq-victim` starves `~15s` (`0` evictions)",
		SetupSummary:     "2 workers (`32 TPUs`), Cohort `mgr-fs-cohort (32 TPUs)`, `cq-greedy (nominal: 0)` and `cq-victim (nominal: 0)`. At `t0`, `cq-greedy` holds all `32/32` TPUs (`18s` remaining). At `t=3s`, `cq-victim` submits `4` `4-TPU` jobs (`8s`).",
		ExpectedBehavior: "Because global Fair Sharing is disabled and `cq-victim` has `nominalQuota: 0`, Classical Preemption issues `0` evictions; `cq-victim` waits `~15s` until `t=18s` (`12/12` complete).",
		ExpectedMetrics: []string{
			"`Management Evictions (4b)`: Strictly **`0`**.",
			"`Manager Wait Time`: `p-victim` waits `~14s–17s`.",
		},
		MustNotHappen: []string{"Any `FairSharing` eviction when `fairSharing` is omitted in Management `Configuration`."},
		PairedWith:    "mk25",
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk25() *MultiKueueScenarioSpec {
	m, wk, order := buildMgrFSTwin(true)
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk25",
		Slug:             "fairshare-2w-pbs-50-50-rebalance",
		Category:         "6. Fair Sharing at Management & Fleet Level",
		Title:            "Management Preemption-Based Fair Sharing `50/50` Fleet Rebalance Across 2 Workers (Twin of mk24)",
		FeatureFocus:     "Management `Configuration.fairSharing` rebalances `32` fleet TPUs `50/50` at `t=3s` by evicting `4` greedy `t0` MultiKueue workloads across the `2` workers (`FairSharing = 4`)",
		SetupSummary:     "Identical cluster, `t0` MultiKueue greedy monopolization (`32/32` TPUs), and `cq-victim` arrivals as `mk24`, with Management `Configuration` enabling `fairSharing`.",
		ExpectedBehavior: "At `t=3s`, Management Kueue triggers **`4` `FairSharing` preemptions** against `cq-greedy` `t0` workloads across `worker-01`/`worker-02`, admits all `4` `cq-victim` jobs immediately (`< 3s` wait -> `50/50` share = `16/16` TPUs), and re-admits the `4` evicted `cq-greedy` jobs once `cq-victim` completes (`12/12` complete).",
		ExpectedMetrics: []string{
			"`Management Evictions (4b)`: **`4` `FairSharing` preemptions** (vs. `0` in `mk24`).",
			"`Manager Wait Time`: `p-victim` drops from `~15s` (`mk24`) to **`< 3.0s`**.",
		},
		MustNotHappen: []string{"`cq-victim` starving behind `cq-greedy` `t0` workloads."},
		PairedWith:    "mk24",
		Management:    m,
		Workers:       wk,
		WorkerOrder:   order,
	}
}

func mk26() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(3)
	pcs := []PriorityClassDef{{Name: "p-silver", Value: 100}, {Name: "p-gold-a", Value: 200}, {Name: "p-gold-b", Value: 200}}
	cfg := common.MakeKueueConfiguration(common.KueueConfigOptions{
		FairSharingStrategies: FairSharingStrategies,
		AdmissionFairSharing: common.Obj(
			common.K("usageHalfLifeTime", "20s"),
			common.K("usageSamplingInterval", "1s"),
			common.K("resourceWeights", common.Obj(
				common.K("cpu", 0),
				common.K("memory", 0),
				common.K("google.com/tpu", 1),
			)),
		),
	})
	AddManagerBaseInfra(m, order, ManagerInfraOptions{PriorityClasses: pcs, ConfigObj: &cfg})
	z := ZeroQuota
	m.AddInfra(
		MakeCohort("mgr-3to1", NodeQuota(12)),
		MakeClusterQueue(ClusterQueueOptions{
			Name:                "cq-gold",
			Quota:               &z,
			CohortName:          "mgr-3to1",
			ReclaimWithinCohort: "Any",
			FairSharingWeight:   "3",
			AdmissionChecks:     []string{DefaultACName},
			AdmissionMode:       "UsageBasedAdmissionFairSharing",
		}),
		MakeClusterQueue(ClusterQueueOptions{
			Name:                "cq-silver",
			Quota:               &z,
			CohortName:          "mgr-3to1",
			ReclaimWithinCohort: "Any",
			FairSharingWeight:   "1",
			AdmissionChecks:     []string{DefaultACName},
		}),
		MakeLocalQueue("lq-gold-a", "cq-gold", "1"),
		MakeLocalQueue("lq-gold-b", "cq-gold", "1"),
		MakeLocalQueue("lq-silver", "cq-silver", ""),
	)
	for _, wn := range order {
		w := wk[wn]
		AddWorkerBaseInfra(w, WorkerInfraOptions{NumNodes: 4, PriorityClasses: pcs})
		w.AddInfra(
			MakeCohort("wrk-3to1", NodeQuota(4)),
			MakeClusterQueue(ClusterQueueOptions{Name: "cq-gold", Quota: &z, CohortName: "wrk-3to1"}),
			MakeClusterQueue(ClusterQueueOptions{Name: "cq-silver", Quota: &z, CohortName: "wrk-3to1"}),
			MakeLocalQueue("lq-gold-a", "cq-gold", ""),
			MakeLocalQueue("lq-gold-b", "cq-gold", ""),
			MakeLocalQueue("lq-silver", "cq-silver", ""),
		)
	}
	for idx := range 12 {
		wIdx, nIdx := idx/4, idx%4
		AddT0MultiKueueWorkload(m, wk[order[wIdx]], T0MultiKueueWorkloadOptions{
			Name:         fmt.Sprintf("init-silver-%02d", idx),
			RemainingSec: 28.0,
			LQ:           "lq-silver",
			CQ:           "cq-silver",
			Nodes:        []int{nIdx},
			Prio:         "p-silver",
			PrioVal:      100,
		})
	}
	for j := range 18 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("arr-gold-a-%02d", j),
			ArrivalSec:  2.0,
			DurationSec: common.Float64Ptr(8.0),
			LQ:          "lq-gold-a",
			CQ:          "cq-gold",
			Prio:        "p-gold-a",
		})
	}
	for j := range 4 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("arr-gold-b-%02d", j),
			ArrivalSec:  5.0,
			DurationSec: common.Float64Ptr(8.0),
			LQ:          "lq-gold-b",
			CQ:          "cq-gold",
			Prio:        "p-gold-b",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk26",
		Slug:             "fairshare-3w-asymmetric-3to1-and-afs",
		Category:         "6. Fair Sharing at Management & Fleet Level",
		Title:            "Management `3:1` Asymmetric Fair Sharing + `AdmissionFairSharing` Across 3 Workers",
		FeatureFocus:     "Combines `fairSharing.weight: 3 vs 1` (`cq-gold` claims `36/48 = 75%` fleet share by evicting `9` of `12` `cq-silver` `t0` workloads) with active `UsageBasedAdmissionFairSharing` queueing competition (`lq-gold-b` overtakes `lq-gold-a`'s older backlog in Wave 2)",
		SetupSummary:     "3 workers (`48 TPUs`). Management `Configuration` enables `fairSharing` and `admissionFairSharing` (`20s` half-life, `1s` sampling, TPU weight `1`). `cq-gold (weight: 3)` uses `UsageBasedAdmissionFairSharing` across `lq-gold-a` / `lq-gold-b` (equal weight `1`, equal priority `200`); `cq-silver (weight: 1)` starts with `12/12` `t0` workloads (`48 TPUs`, `28s`). At `t=2s`, `lq-gold-a` submits `18` `4-TPU` (`8s`) jobs (`9` run in Wave 1, `9` queue); at `t=5s`, `lq-gold-b` submits `4` `4-TPU` (`8s`) jobs.",
		ExpectedBehavior: "Management `FairSharing` evicts **`9` of `12`** `cq-silver` `t0` workloads (`9` `FairSharing` evictions), giving `cq-gold` `36/48` TPUs (`75%`) in Wave 1 while `lq-gold-a` accumulates AFS usage. When Wave 1 finishes (`~t=10s` trace time / `~8s` wall after default `+2s` `--skip-initial-offset` jump), `UsageBasedAdmissionFairSharing` prioritizes zero-usage `lq-gold-b` ahead of `lq-gold-a`'s `9` older queued jobs, running all `4` `lq-gold-b` jobs in Wave 2 (`wait ≈ 5s–8s` vs. `lq-gold-a`'s Wave 3 tail `~16s`), and all `34/34` workloads finish cleanly.",
		ExpectedMetrics: []string{
			"`Management Evictions (4b)`: **`9` `FairSharing` preemptions** (`3:1` asymmetric DRS split across `48` TPUs).",
			"`Manager Admission Wait (3d)`: `p-gold-b` (`lq-gold-b`, `t=5s`) overtakes `lq-gold-a`'s Wave-3 tail (`p-gold-b` `P90 < p-gold-a` `P90`, and `kueue_local_queue_admission_fair_sharing_usage` emitted for `lq-gold-a`).",
			"`Completions`: `34/34` finish (`12` `cq-silver` + `18` `lq-gold-a` + `4` `lq-gold-b`).",
		},
		MustNotHappen: []string{
			"`cq-gold` restricted to `50%` (`6` jobs) instead of `75%` (`9` jobs), or `Configuration.admissionFairSharing` rejected on chamber startup.",
			"`lq-gold-b` pushed strictly behind all `9` queued `lq-gold-a` jobs into Wave 3 (`p-gold-b` `P50 > 12s`, which would indicate FIFO fallback instead of AFS).",
		},
		Management:  m,
		Workers:     wk,
		WorkerOrder: order,
	}
}

// =============================================================================
// CATEGORY 7 (mk27 - mk30): Worker Outages, Accelerated WFPR, & Scraper Stress
// =============================================================================

func mk27() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(3)
	pcs := []PriorityClassDef{{Name: "p-std", Value: 100}}
	cfg := common.MakeKueueConfiguration(common.KueueConfigOptions{
		MultiKueue: common.Obj(
			common.K("workerLostTimeout", "20s"),
			common.K("gcInterval", "4s"),
		),
	})
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 48, PriorityClasses: pcs, ConfigObj: &cfg})
	for _, wn := range order {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{NumNodes: 4, PriorityClasses: pcs})
	}
	for i := range 4 {
		AddT0MultiKueueWorkload(m, wk["worker-01"], T0MultiKueueWorkloadOptions{
			Name:         fmt.Sprintf("init-w1-%02d", i),
			RemainingSec: 48.0,
			ObjectKind:   "Pod",
			Nodes:        []int{i},
			Prio:         "p-std",
			PrioVal:      100,
		})
	}
	for i := range 2 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:        fmt.Sprintf("arr-ok-%02d", i),
			ArrivalSec:  1.0,
			DurationSec: common.Float64Ptr(8.0),
			Prio:        "p-std",
		})
	}
	m.AddInfraAt(4.0, "Update", MakeMultiKueueCluster("worker-01", common.BoolPtr(true)))
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk27",
		Slug:             "failure-3w-total-worker-outage-failover",
		Category:         "7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper",
		Title:            "Total Worker Cluster Failure (`workerLostTimeout`) Eviction & MultiKueue Failover (3 Workers)",
		FeatureFocus:     "Total worker outage (`kwok-kube-apiserver` scaled to `0` on `worker-01`) triggers Management `MultiKueueCluster Active=False`, `workerLostTimeout` eviction (`AdmissionCheck`), and automatic failover of all `4` running `t0` `Pod` workloads (`MultiKueueLocalStatusResetter`) onto `worker-02`/`worker-03`",
		CmdFlags:         "--speedup 4 --no-skip-initial-offset",
		SetupSummary:     "3 workers (`4n × 4 TPU` each = `48 TPUs`). Management `Configuration.multiKueue: {workerLostTimeout: 20s, gcInterval: 4s}` (`5s` / `1s` wall at `--speedup 4 --no-skip-initial-offset`). At `t0`, `4` `t0` MultiKueue standalone `Pod` workloads (`remaining=48s` / `12s` wall) run on `worker-01`; `2` peer `JobSet`s arrive at `t=1s` (`0.25s` wall, `8s` / `2s` wall). At `t=4s` (`1s` wall), `worker-01` suffers a total API-server outage.",
		ExpectedBehavior: "`worker-01` loses its API server at `wall=1s`. Management marks `worker-01` `Active=False (ClientConnectionFailed)`, waits `workerLostTimeout=5s` wall, evicts all `4` `worker-01` `Workload`s (`reason: AdmissionCheck`, `Admitting remote lost`), resets Management `Pod` status, and fails them over onto healthy `worker-02`/`worker-03` (`6/6` total finish cleanly). Note on GKE Dataplane V2: scaling `worker-01`'s `kwok-kube-apiserver` to `0` leaves a 0-endpoint `ClusterIP` that stalls Management's MultiKueue client TCP/watch connections for a `~45s` network floor before `ClientConnectionFailed` triggers (extending failover to `~48s` and `Eval Window` to `~60s` despite `workerLostTimeout=5s`).",
		ExpectedMetrics: []string{
			"`Management Evictions (4b)`: **`4` `AdmissionCheck` evictions** when `worker-01` outage exceeds `workerLostTimeout` (note `~45s` GKE Dataplane V2 0-endpoint `ClusterIP` stall floor before failover fires).",
			"`Fleet Saturation (Section 5)`: Uses pre-outage `worker-01` node snapshot fallback without crashing.",
			"`Completions`: All `6/6` finish cleanly on `worker-02`/`worker-03`.",
		},
		MustNotHappen: []string{
			"Testrunner hanging indefinitely on dead `worker-01` API server or crashing during `kueue-optimizer multikueue-metrics`.",
			"`worker-01` workloads orphaned forever instead of failing over after `workerLostTimeout`.",
		},
		Management:  m,
		Workers:     wk,
		WorkerOrder: order,
	}
}

func mk28() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(3)
	pcs := []PriorityClassDef{{Name: "p-std", Value: 100}}
	cfgMgr := common.MakeKueueConfiguration(common.KueueConfigOptions{
		FeatureGates: common.Obj(common.K("TASFailedNodeReplacement", true)),
	})
	cfgWrk := common.MakeKueueConfiguration(common.KueueConfigOptions{
		WaitForPodsReady: common.Obj(
			common.K("enable", true),
			common.K("timeout", "96s"),
			common.K("recoveryTimeout", "72s"),
			common.K("blockAdmission", false),
			common.K("requeuingStrategy", common.Obj(
				common.K("timestamp", "Eviction"),
				common.K("backoffLimitCount", 3),
				common.K("backoffBaseSeconds", 2),
				common.K("backoffMaxSeconds", 4),
			)),
		),
		FeatureGates: common.Obj(
			common.K("TASFailedNodeReplacement", true),
			common.K("TASFailedNodeReplacementFailFast", false),
		),
	})
	AddStandardManagerInfra(m, order, ManagerInfraOptions{
		TPUQuota:        48,
		WithTopology:    true,
		PriorityClasses: pcs,
		ConfigObj:       &cfgMgr,
	})
	for _, wn := range order {
		AddStandardWorkerInfra(wk[wn], WorkerInfraOptions{
			NumNodes:        4,
			WithTopology:    true,
			PriorityClasses: pcs,
			ConfigObj:       &cfgWrk,
		})
	}
	AddT0MultiKueueWorkload(m, wk["worker-01"], T0MultiKueueWorkloadOptions{
		Name:             "js-failover-w1",
		RemainingSec:     104.0,
		Nodes:            []int{0, 1, 2, 3},
		Prio:             "p-std",
		PrioVal:          100,
		TASRequiredLevel: RackLevel,
	})
	AddT0MultiKueueWorkload(m, wk["worker-02"], T0MultiKueueWorkloadOptions{
		Name:             "js-hotswap-w2",
		RemainingSec:     104.0,
		Nodes:            []int{0, 1, 2},
		Prio:             "p-std",
		PrioVal:          100,
		TASRequiredLevel: RackLevel,
	})
	for _, wn := range []string{"worker-01", "worker-02"} {
		AddNodeFailure(wk[wn], 0, NodeFailureOptions{
			OffsetSec:   4.0,
			TaintKey:    "node.kubernetes.io/unreachable",
			TaintEffect: "NoExecute",
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk28",
		Slug:             "failure-3w-node-failure-accelerated-wfpr-tas",
		Category:         "7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper",
		Title:            "Worker Node Failure: Accelerated `waitForPodsReady.recoveryTimeout` Failover vs. In-Place TAS Hot-Swap",
		FeatureFocus:     "Simultaneous node failures on `worker-01` (no spare -> accelerated `recoveryTimeout` triggers `PodsReadyTimeout` eviction + MultiKueue failover to `worker-03`) and `worker-02` (spare node `w02-node-03` hot-swaps TAS pod inside `18s` wall `recoveryTimeout` with `0` evictions)",
		CmdFlags:         "--speedup 4 --no-skip-initial-offset",
		SetupSummary:     "3 TAS workers (`4n × 4 TPU` each = `1` rack/worker). Workers configure `waitForPodsReady: {timeout: 96s, recoveryTimeout: 72s}` (`24s / 18s` wall at `--speedup 4 --no-skip-initial-offset`, leaving `8s` headroom above Kubernetes `batch/v1` `Job`'s unscaled `10s` pod-failure backoff) + `TASFailedNodeReplacement: true`, `TASFailedNodeReplacementFailFast: false`. `t0` (`remaining=104s` / `26s` wall): `js-failover-w1` (`4` pods) fills `worker-01`; `js-hotswap-w2` (`3` pods) leaves `w02-node-03` spare on `worker-02`; `worker-03` is idle. At `t=4s` (`1s` wall), `w01-node-00` and `w02-node-00` fail (`NoExecute`).",
		ExpectedBehavior: "`worker-02` hot-swaps `js-hotswap-w2` onto `w02-node-03` in place after `Job` backoff (`~10s–12s` < `18s` `recoveryTimeout`, `0` `worker-02` evictions). `worker-01` has `0` spares, so accelerated `recoveryTimeout` (`18s` wall, firing at `~19s` wall well before `26s` `t0` expiry) evicts `js-failover-w1` (`PodsReadyTimeout`), Management resets `AdmissionCheck=Retry`, and fails `js-failover-w1` over to `worker-03` (`2/2` complete).",
		ExpectedMetrics: []string{
			"`Worker Evictions (Section 4)`: `worker-01` records **`1` `PodsReadyTimeout` eviction** while `worker-02` records **`0` evictions**.",
			"`Completions`: Both `js-failover-w1` (on `worker-03`) and `js-hotswap-w2` (on `worker-02`) finish cleanly.",
		},
		MustNotHappen: []string{
			"`js-failover-w1` hanging indefinitely on degraded `worker-01` instead of triggering `recoveryTimeout` failover.",
			"`js-hotswap-w2` unnecessarily evicted on `worker-02` despite healthy spare `w02-node-03`.",
		},
		Management:  m,
		Workers:     wk,
		WorkerOrder: order,
	}
}

func mk29() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(2)
	pcs := []PriorityClassDef{{Name: "p-std", Value: 100}}
	cfgMgr := common.MakeKueueConfiguration(common.KueueConfigOptions{
		WaitForPodsReady: common.Obj(
			common.K("enable", true),
			common.K("timeout", "28s"),
			common.K("blockAdmission", true),
			common.K("requeuingStrategy", common.Obj(
				common.K("timestamp", "Eviction"),
				common.K("backoffLimitCount", 1),
				common.K("backoffBaseSeconds", 2),
				common.K("backoffMaxSeconds", 4),
			)),
		),
	})
	cfgWrk := common.MakeKueueConfiguration(common.KueueConfigOptions{
		WaitForPodsReady: common.Obj(
			common.K("enable", true),
			common.K("timeout", "40s"),
			common.K("recoveryTimeout", "12s"),
			common.K("blockAdmission", false),
		),
	})
	AddStandardManagerInfra(m, order, ManagerInfraOptions{TPUQuota: 40, PriorityClasses: pcs, ConfigObj: &cfgMgr})
	AddStandardWorkerInfra(wk["worker-01"], WorkerInfraOptions{NumNodes: 4, PriorityClasses: pcs, ConfigObj: &cfgWrk})
	AddStandardWorkerInfra(wk["worker-02"], WorkerInfraOptions{NumNodes: 6, PriorityClasses: pcs, ConfigObj: &cfgWrk})
	AddT0MultiKueueWorkload(m, wk["worker-01"], T0MultiKueueWorkloadOptions{
		Name:         "init-w1-taint-victim",
		RemainingSec: 32.0,
		Nodes:        []int{0, 1, 2, 3},
		Prio:         "p-std",
		PrioVal:      100,
	})
	AddScheduledWorkflow(m, ScheduledWorkflowOptions{
		Name:              "js-stuck-never-ready",
		ArrivalSec:        0.0,
		NumPods:           4,
		Prio:              "p-std",
		NeverReady:        true,
		TrueDurationSec:   common.Float64Ptr(24.0),
		PartialTimeoutSec: common.Float64Ptr(12.0),
	})
	AddNodeFailure(wk["worker-01"], 0, NodeFailureOptions{
		OffsetSec:    4.0,
		TaintKey:     "node.kubernetes.io/unreachable",
		TaintEffect:  "NoExecute",
		MarkNotReady: common.BoolPtr(false),
	})
	q3 := NodeQuota(3)
	wk["worker-01"].AddInfraAt(4.0, "Update", MakeClusterQueue(ClusterQueueOptions{Name: DefaultCQ, Quota: &q3}))
	AddScheduledWorkflow(m, ScheduledWorkflowOptions{
		Name:        "js-healthy-after",
		ArrivalSec:  8.0,
		DurationSec: common.Float64Ptr(8.0),
		NumPods:     2,
		Prio:        "p-std",
	})
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk29",
		Slug:             "failure-2w-stuck-pods-and-node-taint-wfpr",
		Category:         "7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper",
		Title:            "Stuck `pod-never-ready` + Node `NoExecute` Taint Triggering Accelerated `waitForPodsReady`",
		FeatureFocus:     "Exercises accelerated `waitForPodsReady` across both layers: taint-only `NoExecute` (`TaintManagerEviction`) triggers `worker-01` `recoveryTimeout` (`3s` wall) to fail over `init-w1-taint-victim` while Management `timeout` (`7s` wall, `backoffLimitCount: 1`, `blockAdmission: true`) evicts & deactivates `js-stuck-never-ready`",
		CmdFlags:         "--speedup 4",
		SetupSummary:     "2 workers (`worker-01`: `4n`, `worker-02`: `6n`, `4 TPU` per node = `40 TPUs`). Management `waitForPodsReady`: `timeout=28s` (`7s` wall at `4x`), `blockAdmission=true`, `backoffLimitCount=1`. Workers: `recoveryTimeout=12s` (`3s` wall). `t0`: `init-w1-taint-victim` (`remaining=32s` / `8s` wall) fills `worker-01`; `t=0s`: `js-stuck-never-ready` (`16 TPUs`, `pod-never-ready: true`) lands on `worker-02`; `t=4s` (`1s` wall): `w01-node-00` gets a taint-only `NoExecute` update (`Ready=True`, exercising `TaintManagerEviction`) and `worker-01`'s ClusterQueue quota drops to `3` nodes (`12 TPUs`); `t=8s`: `js-healthy-after` (`8 TPUs`) arrives.",
		ExpectedBehavior: "`worker-01` evicts `init-w1-taint-victim` via `TaintManagerEviction` + `recoveryTimeout` (`~4s` wall). At `~7s` wall, Management `waitForPodsReady.timeout` evicts `js-stuck-never-ready` (attempt 1, entering requeue backoff), lifting `blockAdmission` and freeing `worker-02`. `init-w1-taint-victim` (`16 TPUs`) no longer fits `worker-01`'s reduced quota so it fails over to `worker-02` alongside `js-healthy-after` (both complete cleanly with `7s` timeout + `backoffLimitCount=1` headroom), and `js-stuck-never-ready` is deactivated on its second `PodsReadyTimeout` (`workloads finished = 3` including deactivated `js-stuck-never-ready`).",
		ExpectedMetrics: []string{
			"`Management & Worker Evictions`: `1` `PodsReadyTimeout` on `worker-01` (`recoveryTimeout`), plus `3` Management evictions: `1` `PodsReadyTimeout` (attempt 1 of `js-stuck-never-ready`), `1` `AdmissionCheck` (failover of `init-w1-taint-victim`), and exactly `1` `Deactivated` (attempt 2 of `js-stuck-never-ready` after `backoffLimitCount=1`).",
			"`Completions`: `init-w1-taint-victim` completes on `worker-02` and `js-healthy-after` completes on either worker (`2` worker completions).",
		},
		MustNotHappen: []string{
			"`js-stuck-never-ready` looping forever or permanently blocking `js-healthy-after`.",
			"`init-w1-taint-victim` being re-dispatched to degraded `worker-01` or deactivated (`Deactivated` evictions on Management `> 1`).",
		},
		Management:  m,
		Workers:     wk,
		WorkerOrder: order,
	}
}

func mk30() *MultiKueueScenarioSpec {
	m, wk, order := NewClusters(4)
	pcs := []PriorityClassDef{{Name: "p-gold", Value: 400}, {Name: "p-silver", Value: 200}, {Name: "p-bronze", Value: 100}}
	wfpr := common.Obj(
		common.K("enable", true),
		common.K("timeout", "64s"),
		common.K("recoveryTimeout", "40s"),
		common.K("blockAdmission", false),
		common.K("requeuingStrategy", common.Obj(
			common.K("timestamp", "Eviction"),
			common.K("backoffLimitCount", 3),
			common.K("backoffBaseSeconds", 2),
			common.K("backoffMaxSeconds", 4),
		)),
	)
	fgs := common.Obj(
		common.K("TASFailedNodeReplacement", true),
		common.K("TASFailedNodeReplacementFailFast", false),
	)
	cfgMgr := common.MakeKueueConfiguration(common.KueueConfigOptions{
		FairSharingStrategies: FairSharingStrategies,
		WaitForPodsReady:      wfpr,
		FeatureGates:          fgs,
	})
	cfgWrk := common.MakeKueueConfiguration(common.KueueConfigOptions{
		WaitForPodsReady: wfpr,
		FeatureGates:     fgs,
	})
	AddManagerBaseInfra(m, order, ManagerInfraOptions{WithTopology: true, PriorityClasses: pcs, ConfigObj: &cfgMgr})
	q8 := NodeQuota(8)
	m.AddInfra(
		MakeCohort("mgr-full", QuotaSpec{}),
		MakeClusterQueue(ClusterQueueOptions{
			Name:                "cq-gold",
			Quota:               &q8,
			CohortName:          "mgr-full",
			WithinCQ:            "LowerPriority",
			ReclaimWithinCohort: "Any",
			FairSharingWeight:   "2",
			AdmissionChecks:     []string{DefaultACName},
		}),
		MakeClusterQueue(ClusterQueueOptions{
			Name:                "cq-silver",
			Quota:               &q8,
			CohortName:          "mgr-full",
			WithinCQ:            "LowerPriority",
			ReclaimWithinCohort: "Any",
			FairSharingWeight:   "1",
			AdmissionChecks:     []string{DefaultACName},
		}),
		MakeLocalQueue("lq-gold", "cq-gold", ""),
		MakeLocalQueue("lq-silver", "cq-silver", ""),
	)
	q2 := NodeQuota(2)
	for _, wn := range order {
		w := wk[wn]
		AddWorkerBaseInfra(w, WorkerInfraOptions{NumNodes: 4, WithTopology: true, PriorityClasses: pcs, ConfigObj: &cfgWrk})
		w.AddInfra(
			MakeCohort("wrk-full", QuotaSpec{}),
			MakeClusterQueue(ClusterQueueOptions{Name: "cq-gold", Quota: &q2, CohortName: "wrk-full", WithinCQ: "LowerPriority"}),
			MakeClusterQueue(ClusterQueueOptions{Name: "cq-silver", Quota: &q2, CohortName: "wrk-full", WithinCQ: "LowerPriority"}),
			MakeLocalQueue("lq-gold", "cq-gold", ""),
			MakeLocalQueue("lq-silver", "cq-silver", ""),
		)
	}
	AddT0MultiKueueWorkload(m, wk["worker-01"], T0MultiKueueWorkloadOptions{
		Name:             "t0-w1-tas",
		RemainingSec:     60.0,
		LQ:               "lq-silver",
		CQ:               "cq-silver",
		Nodes:            []int{0, 1, 2},
		Prio:             "p-silver",
		PrioVal:          200,
		TASRequiredLevel: RackLevel,
	})
	for _, wn := range []string{"worker-02", "worker-03", "worker-04"} {
		w := wk[wn]
		AddT0MultiKueueWorkload(m, w, T0MultiKueueWorkloadOptions{
			Name:             fmt.Sprintf("t0-%s-full", w.ShortName()),
			RemainingSec:     60.0,
			LQ:               "lq-silver",
			CQ:               "cq-silver",
			Nodes:            []int{0, 1, 2, 3},
			Prio:             "p-bronze",
			PrioVal:          100,
			TASRequiredLevel: RackLevel,
		})
	}
	AddNodeFailure(wk["worker-01"], 0, NodeFailureOptions{
		OffsetSec:   4.0,
		TaintKey:    "node.kubernetes.io/not-ready",
		TaintEffect: "NoSchedule",
	})
	for i := range 2 {
		AddScheduledWorkflow(m, ScheduledWorkflowOptions{
			Name:             fmt.Sprintf("arr-gold-%d", i),
			ArrivalSec:       40.0,
			DurationSec:      common.Float64Ptr(8.0),
			LQ:               "lq-gold",
			CQ:               "cq-gold",
			NumPods:          4,
			Prio:             "p-gold",
			TASRequiredLevel: RackLevel,
		})
	}
	return &MultiKueueScenarioSpec{
		ScenarioID:       "mk30",
		Slug:             "fullstack-4w-scraper-hash-and-failures",
		Category:         "7. Worker Failures, Accelerated `waitForPodsReady`, & Scraper",
		Title:            "Full-Stack 4-Worker MultiKueue Stress + Live `cluster-scraper` (`--hash-names` & Plain)",
		FeatureFocus:     "End-to-end integration test combining `t0` MultiKueue TAS state, `Configuration` (`fairSharing`, `waitForPodsReady`, `TASFailedNodeReplacement`), `worker-01` TAS spare hot-swap (`0` worker evictions), Management Cohort/FairSharing preemption (`2` `p-bronze` victims), and live `5`-chamber `cluster-scraper` plain & `--scrape-hash-names` capture",
		CmdFlags:         "--speedup 2 --no-skip-initial-offset --scrape-output-dir /tmp/mk30-scrape --scrape-hash-names",
		SetupSummary:     "4 TAS workers (`4n × 4 TPU` each = `64 TPUs`). `waitForPodsReady`: `timeout=64s`, `recoveryTimeout=40s` (`32s / 20s` wall at `--speedup 2 --no-skip-initial-offset`, `10s` headroom above `Job` backoff). `t0` (`remaining=60s` / `30s` wall): `t0-w1-tas` (`p-silver=200`, `3` pods, leaving `w01-node-03` spare) + `3` `p-bronze=100` `4`-pod jobs on `worker-02..04` (`60/64` TPUs in `cq-silver`). At `t=4s` (`2s` wall), `w01-node-00` fails and hot-swaps onto `w01-node-03` (`~12s` wall). At `t=40s` (`20s` wall), `2` `4`-pod `cq-gold` `JobSet`s (`32 TPUs`, `p-gold=400`) preempt `2` `p-bronze` `cq-silver` workloads on healthy workers via Management Cohort/FairSharing.",
		ExpectedBehavior: "All `6/6` workloads finish cleanly (`worker-01` hot-swaps `t0-w1-tas` with `0` worker evictions and is protected by `p-silver > p-bronze`; Management triggers `2` Cohort/FairSharing preemptions against `p-bronze` jobs when `arr-gold-*` arrive at `t=40s`); `5` `cluster-scraper` streams (`management` + `worker-01..04`) capture zero `Secret`/credential leaks, exact `MultiKueueCluster`/`MultiKueueConfig`/`AdmissionCheck` events, matching salted `h-...` workload linkage (`management` <-> `workers`), and `Node` `Update` failure events.",
		ExpectedMetrics: []string{
			"`Management Evictions (4b)`: `>= 2` preemptions (`InCohortReclamation` / `FairSharing`) targeting `p-bronze` workloads when `arr-gold-*` arrive.",
			"`cluster-scraper (--scrape-hash-names)`: `0` raw `Secret`s, `0` leaked server URLs, and 100% consistent Management <-> Worker hashed `workloadName` / `prebuiltWorkloadName` pairs.",
			"`Completions`: All `6/6` finish (`0` `worker-01` evictions).",
		},
		MustNotHappen: []string{
			"Any credential/URL/Secret leak in scraped JSONL files.",
			"Mismatched hashed workload names between Management and Worker scrapes.",
			"`t0-w1-tas` (`p-silver=200`) preempted ahead of `p-bronze=100` jobs or evicted during hot-swap.",
		},
		Management:  m,
		Workers:     wk,
		WorkerOrder: order,
	}
}

// BuildAdvanced15Scenarios builds deterministic MultiKueue scenarios mk16 through mk30.
func BuildAdvanced15Scenarios() []*MultiKueueScenarioSpec {
	return []*MultiKueueScenarioSpec{
		mk16(), mk17(), mk18(), mk19(),
		mk20(), mk21(), mk22(), mk23(),
		mk24(), mk25(), mk26(),
		mk27(), mk28(), mk29(), mk30(),
	}
}
