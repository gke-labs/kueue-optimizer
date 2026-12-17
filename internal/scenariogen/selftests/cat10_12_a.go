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

package selftests

import (
	"fmt"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

func buildScalePartA() []*ScenarioSpec {
	var scenarios []*ScenarioSpec

	// =========================================================================
	// CATEGORY 10: Large-Scale Quota-Only Admission (No TAS — 5 scenarios = 33.3%)
	// =========================================================================

	// st46: 128 Nodes (1,024 TPUs), 1,056 Workloads — Quota-Only Full Saturation with 128 t0 Jobs
	inf := makeScaleInfra(128, false, nil)
	var wf, ex []common.OrderedObj
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-scale-full", cqOpts{tpuQuota: 1024, cpuQuota: common.IntPtr(4096), memGiQuota: common.IntPtr(16384)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-scale-full", "cq-scale-full")))
	for i := 0; i < 128; i++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-qsat-%03d", i), remainingSec: 12.0, fullDurationSec: 12.0,
			lq: "lq-scale-full", cq: "cq-scale-full", nodeIndices: []int{i}, tpuPerPod: 4,
		})
	}
	jIdx := 0
	for _, w := range []struct {
		arrT float64
		cnt  int
	}{{1.0, 128}, {3.0, 256}, {6.0, 256}, {9.0, 288}} {
		for k := 0; k < w.cnt; k++ {
			addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
				name: fmt.Sprintf("arr-qsat-%04d", jIdx), arrivalSec: w.arrT, durationSec: 9.0,
				lq: "lq-scale-full", cq: "cq-scale-full", tpuPerPod: 4,
			})
			jIdx++
		}
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st46",
		Slug:             "scale-quota-saturation-128n-1056w",
		Category:         "10. Large-Scale Quota-Only Admission (>100 Nodes, >1,000 Workloads — No TAS)",
		Title:            "128-Node, 1,056-Workload Quota-Only Full Saturation with 128 In-Flight `t0` Jobs",
		FeatureFocus:     "Validates chamber throughput, `t0` quota accounting (`512/1,024` TPUs), and live `cluster-scraper` parity at >100 nodes and >1,000 workloads without TAS",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st46-scale-quota-saturation-128n-1056w --no-skip-initial-offset",
		SetupSummary:     "128 simulated KWOK nodes (`8` TPUs/node = `1,024` TPUs, no TAS), single `cq-scale-full` (`1,024` TPUs). At `t0`, `128` `Admitted` `batch/v1` `Job`s (`4` TPUs each = `512` TPUs, `12s` remaining) run across `st-node-000..127`. `928` `NotAdmitted` `Job`s (`4` TPUs, `9s`) arrive across 4 waves (`128` at `t=1s`, `256` at `t=3s`, `256` at `t=6s`, `288` at `t=9s`) for **`1,056` total workloads**.",
		ExpectedBehavior: "`128` `t0` `PodGroup`s hold `512/1,024` TPUs immediately at `t0`; the first `128` arrivals at `t=1s` fill the remaining `512` TPUs (`1,024/1,024 = 100%`), while the remaining `800` arrivals drain across waves with `0` evictions and `1,056/1,056` completed workloads.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Kueue Workloads: 128 PodGroup(s) (128 pod(s))`, `Workflows Submitted: 928/928`.",
			"`Section 5.1`: `cq-scale-full` peaks at **`100.0%`** (`1,024 / 1,024` TPUs).",
			"`Section 5.3`: **`0`** evictions.",
			"`Section 5.4`: `Qualifying Workloads: 1056 (completed=1056 [1056 pods])` with high effective saturation (`~65%–92%`).",
		},
		MustNotHappen: []string{
			"`cq-scale-full` admitting >128 new `4`-TPU jobs at `t=1s` while `128` `t0` `PodGroup`s occupy `512` TPUs.",
			"Any dropped/failed pods or missing terminal `Pod` `Deleted` events when captured by `cluster-scraper`.",
		},
		Sec51Target:    "Peak 100% (1,024/1,024 TPUs), AVG ~70%–92%",
		Sec52Target:    "Staircase waves (AVG ~12s–26s)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~65%–92% (1,056 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st47: 128 Nodes (1,024 TPUs), 1,080 Workloads — Quota-Only Intra-CQ Preemption & Dynamic t0 Resubmit
	inf, wf, ex = makeScaleInfra(128, false, []prioPair{{"p-low", 100}, {"p-high", 1000}}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-scale-preempt", cqOpts{tpuQuota: 1024, cpuQuota: common.IntPtr(4096), memGiQuota: common.IntPtr(16384), withinCQ: "LowerPriority"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-scale-preempt", "cq-scale-preempt")))
	for i := 0; i < 64; i++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-qlow-%03d", i), remainingSec: 34.0, fullDurationSec: 9.0,
			lq: "lq-scale-preempt", cq: "cq-scale-preempt", nodeIndices: []int{i},
			tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32, prio: "p-low", prioVal: common.IntPtr(100),
		})
	}
	for i := 0; i < 128; i++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-qhigh-%03d", i), remainingSec: 20.0, fullDurationSec: 20.0,
			lq: "lq-scale-preempt", cq: "cq-scale-preempt", nodeIndices: []int{64 + (i / 2)},
			tpuPerPod: 4, prio: "p-high", prioVal: common.IntPtr(1000),
		})
	}
	for i := 0; i < 64; i++ {
		addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
			name: fmt.Sprintf("arr-qburst-hi-%03d", i), arrivalSec: 3.0, durationSec: 9.0,
			lq: "lq-scale-preempt", cq: "cq-scale-preempt",
			tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32, prio: "p-high",
		})
	}
	jIdx = 0
	for _, w := range []struct {
		arrT float64
		cnt  int
		pr   string
	}{{8.0, 280, "p-high"}, {13.0, 280, "p-low"}, {18.0, 264, "p-low"}} {
		for k := 0; k < w.cnt; k++ {
			addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
				name: fmt.Sprintf("arr-qmix-%04d", jIdx), arrivalSec: w.arrT, durationSec: 8.0,
				lq: "lq-scale-preempt", cq: "cq-scale-preempt", tpuPerPod: 4, prio: w.pr,
			})
			jIdx++
		}
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st47",
		Slug:             "scale-quota-preemption-128n-1080w",
		Category:         "10. Large-Scale Quota-Only Admission (>100 Nodes, >1,000 Workloads — No TAS)",
		Title:            "128-Node, 1,080-Workload Quota-Only Intra-CQ Preemption & `t0` Resubmission",
		FeatureFocus:     "Stress-tests `withinClusterQueue: LowerPriority` evicting `64` `t0` `p-low` `PodGroup`s (`512` TPUs) at `t=3s` and dynamically resubmitting all `64` parent `Job`s alongside `888` arrivals",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st47-scale-quota-preemption-128n-1080w --no-skip-initial-offset",
		SetupSummary:     "128 nodes (`1,024` TPUs, no TAS), `cq-scale-preempt` (`withinClusterQueue: LowerPriority`). At `t0`, `64` `p-low (100)` `8`-TPU `Job`s (`512` TPUs, `34s` remaining) + `128` `p-high (1000)` `4`-TPU `Job`s (`512` TPUs, `20s` remaining) fill `100%` of quota (`192` `t0` workloads). At `t=3s`, `64` `p-high` `8`-TPU `Job`s arrive, followed by `824` `4`-TPU `p-high`/`p-low` `Job`s across `t=8s..18s` (**`1,080` configured workloads**).",
		ExpectedBehavior: "At `t=3s`, Kueue evicts `64` `t0` `p-low` `PodGroup`s (`InClusterQueue`), admits the `64` `p-high` `8`-TPU burst jobs immediately, dynamically resubmits the `64` preempted `t0` `Job`s (`[+64 preempted-t0 resubmit]`), and drains all `1,080` workloads to completion.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Kueue Workloads: 192 PodGroup(s)`, `[+64 preempted-t0 resubmit]`.",
			"`Section 5.3`: **`>= 64`** evictions (`InClusterQueue` on `p-low`).",
			"`Section 5.4`: `Qualifying Workloads: 1080 (completed=1080)`, `Excluded: 0`. The `64` aborted `t0` `PodGroup` runs earn no credit, but their resubmitted `Job`s complete, so no workload stays excluded. At the documented length, `1–4` of the workloads were reported as `Excluded` in some validation runs although every workload finished; this did not occur in the 15-minute runs.",
		},
		MustNotHappen: []string{
			"Any `t0-qhigh-*` (`p-high`) workload evicted.",
			"`Workload` name collision when dynamically resubmitting `64` `t0-qlow-*` `Job`s.",
		},
		Sec51Target:    "Peak 100% (1,024/1,024 TPUs), AVG ~70%–92%",
		Sec52Target:    "p-high < p-low wait",
		Sec53Target:    ">= 64 InClusterQueue evictions",
		Sec54Target:    "~60%–90% (1,080 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st48: 144 Nodes (1,152 TPUs), 1,116 Workloads — Quota-Only Cohort Borrowing & Reclaim
	inf, wf, ex = makeScaleInfra(144, false, nil), nil, nil
	inf = append(inf,
		makeInfraEvent(makeCohort("cohort-scale-quota")),
		makeInfraEvent(makeClusterQueue("cq-scale-borrower", cqOpts{tpuQuota: 576, cpuQuota: common.IntPtr(2304), memGiQuota: common.IntPtr(9216), cohortName: "cohort-scale-quota", reclaimWithinCohort: "Any"})),
		makeInfraEvent(makeClusterQueue("cq-scale-lender", cqOpts{tpuQuota: 576, cpuQuota: common.IntPtr(2304), memGiQuota: common.IntPtr(9216), cohortName: "cohort-scale-quota", reclaimWithinCohort: "Any"})),
		makeInfraEvent(makeLocalQueue("lq-scale-borrower", "cq-scale-borrower")),
		makeInfraEvent(makeLocalQueue("lq-scale-lender", "cq-scale-lender")),
	)
	for i := 0; i < 144; i++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-qbor-%03d", i), remainingSec: 28.0, fullDurationSec: 9.0,
			lq: "lq-scale-borrower", cq: "cq-scale-borrower", nodeIndices: []int{i},
			tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32,
		})
	}
	for i := 0; i < 72; i++ {
		addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
			name: fmt.Sprintf("arr-qlend-rec-%03d", i), arrivalSec: 3.0, durationSec: 10.0,
			lq: "lq-scale-lender", cq: "cq-scale-lender",
			tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32,
		})
	}
	jIdx = 0
	for _, w := range []struct {
		arrT     float64
		cntPerCQ int
	}{{10.0, 150}, {15.0, 150}, {20.0, 150}} {
		for _, pair := range []struct{ tag, lq, cq string }{
			{"bor", "lq-scale-borrower", "cq-scale-borrower"},
			{"lnd", "lq-scale-lender", "cq-scale-lender"},
		} {
			for k := 0; k < w.cntPerCQ; k++ {
				addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
					name: fmt.Sprintf("arr-qcoh-%s-%04d", pair.tag, jIdx), arrivalSec: w.arrT, durationSec: 8.0,
					lq: pair.lq, cq: pair.cq, tpuPerPod: 4,
				})
				jIdx++
			}
		}
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st48",
		Slug:             "scale-quota-cohort-reclaim-144n-1116w",
		Category:         "10. Large-Scale Quota-Only Admission (>100 Nodes, >1,000 Workloads — No TAS)",
		Title:            "144-Node, 1,116-Workload Quota-Only Cohort Borrowing (`200%`) & Instant Reclamation",
		FeatureFocus:     "Verifies Cohort borrowing (`1,152/576 = 200%`) at `t0` across `144` nodes and exact `72`-workload (`576`-TPU) reclamation when `cq-scale-lender` arrives at `t=3s`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st48-scale-quota-cohort-reclaim-144n-1116w --no-skip-initial-offset",
		SetupSummary:     "144 nodes (`1,152` TPUs, no TAS), `cohort-scale-quota` (`cq-scale-borrower`: `576` TPUs, `cq-scale-lender`: `576` TPUs, `reclaimWithinCohort: Any`). At `t0`, `cq-scale-borrower` runs `144` `8`-TPU `Job`s (`1,152` TPUs = `200%` of nominal). At `t=3s`, `cq-scale-lender` submits `72` `8`-TPU `Job`s (`576` TPUs), followed by `900` `4`-TPU `Job`s (`450` per CQ) across `t=10s..20s` (**`1,116` workloads**).",
		ExpectedBehavior: "`cq-scale-borrower` starts at `200%` (`1,152/576`); at `t=3s` Kueue reclaims **exact `72`** `t0` `PodGroup`s so `cq-scale-borrower` and `cq-scale-lender` run side-by-side at `576` TPUs (`100%` each), dynamically resubmitting the `72` reclaimed `Job`s and completing all `1,116` workloads.",
		ExpectedMetrics: []string{
			"`Section 5.1`: `cq-scale-borrower` hits **`200.0%`** before `t=3s`, then settles to `~100%` alongside `cq-scale-lender`.",
			"`Section 5.3`: **`>= 72`** Cohort reclamation evictions: exactly `72` `t0` `PodGroup`s at `t=3s`, then further reclaims in both directions while the two queues' arrival waves alternately borrow each other's idle quota and are reclaimed (total `~100–130` at the documented length, `161` in a 15-minute chamber).",
			"`Section 5.4`: `Qualifying Workloads: 1116 (completed=1116)`, `Excluded: 0` (every reclaimed workload is resubmitted or re-admitted and completes). At the documented length, `1–4` of the workloads were reported as `Excluded` in some validation runs although every workload finished; this did not occur in the 15-minute runs.",
		},
		MustNotHappen: []string{
			"More than `72` `t0` borrower `PodGroup`s reclaimed (`cq-scale-borrower`'s `576` nominal TPUs are untouchable).",
			"`cq-scale-lender` waiting `25s` until `t=28s` for `t0` borrowers to drain naturally.",
		},
		Sec51Target:    "cq-scale-borrower P99=200% (peak before t=3s), Cohort ~75%–97%",
		Sec52Target:    "t=3s lender burst waits < 5s",
		Sec53Target:    ">= 72 Cohort reclaims (72 t0 PodGroups at t=3s)",
		Sec54Target:    "~62%–90% (1,116 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st49: 160 Nodes (1,280 TPUs), 1,160 Workloads — Quota-Only 4-CQ Preemption-Based Fair Sharing
	inf, wf, ex = makeScaleInfra(160, false, nil), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-scale-fs", cohortOpts{tpuQuota: 1280, cpuQuota: 5120, memGiQuota: 20480})))
	for k := 1; k <= 4; k++ {
		cqN := fmt.Sprintf("cq-fs-q%d", k)
		lqN := fmt.Sprintf("lq-fs-q%d", k)
		inf = append(inf,
			makeInfraEvent(makeClusterQueue(cqN, cqOpts{tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0), cohortName: "cohort-scale-fs", fairSharingWeight: common.StrPtr("1"), reclaimWithinCohort: "Any"})),
			makeInfraEvent(makeLocalQueue(lqN, cqN)),
		)
	}
	for i := 0; i < 160; i++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-fshog-%03d", i), remainingSec: 28.0, fullDurationSec: 9.0,
			lq: "lq-fs-q1", cq: "cq-fs-q1", nodeIndices: []int{i},
			tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32,
		})
	}
	for _, k := range []int{2, 3, 4} {
		for i := 0; i < 40; i++ {
			addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
				name: fmt.Sprintf("arr-fsburst-q%d-%02d", k, i), arrivalSec: 3.0, durationSec: 10.0,
				lq: fmt.Sprintf("lq-fs-q%d", k), cq: fmt.Sprintf("cq-fs-q%d", k),
				tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32,
			})
		}
	}
	jIdx = 0
	for _, w := range []struct {
		arrT     float64
		cntPerCQ int
	}{{11.0, 80}, {16.0, 70}, {21.0, 70}} {
		for _, k := range []int{1, 2, 3, 4} {
			for c := 0; c < w.cntPerCQ; c++ {
				addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
					name: fmt.Sprintf("arr-fswave-q%d-%04d", k, jIdx), arrivalSec: w.arrT, durationSec: 8.0,
					lq: fmt.Sprintf("lq-fs-q%d", k), cq: fmt.Sprintf("cq-fs-q%d", k), tpuPerPod: 4,
				})
				jIdx++
			}
		}
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st49",
		Slug:             "scale-quota-fair-sharing-160n-1160w",
		Category:         "10. Large-Scale Quota-Only Admission (>100 Nodes, >1,000 Workloads — No TAS)",
		Title:            "160-Node, 1,160-Workload 4-CQ Preemption-Based Fair Sharing Against `t0` Monopolizer",
		FeatureFocus:     "Verifies `InCohortFairSharing` across `160` nodes (`1,280` TPUs) when `cq-fs-q1` holds `100%` of the cohort at `t0` (`160` jobs) and 3 equal-weight peer CQs arrive at `t=3s`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st49-scale-quota-fair-sharing-160n-1160w --no-skip-initial-offset",
		SetupSummary:     "160 nodes (`1,280` TPUs, no TAS), `cohort-scale-fs` (`1,280` TPUs) shared by `cq-fs-q1..q4` (`nominalQuota=0`, `fairSharing.weight=1`, `reclaimWithinCohort: Any`). At `t0`, `cq-fs-q1` monopolizes all `1,280` TPUs (`160` `8`-TPU `Job`s, `28s` remaining). At `t=3s`, `cq-fs-q2..q4` each submit `40` `8`-TPU `Job`s (`320` TPUs each), followed by `880` `4`-TPU `Job`s (`220` per CQ) across `t=11s..21s` (**`1,160` workloads**).",
		ExpectedBehavior: "At `t=3s`, Fair Sharing preempts `120` of `cq-fs-q1`'s `160` `t0` `PodGroup`s (`InCohortFairSharing`), equalizing all 4 CQs at `320` TPUs (`25%` each), dynamically resubmits the `120` preempted `Job`s, and completes all `1,160` workloads.",
		ExpectedMetrics: []string{
			"`Section 5.1`: Cohort `cohort-scale-fs` maintains high saturation while `cq-fs-q1..q4` equalize around `320` TPUs each during contention.",
			"`Section 5.3`: **`>= 120`** `InCohortFairSharing` evictions: exactly `120` `t0` `PodGroup`s of `cq-fs-q1` at `t=3s`, then further Fair Sharing preemptions between the four queues while the later arrival waves rebalance (total `~170–200` at the documented length, `244` in a 15-minute chamber).",
			"`Section 5.4`: `Qualifying Workloads: 1160 (completed=1160)`. At the documented length, `1–4` of the workloads were reported as `Excluded` in some validation runs although every workload finished; this did not occur in the 15-minute runs.",
		},
		MustNotHappen: []string{
			"`0` evictions at `t=3s` while `cq-fs-q1` monopolizes `100%` of the `1,280`-TPU cohort.",
			"Evicting more than `120` `t0` `PodGroup`s below `cq-fs-q1`'s `320`-TPU (`25%`) fair share.",
		},
		Sec51Target:    "Cohort ~75%–95%, 4 CQs equalized ~320 TPUs",
		Sec52Target:    "q2..q4 burst waits < 6s",
		Sec53Target:    ">= 120 InCohortFairSharing evictions (120 t0 PodGroups at t=3s)",
		Sec54Target:    "~60%–88% (1,160 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st50: 128 Nodes (1,024 TPUs), 1,064 Kueue Workloads + 16 Infra Pods — Multi-API Vanilla K8s & Chamber Parity
	inf, wf, ex = makeScaleInfra(128, false, nil), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-scale-mixed", cqOpts{tpuQuota: 1024, cpuQuota: common.IntPtr(4096), memGiQuota: common.IntPtr(16384)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-scale-mixed", "cq-scale-mixed")))
	for i := 0; i < 16; i++ {
		inf = append(inf, makeInitialPodEvents(initialPodOpts{
			podName: fmt.Sprintf("sys-daemon-%02d", i), nodeName: fmt.Sprintf("st-node-%03d", i),
			remainingSec: common.Float64Ptr(14.0), tpuReq: common.IntPtr(4),
		})...)
	}
	for i := 0; i < 16; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("t0-mjs-%02d", i), remainingSec: 12.0, fullDurationSec: common.Float64Ptr(12.0),
			lq: "lq-scale-mixed", cq: "cq-scale-mixed",
			nodeNames: []string{fmt.Sprintf("st-node-%03d", 16+i)}, tpuPerPod: common.IntPtr(4),
		})
	}
	for i := 0; i < 16; i++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-mjob-%02d", i), remainingSec: 12.0, fullDurationSec: 12.0,
			lq: "lq-scale-mixed", cq: "cq-scale-mixed", nodeIndices: []int{32 + i}, tpuPerPod: 4,
		})
	}
	for i := 0; i < 16; i++ {
		addScaleT0VanillaPodGroup(&inf, &wf, &ex, fmt.Sprintf("t0-mpg-%02d", i), 12.0, "lq-scale-mixed", "cq-scale-mixed", []int{48 + i, 48 + i}, 2, "")
	}
	for i := 0; i < 16; i++ {
		addScaleT0InfiniteDeployment(&inf, &wf, &ex, fmt.Sprintf("t0-mdep-%02d", i), "lq-scale-mixed", "cq-scale-mixed", 64+i, 4, "")
	}
	for i := 0; i < 800; i++ {
		arrT := 1.0 + 4.0*float64(i/200)
		addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
			name: fmt.Sprintf("arr-mjob-%03d", i), arrivalSec: arrT, durationSec: 8.0,
			lq: "lq-scale-mixed", cq: "cq-scale-mixed", tpuPerPod: 4,
		})
	}
	for i := 0; i < 100; i++ {
		addJob(&wf, &ex, jobOpts{
			name: fmt.Sprintf("arr-mjs-%03d", i), arrivalSec: 3.0 + 5.0*float64(i/50), durationSec: 8.0,
			lq: "lq-scale-mixed", cq: "cq-scale-mixed", tpuPerPod: common.IntPtr(4),
		})
	}
	for i := 0; i < 100; i++ {
		addScaleArrivingStandalonePod(&wf, &ex, fmt.Sprintf("arr-mpod-%03d", i), 6.0+5.0*float64(i/50), 8.0, "lq-scale-mixed", "cq-scale-mixed", 4, "")
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st50",
		Slug:             "scale-quota-mixed-apis-infra-128n-1064w",
		Category:         "10. Large-Scale Quota-Only Admission (>100 Nodes, >1,000 Workloads — No TAS)",
		Title:            "128-Node, 1,064-Workload Multi-API Quota-Only (`JobSet` + `Job` + `PodGroup` + `Deployment` + `infra-pods`)",
		FeatureFocus:     "Validates vanilla K8s & chamber `t0` parity across 4 `t0` API kinds (`JobSet`, `Job`, native `PodGroup`, infinite `Deployment`) + `16` unmanaged `infra-pods` + `1,000` multi-API arrivals",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st50-scale-quota-mixed-apis-infra-128n-1064w --no-skip-initial-offset --duration 85s",
		SetupSummary:     "128 nodes (`1,024` TPUs, no TAS), `cq-scale-mixed` (`1,024` TPUs), `--duration 85s`. At `t0`: `16` unmanaged `infra-pods` (`64` TPUs, `14s`) + `64` Kueue `t0` workloads (`16` `JobSet`s, `16` `Job`s, `16` `2`-pod vanilla `PodGroup`s, and `16` infinite `Deployment`s = `256` TPUs, `80` Kueue `t0` pods). Arrivals: `800` `Job`s + `100` `JobSet`s + `100` standalone `Pod`s (**`1,064` Kueue workloads** + `16` `infra-pods`).",
		ExpectedBehavior: "Loader coalesces the `16` `2`-pod vanilla `PodGroup`s without phantom pod duplication (`48` `InitialWorkloadPodGroup`s with `64` pods + `16` `Deployment`s with `16` pods = `64` Kueue `t0` workloads and `80` Kueue `t0` pods, plus `16` `infra-pods`), drains all `1,048` finite Kueue workloads well before `85s`, and keeps the `16` infinite `t0` `Deployment`s active at `85s` (`ACTIVE AT END` without `864,000s` `FULL-DUR SAT` inflation).",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Deployments: 16 Deployment(s) (16/16 replica(s) ready at t0)`, `Initial Kueue Workloads: 48 PodGroup(s) (64 pod(s))` (together the `64` Kueue `t0` workloads with `80` pods), `Initial Infra Pods: 16`, `Workflows Submitted: 1000/1000`.",
			"`Section 5.4`: `Qualifying Workloads: 1064 (completed=1048, active_at_end=16)` and `FULL-DUR SAT <= 100%`.",
		},
		MustNotHappen: []string{
			"Doubling of the `16` `2`-pod `PodGroup`s into `16 + 32` candidates or phantom Tier 4 pods.",
			"`FULL-DUR SAT` exploding `> 1,000%` from the `16` infinite `t0` `Deployment`s.",
		},
		Sec51Target:    "Peak 100% (1,024/1,024 TPUs), steady floor 6.25% (64/1,024)",
		Sec52Target:    "Multi-wave drain < 70s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "1,048 completed + 16 active_at_end (FULL-DUR <= 100%)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// =========================================================================
	// CATEGORY 11 (part 1: st51-st53)
	// =========================================================================

	// st51: 128 Nodes (32 Racks, 1,024 TPUs), 1,088 Workloads — TAS Pair/Host Packing
	inf, wf, ex = makeScaleInfra(128, true, nil), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-tas-pack", cqOpts{tpuQuota: 1024, cpuQuota: common.IntPtr(4096), memGiQuota: common.IntPtr(16384)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-tas-pack", "cq-tas-pack")))
	for i := 0; i < 64; i++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-taspack-%03d", i), remainingSec: 12.0, fullDurationSec: 12.0,
			lq: "lq-tas-pack", cq: "cq-tas-pack", nodeIndices: []int{2 * i, 2*i + 1},
			tpuPerPod: 4, tasRequired: "cloud.google.com/gke-tpu-partition-2x2x2-id", withTASPSA: true,
		})
	}
	jIdx = 0
	for _, w := range []struct {
		arrT float64
		cnt  int
	}{{1.0, 256}, {4.0, 256}, {8.0, 256}, {12.0, 256}} {
		for k := 0; k < w.cnt; k++ {
			addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
				name: fmt.Sprintf("arr-taspack-%04d", jIdx), arrivalSec: w.arrT, durationSec: 9.0,
				lq: "lq-tas-pack", cq: "cq-tas-pack", tpuPerPod: 4, tasRequired: "kubernetes.io/hostname",
			})
			jIdx++
		}
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st51",
		Slug:             "scale-tas-rack-packing-128n-1088w",
		Category:         "11. Large-Scale TAS Packing, Slices & Multi-Pool (>100 Nodes, >1,000 Workloads)",
		Title:            "128-Node, 1,088-Workload 7-Level TAS Pair & Host Packing with `64` `t0` TAS Jobs",
		FeatureFocus:     "Validates 7-level TAS `topologyAssignment` seeding across `64` `2`-node `t0` TAS `PodGroup`s (`512` TPUs) and `1,024` arriving TAS jobs on `128` nodes",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st51-scale-tas-rack-packing-128n-1088w --no-skip-initial-offset",
		SetupSummary:     "128 nodes (`8` cubes / `32` racks, `8` TPUs/node = `1,024` TPUs) with 7-level `st-slice-topology`. At `t0`, `64` `Admitted` `2`-pod (`8`-TPU) TAS `Job`s (`podset-required-topology: 2x2x2-id`, `12s` remaining) occupy `4` TPUs on every node (`512/1,024` TPUs). `1,024` `1`-pod (`4`-TPU) TAS `Job`s (`hostname`, `9s`) arrive in 4 waves of `256` (`t=1s, 4s, 8s, 12s`) for **`1,088` total TAS workloads**.",
		ExpectedBehavior: "Kueue's TAS cache ingests all `64` `t0` `topologyAssignment`s (`4/8` TPUs used per node), packs the first `128` arrivals onto the remaining `4` TPUs of each node (`1,024/1,024` TPUs), and completes all `1,088` TAS workloads with `0` evictions.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Kueue Workloads: 64 PodGroup(s) (128 pod(s))`, `Workflows Submitted: 1024/1024`.",
			"`Section 5.1`: `cq-tas-pack` peaks at **`100.0%`** (`1,024 / 1,024` TPUs).",
			"`Section 5.4`: `Qualifying Workloads: 1088 (completed=1088 [1152 pods])`.",
		},
		MustNotHappen: []string{
			"TAS double-booking any node above `8` TPUs (`pods[pend]` stuck due to missing `t0` `topologyAssignment`).",
			"`cluster-scraper` omitting `podSetAssignments[].topologyAssignment` in `execution-time.json`.",
		},
		Sec51Target:    "Peak 100% (1,024/1,024 TPUs), AVG ~70%–92%",
		Sec52Target:    "4-wave TAS drain",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~65%–92% (1,088 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st52: 160 Nodes (40 Racks, 1,280 TPUs), 1,120 Workloads — Multi-Node TAS Rack & Pair Slices
	inf, wf, ex = makeScaleInfra(160, true, nil), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-tas-slices", cqOpts{tpuQuota: 1280, cpuQuota: common.IntPtr(5120), memGiQuota: common.IntPtr(20480)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-tas-slices", "cq-tas-slices")))
	for r := 0; r < 40; r++ {
		nodes := make([]string, 4)
		for k := 0; k < 4; k++ {
			nodes[k] = fmt.Sprintf("st-node-%03d", 4*r+k)
		}
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("t0-rack-js-%02d", r), remainingSec: 12.0, fullDurationSec: common.Float64Ptr(12.0),
			lq: "lq-tas-slices", cq: "cq-tas-slices", nodeNames: nodes,
			numPods: 4, tpuPerPod: common.IntPtr(4), tasLevel: "cloud.google.com/gke-tpu-partition-2x2x4-id",
		})
	}
	for i := 0; i < 80; i++ {
		addJob(&wf, &ex, jobOpts{
			name: fmt.Sprintf("arr-pair-js-%03d", i), arrivalSec: 2.0 + 4.0*float64(i/40), durationSec: 9.0,
			lq: "lq-tas-slices", cq: "cq-tas-slices", numPods: 2, tpuPerPod: common.IntPtr(4),
			tasLevel: "cloud.google.com/gke-tpu-partition-2x2x2-id",
		})
	}
	for i := 0; i < 1000; i++ {
		arrT := 1.0 + 4.0*float64(i/250)
		addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
			name: fmt.Sprintf("arr-host-job-%04d", i), arrivalSec: arrT, durationSec: 8.0,
			lq: "lq-tas-slices", cq: "cq-tas-slices", tpuPerPod: 4, tasRequired: "kubernetes.io/hostname",
		})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st52",
		Slug:             "scale-tas-mixed-slices-160n-1120w",
		Category:         "11. Large-Scale TAS Packing, Slices & Multi-Pool (>100 Nodes, >1,000 Workloads)",
		Title:            "160-Node, 1,120-Workload Mixed `4`-Node Rack, `2`-Node Pair & `1`-Node TAS Slices",
		FeatureFocus:     "Co-schedules `40` `4`-pod `t0` rack `JobSet`s (`160` pods), `80` `2`-pod pair `JobSet`s (`160` pods), and `1,000` `1`-pod TAS `Job`s across `40` racks (`160` nodes)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st52-scale-tas-mixed-slices-160n-1120w --no-skip-initial-offset",
		SetupSummary:     "160 nodes (`10` cubes / `40` racks, `8` TPUs/node = `1,280` TPUs) with TAS. At `t0`, `40` `4`-pod (`16`-TPU) `JobSet`s (`2x2x4-id`, `12s` remaining) span all `40` racks (`640` TPUs). Arrivals: `80` `2`-pod (`8`-TPU) TAS `JobSet`s (`2x2x2-id`, `9s`) + `1,000` `1`-pod (`4`-TPU) TAS `Job`s (`hostname`, `8s`) (**`1,120` workloads**, `1,320` pods).",
		ExpectedBehavior: "All three TAS slice granularities (`4`-node rack, `2`-node pair, `1`-node host) pack cleanly across `160` nodes without topology fragmentation deadlocks, completing all `1,120` workloads.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Kueue Workloads: 40 PodGroup(s) (160 pod(s))`, `Workflows Submitted: 1080/1080`.",
			"`Section 5.4`: `Qualifying Workloads: 1120 (completed=1120 [1320 pods])`.",
		},
		MustNotHappen: []string{
			"Child `Job`s owned by the `120` `JobSet`s duplicated as standalone workflows in `workflows.json` or replay.",
		},
		Sec51Target:    "Peak 100% (1,280/1,280 TPUs), AVG ~68%–90%",
		Sec52Target:    "Multi-slice TAS packing",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~62%–90% (1,120 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st53: 128 Nodes (32 Racks, 1,024 TPUs), 1,056 Workloads — TAS Rack Fragmentation & BestEffortFIFO Backfill
	inf, wf, ex = makeScaleInfra(128, true, nil), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-tas-backfill", cqOpts{tpuQuota: 1024, cpuQuota: common.IntPtr(4096), memGiQuota: common.IntPtr(16384), queueingStrategy: "BestEffortFIFO"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-tas-backfill", "cq-tas-backfill")))
	for r := 0; r < 32; r++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-rack-pin-%02d", r), remainingSec: 16.0, fullDurationSec: 16.0,
			lq: "lq-tas-backfill", cq: "cq-tas-backfill", nodeIndices: []int{4 * r},
			tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32, tasRequired: "kubernetes.io/hostname", withTASPSA: true,
		})
	}
	for i := 0; i < 8; i++ {
		addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
			name: fmt.Sprintf("arr-fullrack-%02d", i), arrivalSec: 1.0, durationSec: 9.0,
			lq: "lq-tas-backfill", cq: "cq-tas-backfill",
			numPods: 4, tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32,
			tasRequired: "cloud.google.com/gke-tpu-partition-2x2x4-id",
		})
	}
	for i := 0; i < 1016; i++ {
		arrT := 2.0 + 4.0*float64(i/254)
		addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
			name: fmt.Sprintf("arr-bf-small-%04d", i), arrivalSec: arrT, durationSec: 8.0,
			lq: "lq-tas-backfill", cq: "cq-tas-backfill", tpuPerPod: 4, tasRequired: "kubernetes.io/hostname",
		})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st53",
		Slug:             "scale-tas-backfill-best-effort-128n-1056w",
		Category:         "11. Large-Scale TAS Packing, Slices & Multi-Pool (>100 Nodes, >1,000 Workloads)",
		Title:            "128-Node, 1,056-Workload TAS Rack-Fragmentation Blocking & `BestEffortFIFO` Backfill",
		FeatureFocus:     "Pins 1 full node (`8` TPUs) in every one of the `32` racks at `t0` (`256/1,024` TPUs), proving `4`-node full-rack TAS jobs block on topology while `1,016` `4`-TPU jobs backfill `768` free TPUs",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st53-scale-tas-backfill-best-effort-128n-1056w --no-skip-initial-offset",
		SetupSummary:     "128 nodes (`32` `4`-node racks, `8` TPUs/node = `1,024` TPUs), `BestEffortFIFO`. At `t0`, `32` `8`-TPU TAS jobs pin `1` node in each of the `32` racks (`16s` remaining -> `0` completely empty `32`-TPU racks, `768` TPUs free). At `t=1s`, `8` full-rack `32`-TPU (`4×8`) TAS jobs (`2x2x4-id`) arrive, followed by `1,016` `4`-TPU `hostname` TAS jobs across `t=2s..14s` (**`1,056` workloads**).",
		ExpectedBehavior: "`arr-fullrack-00..07` cannot fit any single `2x2x4-id` rack at `t=1s` despite `768` free TPUs (`32 × 8 = 256` needed), proving TAS enforces rack-level `t0` occupancy; meanwhile `BestEffortFIFO` backfills the `768` free TPUs with `arr-bf-small-*` jobs and drains all `1,056` workloads once racks clear.",
		ExpectedMetrics: []string{
			"`Section 5.1`: `cq-tas-backfill` climbs above `90%` during `2s–16s` via `BestEffortFIFO` backfill instead of stalling at `25%` (`256/1,024`).",
			"`Section 5.4`: `Qualifying Workloads: 1056 (completed=1056 [1080 pods])`.",
		},
		MustNotHappen: []string{
			"`arr-fullrack-*` admitting at `t=1s` onto racks whose 4th node is already full at `t0`.",
			"Head-of-line blocking holding cluster utilization at `25%` under `BestEffortFIFO`.",
		},
		Sec51Target:    "Backfill > 90% during rack block, AVG ~68%–90%",
		Sec52Target:    "Full-rack jobs wait >= 15s; small jobs backfill",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~64%–90% (1,056 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	return scenarios
}
