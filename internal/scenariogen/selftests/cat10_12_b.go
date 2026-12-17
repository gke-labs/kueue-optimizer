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

func buildScalePartB() []*ScenarioSpec {
	var scenarios []*ScenarioSpec

	// st54: 144 Nodes (36 Racks, 1,152 TPUs), 1,104 Workloads — Partial Vanilla-K8s t0 TAS Binding + Preferred/Unconstrained
	inf := makeScaleInfra(144, true, nil)
	var wf, ex []common.OrderedObj
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-tas-modes", cqOpts{tpuQuota: 1152, cpuQuota: common.IntPtr(4608), memGiQuota: common.IntPtr(18432)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-tas-modes", "cq-tas-modes")))
	for i := 0; i < 48; i++ {
		boundCnt := 1
		if i < 24 {
			boundCnt = 2
		}
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-taspart-%02d", i), remainingSec: 12.0, fullDurationSec: 12.0,
			lq: "lq-tas-modes", cq: "cq-tas-modes", nodeIndices: []int{2 * i, 2*i + 1},
			boundPodCount: common.IntPtr(boundCnt), tpuPerPod: 4,
			tasRequired: "cloud.google.com/gke-tpu-partition-2x2x2-id", withTASPSA: true,
		})
	}
	jIdx := 0
	for _, arrT := range []float64{1.0, 5.0, 9.0, 13.0} {
		for _, mode := range []string{"req", "pref", "uncon"} {
			for k := 0; k < 88; k++ {
				var tasReq, tasPref string
				if mode == "req" {
					tasReq = "cloud.google.com/gke-tpu-partition-2x2x4-id"
				} else if mode == "pref" {
					tasPref = "cloud.google.com/gce-topology-block"
				}
				addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
					name: fmt.Sprintf("arr-tas-%s-%04d", mode, jIdx), arrivalSec: arrT, durationSec: 8.0,
					lq: "lq-tas-modes", cq: "cq-tas-modes", tpuPerPod: 4,
					tasRequired: tasReq, tasPreferred: tasPref, tasUnconstrained: mode == "uncon",
				})
				jIdx++
			}
		}
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st54",
		Slug:             "scale-tas-preferred-and-partial-t0-144n-1104w",
		Category:         "11. Large-Scale TAS Packing, Slices & Multi-Pool (>100 Nodes, >1,000 Workloads)",
		Title:            "144-Node, 1,104-Workload Partial Vanilla-K8s `t0` TAS Binding + Required/Preferred/Unconstrained Modes",
		FeatureFocus:     "Tests vanilla K8s `t0` snapshots where `24` of `48` `2`-pod TAS jobs have only `1/2` pods bound in `infra.json` (Tier 4 synthesizes missing pods onto `topologyAssignment` domains) plus all 3 TAS constraint annotations",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st54-scale-tas-preferred-and-partial-t0-144n-1104w --no-skip-initial-offset",
		SetupSummary:     "144 nodes (`36` racks, `1,152` TPUs) with TAS. At `t0`, `48` `Admitted` `2`-pod (`8`-TPU) TAS `Job`s (`384` TPUs): `24` have both pods bound in `infra.json` (`48` pods) and `24` have `1` bound pod + `podSetAssignments[].topologyAssignment` (`24` bound + `24` Tier-4-synthesized = `96` `t0` pods total!). Arrivals: `1,056` `4`-TPU TAS `Job`s evenly split (`352` each) across `podset-required-topology`, `podset-preferred-topology`, and `podset-unconstrained-topology` (**`1,104` workloads**).",
		ExpectedBehavior: "Loader reconstructs all `48` `t0` `PodGroup`s with exact **`96` `t0` pods** (`384` TPUs) placed on their exact `2x2x2-id` node pairs, and Kueue schedules all `1,056` required/preferred/unconstrained arrivals across `144` nodes with `0` failures.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Kueue Workloads: 48 PodGroup(s) (96 pod(s))` (not `72` pods!), `Workflows Submitted: 1056/1056`.",
			"`Section 5.4`: `Qualifying Workloads: 1104 (completed=1104 [1152 pods])`.",
		},
		MustNotHappen: []string{
			"Under-counting `t0` quota at `288` TPUs (`72` pods) when `24` vanilla-K8s `t0` pods were still unscheduled at scrape time.",
			"Placing synthesized `t0` TAS pods outside their `topologyAssignment` node-pair domain.",
		},
		Sec51Target:    "Peak 100% (1,152/1,152 TPUs), AVG ~68%–90%",
		Sec52Target:    "3 TAS modes co-scheduled cleanly",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~62%–90% (1,104 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st55: 256 Nodes (64 Racks, 2,048 TPUs), 1,200 Workloads — Dual-ResourceFlavor TAS Scale Stress
	inf, wf, ex = nil, nil, nil
	for idx := 0; idx < 256; idx++ {
		poolLbl := "tpu-v7x-pool-b"
		if idx < 128 {
			poolLbl = "tpu-v7x-pool-a"
		}
		inf = append(inf, makeInfraEvent(makeScaleNode(idx, true, poolLbl)))
	}
	inf = append(inf,
		makeInfraEvent(makeNamespace(defaultNS)),
		makeInfraEvent(makeTopology(defaultTopology)),
	)
	for _, p := range []struct{ flvN, poolLbl string }{
		{"st-tpu-pool-a", "tpu-v7x-pool-a"},
		{"st-tpu-pool-b", "tpu-v7x-pool-b"},
	} {
		inf = append(inf, makeInfraEvent(common.Obj(
			common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
			common.K("kind", "ResourceFlavor"),
			common.K("metadata", common.Obj(common.K("name", p.flvN), common.K("uid", common.DetUID("rf:"+p.flvN)))),
			common.K("spec", common.Obj(
				common.K("nodeLabels", common.Obj(common.K("cloud.google.com/gke-tpu-accelerator", p.poolLbl))),
				common.K("topologyName", defaultTopology),
			)),
		)))
	}
	var dualFlavors []common.OrderedObj
	for _, flvN := range []string{"st-tpu-pool-a", "st-tpu-pool-b"} {
		dualFlavors = append(dualFlavors, common.Obj(
			common.K("name", flvN),
			common.K("resources", []common.OrderedObj{
				common.Obj(common.K("name", "cpu"), common.K("nominalQuota", "4096")),
				common.Obj(common.K("name", "memory"), common.K("nominalQuota", "16384Gi")),
				common.Obj(common.K("name", "google.com/tpu"), common.K("nominalQuota", "1024")),
			}),
		))
	}
	inf = append(inf,
		makeInfraEvent(common.Obj(
			common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
			common.K("kind", "ClusterQueue"),
			common.K("metadata", common.Obj(common.K("name", "cq-tas-dual-256n"), common.K("uid", common.DetUID("cq:cq-tas-dual-256n")))),
			common.K("spec", common.Obj(
				common.K("namespaceSelector", common.Obj()),
				common.K("queueingStrategy", "BestEffortFIFO"),
				common.K("preemption", common.Obj(common.K("withinClusterQueue", "Never"), common.K("reclaimWithinCohort", "Never"))),
				common.K("resourceGroups", []common.OrderedObj{
					common.Obj(
						common.K("coveredResources", []string{"cpu", "memory", "google.com/tpu"}),
						common.K("flavors", dualFlavors),
					),
				}),
			)),
		)),
		makeInfraEvent(makeLocalQueue("lq-tas-dual-256n", "cq-tas-dual-256n")),
	)
	for i := 0; i < 128; i++ {
		nIdx := i * 2
		flvN, poolLbl := "st-tpu-pool-b", "tpu-v7x-pool-b"
		if nIdx < 128 {
			flvN, poolLbl = "st-tpu-pool-a", "tpu-v7x-pool-a"
		}
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-dual-%03d", i), remainingSec: 12.0, fullDurationSec: 12.0,
			lq: "lq-tas-dual-256n", cq: "cq-tas-dual-256n", nodeIndices: []int{nIdx, nIdx + 1},
			tpuPerPod: 4, tasRequired: "cloud.google.com/gke-tpu-partition-2x2x2-id",
			withTASPSA: true, flavorName: flvN, accelLabel: poolLbl,
		})
	}
	jIdx = 0
	for _, w := range []struct {
		arrT float64
		cnt  int
	}{{1.0, 384}, {5.0, 384}, {9.0, 304}} {
		for k := 0; k < w.cnt; k++ {
			addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
				name: fmt.Sprintf("arr-dual-%04d", jIdx), arrivalSec: w.arrT, durationSec: 9.0,
				lq: "lq-tas-dual-256n", cq: "cq-tas-dual-256n", tpuPerPod: 4,
				tasRequired: "kubernetes.io/hostname", accelLabel: common.StrPtr(""),
			})
			jIdx++
		}
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st55",
		Slug:             "scale-tas-dual-flavor-256n-1200w",
		Category:         "11. Large-Scale TAS Packing, Slices & Multi-Pool (>100 Nodes, >1,000 Workloads)",
		Title:            "256-Node (`2,048`-TPU), 1,200-Workload Dual-`ResourceFlavor` TAS Fleet Stress Test",
		FeatureFocus:     "Largest node & workload scale test: `256` KWOK nodes (`64` racks, `2,048` TPUs) across 2 TAS `ResourceFlavor`s (`st-tpu-pool-a`, `st-tpu-pool-b`) with `128` `t0` TAS jobs (`256` pods) and `1,072` arrivals",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st55-scale-tas-dual-flavor-256n-1200w --no-skip-initial-offset",
		SetupSummary:     "**256 nodes** (`16` cubes / `64` racks, `8` TPUs/node = **`2,048` TPUs**) split across `st-tpu-pool-a` (`128` nodes, `1,024` TPUs) and `st-tpu-pool-b` (`128` nodes, `1,024` TPUs) inside `cq-tas-dual-256n` (`2,048` TPUs). At `t0`, `128` `2`-pod (`8`-TPU) TAS `Job`s (`1,024` TPUs across both pools, `12s` remaining) run alongside `1,072` arriving `4`-TPU TAS `Job`s (`9s`) for **`1,200` total workloads** (`1,328` pods).",
		ExpectedBehavior: "Both `st-tpu-pool-a` and `st-tpu-pool-b` saturate up to `1,024` TPUs each (`512` concurrent pods across `256` nodes!), `cluster-scraper` captures all `256` nodes, both `ResourceFlavor`s, and all `1,200` workflows cleanly, and all `1,200` workloads finish.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `256` synced KWOK Nodes, `Initial Kueue Workloads: 128 PodGroup(s) (256 pod(s))`, `Workflows Submitted: 1072/1072`.",
			"`Section 5.1`: `cq-tas-dual-256n` peaks near **`100.0%`** (`2,048 / 2,048` TPUs).",
			"`Section 5.4`: `Qualifying Workloads: 1200 (completed=1200 [1328 pods])`.",
		},
		MustNotHappen: []string{
			"ConfigMap `1MiB` overflow when syncing `256` nodes (`pkg/chamber` dynamically omits `kwok-nodes.yaml` >50 nodes).",
			"Flavor mismatch assigning `st-tpu-pool-a` `t0` pods to `st-tpu-pool-b`.",
		},
		Sec51Target:    "Peak ~100% (2,048/2,048 TPUs), AVG ~60%–88%",
		Sec52Target:    "Dual-flavor 512-pod concurrency",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~58%–88% (1,200 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// =========================================================================
	// CATEGORY 12: Large-Scale TAS Preemption, Reclaim, Fair Sharing & Hybrid
	// =========================================================================

	// st56: 128 Nodes (32 Racks, 1,024 TPUs), 1,060 Workloads — TAS Intra-CQ Preemption & Resubmit
	inf, wf, ex = makeScaleInfra(128, true, []prioPair{{"p-low", 100}, {"p-high", 1000}}), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-tas-preempt", cqOpts{tpuQuota: 1024, cpuQuota: common.IntPtr(4096), memGiQuota: common.IntPtr(16384), withinCQ: "LowerPriority"})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-tas-preempt", "cq-tas-preempt")))
	for i := 0; i < 64; i++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-taslow-%02d", i), remainingSec: 34.0, fullDurationSec: 9.0,
			lq: "lq-tas-preempt", cq: "cq-tas-preempt", nodeIndices: []int{i},
			tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32, prio: "p-low", prioVal: common.IntPtr(100),
			tasRequired: "kubernetes.io/hostname", withTASPSA: true,
		})
	}
	for i := 0; i < 64; i++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-tashi-%02d", i), remainingSec: 20.0, fullDurationSec: 20.0,
			lq: "lq-tas-preempt", cq: "cq-tas-preempt", nodeIndices: []int{64 + i},
			tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32, prio: "p-high", prioVal: common.IntPtr(1000),
			tasRequired: "kubernetes.io/hostname", withTASPSA: true,
		})
	}
	for i := 0; i < 32; i++ {
		addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
			name: fmt.Sprintf("arr-tasburst-hi-%02d", i), arrivalSec: 3.0, durationSec: 9.0,
			lq: "lq-tas-preempt", cq: "cq-tas-preempt", numPods: 2,
			tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32, prio: "p-high",
			tasRequired: "cloud.google.com/gke-tpu-partition-2x2x2-id",
		})
	}
	jIdx = 0
	for _, w := range []struct {
		arrT float64
		cnt  int
		pr   string
	}{{8.0, 300, "p-high"}, {13.0, 300, "p-low"}, {18.0, 300, "p-low"}} {
		for k := 0; k < w.cnt; k++ {
			addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
				name: fmt.Sprintf("arr-tasmix-%04d", jIdx), arrivalSec: w.arrT, durationSec: 8.0,
				lq: "lq-tas-preempt", cq: "cq-tas-preempt", tpuPerPod: 4, prio: w.pr,
				tasRequired: "kubernetes.io/hostname",
			})
			jIdx++
		}
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st56",
		Slug:             "scale-tas-preempt-within-cq-128n-1060w",
		Category:         "12. Large-Scale TAS Preemption, Reclaim, Fair Sharing & Hybrid (>100 Nodes, >1,000 Workloads)",
		Title:            "128-Node, 1,060-Workload TAS Intra-CQ Preemption (`2x2x2-id` Evicting `64` `t0` TAS Jobs)",
		FeatureFocus:     "Verifies TAS topology-aware preemption evicts `64` `t0` `p-low` TAS `PodGroup`s (`32` node-pairs = `512` TPUs) for `32` arriving `2`-node `p-high` TAS jobs and dynamically resubmits all `64` victims",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st56-scale-tas-preempt-within-cq-128n-1060w --no-skip-initial-offset",
		SetupSummary:     "128 nodes (`32` racks, `1,024` TPUs) with TAS, `withinClusterQueue: LowerPriority`. At `t0`, `64` `p-low` `8`-TPU TAS jobs (`st-node-000..063`, `34s` remaining) + `64` `p-high` `8`-TPU TAS jobs (`st-node-064..127`, `20s` remaining) occupy `100%` of the cluster (`128` `t0` workloads). At `t=3s`, `32` `2`-node (`16`-TPU) `p-high` TAS jobs (`2x2x2-id`) arrive, followed by `900` `4`-TPU TAS jobs across `t=8s..18s` (**`1,060` workloads**).",
		ExpectedBehavior: "At `t=3s`, Kueue's TAS preemptor evicts `64` `t0` `p-low` TAS `PodGroup`s to free `32` contiguous `2x2x2-id` node pairs, admits all `32` `p-high` `2`-node TAS jobs immediately, dynamically resubmits the `64` `p-low` TAS `Job`s (`[+64 preempted-t0 resubmit]`), and completes all `1,060` workloads.",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Kueue Workloads: 128 PodGroup(s)`, `[+64 preempted-t0 resubmit]`.",
			"`Section 5.3`: **`>= 64`** `InClusterQueue` TAS evictions.",
			"`Section 5.4`: `Qualifying Workloads: 1060 (completed=1060)`, `Excluded: 0` (the `64` preempted `t0` workloads are resubmitted and complete). At the documented length, `1–4` of the workloads were reported as `Excluded` in some validation runs although every workload finished; this did not occur in the 15-minute runs.",
		},
		MustNotHappen: []string{
			"TAS preemption failing to free contiguous `2x2x2-id` node pairs occupied by `t0` `PodGroup`s.",
		},
		Sec51Target:    "Peak 100% (1,024/1,024 TPUs), AVG ~68%–90%",
		Sec52Target:    "p-high < p-low wait (the t=3s burst admits right after the preemption)",
		Sec53Target:    ">= 64 InClusterQueue TAS evictions",
		Sec54Target:    "~60%–88% (1,060 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st57: 128 Nodes (32 Racks, 1,024 TPUs), 1,088 Workloads — TAS Cohort Borrowing & Reclaim
	inf, wf, ex = makeScaleInfra(128, true, nil), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-tas-reclaim")))
	for _, pair := range []struct{ cqN, lqN string }{
		{"cq-tas-borrower", "lq-tas-borrower"},
		{"cq-tas-lender", "lq-tas-lender"},
	} {
		inf = append(inf,
			makeInfraEvent(makeClusterQueue(pair.cqN, cqOpts{tpuQuota: 512, cpuQuota: common.IntPtr(2048), memGiQuota: common.IntPtr(8192), cohortName: "cohort-tas-reclaim", reclaimWithinCohort: "Any"})),
			makeInfraEvent(makeLocalQueue(pair.lqN, pair.cqN)),
		)
	}
	for i := 0; i < 128; i++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-tasbor-%03d", i), remainingSec: 28.0, fullDurationSec: 9.0,
			lq: "lq-tas-borrower", cq: "cq-tas-borrower", nodeIndices: []int{i},
			tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32, tasRequired: "kubernetes.io/hostname", withTASPSA: true,
		})
	}
	for i := 0; i < 64; i++ {
		addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
			name: fmt.Sprintf("arr-taslnd-rec-%02d", i), arrivalSec: 3.0, durationSec: 10.0,
			lq: "lq-tas-lender", cq: "cq-tas-lender",
			tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32, tasRequired: "kubernetes.io/hostname",
		})
	}
	jIdx = 0
	for _, w := range []struct {
		arrT     float64
		cntPerCQ int
	}{{10.0, 150}, {15.0, 150}, {20.0, 148}} {
		for _, pair := range []struct{ tag, lq, cq string }{
			{"bor", "lq-tas-borrower", "cq-tas-borrower"},
			{"lnd", "lq-tas-lender", "cq-tas-lender"},
		} {
			for k := 0; k < w.cntPerCQ; k++ {
				addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
					name: fmt.Sprintf("arr-tascoh-%s-%04d", pair.tag, jIdx), arrivalSec: w.arrT, durationSec: 8.0,
					lq: pair.lq, cq: pair.cq, tpuPerPod: 4, tasRequired: "kubernetes.io/hostname",
				})
				jIdx++
			}
		}
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st57",
		Slug:             "scale-tas-cohort-borrow-reclaim-128n-1088w",
		Category:         "12. Large-Scale TAS Preemption, Reclaim, Fair Sharing & Hybrid (>100 Nodes, >1,000 Workloads)",
		Title:            "128-Node, 1,088-Workload TAS Cohort Borrowing (`200%`) & Reclamation (`reclaimWithinCohort: Any`)",
		FeatureFocus:     "TAS counterpart to `st48`: verifies `cq-tas-lender` reclaims **exact `64`** `t0` TAS `PodGroup`s (`512` TPUs) from `200%`-borrowing `cq-tas-borrower` at `t=3s`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st57-scale-tas-cohort-borrow-reclaim-128n-1088w --no-skip-initial-offset",
		SetupSummary:     "128 nodes (`32` racks, `1,024` TPUs) with TAS, `cohort-tas-reclaim` (`512` + `512` TPUs, `reclaimWithinCohort: Any`). At `t0`, `cq-tas-borrower` runs `128` `8`-TPU TAS jobs (`1,024/512 = 200%`, `28s` remaining). At `t=3s`, `cq-tas-lender` submits `64` `8`-TPU TAS jobs (`512` TPUs), followed by `896` `4`-TPU TAS jobs (`448` per CQ) across `t=10s..20s` (**`1,088` workloads**).",
		ExpectedBehavior: "At `t=3s`, Kueue reclaims **exact `64`** `t0` TAS `PodGroup`s (`512` TPUs), admits `cq-tas-lender`'s `64` TAS jobs onto the freed nodes, dynamically resubmits the `64` reclaimed TAS jobs (`[+64 preempted-t0 resubmit]`), and completes all `1,088` workloads.",
		ExpectedMetrics: []string{
			"`Section 5.1`: `cq-tas-borrower` hits **`200.0%`** during `0s–3s`, then `100.0%` alongside `cq-tas-lender = 100.0%`.",
			"`Section 5.3`: **`>= 64`** Cohort TAS reclaims: exactly `64` `t0` `PodGroup`s at `t=3s`, then further reclaims in both directions while the two queues' arrival waves alternately borrow each other's idle quota and are reclaimed (total `~95–130` at the documented length, `165` in a 15-minute chamber).",
			"`Section 5.4`: `Qualifying Workloads: 1088 (completed=1088)`, `Excluded: 0` (every reclaimed workload is resubmitted or re-admitted and completes). At the documented length, `1–4` of the workloads were reported as `Excluded` in some validation runs although every workload finished; this did not occur in the 15-minute runs.",
		},
		MustNotHappen: []string{
			"More than `64` `t0` TAS borrower `PodGroup`s reclaimed.",
		},
		Sec51Target:    "cq-tas-borrower P99=200% (peak before t=3s), Cohort ~75%–97%",
		Sec52Target:    "t=3s lender TAS burst waits < 5s",
		Sec53Target:    ">= 64 TAS Cohort reclaims (64 t0 PodGroups at t=3s)",
		Sec54Target:    "~62%–92% (1,088 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st58: 160 Nodes (40 Racks, 1,280 TPUs), 1,140 Workloads — 4-CQ TAS Fair Sharing
	inf, wf, ex = makeScaleInfra(160, true, nil), nil, nil
	inf = append(inf, makeInfraEvent(makeCohort("cohort-tas-fs", cohortOpts{tpuQuota: 1280, cpuQuota: 5120, memGiQuota: 20480})))
	for k := 1; k <= 4; k++ {
		cqN := fmt.Sprintf("cq-tas-fs%d", k)
		lqN := fmt.Sprintf("lq-tas-fs%d", k)
		inf = append(inf,
			makeInfraEvent(makeClusterQueue(cqN, cqOpts{tpuQuota: 0, cpuQuota: common.IntPtr(0), memGiQuota: common.IntPtr(0), cohortName: "cohort-tas-fs", fairSharingWeight: common.StrPtr("1"), reclaimWithinCohort: "Any"})),
			makeInfraEvent(makeLocalQueue(lqN, cqN)),
		)
	}
	for i := 0; i < 160; i++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-tasfshog-%03d", i), remainingSec: 28.0, fullDurationSec: 9.0,
			lq: "lq-tas-fs1", cq: "cq-tas-fs1", nodeIndices: []int{i},
			tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32, tasRequired: "kubernetes.io/hostname", withTASPSA: true,
		})
	}
	for _, k := range []int{2, 3, 4} {
		for i := 0; i < 40; i++ {
			addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
				name: fmt.Sprintf("arr-tasfs-b%d-%02d", k, i), arrivalSec: 3.0, durationSec: 10.0,
				lq: fmt.Sprintf("lq-tas-fs%d", k), cq: fmt.Sprintf("cq-tas-fs%d", k),
				tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32, tasRequired: "kubernetes.io/hostname",
			})
		}
	}
	jIdx = 0
	for _, w := range []struct {
		arrT     float64
		cntPerCQ int
	}{{11.0, 75}, {16.0, 70}, {21.0, 70}} {
		for _, k := range []int{1, 2, 3, 4} {
			for c := 0; c < w.cntPerCQ; c++ {
				addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
					name: fmt.Sprintf("arr-tasfsw-q%d-%04d", k, jIdx), arrivalSec: w.arrT, durationSec: 8.0,
					lq: fmt.Sprintf("lq-tas-fs%d", k), cq: fmt.Sprintf("cq-tas-fs%d", k),
					tpuPerPod: 4, tasRequired: "kubernetes.io/hostname",
				})
				jIdx++
			}
		}
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st58",
		Slug:             "scale-tas-fair-sharing-160n-1140w",
		Category:         "12. Large-Scale TAS Preemption, Reclaim, Fair Sharing & Hybrid (>100 Nodes, >1,000 Workloads)",
		Title:            "160-Node, 1,140-Workload 4-CQ TAS Preemption-Based Fair Sharing",
		FeatureFocus:     "TAS counterpart to `st49`: verifies `InCohortFairSharing` + TAS domain eviction & reassignment across `160` nodes (`40` racks, `1,280` TPUs) and `1,140` TAS workloads",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st58-scale-tas-fair-sharing-160n-1140w --no-skip-initial-offset",
		SetupSummary:     "160 nodes (`40` racks, `1,280` TPUs) with TAS, `cohort-tas-fs` (`1,280` TPUs) shared by `cq-tas-fs1..4` (`weight=1`, `reclaimWithinCohort: Any`). At `t0`, `cq-tas-fs1` occupies `100%` of the cohort (`160` `8`-TPU TAS jobs, `28s` remaining). At `t=3s`, `cq-tas-fs2..4` each submit `40` `8`-TPU TAS jobs (`320` TPUs each), followed by `860` `4`-TPU TAS jobs across `t=11s..21s` (**`1,140` workloads**).",
		ExpectedBehavior: "Fair Sharing preempts `120` of `cq-tas-fs1`'s `160` `t0` TAS `PodGroup`s at `t=3s`, frees their TAS node domains for `cq-tas-fs2..4` (`320` TPUs each), dynamically resubmits the `120` victims, and drains all `1,140` TAS workloads.",
		ExpectedMetrics: []string{
			"`Section 5.3`: **`>= 120`** `InCohortFairSharing` TAS evictions: exactly `120` `t0` TAS `PodGroup`s of `cq-tas-fs1` at `t=3s`, then further Fair Sharing preemptions between the four queues while the later arrival waves rebalance (total `~170–195` at the documented length, `248` in a 15-minute chamber).",
			"`Section 5.4`: `Qualifying Workloads: 1140 (completed=1140)`. At the documented length, `1–4` of the workloads were reported as `Excluded` in some validation runs although every workload finished; this did not occur in the 15-minute runs.",
		},
		MustNotHappen: []string{
			"TAS topology cache retaining stale `t0` victim domain reservations after Fair-Sharing eviction.",
		},
		Sec51Target:    "Cohort ~75%–95%, 4 TAS CQs equalized ~320 TPUs",
		Sec52Target:    "fs2..fs4 burst waits < 6s",
		Sec53Target:    ">= 120 InCohortFairSharing TAS evictions (120 t0 PodGroups at t=3s)",
		Sec54Target:    "~60%–88% (1,140 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st59: 128 Nodes (32 Racks, 1,024 TPUs), 1,048 Workloads — TAS borrowingLimit & lendingLimit Ceiling (150%)
	inf, wf, ex = makeScaleInfra(128, true, nil), nil, nil
	inf = append(inf,
		makeInfraEvent(makeCohort("cohort-tas-limit")),
		makeInfraEvent(makeClusterQueue("cq-tas-capped", cqOpts{tpuQuota: 512, cpuQuota: common.IntPtr(3072), memGiQuota: common.IntPtr(12288), cohortName: "cohort-tas-limit", tpuBorrowingLimit: common.IntPtr(256)})),
		makeInfraEvent(makeClusterQueue("cq-tas-donor", cqOpts{tpuQuota: 512, cpuQuota: common.IntPtr(3072), memGiQuota: common.IntPtr(12288), cohortName: "cohort-tas-limit", tpuLendingLimit: common.IntPtr(256)})),
		makeInfraEvent(makeLocalQueue("lq-tas-capped", "cq-tas-capped")),
		makeInfraEvent(makeLocalQueue("lq-tas-donor", "cq-tas-donor")),
	)
	for i := 0; i < 64; i++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-tascap-%02d", i), remainingSec: 14.0, fullDurationSec: 14.0,
			lq: "lq-tas-capped", cq: "cq-tas-capped", nodeIndices: []int{i},
			tpuPerPod: 8, cpuPerPod: 8, memGiPerPod: 32, tasRequired: "kubernetes.io/hostname", withTASPSA: true,
		})
	}
	for i := 0; i < 984; i++ {
		arrT := 1.0 + 4.0*float64(i/197)
		addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
			name: fmt.Sprintf("arr-tascap-%04d", i), arrivalSec: arrT, durationSec: 8.0,
			lq: "lq-tas-capped", cq: "cq-tas-capped", tpuPerPod: 4, tasRequired: "kubernetes.io/hostname",
		})
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st59",
		Slug:             "scale-tas-borrowing-limit-128n-1048w",
		Category:         "12. Large-Scale TAS Preemption, Reclaim, Fair Sharing & Hybrid (>100 Nodes, >1,000 Workloads)",
		Title:            "128-Node, 1,048-Workload TAS `borrowingLimit: 256` & `lendingLimit: 256` (`150.0%` Ceiling)",
		FeatureFocus:     "Verifies `cq-tas-capped` (`512` nominal + `256` `borrowingLimit`) never exceeds **`768` TPUs (`150.0%`)** across `128` TAS nodes even with `64` `t0` TAS jobs (`512` TPUs) + `984` queued TAS arrivals",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st59-scale-tas-borrowing-limit-128n-1048w --no-skip-initial-offset",
		SetupSummary:     "128 nodes (`32` racks, `1,024` TPUs) with TAS, `cohort-tas-limit`: `cq-tas-capped` (`nominalQuota=512, borrowingLimit=256`) + `cq-tas-donor` (`nominalQuota=512, lendingLimit=256`, idle). At `t0`, `cq-tas-capped` runs `64` `8`-TPU TAS jobs (`512` TPUs = `100%` nominal, `14s` remaining). `984` `4`-TPU TAS jobs (`8s`) arrive on `cq-tas-capped` across `t=1s..17s` (**`1,048` workloads**).",
		ExpectedBehavior: "`cq-tas-capped` borrows **at most `256` TPUs** on top of its `512`-TPU `t0` load (`768 / 512 = 150.0%`, leaving `256` TPUs = `32` full nodes idle throughout the run!) and drains all `1,048` workloads cleanly.",
		ExpectedMetrics: []string{
			"`Section 5.1 (cq-tas-capped)`: `P90 / P99 = 150.0%` (`768 / 512` TPUs) and NEVER `> 150.0%`.",
			"`Section 5.4`: Cluster `EFFECTIVE SAT <= 75.0%` (`768 / 1,024` physical TPUs ceiling), `1,048` completed.",
		},
		MustNotHappen: []string{
			"`cq-tas-capped` exceeding `150.0%` (`768` TPUs) at `t=1s` (which would occur if `t0` TAS `PodGroup`s were missing from CQ quota accounting).",
		},
		Sec51Target:    "cq-tas-capped P90/P99 = 150.0% (768/512 TPUs)",
		Sec52Target:    "Capped at 768 TPUs (32 nodes idle)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~50%–75% (<= 75% physical cap, 1,048 completed)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	// st60: 144 Nodes (36 Racks, 1,152 TPUs), 1,080 Kueue Workloads + 16 Infra Pods — Hybrid Multi-API TAS & Scraper Stress
	inf, wf, ex = makeScaleInfra(144, true, nil), nil, nil
	inf = append(inf, makeInfraEvent(makeClusterQueue("cq-tas-hybrid", cqOpts{tpuQuota: 1152, cpuQuota: common.IntPtr(4608), memGiQuota: common.IntPtr(18432)})))
	inf = append(inf, makeInfraEvent(makeLocalQueue("lq-tas-hybrid", "cq-tas-hybrid")))
	for i := 0; i < 16; i++ {
		inf = append(inf, makeInitialPodEvents(initialPodOpts{
			podName: fmt.Sprintf("tas-sys-daemon-%02d", i), nodeName: fmt.Sprintf("st-node-%03d", i),
			remainingSec: common.Float64Ptr(14.0), tpuReq: common.IntPtr(4),
		})...)
	}
	for i := 0; i < 16; i++ {
		addT0Job(&inf, &wf, &ex, t0JobOpts{
			name: fmt.Sprintf("t0-tas-mjs-%02d", i), remainingSec: 12.0, fullDurationSec: common.Float64Ptr(12.0),
			lq: "lq-tas-hybrid", cq: "cq-tas-hybrid",
			nodeNames: []string{fmt.Sprintf("st-node-%03d", 16+i)}, tpuPerPod: common.IntPtr(4),
			tasLevel: "kubernetes.io/hostname",
		})
	}
	for i := 0; i < 16; i++ {
		addScaleT0BatchJob(&inf, &wf, &ex, scaleT0BatchJobOpts{
			name: fmt.Sprintf("t0-tas-mjob-%02d", i), remainingSec: 12.0, fullDurationSec: 12.0,
			lq: "lq-tas-hybrid", cq: "cq-tas-hybrid", nodeIndices: []int{32 + i},
			tpuPerPod: 4, tasRequired: "kubernetes.io/hostname", withTASPSA: true,
		})
	}
	for i := 0; i < 16; i++ {
		addScaleT0VanillaPodGroup(&inf, &wf, &ex, fmt.Sprintf("t0-tas-mpg-%02d", i), 12.0, "lq-tas-hybrid", "cq-tas-hybrid", []int{48 + i, 48 + i}, 2, "kubernetes.io/hostname")
	}
	for i := 0; i < 16; i++ {
		addScaleT0InfiniteDeployment(&inf, &wf, &ex, fmt.Sprintf("t0-tas-mdep-%02d", i), "lq-tas-hybrid", "cq-tas-hybrid", 64+i, 4, "kubernetes.io/hostname")
	}
	for i := 0; i < 816; i++ {
		arrT := 1.0 + 4.0*float64(i/204)
		addScaleArrivingBatchJob(&wf, &ex, scaleArrBatchJobOpts{
			name: fmt.Sprintf("arr-tas-mjob-%03d", i), arrivalSec: arrT, durationSec: 8.0,
			lq: "lq-tas-hybrid", cq: "cq-tas-hybrid", tpuPerPod: 4, tasRequired: "kubernetes.io/hostname",
		})
	}
	for i := 0; i < 100; i++ {
		addJob(&wf, &ex, jobOpts{
			name: fmt.Sprintf("arr-tas-mjs-%03d", i), arrivalSec: 3.0 + 5.0*float64(i/50), durationSec: 8.0,
			lq: "lq-tas-hybrid", cq: "cq-tas-hybrid", tpuPerPod: common.IntPtr(4),
			tasLevel: "kubernetes.io/hostname",
		})
	}
	for i := 0; i < 100; i++ {
		addScaleArrivingStandalonePod(&wf, &ex, fmt.Sprintf("arr-tas-mpod-%03d", i), 6.0+5.0*float64(i/50), 8.0, "lq-tas-hybrid", "cq-tas-hybrid", 4, "kubernetes.io/hostname")
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st60",
		Slug:             "scale-tas-hybrid-infra-infinite-144n-1080w",
		Category:         "12. Large-Scale TAS Preemption, Reclaim, Fair Sharing & Hybrid (>100 Nodes, >1,000 Workloads)",
		Title:            "144-Node, 1,080-Workload Hybrid Multi-API TAS + `infra-pods` + Infinite `Deployment` Scraper Stress",
		FeatureFocus:     "End-to-end TAS + `cluster-scraper` (`--hash-names` & plain) capstone combining `144` TAS nodes, `16` `infra-pods`, `64` multi-API `t0` TAS workloads (`JobSet`, `Job`, `PodGroup`, infinite `Deployment`), and `1,016` multi-API TAS arrivals",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st60-scale-tas-hybrid-infra-infinite-144n-1080w --no-skip-initial-offset --duration 85s",
		SetupSummary:     "144 nodes (`36` racks, `1,152` TPUs) with TAS, `cq-tas-hybrid` (`1,152` TPUs), `--duration 85s`. At `t0`: `16` unmanaged `infra-pods` (`64` TPUs, `14s`) + `64` TAS `t0` workloads (`16` `JobSet`s, `16` `Job`s, `16` `2`-pod vanilla `PodGroup`s, `16` infinite `Deployment`s = `256` TPUs, `80` `t0` Kueue pods). Arrivals: `816` TAS `Job`s + `100` TAS `JobSet`s + `100` standalone TAS `Pod`s (**`1,080` Kueue workloads** + `16` `infra-pods`).",
		ExpectedBehavior: "Separates `16` `infra-pods` (`infra-pods` namespace) from the `64` TAS `t0` workloads (`48` `InitialWorkloadPodGroup`s + `16` `Deployment`s, `80` Kueue `t0` pods with TAS `topologyAssignment`), completes all `1,064` finite TAS workloads within `85s`, retains `16` infinite `t0` TAS `Deployment`s as `ACTIVE AT END`, and round-trips cleanly through `cluster-scraper` (`--hash-names` & plain).",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Deployments: 16 Deployment(s) (16/16 replica(s) ready at t0)`, `Initial Kueue Workloads: 48 PodGroup(s) (64 pod(s))` (together the `64` TAS `t0` workloads with `80` pods), `Initial Infra Pods: 16`, `Workflows Submitted: 1016/1016`.",
			"`Section 5.4`: `Qualifying Workloads: 1080 (completed=1064, active_at_end=16)` and `FULL-DUR SAT <= 100%`.",
		},
		MustNotHappen: []string{
			"Any `infra-pod` assigned a Kueue `PodGroup` or any `PodGroup` doubled on `cluster-scraper` round-trip.",
			"`FULL-DUR SAT` exceeding `100%` due to the `16` infinite `t0` TAS `Deployment`s.",
		},
		Sec51Target:    "Peak ~100% (1,152/1,152 TPUs), floor 5.56% (64/1,152)",
		Sec52Target:    "Multi-API TAS drain < 70s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "1,064 completed + 16 active_at_end (FULL-DUR <= 100%)",
		InfraEvents:    inf,
		WorkflowEvents: wf,
		ExecEvents:     ex,
	})

	return scenarios
}

func buildScale15Scenarios() []*ScenarioSpec {
	return append(buildScalePartA(), buildScalePartB()...)
}
