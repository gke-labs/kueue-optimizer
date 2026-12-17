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

func buildFailurePreemptionPartA() []*ScenarioSpec {
	var scenarios []*ScenarioSpec

	// =========================================================================
	// CATEGORY 13 (st61 - st65): Mid-Scenario Node Failures & Placement Hot-Swap
	// =========================================================================

	// st61: Single-Node Failure TAS Hot-Swap Within Same Rack (0 Evictions)
	inf61 := makeFPBaseInfra(8, true, nil)
	inf61 = append(inf61,
		makeInfraEvent(makeClusterQueue("cq-tas-hs", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})),
		makeInfraEvent(makeLocalQueue("lq-tas-hs", "cq-tas-hs")),
		makeInfraEventAt(makeTASOrPlainNode(0, fpNodeOpts{
			withTopology: true, readyStatus: "False", unschedulable: true,
			extraTaints: []common.OrderedObj{common.Obj(common.K("key", "node.kubernetes.io/not-ready"), common.K("effect", "NoSchedule"))},
		}), 6.0, "Update"),
	)
	var wf61, ex61 []common.OrderedObj
	for rI := 0; rI < 2; rI++ {
		var unhealthy []string
		if rI == 0 {
			unhealthy = []string{"st-node-00"}
		}
		wEv, eEvs := makeFPBatchJobAndExecEvents(fpWorkOpts{
			name: fmt.Sprintf("job-tas-rack-%d", rI), arrivalSec: 0.0, admittedSec: common.Float64Ptr(0.0), durationSec: 16.0,
			lqName: "lq-tas-hs", cqName: "cq-tas-hs", numPods: 3, priorityClass: "p-standard",
			tasRequiredLevel: "cloud.google.com/gke-tpu-partition-2x2x4-id", backoffLimit: common.IntPtr(4),
			unhealthyNodes: unhealthy,
		})
		wf61 = append(wf61, wEv)
		ex61 = append(ex61, eEvs...)
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st61",
		Slug:             "tas-single-node-failure-hotswap-same-rack",
		Category:         "13. Mid-Scenario Node Failures & Placement Hot-Swap",
		Title:            "TAS Single-Node Failure In-Place Placement Hot-Swap (`0` Workload Evictions)",
		FeatureFocus:     "Kueue `TASFailedNodeReplacement` + `TASReplaceNodeOnPodTermination` hot-swaps a failed rack node (`st-node-00`) to a healthy spare node (`st-node-03`) in the same `2x2x4-id` rack without evicting the Workload",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st61-tas-single-node-failure-hotswap-same-rack",
		SetupSummary:     "8-node (`32`-TPU, `2` racks of `4` nodes: `p224-0` = `st-node-00..03`, `p224-1` = `st-node-04..07`) 7-level TAS cluster. Two `3`-pod (`12`-TPU) `Indexed` `Job`s (`backoffLimit: 4`, `podset-required-topology: 2x2x4-id`, `16s`) admit at `t=0s`, leaving `1` spare node per rack. At `t=6s`, `st-node-00` fails (`Ready=False`).",
		ExpectedBehavior: "Pod on `st-node-00` fails immediately (`NodeFailure`); `tas-node-reconciler` sets `unhealthyNodes=[st-node-00]`, Kueue hot-swaps `TopologyAssignment` in-place to spare `st-node-03` in `p224-0` with **zero Workload evictions**, `Job` controller creates 1 replacement pod ungated onto `st-node-03`, and both `Job`s complete cleanly. The replacement pod runs its full `16s` again, so the makespan is `6s + 16s = 22s` plus the `Job` controller's fixed `10s` pod-failure back-off (wall clock, not compressed by `--speedup`).",
		ExpectedMetrics: []string{
			"`Section 5.3 (Total Evictions)`: Strictly **`0`** (in-place TAS failed-node hot-swap, NOT a Workload eviction).",
			"`Execution Summary`: `workloads finished = 2`, `pods failed = 1`, `pods succeeded = 6` (`3 + 3`). In a chamber that keeps `st-node-00` `NotReady` for more than `5 min` of wall clock, the node taint manager deletes the failed pod and `pods failed` reads `0`.",
			"`Section 5.4`: Both `Job`s (`24` TPUs total) complete uninterrupted from Kueue's Workload perspective (`Excluded: 0`); **`~50%–55%`** in a long chamber (`384 / (32 × 22) = 54.5%` zero-backoff ceiling; `51.6%` at `--speedup 0.125` with `10s` Job backoff) and about `35%` at the documented length because of the `10s` back-off.",
			"`cluster-scraper`: Captures `Node` `Update` (`Ready=False`) + failed pod `Deleted` + replacement pod `New` on `st-node-03` in `infra.json`.",
		},
		MustNotHappen: []string{
			"`Section 5.3` reporting `>= 1` Workload eviction when a healthy spare node (`st-node-03`) exists in the same `2x2x4-id` rack.",
			"Replacement pod getting stuck `Pending` on `st-node-00` or failing to ungate onto `st-node-03`.",
		},
		Sec51Target:    "~54%–60% (58.0% theoretical: 408 / 704 TPU-s; 24/32 TPUs peak, quota of finished pods is returned)",
		Sec52Target:    "< 1.5s",
		Sec53Target:    "0 evictions (in-place hot-swap)",
		Sec54Target:    "~50%–55% (54.5% theoretical: 384 / 704 TPU-s; 2 completed, 0 evicted)",
		InfraEvents:    inf61,
		WorkflowEvents: wf61,
		ExecEvents:     ex61,
	})

	// st62: Node Deletion Hot-Swap + Dynamic Replacement Node Addition
	inf62 := makeFPBaseInfra(8, true, nil)
	inf62 = append(inf62,
		makeInfraEvent(makeClusterQueue("cq-tas-del", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})),
		makeInfraEvent(makeLocalQueue("lq-tas-del", "cq-tas-del")),
		makeInfraEventAt(makeTASOrPlainNode(0, fpNodeOpts{withTopology: true}), 5.0, "Deleted"),
		makeInfraEventAt(makeTASOrPlainNode(8, fpNodeOpts{withTopology: true, rackOverride: common.IntPtr(0)}), 11.0, "New"),
	)
	var wf62, ex62 []common.OrderedObj
	for rI := 0; rI < 2; rI++ {
		var unhealthy []string
		if rI == 0 {
			unhealthy = []string{"st-node-00"}
		}
		wEv, eEvs := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
			name: fmt.Sprintf("js-wave1-hs-%d", rI), arrivalSec: 0.0, admittedSec: common.Float64Ptr(0.0), durationSec: 14.0,
			lqName: "lq-tas-del", cqName: "cq-tas-del", numPods: 3, priorityClass: "p-standard",
			tasRequiredLevel: "cloud.google.com/gke-tpu-partition-2x2x4-id", backoffLimit: common.IntPtr(4),
			unhealthyNodes: unhealthy,
		})
		wf62 = append(wf62, wEv)
		ex62 = append(ex62, eEvs...)
	}
	for rI := 0; rI < 2; rI++ {
		wEv, eEvs := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
			name: fmt.Sprintf("js-wave2-rack4-%d", rI), arrivalSec: 9.0, admittedSec: common.Float64Ptr(20.0), durationSec: 10.0,
			lqName: "lq-tas-del", cqName: "cq-tas-del", numPods: 4, priorityClass: "p-standard",
			tasRequiredLevel: "cloud.google.com/gke-tpu-partition-2x2x4-id", backoffLimit: common.IntPtr(2),
		})
		wf62 = append(wf62, wEv)
		ex62 = append(ex62, eEvs...)
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st62",
		Slug:             "tas-node-deleted-hotswap-and-scaleup",
		Category:         "13. Mid-Scenario Node Failures & Placement Hot-Swap",
		Title:            "TAS Mid-Run Node Deletion Hot-Swap + Post-`t0` Replacement Node Scale-Up",
		FeatureFocus:     "`Node` `Deleted` hot-swap (`!nodeExists` immediate replacement onto spare `st-node-03`) followed by post-`t0` `Node` `New` (`st-node-08` joining rack `p224-0`) unblocking full-rack `4`-node Wave-2 `JobSet`s",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st62-tas-node-deleted-hotswap-and-scaleup",
		SetupSummary:     "8-node (`32`-TPU) TAS cluster (`2` racks of `4` nodes). Wave 1 (`t=0s`): two `3`-pod TAS `JobSet`s (`backoffLimit: 4`, `14s`). At `t=5s`, `st-node-00` is **Deleted** (`EventDeleted`), triggering hot-swap to `st-node-03`. Wave 2 (`t=9s`): two `4`-pod full-rack TAS `JobSet`s (`10s`) arrive; at `t=11s`, replacement `st-node-08` joins `p224-0` (`EventNew`).",
		ExpectedBehavior: "Wave 1 survives `st-node-00` deletion with `0` Workload evictions via hot-swap to `st-node-03`. Adding `st-node-08` restores `p224-0` to `4` healthy nodes (`st-node-01,02,03,08`), allowing both `4`-pod full-rack Wave-2 `JobSet`s to admit and succeed once Wave 1 finishes.",
		ExpectedMetrics: []string{
			"`Section 5.3 (Total Evictions)`: Strictly **`0`**.",
			"`Execution Summary`: All **`4/4` `JobSet`s** complete (`workloads finished = 4`). Note: failed pods deleted by node deletion or node taint-manager GC (when a failed node remains `NotReady` for `> 5 min` wall clock in slowed-down runs) may reduce `pods failed` to `0`.",
			"`Section 5.4`: **`~67%–72%`** in a long chamber (`656 / 936` TPU-s = `70.1%` over the `30s` makespan with `6s` at `28` TPUs between `t=5s` and `t=11s`; zero-overhead `29s` makespan = `656 / 904 = 72.6%`) and about `48%` at the documented length because of the `Job` controller's fixed `10s` pod-failure back-off.",
			"`cluster-scraper`: `infra.json` records `Node` `Deleted` (`st-node-00`) at `t≈5s` and `Node` `New` (`st-node-08`) at `t≈11s` via real-time `watchNodesLoop`.",
		},
		MustNotHappen: []string{
			"Wave-2 `4`-node full-rack `JobSet` deadlocking in `Pending` (would happen if post-`t0` `Node` `New` `st-node-08` were ignored).",
			"Wave-1 `JobSet` getting evicted when `st-node-00` is deleted while `st-node-03` is idle in `p224-0`.",
		},
		Sec51Target:    "~75%–88%",
		Sec52Target:    "Wave 1 < 1.5s, Wave 2 ~10s–12s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~67%–72% (70.1% over 30s: 656 / 936 TPU-s; 4 completed)",
		InfraEvents:    inf62,
		WorkflowEvents: wf62,
		ExecEvents:     ex62,
	})

	// st63: TAS Node Failure With Zero Spare Nodes -> FailFast Eviction + Node Recovery (Twin of st61)
	inf63 := makeFPBaseInfra(8, true, nil)
	inf63 = append(inf63,
		makeInfraEvent(makeClusterQueue("cq-tas-ff", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})),
		makeInfraEvent(makeLocalQueue("lq-tas-ff", "cq-tas-ff")),
		makeInfraEventAt(makeTASOrPlainNode(0, fpNodeOpts{
			withTopology: true, readyStatus: "False", unschedulable: true,
			extraTaints: []common.OrderedObj{common.Obj(common.K("key", "node.kubernetes.io/not-ready"), common.K("effect", "NoSchedule"))},
		}), 6.0, "Update"),
		makeInfraEventAt(makeTASOrPlainNode(0, fpNodeOpts{withTopology: true, readyStatus: "True"}), 13.0, "Update"),
	)
	var wf63, ex63 []common.OrderedObj
	for rI := 0; rI < 2; rI++ {
		admSec := 0.0
		var slices []partialSlice
		var unhealthy []string
		if rI == 0 {
			admSec = 13.0
			slices = []partialSlice{{0.0, 6.0, "NodeFailure", false}}
			unhealthy = []string{"st-node-00"}
		}
		wEv, eEvs := makeFPBatchJobAndExecEvents(fpWorkOpts{
			name: fmt.Sprintf("job-tas-fullrack-%d", rI), arrivalSec: 0.0, admittedSec: common.Float64Ptr(admSec), durationSec: 14.0,
			lqName: "lq-tas-ff", cqName: "cq-tas-ff", numPods: 4, priorityClass: "p-standard",
			tasRequiredLevel: "cloud.google.com/gke-tpu-partition-2x2x4-id", backoffLimit: common.IntPtr(6),
			partialSlices: slices, unhealthyNodes: unhealthy,
		})
		wf63 = append(wf63, wEv)
		ex63 = append(ex63, eEvs...)
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st63",
		Slug:             "tas-node-failure-no-spare-failfast-evict",
		Category:         "13. Mid-Scenario Node Failures & Placement Hot-Swap",
		Title:            "TAS Node Failure With Zero Spare Nodes — `FailFast` `NodeFailures` Eviction & Recovery (Twin of st61)",
		FeatureFocus:     "Direct A/B twin of `st61` using `4`-pod full-rack `Job`s (`0` spare nodes in `p224-0`): `TASFailedNodeReplacementFailFast` immediately evicts with `NodeFailures`, then re-admits once `st-node-00` recovers at `t=13s`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st63-tas-node-failure-no-spare-failfast-evict",
		SetupSummary:     "Identical 8-node (`32`-TPU, `2` racks of `4` nodes) TAS cluster and `t=6s` `st-node-00` failure as `st61`, except both `Job`s request **all `4` nodes (`16` TPUs) per rack** (`0` spare nodes). At `t=13s`, `st-node-00` recovers (`Ready=True`).",
		ExpectedBehavior: "Healthy rack `p224-1`'s `Job` finishes uninterrupted at `t≈14s`. Affected rack `p224-0`'s `Job` cannot hot-swap (`0` spare nodes in `p224-0`), so Kueue immediately evicts its Workload (`NodeFailures`) at `t≈6s`, holds it suspended while `st-node-00` is down (`6s–13s`), and re-admits it at `t≈13s` to run `14s` to completion.",
		ExpectedMetrics: []string{
			"`Section 5.3 (Total Evictions)`: **`1` eviction** (`NodeFailures` — contrasting with `0` in `st61`).",
			"`Execution Summary`: Both `2/2` `Job`s finish (`workloads finished = 2`). Note: in a slowed-down chamber where `st-node-00` stays `NotReady` for `> 5 min` of wall clock (or once evicted pods are GC'd), the node taint manager deletes the failed pod and `pods failed` can read `0`.",
			"`Section 5.4`: **`~49%–53%`** in a long chamber. The evicted `Job` restarts its full `14s` at `t=13s`, so the makespan is `27s` and the ceiling is `448 / (32 × 27) = 51.9%`; about `43%` at the documented length.",
			"`cluster-scraper`: Emits `PartialExecution` (`interruptionReason: 'NodeFailure'`, `preempted: false`) at `t≈6s`, followed by re-`Admitted` at `t≈13s` and `FullExecution` (`~14s`).",
		},
		MustNotHappen: []string{
			"`Section 5.3` reporting `0` evictions when `0` spare nodes exist in the required `2x2x4-id` rack.",
			"`cluster-scraper` mislabeling a `NodeFailures` eviction as `preempted: true`.",
		},
		Sec51Target:    "~60%–69% (62.9% theoretical)",
		Sec52Target:    "< 2.0s initial, re-admit ~7s after evict (3-adm AVG ~2.3s–2.6s)",
		Sec53Target:    "1 eviction (NodeFailures)",
		Sec54Target:    "~49%–53% (51.9% theoretical: 448 / 864 TPU-s; 6s aborted slice excluded)",
		InfraEvents:    inf63,
		WorkflowEvents: wf63,
		ExecEvents:     ex63,
	})

	// st64: Multi-Node Failure on Same TAS Workload
	inf64 := makeFPBaseInfra(8, true, nil)
	inf64 = append(inf64,
		makeInfraEvent(makeClusterQueue("cq-tas-multi", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})),
		makeInfraEvent(makeLocalQueue("lq-tas-multi", "cq-tas-multi")),
	)
	for _, f := range []struct {
		idx int
		t   float64
	}{{0, 4.0}, {1, 8.0}} {
		inf64 = append(inf64, makeInfraEventAt(makeTASOrPlainNode(f.idx, fpNodeOpts{
			withTopology: true, readyStatus: "False", unschedulable: true,
			extraTaints: []common.OrderedObj{common.Obj(common.K("key", "node.kubernetes.io/not-ready"), common.K("effect", "NoSchedule"))},
		}), f.t, "Update"))
	}
	wEv64, eEvs64 := makeFPBatchJobAndExecEvents(fpWorkOpts{
		name: "job-tas-block-4n", arrivalSec: 0.0, admittedSec: common.Float64Ptr(8.5), durationSec: 13.0,
		lqName: "lq-tas-multi", cqName: "cq-tas-multi", numPods: 4, priorityClass: "p-standard",
		tasRequiredLevel: "cloud.google.com/gce-topology-block", backoffLimit: common.IntPtr(8),
		partialSlices:  []partialSlice{{0.0, 8.0, "NodeFailure", false}},
		unhealthyNodes: []string{"st-node-00", "st-node-01"},
	})
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st64",
		Slug:             "tas-multi-node-failure-eviction-and-readmit",
		Category:         "13. Mid-Scenario Node Failures & Placement Hot-Swap",
		Title:            "TAS Sequential Dual-Node Failure — 1st Node Hot-Swaps, 2nd Node Evicts & Re-Admits on Healthy Spares",
		FeatureFocus:     "Sequential two-node failure (`st-node-00` at `t=4s`, `st-node-01` at `t=8s`) on a `4`-pod block-level TAS `Job` with `8` block nodes (`6` remain healthy): verifies multi-node `NodeFailures` eviction and immediate re-admission onto the `6` remaining healthy nodes",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st64-tas-multi-node-failure-eviction-and-readmit",
		SetupSummary:     "8-node (`32`-TPU) single-block (`st-block-00`) TAS cluster. One `4`-pod (`16`-TPU) `Job` (`backoffLimit: 8`, `podset-required-topology: gce-topology-block`, `13s`) admits at `t=0s`. `st-node-00` fails at `t=4s`; `st-node-01` fails at `t=8s` (`6` healthy nodes = `24` TPUs remain available in `st-block-00`).",
		ExpectedBehavior: "At `t=4s`, `st-node-00` hot-swaps in-place to a spare node. Wait: if Kueue clears `unhealthyNodes` before `t=8s`, `st-node-01` ALSO hot-swaps in-place (`0` evictions), OR if both overlap in `unhealthyNodes`, Kueue evicts (`1` `NodeFailures` eviction) and immediately re-admits onto 4 of the 6 healthy nodes (`st-node-02..07`) — in both cases completing cleanly while `st-node-00/01` stay `NotReady`!",
		ExpectedMetrics: []string{
			"`Execution Summary`: `workloads finished = 1` despite `2` permanently failed nodes (`st-node-00`, `st-node-01`). Note: in a slowed-down chamber keeping `st-node-00`/`st-node-01` `NotReady` for `> 5 min` of wall clock, the node taint manager deletes failed pods and `pods failed` can read `0`.",
			"`Section 5.4`: **`~27%–31%`** in a long chamber. Each replacement pod runs its full `13s` again (`t=4s→17s`, `t=8s→21s`), so the zero-overhead makespan is `21s` (`208 / (32 × 21) = 208 / 672 = 31.0%`) or `22s` (`208 / 704 = 29.5%`, and `208 / (32 × 21.5) = 30.2%` on the 1-eviction path); about `22%` at the documented length because of the `Job` controller's `10s` and `20s` pod-failure back-offs.",
			"`KWOK Nodes`: `st-node-00` and `st-node-01` remain `Ready=False` (`node-failed=true`), proving `Stage/node-initialize` never resurrects failed nodes prematurely.",
			"`cluster-scraper`: Records both `Node` `Update` (`Ready=False`) events in `infra.json` and pod replacements onto `st-node-02..07`.",
		},
		MustNotHappen: []string{
			"KWOK `Stage/node-initialize` flipping `st-node-00` or `st-node-01` back to `Ready=True` while `kueue-optimizer.gke.io/node-failed=true` is set.",
			"`job-tas-block-4n` failing to finish when `6` healthy nodes (`24` TPUs >= `16` TPUs) remain in `st-block-00`.",
		},
		Sec51Target:    "~35%–40% on 0-eviction path (38.1%: 256/672) or ~45%–50% on 1-eviction path (48.8%: 336/688)",
		Sec52Target:    "< 1.5s",
		Sec53Target:    "0–1 evictions (timing of 1st swap vs 2nd fault)",
		Sec54Target:    "~27%–31% (31.0% @21s: 208 / 672 TPU-s; 29.5% @22s: 208 / 704 TPU-s)",
		InfraEvents:    inf64,
		WorkflowEvents: []common.OrderedObj{wEv64},
		ExecEvents:     eEvs64,
	})

	// st65: Non-TAS Quota Cluster Node Failure + Pod Rescheduling + High-Priority Preemption + Node Recovery
	inf65 := makeFPBaseInfra(8, false, []prioPair{{"p-low", 100}, {"p-high", 1000}})
	inf65 = append(inf65,
		makeInfraEvent(makeClusterQueue("cq-nontas-nf", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512), withinCQ: "LowerPriority"})),
		makeInfraEvent(makeLocalQueue("lq-nontas-nf", "cq-nontas-nf")),
		makeInfraEventAt(makeTASOrPlainNode(0, fpNodeOpts{
			withTopology: false, readyStatus: "False", unschedulable: true,
			extraTaints: []common.OrderedObj{common.Obj(common.K("key", "node.kubernetes.io/unreachable"), common.K("effect", "NoExecute"))},
		}), 5.0, "Update"),
		makeInfraEventAt(makeTASOrPlainNode(0, fpNodeOpts{withTopology: false, readyStatus: "True"}), 16.0, "Update"),
	)
	var wf65, ex65 []common.OrderedObj
	for i := 0; i < 6; i++ {
		admSec := 0.0
		var slices []partialSlice
		if i >= 4 {
			admSec = 21.0
			slices = []partialSlice{{0.0, 9.0, "Preempted", true}}
		}
		wEv, eEvs := makeFPBatchJobAndExecEvents(fpWorkOpts{
			name: fmt.Sprintf("job-low-%d", i), arrivalSec: 0.0, admittedSec: common.Float64Ptr(admSec), durationSec: 16.0,
			lqName: "lq-nontas-nf", cqName: "cq-nontas-nf", numPods: 1, priorityClass: "p-low",
			backoffLimit: common.IntPtr(4), partialSlices: slices,
		})
		wf65 = append(wf65, wEv)
		ex65 = append(ex65, eEvs...)
	}
	for i := 0; i < 4; i++ {
		wEv, eEvs := makeFPBatchJobAndExecEvents(fpWorkOpts{
			name: fmt.Sprintf("job-high-%d", i), arrivalSec: 9.0, admittedSec: common.Float64Ptr(9.0), durationSec: 11.0,
			lqName: "lq-nontas-nf", cqName: "cq-nontas-nf", numPods: 1, priorityClass: "p-high",
			backoffLimit: common.IntPtr(2),
		})
		wf65 = append(wf65, wEv)
		ex65 = append(ex65, eEvs...)
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st65",
		Slug:             "nontas-node-failure-reschedule-preemption-and-recovery",
		Category:         "13. Mid-Scenario Node Failures & Placement Hot-Swap",
		Title:            "Non-TAS `NoExecute` Node Failure Pod Rescheduling + `LowerPriority` Preemption + Node Recovery",
		FeatureFocus:     "Quota-only (non-TAS) `NoExecute` node failure reschedules replacement pod onto spare node (`0` node-failure evictions), followed by `p-high` arrival preempting `2` `p-low` jobs (`40 > 32` TPUs) and `st-node-00` recovery",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st65-nontas-node-failure-reschedule-preemption-and-recovery",
		SetupSummary:     "8-node (`32`-TPU) non-TAS cluster, `withinClusterQueue: LowerPriority`. Six `1`-node `p-low (100)` `Job`s (`24` TPUs, `16s`) start at `t=0s` (`2` spare nodes). At `t=5s`, `st-node-00` fails with `NoExecute` taint (pod reschedules to spare node). At `t=9s`, four `1`-node `p-high (1000)` `Job`s (`16` TPUs, `11s`) arrive (`24 + 16 = 40 > 32` quota). At `t=16s`, `st-node-00` recovers.",
		ExpectedBehavior: "The `t=5s` node failure kills `1` pod, which `Job` controller reschedules onto an idle healthy node without Workload eviction. At `t=9s`, `4` `p-high` jobs preempt exact **`2` `p-low` jobs** (`InClusterQueue`). At `t=16s`, `st-node-00` recovers and all `10` jobs complete.",
		ExpectedMetrics: []string{
			"`Section 5.3 (Total Evictions)`: **`2` evictions** (`InClusterQueue` preemption of `2` `p-low` jobs at `t=9s`).",
			"`Section 5.2`: `p-high (1000)` wait `< 2.0s`.",
			"`Section 5.4`: **`~52%–56%`** in a long chamber. The 2 preempted `p-low` jobs restart their full `16s` at `t=16s`, so the makespan is `32s` and the ceiling is `560 / (32 × 32) = 560 / 1,024 = 54.7%`; about `49%` at the documented length.",
			"`Execution Summary`: All **`10/10` `Job`s** finish (`workloads finished = 10`). Note: in a slowed-down chamber where `st-node-00` stays `NotReady` for `> 5 min` of wall clock (or once preempted/failed pods are GC'd), the node taint manager deletes failed pods and `pods failed` can read `0`.",
		},
		MustNotHappen: []string{
			"`p-high` jobs stalling behind `NotReady` `st-node-00` or failing to preempt `2` `p-low` jobs.",
			"`st-node-00` failing to recover at `t=16s`.",
		},
		Sec51Target:    "~64%–73%",
		Sec52Target:    "p-high wait < 2.0s",
		Sec53Target:    "2 evictions (InClusterQueue)",
		Sec54Target:    "~52%–56% (54.7% theoretical: 560 / 1,024 TPU-s; 10 completed)",
		InfraEvents:    inf65,
		WorkflowEvents: wf65,
		ExecEvents:     ex65,
	})

	// =========================================================================
	// CATEGORY 14 (part 1: st66 - st68)
	// =========================================================================

	// st66: waitForPodsReady Timeout Evicts Stuck Pods at Native 1.0x Speedup
	inf66 := makeFPBaseInfra(4, false, nil)
	inf66 = append(inf66,
		makeInfraEvent(makeClusterQueue("cq-wfpr-1x", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256)})),
		makeInfraEvent(makeLocalQueue("lq-wfpr-1x", "cq-wfpr-1x")),
	)
	var wf66, ex66 []common.OrderedObj
	wStuck66, eStuck66 := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
		name: "js-stuck-1x", arrivalSec: 0.0, admittedSec: common.Float64Ptr(0.0), durationSec: 12.0,
		lqName: "lq-wfpr-1x", cqName: "cq-wfpr-1x", numPods: 4, priorityClass: "p-standard",
		startupDelaySec: common.Float64Ptr(60.0), recordFull: common.BoolPtr(false),
		partialSlices:   []partialSlice{{0.0, 8.0, "PodsReadyTimeout", false}},
		trueDurationSec: common.Float64Ptr(20.0),
	})
	wf66 = append(wf66, wStuck66)
	ex66 = append(ex66, eStuck66...)
	for i := 0; i < 2; i++ {
		wH, eH := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
			name: fmt.Sprintf("js-healthy-1x-%d", i), arrivalSec: 1.0, admittedSec: common.Float64Ptr(8.5), durationSec: 10.0,
			lqName: "lq-wfpr-1x", cqName: "cq-wfpr-1x", numPods: 2, priorityClass: "p-standard",
		})
		wf66 = append(wf66, wH)
		ex66 = append(ex66, eH...)
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st66",
		Slug:             "wfpr-timeout-evicts-stuck-pods-native",
		Category:         "14. waitForPodsReady Timeout Scaling (`--speedup` & `--duration`)",
		Title:            "`waitForPodsReady` Timeout Evicts Unready Stuck Workload at Native `1.0x` Speedup",
		FeatureFocus:     "Baseline `waitForPodsReady.timeout = 8s` (`--wait-for-pods-ready-backoff-limit 0`) evicting & deactivating a slow-starting `60s`-delay `JobSet` at `t≈8s` so healthy queued `JobSet`s admit and complete",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st66-wfpr-timeout-evicts-stuck-pods-native --wait-for-pods-ready-timeout 8s --wait-for-pods-ready-backoff-limit 0 --wait-for-pods-ready-backoff-base 2s",
		SetupSummary:     "4-node (`16`-TPU) cluster with `--wait-for-pods-ready-timeout 8s --wait-for-pods-ready-backoff-limit 0`. `js-stuck-1x` (`4` pods = `16` TPUs, `pod-startup-delay-seconds: 60`) arrives at `t=0s`; two healthy `2`-pod (`8`-TPU, `10s`) `JobSet`s arrive at `t=1s`.",
		ExpectedBehavior: "`js-stuck-1x` reserves `16/16` TPUs at `t=0s` but stays `PodsReady=False` past `8s`. At `t≈8s`, Kueue evicts and deactivates `js-stuck-1x` (`RequeuingLimitExceeded` / `PodsReadyTimeout`), freeing all `16` TPUs so `js-healthy-1x-0` and `js-healthy-1x-1` admit at `t≈8s` (`wait ≈ 7s–9s`) and finish at `t≈18s`.",
		ExpectedMetrics: []string{
			"`Section 5.3 (Total Evictions)`: **`1` eviction** (`Deactivated` / `PodsReadyTimeout`).",
			"`Section 5.2`: Healthy jobs wait `~7s–9s` (`AVG` across all 3 admissions `~5s–6.5s`).",
			"`cluster-scraper`: Records `PartialExecution` (`interruptionReason: 'PodsReadyTimeout'`, `preempted: false`) for `js-stuck-1x` and `FullExecution` (`~10s`) for both healthy jobs.",
		},
		MustNotHappen: []string{
			"`js-stuck-1x` holding `16/16` TPUs for `60s` instead of getting evicted at `~8s`.",
			"`run_scenario_replay` hanging forever waiting for deactivated `js-stuck-1x` (`spec.active=false`).",
		},
		Sec51Target:    "~85%–98% (quota reserved during stuck + healthy)",
		Sec52Target:    "AVG ~5s–7s (healthy wait ~7.5s)",
		Sec53Target:    "1 eviction (PodsReadyTimeout/Deactivated)",
		Sec54Target:    "~48%–62% (only healthy 10s wave counts)",
		InfraEvents:    inf66,
		WorkflowEvents: wf66,
		ExecEvents:     ex66,
	})

	// st67: waitForPodsReady Timeout Scales Proportional to --speedup 5 (Exact Wall-Clock Twin of st66)
	inf67 := makeFPBaseInfra(4, false, nil)
	inf67 = append(inf67,
		makeInfraEvent(makeClusterQueue("cq-wfpr-5x", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256)})),
		makeInfraEvent(makeLocalQueue("lq-wfpr-5x", "cq-wfpr-5x")),
	)
	var wf67, ex67 []common.OrderedObj
	wStuck67, eStuck67 := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
		name: "js-stuck-5x", arrivalSec: 0.0, admittedSec: common.Float64Ptr(0.0), durationSec: 60.0,
		lqName: "lq-wfpr-5x", cqName: "cq-wfpr-5x", numPods: 4, priorityClass: "p-standard",
		startupDelaySec: common.Float64Ptr(300.0), recordFull: common.BoolPtr(false),
		partialSlices:   []partialSlice{{0.0, 40.0, "PodsReadyTimeout", false}},
		trueDurationSec: common.Float64Ptr(100.0),
	})
	wf67 = append(wf67, wStuck67)
	ex67 = append(ex67, eStuck67...)
	for i := 0; i < 2; i++ {
		wH, eH := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
			name: fmt.Sprintf("js-healthy-5x-%d", i), arrivalSec: 5.0, admittedSec: common.Float64Ptr(42.5), durationSec: 50.0,
			lqName: "lq-wfpr-5x", cqName: "cq-wfpr-5x", numPods: 2, priorityClass: "p-standard",
		})
		wf67 = append(wf67, wH)
		ex67 = append(ex67, eH...)
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st67",
		Slug:             "wfpr-timeout-scales-with-speedup",
		Category:         "14. waitForPodsReady Timeout Scaling (`--speedup` & `--duration`)",
		Title:            "`waitForPodsReady` Timeout Scaled by `--speedup 5` (`40s` Raw -> `8s` Wall — Exact Twin of st66)",
		FeatureFocus:     "Direct `5x` time-compressed twin of `st66`: `--speedup 5 --wait-for-pods-ready-timeout 40s` automatically compresses `waitForPodsReady.timeout` (`40s -> 8s`), `backoffBaseSeconds` (`10s -> 2s`), and `pod-startup-delay-seconds` (`300s -> 60s`) to match `st66` wall-for-wall",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st67-wfpr-timeout-scales-with-speedup --speedup 5 --wait-for-pods-ready-timeout 40s --wait-for-pods-ready-backoff-limit 0 --wait-for-pods-ready-backoff-base 10s",
		SetupSummary:     "Identical 4-node (`16`-TPU) cluster as `st66` with all raw trace timings multiplied by `5x` (`timeout=40s`, `startup-delay=300s`, healthy arrival `5s`, healthy duration `50s`), replayed at `--speedup 5`.",
		ExpectedBehavior: "`ResolveWaitForPodsReadyConfig` divides `40s / 5 = 8s` wall timeout (`10s / 5 = 2s` backoff) and `pkg/runner` divides `300s / 5 = 60s` pod startup delay and `50s / 5 = 10s` execution — reproducing `st66`'s `~8s` wall eviction and `~18s` total wall runtime instead of stalling `40s`!",
		ExpectedMetrics: []string{
			"`Chamber Banner`: Prints `WaitForPodsReady: [timeout=8s (raw 40s), backoffBase=2s, backoffLimit=0]`.",
			"`Section 5.3 (Total Evictions)`: **`1` eviction**, matching `st66`.",
			"`Wall-Clock Duration`: **`~18s–22s`** (matching `st66`, NOT `50s+` as would happen if `40s` timeout were left unscaled).",
		},
		MustNotHappen: []string{
			"Wall-clock runtime exceeding `35s` (which would indicate `waitForPodsReady.timeout=40s` was NOT divided by `--speedup 5`).",
		},
		Sec51Target:    "~85%–98% (matches st66)",
		Sec52Target:    "AVG ~5s–7s wall (matches st66)",
		Sec53Target:    "1 eviction (matches st66)",
		Sec54Target:    "~48%–62% (matches st66)",
		InfraEvents:    inf67,
		WorkflowEvents: wf67,
		ExecEvents:     ex67,
	})

	// st68: waitForPodsReady Timeout Clamped to --duration Budget
	inf68 := makeFPBaseInfra(4, false, nil)
	inf68 = append(inf68,
		makeInfraEvent(makeClusterQueue("cq-wfpr-cap", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256)})),
		makeInfraEvent(makeLocalQueue("lq-wfpr-cap", "cq-wfpr-cap")),
	)
	var wf68, ex68 []common.OrderedObj
	wStuck68, eStuck68 := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
		name: "js-stuck-unready", arrivalSec: 0.0, admittedSec: common.Float64Ptr(0.0), durationSec: 10.0,
		lqName: "lq-wfpr-cap", cqName: "cq-wfpr-cap", numPods: 4, priorityClass: "p-standard",
		neverReady: true, recordFull: common.BoolPtr(false),
		partialSlices:   []partialSlice{{0.0, 12.0, "PodsReadyTimeout", false}},
		trueDurationSec: common.Float64Ptr(25.0),
	})
	wf68 = append(wf68, wStuck68)
	ex68 = append(ex68, eStuck68...)
	for i := 0; i < 2; i++ {
		wH, eH := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
			name: fmt.Sprintf("js-healthy-cap-%d", i), arrivalSec: 1.0, admittedSec: common.Float64Ptr(12.5), durationSec: 8.0,
			lqName: "lq-wfpr-cap", cqName: "cq-wfpr-cap", numPods: 2, priorityClass: "p-standard",
		})
		wf68 = append(wf68, wH)
		ex68 = append(ex68, eH...)
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st68",
		Slug:             "wfpr-timeout-clamped-to-duration",
		Category:         "14. waitForPodsReady Timeout Scaling (`--speedup` & `--duration`)",
		Title:            "`waitForPodsReady` Long `10m` Timeout Clamped to `--duration 24s` (`effective = 12s`)",
		FeatureFocus:     "Automatic clamping of `--wait-for-pods-ready-timeout 10m` to `50%` of `--duration 24s` (`12s`) so `PodsReadyTimeout` fires inside bounded chamber runs and unblocks healthy peers before test cutoff",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st68-wfpr-timeout-clamped-to-duration --duration 24s --wait-for-pods-ready-timeout 10m --wait-for-pods-ready-backoff-limit 0",
		SetupSummary:     "4-node (`16`-TPU) cluster run with `--duration 24s --wait-for-pods-ready-timeout 10m --wait-for-pods-ready-backoff-limit 0`. `js-stuck-unready` (`pod-never-ready: true`, `16` TPUs) arrives at `t=0s`; two healthy `2`-pod (`8`-TPU, `8s`) `JobSet`s arrive at `t=1s`.",
		ExpectedBehavior: "`resolve_wait_for_pods_ready_config` clamps `600s` (`10m`) down to `0.5 * 24s = 12s` (`clamped-to-duration`). At `t≈12s`, Kueue evicts and deactivates `js-stuck-unready`, and both `8s` healthy `JobSet`s admit at `t≈12s` and finish at `t≈20s` (well inside the `24s` test budget).",
		ExpectedMetrics: []string{
			"`Chamber Banner`: Prints `WaitForPodsReady: [timeout=12s (raw 600s), clamped-to-duration, backoffLimit=0]`.",
			"`Section 5.3 (Total Evictions)`: **`1` eviction** (would be `0` if `10m` were left unclamped over `24s`).",
			"`Execution Summary`: Both healthy `JobSet`s finish (`workloads finished = 3` including deactivated stuck workload).",
		},
		MustNotHappen: []string{
			"`Section 5.3` reporting `0` evictions or `Section 5.4` reporting `0.0%` goodput over the `24s` window.",
		},
		Sec51Target:    "~85%–100%",
		Sec52Target:    "healthy wait ~11s–12s",
		Sec53Target:    "1 eviction (clamped 12s timeout)",
		Sec54Target:    "~35%–50% (2 healthy 8s jobs)",
		InfraEvents:    inf68,
		WorkflowEvents: wf68,
		ExecEvents:     ex68,
	})

	return scenarios
}
