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

func buildFailurePreemptionPartB() []*ScenarioSpec {
	var scenarios []*ScenarioSpec

	// st69: waitForPodsReady recoveryTimeout After Mid-Run Node Failure
	inf69 := makeFPBaseInfra(4, false, nil)
	inf69 = append(inf69,
		makeInfraEvent(makeClusterQueue("cq-wfpr-rec", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256)})),
		makeInfraEvent(makeLocalQueue("lq-wfpr-rec", "cq-wfpr-rec")),
		makeInfraEventAt(makeTASOrPlainNode(0, fpNodeOpts{
			withTopology: false, readyStatus: "False", unschedulable: true,
			extraTaints: []common.OrderedObj{common.Obj(common.K("key", "node.kubernetes.io/unreachable"), common.K("effect", "NoExecute"))},
		}), 4.0, "Update"),
		makeInfraEventAt(makeTASOrPlainNode(0, fpNodeOpts{withTopology: false, readyStatus: "True"}), 18.0, "Update"),
	)
	var wf69, ex69 []common.OrderedObj
	wRec, eRec := makeFPBatchJobAndExecEvents(fpWorkOpts{
		name: "job-4n-recover", arrivalSec: 0.0, admittedSec: common.Float64Ptr(18.5), durationSec: 12.0,
		lqName: "lq-wfpr-rec", cqName: "cq-wfpr-rec", numPods: 4, priorityClass: "p-standard",
		backoffLimit: common.IntPtr(6), partialSlices: []partialSlice{{0.0, 10.0, "PodsReadyTimeout", false}},
	})
	wf69 = append(wf69, wRec)
	ex69 = append(ex69, eRec...)
	for i := 0; i < 2; i++ {
		wP, eP := makeFPBatchJobAndExecEvents(fpWorkOpts{
			name: fmt.Sprintf("job-1n-peer-%d", i), arrivalSec: 1.0, admittedSec: common.Float64Ptr(10.5), durationSec: 7.0,
			lqName: "lq-wfpr-rec", cqName: "cq-wfpr-rec", numPods: 1, priorityClass: "p-standard",
			backoffLimit: common.IntPtr(2),
		})
		wf69 = append(wf69, wP)
		ex69 = append(ex69, eP...)
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st69",
		Slug:             "wfpr-recovery-timeout-after-node-failure",
		Category:         "14. waitForPodsReady Timeout Scaling (`--speedup` & `--duration`)",
		Title:            "`waitForPodsReady.recoveryTimeout` Eviction After Mid-Run Node Failure Frees Healthy Nodes for Peers",
		FeatureFocus:     "`waitForPodsReady.recoveryTimeout = 6s` evicting a running `4`-node `Job` whose replacement pod stalls `Pending` after `st-node-00` fails at `t=4s`, freeing the `3` healthy nodes for `1`-node peer jobs before `st-node-00` recovers at `t=18s`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st69-wfpr-recovery-timeout-after-node-failure --wait-for-pods-ready-timeout 20s --wait-for-pods-ready-recovery-timeout 6s --wait-for-pods-ready-backoff-limit 2 --wait-for-pods-ready-backoff-base 2s",
		SetupSummary:     "4-node (`16`-TPU) non-TAS cluster with `timeout=20s`, `recoveryTimeout=6s`, `backoffLimit=2`, `backoffBase=2s`. `job-4n-recover` (`4` pods = `16` TPUs, `12s`) reaches `PodsReady=True` at `t=0s`; two `1`-node (`4`-TPU, `7s`) peer `Job`s arrive at `t=1s`. `st-node-00` fails at `t=4s` and recovers at `t=18s`.",
		ExpectedBehavior: "At `t=4s`, `st-node-00` fails, killing 1 pod of `job-4n-recover`; its replacement pod stays `Pending` (`3` healthy nodes < `4` needed), flipping `PodsReady` to `False`. At `t≈10s` (`4s + 6s recoveryTimeout`), Kueue evicts `job-4n-recover` (`PodsReadyTimeout`), allowing both `1`-node peer `Job`s to run (`10s–17s`) on healthy nodes! Once `st-node-00` recovers at `t=18s`, `job-4n-recover` re-admits across all 4 nodes and succeeds.",
		ExpectedMetrics: []string{
			"`Section 5.3 (Total Evictions)`: **`>= 1` eviction** (`PodsReadyTimeout` triggered by `recoveryTimeout`).",
			"`Execution Summary`: All **`3/3` `Job`s** succeed (`workloads finished = 3`). Note: in a slowed-down chamber where `st-node-00` stays `NotReady` for `> 5 min` of wall clock (or once evicted pods are GC'd), the node taint manager deletes the failed pod and `pods failed` can read `0`.",
			"`cluster-scraper`: Captures `st-node-00` failure (`t=4s`), `PodsReadyTimeout` `PartialExecution` (`t≈10s`), `st-node-00` recovery (`t=18s`), and `3` `FullExecution` records.",
		},
		MustNotHappen: []string{
			"`job-4n-recover` holding `3` healthy nodes idle from `t=4s` to `t=18s` without `recoveryTimeout` firing.",
		},
		Sec51Target:    "~65%–88%",
		Sec52Target:    "peers admit right after ~10s recoveryTimeout",
		Sec53Target:    "1–2 evictions (PodsReadyTimeout)",
		Sec54Target:    "~40%–70% (all 3 jobs succeed)",
		InfraEvents:    inf69,
		WorkflowEvents: wf69,
		ExecEvents:     ex69,
	})

	// st70: waitForPodsReady blockAdmission Head-of-Line Startup Gate
	inf70 := makeFPBaseInfra(8, false, nil)
	inf70 = append(inf70,
		makeInfraEvent(makeClusterQueue("cq-wfpr-blk", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})),
		makeInfraEvent(makeLocalQueue("lq-wfpr-blk", "cq-wfpr-blk")),
	)
	var wf70, ex70 []common.OrderedObj
	wHead, eHead := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
		name: "js-slow-startup-head", arrivalSec: 0.0, admittedSec: common.Float64Ptr(0.0), durationSec: 10.0,
		lqName: "lq-wfpr-blk", cqName: "cq-wfpr-blk", numPods: 2, priorityClass: "p-standard",
		startupDelaySec: common.Float64Ptr(8.0),
	})
	wf70 = append(wf70, wHead)
	ex70 = append(ex70, eHead...)
	for i := 0; i < 2; i++ {
		wF, eF := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
			name: fmt.Sprintf("js-follower-%d", i), arrivalSec: 1.0, admittedSec: common.Float64Ptr(8.5), durationSec: 10.0,
			lqName: "lq-wfpr-blk", cqName: "cq-wfpr-blk", numPods: 2, priorityClass: "p-standard",
		})
		wf70 = append(wf70, wF)
		ex70 = append(ex70, eF...)
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st70",
		Slug:             "wfpr-block-admission-startup-gate",
		Category:         "14. waitForPodsReady Timeout Scaling (`--speedup` & `--duration`)",
		Title:            "`waitForPodsReady.blockAdmission` Serializes Follower Admissions Behind `8s` Pod Startup Delay",
		FeatureFocus:     "`--wait-for-pods-ready-block-admission` holding follower `JobSet` admissions for `~7s` until `js-slow-startup-head` (`pod-startup-delay-seconds: 8`) reaches `PodsReady=True` despite `75%` free cluster quota",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st70-wfpr-block-admission-startup-gate --wait-for-pods-ready-timeout 25s --wait-for-pods-ready-block-admission",
		SetupSummary:     "8-node (`32`-TPU) cluster with `--wait-for-pods-ready-timeout 25s --wait-for-pods-ready-block-admission`. `js-slow-startup-head` (`2` pods = `8` TPUs, `pod-startup-delay-seconds: 8`, `10s` run) arrives at `t=0s`; two `2`-pod (`8`-TPU, `0s` delay, `10s` run) followers arrive at `t=1s` (`24` TPUs of quota sit free).",
		ExpectedBehavior: "`js-slow-startup-head` admits at `t=0s` (`8/32` TPUs) and stays `PodsReady=False` for `8s` (`< 25s` timeout, so `0` evictions). Because `blockAdmission=true`, Kueue blocks `js-follower-0` and `js-follower-1` until `t≈8s` when `js-slow-startup-head` transitions to `PodsReady=True`, after which both followers admit (`wait ≈ 7s`) and all `3` jobs succeed.",
		ExpectedMetrics: []string{
			"`Section 5.2 (Wait Time)`: Follower jobs wait **`~7s`** despite `24/32` idle TPUs (`AVG` over all 3 jobs `≈ 4.7s–6.5s`; `P50/P90` are interpolated from histogram buckets and read `5s–9s`).",
			"`Section 5.4`: **`~39%–42%`** in a long chamber (`3 × 8 × 10 = 240` TPU-s over the `18s` makespan = `41.7%` ceiling); about `34%` at the documented length.",
			"`Section 5.3 (Total Evictions)`: Strictly **`0`** (`8s` startup delay `< 25s` timeout).",
			"`Execution Summary`: All **`3/3` `JobSet`s** succeed.",
		},
		MustNotHappen: []string{
			"Follower jobs admitting at `t=1s` (`wait < 2s`) while `js-slow-startup-head` is still `PodsReady=False` under `blockAdmission=true`.",
		},
		Sec51Target:    "~50%–55% (52.8% theoretical: 304 / 576 TPU-s; 24/32 TPUs peak)",
		Sec52Target:    "followers gated ~7s (AVG over all 3 jobs ~4.7s–6.5s)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~39%–42% (41.7% theoretical: 240 / 576 TPU-s; 3 completed)",
		InfraEvents:    inf70,
		WorkflowEvents: wf70,
		ExecEvents:     ex70,
	})

	// =========================================================================
	// CATEGORY 15 (st71 - st75): Interrupted-Workload Recording, Multiplier & Override
	// =========================================================================

	// st71: Interrupted Preempted Workloads Replayed With CLI Multiplier (--interrupted-duration-multiplier 2.5)
	inf71 := makeFPBaseInfra(4, false, nil)
	inf71 = append(inf71,
		makeInfraEvent(makeClusterQueue("cq-int-mult", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256)})),
		makeInfraEvent(makeLocalQueue("lq-int-mult", "cq-int-mult")),
	)
	var wf71, ex71 []common.OrderedObj
	for i := 0; i < 4; i++ {
		wEv, eEvs := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
			name: fmt.Sprintf("js-preempted-rec-%d", i), arrivalSec: 0.0, admittedSec: common.Float64Ptr(0.0), durationSec: 8.0,
			lqName: "lq-int-mult", cqName: "cq-int-mult", numPods: 1, priorityClass: "p-standard",
			recordFull: common.BoolPtr(false), partialSlices: []partialSlice{{0.0, 8.0, "Preempted", true}},
		})
		wf71 = append(wf71, wEv)
		ex71 = append(ex71, eEvs...)
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st71",
		Slug:             "partial-exec-preempted-multiplier-replay",
		Category:         "15. Interrupted-Workload Recording, Multiplier & True-Length Replay",
		Title:            "Preemption-Interrupted Workloads (`PartialExecution = 8s` Only) Replayed With `--interrupted-duration-multiplier 2.5` (`20s`)",
		FeatureFocus:     "Workloads scraped from admission to preemption (`PartialExecution = 8.0s`, no `FullExecution`) replayed without preemption using `--interrupted-duration-multiplier 2.5` so each runs for `20.0s` (`> 8.0s` interrupted recording)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st71-partial-exec-preempted-multiplier-replay --interrupted-duration-multiplier 2.5",
		SetupSummary:     "4-node (`16`-TPU) cluster where 4 `1`-node (`4`-TPU) `JobSet`s (`js-preempted-rec-0..3`) have ONLY `Admitted` (`t=0s`) + `PartialExecution` (`endTime=8s`, `executionDurationSeconds=8.0`, `interruptionReason='Preempted'`, no `FullExecution`, no pod annotation fallback). Replayed with `--interrupted-duration-multiplier 2.5`.",
		ExpectedBehavior: "Because `FullExecution` is absent and no preemption occurs during replay, `kueue-optimizer testrunner` multiplies each job's observed `8.0s` partial duration by `2.5x` -> **`20.0s`** (`> 8.0s`). All 4 `JobSet`s run uninterrupted for `20s` across all `16` TPUs.",
		ExpectedMetrics: []string{
			"`Pre-Run Outline`: Reports `4 PartialExecution-only [Preempted=4] -> replay policy: CLI multiplier 2.5x` and `Execution Durations: min=20.0s, max=20.0s`.",
			"`Wall-Clock Duration`: **`~20s–23s`** (strictly longer than the `8s` interrupted recording!).",
			"`Section 5.4`: **`EFFECTIVE SAT ≈ 90%–100%`** over the `~20s` run (`4` completed).",
			"`cluster-scraper`: Records `FullExecution ≈ 20s` (`> 8s`) for all 4 jobs.",
		},
		MustNotHappen: []string{
			"Workloads terminating after only `8s` (`<= interrupted recording`) when replayed without preemption.",
			"Workloads falling back to `30s` default instead of `8.0s * 2.5 = 20.0s`.",
		},
		Sec51Target:    "~92%–100% (16/16 TPUs for 20s)",
		Sec52Target:    "< 1.5s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~90%–100% (20s > 8s partial)",
		InfraEvents:    inf71,
		WorkflowEvents: wf71,
		ExecEvents:     ex71,
	})

	// st72: Interrupted Preempted Workloads Replayed With True-Length Schema & CLI Override (Twin of st71)
	inf72 := makeFPBaseInfra(4, false, nil)
	inf72 = append(inf72,
		makeInfraEvent(makeClusterQueue("cq-int-ov", cqOpts{tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256)})),
		makeInfraEvent(makeLocalQueue("lq-int-ov", "cq-int-ov")),
	)
	var wf72, ex72 []common.OrderedObj
	for i := 0; i < 4; i++ {
		trueDur := 22.0
		if i < 2 {
			trueDur = 16.0
		}
		wEv, eEvs := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
			name: fmt.Sprintf("js-preempted-rec-%d", i), arrivalSec: 0.0, admittedSec: common.Float64Ptr(0.0), durationSec: 8.0,
			lqName: "lq-int-ov", cqName: "cq-int-ov", numPods: 1, priorityClass: "p-standard",
			recordFull: common.BoolPtr(false), partialSlices: []partialSlice{{0.0, 8.0, "Preempted", true}},
			trueDurationSec: common.Float64Ptr(trueDur),
		})
		wf72 = append(wf72, wEv)
		ex72 = append(ex72, eEvs...)
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st72",
		Slug:             "partial-exec-preempted-true-length-override",
		Category:         "15. Interrupted-Workload Recording, Multiplier & True-Length Replay",
		Title:            "Preemption-Interrupted Workloads Replayed With Schema `trueDurationSeconds` & CLI `--interrupted-duration-override` (Twin of st71)",
		FeatureFocus:     "Direct A/B twin of `st71`: explicit true lengths via schema `trueDurationSeconds` (`16s` on `js-0..1`) and CLI `--interrupted-duration-override js-preempted-rec-2=24s,js-preempted-rec-3=24s` (`> 8s` interrupted recording)",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st72-partial-exec-preempted-true-length-override --interrupted-duration-override js-preempted-rec-2=24s,js-preempted-rec-3=24s",
		SetupSummary:     "Identical 4-node (`16`-TPU) cluster and `8.0s` `PartialExecution`-only `JobSet`s as `st71`. `execution-time.json` carries `trueDurationSeconds: 16.0` on `js-0..1` and `22.0` on `js-2..3`, while CLI `--interrupted-duration-override` overrides `js-2..3` to `24s`.",
		ExpectedBehavior: "`js-preempted-rec-0..1` run for exact **`16.0s`** (from schema `trueDurationSeconds`), while `js-preempted-rec-2..3` run for exact **`24.0s`** (CLI override taking highest precedence over schema `22.0s`), creating a clean two-step (`16s` -> `24s`) completion profile (`avg = 20s`, `~83%` cluster saturation over `24s`).",
		ExpectedMetrics: []string{
			"`Pre-Run Outline`: `Execution Durations: min=16.0s, max=24.0s` (`avg=20.0s`, strictly `> 8.0s` partial).",
			"`Section 5.4`: **`EFFECTIVE SAT ≈ 78%–88%`** (`(2*16 + 2*24) / (4*24) = 80 / 96 = 83.3%`, vs `~95%` uniform `20s` in `st71`).",
			"`cluster-scraper`: Records `FullExecution ≈ 16s` for `js-0..1` and `FullExecution ≈ 24s` for `js-2..3`.",
		},
		MustNotHappen: []string{
			"CLI `--interrupted-duration-override` failing to override `js-2..3` or affecting `js-0..1`.",
			"Any workload replaying for `<= 8.0s`.",
		},
		Sec51Target:    "~80%–90% (16 TPUs 0-16s, 8 TPUs 16-24s)",
		Sec52Target:    "< 1.5s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~78%–88% (83.3% theoretical)",
		InfraEvents:    inf72,
		WorkflowEvents: wf72,
		ExecEvents:     ex72,
	})

	// st73: Node-Failure Interrupted TAS Workloads Replayed With Schema missingDurationMultiplier Alongside FullExecution Peers
	inf73 := makeFPBaseInfra(8, true, nil)
	inf73 = append(inf73,
		makeInfraEvent(makeClusterQueue("cq-nf-mult", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})),
		makeInfraEvent(makeLocalQueue("lq-nf-mult", "cq-nf-mult")),
	)
	var wf73, ex73 []common.OrderedObj
	for i := 0; i < 2; i++ {
		wEv, eEvs := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
			name: fmt.Sprintf("js-nf-interrupted-%d", i), arrivalSec: 0.0, admittedSec: common.Float64Ptr(0.0), durationSec: 7.0,
			lqName: "lq-nf-mult", cqName: "cq-nf-mult", numPods: 2, priorityClass: "p-standard",
			tasRequiredLevel: "cloud.google.com/gke-tpu-partition-2x2x2-id", recordFull: common.BoolPtr(false),
			partialSlices:     []partialSlice{{0.0, 7.0, "NodeFailure", false}},
			missingMultiplier: common.Float64Ptr(2.5),
			unhealthyNodes:    []string{fmt.Sprintf("st-node-0%d", i*2)},
		})
		wf73 = append(wf73, wEv)
		ex73 = append(ex73, eEvs...)
	}
	for i := 0; i < 2; i++ {
		wEv, eEvs := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
			name: fmt.Sprintf("js-full-peer-%d", i), arrivalSec: 0.0, admittedSec: common.Float64Ptr(0.0), durationSec: 14.0,
			lqName: "lq-nf-mult", cqName: "cq-nf-mult", numPods: 2, priorityClass: "p-standard",
			tasRequiredLevel: "cloud.google.com/gke-tpu-partition-2x2x2-id", recordFull: common.BoolPtr(true),
		})
		wf73 = append(wf73, wEv)
		ex73 = append(ex73, eEvs...)
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st73",
		Slug:             "partial-exec-node-failure-multiplier-replay",
		Category:         "15. Interrupted-Workload Recording, Multiplier & True-Length Replay",
		Title:            "Node-Failure Interrupted TAS Workloads (`PartialExecution = 7s`, `missingDurationMultiplier = 2.5`) Replayed Alongside `FullExecution` Peers",
		FeatureFocus:     "Schema `interruptionReason: 'NodeFailure'` + `missingDurationMultiplier: 2.5` scaling interrupted TAS `JobSet`s from `7.0s -> 17.5s` while leaving `FullExecution = 14.0s` peer `JobSet`s untouched",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st73-partial-exec-node-failure-multiplier-replay",
		SetupSummary:     "8-node (`32`-TPU) 7-level TAS cluster with 4 `2`-node (`8`-TPU, `2x2x2-id`) `JobSet`s at `t=0s`: `js-nf-interrupted-0..1` have ONLY `PartialExecution` (`7.0s`, `interruptionReason='NodeFailure'`, `missingDurationMultiplier=2.5`), while `js-full-peer-0..1` have `FullExecution` (`14.0s`).",
		ExpectedBehavior: "On the healthy replay cluster, `js-nf-interrupted-0..1` run for **`7.0s * 2.5 = 17.5s`** (`> 7.0s`), while `js-full-peer-0..1` run for their exact **`14.0s`** `FullExecution` duration.",
		ExpectedMetrics: []string{
			"`Pre-Run Outline`: `Execution Durations: min=14.0s, max=17.5s` (`2 PartialExecution-only [NodeFailure=2]`).",
			"`Section 5.3`: `0` evictions on healthy replay cluster.",
			"`Section 5.4`: **`EFFECTIVE SAT ≈ 84%–95%`** (`(2*14 + 2*17.5) / (4*17.5) = 63 / 70 = 90.0%`).",
		},
		MustNotHappen: []string{
			"`missingDurationMultiplier` altering `FullExecution` workloads (`js-full-peer-0..1` must stay `14.0s`).",
			"`js-nf-interrupted-0..1` terminating at `7.0s`.",
		},
		Sec51Target:    "~86%–96%",
		Sec52Target:    "< 1.5s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~84%–95% (90.0% theoretical)",
		InfraEvents:    inf73,
		WorkflowEvents: wf73,
		ExecEvents:     ex73,
	})

	// st74: Interrupted t0 Pre-Admitted Workloads + Scrape-End Cutoff PartialExecution Flush
	inf74 := makeFPBaseInfra(8, false, nil)
	inf74 = append(inf74,
		makeInfraEvent(makeClusterQueue("cq-t0-cut", cqOpts{tpuQuota: 32, cpuQuota: common.IntPtr(128), memGiQuota: common.IntPtr(512)})),
		makeInfraEvent(makeLocalQueue("lq-t0-cut", "cq-t0-cut")),
	)
	var wf74, ex74 []common.OrderedObj
	for i := 0; i < 4; i++ {
		t0Pods, t0WF, t0ExOrig := makeT0AdmittedJobSetEvents(t0JobOpts{
			name: fmt.Sprintf("js-t0-interrupted-%d", i), remainingSec: 6.0, lq: "lq-t0-cut", cq: "cq-t0-cut",
			nodeNames: []string{fmt.Sprintf("st-node-0%d", i)}, numPods: 1, prio: "p-standard",
		})
		t0ExPl, _ := t0ExOrig[0].GetObj("payload")
		t0WLName := t0ExPl.GetString("workloadName")
		stripT0PodExecAnnotationKeepEmpty(&t0WF)
		wf74 = append(wf74, t0WF)
		inf74 = append(inf74, t0Pods...)
		ex74 = append(ex74, t0ExOrig[0], common.Obj(
			common.K("timestamp", fmtTS(6.0)),
			common.K("eventType", "PartialExecution"),
			common.K("workloadState", "NotAdmitted"),
			common.K("payload", common.Obj(
				common.K("executionType", "Partial"),
				common.K("workloadName", t0WLName),
				common.K("namespace", defaultNS),
				common.K("ownerKind", "JobSet"),
				common.K("ownerName", fmt.Sprintf("js-t0-interrupted-%d", i)),
				common.K("ownerAPIVersion", "jobset.x-k8s.io/v1alpha2"),
				common.K("localQueueName", "lq-t0-cut"),
				common.K("clusterQueueName", "cq-t0-cut"),
				common.K("priorityClassName", "p-standard"),
				common.K("creationTime", fmtTS(0.0)),
				common.K("admittedTime", fmtTS(0.0)),
				common.K("endTime", fmtTS(6.0)),
				common.K("executionDurationSeconds", common.PyFloat(6.0)),
				common.K("executionDuration", "6s"),
				common.K("preempted", true),
				common.K("preemptionCount", 1),
				common.K("interruptionReason", "Preempted"),
				common.K("interruptionCount", 1),
				common.K("reason", "Preempted"),
			)),
		))
	}
	for i := 0; i < 4; i++ {
		wEv, eEvs := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
			name: fmt.Sprintf("js-inflight-cutoff-%d", i), arrivalSec: 3.0, admittedSec: common.Float64Ptr(3.0), durationSec: 32.0,
			lqName: "lq-t0-cut", cqName: "cq-t0-cut", numPods: 1, priorityClass: "p-standard",
		})
		wf74 = append(wf74, wEv)
		ex74 = append(ex74, eEvs...)
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st74",
		Slug:             "partial-exec-t0-interrupted-and-scrape-cutoff",
		Category:         "15. Interrupted-Workload Recording, Multiplier & True-Length Replay",
		Title:            "Interrupted `t0` `PodGroup` Multiplier Extension (`6s -> 15s`) + Mid-Flight `ScrapeEnded` Cutoff Recording",
		FeatureFocus:     "Extends `t0` pre-admitted pods whose `deletionTime=6s` came from preemption (`PartialExecution` only) to `15.0s` (`2.5x`) when replayed without preemption, and verifies `cluster-scraper` flushes `PartialExecution (ScrapeEnded)` at `--duration 22s`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st74-partial-exec-t0-interrupted-and-scrape-cutoff --no-skip-initial-offset --duration 22s --interrupted-duration-multiplier 2.5",
		SetupSummary:     "8-node (`32`-TPU) cluster: 4 `t0` `PodGroup`s (`16` TPUs) recorded `PartialExecution = 6.0s` (`Preempted`, `deletionTime = t0+6s`, no `FullExecution`); 4 arriving `JobSet`s (`16` TPUs, `32s`) enter at `t=3s`. Run with `--no-skip-initial-offset --duration 22s --interrupted-duration-multiplier 2.5`.",
		ExpectedBehavior: "Because the `4` `t0` workloads are NOT preempted during replay, `pkg/runner` extends their `t0` pod lifetimes from `6s` to **`6.0s * 2.5 = 15.0s`**, so they complete at `t≈15s` (`COMPLETED ONLY = 4`). Meanwhile, the `4` `t=3s` `JobSet`s (`32s`) are still running at `t=22s` (`ACTIVE AT END = 4`), and `cluster-scraper` flushes `PartialExecution` (`interruptionReason: 'ScrapeEnded'`, `~19s`) for all 4 in-flight jobs on shutdown!",
		ExpectedMetrics: []string{
			"`Section 5.4`: Additive split of `4` completed `t0` `PodGroup`s (`15s` each) + `4` active-at-end `JobSet`s (`~19s` each) -> **`EFFECTIVE SAT ≈ 72%–86%`** (`(4*4*15 + 4*4*19) / (32*22) = 544 / 704 = 77.3%`, vs `59%` if `t0` pods had died early at `6s`!).",
			"`cluster-scraper`: Emits `4` `FullExecution` (`~15s`) + `4` `PartialExecution` (`interruptionReason: 'ScrapeEnded'`) records.",
		},
		MustNotHappen: []string{
			"`t0` interrupted-only pods terminating at `t=6s` instead of `t≈15s` (`2.5x`).",
			"`cluster-scraper` dropping in-flight `Admitted` workloads without a `ScrapeEnded` `PartialExecution` at shutdown.",
		},
		Sec51Target:    "~75%–88%",
		Sec52Target:    "< 1.5s",
		Sec53Target:    "0 evictions",
		Sec54Target:    "~72%–86% (4 completed @15s + 4 active)",
		InfraEvents:    inf74,
		WorkflowEvents: wf74,
		ExecEvents:     ex74,
	})

	// st75: Combined Multi-Fault Stress
	inf75 := makeFPBaseInfra(16, true, []prioPair{{"p-low", 100}, {"p-med", 500}, {"p-high", 1000}})
	inf75 = append(inf75,
		makeInfraEvent(makeClusterQueue("cq-combo", cqOpts{tpuQuota: 64, cpuQuota: common.IntPtr(256), memGiQuota: common.IntPtr(1024), withinCQ: "LowerPriority"})),
		makeInfraEvent(makeLocalQueue("lq-combo", "cq-combo")),
		makeInfraEventAt(makeTASOrPlainNode(8, fpNodeOpts{
			withTopology: true, readyStatus: "False", unschedulable: true,
			extraTaints: []common.OrderedObj{common.Obj(common.K("key", "node.kubernetes.io/not-ready"), common.K("effect", "NoSchedule"))},
		}), 4.0, "Update"),
	)
	var wf75, ex75 []common.OrderedObj
	for rI := 0; rI < 2; rI++ {
		rackNodes := make([]string, 4)
		for k := 0; k < 4; k++ {
			rackNodes[k] = fmt.Sprintf("st-node-%02d", rI*4+k)
		}
		t0Pods, t0WF, t0ExOrig := makeT0AdmittedJobSetEvents(t0JobOpts{
			name: fmt.Sprintf("js-t0-low-rack-%d", rI), remainingSec: 8.0, lq: "lq-combo", cq: "cq-combo",
			nodeNames: rackNodes, numPods: 4, prio: "p-low", tasLevel: "cloud.google.com/gke-tpu-partition-2x2x4-id",
		})
		t0ExPl, _ := t0ExOrig[0].GetObj("payload")
		t0WLName := t0ExPl.GetString("workloadName")
		stripT0PodExecAnnotationKeepEmpty(&t0WF)
		wf75 = append(wf75, t0WF)
		inf75 = append(inf75, t0Pods...)
		ex75 = append(ex75, t0ExOrig[0], common.Obj(
			common.K("timestamp", fmtTS(8.0)),
			common.K("eventType", "PartialExecution"),
			common.K("workloadState", "NotAdmitted"),
			common.K("payload", common.Obj(
				common.K("executionType", "Partial"),
				common.K("workloadName", t0WLName),
				common.K("namespace", defaultNS),
				common.K("ownerKind", "JobSet"),
				common.K("ownerName", fmt.Sprintf("js-t0-low-rack-%d", rI)),
				common.K("ownerAPIVersion", "jobset.x-k8s.io/v1alpha2"),
				common.K("localQueueName", "lq-combo"),
				common.K("clusterQueueName", "cq-combo"),
				common.K("priorityClassName", "p-low"),
				common.K("creationTime", fmtTS(0.0)),
				common.K("admittedTime", fmtTS(0.0)),
				common.K("endTime", fmtTS(8.0)),
				common.K("executionDurationSeconds", common.PyFloat(8.0)),
				common.K("executionDuration", "8s"),
				common.K("preempted", true),
				common.K("preemptionCount", 1),
				common.K("interruptionReason", "Preempted"),
				common.K("interruptionCount", 1),
				common.K("reason", "Preempted"),
			)),
		))
	}
	for rI := 0; rI < 2; rI++ {
		var unhealthy []string
		if rI == 0 {
			unhealthy = []string{"st-node-08"}
		}
		wEv, eEvs := makeFPBatchJobAndExecEvents(fpWorkOpts{
			name: fmt.Sprintf("job-med-hotswap-%d", rI), arrivalSec: 0.0, admittedSec: common.Float64Ptr(0.0), durationSec: 14.0,
			lqName: "lq-combo", cqName: "cq-combo", numPods: 3, priorityClass: "p-med",
			tasRequiredLevel: "cloud.google.com/gke-tpu-partition-2x2x4-id", backoffLimit: common.IntPtr(4),
			unhealthyNodes: unhealthy,
		})
		wf75 = append(wf75, wEv)
		ex75 = append(ex75, eEvs...)
	}
	for rI := 0; rI < 2; rI++ {
		wEv, eEvs := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
			name: fmt.Sprintf("js-high-preempt-%d", rI), arrivalSec: 5.0, admittedSec: common.Float64Ptr(5.5), durationSec: 10.0,
			lqName: "lq-combo", cqName: "cq-combo", numPods: 4, priorityClass: "p-high",
			tasRequiredLevel: "cloud.google.com/gke-tpu-partition-2x2x4-id",
		})
		wf75 = append(wf75, wEv)
		ex75 = append(ex75, eEvs...)
	}
	wSt75, eSt75 := makeFPJobSetPartialOrFullEvents(fpWorkOpts{
		name: "js-low-stuck-wfpr", arrivalSec: 6.0, admittedSec: common.Float64Ptr(15.5), durationSec: 10.0,
		lqName: "lq-combo", cqName: "cq-combo", numPods: 2, priorityClass: "p-low",
		tasRequiredLevel: "cloud.google.com/gke-tpu-partition-2x2x2-id", neverReady: true,
		recordFull: common.BoolPtr(false), partialSlices: []partialSlice{{15.5, 23.5, "PodsReadyTimeout", false}},
	})
	wf75 = append(wf75, wSt75)
	ex75 = append(ex75, eSt75...)
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st75",
		Slug:             "combined-tas-failure-hotswap-preemption-wfpr-stress",
		Category:         "15. Interrupted-Workload Recording, Multiplier & True-Length Replay",
		Title:            "Combined Multi-Fault TAS Hot-Swap + `t0` Preemption Resubmit (`2.0x` Partial Multiplier) + `waitForPodsReady` Timeout",
		FeatureFocus:     "End-to-end integration of all 4 capabilities: TAS failed-node hot-swap (`st-node-08` -> `st-node-11` with `0` node-failure evictions), `p-high` intra-CQ preemption of `2` `t0` `PodGroup`s, `2.0x` `--interrupted-duration-multiplier` (`8s -> 16s`) on resubmitted `t0` jobs, and `8s` `waitForPodsReady` deactivation of a stuck `JobSet`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st75-combined-tas-failure-hotswap-preemption-wfpr-stress --no-skip-initial-offset --interrupted-duration-multiplier 2.0 --wait-for-pods-ready-timeout 8s --wait-for-pods-ready-recovery-timeout 18s --wait-for-pods-ready-backoff-limit 0",
		SetupSummary:     "16-node (`64`-TPU, `4` racks of `4` nodes) TAS cluster (`timeout=8s`, `recoveryTimeout=18s` exceeding `batch/v1` `Job`'s `10s` pod-recreation backoff, `backoffLimit=0`): `2` `t0` `p-low` `4`-node `PodGroup`s (`PartialExecution=8s`, scaled `2.0x -> 16s`), `2` `t=0s` `p-med` `3`-node `Job`s (`14s`), `st-node-08` fails at `t=4s`, `2` `t=5s` `p-high` `4`-node `JobSet`s (`10s`) preempt `t0` `p-low`, and `1` `t=6s` unready `p-low` `JobSet` hits `waitForPodsReady` (`8s`).",
		ExpectedBehavior: "`st-node-08` failure at `t=4s` hot-swaps `p-med` onto `st-node-11` within `recoveryTimeout=18s` (`0` node-failure or recovery evictions); `p-high` preempts both `t0` `p-low` `PodGroup`s (`2` `InClusterQueue` evictions) which dynamically resubmit with **`16.0s`** (`8s * 2.0`) duration and complete on racks `0` & `1` after `p-high` finishes; `js-low-stuck-wfpr` never reaches `PodsReady=True` and gets evicted & deactivated after `timeout=8s` (`1` `PodsReadyTimeout`/`Deactivated` eviction).",
		ExpectedMetrics: []string{
			"`Section 5.3 (Total Evictions)`: **`3` evictions** (`2` `InClusterQueue` preemptions + `1` `PodsReadyTimeout`/`Deactivated` eviction, and **`0` `NodeFailures` evictions** thanks to TAS hot-swap!).",
			"`Section 5.4`: **`~46%–55%`** at `1.0x` (total useful work across the 6 healthy completed workloads is `2×3×4×14 + 2×4×4×10 + 2×4×4×16 = 1,168` TPU-s over minimum zero-overhead makespan `5s + 10s + 16s = 31.0s`, giving a hard theoretical ceiling of `1,168 / (64 × 31) = 58.9%`; live GKE validation measured `49.52%` over a `36.9s` eval window).",
			"`Execution Summary`: All `6` healthy workflows (`2` `p-med` + `2` `p-high` + `2` resubmitted `t0` `p-low`) succeed and `1` stuck workflow deactivates cleanly (`pods failed = 1` at `1.0x`; in slowed-down chambers where `st-node-08` stays `NotReady` for `> 5 min` of wall clock, the node taint manager deletes the failed pod and `pods failed` can read `0`).",
			"`cluster-scraper`: Captures `Node` `Update` (`st-node-08`), hot-swapped pod on `st-node-11`, `Preempted` + `PodsReadyTimeout` `PartialExecution`s, and `6` `FullExecution`s (`~16s` on resubmitted `p-low`).",
		},
		MustNotHappen: []string{
			"`p-med` suffering a `NodeFailures` eviction when `st-node-11` is available in rack `2`.",
			"Resubmitted `t0` `p-low` jobs running only `8s` instead of `16s` (`2.0x`).",
		},
		Sec51Target:    "~65%–85%",
		Sec52Target:    "p-high < 2.5s",
		Sec53Target:    "3 evictions (2 Preempt + 1 WFPR, 0 NodeFailure)",
		Sec54Target:    "~46%–55% (58.9% ceiling: 1,168 / 1,984 TPU-s; 6 healthy completed)",
		InfraEvents:    inf75,
		WorkflowEvents: wf75,
		ExecEvents:     ex75,
	})

	return scenarios
}

func buildFailurePreemption15Scenarios() []*ScenarioSpec {
	return append(buildFailurePreemptionPartA(), buildFailurePreemptionPartB()...)
}
