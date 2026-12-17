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

func buildDeploymentsPartA() []*ScenarioSpec {
	var scenarios []*ScenarioSpec

	// st81 & st82: Deployment Scale-Up (Headroom vs. Quota Cap)
	for _, isCapped := range []bool{false, true} {
		scID := "st81"
		slug := "deployment-scale-up-headroom"
		cqName := "cq-dep-scaleup"
		tpuQ := 16
		if isCapped {
			scID = "st82"
			slug = "deployment-scale-up-quota-cap"
			cqName = "cq-dep-scaleup-cap"
			tpuQ = 8
		}
		lqName := "lq-dep-scaleup"
		inf := makeDep4NodeInfra(cqName, lqName, tpuQ, "Never", nil)

		dInit := makeDepObj("infer-api", depObjOpts{
			localQueue:   lqName,
			replicas:     2,
			tpuPerPod:    2,
			templateHash: "th-0000000000000001",
		})
		dUp := makeDepObj("infer-api", depObjOpts{
			localQueue:   lqName,
			replicas:     6,
			tpuPerPod:    2,
			templateHash: "th-0000000000000001",
		})
		wf := []common.OrderedObj{
			makeDepWFEvent(depWFOpts{
				eventOffsetSec:    0.0,
				creationOffsetSec: 0.0,
				eventType:         "New",
				workloadState:     "NotAdmitted",
				name:              "infer-api",
				localQueue:        lqName,
				replicas:          2,
				readyReplicas:     0,
				paused:            false,
				templateHash:      "th-0000000000000001",
				deployObj:         dInit,
			}),
			makeDepWFEvent(depWFOpts{
				eventOffsetSec:    10.0,
				creationOffsetSec: 0.0,
				eventType:         "Update",
				workloadState:     "Admitted",
				name:              "infer-api",
				localQueue:        lqName,
				replicas:          6,
				readyReplicas:     2,
				paused:            false,
				templateHash:      "th-0000000000000001",
				deployObj:         dUp,
				updateTypes:       []string{"ScaleUp"},
			}),
		}

		if !isCapped {
			scenarios = append(scenarios, &ScenarioSpec{
				ScenarioID:       scID,
				Slug:             slug,
				Category:         "17. Deployment Scaling & Rolling Upgrades",
				Title:            "`Deployment` Scale-Up (`2 -> 6` Replicas) With Full `ClusterQueue` Headroom",
				FeatureFocus:     "Verifies post-`t0` `Deployment` `ScaleUp` (`updateTypes: ['ScaleUp']`, `replicas: 2 -> 6` at `t=+10s`) creates `4` additional per-pod Kueue `Workload`s that admit immediately onto `16`-TPU `ClusterQueue` (`0` pending, long-running pods never prematurely terminated by KWOK `Stage/pod-complete`)",
				RecommendedCmd:   fmt.Sprintf("./bin/kueue-optimizer testrunner testscenarios/self-tests/%s-%s --duration 36s", scID, slug),
				SetupSummary:     "4 nodes (`16` TPUs), `cq-dep-scaleup` (`16` TPUs), `--duration 36s`. `Deployment` `infer-api` (`2` TPUs/pod, `restartPolicy: Always`) arrives at `t=0s` with `replicas: 2` (`4` TPUs) and scales up to `replicas: 6` (`12` TPUs) at `t=+10s`.",
				ExpectedBehavior: "At `t=0s`, `2` replica `Workload`s admit (`4/16` TPUs = `25%`). At `t=+10s`, `ScheduledWorkflowUpdate` applies `replicas: 6`; `replicaset-controller` creates `4` new pods, `mpod.kb.io` gates them, and Kueue admits all `4` (`12/16` TPUs = `75%`). All `6` serving pods remain `Running` until `36s` (`succeeded=0`, `pending=0`).",
				ExpectedMetrics: []string{
					"`Execution Summary`: `Workflows Submitted: 1/1`, `admitted=6, pending=0`, `pods running=6, succeeded=0`.",
					"`Section 5.1`: `cq-dep-scaleup` `google.com/tpu` steps from `25%` (`4/16`) to **`75%` (`12/16` TPUs, `AVG ≈ 55%–65%`)**.",
					"`Section 5.3`: **`0`** evictions.",
					"`Section 5.4`: `Qualifying Workloads: 6 (completed=0, active_at_end=6)`, `EFFECTIVE SAT ≈ 54%–64%` (`16` physical TPUs).",
				},
				MustNotHappen: []string{
					"KWOK `Stage/pod-complete` terminating `Deployment` pods after `10s` (`pods succeeded` MUST stay `0`).",
					"Ignoring the `t=+10s` `Update` event and staying stuck at `2` replicas (`admitted=2`).",
				},
				Sec51Target:    "Steps 25% -> 75% (12/16 TPUs, AVG ~60%)",
				Sec52Target:    "p-std < 2.0s (6 replica Workloads)",
				Sec53Target:    "0 evictions",
				Sec54Target:    "54%–64% (active_at_end=6, pending=0)",
				InfraEvents:    inf,
				WorkflowEvents: wf,
				ExecEvents:     nil,
			})
		} else {
			scenarios = append(scenarios, &ScenarioSpec{
				ScenarioID:       scID,
				Slug:             slug,
				Category:         "17. Deployment Scaling & Rolling Upgrades",
				Title:            "`Deployment` Scale-Up (`2 -> 6` Replicas) Capped at `8`-TPU `ClusterQueue` Ceiling (Twin of st81)",
				FeatureFocus:     "Direct A/B twin of `st81` halving `ClusterQueue` quota from `16` to `8` TPUs: `ScaleUp 2 -> 6` at `t=+10s` admits `2` new replicas (`4/6` running = `8/8` TPUs) while holding exact `2` excess replica `Workload`s gated in `LocalQueue` (`pending=2`, `Unadmitted: 2`)",
				RecommendedCmd:   fmt.Sprintf("./bin/kueue-optimizer testrunner testscenarios/self-tests/%s-%s --duration 36s", scID, slug),
				SetupSummary:     "Identical 4 nodes (`16` physical TPUs) and `infer-api` `Deployment` (`2 -> 6` replicas at `t=+10s`, `2` TPUs/pod) as `st81`, changing ONLY `cq-dep-scaleup-cap` `nominalQuota` from `16` to `8` TPUs (`--duration 36s`).",
				ExpectedBehavior: "At `t=0s`, `2` replicas admit (`4/8` CQ TPUs = `50%`). At `t=+10s`, `infer-api` scales to `6` replicas: Kueue admits `2` more replicas (`8/8` CQ TPUs = `100%`) and keeps the remaining `2` pods gated (`schedulingGates: [kueue.x-k8s.io/admission]`, `pending=2`).",
				ExpectedMetrics: []string{
					"`Execution Summary`: `admitted=4, pending=2`, `pods running=4, pending=2, succeeded=0`.",
					"`Section 5.1`: `cq-dep-scaleup-cap` `google.com/tpu` hits **`100%` (`8/8` CQ TPUs)** after `t=+10s` (`AVG ≈ 80%–90%`).",
					"`Section 5.3`: **`0`** evictions.",
					"`Section 5.4`: `Qualifying Workloads: 4 (completed=0, active_at_end=4)`, `Unadmitted: 2 [2 pods]`, physical `EFFECTIVE SAT ≈ 38%–45%` (`8/16` cluster TPUs after `t=10s`).",
				},
				MustNotHappen: []string{
					"Admitting more than `4` replicas (`> 8` TPUs) or scheduling gated pods onto idle physical nodes.",
					"Counting the `2` gated pending replica `Workload`s in `Section 5.4` saturation.",
				},
				Sec51Target:    "Steps 50% -> 100% (8/8 CQ TPUs, AVG ~85%)",
				Sec52Target:    "p-std < 2.0s (4 admitted; 2 pending)",
				Sec53Target:    "0 evictions",
				Sec54Target:    "38%–45% (active_at_end=4, Unadmitted=2)",
				InfraEvents:    inf,
				WorkflowEvents: wf,
				ExecEvents:     nil,
			})
		}
	}

	// st83 & st84: Deployment Scale-Down (8 -> 4 -> 0 Unblocks Batch vs. Control)
	for _, withScaleDown := range []bool{true, false} {
		scID := "st83"
		slug := "deployment-scale-down-unblocks-batch-and-zero"
		cqName := "cq-dep-scaledown"
		if !withScaleDown {
			scID = "st84"
			slug = "deployment-unscaled-blocks-batch-control"
			cqName = "cq-dep-unscaled"
		}
		lqName := "lq-dep-scaledown"
		inf := makeDep4NodeInfra(cqName, lqName, 16, "Never", nil)

		d8 := makeDepObj("srv-pool", depObjOpts{
			localQueue:   lqName,
			replicas:     8,
			tpuPerPod:    2,
			templateHash: "th-0000000000000001",
		})
		wfList := []common.OrderedObj{
			makeDepWFEvent(depWFOpts{
				eventOffsetSec:    0.0,
				creationOffsetSec: 0.0,
				eventType:         "New",
				workloadState:     "NotAdmitted",
				name:              "srv-pool",
				localQueue:        lqName,
				replicas:          8,
				readyReplicas:     0,
				paused:            false,
				templateHash:      "th-0000000000000001",
				deployObj:         d8,
			}),
		}
		var exList []common.OrderedObj
		for bIdx := 0; bIdx < 2; bIdx++ {
			var admOff *float64
			if withScaleDown {
				admOff = common.Float64Ptr(10.5)
			}
			jWF, jEx := makeDepBatchJobAndExecEvents(depBatchJobOpts{
				name:              fmt.Sprintf("batch-%d", bIdx),
				localQueue:        lqName,
				clusterQueue:      cqName,
				priorityClass:     "p-std",
				priorityValue:     100,
				arrivalOffsetSec:  2.0,
				admittedOffsetSec: admOff,
				durationSec:       common.Float64Ptr(8.0),
				parallelism:       2,
				tpuPerPod:         2,
				cpuPerPod:         2,
				memGiPerPod:       8,
			})
			wfList = append(wfList, jWF)
			exList = append(exList, jEx...)
		}

		if withScaleDown {
			d4 := makeDepObj("srv-pool", depObjOpts{
				localQueue:   lqName,
				replicas:     4,
				tpuPerPod:    2,
				templateHash: "th-0000000000000001",
			})
			d0 := makeDepObj("srv-pool", depObjOpts{
				localQueue:   lqName,
				replicas:     0,
				tpuPerPod:    2,
				templateHash: "th-0000000000000001",
			})
			wfList = append(wfList,
				makeDepWFEvent(depWFOpts{
					eventOffsetSec:    10.0,
					creationOffsetSec: 0.0,
					eventType:         "Update",
					workloadState:     "Admitted",
					name:              "srv-pool",
					localQueue:        lqName,
					replicas:          4,
					readyReplicas:     8,
					paused:            false,
					templateHash:      "th-0000000000000001",
					deployObj:         d4,
					updateTypes:       []string{"ScaleDown"},
				}),
				makeDepWFEvent(depWFOpts{
					eventOffsetSec:    26.0,
					creationOffsetSec: 0.0,
					eventType:         "Update",
					workloadState:     "NotAdmitted",
					name:              "srv-pool",
					localQueue:        lqName,
					replicas:          0,
					readyReplicas:     0,
					paused:            false,
					templateHash:      "th-0000000000000001",
					deployObj:         d0,
					updateTypes:       []string{"ScaleDown", "StateTransition"},
				}),
			)
			scenarios = append(scenarios, &ScenarioSpec{
				ScenarioID:       scID,
				Slug:             slug,
				Category:         "17. Deployment Scaling & Rolling Upgrades",
				Title:            "`Deployment` Scale-Down (`8 -> 4 -> 0`) Unblocking Batch `Job`s & Scale-to-Zero",
				FeatureFocus:     "Verifies `ScaleDown` (`8 -> 4` at `t=+10s`) releases `8` TPUs of `ClusterQueue` quota so `2` queued `4`-TPU batch `Job`s admit and complete, followed by full scale-to-zero (`4 -> 0` at `t=+26s`) crediting all `8` retired serving replicas + `2` batch `Job`s in `Section 5.4`",
				RecommendedCmd:   fmt.Sprintf("./bin/kueue-optimizer testrunner testscenarios/self-tests/%s-%s --duration 34s", scID, slug),
				SetupSummary:     "4 nodes (`16` TPUs), `cq-dep-scaledown` (`16` TPUs), `--duration 34s`. `srv-pool` (`replicas: 8`, `2` TPUs/pod = `16` TPUs) saturates quota at `t=0s`; `batch-0` & `batch-1` (`4` TPUs each, `8s`) queue at `t=+2s`; `srv-pool` scales `8 -> 4` at `t=+10s` and `4 -> 0` at `t=+26s`.",
				ExpectedBehavior: "`batch-0` and `batch-1` stay queued (`t=2..10s`) while `srv-pool` holds `16/16` TPUs. At `t=+10s`, `ScaleDown 8 -> 4` terminates `4` serving pods (`8` TPUs freed), unblocking both batch `Job`s (`wait ≈ 8s–10.5s`, finishing at `~t=19s`). At `t=+26s`, `ScaleDown 4 -> 0` retires the last `4` serving pods (`replicas: 0` preserved, never coerced to `1`), and replay completes cleanly with `10` completed Qualifying Workloads (`8` retired serving + `2` batch).",
				ExpectedMetrics: []string{
					"`Execution Summary`: `Workflows Submitted: 3/3`, `pods running=0, succeeded=4` (`batch-0`, `batch-1`).",
					"`Section 5.2`: `p-std` records `10` admitted workloads (`8` initial `t=0s` serving replicas + `2` batch `Job`s waiting `~8s–11s`).",
					"`Section 5.3`: **`0`** evictions (clean `ScaleDown` retirement is NOT counted as Kueue eviction/badput).",
					"`Section 5.4`: `Qualifying Workloads: 10 (completed=10 [12 pods], active_at_end=0 [0 pods])`, `Excluded: 0`, `Unadmitted: 0`.",
				},
				MustNotHappen: []string{
					"Coercing `replicas: 0` to `1` (`pods running` at end MUST be `0`).",
					"Dropping retired `srv-pool` replicas from `Section 5.4` or misclassifying clean scale-down as `Excluded (Interrupted)`.",
				},
				Sec51Target:    "100% (t=0..19s) -> 50% (t=19..26s) -> 0%",
				Sec52Target:    "batch wait ~8s–11s (10 total admitted)",
				Sec53Target:    "0 evictions",
				Sec54Target:    "75%–92% (completed=10, active_at_end=0)",
				InfraEvents:    inf,
				WorkflowEvents: wfList,
				ExecEvents:     exList,
			})
		} else {
			scenarios = append(scenarios, &ScenarioSpec{
				ScenarioID:       scID,
				Slug:             slug,
				Category:         "17. Deployment Scaling & Rolling Upgrades",
				Title:            "Unscaled `8`-Replica `Deployment` Blocking Queued Batch `Job`s (Control Twin of st83)",
				FeatureFocus:     "Direct A/B control twin of `st83` omitting `ScaleDown` updates: `srv-pool` holds `16/16` TPUs continuously, keeping both `batch-0` and `batch-1` `Unadmitted: 2` for the entire `34s` window",
				RecommendedCmd:   fmt.Sprintf("./bin/kueue-optimizer testrunner testscenarios/self-tests/%s-%s --duration 34s", scID, slug),
				SetupSummary:     "Identical 4 nodes (`16` TPUs), `cq-dep-unscaled` (`16` TPUs), `srv-pool` (`replicas: 8`, `16` TPUs at `t=0s`), and `2` `4`-TPU batch `Job`s (`t=+2s`) as `st83`, omitting the `t=+10s` and `t=+26s` `ScaleDown` updates (`--duration 34s`).",
				ExpectedBehavior: "`srv-pool` occupies `16/16` TPUs (`100%`) across the full `34s` window (`withinClusterQueue: Never`), so `batch-0` and `batch-1` never admit (`pending=2`, `pods succeeded=0`).",
				ExpectedMetrics: []string{
					"`Execution Summary`: `Workflows Submitted: 3/3`, `admitted=8, pending=2`, `pods running=8, succeeded=0`.",
					"`Section 5.1`: `cq-dep-unscaled` `google.com/tpu` stays at **`~95%–100%` (`16/16` TPUs)**.",
					"`Section 5.3`: **`0`** evictions.",
					"`Section 5.4`: `Qualifying Workloads: 8 (completed=0, active_at_end=8)`, `Unadmitted: 2 [4 pods]`, `EFFECTIVE SAT ≈ 92%–99%`.",
				},
				MustNotHappen: []string{
					"Either `batch-0` or `batch-1` admitting while `srv-pool` holds `16/16` TPUs.",
				},
				Sec51Target:    "95%–100% (16/16 TPUs steady)",
				Sec52Target:    "p-std < 2.0s (8 serving; 2 batch unadmitted)",
				Sec53Target:    "0 evictions",
				Sec54Target:    "92%–99% (active_at_end=8, Unadmitted=2)",
				InfraEvents:    inf,
				WorkflowEvents: wfList,
				ExecEvents:     exList,
			})
		}
	}

	// st85: Deployment Rolling Upgrade (maxUnavailable=1, maxSurge=0)
	inf85 := makeDep4NodeInfra("cq-dep-upgrade-clean", "lq-dep-upgrade", 8, "Never", nil)
	d85V1 := makeDepObj("model-server", depObjOpts{
		localQueue:     "lq-dep-upgrade",
		replicas:       4,
		tpuPerPod:      2,
		templateHash:   "th-0000000000000001",
		maxUnavailable: 1,
		maxSurge:       0,
	})
	d85V2 := makeDepObj("model-server", depObjOpts{
		localQueue:     "lq-dep-upgrade",
		replicas:       4,
		tpuPerPod:      2,
		templateHash:   "th-0000000000000002",
		maxUnavailable: 1,
		maxSurge:       0,
	})
	wf85 := []common.OrderedObj{
		makeDepWFEvent(depWFOpts{
			eventOffsetSec:    0.0,
			creationOffsetSec: 0.0,
			eventType:         "New",
			workloadState:     "NotAdmitted",
			name:              "model-server",
			localQueue:        "lq-dep-upgrade",
			replicas:          4,
			readyReplicas:     0,
			paused:            false,
			templateHash:      "th-0000000000000001",
			deployObj:         d85V1,
		}),
		makeDepWFEvent(depWFOpts{
			eventOffsetSec:    12.0,
			creationOffsetSec: 0.0,
			eventType:         "Update",
			workloadState:     "Admitted",
			name:              "model-server",
			localQueue:        "lq-dep-upgrade",
			replicas:          4,
			readyReplicas:     4,
			paused:            false,
			templateHash:      "th-0000000000000002",
			deployObj:         d85V2,
			updateTypes:       []string{"Upgrade"},
		}),
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st85",
		Slug:             "deployment-rolling-upgrade-max-unavailable",
		Category:         "17. Deployment Scaling & Rolling Upgrades",
		Title:            "`Deployment` Rolling Upgrade (`templateHash` `v1 -> v2`) With `maxUnavailable: 1, maxSurge: 0`",
		FeatureFocus:     "Verifies privacy-preserving `kueue-optimizer.gke.io/template-hash` rolling `Upgrade` at `t=+12s` completes all `4` `v2` replicas inside a tight `8`-TPU `ClusterQueue` when `maxUnavailable: 1, maxSurge: 0` releases `1` `v1` pod before creating each `v2` pod",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st85-deployment-rolling-upgrade-max-unavailable --duration 40s",
		SetupSummary:     "4 nodes (`16` physical TPUs), `cq-dep-upgrade-clean` (`8`-TPU quota = exact `4` pods × `2` TPUs), `--duration 40s`. `model-server` (`replicas: 4`, `maxUnavailable: 1, maxSurge: 0`) starts on `th-0000000000000001` at `t=0s` and upgrades to `th-0000000000000002` at `t=+12s`.",
		ExpectedBehavior: "At `t=0s`, `4` `v1` pods fill `8/8` CQ TPUs. At `t=+12s`, `template-hash` changes to `th-0000000000000002`: `deployment-controller` scales down `v1` by `1` -> freeing `2` TPUs -> `1` `v2` pod admits and becomes `Ready` -> repeating 4 times until all `4` `v2` pods are `Running` (`8` total Kueue admissions = `4` cleanly retired `v1` + `4` active `v2`, `pending=0`).",
		ExpectedMetrics: []string{
			"`Section 1 (kueue_admitted_workloads_total)` & `Section 5.2`: **`8`** total admitted replica `Workload`s (`4` `v1` + `4` `v2`), `pending=0` at test end.",
			"`Section 5.1`: `cq-dep-upgrade-clean` stays near **`88%–100%` (`~7.5–8 / 8` CQ TPUs)**.",
			"`Section 5.3`: **`0`** evictions.",
			"`Section 5.4`: `Qualifying Workloads: 8 (completed=4, active_at_end=4)`, `Excluded: 0`, `Unadmitted: 0`, physical `EFFECTIVE SAT ≈ 44%–50%` (`8/16` cluster TPUs).",
		},
		MustNotHappen: []string{
			"Sanitization stripping the `v1 -> v2` template diff (`admitted_workloads_total` MUST be `8`, never `4`).",
			"Rollout stalling with `pending > 0` at `t=40s`.",
		},
		Sec51Target:    "88%–100% (~8/8 CQ TPUs across rollout)",
		Sec52Target:    "p-std < 2.5s (8 total admitted: 4 v1 + 4 v2)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "44%–50% (completed=4 v1 + active_at_end=4 v2)",
		InfraEvents:    inf85,
		WorkflowEvents: wf85,
		ExecEvents:     nil,
	})

	return scenarios
}
