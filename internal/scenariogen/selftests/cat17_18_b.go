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

func buildDeploymentsPartB() []*ScenarioSpec {
	var scenarios []*ScenarioSpec
	const cat18 = "18. Deployment Pauses, `t0` Status & Lifecycle"

	// st86: Deployment Rolling Upgrade Surge Deadlock (maxUnavailable=0, maxSurge=2)
	inf86 := makeDep4NodeInfra("cq-dep-upgrade-surge", "lq-dep-upgrade", 8, "Never", nil)
	d86V1 := makeDepObj("model-server", depObjOpts{
		localQueue:     "lq-dep-upgrade",
		replicas:       4,
		tpuPerPod:      2,
		templateHash:   "th-0000000000000001",
		maxUnavailable: 0,
		maxSurge:       2,
	})
	d86V2 := makeDepObj("model-server", depObjOpts{
		localQueue:     "lq-dep-upgrade",
		replicas:       4,
		tpuPerPod:      2,
		templateHash:   "th-0000000000000002",
		maxUnavailable: 0,
		maxSurge:       2,
	})
	wf86 := []common.OrderedObj{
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
			deployObj:         d86V1,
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
			deployObj:         d86V2,
			updateTypes:       []string{"Upgrade"},
		}),
	}
	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st86",
		Slug:             "deployment-rolling-upgrade-surge-deadlock",
		Category:         cat18,
		Title:            "`Deployment` Rolling Upgrade Surge Quota Deadlock (`maxUnavailable: 0, maxSurge: 2` — Twin of st85)",
		FeatureFocus:     "Direct A/B twin of `st85` changing ONLY `rollingUpdate` to `{maxUnavailable: 0, maxSurge: 2}` in the same `8`-TPU `ClusterQueue`: `2` surge `v2` pods block on Kueue admission gate while `4` `v1` pods hold `8/8` TPUs, reproducing the classic Kueue surge rollout deadlock",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st86-deployment-rolling-upgrade-surge-deadlock --duration 40s",
		SetupSummary:     "Identical 4 nodes (`16` physical TPUs), `8`-TPU `ClusterQueue`, and `model-server` `v1 -> v2` `Upgrade` at `t=+12s` as `st85`, changing ONLY `strategy.rollingUpdate` from `{maxUnavailable: 1, maxSurge: 0}` to `{maxUnavailable: 0, maxSurge: 2}` (`--duration 40s`).",
		ExpectedBehavior: "At `t=0s`, `4` `v1` pods fill `8/8` CQ TPUs. At `t=+12s`, `deployment-controller` creates `2` surge `v2` pods WITHOUT terminating any `v1` pod (`maxUnavailable: 0`). Because `8/8` CQ TPUs are already held by `v1`, both `v2` surge `Workload`s stay `QuotaReserved=False` (`pending=2`), freezing the rollout at `4` `v1` running + `2` `v2` gated (`4` total admissions vs. `8` in `st85`).",
		ExpectedMetrics: []string{
			"`Execution Summary`: `admitted=4, pending=2` (`4` total admissions vs. `8` in `st85`).",
			"`Section 5.1`: `cq-dep-upgrade-surge` holds **`95%–100%` (`8/8` CQ TPUs)**.",
			"`Section 5.3`: **`0`** evictions.",
			"`Section 5.4`: `Qualifying Workloads: 4 (completed=0, active_at_end=4)`, `Unadmitted: 2 [2 pods]`, physical `EFFECTIVE SAT ≈ 45%–50%`.",
		},
		MustNotHappen: []string{
			"Completing the `v2` rollout when `maxUnavailable: 0` and `0` spare CQ quota exists (`pending` MUST be `2` at `t=40s`).",
		},
		Sec51Target:    "95%–100% (8/8 CQ TPUs held by v1)",
		Sec52Target:    "p-std < 2.0s (4 v1 admitted; 2 v2 pending)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "45%–50% (active_at_end=4 v1, Unadmitted=2 v2)",
		InfraEvents:    inf86,
		WorkflowEvents: wf86,
		ExecEvents:     nil,
	})

	// st87 & st88: Deployment Pause & Resume vs. Unpaused Immediate Upgrade
	for _, withPause := range []bool{true, false} {
		scID := "st87"
		slug := "deployment-pause-defers-rollout-and-resume"
		cqName := "cq-dep-paused"
		if !withPause {
			scID = "st88"
			slug = "deployment-unpaused-immediate-rollout-control"
			cqName = "cq-dep-unpaused"
		}
		lqName := "lq-dep-pause"
		inf := makeDep4NodeInfra(cqName, lqName, 16, "Never", nil)

		dInit1TPU := makeDepObj("embed-svc", depObjOpts{
			localQueue:   lqName,
			replicas:     3,
			tpuPerPod:    1,
			paused:       false,
			templateHash: "th-0000000000000010",
		})
		wfPR := []common.OrderedObj{
			makeDepWFEvent(depWFOpts{
				eventOffsetSec:    0.0,
				creationOffsetSec: 0.0,
				eventType:         "New",
				workloadState:     "NotAdmitted",
				name:              "embed-svc",
				localQueue:        lqName,
				replicas:          3,
				readyReplicas:     0,
				paused:            false,
				templateHash:      "th-0000000000000010",
				deployObj:         dInit1TPU,
			}),
		}

		if withPause {
			dPaused := makeDepObj("embed-svc", depObjOpts{
				localQueue:   lqName,
				replicas:     3,
				tpuPerPod:    1,
				paused:       true,
				templateHash: "th-0000000000000010",
			})
			dUpgWhilePaused := makeDepObj("embed-svc", depObjOpts{
				localQueue:   lqName,
				replicas:     3,
				tpuPerPod:    4,
				paused:       true,
				templateHash: "th-0000000000000020",
			})
			dResumed := makeDepObj("embed-svc", depObjOpts{
				localQueue:   lqName,
				replicas:     3,
				tpuPerPod:    4,
				paused:       false,
				templateHash: "th-0000000000000020",
			})
			wfPR = append(wfPR,
				makeDepWFEvent(depWFOpts{
					eventOffsetSec:    8.0,
					creationOffsetSec: 0.0,
					eventType:         "Update",
					workloadState:     "Admitted",
					name:              "embed-svc",
					localQueue:        lqName,
					replicas:          3,
					readyReplicas:     3,
					paused:            true,
					templateHash:      "th-0000000000000010",
					deployObj:         dPaused,
					updateTypes:       []string{"Paused"},
				}),
				makeDepWFEvent(depWFOpts{
					eventOffsetSec:    11.0,
					creationOffsetSec: 0.0,
					eventType:         "Update",
					workloadState:     "Admitted",
					name:              "embed-svc",
					localQueue:        lqName,
					replicas:          3,
					readyReplicas:     3,
					paused:            true,
					templateHash:      "th-0000000000000020",
					deployObj:         dUpgWhilePaused,
					updateTypes:       []string{"Upgrade"},
				}),
				makeDepWFEvent(depWFOpts{
					eventOffsetSec:    24.0,
					creationOffsetSec: 0.0,
					eventType:         "Update",
					workloadState:     "Admitted",
					name:              "embed-svc",
					localQueue:        lqName,
					replicas:          3,
					readyReplicas:     3,
					paused:            false,
					templateHash:      "th-0000000000000020",
					deployObj:         dResumed,
					updateTypes:       []string{"Resumed"},
				}),
			)
			scenarios = append(scenarios, &ScenarioSpec{
				ScenarioID:       scID,
				Slug:             slug,
				Category:         cat18,
				Title:            "`Deployment` Pause (`spec.paused: true`) Deferring `1 -> 4` TPU Upgrade Until Resume",
				FeatureFocus:     "Verifies `Paused` (`t=+8s`) freezes `Deployment` rollout when a `1 -> 4` TPU/pod `Upgrade` arrives at `t=+11s` (keeping usage at `3/16` TPUs across `t=0..24s`), and `Resumed` (`spec.paused: false` via Server-Side Apply at `t=+24s`) triggers the `12`-TPU rollout",
				RecommendedCmd:   fmt.Sprintf("./bin/kueue-optimizer testrunner testscenarios/self-tests/%s-%s --duration 40s", scID, slug),
				SetupSummary:     "4 nodes (`16` TPUs), `cq-dep-paused` (`16` TPUs), `--duration 40s`. `embed-svc` (`replicas: 3`, `1` TPU/pod = `3` TPUs) starts at `t=0s`, pauses at `t=+8s`, upgrades template to `4` TPUs/pod (`12` TPUs) at `t=+11s` while paused, and resumes at `t=+24s`.",
				ExpectedBehavior: "During `t=0..24s`, `embed-svc` consumes only `3/16` TPUs (`18.75%`) because `spec.paused: true` blocks `deployment-controller` from rolling out the `t=+11s` `4`-TPU template. At `t=+24s`, `spec.paused: false` unblocks the rollout, jumping quota usage to `12/16` TPUs (`75%`) for `t=24..40s` (`AVG ≈ 35%–46%`).",
				ExpectedMetrics: []string{
					"`Section 1 (kueue_admitted_workloads_total)`: **`6`** admitted replica `Workload`s (`3` `1`-TPU `v1` + `3` `4`-TPU `v2`).",
					"`Section 5.1`: `cq-dep-paused` `google.com/tpu` stays at `18.75%` (`3/16`) until `t=24s`, then jumps to `75%` (`12/16`, **`AVG ≈ 35%–46%`**).",
					"`Section 5.3`: **`0`** evictions.",
					"`Section 5.4`: `Qualifying Workloads: 6 (completed=3, active_at_end=3)`, `EFFECTIVE SAT ≈ 36%–45%` (strictly lower than `st88`'s `~54%–63%`).",
				},
				MustNotHappen: []string{
					"Rolling out `4`-TPU pods at `t=+11s` while `spec.paused: true`.",
					"Server-Side Apply failing to clear `spec.paused` back to `false` at `t=+24s` (leaving usage stuck at `3` TPUs).",
				},
				Sec51Target:    "18.75% (t=0..24s) -> 75% (t=24..40s, AVG ~41%)",
				Sec52Target:    "p-std < 2.5s (6 total admitted: 3 v1 + 3 v2)",
				Sec53Target:    "0 evictions",
				Sec54Target:    "36%–45% (completed=3 v1 + active_at_end=3 v2)",
				InfraEvents:    inf,
				WorkflowEvents: wfPR,
				ExecEvents:     nil,
			})
		} else {
			dUpgImmediate := makeDepObj("embed-svc", depObjOpts{
				localQueue:   lqName,
				replicas:     3,
				tpuPerPod:    4,
				paused:       false,
				templateHash: "th-0000000000000020",
			})
			wfPR = append(wfPR, makeDepWFEvent(depWFOpts{
				eventOffsetSec:    11.0,
				creationOffsetSec: 0.0,
				eventType:         "Update",
				workloadState:     "Admitted",
				name:              "embed-svc",
				localQueue:        lqName,
				replicas:          3,
				readyReplicas:     3,
				paused:            false,
				templateHash:      "th-0000000000000020",
				deployObj:         dUpgImmediate,
				updateTypes:       []string{"Upgrade"},
			}))
			scenarios = append(scenarios, &ScenarioSpec{
				ScenarioID:       scID,
				Slug:             slug,
				Category:         cat18,
				Title:            "Unpaused `Deployment` Immediate `1 -> 4` TPU Upgrade at `t=+11s` (Control Twin of st87)",
				FeatureFocus:     "Direct A/B control twin of `st87` omitting `Paused`/`Resumed`: the `t=+11s` `1 -> 4` TPU/pod `Upgrade` rolls out `13s` earlier (`t=11s` vs. `t=24s`), lifting time-weighted TPU utilization and `Section 5.4` saturation by `~16–20pp`",
				RecommendedCmd:   fmt.Sprintf("./bin/kueue-optimizer testrunner testscenarios/self-tests/%s-%s --duration 40s", scID, slug),
				SetupSummary:     "Identical 4 nodes (`16` TPUs), `cq-dep-unpaused` (`16` TPUs), `embed-svc` (`replicas: 3`, `1` TPU/pod at `t=0s`), and `4`-TPU/pod `Upgrade` at `t=+11s` as `st87`, omitting the `t=+8s` `Paused` and `t=+24s` `Resumed` events (`--duration 40s`).",
				ExpectedBehavior: "At `t=+11s`, `embed-svc` immediately rolls from `3 x 1` TPU (`18.75%`) to `3 x 4` TPUs (`12/16 = 75%`) and runs at `12` TPUs for `~29s` (`t=11..40s`) instead of `~16s` (`t=24..40s` in `st87`).",
				ExpectedMetrics: []string{
					"`Section 1 (kueue_admitted_workloads_total)`: **`6`** admitted replica `Workload`s (`3` `v1` + `3` `v2`).",
					"`Section 5.1`: `cq-dep-unpaused` `google.com/tpu` jumps to `75%` (`12/16`) at `t=+11s` (**`AVG ≈ 54%–65%`** > `st87` `~35%–46%`).",
					"`Section 5.3`: **`0`** evictions.",
					"`Section 5.4`: `Qualifying Workloads: 6 (completed=3, active_at_end=3)`, `EFFECTIVE SAT ≈ 54%–63%` (`+16–20pp` above `st87`).",
				},
				MustNotHappen: []string{
					"`Section 5.4 EFFECTIVE SAT` in `st88` being lower than or equal to paused `st87`.",
				},
				Sec51Target:    "18.75% (t=0..11s) -> 75% (t=11..40s, AVG ~59%)",
				Sec52Target:    "p-std < 2.5s (6 total admitted: 3 v1 + 3 v2)",
				Sec53Target:    "0 evictions",
				Sec54Target:    "54%–63% (completed=3 v1 + active_at_end=3 v2)",
				InfraEvents:    inf,
				WorkflowEvents: wfPR,
				ExecEvents:     nil,
			})
		}
	}

	// st89: t0 Deployment Full & Partial Readiness Status + Preemption & Recovery
	inf89 := makeDep4NodeInfra("cq-dep-t0-preempt", "lq-dep-t0", 16, "LowerPriority", []prioPair{{"p-low", 50}, {"p-high", 200}})
	var wf89, ex89 []common.OrderedObj

	dSteady := makeDepObj("steady-srv", depObjOpts{
		localQueue:    "lq-dep-t0",
		replicas:      2,
		tpuPerPod:     2,
		priorityClass: "p-std",
		templateHash:  "th-0000000000000089",
	})
	wf89 = append(wf89, makeDepWFEvent(depWFOpts{
		eventOffsetSec:    0.0,
		creationOffsetSec: 0.0,
		eventType:         "New",
		workloadState:     "Admitted",
		name:              "steady-srv",
		localQueue:        "lq-dep-t0",
		replicas:          2,
		readyReplicas:     2,
		paused:            false,
		templateHash:      "th-0000000000000089",
		deployObj:         dSteady,
	}))
	for rI := 0; rI < 2; rI++ {
		pEv, eEvs := makeDepT0PodAndExec(depT0PodOpts{
			deployName:    "steady-srv",
			replicaIdx:    rI,
			placementNode: "st-node-00",
			localQueue:    "lq-dep-t0",
			clusterQueue:  "cq-dep-t0-preempt",
			priorityClass: "p-std",
			priorityValue: 100,
		})
		inf89 = append(inf89, pEv)
		ex89 = append(ex89, eEvs...)
	}

	dBG := makeDepObj("bg-embed", depObjOpts{
		localQueue:    "lq-dep-t0",
		replicas:      2,
		tpuPerPod:     2,
		priorityClass: "p-low",
		templateHash:  "th-0000000000000089",
	})
	wf89 = append(wf89, makeDepWFEvent(depWFOpts{
		eventOffsetSec:    0.0,
		creationOffsetSec: 0.0,
		eventType:         "New",
		workloadState:     "Admitted",
		name:              "bg-embed",
		localQueue:        "lq-dep-t0",
		replicas:          2,
		readyReplicas:     2,
		paused:            false,
		templateHash:      "th-0000000000000089",
		deployObj:         dBG,
	}))
	for rI := 0; rI < 2; rI++ {
		pEv, eEvs := makeDepT0PodAndExec(depT0PodOpts{
			deployName:    "bg-embed",
			replicaIdx:    rI,
			placementNode: "st-node-01",
			localQueue:    "lq-dep-t0",
			clusterQueue:  "cq-dep-t0-preempt",
			priorityClass: "p-low",
			priorityValue: 50,
		})
		inf89 = append(inf89, pEv)
		ex89 = append(ex89, eEvs...)
	}

	dPartial := makeDepObj("partial-api", depObjOpts{
		localQueue:    "lq-dep-t0",
		replicas:      6,
		tpuPerPod:     2,
		priorityClass: "p-low",
		templateHash:  "th-0000000000000089",
	})
	wf89 = append(wf89, makeDepWFEvent(depWFOpts{
		eventOffsetSec:    0.0,
		creationOffsetSec: 0.0,
		eventType:         "New",
		workloadState:     "Admitted",
		name:              "partial-api",
		localQueue:        "lq-dep-t0",
		replicas:          6,
		readyReplicas:     4,
		paused:            false,
		templateHash:      "th-0000000000000089",
		deployObj:         dPartial,
	}))
	for rI := 0; rI < 4; rI++ {
		pEv, eEvs := makeDepT0PodAndExec(depT0PodOpts{
			deployName:    "partial-api",
			replicaIdx:    rI,
			placementNode: fmt.Sprintf("st-node-%02d", 2+(rI/2)),
			localQueue:    "lq-dep-t0",
			clusterQueue:  "cq-dep-t0-preempt",
			priorityClass: "p-low",
			priorityValue: 50,
		})
		inf89 = append(inf89, pEv)
		ex89 = append(ex89, eEvs...)
	}

	jUrgWF, jUrgEx := makeDepBatchJobAndExecEvents(depBatchJobOpts{
		name:              "urgent-eval",
		localQueue:        "lq-dep-t0",
		clusterQueue:      "cq-dep-t0-preempt",
		priorityClass:     "p-high",
		priorityValue:     200,
		arrivalOffsetSec:  8.0,
		admittedOffsetSec: common.Float64Ptr(8.5),
		durationSec:       common.Float64Ptr(10.0),
		parallelism:       4,
		tpuPerPod:         2,
		cpuPerPod:         2,
		memGiPerPod:       8,
	})
	wf89 = append(wf89, jUrgWF)
	ex89 = append(ex89, jUrgEx...)

	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st89",
		Slug:             "deployment-t0-partial-status-and-preemption",
		Category:         cat18,
		Title:            "`t0` `Deployment` Full (`2/2`) & Partial (`4/6`) Readiness + `LowerPriority` Preemption & Recovery",
		FeatureFocus:     "Verifies `InitialDeploymentBootstrap` pre-admits exact `readyReplicas` (`steady-srv` `2/2`, `bg-embed` `2/2`, `partial-api` `4/6` with `2` gated in `LocalQueue`) at `t0` with `0` extra `admitted_workloads_total`, then preempts `4` `p-low` serving replicas when `p-high` `urgent-eval` (`8` TPUs, `10s`) arrives at `t=+8s`, and automatically heals via `ReplicaSet` after `t=+18s`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st89-deployment-t0-partial-status-and-preemption --no-skip-initial-offset --duration 38s",
		SetupSummary:     "4 nodes (`16` TPUs), `cq-dep-t0-preempt` (`16` TPUs, `withinClusterQueue: LowerPriority`), `--no-skip-initial-offset --duration 38s`. At `t0`: `steady-srv` (`p-std=100`, `2/2` = `4` TPUs), `bg-embed` (`p-low=50`, `2/2` = `4` TPUs), and partially admitted `partial-api` (`p-low=50`, `4/6` = `8` TPUs running + `2` pending = `16/16` TPUs full). At `t=+8s`: `urgent-eval` (`p-high=200`, `8` TPUs, `10s` `Job`) arrives.",
		ExpectedBehavior: "At `t0`, `8` replica `Workload`s are pre-admitted (`8/10` desired replicas) and `partial-api`'s remaining `2` replicas stay queued in `LocalQueue`. At `t=+8s`, `urgent-eval` (`p-high=200`) preempts `4` `p-low` serving replicas (`8` TPUs) while protecting `steady-srv` (`p-std=100`); `ReplicaSet` immediately creates `4` replacement gated pods. Once `urgent-eval` finishes at `~t=18.5s`, `4` queued `p-low` serving replicas re-admit (`admitted=8, pending=2` restored).",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Deployments: 3 Deployment(s) (8/10 replica(s) ready at t0)`, `Initial Infra Pods: 0`.",
			"`Section 5.2`: `p-high` (`urgent-eval`) waits **`< 2.5s`**; `4` `p-low` serving replicas admit after `t=18.5s`.",
			"`Section 5.3`: **`Total Evictions == 4`** (`InClusterQueue` preemptions of `p-low` serving replicas; `0` `p-std` evictions).",
			"`Section 5.4`: `completed=1` (`urgent-eval`), `active_at_end=8`, `Excluded: 4` (the `4` preempted `t0` serving replicas), `Unadmitted: 2` (`2` excess `p-low` replicas exceeding `16`-TPU quota).",
		},
		MustNotHappen: []string{
			"Pre-admitting all `6/6` `partial-api` replicas at `t0` (`readyReplicas: 4` MUST keep `2` gated).",
			"Duplicating `t0` `Deployment` pods into `Initial Infra Pods` (`Initial Infra Pods` MUST be `0`).",
			"Evicting `p-std` `steady-srv` instead of `p-low` replicas.",
		},
		Sec51Target:    "92%–100% (16/16 TPUs across t0, preemption & heal)",
		Sec52Target:    "p-high < 2.5s; 4 healed p-low admit post-18s",
		Sec53Target:    "4 InClusterQueue preemptions (p-low)",
		Sec54Target:    "72%–86% (completed=1, active_at_end=8, Excluded=4)",
		InfraEvents:    inf89,
		WorkflowEvents: wf89,
		ExecEvents:     ex89,
	})

	// st90: t0 Deployment Deletion, Same-Name Re-Creation & Canary Creation/Deletion
	inf90 := makeDep4NodeInfra("cq-dep-lifecycle", "lq-dep-lifecycle", 16, "Never", nil)
	var wf90, ex90 []common.OrderedObj

	dEphInc0 := makeDepObj("ephemeral-srv", depObjOpts{
		localQueue:        "lq-dep-lifecycle",
		replicas:          4,
		tpuPerPod:         2,
		templateHash:      "th-0000000000000090",
		creationOffsetSec: 0.0,
		incarnation:       0,
	})
	wf90 = append(wf90, makeDepWFEvent(depWFOpts{
		eventOffsetSec:    0.0,
		creationOffsetSec: 0.0,
		eventType:         "New",
		workloadState:     "Admitted",
		name:              "ephemeral-srv",
		localQueue:        "lq-dep-lifecycle",
		replicas:          4,
		readyReplicas:     4,
		paused:            false,
		templateHash:      "th-0000000000000090",
		deployObj:         dEphInc0,
	}))
	for rI := 0; rI < 4; rI++ {
		pEv, eEvs := makeDepT0PodAndExec(depT0PodOpts{
			deployName:    "ephemeral-srv",
			replicaIdx:    rI,
			placementNode: fmt.Sprintf("st-node-%02d", rI),
			localQueue:    "lq-dep-lifecycle",
			clusterQueue:  "cq-dep-lifecycle",
			priorityClass: "p-std",
			priorityValue: 100,
			scrapeEndSec:  8.0,
		})
		inf90 = append(inf90, pEv)
		ex90 = append(ex90, eEvs...)
	}

	wf90 = append(wf90, makeDepWFEvent(depWFOpts{
		eventOffsetSec:    8.0,
		creationOffsetSec: 0.0,
		eventType:         "Deleted",
		workloadState:     "Admitted",
		name:              "ephemeral-srv",
		localQueue:        "lq-dep-lifecycle",
		replicas:          4,
		readyReplicas:     4,
		paused:            false,
		templateHash:      "th-0000000000000090",
		deployObj:         dEphInc0,
	}))

	dEphInc1 := makeDepObj("ephemeral-srv", depObjOpts{
		localQueue:        "lq-dep-lifecycle",
		replicas:          6,
		tpuPerPod:         2,
		templateHash:      "th-0000000000000091",
		creationOffsetSec: 12.0,
		incarnation:       1,
	})
	dCanary := makeDepObj("canary-srv", depObjOpts{
		localQueue:        "lq-dep-lifecycle",
		replicas:          2,
		tpuPerPod:         2,
		templateHash:      "th-0000000000000092",
		creationOffsetSec: 12.0,
		incarnation:       0,
	})
	wf90 = append(wf90,
		makeDepWFEvent(depWFOpts{
			eventOffsetSec:    12.0,
			creationOffsetSec: 12.0,
			eventType:         "New",
			workloadState:     "NotAdmitted",
			name:              "ephemeral-srv",
			localQueue:        "lq-dep-lifecycle",
			replicas:          6,
			readyReplicas:     0,
			paused:            false,
			templateHash:      "th-0000000000000091",
			deployObj:         dEphInc1,
		}),
		makeDepWFEvent(depWFOpts{
			eventOffsetSec:    12.0,
			creationOffsetSec: 12.0,
			eventType:         "New",
			workloadState:     "NotAdmitted",
			name:              "canary-srv",
			localQueue:        "lq-dep-lifecycle",
			replicas:          2,
			readyReplicas:     0,
			paused:            false,
			templateHash:      "th-0000000000000092",
			deployObj:         dCanary,
		}),
		makeDepWFEvent(depWFOpts{
			eventOffsetSec:    26.0,
			creationOffsetSec: 12.0,
			eventType:         "Deleted",
			workloadState:     "Admitted",
			name:              "canary-srv",
			localQueue:        "lq-dep-lifecycle",
			replicas:          2,
			readyReplicas:     2,
			paused:            false,
			templateHash:      "th-0000000000000092",
			deployObj:         dCanary,
		}),
	)

	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st90",
		Slug:             "deployment-t0-delete-and-recreate-lifecycle",
		Category:         cat18,
		Title:            "`t0` `Deployment` Deletion, Same-Name Incarnation-`1` Re-Creation & Canary Creation/Deletion",
		FeatureFocus:     "Verifies full `Deployment` deletion & creation lifecycle: `t0` `ephemeral-srv` (`4/4` = `8` TPUs) is deleted at `t=+8s` (freeing `100%` of its ReplicaSet/Pods/Workloads), re-created with the same name at `t=+12s` (`replicas: 6` = `12` TPUs) alongside new `canary-srv` (`replicas: 2` = `4` TPUs -> `16/16` TPUs), and `canary-srv` is deleted at `t=+26s` without touching `ephemeral-srv`",
		RecommendedCmd:   "./bin/kueue-optimizer testrunner testscenarios/self-tests/st90-deployment-t0-delete-and-recreate-lifecycle --no-skip-initial-offset --duration 38s",
		SetupSummary:     "4 nodes (`16` TPUs), `cq-dep-lifecycle` (`16` TPUs), `--no-skip-initial-offset --duration 38s`. `t0`: `ephemeral-srv` inc `0` (`4/4` = `8` TPUs); `t=+8s`: `Deleted` `ephemeral-srv` inc `0`; `t=+12s`: `New` `ephemeral-srv` inc `1` (`replicas: 6` = `12` TPUs) + `New` `canary-srv` (`replicas: 2` = `4` TPUs); `t=+26s`: `Deleted` `canary-srv`.",
		ExpectedBehavior: "At `t=+8s`, `_execute_workflow_deletion` deletes `ephemeral-srv` inc `0`, its `ReplicaSet`, and its `4` pods (`wait_gone=True`), dropping usage `8 -> 0` TPUs and crediting `4` cleanly retired serving replicas. At `t=+12s`, `ephemeral-srv` inc `1` (`6` pods) and `canary-srv` (`2` pods) admit cleanly (`16/16` TPUs = `100%`). At `t=+26s`, deleting `canary-srv` removes only `canary-srv`'s `ReplicaSet`/pods (`16 -> 12` TPUs = `75%`), leaving `ephemeral-srv` inc `1`'s `6` pods running (`completed=6`, `active_at_end=6`, `Excluded=0`).",
		ExpectedMetrics: []string{
			"`Execution Summary`: `Initial Deployments: 1 Deployment(s) (4/4 replica(s) ready at t0)`, `Workflows Submitted: 2/2`, `admitted=6, pending=0`, `pods running=6` at `t=38s`.",
			"`Section 1 (kueue_admitted_workloads_total)`: **`8`** post-`t0` admissions (`6` `ephemeral-srv` inc `1` + `2` `canary-srv`; `t0` inc `0` adds `0` counter increments).",
			"`Section 5.3`: **`0`** evictions (graceful `Deployment` deletions are NOT Kueue evictions).",
			"`Section 5.4`: `Qualifying Workloads: 12 (completed=6, active_at_end=6)` (`4` inc-`0` + `2` `canary-srv` retired + `6` inc-`1` active), `Excluded: 0`.",
		},
		MustNotHappen: []string{
			"Stale `ReplicaSet` or pods from `ephemeral-srv` inc `0` surviving `t=+8s` deletion and blocking inc `1`'s `12` + `canary-srv`'s `4` = `16` TPUs.",
			"Deleting `canary-srv` at `t=+26s` accidentally killing any pod of `ephemeral-srv` inc `1`.",
			"Misclassifying deleted `t0` or `canary-srv` serving replicas as `Excluded (Interrupted)` (`Excluded` MUST be `0`).",
		},
		Sec51Target:    "50% (t0..8s) -> 0% -> 100% (12..26s) -> 75%",
		Sec52Target:    "p-std < 2.5s (8 post-t0 replica Workloads)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "62%–76% (completed=6 retired + active_at_end=6)",
		InfraEvents:    inf90,
		WorkflowEvents: wf90,
		ExecEvents:     ex90,
	})

	return scenarios
}

func buildDeployment10Scenarios() []*ScenarioSpec {
	out := make([]*ScenarioSpec, 0, 10)
	out = append(out, buildDeploymentsPartA()...)
	out = append(out, buildDeploymentsPartB()...)
	return out
}
