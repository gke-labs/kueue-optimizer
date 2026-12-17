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

func makeHashBatchJobWFAndExec(
	name, wlName, localQueue, priorityClass string,
	priority, tpuPerPod, parallelism int,
	execSec, arrivalSec, admitSec float64,
	extraLabels common.OrderedObj,
) (common.OrderedObj, []common.OrderedObj) {
	labels := common.Obj(
		common.K("kueue.x-k8s.io/queue-name", localQueue),
		common.K("kueue.x-k8s.io/priority-class", priorityClass),
	)
	if len(extraLabels) > 0 {
		labels.Merge(extraLabels)
	}
	jobObj := common.Obj(
		common.K("apiVersion", "batch/v1"),
		common.K("kind", "Job"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("namespace", defaultNS),
			common.K("uid", common.DetUID("job:"+name)),
			common.K("creationTimestamp", fmtTS(arrivalSec)),
			common.K("labels", labels),
		)),
		common.K("spec", common.Obj(
			common.K("suspend", true),
			common.K("parallelism", parallelism),
			common.K("completions", parallelism),
			common.K("template", common.Obj(
				common.K("metadata", common.Obj(common.K("labels", common.Obj(common.K("app", name))))),
				common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
					RestartPolicy:       "Never",
					NoDefaultToleration: true,
					Resources:           common.MakeResourceMap(tpuPerPod*2, tpuPerPod*8, tpuPerPod),
				})),
			)),
		)),
	)
	wfEv := common.MakeWorkflowEvent(fmtTS(arrivalSec), "New", "NotAdmitted", jobObj)
	execEvs := common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
		WorkloadName:      wlName,
		Namespace:         defaultNS,
		OwnerKind:         "Job",
		OwnerName:         name,
		LocalQueueName:    localQueue,
		ClusterQueueName:  "cq-hash-dep",
		Priority:          common.IntPtr(priority),
		PriorityClassName: priorityClass,
		AdmittedTime:      fmtTS(admitSec),
		EndTime:           fmtTS(admitSec + execSec),
		DurationSec:       execSec,
		DurationStr:       fmt.Sprintf("%ds", int(execSec)),
		ExecutionTypeLast: true,
	})
	return wfEv, execEvs
}

func makeHashedDeploymentObj(
	name, selectorVal, localQueue, priorityClass string,
	replicas, tpuPerPod int,
	templateHash string,
	sensitiveLabels common.OrderedObj,
) common.OrderedObj {
	depLabels := common.Obj(
		common.K("kueue.x-k8s.io/queue-name", localQueue),
		common.K("kueue.x-k8s.io/priority-class", priorityClass),
	)
	depLabels.Merge(sensitiveLabels)
	tplLabels := common.Obj(common.K("app", selectorVal))
	tplLabels.Merge(sensitiveLabels)
	return common.Obj(
		common.K("apiVersion", "apps/v1"),
		common.K("kind", "Deployment"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("namespace", defaultNS),
			common.K("uid", common.DetUID("deploy:"+name)),
			common.K("creationTimestamp", fmtTS(0.0)),
			common.K("labels", depLabels),
		)),
		common.K("spec", common.Obj(
			common.K("replicas", replicas),
			common.K("paused", false),
			common.K("strategy", common.Obj(
				common.K("type", "RollingUpdate"),
				common.K("rollingUpdate", common.Obj(
					common.K("maxUnavailable", 1),
					common.K("maxSurge", 0),
				)),
			)),
			common.K("selector", common.Obj(common.K("matchLabels", common.Obj(common.K("app", selectorVal))))),
			common.K("template", common.Obj(
				common.K("metadata", common.Obj(
					common.K("labels", tplLabels),
					common.K("annotations", common.Obj(
						common.K("kueue-optimizer.gke.io/template-hash", templateHash),
					)),
				)),
				common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
					RestartPolicy:       "Always",
					NoDefaultToleration: true,
					ContainerName:       "server",
					Resources:           common.MakeResourceMap(tpuPerPod*2, tpuPerPod*8, tpuPerPod),
				})),
			)),
		)),
	)
}

func buildHashingPartB() []*ScenarioSpec {
	var scenarios []*ScenarioSpec
	const cat = "19. Anonymization & Sensitive-Data Hashing (--hash-names)"

	// st94: Hashed Deployment with Salted templateHash Upgrade & ScaleDown -> 0
	salt94 := []byte("st94-kueue-optimizer-hmac-salt-v1")
	hDep := hmacName(salt94, "infer-gateway")
	hAppLbl := hmacName(salt94, "infer-gateway-app")
	hDepSens := common.Obj(
		common.K("owner", hmacName(salt94, "serving-sre")),
		common.K("project", hmacName(salt94, "llm-serving-prod")),
	)
	thV1 := hmacTemplateHash(salt94, "image=corp/llm:v1;API_KEY=secret-v1")
	thV2 := hmacTemplateHash(salt94, "image=corp/llm:v2;API_KEY=secret-v2")
	hBatchJob := hmacName(salt94, "offline-eval-01")
	hBatchWL := hmacName(salt94, "job-offline-eval-01-wl")

	var inf94 []common.OrderedObj
	appendInfra(&inf94, makeNamespace(defaultNS))
	for i := 0; i < 4; i++ {
		appendInfra(&inf94, makeNode(i, nodeOpts{tpuPerNode: common.IntPtr(4), cpuPerNode: 16, memGiPerNode: 64}))
	}
	appendInfra(&inf94,
		makeFlavor(defaultFlavor, ""),
		makePriorityClass("p-std", 500),
		makeClusterQueue("cq-hash-dep", cqOpts{
			tpuQuota: 8, cpuQuota: common.IntPtr(32), memGiQuota: common.IntPtr(128),
			queueingStrategy: "StrictFIFO", withinCQ: "Never", reclaimWithinCohort: "Never",
		}),
		makeLocalQueue("lq-hash-dep", "cq-hash-dep", defaultNS),
	)

	depV1R4 := makeHashedDeploymentObj(hDep, hAppLbl, "lq-hash-dep", "p-std", 4, 2, thV1, hDepSens)
	depV2R4 := makeHashedDeploymentObj(hDep, hAppLbl, "lq-hash-dep", "p-std", 4, 2, thV2, hDepSens)
	depV2R2 := makeHashedDeploymentObj(hDep, hAppLbl, "lq-hash-dep", "p-std", 2, 2, thV2, hDepSens)
	depV2R0 := makeHashedDeploymentObj(hDep, hAppLbl, "lq-hash-dep", "p-std", 0, 2, thV2, hDepSens)

	batchWF94, batchEx94 := makeHashBatchJobWFAndExec(hBatchJob, hBatchWL, "lq-hash-dep", "p-std", 500, 4, 1, 6.0, 16.0, 18.0, hDepSens)

	wf94 := []common.OrderedObj{
		makeDepWFEvent(depWFOpts{eventOffsetSec: 0.0, eventType: "New", workloadState: "NotAdmitted", readyReplicas: 0, deployObj: depV1R4, updateTypesBeforeObject: true}),
		makeDepWFEvent(depWFOpts{eventOffsetSec: 8.0, eventType: "Update", workloadState: "Admitted", readyReplicas: 4, deployObj: depV2R4, updateTypes: []string{"Upgrade"}, updateTypesBeforeObject: true}),
		batchWF94,
		makeDepWFEvent(depWFOpts{eventOffsetSec: 18.0, eventType: "Update", workloadState: "Admitted", readyReplicas: 4, deployObj: depV2R2, updateTypes: []string{"ScaleDown"}, updateTypesBeforeObject: true}),
		makeDepWFEvent(depWFOpts{eventOffsetSec: 26.0, eventType: "Update", workloadState: "NotAdmitted", readyReplicas: 0, deployObj: depV2R0, updateTypes: []string{"ScaleDown", "StateTransition"}, updateTypesBeforeObject: true}),
	}

	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st94",
		Slug:             "hash-names-deployment-salted-upgrade-and-scale",
		Category:         cat,
		Title:            "`--hash-names` `Deployment` Salted `templateHash` Rolling `Upgrade` & `ScaleDown -> 0`",
		FeatureFocus:     "Verifies an anonymized `Deployment` (`h-<32hex>` name & matching hashed selectors) rolls over cleanly across distinct HMAC-salted `th-<16hex>` `templateHash` annotations, releases quota on `ScaleDown 4 -> 2` to unblock a hashed batch `Job`, and credits all retired replicas on `ScaleDown -> 0`",
		CmdFlags:         "--duration 34s",
		SetupSummary:     fmt.Sprintf("4 nodes (`16` TPUs), `cq-hash-dep` (`8` TPUs). Hashed `Deployment` (`replicas: 4`, `2` TPUs/pod = `8` TPUs, `maxUnavailable: 1, maxSurge: 0`) rolls from salted `%s` to `%s` at `t=+8s`; hashed batch `Job` (`4` TPUs, `6s`) arrives at `t=+16s`; `ScaleDown 4 -> 2` at `t=+18s` unblocks it; `ScaleDown 2 -> 0` at `t=+26s`.", thV1, thV2),
		ExpectedBehavior: "Distinct salted `templateHash` triggers a real `ReplicaSet` rollover (`4` v1 pods cleanly replaced by `4` v2 pods under `8`-TPU cap). At `t=+18s`, `ScaleDown 4 -> 2` frees `4` TPUs so the hashed batch `Job` admits (`wait ~2s`) and finishes at `~t=24s`. At `t=+26s`, `ScaleDown 2 -> 0` retires the last `2` replicas cleanly (`0` evictions).",
		ExpectedMetrics: []string{
			"`Execution Summary`: `pods running=0, succeeded=1` (hashed batch `Job`).",
			"`Section 5.2`: `p-std` records `9` admitted workloads (`4` v1 + `4` v2 serving replicas + `1` hashed batch `Job`).",
			"`Section 5.3`: **`0`** evictions.",
			"`Section 5.4`: `Qualifying Workloads: 9 (completed=9 [9 pods], active_at_end=0 [0 pods])`, `Excluded: 0`, `Unadmitted: 0`.",
		},
		MustNotHappen: []string{
			"Selector mismatch between hashed `spec.selector.matchLabels` and hashed `spec.template.metadata.labels`.",
			"Dropping the rolling `Upgrade` because `templateHash` was stripped or colliding.",
		},
		Sec51Target:    "~90%–100% (8/8 CQ TPUs)",
		Sec52Target:    "9 WLs (batch wait ~2s)",
		Sec53Target:    "0 evictions",
		Sec54Target:    "completed=9, active=0, excluded=0",
		InfraEvents:    inf94,
		WorkflowEvents: wf94,
		ExecEvents:     batchEx94,
	})

	// st95: Hashed 7-Level TAS + Annotation-Only t0 PodGroup + Preemption
	salt95 := []byte("st95-kueue-optimizer-hmac-salt-v1")
	var inf95 []common.OrderedObj
	appendInfra(&inf95, makeNamespace(defaultNS))
	for i := 0; i < 4; i++ {
		appendInfra(&inf95, makeNode(i, nodeOpts{tpuPerNode: common.IntPtr(4), cpuPerNode: 16, memGiPerNode: 64, withTopology: true}))
	}
	appendInfra(&inf95,
		makeTopology(defaultTopology),
		makeFlavor(defaultFlavor, defaultTopology),
		makePriorityClass("p-low", 100),
		makePriorityClass("p-high", 1000),
		makeClusterQueue("cq-hash-tas", cqOpts{
			tpuQuota: 16, cpuQuota: common.IntPtr(64), memGiQuota: common.IntPtr(256),
			queueingStrategy: "StrictFIFO", withinCQ: "LowerPriority", reclaimWithinCohort: "Never",
		}),
		makeLocalQueue("lq-hash-tas", "cq-hash-tas", defaultNS),
	)

	var wf95, ex95 []common.OrderedObj
	for i := 0; i < 2; i++ {
		hPG := hmacName(salt95, fmt.Sprintf("t0-tas-pg-%d", i))
		hPod := hmacName(salt95, fmt.Sprintf("t0-tas-pg-%d-pod-0", i))
		podObj := common.Obj(
			common.K("apiVersion", "v1"),
			common.K("kind", "Pod"),
			common.K("metadata", common.Obj(
				common.K("name", hPod),
				common.K("namespace", defaultNS),
				common.K("uid", common.DetUID("pod:"+hPod)),
				common.K("creationTimestamp", fmtTS(0.0)),
				common.K("labels", common.Obj(
					common.K("kueue.x-k8s.io/queue-name", "lq-hash-tas"),
					common.K("kueue.x-k8s.io/priority-class", "p-low"),
					common.K("owner", hmacName(salt95, fmt.Sprintf("tas-team-%d", i))),
				)),
				common.K("annotations", common.Obj(
					common.K("kueue.x-k8s.io/pod-group-name", hPG),
					common.K("kueue.x-k8s.io/pod-group-total-count", "1"),
					common.K("kueue.x-k8s.io/podset-required-topology", "kubernetes.io/hostname"),
				)),
			)),
			common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
				RestartPolicy:       "Never",
				NoDefaultToleration: true,
				Resources:           common.MakeResourceMap(8, 32, 4),
			})),
		)
		wf95 = append(wf95, common.MakeWorkflowEvent(fmtTS(0.0), "New", "Admitted", podObj))
		inf95 = append(inf95, makeHashT0PodInfraEvent(hashT0PodOpts{
			podName: hPod, namespace: defaultNS, placement: fmt.Sprintf("st-node-%02d", i),
			tpuPerPod: 4, workloadName: hPG, ownerKind: "PodGroup", ownerName: hPG, podSetName: "main", isTAS: true,
		}))
		ex95 = append(ex95, common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
			WorkloadName:      hPG,
			Namespace:         defaultNS,
			OwnerKind:         "PodGroup",
			OwnerName:         hPG,
			LocalQueueName:    "lq-hash-tas",
			ClusterQueueName:  "cq-hash-tas",
			Priority:          common.IntPtr(100),
			PriorityClassName: "p-low",
			AdmittedTime:      fmtTS(0.0),
			EndTime:           fmtTS(12.0),
			DurationSec:       12.0,
			DurationStr:       "12s",
			ExecutionTypeLast: true,
		})...)
	}

	for i := 0; i < 2; i++ {
		hJS := hmacName(salt95, fmt.Sprintf("tas-low-job-%d", i))
		hWL := hmacName(salt95, fmt.Sprintf("jobset-tas-low-job-%d-wl", i))
		wfEv, exList := makeScrapedJobSet(jobOpts{
			name: hJS, arrivalSec: float64(i) * 0.1, durationSec: 16.0,
			lq: "lq-hash-tas", cq: "cq-hash-tas", numPods: 1, tpuPerPod: common.IntPtr(4),
			prio: "p-low", tasLevel: "kubernetes.io/hostname",
		})
		setExecWorkloadName(exList, hWL)
		wf95 = append(wf95, wfEv)
		ex95 = append(ex95, exList...)
	}

	hHiJS := hmacName(salt95, "tas-high-urgent-0")
	hHiWL := hmacName(salt95, "jobset-tas-high-urgent-0-wl")
	wfHi, exHi := makeScrapedJobSet(jobOpts{
		name: hHiJS, arrivalSec: 4.0, durationSec: 8.0,
		lq: "lq-hash-tas", cq: "cq-hash-tas", numPods: 1, tpuPerPod: common.IntPtr(4),
		prio: "p-high", tasLevel: "kubernetes.io/hostname",
	})
	setExecWorkloadName(exHi, hHiWL)
	wf95 = append(wf95, wfHi)
	ex95 = append(ex95, exHi...)

	scenarios = append(scenarios, &ScenarioSpec{
		ScenarioID:       "st95",
		Slug:             "hash-names-tas-podgroup-annotation-and-preemption",
		Category:         cat,
		Title:            "`--hash-names` 7-Level TAS, Annotation-Only `t0` `PodGroup` & `LowerPriority` Preemption",
		FeatureFocus:     "Verifies `--hash-names` works end-to-end with 7-level TAS topology placement, annotation-only `kueue.x-k8s.io/pod-group-name: h-<32hex>` `t0` `PodGroup`s, and `LowerPriority` preemption of hashed workloads",
		CmdFlags:         "--no-skip-initial-offset",
		SetupSummary:     "4 TAS nodes (`16` TPUs, `st-slice-topology`), `cq-hash-tas` (`16` TPUs, `withinClusterQueue: LowerPriority`). At `t0`: 2 annotation-only hashed `PodGroup`s (`p-low`, `4` TPUs × `12s`, `st-node-00..01`). At `t=0s`: 2 hashed `p-low` TAS `JobSet`s (`4` TPUs × `16s`) fill `16/16` TPUs. At `t=+4s`: 1 hashed `p-high` TAS `JobSet` (`4` TPUs × `8s`) arrives.",
		ExpectedBehavior: "Loader groups the 2 annotation-only hashed `Pod`s into 2 pre-admitted TAS `InitialWorkloadPodGroup`s (occupying `st-node-00..01`). At `t=+4s`, the `p-high` hashed TAS `JobSet` preempts 1 `p-low` hashed workload (`wait < 2.5s`), runs for `8s`, and the preempted `p-low` workload re-admits and completes cleanly.",
		ExpectedMetrics: []string{
			"`Pre-Run Outline`: `Initial Kueue Workloads: 2 (2 pods)` (both `[TAS]`), `Initial Infra Pods: 0`.",
			"`Section 5.1`: `P90 = 100%` (`16/16` TPUs while the preemption plays out) and `AVG ≈ 58%–64%` over the whole `28s` run (`272 / 448` TPU-s = `60.7%`: `16/16` until `t=12s`, `8/16` until `t=16s`, then `4/16` while the re-admitted `p-low` workload finishes).",
			"`Section 5.2`: `p-high` `wait < 2.5s` (1 WL); `p-low` records the 2 initial arrivals + 1 re-admission.",
			"`Section 5.3`: **`1`** `Preempted` eviction (`p-low`).",
			"`Section 5.4`: all `5` hashed workloads complete (`0` unadmitted).",
		},
		MustNotHappen: []string{
			"Failing to group annotation-only `kueue.x-k8s.io/pod-group-name: h-<32hex>` pods into `InitialWorkloadPodGroup`s (`Initial Infra Pods` MUST be `0`).",
			"`p-high` waiting `>= 8s` instead of preempting a `p-low` hashed workload.",
		},
		Sec51Target:    "~58%–64% (60.7% theoretical; P90 100% = 16/16 TAS TPUs)",
		Sec52Target:    "p-high < 2.5s; p-low re-admits",
		Sec53Target:    "1 Preempted (p-low)",
		Sec54Target:    "5 completed (TAS + annotation PG)",
		InfraEvents:    inf95,
		WorkflowEvents: wf95,
		ExecEvents:     ex95,
	})

	return scenarios
}

func buildHashing5Scenarios() []*ScenarioSpec {
	return append(buildHashingPartA(), buildHashingPartB()...)
}
