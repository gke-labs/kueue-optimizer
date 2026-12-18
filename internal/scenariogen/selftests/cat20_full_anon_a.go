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
	"time"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

var fullAnonBaseTime = time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)

func fullAnonFmtTS(offsetSec float64) string {
	return common.FmtTS(fullAnonBaseTime, offsetSec)
}

func buildST96CohortReclaim() ([]common.OrderedObj, []common.OrderedObj, []common.OrderedObj) {
	var infra []common.OrderedObj
	appendInfraAt(&infra, fullAnonBaseTime, common.MakeKueueConfiguration(common.KueueConfigOptions{}))
	for i := 0; i < 8; i++ {
		appendInfraAt(&infra, fullAnonBaseTime, makeAnonKWOKNode(i, 16, 64, common.IntPtr(4), common.Obj(common.K("pool", "pool-prod-tpu")), nil))
	}

	appendInfraAt(&infra, fullAnonBaseTime,
		makeAnonNS("org-ml-research", common.Obj(common.K("team", "research"), common.K("department", "ai-research"))),
		makeAnonNS("org-ads-ranking", common.Obj(common.K("team", "ads-ranking"), common.K("department", "monetization"))),
		common.MakeResourceFlavor(common.ResourceFlavorOptions{
			Name:       "rf-v7x-shared",
			NodeLabels: common.Obj(common.K("pool", "pool-prod-tpu"), common.K("type", "kwok")),
		}),
		common.MakeCohort(common.CohortOptions{
			Name:           "cohort-enterprise-ai",
			ResourceGroups: []common.OrderedObj{common.MakeStandardResourceGroup("rf-v7x-shared", 0, 0, common.IntPtr(0), nil, nil)},
		}),
		common.MakeWorkloadPriorityClass("prio-batch-low", "", 100),
		common.MakeWorkloadPriorityClass("prio-train-high", "", 1000),
	)

	for _, cqName := range []string{"cq-research-gpu", "cq-ads-serving"} {
		appendInfraAt(&infra, fullAnonBaseTime, common.MakeClusterQueue(common.ClusterQueueOptions{
			Name:                cqName,
			WithinClusterQueue:  "LowerPriority",
			ReclaimWithinCohort: "Any",
			CohortName:          "cohort-enterprise-ai",
			SpecOrder:           common.CQOrderCohortBeforeResources,
			ResourceGroups:      []common.OrderedObj{common.MakeStandardResourceGroup("rf-v7x-shared", 64, 256, common.IntPtr(16), nil, nil)},
		}))
	}

	appendInfraAt(&infra, fullAnonBaseTime,
		common.MakeLocalQueue(common.LocalQueueOptions{Name: "lq-research-main", Namespace: "org-ml-research", ClusterQueue: "cq-research-gpu"}),
		common.MakeLocalQueue(common.LocalQueueOptions{Name: "lq-ads-prod", Namespace: "org-ads-ranking", ClusterQueue: "cq-ads-serving"}),
	)

	var workflows, execs []common.OrderedObj
	addJS := func(name, namespace, lq, cq, rjName, prioClass string, prio int, sensitiveLabels common.OrderedObj, arrSec, durSec float64) {
		uid := common.DetUID(fmt.Sprintf("st96:jobset:%s/%s", namespace, name))
		wlName := fmt.Sprintf("jobset-%s-%s", name, uid[:5])
		ts := fullAnonFmtTS(arrSec)
		endTS := fullAnonFmtTS(arrSec + durSec)
		metaLabels := common.Obj(
			common.K("kueue.x-k8s.io/queue-name", lq),
			common.K("kueue.x-k8s.io/priority-class", prioClass),
		)
		metaLabels.Merge(sensitiveLabels)

		jsObj := common.Obj(
			common.K("apiVersion", "jobset.x-k8s.io/v1alpha2"),
			common.K("kind", "JobSet"),
			common.K("metadata", common.Obj(
				common.K("name", name),
				common.K("namespace", namespace),
				common.K("uid", uid),
				common.K("creationTimestamp", ts),
				common.K("labels", metaLabels),
			)),
			common.K("spec", common.Obj(
				common.K("suspend", true),
				common.K("replicatedJobs", []common.OrderedObj{
					common.Obj(
						common.K("name", rjName),
						common.K("replicas", 1),
						common.K("template", common.Obj(
							common.K("metadata", common.Obj()),
							common.K("spec", common.Obj(
								common.K("parallelism", 1),
								common.K("completions", 1),
								common.K("backoffLimit", 0),
								common.K("template", common.Obj(
									common.K("metadata", common.Obj(common.K("labels", sensitiveLabels.Clone()))),
									common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
										RestartPolicy: "Never",
										ContainerName: "trainer",
										Resources:     common.MakeResourceMap(16, 64, 4),
									})),
								)),
							)),
						)),
					),
				}),
			)),
		)
		workflows = append(workflows, common.MakeWorkflowEvent(ts, "New", "NotAdmitted", jsObj))
		execs = append(execs, common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
			WorkloadName:           wlName,
			Namespace:              namespace,
			OwnerKind:              "JobSet",
			OwnerName:              name,
			OwnerAPIVersion:        "jobset.x-k8s.io/v1alpha2",
			LocalQueueName:         lq,
			ClusterQueueName:       cq,
			Priority:               common.IntPtr(prio),
			PriorityClassName:      prioClass,
			CreationTime:           ts,
			AdmittedTime:           ts,
			EndTime:                endTS,
			DurationSec:            durSec,
			DurationStr:            fmtDurG(durSec),
			IncludePreemptedReason: true,
		})...)
	}

	resLabels := common.Obj(
		common.K("owner", "alice"),
		common.K("team", "research"),
		common.K("project", "llm-pretrain-secret"),
		common.K("cost-center", "cc-4201"),
	)
	for i := 0; i < 8; i++ {
		arr := 0.5
		if i < 4 {
			arr = 0.0
		}
		addJS(fmt.Sprintf("res-pretrain-%02d", i), "org-ml-research", "lq-research-main", "cq-research-gpu", "rj-pretrain-worker", "prio-batch-low", 100, resLabels, arr, 24.0)
	}

	adsLabels := common.Obj(
		common.K("owner", "bob"),
		common.K("team", "ads-ranking"),
		common.K("project", "ctr-ranker-secret"),
		common.K("cost-center", "cc-7100"),
	)
	for i := 0; i < 4; i++ {
		addJS(fmt.Sprintf("ads-eval-%02d", i), "org-ads-ranking", "lq-ads-prod", "cq-ads-serving", "rj-ads-eval", "prio-train-high", 1000, adsLabels, 8.0+float64(0.05*float64(i)), 10.0)
	}

	return infra, workflows, execs
}

func buildST97DualFlavorTAST0() ([]common.OrderedObj, []common.OrderedObj, []common.OrderedObj) {
	var infra []common.OrderedObj
	for i := 0; i < 4; i++ {
		extra := common.Obj(common.K("pool-hw", "tpu-v7x"))
		extra.Merge(common.TASTopologyLabels("st-block-00", "b00-c00", 0, 0, i/2, i))
		appendInfraAt(&infra, fullAnonBaseTime, makeAnonKWOKNode(i, 16, 64, common.IntPtr(4), extra, nil))
	}
	for i := 4; i < 8; i++ {
		appendInfraAt(&infra, fullAnonBaseTime, makeAnonKWOKNode(i, 32, 128, nil, common.Obj(common.K("pool-hw", "cpu-gen4")), nil))
	}

	appendInfraAt(&infra, fullAnonBaseTime,
		makeAnonNS("tenant-vision-tas", common.Obj(common.K("team", "vision-lab"))),
		makeAnonNS("tenant-cpu-batch", common.Obj(common.K("team", "data-platform"))),
		makeAnonNS("infra-pods", nil),
		common.MakeTopology("tas-7level-tree", "", nil),
		common.MakeResourceFlavor(common.ResourceFlavorOptions{
			Name:         "rf-tpu-tas",
			NodeLabels:   common.Obj(common.K("pool-hw", "tpu-v7x")),
			TopologyName: "tas-7level-tree",
		}),
		common.MakeResourceFlavor(common.ResourceFlavorOptions{
			Name:       "rf-cpu-gen4",
			NodeLabels: common.Obj(common.K("pool-hw", "cpu-gen4")),
		}),
		common.MakeWorkloadPriorityClass("prio-std", "", 500),
		common.MakeClusterQueue(common.ClusterQueueOptions{
			Name:                "cq-vision-tas",
			QueueingStrategy:    "StrictFIFO",
			ReclaimWithinCohort: "Never",
			ResourceGroups:      []common.OrderedObj{common.MakeStandardResourceGroup("rf-tpu-tas", 64, 256, common.IntPtr(16), nil, nil)},
		}),
		common.MakeClusterQueue(common.ClusterQueueOptions{
			Name:                "cq-cpu-etl",
			ReclaimWithinCohort: "Never",
			ResourceGroups:      []common.OrderedObj{common.MakeStandardResourceGroup("rf-cpu-gen4", 96, 384, nil, nil, nil)},
		}),
		common.MakeLocalQueue(common.LocalQueueOptions{Name: "lq-vision-jobs", Namespace: "tenant-vision-tas", ClusterQueue: "cq-vision-tas"}),
		common.MakeLocalQueue(common.LocalQueueOptions{Name: "lq-etl-jobs", Namespace: "tenant-cpu-batch", ClusterQueue: "cq-cpu-etl"}),
	)

	t0 := fullAnonFmtTS(0.0)
	t14 := fullAnonFmtTS(14.0)
	t20 := fullAnonFmtTS(20.0)
	tpuRes := common.MakeResourceMap(16, 64, 4)
	for i := 0; i < 2; i++ {
		infra = append(infra, common.MakeT0PodInfraEvents(common.T0PodInfraOptions{
			EventTS:         t0,
			Name:            fmt.Sprintf("pg-t0-vision-0-%d", i),
			Namespace:       "tenant-vision-tas",
			Placement:       fmt.Sprintf("kwok-node-%d", i),
			ResourceRequest: tpuRes,
			WorkloadName:    "pg-t0-vision-0",
			OwnerKind:       "PodGroup",
			OwnerName:       "pg-t0-vision-0",
			PodSetName:      "main",
			IsTAS:           true,
			DeleteTS:        t14,
		})...)
	}
	infra = append(infra, common.MakeT0PodInfraEvents(common.T0PodInfraOptions{
		EventTS:         t0,
		Name:            "bg-monitor-agent-0",
		Namespace:       "infra-pods",
		Placement:       "kwok-node-7",
		ResourceRequest: common.MakeResourceMap(32, 64, 0),
		DeleteTS:        t20,
	})...)

	var workflows, execs []common.OrderedObj
	visionLabels := common.Obj(common.K("owner", "maya-vision"), common.K("team", "vision-lab"), common.K("project", "foundation-vit-v3"))
	tasKey := "cloud.google.com/gke-tpu-partition-2x2x2-id"
	tpuSel := common.Obj(common.K("pool-hw", "tpu-v7x"))

	for i := 0; i < 2; i++ {
		podName := fmt.Sprintf("pg-t0-vision-0-%d", i)
		podLabels := common.Obj(common.K("kueue.x-k8s.io/queue-name", "lq-vision-jobs"), common.K("kueue.x-k8s.io/priority-class", "prio-std"))
		podLabels.Merge(visionLabels)
		podObj := common.Obj(
			common.K("apiVersion", "v1"),
			common.K("kind", "Pod"),
			common.K("metadata", common.Obj(
				common.K("name", podName),
				common.K("namespace", "tenant-vision-tas"),
				common.K("uid", common.DetUID(fmt.Sprintf("st97:pod:tenant-vision-tas/%s", podName))),
				common.K("creationTimestamp", t0),
				common.K("labels", podLabels),
				common.K("annotations", common.Obj(
					common.K("kueue.x-k8s.io/pod-group-name", "pg-t0-vision-0"),
					common.K("kueue.x-k8s.io/pod-group-total-count", "2"),
					common.K("kueue.x-k8s.io/podset-required-topology", tasKey),
				)),
			)),
			common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
				RestartPolicy:   "Never",
				NodeSelector:    tpuSel,
				NodeSelectorPos: common.NodeSelectorBeforeTolerations,
				ContainerName:   "trainer",
				Resources:       tpuRes,
			})),
		)
		workflows = append(workflows, common.MakeWorkflowEvent(t0, "New", "Admitted", podObj))
	}

	pgAssignments := []common.OrderedObj{
		common.Obj(
			common.K("name", "main"),
			common.K("count", 2),
			common.K("flavors", common.Obj(common.K("cpu", "rf-tpu-tas"), common.K("memory", "rf-tpu-tas"), common.K("google.com/tpu", "rf-tpu-tas"))),
			common.K("resourceUsage", common.MakeResourceMap(32, 128, 8)),
		),
	}
	execs = append(execs, common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
		WorkloadName:      "pg-t0-vision-0",
		Namespace:         "tenant-vision-tas",
		OwnerKind:         "PodGroup",
		OwnerName:         "pg-t0-vision-0",
		LocalQueueName:    "lq-vision-jobs",
		ClusterQueueName:  "cq-vision-tas",
		Priority:          common.IntPtr(500),
		PriorityClassName: "prio-std",
		PodSetAssignments: pgAssignments,
		CreationTime:      t0,
		AdmittedTime:      t0,
		EndTime:           t14,
		DurationSec:       14.0,
		DurationStr:       "14s",
	})...)

	for idx, pair := range [][2]float64{{1.0, 1.0}, {1.2, 14.0}} {
		name := fmt.Sprintf("vis-train-%d", idx)
		uid := common.DetUID(fmt.Sprintf("st97:jobset:tenant-vision-tas/%s", name))
		wlName := fmt.Sprintf("jobset-%s-%s", name, uid[:5])
		arrTS := fullAnonFmtTS(pair[0])
		admTS := fullAnonFmtTS(pair[1])
		endTS := fullAnonFmtTS(pair[1] + 12.0)
		metaLabels := common.Obj(common.K("kueue.x-k8s.io/queue-name", "lq-vision-jobs"), common.K("kueue.x-k8s.io/priority-class", "prio-std"))
		metaLabels.Merge(visionLabels)
		jsObj := common.Obj(
			common.K("apiVersion", "jobset.x-k8s.io/v1alpha2"),
			common.K("kind", "JobSet"),
			common.K("metadata", common.Obj(
				common.K("name", name),
				common.K("namespace", "tenant-vision-tas"),
				common.K("uid", uid),
				common.K("creationTimestamp", arrTS),
				common.K("labels", metaLabels),
				common.K("annotations", common.Obj(common.K("kueue.x-k8s.io/podset-required-topology", tasKey))),
			)),
			common.K("spec", common.Obj(
				common.K("suspend", true),
				common.K("replicatedJobs", []common.OrderedObj{
					common.Obj(
						common.K("name", "rj-vit-trainer"),
						common.K("replicas", 1),
						common.K("template", common.Obj(
							common.K("metadata", common.Obj(common.K("annotations", common.Obj(common.K("kueue.x-k8s.io/podset-required-topology", tasKey))))),
							common.K("spec", common.Obj(
								common.K("parallelism", 2),
								common.K("completions", 2),
								common.K("backoffLimit", 0),
								common.K("template", common.Obj(
									common.K("metadata", common.Obj(
										common.K("labels", visionLabels.Clone()),
										common.K("annotations", common.Obj(common.K("kueue.x-k8s.io/podset-required-topology", tasKey))),
									)),
									common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
										RestartPolicy:   "Never",
										NodeSelector:    tpuSel,
										NodeSelectorPos: common.NodeSelectorBeforeTolerations,
										ContainerName:   "trainer",
										Resources:       tpuRes,
									})),
								)),
							)),
						)),
					),
				}),
			)),
		)
		workflows = append(workflows, common.MakeWorkflowEvent(arrTS, "New", "NotAdmitted", jsObj))
		execs = append(execs, common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
			WorkloadName:      wlName,
			Namespace:         "tenant-vision-tas",
			OwnerKind:         "JobSet",
			OwnerName:         name,
			OwnerAPIVersion:   "jobset.x-k8s.io/v1alpha2",
			LocalQueueName:    "lq-vision-jobs",
			ClusterQueueName:  "cq-vision-tas",
			Priority:          common.IntPtr(500),
			PriorityClassName: "prio-std",
			CreationTime:      arrTS,
			AdmittedTime:      admTS,
			EndTime:           endTS,
			DurationSec:       12.0,
			DurationStr:       "12s",
		})...)
	}

	etlLabels := common.Obj(common.K("owner", "liam-data"), common.K("team", "data-platform"), common.K("project", "clickstream-etl"))
	cpuRes := common.MakeResourceMap(16, 64, 0)
	cpuSel := common.Obj(common.K("pool-hw", "cpu-gen4"))
	for idx, pair := range [][2]float64{{2.0, 2.0}, {2.2, 2.2}, {2.4, 2.4}, {4.0, 14.0}} {
		name := fmt.Sprintf("etl-batch-%d", idx)
		uid := common.DetUID(fmt.Sprintf("st97:job:tenant-cpu-batch/%s", name))
		wlName := fmt.Sprintf("job-%s-%s", name, uid[:5])
		arrTS := fullAnonFmtTS(pair[0])
		admTS := fullAnonFmtTS(pair[1])
		endTS := fullAnonFmtTS(pair[1] + 12.0)
		metaLabels := common.Obj(common.K("kueue.x-k8s.io/queue-name", "lq-etl-jobs"), common.K("kueue.x-k8s.io/priority-class", "prio-std"))
		metaLabels.Merge(etlLabels)
		tplLabels := common.Obj(common.K("app", name))
		tplLabels.Merge(etlLabels)
		jobObj := common.Obj(
			common.K("apiVersion", "batch/v1"),
			common.K("kind", "Job"),
			common.K("metadata", common.Obj(
				common.K("name", name),
				common.K("namespace", "tenant-cpu-batch"),
				common.K("uid", uid),
				common.K("creationTimestamp", arrTS),
				common.K("labels", metaLabels),
			)),
			common.K("spec", common.Obj(
				common.K("suspend", true),
				common.K("parallelism", 2),
				common.K("completions", 2),
				common.K("backoffLimit", 0),
				common.K("template", common.Obj(
					common.K("metadata", common.Obj(common.K("labels", tplLabels))),
					common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
						RestartPolicy:   "Never",
						NodeSelector:    cpuSel,
						NodeSelectorPos: common.NodeSelectorBeforeTolerations,
						ContainerName:   "etl-worker",
						Resources:       cpuRes,
					})),
				)),
			)),
		)
		workflows = append(workflows, common.MakeWorkflowEvent(arrTS, "New", "NotAdmitted", jobObj))
		execs = append(execs, common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
			WorkloadName:      wlName,
			Namespace:         "tenant-cpu-batch",
			OwnerKind:         "Job",
			OwnerName:         name,
			OwnerAPIVersion:   "batch/v1",
			LocalQueueName:    "lq-etl-jobs",
			ClusterQueueName:  "cq-cpu-etl",
			Priority:          common.IntPtr(500),
			PriorityClassName: "prio-std",
			CreationTime:      arrTS,
			AdmittedTime:      admTS,
			EndTime:           endTS,
			DurationSec:       12.0,
			DurationStr:       "12s",
		})...)
	}

	return infra, workflows, execs
}
