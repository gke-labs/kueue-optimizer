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

func fullAnonInfraNew(payload common.OrderedObj, offsetSec float64) common.OrderedObj {
	return common.Obj(
		common.K("timestamp", fullAnonFmtTS(offsetSec)),
		common.K("eventType", "New"),
		common.K("payload", payload),
	)
}

func buildST96CohortReclaim() ([]common.OrderedObj, []common.OrderedObj, []common.OrderedObj) {
	infra := []common.OrderedObj{
		fullAnonInfraNew(common.Obj(
			common.K("apiVersion", "config.kueue.x-k8s.io/v1beta2"),
			common.K("kind", "Configuration"),
		), 0.0),
	}
	for i := 0; i < 8; i++ {
		infra = append(infra, fullAnonInfraNew(makeAnonKWOKNode(i, 16, 64, common.IntPtr(4), common.Obj(common.K("pool", "pool-prod-tpu")), nil), 0.0))
	}

	infra = append(infra,
		fullAnonInfraNew(makeAnonNS("org-ml-research", common.Obj(common.K("team", "research"), common.K("department", "ai-research"))), 0.0),
		fullAnonInfraNew(makeAnonNS("org-ads-ranking", common.Obj(common.K("team", "ads-ranking"), common.K("department", "monetization"))), 0.0),
		fullAnonInfraNew(makeAnonRF("rf-v7x-shared", common.Obj(common.K("pool", "pool-prod-tpu"), common.K("type", "kwok")), ""), 0.0),
		fullAnonInfraNew(common.Obj(
			common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
			common.K("kind", "Cohort"),
			common.K("metadata", common.Obj(
				common.K("name", "cohort-enterprise-ai"),
				common.K("uid", common.DetUID("cohort:cohort-enterprise-ai")),
			)),
			common.K("spec", common.Obj(
				common.K("resourceGroups", []common.OrderedObj{
					common.Obj(
						common.K("coveredResources", []string{"cpu", "memory", "google.com/tpu"}),
						common.K("flavors", []common.OrderedObj{
							common.Obj(
								common.K("name", "rf-v7x-shared"),
								common.K("resources", []common.OrderedObj{
									common.Obj(common.K("name", "cpu"), common.K("nominalQuota", "0")),
									common.Obj(common.K("name", "memory"), common.K("nominalQuota", "0Gi")),
									common.Obj(common.K("name", "google.com/tpu"), common.K("nominalQuota", "0")),
								}),
							),
						}),
					),
				}),
			)),
		), 0.0),
		fullAnonInfraNew(makeAnonWPC("prio-batch-low", 100), 0.0),
		fullAnonInfraNew(makeAnonWPC("prio-train-high", 1000), 0.0),
	)

	for _, cqName := range []string{"cq-research-gpu", "cq-ads-serving"} {
		infra = append(infra, fullAnonInfraNew(common.Obj(
			common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
			common.K("kind", "ClusterQueue"),
			common.K("metadata", common.Obj(
				common.K("name", cqName),
				common.K("uid", common.DetUID("cq:"+cqName)),
			)),
			common.K("spec", common.Obj(
				common.K("namespaceSelector", common.Obj()),
				common.K("queueingStrategy", "BestEffortFIFO"),
				common.K("preemption", common.Obj(
					common.K("withinClusterQueue", "LowerPriority"),
					common.K("reclaimWithinCohort", "Any"),
				)),
				common.K("cohortName", "cohort-enterprise-ai"),
				common.K("resourceGroups", []common.OrderedObj{
					common.Obj(
						common.K("coveredResources", []string{"cpu", "memory", "google.com/tpu"}),
						common.K("flavors", []common.OrderedObj{
							common.Obj(
								common.K("name", "rf-v7x-shared"),
								common.K("resources", []common.OrderedObj{
									common.Obj(common.K("name", "cpu"), common.K("nominalQuota", "64")),
									common.Obj(common.K("name", "memory"), common.K("nominalQuota", "256Gi")),
									common.Obj(common.K("name", "google.com/tpu"), common.K("nominalQuota", "16")),
								}),
							),
						}),
					),
				}),
			)),
		), 0.0))
	}

	infra = append(infra,
		fullAnonInfraNew(makeAnonLQ("org-ml-research", "lq-research-main", "cq-research-gpu"), 0.0),
		fullAnonInfraNew(makeAnonLQ("org-ads-ranking", "lq-ads-prod", "cq-ads-serving"), 0.0),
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
		res := common.Obj(common.K("cpu", "16"), common.K("memory", "64Gi"), common.K("google.com/tpu", "4"))

		workflows = append(workflows, common.Obj(
			common.K("timestamp", ts),
			common.K("eventType", "New"),
			common.K("workloadState", "NotAdmitted"),
			common.K("payload", common.Obj(
				common.K("objectKind", "JobSet"),
				common.K("name", name),
				common.K("namespace", namespace),
				common.K("creationTime", ts),
				common.K("localQueueName", lq),
				common.K("object", common.Obj(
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
											common.K("spec", common.Obj(
												common.K("restartPolicy", "Never"),
												common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
												common.K("containers", []common.OrderedObj{
													common.Obj(
														common.K("name", "trainer"),
														common.K("image", "registry.k8s.io/pause:3.10"),
														common.K("resources", common.Obj(
															common.K("requests", res.Clone()),
															common.K("limits", res.Clone()),
														)),
													),
												}),
											)),
										)),
									)),
								)),
							),
						}),
					)),
				)),
			)),
		))

		baseExec := common.Obj(
			common.K("workloadName", wlName),
			common.K("namespace", namespace),
			common.K("ownerKind", "JobSet"),
			common.K("ownerName", name),
			common.K("ownerAPIVersion", "jobset.x-k8s.io/v1alpha2"),
			common.K("localQueueName", lq),
			common.K("clusterQueueName", cq),
			common.K("priority", prio),
			common.K("priorityClassName", prioClass),
			common.K("creationTime", ts),
			common.K("admittedTime", ts),
		)
		admPl := baseExec.Clone()
		admPl.Set("preempted", false)
		admPl.Set("reason", "Admitted")
		fullPl := common.Obj(common.K("executionType", "Full"))
		fullPl.Merge(baseExec)
		fullPl.Set("endTime", endTS)
		fullPl.Set("executionDurationSeconds", common.PyFloat(durSec))
		fullPl.Set("executionDuration", fmtDurG(durSec))
		fullPl.Set("preempted", false)
		fullPl.Set("reason", "Succeeded")

		execs = append(execs,
			common.Obj(common.K("timestamp", ts), common.K("eventType", "Admitted"), common.K("workloadState", "Admitted"), common.K("payload", admPl)),
			common.Obj(common.K("timestamp", endTS), common.K("eventType", "FullExecution"), common.K("workloadState", "Admitted"), common.K("payload", fullPl)),
		)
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
		addJS(fmt.Sprintf("ads-eval-%02d", i), "org-ads-ranking", "lq-ads-prod", "cq-ads-serving", "rj-ads-eval", "prio-train-high", 1000, adsLabels, 8.0+0.05*float64(i), 10.0)
	}

	return infra, workflows, execs
}

func buildST97DualFlavorTAST0() ([]common.OrderedObj, []common.OrderedObj, []common.OrderedObj) {
	var infra []common.OrderedObj
	for i := 0; i < 4; i++ {
		infra = append(infra, fullAnonInfraNew(makeAnonKWOKNode(i, 16, 64, common.IntPtr(4), common.Obj(
			common.K("pool-hw", "tpu-v7x"),
			common.K("cloud.google.com/gce-topology-block", "st-block-00"),
			common.K("cloud.google.com/gke-tpu-partition-4x4x4-id", "b00-c00"),
			common.K("cloud.google.com/gke-tpu-partition-2x4x4-id", "b00-c00-p244-0"),
			common.K("cloud.google.com/gke-tpu-partition-2x2x4-id", "b00-c00-p224-0"),
			common.K("cloud.google.com/gke-tpu-partition-2x2x2-id", fmt.Sprintf("b00-c00-p222-%d", i/2)),
			common.K("cloud.google.com/gke-tpu-partition-2x2x1-id", fmt.Sprintf("b00-c00-p221-%02d", i)),
		), nil), 0.0))
	}
	for i := 4; i < 8; i++ {
		infra = append(infra, fullAnonInfraNew(makeAnonKWOKNode(i, 32, 128, nil, common.Obj(common.K("pool-hw", "cpu-gen4")), nil), 0.0))
	}

	topoLevels := make([]common.OrderedObj, len(common.TopologyLevels))
	for i, lvl := range common.TopologyLevels {
		topoLevels[i] = common.Obj(common.K("nodeLabel", lvl))
	}

	infra = append(infra,
		fullAnonInfraNew(makeAnonNS("tenant-vision-tas", common.Obj(common.K("team", "vision-lab"))), 0.0),
		fullAnonInfraNew(makeAnonNS("tenant-cpu-batch", common.Obj(common.K("team", "data-platform"))), 0.0),
		fullAnonInfraNew(makeAnonNS("infra-pods", nil), 0.0),
		fullAnonInfraNew(common.Obj(
			common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
			common.K("kind", "Topology"),
			common.K("metadata", common.Obj(common.K("name", "tas-7level-tree"), common.K("uid", common.DetUID("topo:tas-7level-tree")))),
			common.K("spec", common.Obj(common.K("levels", topoLevels))),
		), 0.0),
		fullAnonInfraNew(makeAnonRF("rf-tpu-tas", common.Obj(common.K("pool-hw", "tpu-v7x")), "tas-7level-tree"), 0.0),
		fullAnonInfraNew(makeAnonRF("rf-cpu-gen4", common.Obj(common.K("pool-hw", "cpu-gen4")), ""), 0.0),
		fullAnonInfraNew(makeAnonWPC("prio-std", 500), 0.0),
		fullAnonInfraNew(common.Obj(
			common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
			common.K("kind", "ClusterQueue"),
			common.K("metadata", common.Obj(common.K("name", "cq-vision-tas"), common.K("uid", common.DetUID("cq:cq-vision-tas")))),
			common.K("spec", common.Obj(
				common.K("namespaceSelector", common.Obj()),
				common.K("queueingStrategy", "StrictFIFO"),
				common.K("preemption", common.Obj(common.K("withinClusterQueue", "Never"), common.K("reclaimWithinCohort", "Never"))),
				common.K("resourceGroups", []common.OrderedObj{
					common.Obj(
						common.K("coveredResources", []string{"cpu", "memory", "google.com/tpu"}),
						common.K("flavors", []common.OrderedObj{
							common.Obj(
								common.K("name", "rf-tpu-tas"),
								common.K("resources", []common.OrderedObj{
									common.Obj(common.K("name", "cpu"), common.K("nominalQuota", "64")),
									common.Obj(common.K("name", "memory"), common.K("nominalQuota", "256Gi")),
									common.Obj(common.K("name", "google.com/tpu"), common.K("nominalQuota", "16")),
								}),
							),
						}),
					),
				}),
			)),
		), 0.0),
		fullAnonInfraNew(common.Obj(
			common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
			common.K("kind", "ClusterQueue"),
			common.K("metadata", common.Obj(common.K("name", "cq-cpu-etl"), common.K("uid", common.DetUID("cq:cq-cpu-etl")))),
			common.K("spec", common.Obj(
				common.K("namespaceSelector", common.Obj()),
				common.K("queueingStrategy", "BestEffortFIFO"),
				common.K("preemption", common.Obj(common.K("withinClusterQueue", "Never"), common.K("reclaimWithinCohort", "Never"))),
				common.K("resourceGroups", []common.OrderedObj{
					common.Obj(
						common.K("coveredResources", []string{"cpu", "memory"}),
						common.K("flavors", []common.OrderedObj{
							common.Obj(
								common.K("name", "rf-cpu-gen4"),
								common.K("resources", []common.OrderedObj{
									common.Obj(common.K("name", "cpu"), common.K("nominalQuota", "96")),
									common.Obj(common.K("name", "memory"), common.K("nominalQuota", "384Gi")),
								}),
							),
						}),
					),
				}),
			)),
		), 0.0),
		fullAnonInfraNew(makeAnonLQ("tenant-vision-tas", "lq-vision-jobs", "cq-vision-tas"), 0.0),
		fullAnonInfraNew(makeAnonLQ("tenant-cpu-batch", "lq-etl-jobs", "cq-cpu-etl"), 0.0),
	)

	t0 := fullAnonFmtTS(0.0)
	t14 := fullAnonFmtTS(14.0)
	t20 := fullAnonFmtTS(20.0)
	for i := 0; i < 2; i++ {
		podName := fmt.Sprintf("pg-t0-vision-0-%d", i)
		infra = append(infra,
			fullAnonInfraNew(common.Obj(
				common.K("apiVersion", "v1"),
				common.K("kind", "Pod"),
				common.K("name", podName),
				common.K("namespace", "tenant-vision-tas"),
				common.K("placement", fmt.Sprintf("kwok-node-%d", i)),
				common.K("schedulingTime", t0),
				common.K("firstNoticeTime", t0),
				common.K("resourceRequest", common.Obj(common.K("cpu", "16"), common.K("memory", "64Gi"), common.K("google.com/tpu", "4"))),
				common.K("workloadName", "pg-t0-vision-0"),
				common.K("ownerKind", "PodGroup"),
				common.K("ownerName", "pg-t0-vision-0"),
				common.K("podSetName", "main"),
				common.K("isTAS", true),
			), 0.0),
			common.Obj(
				common.K("timestamp", t14),
				common.K("eventType", "Deleted"),
				common.K("payload", common.Obj(
					common.K("apiVersion", "v1"),
					common.K("kind", "Pod"),
					common.K("name", podName),
					common.K("namespace", "tenant-vision-tas"),
					common.K("deletionTime", t14),
				)),
			),
		)
	}

	infra = append(infra,
		fullAnonInfraNew(common.Obj(
			common.K("apiVersion", "v1"),
			common.K("kind", "Pod"),
			common.K("name", "bg-monitor-agent-0"),
			common.K("namespace", "infra-pods"),
			common.K("placement", "kwok-node-7"),
			common.K("schedulingTime", t0),
			common.K("firstNoticeTime", t0),
			common.K("resourceRequest", common.Obj(common.K("cpu", "32"), common.K("memory", "64Gi"))),
		), 0.0),
		common.Obj(
			common.K("timestamp", t20),
			common.K("eventType", "Deleted"),
			common.K("payload", common.Obj(
				common.K("apiVersion", "v1"),
				common.K("kind", "Pod"),
				common.K("name", "bg-monitor-agent-0"),
				common.K("namespace", "infra-pods"),
				common.K("deletionTime", t20),
			)),
		),
	)

	var workflows, execs []common.OrderedObj
	visionLabels := common.Obj(common.K("owner", "maya-vision"), common.K("team", "vision-lab"), common.K("project", "foundation-vit-v3"))
	tpuRes := common.Obj(common.K("cpu", "16"), common.K("memory", "64Gi"), common.K("google.com/tpu", "4"))
	tasKey := "cloud.google.com/gke-tpu-partition-2x2x2-id"

	for i := 0; i < 2; i++ {
		podName := fmt.Sprintf("pg-t0-vision-0-%d", i)
		podLabels := common.Obj(common.K("kueue.x-k8s.io/queue-name", "lq-vision-jobs"), common.K("kueue.x-k8s.io/priority-class", "prio-std"))
		podLabels.Merge(visionLabels)
		workflows = append(workflows, common.Obj(
			common.K("timestamp", t0),
			common.K("eventType", "New"),
			common.K("workloadState", "Admitted"),
			common.K("payload", common.Obj(
				common.K("objectKind", "Pod"),
				common.K("name", podName),
				common.K("namespace", "tenant-vision-tas"),
				common.K("creationTime", t0),
				common.K("localQueueName", "lq-vision-jobs"),
				common.K("object", common.Obj(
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
					common.K("spec", common.Obj(
						common.K("restartPolicy", "Never"),
						common.K("nodeSelector", common.Obj(common.K("pool-hw", "tpu-v7x"))),
						common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
						common.K("containers", []common.OrderedObj{
							common.Obj(
								common.K("name", "trainer"),
								common.K("image", "registry.k8s.io/pause:3.10"),
								common.K("resources", common.Obj(common.K("requests", tpuRes.Clone()), common.K("limits", tpuRes.Clone()))),
							),
						}),
					)),
				)),
			)),
		))
	}

	pgAssignments := []common.OrderedObj{
		common.Obj(
			common.K("name", "main"),
			common.K("count", 2),
			common.K("flavors", common.Obj(common.K("cpu", "rf-tpu-tas"), common.K("memory", "rf-tpu-tas"), common.K("google.com/tpu", "rf-tpu-tas"))),
			common.K("resourceUsage", common.Obj(common.K("cpu", "32"), common.K("memory", "128Gi"), common.K("google.com/tpu", "8"))),
		),
	}
	pgBaseExec := common.Obj(
		common.K("workloadName", "pg-t0-vision-0"),
		common.K("namespace", "tenant-vision-tas"),
		common.K("ownerKind", "PodGroup"),
		common.K("ownerName", "pg-t0-vision-0"),
		common.K("localQueueName", "lq-vision-jobs"),
		common.K("clusterQueueName", "cq-vision-tas"),
		common.K("priority", 500),
		common.K("priorityClassName", "prio-std"),
		common.K("podSetAssignments", pgAssignments),
		common.K("creationTime", t0),
		common.K("admittedTime", t0),
	)
	pgFull := common.Obj(common.K("executionType", "Full"))
	pgFull.Merge(pgBaseExec)
	pgFull.Set("endTime", t14)
	pgFull.Set("executionDurationSeconds", common.PyFloat(14.0))
	pgFull.Set("executionDuration", "14s")
	execs = append(execs,
		common.Obj(common.K("timestamp", t0), common.K("eventType", "Admitted"), common.K("workloadState", "Admitted"), common.K("payload", pgBaseExec.Clone())),
		common.Obj(common.K("timestamp", t14), common.K("eventType", "FullExecution"), common.K("workloadState", "Admitted"), common.K("payload", pgFull)),
	)

	for idx, pair := range [][2]float64{{1.0, 1.0}, {1.2, 14.0}} {
		name := fmt.Sprintf("vis-train-%d", idx)
		uid := common.DetUID(fmt.Sprintf("st97:jobset:tenant-vision-tas/%s", name))
		wlName := fmt.Sprintf("jobset-%s-%s", name, uid[:5])
		arrTS := fullAnonFmtTS(pair[0])
		admTS := fullAnonFmtTS(pair[1])
		endTS := fullAnonFmtTS(pair[1] + 12.0)
		metaLabels := common.Obj(common.K("kueue.x-k8s.io/queue-name", "lq-vision-jobs"), common.K("kueue.x-k8s.io/priority-class", "prio-std"))
		metaLabels.Merge(visionLabels)
		workflows = append(workflows, common.Obj(
			common.K("timestamp", arrTS),
			common.K("eventType", "New"),
			common.K("workloadState", "NotAdmitted"),
			common.K("payload", common.Obj(
				common.K("objectKind", "JobSet"),
				common.K("name", name),
				common.K("namespace", "tenant-vision-tas"),
				common.K("creationTime", arrTS),
				common.K("localQueueName", "lq-vision-jobs"),
				common.K("object", common.Obj(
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
											common.K("spec", common.Obj(
												common.K("restartPolicy", "Never"),
												common.K("nodeSelector", common.Obj(common.K("pool-hw", "tpu-v7x"))),
												common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
												common.K("containers", []common.OrderedObj{
													common.Obj(
														common.K("name", "trainer"),
														common.K("image", "registry.k8s.io/pause:3.10"),
														common.K("resources", common.Obj(common.K("requests", tpuRes.Clone()), common.K("limits", tpuRes.Clone()))),
													),
												}),
											)),
										)),
									)),
								)),
							),
						}),
					)),
				)),
			)),
		))
		baseExec := common.Obj(
			common.K("workloadName", wlName),
			common.K("namespace", "tenant-vision-tas"),
			common.K("ownerKind", "JobSet"),
			common.K("ownerName", name),
			common.K("ownerAPIVersion", "jobset.x-k8s.io/v1alpha2"),
			common.K("localQueueName", "lq-vision-jobs"),
			common.K("clusterQueueName", "cq-vision-tas"),
			common.K("priority", 500),
			common.K("priorityClassName", "prio-std"),
			common.K("creationTime", arrTS),
			common.K("admittedTime", admTS),
		)
		fullPl := common.Obj(common.K("executionType", "Full"))
		fullPl.Merge(baseExec)
		fullPl.Set("endTime", endTS)
		fullPl.Set("executionDurationSeconds", common.PyFloat(12.0))
		fullPl.Set("executionDuration", "12s")
		execs = append(execs,
			common.Obj(common.K("timestamp", admTS), common.K("eventType", "Admitted"), common.K("workloadState", "Admitted"), common.K("payload", baseExec.Clone())),
			common.Obj(common.K("timestamp", endTS), common.K("eventType", "FullExecution"), common.K("workloadState", "Admitted"), common.K("payload", fullPl)),
		)
	}

	etlLabels := common.Obj(common.K("owner", "liam-data"), common.K("team", "data-platform"), common.K("project", "clickstream-etl"))
	cpuRes := common.Obj(common.K("cpu", "16"), common.K("memory", "64Gi"))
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
		workflows = append(workflows, common.Obj(
			common.K("timestamp", arrTS),
			common.K("eventType", "New"),
			common.K("workloadState", "NotAdmitted"),
			common.K("payload", common.Obj(
				common.K("objectKind", "Job"),
				common.K("name", name),
				common.K("namespace", "tenant-cpu-batch"),
				common.K("creationTime", arrTS),
				common.K("localQueueName", "lq-etl-jobs"),
				common.K("object", common.Obj(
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
							common.K("spec", common.Obj(
								common.K("restartPolicy", "Never"),
								common.K("nodeSelector", common.Obj(common.K("pool-hw", "cpu-gen4"))),
								common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
								common.K("containers", []common.OrderedObj{
									common.Obj(
										common.K("name", "etl-worker"),
										common.K("image", "registry.k8s.io/pause:3.10"),
										common.K("resources", common.Obj(common.K("requests", cpuRes.Clone()), common.K("limits", cpuRes.Clone()))),
									),
								}),
							)),
						)),
					)),
				)),
			)),
		))
		baseExec := common.Obj(
			common.K("workloadName", wlName),
			common.K("namespace", "tenant-cpu-batch"),
			common.K("ownerKind", "Job"),
			common.K("ownerName", name),
			common.K("ownerAPIVersion", "batch/v1"),
			common.K("localQueueName", "lq-etl-jobs"),
			common.K("clusterQueueName", "cq-cpu-etl"),
			common.K("priority", 500),
			common.K("priorityClassName", "prio-std"),
			common.K("creationTime", arrTS),
			common.K("admittedTime", admTS),
		)
		fullPl := common.Obj(common.K("executionType", "Full"))
		fullPl.Merge(baseExec)
		fullPl.Set("endTime", endTS)
		fullPl.Set("executionDurationSeconds", common.PyFloat(12.0))
		fullPl.Set("executionDuration", "12s")
		execs = append(execs,
			common.Obj(common.K("timestamp", admTS), common.K("eventType", "Admitted"), common.K("workloadState", "Admitted"), common.K("payload", baseExec.Clone())),
			common.Obj(common.K("timestamp", endTS), common.K("eventType", "FullExecution"), common.K("workloadState", "Admitted"), common.K("payload", fullPl)),
		)
	}

	return infra, workflows, execs
}
