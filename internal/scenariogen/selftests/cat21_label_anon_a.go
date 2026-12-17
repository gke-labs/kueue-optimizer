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

var labelAnonBaseTime = time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)

func labelAnonFmtTS(offsetSec float64) string {
	return common.FmtTS(labelAnonBaseTime, offsetSec)
}

func labelAnonInfraNew(payload common.OrderedObj, offsetSec float64) common.OrderedObj {
	return common.Obj(
		common.K("timestamp", labelAnonFmtTS(offsetSec)),
		common.K("eventType", "New"),
		common.K("payload", payload),
	)
}

func buildST99HNCAndSelectorKeyHashing() ([]common.OrderedObj, []common.OrderedObj, []common.OrderedObj) {
	infra := []common.OrderedObj{
		labelAnonInfraNew(common.Obj(
			common.K("apiVersion", "config.kueue.x-k8s.io/v1beta2"),
			common.K("kind", "Configuration"),
		), 0.0),
	}
	nodeTaints := []common.OrderedObj{
		common.Obj(common.K("key", "corp.internal/dedicated-pool"), common.K("value", "alpha-reserved"), common.K("effect", "NoSchedule")),
		common.Obj(common.K("key", "corp.internal/rf-injected-taint"), common.K("value", "injected-val"), common.K("effect", "NoSchedule")),
	}
	for i := 0; i < 8; i++ {
		infra = append(infra, labelAnonInfraNew(makeAnonKWOKNode(i, 16, 64, common.IntPtr(4), common.Obj(
			common.K("topology.kubernetes.io/zone", "secret-zone-west"),
			common.K("custom.k8s.io/cluster-tier", "tier-gold"),
			common.K("corp.internal/pool-class", "tpu-alpha"),
			common.K("corp.internal/spread-ring", fmt.Sprintf("ring-%d", i/4)),
		), nodeTaints), 0.0))
	}

	infra = append(infra,
		labelAnonInfraNew(makeAnonNS("org-alpha-hnc", common.Obj(
			common.K("hnc.x-k8s.io/included-namespace", "true"),
			common.K("org-alpha.tree.hnc.x-k8s.io/depth", "1"),
		)), 0.0),
		labelAnonInfraNew(makeAnonNS("org-beta-hnc", common.Obj(
			common.K("hnc.x-k8s.io/included-namespace", "true"),
			common.K("org-beta.tree.hnc.x-k8s.io/depth", "1"),
		)), 0.0),
		labelAnonInfraNew(common.Obj(
			common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
			common.K("kind", "ResourceFlavor"),
			common.K("metadata", common.Obj(common.K("name", "rf-hnc-tpu"), common.K("uid", common.DetUID("rf:rf-hnc-tpu")))),
			common.K("spec", common.Obj(
				common.K("nodeLabels", common.Obj(
					common.K("corp.internal/pool-class", "tpu-alpha"),
					common.K("topology.kubernetes.io/zone", "secret-zone-west"),
					common.K("custom.k8s.io/cluster-tier", "tier-gold"),
				)),
				common.K("nodeTaints", []common.OrderedObj{
					common.Obj(common.K("key", "corp.internal/dedicated-pool"), common.K("value", "alpha-reserved"), common.K("effect", "NoSchedule")),
				}),
				common.K("tolerations", []common.OrderedObj{
					common.Obj(
						common.K("key", "corp.internal/rf-injected-taint"),
						common.K("operator", "Equal"),
						common.K("value", "injected-val"),
						common.K("effect", "NoSchedule"),
					),
				}),
			)),
		), 0.0),
		labelAnonInfraNew(makeAnonWPC("prio-hnc-std", 500), 0.0),
	)

	for _, pair := range [][2]string{
		{"cq-hnc-alpha", "org-alpha.tree.hnc.x-k8s.io/depth"},
		{"cq-hnc-beta", "org-beta.tree.hnc.x-k8s.io/depth"},
	} {
		cqName, subKey := pair[0], pair[1]
		infra = append(infra, labelAnonInfraNew(common.Obj(
			common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
			common.K("kind", "ClusterQueue"),
			common.K("metadata", common.Obj(common.K("name", cqName), common.K("uid", common.DetUID("cq:"+cqName)))),
			common.K("spec", common.Obj(
				common.K("namespaceSelector", common.Obj(
					common.K("matchLabels", common.Obj(
						common.K("hnc.x-k8s.io/included-namespace", "true"),
						common.K(subKey, "1"),
					)),
					common.K("matchExpressions", []common.OrderedObj{
						common.Obj(common.K("key", subKey), common.K("operator", "Exists")),
					}),
				)),
				common.K("queueingStrategy", "StrictFIFO"),
				common.K("preemption", common.Obj(common.K("withinClusterQueue", "Never"))),
				common.K("resourceGroups", []common.OrderedObj{
					common.Obj(
						common.K("coveredResources", []string{"cpu", "memory", "google.com/tpu"}),
						common.K("flavors", []common.OrderedObj{
							common.Obj(
								common.K("name", "rf-hnc-tpu"),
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
		labelAnonInfraNew(makeAnonLQ("org-alpha-hnc", "lq-hnc-alpha", "cq-hnc-alpha"), 0.0),
		labelAnonInfraNew(makeAnonLQ("org-beta-hnc", "lq-hnc-beta", "cq-hnc-beta"), 0.0),
	)

	var workflows, execs []common.OrderedObj
	addHNCJob := func(name, namespace, lq, cq, cohortTag string, arrSec, durSec float64) {
		uid := common.DetUID(fmt.Sprintf("st99:job:%s/%s", namespace, name))
		wlName := fmt.Sprintf("job-%s-%s", name, uid[:5])
		ts := labelAnonFmtTS(arrSec)
		endTS := labelAnonFmtTS(arrSec + durSec)
		res := common.Obj(common.K("cpu", "16"), common.K("memory", "64Gi"), common.K("google.com/tpu", "4"))
		podLabels := common.Obj(
			common.K("corp.internal/workload-group", "hnc-batch"),
			common.K("corp.internal/spread-rev", "rev-1"),
			common.K("corp.internal/cohort-tag", cohortTag),
		)
		metaLabels := common.Obj(
			common.K("kueue.x-k8s.io/queue-name", lq),
			common.K("kueue.x-k8s.io/priority-class", "prio-hnc-std"),
		)
		metaLabels.Merge(podLabels)

		workflows = append(workflows, common.Obj(
			common.K("timestamp", ts),
			common.K("eventType", "New"),
			common.K("workloadState", "NotAdmitted"),
			common.K("payload", common.Obj(
				common.K("objectKind", "Job"),
				common.K("name", name),
				common.K("namespace", namespace),
				common.K("creationTime", ts),
				common.K("localQueueName", lq),
				common.K("object", common.Obj(
					common.K("apiVersion", "batch/v1"),
					common.K("kind", "Job"),
					common.K("metadata", common.Obj(
						common.K("name", name),
						common.K("namespace", namespace),
						common.K("uid", uid),
						common.K("creationTimestamp", ts),
						common.K("labels", metaLabels),
					)),
					common.K("spec", common.Obj(
						common.K("suspend", true),
						common.K("parallelism", 2),
						common.K("completions", 2),
						common.K("backoffLimit", 0),
						common.K("template", common.Obj(
							common.K("metadata", common.Obj(common.K("labels", podLabels.Clone()))),
							common.K("spec", common.Obj(
								common.K("restartPolicy", "Never"),
								common.K("nodeSelector", common.Obj(common.K("custom.k8s.io/cluster-tier", "tier-gold"))),
								common.K("tolerations", []common.OrderedObj{
									common.KWOKFakeToleration(),
									common.Obj(
										common.K("key", "corp.internal/dedicated-pool"),
										common.K("operator", "Equal"),
										common.K("value", "alpha-reserved"),
										common.K("effect", "NoSchedule"),
									),
								}),
								common.K("affinity", common.Obj(
									common.K("podAntiAffinity", common.Obj(
										common.K("preferredDuringSchedulingIgnoredDuringExecution", []common.OrderedObj{
											common.Obj(
												common.K("weight", 50),
												common.K("podAffinityTerm", common.Obj(
													common.K("labelSelector", common.Obj(
														common.K("matchLabels", common.Obj(common.K("corp.internal/workload-group", "hnc-batch"))),
													)),
													common.K("topologyKey", "corp.internal/spread-ring"),
													common.K("matchLabelKeys", []string{"corp.internal/spread-rev"}),
													common.K("mismatchLabelKeys", []string{"corp.internal/cohort-tag"}),
												)),
											),
										}),
									)),
								)),
								common.K("topologySpreadConstraints", []common.OrderedObj{
									common.Obj(
										common.K("maxSkew", 1),
										common.K("topologyKey", "corp.internal/spread-ring"),
										common.K("whenUnsatisfiable", "ScheduleAnyway"),
										common.K("labelSelector", common.Obj(
											common.K("matchLabels", common.Obj(common.K("corp.internal/workload-group", "hnc-batch"))),
										)),
										common.K("matchLabelKeys", []string{"corp.internal/spread-rev"}),
									),
								}),
								common.K("containers", []common.OrderedObj{
									common.Obj(
										common.K("name", "worker"),
										common.K("image", "registry.k8s.io/pause:3.10"),
										common.K("resources", common.Obj(common.K("requests", res.Clone()), common.K("limits", res.Clone()))),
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
			common.K("namespace", namespace),
			common.K("ownerKind", "Job"),
			common.K("ownerName", name),
			common.K("ownerAPIVersion", "batch/v1"),
			common.K("localQueueName", lq),
			common.K("clusterQueueName", cq),
			common.K("priority", 500),
			common.K("priorityClassName", "prio-hnc-std"),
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

	for i := 0; i < 4; i++ {
		arr, dur := 1.0+0.1*float64(i-2), 12.0
		if i < 2 {
			arr, dur = 0.0, 14.0
		}
		addHNCJob(fmt.Sprintf("alpha-job-%02d", i), "org-alpha-hnc", "lq-hnc-alpha", "cq-hnc-alpha", "alpha-tag", arr, dur)
	}
	for i := 0; i < 2; i++ {
		addHNCJob(fmt.Sprintf("beta-job-%02d", i), "org-beta-hnc", "lq-hnc-beta", "cq-hnc-beta", "beta-tag", 0.5+0.1*float64(i), 14.0)
	}

	return infra, workflows, execs
}

func buildST100TASTopologyAndSubdomainAllowlist() ([]common.OrderedObj, []common.OrderedObj, []common.OrderedObj) {
	infra := []common.OrderedObj{
		labelAnonInfraNew(common.Obj(
			common.K("apiVersion", "config.kueue.x-k8s.io/v1beta2"),
			common.K("kind", "Configuration"),
		), 0.0),
	}
	for i := 0; i < 8; i++ {
		infra = append(infra, labelAnonInfraNew(makeAnonKWOKNode(i, 16, 64, common.IntPtr(4), common.Obj(
			common.K("corp.internal/fabric-block", fmt.Sprintf("blk-%d", i/4)),
			common.K("corp.internal/rack-slice", fmt.Sprintf("rack-%d", i/2)),
			common.K("tier1.public.example.com/hw-class", "tpu-v7x"),
			common.K("public.example.com/internal-fleet", "secret-fleet-9"),
		), nil), 0.0))
	}

	infra = append(infra,
		labelAnonInfraNew(makeAnonNS("ns-corp-tas", common.Obj(common.K("corp.internal/tenant", "vision-fabric"))), 0.0),
		labelAnonInfraNew(common.Obj(
			common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
			common.K("kind", "Topology"),
			common.K("metadata", common.Obj(common.K("name", "topo-corp-fabric"), common.K("uid", common.DetUID("topo:topo-corp-fabric")))),
			common.K("spec", common.Obj(
				common.K("levels", []common.OrderedObj{
					common.Obj(common.K("nodeLabel", "corp.internal/fabric-block")),
					common.Obj(common.K("nodeLabel", "corp.internal/rack-slice")),
					common.Obj(common.K("nodeLabel", "kubernetes.io/hostname")),
				}),
			)),
		), 0.0),
		labelAnonInfraNew(common.Obj(
			common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
			common.K("kind", "ResourceFlavor"),
			common.K("metadata", common.Obj(common.K("name", "rf-corp-tas"), common.K("uid", common.DetUID("rf:rf-corp-tas")))),
			common.K("spec", common.Obj(
				common.K("topologyName", "topo-corp-fabric"),
				common.K("nodeLabels", common.Obj(
					common.K("tier1.public.example.com/hw-class", "tpu-v7x"),
					common.K("public.example.com/internal-fleet", "secret-fleet-9"),
				)),
			)),
		), 0.0),
		labelAnonInfraNew(makeAnonWPC("prio-tas-std", 500), 0.0),
		labelAnonInfraNew(common.Obj(
			common.K("apiVersion", "kueue.x-k8s.io/v1beta2"),
			common.K("kind", "ClusterQueue"),
			common.K("metadata", common.Obj(common.K("name", "cq-corp-tas"), common.K("uid", common.DetUID("cq:cq-corp-tas")))),
			common.K("spec", common.Obj(
				common.K("namespaceSelector", common.Obj()),
				common.K("queueingStrategy", "StrictFIFO"),
				common.K("preemption", common.Obj(common.K("withinClusterQueue", "Never"))),
				common.K("resourceGroups", []common.OrderedObj{
					common.Obj(
						common.K("coveredResources", []string{"cpu", "memory", "google.com/tpu"}),
						common.K("flavors", []common.OrderedObj{
							common.Obj(
								common.K("name", "rf-corp-tas"),
								common.K("resources", []common.OrderedObj{
									common.Obj(common.K("name", "cpu"), common.K("nominalQuota", "128")),
									common.Obj(common.K("name", "memory"), common.K("nominalQuota", "512Gi")),
									common.Obj(common.K("name", "google.com/tpu"), common.K("nominalQuota", "32")),
								}),
							),
						}),
					),
				}),
			)),
		), 0.0),
		labelAnonInfraNew(makeAnonLQ("ns-corp-tas", "lq-corp-tas", "cq-corp-tas"), 0.0),
	)

	t0PGName := "pg-t0-fabric-0"
	t0WLName := fmt.Sprintf("pod-%s-t0wl", t0PGName)
	t0AdmitTS := labelAnonFmtTS(-4.0)
	t0EndTS := labelAnonFmtTS(14.0)
	t0Res := common.Obj(common.K("cpu", "16"), common.K("memory", "64Gi"), common.K("google.com/tpu", "4"))
	for pIdx := 0; pIdx < 2; pIdx++ {
		infra = append(infra, labelAnonInfraNew(common.Obj(
			common.K("apiVersion", "v1"),
			common.K("kind", "Pod"),
			common.K("name", fmt.Sprintf("%s-%d", t0PGName, pIdx)),
			common.K("namespace", "ns-corp-tas"),
			common.K("placement", fmt.Sprintf("kwok-node-%d", pIdx)),
			common.K("schedulingTime", t0AdmitTS),
			common.K("firstNoticeTime", labelAnonFmtTS(0.0)),
			common.K("resourceRequest", t0Res.Clone()),
			common.K("workloadName", t0WLName),
			common.K("ownerKind", "PodGroup"),
			common.K("ownerName", t0PGName),
			common.K("podSetName", "main"),
			common.K("isTAS", true),
		), 0.0))
	}

	var workflows []common.OrderedObj
	execs := []common.OrderedObj{
		common.Obj(
			common.K("timestamp", labelAnonFmtTS(0.0)),
			common.K("eventType", "Admitted"),
			common.K("workloadState", "Admitted"),
			common.K("payload", common.Obj(
				common.K("workloadName", t0WLName),
				common.K("namespace", "ns-corp-tas"),
				common.K("ownerKind", "PodGroup"),
				common.K("ownerName", t0PGName),
				common.K("ownerAPIVersion", "v1"),
				common.K("localQueueName", "lq-corp-tas"),
				common.K("clusterQueueName", "cq-corp-tas"),
				common.K("priority", 500),
				common.K("priorityClassName", "prio-tas-std"),
				common.K("creationTime", t0AdmitTS),
				common.K("admittedTime", t0AdmitTS),
				common.K("preempted", false),
				common.K("reason", "Admitted"),
				common.K("podSetAssignments", []common.OrderedObj{
					common.Obj(
						common.K("name", "main"),
						common.K("flavors", common.Obj(
							common.K("cpu", "rf-corp-tas"),
							common.K("memory", "rf-corp-tas"),
							common.K("google.com/tpu", "rf-corp-tas"),
						)),
						common.K("count", 2),
						common.K("topologyAssignment", common.Obj(
							common.K("levels", []string{"kubernetes.io/hostname"}),
							common.K("slices", []common.OrderedObj{
								common.Obj(
									common.K("domainCount", 2),
									common.K("valuesPerLevel", []common.OrderedObj{
										common.Obj(common.K("individual", common.Obj(common.K("roots", []string{"kwok-node-0", "kwok-node-1"})))),
									}),
									common.K("podCounts", common.Obj(common.K("universal", 1))),
								),
							}),
						)),
					),
				}),
			)),
		),
		common.Obj(
			common.K("timestamp", t0EndTS),
			common.K("eventType", "FullExecution"),
			common.K("workloadState", "Admitted"),
			common.K("payload", common.Obj(
				common.K("executionType", "Full"),
				common.K("workloadName", t0WLName),
				common.K("namespace", "ns-corp-tas"),
				common.K("ownerKind", "PodGroup"),
				common.K("ownerName", t0PGName),
				common.K("ownerAPIVersion", "v1"),
				common.K("localQueueName", "lq-corp-tas"),
				common.K("clusterQueueName", "cq-corp-tas"),
				common.K("priority", 500),
				common.K("priorityClassName", "prio-tas-std"),
				common.K("creationTime", t0AdmitTS),
				common.K("admittedTime", t0AdmitTS),
				common.K("endTime", t0EndTS),
				common.K("executionDurationSeconds", common.PyFloat(18.0)),
				common.K("executionDuration", "18s"),
				common.K("preempted", false),
				common.K("reason", "Succeeded"),
			)),
		),
	}

	addTASJS := func(name, rjName, topoAnnotKey, topoLevelKey string, arrSec, durSec float64) {
		uid := common.DetUID(fmt.Sprintf("st100:jobset:ns-corp-tas/%s", name))
		wlName := fmt.Sprintf("jobset-%s-%s", name, uid[:5])
		ts := labelAnonFmtTS(arrSec)
		endTS := labelAnonFmtTS(arrSec + durSec)
		res := common.Obj(common.K("cpu", "16"), common.K("memory", "64Gi"), common.K("google.com/tpu", "4"))

		workflows = append(workflows, common.Obj(
			common.K("timestamp", ts),
			common.K("eventType", "New"),
			common.K("workloadState", "NotAdmitted"),
			common.K("payload", common.Obj(
				common.K("objectKind", "JobSet"),
				common.K("name", name),
				common.K("namespace", "ns-corp-tas"),
				common.K("creationTime", ts),
				common.K("localQueueName", "lq-corp-tas"),
				common.K("object", common.Obj(
					common.K("apiVersion", "jobset.x-k8s.io/v1alpha2"),
					common.K("kind", "JobSet"),
					common.K("metadata", common.Obj(
						common.K("name", name),
						common.K("namespace", "ns-corp-tas"),
						common.K("uid", uid),
						common.K("creationTimestamp", ts),
						common.K("labels", common.Obj(
							common.K("kueue.x-k8s.io/queue-name", "lq-corp-tas"),
							common.K("kueue.x-k8s.io/priority-class", "prio-tas-std"),
							common.K("corp.internal/workload-family", "fabric-train"),
						)),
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
										common.K("parallelism", 2),
										common.K("completions", 2),
										common.K("backoffLimit", 0),
										common.K("template", common.Obj(
											common.K("metadata", common.Obj(
												common.K("annotations", common.Obj(common.K(topoAnnotKey, topoLevelKey))),
												common.K("labels", common.Obj(common.K("corp.internal/workload-family", "fabric-train"))),
											)),
											common.K("spec", common.Obj(
												common.K("restartPolicy", "Never"),
												common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
												common.K("containers", []common.OrderedObj{
													common.Obj(
														common.K("name", "trainer"),
														common.K("image", "registry.k8s.io/pause:3.10"),
														common.K("resources", common.Obj(common.K("requests", res.Clone()), common.K("limits", res.Clone()))),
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
			common.K("namespace", "ns-corp-tas"),
			common.K("ownerKind", "JobSet"),
			common.K("ownerName", name),
			common.K("ownerAPIVersion", "jobset.x-k8s.io/v1alpha2"),
			common.K("localQueueName", "lq-corp-tas"),
			common.K("clusterQueueName", "cq-corp-tas"),
			common.K("priority", 500),
			common.K("priorityClassName", "prio-tas-std"),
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

	for i := 0; i < 3; i++ {
		addTASJS(fmt.Sprintf("js-rack-%02d", i), "rj-rack-worker", "kueue.x-k8s.io/podset-required-topology", "corp.internal/rack-slice", 1.0+0.2*float64(i), 12.0)
	}
	addTASJS("js-rack-03", "rj-rack-worker", "kueue.x-k8s.io/podset-required-topology", "corp.internal/rack-slice", 2.0, 12.0)
	addTASJS("js-block-pref", "rj-block-worker", "kueue.x-k8s.io/podset-preferred-topology", "corp.internal/fabric-block", 15.0, 10.0)

	return infra, workflows, execs
}
