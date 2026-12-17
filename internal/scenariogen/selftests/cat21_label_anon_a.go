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

func buildST99HNCAndSelectorKeyHashing() ([]common.OrderedObj, []common.OrderedObj, []common.OrderedObj) {
	var infra []common.OrderedObj
	appendInfraAt(&infra, labelAnonBaseTime, common.MakeKueueConfiguration(common.KueueConfigOptions{}))
	nodeTaints := []common.OrderedObj{
		common.Obj(common.K("key", "corp.internal/dedicated-pool"), common.K("value", "alpha-reserved"), common.K("effect", "NoSchedule")),
		common.Obj(common.K("key", "corp.internal/rf-injected-taint"), common.K("value", "injected-val"), common.K("effect", "NoSchedule")),
	}
	for i := 0; i < 8; i++ {
		appendInfraAt(&infra, labelAnonBaseTime, makeAnonKWOKNode(i, 16, 64, common.IntPtr(4), common.Obj(
			common.K("topology.kubernetes.io/zone", "secret-zone-west"),
			common.K("custom.k8s.io/cluster-tier", "tier-gold"),
			common.K("corp.internal/pool-class", "tpu-alpha"),
			common.K("corp.internal/spread-ring", fmt.Sprintf("ring-%d", i/4)),
		), nodeTaints))
	}

	appendInfraAt(&infra, labelAnonBaseTime,
		makeAnonNS("org-alpha-hnc", common.Obj(
			common.K("hnc.x-k8s.io/included-namespace", "true"),
			common.K("org-alpha.tree.hnc.x-k8s.io/depth", "1"),
		)),
		makeAnonNS("org-beta-hnc", common.Obj(
			common.K("hnc.x-k8s.io/included-namespace", "true"),
			common.K("org-beta.tree.hnc.x-k8s.io/depth", "1"),
		)),
		common.MakeResourceFlavor(common.ResourceFlavorOptions{
			Name: "rf-hnc-tpu",
			NodeLabels: common.Obj(
				common.K("corp.internal/pool-class", "tpu-alpha"),
				common.K("topology.kubernetes.io/zone", "secret-zone-west"),
				common.K("custom.k8s.io/cluster-tier", "tier-gold"),
			),
			NodeTaints: []common.OrderedObj{
				common.Obj(common.K("key", "corp.internal/dedicated-pool"), common.K("value", "alpha-reserved"), common.K("effect", "NoSchedule")),
			},
			Tolerations: []common.OrderedObj{
				common.Obj(
					common.K("key", "corp.internal/rf-injected-taint"),
					common.K("operator", "Equal"),
					common.K("value", "injected-val"),
					common.K("effect", "NoSchedule"),
				),
			},
		}),
		common.MakeWorkloadPriorityClass("prio-hnc-std", "", 500),
	)

	for _, pair := range [][2]string{
		{"cq-hnc-alpha", "org-alpha.tree.hnc.x-k8s.io/depth"},
		{"cq-hnc-beta", "org-beta.tree.hnc.x-k8s.io/depth"},
	} {
		cqName, subKey := pair[0], pair[1]
		appendInfraAt(&infra, labelAnonBaseTime, common.MakeClusterQueue(common.ClusterQueueOptions{
			Name: cqName,
			NamespaceSelector: common.Obj(
				common.K("matchLabels", common.Obj(
					common.K("hnc.x-k8s.io/included-namespace", "true"),
					common.K(subKey, "1"),
				)),
				common.K("matchExpressions", []common.OrderedObj{
					common.Obj(common.K("key", subKey), common.K("operator", "Exists")),
				}),
			),
			QueueingStrategy: "StrictFIFO",
			ResourceGroups:   []common.OrderedObj{common.MakeStandardResourceGroup("rf-hnc-tpu", 64, 256, common.IntPtr(16), nil, nil)},
		}))
	}

	appendInfraAt(&infra, labelAnonBaseTime,
		common.MakeLocalQueue(common.LocalQueueOptions{Name: "lq-hnc-alpha", Namespace: "org-alpha-hnc", ClusterQueue: "cq-hnc-alpha"}),
		common.MakeLocalQueue(common.LocalQueueOptions{Name: "lq-hnc-beta", Namespace: "org-beta-hnc", ClusterQueue: "cq-hnc-beta"}),
	)

	var workflows, execs []common.OrderedObj
	addHNCJob := func(name, namespace, lq, cq, cohortTag string, arrSec, durSec float64) {
		uid := common.DetUID(fmt.Sprintf("st99:job:%s/%s", namespace, name))
		wlName := fmt.Sprintf("job-%s-%s", name, uid[:5])
		ts := labelAnonFmtTS(arrSec)
		endTS := labelAnonFmtTS(arrSec + durSec)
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

		jobObj := common.Obj(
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
					common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
						RestartPolicy:   "Never",
						NodeSelector:    common.Obj(common.K("custom.k8s.io/cluster-tier", "tier-gold")),
						NodeSelectorPos: common.NodeSelectorBeforeTolerations,
						Tolerations: []common.OrderedObj{
							common.KWOKFakeToleration(),
							common.Obj(
								common.K("key", "corp.internal/dedicated-pool"),
								common.K("operator", "Equal"),
								common.K("value", "alpha-reserved"),
								common.K("effect", "NoSchedule"),
							),
						},
						Affinity: common.Obj(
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
						),
						TopologySpreadConstraints: []common.OrderedObj{
							common.Obj(
								common.K("maxSkew", 1),
								common.K("topologyKey", "corp.internal/spread-ring"),
								common.K("whenUnsatisfiable", "ScheduleAnyway"),
								common.K("labelSelector", common.Obj(
									common.K("matchLabels", common.Obj(common.K("corp.internal/workload-group", "hnc-batch"))),
								)),
								common.K("matchLabelKeys", []string{"corp.internal/spread-rev"}),
							),
						},
						Resources: common.MakeResourceMap(16, 64, 4),
					})),
				)),
			)),
		)
		workflows = append(workflows, common.MakeWorkflowEvent(ts, "New", "NotAdmitted", jobObj))
		execs = append(execs, common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
			WorkloadName:           wlName,
			Namespace:              namespace,
			OwnerKind:              "Job",
			OwnerName:              name,
			OwnerAPIVersion:        "batch/v1",
			LocalQueueName:         lq,
			ClusterQueueName:       cq,
			Priority:               common.IntPtr(500),
			PriorityClassName:      "prio-hnc-std",
			CreationTime:           ts,
			AdmittedTime:           ts,
			EndTime:                endTS,
			DurationSec:            durSec,
			DurationStr:            fmtDurG(durSec),
			IncludePreemptedReason: true,
		})...)
	}

	for i := 0; i < 4; i++ {
		arr, dur := 1.0+float64(0.1*float64(i-2)), 12.0
		if i < 2 {
			arr, dur = 0.0, 14.0
		}
		addHNCJob(fmt.Sprintf("alpha-job-%02d", i), "org-alpha-hnc", "lq-hnc-alpha", "cq-hnc-alpha", "alpha-tag", arr, dur)
	}
	for i := 0; i < 2; i++ {
		addHNCJob(fmt.Sprintf("beta-job-%02d", i), "org-beta-hnc", "lq-hnc-beta", "cq-hnc-beta", "beta-tag", 0.5+float64(0.1*float64(i)), 14.0)
	}

	return infra, workflows, execs
}

func buildST100TASTopologyAndSubdomainAllowlist() ([]common.OrderedObj, []common.OrderedObj, []common.OrderedObj) {
	var infra []common.OrderedObj
	appendInfraAt(&infra, labelAnonBaseTime, common.MakeKueueConfiguration(common.KueueConfigOptions{}))
	for i := 0; i < 8; i++ {
		appendInfraAt(&infra, labelAnonBaseTime, makeAnonKWOKNode(i, 16, 64, common.IntPtr(4), common.Obj(
			common.K("corp.internal/fabric-block", fmt.Sprintf("blk-%d", i/4)),
			common.K("corp.internal/rack-slice", fmt.Sprintf("rack-%d", i/2)),
			common.K("tier1.public.example.com/hw-class", "tpu-v7x"),
			common.K("public.example.com/internal-fleet", "secret-fleet-9"),
		), nil))
	}

	appendInfraAt(&infra, labelAnonBaseTime,
		makeAnonNS("ns-corp-tas", common.Obj(common.K("corp.internal/tenant", "vision-fabric"))),
		common.MakeTopology("topo-corp-fabric", "", []string{
			"corp.internal/fabric-block",
			"corp.internal/rack-slice",
			"kubernetes.io/hostname",
		}),
		common.MakeResourceFlavor(common.ResourceFlavorOptions{
			Name:                 "rf-corp-tas",
			TopologyName:         "topo-corp-fabric",
			TopologyBeforeLabels: true,
			NodeLabels: common.Obj(
				common.K("tier1.public.example.com/hw-class", "tpu-v7x"),
				common.K("public.example.com/internal-fleet", "secret-fleet-9"),
			),
		}),
		common.MakeWorkloadPriorityClass("prio-tas-std", "", 500),
		common.MakeClusterQueue(common.ClusterQueueOptions{
			Name:             "cq-corp-tas",
			QueueingStrategy: "StrictFIFO",
			ResourceGroups:   []common.OrderedObj{common.MakeStandardResourceGroup("rf-corp-tas", 128, 512, common.IntPtr(32), nil, nil)},
		}),
		common.MakeLocalQueue(common.LocalQueueOptions{Name: "lq-corp-tas", Namespace: "ns-corp-tas", ClusterQueue: "cq-corp-tas"}),
	)

	t0PGName := "pg-t0-fabric-0"
	t0WLName := fmt.Sprintf("pod-%s-t0wl", t0PGName)
	t0AdmitTS := labelAnonFmtTS(-4.0)
	t0EndTS := labelAnonFmtTS(14.0)
	t0Res := common.MakeResourceMap(16, 64, 4)
	for pIdx := 0; pIdx < 2; pIdx++ {
		infra = append(infra, common.MakeT0PodInfraEvents(common.T0PodInfraOptions{
			EventTS:         labelAnonFmtTS(0.0),
			Name:            fmt.Sprintf("%s-%d", t0PGName, pIdx),
			Namespace:       "ns-corp-tas",
			Placement:       fmt.Sprintf("kwok-node-%d", pIdx),
			SchedulingTime:  t0AdmitTS,
			FirstNoticeTime: labelAnonFmtTS(0.0),
			ResourceRequest: t0Res,
			WorkloadName:    t0WLName,
			OwnerKind:       "PodGroup",
			OwnerName:       t0PGName,
			PodSetName:      "main",
			IsTAS:           true,
		})...)
	}

	var workflows []common.OrderedObj
	execs := common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
		WorkloadName:      t0WLName,
		Namespace:         "ns-corp-tas",
		OwnerKind:         "PodGroup",
		OwnerName:         t0PGName,
		OwnerAPIVersion:   "v1",
		LocalQueueName:    "lq-corp-tas",
		ClusterQueueName:  "cq-corp-tas",
		Priority:          common.IntPtr(500),
		PriorityClassName: "prio-tas-std",
		AdmittedOnlyPSA: []common.OrderedObj{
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
		},
		CreationTime:           t0AdmitTS,
		AdmittedTime:           t0AdmitTS,
		AdmitEventTS:           labelAnonFmtTS(0.0),
		EndTime:                t0EndTS,
		DurationSec:            18.0,
		DurationStr:            "18s",
		IncludePreemptedReason: true,
	})

	addTASJS := func(name, rjName, topoAnnotKey, topoLevelKey string, arrSec, durSec float64) {
		uid := common.DetUID(fmt.Sprintf("st100:jobset:ns-corp-tas/%s", name))
		wlName := fmt.Sprintf("jobset-%s-%s", name, uid[:5])
		ts := labelAnonFmtTS(arrSec)
		endTS := labelAnonFmtTS(arrSec + durSec)

		jsObj := common.Obj(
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
									common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
										RestartPolicy: "Never",
										ContainerName: "trainer",
										Resources:     t0Res,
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
			Namespace:              "ns-corp-tas",
			OwnerKind:              "JobSet",
			OwnerName:              name,
			OwnerAPIVersion:        "jobset.x-k8s.io/v1alpha2",
			LocalQueueName:         "lq-corp-tas",
			ClusterQueueName:       "cq-corp-tas",
			Priority:               common.IntPtr(500),
			PriorityClassName:      "prio-tas-std",
			CreationTime:           ts,
			AdmittedTime:           ts,
			EndTime:                endTS,
			DurationSec:            durSec,
			DurationStr:            fmtDurG(durSec),
			IncludePreemptedReason: true,
		})...)
	}

	for i := 0; i < 3; i++ {
		addTASJS(fmt.Sprintf("js-rack-%02d", i), "rj-rack-worker", "kueue.x-k8s.io/podset-required-topology", "corp.internal/rack-slice", 1.0+float64(0.2*float64(i)), 12.0)
	}
	addTASJS("js-rack-03", "rj-rack-worker", "kueue.x-k8s.io/podset-required-topology", "corp.internal/rack-slice", 2.0, 12.0)
	addTASJS("js-block-pref", "rj-block-worker", "kueue.x-k8s.io/podset-preferred-topology", "corp.internal/fabric-block", 15.0, 10.0)

	return infra, workflows, execs
}
