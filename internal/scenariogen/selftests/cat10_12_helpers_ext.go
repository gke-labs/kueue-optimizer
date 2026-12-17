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
	"strconv"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

func addScaleT0VanillaPodGroup(
	infList, wfList, exList *[]common.OrderedObj,
	pgName string, remainingSec float64, lq, cq string, nodeIndices []int, tpuPerPod int, tasRequired string,
) {
	t0Str := fmtTS(0.0)
	tEnd := fmtTS(remainingSec)
	total := len(nodeIndices)
	cpuPerPod, memGiPerPod := 2, 8
	reqs := common.Obj(
		common.K("cpu", strconv.Itoa(cpuPerPod)),
		common.K("memory", fmt.Sprintf("%dGi", memGiPerPod)),
		common.K("google.com/tpu", strconv.Itoa(tpuPerPod)),
	)
	anns := common.Obj(
		common.K("kueue-optimizer.gke.io/pod-execution-time-seconds", strconv.Itoa(pyRoundInt(remainingSec))),
	)
	if tasRequired != "" {
		anns.Set("kueue.x-k8s.io/podset-required-topology", tasRequired)
	}

	for idxM, nIdx := range nodeIndices {
		pName := fmt.Sprintf("%s-m%d", pgName, idxM)
		pObj := common.Obj(
			common.K("apiVersion", "v1"),
			common.K("kind", "Pod"),
			common.K("metadata", common.Obj(
				common.K("name", pName),
				common.K("namespace", defaultNS),
				common.K("uid", common.DetUID(fmt.Sprintf("pod:%s/%s", defaultNS, pName))),
				common.K("creationTimestamp", t0Str),
				common.K("labels", common.Obj(
					common.K("kueue.x-k8s.io/queue-name", lq),
					common.K("kueue.x-k8s.io/managed", "true"),
					common.K("kueue.x-k8s.io/pod-group-name", pgName),
					common.K("kueue.x-k8s.io/pod-group-total-count", strconv.Itoa(total)),
				)),
				common.K("annotations", anns.Clone()),
			)),
			common.K("spec", common.Obj(
				common.K("restartPolicy", "Never"),
				common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
				common.K("nodeSelector", common.Obj(common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel))),
				common.K("containers", []common.OrderedObj{
					common.Obj(
						common.K("name", "worker"),
						common.K("image", "registry.k8s.io/pause:3.10"),
						common.K("resources", common.Obj(
							common.K("requests", reqs.Clone()),
							common.K("limits", reqs.Clone()),
						)),
					),
				}),
			)),
		)
		*wfList = append(*wfList, common.Obj(
			common.K("timestamp", t0Str),
			common.K("eventType", "New"),
			common.K("workloadState", "Admitted"),
			common.K("payload", common.Obj(
				common.K("objectKind", "Pod"),
				common.K("name", pName),
				common.K("namespace", defaultNS),
				common.K("creationTime", t0Str),
				common.K("localQueueName", lq),
				common.K("object", pObj),
			)),
		))
		*infList = append(*infList,
			common.Obj(
				common.K("timestamp", t0Str),
				common.K("eventType", "New"),
				common.K("payload", common.Obj(
					common.K("apiVersion", "v1"),
					common.K("kind", "Pod"),
					common.K("name", pName),
					common.K("namespace", defaultNS),
					common.K("placement", fmt.Sprintf("st-node-%03d", nIdx)),
					common.K("schedulingTime", t0Str),
					common.K("firstNoticeTime", t0Str),
					common.K("resourceRequest", reqs.Clone()),
					common.K("workloadName", pgName),
					common.K("ownerKind", "PodGroup"),
					common.K("ownerName", pgName),
					common.K("podSetName", "main"),
					common.K("isTAS", tasRequired != ""),
				)),
			),
			common.Obj(
				common.K("timestamp", tEnd),
				common.K("eventType", "Deleted"),
				common.K("payload", common.Obj(
					common.K("apiVersion", "v1"),
					common.K("kind", "Pod"),
					common.K("name", pName),
					common.K("namespace", defaultNS),
					common.K("deletionTime", tEnd),
				)),
			),
		)
	}

	admPl := common.Obj(
		common.K("workloadName", pgName),
		common.K("namespace", defaultNS),
		common.K("ownerKind", "PodGroup"),
		common.K("ownerName", pgName),
		common.K("ownerAPIVersion", "v1"),
		common.K("localQueueName", lq),
		common.K("clusterQueueName", cq),
		common.K("creationTime", t0Str),
		common.K("admittedTime", t0Str),
		common.K("preempted", false),
		common.K("reason", "Admitted"),
		common.K("message", "PodGroup already admitted at t0"),
	)
	if tasRequired != "" {
		admPl.Set("podSetAssignments", []common.OrderedObj{
			buildTASPodSetAssignment("main", nodeIndices, tpuPerPod, cpuPerPod, memGiPerPod, defaultFlavor, defaultAccelLabel),
		})
	}
	*exList = append(*exList,
		common.Obj(common.K("timestamp", t0Str), common.K("eventType", "Admitted"), common.K("workloadState", "Admitted"), common.K("payload", admPl)),
		common.Obj(
			common.K("timestamp", tEnd),
			common.K("eventType", "FullExecution"),
			common.K("workloadState", "Admitted"),
			common.K("payload", common.Obj(
				common.K("executionType", "Full"),
				common.K("workloadName", pgName),
				common.K("namespace", defaultNS),
				common.K("ownerKind", "PodGroup"),
				common.K("ownerName", pgName),
				common.K("ownerAPIVersion", "v1"),
				common.K("localQueueName", lq),
				common.K("clusterQueueName", cq),
				common.K("creationTime", t0Str),
				common.K("admittedTime", t0Str),
				common.K("endTime", tEnd),
				common.K("executionDurationSeconds", common.PyFloat(remainingSec)),
				common.K("executionDuration", fmt.Sprintf("%ds", pyRoundInt(remainingSec))),
				common.K("preempted", false),
				common.K("reason", "Succeeded"),
				common.K("message", "PodGroup completed successfully"),
			)),
		),
	)
}

func addScaleT0InfiniteDeployment(
	infList, wfList, exList *[]common.OrderedObj,
	name, lq, cq string, nodeIdx, tpuPerPod int, tasRequired string,
) {
	t0Str := fmtTS(0.0)
	wlHash := shortSHA256Hex5(defaultNS + "/deploy/" + name)
	wlName := fmt.Sprintf("pod-%s-%s", name, wlHash)
	cpuPerPod, memGiPerPod := 4, 16
	reqs := common.Obj(
		common.K("cpu", strconv.Itoa(cpuPerPod)),
		common.K("memory", fmt.Sprintf("%dGi", memGiPerPod)),
		common.K("google.com/tpu", strconv.Itoa(tpuPerPod)),
	)
	podAnns := common.Obj()
	if tasRequired != "" {
		podAnns.Set("kueue.x-k8s.io/podset-required-topology", tasRequired)
	}
	depObj := common.Obj(
		common.K("apiVersion", "apps/v1"),
		common.K("kind", "Deployment"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("namespace", defaultNS),
			common.K("uid", common.DetUID(fmt.Sprintf("deploy:%s/%s", defaultNS, name))),
			common.K("creationTimestamp", t0Str),
			common.K("labels", common.Obj(common.K("kueue.x-k8s.io/queue-name", lq))),
		)),
		common.K("spec", common.Obj(
			common.K("replicas", 1),
			common.K("selector", common.Obj(common.K("matchLabels", common.Obj(common.K("app", name))))),
			common.K("template", common.Obj(
				common.K("metadata", common.Obj(
					common.K("labels", common.Obj(common.K("app", name), common.K("kueue.x-k8s.io/queue-name", lq))),
					common.K("annotations", podAnns.Clone()),
				)),
				common.K("spec", common.Obj(
					common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
					common.K("nodeSelector", common.Obj(common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel))),
					common.K("containers", []common.OrderedObj{
						common.Obj(
							common.K("name", "serving"),
							common.K("image", "registry.k8s.io/pause:3.10"),
							common.K("resources", common.Obj(
								common.K("requests", reqs.Clone()),
								common.K("limits", reqs.Clone()),
							)),
						),
					}),
				)),
			)),
		)),
	)
	*wfList = append(*wfList, common.Obj(
		common.K("timestamp", t0Str),
		common.K("eventType", "New"),
		common.K("workloadState", "Admitted"),
		common.K("payload", common.Obj(
			common.K("objectKind", "Deployment"),
			common.K("name", name),
			common.K("namespace", defaultNS),
			common.K("creationTime", t0Str),
			common.K("localQueueName", lq),
			common.K("object", depObj),
		)),
	))
	admPl := common.Obj(
		common.K("workloadName", wlName),
		common.K("namespace", defaultNS),
		common.K("ownerKind", "Deployment"),
		common.K("ownerName", name),
		common.K("ownerAPIVersion", "apps/v1"),
		common.K("localQueueName", lq),
		common.K("clusterQueueName", cq),
		common.K("creationTime", t0Str),
		common.K("admittedTime", t0Str),
		common.K("preempted", false),
		common.K("reason", "Admitted"),
		common.K("message", "Serving Deployment admitted at t0"),
	)
	if tasRequired != "" {
		admPl.Set("podSetAssignments", []common.OrderedObj{
			buildTASPodSetAssignment("main", []int{nodeIdx}, tpuPerPod, cpuPerPod, memGiPerPod, defaultFlavor, defaultAccelLabel),
		})
	}
	*exList = append(*exList, common.Obj(common.K("timestamp", t0Str), common.K("eventType", "Admitted"), common.K("workloadState", "Admitted"), common.K("payload", admPl)))
	*infList = append(*infList, common.Obj(
		common.K("timestamp", t0Str),
		common.K("eventType", "New"),
		common.K("payload", common.Obj(
			common.K("apiVersion", "v1"),
			common.K("kind", "Pod"),
			common.K("name", name+"-rs-0"),
			common.K("namespace", defaultNS),
			common.K("placement", fmt.Sprintf("st-node-%03d", nodeIdx)),
			common.K("schedulingTime", t0Str),
			common.K("firstNoticeTime", t0Str),
			common.K("resourceRequest", reqs.Clone()),
			common.K("workloadName", wlName),
			common.K("ownerKind", "Deployment"),
			common.K("ownerName", name),
			common.K("podSetName", "main"),
			common.K("isTAS", tasRequired != ""),
		)),
	))
}

func addScaleArrivingStandalonePod(
	wfList, exList *[]common.OrderedObj,
	name string, arrivalSec, durationSec float64, lq, cq string, tpuReq int, tasRequired string,
) {
	tsCreate := fmtTS(arrivalSec)
	tsEnd := fmtTS(arrivalSec + durationSec)
	wlHash := shortSHA256Hex5(defaultNS + "/pod/" + name)
	wlName := fmt.Sprintf("pod-%s-%s", name, wlHash)
	reqs := common.Obj(common.K("cpu", "4"), common.K("memory", "16Gi"), common.K("google.com/tpu", strconv.Itoa(tpuReq)))
	anns := common.Obj(common.K("kueue-optimizer.gke.io/pod-execution-time-seconds", strconv.Itoa(pyRoundInt(durationSec))))
	if tasRequired != "" {
		anns.Set("kueue.x-k8s.io/podset-required-topology", tasRequired)
	}
	pObj := common.Obj(
		common.K("apiVersion", "v1"),
		common.K("kind", "Pod"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("namespace", defaultNS),
			common.K("uid", common.DetUID(fmt.Sprintf("pod:%s/%s", defaultNS, name))),
			common.K("creationTimestamp", tsCreate),
			common.K("labels", common.Obj(common.K("kueue.x-k8s.io/queue-name", lq), common.K("kueue.x-k8s.io/managed", "true"))),
			common.K("annotations", anns),
		)),
		common.K("spec", common.Obj(
			common.K("restartPolicy", "Never"),
			common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
			common.K("nodeSelector", common.Obj(common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel))),
			common.K("containers", []common.OrderedObj{
				common.Obj(
					common.K("name", "worker"),
					common.K("image", "registry.k8s.io/pause:3.10"),
					common.K("resources", common.Obj(common.K("requests", reqs.Clone()), common.K("limits", reqs.Clone()))),
				),
			}),
		)),
	)
	*wfList = append(*wfList, common.Obj(
		common.K("timestamp", tsCreate),
		common.K("eventType", "New"),
		common.K("workloadState", "NotAdmitted"),
		common.K("payload", common.Obj(
			common.K("objectKind", "Pod"),
			common.K("name", name),
			common.K("namespace", defaultNS),
			common.K("creationTime", tsCreate),
			common.K("localQueueName", lq),
			common.K("object", pObj),
		)),
	))
	*exList = append(*exList,
		common.Obj(
			common.K("timestamp", tsCreate),
			common.K("eventType", "Admitted"),
			common.K("workloadState", "Admitted"),
			common.K("payload", common.Obj(
				common.K("workloadName", wlName),
				common.K("namespace", defaultNS),
				common.K("ownerKind", "Pod"),
				common.K("ownerName", name),
				common.K("ownerAPIVersion", "v1"),
				common.K("localQueueName", lq),
				common.K("clusterQueueName", cq),
				common.K("creationTime", tsCreate),
				common.K("admittedTime", tsCreate),
				common.K("preempted", false),
				common.K("reason", "Admitted"),
				common.K("message", "Standalone Pod admitted"),
			)),
		),
		common.Obj(
			common.K("timestamp", tsEnd),
			common.K("eventType", "FullExecution"),
			common.K("workloadState", "Admitted"),
			common.K("payload", common.Obj(
				common.K("executionType", "Full"),
				common.K("workloadName", wlName),
				common.K("namespace", defaultNS),
				common.K("ownerKind", "Pod"),
				common.K("ownerName", name),
				common.K("ownerAPIVersion", "v1"),
				common.K("localQueueName", lq),
				common.K("clusterQueueName", cq),
				common.K("creationTime", tsCreate),
				common.K("admittedTime", tsCreate),
				common.K("endTime", tsEnd),
				common.K("executionDurationSeconds", common.PyFloat(durationSec)),
				common.K("executionDuration", fmt.Sprintf("%ds", pyRoundInt(durationSec))),
				common.K("preempted", false),
				common.K("reason", "Succeeded"),
				common.K("message", "Pod completed successfully"),
			)),
		),
	)
}

func makeScaleInfra(numNodes int, withTopology bool, pcs []prioPair) []common.OrderedObj {
	var evs []common.OrderedObj
	for idx := 0; idx < numNodes; idx++ {
		evs = append(evs, makeInfraEvent(makeScaleNode(idx, withTopology, defaultAccelLabel)))
	}
	evs = append(evs, makeInfraEvent(makeNamespace(defaultNS)))
	if withTopology {
		evs = append(evs, makeInfraEvent(makeTopology(defaultTopology)))
	}
	topoName := ""
	if withTopology {
		topoName = defaultTopology
	}
	evs = append(evs, makeInfraEvent(makeFlavor(defaultFlavor, topoName)))
	for _, pc := range pcs {
		evs = append(evs, makeInfraEvent(makePriorityClass(pc.name, pc.value)))
	}
	return evs
}
