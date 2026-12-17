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
	reqs := common.MakeResourceMap(cpuPerPod, memGiPerPod, 0)
	reqs.Set("google.com/tpu", strconv.Itoa(tpuPerPod))
	anns := common.Obj(
		common.K("kueue-optimizer.gke.io/pod-execution-time-seconds", strconv.Itoa(pyRoundInt(remainingSec))),
	)
	if tasRequired != "" {
		anns.Set("kueue.x-k8s.io/podset-required-topology", tasRequired)
	}
	accelSel := common.Obj(common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel))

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
			common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
				RestartPolicy: "Never",
				NodeSelector:  accelSel,
				Resources:     reqs,
			})),
		)
		*wfList = append(*wfList, common.MakeWorkflowEvent(t0Str, "New", "Admitted", pObj))
		*infList = append(*infList, common.MakeT0PodInfraEvents(common.T0PodInfraOptions{
			EventTS:         t0Str,
			Name:            pName,
			Namespace:       defaultNS,
			Placement:       fmt.Sprintf("st-node-%03d", nIdx),
			ResourceRequest: reqs,
			WorkloadName:    pgName,
			OwnerKind:       "PodGroup",
			OwnerName:       pgName,
			PodSetName:      "main",
			IncludeIsTAS:    true,
			IsTAS:           tasRequired != "",
			DeleteTS:        tEnd,
		})...)
	}

	var admOnlyPSA []common.OrderedObj
	if tasRequired != "" {
		admOnlyPSA = []common.OrderedObj{
			buildTASPodSetAssignment("main", nodeIndices, tpuPerPod, cpuPerPod, memGiPerPod, defaultFlavor, defaultAccelLabel),
		}
	}
	*exList = append(*exList, common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
		WorkloadName:           pgName,
		Namespace:              defaultNS,
		OwnerKind:              "PodGroup",
		OwnerName:              pgName,
		OwnerAPIVersion:        "v1",
		LocalQueueName:         lq,
		ClusterQueueName:       cq,
		AdmittedOnlyPSA:        admOnlyPSA,
		CreationTime:           t0Str,
		AdmittedTime:           t0Str,
		EndTime:                tEnd,
		DurationSec:            remainingSec,
		DurationStr:            fmt.Sprintf("%ds", pyRoundInt(remainingSec)),
		IncludePreemptedReason: true,
		AdmittedMessage:        "PodGroup already admitted at t0",
		CompletedMessage:       "PodGroup completed successfully",
	})...)
}

func addScaleT0InfiniteDeployment(
	infList, wfList, exList *[]common.OrderedObj,
	name, lq, cq string, nodeIdx, tpuPerPod int, tasRequired string,
) {
	t0Str := fmtTS(0.0)
	wlHash := shortSHA256Hex5(defaultNS + "/deploy/" + name)
	wlName := fmt.Sprintf("pod-%s-%s", name, wlHash)
	cpuPerPod, memGiPerPod := 4, 16
	reqs := common.MakeResourceMap(cpuPerPod, memGiPerPod, 0)
	reqs.Set("google.com/tpu", strconv.Itoa(tpuPerPod))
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
				common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
					NodeSelector:  common.Obj(common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel)),
					ContainerName: "serving",
					Resources:     reqs,
				})),
			)),
		)),
	)
	*wfList = append(*wfList, common.MakeWorkflowEvent(t0Str, "New", "Admitted", depObj))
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
	*exList = append(*exList, common.MakeExecEvent(t0Str, "Admitted", "Admitted", admPl))
	*infList = append(*infList, common.MakeT0PodInfraEvents(common.T0PodInfraOptions{
		EventTS:         t0Str,
		Name:            name + "-rs-0",
		Namespace:       defaultNS,
		Placement:       fmt.Sprintf("st-node-%03d", nodeIdx),
		ResourceRequest: reqs,
		WorkloadName:    wlName,
		OwnerKind:       "Deployment",
		OwnerName:       name,
		PodSetName:      "main",
		IncludeIsTAS:    true,
		IsTAS:           tasRequired != "",
	})...)
}

func addScaleArrivingStandalonePod(
	wfList, exList *[]common.OrderedObj,
	name string, arrivalSec, durationSec float64, lq, cq string, tpuReq int, tasRequired string,
) {
	tsCreate := fmtTS(arrivalSec)
	tsEnd := fmtTS(arrivalSec + durationSec)
	wlHash := shortSHA256Hex5(defaultNS + "/pod/" + name)
	wlName := fmt.Sprintf("pod-%s-%s", name, wlHash)
	reqs := common.MakeResourceMap(4, 16, 0)
	reqs.Set("google.com/tpu", strconv.Itoa(tpuReq))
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
		common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
			RestartPolicy: "Never",
			NodeSelector:  common.Obj(common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel)),
			Resources:     reqs,
		})),
	)
	*wfList = append(*wfList, common.MakeWorkflowEvent(tsCreate, "New", "NotAdmitted", pObj))
	*exList = append(*exList, common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
		WorkloadName:           wlName,
		Namespace:              defaultNS,
		OwnerKind:              "Pod",
		OwnerName:              name,
		OwnerAPIVersion:        "v1",
		LocalQueueName:         lq,
		ClusterQueueName:       cq,
		CreationTime:           tsCreate,
		AdmittedTime:           tsCreate,
		EndTime:                tsEnd,
		DurationSec:            durationSec,
		DurationStr:            fmt.Sprintf("%ds", pyRoundInt(durationSec)),
		IncludePreemptedReason: true,
		AdmittedMessage:        "Standalone Pod admitted",
		CompletedMessage:       "Pod completed successfully",
	})...)
}

func makeScaleInfra(numNodes int, withTopology bool, pcs []prioPair) []common.OrderedObj {
	var evs []common.OrderedObj
	for idx := 0; idx < numNodes; idx++ {
		appendInfra(&evs, makeScaleNode(idx, withTopology, defaultAccelLabel))
	}
	appendInfra(&evs, makeNamespace(defaultNS))
	topoName := ""
	if withTopology {
		topoName = defaultTopology
		appendInfra(&evs, makeTopology(defaultTopology))
	}
	appendInfra(&evs, makeFlavor(defaultFlavor, topoName))
	for _, pc := range pcs {
		appendInfra(&evs, makePriorityClass(pc.name, pc.value))
	}
	return evs
}
