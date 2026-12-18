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

type depObjOpts struct {
	localQueue        string
	replicas          int
	tpuPerPod         int
	cpuPerPod         int
	memGiPerPod       int
	priorityClass     string
	paused            bool
	templateHash      string
	maxUnavailable    any
	maxSurge          any
	creationOffsetSec float64
	incarnation       int
}

func makeDepObj(name string, o depObjOpts) common.OrderedObj {
	tpuPerPod := o.tpuPerPod
	if tpuPerPod == 0 {
		tpuPerPod = 2
	}
	cpuPerPod := o.cpuPerPod
	if cpuPerPod == 0 {
		cpuPerPod = 2
	}
	memGiPerPod := o.memGiPerPod
	if memGiPerPod == 0 {
		memGiPerPod = 8
	}
	prioClass := o.priorityClass
	if prioClass == "" {
		prioClass = "p-std"
	}
	templateHash := o.templateHash
	if templateHash == "" {
		templateHash = "th-0000000000000001"
	}
	maxUnavail := o.maxUnavailable
	if maxUnavail == nil {
		maxUnavail = 1
	}
	maxSurge := o.maxSurge
	if maxSurge == nil {
		maxSurge = 1
	}

	labels := common.Obj(
		common.K("app", name),
		common.K("kueue.x-k8s.io/queue-name", o.localQueue),
	)
	tplLabels := common.Obj(
		common.K("app", name),
		common.K("kueue.x-k8s.io/queue-name", o.localQueue),
		common.K("kueue.x-k8s.io/managed", "true"),
	)
	if prioClass != "" {
		labels.Set("kueue.x-k8s.io/priority-class", prioClass)
		tplLabels.Set("kueue.x-k8s.io/priority-class", prioClass)
	}

	spec := common.Obj(
		common.K("replicas", o.replicas),
		common.K("paused", o.paused),
		common.K("selector", common.Obj(common.K("matchLabels", common.Obj(common.K("app", name))))),
		common.K("strategy", common.Obj(
			common.K("type", "RollingUpdate"),
			common.K("rollingUpdate", common.Obj(
				common.K("maxUnavailable", maxUnavail),
				common.K("maxSurge", maxSurge),
			)),
		)),
		common.K("template", common.Obj(
			common.K("metadata", common.Obj(
				common.K("labels", tplLabels),
				common.K("annotations", common.Obj(
					common.K("kueue.x-k8s.io/pod-suspending-parent", "deployment"),
					common.K("kueue-optimizer.gke.io/template-hash", templateHash),
				)),
			)),
			common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
				RestartPolicy: "Always",
				ContainerName: "serving",
				Resources:     common.MakeResourceMap(cpuPerPod, memGiPerPod, tpuPerPod),
			})),
		)),
	)

	return common.Obj(
		common.K("apiVersion", "apps/v1"),
		common.K("kind", "Deployment"),
		common.K("metadata", common.Obj(
			common.K("name", name),
			common.K("namespace", defaultNS),
			common.K("uid", common.DetUID(fmt.Sprintf("deploy:%s/%s:inc%d", defaultNS, name, o.incarnation))),
			common.K("creationTimestamp", fmtTS(o.creationOffsetSec)),
			common.K("labels", labels),
		)),
		common.K("spec", spec),
	)
}

type depWFOpts struct {
	eventOffsetSec          float64
	eventTS                 string
	eventType               string
	workloadState           string
	readyReplicas           int
	deployObj               common.OrderedObj
	updateTypes             []string
	updateTypesBeforeObject bool
}

func makeDepWFEvent(o depWFOpts) common.OrderedObj {
	meta, _ := o.deployObj.GetObj("metadata")
	metaLabels, _ := meta.GetObj("labels")
	spec, _ := o.deployObj.GetObj("spec")
	replicas, _ := spec.Get("replicas")
	pausedVal, _ := spec.Get("paused")
	paused, _ := pausedVal.(bool)
	tpl, _ := spec.GetObj("template")
	tplMeta, _ := tpl.GetObj("metadata")
	tplAnns, _ := tplMeta.GetObj("annotations")

	payload := common.Obj(
		common.K("objectKind", "Deployment"),
		common.K("name", meta.GetString("name")),
		common.K("namespace", meta.GetString("namespace")),
		common.K("creationTime", meta.GetString("creationTimestamp")),
		common.K("localQueueName", metaLabels.GetString("kueue.x-k8s.io/queue-name")),
		common.K("replicas", replicas),
		common.K("readyReplicas", o.readyReplicas),
		common.K("paused", paused),
		common.K("templateHash", tplAnns.GetString("kueue-optimizer.gke.io/template-hash")),
	)
	if o.updateTypesBeforeObject && len(o.updateTypes) > 0 {
		payload.Set("updateTypes", o.updateTypes)
	}
	payload.Set("object", o.deployObj)
	if !o.updateTypesBeforeObject && len(o.updateTypes) > 0 {
		payload.Set("updateTypes", o.updateTypes)
	}
	ts := o.eventTS
	if ts == "" {
		ts = fmtTS(o.eventOffsetSec)
	}
	return common.Obj(
		common.K("timestamp", ts),
		common.K("eventType", o.eventType),
		common.K("workloadState", o.workloadState),
		common.K("payload", payload),
	)
}

type depBatchJobOpts struct {
	name              string
	localQueue        string
	clusterQueue      string
	priorityClass     string
	priorityValue     int
	arrivalOffsetSec  float64
	admittedOffsetSec *float64
	durationSec       *float64
	parallelism       int
	tpuPerPod         int
	cpuPerPod         int
	memGiPerPod       int
}

func makeDepBatchJobAndExecEvents(o depBatchJobOpts) (common.OrderedObj, []common.OrderedObj) {
	parallelism := o.parallelism
	if parallelism == 0 {
		parallelism = 1
	}
	tpuPerPod := o.tpuPerPod
	if tpuPerPod == 0 {
		tpuPerPod = 4
	}
	cpuPerPod := o.cpuPerPod
	if cpuPerPod == 0 {
		cpuPerPod = 4
	}
	memGiPerPod := o.memGiPerPod
	if memGiPerPod == 0 {
		memGiPerPod = 16
	}
	durAnnot := 8
	if o.durationSec != nil && *o.durationSec != 0 {
		durAnnot = int(*o.durationSec)
	}

	jobObj := common.Obj(
		common.K("apiVersion", "batch/v1"),
		common.K("kind", "Job"),
		common.K("metadata", common.Obj(
			common.K("name", o.name),
			common.K("namespace", defaultNS),
			common.K("uid", common.DetUID(fmt.Sprintf("job:%s/%s", defaultNS, o.name))),
			common.K("creationTimestamp", fmtTS(o.arrivalOffsetSec)),
			common.K("labels", common.Obj(
				common.K("kueue.x-k8s.io/queue-name", o.localQueue),
				common.K("kueue.x-k8s.io/priority-class", o.priorityClass),
			)),
			common.K("annotations", common.Obj(
				common.K("kueue-optimizer.gke.io/pod-execution-time-seconds", strconv.Itoa(durAnnot)),
			)),
		)),
		common.K("spec", common.Obj(
			common.K("suspend", true),
			common.K("parallelism", parallelism),
			common.K("completions", parallelism),
			common.K("template", common.Obj(
				common.K("metadata", common.Obj(
					common.K("annotations", common.Obj(
						common.K("kueue-optimizer.gke.io/pod-execution-time-seconds", strconv.Itoa(durAnnot)),
					)),
				)),
				common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
					RestartPolicy: "Never",
					Resources:     common.MakeResourceMap(cpuPerPod, memGiPerPod, tpuPerPod),
				})),
			)),
		)),
	)
	wfEv := common.MakeWorkflowEvent(fmtTS(o.arrivalOffsetSec), "New", "NotAdmitted", jobObj)

	var execEvs []common.OrderedObj
	if o.admittedOffsetSec != nil && o.durationSec != nil {
		wlName := fmt.Sprintf("job-%s-a1b2c", o.name)
		endOff := *o.admittedOffsetSec + *o.durationSec
		psa := []common.OrderedObj{
			common.Obj(
				common.K("name", "main"),
				common.K("count", parallelism),
				common.K("flavors", common.Obj(
					common.K("cpu", defaultFlavor),
					common.K("memory", defaultFlavor),
					common.K("google.com/tpu", defaultFlavor),
				)),
				common.K("resourceUsage", common.MakeResourceMap(cpuPerPod*parallelism, memGiPerPod*parallelism, tpuPerPod*parallelism)),
			),
		}
		execEvs = common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
			WorkloadName:                wlName,
			Namespace:                   defaultNS,
			OwnerKind:                   "Job",
			OwnerName:                   o.name,
			OwnerAPIVersion:             "batch/v1",
			LocalQueueName:              o.localQueue,
			ClusterQueueName:            o.clusterQueue,
			Priority:                    common.IntPtr(o.priorityValue),
			PriorityClassName:           o.priorityClass,
			PriorityClassBeforePriority: true,
			PodSetAssignments:           psa,
			CreationTime:                fmtTS(o.arrivalOffsetSec),
			AdmittedTime:                fmtTS(*o.admittedOffsetSec),
			EndTime:                     fmtTS(endOff),
			DurationSec:                 *o.durationSec,
			DurationStr:                 fmt.Sprintf("%ds", int(*o.durationSec)),
			IncludePreemptedReason:      true,
			IncludeCounters:             true,
		})
	}
	return wfEv, execEvs
}

type depT0PodOpts struct {
	deployName    string
	replicaIdx    int
	placementNode string
	localQueue    string
	clusterQueue  string
	priorityClass string
	priorityValue int
	scrapeEndSec  float64
}

func makeDepT0PodAndExec(o depT0PodOpts) (common.OrderedObj, []common.OrderedObj) {
	tpuPerPod, cpuPerPod, memGiPerPod := 2, 2, 8
	scrapeEndSec := o.scrapeEndSec
	if scrapeEndSec == 0 {
		scrapeEndSec = 36.0
	}
	podName := fmt.Sprintf("%s-rs0-%02d", o.deployName, o.replicaIdx)
	wlName := fmt.Sprintf("pod-%s-000%02d", podName, o.replicaIdx)
	reqs := common.MakeResourceMap(cpuPerPod, memGiPerPod, tpuPerPod)
	podEv := common.MakeT0PodInfraEvents(common.T0PodInfraOptions{
		EventTS:                    fmtTS(0.0),
		Name:                       podName,
		Namespace:                  defaultNS,
		Placement:                  o.placementNode,
		ResourceRequest:            reqs,
		ResourceRequestBeforeTimes: true,
		WorkloadName:               wlName,
		OwnerKind:                  "Deployment",
		OwnerName:                  o.deployName,
		PodSetName:                 "main",
	})[0]
	psa := []common.OrderedObj{
		common.Obj(
			common.K("name", "main"),
			common.K("count", 1),
			common.K("flavors", common.Obj(
				common.K("cpu", defaultFlavor),
				common.K("memory", defaultFlavor),
				common.K("google.com/tpu", defaultFlavor),
			)),
			common.K("resourceUsage", reqs),
		),
	}
	execEvs := common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
		WorkloadName:                wlName,
		Namespace:                   defaultNS,
		OwnerKind:                   "Deployment",
		OwnerName:                   o.deployName,
		OwnerAPIVersion:             "apps/v1",
		LocalQueueName:              o.localQueue,
		ClusterQueueName:            o.clusterQueue,
		Priority:                    common.IntPtr(o.priorityValue),
		PriorityClassName:           o.priorityClass,
		PriorityClassBeforePriority: true,
		PodSetAssignments:           psa,
		CreationTime:                fmtTS(0.0),
		AdmittedTime:                fmtTS(0.0),
		EndTime:                     fmtTS(scrapeEndSec),
		DurationSec:                 scrapeEndSec,
		DurationStr:                 fmt.Sprintf("%ds", int(scrapeEndSec)),
		IncludePreemptedReason:      true,
		IncludeCounters:             true,
		IsPartial:                   true,
		InterruptionReason:          "ScrapeEnded",
		CompletedInterruptionCount:  1,
	})
	return podEv, execEvs
}

func makeDep4NodeInfra(cqName, lqName string, tpuQuota int, withinCQ string, extraPCs []prioPair) []common.OrderedObj {
	if withinCQ == "" {
		withinCQ = "Never"
	}
	var inf []common.OrderedObj
	for i := 0; i < 4; i++ {
		appendInfra(&inf, makeKueueConfigNode(i))
	}
	appendInfra(&inf,
		makeNamespace(defaultNS),
		makeFlavor(defaultFlavor, ""),
		makePriorityClass("p-std", 100),
	)
	for _, pc := range extraPCs {
		appendInfra(&inf, makePriorityClass(pc.name, pc.value))
	}
	appendInfra(&inf,
		makeClusterQueue(cqName, cqOpts{
			tpuQuota:   tpuQuota,
			cpuQuota:   common.IntPtr(64),
			memGiQuota: common.IntPtr(256),
			withinCQ:   withinCQ,
		}),
		makeLocalQueue(lqName, cqName, defaultNS),
	)
	return inf
}
