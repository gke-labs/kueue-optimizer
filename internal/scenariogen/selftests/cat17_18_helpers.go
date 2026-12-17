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

const depPauseImage = "registry.k8s.io/pause:3.10"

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

	reqs := common.Obj(
		common.K("cpu", strconv.Itoa(cpuPerPod)),
		common.K("memory", fmt.Sprintf("%dGi", memGiPerPod)),
		common.K("google.com/tpu", strconv.Itoa(tpuPerPod)),
	)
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
			common.K("spec", common.Obj(
				common.K("restartPolicy", "Always"),
				common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
				common.K("containers", []common.OrderedObj{
					common.Obj(
						common.K("name", "serving"),
						common.K("image", depPauseImage),
						common.K("resources", common.Obj(
							common.K("requests", reqs.Clone()),
							common.K("limits", reqs.Clone()),
						)),
					),
				}),
			)),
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
	eventOffsetSec    float64
	creationOffsetSec float64
	eventType         string
	workloadState     string
	name              string
	localQueue        string
	replicas          int
	readyReplicas     int
	paused            bool
	templateHash      string
	deployObj         common.OrderedObj
	updateTypes       []string
}

func makeDepWFEvent(o depWFOpts) common.OrderedObj {
	payload := common.Obj(
		common.K("objectKind", "Deployment"),
		common.K("name", o.name),
		common.K("namespace", defaultNS),
		common.K("creationTime", fmtTS(o.creationOffsetSec)),
		common.K("localQueueName", o.localQueue),
		common.K("replicas", o.replicas),
		common.K("readyReplicas", o.readyReplicas),
		common.K("paused", o.paused),
		common.K("templateHash", o.templateHash),
		common.K("object", o.deployObj),
	)
	if len(o.updateTypes) > 0 {
		payload.Set("updateTypes", o.updateTypes)
	}
	return common.Obj(
		common.K("timestamp", fmtTS(o.eventOffsetSec)),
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

	reqs := common.Obj(
		common.K("cpu", strconv.Itoa(cpuPerPod)),
		common.K("memory", fmt.Sprintf("%dGi", memGiPerPod)),
		common.K("google.com/tpu", strconv.Itoa(tpuPerPod)),
	)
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
				common.K("spec", common.Obj(
					common.K("restartPolicy", "Never"),
					common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
					common.K("containers", []common.OrderedObj{
						common.Obj(
							common.K("name", "worker"),
							common.K("image", depPauseImage),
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
	wfEv := common.Obj(
		common.K("timestamp", fmtTS(o.arrivalOffsetSec)),
		common.K("eventType", "New"),
		common.K("workloadState", "NotAdmitted"),
		common.K("payload", common.Obj(
			common.K("objectKind", "Job"),
			common.K("name", o.name),
			common.K("namespace", defaultNS),
			common.K("creationTime", fmtTS(o.arrivalOffsetSec)),
			common.K("localQueueName", o.localQueue),
			common.K("object", jobObj),
		)),
	)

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
				common.K("resourceUsage", common.Obj(
					common.K("cpu", strconv.Itoa(cpuPerPod*parallelism)),
					common.K("memory", fmt.Sprintf("%dGi", memGiPerPod*parallelism)),
					common.K("google.com/tpu", strconv.Itoa(tpuPerPod*parallelism)),
				)),
			),
		}
		execEvs = append(execEvs,
			common.Obj(
				common.K("timestamp", fmtTS(*o.admittedOffsetSec)),
				common.K("eventType", "Admitted"),
				common.K("workloadState", "Admitted"),
				common.K("payload", common.Obj(
					common.K("workloadName", wlName),
					common.K("namespace", defaultNS),
					common.K("ownerKind", "Job"),
					common.K("ownerName", o.name),
					common.K("ownerAPIVersion", "batch/v1"),
					common.K("localQueueName", o.localQueue),
					common.K("clusterQueueName", o.clusterQueue),
					common.K("priorityClassName", o.priorityClass),
					common.K("priority", o.priorityValue),
					common.K("podSetAssignments", psa),
					common.K("creationTime", fmtTS(o.arrivalOffsetSec)),
					common.K("admittedTime", fmtTS(*o.admittedOffsetSec)),
					common.K("preempted", false),
					common.K("preemptionCount", 0),
					common.K("interruptionCount", 0),
					common.K("reason", "Admitted"),
				)),
			),
			common.Obj(
				common.K("timestamp", fmtTS(endOff)),
				common.K("eventType", "FullExecution"),
				common.K("workloadState", "Admitted"),
				common.K("payload", common.Obj(
					common.K("executionType", "Full"),
					common.K("workloadName", wlName),
					common.K("namespace", defaultNS),
					common.K("ownerKind", "Job"),
					common.K("ownerName", o.name),
					common.K("ownerAPIVersion", "batch/v1"),
					common.K("localQueueName", o.localQueue),
					common.K("clusterQueueName", o.clusterQueue),
					common.K("priorityClassName", o.priorityClass),
					common.K("priority", o.priorityValue),
					common.K("podSetAssignments", psa),
					common.K("creationTime", fmtTS(o.arrivalOffsetSec)),
					common.K("admittedTime", fmtTS(*o.admittedOffsetSec)),
					common.K("endTime", fmtTS(endOff)),
					common.K("executionDurationSeconds", common.PyFloat(*o.durationSec)),
					common.K("executionDuration", fmt.Sprintf("%ds", int(*o.durationSec))),
					common.K("preempted", false),
					common.K("preemptionCount", 0),
					common.K("interruptionCount", 0),
					common.K("reason", "Succeeded"),
				)),
			),
		)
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
	podEv := common.Obj(
		common.K("timestamp", fmtTS(0.0)),
		common.K("eventType", "New"),
		common.K("payload", common.Obj(
			common.K("apiVersion", "v1"),
			common.K("kind", "Pod"),
			common.K("name", podName),
			common.K("namespace", defaultNS),
			common.K("placement", o.placementNode),
			common.K("resourceRequest", common.Obj(
				common.K("cpu", strconv.Itoa(cpuPerPod)),
				common.K("memory", fmt.Sprintf("%dGi", memGiPerPod)),
				common.K("google.com/tpu", strconv.Itoa(tpuPerPod)),
			)),
			common.K("schedulingTime", fmtTS(0.0)),
			common.K("firstNoticeTime", fmtTS(0.0)),
			common.K("workloadName", wlName),
			common.K("ownerKind", "Deployment"),
			common.K("ownerName", o.deployName),
			common.K("podSetName", "main"),
		)),
	)
	psa := []common.OrderedObj{
		common.Obj(
			common.K("name", "main"),
			common.K("count", 1),
			common.K("flavors", common.Obj(
				common.K("cpu", defaultFlavor),
				common.K("memory", defaultFlavor),
				common.K("google.com/tpu", defaultFlavor),
			)),
			common.K("resourceUsage", common.Obj(
				common.K("cpu", strconv.Itoa(cpuPerPod)),
				common.K("memory", fmt.Sprintf("%dGi", memGiPerPod)),
				common.K("google.com/tpu", strconv.Itoa(tpuPerPod)),
			)),
		),
	}
	execEvs := []common.OrderedObj{
		common.Obj(
			common.K("timestamp", fmtTS(0.0)),
			common.K("eventType", "Admitted"),
			common.K("workloadState", "Admitted"),
			common.K("payload", common.Obj(
				common.K("workloadName", wlName),
				common.K("namespace", defaultNS),
				common.K("ownerKind", "Deployment"),
				common.K("ownerName", o.deployName),
				common.K("ownerAPIVersion", "apps/v1"),
				common.K("localQueueName", o.localQueue),
				common.K("clusterQueueName", o.clusterQueue),
				common.K("priorityClassName", o.priorityClass),
				common.K("priority", o.priorityValue),
				common.K("podSetAssignments", psa),
				common.K("creationTime", fmtTS(0.0)),
				common.K("admittedTime", fmtTS(0.0)),
				common.K("preempted", false),
				common.K("preemptionCount", 0),
				common.K("interruptionCount", 0),
				common.K("reason", "Admitted"),
			)),
		),
		common.Obj(
			common.K("timestamp", fmtTS(scrapeEndSec)),
			common.K("eventType", "PartialExecution"),
			common.K("workloadState", "Admitted"),
			common.K("payload", common.Obj(
				common.K("executionType", "Partial"),
				common.K("workloadName", wlName),
				common.K("namespace", defaultNS),
				common.K("ownerKind", "Deployment"),
				common.K("ownerName", o.deployName),
				common.K("ownerAPIVersion", "apps/v1"),
				common.K("localQueueName", o.localQueue),
				common.K("clusterQueueName", o.clusterQueue),
				common.K("priorityClassName", o.priorityClass),
				common.K("priority", o.priorityValue),
				common.K("podSetAssignments", psa),
				common.K("creationTime", fmtTS(0.0)),
				common.K("admittedTime", fmtTS(0.0)),
				common.K("endTime", fmtTS(scrapeEndSec)),
				common.K("executionDurationSeconds", common.PyFloat(scrapeEndSec)),
				common.K("executionDuration", fmt.Sprintf("%ds", int(scrapeEndSec))),
				common.K("preempted", false),
				common.K("preemptionCount", 0),
				common.K("interruptionReason", "ScrapeEnded"),
				common.K("interruptionCount", 1),
				common.K("reason", "ScrapeEnded"),
			)),
		),
	}
	return podEv, execEvs
}

func makeDep4NodeInfra(cqName, lqName string, tpuQuota int, withinCQ string, extraPCs []prioPair) []common.OrderedObj {
	if withinCQ == "" {
		withinCQ = "Never"
	}
	var inf []common.OrderedObj
	for i := 0; i < 4; i++ {
		inf = append(inf, makeInfraEvent(makeKueueConfigNode(i)))
	}
	inf = append(inf,
		makeInfraEvent(makeNamespace(defaultNS)),
		makeInfraEvent(makeFlavor(defaultFlavor, "")),
		makeInfraEvent(makePriorityClass("p-std", 100)),
	)
	for _, pc := range extraPCs {
		inf = append(inf, makeInfraEvent(makePriorityClass(pc.name, pc.value)))
	}
	inf = append(inf,
		makeInfraEvent(makeClusterQueue(cqName, cqOpts{
			tpuQuota:   tpuQuota,
			cpuQuota:   common.IntPtr(64),
			memGiQuota: common.IntPtr(256),
			withinCQ:   withinCQ,
		})),
		makeInfraEvent(makeLocalQueue(lqName, cqName, defaultNS)),
	)
	return inf
}
