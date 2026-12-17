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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

func shortSHA256Hex5(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:5]
}

func pyRoundInt(v float64) int {
	return int(math.RoundToEven(v))
}

type jobSetBuildOpts struct {
	name                 string
	tsCreate             string
	durationSec          float64
	localQueue           string
	numPods              int
	tpuPerPod            int
	cpuPerPod            int
	memGiPerPod          int
	priorityClass        string
	namespace            string
	tasRequiredLevel     string
	initContainerTPU     *int
	podOverheadCPU       *int
	extraCoordinatorRole bool
	suspend              bool
}

func buildJobSetObject(o jobSetBuildOpts) common.OrderedObj {
	ns := o.namespace
	if ns == "" {
		ns = defaultNS
	}
	labels := common.Obj(
		common.K("kueue.x-k8s.io/queue-name", o.localQueue),
	)
	if o.priorityClass != "" {
		labels.Set("kueue.x-k8s.io/priority-class", o.priorityClass)
	}

	durStr := strconv.Itoa(pyRoundInt(o.durationSec))
	podAnnotations := common.Obj(
		common.K("kueue-optimizer.gke.io/pod-execution-time-seconds", durStr),
	)
	if o.tasRequiredLevel != "" {
		podAnnotations.Set("kueue.x-k8s.io/podset-required-topology", o.tasRequiredLevel)
	}

	reqs := common.Obj(
		common.K("cpu", strconv.Itoa(o.cpuPerPod)),
		common.K("memory", fmt.Sprintf("%dGi", o.memGiPerPod)),
	)
	if o.tpuPerPod > 0 {
		reqs.Set("google.com/tpu", strconv.Itoa(o.tpuPerPod))
	}

	podSpec := common.Obj(
		common.K("restartPolicy", "Never"),
		common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
		common.K("nodeSelector", common.Obj(
			common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel),
		)),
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
	)

	if o.initContainerTPU != nil {
		initReqs := common.Obj(
			common.K("cpu", strconv.Itoa(o.cpuPerPod)),
			common.K("memory", fmt.Sprintf("%dGi", o.memGiPerPod)),
			common.K("google.com/tpu", strconv.Itoa(*o.initContainerTPU)),
		)
		podSpec.Set("initContainers", []common.OrderedObj{
			common.Obj(
				common.K("name", "tpu-init-warmup"),
				common.K("image", "registry.k8s.io/pause:3.10"),
				common.K("resources", common.Obj(
					common.K("requests", initReqs.Clone()),
					common.K("limits", initReqs.Clone()),
				)),
			),
		})
	}

	if o.podOverheadCPU != nil {
		podSpec.Set("runtimeClassName", "st-overhead-rc")
		podSpec.Set("overhead", common.Obj(common.K("cpu", strconv.Itoa(*o.podOverheadCPU))))
	}

	var replicatedJobs []common.OrderedObj
	if o.extraCoordinatorRole {
		coordReqs := common.Obj(
			common.K("cpu", "4"),
			common.K("memory", "8Gi"),
		)
		coordAnns := common.Obj(
			common.K("kueue-optimizer.gke.io/pod-execution-time-seconds", durStr),
		)
		replicatedJobs = append(replicatedJobs, common.Obj(
			common.K("name", "coord"),
			common.K("replicas", 1),
			common.K("template", common.Obj(
				common.K("metadata", common.Obj()),
				common.K("spec", common.Obj(
					common.K("parallelism", 1),
					common.K("completions", 1),
					common.K("backoffLimit", 0),
					common.K("template", common.Obj(
						common.K("metadata", common.Obj(common.K("annotations", coordAnns.Clone()))),
						common.K("spec", common.Obj(
							common.K("restartPolicy", "Never"),
							common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
							common.K("nodeSelector", common.Obj(
								common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel),
							)),
							common.K("containers", []common.OrderedObj{
								common.Obj(
									common.K("name", "coordinator"),
									common.K("image", "registry.k8s.io/pause:3.10"),
									common.K("resources", common.Obj(
										common.K("requests", coordReqs.Clone()),
										common.K("limits", coordReqs.Clone()),
									)),
								),
							}),
						)),
					)),
				)),
			)),
		))
	}

	replicatedJobs = append(replicatedJobs, common.Obj(
		common.K("name", "w"),
		common.K("replicas", 1),
		common.K("template", common.Obj(
			common.K("metadata", common.Obj(common.K("annotations", podAnnotations.Clone()))),
			common.K("spec", common.Obj(
				common.K("parallelism", o.numPods),
				common.K("completions", o.numPods),
				common.K("backoffLimit", 0),
				common.K("template", common.Obj(
					common.K("metadata", common.Obj(common.K("annotations", podAnnotations.Clone()))),
					common.K("spec", podSpec),
				)),
			)),
		)),
	))

	return common.Obj(
		common.K("apiVersion", "jobset.x-k8s.io/v1alpha2"),
		common.K("kind", "JobSet"),
		common.K("metadata", common.Obj(
			common.K("name", o.name),
			common.K("namespace", ns),
			common.K("uid", common.DetUID(fmt.Sprintf("js:%s/%s", ns, o.name))),
			common.K("creationTimestamp", o.tsCreate),
			common.K("labels", labels),
			common.K("annotations", podAnnotations.Clone()),
		)),
		common.K("spec", common.Obj(
			common.K("suspend", o.suspend),
			common.K("replicatedJobs", replicatedJobs),
		)),
	)
}

type jobOpts struct {
	name             string
	arrivalSec       float64
	durationSec      float64
	lq               string
	cq               string
	numPods          int
	tpuPerPod        *int
	cpuPerPod        int
	memGiPerPod      int
	prio             string
	namespace        string
	tasLevel         string
	initTPU          *int
	overheadCPU      *int
	extraCoordinator bool
}

func makeJobSetAndExecEvents(o jobOpts) (common.OrderedObj, []common.OrderedObj) {
	ns := o.namespace
	if ns == "" {
		ns = defaultNS
	}
	numPods := o.numPods
	if numPods <= 0 {
		numPods = 1
	}
	tpuPerPod := 4
	if o.tpuPerPod != nil {
		tpuPerPod = *o.tpuPerPod
	}
	cpuPerPod := o.cpuPerPod
	if cpuPerPod <= 0 {
		cpuPerPod = 4
	}
	memGiPerPod := o.memGiPerPod
	if memGiPerPod <= 0 {
		memGiPerPod = 16
	}

	tsCreate := fmtTS(o.arrivalSec)
	tsEnd := fmtTS(o.arrivalSec + o.durationSec)
	wlHash := shortSHA256Hex5(ns + "/" + o.name)
	wlName := fmt.Sprintf("jobset-%s-%s", o.name, wlHash)

	jsObj := buildJobSetObject(jobSetBuildOpts{
		name:                 o.name,
		tsCreate:             tsCreate,
		durationSec:          o.durationSec,
		localQueue:           o.lq,
		numPods:              numPods,
		tpuPerPod:            tpuPerPod,
		cpuPerPod:            cpuPerPod,
		memGiPerPod:          memGiPerPod,
		priorityClass:        o.prio,
		namespace:            ns,
		tasRequiredLevel:     o.tasLevel,
		initContainerTPU:     o.initTPU,
		podOverheadCPU:       o.overheadCPU,
		extraCoordinatorRole: o.extraCoordinator,
		suspend:              true,
	})

	wfEvent := common.Obj(
		common.K("timestamp", tsCreate),
		common.K("eventType", "New"),
		common.K("workloadState", "NotAdmitted"),
		common.K("payload", common.Obj(
			common.K("objectKind", "JobSet"),
			common.K("name", o.name),
			common.K("namespace", ns),
			common.K("creationTime", tsCreate),
			common.K("localQueueName", o.lq),
			common.K("object", jsObj),
		)),
	)

	execEvents := []common.OrderedObj{
		common.Obj(
			common.K("timestamp", tsCreate),
			common.K("eventType", "Admitted"),
			common.K("workloadState", "Admitted"),
			common.K("payload", common.Obj(
				common.K("workloadName", wlName),
				common.K("namespace", ns),
				common.K("ownerKind", "JobSet"),
				common.K("ownerName", o.name),
				common.K("ownerAPIVersion", "jobset.x-k8s.io/v1alpha2"),
				common.K("localQueueName", o.lq),
				common.K("clusterQueueName", o.cq),
				common.K("creationTime", tsCreate),
				common.K("admittedTime", tsCreate),
				common.K("preempted", false),
				common.K("reason", "Admitted"),
				common.K("message", "The workload is admitted"),
			)),
		),
		common.Obj(
			common.K("timestamp", tsEnd),
			common.K("eventType", "FullExecution"),
			common.K("workloadState", "Admitted"),
			common.K("payload", common.Obj(
				common.K("executionType", "Full"),
				common.K("workloadName", wlName),
				common.K("namespace", ns),
				common.K("ownerKind", "JobSet"),
				common.K("ownerName", o.name),
				common.K("ownerAPIVersion", "jobset.x-k8s.io/v1alpha2"),
				common.K("localQueueName", o.lq),
				common.K("clusterQueueName", o.cq),
				common.K("creationTime", tsCreate),
				common.K("admittedTime", tsCreate),
				common.K("endTime", tsEnd),
				common.K("executionDurationSeconds", common.PyFloat(o.durationSec)),
				common.K("executionDuration", fmt.Sprintf("%ds", pyRoundInt(o.durationSec))),
				common.K("preempted", false),
				common.K("reason", "Succeeded"),
				common.K("message", "jobset completed successfully"),
			)),
		),
	}
	return wfEvent, execEvents
}

func addJob(wfList, exList *[]common.OrderedObj, o jobOpts) {
	wfEv, exEvs := makeJobSetAndExecEvents(o)
	*wfList = append(*wfList, wfEv)
	*exList = append(*exList, exEvs...)
}

type t0JobOpts struct {
	name             string
	remainingSec     float64
	lq               string
	cq               string
	nodeNames        []string
	coordNodeName    string
	numPods          int
	tpuPerPod        *int
	cpuPerPod        int
	memGiPerPod      int
	prio             string
	prioVal          *int
	namespace        string
	tasLevel         string
	extraCoordinator bool
	isInfinite       bool
	fullDurationSec  *float64
	podMode          string
	podNamePrefix    string
}

func makeT0AdmittedJobSetEvents(o t0JobOpts) ([]common.OrderedObj, common.OrderedObj, []common.OrderedObj) {
	ns := o.namespace
	if ns == "" {
		ns = defaultNS
	}
	numPods := o.numPods
	if numPods <= 0 {
		numPods = 1
	}
	tpuPerPod := 4
	if o.tpuPerPod != nil {
		tpuPerPod = *o.tpuPerPod
	}
	cpuPerPod := o.cpuPerPod
	if cpuPerPod <= 0 {
		cpuPerPod = 4
	}
	memGiPerPod := o.memGiPerPod
	if memGiPerPod <= 0 {
		memGiPerPod = 16
	}
	podMode := o.podMode
	if podMode == "" {
		podMode = "enriched"
	}

	tStart := fmtTS(0.0)
	effFullDur := o.remainingSec
	if o.fullDurationSec != nil {
		effFullDur = *o.fullDurationSec
	}
	wlHash := shortSHA256Hex5(ns + "/" + o.name)
	truncName := o.name
	if len(truncName) > 45 {
		truncName = truncName[:45]
	}
	wlName := fmt.Sprintf("jobset-%s-%s", truncName, wlHash)

	jsObj := buildJobSetObject(jobSetBuildOpts{
		name:                 o.name,
		tsCreate:             tStart,
		durationSec:          effFullDur,
		localQueue:           o.lq,
		numPods:              numPods,
		tpuPerPod:            tpuPerPod,
		cpuPerPod:            cpuPerPod,
		memGiPerPod:          memGiPerPod,
		priorityClass:        o.prio,
		namespace:            ns,
		tasRequiredLevel:     o.tasLevel,
		extraCoordinatorRole: o.extraCoordinator,
		suspend:              false,
	})

	wfEvent := common.Obj(
		common.K("timestamp", tStart),
		common.K("eventType", "New"),
		common.K("workloadState", "Admitted"),
		common.K("payload", common.Obj(
			common.K("objectKind", "JobSet"),
			common.K("name", o.name),
			common.K("namespace", ns),
			common.K("creationTime", tStart),
			common.K("localQueueName", o.lq),
			common.K("object", jsObj),
		)),
	)

	admPayload := common.Obj(
		common.K("workloadName", wlName),
		common.K("namespace", ns),
		common.K("ownerKind", "JobSet"),
		common.K("ownerName", o.name),
		common.K("ownerAPIVersion", "jobset.x-k8s.io/v1alpha2"),
		common.K("localQueueName", o.lq),
		common.K("clusterQueueName", o.cq),
		common.K("creationTime", tStart),
		common.K("admittedTime", tStart),
		common.K("preempted", false),
		common.K("reason", "Admitted"),
		common.K("message", "Already running at scrape start t0"),
	)
	if o.prio != "" {
		admPayload.Set("priorityClassName", o.prio)
	}
	if o.prioVal != nil {
		admPayload.Set("priority", *o.prioVal)
	}

	execEvents := []common.OrderedObj{
		common.Obj(
			common.K("timestamp", tStart),
			common.K("eventType", "Admitted"),
			common.K("workloadState", "Admitted"),
			common.K("payload", admPayload),
		),
	}
	if !o.isInfinite {
		tEnd := fmtTS(o.remainingSec)
		fullPayload := admPayload.Clone()
		fullPayload.Merge(common.Obj(
			common.K("executionType", "Full"),
			common.K("endTime", tEnd),
			common.K("executionDurationSeconds", common.PyFloat(effFullDur)),
			common.K("executionDuration", fmt.Sprintf("%ds", pyRoundInt(effFullDur))),
			common.K("reason", "Succeeded"),
			common.K("message", "t0 workload completed"),
		))
		execEvents = append(execEvents, common.Obj(
			common.K("timestamp", tEnd),
			common.K("eventType", "FullExecution"),
			common.K("workloadState", "Admitted"),
			common.K("payload", fullPayload),
		))
	}

	var infraPodEvents []common.OrderedObj
	if podMode != "none" {
		placements := make([]string, len(o.nodeNames))
		copy(placements, o.nodeNames)
		if len(placements) == 0 {
			placements = make([]string, numPods)
			for i := 0; i < numPods; i++ {
				placements[i] = fmt.Sprintf("st-node-%02d", i)
			}
		}
		if len(placements) != numPods {
			panic(fmt.Sprintf("%s: expected %d placements, got %d", o.name, numPods, len(placements)))
		}
		pPrefix := o.podNamePrefix
		if pPrefix == "" {
			pPrefix = o.name
		}

		appendPod := func(pName, plc string, reqs common.OrderedObj, roleName string, isTAS bool) {
			newPl := common.Obj(
				common.K("apiVersion", "v1"),
				common.K("kind", "Pod"),
				common.K("name", pName),
				common.K("namespace", ns),
				common.K("placement", plc),
				common.K("schedulingTime", tStart),
				common.K("firstNoticeTime", tStart),
				common.K("resourceRequest", reqs.Clone()),
			)
			if podMode == "enriched" {
				newPl.Set("workloadName", wlName)
				newPl.Set("ownerKind", "JobSet")
				newPl.Set("ownerName", o.name)
				newPl.Set("podSetName", roleName)
				if isTAS {
					newPl.Set("isTAS", true)
				}
			}
			infraPodEvents = append(infraPodEvents, common.Obj(
				common.K("timestamp", tStart),
				common.K("eventType", "New"),
				common.K("payload", newPl),
			))
			if !o.isInfinite {
				tDel := fmtTS(o.remainingSec)
				infraPodEvents = append(infraPodEvents, common.Obj(
					common.K("timestamp", tDel),
					common.K("eventType", "Deleted"),
					common.K("payload", common.Obj(
						common.K("apiVersion", "v1"),
						common.K("kind", "Pod"),
						common.K("name", pName),
						common.K("namespace", ns),
						common.K("deletionTime", tDel),
					)),
				))
			}
		}

		if o.extraCoordinator {
			cNode := o.coordNodeName
			if cNode == "" {
				cNode = placements[0]
			}
			appendPod(
				pPrefix+"-coord-0",
				cNode,
				common.Obj(common.K("cpu", "4"), common.K("memory", "8Gi")),
				"coord",
				false,
			)
		}

		wReqs := common.Obj(
			common.K("cpu", strconv.Itoa(cpuPerPod)),
			common.K("memory", fmt.Sprintf("%dGi", memGiPerPod)),
		)
		if tpuPerPod > 0 {
			wReqs.Set("google.com/tpu", strconv.Itoa(tpuPerPod))
		}
		for idxP, plc := range placements {
			appendPod(
				fmt.Sprintf("%s-w-%d", pPrefix, idxP),
				plc,
				wReqs,
				"w",
				o.tasLevel != "",
			)
		}
	}

	return infraPodEvents, wfEvent, execEvents
}

func addT0Job(infList, wfList, exList *[]common.OrderedObj, o t0JobOpts) {
	pEvs, wfEv, exEvs := makeT0AdmittedJobSetEvents(o)
	*infList = append(*infList, pEvs...)
	*wfList = append(*wfList, wfEv)
	*exList = append(*exList, exEvs...)
}

type initialPodOpts struct {
	podName      string
	nodeName     string
	remainingSec *float64
	tpuReq       *int
	cpuReq       int
	memGiReq     int
	namespace    string
}

func makeInitialPodEvents(o initialPodOpts) []common.OrderedObj {
	tpuReq := 4
	if o.tpuReq != nil {
		tpuReq = *o.tpuReq
	}
	cpuReq := o.cpuReq
	if cpuReq <= 0 {
		cpuReq = 4
	}
	memGiReq := o.memGiReq
	if memGiReq <= 0 {
		memGiReq = 16
	}
	ns := o.namespace
	if ns == "" {
		ns = "legacy-preexisting"
	}

	tStart := fmtTS(0.0)
	reqs := common.Obj(
		common.K("cpu", strconv.Itoa(cpuReq)),
		common.K("memory", fmt.Sprintf("%dGi", memGiReq)),
	)
	if tpuReq > 0 {
		reqs.Set("google.com/tpu", strconv.Itoa(tpuReq))
	}
	evs := []common.OrderedObj{
		common.Obj(
			common.K("timestamp", tStart),
			common.K("eventType", "New"),
			common.K("payload", common.Obj(
				common.K("apiVersion", "v1"),
				common.K("kind", "Pod"),
				common.K("name", o.podName),
				common.K("namespace", ns),
				common.K("placement", o.nodeName),
				common.K("schedulingTime", tStart),
				common.K("firstNoticeTime", tStart),
				common.K("resourceRequest", reqs),
			)),
		),
	}
	if o.remainingSec != nil {
		tDel := fmtTS(*o.remainingSec)
		evs = append(evs, common.Obj(
			common.K("timestamp", tDel),
			common.K("eventType", "Deleted"),
			common.K("payload", common.Obj(
				common.K("apiVersion", "v1"),
				common.K("kind", "Pod"),
				common.K("name", o.podName),
				common.K("namespace", ns),
				common.K("deletionTime", tDel),
			)),
		))
	}
	return evs
}
