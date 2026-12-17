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

	reqs := common.MakeResourceMap(o.cpuPerPod, o.memGiPerPod, o.tpuPerPod)
	accelSel := common.Obj(common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel))

	var initContainers []common.OrderedObj
	if o.initContainerTPU != nil {
		initReqs := common.MakeResourceMap(o.cpuPerPod, o.memGiPerPod, 0)
		initReqs.Set("google.com/tpu", strconv.Itoa(*o.initContainerTPU))
		initContainers = []common.OrderedObj{common.MakePauseContainer("tpu-init-warmup", initReqs)}
	}

	var rcName string
	var overhead common.OrderedObj
	if o.podOverheadCPU != nil {
		rcName = "st-overhead-rc"
		overhead = common.Obj(common.K("cpu", strconv.Itoa(*o.podOverheadCPU)))
	}

	podSpec := common.MakeKWOKPodSpec(common.PodSpecOptions{
		RestartPolicy:    "Never",
		NodeSelector:     accelSel,
		Resources:        reqs,
		InitContainers:   initContainers,
		RuntimeClassName: rcName,
		Overhead:         overhead,
	})

	var replicatedJobs []common.OrderedObj
	if o.extraCoordinatorRole {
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
						common.K("spec", common.MakeKWOKPodSpec(common.PodSpecOptions{
							RestartPolicy: "Never",
							NodeSelector:  accelSel,
							ContainerName: "coordinator",
							Resources:     common.MakeResourceMap(4, 8, 0),
						})),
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

	wfEvent := common.MakeWorkflowEvent(tsCreate, "New", "NotAdmitted", jsObj)
	execEvents := common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
		WorkloadName:           wlName,
		Namespace:              ns,
		OwnerKind:              "JobSet",
		OwnerName:              o.name,
		OwnerAPIVersion:        "jobset.x-k8s.io/v1alpha2",
		LocalQueueName:         o.lq,
		ClusterQueueName:       o.cq,
		CreationTime:           tsCreate,
		AdmittedTime:           tsCreate,
		EndTime:                tsEnd,
		DurationSec:            o.durationSec,
		DurationStr:            fmt.Sprintf("%ds", pyRoundInt(o.durationSec)),
		IncludePreemptedReason: true,
		AdmittedMessage:        "The workload is admitted",
		CompletedMessage:       "jobset completed successfully",
	})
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

	wfEvent := common.MakeWorkflowEvent(tStart, "New", "Admitted", jsObj)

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
		common.MakeExecEvent(tStart, "Admitted", "Admitted", admPayload),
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
		execEvents = append(execEvents, common.MakeExecEvent(tEnd, "FullExecution", "Admitted", fullPayload))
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

		delTS := ""
		if !o.isInfinite {
			delTS = fmtTS(o.remainingSec)
		}
		appendPod := func(pName, plc string, reqs common.OrderedObj, roleName string, isTAS bool) {
			podOpts := common.T0PodInfraOptions{
				EventTS:         tStart,
				Name:            pName,
				Namespace:       ns,
				Placement:       plc,
				ResourceRequest: reqs,
				DeleteTS:        delTS,
			}
			if podMode == "enriched" {
				podOpts.WorkloadName = wlName
				podOpts.OwnerKind = "JobSet"
				podOpts.OwnerName = o.name
				podOpts.PodSetName = roleName
				podOpts.IsTAS = isTAS
			}
			infraPodEvents = append(infraPodEvents, common.MakeT0PodInfraEvents(podOpts)...)
		}

		if o.extraCoordinator {
			cNode := o.coordNodeName
			if cNode == "" {
				cNode = placements[0]
			}
			appendPod(pPrefix+"-coord-0", cNode, common.MakeResourceMap(4, 8, 0), "coord", false)
		}

		wReqs := common.MakeResourceMap(cpuPerPod, memGiPerPod, tpuPerPod)
		for idxP, plc := range placements {
			appendPod(fmt.Sprintf("%s-w-%d", pPrefix, idxP), plc, wReqs, "w", o.tasLevel != "")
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
	delTS := ""
	if o.remainingSec != nil {
		delTS = fmtTS(*o.remainingSec)
	}
	return common.MakeT0PodInfraEvents(common.T0PodInfraOptions{
		EventTS:         fmtTS(0.0),
		Name:            o.podName,
		Namespace:       ns,
		Placement:       o.nodeName,
		ResourceRequest: common.MakeResourceMap(cpuReq, memGiReq, tpuReq),
		DeleteTS:        delTS,
	})
}
