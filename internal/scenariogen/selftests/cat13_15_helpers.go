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
	"math"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

// pyFloatStr formats a float matching Python's str(float(v)) (retaining ".0" for
// integral values) for true-execution-time-seconds and missing-duration-multiplier annotations.
func pyFloatStr(v float64) string {
	s := strconv.FormatFloat(v, 'g', -1, 64)
	if !strings.ContainsAny(s, ".eE") {
		s += ".0"
	}
	return s
}

func fmtDurG(v float64) string {
	return common.PyFormatG(v) + "s"
}

type fpNodeOpts struct {
	tpuPerNode    int
	cpuPerNode    int
	memGiPerNode  int
	podsPerNode   int
	withTopology  bool
	rackOverride  *int
	readyStatus   string
	unschedulable bool
	extraTaints   []common.OrderedObj
}

func makeTASOrPlainNode(idx int, o fpNodeOpts) common.OrderedObj {
	tpu := o.tpuPerNode
	if tpu <= 0 {
		tpu = 4
	}
	cpu := o.cpuPerNode
	if cpu <= 0 {
		cpu = 16
	}
	memGi := o.memGiPerNode
	if memGi <= 0 {
		memGi = 64
	}
	pods := o.podsPerNode
	if pods <= 0 {
		pods = 110
	}
	readyStatus := o.readyStatus
	if readyStatus == "" {
		readyStatus = "True"
	}

	nodeName := fmt.Sprintf("st-node-%02d", idx)
	cubeIdx := 0
	localIdx := idx % 16
	blockIdx := 0
	rackID := localIdx / 4
	if o.rackOverride != nil {
		rackID = *o.rackOverride
	}
	labels := common.KWOKBaseNodeLabels(nodeName)
	labels.Set("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel)
	if o.withTopology {
		labels.Merge(common.TASTopologyLabels(
			fmt.Sprintf("st-block-%02d", blockIdx),
			fmt.Sprintf("b%02d-c%02d", blockIdx, cubeIdx),
			rackID/2, rackID, localIdx/2, idx,
		))
	}
	return common.MakeKWOKNode(common.KWOKNodeOptions{
		Name:          nodeName,
		UID:           common.DetUID("node:" + nodeName),
		Labels:        labels,
		CPU:           cpu,
		MemGi:         memGi,
		Pods:          pods,
		AccelCount:    common.IntPtr(tpu),
		ReadyStatus:   readyStatus,
		Unschedulable: o.unschedulable,
		ExtraTaints:   o.extraTaints,
	})
}

type partialSlice struct {
	admSec    float64
	endSec    float64
	intReason string
	isPreempt bool
}

type fpWorkOpts struct {
	name              string
	arrivalSec        float64
	admittedSec       *float64
	durationSec       float64
	lqName            string
	cqName            string
	numPods           int
	tpuPerPod         int
	cpuPerPod         int
	memGiPerPod       int
	priorityClass     string
	tasRequiredLevel  string
	backoffLimit      *int
	indexed           *bool
	startupDelaySec   *float64
	neverReady        bool
	recordFull        *bool
	partialSlices     []partialSlice
	trueDurationSec   *float64
	missingMultiplier *float64
	unhealthyNodes    []string
}

func makeFPExecEvents(
	basePl common.OrderedObj,
	admSec, durationSec float64,
	recordFull bool,
	partialSlices []partialSlice,
) []common.OrderedObj {
	var execEvs []common.OrderedObj
	preemptCnt := 0
	intCnt := 0
	for _, sl := range partialSlices {
		admPl := basePl.Clone()
		admPl.Merge(common.Obj(
			common.K("admittedTime", fmtTS(sl.admSec)),
			common.K("preempted", false),
			common.K("preemptionCount", preemptCnt),
			common.K("interruptionCount", intCnt),
			common.K("reason", "Admitted"),
		))
		execEvs = append(execEvs, common.MakeExecEvent(fmtTS(sl.admSec), "Admitted", "Admitted", admPl))
		intCnt++
		if sl.isPreempt {
			preemptCnt++
		}
		pDur := math.Max(0.0, sl.endSec-sl.admSec)
		wlState := "NotAdmitted"
		if sl.intReason == "ScrapeEnded" {
			wlState = "Admitted"
		}
		partPl := basePl.Clone()
		partPl.Merge(common.Obj(
			common.K("executionType", "Partial"),
			common.K("admittedTime", fmtTS(sl.admSec)),
			common.K("endTime", fmtTS(sl.endSec)),
			common.K("executionDurationSeconds", common.PyFloat(pDur)),
			common.K("executionDuration", fmtDurG(pDur)),
			common.K("preempted", sl.isPreempt),
			common.K("preemptionCount", preemptCnt),
			common.K("interruptionReason", sl.intReason),
			common.K("interruptionCount", intCnt),
			common.K("reason", sl.intReason),
		))
		execEvs = append(execEvs, common.MakeExecEvent(fmtTS(sl.endSec), "PartialExecution", wlState, partPl))
	}

	if recordFull {
		admTS := fmtTS(admSec)
		endTS := fmtTS(admSec + durationSec)
		admPl := basePl.Clone()
		admPl.Merge(common.Obj(
			common.K("admittedTime", admTS),
			common.K("preempted", false),
			common.K("preemptionCount", preemptCnt),
			common.K("interruptionCount", intCnt),
			common.K("reason", "Admitted"),
		))
		fullPl := basePl.Clone()
		fullPl.Merge(common.Obj(
			common.K("executionType", "Full"),
			common.K("admittedTime", admTS),
			common.K("endTime", endTS),
			common.K("executionDurationSeconds", common.PyFloat(durationSec)),
			common.K("executionDuration", fmtDurG(durationSec)),
			common.K("preempted", false),
			common.K("preemptionCount", preemptCnt),
			common.K("interruptionCount", intCnt),
			common.K("reason", "Succeeded"),
		))
		execEvs = append(execEvs,
			common.MakeExecEvent(admTS, "Admitted", "Admitted", admPl),
			common.MakeExecEvent(endTS, "FullExecution", "Admitted", fullPl),
		)
	}
	return execEvs
}

func makeFPWorkloadAndExecEvents(isJobSet bool, o fpWorkOpts) (common.OrderedObj, []common.OrderedObj) {
	numPods := o.numPods
	if numPods <= 0 {
		numPods = 1
	}
	tpuPerPod := o.tpuPerPod
	if tpuPerPod <= 0 {
		tpuPerPod = 4
	}
	cpuPerPod := o.cpuPerPod
	if cpuPerPod <= 0 {
		cpuPerPod = 8
	}
	memGiPerPod := o.memGiPerPod
	if memGiPerPod <= 0 {
		memGiPerPod = 32
	}
	backoffLimit := 4
	if isJobSet {
		backoffLimit = 0
	}
	if o.backoffLimit != nil {
		backoffLimit = *o.backoffLimit
	}
	indexed := true
	if o.indexed != nil {
		indexed = *o.indexed
	}
	recordFull := true
	if o.recordFull != nil {
		recordFull = *o.recordFull
	}

	createTS := fmtTS(o.arrivalSec)
	admSec := o.arrivalSec
	if o.admittedSec != nil {
		admSec = *o.admittedSec
	}

	labels := common.Obj(common.K("kueue.x-k8s.io/queue-name", o.lqName))
	if o.priorityClass != "" {
		labels.Set("kueue.x-k8s.io/priority-class", o.priorityClass)
	}
	topAnns := common.Obj()
	podAnns := common.Obj()
	if !isJobSet || recordFull {
		durStr := strconv.Itoa(pyRoundInt(o.durationSec))
		topAnns.Set("kueue-optimizer.gke.io/pod-execution-time-seconds", durStr)
		podAnns.Set("kueue-optimizer.gke.io/pod-execution-time-seconds", durStr)
	}
	if o.tasRequiredLevel != "" {
		podAnns.Set("kueue.x-k8s.io/podset-required-topology", o.tasRequiredLevel)
	}
	if o.startupDelaySec != nil && *o.startupDelaySec > 0 {
		sStr := strconv.Itoa(pyRoundInt(*o.startupDelaySec))
		topAnns.Set("kueue-optimizer.gke.io/pod-startup-delay-seconds", sStr)
		podAnns.Set("kueue-optimizer.gke.io/pod-startup-delay-seconds", sStr)
	}
	if o.neverReady {
		topAnns.Set("kueue-optimizer.gke.io/pod-never-ready", "true")
		podAnns.Set("kueue-optimizer.gke.io/pod-never-ready", "true")
	}
	if o.trueDurationSec != nil {
		topAnns.Set("kueue-optimizer.gke.io/true-execution-time-seconds", pyFloatStr(*o.trueDurationSec))
	}
	if o.missingMultiplier != nil {
		topAnns.Set("kueue-optimizer.gke.io/missing-duration-multiplier", pyFloatStr(*o.missingMultiplier))
	}

	podSpec := common.MakeKWOKPodSpec(common.PodSpecOptions{
		RestartPolicy: "Never",
		NodeSelector:  common.Obj(common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel)),
		Resources:     common.MakeResourceMap(cpuPerPod, memGiPerPod, tpuPerPod),
	})
	podTpl := common.Obj(
		common.K("metadata", common.Obj(common.K("annotations", podAnns))),
		common.K("spec", podSpec),
	)

	var workObj common.OrderedObj
	var wlName, ownerKind, ownerAPIVersion string
	if isJobSet {
		wlName = fmt.Sprintf("jobset-%s-wl", o.name)
		ownerKind = "JobSet"
		ownerAPIVersion = "jobset.x-k8s.io/v1alpha2"
		workObj = common.Obj(
			common.K("apiVersion", ownerAPIVersion),
			common.K("kind", ownerKind),
			common.K("metadata", common.Obj(
				common.K("name", o.name),
				common.K("namespace", defaultNS),
				common.K("uid", common.DetUID(fmt.Sprintf("js:%s/%s", defaultNS, o.name))),
				common.K("creationTimestamp", createTS),
				common.K("labels", labels),
				common.K("annotations", topAnns),
			)),
			common.K("spec", common.Obj(
				common.K("suspend", true),
				common.K("replicatedJobs", []common.OrderedObj{
					common.Obj(
						common.K("name", "workers"),
						common.K("replicas", 1),
						common.K("template", common.Obj(
							common.K("metadata", common.Obj()),
							common.K("spec", common.Obj(
								common.K("parallelism", numPods),
								common.K("completions", numPods),
								common.K("backoffLimit", backoffLimit),
								common.K("template", podTpl),
							)),
						)),
					),
				}),
			)),
		)
	} else {
		wlName = fmt.Sprintf("job-%s-wl", o.name)
		ownerKind = "Job"
		ownerAPIVersion = "batch/v1"
		compMode := "Indexed"
		if !indexed {
			compMode = "NonIndexed"
		}
		workObj = common.Obj(
			common.K("apiVersion", ownerAPIVersion),
			common.K("kind", ownerKind),
			common.K("metadata", common.Obj(
				common.K("name", o.name),
				common.K("namespace", defaultNS),
				common.K("uid", common.DetUID(fmt.Sprintf("job:%s/%s", defaultNS, o.name))),
				common.K("creationTimestamp", createTS),
				common.K("labels", labels),
				common.K("annotations", topAnns),
			)),
			common.K("spec", common.Obj(
				common.K("suspend", true),
				common.K("parallelism", numPods),
				common.K("completions", numPods),
				common.K("backoffLimit", backoffLimit),
				common.K("completionMode", compMode),
				common.K("template", podTpl),
			)),
		)
	}

	wfEv := common.MakeWorkflowEvent(createTS, "New", "NotAdmitted", workObj)
	basePl := common.Obj(
		common.K("workloadName", wlName),
		common.K("namespace", defaultNS),
		common.K("ownerKind", ownerKind),
		common.K("ownerName", o.name),
		common.K("ownerAPIVersion", ownerAPIVersion),
		common.K("localQueueName", o.lqName),
		common.K("clusterQueueName", o.cqName),
		common.K("creationTime", createTS),
	)
	if o.priorityClass != "" {
		basePl.Set("priorityClassName", o.priorityClass)
	}
	if len(o.unhealthyNodes) > 0 {
		un := make([]string, len(o.unhealthyNodes))
		copy(un, o.unhealthyNodes)
		basePl.Set("unhealthyNodes", un)
	}
	if o.trueDurationSec != nil {
		basePl.Set("trueDurationSeconds", common.PyFloat(*o.trueDurationSec))
	}
	if o.missingMultiplier != nil {
		basePl.Set("missingDurationMultiplier", common.PyFloat(*o.missingMultiplier))
	}

	return wfEv, makeFPExecEvents(basePl, admSec, o.durationSec, recordFull, o.partialSlices)
}

func makeFPBatchJobAndExecEvents(o fpWorkOpts) (common.OrderedObj, []common.OrderedObj) {
	return makeFPWorkloadAndExecEvents(false, o)
}

func makeFPJobSetPartialOrFullEvents(o fpWorkOpts) (common.OrderedObj, []common.OrderedObj) {
	return makeFPWorkloadAndExecEvents(true, o)
}

func makeFPBaseInfra(numNodes int, withTopology bool, pcs []prioPair) []common.OrderedObj {
	var evs []common.OrderedObj
	for idx := 0; idx < numNodes; idx++ {
		appendInfra(&evs, makeTASOrPlainNode(idx, fpNodeOpts{withTopology: withTopology}))
	}
	appendInfra(&evs, makeNamespace(defaultNS))
	topoName := ""
	if withTopology {
		topoName = defaultTopology
		appendInfra(&evs, makeTopology(defaultTopology))
	}
	appendInfra(&evs, makeFlavor(defaultFlavor, topoName))
	if len(pcs) == 0 {
		pcs = []prioPair{{"p-standard", 100}}
	}
	for _, pc := range pcs {
		appendInfra(&evs, makePriorityClass(pc.name, pc.value))
	}
	return evs
}

func stripT0PodExecAnnotationKeepEmpty(t0WF *common.OrderedObj) {
	pl, _ := t0WF.GetObj("payload")
	obj, _ := pl.GetObj("object")
	t0Obj := obj.DeepClone()

	if meta, ok := t0Obj.GetObj("metadata"); ok {
		if anns, ok := meta.GetObj("annotations"); ok {
			anns.Delete(podExecAnnotation)
			meta.Set("annotations", anns)
			t0Obj.Set("metadata", meta)
		}
	}
	if spec, ok := t0Obj.GetObj("spec"); ok {
		if rjsVal, ok := spec.Get("replicatedJobs"); ok {
			if rjs, ok := rjsVal.([]common.OrderedObj); ok {
				for i := range rjs {
					if rjTpl, ok := rjs[i].GetObj("template"); ok {
						if rjSpec, ok := rjTpl.GetObj("spec"); ok {
							if podTpl, ok := rjSpec.GetObj("template"); ok {
								if podMeta, ok := podTpl.GetObj("metadata"); ok {
									if podAnns, ok := podMeta.GetObj("annotations"); ok {
										podAnns.Delete(podExecAnnotation)
										podMeta.Set("annotations", podAnns)
										podTpl.Set("metadata", podMeta)
										rjSpec.Set("template", podTpl)
										rjTpl.Set("spec", rjSpec)
										rjs[i].Set("template", rjTpl)
									}
								}
							}
						}
					}
				}
				spec.Set("replicatedJobs", rjs)
				t0Obj.Set("spec", spec)
			}
		}
	}
	pl.Set("object", t0Obj)
	t0WF.Set("payload", pl)
}
