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

func pyFloatStr(v float64) string {
	s := strconv.FormatFloat(v, 'g', -1, 64)
	if !strings.ContainsAny(s, ".eE") {
		s += ".0"
	}
	return s
}

func fmtDurG(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64) + "s"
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
	labels := common.Obj(
		common.K("type", "kwok"),
		common.K("kubernetes.io/arch", "amd64"),
		common.K("kubernetes.io/os", "linux"),
		common.K("kubernetes.io/role", "agent"),
		common.K("node-role.kubernetes.io/agent", ""),
		common.K("kueue-optimizer.gke.io/node-role", "agent"),
		common.K("kubernetes.io/hostname", nodeName),
		common.K("cloud.google.com/gke-tpu-accelerator", defaultAccelLabel),
	)
	if o.withTopology {
		labels.Merge(common.Obj(
			common.K("cloud.google.com/gce-topology-block", fmt.Sprintf("st-block-%02d", blockIdx)),
			common.K("cloud.google.com/gke-tpu-partition-4x4x4-id", fmt.Sprintf("b%02d-c%02d", blockIdx, cubeIdx)),
			common.K("cloud.google.com/gke-tpu-partition-2x4x4-id", fmt.Sprintf("b%02d-c%02d-p244-%d", blockIdx, cubeIdx, rackID/2)),
			common.K("cloud.google.com/gke-tpu-partition-2x2x4-id", fmt.Sprintf("b%02d-c%02d-p224-%d", blockIdx, cubeIdx, rackID)),
			common.K("cloud.google.com/gke-tpu-partition-2x2x2-id", fmt.Sprintf("b%02d-c%02d-p222-%d", blockIdx, cubeIdx, localIdx/2)),
			common.K("cloud.google.com/gke-tpu-partition-2x2x1-id", fmt.Sprintf("b%02d-c%02d-p221-%02d", blockIdx, cubeIdx, idx)),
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
		execEvs = append(execEvs, common.Obj(
			common.K("timestamp", fmtTS(sl.admSec)),
			common.K("eventType", "Admitted"),
			common.K("workloadState", "Admitted"),
			common.K("payload", admPl),
		))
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
		execEvs = append(execEvs, common.Obj(
			common.K("timestamp", fmtTS(sl.endSec)),
			common.K("eventType", "PartialExecution"),
			common.K("workloadState", wlState),
			common.K("payload", partPl),
		))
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
			common.Obj(
				common.K("timestamp", admTS),
				common.K("eventType", "Admitted"),
				common.K("workloadState", "Admitted"),
				common.K("payload", admPl),
			),
			common.Obj(
				common.K("timestamp", endTS),
				common.K("eventType", "FullExecution"),
				common.K("workloadState", "Admitted"),
				common.K("payload", fullPl),
			),
		)
	}
	return execEvs
}

func makeFPBatchJobAndExecEvents(o fpWorkOpts) (common.OrderedObj, []common.OrderedObj) {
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
	wlName := fmt.Sprintf("job-%s-wl", o.name)

	labels := common.Obj(common.K("kueue.x-k8s.io/queue-name", o.lqName))
	if o.priorityClass != "" {
		labels.Set("kueue.x-k8s.io/priority-class", o.priorityClass)
	}
	durStr := strconv.Itoa(pyRoundInt(o.durationSec))
	topAnns := common.Obj(common.K("kueue-optimizer.gke.io/pod-execution-time-seconds", durStr))
	podAnns := common.Obj(common.K("kueue-optimizer.gke.io/pod-execution-time-seconds", durStr))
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

	reqs := common.Obj(
		common.K("cpu", strconv.Itoa(cpuPerPod)),
		common.K("memory", fmt.Sprintf("%dGi", memGiPerPod)),
		common.K("google.com/tpu", strconv.Itoa(tpuPerPod)),
	)
	compMode := "Indexed"
	if !indexed {
		compMode = "NonIndexed"
	}
	jobObj := common.Obj(
		common.K("apiVersion", "batch/v1"),
		common.K("kind", "Job"),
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
			common.K("template", common.Obj(
				common.K("metadata", common.Obj(common.K("annotations", podAnns))),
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
			)),
		)),
	)
	wfEv := common.Obj(
		common.K("timestamp", createTS),
		common.K("eventType", "New"),
		common.K("workloadState", "NotAdmitted"),
		common.K("payload", common.Obj(
			common.K("objectKind", "Job"),
			common.K("name", o.name),
			common.K("namespace", defaultNS),
			common.K("creationTime", createTS),
			common.K("localQueueName", o.lqName),
			common.K("object", jobObj),
		)),
	)
	basePl := common.Obj(
		common.K("workloadName", wlName),
		common.K("namespace", defaultNS),
		common.K("ownerKind", "Job"),
		common.K("ownerName", o.name),
		common.K("ownerAPIVersion", "batch/v1"),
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

func makeFPJobSetPartialOrFullEvents(o fpWorkOpts) (common.OrderedObj, []common.OrderedObj) {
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
	backoffLimit := 0
	if o.backoffLimit != nil {
		backoffLimit = *o.backoffLimit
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
	wlName := fmt.Sprintf("jobset-%s-wl", o.name)

	labels := common.Obj(common.K("kueue.x-k8s.io/queue-name", o.lqName))
	if o.priorityClass != "" {
		labels.Set("kueue.x-k8s.io/priority-class", o.priorityClass)
	}
	topAnns := common.Obj()
	podAnns := common.Obj()
	if recordFull {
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

	reqs := common.Obj(
		common.K("cpu", strconv.Itoa(cpuPerPod)),
		common.K("memory", fmt.Sprintf("%dGi", memGiPerPod)),
		common.K("google.com/tpu", strconv.Itoa(tpuPerPod)),
	)
	jsObj := common.Obj(
		common.K("apiVersion", "jobset.x-k8s.io/v1alpha2"),
		common.K("kind", "JobSet"),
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
							common.K("template", common.Obj(
								common.K("metadata", common.Obj(common.K("annotations", podAnns))),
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
							)),
						)),
					)),
				),
			}),
		)),
	)
	wfEv := common.Obj(
		common.K("timestamp", createTS),
		common.K("eventType", "New"),
		common.K("workloadState", "NotAdmitted"),
		common.K("payload", common.Obj(
			common.K("objectKind", "JobSet"),
			common.K("name", o.name),
			common.K("namespace", defaultNS),
			common.K("creationTime", createTS),
			common.K("localQueueName", o.lqName),
			common.K("object", jsObj),
		)),
	)
	basePl := common.Obj(
		common.K("workloadName", wlName),
		common.K("namespace", defaultNS),
		common.K("ownerKind", "JobSet"),
		common.K("ownerName", o.name),
		common.K("ownerAPIVersion", "jobset.x-k8s.io/v1alpha2"),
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

func makeFPBaseInfra(numNodes int, withTopology bool, pcs []prioPair) []common.OrderedObj {
	var evs []common.OrderedObj
	for idx := 0; idx < numNodes; idx++ {
		evs = append(evs, makeInfraEventAt(makeTASOrPlainNode(idx, fpNodeOpts{withTopology: withTopology}), 0.0, "New"))
	}
	evs = append(evs, makeInfraEventAt(makeNamespace(defaultNS), 0.0, "New"))
	if withTopology {
		evs = append(evs,
			makeInfraEventAt(makeTopology(defaultTopology), 0.0, "New"),
			makeInfraEventAt(makeFlavor(defaultFlavor, defaultTopology), 0.0, "New"),
		)
	} else {
		evs = append(evs, makeInfraEventAt(makeFlavor(defaultFlavor, ""), 0.0, "New"))
	}
	if len(pcs) == 0 {
		pcs = []prioPair{{"p-standard", 100}}
	}
	for _, pc := range pcs {
		evs = append(evs, makeInfraEventAt(makePriorityClass(pc.name, pc.value), 0.0, "New"))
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
