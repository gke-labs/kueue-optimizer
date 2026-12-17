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
	"strings"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

func scaleNodeLabels(idx int, withTopology bool, accelLabel string) common.OrderedObj {
	if accelLabel == "" {
		accelLabel = defaultAccelLabel
	}
	nodeName := fmt.Sprintf("st-node-%03d", idx)
	cubeIdx := idx / 16
	localIdx := idx % 16
	blockIdx := cubeIdx / 4
	labels := common.KWOKBaseNodeLabels(nodeName)
	labels.Set("cloud.google.com/gke-tpu-accelerator", accelLabel)
	if withTopology {
		labels.Merge(common.TASTopologyLabels(
			fmt.Sprintf("st-block-%02d", blockIdx),
			fmt.Sprintf("b%02d-c%02d", blockIdx, cubeIdx),
			localIdx/8, localIdx/4, localIdx/2, localIdx,
		))
	}
	return labels
}

func makeScaleNode(idx int, withTopology bool, accelLabel string) common.OrderedObj {
	nodeName := fmt.Sprintf("st-node-%03d", idx)
	labels := scaleNodeLabels(idx, withTopology, accelLabel)
	return common.MakeKWOKNode(common.KWOKNodeOptions{
		Name:       nodeName,
		UID:        common.DetUID("node:" + nodeName),
		Labels:     labels,
		CPU:        32,
		MemGi:      128,
		Pods:       110,
		AccelCount: common.IntPtr(8),
	})
}

func buildTASPodSetAssignment(
	psName string,
	nodeIndices []int,
	tpuPerPod, cpuPerPod, memGiPerPod int,
	flavorName, accelLabel string,
) common.OrderedObj {
	if flavorName == "" {
		flavorName = defaultFlavor
	}
	if accelLabel == "" {
		accelLabel = defaultAccelLabel
	}
	count := len(nodeIndices)

	var domains [][]string
	var counts []int
	domIdx := make(map[string]int)
	for _, idx := range nodeIndices {
		nl := scaleNodeLabels(idx, true, accelLabel)
		dom := make([]string, len(common.TopologyLevels))
		for i, lk := range common.TopologyLevels {
			dom[i] = nl.GetString(lk)
		}
		key := strings.Join(dom, "\x00")
		if pos, exists := domIdx[key]; exists {
			counts[pos]++
		} else {
			domIdx[key] = len(domains)
			domains = append(domains, dom)
			counts = append(counts, 1)
		}
	}

	valuesPerLevel := make([]common.OrderedObj, len(common.TopologyLevels))
	for li := range common.TopologyLevels {
		vals := make([]string, len(domains))
		allSame := true
		for di, d := range domains {
			vals[di] = d[li]
			if di > 0 && vals[di] != vals[0] {
				allSame = false
			}
		}
		if allSame {
			valuesPerLevel[li] = common.Obj(common.K("universal", vals[0]))
		} else {
			valuesPerLevel[li] = common.Obj(common.K("individual", common.Obj(common.K("roots", vals))))
		}
	}

	allCountsSame := true
	for i := 1; i < len(counts); i++ {
		if counts[i] != counts[0] {
			allCountsSame = false
			break
		}
	}
	var podCounts common.OrderedObj
	if allCountsSame {
		podCounts = common.Obj(common.K("universal", counts[0]))
	} else {
		podCounts = common.Obj(common.K("individual", counts))
	}

	levelsCopy := make([]string, len(common.TopologyLevels))
	copy(levelsCopy, common.TopologyLevels)

	return common.Obj(
		common.K("name", psName),
		common.K("count", count),
		common.K("flavors", common.Obj(
			common.K("cpu", flavorName),
			common.K("memory", flavorName),
			common.K("google.com/tpu", flavorName),
		)),
		common.K("resourceUsage", common.Obj(
			common.K("cpu", strconv.Itoa(cpuPerPod*count)),
			common.K("memory", fmt.Sprintf("%dGi", memGiPerPod*count)),
			common.K("google.com/tpu", strconv.Itoa(tpuPerPod*count)),
		)),
		common.K("topologyAssignment", common.Obj(
			common.K("levels", levelsCopy),
			common.K("slices", []common.OrderedObj{
				common.Obj(
					common.K("domainCount", len(domains)),
					common.K("valuesPerLevel", valuesPerLevel),
					common.K("podCounts", podCounts),
				),
			}),
		)),
	)
}

type batchJobBuildOpts struct {
	name             string
	tsCreate         string
	durationSec      float64
	localQueue       string
	numPods          int
	tpuPerPod        int
	cpuPerPod        int
	memGiPerPod      int
	priorityClass    string
	namespace        string
	tasRequired      string
	tasPreferred     string
	tasUnconstrained bool
	accelLabel       *string
	suspend          bool
}

func buildScaleBatchJobObj(o batchJobBuildOpts) common.OrderedObj {
	ns := o.namespace
	if ns == "" {
		ns = defaultNS
	}
	accelLabel := defaultAccelLabel
	if o.accelLabel != nil {
		accelLabel = *o.accelLabel
	}
	labels := common.Obj(common.K("kueue.x-k8s.io/queue-name", o.localQueue))
	if o.priorityClass != "" {
		labels.Set("kueue.x-k8s.io/priority-class", o.priorityClass)
	}
	podAnns := common.Obj(
		common.K("kueue-optimizer.gke.io/pod-execution-time-seconds", strconv.Itoa(pyRoundInt(o.durationSec))),
	)
	if o.tasRequired != "" {
		podAnns.Set("kueue.x-k8s.io/podset-required-topology", o.tasRequired)
	} else if o.tasPreferred != "" {
		podAnns.Set("kueue.x-k8s.io/podset-preferred-topology", o.tasPreferred)
	} else if o.tasUnconstrained {
		podAnns.Set("kueue.x-k8s.io/podset-unconstrained-topology", "true")
	}

	reqs := common.MakeResourceMap(o.cpuPerPod, o.memGiPerPod, 0)
	reqs.Set("google.com/tpu", strconv.Itoa(o.tpuPerPod))
	var nodeSel common.OrderedObj
	if accelLabel != "" {
		nodeSel = common.Obj(common.K("cloud.google.com/gke-tpu-accelerator", accelLabel))
	}
	podSpec := common.MakeKWOKPodSpec(common.PodSpecOptions{
		RestartPolicy:   "Never",
		NodeSelector:    nodeSel,
		NodeSelectorPos: common.NodeSelectorAfterContainers,
		Resources:       reqs,
	})

	return common.Obj(
		common.K("apiVersion", "batch/v1"),
		common.K("kind", "Job"),
		common.K("metadata", common.Obj(
			common.K("name", o.name),
			common.K("namespace", ns),
			common.K("uid", common.DetUID(fmt.Sprintf("job:%s/%s", ns, o.name))),
			common.K("creationTimestamp", o.tsCreate),
			common.K("labels", labels),
			common.K("annotations", podAnns.Clone()),
		)),
		common.K("spec", common.Obj(
			common.K("suspend", o.suspend),
			common.K("parallelism", o.numPods),
			common.K("completions", o.numPods),
			common.K("backoffLimit", 0),
			common.K("template", common.Obj(
				common.K("metadata", common.Obj(common.K("annotations", podAnns.Clone()))),
				common.K("spec", podSpec),
			)),
		)),
	)
}

type scaleArrBatchJobOpts struct {
	name             string
	arrivalSec       float64
	durationSec      float64
	lq               string
	cq               string
	numPods          int
	tpuPerPod        int
	cpuPerPod        int
	memGiPerPod      int
	prio             string
	tasRequired      string
	tasPreferred     string
	tasUnconstrained bool
	accelLabel       *string
}

func addScaleArrivingBatchJob(wfList, exList *[]common.OrderedObj, o scaleArrBatchJobOpts) {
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
		cpuPerPod = 4
	}
	memGiPerPod := o.memGiPerPod
	if memGiPerPod <= 0 {
		memGiPerPod = 16
	}

	tsCreate := fmtTS(o.arrivalSec)
	tsEnd := fmtTS(o.arrivalSec + o.durationSec)
	wlHash := shortSHA256Hex5(defaultNS + "/" + o.name)
	wlName := fmt.Sprintf("job-%s-%s", o.name, wlHash)
	jobObj := buildScaleBatchJobObj(batchJobBuildOpts{
		name:             o.name,
		tsCreate:         tsCreate,
		durationSec:      o.durationSec,
		localQueue:       o.lq,
		numPods:          numPods,
		tpuPerPod:        tpuPerPod,
		cpuPerPod:        cpuPerPod,
		memGiPerPod:      memGiPerPod,
		priorityClass:    o.prio,
		tasRequired:      o.tasRequired,
		tasPreferred:     o.tasPreferred,
		tasUnconstrained: o.tasUnconstrained,
		accelLabel:       o.accelLabel,
		suspend:          true,
	})
	*wfList = append(*wfList, common.MakeWorkflowEvent(tsCreate, "New", "NotAdmitted", jobObj))
	*exList = append(*exList, common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
		WorkloadName:           wlName,
		Namespace:              defaultNS,
		OwnerKind:              "Job",
		OwnerName:              o.name,
		OwnerAPIVersion:        "batch/v1",
		LocalQueueName:         o.lq,
		ClusterQueueName:       o.cq,
		CreationTime:           tsCreate,
		AdmittedTime:           tsCreate,
		EndTime:                tsEnd,
		DurationSec:            o.durationSec,
		DurationStr:            fmt.Sprintf("%ds", pyRoundInt(o.durationSec)),
		IncludePreemptedReason: true,
		AdmittedMessage:        "The workload is admitted",
		CompletedMessage:       "job completed successfully",
	})...)
}

type scaleT0BatchJobOpts struct {
	name            string
	remainingSec    float64
	fullDurationSec float64
	lq              string
	cq              string
	nodeIndices     []int
	boundPodCount   *int
	tpuPerPod       int
	cpuPerPod       int
	memGiPerPod     int
	prio            string
	prioVal         *int
	tasRequired     string
	tasPreferred    string
	withTASPSA      bool
	flavorName      string
	accelLabel      string
}

func addScaleT0BatchJob(infList, wfList, exList *[]common.OrderedObj, o scaleT0BatchJobOpts) {
	tpuPerPod := o.tpuPerPod
	if tpuPerPod <= 0 {
		tpuPerPod = 4
	}
	cpuPerPod := o.cpuPerPod
	if cpuPerPod <= 0 {
		cpuPerPod = 4
	}
	memGiPerPod := o.memGiPerPod
	if memGiPerPod <= 0 {
		memGiPerPod = 16
	}
	flavorName := o.flavorName
	if flavorName == "" {
		flavorName = defaultFlavor
	}
	accelLabel := o.accelLabel
	if accelLabel == "" {
		accelLabel = defaultAccelLabel
	}

	t0Str := fmtTS(0.0)
	tEnd := fmtTS(o.remainingSec)
	numPods := len(o.nodeIndices)
	actualBound := numPods
	if o.boundPodCount != nil && *o.boundPodCount < numPods {
		actualBound = *o.boundPodCount
	}
	wlHash := shortSHA256Hex5(defaultNS + "/" + o.name)
	wlName := fmt.Sprintf("job-%s-%s", o.name, wlHash)

	jobObj := buildScaleBatchJobObj(batchJobBuildOpts{
		name:          o.name,
		tsCreate:      t0Str,
		durationSec:   o.fullDurationSec,
		localQueue:    o.lq,
		numPods:       numPods,
		tpuPerPod:     tpuPerPod,
		cpuPerPod:     cpuPerPod,
		memGiPerPod:   memGiPerPod,
		priorityClass: o.prio,
		tasRequired:   o.tasRequired,
		tasPreferred:  o.tasPreferred,
		accelLabel:    common.StrPtr(accelLabel),
		suspend:       false,
	})
	*wfList = append(*wfList, common.MakeWorkflowEvent(t0Str, "New", "Admitted", jobObj))

	admExtra := common.Obj()
	if o.prio != "" {
		admExtra.Set("priorityClassName", o.prio)
	}
	if o.prioVal != nil {
		admExtra.Set("priority", *o.prioVal)
	}
	if o.withTASPSA {
		admExtra.Set("podSetAssignments", []common.OrderedObj{
			buildTASPodSetAssignment("main", o.nodeIndices, tpuPerPod, cpuPerPod, memGiPerPod, flavorName, accelLabel),
		})
	}
	*exList = append(*exList, common.MakeAdmittedAndCompletedExecEvents(common.ExecPairOptions{
		WorkloadName:           wlName,
		Namespace:              defaultNS,
		OwnerKind:              "Job",
		OwnerName:              o.name,
		OwnerAPIVersion:        "batch/v1",
		LocalQueueName:         o.lq,
		ClusterQueueName:       o.cq,
		AdmittedExtra:          admExtra,
		CreationTime:           t0Str,
		AdmittedTime:           t0Str,
		EndTime:                tEnd,
		DurationSec:            o.fullDurationSec,
		DurationStr:            fmt.Sprintf("%ds", pyRoundInt(o.fullDurationSec)),
		IncludePreemptedReason: true,
		AdmittedMessage:        "The workload was already admitted at t0",
		CompletedMessage:       "job completed successfully",
	})...)

	reqs := common.MakeResourceMap(cpuPerPod, memGiPerPod, tpuPerPod)
	isTAS := o.withTASPSA || o.tasRequired != "" || o.tasPreferred != ""
	for pI := 0; pI < actualBound; pI++ {
		nIdx := o.nodeIndices[pI]
		pName := fmt.Sprintf("%s-%d", o.name, pI)
		*infList = append(*infList, common.MakeT0PodInfraEvents(common.T0PodInfraOptions{
			EventTS:         t0Str,
			Name:            pName,
			Namespace:       defaultNS,
			Placement:       fmt.Sprintf("st-node-%03d", nIdx),
			ResourceRequest: reqs,
			WorkloadName:    wlName,
			OwnerKind:       "Job",
			OwnerName:       o.name,
			PodSetName:      "main",
			IncludeIsTAS:    true,
			IsTAS:           isTAS,
			DeleteTS:        tEnd,
		})...)
	}
}
