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

package multikueue

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

type ownerKindInfo struct {
	workloadPrefix string
	apiVersion     string
	uidPrefix      string
}

var ownerKinds = map[string]ownerKindInfo{
	"JobSet": {workloadPrefix: "jobset", apiVersion: "jobset.x-k8s.io/v1alpha2", uidPrefix: "js"},
	"Job":    {workloadPrefix: "job", apiVersion: "batch/v1", uidPrefix: "job"},
	"Pod":    {workloadPrefix: "pod", apiVersion: "v1", uidPrefix: "pod"},
}

func getOwnerKind(objectKind string) ownerKindInfo {
	info, ok := ownerKinds[objectKind]
	if !ok {
		panic(fmt.Sprintf("unsupported object_kind %q", objectKind))
	}
	return info
}

func workloadName(objectKind, name string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%s", DefaultNS, name)))
	wlHash := hex.EncodeToString(sum[:])[:5]
	base := fmt.Sprintf("%s-%s", getOwnerKind(objectKind).workloadPrefix, name)
	if len(base) > 57 {
		base = base[:57]
	}
	base = strings.TrimRight(base, "-")
	return fmt.Sprintf("%s-%s", base, wlHash)
}

type workflowObjectParams struct {
	name                string
	tsCreate            string
	durationSec         *float64
	lq                  string
	prio                string
	objectKind          string
	managedByMultiKueue bool
	numPods             int
	tasRequiredLevel    string
	tasPreferredLevel   string
	accelLabel          string
	suspend             bool
	neverReady          bool
	trueDurationSec     *float64
	isInfinite          bool
}

func buildWorkflowObject(p workflowObjectParams) common.OrderedObj {
	kind := getOwnerKind(p.objectKind)
	labels := common.Obj(
		common.K("kueue.x-k8s.io/queue-name", p.lq),
		common.K("kueue.x-k8s.io/priority-class", p.prio),
	)
	topAnns := common.Obj()
	podAnns := common.Obj()
	if !p.neverReady {
		if p.durationSec == nil {
			panic(fmt.Sprintf("workflow %q requires duration_sec when never_ready=false", p.name))
		}
		durStr := fmtDurStr(*p.durationSec)
		topAnns.Set("kueue-optimizer.gke.io/pod-execution-time-seconds", durStr)
		podAnns.Set("kueue-optimizer.gke.io/pod-execution-time-seconds", durStr)
	}
	if p.isInfinite {
		topAnns.Set("kueue-optimizer.gke.io/infinite-duration", "true")
		podAnns.Set("kueue-optimizer.gke.io/infinite-duration", "true")
	}
	if p.tasRequiredLevel != "" {
		podAnns.Set("kueue.x-k8s.io/podset-required-topology", p.tasRequiredLevel)
	}
	if p.tasPreferredLevel != "" {
		podAnns.Set("kueue.x-k8s.io/podset-preferred-topology", p.tasPreferredLevel)
	}
	if p.neverReady {
		topAnns.Set("kueue-optimizer.gke.io/pod-never-ready", "true")
		podAnns.Set("kueue-optimizer.gke.io/pod-never-ready", "true")
	}
	if p.trueDurationSec != nil {
		topAnns.Set("kueue-optimizer.gke.io/true-execution-time-seconds", fmtDurStr(*p.trueDurationSec))
	}

	metadata := common.Obj(
		common.K("name", p.name),
		common.K("namespace", DefaultNS),
		common.K("uid", common.DetUID(fmt.Sprintf("%s:%s/%s", kind.uidPrefix, DefaultNS, p.name))),
		common.K("creationTimestamp", p.tsCreate),
		common.K("labels", labels),
		common.K("annotations", topAnns),
	)

	podSpec := common.Obj(
		common.K("restartPolicy", "Never"),
		common.K("tolerations", []common.OrderedObj{common.KWOKFakeToleration()}),
		common.K("nodeSelector", common.Obj(common.K(AccelNodeLabel, p.accelLabel))),
		common.K("containers", []common.OrderedObj{
			common.Obj(
				common.K("name", "worker"),
				common.K("image", "registry.k8s.io/pause:3.10"),
				common.K("resources", common.Obj(
					common.K("requests", podRequests()),
					common.K("limits", podRequests()),
				)),
			),
		}),
	)

	if p.objectKind == "Pod" {
		labels.Set("kueue.x-k8s.io/managed", "true")
		metadata.Set("labels", labels)
		mergedAnns := topAnns.Clone()
		mergedAnns.Merge(podAnns)
		metadata.Set("annotations", mergedAnns)
		if p.suspend {
			podSpec.Set("schedulingGates", []common.OrderedObj{
				common.Obj(common.K("name", "kueue.x-k8s.io/admission")),
			})
		}
		return common.Obj(
			common.K("apiVersion", kind.apiVersion),
			common.K("kind", p.objectKind),
			common.K("metadata", metadata),
			common.K("spec", podSpec),
		)
	}

	podTemplate := common.Obj(
		common.K("metadata", common.Obj(common.K("annotations", podAnns.Clone()))),
		common.K("spec", podSpec),
	)

	var spec common.OrderedObj
	if p.objectKind == "Job" {
		spec = common.Obj(
			common.K("suspend", p.suspend),
			common.K("parallelism", p.numPods),
			common.K("completions", p.numPods),
			common.K("backoffLimit", JobBackoffLimit),
			common.K("completionMode", "Indexed"),
			common.K("template", podTemplate),
		)
	} else {
		spec = common.Obj(
			common.K("suspend", p.suspend),
			common.K("replicatedJobs", []common.OrderedObj{
				common.Obj(
					common.K("name", "w"),
					common.K("replicas", 1),
					common.K("template", common.Obj(
						common.K("metadata", common.Obj()),
						common.K("spec", common.Obj(
							common.K("parallelism", p.numPods),
							common.K("completions", p.numPods),
							common.K("backoffLimit", JobBackoffLimit),
							common.K("template", podTemplate),
						)),
					)),
				),
			}),
		)
	}
	if p.managedByMultiKueue {
		spec.Set("managedBy", MultiKueueController)
	}
	return common.Obj(
		common.K("apiVersion", kind.apiVersion),
		common.K("kind", p.objectKind),
		common.K("metadata", metadata),
		common.K("spec", spec),
	)
}

func addWorkflow(cluster *ClusterEvents, obj common.OrderedObj, state, lq string, eventTS *string) {
	meta, _ := obj.GetObj("metadata")
	tsCreate := meta.GetString("creationTimestamp")
	ts := tsCreate
	if eventTS != nil {
		ts = *eventTS
	}
	cluster.Workflows = append(cluster.Workflows, common.Obj(
		common.K("timestamp", ts),
		common.K("eventType", "New"),
		common.K("clusterName", cluster.Name),
		common.K("workloadState", state),
		common.K("payload", common.Obj(
			common.K("objectKind", obj.GetString("kind")),
			common.K("name", meta.GetString("name")),
			common.K("namespace", DefaultNS),
			common.K("creationTime", tsCreate),
			common.K("localQueueName", lq),
			common.K("object", obj),
		)),
	))
}

func addExecRecord(cluster *ClusterEvents, ts, eventType string, payload common.OrderedObj) {
	cluster.ExecTimes = append(cluster.ExecTimes, common.Obj(
		common.K("timestamp", ts),
		common.K("eventType", eventType),
		common.K("clusterName", cluster.Name),
		common.K("workloadState", "Admitted"),
		common.K("payload", payload),
	))
}

func ownerFields(objectKind, name, lq, cq string) common.OrderedObj {
	return common.Obj(
		common.K("workloadName", workloadName(objectKind, name)),
		common.K("namespace", DefaultNS),
		common.K("ownerKind", objectKind),
		common.K("ownerName", name),
		common.K("ownerAPIVersion", getOwnerKind(objectKind).apiVersion),
		common.K("localQueueName", lq),
		common.K("clusterQueueName", cq),
	)
}

func completionFields(endTS string, durationSec float64) common.OrderedObj {
	return common.Obj(
		common.K("endTime", endTS),
		common.K("executionDurationSeconds", common.PyFloat(durationSec)),
		common.K("executionDuration", fmt.Sprintf("%ss", fmtDurStr(durationSec))),
	)
}

// ScheduledWorkflowOptions configures AddScheduledWorkflow.
type ScheduledWorkflowOptions struct {
	Name              string
	ArrivalSec        float64
	DurationSec       *float64
	Prio              string
	LQ                string
	CQ                string
	ObjectKind        string
	NumPods           int
	TASRequiredLevel  string
	TASPreferredLevel string
	AccelLabel        string
	NeverReady        bool
	TrueDurationSec   *float64
	PartialTimeoutSec *float64
}

// AddScheduledWorkflow appends a suspended workflow submission and its corresponding
// execution-time record to cluster.
func AddScheduledWorkflow(cluster *ClusterEvents, opts ScheduledWorkflowOptions) {
	if !opts.NeverReady && opts.DurationSec == nil {
		panic(fmt.Sprintf("workflow %q requires DurationSec when NeverReady=false", opts.Name))
	}
	lq := opts.LQ
	if lq == "" {
		lq = DefaultLQ
	}
	cq := opts.CQ
	if cq == "" {
		cq = DefaultCQ
	}
	objectKind := opts.ObjectKind
	if objectKind == "" {
		objectKind = "JobSet"
	}
	numPods := opts.NumPods
	if numPods <= 0 {
		numPods = 1
	}
	accelLabel := opts.AccelLabel
	if accelLabel == "" {
		accelLabel = DefaultAccelLabel
	}

	tsCreate := FmtTS(opts.ArrivalSec)
	obj := buildWorkflowObject(workflowObjectParams{
		name:                opts.Name,
		tsCreate:            tsCreate,
		durationSec:         opts.DurationSec,
		lq:                  lq,
		prio:                opts.Prio,
		objectKind:          objectKind,
		managedByMultiKueue: cluster.Name == Management,
		numPods:             numPods,
		tasRequiredLevel:    opts.TASRequiredLevel,
		tasPreferredLevel:   opts.TASPreferredLevel,
		accelLabel:          accelLabel,
		suspend:             true,
		neverReady:          opts.NeverReady,
		trueDurationSec:     opts.TrueDurationSec,
	})
	addWorkflow(cluster, obj, "NotAdmitted", lq, nil)

	if opts.NeverReady {
		var partialDur float64
		switch {
		case opts.PartialTimeoutSec != nil:
			partialDur = *opts.PartialTimeoutSec
		case opts.DurationSec != nil:
			partialDur = *opts.DurationSec
		case opts.TrueDurationSec != nil && *opts.TrueDurationSec != 0:
			partialDur = *opts.TrueDurationSec
		default:
			partialDur = 10.0
		}
		tsEnd := FmtTS(opts.ArrivalSec + partialDur)
		pl := common.Obj(common.K("executionType", "Partial"))
		pl.Merge(ownerFields(objectKind, opts.Name, lq, cq))
		pl.Set("creationTime", tsCreate)
		pl.Set("admittedTime", tsCreate)
		pl.Merge(completionFields(tsEnd, partialDur))
		pl.Set("preempted", false)
		pl.Set("interruptionReason", "PodsReadyTimeout")
		pl.Set("reason", "PodsReadyTimeout")
		pl.Set("priorityClassName", opts.Prio)
		if opts.TrueDurationSec != nil {
			pl.Set("trueDurationSeconds", common.PyFloat(*opts.TrueDurationSec))
		}
		addExecRecord(cluster, tsEnd, "PartialExecution", pl)
		return
	}

	dur := *opts.DurationSec
	tsEnd := FmtTS(opts.ArrivalSec + dur)
	pl := common.Obj(common.K("executionType", "Full"))
	pl.Merge(ownerFields(objectKind, opts.Name, lq, cq))
	pl.Set("creationTime", tsCreate)
	pl.Set("admittedTime", tsCreate)
	pl.Merge(completionFields(tsEnd, dur))
	pl.Set("preempted", false)
	pl.Set("priorityClassName", opts.Prio)
	addExecRecord(cluster, tsEnd, "FullExecution", pl)
}

func addT0ExecRecords(cluster *ClusterEvents, admitted common.OrderedObj, finishSec *float64) {
	addExecRecord(cluster, FmtTS(0.0), "Admitted", admitted)
	if finishSec == nil {
		return
	}
	tEnd := FmtTS(*finishSec)
	full := admitted.Clone()
	full.Set("executionType", "Full")
	full.Merge(completionFields(tEnd, *finishSec))
	full.Set("reason", "Succeeded")
	full.Set("message", "t0 workload completed")
	addExecRecord(cluster, tEnd, "FullExecution", full)
}

func addT0Pod(worker *ClusterEvents, podName, namespace string, node int, finishSec *float64, extraOwnerFields common.OrderedObj) {
	tStart := FmtTS(0.0)
	podRef := common.Obj(
		common.K("apiVersion", "v1"),
		common.K("kind", "Pod"),
		common.K("name", podName),
		common.K("namespace", namespace),
	)
	newPod := podRef.Clone()
	newPod.Set("placement", worker.NodeName(node))
	newPod.Set("schedulingTime", tStart)
	newPod.Set("firstNoticeTime", tStart)
	newPod.Set("resourceRequest", podRequests())
	if len(extraOwnerFields) > 0 {
		newPod.Merge(extraOwnerFields)
	}
	worker.AddInfra(newPod)
	if finishSec != nil {
		worker.AddInfraAt(*finishSec, "Deleted", podRef)
	}
}

// T0MultiKueueWorkloadOptions configures AddT0MultiKueueWorkload.
type T0MultiKueueWorkloadOptions struct {
	Name                string
	RemainingSec        float64
	Nodes               []int
	Prio                string
	PrioVal             int
	LQ                  string
	CQ                  string
	ObjectKind          string
	TASRequiredLevel    string
	IsInfinite          bool
	AdmittedBeforeT0Sec float64
}

// AddT0MultiKueueWorkload emits consistent t0 MultiKueue events across management and worker.
func AddT0MultiKueueWorkload(management, worker *ClusterEvents, opts T0MultiKueueWorkloadOptions) {
	if len(opts.Nodes) == 0 {
		panic(fmt.Sprintf("t0 workload %q must occupy at least one node on %s", opts.Name, worker.Name))
	}
	objectKind := opts.ObjectKind
	if objectKind == "" {
		objectKind = "JobSet"
	}
	if objectKind == "Pod" && len(opts.Nodes) != 1 {
		panic(fmt.Sprintf("t0 standalone Pod workload %q must occupy exactly one node, got %v", opts.Name, opts.Nodes))
	}
	lq := opts.LQ
	if lq == "" {
		lq = DefaultLQ
	}
	cq := opts.CQ
	if cq == "" {
		cq = DefaultCQ
	}

	tEvent := FmtTS(0.0)
	beforeT0 := opts.AdmittedBeforeT0Sec
	if beforeT0 < 0 {
		beforeT0 = 0
	}
	tAdmitted := FmtTSOffset(-beforeT0)
	effDurationSec := opts.RemainingSec
	var finishSec *float64
	if opts.IsInfinite {
		effDurationSec = InfiniteDurationSec
	} else {
		finishSec = common.Float64Ptr(opts.RemainingSec)
	}
	wlName := workloadName(objectKind, opts.Name)

	baseParams := workflowObjectParams{
		name:             opts.Name,
		tsCreate:         tAdmitted,
		durationSec:      common.Float64Ptr(effDurationSec),
		lq:               lq,
		prio:             opts.Prio,
		objectKind:       objectKind,
		numPods:          len(opts.Nodes),
		tasRequiredLevel: opts.TASRequiredLevel,
		accelLabel:       DefaultAccelLabel,
		isInfinite:       opts.IsInfinite,
	}

	// Management side
	mParams := baseParams
	mParams.managedByMultiKueue = true
	mParams.suspend = objectKind == "Pod"
	mObj := buildWorkflowObject(mParams)
	addWorkflow(management, mObj, "Admitted", lq, &tEvent)

	mAdm := ownerFields(objectKind, opts.Name, lq, cq)
	mAdm.Set("assignedClusterName", worker.Name)
	mAdm.Set("multiKueueOrigin", DefaultOrigin)
	mAdm.Set("creationTime", tAdmitted)
	mAdm.Set("admittedTime", tAdmitted)
	mAdm.Set("preempted", false)
	mAdm.Set("reason", "Admitted")
	mAdm.Set("message", fmt.Sprintf("Already running on %s at t0", worker.Name))
	mAdm.Set("priorityClassName", opts.Prio)
	mAdm.Set("priority", opts.PrioVal)
	addT0ExecRecords(management, mAdm, finishSec)

	// Worker counterpart
	wParams := baseParams
	wParams.managedByMultiKueue = false
	wParams.suspend = false
	wObj := buildWorkflowObject(wParams)
	wMeta, _ := wObj.GetObj("metadata")
	wLabels, _ := wMeta.GetObj("labels")
	wLabels.Set("kueue.x-k8s.io/multikueue-origin", DefaultOrigin)
	wLabels.Set("kueue.x-k8s.io/prebuilt-workload-name", wlName)
	wMeta.Set("labels", wLabels)
	wAnns, _ := wMeta.GetObj("annotations")
	wAnns.Set("kueue.x-k8s.io/prebuilt-workload-name", wlName)
	wMeta.Set("annotations", wAnns)
	wObj.Set("metadata", wMeta)
	addWorkflow(worker, wObj, "Admitted", lq, &tEvent)

	wAdm := mAdm.Clone()
	wAdm.Set("prebuiltWorkloadName", wlName)
	wAdm.Delete("assignedClusterName")
	addT0ExecRecords(worker, wAdm, finishSec)

	podSetName := "w"
	if objectKind == "Pod" || objectKind == "Job" {
		podSetName = "main"
	}
	for podIdx, node := range opts.Nodes {
		var podName string
		switch objectKind {
		case "Pod":
			podName = opts.Name
		case "Job":
			podName = fmt.Sprintf("%s-%d-pod", opts.Name, podIdx)
		default:
			podName = fmt.Sprintf("%s-w-0-%d-pod", opts.Name, podIdx)
		}
		podOwner := common.Obj(
			common.K("workloadName", wlName),
			common.K("ownerKind", objectKind),
			common.K("ownerName", opts.Name),
			common.K("podSetName", podSetName),
		)
		if opts.TASRequiredLevel != "" {
			podOwner.Set("isTAS", true)
		}
		addT0Pod(worker, podName, DefaultNS, node, finishSec, podOwner)
	}
}

// AddWorkerInfraPod emits a Class 2 non-Kueue infra pod running at t0 on a worker node.
func AddWorkerInfraPod(worker *ClusterEvents, podName string, node int, remainingSec float64) {
	addT0Pod(worker, podName, InfraPodNS, node, common.Float64Ptr(remainingSec), nil)
}
