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

package common

import (
	"fmt"
	"strconv"
)

// MakeResourceMap builds a pod resource request/limit OrderedObj with cpu, memory,
// and (when tpu > 0) google.com/tpu.
func MakeResourceMap(cpu, memGi, tpu int) OrderedObj {
	res := Obj(
		K("cpu", strconv.Itoa(cpu)),
		K("memory", fmt.Sprintf("%dGi", memGi)),
	)
	if tpu > 0 {
		res.Set("google.com/tpu", strconv.Itoa(tpu))
	}
	return res
}

// MakePauseContainer builds a standard registry.k8s.io/pause:3.10 container with identical requests and limits.
func MakePauseContainer(name string, reqs OrderedObj) OrderedObj {
	return Obj(
		K("name", name),
		K("image", PauseImage),
		K("resources", Obj(
			K("requests", reqs.Clone()),
			K("limits", reqs.Clone()),
		)),
	)
}

// NodeSelectorPos controls where nodeSelector is placed inside PodSpec for byte-exact key order.
type NodeSelectorPos int

const (
	// NodeSelectorDefault places nodeSelector after tolerations and before containers.
	NodeSelectorDefault NodeSelectorPos = iota
	// NodeSelectorBeforeTolerations places nodeSelector between restartPolicy and tolerations.
	NodeSelectorBeforeTolerations
	// NodeSelectorAfterContainers places nodeSelector after containers.
	NodeSelectorAfterContainers
)

// PodSpecOptions configures MakeKWOKPodSpec.
type PodSpecOptions struct {
	RestartPolicy             string
	NodeSelector              OrderedObj
	NodeSelectorPos           NodeSelectorPos
	NoDefaultToleration       bool
	Tolerations               []OrderedObj
	Affinity                  OrderedObj
	TopologySpreadConstraints []OrderedObj
	ContainerName             string
	Resources                 OrderedObj
	Containers                []OrderedObj
	InitContainers            []OrderedObj
	RuntimeClassName          string
	Overhead                  OrderedObj
	SchedulingGates           []OrderedObj
}

// MakeKWOKPodSpec builds a KWOK-compatible PodSpec preserving caller-selected field order.
func MakeKWOKPodSpec(opts PodSpecOptions) OrderedObj {
	spec := Obj()
	if opts.RestartPolicy != "" {
		spec.Set("restartPolicy", opts.RestartPolicy)
	}
	if opts.NodeSelectorPos == NodeSelectorBeforeTolerations && len(opts.NodeSelector) > 0 {
		spec.Set("nodeSelector", opts.NodeSelector.Clone())
	}
	if !opts.NoDefaultToleration {
		tols := opts.Tolerations
		if len(tols) == 0 {
			tols = []OrderedObj{KWOKFakeToleration()}
		}
		spec.Set("tolerations", tols)
	} else if len(opts.Tolerations) > 0 {
		spec.Set("tolerations", opts.Tolerations)
	}
	if opts.NodeSelectorPos == NodeSelectorDefault && len(opts.NodeSelector) > 0 {
		spec.Set("nodeSelector", opts.NodeSelector.Clone())
	}
	if len(opts.Affinity) > 0 {
		spec.Set("affinity", opts.Affinity)
	}
	if len(opts.TopologySpreadConstraints) > 0 {
		spec.Set("topologySpreadConstraints", opts.TopologySpreadConstraints)
	}
	containers := opts.Containers
	if len(containers) == 0 {
		cName := opts.ContainerName
		if cName == "" {
			cName = "worker"
		}
		containers = []OrderedObj{MakePauseContainer(cName, opts.Resources)}
	}
	spec.Set("containers", containers)
	if opts.NodeSelectorPos == NodeSelectorAfterContainers && len(opts.NodeSelector) > 0 {
		spec.Set("nodeSelector", opts.NodeSelector.Clone())
	}
	if len(opts.InitContainers) > 0 {
		spec.Set("initContainers", opts.InitContainers)
	}
	if opts.RuntimeClassName != "" {
		spec.Set("runtimeClassName", opts.RuntimeClassName)
	}
	if len(opts.Overhead) > 0 {
		spec.Set("overhead", opts.Overhead)
	}
	if len(opts.SchedulingGates) > 0 {
		spec.Set("schedulingGates", opts.SchedulingGates)
	}
	return spec
}

// MakeWorkflowEvent wraps a Kubernetes workload object in a single-cluster workflows.json
// envelope, deriving objectKind, name, namespace, creationTime, and localQueueName from obj.
func MakeWorkflowEvent(ts, eventType, workloadState string, obj OrderedObj) OrderedObj {
	if eventType == "" {
		eventType = "New"
	}
	meta, _ := obj.GetObj("metadata")
	labels, _ := meta.GetObj("labels")
	return Obj(
		K("timestamp", ts),
		K("eventType", eventType),
		K("workloadState", workloadState),
		K("payload", Obj(
			K("objectKind", obj.GetString("kind")),
			K("name", meta.GetString("name")),
			K("namespace", meta.GetString("namespace")),
			K("creationTime", meta.GetString("creationTimestamp")),
			K("localQueueName", labels.GetString("kueue.x-k8s.io/queue-name")),
			K("object", obj),
		)),
	)
}

// MakeExecEvent wraps payload in a single-cluster execution-time.json event envelope.
func MakeExecEvent(ts, eventType, workloadState string, payload OrderedObj) OrderedObj {
	if workloadState == "" {
		workloadState = "Admitted"
	}
	return Obj(
		K("timestamp", ts),
		K("eventType", eventType),
		K("workloadState", workloadState),
		K("payload", payload),
	)
}

// ExecPairOptions configures MakeAdmittedAndCompletedExecEvents.
type ExecPairOptions struct {
	WorkloadName                string
	Namespace                   string
	OwnerKind                   string
	OwnerName                   string
	OwnerAPIVersion             string
	LocalQueueName              string
	ClusterQueueName            string
	Priority                    *int
	PriorityClassName           string
	PriorityClassBeforePriority bool
	PodSetAssignments           []OrderedObj
	AdmittedOnlyPSA             []OrderedObj
	AdmittedExtra               OrderedObj
	CreationTime                string
	AdmittedTime                string
	AdmitEventTS                string
	EndTime                     string
	DurationSec                 float64
	DurationStr                 string
	IncludePreemptedReason      bool
	IncludeCounters             bool
	AdmittedMessage             string
	CompletedMessage            string
	ExecutionTypeLast           bool
	IsPartial                   bool
	InterruptionReason          string
	CompletedInterruptionCount  int
}

// MakeAdmittedAndCompletedExecEvents builds the paired Admitted + FullExecution (or PartialExecution)
// execution-time.json events preserving exact key insertion order across all scenario conventions.
func MakeAdmittedAndCompletedExecEvents(o ExecPairOptions) []OrderedObj {
	base := Obj(
		K("workloadName", o.WorkloadName),
		K("namespace", o.Namespace),
		K("ownerKind", o.OwnerKind),
		K("ownerName", o.OwnerName),
	)
	if o.OwnerAPIVersion != "" {
		base.Set("ownerAPIVersion", o.OwnerAPIVersion)
	}
	base.Set("localQueueName", o.LocalQueueName)
	base.Set("clusterQueueName", o.ClusterQueueName)
	if o.PriorityClassBeforePriority {
		if o.PriorityClassName != "" {
			base.Set("priorityClassName", o.PriorityClassName)
		}
		if o.Priority != nil {
			base.Set("priority", *o.Priority)
		}
	} else {
		if o.Priority != nil {
			base.Set("priority", *o.Priority)
		}
		if o.PriorityClassName != "" {
			base.Set("priorityClassName", o.PriorityClassName)
		}
	}
	if len(o.PodSetAssignments) > 0 {
		base.Set("podSetAssignments", o.PodSetAssignments)
	}
	if o.CreationTime != "" {
		base.Set("creationTime", o.CreationTime)
	}
	if o.AdmittedTime != "" {
		base.Set("admittedTime", o.AdmittedTime)
	}

	admPl := base.Clone()
	if o.IncludePreemptedReason {
		admPl.Set("preempted", false)
		if o.IncludeCounters {
			admPl.Set("preemptionCount", 0)
			admPl.Set("interruptionCount", 0)
		}
		admPl.Set("reason", "Admitted")
		if o.AdmittedMessage != "" {
			admPl.Set("message", o.AdmittedMessage)
		}
	}
	if len(o.AdmittedOnlyPSA) > 0 {
		admPl.Set("podSetAssignments", o.AdmittedOnlyPSA)
	}
	if len(o.AdmittedExtra) > 0 {
		admPl.Merge(o.AdmittedExtra)
	}

	execTypeVal := "Full"
	completedEventType := "FullExecution"
	if o.IsPartial {
		execTypeVal = "Partial"
		completedEventType = "PartialExecution"
	}

	var compPl OrderedObj
	if !o.ExecutionTypeLast {
		compPl = Obj(K("executionType", execTypeVal))
		compPl.Merge(base)
	} else {
		compPl = base.Clone()
	}
	compPl.Set("endTime", o.EndTime)
	compPl.Set("executionDurationSeconds", PyFloat(o.DurationSec))
	compPl.Set("executionDuration", o.DurationStr)
	if o.ExecutionTypeLast {
		compPl.Set("executionType", execTypeVal)
	}
	if o.IncludePreemptedReason {
		compPl.Set("preempted", false)
		if o.IncludeCounters {
			compPl.Set("preemptionCount", 0)
		}
		if o.IsPartial && o.InterruptionReason != "" {
			compPl.Set("interruptionReason", o.InterruptionReason)
		}
		if o.IncludeCounters {
			compPl.Set("interruptionCount", o.CompletedInterruptionCount)
		}
		if o.IsPartial && o.InterruptionReason != "" {
			compPl.Set("reason", o.InterruptionReason)
		} else {
			compPl.Set("reason", "Succeeded")
		}
		if o.CompletedMessage != "" {
			compPl.Set("message", o.CompletedMessage)
		}
	}

	admitTS := o.AdmitEventTS
	if admitTS == "" {
		admitTS = o.AdmittedTime
	}
	return []OrderedObj{
		MakeExecEvent(admitTS, "Admitted", "Admitted", admPl),
		MakeExecEvent(o.EndTime, completedEventType, "Admitted", compPl),
	}
}

// T0PodInfraOptions configures MakeT0PodInfraEvents.
type T0PodInfraOptions struct {
	EventTS                    string
	Name                       string
	Namespace                  string
	Placement                  string
	SchedulingTime             string
	FirstNoticeTime            string
	ResourceRequest            OrderedObj
	ResourceRequestBeforeTimes bool
	WorkloadName               string
	OwnerKind                  string
	OwnerName                  string
	PodSetName                 string
	IncludeIsTAS               bool
	IsTAS                      bool
	DeleteTS                   string
}

// MakeT0PodInfraEvents builds a t0 Pod New infra event and optional Deleted infra event.
func MakeT0PodInfraEvents(o T0PodInfraOptions) []OrderedObj {
	schedTS := o.SchedulingTime
	if schedTS == "" {
		schedTS = o.EventTS
	}
	noticeTS := o.FirstNoticeTime
	if noticeTS == "" {
		noticeTS = o.EventTS
	}
	pl := Obj(
		K("apiVersion", "v1"),
		K("kind", "Pod"),
		K("name", o.Name),
		K("namespace", o.Namespace),
		K("placement", o.Placement),
	)
	if o.ResourceRequestBeforeTimes {
		pl.Set("resourceRequest", o.ResourceRequest.Clone())
		pl.Set("schedulingTime", schedTS)
		pl.Set("firstNoticeTime", noticeTS)
	} else {
		pl.Set("schedulingTime", schedTS)
		pl.Set("firstNoticeTime", noticeTS)
		pl.Set("resourceRequest", o.ResourceRequest.Clone())
	}
	if o.WorkloadName != "" {
		pl.Set("workloadName", o.WorkloadName)
	}
	if o.OwnerKind != "" {
		pl.Set("ownerKind", o.OwnerKind)
	}
	if o.OwnerName != "" {
		pl.Set("ownerName", o.OwnerName)
	}
	if o.PodSetName != "" {
		pl.Set("podSetName", o.PodSetName)
	}
	if o.IncludeIsTAS || o.IsTAS {
		pl.Set("isTAS", o.IsTAS)
	}
	evs := []OrderedObj{MakeInfraEvent(o.EventTS, "New", pl)}
	if o.DeleteTS != "" {
		evs = append(evs, MakeInfraEvent(o.DeleteTS, "Deleted", Obj(
			K("apiVersion", "v1"),
			K("kind", "Pod"),
			K("name", o.Name),
			K("namespace", o.Namespace),
			K("deletionTime", o.DeleteTS),
		)))
	}
	return evs
}
