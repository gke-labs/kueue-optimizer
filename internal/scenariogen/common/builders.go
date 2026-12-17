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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"time"
)

const (
	// KueueAPIVersion is the Kueue API version emitted across generated scenarios.
	KueueAPIVersion = "kueue.x-k8s.io/v1beta2"
	// PauseImage is the standard placeholder container image used in KWOK scenarios.
	PauseImage = "registry.k8s.io/pause:3.10"
)

// TopologyLevels lists the 7-level GKE TPU v7x TAS topology hierarchy from block to hostname.
var TopologyLevels = []string{
	"cloud.google.com/gce-topology-block",
	"cloud.google.com/gke-tpu-partition-4x4x4-id",
	"cloud.google.com/gke-tpu-partition-2x4x4-id",
	"cloud.google.com/gke-tpu-partition-2x2x4-id",
	"cloud.google.com/gke-tpu-partition-2x2x2-id",
	"cloud.google.com/gke-tpu-partition-2x2x1-id",
	"kubernetes.io/hostname",
}

// KWOKFakeToleration returns a fresh KWOK fake node toleration object.
func KWOKFakeToleration() OrderedObj {
	return Obj(
		K("key", "kwok.x-k8s.io/node"),
		K("operator", "Equal"),
		K("value", "fake"),
		K("effect", "NoSchedule"),
	)
}

// DetUID returns a deterministic UUID-shaped identifier derived from seedStr,
// matching scenario_gen_common.det_uid.
func DetUID(seedStr string) string {
	sum := sha256.Sum256([]byte(seedStr))
	h := hex.EncodeToString(sum[:])[:32]
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// FmtTSOffset formats baseTime + offsetSec as RFC3339 UTC, allowing negative offsets.
// Matches CPython's datetime + timedelta(seconds=float(offset_sec)) with round-half-to-even
// microsecond conversion and 6-digit microsecond zero-padding when non-zero.
func FmtTSOffset(baseTime time.Time, offsetSec float64) string {
	intPart, fracPart := math.Modf(offsetSec)
	us := int64(intPart)*1_000_000 + int64(math.RoundToEven(fracPart*1_000_000))
	dt := baseTime.UTC().Add(time.Duration(us) * time.Microsecond)
	micro := dt.Nanosecond() / 1000
	if micro != 0 {
		return fmt.Sprintf("%s.%06dZ", dt.Format("2006-01-02T15:04:05"), micro)
	}
	return dt.Format("2006-01-02T15:04:05Z")
}

// FmtTS formats baseTime + max(0.0, offsetSec) as RFC3339 UTC.
func FmtTS(baseTime time.Time, offsetSec float64) string {
	if offsetSec < 0 {
		offsetSec = 0
	}
	return FmtTSOffset(baseTime, offsetSec)
}

// MakeInfraEvent wraps payload in a single-cluster infra.json event envelope.
func MakeInfraEvent(ts, eventType string, payload OrderedObj) OrderedObj {
	if eventType == "" {
		eventType = "New"
	}
	return Obj(
		K("timestamp", ts),
		K("eventType", eventType),
		K("payload", payload),
	)
}

// KWOKBaseNodeLabels returns the standard 7 KWOK agent node labels ending with kubernetes.io/hostname.
func KWOKBaseNodeLabels(hostname string) OrderedObj {
	return Obj(
		K("type", "kwok"),
		K("kubernetes.io/arch", "amd64"),
		K("kubernetes.io/os", "linux"),
		K("kubernetes.io/role", "agent"),
		K("node-role.kubernetes.io/agent", ""),
		K("kueue-optimizer.gke.io/node-role", "agent"),
		K("kubernetes.io/hostname", hostname),
	)
}

// KWOKBetaNodeLabels returns the 9 beta-prefixed KWOK agent node labels (used by Kueue config & anonymization scenarios).
func KWOKBetaNodeLabels(hostname string) OrderedObj {
	return Obj(
		K("beta.kubernetes.io/arch", "amd64"),
		K("beta.kubernetes.io/os", "linux"),
		K("kubernetes.io/arch", "amd64"),
		K("kubernetes.io/hostname", hostname),
		K("kubernetes.io/os", "linux"),
		K("kubernetes.io/role", "agent"),
		K("node-role.kubernetes.io/agent", ""),
		K("type", "kwok"),
		K("kueue-optimizer.gke.io/node-role", "agent"),
	)
}

// TASTopologyLabels returns the 6 GKE TPU v7x TAS partition labels (all levels above kubernetes.io/hostname).
func TASTopologyLabels(blockID, cubeID string, p244, p224, p222, p221 int) OrderedObj {
	return Obj(
		K("cloud.google.com/gce-topology-block", blockID),
		K("cloud.google.com/gke-tpu-partition-4x4x4-id", cubeID),
		K("cloud.google.com/gke-tpu-partition-2x4x4-id", fmt.Sprintf("%s-p244-%d", cubeID, p244)),
		K("cloud.google.com/gke-tpu-partition-2x2x4-id", fmt.Sprintf("%s-p224-%d", cubeID, p224)),
		K("cloud.google.com/gke-tpu-partition-2x2x2-id", fmt.Sprintf("%s-p222-%d", cubeID, p222)),
		K("cloud.google.com/gke-tpu-partition-2x2x1-id", fmt.Sprintf("%s-p221-%02d", cubeID, p221)),
	)
}

// KueueConfigOptions configures MakeKueueConfiguration.
type KueueConfigOptions struct {
	// FairSharingStrategies, when non-nil, populates fairSharing.preemptionStrategies.
	FairSharingStrategies []string
	// AdmissionFairSharing, when non-nil, populates admissionFairSharing.
	AdmissionFairSharing OrderedObj
	// WaitForPodsReady, when non-nil, populates waitForPodsReady.
	WaitForPodsReady OrderedObj
	// MultiKueue, when non-nil, populates multiKueue.
	MultiKueue OrderedObj
	// FeatureGates, when non-empty, populates featureGates.
	FeatureGates OrderedObj
}

// MakeKueueConfiguration builds a config.kueue.x-k8s.io/v1beta2 Configuration object
// for infra.json in exact scenario_gen_common.make_kueue_configuration key order.
func MakeKueueConfiguration(opts KueueConfigOptions) OrderedObj {
	cfg := Obj(
		K("apiVersion", "config.kueue.x-k8s.io/v1beta2"),
		K("kind", "Configuration"),
	)
	if opts.FairSharingStrategies != nil {
		strats := make([]string, len(opts.FairSharingStrategies))
		copy(strats, opts.FairSharingStrategies)
		cfg.Set("fairSharing", Obj(K("preemptionStrategies", strats)))
	}
	if opts.AdmissionFairSharing != nil {
		cfg.Set("admissionFairSharing", opts.AdmissionFairSharing.Clone())
	}
	if opts.WaitForPodsReady != nil {
		cfg.Set("waitForPodsReady", opts.WaitForPodsReady.Clone())
	}
	if opts.MultiKueue != nil {
		cfg.Set("multiKueue", opts.MultiKueue.Clone())
	}
	if len(opts.FeatureGates) > 0 {
		cfg.Set("featureGates", opts.FeatureGates.Clone())
	}
	return cfg
}

// ReadyCondition builds a Kubernetes Ready NodeCondition entry for a KWOK node.
// When readyStatus is empty it defaults to "True".
func ReadyCondition(readyStatus string, message *string) OrderedObj {
	if readyStatus == "" {
		readyStatus = "True"
	}
	isReady := readyStatus == "True"
	reason := "KubeletNotReady"
	msg := "simulated node failure"
	if isReady {
		reason = "KubeletReady"
		msg = "kwok kubelet is posting ready status"
	}
	if message != nil {
		msg = *message
	}
	return Obj(
		K("type", "Ready"),
		K("status", readyStatus),
		K("reason", reason),
		K("message", msg),
	)
}

// ReadyConditionBool is a convenience wrapper around ReadyCondition for boolean readiness.
func ReadyConditionBool(ready bool, message *string) OrderedObj {
	if ready {
		return ReadyCondition("True", message)
	}
	return ReadyCondition("False", message)
}

// KWOKNodeOptions configures MakeKWOKNode.
type KWOKNodeOptions struct {
	Name   string
	UID    string
	Labels OrderedObj
	CPU    int
	MemGi  int
	// Pods defaults to 110 when <= 0.
	Pods int
	// AccelResource defaults to "google.com/tpu" when empty.
	AccelResource string
	// AccelCount, when non-nil, adds accelerator capacity and annotation fields.
	AccelCount *int
	// IncludeNodeResourceAnnotations defaults to true when nil.
	IncludeNodeResourceAnnotations *bool
	IncludePhase                   bool
	// ReadyStatus defaults to "True" when empty.
	ReadyStatus   string
	ReadyMessage  *string
	Unschedulable bool
	ExtraTaints   []OrderedObj
}

// MakeKWOKNode builds a simulated KWOK v1/Node manifest matching scenario_gen_common.make_kwok_node.
func MakeKWOKNode(opts KWOKNodeOptions) OrderedObj {
	pods := opts.Pods
	if pods <= 0 {
		pods = 110
	}
	accelResource := opts.AccelResource
	if accelResource == "" {
		accelResource = "google.com/tpu"
	}
	includeResAnns := true
	if opts.IncludeNodeResourceAnnotations != nil {
		includeResAnns = *opts.IncludeNodeResourceAnnotations
	}
	readyStatus := opts.ReadyStatus
	if readyStatus == "" {
		readyStatus = "True"
	}

	annotations := Obj(
		K("kwok.x-k8s.io/node", "fake"),
		K("node.alpha.kubernetes.io/ttl", "0"),
	)
	if includeResAnns {
		annotations.Set("kueue-optimizer.gke.io/node-cpu", strconv.Itoa(opts.CPU))
		annotations.Set("kueue-optimizer.gke.io/node-memory", fmt.Sprintf("%dGi", opts.MemGi))
		annotations.Set("kueue-optimizer.gke.io/node-pods", strconv.Itoa(pods))
		if opts.AccelCount != nil {
			annotations.Set("kueue-optimizer.gke.io/node-accel-resource", accelResource)
			annotations.Set("kueue-optimizer.gke.io/node-accel-count", strconv.Itoa(*opts.AccelCount))
		}
	}
	if readyStatus != "True" {
		annotations.Set("kueue-optimizer.gke.io/node-failed", "true")
	}

	capObj := Obj(
		K("cpu", strconv.Itoa(opts.CPU)),
		K("memory", fmt.Sprintf("%dGi", opts.MemGi)),
		K("pods", strconv.Itoa(pods)),
	)
	if opts.AccelCount != nil {
		capObj.Set(accelResource, strconv.Itoa(*opts.AccelCount))
	}

	spec := Obj()
	if opts.Unschedulable {
		spec.Set("unschedulable", true)
	}
	if len(opts.ExtraTaints) > 0 {
		taints := make([]OrderedObj, len(opts.ExtraTaints))
		for i, t := range opts.ExtraTaints {
			taints[i] = t.Clone()
		}
		spec.Set("taints", taints)
	}

	status := Obj()
	if opts.IncludePhase {
		status.Set("phase", "Running")
	}
	status.Set("capacity", capObj.Clone())
	status.Set("allocatable", capObj.Clone())
	status.Set("conditions", []OrderedObj{ReadyCondition(readyStatus, opts.ReadyMessage)})

	labels := opts.Labels.Clone()
	if labels == nil {
		labels = Obj()
	}
	return Obj(
		K("apiVersion", "v1"),
		K("kind", "Node"),
		K("metadata", Obj(
			K("name", opts.Name),
			K("uid", opts.UID),
			K("labels", labels),
			K("annotations", annotations),
		)),
		K("spec", spec),
		K("status", status),
	)
}
