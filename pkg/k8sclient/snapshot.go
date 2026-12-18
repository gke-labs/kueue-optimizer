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

package k8sclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// NodeCapacityPoint records aggregate cluster capacity at a given Unix epoch second.
type NodeCapacityPoint struct {
	Epoch    float64            `json:"epoch"`
	Capacity map[string]float64 `json:"capacity"`
}

// Clone returns a copy of p with a cloned Capacity map.
func (p NodeCapacityPoint) Clone() NodeCapacityPoint {
	return NodeCapacityPoint{
		Epoch:    p.Epoch,
		Capacity: maps.Clone(p.Capacity),
	}
}

func isJSONNullOrEmpty(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null"))
}

func parseJSONFiniteFloat(raw json.RawMessage) (float64, bool) {
	if isJSONNullOrEmpty(raw) {
		return 0, false
	}
	var f float64
	if json.Unmarshal(raw, &f) == nil {
		return f, !math.IsNaN(f) && !math.IsInf(f, 0)
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		parsed, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		return parsed, err == nil && !math.IsNaN(parsed) && !math.IsInf(parsed, 0)
	}
	return 0, false
}

// UnmarshalJSON decodes a NodeCapacityPoint, accepting numeric or string "epoch" values
// and reading resource entries from "capacity" (or fallback "allocatable") as finite positive
// numbers (preserved verbatim) or Kubernetes quantity strings (converted via schema.ParseK8sQuantity),
// skipping "ephemeral-storage" and null entries.
func (p *NodeCapacityPoint) UnmarshalJSON(data []byte) error {
	if isJSONNullOrEmpty(data) {
		return nil
	}
	var raw struct {
		Epoch       json.RawMessage `json:"epoch"`
		Capacity    json.RawMessage `json:"capacity"`
		Allocatable json.RawMessage `json:"allocatable"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	ep, ok := parseJSONFiniteFloat(raw.Epoch)
	if !ok {
		return errors.New("node capacity point missing valid finite epoch")
	}

	capRaw := raw.Capacity
	if isJSONNullOrEmpty(capRaw) {
		capRaw = raw.Allocatable
	}
	outCap := make(map[string]float64)
	if !isJSONNullOrEmpty(capRaw) {
		var entries map[string]json.RawMessage
		if json.Unmarshal(capRaw, &entries) == nil {
			for rk, rv := range entries {
				if rk == string(corev1.ResourceEphemeralStorage) || isJSONNullOrEmpty(rv) {
					continue
				}
				var val float64
				var num float64
				if json.Unmarshal(rv, &num) == nil {
					val = num
				} else {
					var s string
					if json.Unmarshal(rv, &s) == nil {
						val = schema.ParseK8sQuantity(s, rk)
					}
				}
				if !math.IsNaN(val) && !math.IsInf(val, 0) && val > 0.0 {
					outCap[rk] = val
				}
			}
		}
	}

	*p = NodeCapacityPoint{
		Epoch:    ep,
		Capacity: outCap,
	}
	return nil
}

// ClusterSnapshot holds typed Kubernetes and Kueue cluster state for metrics and saturation analysis.
type ClusterSnapshot struct {
	CapturedAtEpoch          float64                 `json:"capturedAtEpoch"`
	Nodes                    []corev1.Node           `json:"nodes"`
	Pods                     []corev1.Pod            `json:"pods"`
	Workloads                []kueuev1beta2.Workload `json:"workloads"`
	PriorityClasses          map[string]int32        `json:"priorityClasses,omitempty"`
	NodeCapacityTimeline     []NodeCapacityPoint     `json:"nodeCapacityTimeline,omitempty"`
	LegacyPriorityClassNames map[[2]string]string    `json:"-"`
}

// UnmarshalJSON decodes a ClusterSnapshot, populating LegacyPriorityClassNames from any
// legacy v1beta1 spec.priorityClassName fields on raw workload objects and skipping null or
// malformed-epoch entries in nodeCapacityTimeline.
func (s *ClusterSnapshot) UnmarshalJSON(data []byte) error {
	if isJSONNullOrEmpty(data) {
		return nil
	}
	type snapshotAlias struct {
		CapturedAtEpoch      float64                 `json:"capturedAtEpoch"`
		Nodes                []corev1.Node           `json:"nodes"`
		Pods                 []corev1.Pod            `json:"pods"`
		Workloads            []kueuev1beta2.Workload `json:"workloads"`
		PriorityClasses      map[string]int32        `json:"priorityClasses,omitempty"`
		NodeCapacityTimeline []json.RawMessage       `json:"nodeCapacityTimeline,omitempty"`
	}
	var aux snapshotAlias
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}

	var legacy map[[2]string]string
	var rawWorkloads struct {
		Workloads []json.RawMessage `json:"workloads"`
	}
	if json.Unmarshal(data, &rawWorkloads) == nil && len(rawWorkloads.Workloads) > 0 {
		type legacyWorkloadProbe struct {
			Metadata struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
			Spec struct {
				PriorityClassName string `json:"priorityClassName"`
			} `json:"spec"`
		}
		for _, rw := range rawWorkloads.Workloads {
			if isJSONNullOrEmpty(rw) {
				continue
			}
			var probe legacyWorkloadProbe
			if json.Unmarshal(rw, &probe) != nil {
				continue
			}
			if pcName := strings.TrimSpace(probe.Spec.PriorityClassName); pcName != "" {
				if legacy == nil {
					legacy = make(map[[2]string]string)
				}
				ns := probe.Metadata.Namespace
				if ns == "" {
					ns = schema.DefaultNamespace
				}
				legacy[[2]string{ns, probe.Metadata.Name}] = pcName
			}
		}
	}

	var timeline []NodeCapacityPoint
	if len(aux.NodeCapacityTimeline) > 0 {
		timeline = make([]NodeCapacityPoint, 0, len(aux.NodeCapacityTimeline))
		for _, rawPt := range aux.NodeCapacityTimeline {
			if isJSONNullOrEmpty(rawPt) {
				continue
			}
			var pt NodeCapacityPoint
			if json.Unmarshal(rawPt, &pt) == nil {
				timeline = append(timeline, pt)
			}
		}
		if len(timeline) == 0 {
			timeline = nil
		}
	}

	priorityClasses := aux.PriorityClasses
	if priorityClasses == nil {
		priorityClasses = make(map[string]int32)
	}

	*s = ClusterSnapshot{
		CapturedAtEpoch:          aux.CapturedAtEpoch,
		Nodes:                    aux.Nodes,
		Pods:                     aux.Pods,
		Workloads:                aux.Workloads,
		PriorityClasses:          priorityClasses,
		NodeCapacityTimeline:     timeline,
		LegacyPriorityClassNames: legacy,
	}
	return nil
}

// UnmarshalClusterSnapshot decodes a JSON cluster snapshot after verifying that the top-level
// value is a non-null JSON object containing at least "nodes" or "workloads".
func UnmarshalClusterSnapshot(data []byte) (*ClusterSnapshot, error) {
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(data, &probe); err != nil {
		return nil, err
	}
	if probe == nil {
		return nil, errors.New("cluster snapshot JSON must be an object, got null")
	}
	_, hasNodes := probe["nodes"]
	_, hasWorkloads := probe["workloads"]
	if !hasNodes && !hasWorkloads {
		return nil, errors.New(`cluster snapshot JSON must contain "nodes" or "workloads"`)
	}
	var snap ClusterSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

// CaptureClusterSaturationSnapshot captures exact Node capacities, Kueue Workloads
// (falling back from v1beta2 to v1beta1 only on HTTP 404), Pod phases, and WorkloadPriorityClass
// values. Returns nil on any error.
func (c *ChamberClient) CaptureClusterSaturationSnapshot(
	ctx context.Context,
	evalEpoch float64,
	fastFail bool,
	timeout time.Duration,
	retiredServing []kueuev1beta2.Workload,
	nodeTimeline []NodeCapacityPoint,
) *ClusterSnapshot {
	snap, err := c.CaptureClusterSaturationSnapshotWithError(ctx, evalEpoch, fastFail, timeout, retiredServing, nodeTimeline)
	if err != nil {
		return nil
	}
	return snap
}

// CaptureClusterSaturationSnapshotWithError captures exact Node capacities, Kueue Workloads
// (falling back from v1beta2 to v1beta1 only on HTTP 404), Pod phases, and WorkloadPriorityClass
// numeric values using typed client-go, Kueue, and dynamic clients, returning any error.
func (c *ChamberClient) CaptureClusterSaturationSnapshotWithError(
	ctx context.Context,
	evalEpoch float64,
	fastFail bool,
	timeout time.Duration,
	retiredServing []kueuev1beta2.Workload,
	nodeTimeline []NodeCapacityPoint,
) (*ClusterSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if evalEpoch <= 0 {
		evalEpoch = float64(time.Now().UnixNano()) / 1e9
	}
	if timeout <= 0 {
		if fastFail {
			timeout = 15 * time.Second
		} else {
			timeout = defaultChamberRequestTimeout
		}
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if fastFail {
		reqCtx = WithFastFail(reqCtx)
	}

	nodeList, err := c.clientset.CoreV1().Nodes().List(reqCtx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list nodes for saturation snapshot: %w", err)
	}
	nodes := nodeList.Items
	if nodes == nil {
		nodes = []corev1.Node{}
	}
	for i := range nodes {
		if nodes[i].APIVersion == "" {
			nodes[i].APIVersion = corev1.SchemeGroupVersion.String()
		}
		if nodes[i].Kind == "" {
			nodes[i].Kind = "Node"
		}
	}

	var workloads []kueuev1beta2.Workload
	var legacyPriorityClassNames map[[2]string]string
	wlList, err := c.kueue.KueueV1beta2().Workloads(metav1.NamespaceAll).List(reqCtx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("list v1beta2 workloads for saturation snapshot: %w", err)
		}
		uList, fbErr := c.dynamic.Resource(WorkloadV1Beta1GVR).List(reqCtx, metav1.ListOptions{})
		if fbErr != nil {
			return nil, fmt.Errorf("list v1beta1 workloads for saturation snapshot: %w", fbErr)
		}
		if uList == nil || len(uList.Items) == 0 {
			workloads = []kueuev1beta2.Workload{}
		} else {
			workloads = make([]kueuev1beta2.Workload, 0, len(uList.Items))
			for i := range uList.Items {
				item := &uList.Items[i]
				decoded, decErr := schema.FromUnstructured[kueuev1beta2.Workload](item)
				if decErr != nil {
					return nil, fmt.Errorf("decode v1beta1 workload %q for saturation snapshot: %w", item.GetName(), decErr)
				}
				if decoded == nil {
					continue
				}
				if pcName, found, _ := unstructured.NestedString(item.Object, "spec", "priorityClassName"); found {
					if trimmed := strings.TrimSpace(pcName); trimmed != "" {
						if legacyPriorityClassNames == nil {
							legacyPriorityClassNames = make(map[[2]string]string)
						}
						legacyPriorityClassNames[workloadObjectKey(*decoded)] = trimmed
					}
				}
				workloads = append(workloads, *decoded)
			}
		}
	} else {
		workloads = wlList.Items
		if workloads == nil {
			workloads = []kueuev1beta2.Workload{}
		}
	}
	for i := range workloads {
		if workloads[i].APIVersion == "" {
			workloads[i].APIVersion = kueuev1beta2.SchemeGroupVersion.String()
		}
		if workloads[i].Kind == "" {
			workloads[i].Kind = "Workload"
		}
	}

	podList, err := c.clientset.CoreV1().Pods(metav1.NamespaceAll).List(reqCtx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list pods for saturation snapshot: %w", err)
	}
	pods := podList.Items
	if pods == nil {
		pods = []corev1.Pod{}
	}
	for i := range pods {
		if pods[i].APIVersion == "" {
			pods[i].APIVersion = corev1.SchemeGroupVersion.String()
		}
		if pods[i].Kind == "" {
			pods[i].Kind = "Pod"
		}
	}

	priorityClasses := make(map[string]int32)
	if wpcList, wpcErr := c.kueue.KueueV1beta2().WorkloadPriorityClasses().List(reqCtx, metav1.ListOptions{}); wpcErr == nil && wpcList != nil {
		for i := range wpcList.Items {
			if name := wpcList.Items[i].Name; name != "" {
				priorityClasses[name] = wpcList.Items[i].Value
			}
		}
	}

	if len(retiredServing) > 0 {
		workloads = mergeRetiredServingWorkloads(workloads, retiredServing)
	}

	var timelineCopy []NodeCapacityPoint
	if len(nodeTimeline) > 1 {
		timelineCopy = make([]NodeCapacityPoint, len(nodeTimeline))
		for i, entry := range nodeTimeline {
			timelineCopy[i] = entry.Clone()
		}
	}

	return &ClusterSnapshot{
		CapturedAtEpoch:          evalEpoch,
		Nodes:                    nodes,
		Pods:                     pods,
		Workloads:                workloads,
		PriorityClasses:          priorityClasses,
		NodeCapacityTimeline:     timelineCopy,
		LegacyPriorityClassNames: legacyPriorityClassNames,
	}, nil
}

func mergeRetiredServingWorkloads(live, retired []kueuev1beta2.Workload) []kueuev1beta2.Workload {
	retiredByKey := make(map[[2]string]kueuev1beta2.Workload, len(retired))
	for i := range retired {
		retiredByKey[workloadObjectKey(retired[i])] = retired[i]
	}
	if len(retiredByKey) == 0 {
		return live
	}

	merged := make([]kueuev1beta2.Workload, 0, len(live)+len(retiredByKey))
	replaced := make(map[[2]string]struct{}, len(retiredByKey))
	for i := range live {
		wk := workloadObjectKey(live[i])
		if rw, ok := retiredByKey[wk]; ok {
			replaced[wk] = struct{}{}
			if isPreGCOwnerNotFound(live[i]) {
				merged = append(merged, rw)
				continue
			}
		}
		merged = append(merged, live[i])
	}
	for _, key := range sortedPairKeysMap(retiredByKey) {
		if _, done := replaced[key]; !done {
			merged = append(merged, retiredByKey[key])
		}
	}
	return merged
}

func workloadObjectKey(w kueuev1beta2.Workload) [2]string {
	ns := w.Namespace
	if ns == "" {
		ns = schema.DefaultNamespace
	}
	return [2]string{ns, w.Name}
}

func isPreGCOwnerNotFound(w kueuev1beta2.Workload) bool {
	if !schema.HasMetaConditionStatus(w.Status.Conditions, "Finished", metav1.ConditionTrue) {
		return false
	}
	for i := len(w.Status.Conditions) - 1; i >= 0; i-- {
		cond := w.Status.Conditions[i]
		if cond.Type == "Finished" {
			return cond.Status == metav1.ConditionTrue && cond.Reason == "OwnerNotFound"
		}
	}
	return false
}
