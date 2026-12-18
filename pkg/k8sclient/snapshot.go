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
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var (
	WorkloadV1Beta2GVR              = k8sschema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "workloads"}
	WorkloadV1Beta1GVR              = k8sschema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta1", Resource: "workloads"}
	ClusterQueueV1Beta2GVR          = k8sschema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "clusterqueues"}
	WorkloadPriorityClassV1Beta2GVR = k8sschema.GroupVersionResource{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "workloadpriorityclasses"}
	JobSetV1Alpha2GVR               = k8sschema.GroupVersionResource{Group: "jobset.x-k8s.io", Version: "v1alpha2", Resource: "jobsets"}
)

// TypedClusterSnapshot holds typed Kubernetes and Kueue cluster state for metrics & saturation analysis.
type TypedClusterSnapshot struct {
	CapturedAtEpoch      float64
	Nodes                []corev1.Node
	Pods                 []corev1.Pod
	Workloads            []kueuev1beta2.Workload
	PriorityClasses      map[string]int32
	NodeCapacityTimeline []map[string]any
}

// DecodeTypedClusterSnapshot converts a JSON-compatible snapshot map into a TypedClusterSnapshot.
func DecodeTypedClusterSnapshot(raw map[string]any) *TypedClusterSnapshot {
	if len(raw) == 0 {
		return nil
	}
	snap := &TypedClusterSnapshot{
		PriorityClasses: make(map[string]int32),
	}
	if ep, ok := schema.AsFloat64(raw["capturedAtEpoch"]); ok {
		snap.CapturedAtEpoch = ep
	}
	for _, m := range schema.SliceOfMaps(raw["nodes"]) {
		var n corev1.Node
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(m, &n); err == nil {
			snap.Nodes = append(snap.Nodes, n)
		} else if b, merr := json.Marshal(m); merr == nil {
			if json.Unmarshal(b, &n) == nil {
				snap.Nodes = append(snap.Nodes, n)
			}
		}
	}
	for _, m := range schema.SliceOfMaps(raw["pods"]) {
		var p corev1.Pod
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(m, &p); err == nil {
			snap.Pods = append(snap.Pods, p)
		} else if b, merr := json.Marshal(m); merr == nil {
			if json.Unmarshal(b, &p) == nil {
				snap.Pods = append(snap.Pods, p)
			}
		}
	}
	for _, m := range schema.SliceOfMaps(raw["workloads"]) {
		var wl kueuev1beta2.Workload
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(m, &wl); err == nil {
			snap.Workloads = append(snap.Workloads, wl)
		} else if b, merr := json.Marshal(m); merr == nil {
			if json.Unmarshal(b, &wl) == nil {
				snap.Workloads = append(snap.Workloads, wl)
			}
		}
	}
	if pcs := schema.AsMap(raw["priorityClasses"]); pcs != nil {
		for k, v := range pcs {
			if iv, ok := schema.AsInt64(v); ok {
				snap.PriorityClasses[k] = int32(iv)
			}
		}
	}
	if tl := schema.SliceOfMaps(raw["nodeCapacityTimeline"]); len(tl) > 0 {
		snap.NodeCapacityTimeline = tl
	}
	return snap
}

func typedToUnstructuredMap(obj any) map[string]any {
	if u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj); err == nil {
		return u
	}
	b, err := json.Marshal(obj)
	if err != nil {
		return nil
	}
	var m map[string]any
	if json.Unmarshal(b, &m) != nil {
		return nil
	}
	return m
}

// CaptureClusterSaturationSnapshot captures exact Node capacities, Kueue Workloads
// (falling back from v1beta2 to v1beta1 on 404), Pod phases, and WorkloadPriorityClass values.
// Returns nil on any non-200 or error.
func (c *ChamberClient) CaptureClusterSaturationSnapshot(
	ctx context.Context,
	evalEpoch float64,
	fastFail bool,
	timeout time.Duration,
	retiredServing []map[string]any,
	nodeTimeline []map[string]any,
) map[string]any {
	snap, err := c.CaptureClusterSaturationSnapshotWithError(ctx, evalEpoch, fastFail, timeout, retiredServing, nodeTimeline)
	if err != nil {
		return nil
	}
	return snap
}

// CaptureClusterSaturationSnapshotWithError captures exact Node capacities, Kueue Workloads
// (falling back from v1beta2 to v1beta1 only on HTTP 404), Pod phases, and WorkloadPriorityClass
// numeric values using client-go typed & dynamic clients, returning any error.
func (c *ChamberClient) CaptureClusterSaturationSnapshotWithError(
	ctx context.Context,
	evalEpoch float64,
	fastFail bool,
	timeout time.Duration,
	retiredServing []map[string]any,
	nodeTimeline []map[string]any,
) (map[string]any, error) {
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

	var nodes []map[string]any
	var workloads []map[string]any
	var pods []map[string]any
	priorityClasses := map[string]int32{}

	if fastFail {
		opts := FastFailRequestOptions(timeout)
		var err error
		nodes, err = c.ListItems(reqCtx, "/api/v1/nodes", opts)
		if err != nil {
			return nil, fmt.Errorf("list nodes for saturation snapshot: %w", err)
		}
		workloads, err = c.ListItems(reqCtx, "/apis/kueue.x-k8s.io/v1beta2/workloads", opts)
		if err != nil {
			if !IsStatusNotFound(err) {
				return nil, fmt.Errorf("list v1beta2 workloads for saturation snapshot: %w", err)
			}
			workloads, err = c.ListItems(reqCtx, "/apis/kueue.x-k8s.io/v1beta1/workloads", opts)
			if err != nil {
				return nil, fmt.Errorf("list v1beta1 workloads for saturation snapshot: %w", err)
			}
		}
		pods, err = c.ListItems(reqCtx, "/api/v1/pods", opts)
		if err != nil {
			return nil, fmt.Errorf("list pods for saturation snapshot: %w", err)
		}
		if wpcItems, wpcErr := c.ListItems(reqCtx, "/apis/kueue.x-k8s.io/v1beta2/workloadpriorityclasses", opts); wpcErr == nil {
			for _, wpc := range wpcItems {
				if name := schema.MetaName(wpc); name != "" {
					if val, ok := schema.AsInt64(wpc["value"]); ok {
						priorityClasses[name] = int32(val)
					}
				}
			}
		}
	} else {
		nodeList, err := c.clientset.CoreV1().Nodes().List(reqCtx, metav1.ListOptions{})
		if err != nil {
			return nil, fmt.Errorf("list nodes for saturation snapshot: %w", err)
		}
		nodes = make([]map[string]any, 0, len(nodeList.Items))
		for i := range nodeList.Items {
			n := nodeList.Items[i]
			if n.APIVersion == "" {
				n.APIVersion = "v1"
			}
			if n.Kind == "" {
				n.Kind = "Node"
			}
			if m := typedToUnstructuredMap(&n); m != nil {
				nodes = append(nodes, m)
			}
		}

		wlList, err := c.dynamic.Resource(WorkloadV1Beta2GVR).List(reqCtx, metav1.ListOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return nil, fmt.Errorf("list v1beta2 workloads for saturation snapshot: %w", err)
			}
			wlList, err = c.dynamic.Resource(WorkloadV1Beta1GVR).List(reqCtx, metav1.ListOptions{})
			if err != nil {
				return nil, fmt.Errorf("list v1beta1 workloads for saturation snapshot: %w", err)
			}
		}
		workloads = unstructuredListToMaps(wlList)

		podList, err := c.clientset.CoreV1().Pods(metav1.NamespaceAll).List(reqCtx, metav1.ListOptions{})
		if err != nil {
			return nil, fmt.Errorf("list pods for saturation snapshot: %w", err)
		}
		pods = make([]map[string]any, 0, len(podList.Items))
		for i := range podList.Items {
			p := podList.Items[i]
			if p.APIVersion == "" {
				p.APIVersion = "v1"
			}
			if p.Kind == "" {
				p.Kind = "Pod"
			}
			if m := typedToUnstructuredMap(&p); m != nil {
				pods = append(pods, m)
			}
		}

		if wpcList, wpcErr := c.dynamic.Resource(WorkloadPriorityClassV1Beta2GVR).List(reqCtx, metav1.ListOptions{}); wpcErr == nil && wpcList != nil {
			for i := range wpcList.Items {
				name := wpcList.Items[i].GetName()
				if name == "" {
					continue
				}
				if val, ok := schema.AsInt64(wpcList.Items[i].Object["value"]); ok {
					priorityClasses[name] = int32(val)
				}
			}
		}
	}

	if len(retiredServing) > 0 {
		workloads = mergeRetiredServingWorkloads(workloads, retiredServing)
	}

	snapshot := map[string]any{
		"capturedAtEpoch": evalEpoch,
		"nodes":           nodes,
		"workloads":       workloads,
		"pods":            pods,
	}
	if len(priorityClasses) > 0 {
		pcMap := make(map[string]any, len(priorityClasses))
		for k, v := range priorityClasses {
			pcMap[k] = int64(v)
		}
		snapshot["priorityClasses"] = pcMap
	}
	if len(nodeTimeline) > 1 {
		timelineCopy := make([]map[string]any, len(nodeTimeline))
		for i, entry := range nodeTimeline {
			timelineCopy[i] = maps.Clone(entry)
		}
		snapshot["nodeCapacityTimeline"] = timelineCopy
	}
	return snapshot, nil
}

func unstructuredListToMaps(list *unstructured.UnstructuredList) []map[string]any {
	if list == nil || len(list.Items) == 0 {
		return []map[string]any{}
	}
	out := make([]map[string]any, 0, len(list.Items))
	for i := range list.Items {
		if list.Items[i].Object != nil {
			out = append(out, list.Items[i].Object)
		}
	}
	return out
}

func mergeRetiredServingWorkloads(live, retired []map[string]any) []map[string]any {
	retiredByKey := make(map[[2]string]map[string]any, len(retired))
	for _, rw := range retired {
		if rw == nil {
			continue
		}
		retiredByKey[workloadObjectKey(rw)] = rw
	}
	if len(retiredByKey) == 0 {
		return live
	}

	merged := make([]map[string]any, 0, len(live)+len(retiredByKey))
	replaced := make(map[[2]string]struct{}, len(retiredByKey))
	for _, w := range live {
		if w == nil {
			continue
		}
		wk := workloadObjectKey(w)
		if rw, ok := retiredByKey[wk]; ok {
			if isPreGCOwnerNotFound(w) {
				merged = append(merged, rw)
				replaced[wk] = struct{}{}
				continue
			}
			replaced[wk] = struct{}{}
		}
		merged = append(merged, w)
	}
	for _, key := range sortedPairKeysMap(retiredByKey) {
		if _, done := replaced[key]; !done {
			merged = append(merged, retiredByKey[key])
		}
	}
	return merged
}

func workloadObjectKey(w map[string]any) [2]string {
	ns := schema.MetaNamespace(w)
	if ns == "" {
		ns = "default"
	}
	return [2]string{ns, schema.MetaName(w)}
}

func isPreGCOwnerNotFound(w map[string]any) bool {
	cm := schema.GetCondition(w, "Finished")
	return cm != nil && schema.AsString(cm["status"]) == "True" && schema.AsString(cm["reason"]) == "OwnerNotFound"
}
