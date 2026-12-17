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
	"fmt"
	"maps"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// CaptureClusterSaturationSnapshot captures exact Node capacities, Kueue Workloads
// (falling back from v1beta2 to v1beta1 on 404), and Pod phases. Returns nil on any non-200 or error.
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
// (falling back from v1beta2 to v1beta1 only on HTTP 404), and Pod phases, returning any error.
func (c *ChamberClient) CaptureClusterSaturationSnapshotWithError(
	ctx context.Context,
	evalEpoch float64,
	fastFail bool,
	timeout time.Duration,
	retiredServing []map[string]any,
	nodeTimeline []map[string]any,
) (map[string]any, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if evalEpoch <= 0 {
		evalEpoch = float64(time.Now().UnixNano()) / 1e9
	}
	var opts RequestOptions
	if fastFail {
		opts = FastFailRequestOptions(timeout)
	} else {
		opts = DefaultRequestOptions()
		if timeout > 0 {
			opts.Timeout = timeout
		}
	}

	nodes, err := c.ListItems(ctx, "/api/v1/nodes", opts)
	if err != nil {
		return nil, fmt.Errorf("list nodes for saturation snapshot: %w", err)
	}

	workloads, err := c.ListItems(ctx, "/apis/kueue.x-k8s.io/v1beta2/workloads", opts)
	if err != nil {
		if !IsStatusNotFound(err) {
			return nil, fmt.Errorf("list v1beta2 workloads for saturation snapshot: %w", err)
		}
		workloads, err = c.ListItems(ctx, "/apis/kueue.x-k8s.io/v1beta1/workloads", opts)
		if err != nil {
			return nil, fmt.Errorf("list v1beta1 workloads for saturation snapshot: %w", err)
		}
	}

	if len(retiredServing) > 0 {
		workloads = mergeRetiredServingWorkloads(workloads, retiredServing)
	}

	pods, err := c.ListItems(ctx, "/api/v1/pods", opts)
	if err != nil {
		return nil, fmt.Errorf("list pods for saturation snapshot: %w", err)
	}

	snapshot := map[string]any{
		"capturedAtEpoch": evalEpoch,
		"nodes":           nodes,
		"workloads":       workloads,
		"pods":            pods,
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
