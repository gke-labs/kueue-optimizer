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

package metrics

import (
	"context"
	"encoding/json"
	"math"
	"reflect"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

func (c *PrometheusClient) ConnErr() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connErr
}

func CounterSeriesTotalIncrease(series Series, start float64) float64 {
	return CounterSeriesTotalIncreaseInWindow(series, start, math.Inf(1))
}

func ReportCounter(seriesList []Series, start, end, step, windowSec float64) []CounterRow {
	return ReportCounterWithQueryEnd(seriesList, start, end, end, step, windowSec)
}

func ComputeEvictionsAndReclaimsStats(rangeByName map[string][]Series, start float64) EvictionsAndReclaimsStats {
	return ComputeEvictionsAndReclaimsStatsInWindow(rangeByName, start, math.Inf(1))
}

func ReportAggregatedWaitTimeByPriority(
	endByName map[string][]Series,
	startByName map[string][]Series,
	metricName string,
	resetWarnings *[]string,
) [][]string {
	return ReportAggregatedWaitTimeByPriorityWithValues(endByName, startByName, metricName, nil, resetWarnings)
}

func sumCounterByCluster(seriesList []Series, startEpoch float64, clusterLabel string) map[string]float64 {
	return sumCounterByClusterInWindow(seriesList, startEpoch, math.Inf(1), clusterLabel)
}

func LoadOrFetchClusterSnapshot(
	ctx context.Context,
	snapshotJSONPath string,
	chamberNamespace string,
	kubeconfigPath string,
	rootDir string,
) map[string]any {
	snap, _ := loadOrFetchClusterSnapshotWithError(ctx, snapshotJSONPath, chamberNamespace, kubeconfigPath, rootDir)
	return snap
}

func FetchClusterSnapshotFromClient(ctx context.Context, client *k8sclient.ChamberClient) map[string]any {
	snap, err := FetchClusterSnapshotFromClientWithError(ctx, client)
	if err != nil {
		return nil
	}
	return snap
}

func IntegrateClusterCapacity(
	nodes []map[string]any,
	startEpoch, endEpoch float64,
	nodeTimeline []map[string]any,
) (map[string]float64, map[string]float64) {
	typedNodes := make([]corev1.Node, 0, len(nodes))
	for _, m := range nodes {
		if n := decodeTypedNode(m); n != nil {
			typedNodes = append(typedNodes, *n)
		}
	}
	return integrateTypedClusterCapacity(typedNodes, startEpoch, endEpoch, nodeTimeline)
}

func ComputeEffectiveClusterSaturation(snapshot map[string]any, startEpoch, endEpoch float64) ([][]string, string) {
	evalDuration, ok := validEvalWindow(startEpoch, endEpoch)
	if !ok {
		return [][]string{}, ""
	}
	comp := ComputeSaturationComponents(snapshot, startEpoch, endEpoch)
	if comp == nil {
		return [][]string{}, ""
	}
	return FormatSaturationReport(comp.CapResSec, comp.AvgCap, comp.Acc, evalDuration)
}

func ClassifyWorkloadForSaturation(
	wl map[string]any,
	assocPods []map[string]any,
	startEpoch, endEpoch float64,
) WorkloadSaturationClassification {
	return classifyTypedWorkloadForSaturation(decodeTypedWorkload(wl), decodeTypedPodSlice(assocPods), startEpoch, endEpoch)
}

func ExtractWorkloadPodSetSlices(wl map[string]any, assocPods []map[string]any) []PodSetSlice {
	return extractTypedWorkloadPodSetSlices(decodeTypedWorkload(wl), decodeTypedPodSlice(assocPods))
}

func ComputeExactWorkloadWaitTimesFromSnapshot(snapshot map[string]any, startEpoch, endEpoch float64) *ExactWorkloadWaitSummary {
	if snapshot == nil {
		return nil
	}
	return ComputeExactWorkloadWaitTimes(
		k8sclient.DecodeTypedClusterSnapshot(snapshot),
		startEpoch,
		endEpoch,
		extractLegacyPriorityClassNames(snapshot),
	)
}

func decodeTypedObject[T any](m map[string]any) *T {
	if len(m) == 0 {
		return nil
	}
	var obj T
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(m, &obj); err == nil {
		return &obj
	}
	if b, err := json.Marshal(m); err == nil {
		if json.Unmarshal(b, &obj) == nil {
			return &obj
		}
	}
	return nil
}

func decodeTypedWorkload(m map[string]any) *kueuev1beta2.Workload {
	return decodeTypedObject[kueuev1beta2.Workload](m)
}

func decodeTypedPod(m map[string]any) *corev1.Pod {
	return decodeTypedObject[corev1.Pod](m)
}

func decodeTypedPodSlice(rawPods []map[string]any) []*corev1.Pod {
	if len(rawPods) == 0 {
		return nil
	}
	cache := make(map[uintptr]*corev1.Pod, len(rawPods))
	out := make([]*corev1.Pod, 0, len(rawPods))
	for _, m := range rawPods {
		if m == nil {
			continue
		}
		ptr := reflect.ValueOf(m).Pointer()
		if cached, ok := cache[ptr]; ok {
			out = append(out, cached)
			continue
		}
		if p := decodeTypedPod(m); p != nil {
			cache[ptr] = p
			out = append(out, p)
		}
	}
	return out
}

func decodeTypedNode(m map[string]any) *corev1.Node {
	return decodeTypedObject[corev1.Node](m)
}
