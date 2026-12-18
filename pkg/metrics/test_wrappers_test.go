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
	"math"

	corev1 "k8s.io/api/core/v1"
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
) *k8sclient.ClusterSnapshot {
	snap, _ := loadOrFetchClusterSnapshotWithError(ctx, snapshotJSONPath, chamberNamespace, kubeconfigPath, rootDir)
	return snap
}

func FetchClusterSnapshotFromClient(ctx context.Context, client *k8sclient.ChamberClient) *k8sclient.ClusterSnapshot {
	snap, err := FetchClusterSnapshotFromClientWithError(ctx, client)
	if err != nil {
		return nil
	}
	return snap
}

func IntegrateClusterCapacity(
	nodes []corev1.Node,
	startEpoch, endEpoch float64,
	nodeTimeline []k8sclient.NodeCapacityPoint,
) (map[string]float64, map[string]float64) {
	return integrateTypedClusterCapacity(nodes, startEpoch, endEpoch, nodeTimeline)
}

func ComputeEffectiveClusterSaturation(snapshot *k8sclient.ClusterSnapshot, startEpoch, endEpoch float64) ([][]string, string) {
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
	wl *kueuev1beta2.Workload,
	assocPods []*corev1.Pod,
	startEpoch, endEpoch float64,
) WorkloadSaturationClassification {
	return classifyTypedWorkloadForSaturation(wl, assocPods, startEpoch, endEpoch)
}

func ExtractWorkloadPodSetSlices(wl *kueuev1beta2.Workload, assocPods []*corev1.Pod) []PodSetSlice {
	return extractTypedWorkloadPodSetSlices(wl, assocPods)
}
