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
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestBuildWorkerTargetsValidation(t *testing.T) {
	if _, err := BuildWorkerTargetsFromArgs(nil, nil, nil, nil, nil, nil); err == nil {
		t.Errorf("expected error for empty worker namespaces")
	}
	if _, err := BuildWorkerTargetsFromArgs([]string{"ns-a", "ns-a"}, nil, nil, nil, nil, nil); err == nil {
		t.Errorf("expected error for duplicate worker namespaces")
	}
	if _, err := BuildWorkerTargetsFromArgs([]string{"ns-a"}, []string{"manager"}, nil, nil, nil, nil); err == nil {
		t.Errorf("expected error for reserved cluster name 'manager'")
	}
	basePort := 19091
	targets, err := BuildWorkerTargetsFromArgs([]string{"ns-a", "ns-b"}, nil, nil, nil, nil, &basePort)
	if err != nil || len(targets) != 2 || targets[0].ClusterName != "worker-01" || targets[1].PrometheusURL != "http://127.0.0.1:19092" {
		t.Fatalf("unexpected targets: %+v err=%v", targets, err)
	}
}

type mkFakeProm struct {
	rangeResp   []Series
	histRange   []Series
	instantResp map[string][]Series
	onQuery     func(expr string, evalTime float64)
}

func (f *mkFakeProm) QueryRange(_ context.Context, expr string, _, _, _ float64) ([]Series, error) {
	if expr == PromHistExpr {
		return f.histRange, nil
	}
	return f.rangeResp, nil
}

func (f *mkFakeProm) QueryInstant(_ context.Context, expr string, evalTime float64) ([]Series, error) {
	if f.onQuery != nil {
		f.onQuery(expr, evalTime)
	}
	return f.instantResp[expr], nil
}

func (f *mkFakeProm) Close() {}

func TestCollectMultiKueuePreSetErrorAndOfflineFallback(t *testing.T) {
	var factoryCalls atomic.Int32
	var queriedHistTime float64
	qEnd := 300.0
	bundle, err := CollectMultiKueueMetrics(context.Background(), MultiKueueCollectOptions{
		WorkerTargets: []WorkerTarget{
			{
				ClusterName:      "worker-01",
				ChamberNamespace: "mk-w1",
				PrometheusURL:    "http://127.0.0.1:19091",
				PrometheusError:  "pre-detected error", // #24: must NOT construct PrometheusClient!
				Snapshot:         &k8sclient.ClusterSnapshot{Nodes: []corev1.Node{makeNode("n1", "4", "8Gi", 90, 0)}},
			},
			{
				ClusterName:      "worker-02",
				ChamberNamespace: "mk-w2",
				PrometheusURL:    "http://127.0.0.1:19092",
				Snapshot:         &k8sclient.ClusterSnapshot{Nodes: []corev1.Node{makeNode("n2", "4", "8Gi", 90, 0)}},
			},
		},
		StartEpoch:         100,
		EndEpoch:           300,
		QueryEndEpoch:      &qEnd,
		Step:               1.0,
		OfflineWorkers:     map[string]bool{"worker-02": true},
		WorkerOutageEpochs: map[string]float64{"worker-02": 180.0},
		PromClientFactory: func(_ context.Context, opts PrometheusClientOptions) PromQuerier {
			factoryCalls.Add(1)
			if opts.Namespace != "" {
				t.Errorf("offline worker with explicit URL must pass empty namespace to PrometheusClient, got %q", opts.Namespace)
			}
			return &mkFakeProm{
				instantResp: map[string][]Series{
					PromCounterInstantExpr: {},
					PromHistExpr:           {}, // empty instant triggers query_range fallback!
				},
				histRange: []Series{
					{
						Metric: map[string]string{"__name__": "kueue_admission_wait_time_seconds_bucket", "priority_class": "high", "le": "1"},
						Values: []SamplePair{{120, "1"}, {170, "3"}},
					},
					{
						Metric: map[string]string{"__name__": "kueue_admission_wait_time_seconds_bucket", "priority_class": "high", "le": "+Inf"},
						Values: []SamplePair{{120, "1"}, {170, "3"}},
					},
				},
				onQuery: func(expr string, evalTime float64) {
					if expr == PromHistExpr && evalTime > 100 {
						queriedHistTime = evalTime
					}
				},
			}
		},
	})
	if err != nil {
		t.Fatalf("CollectMultiKueueMetrics failed: %v", err)
	}
	if factoryCalls.Load() != 1 {
		t.Errorf("#24 expected exactly 1 PrometheusClient creation (skipping worker-01 with pre-set error), got %d", factoryCalls.Load())
	}
	if bundle.Workers["worker-01"].PrometheusError != "pre-detected error" {
		t.Errorf("worker-01 pre-set error lost: %q", bundle.Workers["worker-01"].PrometheusError)
	}
	if queriedHistTime != 180.0 {
		t.Errorf("offline worker-02 should query outage epoch 180.0, got %v", queriedHistTime)
	}
	if len(bundle.Workers["worker-02"].EndHistByName["kueue_admission_wait_time_seconds_bucket"]) != 2 {
		t.Errorf("offline worker-02 query_range histogram fallback failed: %+v", bundle.Workers["worker-02"].EndHistByName)
	}
}

func TestMultiKueueQuotaAlignmentR2_20AndOutageGatingR2_24(t *testing.T) {
	// #20 + #21 + #24: async scrape offsets aligned onto fleet_grid; closed outage interval gates usage to 0
	// without carrying usage across the outage; job="kueue-metrics" up series takes precedence over self-scrape.
	upAt := 140.0
	bundle := &MultiKueueMetricsBundle{
		StartEpoch: 100,
		EndEpoch:   160,
		Step:       10,
		WorkerOutageIntervals: map[string][]OutageInterval{
			"worker-02": {{DownAt: 120, UpAt: &upAt}},
		},
		Workers: map[string]*ChamberMetricsPayload{
			"worker-01": {
				Name:      "worker-01",
				Namespace: "mk-w1",
				RangeByName: map[string][]Series{
					"up": {
						{Metric: map[string]string{"job": "kueue-metrics"}, Values: []SamplePair{{100, "1"}, {120, "1"}, {140, "1"}, {160, "1"}}},
					},
					"kueue_cluster_queue_nominal_quota": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {120, "10"}, {140, "10"}, {160, "10"}}},
					},
					"kueue_cluster_queue_resource_usage": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {120, "10"}, {140, "10"}, {160, "10"}}},
					},
				},
			},
			"worker-02": {
				Name:      "worker-02",
				Namespace: "mk-w2",
				RangeByName: map[string][]Series{
					"up": {
						// Self-scrape stays 1 while kueue-metrics drops to 0 during [120,140).
						{Metric: map[string]string{"job": "prometheus"}, Values: []SamplePair{{100, "1"}, {120, "1"}, {140, "1"}, {160, "1"}}},
						{Metric: map[string]string{"job": "kueue-metrics"}, Values: []SamplePair{{100, "1"}, {120, "0"}, {140, "1"}, {160, "1"}}},
					},
					"kueue_cluster_queue_nominal_quota": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {140, "10"}, {160, "10"}}},
					},
					"kueue_cluster_queue_resource_usage": {
						// Only scraped at 100 and 160 (async offset at 140 must NOT carry 100's value across the outage!).
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {160, "10"}}},
					},
				},
			},
		},
	}

	rows := AggregateWorkerQuotaUtilization(bundle)
	foundW2 := false
	for _, r := range rows {
		if r[0] == "Worker: worker-02/cq" {
			foundW2 = true
			// At 100: 10/10=100%; at 120 (down): 0/10=0%; at 140 (live idle scrape, no usage): 0/10=0%; at 160: 10/10=100% -> AVG = 50.00%
			if r[5] != "50.00%" {
				t.Errorf("#24 outage gating + live idle scrape for worker-02: want AVG 50.00%%, got %v", r)
			}
		}
	}
	if !foundW2 {
		t.Fatalf("missing Worker: worker-02/cq row: %+v", rows)
	}
}

func TestMultiKueueReportJSONSchemaSynthesisAndRendering(t *testing.T) {
	// Full MultiKueue report verifying:
	// - Section 1: absent dispatched counter -> N/A / 1, never fabricated (#21)
	// - Section 3: 3a == sum(3c) fallback + execution_time reset warning (#21)
	// - Section 4b: manager prometheus_error suppresses 4b
	// - Section 5: GC recovery via manager status.clusterName, stale worker reconciliation,
	//   management-local workload excluded, missing-snapshot worker excluded with warning.
	// - JSON output schema keys asserted by e2e-kind.yml.
	mgrWL1 := makeWorkload("wl-gc-done", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", map[string]string{AnnPodExecTime: "100"}, nil)},
		[]metav1.Condition{
			makeCond("Admitted", metav1.ConditionTrue, 100, "", ""),
			makeCond("Finished", metav1.ConditionTrue, 200, "Succeeded", ""),
		},
		func(w *kueuev1beta2.Workload) { w.Status.ClusterName = strPtr("worker-01") },
	)
	mgrLocalWL := makeWorkload("wl-local", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", map[string]string{AnnPodExecTime: "100"}, nil)},
		[]metav1.Condition{
			makeCond("Admitted", metav1.ConditionTrue, 100, "", ""),
			makeCond("Finished", metav1.ConditionTrue, 200, "Succeeded", ""),
		},
	)

	bundle := &MultiKueueMetricsBundle{
		StartEpoch:    100,
		EndEpoch:      200,
		QueryEndEpoch: 201,
		Step:          1,
		Manager: &ChamberMetricsPayload{
			Name:            "manager",
			Namespace:       "mk-mgr",
			PrometheusError: "manager prom unavailable",
			Snapshot: &k8sclient.ClusterSnapshot{
				Workloads: []kueuev1beta2.Workload{mgrWL1, mgrLocalWL},
			},
		},
		Workers: map[string]*ChamberMetricsPayload{
			"worker-01": {
				Name:      "worker-01",
				Namespace: "mk-w1",
				RangeByName: map[string][]Series{
					"kueue_admitted_workloads_total": {{Metric: map[string]string{"cluster_queue": "cq"}, Values: []SamplePair{{100, "0"}, {200, "1"}}}},
					"kueue_finished_workloads_total": {{Metric: map[string]string{"cluster_queue": "cq"}, Values: []SamplePair{{100, "0"}, {200, "1"}}}},
					"kueue_evicted_workloads_total":  {{Metric: map[string]string{"cluster_queue": "cq"}, Values: []SamplePair{{100, "0"}, {200, "0"}}}},
				},
				StartHistByName: map[string][]Series{
					"kueue_execution_time_seconds_bucket": {
						{Metric: map[string]string{"priority_class": "high", "le": "100"}, Value: &SamplePair{99, "5"}},
						{Metric: map[string]string{"priority_class": "high", "le": "+Inf"}, Value: &SamplePair{99, "5"}},
					},
				},
				EndHistByName: map[string][]Series{
					// Fallback to quota_reserved_wait + execution_time reset!
					"kueue_quota_reserved_wait_time_seconds_bucket": {
						{Metric: map[string]string{"priority_class": "high", "le": "1"}, Value: &SamplePair{201, "1"}},
						{Metric: map[string]string{"priority_class": "high", "le": "+Inf"}, Value: &SamplePair{201, "1"}},
					},
					"kueue_quota_reserved_wait_time_seconds_sum":   {{Metric: map[string]string{"priority_class": "high"}, Value: &SamplePair{201, "0.5"}}},
					"kueue_quota_reserved_wait_time_seconds_count": {{Metric: map[string]string{"priority_class": "high"}, Value: &SamplePair{201, "1"}}},
					"kueue_execution_time_seconds_bucket": {
						{Metric: map[string]string{"priority_class": "high", "le": "100"}, Value: &SamplePair{201, "1"}},
						{Metric: map[string]string{"priority_class": "high", "le": "+Inf"}, Value: &SamplePair{201, "1"}},
					},
					"kueue_execution_time_seconds_sum":   {{Metric: map[string]string{"priority_class": "high"}, Value: &SamplePair{201, "100"}}},
					"kueue_execution_time_seconds_count": {{Metric: map[string]string{"priority_class": "high"}, Value: &SamplePair{201, "1"}}},
				},
				Snapshot: &k8sclient.ClusterSnapshot{
					Nodes:     []corev1.Node{makeNode("n1", "4", "8Gi", 90, 0)},
					Workloads: []kueuev1beta2.Workload{}, // GC'd on worker-01 -> recovered from manager!
					Pods:      []corev1.Pod{},
				},
			},
			"worker-02": {
				Name:      "worker-02",
				Namespace: "mk-w2",
				Snapshot:  nil, // Missing snapshot -> excluded with warning!
			},
		},
	}

	report := ComputeMultiKueueReport(bundle, MultiKueueReportOptions{
		ManagerNamespace:  "mk-mgr",
		WorkloadNamespace: "ai-lab",
		JobSetCount:       1,
		TotalPods:         1,
	})

	if len(report.ManagerEvictionsSummary) != 0 {
		t.Errorf("manager prometheus_error should suppress Section 4b, got %v", report.ManagerEvictionsSummary)
	}
	if report.DispatchRows[0][3] != "N/A / 1" {
		t.Errorf("#21 absent dispatched counter must display 'N/A / 1', got %q", report.DispatchRows[0][3])
	}
	if report.Saturation.Provenance["worker-01"].ManagerRecoveredAfterGC != 1 {
		t.Errorf("expected 1 GC-recovered workload on worker-01, got %+v", report.Saturation.Provenance["worker-01"])
	}
	// Management-local wl-local excluded so worker-01 fleet CPU saturation is exactly 100.00%, NOT 200.00%!
	if len(report.Saturation.FleetRows) == 0 || report.Saturation.FleetRows[0][0] != "cpu" || report.Saturation.FleetRows[0][2] != "100.00%" {
		t.Errorf("expected 100.00%% fleet CPU saturation (no mgr-local inflation), got %+v", report.Saturation.FleetRows)
	}
	if len(report.Latencies.WorkerAdmissionWait) != 1 || len(report.Latencies.PerWorkerAdmissionWait) != 1 {
		t.Errorf("3a/3c quota_reserved fallback mismatch: %+v", report.Latencies)
	}
	if len(report.Latencies.ResetWarnings) != 1 || !strings.Contains(report.Latencies.ResetWarnings[0], "worker-01: kueue_execution_time_seconds") {
		t.Errorf("expected execution_time reset warning prefixed with worker-01, got %v", report.Latencies.ResetWarnings)
	}

	var buf bytes.Buffer
	PrintMultiKueueReport(&buf, report)
	rendered := buf.String()
	for _, want := range []string{
		"MULTIKUEUE FLEET & WORKER STATISTICS REPORT",
		"=== 1. MultiKueue Dispatch & Per-Worker Load Balance ===",
		"=== 2. Aggregated Worker ClusterQueue & Cohort Quota Utilization ===",
		"=== 3. Aggregated Wait & Execution Latency Across Workers & Manager ===",
		"=== 4. Aggregated Worker Evictions, Reclaims & Preemptions ===",
		"=== 5. Fleet & Per-Worker Effective Uninterrupted Physical Saturation ===",
		"-- 5a. Worker Fleet Total Saturation --",
		"-- 5b. Worker Cluster 'worker-01' Saturation (live_wl=0, mgr_gc_recovered=1) --",
	} {
		if !strings.Contains(rendered, want) {
			t.Errorf("MultiKueue report missing %q", want)
		}
	}

	// Verify exact JSON schema via WriteReportJSON.
	jsonPath := filepath.Join(t.TempDir(), "nested", "report.json")
	if err := WriteReportJSON(jsonPath, report); err != nil {
		t.Fatalf("WriteReportJSON failed: %v", err)
	}
	rawJSON, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("invalid JSON output: %v", err)
	}
	meta := schema.AsMap(decoded["metadata"])
	ds := schema.AsMap(decoded["dispatchSummary"])
	if int(meta["workerCount"].(float64)) != 2 || int(meta["jobsetCount"].(float64)) != 1 {
		t.Errorf("JSON metadata mismatch: %v", meta)
	}
	if len(meta["collectionWarnings"].([]any)) < 2 {
		t.Errorf("expected collectionWarnings for manager prom + missing worker-02 snapshot, got %v", meta["collectionWarnings"])
	}
	if int(ds["totalNodes"].(float64)) != 1 || int(ds["totalWorkerFinished"].(float64)) != 1 {
		t.Errorf("JSON dispatchSummary mismatch: %v", ds)
	}
	// Verify empty arrays serialize as [] instead of null!
	if decoded["managerQuotaRows"] == nil || decoded["managerEvictionsSummary"] == nil {
		t.Errorf("empty slice fields must serialize as [] instead of null")
	}
}

func TestMultiKueueManagerlessRankStaleReconAndTimelineParity(t *testing.T) {
	// #24 managerless multikueue-origin dedup: finished online worker (rank 3) beats stale offline copy (rank 0).
	mkLabels := map[string]string{"kueue.x-k8s.io/multikueue-origin": "multikueue"}
	w1StaleWL := makeWorkload("wl-failover", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", map[string]string{AnnPodExecTime: "100"}, nil)},
		[]metav1.Condition{makeCond("Admitted", metav1.ConditionTrue, 100, "", "")},
		func(w *kueuev1beta2.Workload) { w.Labels = mkLabels },
	)
	w2DoneWL := makeWorkload("wl-failover", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", map[string]string{AnnPodExecTime: "100"}, nil)},
		[]metav1.Condition{
			makeCond("Admitted", metav1.ConditionTrue, 100, "", ""),
			makeCond("Finished", metav1.ConditionTrue, 200, "Succeeded", ""),
		},
		func(w *kueuev1beta2.Workload) { w.Labels = mkLabels },
	)
	bundle := &MultiKueueMetricsBundle{
		StartEpoch:     100,
		EndEpoch:       200,
		Step:           1,
		OfflineWorkers: map[string]bool{"worker-01": true},
		Workers: map[string]*ChamberMetricsPayload{
			"worker-01": {
				Name:      "worker-01",
				Namespace: "mk-w1",
				Snapshot: &k8sclient.ClusterSnapshot{
					CapturedAtEpoch: 150.0,
					Nodes:           []corev1.Node{makeNode("n1", "4", "8Gi", 90, 0)},
					Workloads:       []kueuev1beta2.Workload{w1StaleWL},
					Pods: []corev1.Pod{
						// Stale infra-pod must be stripped on offline worker!
						{
							ObjectMeta: metav1.ObjectMeta{Name: "infra-stale", Namespace: "infra-pods"},
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{
										Name: "c",
										Resources: corev1.ResourceRequirements{
											Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
										},
									},
								},
							},
							Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: epochTimePtr(100)},
						},
					},
				},
			},
			"worker-02": {
				Name:      "worker-02",
				Namespace: "mk-w2",
				Snapshot: &k8sclient.ClusterSnapshot{
					CapturedAtEpoch: 200.0,
					NodeCapacityTimeline: []k8sclient.NodeCapacityPoint{
						{Epoch: 100.0, Capacity: map[string]float64{"cpu": 4.0}},
					},
					Nodes:     []corev1.Node{makeNode("n2", "4", "8Gi", 90, 0)},
					Workloads: []kueuev1beta2.Workload{w2DoneWL},
					Pods:      []corev1.Pod{},
				},
			},
			"worker-03": {
				// Valid 0-node scale-to-zero worker with pending workload: parity between fleetSnap and AggregateFleetSaturation.
				Name:      "worker-03",
				Namespace: "mk-w3",
				Snapshot: &k8sclient.ClusterSnapshot{
					CapturedAtEpoch: 200.0,
					Nodes:           []corev1.Node{},
					Workloads: []kueuev1beta2.Workload{
						makeWorkload("wl-pend", "ai-lab", []kueuev1beta2.PodSet{makePodSet("main", 1, "2", nil, nil)}, nil),
					},
					Pods: []corev1.Pod{},
				},
			},
		},
	}

	wSnaps, _, _, _, _ := reconcileMultiKueueTypedSnapshots(bundle)
	if len(wSnaps["worker-01"].Pods) != 0 {
		t.Errorf("stale offline worker-01 should have infra-pods stripped")
	}
	if len(wSnaps["worker-01"].Workloads) != 0 {
		t.Errorf("#24 managerless dedup should drop stale worker-01 copy in favor of finished worker-02")
	}

	satFleet := AggregateFleetSaturation(bundle)
	// Total fleet CPU = 4 (worker-01 nodes) + 4 (worker-02 timeline) = 8; only worker-02's 4-cpu finished workload counts -> 50.00%.
	if len(satFleet.FleetRows) == 0 || satFleet.FleetRows[0][0] != "cpu" || satFleet.FleetRows[0][1] != "8 cores" || satFleet.FleetRows[0][2] != "50.00%" {
		t.Errorf("expected 50.00%% fleet CPU saturation on 8-core capacity, got %+v", satFleet.FleetRows)
	}
	if !strings.Contains(satFleet.FleetSubtitle, "completed=1 [1 pods]") || !strings.Contains(satFleet.FleetSubtitle, "Unadmitted: 1 [1 pods]") {
		t.Errorf("expected completed=1 and scale-to-zero worker-03 Unadmitted=1 in fleet subtitle, got %s", satFleet.FleetSubtitle)
	}
	if strings.Contains(satFleet.FleetSubtitle, "Initial Infra Pods") {
		t.Errorf("stale offline worker-01 infra-pod should not appear in fleet subtitle, got %s", satFleet.FleetSubtitle)
	}
}

func TestMultiKueuePlacementWarningsSeparateFromCollectionWarnings(t *testing.T) {
	bundle := &MultiKueueMetricsBundle{
		StartEpoch:    100.0,
		EndEpoch:      200.0,
		QueryEndEpoch: 200.0,
		Step:          1.0,
		Manager: &ChamberMetricsPayload{
			Name:      "management",
			Namespace: "ci-mk01-mgr",
			Snapshot:  &k8sclient.ClusterSnapshot{CapturedAtEpoch: 200.0},
		},
		Workers: map[string]*ChamberMetricsPayload{
			"worker-01": {
				Name:      "worker-01",
				Namespace: "ci-mk01-worker-01",
				Snapshot:  &k8sclient.ClusterSnapshot{CapturedAtEpoch: 200.0},
			},
		},
	}

	placementWarn := `Host-node co-location across chambers: kueue-controller-manager in 'ci-mk01-mgr' shares node "kind-control-plane" with chamber(s) [ci-mk01-worker-01]`
	report := ComputeMultiKueueReport(bundle, MultiKueueReportOptions{
		ManagerNamespace:  "ci-mk01-mgr",
		WorkloadNamespace: "ai-lab",
		PlacementWarnings: []string{placementWarn},
	})
	if len(report.Metadata.PlacementWarnings) != 1 || report.Metadata.PlacementWarnings[0] != placementWarn {
		t.Errorf("expected placementWarnings preserved in metadata, got %v", report.Metadata.PlacementWarnings)
	}
	if len(report.Metadata.CollectionWarnings) != 0 {
		t.Errorf("expected placementWarnings NOT to pollute metadata.collectionWarnings, got %v", report.Metadata.CollectionWarnings)
	}

	var buf bytes.Buffer
	PrintMultiKueueReport(&buf, report)
	if !strings.Contains(buf.String(), "WARNING Placement:    "+placementWarn) {
		t.Errorf("expected WARNING Placement line in MultiKueue text report, got:\n%s", buf.String())
	}
}
