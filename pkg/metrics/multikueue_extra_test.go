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
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestMultiKueueStaleWorkerReconciliationAndNilSafety(t *testing.T) {
	// 1. reconcileWorkerWorkloadWithManager:
	// (a) Manager terminal (Finished/Evicted/Preempted) overrides worker copy.
	wAdm := makeWorkload("wl-1", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", map[string]string{AnnPodExecTime: "100"}, nil)},
		[]metav1.Condition{makeCond("Admitted", metav1.ConditionTrue, 100, "", "")},
	)
	mFin := makeWorkload("wl-1", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", map[string]string{AnnPodExecTime: "100"}, nil)},
		[]metav1.Condition{
			makeCond("Admitted", metav1.ConditionTrue, 100, "", ""),
			makeCond("Finished", metav1.ConditionTrue, 180, "Succeeded", ""),
		},
		func(w *kueuev1beta2.Workload) { w.Status.ClusterName = strPtr("worker-01") },
	)
	if got := reconcileTypedWorkerWorkloadWithManager(&wAdm, &mFin, false); !schema.HasMetaConditionTrue(got.Status.Conditions, "Finished") {
		t.Errorf("manager terminal Finished must override worker copy")
	}

	// (b) Test #21: Stale worker with Admitted=True on worker ONLY (manager lacks Admitted=True)
	// must still be marked stale-interrupted (Admitted=False, Evicted=True, WorkerOfflineStaleSnapshot).
	mNoAdm := makeWorkload("wl-2", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", nil, nil)},
		[]metav1.Condition{makeCond("QuotaReserved", metav1.ConditionTrue, 0, "", "")},
		func(w *kueuev1beta2.Workload) { w.Status.ClusterName = strPtr("worker-01") },
	)
	staleRec := reconcileTypedWorkerWorkloadWithManager(&wAdm, &mNoAdm, true)
	if schema.HasMetaConditionTrue(staleRec.Status.Conditions, "Admitted") || !schema.HasMetaConditionTrue(staleRec.Status.Conditions, "Evicted") {
		t.Fatalf("stale worker with Admitted=True on worker only must be marked Admitted=False, Evicted=True: %+v", staleRec.Status)
	}
	if cEv := schema.FindLastMetaCondition(staleRec.Status.Conditions, "Evicted"); cEv == nil || cEv.Reason != "WorkerOfflineStaleSnapshot" {
		t.Errorf("expected reason WorkerOfflineStaleSnapshot, got %+v", cEv)
	}
	// Original manager workload must not be mutated in place.
	if schema.HasMetaConditionTrue(mNoAdm.Status.Conditions, "Evicted") {
		t.Errorf("markTypedWorkloadStaleInterrupted mutated input workload in place")
	}

	// (c) Stale worker with neither admitted returns manager copy unchanged.
	wPend := makeWorkload("wl-3", "ai-lab", []kueuev1beta2.PodSet{makePodSet("main", 1, "2", nil, nil)}, nil)
	if got := reconcileTypedWorkerWorkloadWithManager(&wPend, &mNoAdm, true); schema.HasMetaConditionTrue(got.Status.Conditions, "Evicted") {
		t.Errorf("stale worker with unadmitted workload must not be marked Evicted")
	}

	// (d) Healthy (non-stale) worker with non-terminal manager prefers live worker copy.
	if got := reconcileTypedWorkerWorkloadWithManager(&wAdm, &mNoAdm, false); !schema.HasMetaConditionTrue(got.Status.Conditions, "Admitted") {
		t.Errorf("non-stale worker should prefer live worker copy")
	}

	// 2. End-to-end fleet saturation with stale worker reconciliation marks workload excluded_interrupted.
	bundle := &MultiKueueMetricsBundle{
		StartEpoch:     100,
		EndEpoch:       200,
		Step:           1,
		OfflineWorkers: map[string]bool{"worker-01": true},
		Manager: &ChamberMetricsPayload{
			Name:      "manager",
			Namespace: "mk-mgr",
			Snapshot:  &k8sclient.ClusterSnapshot{Workloads: []kueuev1beta2.Workload{mNoAdm}},
		},
		Workers: map[string]*ChamberMetricsPayload{
			"worker-01": {
				Name:      "worker-01",
				Namespace: "mk-w1",
				Snapshot: &k8sclient.ClusterSnapshot{
					CapturedAtEpoch: 150.0,
					Nodes:           []corev1.Node{makeNode("n1", "4", "8Gi", 90, 0)},
					Workloads: []kueuev1beta2.Workload{
						makeWorkload("wl-2", "ai-lab",
							[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", nil, nil)},
							[]metav1.Condition{makeCond("Admitted", metav1.ConditionTrue, 100, "", "")},
						),
					},
					Pods: []corev1.Pod{},
				},
			},
		},
	}
	sat := AggregateFleetSaturation(bundle)
	if !strings.Contains(sat.FleetSubtitle, "Excluded (preempted/reclaimed/failed): 1 [1 pods]") {
		t.Errorf("expected stale reconciled workload excluded_interrupted, got subtitle: %s", sat.FleetSubtitle)
	}
	if len(sat.FleetRows) == 0 || sat.FleetRows[0][2] != "0.00%" {
		t.Errorf("expected 0.00%% saturation for stale interrupted workload, got %+v", sat.FleetRows)
	}

	// 3. F14 nil safety: workerSnapshotStaleness and AggregateFleetSaturation on nil/partial inputs.
	if isStale, capAt := workerSnapshotStaleness(nil, "worker-01", nil); isStale || capAt != nil {
		t.Errorf("workerSnapshotStaleness(nil) = (%v, %v), want (false, nil)", isStale, capAt)
	}
	emptyBundle := &MultiKueueMetricsBundle{EndEpoch: 200}
	if isStale, capAt := workerSnapshotStaleness(emptyBundle, "missing", nil); isStale || capAt != nil {
		t.Errorf("workerSnapshotStaleness(nil Workers map) = (%v, %v), want (false, nil)", isStale, capAt)
	}
	nilPayloadBundle := &MultiKueueMetricsBundle{
		EndEpoch: 200,
		Workers:  map[string]*ChamberMetricsPayload{"worker-01": nil},
	}
	if isStale, capAt := workerSnapshotStaleness(nilPayloadBundle, "worker-01", nil); isStale || capAt != nil {
		t.Errorf("workerSnapshotStaleness(nil payload) = (%v, %v), want (false, nil)", isStale, capAt)
	}
	// Stale flag on payload & capturedAt inside closed outage window.
	upAt := 180.0
	staleBundle := &MultiKueueMetricsBundle{
		EndEpoch: 200,
		Workers: map[string]*ChamberMetricsPayload{
			"worker-01": {Snapshot: &k8sclient.ClusterSnapshot{CapturedAtEpoch: 150.0}},
			"worker-02": {Snapshot: &k8sclient.ClusterSnapshot{CapturedAtEpoch: 200.0}, SnapshotIsStale: true},
			"worker-03": {Snapshot: &k8sclient.ClusterSnapshot{}},
		},
	}
	isStale, capAt := workerSnapshotStaleness(staleBundle, "worker-01", map[string][]OutageInterval{
		"worker-01": {{DownAt: 140, UpAt: &upAt}},
	})
	if !isStale || capAt == nil || *capAt != 150.0 {
		t.Errorf("expected stale snapshot with capturedAt=150, got (%v, %v)", isStale, capAt)
	}
	if isStale2, capAt2 := workerSnapshotStaleness(staleBundle, "worker-02", nil); !isStale2 || capAt2 == nil || *capAt2 != 200.0 {
		t.Errorf("expected payload.SnapshotIsStale to mark snapshot stale with capturedAt=200, got (%v, %v)", isStale2, capAt2)
	}
	if isStale3, capAt3 := workerSnapshotStaleness(staleBundle, "worker-03", nil); isStale3 || capAt3 != nil {
		t.Errorf("expected zero CapturedAtEpoch treated as unset (false, nil), got (%v, %v)", isStale3, capAt3)
	}

	nilFleet := AggregateFleetSaturation(nil)
	if len(nilFleet.FleetRows) != 0 || nilFleet.PerWorker == nil {
		t.Errorf("AggregateFleetSaturation(nil) unexpected result: %+v", nilFleet)
	}
}

type mkTimeAwareProm struct {
	rangeResp []Series
	endHist   []Series
}

func (f *mkTimeAwareProm) QueryRange(_ context.Context, _ string, _, _, _ float64) ([]Series, error) {
	return f.rangeResp, nil
}

func (f *mkTimeAwareProm) QueryInstant(_ context.Context, expr string, evalTime float64) ([]Series, error) {
	if expr == PromHistExpr && evalTime > 100.0 {
		return f.endHist, nil
	}
	return nil, nil
}

func (f *mkTimeAwareProm) Close() {}

func TestMultiKueueHelpersManagerMetricsAndRunReportEndToEnd(t *testing.T) {
	// 1. ResolveMultiKueueQueryEndEpoch edge cases.
	if got, err := ResolveMultiKueueQueryEndEpoch(100.0, nil); err != nil || got != 101.0 {
		t.Errorf("nil queryEndEpoch: want 101.0, got (%v, %v)", got, err)
	}
	intEnd := 105.0
	if got, err := ResolveMultiKueueQueryEndEpoch(100.0, &intEnd); err != nil || got != 106.0 {
		t.Errorf("integer queryEndEpoch >= end: want 106.0, got (%v, %v)", got, err)
	}
	fracEnd := 105.25
	if got, err := ResolveMultiKueueQueryEndEpoch(100.0, &fracEnd); err != nil || got != 105.25 {
		t.Errorf("fractional queryEndEpoch: want 105.25, got (%v, %v)", got, err)
	}
	nanEnd := math.NaN()
	if _, err := ResolveMultiKueueQueryEndEpoch(100.0, &nanEnd); err == nil {
		t.Errorf("expected error for NaN queryEndEpoch")
	}

	// 2. snapTSToGrid: step <= 0 (ms snap + start boundary clamp) & step > 0 (half-up).
	if got := snapTSToGrid(99.9994, 100.0, 0); got != 100.0 {
		t.Errorf("snapTSToGrid step=0 boundary clamp: want 100.0, got %v", got)
	}
	if got := snapTSToGrid(105.0, 100.0, 10.0); got != 110.0 {
		t.Errorf("snapTSToGrid half-step round half up: want 110.0, got %v", got)
	}

	// 3. sumCounterByCluster across multiple clusters (baseline is strictly < startEpoch).
	byCluster := sumCounterByCluster([]Series{
		{Metric: map[string]string{"cluster": "worker-01"}, Values: []SamplePair{{99, "1"}, {150, "4"}}},
		{Metric: map[string]string{"cluster": "worker-02"}, Values: []SamplePair{{99, "2"}, {150, "7"}}},
		{Metric: map[string]string{}, Values: []SamplePair{{99, "0"}, {150, "9"}}},
	}, 100, "")
	if byCluster["worker-01"] != 3.0 || byCluster["worker-02"] != 5.0 || len(byCluster) != 2 {
		t.Errorf("sumCounterByCluster mismatch: %+v", byCluster)
	}

	// 4. P3-11: schema.ManagerSnapshotKey reserved worker rejection.
	if _, err := CollectMultiKueueMetrics(context.Background(), MultiKueueCollectOptions{
		WorkerTargets: []WorkerTarget{{ClusterName: schema.ManagerSnapshotKey, ChamberNamespace: "mk-bad"}},
		StartEpoch:    100,
		EndEpoch:      200,
		Step:          1,
	}); err == nil || !strings.Contains(err.Error(), schema.ManagerSnapshotKey) {
		t.Errorf("expected reserved error for %q, got %v", schema.ManagerSnapshotKey, err)
	}

	// 5. RunMultiKueueReport end-to-end: manager quota (2b), manager evictions (4b),
	// PreCollectedSnapshots[schema.ManagerSnapshotKey] fallback, auto-scaled step note, and JSON write.
	mgrWL := makeWorkload("wl-mk", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", map[string]string{AnnPodExecTime: "100"}, nil)},
		[]metav1.Condition{
			makeCond("Admitted", metav1.ConditionTrue, 100, "", ""),
			makeCond("Finished", metav1.ConditionTrue, 200, "Succeeded", ""),
		},
		func(w *kueuev1beta2.Workload) { w.Status.ClusterName = strPtr("worker-01") },
	)
	mgrPreSnap := &k8sclient.ClusterSnapshot{Workloads: []kueuev1beta2.Workload{mgrWL}}
	w1Snap := &k8sclient.ClusterSnapshot{
		CapturedAtEpoch: 200.0,
		Nodes:           []corev1.Node{makeNode("n1", "4", "8Gi", 90, 0)},
		Workloads:       []kueuev1beta2.Workload{},
		Pods:            []corev1.Pod{},
	}

	mgrHistEnd := []Series{
		{Metric: map[string]string{"__name__": "kueue_admission_checks_wait_time_seconds_bucket", "priority_class": "high", "le": "1"}, Value: &SamplePair{201, "1"}},
		{Metric: map[string]string{"__name__": "kueue_admission_checks_wait_time_seconds_bucket", "priority_class": "high", "le": "+Inf"}, Value: &SamplePair{201, "1"}},
		{Metric: map[string]string{"__name__": "kueue_admission_checks_wait_time_seconds_sum", "priority_class": "high"}, Value: &SamplePair{201, "0.4"}},
		{Metric: map[string]string{"__name__": "kueue_admission_checks_wait_time_seconds_count", "priority_class": "high"}, Value: &SamplePair{201, "1"}},
	}
	promFactory := func(_ context.Context, opts PrometheusClientOptions) PromQuerier {
		if opts.Namespace == "mk-mgr" {
			return &mkTimeAwareProm{
				rangeResp: []Series{
					{Metric: map[string]string{"__name__": "multikueue_workloads_dispatched_total", "cluster": "worker-01"}, Values: []SamplePair{{99, "0"}, {200, "1"}}},
					{Metric: map[string]string{"__name__": "multikueue_workloads_admitted_total", "cluster": "worker-01"}, Values: []SamplePair{{99, "0"}, {200, "1"}}},
					{Metric: map[string]string{"__name__": "kueue_cluster_queue_nominal_quota", "cluster_queue": "mgr-cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "8"}, {200, "8"}}},
					{Metric: map[string]string{"__name__": "kueue_cluster_queue_resource_usage", "cluster_queue": "mgr-cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "4"}, {200, "4"}}},
					{Metric: map[string]string{"__name__": "kueue_evicted_workloads_total", "reason": "Preempted", "underlying_cause": "InCohortReclamation"}, Values: []SamplePair{{99, "0"}, {200, "1"}}},
				},
				endHist: mgrHistEnd,
			}
		}
		return &mkFakeProm{
			rangeResp: []Series{
				{Metric: map[string]string{"__name__": "kueue_admitted_workloads_total", "cluster_queue": "cq"}, Values: []SamplePair{{99, "0"}, {200, "1"}}},
				{Metric: map[string]string{"__name__": "kueue_finished_workloads_total", "cluster_queue": "cq"}, Values: []SamplePair{{99, "0"}, {200, "1"}}},
				{Metric: map[string]string{"__name__": "kueue_cluster_queue_nominal_quota", "cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "4"}, {200, "4"}}},
				{Metric: map[string]string{"__name__": "kueue_cluster_queue_resource_usage", "cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "4"}, {200, "4"}}},
			},
			instantResp: map[string][]Series{PromCounterInstantExpr: {}, PromHistExpr: {}},
		}
	}

	jsonOut := filepath.Join(t.TempDir(), "mk-report.json")
	repOpts := DefaultMultiKueueReportOptions()
	repOpts.ManagerNamespace = "mk-mgr"
	repOpts.QueueingStrategy = "BestEffortFIFO"
	repOpts.JobSetCount = 1
	repOpts.TotalPods = 1
	repOpts.JSONOutPath = jsonOut

	qEnd := 201.0
	var out bytes.Buffer
	report, err := RunMultiKueueReport(context.Background(), MultiKueueCollectOptions{
		ManagerTarget: &WorkerTarget{ClusterName: "manager", ChamberNamespace: "mk-mgr"},
		WorkerTargets: []WorkerTarget{{ClusterName: "worker-01", ChamberNamespace: "mk-w1", Snapshot: w1Snap}},
		StartEpoch:    100,
		EndEpoch:      200,
		QueryEndEpoch: &qEnd,
		Step:          1.0,
		PreCollectedSnapshots: map[string]*k8sclient.ClusterSnapshot{
			schema.ManagerSnapshotKey: mgrPreSnap,
		},
		PromClientFactory: promFactory,
		ErrOut:            &bytes.Buffer{},
	}, repOpts, &out)
	if err != nil {
		t.Fatalf("RunMultiKueueReport failed: %v", err)
	}
	if len(report.ManagerQuotaRows) == 0 || len(report.ManagerEvictionsSummary) == 0 {
		t.Errorf("expected non-empty Section 2b & 4b manager rows: quota=%v evict=%v", report.ManagerQuotaRows, report.ManagerEvictionsSummary)
	}
	if report.Saturation.Provenance["worker-01"].ManagerRecoveredAfterGC != 1 {
		t.Errorf("expected ManagerSnapshotKey pre-collected manager snapshot to recover 1 GC workload, got %+v", report.Saturation.Provenance["worker-01"])
	}
	rendered := out.String()
	for _, want := range []string{
		"-- 2b. Management Cluster ClusterQueue & Cohort Quota Utilization --",
		"-- 3d. Management Cluster MultiKueue Dispatch & End-to-End Wait --",
		"-- 4b. Management Cluster Evictions, Reclaims & Preemptions --",
		"Wrote MultiKueue aggregation report JSON to " + jsonOut,
	} {
		if !strings.Contains(rendered, want) {
			t.Errorf("RunMultiKueueReport output missing %q", want)
		}
	}
	if _, err := os.Stat(jsonOut); err != nil {
		t.Errorf("expected JSON output file at %s: %v", jsonOut, err)
	}
}

func TestWorkerSnapshotJSONStaleFlagRespected(t *testing.T) {
	staleSnapJSON := []byte(`{
		"capturedAtEpoch": 200.0,
		"snapshotIsStale": true,
		"nodes": [{
			"metadata": {"name": "n1", "creationTimestamp": "1970-01-01T00:01:30Z"},
			"status": {"allocatable": {"cpu": "4", "memory": "8Gi"}}
		}],
		"workloads": [{
			"metadata": {"name": "wl-stale-json", "namespace": "ai-lab", "creationTimestamp": "1970-01-01T00:01:40Z"},
			"spec": {
				"podSets": [{
					"name": "main",
					"count": 1,
					"template": {
						"spec": {
							"containers": [{
								"name": "c",
								"resources": {"requests": {"cpu": "4"}}
							}]
						}
					}
				}]
			},
			"status": {
				"conditions": [{
					"type": "Admitted",
					"status": "True",
					"lastTransitionTime": "1970-01-01T00:01:40Z"
				}]
			}
		}],
		"pods": [{
			"metadata": {"name": "infra-stale-json", "namespace": "infra-pods"},
			"spec": {
				"containers": [{
					"name": "c",
					"resources": {"requests": {"cpu": "2"}}
				}]
			},
			"status": {"phase": "Running", "startTime": "1970-01-01T00:01:40Z"}
		}]
	}`)

	staleSnap, err := k8sclient.UnmarshalClusterSnapshot(staleSnapJSON)
	if err != nil {
		t.Fatalf("UnmarshalClusterSnapshot(stale) failed: %v", err)
	}
	if !staleSnap.SnapshotIsStale {
		t.Fatalf("expected decoded ClusterSnapshot.SnapshotIsStale=true, got false")
	}

	freshSnapJSON := bytes.Replace(staleSnapJSON, []byte(`"snapshotIsStale": true`), []byte(`"snapshotIsStale": false`), 1)
	freshSnap, err := k8sclient.UnmarshalClusterSnapshot(freshSnapJSON)
	if err != nil {
		t.Fatalf("UnmarshalClusterSnapshot(fresh) failed: %v", err)
	}
	if freshSnap.SnapshotIsStale {
		t.Fatalf("expected decoded ClusterSnapshot.SnapshotIsStale=false, got true")
	}

	bundle := &MultiKueueMetricsBundle{
		StartEpoch: 100,
		EndEpoch:   200,
		Step:       1,
		Workers: map[string]*ChamberMetricsPayload{
			"worker-stale": {
				Name:            "worker-stale",
				Namespace:       "mk-w1",
				Snapshot:        staleSnap,
				SnapshotIsStale: false,
			},
			"worker-fresh": {
				Name:            "worker-fresh",
				Namespace:       "mk-w2",
				Snapshot:        freshSnap,
				SnapshotIsStale: false,
			},
		},
	}

	isStale, capAt := workerSnapshotStaleness(bundle, "worker-stale", nil)
	if !isStale || capAt == nil || *capAt != 200.0 {
		t.Fatalf("workerSnapshotStaleness(worker-stale) = (%v, %v), want (true, 200.0)", isStale, capAt)
	}
	isFreshStale, freshCapAt := workerSnapshotStaleness(bundle, "worker-fresh", nil)
	if isFreshStale || freshCapAt == nil || *freshCapAt != 200.0 {
		t.Fatalf("workerSnapshotStaleness(worker-fresh) = (%v, %v), want (false, 200.0)", isFreshStale, freshCapAt)
	}

	sat := AggregateFleetSaturation(&MultiKueueMetricsBundle{
		StartEpoch: 100,
		EndEpoch:   200,
		Step:       1,
		Workers: map[string]*ChamberMetricsPayload{
			"worker-stale": {
				Name:            "worker-stale",
				Namespace:       "mk-w1",
				Snapshot:        staleSnap,
				SnapshotIsStale: false,
			},
		},
	})
	if sat.PerWorker["worker-stale"].Provenance.LiveWorkerPods != 0 {
		t.Errorf("expected stale worker infra-pods stripped, got LiveWorkerPods=%d", sat.PerWorker["worker-stale"].Provenance.LiveWorkerPods)
	}
	if !strings.Contains(sat.FleetSubtitle, "Excluded (preempted/reclaimed/failed): 1 [1 pods]") {
		t.Errorf("expected stale JSON snapshot workload marked excluded_interrupted, got subtitle: %s", sat.FleetSubtitle)
	}
	if len(sat.FleetRows) == 0 || sat.FleetRows[0][2] != "0.00%" {
		t.Errorf("expected 0.00%% saturation for stale JSON snapshot worker, got %+v", sat.FleetRows)
	}
}
