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
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestSaturationNaNInfAndReversedWindowGuards(t *testing.T) {
	node := makeNode("n1", "4", "8Gi", 50, 0)
	wl := makeWorkload("wl1", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "2", map[string]string{AnnPodExecTime: "30"}, nil)},
		[]metav1.Condition{
			makeCond("Admitted", metav1.ConditionTrue, 100, "", ""),
			makeCond("Finished", metav1.ConditionTrue, 130, "Succeeded", ""),
		},
	)
	snap := &k8sclient.ClusterSnapshot{
		Nodes:     []corev1.Node{node},
		Workloads: []kueuev1beta2.Workload{wl},
		Pods:      []corev1.Pod{},
	}
	cfg30 := 30.0
	badPairs := [][2]float64{
		{0, math.NaN()},
		{math.NaN(), 100},
		{math.NaN(), math.NaN()},
		{0, math.Inf(1)},
		{math.Inf(-1), 100},
		{math.Inf(-1), math.Inf(1)},
		{100, 100},
		{200, 100},
	}

	for _, pair := range badPairs {
		s, e := pair[0], pair[1]
		capSec, avgCap := IntegrateClusterCapacity([]corev1.Node{node}, s, e, nil)
		if len(capSec) != 0 || len(avgCap) != 0 {
			t.Errorf("IntegrateClusterCapacity(%v,%v) expected empty, got cap=%v avg=%v", s, e, capSec, avgCap)
		}
		if comp := ComputeSaturationComponents(snap, s, e); comp != nil {
			t.Errorf("ComputeSaturationComponents(%v,%v) expected nil, got %+v", s, e, comp)
		}
		rows, sub := ComputeEffectiveClusterSaturation(snap, s, e)
		if len(rows) != 0 || sub != "" {
			t.Errorf("ComputeEffectiveClusterSaturation(%v,%v) expected empty, got rows=%v sub=%q", s, e, rows, sub)
		}
		dEffR, dFullR := RunningEffectiveDuration(0, s, e, &cfg30)
		if dEffR != 0 || dFullR != 0 || math.IsNaN(dEffR) || math.IsNaN(dFullR) {
			t.Errorf("RunningEffectiveDuration(0,%v,%v) = (%v,%v), want (0,0)", s, e, dEffR, dFullR)
		}
		dEffC, dFullC := CompletedEffectiveDuration(0, 10, s, e, &cfg30)
		if dEffC != 0 || dFullC != 0 || math.IsNaN(dEffC) || math.IsNaN(dFullC) {
			t.Errorf("CompletedEffectiveDuration(0,10,%v,%v) = (%v,%v), want (0,0)", s, e, dEffC, dFullC)
		}
		if cls := ClassifyWorkloadForSaturation(&wl, nil, s, e); cls.Outcome != "out_of_window" {
			t.Errorf("ClassifyWorkloadForSaturation(%v,%v) = %+v, want out_of_window", s, e, cls)
		}
		if step := ComputeEffectiveStep(s, e, 1.0, DefaultMaxQueryRangePoints); step != 1.0 {
			t.Errorf("ComputeEffectiveStep(%v,%v) = %v, want 1.0", s, e, step)
		}
		if !isFiniteFloat(s) || !isFiniteFloat(e) {
			if cRows := ReportCounter(nil, s, e, 1.0, 30.0); len(cRows) != 0 {
				t.Errorf("ReportCounter(%v,%v) expected empty, got %v", s, e, cRows)
			}
		}
		fleet := AggregateFleetSaturation(&MultiKueueMetricsBundle{
			StartEpoch: s,
			EndEpoch:   e,
			Workers: map[string]*ChamberMetricsPayload{
				"worker-01": {Name: "worker-01", Namespace: "mk-w1", Snapshot: snap},
			},
		})
		if len(fleet.FleetRows) != 0 || strings.Contains(fleet.FleetSubtitle, "NaN") || strings.Contains(fleet.FleetSubtitle, "Inf") {
			t.Errorf("AggregateFleetSaturation(%v,%v) invalid output: rows=%v sub=%q", s, e, fleet.FleetRows, fleet.FleetSubtitle)
		}
	}

	// Non-finite tStart/tFinish with valid window must also return 0 cleanly.
	if d1, d2 := RunningEffectiveDuration(math.NaN(), 100, 200, nil); d1 != 0 || d2 != 0 {
		t.Errorf("RunningEffectiveDuration(NaN,100,200) = (%v,%v), want (0,0)", d1, d2)
	}
	if d1, d2 := CompletedEffectiveDuration(math.NaN(), 150, 100, 200, nil); d1 != 0 || d2 != 0 {
		t.Errorf("CompletedEffectiveDuration(NaN,150,100,200) = (%v,%v), want (0,0)", d1, d2)
	}

	// Non-map capacity entry in timeline must NOT silently fall back to allocatable.
	tlSnap, err := k8sclient.UnmarshalClusterSnapshot([]byte(`{
		"nodes": [],
		"nodeCapacityTimeline": [
			{"epoch": 100.0, "capacity": "not-a-map", "allocatable": {"cpu": 4.0}}
		]
	}`))
	if err != nil {
		t.Fatalf("UnmarshalClusterSnapshot non-map capacity timeline: %v", err)
	}
	if capSec, _ := IntegrateClusterCapacity(nil, 100, 200, tlSnap.NodeCapacityTimeline); len(capSec) != 0 {
		t.Errorf("non-map capacity should not fall back to allocatable, got %v", capSec)
	}
}

func TestFetchClusterSnapshotFromClientErrorHandling(t *testing.T) {
	var v1beta2Status atomic.Int32
	var v1beta1Hits atomic.Int32
	var podsStatus atomic.Int32
	var totalHits atomic.Int32

	v1beta2Status.Store(http.StatusInternalServerError)
	podsStatus.Store(http.StatusOK)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		totalHits.Add(1)
		switch r.URL.Path {
		case "/api/v1/nodes":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(corev1.NodeList{Items: []corev1.Node{makeNode("n1", "4", "8Gi", 0, 0)}})
		case "/apis/kueue.x-k8s.io/v1beta2/workloads":
			code := int(v1beta2Status.Load())
			if code != http.StatusOK {
				w.WriteHeader(code)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(kueuev1beta2.WorkloadList{})
		case "/apis/kueue.x-k8s.io/v1beta1/workloads":
			v1beta1Hits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"apiVersion":"kueue.x-k8s.io/v1beta1","kind":"WorkloadList","items":[]}`))
		case "/api/v1/pods":
			code := int(podsStatus.Load())
			if code != http.StatusOK {
				w.WriteHeader(code)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(corev1.PodList{})
		case "/apis/kueue.x-k8s.io/v1beta2/workloadpriorityclasses":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(kueuev1beta2.WorkloadPriorityClassList{})
		}
	}))
	defer srv.Close()

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()

	// 1. Pre-cancelled context returns nil immediately with 0 HTTP requests.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if snap := FetchClusterSnapshotFromClient(canceledCtx, cc); snap != nil {
		t.Errorf("expected nil snapshot for cancelled ctx, got %v", snap)
	}
	if _, err := FetchClusterSnapshotFromClientWithError(canceledCtx, cc); !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got %v", err)
	}
	if totalHits.Load() != 0 {
		t.Errorf("cancelled ctx should not issue HTTP requests, got %d", totalHits.Load())
	}

	// 2. Non-404 workload error (500) must NOT fall back to v1beta1 and must NOT return fake 0% snapshot.
	if snap := FetchClusterSnapshotFromClient(context.Background(), cc); snap != nil {
		t.Errorf("non-404 v1beta2 error must return nil snapshot (no fake 0%%), got %v", snap)
	}
	if v1beta1Hits.Load() != 0 {
		t.Errorf("non-404 v1beta2 error must not hit v1beta1, got %d hits", v1beta1Hits.Load())
	}

	// 3. v1beta2 404 falls back to v1beta1 cleanly.
	v1beta2Status.Store(http.StatusNotFound)
	snap, err := FetchClusterSnapshotFromClientWithError(context.Background(), cc)
	if err != nil || snap == nil || v1beta1Hits.Load() != 1 {
		t.Fatalf("expected v1beta2 404 -> v1beta1 fallback success: snap=%v err=%v v1beta1Hits=%d", snap, err, v1beta1Hits.Load())
	}

	// 4. Pods 500 error must return nil snapshot (not fake 0% snapshot with empty pods).
	v1beta2Status.Store(http.StatusOK)
	podsStatus.Store(http.StatusInternalServerError)
	if snap := FetchClusterSnapshotFromClient(context.Background(), cc); snap != nil {
		t.Errorf("pods 500 error must return nil snapshot (no fake 0%%), got %v", snap)
	}
	if _, err := FetchClusterSnapshotFromClientWithError(context.Background(), nil); err == nil {
		t.Errorf("expected error for nil client")
	}

	// 5. LoadOrFetchClusterSnapshot with failing live kubeconfig logs warning in RunSingleChamberReport.
	kcPath := filepath.Join(t.TempDir(), "kwok-test.kubeconfig")
	kcYAML := "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: " + srv.URL + "\ncontexts:\n- name: ctx\n  context:\n    cluster: c\n    user: u\ncurrent-context: ctx\nusers:\n- name: u\n  user: {}\n"
	if err := os.WriteFile(kcPath, []byte(kcYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	opts := DefaultSingleChamberReportOptions()
	opts.Namespace = "chamber-snap-err"
	opts.StartEpoch = 100
	opts.EndEpoch = 120
	opts.Kubeconfig = kcPath
	opts.PromClientFactory = func(_ context.Context, _ PrometheusClientOptions) PromQuerier { return &fakePromQuerier{} }
	var out bytes.Buffer
	if err := RunSingleChamberReport(context.Background(), opts, &out); err != nil {
		t.Fatalf("RunSingleChamberReport failed: %v", err)
	}
	if !strings.Contains(out.String(), "WARNING: Failed to capture live cluster snapshot:") {
		t.Errorf("expected live snapshot failure warning in report, got:\n%s", out.String())
	}
}

func TestFormatSaturationReportNilSafety(t *testing.T) {
	rows, sub := FormatSaturationReport(
		map[string]float64{"cpu": 400.0},
		map[string]float64{"cpu": 4.0},
		nil,
		math.NaN(),
	)
	if len(rows) != 1 || rows[0][0] != "cpu" || rows[0][2] != "0.00%" {
		t.Fatalf("FormatSaturationReport(acc=nil) unexpected rows: %+v", rows)
	}
	if !strings.Contains(sub, "Eval Window: 0.0s") || strings.Contains(sub, "NaN") {
		t.Errorf("FormatSaturationReport(acc=nil, evalDuration=NaN) unexpected subtitle: %q", sub)
	}
}

func TestSaturationAnonymousPodPointerDedupAndDistinctness(t *testing.T) {
	// Two distinct anonymous pods (no uid, no name) must NOT collide on "/".
	anonA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "ai-lab",
			Labels:    map[string]string{"job-name": "j-anon"},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: epochTimePtr(100)},
	}
	anonB := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "ai-lab",
			Labels:    map[string]string{"job-name": "j-anon"},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: epochTimePtr(100)},
	}
	distinct := distinctTypedPodSetPods([]*corev1.Pod{anonA, anonB}, "main", true, phaseRunningOrSucceeded)
	if len(distinct) != 2 {
		t.Fatalf("two distinct anonymous pods must stay distinct, got %d", len(distinct))
	}

	// The SAME anonymous pod object listed twice must deduplicate by pointer identity (count=1, not 2).
	dedupSame := distinctTypedPodSetPods([]*corev1.Pod{anonA, anonA}, "main", true, phaseRunningOrSucceeded)
	if len(dedupSame) != 1 {
		t.Fatalf("duplicate pointer to same anonymous pod must deduplicate to 1, got %d", len(dedupSame))
	}

	// End-to-end accumulateKueueWorkloads: pod matches via BOTH workload-name AND ownerReference
	// causing rawAssoc to include the same anonymous pod pointer twice -> credited ONCE (200 core-s),
	// plus second distinct anonymous pod -> credited ONCE (200 core-s), total = 400 core-s (not 600!).
	wl := makeWorkload("j-anon", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 2, "2", nil, nil)},
		[]metav1.Condition{makeCond("Admitted", metav1.ConditionTrue, 100, "", "")},
		func(w *kueuev1beta2.Workload) {
			w.OwnerReferences = []metav1.OwnerReference{{Kind: "Job", Name: "j-owner"}}
		},
	)
	anonDual := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "ai-lab",
			Labels:      map[string]string{"job-name": "j-anon"},
			Annotations: map[string]string{"kueue.x-k8s.io/workload": "j-owner"},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: epochTimePtr(100)},
	}
	snap := &k8sclient.ClusterSnapshot{
		Nodes:     []corev1.Node{makeNode("n1", "4", "8Gi", 90, 0)},
		Workloads: []kueuev1beta2.Workload{wl},
		Pods:      []corev1.Pod{anonDual, *anonB},
	}
	comp := ComputeSaturationComponents(snap, 100, 200)
	if comp == nil || math.Abs(comp.Acc.EffResSecActive["cpu"]-400.0) > 1e-6 {
		t.Fatalf("expected 400 core-s across 2 distinct anonymous pods (deduped dual ref), got %+v", comp)
	}

	// Single anonymous pod matched via two keys must NOT be double-credited to 400 core-s (must be 200).
	snapSingle := &k8sclient.ClusterSnapshot{
		Nodes:     []corev1.Node{makeNode("n1", "4", "8Gi", 90, 0)},
		Workloads: []kueuev1beta2.Workload{wl},
		Pods:      []corev1.Pod{anonDual},
	}
	compSingle := ComputeSaturationComponents(snapSingle, 100, 200)
	if compSingle == nil || math.Abs(compSingle.Acc.EffResSecActive["cpu"]-200.0) > 1e-6 {
		t.Fatalf("expected 200 core-s for single anonymous pod with dual index keys (no double credit), got %+v", compSingle)
	}
}

func TestSaturationJobSetDedupMultiPodSetRecoveryAndPSASupplement(t *testing.T) {
	// 1. JobSet parent deduplicates child Job Workload in same namespace; orphan child Job kept.
	jsParent := makeWorkload("jobset-train", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("workers", 2, "4", nil, nil)},
		[]metav1.Condition{makeCond("Admitted", metav1.ConditionTrue, 100, "", "")},
		func(w *kueuev1beta2.Workload) {
			w.OwnerReferences = []metav1.OwnerReference{{Kind: "JobSet", Name: "train"}}
		},
	)
	jsChild := makeWorkload("job-train-workers-0", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 2, "4", nil, nil)},
		[]metav1.Condition{makeCond("Admitted", metav1.ConditionTrue, 100, "", "")},
		func(w *kueuev1beta2.Workload) {
			w.Labels = map[string]string{"jobset.sigs.k8s.io/jobset-name": "train"}
			w.OwnerReferences = []metav1.OwnerReference{{Kind: "Job", Name: "train-workers-0"}}
		},
	)
	orphanChild := makeWorkload("job-other-0", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "2", nil, nil)},
		[]metav1.Condition{makeCond("Admitted", metav1.ConditionTrue, 100, "", "")},
		func(w *kueuev1beta2.Workload) {
			w.Labels = map[string]string{"jobset.sigs.k8s.io/jobset-name": "other-js"}
		},
	)
	deduped := iterDeduplicatedTypedWorkloads([]kueuev1beta2.Workload{jsParent, jsChild, orphanChild})
	if len(deduped) != 2 || deduped[0].Name != "jobset-train" || deduped[1].Name != "job-other-0" {
		t.Fatalf("JobSet parent dedup failed: got %d workloads", len(deduped))
	}

	// 2. Multi-PodSet completed JobFinished with replaced failed pod -> allPodSetsRecovered + partitionPodsByPodSet.
	multiWL := makeWorkload("wl-multi", "ai-lab",
		[]kueuev1beta2.PodSet{
			makePodSet("leader", 1, "2", nil, nil),
			makePodSet("worker", 2, "4", nil, nil),
		},
		[]metav1.Condition{
			makeCond("Admitted", metav1.ConditionTrue, 100, "", ""),
			makeCond("Finished", metav1.ConditionTrue, 200, "JobFinished", "Job finished"),
		},
	)
	multiPods := []*corev1.Pod{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "l-0", UID: types.UID("l0"), Labels: map[string]string{"leaderworkerset.sigs.k8s.io/worker-index": "0"}},
			Status: corev1.PodStatus{
				Phase:     corev1.PodSucceeded,
				StartTime: epochTimePtr(100),
				ContainerStatuses: []corev1.ContainerStatus{
					{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: epochTime(200)}}},
				},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "w-0-fail", UID: types.UID("wf"), Labels: map[string]string{"leaderworkerset.sigs.k8s.io/worker-index": "1"}},
			Status:     corev1.PodStatus{Phase: corev1.PodFailed, StartTime: epochTimePtr(100)},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "w-0-ok", UID: types.UID("w1"), Labels: map[string]string{"leaderworkerset.sigs.k8s.io/worker-index": "1"}},
			Status: corev1.PodStatus{
				Phase:     corev1.PodSucceeded,
				StartTime: epochTimePtr(120),
				ContainerStatuses: []corev1.ContainerStatus{
					{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: epochTime(200)}}},
				},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "w-1-ok", UID: types.UID("w2"), Labels: map[string]string{"leaderworkerset.sigs.k8s.io/worker-index": "2"}},
			Status: corev1.PodStatus{
				Phase:     corev1.PodSucceeded,
				StartTime: epochTimePtr(100),
				ContainerStatuses: []corev1.ContainerStatus{
					{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: epochTime(200)}}},
				},
			},
		},
	}
	clsMulti := ClassifyWorkloadForSaturation(&multiWL, multiPods, 100, 200)
	// leader: 2 cpu * 100s = 200; worker w1: 4 cpu * 80s = 320; worker w2: 4 cpu * 100s = 400 -> 920 core-s!
	if clsMulti.Outcome != "completed" || math.Abs(clsMulti.EffResSec["cpu"]-920.0) > 1e-6 {
		t.Fatalf("multi-PodSet replaced failed pod failed: want completed cpu=920, got %+v", clsMulti)
	}

	// 3. supplementSlicesFromPSA: (a) empty podSets falls back to "admission" slice, (b) non-1:1 PSA supplements extra resources.
	wlPSAOnly := makeWorkload("wl-psa-only", "ai-lab", nil, nil, func(w *kueuev1beta2.Workload) {
		w.Status.Admission = &kueuev1beta2.Admission{
			PodSetAssignments: []kueuev1beta2.PodSetAssignment{
				{
					Name:  "main",
					Count: int32Ptr(3),
					ResourceUsage: corev1.ResourceList{
						corev1.ResourceCPU:              resource.MustParse("6"),
						corev1.ResourceEphemeralStorage: resource.MustParse("1Gi"),
					},
				},
			},
		}
	})
	psaSlices := ExtractWorkloadPodSetSlices(&wlPSAOnly, nil)
	if len(psaSlices) != 1 || psaSlices[0].Name != "admission" || psaSlices[0].PodCount != 3 || psaSlices[0].Resources["cpu"] != 6 {
		t.Fatalf("empty podSets PSA fallback mismatch: %+v", psaSlices)
	}

	wlNon1to1 := makeWorkload("wl-non-1to1", "ai-lab",
		[]kueuev1beta2.PodSet{
			makePodSet("ps-a", 1, "2", nil, nil),
			makePodSet("ps-b", 1, "2", nil, nil),
		},
		nil,
		func(w *kueuev1beta2.Workload) {
			w.Status.Admission = &kueuev1beta2.Admission{
				PodSetAssignments: []kueuev1beta2.PodSetAssignment{
					{
						Name:  "combined",
						Count: int32Ptr(4),
						ResourceUsage: corev1.ResourceList{
							corev1.ResourceCPU:                    resource.MustParse("8"),
							corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("2"),
						},
					},
				},
			}
		},
	)
	non1to1 := ExtractWorkloadPodSetSlices(&wlNon1to1, nil)
	if len(non1to1) != 2 || non1to1[0].Resources["nvidia.com/gpu"] != 1 || non1to1[1].Resources["nvidia.com/gpu"] != 1 || non1to1[0].PodCount != 3 {
		t.Fatalf("non-1:1 PSA supplement mismatch: %+v", non1to1)
	}

	// 4. supplementSlicesFromPods fills missing resource key (GPU) and per-PodSet duration from Ray head pod.
	rayPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "ray-head-0",
			Labels:      map[string]string{"ray.io/node-type": "head"},
			Annotations: map[string]string{AnnPodExecTime: "75"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name: "c",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:                    resource.MustParse("2"),
							corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
						},
					},
				},
			},
		},
	}
	wlRay := makeWorkload("wl-ray", "ai-lab", []kueuev1beta2.PodSet{makePodSet("head", 1, "2", nil, nil)}, nil)
	raySlices := ExtractWorkloadPodSetSlices(&wlRay, []*corev1.Pod{rayPod})
	if len(raySlices) != 1 || raySlices[0].Resources["nvidia.com/gpu"] != 1 || raySlices[0].CfgDurSec == nil || *raySlices[0].CfgDurSec != 75 {
		t.Fatalf("supplementSlicesFromPods mismatch: %+v", raySlices)
	}
}

func TestHistogramFormattingF7StepScalingM8M10AndDeterministicSumsF10(t *testing.T) {
	// F7: %.6g formatting on histogram bucket upper bounds (97.65625 -> 97.6562s, 1234567 -> 1.23457e+06s).
	endHist := map[string][]Series{
		"kueue_admission_wait_time_seconds_bucket": {
			{Metric: map[string]string{"cluster_queue": "cq1", "le": "97.65625"}, Value: &SamplePair{200, "2"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "le": "1234567"}, Value: &SamplePair{200, "3"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "le": "+Inf"}, Value: &SamplePair{200, "3"}},
		},
		"kueue_admission_wait_time_seconds_sum":   {{Metric: map[string]string{"cluster_queue": "cq1"}, Value: &SamplePair{200, "100"}}},
		"kueue_admission_wait_time_seconds_count": {{Metric: map[string]string{"cluster_queue": "cq1"}, Value: &SamplePair{200, "3"}}},
	}
	hRows := ReportHistogram(endHist, map[string][]Series{}, MetricSpec{Name: "kueue_admission_wait_time_seconds", MetricType: MetricTypeHistogram}, nil)
	if len(hRows) != 1 {
		t.Fatalf("expected 1 histogram row, got %+v", hRows)
	}
	if !strings.Contains(hRows[0].PopulatedBuckets, "<=97.6562s:2") || !strings.Contains(hRows[0].PopulatedBuckets, "<=1.23457e+06s:1") {
		t.Errorf("F7 %%.6g bucket formatting mismatch: got %q", hRows[0].PopulatedBuckets)
	}

	// M8/M10: long-run (4-day) window auto-scales query step and prints note.
	opts := DefaultSingleChamberReportOptions()
	opts.Namespace = "chamber-long"
	opts.StartEpoch = 1000
	opts.EndEpoch = 1000 + 4*86400
	opts.Step = 1.0
	opts.PromClientFactory = func(_ context.Context, _ PrometheusClientOptions) PromQuerier { return &fakePromQuerier{} }
	var buf bytes.Buffer
	if err := RunSingleChamberReport(context.Background(), opts, &buf); err != nil {
		t.Fatalf("RunSingleChamberReport long-run failed: %v", err)
	}
	if !strings.Contains(buf.String(), "Auto-scaled query step from 1s to 35s") {
		t.Errorf("expected auto-scaled query step note for 4-day window, got:\n%s", buf.String())
	}

	// F10: repeated histogram delta aggregations with many fractional replica series are bit-identical.
	multiEnd := map[string][]Series{}
	for i := range 20 {
		inst := "pod-" + string(rune('a'+i))
		grp := "cq-" + string(rune('a'+(i%4)))
		val := float64(i+1) * 0.1
		vStr := strings.TrimSpace(schema.FormatNum(val, "", false))
		multiEnd["m_bucket"] = append(multiEnd["m_bucket"],
			Series{Metric: map[string]string{"cluster_queue": grp, "instance": inst, "le": "1"}, Value: &SamplePair{200, vStr}},
			Series{Metric: map[string]string{"cluster_queue": grp, "instance": inst, "le": "+Inf"}, Value: &SamplePair{200, vStr}},
		)
	}
	first := ComputeHistogramDeltasByGroup(multiEnd, nil, "m", func(m map[string]string) string { return m["cluster_queue"] }, nil)
	for range 25 {
		got := ComputeHistogramDeltasByGroup(multiEnd, nil, "m", func(m map[string]string) string { return m["cluster_queue"] }, nil)
		if len(got.AllBuckets) != len(first.AllBuckets) || got.AllBuckets[0].Count != first.AllBuckets[0].Count {
			t.Fatalf("non-deterministic histogram bucket sum: got=%+v want=%+v", got.AllBuckets, first.AllBuckets)
		}
	}

	// Eviction reason breakdown sorting deterministic across multiple keys.
	evStats := ComputeEvictionsAndReclaimsStats(map[string][]Series{
		"kueue_evicted_workloads_total": {
			{Metric: map[string]string{"reason": "Preempted", "underlying_cause": "InCohortReclamation", "priority_class": "z"}, Values: []SamplePair{{100, "0"}, {120, "1"}}},
			{Metric: map[string]string{"reason": "Preempted", "underlying_cause": "InCohortReclamation", "priority_class": "a"}, Values: []SamplePair{{100, "0"}, {120, "2"}}},
		},
	}, 100)
	_, brk := FormatEvictionsAndReclaimsRows(evStats)
	if len(brk) != 2 || !strings.Contains(brk[0][1], "priority_class=a") || !strings.Contains(brk[1][1], "priority_class=z") {
		t.Errorf("expected sorted eviction breakdown rows, got %+v", brk)
	}
}

func TestComputeStarvationSummarySkipsNullWorkloadJSON(t *testing.T) {
	nullOnlySnap, err := k8sclient.UnmarshalClusterSnapshot([]byte(`{
		"nodes": [],
		"workloads": [null]
	}`))
	if err != nil {
		t.Fatalf("UnmarshalClusterSnapshot(workloads:[null]) failed: %v", err)
	}
	if len(nullOnlySnap.Workloads) != 0 {
		t.Fatalf("expected null workload entry skipped during unmarshal, got %d workloads", len(nullOnlySnap.Workloads))
	}
	starv := ComputeStarvationSummary(nullOnlySnap, 100, 200)
	if starv == nil || starv.UnadmittedCount != 0 || starv.MaxUnadmittedWaitSec != 0 {
		t.Fatalf("ComputeStarvationSummary(workloads:[null]) = %+v, want UnadmittedCount=0 MaxUnadmittedWaitSec=0", starv)
	}
	if exactWait := ComputeExactWorkloadWaitTimes(nullOnlySnap, 100, 200); exactWait != nil {
		t.Fatalf("ComputeExactWorkloadWaitTimes(workloads:[null]) = %+v, want nil", exactWait)
	}

	mixedSnap, err := k8sclient.UnmarshalClusterSnapshot([]byte(`{
		"nodes": [],
		"workloads": [
			null,
			{
				"metadata": {
					"name": "wl-pending",
					"namespace": "ai-lab",
					"creationTimestamp": "1970-01-01T00:02:30Z"
				}
			},
			null
		]
	}`))
	if err != nil {
		t.Fatalf("UnmarshalClusterSnapshot(mixed null workloads) failed: %v", err)
	}
	mixedStarv := ComputeStarvationSummary(mixedSnap, 100, 200)
	if mixedStarv == nil || mixedStarv.UnadmittedCount != 1 || math.Abs(mixedStarv.MaxUnadmittedWaitSec-50.0) > 1e-6 {
		t.Fatalf("ComputeStarvationSummary(mixed null workloads) = %+v, want UnadmittedCount=1 MaxUnadmittedWaitSec=50", mixedStarv)
	}
}
