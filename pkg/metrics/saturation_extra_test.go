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

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
	"k8s.io/client-go/rest"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func TestSaturationNaNInfAndReversedWindowGuards(t *testing.T) {
	node := makeNode("n1", "4", "8Gi", iso(50), "")
	wl := makeWorkload("wl1", "ai-lab",
		[]any{makePodSet("main", 1, "2", map[string]any{AnnPodExecTime: "30"}, nil)},
		[]any{
			map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(100)},
			map[string]any{"type": "Finished", "status": "True", "reason": "Succeeded", "lastTransitionTime": iso(130)},
		},
		nil, nil,
	)
	snap := map[string]any{
		"nodes":     []any{node},
		"workloads": []any{wl},
		"pods":      []any{},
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
		capSec, avgCap := IntegrateClusterCapacity([]map[string]any{node}, s, e, nil)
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
		if cls := ClassifyWorkloadForSaturation(wl, nil, s, e); cls.Outcome != "out_of_window" {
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
	tl := []map[string]any{
		{"epoch": 100.0, "capacity": "not-a-map", "allocatable": map[string]any{"cpu": 4.0}},
	}
	if capSec, _ := IntegrateClusterCapacity(nil, 100, 200, tl); len(capSec) != 0 {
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
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{makeNode("n1", "4", "8Gi", "", "")}})
		case "/apis/kueue.x-k8s.io/v1beta2/workloads":
			code := int(v1beta2Status.Load())
			if code != http.StatusOK {
				w.WriteHeader(code)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case "/apis/kueue.x-k8s.io/v1beta1/workloads":
			v1beta1Hits.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case "/api/v1/pods":
			code := int(podsStatus.Load())
			if code != http.StatusOK {
				w.WriteHeader(code)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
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
	anonA := map[string]any{
		"metadata": map[string]any{
			"namespace": "ai-lab",
			"labels":    map[string]any{"job-name": "j-anon"},
		},
		"status": map[string]any{"phase": "Running", "startTime": iso(100)},
	}
	anonB := map[string]any{
		"metadata": map[string]any{
			"namespace": "ai-lab",
			"labels":    map[string]any{"job-name": "j-anon"},
		},
		"status": map[string]any{"phase": "Running", "startTime": iso(100)},
	}
	distinct := distinctTypedPodSetPods(decodeTypedPodSlice([]map[string]any{anonA, anonB}), "main", true, phaseRunningOrSucceeded)
	if len(distinct) != 2 {
		t.Fatalf("two distinct anonymous pods must stay distinct, got %d", len(distinct))
	}

	// The SAME anonymous pod object listed twice must deduplicate by pointer identity (count=1, not 2).
	dedupSame := distinctTypedPodSetPods(decodeTypedPodSlice([]map[string]any{anonA, anonA}), "main", true, phaseRunningOrSucceeded)
	if len(dedupSame) != 1 {
		t.Fatalf("duplicate pointer to same anonymous pod must deduplicate to 1, got %d", len(dedupSame))
	}

	// End-to-end accumulateKueueWorkloads: pod matches via BOTH workload-name AND ownerReference
	// causing rawAssoc to include the same anonymous pod pointer twice -> credited ONCE (200 core-s),
	// plus second distinct anonymous pod -> credited ONCE (200 core-s), total = 400 core-s (not 600!).
	wl := makeWorkload("j-anon", "ai-lab",
		[]any{makePodSet("main", 2, "2", nil, nil)},
		[]any{map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(100)}},
		map[string]any{"ownerReferences": []any{map[string]any{"kind": "Job", "name": "j-owner"}}},
		nil,
	)
	anonDual := map[string]any{
		"metadata": map[string]any{
			"namespace":   "ai-lab",
			"labels":      map[string]any{"job-name": "j-anon"},
			"annotations": map[string]any{"kueue.x-k8s.io/workload": "j-owner"},
		},
		"status": map[string]any{"phase": "Running", "startTime": iso(100)},
	}
	snap := map[string]any{
		"nodes":     []any{makeNode("n1", "4", "8Gi", iso(90), "")},
		"workloads": []any{wl},
		"pods":      []any{anonDual, anonB},
	}
	comp := ComputeSaturationComponents(snap, 100, 200)
	if comp == nil || math.Abs(comp.Acc.EffResSecActive["cpu"]-400.0) > 1e-6 {
		t.Fatalf("expected 400 core-s across 2 distinct anonymous pods (deduped dual ref), got %+v", comp)
	}

	// Single anonymous pod matched via two keys must NOT be double-credited to 400 core-s (must be 200).
	snapSingle := map[string]any{
		"nodes":     []any{makeNode("n1", "4", "8Gi", iso(90), "")},
		"workloads": []any{wl},
		"pods":      []any{anonDual},
	}
	compSingle := ComputeSaturationComponents(snapSingle, 100, 200)
	if compSingle == nil || math.Abs(compSingle.Acc.EffResSecActive["cpu"]-200.0) > 1e-6 {
		t.Fatalf("expected 200 core-s for single anonymous pod with dual index keys (no double credit), got %+v", compSingle)
	}
}

func TestSaturationJobSetDedupMultiPodSetRecoveryAndPSASupplement(t *testing.T) {
	// 1. JobSet parent deduplicates child Job Workload in same namespace; orphan child Job kept.
	jsParent := makeWorkload("jobset-train", "ai-lab",
		[]any{makePodSet("workers", 2, "4", nil, nil)},
		[]any{map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(100)}},
		map[string]any{"ownerReferences": []any{map[string]any{"kind": "JobSet", "name": "train"}}},
		nil,
	)
	jsChild := makeWorkload("job-train-workers-0", "ai-lab",
		[]any{makePodSet("main", 2, "4", nil, nil)},
		[]any{map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(100)}},
		map[string]any{
			"labels":          map[string]any{"jobset.sigs.k8s.io/jobset-name": "train"},
			"ownerReferences": []any{map[string]any{"kind": "Job", "name": "train-workers-0"}},
		},
		nil,
	)
	orphanChild := makeWorkload("job-other-0", "ai-lab",
		[]any{makePodSet("main", 1, "2", nil, nil)},
		[]any{map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(100)}},
		map[string]any{"labels": map[string]any{"jobset.sigs.k8s.io/jobset-name": "other-js"}},
		nil,
	)
	deduped := iterDeduplicatedTypedWorkloads([]kueuev1beta2.Workload{
		*decodeTypedWorkload(jsParent),
		*decodeTypedWorkload(jsChild),
		*decodeTypedWorkload(orphanChild),
	})
	if len(deduped) != 2 || deduped[0].Name != "jobset-train" || deduped[1].Name != "job-other-0" {
		t.Fatalf("JobSet parent dedup failed: got %d workloads", len(deduped))
	}

	// 2. Multi-PodSet completed JobFinished with replaced failed pod -> allPodSetsRecovered + partitionPodsByPodSet.
	multiWL := makeWorkload("wl-multi", "ai-lab",
		[]any{
			makePodSet("leader", 1, "2", nil, nil),
			makePodSet("worker", 2, "4", nil, nil),
		},
		[]any{
			map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(100)},
			map[string]any{"type": "Finished", "status": "True", "reason": "JobFinished", "message": "Job finished", "lastTransitionTime": iso(200)},
		},
		nil, nil,
	)
	multiPods := []map[string]any{
		{
			"metadata": map[string]any{"name": "l-0", "uid": "l0", "labels": map[string]any{"leaderworkerset.sigs.k8s.io/worker-index": "0"}},
			"status": map[string]any{
				"phase": "Succeeded", "startTime": iso(100),
				"containerStatuses": []any{map[string]any{"state": map[string]any{"terminated": map[string]any{"finishedAt": iso(200)}}}},
			},
		},
		{
			"metadata": map[string]any{"name": "w-0-fail", "uid": "wf", "labels": map[string]any{"leaderworkerset.sigs.k8s.io/worker-index": "1"}},
			"status":   map[string]any{"phase": "Failed", "startTime": iso(100)},
		},
		{
			"metadata": map[string]any{"name": "w-0-ok", "uid": "w1", "labels": map[string]any{"leaderworkerset.sigs.k8s.io/worker-index": "1"}},
			"status": map[string]any{
				"phase": "Succeeded", "startTime": iso(120),
				"containerStatuses": []any{map[string]any{"state": map[string]any{"terminated": map[string]any{"finishedAt": iso(200)}}}},
			},
		},
		{
			"metadata": map[string]any{"name": "w-1-ok", "uid": "w2", "labels": map[string]any{"leaderworkerset.sigs.k8s.io/worker-index": "2"}},
			"status": map[string]any{
				"phase": "Succeeded", "startTime": iso(100),
				"containerStatuses": []any{map[string]any{"state": map[string]any{"terminated": map[string]any{"finishedAt": iso(200)}}}},
			},
		},
	}
	clsMulti := ClassifyWorkloadForSaturation(multiWL, multiPods, 100, 200)
	// leader: 2 cpu * 100s = 200; worker w1: 4 cpu * 80s = 320; worker w2: 4 cpu * 100s = 400 -> 920 core-s!
	if clsMulti.Outcome != "completed" || math.Abs(clsMulti.EffResSec["cpu"]-920.0) > 1e-6 {
		t.Fatalf("multi-PodSet replaced failed pod failed: want completed cpu=920, got %+v", clsMulti)
	}

	// 3. supplementSlicesFromPSA: (a) empty podSets falls back to "admission" slice, (b) non-1:1 PSA supplements extra resources.
	wlPSAOnly := makeWorkload("wl-psa-only", "ai-lab", nil, nil, nil, map[string]any{
		"admission": map[string]any{
			"podSetAssignments": []any{
				map[string]any{"name": "main", "count": 3, "resourceUsage": map[string]any{"cpu": "6", "ephemeral-storage": "1Gi"}},
			},
		},
	})
	psaSlices := ExtractWorkloadPodSetSlices(wlPSAOnly, nil)
	if len(psaSlices) != 1 || psaSlices[0].Name != "admission" || psaSlices[0].PodCount != 3 || psaSlices[0].Resources["cpu"] != 6 {
		t.Fatalf("empty podSets PSA fallback mismatch: %+v", psaSlices)
	}

	wlNon1to1 := makeWorkload("wl-non-1to1", "ai-lab",
		[]any{
			makePodSet("ps-a", 1, "2", nil, nil),
			makePodSet("ps-b", 1, "2", nil, nil),
		},
		nil, nil,
		map[string]any{
			"admission": map[string]any{
				"podSetAssignments": []any{
					map[string]any{"name": "combined", "count": 4, "resourceUsage": map[string]any{"cpu": "8", "nvidia.com/gpu": "2"}},
				},
			},
		},
	)
	non1to1 := ExtractWorkloadPodSetSlices(wlNon1to1, nil)
	if len(non1to1) != 2 || non1to1[0].Resources["nvidia.com/gpu"] != 1 || non1to1[1].Resources["nvidia.com/gpu"] != 1 || non1to1[0].PodCount != 3 {
		t.Fatalf("non-1:1 PSA supplement mismatch: %+v", non1to1)
	}

	// 4. supplementSlicesFromPods fills missing resource key (GPU) and per-PodSet duration from Ray head pod.
	rayPod := map[string]any{
		"metadata": map[string]any{
			"name":        "ray-head-0",
			"labels":      map[string]any{"ray.io/node-type": "head"},
			"annotations": map[string]any{AnnPodExecTime: "75"},
		},
		"spec": map[string]any{
			"containers": []any{map[string]any{
				"name":      "c",
				"resources": map[string]any{"requests": map[string]any{"cpu": "2", "nvidia.com/gpu": "1"}},
			}},
		},
	}
	wlRay := makeWorkload("wl-ray", "ai-lab", []any{makePodSet("head", 1, "2", nil, nil)}, nil, nil, nil)
	raySlices := ExtractWorkloadPodSetSlices(wlRay, []map[string]any{rayPod})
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
