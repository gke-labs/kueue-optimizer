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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

func epochTime(ep float64) metav1.Time {
	return metav1.NewTime(time.Unix(int64(ep), 0).UTC())
}

func epochTimePtr(ep float64) *metav1.Time {
	t := epochTime(ep)
	return &t
}

func int32Ptr(v int32) *int32 { return &v }

func strPtr(v string) *string { return &v }

func makeCond(typ string, status metav1.ConditionStatus, ep float64, reason, msg string) metav1.Condition {
	c := metav1.Condition{Type: typ, Status: status, Reason: reason, Message: msg}
	if ep > 0 {
		c.LastTransitionTime = epochTime(ep)
	}
	return c
}

func makeNode(name, cpu, mem string, createdEp, deletedEp float64) corev1.Node {
	n := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse(cpu),
				corev1.ResourceMemory: resource.MustParse(mem),
				corev1.ResourcePods:   resource.MustParse("110"),
			},
		},
	}
	if createdEp > 0 {
		n.CreationTimestamp = epochTime(createdEp)
	}
	if deletedEp > 0 {
		n.DeletionTimestamp = epochTimePtr(deletedEp)
	}
	return n
}

func makePodSet(name string, count int32, cpu string, tplAnns map[string]string, minCount *int32) kueuev1beta2.PodSet {
	return kueuev1beta2.PodSet{
		Name:     kueuev1beta2.PodSetReference(name),
		Count:    count,
		MinCount: minCount,
		Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Annotations: tplAnns},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name: "c",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU: resource.MustParse(cpu),
							},
						},
					},
				},
			},
		},
	}
}

func makeWorkload(name, ns string, podSets []kueuev1beta2.PodSet, conds []metav1.Condition, mutate ...func(*kueuev1beta2.Workload)) kueuev1beta2.Workload {
	wl := kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec:       kueuev1beta2.WorkloadSpec{PodSets: podSets},
		Status:     kueuev1beta2.WorkloadStatus{Conditions: conds},
	}
	for _, fn := range mutate {
		if fn != nil {
			fn(&wl)
		}
	}
	return wl
}

func TestSnapshotD1NoAmbientKubeconfigAndLiveFailFast(t *testing.T) {
	// D1: missing kubeconfig returns nil and never reads KUBECONFIG env or path-traversal namespaces.
	t.Setenv("KUBECONFIG", "/nonexistent/should-not-be-read")
	if snap := LoadOrFetchClusterSnapshot(context.Background(), "", "../escape", "", t.TempDir()); snap != nil {
		t.Errorf("expected nil for path traversal namespace, got %v", snap)
	}
	if snap := LoadOrFetchClusterSnapshot(context.Background(), "", "missing-ns", "", t.TempDir()); snap != nil {
		t.Errorf("expected nil for missing kubeconfig, got %v", snap)
	}

	// JSON file loading works directly, and invalid JSON falls back to nil when no kubeconfig exists.
	tmp := t.TempDir()
	snapPath := filepath.Join(tmp, "snap.json")
	raw, err := json.Marshal(&k8sclient.ClusterSnapshot{Nodes: []corev1.Node{makeNode("n1", "4", "8Gi", 0, 0)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(snapPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	loaded := LoadOrFetchClusterSnapshot(context.Background(), snapPath, "x", "", tmp)
	if loaded == nil || len(loaded.Nodes) != 1 || loaded.Nodes[0].Name != "n1" {
		t.Fatalf("expected JSON snapshot with 1 node to load, got %+v", loaded)
	}
	for _, bad := range []string{`{`, `null`, `[]`, `{"capturedAtEpoch": 1}`} {
		badPath := filepath.Join(tmp, "bad.json")
		if err := os.WriteFile(badPath, []byte(bad), 0o644); err != nil {
			t.Fatal(err)
		}
		if got, err := loadOrFetchClusterSnapshotWithError(context.Background(), badPath, "missing-ns", "", tmp); got != nil || err != nil {
			t.Errorf("expected (nil, nil) fallback for invalid snapshot JSON %s without kubeconfig, got (%+v, %v)", bad, got, err)
		}
	}

	// Live FetchClusterSnapshotFromClient fails fast on /api/v1/nodes error.
	failNodes := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/nodes":
			if failNodes {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(corev1.NodeList{Items: []corev1.Node{makeNode("n1", "4", "8Gi", 0, 0)}})
		case "/apis/kueue.x-k8s.io/v1beta2/workloads":
			w.WriteHeader(http.StatusNotFound)
		case "/apis/kueue.x-k8s.io/v1beta1/workloads":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"apiVersion":"kueue.x-k8s.io/v1beta1","kind":"WorkloadList","items":[]}`))
		case "/api/v1/pods":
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

	if snap := FetchClusterSnapshotFromClient(context.Background(), cc); snap != nil {
		t.Errorf("expected nil on nodes 500 fail-fast, got %v", snap)
	}
	failNodes = false
	snap := FetchClusterSnapshotFromClient(context.Background(), cc)
	if snap == nil || len(snap.Nodes) != 1 {
		t.Errorf("expected live snapshot with 1 node, got %v", snap)
	}
}

func TestDurationD4D5D6AndCapacityM2(t *testing.T) {
	// D4: inflated cfg_dur capped by actual in-window wall runtime.
	cfg500 := 500.0
	dEff, dFull := CompletedEffectiveDuration(100, 150, 100, 200, &cfg500)
	if dEff != 50.0 || dFull != 500.0 {
		t.Errorf("D4 inflated cfg_dur: want (50, 500), got (%v, %v)", dEff, dFull)
	}

	// D5: requeued workload credits only post-eviction runtime, and pre-eviction Succeeded pod doesn't inflate FULL-DUR.
	wl := makeWorkload("wl-requeue", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", map[string]string{AnnPodExecTime: "40"}, nil)},
		[]metav1.Condition{
			makeCond("Admitted", metav1.ConditionTrue, 110, "", ""),
			makeCond("Evicted", metav1.ConditionFalse, 150, "", ""),
			makeCond("Finished", metav1.ConditionTrue, 190, "Succeeded", ""),
		},
		func(w *kueuev1beta2.Workload) {
			w.Status.RequeueState = &kueuev1beta2.RequeueState{Count: int32Ptr(1)}
		},
	)
	cls := ClassifyWorkloadForSaturation(&wl, nil, 100, 200)
	if cls.Outcome != "completed" || cls.EffResSec["cpu"] != 160.0 {
		t.Errorf("D5 requeued workload: want completed cpu=160, got %+v", cls)
	}

	// D6: pre-test stale workload finished <= start_epoch -> out_of_window.
	staleWL := makeWorkload("wl-old", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", nil, nil)},
		[]metav1.Condition{
			makeCond("Admitted", metav1.ConditionTrue, 50, "", ""),
			makeCond("Finished", metav1.ConditionTrue, 100, "Succeeded", ""),
		},
	)
	if c := ClassifyWorkloadForSaturation(&staleWL, nil, 100, 200); c.Outcome != "out_of_window" {
		t.Errorf("D6 stale workload: want out_of_window, got %+v", c)
	}

	// M2: dynamic nodeCapacityTimeline (same-epoch last-wins, +1ms rounding, bool/NaN/Inf/non-positive/ephemeral-storage rejected).
	snapFromJSON, err := k8sclient.UnmarshalClusterSnapshot([]byte(`{
		"nodes": [],
		"nodeCapacityTimeline": [
			{"epoch": 100.0005, "capacity": {"cpu": 4.0, "badBool": true, "ephemeral-storage": "100Gi"}},
			{"epoch": 150.0, "capacity": {"cpu": 99.0}},
			{"epoch": 150.0, "capacity": {"cpu": 8.0}}
		]
	}`))
	if err != nil {
		t.Fatalf("UnmarshalClusterSnapshot timeline: %v", err)
	}
	snapFromJSON.NodeCapacityTimeline[0].Capacity["badNaN"] = math.NaN()
	snapFromJSON.NodeCapacityTimeline[0].Capacity["badInf"] = math.Inf(1)
	snapFromJSON.NodeCapacityTimeline[0].Capacity["zero"] = 0
	snapFromJSON.NodeCapacityTimeline[0].Capacity["neg"] = -1
	snapFromJSON.NodeCapacityTimeline[0].Capacity[string(corev1.ResourceEphemeralStorage)] = 50
	snapFromJSON.NodeCapacityTimeline = append(snapFromJSON.NodeCapacityTimeline, k8sclient.NodeCapacityPoint{
		Epoch:    math.NaN(),
		Capacity: map[string]float64{"cpu": 999},
	})
	capSec, avgCap := IntegrateClusterCapacity(nil, 100.0, 200.0, snapFromJSON.NodeCapacityTimeline)
	// [100,150]: 4*50=200; [150,200]: 8*50=400 -> total 600, avg 6.0
	if math.Abs(capSec["cpu"]-600.0) > 1e-6 || math.Abs(avgCap["cpu"]-6.0) > 1e-6 {
		t.Errorf("M2 timeline integration failed: capSec=%v avgCap=%v", capSec, avgCap)
	}
	for _, badKey := range []string{"badBool", "badNaN", "badInf", "zero", "neg", string(corev1.ResourceEphemeralStorage)} {
		if _, exists := capSec[badKey]; exists {
			t.Errorf("capacity key %q should be rejected, got %v", badKey, capSec)
		}
	}

	// M2 fallback: Node creationTimestamp/deletionTimestamp clipping.
	nodes := []corev1.Node{makeNode("n1", "4", "8Gi", 120, 180)}
	capSecN, _ := IntegrateClusterCapacity(nodes, 100.0, 200.0, nil)
	if math.Abs(capSecN["cpu"]-240.0) > 1e-6 {
		t.Errorf("M2 node timestamp clipping: want 240, got %v", capSecN["cpu"])
	}
}

func TestPerPodSetM1PartialM3AndStatesM4(t *testing.T) {
	// M1: independent per-PodSet durations, per-PodSet infinite-duration, invalid "0" does not clear WL infinite.
	wlM1 := makeWorkload("wl-m1", "ai-lab",
		[]kueuev1beta2.PodSet{
			makePodSet("short", 1, "2", map[string]string{AnnPodExecTime: "100"}, nil),
			makePodSet("long", 1, "2", map[string]string{AnnPodExecTime: "0"}, nil), // invalid "0" preserves WL infinite!
		},
		[]metav1.Condition{
			makeCond("Admitted", metav1.ConditionTrue, 100, "", ""),
		},
		func(w *kueuev1beta2.Workload) {
			w.Annotations = map[string]string{AnnInfiniteDuration: "true"}
		},
	)
	slices := ExtractWorkloadPodSetSlices(&wlM1, nil)
	if len(slices) != 2 || slices[0].CfgDurSec == nil || *slices[0].CfgDurSec != 100 || slices[0].IsInfinite {
		t.Fatalf("M1 short slice mismatch: %+v", slices)
	}
	if !slices[1].IsInfinite || slices[1].CfgDurSec != nil {
		t.Fatalf("M1 invalid template duration 0 cleared WL infinite: %+v", slices[1])
	}

	// M3: partial admission authoritative podSetAssignments count + count=0 PodSet.
	wlM3 := makeWorkload("wl-m3", "ai-lab",
		[]kueuev1beta2.PodSet{
			makePodSet("worker", 5, "1", map[string]string{AnnPodExecTime: "100"}, int32Ptr(2)),
			makePodSet("empty", 0, "1", nil, nil),
		},
		[]metav1.Condition{
			makeCond("Admitted", metav1.ConditionTrue, 100, "", ""),
			makeCond("Finished", metav1.ConditionTrue, 300, "Succeeded", ""),
		},
		func(w *kueuev1beta2.Workload) {
			w.Status.Admission = &kueuev1beta2.Admission{
				PodSetAssignments: []kueuev1beta2.PodSetAssignment{
					{
						Name:          "worker",
						Count:         int32Ptr(4),
						ResourceUsage: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
					},
					{
						Name:  "empty",
						Count: int32Ptr(0),
					},
				},
			}
		},
	)
	// R2 #18: GC-recovered uneven multi-wave Job (count=5, admitted=4, dur=100s, wall=200s) -> est_wave_factor = min(5/4=1.25, 2) = 1.25 -> 125s * 4 = 500 core-s!
	clsM3 := ClassifyWorkloadForSaturation(&wlM3, nil, 100, 300)
	if clsM3.Outcome != "completed" || math.Abs(clsM3.EffResSec["cpu"]-500.0) > 1e-6 {
		t.Errorf("M3/#18 GC-recovered uneven multi-wave: want completed cpu=500, got %+v", clsM3)
	}

	// M4: QuotaReserved=True without Admitted=True -> pending.
	wlQR := makeWorkload("wl-qr", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "2", nil, nil)},
		[]metav1.Condition{makeCond("QuotaReserved", metav1.ConditionTrue, 0, "", "")},
	)
	if c := ClassifyWorkloadForSaturation(&wlQR, nil, 100, 200); c.Outcome != "pending" {
		t.Errorf("M4 QuotaReserved without Admitted: want pending, got %+v", c)
	}

	// M4: Admitted=True with only Pending pods -> admitted_pending_pods.
	wlAP := makeWorkload("wl-ap", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "2", nil, nil)},
		[]metav1.Condition{makeCond("Admitted", metav1.ConditionTrue, 100, "", "")},
	)
	pendingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "ai-lab"},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}
	if c := ClassifyWorkloadForSaturation(&wlAP, []*corev1.Pod{pendingPod}, 100, 200); c.Outcome != "admitted_pending_pods" {
		t.Errorf("M4 admitted with pending pods: want admitted_pending_pods, got %+v", c)
	}

	// M4: preempted-t0-resubmit=true -> excluded_interrupted.
	wlT0 := makeWorkload("wl-t0", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "2", nil, nil)},
		nil,
		func(w *kueuev1beta2.Workload) {
			w.Annotations = map[string]string{AnnPreemptedT0Resubmit: "true"}
		},
	)
	if c := ClassifyWorkloadForSaturation(&wlT0, nil, 100, 200); c.Outcome != "excluded_interrupted" {
		t.Errorf("M4 preempted-t0-resubmit: want excluded_interrupted, got %+v", c)
	}

	// M4: infra-pods accounting in full report.
	snap := &k8sclient.ClusterSnapshot{
		Nodes: []corev1.Node{makeNode("n1", "4", "8Gi", 90, 0)},
		Pods: []corev1.Pod{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "infra-1", Namespace: "infra-pods"},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name: "c",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
							},
						},
					},
				},
				Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: epochTimePtr(100)},
			},
		},
	}
	comp := ComputeSaturationComponents(snap, 100, 200)
	if comp == nil {
		t.Fatalf("M4 infra-pods ComputeSaturationComponents returned nil")
	}
	rows, sub := FormatSaturationReport(comp.CapResSec, comp.AvgCap, comp.Acc, 100)
	if len(rows) == 0 || !strings.Contains(sub, "Initial Infra Pods: 1 (completed=0, active_at_end=1)") {
		t.Errorf("M4 infra-pods accounting failed: rows=%v sub=%s", rows, sub)
	}
	if rows[0][0] != "cpu" || rows[0][2] != "50.00%" {
		t.Errorf("M4 infra-pods CPU saturation: want 50.00%%, got %v", rows[0])
	}
}
