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

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
	"k8s.io/client-go/rest"
)

func iso(ep float64) string {
	return time.Unix(int64(ep), 0).UTC().Format(time.RFC3339)
}

func makeNode(name, cpu, mem string, created, deleted string) map[string]any {
	meta := map[string]any{"name": name}
	if created != "" {
		meta["creationTimestamp"] = created
	}
	if deleted != "" {
		meta["deletionTimestamp"] = deleted
	}
	return map[string]any{
		"metadata": meta,
		"status": map[string]any{
			"allocatable": map[string]any{"cpu": cpu, "memory": mem, "pods": "110"},
		},
	}
}

func makeWorkload(name, ns string, podSets []any, conds []any, extraMeta, extraStatus map[string]any) map[string]any {
	meta := map[string]any{"name": name, "namespace": ns}
	for k, v := range extraMeta {
		meta[k] = v
	}
	st := map[string]any{"conditions": conds}
	for k, v := range extraStatus {
		st[k] = v
	}
	return map[string]any{
		"metadata": meta,
		"spec":     map[string]any{"podSets": podSets},
		"status":   st,
	}
}

func makePodSet(name string, count int, cpu string, tplAnns map[string]any, minCount *int) map[string]any {
	ps := map[string]any{
		"name":  name,
		"count": count,
		"template": map[string]any{
			"metadata": map[string]any{"annotations": tplAnns},
			"spec": map[string]any{
				"containers": []any{
					map[string]any{
						"name":      "c",
						"resources": map[string]any{"requests": map[string]any{"cpu": cpu}},
					},
				},
			},
		},
	}
	if minCount != nil {
		ps["minCount"] = *minCount
	}
	return ps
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

	// JSON file loading works directly.
	tmp := t.TempDir()
	snapPath := filepath.Join(tmp, "snap.json")
	raw, _ := json.Marshal(map[string]any{"nodes": []any{makeNode("n1", "4", "8Gi", "", "")}})
	if err := os.WriteFile(snapPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if snap := LoadOrFetchClusterSnapshot(context.Background(), snapPath, "x", "", tmp); snap == nil {
		t.Fatalf("expected JSON snapshot to load")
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
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{makeNode("n1", "4", "8Gi", "", "")}})
		case "/apis/kueue.x-k8s.io/v1beta2/workloads":
			w.WriteHeader(http.StatusNotFound)
		case "/apis/kueue.x-k8s.io/v1beta1/workloads":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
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
	if snap == nil || len(schema.SliceOfMaps(snap["nodes"])) != 1 {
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
		[]any{makePodSet("main", 1, "4", map[string]any{AnnPodExecTime: "40"}, nil)},
		[]any{
			map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(110)},
			map[string]any{"type": "Evicted", "status": "False", "lastTransitionTime": iso(150)},
			map[string]any{"type": "Finished", "status": "True", "reason": "Succeeded", "lastTransitionTime": iso(190)},
		},
		nil,
		map[string]any{"requeueState": map[string]any{"count": 1}},
	)
	cls := ClassifyWorkloadForSaturation(wl, nil, 100, 200)
	if cls.Outcome != "completed" || cls.EffResSec["cpu"] != 160.0 {
		t.Errorf("D5 requeued workload: want completed cpu=160, got %+v", cls)
	}

	// D6: pre-test stale workload finished <= start_epoch -> out_of_window.
	staleWL := makeWorkload("wl-old", "ai-lab",
		[]any{makePodSet("main", 1, "4", nil, nil)},
		[]any{
			map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(50)},
			map[string]any{"type": "Finished", "status": "True", "reason": "Succeeded", "lastTransitionTime": iso(100)},
		},
		nil, nil,
	)
	if c := ClassifyWorkloadForSaturation(staleWL, nil, 100, 200); c.Outcome != "out_of_window" {
		t.Errorf("D6 stale workload: want out_of_window, got %+v", c)
	}

	// M2: dynamic nodeCapacityTimeline (same-epoch last-wins, +1ms rounding, NaN/Inf/bool rejected).
	tl := []map[string]any{
		{"epoch": 100.0005, "capacity": map[string]any{"cpu": 4.0, "badBool": true, "badNaN": math.NaN()}},
		{"epoch": 150.0, "capacity": map[string]any{"cpu": 99.0}}, // overridden by next same-epoch entry
		{"epoch": 150.0, "capacity": map[string]any{"cpu": 8.0}},
	}
	capSec, avgCap := IntegrateClusterCapacity(nil, 100.0, 200.0, tl)
	// [100,150]: 4*50=200; [150,200]: 8*50=400 -> total 600, avg 6.0
	if math.Abs(capSec["cpu"]-600.0) > 1e-6 || math.Abs(avgCap["cpu"]-6.0) > 1e-6 {
		t.Errorf("M2 timeline integration failed: capSec=%v avgCap=%v", capSec, avgCap)
	}
	if _, exists := capSec["badBool"]; exists {
		t.Errorf("bool capacity should be rejected")
	}

	// M2 fallback: Node creationTimestamp/deletionTimestamp clipping.
	nodes := []map[string]any{makeNode("n1", "4", "8Gi", iso(120), iso(180))}
	capSecN, _ := IntegrateClusterCapacity(nodes, 100.0, 200.0, nil)
	if math.Abs(capSecN["cpu"]-240.0) > 1e-6 {
		t.Errorf("M2 node timestamp clipping: want 240, got %v", capSecN["cpu"])
	}
}

func TestPerPodSetM1PartialM3AndStatesM4(t *testing.T) {
	// M1: independent per-PodSet durations, per-PodSet infinite-duration, invalid "0" does not clear WL infinite.
	wlM1 := makeWorkload("wl-m1", "ai-lab",
		[]any{
			makePodSet("short", 1, "2", map[string]any{AnnPodExecTime: "100"}, nil),
			makePodSet("long", 1, "2", map[string]any{AnnPodExecTime: "0"}, nil), // invalid "0" preserves WL infinite!
		},
		[]any{
			map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(100)},
		},
		map[string]any{"annotations": map[string]any{AnnInfiniteDuration: "true"}},
		nil,
	)
	slices := ExtractWorkloadPodSetSlices(wlM1, nil)
	if len(slices) != 2 || slices[0].CfgDurSec == nil || *slices[0].CfgDurSec != 100 || slices[0].IsInfinite {
		t.Fatalf("M1 short slice mismatch: %+v", slices)
	}
	if !slices[1].IsInfinite || slices[1].CfgDurSec != nil {
		t.Fatalf("M1 invalid template duration 0 cleared WL infinite: %+v", slices[1])
	}

	// M3: partial admission authoritative podSetAssignments count + count=0 PodSet.
	min2 := 2
	wlM3 := makeWorkload("wl-m3", "ai-lab",
		[]any{
			makePodSet("worker", 5, "1", map[string]any{AnnPodExecTime: "100"}, &min2),
			makePodSet("empty", 0, "1", nil, nil),
		},
		[]any{
			map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(100)},
			map[string]any{"type": "Finished", "status": "True", "reason": "Succeeded", "lastTransitionTime": iso(300)},
		},
		nil,
		map[string]any{
			"admission": map[string]any{
				"podSetAssignments": []any{
					map[string]any{"name": "worker", "count": 4, "resourceUsage": map[string]any{"cpu": "4"}},
					map[string]any{"name": "empty", "count": 0},
				},
			},
		},
	)
	// R2 #18: GC-recovered uneven multi-wave Job (count=5, admitted=4, dur=100s, wall=200s) -> est_wave_factor = min(5/4=1.25, 2) = 1.25 -> 125s * 4 = 500 core-s!
	clsM3 := ClassifyWorkloadForSaturation(wlM3, nil, 100, 300)
	if clsM3.Outcome != "completed" || math.Abs(clsM3.EffResSec["cpu"]-500.0) > 1e-6 {
		t.Errorf("M3/#18 GC-recovered uneven multi-wave: want completed cpu=500, got %+v", clsM3)
	}

	// M4: QuotaReserved=True without Admitted=True -> pending.
	wlQR := makeWorkload("wl-qr", "ai-lab",
		[]any{makePodSet("main", 1, "2", nil, nil)},
		[]any{map[string]any{"type": "QuotaReserved", "status": "True"}},
		nil, nil,
	)
	if c := ClassifyWorkloadForSaturation(wlQR, nil, 100, 200); c.Outcome != "pending" {
		t.Errorf("M4 QuotaReserved without Admitted: want pending, got %+v", c)
	}

	// M4: Admitted=True with only Pending pods -> admitted_pending_pods.
	wlAP := makeWorkload("wl-ap", "ai-lab",
		[]any{makePodSet("main", 1, "2", nil, nil)},
		[]any{map[string]any{"type": "Admitted", "status": "True", "lastTransitionTime": iso(100)}},
		nil, nil,
	)
	pendingPod := map[string]any{"metadata": map[string]any{"name": "p1", "namespace": "ai-lab"}, "status": map[string]any{"phase": "Pending"}}
	if c := ClassifyWorkloadForSaturation(wlAP, []map[string]any{pendingPod}, 100, 200); c.Outcome != "admitted_pending_pods" {
		t.Errorf("M4 admitted with pending pods: want admitted_pending_pods, got %+v", c)
	}

	// M4: preempted-t0-resubmit=true -> excluded_interrupted.
	wlT0 := makeWorkload("wl-t0", "ai-lab",
		[]any{makePodSet("main", 1, "2", nil, nil)},
		nil,
		map[string]any{"annotations": map[string]any{AnnPreemptedT0Resubmit: "true"}},
		nil,
	)
	if c := ClassifyWorkloadForSaturation(wlT0, nil, 100, 200); c.Outcome != "excluded_interrupted" {
		t.Errorf("M4 preempted-t0-resubmit: want excluded_interrupted, got %+v", c)
	}

	// M4: infra-pods accounting in full report.
	snap := map[string]any{
		"nodes": []any{makeNode("n1", "4", "8Gi", iso(90), "")},
		"pods": []any{
			map[string]any{
				"metadata": map[string]any{"name": "infra-1", "namespace": "infra-pods"},
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "2"}}}},
				},
				"status": map[string]any{"phase": "Running", "startTime": iso(100)},
			},
		},
	}
	rows, sub := ComputeEffectiveClusterSaturation(snap, 100, 200)
	if len(rows) == 0 || !strings.Contains(sub, "Initial Infra Pods: 1 (completed=0, active_at_end=1)") {
		t.Errorf("M4 infra-pods accounting failed: rows=%v sub=%s", rows, sub)
	}
	if rows[0][0] != "cpu" || rows[0][2] != "50.00%" {
		t.Errorf("M4 infra-pods CPU saturation: want 50.00%%, got %v", rows[0])
	}
}
