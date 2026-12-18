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

package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func newMockChamberClient(t *testing.T, handler http.HandlerFunc) (*k8sclient.ChamberClient, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	client, err := k8sclient.NewChamberClientFromConfig(&rest.Config{
		Host:          srv.URL,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	}, nil)
	if err != nil {
		t.Fatalf("NewChamberClientFromConfig: %v", err)
	}
	t.Cleanup(client.Close)
	return client, srv
}

func TestPlanCreationBatchAndAnchorClustering(t *testing.T) {
	// Anchor-based <=1us clustering must NOT chain 0.0, 0.0000008, 0.0000016 into one cluster.
	items := []ScheduledWorkflow{
		{Seq: 1, TargetWallOffsetSec: 0.0, CreationEpoch: 100},
		{Seq: 2, TargetWallOffsetSec: 0.0000008, CreationEpoch: 101},
		{Seq: 3, TargetWallOffsetSec: 0.0000016, CreationEpoch: 102},
	}
	clusters := clusterByTargetWallOffset(items)
	if len(clusters) != 2 || len(clusters[0]) != 2 || len(clusters[1]) != 1 {
		t.Fatalf("expected anchor-based clustering [2, 1], got sizes [%d, ...]: %+v", len(clusters), clusters)
	}

	// Small batch with 3 creation epochs -> spaces first tier now, defers rest.
	batch := []ScheduledWorkflow{
		{Seq: 1, TargetWallOffsetSec: 1.0, CreationEpoch: 10.0},
		{Seq: 2, TargetWallOffsetSec: 1.0, CreationEpoch: 10.0},
		{Seq: 3, TargetWallOffsetSec: 1.0, CreationEpoch: 20.0},
		{Seq: 4, TargetWallOffsetSec: 1.0, CreationEpoch: 30.0},
	}
	plan := PlanCreationBatch(batch, nil, 0)
	if len(plan.CreateNow) != 2 || len(plan.Deferred) != 2 || !plan.WaitNextSecond {
		t.Fatalf("expected FIFO spacing (2 now, 2 deferred, waitNextSecond=true), got %+v", plan)
	}

	// Short remaining run time disables spacing and falls back to sequential (MaxWorkers=1).
	shortCap := 4.0
	planShort := PlanCreationBatch(batch, &shortCap, 0)
	if len(planShort.CreateNow) != 4 || len(planShort.Deferred) != 0 || planShort.MaxWorkers != 1 || planShort.WaitNextSecond {
		t.Fatalf("expected sequential fallback on tight cap, got %+v", planShort)
	}
}

func TestWorkloadNameMatchesOwnerAndTaintToleration(t *testing.T) {
	if !WorkloadNameMatchesOwner("job-train-a1b2c", "Job", "train") {
		t.Fatalf("expected exact 5-hex suffix to match")
	}
	if WorkloadNameMatchesOwner("job-train-eval-a1b2c", "Job", "train") {
		t.Fatalf("sibling prefix train-eval must NOT match train")
	}
	longOwner := strings.Repeat("x", 60)
	trunc57 := ("job-" + longOwner)[:57]
	if !WorkloadNameMatchesOwner(trunc57+"-09af3", "Job", longOwner) {
		t.Fatalf("expected 57-char truncation branch to match")
	}

	// Finite tolerationSeconds (DefaultTolerationSeconds: 300) must NOT grant NoExecute immunity.
	podSpec := &corev1.PodSpec{
		Tolerations: []corev1.Toleration{
			{
				Key:               "node.kubernetes.io/not-ready",
				Operator:          corev1.TolerationOpExists,
				Effect:            corev1.TaintEffectNoExecute,
				TolerationSeconds: ptr.To[int64](300),
			},
		},
	}
	taint := &corev1.Taint{Key: "node.kubernetes.io/not-ready", Effect: corev1.TaintEffectNoExecute}
	if PodToleratesTaint(podSpec, taint, true) {
		t.Fatalf("finite tolerationSeconds must NOT grant immunity when requireIndefiniteNoExecute=true")
	}
	if !PodToleratesTaint(podSpec, taint, false) {
		t.Fatalf("expected toleration match when requireIndefiniteNoExecute=false")
	}

	// Indefinite toleration (no tolerationSeconds) grants immunity.
	indefSpec := &corev1.PodSpec{
		Tolerations: []corev1.Toleration{
			{Key: "node.kubernetes.io/not-ready", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
		},
	}
	if !PodToleratesTaint(indefSpec, taint, true) {
		t.Fatalf("indefinite NoExecute toleration should grant immunity")
	}
}

func TestComputeT0AdmissionAgeOffsets(t *testing.T) {
	gotAllZero := ComputeT0AdmissionAgeOffsets([]float64{0, 0, 0})
	if len(gotAllZero) != 3 || gotAllZero[0] != 3 || gotAllZero[1] != 2 || gotAllZero[2] != 1 {
		t.Fatalf("expected decreasing fallback [3 2 1], got %v", gotAllZero)
	}
	gotMixed := ComputeT0AdmissionAgeOffsets([]float64{10, 0, 5})
	if gotMixed[0] != 10 || gotMixed[1] != 0 || gotMixed[2] != 5 {
		t.Fatalf("zero-age must stay 0 when any positive age exists, got %v", gotMixed)
	}
}

func TestExecuteScheduledInfraEventNodeRFC7396NullAnd404Skip(t *testing.T) {
	var mu sync.Mutex
	var nodePatches []map[string]any
	var statusPatches []map[string]any

	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/nodes/missing-node":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
		case r.Method == "GET" && r.URL.Path == "/api/v1/nodes/node-1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name":   "node-1",
					"labels": map[string]any{"keep": "yes", "drop-me": "old"},
				},
				"status": map[string]any{
					"allocatable": map[string]any{"cpu": "16", "nvidia.com/gpu": "8"},
					"capacity":    map[string]any{"cpu": "16", "nvidia.com/gpu": "8"},
				},
			})
		case r.Method == "PATCH" && r.URL.Path == "/api/v1/nodes/node-1":
			var p map[string]any
			_ = json.Unmarshal(bodyBytes, &p)
			mu.Lock()
			nodePatches = append(nodePatches, p)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == "PATCH" && r.URL.Path == "/api/v1/nodes/node-1/status":
			var p map[string]any
			_ = json.Unmarshal(bodyBytes, &p)
			mu.Lock()
			statusPatches = append(statusPatches, p)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	})

	bundle := &ScenarioBundle{WorkloadNamespaces: []string{"default"}, InfraPodsNamespace: "infra-pods"}

	// 1. Missing node Update returns reason="not_found" without error.
	deferred, reason, err := ExecuteScheduledInfraEvent(context.Background(), client, bundle, ScheduledInfraEvent{
		EventType: "Update", ObjectKind: "Node", Name: "missing-node", Manifest: &unstructured.Unstructured{Object: map[string]any{}},
	}, 1.0, nil)
	if err != nil || deferred || reason != "not_found" {
		t.Fatalf("missing node expected (false, 'not_found', nil), got (%v, %q, %v)", deferred, reason, err)
	}

	// 2. Live node Update with explicit labels + capacity emits explicit RFC 7396 null for dropped keys.
	_, reason, err = ExecuteScheduledInfraEvent(context.Background(), client, bundle, ScheduledInfraEvent{
		EventType: "Update", ObjectKind: "Node", Name: "node-1",
		HasExplicitLabels: true, HasExplicitCapacity: true,
		Manifest: &unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{"labels": map[string]any{"keep": "yes"}},
			"spec":     map[string]any{"unschedulable": false},
			"status": map[string]any{
				"allocatable": map[string]any{"cpu": "8"},
				"capacity":    map[string]any{"cpu": "8"},
			},
		}},
	}, 2.0, nil)
	if err != nil || reason != "" {
		t.Fatalf("live node Update error: reason=%q err=%v", reason, err)
	}
	if len(nodePatches) != 1 {
		t.Fatalf("expected 1 node metadata/spec patch, got %d", len(nodePatches))
	}
	lbls := schema.AsMap(schema.AsMap(nodePatches[0]["metadata"])["labels"])
	if val, exists := lbls["drop-me"]; !exists || val != nil {
		t.Fatalf("expected explicit RFC 7396 null for dropped label 'drop-me', got exists=%v val=%v", exists, val)
	}
	if len(statusPatches) != 1 {
		t.Fatalf("expected 1 node status patch, got %d", len(statusPatches))
	}
	alloc := schema.AsMap(schema.AsMap(statusPatches[0]["status"])["allocatable"])
	if val, exists := alloc["nvidia.com/gpu"]; !exists || val != nil {
		t.Fatalf("expected explicit RFC 7396 null for dropped allocatable 'nvidia.com/gpu', got exists=%v val=%v", exists, val)
	}
}

func TestTwoPollVanishGuardAndReappearance(t *testing.T) {
	s := &singleClusterReplayState{
		initialWLKeys:        map[[2]string]bool{},
		everSeenSchedWLKeys:  map[[2]string]bool{},
		everFinishedSchedWLs: map[[2]string]bool{},
		cancelledSchedWLKeys: map[[2]string]bool{},
		vanishedAssumedFin:   map[[2]string]bool{},
		absentPollCounts:     map[[2]string]int{},
	}
	wk := [2]string{"work", "job-a-12345"}

	// Poll 1: workload observed running.
	s.recordSchedWLProgress(chamber.ClusterStatusSnapshot{
		WorkloadsQueryOK:    true,
		PresentWorkloadKeys: map[[2]string]bool{wk: true},
	}, true)
	if !s.everSeenSchedWLKeys[wk] || s.everFinishedSchedWLs[wk] {
		t.Fatalf("after poll 1 expected seen=true finished=false")
	}

	// Poll 2: absent once -> must NOT be assumed finished yet.
	s.recordSchedWLProgress(chamber.ClusterStatusSnapshot{
		WorkloadsQueryOK:    true,
		PresentWorkloadKeys: map[[2]string]bool{},
	}, true)
	if s.everFinishedSchedWLs[wk] {
		t.Fatalf("1 absent poll must NOT mark workload finished")
	}

	// Poll 3: absent twice in a row -> assumed finished.
	s.recordSchedWLProgress(chamber.ClusterStatusSnapshot{
		WorkloadsQueryOK:    true,
		PresentWorkloadKeys: map[[2]string]bool{},
	}, true)
	if !s.everFinishedSchedWLs[wk] || !s.vanishedAssumedFin[wk] {
		t.Fatalf("2 consecutive absent polls should mark workload finished via vanish guard")
	}

	// Poll 4: workload reappears unfinished -> must clear assumed-finished state!
	s.recordSchedWLProgress(chamber.ClusterStatusSnapshot{
		WorkloadsQueryOK:    true,
		PresentWorkloadKeys: map[[2]string]bool{wk: true},
	}, true)
	if s.everFinishedSchedWLs[wk] || s.vanishedAssumedFin[wk] {
		t.Fatalf("reappeared unfinished workload must be removed from finished & vanishedAssumedFin")
	}
}

func TestReleaseT0HoldAndCompensateBootstrapLagFailFast(t *testing.T) {
	attempts := 0
	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "PATCH" && strings.HasSuffix(r.URL.Path, "/pods/p-ok") {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":{"phase":"Running"}}`))
			return
		}
		if r.Method == "PATCH" && strings.HasSuffix(r.URL.Path, "/pods/p-fail") {
			attempts++
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"message":"boom"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	})

	hold := &T0HoldState{}
	hold.Set([][2]string{{"work", "p-ok"}}, true)
	released, err := ReleaseT0CompletionHold(context.Background(), client, hold)
	if err != nil || released != 1 || len(hold.HeldPods) != 0 || hold.HoldPodCompletionHeld {
		t.Fatalf("ReleaseT0CompletionHold failed: released=%d err=%v hold=%+v", released, err, hold)
	}

	// Held finite pod failing all retries must return error (fail-fast).
	pods := []InitialPodSpec{{
		Name: "p-fail", Namespace: "work", RemainingDurationSec: 5.0,
		Manifest: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-fail"}},
	}}
	_, err = CompensateFiniteT0PodsForBootstrapLag(context.Background(), client, hold, pods, 1.0, true, 2, time.Millisecond, nil)
	if err == nil {
		t.Fatalf("expected fail-fast error when held finite t0 pod fails to release")
	}
	if attempts < 2 {
		t.Fatalf("expected retry attempts >= 2, got %d", attempts)
	}
}

func TestRunTestrunnerFlagValidationExitCodes(t *testing.T) {
	opts := DefaultTestrunnerOptions()
	opts.RootDir = "."
	opts.ScenarioDir = t.TempDir()
	opts.Cleanup = true
	opts.CleanupWorkloads = true
	var out, errBuf bytes.Buffer
	if code := RunTestrunner(context.Background(), opts, &out, &errBuf); code != 2 {
		t.Fatalf("expected exit code 2 for --cleanup + --cleanup-workloads, got %d (%s)", code, errBuf.String())
	}

	// MultiKueue-only flag on single-cluster dir -> exit code 2.
	opts2 := DefaultTestrunnerOptions()
	opts2.RootDir = "."
	opts2.ScenarioDir = t.TempDir()
	opts2.NamespacePrefix = "mk-test"
	errBuf.Reset()
	if code := RunTestrunner(context.Background(), opts2, &out, &errBuf); code != 2 {
		t.Fatalf("expected exit code 2 for --namespace-prefix on non-MK dir, got %d (%s)", code, errBuf.String())
	}

	// Dry-run cleanup on single-cluster dir -> exit code 0.
	opts3 := DefaultTestrunnerOptions()
	opts3.RootDir = "."
	opts3.ScenarioDir = t.TempDir()
	opts3.Cleanup = true
	opts3.DryRun = true
	out.Reset()
	errBuf.Reset()
	if code := RunTestrunner(context.Background(), opts3, &out, &errBuf); code != 0 {
		t.Fatalf("expected exit code 0 for --cleanup --dry-run, got %d (%s)", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "[dry-run] Would tear down chamber") {
		t.Fatalf("unexpected cleanup dry-run stdout: %q", out.String())
	}
}

func TestPostT0NodeUpdateDoesNotClobberLiveNodeInfo(t *testing.T) {
	dir := t.TempDir()
	infraPath := filepath.Join(dir, "infra.json")
	wfPath := filepath.Join(dir, "workflows.json")

	writeJSONLFile(t, infraPath, []any{
		map[string]any{
			"timestamp": "2026-01-01T00:00:00Z",
			"eventType": "New",
			"payload": map[string]any{
				"apiVersion": "v1",
				"kind":       "Node",
				"metadata": map[string]any{
					"name":   "node-arm64",
					"labels": map[string]any{"kubernetes.io/hostname": "node-arm64"},
				},
				"status": map[string]any{
					"allocatable": map[string]any{"cpu": "8", "memory": "16Gi", "pods": "110"},
					"capacity":    map[string]any{"cpu": "8", "memory": "16Gi", "pods": "110"},
					"nodeInfo": map[string]any{
						"architecture":    "arm64",
						"kubeletVersion":  "v1.31.2",
						"operatingSystem": "linux",
					},
				},
			},
		},
		// Post-t0 capacity-bearing Update with omitted status.nodeInfo must NOT emit synthetic amd64/fake nodeInfo.
		map[string]any{
			"timestamp": "2026-01-01T00:00:30Z",
			"eventType": "Update",
			"payload": map[string]any{
				"apiVersion": "v1",
				"kind":       "Node",
				"metadata": map[string]any{
					"name":   "node-arm64",
					"labels": map[string]any{"kubernetes.io/hostname": "node-arm64"},
				},
				"status": map[string]any{
					"allocatable": map[string]any{"cpu": "16", "memory": "32Gi", "pods": "110"},
					"capacity":    map[string]any{"cpu": "16", "memory": "32Gi", "pods": "110"},
				},
			},
		},
		// Post-t0 capacity-bearing Update with explicit partial status.nodeInfo preserves only the explicit field.
		map[string]any{
			"timestamp": "2026-01-01T00:00:40Z",
			"eventType": "Update",
			"payload": map[string]any{
				"apiVersion": "v1",
				"kind":       "Node",
				"metadata": map[string]any{
					"name":   "node-arm64",
					"labels": map[string]any{"kubernetes.io/hostname": "node-arm64"},
				},
				"status": map[string]any{
					"allocatable": map[string]any{"cpu": "16", "memory": "32Gi", "pods": "110"},
					"capacity":    map[string]any{"cpu": "16", "memory": "32Gi", "pods": "110"},
					"nodeInfo": map[string]any{
						"kubeletVersion": "v1.32.0",
					},
				},
			},
		},
		// Post-t0 New Node with omitted status.nodeInfo still receives KWOK default nodeInfo.
		map[string]any{
			"timestamp": "2026-01-01T00:00:50Z",
			"eventType": "New",
			"payload": map[string]any{
				"apiVersion": "v1",
				"kind":       "Node",
				"metadata": map[string]any{
					"name":   "node-post-new",
					"labels": map[string]any{"kubernetes.io/hostname": "node-post-new"},
				},
				"status": map[string]any{
					"allocatable": map[string]any{"cpu": "4", "memory": "8Gi", "pods": "110"},
					"capacity":    map[string]any{"cpu": "4", "memory": "8Gi", "pods": "110"},
				},
			},
		},
	})
	writeJSONLFile(t, wfPath, nil)

	initWin := 5.0
	bundle, err := LoadScenarioBundle(LoadScenarioOptions{
		ScenarioDir:      dir,
		Speedup:          1.0,
		InitialWindowSec: &initWin,
	})
	if err != nil {
		t.Fatalf("LoadScenarioBundle: %v", err)
	}
	if len(bundle.ScheduledInfraEvents) != 3 {
		t.Fatalf("ScheduledInfraEvents len = %d, want 3", len(bundle.ScheduledInfraEvents))
	}

	evUpdateOmitted := bundle.ScheduledInfraEvents[0]
	evUpdateExplicit := bundle.ScheduledInfraEvents[1]
	evPostNew := bundle.ScheduledInfraEvents[2]

	postNewNode, err := schema.FromUnstructured[corev1.Node](evPostNew.Manifest)
	if err != nil {
		t.Fatalf("decode post-t0 New Node: %v", err)
	}
	if postNewNode.Status.NodeInfo.Architecture != "amd64" || postNewNode.Status.NodeInfo.KubeletVersion != "fake" {
		t.Fatalf("post-t0 New Node nodeInfo = %+v, want KWOK defaults (amd64/fake)", postNewNode.Status.NodeInfo)
	}

	var mu sync.Mutex
	var statusPatches []map[string]any
	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes/node-arm64":
			_ = json.NewEncoder(w).Encode(&corev1.Node{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
				ObjectMeta: metav1.ObjectMeta{Name: "node-arm64", Labels: map[string]string{"kubernetes.io/hostname": "node-arm64"}},
				Status: corev1.NodeStatus{
					NodeInfo: corev1.NodeSystemInfo{
						Architecture:    "arm64",
						KubeletVersion:  "v1.31.2",
						OperatingSystem: "linux",
					},
				},
			})
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/nodes/node-arm64/status":
			var p map[string]any
			if err := json.Unmarshal(bodyBytes, &p); err != nil {
				t.Errorf("unmarshal status patch: %v", err)
			}
			mu.Lock()
			statusPatches = append(statusPatches, p)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Node","metadata":{"name":"node-arm64"}}`))
		default:
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Node","metadata":{"name":"node-arm64"}}`))
		}
	})

	if _, _, err := ExecuteScheduledInfraEvent(context.Background(), client, bundle, evUpdateOmitted, 30.0, &InfraEventDeps{}); err != nil {
		t.Fatalf("ExecuteScheduledInfraEvent(omitted nodeInfo): %v", err)
	}
	if _, _, err := ExecuteScheduledInfraEvent(context.Background(), client, bundle, evUpdateExplicit, 40.0, &InfraEventDeps{}); err != nil {
		t.Fatalf("ExecuteScheduledInfraEvent(explicit nodeInfo): %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(statusPatches) != 2 {
		t.Fatalf("captured %d status patches, want 2", len(statusPatches))
	}
	stOmitted := schema.AsMap(statusPatches[0]["status"])
	if _, hasNodeInfo := stOmitted["nodeInfo"]; hasNodeInfo {
		t.Fatalf("post-t0 Update with omitted nodeInfo unexpectedly emitted status.nodeInfo: %#v", stOmitted["nodeInfo"])
	}
	allocOmitted := schema.AsMap(stOmitted["allocatable"])
	if allocOmitted["cpu"] != "16" {
		t.Fatalf("post-t0 Update allocatable.cpu = %v, want 16", allocOmitted["cpu"])
	}

	stExplicit := schema.AsMap(statusPatches[1]["status"])
	niExplicit := schema.AsMap(stExplicit["nodeInfo"])
	if len(niExplicit) != 1 || niExplicit["kubeletVersion"] != "v1.32.0" {
		t.Fatalf("post-t0 Update with explicit kubeletVersion emitted nodeInfo = %#v, want ONLY {kubeletVersion: v1.32.0}", niExplicit)
	}
}

func TestApplyScenarioQueuesDiagnosticsFastFailBounded(t *testing.T) {
	origDiagTimeout := queueDiagTimeout
	queueDiagTimeout = 100 * time.Millisecond
	defer func() { queueDiagTimeout = origDiagTimeout }()

	cqDoc := &kueuev1beta2.ClusterQueue{
		TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "ClusterQueue"},
		ObjectMeta: metav1.ObjectMeta{Name: "cq-stall"},
	}

	// 1. Diagnostic AdmissionChecks List returning HTTP 503 executes a single fast-fail attempt (no retries).
	var acAttempts503 atomic.Int32
	client503, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/clusterqueues/cq-stall"):
			_, _ = w.Write([]byte(`{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"ClusterQueue","metadata":{"name":"cq-stall"}}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/clusterqueues"):
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.ClusterQueueList{
				Items: []kueuev1beta2.ClusterQueue{{
					ObjectMeta: metav1.ObjectMeta{Name: "cq-stall"},
				}},
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/localqueues"):
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.LocalQueueList{})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/admissionchecks"):
			acAttempts503.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","code":503}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	})

	_, err := ApplyScenarioQueuesAndWait(context.Background(), client503, []runtime.Object{cqDoc}, ApplyScenarioQueuesOptions{
		Timeout: 40 * time.Millisecond,
	})
	if err == nil || !strings.Contains(err.Error(), "timed out waiting for ClusterQueues and LocalQueues to become Active") {
		t.Fatalf("ApplyScenarioQueuesAndWait(503 diag) err = %v, want queue-wait timeout", err)
	}
	if got := acAttempts503.Load(); got != 1 {
		t.Fatalf("diagnostic AdmissionChecks List attempts = %d, want 1 (fast-fail)", got)
	}

	// 2. Wedged/hung diagnostic List calls are strictly bounded by queueDiagTimeout.
	var acHungAttempts atomic.Int32
	clientHung, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/clusterqueues/cq-stall"):
			_, _ = w.Write([]byte(`{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"ClusterQueue","metadata":{"name":"cq-stall"}}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/clusterqueues"):
			<-r.Context().Done()
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/admissionchecks"):
			acHungAttempts.Add(1)
			<-r.Context().Done()
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	})

	start := time.Now()
	_, err = ApplyScenarioQueuesAndWait(context.Background(), clientHung, []runtime.Object{cqDoc}, ApplyScenarioQueuesOptions{
		Timeout: 50 * time.Millisecond,
	})
	elapsed := time.Since(start)
	if err == nil || !strings.Contains(err.Error(), "timed out waiting for ClusterQueues and LocalQueues to become Active") {
		t.Fatalf("ApplyScenarioQueuesAndWait(hung diag) err = %v, want queue-wait timeout", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("ApplyScenarioQueuesAndWait(hung diag) took %v, expected bounded fast-fail timeout (~250ms)", elapsed)
	}
	if got := acHungAttempts.Load(); got != 1 {
		t.Fatalf("hung diagnostic AdmissionChecks List attempts = %d, want 1", got)
	}
}

func TestDeleteWorkflowAndChildrenWaitGoneBounded(t *testing.T) {
	origWait := deleteWaitGoneTimeout
	deleteWaitGoneTimeout = 150 * time.Millisecond
	defer func() { deleteWaitGoneTimeout = origWait }()

	var getHits atomic.Int32
	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/jobs/job-hung"):
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/default/pods":
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"PodList","items":[]}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/jobs/job-hung"):
			getHits.Add(1)
			<-r.Context().Done()
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	})

	start := time.Now()
	err := DeleteWorkflowAndChildren(context.Background(), client, ScheduledWorkflowDeletion{
		ManifestAPIVersion: "batch/v1",
		ManifestKind:       "Job",
		ObjectKind:         "Job",
		Namespace:          "default",
		AppliedName:        "job-hung",
	}, true)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("DeleteWorkflowAndChildren: %v", err)
	}
	if elapsed > 1500*time.Millisecond {
		t.Fatalf("DeleteWorkflowAndChildren(waitGone=true) took %v, expected bounded wait near 150ms", elapsed)
	}
	if got := getHits.Load(); got < 1 || got > 2 {
		t.Fatalf("hung waitGone GET attempts = %d, want 1-2 bounded attempts", got)
	}
}
