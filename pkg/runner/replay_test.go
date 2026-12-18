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
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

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
