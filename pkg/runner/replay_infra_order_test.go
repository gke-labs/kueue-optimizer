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
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
)

func makeNodeUpdateInfraEvent(seq int, nodeName string, targetWallOffsetSec float64) ScheduledInfraEvent {
	return ScheduledInfraEvent{
		Seq:                 seq,
		ObjectKind:          "Node",
		EventType:           "Update",
		Name:                nodeName,
		TargetWallOffsetSec: targetWallOffsetSec,
		RawOffsetSec:        targetWallOffsetSec,
		Manifest: &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Node",
			"metadata": map[string]any{
				"name": nodeName,
			},
			"spec": map[string]any{},
		}},
	}
}

func makeJobWF(seq int, name string, targetWallOffsetSec float64) ScheduledWorkflow {
	return ScheduledWorkflow{
		Seq:                 seq,
		Namespace:           "default",
		ObjectKind:          "Job",
		Name:                name,
		LocalQueueName:      "lq-a",
		TargetWallOffsetSec: targetWallOffsetSec,
		RawOffsetSec:        targetWallOffsetSec,
		PodCount:            1,
		Manifest: &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "batch/v1",
			"kind":       "Job",
			"metadata": map[string]any{
				"name":      name,
				"namespace": "default",
			},
		}},
	}
}

func TestReplayInfraEventsRespectChronologicalOrderBehindOverdueWorkflows(t *testing.T) {
	var mu sync.Mutex
	var events []string
	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		switch {
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/jobs/wf-1"):
			events = append(events, "create:wf-1")
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/jobs/wf-1"):
			events = append(events, "delete:wf-1")
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/nodes/"):
			node := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			events = append(events, "node:"+node)
		}
		mu.Unlock()
		switch {
		case r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/jobs/"):
			_, _ = w.Write([]byte(`{"apiVersion":"batch/v1","kind":"Job"}`))
		case r.Method == http.MethodDelete:
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/nodes/"):
			node := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			_, _ = fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Node","metadata":{"name":%q}}`, node)
		default:
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	})

	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "chamber-infra-order",
		ChamberClient:    client,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgr.Close()

	// All timestamps are negative so wall clock is already past every event on iteration 1.
	// Equal-timestamp node-tie (-0.50) runs before create (-0.50); later node-late (-0.10) waits after delete (-0.30).
	_, err = RunScenarioReplay(context.Background(), mgr, &ScenarioBundle{
		WorkloadNamespaces: []string{"default"},
		ScheduledWorkflows: []ScheduledWorkflow{
			makeJobWF(1, "wf-1", -0.50),
		},
		ScheduledWorkflowDeletions: []ScheduledWorkflowDeletion{{
			Seq:                 2,
			Namespace:           "default",
			ObjectKind:          "Job",
			ManifestKind:        "Job",
			ManifestAPIVersion:  "batch/v1",
			Name:                "wf-1",
			AppliedName:         "wf-1",
			TargetWallOffsetSec: -0.30,
			RawOffsetSec:        -0.30,
			DeleteReason:        "cancelled",
		}},
		ScheduledInfraEvents: []ScheduledInfraEvent{
			makeNodeUpdateInfraEvent(3, "node-tie", -0.50),
			makeNodeUpdateInfraEvent(4, "node-late", -0.10),
		},
	}, ReplayOptions{
		Speedup:           1,
		StatusIntervalSec: 60,
		WaitForCompletion: false,
	})
	if err != nil {
		t.Fatalf("RunScenarioReplay: %v", err)
	}

	want := []string{"node:node-tie", "create:wf-1", "delete:wf-1", "node:node-late"}
	if len(events) != len(want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Fatalf("events[%d] = %q, want %q (all=%v)", i, events[i], want[i], events)
		}
	}
}

func TestReplaySameTimestampIndependentNodeEventsRunInParallel(t *testing.T) {
	var inFlight, peak atomic.Int32
	var node1InFlight atomic.Int32
	var node1Overlap atomic.Bool
	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/nodes/") {
			node := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			cur := inFlight.Add(1)
			for {
				prev := peak.Load()
				if cur <= prev || peak.CompareAndSwap(prev, cur) {
					break
				}
			}
			if node == "node-dup" {
				if node1InFlight.Add(1) > 1 {
					node1Overlap.Store(true)
				}
			}
			time.Sleep(40 * time.Millisecond)
			if node == "node-dup" {
				node1InFlight.Add(-1)
			}
			inFlight.Add(-1)
			_, _ = fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Node","metadata":{"name":%q}}`, node)
			return
		}
		_, _ = w.Write([]byte(`{"items":[]}`))
	})

	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "chamber-infra-par",
		ChamberClient:    client,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgr.Close()

	s := newSingleClusterReplayState(mgr, &ScenarioBundle{
		WorkloadNamespaces: []string{"default"},
		ScheduledInfraEvents: []ScheduledInfraEvent{
			makeNodeUpdateInfraEvent(1, "node-1", 0.01),
			makeNodeUpdateInfraEvent(2, "node-2", 0.01),
			makeNodeUpdateInfraEvent(3, "node-3", 0.01),
			makeNodeUpdateInfraEvent(4, "node-4", 0.01),
			makeNodeUpdateInfraEvent(5, "node-dup", 0.02),
			makeNodeUpdateInfraEvent(6, "node-dup", 0.02),
		},
	}, ReplayOptions{Speedup: 1})
	s.t0Start = time.Now()

	ran, err := s.drainDueInfraEvents(context.Background(), 1.0, true, false, nil)
	if err != nil || !ran {
		t.Fatalf("drainDueInfraEvents: ran=%v err=%v", ran, err)
	}
	if got := peak.Load(); got < 2 {
		t.Fatalf("expected distinct same-timestamp Node updates to run in parallel (peak >= 2), got %d", got)
	}
	if node1Overlap.Load() {
		t.Fatalf("expected same-node updates to execute sequentially without overlap")
	}
}

func TestMultiKueueInfraEventsRespectChronologicalOrder(t *testing.T) {
	var mu sync.Mutex
	var events []string
	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		switch {
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/jobs/mk-wf-1"):
			events = append(events, "create:mk-wf-1")
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/nodes/mk-node-late"):
			events = append(events, "node:mk-node-late")
		}
		mu.Unlock()
		switch {
		case r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/jobs/"):
			_, _ = w.Write([]byte(`{"apiVersion":"batch/v1","kind":"Job"}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/nodes/"):
			node := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			_, _ = fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Node","metadata":{"name":%q}}`, node)
		default:
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	})

	mgrCM, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "mk-mgr-infra-order",
		ChamberClient:    client,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgrCM.Close()

	fed := &chamber.MultiKueueFederation{
		Topology: &chamber.MultiKueueTopology{WorkloadNamespace: "default"},
		Manager:  mgrCM,
		Workers:  map[string]*chamber.ChamberManager{},
	}

	_, _, err = RunMultiKueueScenarioReplay(context.Background(), fed, &MultiKueueScenarioBundle{
		Management: &ScenarioBundle{
			WorkloadNamespaces:   []string{"default"},
			ScheduledWorkflows:   []ScheduledWorkflow{makeJobWF(1, "mk-wf-1", -0.50)},
			ScheduledInfraEvents: []ScheduledInfraEvent{makeNodeUpdateInfraEvent(2, "mk-node-late", -0.10)},
		},
	}, MultiKueueReplayOptions{
		Speedup:           1,
		StatusIntervalSec: 60,
		WaitForCompletion: false,
	})
	if err != nil {
		t.Fatalf("RunMultiKueueScenarioReplay: %v", err)
	}
	want := []string{"create:mk-wf-1", "node:mk-node-late"}
	if len(events) != len(want) || events[0] != want[0] || events[1] != want[1] {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestSingleClusterInfraEqualTimestampRoundingDoesNotHang(t *testing.T) {
	var mu sync.Mutex
	var events []string
	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		switch {
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/jobs/wf-tie"):
			events = append(events, "create:wf-tie")
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/nodes/node-tie"):
			events = append(events, "node:node-tie")
		}
		mu.Unlock()
		switch {
		case r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/jobs/"):
			_, _ = w.Write([]byte(`{"apiVersion":"batch/v1","kind":"Job"}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/nodes/"):
			node := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			_, _ = fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Node","metadata":{"name":%q}}`, node)
		default:
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	})

	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "chamber-infra-round",
		ChamberClient:    client,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgr.Close()

	// -16.0/60.0 rounds DOWN in roundTo(..., 6) (-0.266667 vs -0.26666666666666666), difference 3.33e-7 > 1e-9.
	tieTS := -16.0 / 60.0
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = RunScenarioReplay(ctx, mgr, &ScenarioBundle{
		WorkloadNamespaces:   []string{"default"},
		ScheduledWorkflows:   []ScheduledWorkflow{makeJobWF(1, "wf-tie", tieTS)},
		ScheduledInfraEvents: []ScheduledInfraEvent{makeNodeUpdateInfraEvent(2, "node-tie", tieTS)},
	}, ReplayOptions{
		Speedup:           1,
		StatusIntervalSec: 60,
		WaitForCompletion: false,
	})
	if err != nil {
		t.Fatalf("RunScenarioReplay: %v", err)
	}
	if ctx.Err() != nil {
		t.Fatalf("replay timed out / hung on equal-timestamp rounding tie: %v", ctx.Err())
	}
	want := []string{"node:node-tie", "create:wf-tie"}
	if len(events) != len(want) || events[0] != want[0] || events[1] != want[1] {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestMultiKueueInfraEqualTimestampRoundingDoesNotHang(t *testing.T) {
	var mu sync.Mutex
	var events []string
	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		switch {
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/jobs/mk-wf-tie"):
			events = append(events, "create:mk-wf-tie")
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/nodes/mk-node-tie"):
			events = append(events, "node:mk-node-tie")
		}
		mu.Unlock()
		switch {
		case r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/jobs/"):
			_, _ = w.Write([]byte(`{"apiVersion":"batch/v1","kind":"Job"}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/nodes/"):
			node := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			_, _ = fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Node","metadata":{"name":%q}}`, node)
		default:
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	})

	mgrCM, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "mk-mgr-infra-round",
		ChamberClient:    client,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgrCM.Close()

	fed := &chamber.MultiKueueFederation{
		Topology: &chamber.MultiKueueTopology{WorkloadNamespace: "default"},
		Manager:  mgrCM,
		Workers:  map[string]*chamber.ChamberManager{},
	}

	tieTS := -16.0 / 60.0
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, _, err = RunMultiKueueScenarioReplay(ctx, fed, &MultiKueueScenarioBundle{
		Management: &ScenarioBundle{
			WorkloadNamespaces:   []string{"default"},
			ScheduledWorkflows:   []ScheduledWorkflow{makeJobWF(1, "mk-wf-tie", tieTS)},
			ScheduledInfraEvents: []ScheduledInfraEvent{makeNodeUpdateInfraEvent(2, "mk-node-tie", tieTS)},
		},
	}, MultiKueueReplayOptions{
		Speedup:           1,
		StatusIntervalSec: 60,
		WaitForCompletion: false,
	})
	if err != nil {
		t.Fatalf("RunMultiKueueScenarioReplay: %v", err)
	}
	if ctx.Err() != nil {
		t.Fatalf("MultiKueue replay timed out / hung on equal-timestamp rounding tie: %v", ctx.Err())
	}
	want := []string{"node:mk-node-tie", "create:mk-wf-tie"}
	if len(events) != len(want) || events[0] != want[0] || events[1] != want[1] {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestMultiKueueInfraBatchRefreshesOfflineAfterOutage(t *testing.T) {
	mgrClient, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	})
	var workerNodeHits atomic.Int32
	workerClient, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "/nodes/") {
			workerNodeHits.Add(1)
		}
		_, _ = w.Write([]byte(`{"items":[]}`))
	})

	mgrCM, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "mk-mgr-offline-refresh",
		ChamberClient:    mgrClient,
	})
	if err != nil {
		t.Fatalf("NewChamberManager(mgr): %v", err)
	}
	defer mgrCM.Close()
	w1CM, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "mk-w1-offline-refresh",
		ChamberClient:    workerClient,
	})
	if err != nil {
		t.Fatalf("NewChamberManager(worker1): %v", err)
	}
	defer w1CM.Close()

	fed := &chamber.MultiKueueFederation{
		Topology: &chamber.MultiKueueTopology{
			WorkloadNamespace: "default",
			Workers:           []chamber.WorkerChamberSpec{{ClusterName: "worker1", ChamberNamespace: "mk-w1-offline-refresh"}},
		},
		Manager: mgrCM,
		Workers: map[string]*chamber.ChamberManager{"worker1": w1CM},
	}

	s, err := newMultiKueueReplaySession(fed, &MultiKueueScenarioBundle{
		Management: &ScenarioBundle{WorkloadNamespaces: []string{"default"}},
		Workers: map[string]*MultiKueueWorkerBundle{
			"worker1": {
				ClusterName: "worker1",
				Bundle:      &ScenarioBundle{WorkloadNamespaces: []string{"default"}},
			},
		},
		WorkerOrder: []string{"worker1"},
	}, MultiKueueReplayOptions{Speedup: 1, StatusIntervalSec: 60})
	if err != nil {
		t.Fatalf("newMultiKueueReplaySession: %v", err)
	}
	outageCtx, outageCancel := context.WithCancel(context.Background())
	defer func() {
		outageCancel()
		s.outageWG.Wait()
	}()
	s.outageCtx = outageCtx
	s.outageCancel = outageCancel

	outageEv := ScheduledInfraEvent{
		Seq:                 1,
		ObjectKind:          "MultiKueueCluster",
		EventType:           "Update",
		Name:                "worker1",
		TargetWallOffsetSec: 0.01,
		RawOffsetSec:        0.01,
		Manifest: &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "MultiKueueCluster",
			"metadata": map[string]any{
				"name":        "worker1",
				"annotations": map[string]any{ClusterOutageAnnotation: "true"},
			},
		}},
	}
	entries := []mkHeapEntry[ScheduledInfraEvent]{
		{TargetWallOffsetSec: 0.01, ClusterKey: ManagementClusterKey, Seq: 1, Event: outageEv},
		{TargetWallOffsetSec: 0.01, ClusterKey: "worker1", Seq: 2, Event: makeNodeUpdateInfraEvent(2, "node-a", 0.01)},
		{TargetWallOffsetSec: 0.01, ClusterKey: "worker1", Seq: 3, Event: makeNodeUpdateInfraEvent(3, "node-b", 0.01)},
	}

	_, ranAny, err := s.executeInfraBatch(context.Background(), entries, 0.01, nil)
	if err != nil {
		t.Fatalf("executeInfraBatch: %v", err)
	}
	if !ranAny {
		t.Fatalf("expected ranAny=true after executing outage + offline skips")
	}
	if !s.offlineSnapshot()["worker1"] {
		t.Fatalf("expected worker1 to be marked offline immediately after MultiKueueCluster outage")
	}
	if got := workerNodeHits.Load(); got != 0 {
		t.Fatalf("expected 0 Node calls to worker1 after mid-batch outage, got %d", got)
	}
}

func TestSingleClusterDeletionBurstStopsBeforeDueInfraEvent(t *testing.T) {
	var mu sync.Mutex
	var events []string
	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		switch {
		case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/jobs/"):
			job := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			events = append(events, "del:"+job)
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/nodes/"):
			node := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			events = append(events, "node:"+node)
		}
		mu.Unlock()
		switch {
		case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/jobs/"):
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/nodes/"):
			node := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			_, _ = fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Node","metadata":{"name":%q}}`, node)
		default:
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	})

	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "chamber-del-infra-cutoff",
		ChamberClient:    client,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgr.Close()

	makeDel := func(seq int, name string, ts float64) ScheduledWorkflowDeletion {
		return ScheduledWorkflowDeletion{
			Seq:                 seq,
			Namespace:           "default",
			ObjectKind:          "Job",
			ManifestKind:        "Job",
			ManifestAPIVersion:  "batch/v1",
			Name:                name,
			AppliedName:         name,
			TargetWallOffsetSec: ts,
			RawOffsetSec:        ts,
			DeleteReason:        "cancelled",
		}
	}

	_, err = RunScenarioReplay(context.Background(), mgr, &ScenarioBundle{
		WorkloadNamespaces: []string{"default"},
		ScheduledWorkflowDeletions: []ScheduledWorkflowDeletion{
			makeDel(1, "job-1", -0.50),
			makeDel(3, "job-eq", -0.30),
			makeDel(4, "job-2", -0.10),
		},
		ScheduledInfraEvents: []ScheduledInfraEvent{
			makeNodeUpdateInfraEvent(2, "node-mid", -0.30),
		},
	}, ReplayOptions{
		Speedup:           1,
		StatusIntervalSec: 60,
		WaitForCompletion: false,
	})
	if err != nil {
		t.Fatalf("RunScenarioReplay: %v", err)
	}
	if len(events) != 4 {
		t.Fatalf("events = %v, want 4 events", events)
	}
	if events[0] != "del:job-1" || events[1] != "node:node-mid" {
		t.Fatalf("events = %v, want [del:job-1 node:node-mid ...] before equal/later deletions", events)
	}
	tail := map[string]bool{events[2]: true, events[3]: true}
	if !tail["del:job-eq"] || !tail["del:job-2"] {
		t.Fatalf("events = %v, want del:job-eq and del:job-2 after node:node-mid", events)
	}
}

func TestMultiKueueManagementCreateBatchStopsBeforeWorkerNodeEvent(t *testing.T) {
	var mu sync.Mutex
	var events []string
	mgrClient, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/jobs/") {
			job := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			mu.Lock()
			events = append(events, "create:"+job)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"apiVersion":"batch/v1","kind":"Job"}`))
			return
		}
		_, _ = w.Write([]byte(`{"items":[]}`))
	})
	workerClient, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/nodes/") {
			node := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			mu.Lock()
			events = append(events, "node:"+node)
			mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Node","metadata":{"name":%q}}`, node)
			return
		}
		_, _ = w.Write([]byte(`{"items":[]}`))
	})

	mgrCM, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "mk-mgr-worker-cutoff",
		ChamberClient:    mgrClient,
	})
	if err != nil {
		t.Fatalf("NewChamberManager(mgr): %v", err)
	}
	defer mgrCM.Close()
	w1CM, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "mk-w1-worker-cutoff",
		ChamberClient:    workerClient,
	})
	if err != nil {
		t.Fatalf("NewChamberManager(worker1): %v", err)
	}
	defer w1CM.Close()

	fed := &chamber.MultiKueueFederation{
		Topology: &chamber.MultiKueueTopology{
			WorkloadNamespace: "default",
			Workers:           []chamber.WorkerChamberSpec{{ClusterName: "worker1", ChamberNamespace: "mk-w1-worker-cutoff"}},
		},
		Manager: mgrCM,
		Workers: map[string]*chamber.ChamberManager{"worker1": w1CM},
	}

	_, _, err = RunMultiKueueScenarioReplay(context.Background(), fed, &MultiKueueScenarioBundle{
		Management: &ScenarioBundle{
			WorkloadNamespaces: []string{"default"},
			ScheduledWorkflows: []ScheduledWorkflow{
				makeJobWF(1, "mk-wf-early", -0.50),
				makeJobWF(3, "mk-wf-late", -0.10),
			},
		},
		Workers: map[string]*MultiKueueWorkerBundle{
			"worker1": {
				ClusterName: "worker1",
				Bundle: &ScenarioBundle{
					WorkloadNamespaces:   []string{"default"},
					ScheduledInfraEvents: []ScheduledInfraEvent{makeNodeUpdateInfraEvent(2, "worker-node-mid", -0.30)},
				},
			},
		},
		WorkerOrder: []string{"worker1"},
	}, MultiKueueReplayOptions{
		Speedup:           1,
		StatusIntervalSec: 60,
		WaitForCompletion: false,
	})
	if err != nil {
		t.Fatalf("RunMultiKueueScenarioReplay: %v", err)
	}
	want := []string{"create:mk-wf-early", "node:worker-node-mid", "create:mk-wf-late"}
	if len(events) != len(want) || events[0] != want[0] || events[1] != want[1] || events[2] != want[2] {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestMultiKueueCreateRoundingBoundaryDoesNotLivelock(t *testing.T) {
	var mu sync.Mutex
	var events []string
	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		switch {
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/jobs/mk-wf-boundary"):
			events = append(events, "create:mk-wf-boundary")
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/nodes/mk-node-boundary"):
			events = append(events, "node:mk-node-boundary")
		}
		mu.Unlock()
		switch {
		case r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/jobs/"):
			_, _ = w.Write([]byte(`{"apiVersion":"batch/v1","kind":"Job"}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/nodes/"):
			node := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			_, _ = fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Node","metadata":{"name":%q}}`, node)
		default:
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	})

	mgrCM, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "mk-mgr-create-round",
		ChamberClient:    client,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgrCM.Close()

	fed := &chamber.MultiKueueFederation{
		Topology: &chamber.MultiKueueTopology{WorkloadNamespace: "default"},
		Manager:  mgrCM,
		Workers:  map[string]*chamber.ChamberManager{},
	}

	createTS := -0.5000005001 // roundTo(..., 6) = -0.500001
	infraTS := -0.5000004999  // roundTo(..., 6) = -0.500000
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, _, err = RunMultiKueueScenarioReplay(ctx, fed, &MultiKueueScenarioBundle{
		Management: &ScenarioBundle{
			WorkloadNamespaces:   []string{"default"},
			ScheduledWorkflows:   []ScheduledWorkflow{makeJobWF(1, "mk-wf-boundary", createTS)},
			ScheduledInfraEvents: []ScheduledInfraEvent{makeNodeUpdateInfraEvent(2, "mk-node-boundary", infraTS)},
		},
	}, MultiKueueReplayOptions{
		Speedup:           1,
		StatusIntervalSec: 60,
		WaitForCompletion: false,
	})
	if err != nil {
		t.Fatalf("RunMultiKueueScenarioReplay: %v", err)
	}
	if ctx.Err() != nil {
		t.Fatalf("MultiKueue replay timed out / livelocked on create rounding boundary: %v", ctx.Err())
	}
	want := []string{"create:mk-wf-boundary", "node:mk-node-boundary"}
	if len(events) != len(want) || events[0] != want[0] || events[1] != want[1] {
		t.Fatalf("events = %v, want %v", events, want)
	}
}
