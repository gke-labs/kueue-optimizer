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
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestPass7RunParallelAndObserveProgressCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := runParallel(ctx, 4, 2, func(context.Context, int) {
		t.Errorf("runParallel invoked worker on already-canceled context")
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("runParallel(canceled) = %v, want context.Canceled", err)
	}

	mgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	s := &multiKueueReplaySession{
		t0Start:                time.Now(),
		pollIntervalSec:        0.5,
		health:                 newWorkerHealth(),
		chambers:               map[string]*chamber.ChamberManager{ManagementClusterKey: mgr},
		progress:               map[string]*clusterProgress{ManagementClusterKey: newClusterProgress([]string{"default"}, nil)},
		localResubmitWLByKey:   map[string]map[[2]string]InitialWorkloadPodGroup{},
		deferredOfflineDeletes: map[string][]ScheduledWorkflowDeletion{},
		t0HeldTemplateWorkers:  map[string]bool{},
		submittedNonCancelled:  map[string]map[[2]string][3]string{ManagementClusterKey: {}},
	}
	if err := s.observeProgress(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("observeProgress(canceled) = %v, want context.Canceled", err)
	}

	hold := &T0HoldState{
		HoldPodCompletionHeld: true,
		HeldPods:              [][2]string{{"default", "p-1"}, {"default", "p-2"}},
	}
	pods := []InitialPodSpec{
		{Namespace: "default", Name: "p-1", RemainingDurationSec: 5},
		{Namespace: "default", Name: "p-2", RemainingDurationSec: 5},
	}
	if patched, err := CompensateFiniteT0PodsForBootstrapLag(ctx, mgr.ChamberClient(), hold, pods, 1.0, true, 1, 0, nil); !errors.Is(err, context.Canceled) || patched != 0 {
		t.Fatalf("CompensateFiniteT0PodsForBootstrapLag(canceled) = (%d, %v), want (0, context.Canceled)", patched, err)
	}
	if len(hold.HeldPods) != 2 {
		t.Fatalf("expected unstarted held pods retained on cancel, got %+v", hold.HeldPods)
	}
}

func TestPass7PodGroupCandidateTemplatesAndPriority(t *testing.T) {
	pi := &parsedInfra{
		PriorityClassesByName: map[string]map[string]any{
			"wpc-member": {"value": 300},
			"wpc-ann":    {"value": 450},
		},
		K8sPriorityClasses: map[string]map[string]any{
			"k8s-hi": {"value": 800},
		},
	}
	pgK8s := &admittedInitialCandidate{
		Namespace: "default",
		Kind:      "PodGroup",
		Name:      "pg-a",
		MemberObjs: []map[string]any{
			{
				"apiVersion": "v1",
				"kind":       "Pod",
				"metadata":   map[string]any{"name": "pg-a-0"},
				"spec": map[string]any{
					"priorityClassName": "k8s-hi",
					"tolerations":       []any{map[string]any{"key": "gpu", "operator": "Exists", "effect": "NoSchedule"}},
					"containers":        []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "2"}}}},
				},
			},
			{
				"apiVersion": "v1",
				"kind":       "Pod",
				"metadata":   map[string]any{"name": "pg-a-1"},
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "2"}}}},
				},
			},
		},
	}
	if _, val, err := resolveCandidatePriority(pgK8s, pi, nil, nil); err != nil || val == nil || *val != 800 {
		t.Fatalf("PodGroup K8s priorityClassName = (%v, %v), want 800", val, err)
	}
	if tols := tolerationsFromCandidate(pgK8s); len(tols) != 1 || asString(tols[0]["key"]) != "gpu" {
		t.Fatalf("tolerationsFromCandidate(PodGroup) = %+v, want [gpu]", tols)
	}

	// Tier-2 maxPods cap for PodGroup uses member count (2), not default 1.
	unPods := []schema.InitialPodEntry{
		{Namespace: "default", PodName: "pg-a-0", Payload: map[string]any{}},
		{Namespace: "default", PodName: "pg-a-1", Payload: map[string]any{}},
		{Namespace: "default", PodName: "pg-a-2", Payload: map[string]any{}},
	}
	_, matched, _ := matchInitialPodsToCandidates([]*admittedInitialCandidate{pgK8s}, unPods, pi, nil, nil, initialBuildOptions{})
	if len(matched[0]) != 2 {
		t.Fatalf("Tier-2 PodGroup matched %d pods, want 2 (capped by MemberObjs)", len(matched[0]))
	}

	// Member annotation/label WPC promotion when top-level labels lack it.
	pgWPC := &admittedInitialCandidate{
		Kind: "PodGroup",
		MemberObjs: []map[string]any{
			{"metadata": map[string]any{"name": "m0", "annotations": map[string]any{"kueue.x-k8s.io/priority-class": "wpc-member"}}, "spec": map[string]any{}},
		},
	}
	if name, val, err := resolveCandidatePriority(pgWPC, pi, nil, nil); err != nil || name != "wpc-member" || val == nil || *val != 300 {
		t.Fatalf("PodGroup member WPC = (%q, %v, %v), want (wpc-member, 300)", name, val, err)
	}

	// Top-level annotation WPC promotion and RawObj Pod fallback when MemberObjs is empty.
	pgRaw := &admittedInitialCandidate{
		Kind:   "PodGroup",
		RawObj: map[string]any{"kind": "Pod", "spec": map[string]any{"priorityClassName": "k8s-hi"}},
	}
	if _, val, err := resolveCandidatePriority(pgRaw, pi, nil, nil); err != nil || val == nil || *val != 800 {
		t.Fatalf("PodGroup RawObj fallback = (%v, %v), want 800", val, err)
	}
	if name, val, err := resolveCandidatePriority(pgRaw, pi, nil, map[string]any{"kueue.x-k8s.io/priority-class": "wpc-ann"}); err != nil || name != "wpc-ann" || val == nil || *val != 450 {
		t.Fatalf("annotation WPC = (%q, %v, %v), want (wpc-ann, 450)", name, val, err)
	}
}

func TestPass7ManagerSnapshotKeyMapping(t *testing.T) {
	mgrSnap := map[string]any{"capturedAtEpoch": 10.0}
	w1Snap := map[string]any{"capturedAtEpoch": 10.0}
	endSnaps := map[string]map[string]any{
		schema.ManagerSnapshotKey: mgrSnap,
		"worker-1":                w1Snap,
	}
	mgrTL := []map[string]any{{"epoch": 1.0}}
	w1TL := []map[string]any{{"epoch": 2.0}}
	attachNodeTimelinesToEndSnapshots(endSnaps, map[string][]map[string]any{
		ManagementClusterKey: mgrTL,
		"worker-1":           w1TL,
	})
	if got, ok := mgrSnap["nodeCapacityTimeline"].([]map[string]any); !ok || len(got) != 1 || got[0]["epoch"] != 1.0 {
		t.Fatalf("manager snapshot missing nodeCapacityTimeline: %+v", mgrSnap)
	}
	if got, ok := w1Snap["nodeCapacityTimeline"].([]map[string]any); !ok || len(got) != 1 || got[0]["epoch"] != 2.0 {
		t.Fatalf("worker snapshot missing nodeCapacityTimeline: %+v", w1Snap)
	}
	if got := lookupManagerSnapshot(map[string]map[string]any{schema.ManagerSnapshotKey: mgrSnap}); got["capturedAtEpoch"] != 10.0 {
		t.Fatalf("lookupManagerSnapshot(ManagerSnapshotKey) = %+v", got)
	}
	fallback := map[string]any{"capturedAtEpoch": 20.0}
	if got := lookupManagerSnapshot(map[string]map[string]any{ManagementClusterKey: fallback}); got["capturedAtEpoch"] != 20.0 {
		t.Fatalf("lookupManagerSnapshot(ManagementClusterKey fallback) = %+v", got)
	}
}

func TestPass7InitialPodDefaultNSAndExcludedResurrection(t *testing.T) {
	t0 := 1767225600.0
	execIdx := &schema.ExecutionTimeIndex{
		ByWorkloadName: map[schema.NamespaceNameKey]*schema.WorkloadExecutionInfo{
			{Namespace: "default", Name: "wl-def"}:  {Namespace: "default", WorkloadName: "wl-def", LocalQueueName: "lq-def"},
			{Namespace: "remapped", Name: "wl-rem"}: {Namespace: "remapped", WorkloadName: "wl-rem", LocalQueueName: "lq-rem"},
		},
	}
	cands, _, _ := matchInitialPodsToCandidates(nil, []schema.InitialPodEntry{
		{Namespace: "remapped", PodName: "p-def", Payload: map[string]any{"workloadName": "wl-def"}},
		{Namespace: "remapped", PodName: "p-rem", Payload: map[string]any{"workloadName": "wl-rem"}},
	}, &parsedInfra{}, execIdx, map[schema.NamespaceNameKey]bool{}, initialBuildOptions{})
	if len(cands) != 2 || cands[0].OrigNamespace != "default" || cands[0].LocalQueueName != "lq-def" || cands[1].LocalQueueName != "lq-rem" {
		t.Fatalf("unexpected synthetic candidates: %+v", cands)
	}

	// Loop-1-excluded (deleted before EffectiveStartEpoch) must not resurrect from lingering pod,
	// while a pre-start Pod Update omitting namespace preserves the original namespace.
	delEp := t0 - 5.0
	pi := &parsedInfra{
		Nodes: map[string]map[string]any{
			"n0": {"status": map[string]any{"allocatable": map[string]any{"cpu": "16", "memory": "32Gi"}}},
		},
		CQs: map[string]map[string]any{
			"cq": {"metadata": map[string]any{"name": "cq"}},
		},
		LQsByKey: map[schema.NamespaceNameKey]map[string]any{
			{Namespace: "remapped", Name: "lq-orig"}: {
				"metadata": map[string]any{"name": "lq-orig", "namespace": "remapped"},
				"spec":     map[string]any{"clusterQueue": "cq"},
			},
		},
		PodIncarnations: []schema.InitialPodEntry{
			{
				Namespace: "remapped",
				PodName:   "lingering-del-0",
				EvEpoch:   t0 - 10,
				Payload: map[string]any{
					"namespace":      "orig-ns",
					"ownerKind":      "Job",
					"ownerName":      "deleted-job",
					"workloadName":   "wl-deleted",
					"schedulingTime": "2025-12-31T23:59:50Z",
				},
			},
			{
				Namespace: "remapped",
				PodName:   "live-upd-0",
				EvEpoch:   t0 - 10,
				Payload: map[string]any{
					"namespace":      "orig-ns",
					"ownerKind":      "Job",
					"ownerName":      "live-job",
					"workloadName":   "wl-live",
					"schedulingTime": "2025-12-31T23:59:50Z",
				},
			},
		},
		PodUpdateHistory: map[podUpdateKey][]podUpdateSample{
			{Namespace: "remapped", PodName: "live-upd-0", StartEpoch: t0 - 10}: {
				{Epoch: t0 - 2, Payload: map[string]any{"ownerKind": "Job", "ownerName": "live-job", "workloadName": "wl-live", "placement": "n0"}},
			},
		},
	}
	execBuild := &schema.ExecutionTimeIndex{
		ByWorkloadName: map[schema.NamespaceNameKey]*schema.WorkloadExecutionInfo{
			{Namespace: "orig-ns", Name: "wl-deleted"}: {Namespace: "orig-ns", WorkloadName: "wl-deleted", OwnerName: "deleted-job", LocalQueueName: "lq-orig", ClusterQueueName: "cq"},
			{Namespace: "orig-ns", Name: "wl-live"}:    {Namespace: "orig-ns", WorkloadName: "wl-live", OwnerName: "live-job", LocalQueueName: "lq-orig", ClusterQueueName: "cq"},
		},
	}
	initWLs, _, initPods, _, _, err := buildInitialWorkloadsAndPods(
		pi,
		[]*admittedInitialCandidate{
			{Namespace: "remapped", OrigNamespace: "orig-ns", Kind: "Job", Name: "deleted-job", FirstSeenEpoch: t0 - 10, DeletedEpoch: &delEp, ScrapedWorkloadName: "wl-deleted"},
		},
		nil, nil, nil, execBuild,
		initialBuildOptions{T0Epoch: t0, EffectiveStartEpoch: t0, InitialWindowSec: 1, Speedup: 1, MinPodDurationSec: 0.1, InfinitePodDurationSec: 3600, InfraPodsNamespace: "infra"},
		nil, nil,
	)
	if err != nil {
		t.Fatalf("buildInitialWorkloadsAndPods: %v", err)
	}
	if len(initWLs) != 1 || initWLs[0].OwnerName != "live-job" {
		t.Fatalf("expected only live-job (deleted-job must not resurrect), got %+v", initWLs)
	}
	if len(initPods) != 0 {
		t.Fatalf("expected no leaked infra pods from excluded deleted-job, got %+v", initPods)
	}

	// Pre-start finished (FullEndEpoch) and preempted candidates must also populate excludedKeysOut,
	// without dropping a newer active incarnation sharing the same owner name.
	finEp := t0 - 3.0
	preEp := t0 - 2.0
	excluded := map[schema.NamespaceNameKey]bool{}
	active, _, _, err := partitionAdmittedCandidates(
		[]*admittedInitialCandidate{
			{Namespace: "ns1", Kind: "Job", Name: "fin-job", FirstSeenEpoch: t0 - 10, ExecInfo: &schema.WorkloadExecutionInfo{WorkloadName: "wl-fin", FullEndEpoch: &finEp}},
			{Namespace: "ns1", Kind: "Job", Name: "pre-job", FirstSeenEpoch: t0 - 10, ExecInfo: &schema.WorkloadExecutionInfo{WorkloadName: "wl-pre", AdmittedEpochs: []float64{t0 - 10}, PreemptedEpochs: []float64{preEp}}},
			{Namespace: "ns1", Kind: "Job", Name: "recreated", IncarnationIndex: 0, FirstSeenEpoch: t0 - 10, DeletedEpoch: &delEp, ScrapedWorkloadName: "wl-rec-0"},
			{Namespace: "ns1", Kind: "Job", Name: "recreated", IncarnationIndex: 1, FirstSeenEpoch: t0 - 1, ScrapedWorkloadName: "wl-rec-1"},
		},
		map[schema.NamespaceNameKey]bool{}, nil, 1,
		initialBuildOptions{T0Epoch: t0, EffectiveStartEpoch: t0, InitialWindowSec: 1, Speedup: 1},
		nil, nil, nil, nil, excluded,
	)
	if err != nil {
		t.Fatalf("partitionAdmittedCandidates: %v", err)
	}
	if len(active) != 1 || active[0].Name != "recreated" || active[0].IncarnationIndex != 1 {
		t.Fatalf("expected only active recreated inc 1, got %+v", active)
	}
	for _, want := range []string{"fin-job", "wl-fin", "pre-job", "wl-pre", "wl-rec-0"} {
		if !excluded[schema.NamespaceNameKey{Namespace: "ns1", Name: want}] {
			t.Fatalf("expected %q in excludedKeysOut, got %+v", want, excluded)
		}
	}
}

func TestPass7ManagementLocalT0ResubmitAndSyncWriter(t *testing.T) {
	var applied atomic.Int32
	mgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPatch || r.Method == http.MethodPost {
			applied.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`{"items":[]}`))
			return
		}
		_, _ = w.Write([]byte(`{"apiVersion":"batch/v1","kind":"Job","metadata":{"name":"mgr-local-resub","namespace":"default"}}`))
	}))
	resub := &ScheduledWorkflow{
		Namespace: "default", ObjectKind: "Job", Name: "mgr-local-resub", PodCount: 1,
		Manifest: map[string]any{
			"apiVersion": "batch/v1", "kind": "Job",
			"metadata": map[string]any{"name": "mgr-local-resub", "namespace": "default"},
			"spec":     map[string]any{},
		},
	}
	mkBundleNoNodes := &MultiKueueScenarioBundle{
		Management: &ScenarioBundle{WorkloadNamespaces: []string{"default"}},
		ManagementLocalInitialWorkloads: []InitialWorkloadPodGroup{
			{Namespace: "default", WorkloadName: "t0-mgr-local", ResubmitItem: resub},
		},
	}
	fed := &chamber.MultiKueueFederation{Manager: mgr}
	sNoNodes, err := newMultiKueueReplaySession(fed, mkBundleNoNodes, MultiKueueReplayOptions{StatusIntervalSec: 1})
	if err != nil {
		t.Fatalf("newMultiKueueReplaySession(no nodes): %v", err)
	}
	if len(sNoNodes.localResubmitWLByKey[ManagementClusterKey]) != 0 {
		t.Fatalf("expected 0 management-local resubmit entries with 0 nodes, got %+v", sNoNodes.localResubmitWLByKey[ManagementClusterKey])
	}

	var outBuf bytes.Buffer
	mkBundle := &MultiKueueScenarioBundle{
		Management: &ScenarioBundle{
			WorkloadNamespaces: []string{"default"},
			Nodes:              []map[string]any{{"metadata": map[string]any{"name": "mgr-n0"}}},
		},
		ManagementLocalInitialWorkloads: []InitialWorkloadPodGroup{
			{Namespace: "default", WorkloadName: "t0-mgr-local", ResubmitItem: resub},
		},
	}
	s, err := newMultiKueueReplaySession(fed, mkBundle, MultiKueueReplayOptions{StatusIntervalSec: 1, Out: &outBuf, ErrOut: &outBuf})
	if err != nil {
		t.Fatalf("newMultiKueueReplaySession: %v", err)
	}
	s.t0Start = time.Now()
	if err := s.observeProgress(context.Background()); err != nil {
		t.Fatalf("observeProgress: %v", err)
	}
	if applied.Load() != 1 {
		t.Fatalf("expected evicted management-local t0 workload resubmitted once, got %d", applied.Load())
	}

	// Concurrent writes through session's wrapped out writer must stay race-free.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 20 {
				_, _ = fmt.Fprintf(s.out, "mk-%d-%d\n", id, j)
			}
		}(i)
	}
	wg.Wait()
}

func TestPass7SlopAndCleanupFixes(t *testing.T) {
	// #8: RawArgvParsedByCLI skips lastBoolFlagInArgv; empty RawArgv rejects CleanupAfter && !WaitForCompletion.
	oCLI := DefaultTestrunnerOptions()
	oCLI.CleanupAfter = true
	oCLI.WaitForCompletion = true
	oCLI.RawArgvParsedByCLI = true
	oCLI.RawArgv = []string{"--cleanup-after", "--metrics-json-out", "--no-watch"}
	if err := ValidateTestrunnerFlags(oCLI, false); err != nil {
		t.Fatalf("expected CLI-parsed --metrics-json-out --no-watch accepted, got %v", err)
	}
	oProg := DefaultTestrunnerOptions()
	oProg.CleanupAfter = true
	oProg.WaitForCompletion = false
	if err := ValidateTestrunnerFlags(oProg, false); err == nil {
		t.Fatalf("expected programmatic CleanupAfter && !WaitForCompletion rejected")
	}

	// #9: cloneScheduledWorkflows deep-copies Manifest.
	orig := []ScheduledWorkflow{{Name: "j1", Manifest: map[string]any{"metadata": map[string]any{"annotations": map[string]any{"k": "v1"}}}}}
	cloned := cloneScheduledWorkflows(orig)
	asMap(asMap(cloned[0].Manifest["metadata"])["annotations"])["k"] = "v2"
	if got := asString(asMap(asMap(orig[0].Manifest["metadata"])["annotations"])["k"]); got != "v1" {
		t.Fatalf("cloneScheduledWorkflows leaked mutation: orig=%q", got)
	}

	// #10: buildMgrT0Parent deletes metadata.annotations when all annotations are stripped.
	doc := buildMgrT0Parent(InitialWorkloadPodGroup{
		Namespace: "default", OwnerKind: "Job", OwnerName: "j1",
		RawParentManifest: map[string]any{
			"apiVersion": "batch/v1", "kind": "Job",
			"metadata": map[string]any{
				"name":        "j1",
				"annotations": map[string]any{prebuiltWorkloadKey: "wl-1"},
			},
		},
	})
	if _, exists := asMap(doc["metadata"])["annotations"]; exists {
		t.Fatalf("expected metadata.annotations deleted when empty, got %+v", doc["metadata"])
	}

	// #13: isDeletionHeldBehindCreate checks InitialWorkloadNames.
	k := OwnerKey{Namespace: "default", Kind: "Job", Name: "j1"}
	del := ScheduledWorkflowDeletion{Namespace: "default", ObjectKind: "Job", Name: "j1", TargetWallOffsetSec: 5, InitialWorkloadNames: []string{"t0-a"}}
	if isDeletionHeldBehindCreate(del, map[OwnerKey]float64{k: 1}) {
		t.Fatalf("initial workload deletion with InitialWorkloadNames must not be held behind create")
	}

	// #14: RunScenarioReplay rejects nil ChamberManager without panicking.
	if _, err := RunScenarioReplay(context.Background(), nil, &ScenarioBundle{}, ReplayOptions{}); err == nil {
		t.Fatalf("expected error for nil ChamberManager")
	}

	// #16-timer: stalled trailing partial JSONL line must not reset quiescence timer forever.
	dir := t.TempDir()
	infraPath := filepath.Join(dir, "infra.json")
	content := "{\"eventType\":\"New\",\"payload\":{\"kind\":\"Node\"}}\n{\"partial\": "
	if err := os.WriteFile(infraPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write infra.json: %v", err)
	}
	handle := &ScraperProcessHandle{OutputDir: dir, ReadyFile: filepath.Join(dir, "ready"), done: make(chan struct{})}
	if err := waitForScraperT0Barrier(context.Background(), handle, 1, 0, 0, 2*time.Second, 120*time.Millisecond); err != nil {
		t.Fatalf("waitForScraperT0Barrier stalled on partial trailing line: %v", err)
	}

	// #18: HasCLIControllerOverride treats default "Eviction" consistently with hasCLIWFPRSubflag.
	oEvict := DefaultTestrunnerOptions()
	oEvict.WaitForPodsReadyRequeueTimestamp = "Eviction"
	if HasCLIControllerOverride(oEvict, false) {
		t.Fatalf("expected HasCLIControllerOverride=false for default Eviction requeue timestamp")
	}
	oCreate := DefaultTestrunnerOptions()
	oCreate.WaitForPodsReadyRequeueTimestamp = "Creation"
	if !HasCLIControllerOverride(oCreate, false) {
		t.Fatalf("expected HasCLIControllerOverride=true for Creation requeue timestamp")
	}

	// #19: clusterProgress.Observe matches unbound owner to lexicographically first finishedNow key.
	for range 20 {
		cp := newClusterProgress([]string{"default"}, nil)
		owner := OwnerKey{Namespace: "default", Kind: "Job", Name: "myjob"}
		cp.Submitted = []OwnerKey{owner}
		fin := map[[2]string]bool{
			{"default", "job-myjob-zzzzz"}: true,
			{"default", "job-myjob-aaaaa"}: true,
			{"default", "job-myjob-mmmmm"}: true,
		}
		cp.Observe(fin, nil, fin, time.Now())
		if got := cp.WorkloadOf[owner]; got != "job-myjob-aaaaa" {
			t.Fatalf("Observe picked %q, want job-myjob-aaaaa", got)
		}
	}

	// #20: IsKueueInfraObjectStillInUse walks multi-hop cohort ancestry and survives cycles.
	deps := &InfraEventDeps{
		EventHeap:    []ScheduledWorkflow{{Namespace: "default", ObjectKind: "Job", Name: "j1", LocalQueueName: "lq"}},
		LQToCQ:       map[[2]string]string{{"default", "lq"}: "cq"},
		CQToCohort:   map[string]string{"cq": "c1"},
		CohortParent: map[string]string{"c1": "c2", "c2": "root"},
	}
	if inUse, _ := IsKueueInfraObjectStillInUse(context.Background(), nil, ScheduledInfraEvent{ObjectKind: "Cohort", Name: "root"}, deps); !inUse {
		t.Fatalf("expected ancestor cohort 'root' reported in use")
	}
	depsCycle := &InfraEventDeps{
		EventHeap:    deps.EventHeap,
		LQToCQ:       deps.LQToCQ,
		CQToCohort:   map[string]string{"cq": "c1"},
		CohortParent: map[string]string{"c1": "c2", "c2": "c1"},
	}
	emptyMgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	if inUse, _ := IsKueueInfraObjectStillInUse(context.Background(), emptyMgr.ChamberClient(), ScheduledInfraEvent{ObjectKind: "Cohort", Name: "other"}, depsCycle); inUse {
		t.Fatalf("expected unrelated cohort 'other' not in use on cycle")
	}
}
