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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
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
		PriorityClassesByName: map[string]*kueuev1beta2.WorkloadPriorityClass{
			"wpc-member": {Value: 300},
			"wpc-ann":    {Value: 450},
		},
		K8sPriorityClasses: map[string]*schedulingv1.PriorityClass{
			"k8s-hi": {Value: 800},
		},
	}
	pgK8s := &admittedInitialCandidate{
		Namespace: "default",
		Kind:      "PodGroup",
		Name:      "pg-a",
		MemberObjs: []*unstructured.Unstructured{
			{Object: map[string]any{
				"apiVersion": "v1",
				"kind":       "Pod",
				"metadata":   map[string]any{"name": "pg-a-0"},
				"spec": map[string]any{
					"priorityClassName": "k8s-hi",
					"tolerations":       []any{map[string]any{"key": "gpu", "operator": "Exists", "effect": "NoSchedule"}},
					"containers":        []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "2"}}}},
				},
			}},
			{Object: map[string]any{
				"apiVersion": "v1",
				"kind":       "Pod",
				"metadata":   map[string]any{"name": "pg-a-1"},
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "2"}}}},
				},
			}},
		},
	}
	if _, val, err := resolveCandidatePriority(pgK8s, pi, nil, nil); err != nil || val == nil || *val != 800 {
		t.Fatalf("PodGroup K8s priorityClassName = (%v, %v), want 800", val, err)
	}
	if tols := tolerationsFromCandidate(pgK8s); len(tols) != 1 || tols[0].Key != "gpu" {
		t.Fatalf("tolerationsFromCandidate(PodGroup) = %+v, want [gpu]", tols)
	}

	// Tier-2 maxPods cap for PodGroup uses member count (2), not default 1.
	unPods := []schema.ScrapedPodEntry{
		{Namespace: "default", PodName: "pg-a-0", Payload: &schema.ScrapedPodPayload{}},
		{Namespace: "default", PodName: "pg-a-1", Payload: &schema.ScrapedPodPayload{}},
		{Namespace: "default", PodName: "pg-a-2", Payload: &schema.ScrapedPodPayload{}},
	}
	_, matched, _ := matchInitialPodsToCandidates([]*admittedInitialCandidate{pgK8s}, unPods, pi, nil, nil, initialBuildOptions{})
	if len(matched[0]) != 2 {
		t.Fatalf("Tier-2 PodGroup matched %d pods, want 2 (capped by MemberObjs)", len(matched[0]))
	}

	// Member annotation/label WPC promotion when top-level labels lack it.
	pgWPC := &admittedInitialCandidate{
		Kind: "PodGroup",
		MemberObjs: []*unstructured.Unstructured{
			{Object: map[string]any{"metadata": map[string]any{"name": "m0", "annotations": map[string]any{"kueue.x-k8s.io/priority-class": "wpc-member"}}, "spec": map[string]any{}}},
		},
	}
	if name, val, err := resolveCandidatePriority(pgWPC, pi, nil, nil); err != nil || name != "wpc-member" || val == nil || *val != 300 {
		t.Fatalf("PodGroup member WPC = (%q, %v, %v), want (wpc-member, 300)", name, val, err)
	}

	// Top-level annotation WPC promotion and RawObj Pod fallback when MemberObjs is empty.
	pgRaw := &admittedInitialCandidate{
		Kind:   "PodGroup",
		RawObj: &unstructured.Unstructured{Object: map[string]any{"kind": "Pod", "spec": map[string]any{"priorityClassName": "k8s-hi"}}},
	}
	if _, val, err := resolveCandidatePriority(pgRaw, pi, nil, nil); err != nil || val == nil || *val != 800 {
		t.Fatalf("PodGroup RawObj fallback = (%v, %v), want 800", val, err)
	}
	if name, val, err := resolveCandidatePriority(pgRaw, pi, nil, map[string]string{"kueue.x-k8s.io/priority-class": "wpc-ann"}); err != nil || name != "wpc-ann" || val == nil || *val != 450 {
		t.Fatalf("annotation WPC = (%q, %v, %v), want (wpc-ann, 450)", name, val, err)
	}
}

func TestPass7ManagerSnapshotKeyMapping(t *testing.T) {
	mgrSnap := &k8sclient.ClusterSnapshot{CapturedAtEpoch: 10.0}
	w1Snap := &k8sclient.ClusterSnapshot{CapturedAtEpoch: 10.0}
	endSnaps := map[string]*k8sclient.ClusterSnapshot{
		schema.ManagerSnapshotKey: mgrSnap,
		"worker-1":                w1Snap,
	}
	mgrTL := []k8sclient.NodeCapacityPoint{{Epoch: 1.0}}
	w1TL := []k8sclient.NodeCapacityPoint{{Epoch: 2.0}}
	attachNodeTimelinesToEndSnapshots(endSnaps, map[string][]k8sclient.NodeCapacityPoint{
		ManagementClusterKey: mgrTL,
		"worker-1":           w1TL,
	})
	if len(mgrSnap.NodeCapacityTimeline) != 1 || mgrSnap.NodeCapacityTimeline[0].Epoch != 1.0 {
		t.Fatalf("manager snapshot missing nodeCapacityTimeline: %+v", mgrSnap)
	}
	if len(w1Snap.NodeCapacityTimeline) != 1 || w1Snap.NodeCapacityTimeline[0].Epoch != 2.0 {
		t.Fatalf("worker snapshot missing nodeCapacityTimeline: %+v", w1Snap)
	}
	if got := lookupManagerSnapshot(map[string]*k8sclient.ClusterSnapshot{schema.ManagerSnapshotKey: mgrSnap}); got == nil || got.CapturedAtEpoch != 10.0 {
		t.Fatalf("lookupManagerSnapshot(ManagerSnapshotKey) = %+v", got)
	}
	fallback := &k8sclient.ClusterSnapshot{CapturedAtEpoch: 20.0}
	if got := lookupManagerSnapshot(map[string]*k8sclient.ClusterSnapshot{ManagementClusterKey: fallback}); got == nil || got.CapturedAtEpoch != 20.0 {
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
	cands, _, _ := matchInitialPodsToCandidates(nil, []schema.ScrapedPodEntry{
		{Namespace: "remapped", PodName: "p-def", Payload: &schema.ScrapedPodPayload{WorkloadName: "wl-def"}},
		{Namespace: "remapped", PodName: "p-rem", Payload: &schema.ScrapedPodPayload{WorkloadName: "wl-rem"}},
	}, &parsedInfra{}, execIdx, map[schema.NamespaceNameKey]bool{}, initialBuildOptions{})
	if len(cands) != 2 || cands[0].OrigNamespace != "default" || cands[0].LocalQueueName != "lq-def" || cands[1].LocalQueueName != "lq-rem" {
		t.Fatalf("unexpected synthetic candidates: %+v", cands)
	}

	// Loop-1-excluded (deleted before EffectiveStartEpoch) must not resurrect from lingering pod,
	// while a pre-start Pod Update omitting namespace preserves the original namespace.
	delEp := t0 - 5.0
	pi := &parsedInfra{
		Nodes: map[string]*corev1.Node{
			"n0": {Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("16"),
				corev1.ResourceMemory: resource.MustParse("32Gi"),
			}}},
		},
		CQs: map[string]*kueuev1beta2.ClusterQueue{
			"cq": {ObjectMeta: metav1.ObjectMeta{Name: "cq"}},
		},
		LQsByKey: map[schema.NamespaceNameKey]*kueuev1beta2.LocalQueue{
			{Namespace: "remapped", Name: "lq-orig"}: {
				ObjectMeta: metav1.ObjectMeta{Name: "lq-orig", Namespace: "remapped"},
				Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq"},
			},
		},
		PodIncarnations: []schema.ScrapedPodEntry{
			{
				Namespace: "remapped",
				PodName:   "lingering-del-0",
				EvEpoch:   t0 - 10,
				Payload: &schema.ScrapedPodPayload{
					Namespace:      "orig-ns",
					OwnerKind:      "Job",
					OwnerName:      "deleted-job",
					WorkloadName:   "wl-deleted",
					SchedulingTime: "2025-12-31T23:59:50Z",
				},
			},
			{
				Namespace: "remapped",
				PodName:   "live-upd-0",
				EvEpoch:   t0 - 10,
				Payload: &schema.ScrapedPodPayload{
					Namespace:      "orig-ns",
					OwnerKind:      "Job",
					OwnerName:      "live-job",
					WorkloadName:   "wl-live",
					SchedulingTime: "2025-12-31T23:59:50Z",
				},
			},
		},
		PodUpdateHistory: map[podUpdateKey][]podUpdateSample{
			{Namespace: "remapped", PodName: "live-upd-0", StartEpoch: t0 - 10}: {
				{Epoch: t0 - 2, Payload: &schema.ScrapedPodPayload{OwnerKind: "Job", OwnerName: "live-job", WorkloadName: "wl-live", Placement: "n0"}},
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
	var excluded candidateIdentityKeys
	active, _, _, err := partitionAdmittedCandidates(
		[]*admittedInitialCandidate{
			{Namespace: "ns1", Kind: "Job", Name: "fin-job", FirstSeenEpoch: t0 - 10, ExecInfo: &schema.WorkloadExecutionInfo{WorkloadName: "wl-fin", FullEndEpoch: &finEp}},
			{Namespace: "ns1", Kind: "Job", Name: "pre-job", FirstSeenEpoch: t0 - 10, ExecInfo: &schema.WorkloadExecutionInfo{WorkloadName: "wl-pre", AdmittedEpochs: []float64{t0 - 10}, PreemptedEpochs: []float64{preEp}}},
			{Namespace: "ns1", Kind: "Job", Name: "unlinked-job", FirstSeenEpoch: t0 - 10, DeletedEpoch: &delEp},
			{Namespace: "ns1", Kind: "Job", Name: "recreated", IncarnationIndex: 0, FirstSeenEpoch: t0 - 10, DeletedEpoch: &delEp, ScrapedWorkloadName: "wl-rec-0"},
			{Namespace: "ns1", Kind: "Job", Name: "recreated", IncarnationIndex: 1, FirstSeenEpoch: t0 - 1, ScrapedWorkloadName: "wl-rec-1"},
		},
		map[schema.NamespaceNameKey]bool{}, nil, 1,
		initialBuildOptions{T0Epoch: t0, EffectiveStartEpoch: t0, InitialWindowSec: 1, Speedup: 1},
		nil, nil, nil, nil, &excluded,
	)
	if err != nil {
		t.Fatalf("partitionAdmittedCandidates: %v", err)
	}
	if len(active) != 1 || active[0].Name != "recreated" || active[0].IncarnationIndex != 1 {
		t.Fatalf("expected only active recreated inc 1, got %+v", active)
	}
	for _, want := range []string{"wl-fin", "wl-pre", "wl-rec-0"} {
		if !excluded.workloadKeys[schema.NamespaceNameKey{Namespace: "ns1", Name: want}] {
			t.Fatalf("expected %q in excluded.workloadKeys, got %+v", want, excluded)
		}
	}
	for _, want := range []string{"fin-job", "pre-job", "unlinked-job", "recreated"} {
		if !excluded.ownerKeys[schema.NamespaceNameKey{Namespace: "ns1", Name: want}] {
			t.Fatalf("expected %q in excluded.ownerKeys, got %+v", want, excluded)
		}
	}
	if !excluded.ownerAnyWLKeys[schema.NamespaceNameKey{Namespace: "ns1", Name: "unlinked-job"}] {
		t.Fatalf("expected unlinked-job in excluded.ownerAnyWLKeys, got %+v", excluded)
	}
	if excluded.ownerAnyWLKeys[schema.NamespaceNameKey{Namespace: "ns1", Name: "recreated"}] {
		t.Fatalf("did not expect workload-linked recreated in excluded.ownerAnyWLKeys, got %+v", excluded)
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
		Manifest: &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "batch/v1", "kind": "Job",
			"metadata": map[string]any{"name": "mgr-local-resub", "namespace": "default"},
			"spec":     map[string]any{},
		}},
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
			Nodes:              []*corev1.Node{{ObjectMeta: metav1.ObjectMeta{Name: "mgr-n0"}}},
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
	orig := []ScheduledWorkflow{{Name: "j1", Manifest: &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"annotations": map[string]any{"k": "v1"}}}}}}
	cloned := cloneScheduledWorkflows(orig)
	schema.AsMap(schema.AsMap(cloned[0].Manifest.Object["metadata"])["annotations"])["k"] = "v2"
	if got := orig[0].Manifest.GetAnnotations()["k"]; got != "v1" {
		t.Fatalf("cloneScheduledWorkflows leaked mutation: orig=%q", got)
	}

	// #10: buildMgrT0Parent deletes metadata.annotations when all annotations are stripped.
	doc := buildMgrT0Parent(InitialWorkloadPodGroup{
		Namespace: "default", OwnerKind: "Job", OwnerName: "j1",
		RawParentManifest: &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "batch/v1", "kind": "Job",
			"metadata": map[string]any{
				"name":        "j1",
				"annotations": map[string]any{prebuiltWorkloadKey: "wl-1"},
			},
		}},
	})
	if _, exists := schema.AsMap(doc.Object["metadata"])["annotations"]; exists {
		t.Fatalf("expected metadata.annotations deleted when empty, got %+v", doc.Object["metadata"])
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

func TestPass8ExecuteInfraEventIgnoresResubmittedInit(t *testing.T) {
	var deletesMu sync.Mutex
	deletedPaths := map[string]bool{}
	workerMgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodDelete {
			deletesMu.Lock()
			deletedPaths[r.URL.Path] = true
			deletesMu.Unlock()
			_, _ = w.Write([]byte(`{"status":"Success"}`))
			return
		}
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	wk := [2]string{"default", "t0-local"}
	iwl := InitialWorkloadPodGroup{
		Namespace:        "default",
		WorkloadName:     "t0-local",
		LocalQueueName:   "lq-1",
		ClusterQueueName: "cq-1",
		Pods:             []InitialPodSpec{{Name: "p0", Namespace: "default", RemainingDurationSec: 30}},
	}
	s := &multiKueueReplaySession{
		pollIntervalSec: 0.5,
		health:          newWorkerHealth(),
		chambers:        map[string]*chamber.ChamberManager{"worker-1": workerMgr},
		bundles:         map[string]*ScenarioBundle{"worker-1": {}},
		createHeaps:     map[string]*minHeap[ScheduledWorkflow]{"worker-1": newMinHeap[ScheduledWorkflow](nil, lessScheduledWorkflow)},
		progress:        map[string]*clusterProgress{"worker-1": newClusterProgress([]string{"default"}, map[[2]string]bool{wk: true})},
		activeInitialWLs: map[string][]InitialWorkloadPodGroup{
			"worker-1": {iwl},
		},
		localResubmitWLByKey: map[string]map[[2]string]InitialWorkloadPodGroup{
			"worker-1": {wk: iwl},
		},
		cancelledUnsubmitted:  map[string]map[OwnerKey]bool{"worker-1": {}},
		submittedNonCancelled: map[string]map[[2]string][3]string{"worker-1": {}},
		deferredInfraLogged:   map[deferredInfraKey]bool{},
		queueTracker: map[string]*clusterQueueTrackers{
			"worker-1": {
				LQToCQ:       map[[2]string]string{{"default", "lq-1"}: "cq-1"},
				CQToCohort:   map[string]string{"cq-1": "cohort-1"},
				CohortParent: map[string]string{},
				CQToFlavors:  map[string]map[string]bool{"cq-1": {"rf-1": true}},
			},
		},
	}
	events := []ScheduledInfraEvent{
		{Seq: 1, EventType: "Deleted", ObjectKind: "LocalQueue", Namespace: "default", Name: "lq-1"},
		{Seq: 2, EventType: "Deleted", ObjectKind: "Cohort", Name: "cohort-1"},
		{Seq: 3, EventType: "Deleted", ObjectKind: "ResourceFlavor", Name: "rf-1"},
	}
	for _, ev := range events {
		resched, err := s.executeInfraEvent(context.Background(), "worker-1", ev, 1.0)
		if err != nil || resched == nil {
			t.Fatalf("expected %s %s deferred before eviction, got resched=%+v err=%v", ev.ObjectKind, ev.Name, resched, err)
		}
	}
	if err := s.resubmitEvictedLocalT0(context.Background(), "worker-1", map[[2]string]bool{wk: true}, map[[2]string]bool{}, map[[2]string]bool{wk: true}, 2.0); err != nil {
		t.Fatalf("resubmitEvictedLocalT0: %v", err)
	}
	if !s.progress["worker-1"].ResubmittedInit[wk] {
		t.Fatalf("expected ResubmittedInit set after eviction")
	}
	for _, ev := range events {
		resched, err := s.executeInfraEvent(context.Background(), "worker-1", ev, 3.0)
		if err != nil || resched != nil {
			t.Fatalf("expected %s %s deleted after ResubmittedInit, got resched=%+v err=%v", ev.ObjectKind, ev.Name, resched, err)
		}
	}
	deletesMu.Lock()
	gotCount := len(deletedPaths)
	deletesMu.Unlock()
	if gotCount != len(events) {
		t.Fatalf("expected %d DELETE calls after ResubmittedInit, got %d (%+v)", len(events), gotCount, deletedPaths)
	}

	// #13: newMultiKueueReplaySession must populate worker activeInitialWLs from
	// LocalInitialWorkloads only, so paired and skipped-MK InitialWorkloads do not hang
	// worker LocalQueue/ClusterQueue deletion when no live workloads remain.
	var mkDelMu sync.Mutex
	mkDeleted := map[string]bool{}
	mkWorkerMgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodDelete {
			mkDelMu.Lock()
			mkDeleted[r.URL.Path] = true
			mkDelMu.Unlock()
			_, _ = w.Write([]byte(`{"status":"Success"}`))
			return
		}
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	mkMgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	pairedIWL := InitialWorkloadPodGroup{
		Namespace: "default", WorkloadName: "t0-paired-worker", LocalQueueName: "lq-1", ClusterQueueName: "cq-1",
		MultiKueueOrigin: "origin-1",
		Pods:             []InitialPodSpec{{Name: "pp0", Namespace: "default", RemainingDurationSec: 30}},
	}
	skippedMKIWL := InitialWorkloadPodGroup{
		Namespace: "default", WorkloadName: "t0-skipped-mk", LocalQueueName: "lq-1", ClusterQueueName: "cq-1",
		MultiKueueOrigin: "origin-1",
		Pods:             []InitialPodSpec{{Name: "sp0", Namespace: "default", RemainingDurationSec: 30}},
	}
	mkBundle := &MultiKueueScenarioBundle{
		Management:  &ScenarioBundle{WorkloadNamespaces: []string{"default"}},
		WorkerOrder: []string{"worker-1"},
		Workers: map[string]*MultiKueueWorkerBundle{
			"worker-1": {
				ClusterName: "worker-1",
				Bundle: &ScenarioBundle{
					WorkloadNamespaces: []string{"default"},
					InitialWorkloads:   []InitialWorkloadPodGroup{pairedIWL, skippedMKIWL},
					PrereqAndQueueDocs: []runtime.Object{
						&kueuev1beta2.ClusterQueue{TypeMeta: metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "ClusterQueue"}, ObjectMeta: metav1.ObjectMeta{Name: "cq-1"}},
						&kueuev1beta2.LocalQueue{TypeMeta: metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "LocalQueue"}, ObjectMeta: metav1.ObjectMeta{Name: "lq-1", Namespace: "default"}, Spec: kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq-1"}},
					},
				},
				LocalInitialWorkloads: nil,
			},
		},
	}
	sess, err := newMultiKueueReplaySession(
		&chamber.MultiKueueFederation{Manager: mkMgr, Workers: map[string]*chamber.ChamberManager{"worker-1": mkWorkerMgr}},
		mkBundle,
		MultiKueueReplayOptions{StatusIntervalSec: 1},
	)
	if err != nil {
		t.Fatalf("newMultiKueueReplaySession: %v", err)
	}
	if len(sess.activeInitialWLs["worker-1"]) != 0 {
		t.Fatalf("expected 0 worker activeInitialWLs for paired/skipped-MK only, got %+v", sess.activeInitialWLs["worker-1"])
	}
	for _, ev := range []ScheduledInfraEvent{
		{Seq: 10, EventType: "Deleted", ObjectKind: "LocalQueue", Namespace: "default", Name: "lq-1"},
		{Seq: 11, EventType: "Deleted", ObjectKind: "ClusterQueue", Name: "cq-1"},
	} {
		resched, err := sess.executeInfraEvent(context.Background(), "worker-1", ev, 1.0)
		if err != nil || resched != nil {
			t.Fatalf("expected worker %s %s deleted without deferral, got resched=%+v err=%v", ev.ObjectKind, ev.Name, resched, err)
		}
	}
	mkDelMu.Lock()
	mkDelCount := len(mkDeleted)
	mkDelMu.Unlock()
	if mkDelCount != 2 {
		t.Fatalf("expected 2 worker DELETE calls, got %d (%+v)", mkDelCount, mkDeleted)
	}
}

func makeTestWorkerT0JobLink(ns, jobName, wlName string, isInfinite bool) *t0Link {
	parent := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"metadata":   map[string]any{"name": jobName, "namespace": ns},
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{},
				"spec":     map[string]any{"containers": []any{map[string]any{"name": "c"}}},
			},
		},
	}}
	iwl := InitialWorkloadPodGroup{
		Namespace:    ns,
		WorkloadName: wlName,
		OwnerKind:    "Job",
		OwnerName:    jobName,
		Pods:         []InitialPodSpec{{Name: jobName + "-0", Namespace: ns, IsInfinite: isInfinite}},
	}
	return &t0Link{
		Link:      MultiKueueInitialLink{ManagerIWL: iwl, WorkerClusterName: "worker-1", Origin: "origin-1"},
		Kind:      "Job",
		Name:      jobName,
		MgrParent: parent,
		MgrWorkload: &kueuev1beta2.Workload{
			TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "Workload"},
			ObjectMeta: metav1.ObjectMeta{Name: wlName, Namespace: ns},
			Spec:       kueuev1beta2.WorkloadSpec{PodSets: []kueuev1beta2.PodSet{{Name: "main", Count: 1}}},
		},
	}
}

func TestPass8BootstrapWorkerT0LinksPartialHeldDiscovery(t *testing.T) {
	wb := &MultiKueueWorkerBundle{ClusterName: "worker-1", Bundle: &ScenarioBundle{}}

	// Nil client is handled cleanly without panicking.
	if got := discoverPartialHeldPods(context.Background(), nil, []*t0Link{makeTestWorkerT0JobLink("default", "job-a", "wl-a", false)}); got != nil {
		t.Fatalf("discoverPartialHeldPods(nil) = %+v, want nil", got)
	}
	if _, _, err := bootstrapWorkerT0Links(context.Background(), nil, wb, []*t0Link{makeTestWorkerT0JobLink("default", "job-a", "wl-a", false)}, 100, time.Second, nil, nil); err == nil {
		t.Fatalf("expected error for nil worker manager")
	}

	// (a) waitForWorkerAdoption fails with canceled ctx -> discovery uses uncanceled bounded ctx.
	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	var podScanCalls atomic.Int32
	wMgrA := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/workloads"):
			cancelA()
			_, _ = w.Write([]byte(`{"items":[]}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/namespaces/default/pods"):
			podScanCalls.Add(1)
			if r.Context().Err() != nil {
				t.Errorf("pod discovery request arrived with canceled context: %v", r.Context().Err())
			}
			_, _ = w.Write([]byte(`{"items":[` +
				`{"metadata":{"name":"job-a-held","annotations":{"` + T0CompletionHoldAnnotation + `":"true"}}},` +
				`{"metadata":{"name":"job-a-plain"}},` +
				`{"metadata":{"name":"job-a-deleting","deletionTimestamp":"2026-01-01T00:00:00Z","annotations":{"` + T0CompletionHoldAnnotation + `":"true"}}}` +
				`]}`))
		default:
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		}
	}))
	var cbMu sync.Mutex
	var cbPodsA [][2]string
	gotA, _, errA := bootstrapWorkerT0Links(ctxA, wMgrA, wb, []*t0Link{makeTestWorkerT0JobLink("default", "job-a", "wl-a", false)}, 100, 5*time.Second, func(pods [][2]string) {
		cbMu.Lock()
		cbPodsA = append(cbPodsA, pods...)
		cbMu.Unlock()
	}, nil)
	if !errors.Is(errA, context.Canceled) {
		t.Fatalf("expected context.Canceled from waitForWorkerAdoption, got %v", errA)
	}
	if podScanCalls.Load() != 1 {
		t.Fatalf("expected 1 pod discovery GET after canceled adoption wait, got %d", podScanCalls.Load())
	}
	if len(gotA) != 1 || gotA[0] != ([2]string{"default", "job-a-held"}) {
		t.Fatalf("returned partial held pods = %+v, want [default/job-a-held]", gotA)
	}
	if len(cbPodsA) != 1 || cbPodsA[0] != ([2]string{"default", "job-a-held"}) {
		t.Fatalf("callback partial held pods = %+v, want [default/job-a-held]", cbPodsA)
	}

	// (b) ApplyManifestsParallel fails partway -> still discovers partially spawned held pods.
	wMgrB := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/jobs/job-fail") {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"message":"rejected"}`))
			return
		}
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/namespaces/default/pods") {
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"job-ok-0","annotations":{"` + T0CompletionHoldAnnotation + `":"true"}}}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
	}))
	var cbPodsB [][2]string
	itemsB := []*t0Link{
		makeTestWorkerT0JobLink("default", "job-ok", "wl-ok", false),
		makeTestWorkerT0JobLink("default", "job-fail", "wl-fail", false),
	}
	gotB, _, errB := bootstrapWorkerT0Links(context.Background(), wMgrB, wb, itemsB, 100, 5*time.Second, func(pods [][2]string) {
		cbMu.Lock()
		cbPodsB = append(cbPodsB, pods...)
		cbMu.Unlock()
	}, nil)
	if errB == nil {
		t.Fatalf("expected error from partial ApplyManifestsParallel failure")
	}
	if len(gotB) != 1 || gotB[0] != ([2]string{"default", "job-ok-0"}) {
		t.Fatalf("returned partial held pods = %+v, want [default/job-ok-0]", gotB)
	}
	if len(cbPodsB) != 1 || cbPodsB[0] != ([2]string{"default", "job-ok-0"}) {
		t.Fatalf("callback partial held pods = %+v, want [default/job-ok-0]", cbPodsB)
	}

	// (c) Infinite-only link failing in ApplyManifestsParallel skips pod discovery scan.
	var infScanCalls atomic.Int32
	wMgrC := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/jobs/job-inf") {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"message":"rejected"}`))
			return
		}
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/pods") {
			infScanCalls.Add(1)
		}
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
	}))
	if gotC, _, errC := bootstrapWorkerT0Links(context.Background(), wMgrC, wb, []*t0Link{makeTestWorkerT0JobLink("default", "job-inf", "wl-inf", true)}, 100, time.Second, nil, nil); errC == nil || len(gotC) != 0 {
		t.Fatalf("expected error and 0 held pods for infinite-only failure, got (%+v, %v)", gotC, errC)
	}
	if infScanCalls.Load() != 0 {
		t.Fatalf("expected 0 pod discovery calls for infinite-only failure, got %d", infScanCalls.Load())
	}

	// (d) bootstrapMultiKueueInitialWorkloads populates res.HeldPodsByWorker on error.
	mgrD := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/workloads") {
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"wl-fail","namespace":"default","ownerReferences":[{"kind":"Job","name":"job-fail"}]},"spec":{"podSets":[{"name":"main","count":1}]}}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"apiVersion":"batch/v1","kind":"Job","metadata":{"name":"job-fail","namespace":"default"}}`))
	}))
	mkBundleD := &MultiKueueScenarioBundle{
		Management: &ScenarioBundle{},
		Workers:    map[string]*MultiKueueWorkerBundle{"worker-1": wb},
		InitialLinks: []MultiKueueInitialLink{
			{
				WorkerClusterName: "worker-1",
				Origin:            "origin-1",
				ManagerIWL: InitialWorkloadPodGroup{
					Namespace:         "default",
					WorkloadName:      "synth-wl-fail",
					OwnerKind:         "Job",
					OwnerName:         "job-fail",
					RawParentManifest: makeTestWorkerT0JobLink("default", "job-fail", "wl-fail", false).MgrParent,
					Pods:              []InitialPodSpec{{Name: "job-fail-0", Namespace: "default", IsInfinite: false}},
				},
			},
		},
	}
	fedD := &chamber.MultiKueueFederation{Manager: mgrD, Workers: map[string]*chamber.ChamberManager{"worker-1": wMgrB}}
	resD, errD := bootstrapMultiKueueInitialWorkloads(context.Background(), fedD, mkBundleD, 100, time.Second, nil, nil, nil)
	if errD == nil {
		t.Fatalf("expected error from bootstrapMultiKueueInitialWorkloads")
	}
	if resD == nil || len(resD.HeldPodsByWorker["worker-1"]) != 1 || resD.HeldPodsByWorker["worker-1"][0] != ([2]string{"default", "job-ok-0"}) {
		t.Fatalf("expected HeldPodsByWorker populated on error, got %+v", resD)
	}
	if !resD.HeldTemplateWorkers["worker-1"] || len(resD.HeldTemplateWorkloadsByWorker["worker-1"]) == 0 {
		t.Fatalf("expected HeldTemplateWorkers and HeldTemplateWorkloadsByWorker populated after parent apply attempt, got %+v", resD)
	}

	// (e) ApplyPreAdmittedWorkloadsParallel fails before any parentDocs are applied -> nil heldTemplateWLKeys.
	wMgrE := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"message":"workload rejected"}`))
	}))
	gotE, tplKeysE, errE := bootstrapWorkerT0Links(context.Background(), wMgrE, wb, []*t0Link{makeTestWorkerT0JobLink("default", "job-wl-fail", "wl-wl-fail", false)}, 100, time.Second, nil, nil)
	if errE == nil {
		t.Fatalf("expected error when ApplyPreAdmittedWorkloadsParallel fails")
	}
	if len(gotE) != 0 || tplKeysE != nil {
		t.Fatalf("expected nil heldPods and nil heldTemplateWLKeys when workload apply fails, got (%+v, %+v)", gotE, tplKeysE)
	}
}

func TestPass8ExcludedCandidateKeysNoFalsePositives(t *testing.T) {
	t0 := 1767225600.0
	finEp := t0 - 5.0
	delEp := t0 - 5.0
	opts := initialBuildOptions{
		T0Epoch:                t0,
		EffectiveStartEpoch:    t0,
		InitialWindowSec:       1,
		Speedup:                1,
		MinPodDurationSec:      0.1,
		InfinitePodDurationSec: 3600,
		InfraPodsNamespace:     "infra",
	}

	// (a) Unenriched trace: finished Job/train (and unlinked Job/prep) must not drop train-2-abc or train-helper/prep-helper.
	piUn := &parsedInfra{
		Nodes: map[string]*corev1.Node{
			"n0": {Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("16"),
				corev1.ResourceMemory: resource.MustParse("32Gi"),
			}}},
		},
		CQs: map[string]*kueuev1beta2.ClusterQueue{"cq": {ObjectMeta: metav1.ObjectMeta{Name: "cq"}}},
		LQsByKey: map[schema.NamespaceNameKey]*kueuev1beta2.LocalQueue{
			{Namespace: "default", Name: "lq"}: {
				ObjectMeta: metav1.ObjectMeta{Name: "lq", Namespace: "default"},
				Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq"},
			},
		},
		PodIncarnations: []schema.ScrapedPodEntry{
			{Namespace: "default", PodName: "train", EvEpoch: t0 - 10, Payload: &schema.ScrapedPodPayload{Placement: "n0"}},
			{Namespace: "default", PodName: "train-2-abc", EvEpoch: t0 - 10, Payload: &schema.ScrapedPodPayload{Placement: "n0"}},
			{Namespace: "default", PodName: "train-helper", EvEpoch: t0 - 10, Payload: &schema.ScrapedPodPayload{Placement: "n0"}},
			{Namespace: "default", PodName: "prep-helper", EvEpoch: t0 - 10, Payload: &schema.ScrapedPodPayload{Placement: "n0"}},
		},
	}
	initWLsUn, _, initPodsUn, _, _, err := buildInitialWorkloadsAndPods(
		piUn,
		[]*admittedInitialCandidate{
			{Namespace: "default", OrigNamespace: "default", Kind: "Job", Name: "train", LocalQueueName: "lq", FirstSeenEpoch: t0 - 20, ExecInfo: &schema.WorkloadExecutionInfo{WorkloadName: "job-train-old", FullEndEpoch: &finEp}},
			{Namespace: "default", OrigNamespace: "default", Kind: "Job", Name: "prep", LocalQueueName: "lq", FirstSeenEpoch: t0 - 20, DeletedEpoch: &delEp},
			{Namespace: "default", OrigNamespace: "default", Kind: "Job", Name: "train-2", LocalQueueName: "lq", FirstSeenEpoch: t0 - 10},
		},
		nil, nil, nil, nil, opts, nil, nil,
	)
	if err != nil {
		t.Fatalf("buildInitialWorkloadsAndPods(unenriched): %v", err)
	}
	if len(initWLsUn) != 1 || initWLsUn[0].OwnerName != "train-2" || len(initWLsUn[0].Pods) != 1 {
		t.Fatalf("expected live Job/train-2 with 1 pod, got %+v", initWLsUn)
	}
	unmanaged := map[string]bool{}
	for _, p := range initPodsUn {
		unmanaged[p.Manifest.Annotations["kueue-optimizer.gke.io/original-name"]] = true
	}
	if len(unmanaged) != 2 || !unmanaged["train-helper"] || !unmanaged["prep-helper"] {
		t.Fatalf("expected unmanaged train-helper and prep-helper preserved (and exact 'train' excluded), got %+v", unmanaged)
	}

	// (b) Enriched trace: deleted inc=0 of Job/foo (job-foo-old) does not drop execution-time-only inc=1 (job-foo-new),
	// while job-foo-old's own pod and an unlinked deleted Job/bar's pod remain excluded.
	piEn := &parsedInfra{
		Nodes:    piUn.Nodes,
		CQs:      piUn.CQs,
		LQsByKey: piUn.LQsByKey,
		PodIncarnations: []schema.ScrapedPodEntry{
			{Namespace: "default", PodName: "foo-old-0", EvEpoch: t0 - 10, Payload: &schema.ScrapedPodPayload{Namespace: "default", OwnerKind: "Job", OwnerName: "foo", WorkloadName: "job-foo-old", Placement: "n0"}},
			{Namespace: "default", PodName: "foo-new-0", EvEpoch: t0 - 2, Payload: &schema.ScrapedPodPayload{Namespace: "default", OwnerKind: "Job", OwnerName: "foo", WorkloadName: "job-foo-new", Placement: "n0"}},
			{Namespace: "default", PodName: "bar-0", EvEpoch: t0 - 10, Payload: &schema.ScrapedPodPayload{Namespace: "default", OwnerKind: "Job", OwnerName: "bar", WorkloadName: "job-bar-0", Placement: "n0"}},
		},
	}
	execEn := &schema.ExecutionTimeIndex{
		ByWorkloadName: map[schema.NamespaceNameKey]*schema.WorkloadExecutionInfo{
			{Namespace: "default", Name: "job-foo-old"}: {Namespace: "default", WorkloadName: "job-foo-old", OwnerKind: "Job", OwnerName: "foo", LocalQueueName: "lq", ClusterQueueName: "cq"},
			{Namespace: "default", Name: "job-foo-new"}: {Namespace: "default", WorkloadName: "job-foo-new", OwnerKind: "Job", OwnerName: "foo", LocalQueueName: "lq", ClusterQueueName: "cq", AdmittedEpochs: []float64{t0 - 2}},
		},
	}
	initWLsEn, _, initPodsEn, _, _, err := buildInitialWorkloadsAndPods(
		piEn,
		[]*admittedInitialCandidate{
			{Namespace: "default", OrigNamespace: "default", Kind: "Job", Name: "foo", IncarnationIndex: 0, FirstSeenEpoch: t0 - 20, DeletedEpoch: &delEp, ScrapedWorkloadName: "job-foo-old"},
			{Namespace: "default", OrigNamespace: "default", Kind: "Job", Name: "bar", IncarnationIndex: 0, FirstSeenEpoch: t0 - 20, DeletedEpoch: &delEp},
		},
		nil, nil, nil, execEn, opts, nil, nil,
	)
	if err != nil {
		t.Fatalf("buildInitialWorkloadsAndPods(enriched): %v", err)
	}
	if len(initWLsEn) != 1 || initWLsEn[0].OwnerName != "foo" || initWLsEn[0].ScrapedWorkloadName != "job-foo-new" {
		t.Fatalf("expected only job-foo-new, got %+v", initWLsEn)
	}
	if len(initPodsEn) != 0 {
		t.Fatalf("expected no leaked infra pods from excluded workloads, got %+v", initPodsEn)
	}

	// (c) Enriched trace: pre-start finished/preempted workloads under excluded Job/foo must not
	// resurrect; deleted multi-replica LeaderWorkerSet excludes sibling workloads (unless newer);
	// and an enriched pod whose PodName collides with unlinked excluded Job/bar but has distinct
	// ownerName/workloadName must survive.
	lateFinEp := t0 - 1.0
	preStartPreEp := t0 - 1.5
	lwsNewCreEp := t0 - 2.0
	lwsOldCreEp := t0 - 20.0
	piEn2 := &parsedInfra{
		Nodes:    piUn.Nodes,
		CQs:      piUn.CQs,
		LQsByKey: piUn.LQsByKey,
		PodIncarnations: []schema.ScrapedPodEntry{
			{Namespace: "default", PodName: "foo-fin-0", EvEpoch: t0 - 10, Payload: &schema.ScrapedPodPayload{Namespace: "default", OwnerKind: "Job", OwnerName: "foo", WorkloadName: "job-foo-fin", Placement: "n0"}},
			{Namespace: "default", PodName: "foo-pre-0", EvEpoch: t0 - 10, Payload: &schema.ScrapedPodPayload{Namespace: "default", OwnerKind: "Job", OwnerName: "foo", WorkloadName: "job-foo-pre", Placement: "n0"}},
			{Namespace: "default", PodName: "lws-dead-0-0", EvEpoch: t0 - 10, Payload: &schema.ScrapedPodPayload{Namespace: "default", OwnerKind: "LeaderWorkerSet", OwnerName: "lws-dead", WorkloadName: "lws-dead-0", Placement: "n0"}},
			{Namespace: "default", PodName: "lws-dead-1-0", EvEpoch: t0 - 10, Payload: &schema.ScrapedPodPayload{Namespace: "default", OwnerKind: "LeaderWorkerSet", OwnerName: "lws-dead", WorkloadName: "lws-dead-1", Placement: "n0"}},
			{Namespace: "default", PodName: "lws-dead-2-0", EvEpoch: t0 - 10, Payload: &schema.ScrapedPodPayload{Namespace: "default", OwnerKind: "LeaderWorkerSet", OwnerName: "lws-dead", WorkloadName: "lws-dead-2", Placement: "n0"}},
			{Namespace: "default", PodName: "lws-dead-new-0", EvEpoch: t0 - 2, Payload: &schema.ScrapedPodPayload{Namespace: "default", OwnerKind: "LeaderWorkerSet", OwnerName: "lws-dead", WorkloadName: "lws-dead-new", Placement: "n0"}},
			{Namespace: "default", PodName: "bar", EvEpoch: t0 - 10, Payload: &schema.ScrapedPodPayload{Namespace: "default", OwnerKind: "Job", OwnerName: "other", WorkloadName: "job-other-0", Placement: "n0"}},
		},
	}
	execEn2 := &schema.ExecutionTimeIndex{
		ByWorkloadName: map[schema.NamespaceNameKey]*schema.WorkloadExecutionInfo{
			{Namespace: "default", Name: "job-foo-old"}:  {Namespace: "default", WorkloadName: "job-foo-old", OwnerKind: "Job", OwnerName: "foo", LocalQueueName: "lq", ClusterQueueName: "cq"},
			{Namespace: "default", Name: "job-foo-fin"}:  {Namespace: "default", WorkloadName: "job-foo-fin", OwnerKind: "Job", OwnerName: "foo", LocalQueueName: "lq", ClusterQueueName: "cq", FullEndEpoch: &lateFinEp},
			{Namespace: "default", Name: "job-foo-pre"}:  {Namespace: "default", WorkloadName: "job-foo-pre", OwnerKind: "Job", OwnerName: "foo", LocalQueueName: "lq", ClusterQueueName: "cq", AdmittedEpochs: []float64{t0 - 10}, PreemptedEpochs: []float64{preStartPreEp}},
			{Namespace: "default", Name: "lws-dead-0"}:   {Namespace: "default", WorkloadName: "lws-dead-0", OwnerKind: "LeaderWorkerSet", OwnerName: "lws-dead", LocalQueueName: "lq", ClusterQueueName: "cq", CreationEpoch: &lwsOldCreEp},
			{Namespace: "default", Name: "lws-dead-1"}:   {Namespace: "default", WorkloadName: "lws-dead-1", OwnerKind: "LeaderWorkerSet", OwnerName: "lws-dead", LocalQueueName: "lq", ClusterQueueName: "cq", CreationEpoch: &lwsOldCreEp, AdmittedEpochs: []float64{t0 - 15}},
			{Namespace: "default", Name: "lws-dead-new"}: {Namespace: "default", WorkloadName: "lws-dead-new", OwnerKind: "LeaderWorkerSet", OwnerName: "lws-dead", LocalQueueName: "lq", ClusterQueueName: "cq", CreationEpoch: &lwsNewCreEp, AdmittedEpochs: []float64{t0 - 2}},
			{Namespace: "default", Name: "job-other-0"}:  {Namespace: "default", WorkloadName: "job-other-0", OwnerKind: "Job", OwnerName: "other", LocalQueueName: "lq", ClusterQueueName: "cq", AdmittedEpochs: []float64{t0 - 10}},
		},
	}
	initWLsEn2, _, initPodsEn2, _, _, err := buildInitialWorkloadsAndPods(
		piEn2,
		[]*admittedInitialCandidate{
			{Namespace: "default", OrigNamespace: "default", Kind: "Job", Name: "foo", IncarnationIndex: 0, FirstSeenEpoch: t0 - 20, DeletedEpoch: &delEp, ScrapedWorkloadName: "job-foo-old"},
			{Namespace: "default", OrigNamespace: "default", Kind: "Job", Name: "bar", IncarnationIndex: 0, FirstSeenEpoch: t0 - 20, DeletedEpoch: &delEp},
			{Namespace: "default", OrigNamespace: "default", Kind: "LeaderWorkerSet", Name: "lws-dead", IncarnationIndex: 0, FirstSeenEpoch: t0 - 20, DeletedEpoch: &delEp, ScrapedWorkloadName: "lws-dead-0"},
		},
		nil, nil, nil, execEn2, opts, nil, nil,
	)
	if err != nil {
		t.Fatalf("buildInitialWorkloadsAndPods(enriched-2): %v", err)
	}
	gotScraped := map[string]bool{}
	for _, w := range initWLsEn2 {
		gotScraped[w.ScrapedWorkloadName] = true
	}
	if len(gotScraped) != 2 || !gotScraped["lws-dead-new"] || !gotScraped["job-other-0"] {
		t.Fatalf("expected only lws-dead-new and job-other-0, got %+v", gotScraped)
	}
	if len(initPodsEn2) != 0 {
		t.Fatalf("expected 0 leaked infra pods, got %+v", initPodsEn2)
	}

	// (d) Direct matchInitialPodsToCandidates Tier-1 guard rejects pre-start finished/preempted
	// workloads and claims all sibling pods so none leak as unmanaged infra pods.
	t1Cands, _, t1Claimed := matchInitialPodsToCandidates(
		nil,
		[]schema.ScrapedPodEntry{
			{Namespace: "default", PodName: "f-0", EvEpoch: t0 - 5, Payload: &schema.ScrapedPodPayload{Namespace: "default", OwnerKind: "Job", OwnerName: "foo", WorkloadName: "job-foo-fin"}},
			{Namespace: "default", PodName: "f-1", EvEpoch: t0 - 5, Payload: &schema.ScrapedPodPayload{Namespace: "default", OwnerKind: "Job", OwnerName: "foo", WorkloadName: "job-foo-fin"}},
			{Namespace: "default", PodName: "p-0", EvEpoch: t0 - 5, Payload: &schema.ScrapedPodPayload{Namespace: "default", OwnerKind: "Job", OwnerName: "foo", WorkloadName: "job-foo-pre"}},
		},
		piUn, execEn2, map[schema.NamespaceNameKey]bool{}, opts,
	)
	if len(t1Cands) != 0 || len(t1Claimed) != 3 {
		t.Fatalf("Tier-1 must reject inactive workloads and claim all 3 pods, got cands=%d claimed=%+v", len(t1Cands), t1Claimed)
	}
}

func TestPass8BuildLocalResubmitMapNilResubmitItem(t *testing.T) {
	var writes atomic.Int32
	mgr := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost || r.Method == http.MethodPatch {
			writes.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	worker := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost || r.Method == http.MethodPatch {
			writes.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[` +
			`{"metadata":{"namespace":"default","name":"t0-pg","annotations":{"kueue.x-k8s.io/is-group-workload":"true"}},"status":{"conditions":[{"type":"Evicted","status":"True"},{"type":"Finished","status":"True","reason":"Evicted"}]}},` +
			`{"metadata":{"namespace":"default","name":"t0-big-c1"},"status":{"conditions":[{"type":"Evicted","status":"True"}]}}` +
			`]}`))
	}))
	pgKey := [2]string{"default", "t0-pg"}
	chunkKey := [2]string{"default", "t0-big-c1"}
	infKey := [2]string{"default", "t0-inf"}
	mkBundle := &MultiKueueScenarioBundle{
		Management:  &ScenarioBundle{WorkloadNamespaces: []string{"default"}},
		WorkerOrder: []string{"worker-1"},
		Workers: map[string]*MultiKueueWorkerBundle{
			"worker-1": {
				ClusterName: "worker-1",
				Bundle:      &ScenarioBundle{WorkloadNamespaces: []string{"default"}},
				LocalInitialWorkloads: []InitialWorkloadPodGroup{
					{Namespace: "default", WorkloadName: "t0-pg", OwnerKind: "PodGroup", Pods: []InitialPodSpec{{Name: "p0", RemainingDurationSec: 10}}},
					{Namespace: "default", WorkloadName: "t0-big-c1", OwnerKind: "Job", ChunkIndex: 1, ChunkCount: 2, Pods: []InitialPodSpec{{Name: "p1", RemainingDurationSec: 10}}},
					{Namespace: "default", WorkloadName: "t0-inf", OwnerKind: "PodGroup", Pods: []InitialPodSpec{{Name: "p2", IsInfinite: true}}},
				},
			},
		},
	}
	var sharedBuf bytes.Buffer
	fed := &chamber.MultiKueueFederation{Manager: mgr, Workers: map[string]*chamber.ChamberManager{"worker-1": worker}}
	s, err := newMultiKueueReplaySession(fed, mkBundle, MultiKueueReplayOptions{
		StatusIntervalSec: 1,
		Out:               &sharedBuf,
		ErrOut:            &sharedBuf,
		FiniteInitialWorkloadKeys: map[string]map[[2]string]bool{
			"worker-1": {pgKey: true, chunkKey: true},
		},
	})
	if err != nil {
		t.Fatalf("newMultiKueueReplaySession: %v", err)
	}
	if s.out != s.errOut {
		t.Fatalf("expected aliased Out/ErrOut to share a single syncWriter in replay session")
	}
	resubMap := s.localResubmitWLByKey["worker-1"]
	if _, ok := resubMap[pgKey]; !ok {
		t.Fatalf("expected finite PodGroup with nil ResubmitItem in localResubmitWLByKey")
	}
	if _, ok := resubMap[chunkKey]; !ok {
		t.Fatalf("expected finite chunk>=1 workload with nil ResubmitItem in localResubmitWLByKey")
	}
	if _, ok := resubMap[infKey]; ok {
		t.Fatalf("did not expect infinite workload with nil ResubmitItem in localResubmitWLByKey")
	}
	if s.progress["worker-1"].AllDone() {
		t.Fatalf("expected AllDone()=false before eviction observation")
	}

	s.t0Start = time.Now()
	if err := s.observeProgress(context.Background()); err != nil {
		t.Fatalf("observeProgress: %v", err)
	}
	if writes.Load() != 0 {
		t.Fatalf("expected 0 write requests for nil ResubmitItem workloads, got %d", writes.Load())
	}
	if !s.progress["worker-1"].ResubmittedInit[pgKey] || !s.progress["worker-1"].ResubmittedInit[chunkKey] {
		t.Fatalf("expected ResubmittedInit set for both evicted workloads, got %+v", s.progress["worker-1"].ResubmittedInit)
	}
	if !s.progress["worker-1"].AllDone() || !s.allWorkloadsFinished() {
		t.Fatalf("expected AllDone() and allWorkloadsFinished() true after eviction of nil-ResubmitItem finite workloads")
	}

	// Transient absence (!present) of a finite local t0 workload must NOT permanently mark
	// ResubmittedInit on a single poll; it must wait for VanishedWorkloadGraceSec.
	transNilKey := [2]string{"default", "t0-trans-nil"}
	transResubKey := [2]string{"default", "t0-trans-resub"}
	var transWrites atomic.Int32
	transWorker := newTestChamberWithServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPatch || r.Method == http.MethodPost {
			transWrites.Add(1)
			_, _ = w.Write([]byte(`{"apiVersion":"batch/v1","kind":"Job","metadata":{"name":"trans-resub","namespace":"default"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	transResub := &ScheduledWorkflow{
		Namespace: "default", ObjectKind: "Job", Name: "trans-resub", PodCount: 1,
		Manifest: &unstructured.Unstructured{Object: map[string]any{"apiVersion": "batch/v1", "kind": "Job", "metadata": map[string]any{"name": "trans-resub", "namespace": "default"}, "spec": map[string]any{}}},
	}
	sTrans, err := newMultiKueueReplaySession(
		&chamber.MultiKueueFederation{Manager: mgr, Workers: map[string]*chamber.ChamberManager{"worker-1": transWorker}},
		&MultiKueueScenarioBundle{
			Management:  &ScenarioBundle{WorkloadNamespaces: []string{"default"}},
			WorkerOrder: []string{"worker-1"},
			Workers: map[string]*MultiKueueWorkerBundle{
				"worker-1": {
					ClusterName: "worker-1",
					Bundle:      &ScenarioBundle{WorkloadNamespaces: []string{"default"}},
					LocalInitialWorkloads: []InitialWorkloadPodGroup{
						{Namespace: "default", WorkloadName: "t0-trans-nil", OwnerKind: "PodGroup", Pods: []InitialPodSpec{{Name: "p0", RemainingDurationSec: 10}}},
						{Namespace: "default", WorkloadName: "t0-trans-resub", OwnerKind: "Job", ResubmitItem: transResub, Pods: []InitialPodSpec{{Name: "p1", RemainingDurationSec: 10}}},
					},
				},
			},
		},
		MultiKueueReplayOptions{
			StatusIntervalSec: 1,
			FiniteInitialWorkloadKeys: map[string]map[[2]string]bool{
				"worker-1": {transNilKey: true, transResubKey: true},
			},
		},
	)
	if err != nil {
		t.Fatalf("newMultiKueueReplaySession(transient): %v", err)
	}
	now := time.Now()
	empty := map[[2]string]bool{}
	sTrans.progress["worker-1"].Observe(empty, nil, empty, now)
	if err := sTrans.resubmitEvictedLocalT0(context.Background(), "worker-1", empty, empty, empty, 0); err != nil {
		t.Fatalf("resubmitEvictedLocalT0(t0): %v", err)
	}
	if sTrans.progress["worker-1"].ResubmittedInit[transNilKey] || sTrans.progress["worker-1"].ResubmittedInit[transResubKey] || transWrites.Load() != 0 {
		t.Fatalf("single absent poll must not mark ResubmittedInit or resubmit, got %+v writes=%d", sTrans.progress["worker-1"].ResubmittedInit, transWrites.Load())
	}
	if sTrans.progress["worker-1"].AllDone() {
		t.Fatalf("expected AllDone()=false before VanishedWorkloadGraceSec")
	}
	// After VanishedWorkloadGraceSec elapses, nil-ResubmitItem finishes via VanishedAssumedFinished
	// (still allowing reappearance) and non-nil ResubmitItem is resubmitted once.
	sTrans.progress["worker-1"].Observe(empty, nil, empty, now.Add(time.Duration(VanishedWorkloadGraceSec+1)*time.Second))
	if err := sTrans.resubmitEvictedLocalT0(context.Background(), "worker-1", empty, empty, empty, VanishedWorkloadGraceSec+1); err != nil {
		t.Fatalf("resubmitEvictedLocalT0(after grace): %v", err)
	}
	if sTrans.progress["worker-1"].ResubmittedInit[transNilKey] || !sTrans.progress["worker-1"].VanishedAssumedFinished[transNilKey] {
		t.Fatalf("expected nil-ResubmitItem tracked via VanishedAssumedFinished rather than ResubmittedInit")
	}
	if !sTrans.progress["worker-1"].ResubmittedInit[transResubKey] || transWrites.Load() != 1 {
		t.Fatalf("expected non-nil ResubmitItem resubmitted once after grace, got resub=%v writes=%d", sTrans.progress["worker-1"].ResubmittedInit[transResubKey], transWrites.Load())
	}
	// Reappearance of nil-ResubmitItem unfinished restores it to active.
	sTrans.progress["worker-1"].Observe(empty, nil, map[[2]string]bool{transNilKey: true}, now.Add(time.Duration(VanishedWorkloadGraceSec+2)*time.Second))
	if sTrans.progress["worker-1"].Finished[transNilKey] || sTrans.progress["worker-1"].VanishedAssumedFinished[transNilKey] {
		t.Fatalf("expected reappeared nil-ResubmitItem workload restored to active")
	}
}

func TestPass9EnvAndFlagContractsAndPorts(t *testing.T) {
	t.Setenv("NAMESPACE", "ambient-ns")
	t.Setenv("SCENARIO_DIR", "ambient-dir")
	t.Setenv("CLUSTER_SCRAPER_BIN", "ambient-bin")
	t.Setenv("CLEANUP", "true")
	t.Setenv("DRY_RUN", "1")
	t.Setenv("KUEUE_OPTIMIZER_HASH_SALT", "short")

	noEnv := DefaultTestrunnerOptionsWithEnv(nil)
	if noEnv.RootDir != "" || noEnv.ScenarioDir != filepath.Join("testscenarios", "demo") || noEnv.ScraperBin != "cluster-scraper" {
		t.Fatalf("DefaultTestrunnerOptionsWithEnv(nil) resolved paths/env: %+v", noEnv)
	}
	if noEnv.Namespace != schema.DefaultChamberNamespace || noEnv.Cleanup || noEnv.DryRun {
		t.Fatalf("DefaultTestrunnerOptionsWithEnv(nil) leaked ambient env: ns=%q cleanup=%v dryRun=%v", noEnv.Namespace, noEnv.Cleanup, noEnv.DryRun)
	}

	custom := map[string]string{
		"NAMESPACE":         "  custom-ns  ",
		"QUEUEING_MODE":     "   ",
		"QUEUEING_STRATEGY": " StrictFIFO ",
		"CLEANUP":           " YES ",
		"NO_CLEANUP":        "0",
		"DRY_RUN":           "   ",
	}
	withEnv := DefaultTestrunnerOptionsWithEnv(func(k string) (string, bool) {
		v, ok := custom[k]
		return v, ok
	})
	if withEnv.Namespace != "custom-ns" || withEnv.QueueingMode != "StrictFIFO" || !withEnv.Cleanup || withEnv.NoCleanup || withEnv.DryRun {
		t.Fatalf("DefaultTestrunnerOptionsWithEnv(custom) mismatch: ns=%q qm=%q cleanup=%v noCleanup=%v dryRun=%v",
			withEnv.Namespace, withEnv.QueueingMode, withEnv.Cleanup, withEnv.NoCleanup, withEnv.DryRun)
	}

	// ValidateTestrunnerFlagsWithOptions skips only ValidateHashSaltEnv when SkipHashSaltEnvCheck=true.
	scrapeDir := t.TempDir()
	saltOpts := DefaultTestrunnerOptionsWithEnv(nil)
	saltOpts.ScrapeOutputDir = scrapeDir
	saltOpts.ScrapeHashNames = true
	if err := ValidateTestrunnerFlags(saltOpts, false); err == nil {
		t.Fatalf("expected ValidateTestrunnerFlags to reject short KUEUE_OPTIMIZER_HASH_SALT")
	}
	if err := ValidateTestrunnerFlagsWithOptions(saltOpts, false, ValidateTestrunnerFlagsOptions{SkipHashSaltEnvCheck: true}); err != nil {
		t.Fatalf("expected SkipHashSaltEnvCheck=true to succeed, got %v", err)
	}
	saltOpts.ScrapeDictionaryFile = filepath.Join(scrapeDir, "dict.json")
	if err := ValidateTestrunnerFlagsWithOptions(saltOpts, false, ValidateTestrunnerFlagsOptions{SkipHashSaltEnvCheck: true}); err == nil {
		t.Fatalf("expected SkipHashSaltEnvCheck=true to still reject dictionary inside scrape output dir")
	}
	labelOpts := DefaultTestrunnerOptionsWithEnv(nil)
	labelOpts.ScrapeOutputDir = scrapeDir
	labelOpts.ScrapeHashAllLabels = true
	if err := ValidateTestrunnerFlagsWithOptions(labelOpts, false, ValidateTestrunnerFlagsOptions{SkipHashSaltEnvCheck: true}); err == nil {
		t.Fatalf("expected SkipHashSaltEnvCheck=true to still enforce scrape-hash-all-labels prerequisites")
	}

	// Port bounds validation (#14): Port=0 remains valid (default), out-of-range Port/PrometheusPort fail.
	okPort := DefaultTestrunnerOptionsWithEnv(nil)
	okPort.Port = 0
	if err := ValidateTestrunnerFlags(okPort, false); err != nil {
		t.Fatalf("expected Port=0 accepted as default, got %v", err)
	}
	for _, bad := range []int{-1, 65536} {
		o := DefaultTestrunnerOptionsWithEnv(nil)
		o.Port = bad
		if err := ValidateTestrunnerFlags(o, false); err == nil {
			t.Errorf("expected Port=%d rejected", bad)
		}
		if code := RunTestrunner(context.Background(), o, nil, nil); code != 2 {
			t.Errorf("RunTestrunner(Port=%d) exit = %d, want 2", bad, code)
		}
	}
	for _, bad := range []int{-1, 0, 65536} {
		p := bad
		o := DefaultTestrunnerOptionsWithEnv(nil)
		o.PrometheusPort = &p
		o.DryRun = true
		if err := ValidateTestrunnerFlags(o, false); err == nil {
			t.Errorf("expected PrometheusPort=%d rejected", bad)
		}
		if code := RunTestrunner(context.Background(), o, nil, nil); code != 2 {
			t.Errorf("RunTestrunner(PrometheusPort=%d, DryRun) exit = %d, want 2", bad, code)
		}
	}

	// Normalized chamber namespace in cleanup dry-run output.
	var cleanupOut bytes.Buffer
	co := DefaultTestrunnerOptionsWithEnv(nil)
	co.Cleanup = true
	co.DryRun = true
	co.Namespace = "   "
	if code := RunTestrunner(context.Background(), co, &cleanupOut, nil); code != 0 {
		t.Fatalf("RunTestrunner(cleanup dry-run) exit = %d", code)
	}
	if !strings.Contains(cleanupOut.String(), schema.DefaultChamberNamespace) {
		t.Fatalf("cleanup dry-run output = %q, want normalized %q", cleanupOut.String(), schema.DefaultChamberNamespace)
	}
}
