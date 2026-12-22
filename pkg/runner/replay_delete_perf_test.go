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
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
)

func newReplayTestManager(t *testing.T, handler http.HandlerFunc) *chamber.ChamberManager {
	t.Helper()
	client, _ := newMockChamberClient(t, handler)
	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "ns1",
		ChamberClient:    client,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	return mgr
}

func TestExecuteWorkflowDeletionUnsubmittedSkipsAllAPICalls(t *testing.T) {
	var hits atomic.Int32
	mgr := newReplayTestManager(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	})

	bundle := &ScenarioBundle{
		WorkloadNamespaces: []string{"ns1"},
		ScheduledWorkflows: []ScheduledWorkflow{{
			Seq:              1,
			Namespace:        "ns1",
			ObjectKind:       "Job",
			Name:             "job-unsub",
			IncarnationIndex: 0,
		}},
	}
	s := newSingleClusterReplayState(mgr, bundle, ReplayOptions{Speedup: 1})
	err := s.executeWorkflowDeletion(context.Background(), ScheduledWorkflowDeletion{
		Namespace:          "ns1",
		ObjectKind:         "Job",
		ManifestKind:       "Job",
		ManifestAPIVersion: "batch/v1",
		Name:               "job-unsub",
		AppliedName:        "job-unsub",
		IncarnationIndex:   0,
		DeleteReason:       "cancelled",
	}, 1.0)
	if err != nil {
		t.Fatalf("executeWorkflowDeletion: %v", err)
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("expected 0 API calls for unsubmitted workflow cancellation, got %d", got)
	}
	if s.evHeap.Len() != 0 {
		t.Fatalf("expected unsubmitted workflow removed from evHeap, got len=%d", s.evHeap.Len())
	}
}

func TestExecuteWorkflowDeletionAvoidsClusterWideStatus(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	mgr := newReplayTestManager(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.Method+" "+r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/namespaces/ns1/workloads":
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.WorkloadList{})
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/namespaces/ns1/jobs/job-1"):
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ns1/pods":
			_ = json.NewEncoder(w).Encode(&corev1.PodList{})
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	})

	s := newSingleClusterReplayState(mgr, &ScenarioBundle{WorkloadNamespaces: []string{"ns1"}}, ReplayOptions{Speedup: 1})
	err := s.executeWorkflowDeletion(context.Background(), ScheduledWorkflowDeletion{
		Namespace:          "ns1",
		ObjectKind:         "Job",
		ManifestKind:       "Job",
		ManifestAPIVersion: "batch/v1",
		Name:               "job-1",
		AppliedName:        "job-1",
		DeleteReason:       "cancelled",
	}, 2.0)
	if err != nil {
		t.Fatalf("executeWorkflowDeletion: %v", err)
	}
	wlListCalls := 0
	for _, p := range paths {
		if strings.Contains(p, "/clusterqueues") || strings.Contains(p, "/jobsets") || p == "GET /api/v1/pods" || p == "GET /apis/kueue.x-k8s.io/v1beta2/workloads" {
			t.Fatalf("unexpected cluster-wide request %q in %v", p, paths)
		}
		if p == "GET /apis/kueue.x-k8s.io/v1beta2/namespaces/ns1/workloads" {
			wlListCalls++
		}
	}
	if wlListCalls != 1 {
		t.Fatalf("expected exactly 1 namespace-scoped workload LIST, got %d (paths=%v)", wlListCalls, paths)
	}
}

func TestDeleteWorkflowAndChildrenLabelSelectorsAndParallelDeletes(t *testing.T) {
	t.Run("selectors and standalone pod skip", func(t *testing.T) {
		var mu sync.Mutex
		selectors := make(map[string]string)
		podListCount := 0
		client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			mu.Lock()
			if r.Method == http.MethodGet {
				selectors[r.URL.Path] = r.URL.Query().Get("labelSelector")
				if strings.HasSuffix(r.URL.Path, "/pods") {
					podListCount++
				}
			}
			mu.Unlock()
			switch {
			case r.Method == http.MethodDelete:
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
			case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/jobs"):
				_ = json.NewEncoder(w).Encode(&batchv1.JobList{})
			case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/replicasets"):
				_ = json.NewEncoder(w).Encode(&appsv1.ReplicaSetList{
					Items: []appsv1.ReplicaSet{{
						ObjectMeta: metav1.ObjectMeta{
							Name:      "dep-1-abc",
							Namespace: "ns1",
							Labels:    map[string]string{"pod-template-hash": "abc123"},
							OwnerReferences: []metav1.OwnerReference{{
								Kind: "Deployment",
								Name: "dep-1",
							}},
						},
					}},
				})
			case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods"):
				if r.URL.Query().Get("labelSelector") == "kueue.x-k8s.io/pod-group-name=pg-1" {
					_ = json.NewEncoder(w).Encode(&corev1.PodList{
						Items: []corev1.Pod{{
							ObjectMeta: metav1.ObjectMeta{
								Name:      "pg-1-member-0",
								Namespace: "ns1",
								Labels:    map[string]string{"kueue.x-k8s.io/pod-group-name": "pg-1"},
							},
						}},
					})
				} else {
					_ = json.NewEncoder(w).Encode(&corev1.PodList{})
				}
			default:
				_, _ = w.Write([]byte(`{}`))
			}
		})

		cases := []struct {
			delEv       ScheduledWorkflowDeletion
			wantJobSel  string
			wantPodSel  string
			wantPodList int
		}{
			{
				delEv:       ScheduledWorkflowDeletion{Namespace: "ns1", ObjectKind: "JobSet", ManifestKind: "JobSet", ManifestAPIVersion: "jobset.x-k8s.io/v1alpha2", AppliedName: "js-1"},
				wantJobSel:  "jobset.sigs.k8s.io/jobset-name=js-1",
				wantPodSel:  "jobset.sigs.k8s.io/jobset-name=js-1",
				wantPodList: 1,
			},
			{
				delEv:       ScheduledWorkflowDeletion{Namespace: "ns1", ObjectKind: "Job", ManifestKind: "Job", ManifestAPIVersion: "batch/v1", AppliedName: "j-1"},
				wantPodSel:  "batch.kubernetes.io/job-name=j-1",
				wantPodList: 1,
			},
			{
				delEv:       ScheduledWorkflowDeletion{Namespace: "ns1", ObjectKind: "LeaderWorkerSet", ManifestKind: "LeaderWorkerSet", ManifestAPIVersion: "leaderworkerset.x-k8s.io/v1", AppliedName: "lws-1"},
				wantPodSel:  "leaderworkerset.sigs.k8s.io/name=lws-1",
				wantPodList: 1,
			},
			{
				delEv:       ScheduledWorkflowDeletion{Namespace: "ns1", ObjectKind: "RayCluster", ManifestKind: "RayCluster", ManifestAPIVersion: "ray.io/v1", AppliedName: "rc-1"},
				wantPodSel:  "ray.io/cluster=rc-1",
				wantPodList: 1,
			},
			{
				delEv:       ScheduledWorkflowDeletion{Namespace: "ns1", ObjectKind: "PodGroup", ManifestKind: "Pod", ManifestAPIVersion: "v1", AppliedName: "pg-1"},
				wantPodSel:  "kueue.x-k8s.io/pod-group-name=pg-1",
				wantPodList: 1,
			},
			{
				delEv:       ScheduledWorkflowDeletion{Namespace: "ns1", ObjectKind: "Deployment", ManifestKind: "Deployment", ManifestAPIVersion: "apps/v1", AppliedName: "dep-1"},
				wantPodSel:  "pod-template-hash=abc123",
				wantPodList: 1,
			},
			{
				delEv:       ScheduledWorkflowDeletion{Namespace: "ns1", ObjectKind: "Pod", ManifestKind: "Pod", ManifestAPIVersion: "v1", AppliedName: "standalone-p"},
				wantPodList: 0,
			},
		}

		for _, tc := range cases {
			mu.Lock()
			selectors = make(map[string]string)
			podListCount = 0
			mu.Unlock()

			if err := DeleteWorkflowAndChildren(context.Background(), client, tc.delEv, false); err != nil {
				t.Fatalf("DeleteWorkflowAndChildren(%s): %v", tc.delEv.ObjectKind, err)
			}
			if podListCount != tc.wantPodList {
				t.Errorf("%s pod list count = %d, want %d", tc.delEv.ObjectKind, podListCount, tc.wantPodList)
			}
			if tc.wantJobSel != "" && selectors["/apis/batch/v1/namespaces/ns1/jobs"] != tc.wantJobSel {
				t.Errorf("%s job labelSelector = %q, want %q", tc.delEv.ObjectKind, selectors["/apis/batch/v1/namespaces/ns1/jobs"], tc.wantJobSel)
			}
			if tc.wantPodList > 0 && selectors["/api/v1/namespaces/ns1/pods"] != tc.wantPodSel {
				t.Errorf("%s pod labelSelector = %q, want %q", tc.delEv.ObjectKind, selectors["/api/v1/namespaces/ns1/pods"], tc.wantPodSel)
			}
		}
	})

	t.Run("owned pods deleted in parallel", func(t *testing.T) {
		var inFlight, peak atomic.Int32
		pods := make([]corev1.Pod, 0, 8)
		for i := range 8 {
			pods = append(pods, corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("p-%d", i),
					Namespace: "ns1",
					Labels:    map[string]string{"batch.kubernetes.io/job-name": "j-par"},
				},
			})
		}
		client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods"):
				_ = json.NewEncoder(w).Encode(&corev1.PodList{Items: pods})
			case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/pods/"):
				cur := inFlight.Add(1)
				for {
					prev := peak.Load()
					if cur <= prev || peak.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(40 * time.Millisecond)
				inFlight.Add(-1)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
			case r.Method == http.MethodDelete:
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
			default:
				_, _ = w.Write([]byte(`{}`))
			}
		})

		err := DeleteWorkflowAndChildren(context.Background(), client, ScheduledWorkflowDeletion{
			Namespace:          "ns1",
			ObjectKind:         "Job",
			ManifestKind:       "Job",
			ManifestAPIVersion: "batch/v1",
			AppliedName:        "j-par",
		}, false)
		if err != nil {
			t.Fatalf("DeleteWorkflowAndChildren: %v", err)
		}
		if got := peak.Load(); got < 2 {
			t.Fatalf("expected parallel pod deletes (peak >= 2), got %d", got)
		}
	})
}

func TestExecuteWorkflowDeletionBatchRunsIndependentDeletesInParallel(t *testing.T) {
	var wlLists atomic.Int32
	var inFlight, peak atomic.Int32
	mgr := newReplayTestManager(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/namespaces/ns1/workloads":
			wlLists.Add(1)
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.WorkloadList{})
		case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/jobs/"):
			cur := inFlight.Add(1)
			for {
				prev := peak.Load()
				if cur <= prev || peak.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(40 * time.Millisecond)
			inFlight.Add(-1)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ns1/pods":
			_ = json.NewEncoder(w).Encode(&corev1.PodList{})
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	})

	s := newSingleClusterReplayState(mgr, &ScenarioBundle{WorkloadNamespaces: []string{"ns1"}}, ReplayOptions{Speedup: 1})
	batch := make([]ScheduledWorkflowDeletion, 0, 4)
	for i := range 4 {
		name := fmt.Sprintf("job-%d", i)
		batch = append(batch, ScheduledWorkflowDeletion{
			Namespace:          "ns1",
			ObjectKind:         "Job",
			ManifestKind:       "Job",
			ManifestAPIVersion: "batch/v1",
			Name:               name,
			AppliedName:        name,
			DeleteReason:       "cancelled",
		})
	}
	if err := s.executeWorkflowDeletionBatch(context.Background(), batch, 1.0); err != nil {
		t.Fatalf("executeWorkflowDeletionBatch: %v", err)
	}
	if got := wlLists.Load(); got != 1 {
		t.Fatalf("expected 1 namespace workload LIST for 4 deletions in ns1, got %d", got)
	}
	if got := peak.Load(); got < 2 {
		t.Fatalf("expected parallel workflow deletions (peak >= 2), got %d", got)
	}
}

func TestDeleteWorkflowAndChildrenPodGroupAnnotationOnlyFallback(t *testing.T) {
	var mu sync.Mutex
	var podListSelectors []string
	var deletedPods []string

	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods"):
			sel := r.URL.Query().Get("labelSelector")
			mu.Lock()
			podListSelectors = append(podListSelectors, sel)
			mu.Unlock()
			if sel != "" {
				// Return empty for label-filtered LIST so fallback unfiltered LIST is triggered.
				_ = json.NewEncoder(w).Encode(&corev1.PodList{})
				return
			}
			_ = json.NewEncoder(w).Encode(&corev1.PodList{
				Items: []corev1.Pod{
					{
						ObjectMeta: metav1.ObjectMeta{
							Name:        "pg-annot-member-0",
							Namespace:   "ns1",
							Annotations: map[string]string{"kueue.x-k8s.io/pod-group-name": "pg-annot"},
						},
					},
					{
						ObjectMeta: metav1.ObjectMeta{
							Name:        "other-pod",
							Namespace:   "ns1",
							Annotations: map[string]string{"kueue.x-k8s.io/pod-group-name": "pg-other"},
						},
					},
				},
			})
		case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/pods/"):
			name := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			mu.Lock()
			deletedPods = append(deletedPods, name)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		case r.Method == http.MethodDelete:
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	})

	err := DeleteWorkflowAndChildren(context.Background(), client, ScheduledWorkflowDeletion{
		Namespace:          "ns1",
		ObjectKind:         "PodGroup",
		ManifestKind:       "Pod",
		ManifestAPIVersion: "v1",
		AppliedName:        "pg-annot",
	}, false)
	if err != nil {
		t.Fatalf("DeleteWorkflowAndChildren: %v", err)
	}
	if len(podListSelectors) != 2 || podListSelectors[0] != "kueue.x-k8s.io/pod-group-name=pg-annot" || podListSelectors[1] != "" {
		t.Fatalf("podListSelectors = %v, want [kueue.x-k8s.io/pod-group-name=pg-annot \"\"]", podListSelectors)
	}
	wantDeleted := []string{"pg-annot", "pg-annot-member-0"}
	if len(deletedPods) != len(wantDeleted) {
		t.Fatalf("deletedPods = %v, want containing %v", deletedPods, wantDeleted)
	}
	deletedSet := make(map[string]bool)
	for _, p := range deletedPods {
		deletedSet[p] = true
	}
	for _, want := range wantDeleted {
		if !deletedSet[want] {
			t.Fatalf("expected deletedPods %v to include %q", deletedPods, want)
		}
	}
	if deletedSet["other-pod"] {
		t.Fatalf("unexpected deletion of unrelated pod in %v", deletedPods)
	}
}

func TestPopDueDeletionBurstBatchesDistinctPodGroupMembers(t *testing.T) {
	mgr := newReplayTestManager(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	})
	s := newSingleClusterReplayState(mgr, &ScenarioBundle{WorkloadNamespaces: []string{"ns1"}}, ReplayOptions{Speedup: 1})
	logical := OwnerKey{Namespace: "ns1", Kind: "PodGroup", Name: "pg-1", IncarnationIndex: 0}
	m1 := OwnerKey{Namespace: "ns1", Kind: "Pod", Name: "pg-1-m1", IncarnationIndex: 0}
	m2 := OwnerKey{Namespace: "ns1", Kind: "Pod", Name: "pg-1-m2", IncarnationIndex: 0}
	s.pgLogicalByMemberInc[m1] = logical
	s.pgLogicalByMemberInc[m2] = logical

	d1 := ScheduledWorkflowDeletion{Seq: 1, Namespace: "ns1", ObjectKind: "Pod", ManifestKind: "Pod", Name: "pg-1-m1", AppliedName: "pg-1-m1", TargetWallOffsetSec: -1.0, DeleteReason: "cancelled"}
	d2 := ScheduledWorkflowDeletion{Seq: 2, Namespace: "ns1", ObjectKind: "Pod", ManifestKind: "Pod", Name: "pg-1-m2", AppliedName: "pg-1-m2", TargetWallOffsetSec: -1.0, DeleteReason: "cancelled"}
	dWhole := ScheduledWorkflowDeletion{Seq: 3, Namespace: "ns1", ObjectKind: "PodGroup", ManifestKind: "Pod", Name: "pg-1", AppliedName: "pg-1", TargetWallOffsetSec: -1.0, DeleteReason: "cancelled"}

	s.delHeap.PushItem(d1)
	s.delHeap.PushItem(d2)
	s.delHeap.PushItem(dWhole)

	batch := s.popDueDeletionBurst(0, 0, true, -1, nil)
	if len(batch) != 2 {
		t.Fatalf("expected 2 distinct member deletions in burst (whole PodGroup excluded), got %d: %+v", len(batch), batch)
	}
	if s.delHeap.Len() != 1 || s.delHeap.Peek().AppliedName != "pg-1" {
		t.Fatalf("expected whole PodGroup deletion to remain in delHeap, got %+v", s.delHeap.Items())
	}
}

func TestRecordNamespaceWLProgressClearsVanishedAssumedFinishedOnLiveWorkload(t *testing.T) {
	mgr := newReplayTestManager(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/workloads"):
			list := &kueuev1beta2.WorkloadList{
				Items: []kueuev1beta2.Workload{
					{
						ObjectMeta: metav1.ObjectMeta{
							Name:      "job-live-wl",
							Namespace: "ns1",
							OwnerReferences: []metav1.OwnerReference{
								{Kind: "Job", Name: "job-live"},
							},
						},
						Status: kueuev1beta2.WorkloadStatus{
							Conditions: []metav1.Condition{
								{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue},
							},
						},
					},
				},
			}
			_ = json.NewEncoder(w).Encode(list)
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/pods"):
			_, _ = w.Write([]byte(`{"kind":"PodList","items":[]}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	})
	s := newSingleClusterReplayState(mgr, &ScenarioBundle{WorkloadNamespaces: []string{"ns1"}}, ReplayOptions{Speedup: 1})
	wlKey := [2]string{"ns1", "job-live-wl"}
	s.everSeenSchedWLKeys[wlKey] = true
	s.everFinishedSchedWLs[wlKey] = true
	s.vanishedAssumedFin[wlKey] = true

	delEv := ScheduledWorkflowDeletion{
		Seq:                1,
		Namespace:          "ns1",
		ObjectKind:         "Job",
		ManifestKind:       "Job",
		ManifestAPIVersion: "batch/v1",
		Name:               "job-live",
		AppliedName:        "job-live",
		DeleteReason:       "cancelled",
	}
	if err := s.executeWorkflowDeletion(context.Background(), delEv, 1.0); err != nil {
		t.Fatalf("executeWorkflowDeletion: %v", err)
	}
	if s.vanishedAssumedFin[wlKey] {
		t.Errorf("expected vanishedAssumedFin cleared for live workload %v", wlKey)
	}
	if s.everFinishedSchedWLs[wlKey] {
		t.Errorf("expected everFinishedSchedWLs cleared for live workload %v", wlKey)
	}
	if s.cancelledWorkflowCount != 1 {
		t.Errorf("cancelledWorkflowCount = %d, want 1", s.cancelledWorkflowCount)
	}
	if !s.cancelledSchedWLKeys[wlKey] {
		t.Errorf("expected cancelledSchedWLKeys[%v] = true", wlKey)
	}
}

func TestPopDueDeletionBurstBatchesSyntheticT0DeletionsWithEmptyAppliedName(t *testing.T) {
	mgr := newReplayTestManager(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	})

	// Subcase 1: empty AppliedName and empty Name with distinct InitialWorkloadName -> batched together.
	s1 := newSingleClusterReplayState(mgr, &ScenarioBundle{WorkloadNamespaces: []string{"ns1"}}, ReplayOptions{Speedup: 1})
	s1.delHeap.PushItem(ScheduledWorkflowDeletion{Seq: 1, Namespace: "ns1", InitialWorkloadName: "t0-wl-a", TargetWallOffsetSec: -1.0})
	s1.delHeap.PushItem(ScheduledWorkflowDeletion{Seq: 2, Namespace: "ns1", InitialWorkloadName: "t0-wl-b", TargetWallOffsetSec: -1.0})
	batch1 := s1.popDueDeletionBurst(0, 0, true, -1, nil)
	if len(batch1) != 2 {
		t.Fatalf("empty Name/AppliedName: expected 2 batched t0 deletions, got %d: %+v", len(batch1), batch1)
	}

	// Subcase 2: empty AppliedName with distinct Name and distinct InitialWorkloadName -> batched together.
	s2 := newSingleClusterReplayState(mgr, &ScenarioBundle{WorkloadNamespaces: []string{"ns1"}}, ReplayOptions{Speedup: 1})
	s2.delHeap.PushItem(ScheduledWorkflowDeletion{Seq: 1, Namespace: "ns1", Name: "t0-a", InitialWorkloadName: "t0-wl-a", TargetWallOffsetSec: -1.0})
	s2.delHeap.PushItem(ScheduledWorkflowDeletion{Seq: 2, Namespace: "ns1", Name: "t0-b", InitialWorkloadName: "t0-wl-b", TargetWallOffsetSec: -1.0})
	batch2 := s2.popDueDeletionBurst(0, 0, true, -1, nil)
	if len(batch2) != 2 {
		t.Fatalf("distinct Name/empty AppliedName: expected 2 batched t0 deletions, got %d: %+v", len(batch2), batch2)
	}

	// Subcase 3: same InitialWorkloadName -> serialized.
	s3 := newSingleClusterReplayState(mgr, &ScenarioBundle{WorkloadNamespaces: []string{"ns1"}}, ReplayOptions{Speedup: 1})
	s3.delHeap.PushItem(ScheduledWorkflowDeletion{Seq: 1, Namespace: "ns1", InitialWorkloadName: "t0-wl-same", TargetWallOffsetSec: -1.0})
	s3.delHeap.PushItem(ScheduledWorkflowDeletion{Seq: 2, Namespace: "ns1", InitialWorkloadName: "t0-wl-same", TargetWallOffsetSec: -1.0})
	batch3 := s3.popDueDeletionBurst(0, 0, true, -1, nil)
	if len(batch3) != 1 || s3.delHeap.Len() != 1 {
		t.Fatalf("same InitialWorkloadName: expected 1 batched and 1 remaining, got batch=%d rem=%d", len(batch3), s3.delHeap.Len())
	}
}
