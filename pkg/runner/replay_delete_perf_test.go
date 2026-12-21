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
				_ = json.NewEncoder(w).Encode(&corev1.PodList{})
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
