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

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

func TestResolvePodDeploymentOwnerModes(t *testing.T) {
	t0 := time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC)
	rsGR := schema.GroupResource{Group: "apps", Resource: "replicasets"}

	type modeExpect struct {
		wantDep       string
		wantUID       string
		wantNegPod    bool
		wantNegRS     bool
		wantRSGetCall int
	}

	tests := []struct {
		name           string
		pod            *corev1.Pod
		objects        []runtime.Object
		rsReactor      func(k8stesting.Action) (bool, runtime.Object, error)
		setup          func(*Scraper)
		jobUID         string
		ensureExpect   modeExpect
		workloadExpect modeExpect
	}{
		{
			name: "pod with ReplicaSet owner resolves Deployment via RS GET",
			pod: testPod("ai-lab", "web-rs-1-abcde",
				withPodOwner("apps/v1", "ReplicaSet", "web-rs-1", true),
			),
			objects: []runtime.Object{
				testReplicaSet("ai-lab", "web-rs-1", "web", "dep-uid-1"),
			},
			ensureExpect: modeExpect{
				wantDep:       "web",
				wantUID:       "dep-uid-1",
				wantRSGetCall: 1,
			},
			workloadExpect: modeExpect{
				wantDep:       "web",
				wantUID:       "dep-uid-1",
				wantRSGetCall: 1,
			},
		},
		{
			name: "pod with direct Deployment owner resolves without RS GET",
			pod: testPod("ai-lab", "direct-pod-0",
				withPodOwner("apps/v1", "Deployment", "direct-dep", true, "direct-uid"),
			),
			ensureExpect: modeExpect{
				wantDep:       "direct-dep",
				wantUID:       "direct-uid",
				wantRSGetCall: 0,
			},
			workloadExpect: modeExpect{
				wantDep:       "direct-dep",
				wantUID:       "direct-uid",
				wantRSGetCall: 0,
			},
		},
		{
			name: "standalone pod without owner caches negatively only in workload mode",
			pod:  testPod("ai-lab", "standalone-pod-0"),
			ensureExpect: modeExpect{
				wantDep:       "",
				wantUID:       "",
				wantNegPod:    false,
				wantRSGetCall: 0,
			},
			workloadExpect: modeExpect{
				wantDep:       "",
				wantUID:       "",
				wantNegPod:    true,
				wantRSGetCall: 0,
			},
		},
		{
			name: "cached podToDeployment hit avoids RS GET and backfills jobUID",
			pod: testPod("ai-lab", "cached-pod-0",
				withPodOwner("apps/v1", "ReplicaSet", "cached-rs", true),
			),
			setup: func(s *Scraper) {
				s.mu.Lock()
				s.podToDeployment["ai-lab/cached-pod-0"] = "cached-dep"
				s.mu.Unlock()
			},
			jobUID: "wl-job-uid-1",
			ensureExpect: modeExpect{
				wantDep:       "cached-dep",
				wantUID:       "",
				wantRSGetCall: 0,
			},
			workloadExpect: modeExpect{
				wantDep:       "cached-dep",
				wantUID:       "wl-job-uid-1",
				wantRSGetCall: 0,
			},
		},
		{
			name: "RS GET returning ownerless ReplicaSet caches negatively in both modes",
			pod: testPod("ai-lab", "rs-only-pod-0",
				withPodOwner("apps/v1", "ReplicaSet", "standalone-rs", true),
			),
			objects: []runtime.Object{
				&appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "standalone-rs", Namespace: "ai-lab"}},
			},
			ensureExpect: modeExpect{
				wantNegPod:    true,
				wantNegRS:     true,
				wantRSGetCall: 1,
			},
			workloadExpect: modeExpect{
				wantNegPod:    true,
				wantNegRS:     true,
				wantRSGetCall: 1,
			},
		},
		{
			name: "RS GET returning Forbidden caches negatively in both modes",
			pod: testPod("ai-lab", "forbidden-pod-0",
				withPodOwner("apps/v1", "ReplicaSet", "forbidden-rs", true),
			),
			rsReactor: func(action k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewForbidden(rsGR, "forbidden-rs", errors.New("rbac denied"))
			},
			ensureExpect: modeExpect{
				wantNegPod:    true,
				wantNegRS:     true,
				wantRSGetCall: 1,
			},
			workloadExpect: modeExpect{
				wantNegPod:    true,
				wantNegRS:     true,
				wantRSGetCall: 1,
			},
		},
		{
			name: "RS GET returning NotFound without tracked Deployment does not negatively cache",
			pod: testPod("ai-lab", "gone-pod-0",
				withPodOwner("apps/v1", "ReplicaSet", "gone-rs", true),
			),
			ensureExpect: modeExpect{
				wantNegPod:    false,
				wantNegRS:     false,
				wantRSGetCall: 1,
			},
			workloadExpect: modeExpect{
				wantNegPod:    false,
				wantNegRS:     false,
				wantRSGetCall: 1,
			},
		},
		{
			name: "RS GET NotFound falls back to pod-template-hash for tracked Deployment",
			pod: testPod("ai-lab", "api-7f8b9c-aaaaa",
				withPodLabels(map[string]string{"pod-template-hash": "7f8b9c"}),
				withPodOwner("apps/v1", "ReplicaSet", "api-7f8b9c", true),
			),
			setup: func(s *Scraper) {
				s.handleDeploymentWatchEventAt(watch.Added,
					testDeployment("ai-lab", "api", "lq-main", 1, withDeployUID("api-uid-1"), withDeployCreated(t0)),
					t0,
				)
			},
			ensureExpect: modeExpect{
				wantDep:       "api",
				wantUID:       "api-uid-1",
				wantRSGetCall: 1,
			},
			workloadExpect: modeExpect{
				wantDep:       "api",
				wantUID:       "api-uid-1",
				wantRSGetCall: 1,
			},
		},
		{
			name: "pod-template-hash fallback rejects conflicting jobUID vs activeDeploymentUID",
			pod: testPod("ai-lab", "api-7f8b9c-bbbbb",
				withPodLabels(map[string]string{"pod-template-hash": "7f8b9c"}),
				withPodOwner("apps/v1", "ReplicaSet", "api-7f8b9c", true),
			),
			setup: func(s *Scraper) {
				s.handleDeploymentWatchEventAt(watch.Added,
					testDeployment("ai-lab", "api", "lq-main", 1, withDeployUID("api-uid-active"), withDeployCreated(t0)),
					t0,
				)
			},
			jobUID: "api-uid-stale",
			ensureExpect: modeExpect{
				// ensurePodDeploymentOwnership passes empty jobUID, so active tracked Deployment still matches.
				wantDep:       "api",
				wantUID:       "api-uid-active",
				wantRSGetCall: 1,
			},
			workloadExpect: modeExpect{
				// Workload mode passes conflicting jobUID -> fallback is rejected and not negatively cached.
				wantDep:       "",
				wantUID:       "",
				wantNegPod:    false,
				wantNegRS:     false,
				wantRSGetCall: 1,
			},
		},
		{
			name: "pod-template-hash fallback rejects deleted jobUID",
			pod: testPod("ai-lab", "api-7f8b9c-ccccc",
				withPodLabels(map[string]string{"pod-template-hash": "7f8b9c"}),
				withPodOwner("apps/v1", "ReplicaSet", "api-7f8b9c", true),
			),
			setup: func(s *Scraper) {
				s.handleDeploymentWatchEventAt(watch.Added,
					testDeployment("ai-lab", "api", "lq-main", 1, withDeployUID("api-uid-2"), withDeployCreated(t0)),
					t0,
				)
				s.mu.Lock()
				s.deletedDeploymentUIDs["api-uid-deleted"] = "ai-lab/api"
				s.mu.Unlock()
			},
			jobUID: "api-uid-deleted",
			ensureExpect: modeExpect{
				wantDep:       "api",
				wantUID:       "api-uid-2",
				wantRSGetCall: 1,
			},
			workloadExpect: modeExpect{
				wantDep:       "",
				wantUID:       "",
				wantNegPod:    false,
				wantNegRS:     false,
				wantRSGetCall: 1,
			},
		},
		{
			name: "RS GET returning transient 500 error does not poison negative cache",
			pod: testPod("ai-lab", "err-pod-0",
				withPodOwner("apps/v1", "ReplicaSet", "err-rs", true),
			),
			rsReactor: func(action k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewInternalError(errors.New("apiserver busy"))
			},
			ensureExpect: modeExpect{
				wantNegPod:    false,
				wantNegRS:     false,
				wantRSGetCall: 1,
			},
			workloadExpect: modeExpect{
				wantNegPod:    false,
				wantNegRS:     false,
				wantRSGetCall: 1,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			runMode := func(t *testing.T, workloadMode bool, exp modeExpect) {
				t.Helper()
				kubeClient := kubefake.NewSimpleClientset(tc.objects...)
				var rsGetCalls int
				kubeClient.PrependReactor("get", "replicasets", func(action k8stesting.Action) (bool, runtime.Object, error) {
					rsGetCalls++
					if tc.rsReactor != nil {
						return tc.rsReactor(action)
					}
					return false, nil, nil
				})
				s := newTestScraper(t, Config{}, kubeClient, nil, nil)
				if tc.setup != nil {
					tc.setup(s)
				}

				podKey := tc.pod.Namespace + "/" + tc.pod.Name
				var rsOwner string
				for _, ref := range tc.pod.OwnerReferences {
					if ref.Kind == "ReplicaSet" {
						rsOwner = ref.Name
					}
				}

				var gotDep, gotUID string
				if workloadMode {
					gotDep, gotUID = s.resolvePodDeploymentOwnerFromPod(context.Background(), tc.pod, podDeploymentOwnerLookup{
						jobUID:                  tc.jobUID,
						negativeCacheStandalone: true,
					})
				} else {
					s.ensurePodDeploymentOwnership(context.Background(), tc.pod)
					s.mu.Lock()
					gotDep = s.podToDeployment[podKey]
					gotUID = s.podToDeploymentUID[podKey]
					s.mu.Unlock()
				}

				if gotDep != exp.wantDep || gotUID != exp.wantUID {
					t.Errorf("resolved = (%q, %q), want (%q, %q)", gotDep, gotUID, exp.wantDep, exp.wantUID)
				}
				if rsGetCalls != exp.wantRSGetCall {
					t.Errorf("ReplicaSets.Get calls = %d, want %d", rsGetCalls, exp.wantRSGetCall)
				}
				s.mu.Lock()
				gotNegPod := s.nonDeploymentPods[podKey]
				var gotNegRS bool
				if rsOwner != "" {
					gotNegRS = s.nonDeploymentReplicaSets[tc.pod.Namespace+"/"+rsOwner]
				}
				_, badEmptyRSKey := s.nonDeploymentReplicaSets[tc.pod.Namespace+"/"]
				_, badEmptyPodRS := s.replicaSetToPods[tc.pod.Namespace+"/"]
				s.mu.Unlock()

				if gotNegPod != exp.wantNegPod {
					t.Errorf("nonDeploymentPods[%q] = %v, want %v", podKey, gotNegPod, exp.wantNegPod)
				}
				if rsOwner != "" && gotNegRS != exp.wantNegRS {
					t.Errorf("nonDeploymentReplicaSets[%q] = %v, want %v", tc.pod.Namespace+"/"+rsOwner, gotNegRS, exp.wantNegRS)
				}
				if badEmptyRSKey || badEmptyPodRS {
					t.Errorf("empty rsOwner key written into RS maps: neg=%v pods=%v", badEmptyRSKey, badEmptyPodRS)
				}
			}

			t.Run("ensurePodDeploymentOwnership", func(t *testing.T) {
				runMode(t, false, tc.ensureExpect)
			})
			t.Run("workload_lookup_mode", func(t *testing.T) {
				runMode(t, true, tc.workloadExpect)
			})
		})
	}
}

func TestResolvePodDeploymentOwnerTimeoutWithParentDeadline(t *testing.T) {
	pod := testPod("ai-lab", "stalled-pod-0",
		withPodOwner("apps/v1", "ReplicaSet", "stalled-rs", true),
	)
	podJSON, err := json.Marshal(pod)
	if err != nil {
		t.Fatalf("marshal pod: %v", err)
	}

	newStallingClient := func(t *testing.T) (kubernetes.Interface, *atomic.Int32) {
		t.Helper()
		var rsGets atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.Path, "/pods/") {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(podJSON)
				return
			}
			if strings.Contains(r.URL.Path, "/replicasets/") {
				rsGets.Add(1)
				select {
				case <-r.Context().Done():
					return
				case <-time.After(4 * time.Second):
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(`{"apiVersion":"apps/v1","kind":"ReplicaSet","metadata":{"name":"stalled-rs","namespace":"ai-lab"}}`))
					return
				}
			}
			http.NotFound(w, r)
		}))
		t.Cleanup(srv.Close)

		client, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
		if err != nil {
			t.Fatalf("kubernetes.NewForConfig: %v", err)
		}
		return client, &rsGets
	}

	t.Run("ensurePodDeploymentOwnership enforces 2s timeout despite 60s parent deadline", func(t *testing.T) {
		t.Parallel()
		client, rsGets := newStallingClient(t)
		s := newTestScraper(t, Config{}, client, nil, nil)

		parentCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()

		start := time.Now()
		s.ensurePodDeploymentOwnership(parentCtx, pod)
		elapsed := time.Since(start)

		if elapsed < 1800*time.Millisecond || elapsed >= 3*time.Second {
			t.Fatalf("expected 2s inner timeout to abort stalled RS GET, elapsed=%v", elapsed)
		}
		if parentCtx.Err() != nil {
			t.Fatalf("expected parent 60s context to remain live, got %v", parentCtx.Err())
		}
		if got := rsGets.Load(); got != 1 {
			t.Fatalf("expected 1 ReplicaSets.Get request, got %d", got)
		}
		s.mu.Lock()
		negPod := s.nonDeploymentPods["ai-lab/"+pod.Name]
		negRS := s.nonDeploymentReplicaSets["ai-lab/stalled-rs"]
		s.mu.Unlock()
		if negPod || negRS {
			t.Errorf("timeout must not poison negative cache: negPod=%v negRS=%v", negPod, negRS)
		}
	})

	t.Run("resolveDeploymentOwnerForPodWorkload live fallback enforces 2s timeout under 60s runCtx", func(t *testing.T) {
		t.Parallel()
		client, rsGets := newStallingClient(t)
		s := newTestScraper(t, Config{}, client, nil, nil)

		parentCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		s.mu.Lock()
		s.runCtx = parentCtx
		s.mu.Unlock()

		start := time.Now()
		dep, uid := s.resolveDeploymentOwnerForPodWorkload("ai-lab", pod.Name, nil)
		elapsed := time.Since(start)

		if dep != "" || uid != "" {
			t.Fatalf("expected empty owner on stalled RS GET, got (%q, %q)", dep, uid)
		}
		if elapsed < 1800*time.Millisecond || elapsed >= 3*time.Second {
			t.Fatalf("expected 2s timeout across Pod+RS live lookup, elapsed=%v", elapsed)
		}
		if parentCtx.Err() != nil {
			t.Fatalf("expected parent 60s runCtx to remain live, got %v", parentCtx.Err())
		}
		if got := rsGets.Load(); got != 1 {
			t.Fatalf("expected 1 ReplicaSets.Get request, got %d", got)
		}
		s.mu.Lock()
		negPod := s.nonDeploymentPods["ai-lab/"+pod.Name]
		negRS := s.nonDeploymentReplicaSets["ai-lab/stalled-rs"]
		s.mu.Unlock()
		if negPod || negRS {
			t.Errorf("timeout must not poison negative cache: negPod=%v negRS=%v", negPod, negRS)
		}
	})

	t.Run("resolvePodDeploymentOwnerFromPod respects tighter parent deadline", func(t *testing.T) {
		t.Parallel()
		client, rsGets := newStallingClient(t)
		s := newTestScraper(t, Config{}, client, nil, nil)

		shortCtx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		defer cancel()

		start := time.Now()
		dep, uid := s.resolvePodDeploymentOwnerFromPod(shortCtx, pod, podDeploymentOwnerLookup{
			negativeCacheStandalone: true,
		})
		elapsed := time.Since(start)

		if dep != "" || uid != "" {
			t.Fatalf("expected empty owner on short parent deadline, got (%q, %q)", dep, uid)
		}
		if elapsed >= 1500*time.Millisecond {
			t.Fatalf("expected shorter 250ms parent deadline to win over 2s cap, elapsed=%v", elapsed)
		}
		if shortCtx.Err() == nil {
			t.Fatalf("expected short parent context to have expired")
		}
		if got := rsGets.Load(); got != 1 {
			t.Fatalf("expected 1 ReplicaSets.Get request, got %d", got)
		}
	})
}

func TestDeleteGroupWorkloadStateDeterministicOwnerSelection(t *testing.T) {
	const ownerKey = "Deployment/ai-lab/infer"

	for iter := 0; iter < 50; iter++ {
		s := newTestScraper(t, Config{}, nil, nil, nil)
		s.mu.Lock()
		s.deploymentWlStates[ownerKey] = map[string]WorkloadState{
			"wl-active":  WorkloadStateAdmitted,
			"wl-zeta":    WorkloadStateAdmitted,
			"wl-gamma":   WorkloadStateNotAdmitted,
			"wl-alpha":   WorkloadStateAdmitted,
			"wl-delta":   WorkloadStateNotAdmitted,
			"wl-epsilon": WorkloadStateAdmissionInProgress,
		}
		s.ownerToWorkload[ownerKey] = "wl-active"
		s.ownerMultiKueue[ownerKey] = workflowLinkMeta{assignedClusterName: "worker-01"}

		s.deleteGroupWorkloadStateLocked(s.deploymentWlStates, ownerKey, "wl-active", true)
		got := s.ownerToWorkload[ownerKey]
		s.mu.Unlock()

		if got != "wl-alpha" {
			t.Fatalf("iter %d: ownerToWorkload[%q] = %q, want deterministic lexicographically smallest %q", iter, ownerKey, got, "wl-alpha")
		}
	}

	// Deleting the final remaining workload cleans up ownerToWorkload and ownerMultiKueue.
	s := newTestScraper(t, Config{}, nil, nil, nil)
	s.mu.Lock()
	s.deploymentWlStates[ownerKey] = map[string]WorkloadState{"wl-only": WorkloadStateAdmitted}
	s.ownerToWorkload[ownerKey] = "wl-only"
	s.ownerMultiKueue[ownerKey] = workflowLinkMeta{assignedClusterName: "worker-01"}
	s.deleteGroupWorkloadStateLocked(s.deploymentWlStates, ownerKey, "wl-only", true)
	_, hasOwnerWl := s.ownerToWorkload[ownerKey]
	_, hasMK := s.ownerMultiKueue[ownerKey]
	s.mu.Unlock()
	if hasOwnerWl || hasMK {
		t.Fatalf("expected empty group to clear ownerToWorkload (%v) and ownerMultiKueue (%v)", hasOwnerWl, hasMK)
	}
}
