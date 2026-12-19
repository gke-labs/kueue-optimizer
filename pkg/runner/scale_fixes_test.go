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
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

func TestScaleTimeouts(t *testing.T) {
	if got := InitialDeploymentBootstrapTimeout(0); got != 120*time.Second {
		t.Errorf("InitialDeploymentBootstrapTimeout(0) = %v, want 120s", got)
	}
	if got := InitialDeploymentBootstrapTimeout(100); got != 120*time.Second {
		t.Errorf("InitialDeploymentBootstrapTimeout(100) = %v, want 120s", got)
	}
	// 3454 replicas => 30s + 172.7s = 202.7s > 120s
	if got := InitialDeploymentBootstrapTimeout(3454); got != 30*time.Second+3454*50*time.Millisecond {
		t.Errorf("InitialDeploymentBootstrapTimeout(3454) = %v, want %v", got, 30*time.Second+3454*50*time.Millisecond)
	}
	if got := InitialPodsRunningTimeout(10); got != 120*time.Second {
		t.Errorf("InitialPodsRunningTimeout(10) = %v, want 120s", got)
	}
	if got := InitialPodsRunningTimeout(3454); got != 60*time.Second+3454*50*time.Millisecond {
		t.Errorf("InitialPodsRunningTimeout(3454) = %v, want %v", got, 60*time.Second+3454*50*time.Millisecond)
	}
	if got := k8sclient.ScaleQueueReadinessTimeout(60*time.Second, 3715); got != 60*time.Second+3715*50*time.Millisecond {
		t.Errorf("ScaleQueueReadinessTimeout(60s, 3715) = %v, want %v", got, 60*time.Second+3715*50*time.Millisecond)
	}
	if got := k8sclient.ScaleQueueReadinessTimeout(50*time.Millisecond, 2); got != 50*time.Millisecond {
		t.Errorf("ScaleQueueReadinessTimeout(50ms, 2) = %v, want 50ms", got)
	}
}

func TestApplyScenarioQueuesSkipsDanglingLocalQueues(t *testing.T) {
	var (
		mu          sync.Mutex
		appliedKeys []string
	)
	cc, closeSrv := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPatch:
			raw, _ := io.ReadAll(r.Body)
			mu.Lock()
			appliedKeys = append(appliedKeys, r.URL.Path)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(raw)
		case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues":
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.ClusterQueueList{
				Items: []kueuev1beta2.ClusterQueue{{
					ObjectMeta: metav1.ObjectMeta{Name: "cq-real"},
					Status: kueuev1beta2.ClusterQueueStatus{
						Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue}},
					},
				}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/localqueues":
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.LocalQueueList{
				Items: []kueuev1beta2.LocalQueue{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "lq-valid", Namespace: "ns1"},
						Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq-real"},
						Status: kueuev1beta2.LocalQueueStatus{
							Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue}},
						},
					},
					{
						ObjectMeta: metav1.ObjectMeta{Name: "lq-dangling", Namespace: "ns2"},
						Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq-nonexistent"},
						Status: kueuev1beta2.LocalQueueStatus{
							Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionFalse, Reason: "ClusterQueueDoesNotExist"}},
						},
					},
				},
			})
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		}
	})
	defer closeSrv.Close()
	docs := []runtime.Object{
		&corev1.Namespace{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"}, ObjectMeta: metav1.ObjectMeta{Name: "ns1"}},
		&corev1.Namespace{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"}, ObjectMeta: metav1.ObjectMeta{Name: "ns2"}},
		&kueuev1beta2.ClusterQueue{TypeMeta: metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "ClusterQueue"}, ObjectMeta: metav1.ObjectMeta{Name: "cq-real"}},
		&kueuev1beta2.LocalQueue{
			TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "LocalQueue"},
			ObjectMeta: metav1.ObjectMeta{Name: "lq-valid", Namespace: "ns1"},
			Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq-real"},
		},
		&kueuev1beta2.LocalQueue{
			TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "LocalQueue"},
			ObjectMeta: metav1.ObjectMeta{Name: "lq-dangling", Namespace: "ns2"},
			Spec:       kueuev1beta2.LocalQueueSpec{ClusterQueue: "cq-nonexistent"},
		},
	}

	var out bytes.Buffer
	_, err := ApplyScenarioQueuesAndWait(context.Background(), cc, docs, ApplyScenarioQueuesOptions{
		Timeout: 2 * time.Second,
		Out:     &out,
	})
	if err != nil {
		t.Fatalf("ApplyScenarioQueuesAndWait hung or failed on dangling LocalQueue: %v", err)
	}
	if !strings.Contains(out.String(), "dangling LocalQueue") || !strings.Contains(out.String(), "ns2/lq-dangling->cq-nonexistent") {
		t.Errorf("expected dangling LocalQueue warning, got: %q", out.String())
	}
	// Both LocalQueues should still have been applied to the virtual cluster.
	if err := cc.ApplyAndWaitQueues(context.Background(), docs, 2*time.Second); err != nil {
		t.Fatalf("ChamberClient.ApplyAndWaitQueues failed on dangling LocalQueue: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	foundDanglingApply := false
	for _, p := range appliedKeys {
		if strings.Contains(p, "/namespaces/ns2/localqueues/lq-dangling") {
			foundDanglingApply = true
			break
		}
	}
	if !foundDanglingApply {
		t.Errorf("expected dangling LocalQueue manifest to still be applied, got paths: %v", appliedKeys)
	}
}

func TestSyncServingWorkloadsUsesClusterWideListAcrossMultipleDeployNamespaces(t *testing.T) {
	var (
		mu       sync.Mutex
		getPaths []string
	)
	cc, closeSrv := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		getPaths = append(getPaths, r.URL.Path)
		mu.Unlock()
		switch r.URL.Path {
		case "/apis/kueue.x-k8s.io/v1beta2/workloads":
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.WorkloadList{
				Items: []kueuev1beta2.Workload{
					{
						ObjectMeta: metav1.ObjectMeta{
							Name:      "pod-dep1-abc",
							Namespace: "ns-dep-1",
							Annotations: map[string]string{
								"kueue-optimizer.gke.io/long-running-pod": "true",
							},
						},
					},
					{
						ObjectMeta: metav1.ObjectMeta{
							Name:      "pod-dep2-xyz",
							Namespace: "ns-dep-2",
							Annotations: map[string]string{
								"kueue-optimizer.gke.io/long-running-pod": "true",
							},
						},
					},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	defer closeSrv.Close()
	mgr, err := chamber.NewChamberManager(chamber.ChamberOptions{
		ChamberNamespace: "kueue-optimizer-chamber-test",
		ChamberClient:    cc,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgr.Close()

	bundle := &ScenarioBundle{
		WorkloadNamespaces: []string{"ns-dep-1", "ns-dep-2", "ns-batch-1", "ns-batch-2", "ns-batch-3"},
		InfraPodsNamespace: "infra-pods",
	}
	s := newSingleClusterReplayState(mgr, bundle, ReplayOptions{Speedup: 1.0})
	addStringSet(s.knownDeployNamesByNS, "ns-dep-1", "dep1")
	addStringSet(s.knownDeployNamesByNS, "ns-dep-2", "dep2")

	s.syncServingWorkloads(context.Background(), nil, nil, nil)

	mu.Lock()
	paths := append([]string(nil), getPaths...)
	mu.Unlock()
	if len(paths) != 1 || paths[0] != "/apis/kueue.x-k8s.io/v1beta2/workloads" {
		t.Fatalf("expected 1 cluster-wide Workload list across 2 deploy namespaces, got %v", paths)
	}
	if !s.servingWLKeys[[2]string{"ns-dep-1", "pod-dep1-abc"}] || !s.servingWLKeys[[2]string{"ns-dep-2", "pod-dep2-xyz"}] {
		t.Fatalf("expected both serving workloads to be tracked, got %v", s.servingWLKeys)
	}
}

func TestBootstrapInitialDeploymentsUsesClusterWideListForMultiNS(t *testing.T) {
	var (
		mu        sync.Mutex
		listPaths []string
	)
	cc, closeSrv := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPatch:
			raw, _ := io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(raw)
		case r.Method == http.MethodGet:
			mu.Lock()
			listPaths = append(listPaths, r.URL.Path)
			mu.Unlock()
			switch r.URL.Path {
			case "/apis/apps/v1/replicasets":
				_ = json.NewEncoder(w).Encode(&appsv1.ReplicaSetList{
					Items: []appsv1.ReplicaSet{
						{
							ObjectMeta: metav1.ObjectMeta{
								Name: "d1-rs", Namespace: "ns1",
								OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: "d1"}},
							},
						},
						{
							ObjectMeta: metav1.ObjectMeta{
								Name: "d2-rs", Namespace: "ns2",
								OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: "d2"}},
							},
						},
					},
				})
			case "/api/v1/pods":
				_ = json.NewEncoder(w).Encode(&corev1.PodList{
					Items: []corev1.Pod{
						{
							ObjectMeta: metav1.ObjectMeta{
								Name: "d1-rs-p0", Namespace: "ns1",
								OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "d1-rs"}},
							},
							Status: corev1.PodStatus{
								Phase:      corev1.PodRunning,
								Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
							},
						},
						{
							ObjectMeta: metav1.ObjectMeta{
								Name: "d2-rs-p0", Namespace: "ns2",
								OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "d2-rs"}},
							},
							Status: corev1.PodStatus{
								Phase:      corev1.PodRunning,
								Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
							},
						},
					},
				})
			case "/apis/kueue.x-k8s.io/v1beta2/workloads":
				_ = json.NewEncoder(w).Encode(&kueuev1beta2.WorkloadList{
					Items: []kueuev1beta2.Workload{
						{
							ObjectMeta: metav1.ObjectMeta{
								Name: "pod-d1-rs-p0", Namespace: "ns1",
								OwnerReferences: []metav1.OwnerReference{{Kind: "Pod", Name: "d1-rs-p0"}},
							},
							Spec: kueuev1beta2.WorkloadSpec{PodSets: []kueuev1beta2.PodSet{{Name: "main", Count: 1}}},
						},
						{
							ObjectMeta: metav1.ObjectMeta{
								Name: "pod-d2-rs-p0", Namespace: "ns2",
								OwnerReferences: []metav1.OwnerReference{{Kind: "Pod", Name: "d2-rs-p0"}},
							},
							Spec: kueuev1beta2.WorkloadSpec{PodSets: []kueuev1beta2.PodSet{{Name: "main", Count: 1}}},
						},
					},
				})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}
	})
	defer closeSrv.Close()
	one := int32(1)
	deps := []InitialDeploymentBootstrap{
		{
			Namespace: "ns1", AppliedName: "d1", ClusterQueueName: "cq1", LocalQueueName: "lq1",
			DesiredReplicas: 1, AdmittedReplicas: 1,
			Manifest: &appsv1.Deployment{
				TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
				ObjectMeta: metav1.ObjectMeta{Name: "d1", Namespace: "ns1"},
				Spec:       appsv1.DeploymentSpec{Replicas: &one},
			},
		},
		{
			Namespace: "ns2", AppliedName: "d2", ClusterQueueName: "cq1", LocalQueueName: "lq2",
			DesiredReplicas: 1, AdmittedReplicas: 1,
			Manifest: &appsv1.Deployment{
				TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
				ObjectMeta: metav1.ObjectMeta{Name: "d2", Namespace: "ns2"},
				Spec:       appsv1.DeploymentSpec{Replicas: &one},
			},
		},
	}
	if err := BootstrapInitialDeployments(context.Background(), cc, deps, io.Discard); err != nil {
		t.Fatalf("BootstrapInitialDeployments: %v", err)
	}
	mu.Lock()
	paths := append([]string(nil), listPaths...)
	mu.Unlock()
	for _, p := range paths {
		if strings.Contains(p, "/namespaces/") {
			t.Errorf("expected cluster-wide LIST for multi-ns Deployment bootstrap, saw namespaced path %q", p)
		}
	}
}
