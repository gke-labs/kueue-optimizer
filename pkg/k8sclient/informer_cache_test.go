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

package k8sclient

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
)

func TestClusterWatchCacheInformersReceiveLiveEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cs := fake.NewSimpleClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "kwok-node-0"}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod-0", Namespace: "workloads"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
	)
	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[k8sschema.GroupVersionResource]string{
		WorkloadV1Beta2GVR:     "WorkloadList",
		ClusterQueueV1Beta2GVR: "ClusterQueueList",
		JobSetV1Alpha2GVR:      "JobSetList",
	},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue",
			"metadata": map[string]any{"name": "cq-main"},
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "Workload",
			"metadata": map[string]any{"name": "wl-1", "namespace": "workloads"},
		}},
	)

	wc := NewClusterWatchCacheFromClients(cs, dyn, true)
	if err := wc.Start(ctx, 5*time.Second); err != nil {
		t.Fatalf("ClusterWatchCache.Start: %v", err)
	}
	defer wc.Stop()

	if !wc.HasSynced() {
		t.Fatalf("expected HasSynced() == true")
	}
	if nodes, err := wc.ListNodes(); err != nil || len(nodes) != 1 || nodes[0].Name != "kwok-node-0" {
		t.Fatalf("ListNodes = (%+v, %v)", nodes, err)
	}
	if pods, err := wc.ListPods("workloads"); err != nil || len(pods) != 1 || pods[0].Name != "pod-0" {
		t.Fatalf("ListPods = (%+v, %v)", pods, err)
	}
	if cqs, err := wc.ListClusterQueues(); err != nil || len(cqs) != 1 {
		t.Fatalf("ListClusterQueues = (%+v, %v)", cqs, err)
	}
	if wls, err := wc.ListWorkloads("workloads"); err != nil || len(wls) != 1 {
		t.Fatalf("ListWorkloads = (%+v, %v)", wls, err)
	}

	// Mutate live state via client-go and confirm informer receives event without extra LIST calls.
	_, err := cs.CoreV1().Pods("workloads").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-1", Namespace: "workloads"},
		Status:     corev1.PodStatus{Phase: corev1.PodSucceeded},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create pod-1: %v", err)
	}
	_, err = dyn.Resource(WorkloadV1Beta2GVR).Namespace("workloads").Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "Workload",
		"metadata": map[string]any{"name": "wl-2", "namespace": "workloads"},
	}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create wl-2: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		pods, _ := wc.ListPods("workloads")
		wls, _ := wc.ListWorkloads("workloads")
		if len(pods) == 2 && len(wls) == 2 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	pods, _ := wc.ListPods("workloads")
	wls, _ := wc.ListWorkloads("workloads")
	t.Fatalf("informer cache did not observe created pod/workload: pods=%d wls=%d", len(pods), len(wls))
}
