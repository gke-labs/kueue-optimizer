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
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func newT0OrderRecordingServer(t *testing.T, mu *sync.Mutex, ops *[]string, podLabelsAtApply map[string]map[string]string, patchedManaged *bool) *k8sclient.ChamberClient {
	t.Helper()
	client, _ := newMockChamberClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()

		switch {
		case r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/pods/") && r.Header.Get("Content-Type") == "application/apply-patch+yaml":
			var pod corev1.Pod
			_ = json.Unmarshal(body, &pod)
			podLabelsAtApply[pod.Name] = pod.Labels
			*ops = append(*ops, "pod-apply:"+pod.Name)
			_, _ = w.Write(body)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods"):
			*ops = append(*ops, "pod-list")
			_ = json.NewEncoder(w).Encode(&corev1.PodList{
				Items: []corev1.Pod{{
					ObjectMeta: metav1.ObjectMeta{Name: "p-t0", Namespace: "default"},
					Status: corev1.PodStatus{
						Phase:      corev1.PodRunning,
						Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
					},
				}},
			})
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/workloads/wl-t0"):
			*ops = append(*ops, "wl-apply")
			_, _ = w.Write(body)
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/workloads/wl-t0/status"):
			*ops = append(*ops, "wl-status")
			_, _ = w.Write(body)
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/pods/p-t0"):
			var patch map[string]any
			_ = json.Unmarshal(body, &patch)
			metaMap, _ := patch["metadata"].(map[string]any)
			lblMap, _ := metaMap["labels"].(map[string]any)
			if lblMap["kueue.x-k8s.io/managed"] == "true" {
				*patchedManaged = true
			}
			*ops = append(*ops, "pod-patch-managed")
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"p-t0","namespace":"default"}}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	})
	return client
}

func makeTestInitialWorkload(isInfinite bool) InitialWorkloadPodGroup {
	return InitialWorkloadPodGroup{
		Namespace:        "default",
		WorkloadName:     "wl-t0",
		ClusterQueueName: "cq-a",
		LocalQueueName:   "lq-a",
		WorkloadManifest: &kueuev1beta2.Workload{
			TypeMeta:   metav1.TypeMeta{APIVersion: kueuev1beta2.SchemeGroupVersion.String(), Kind: "Workload"},
			ObjectMeta: metav1.ObjectMeta{Name: "wl-t0", Namespace: "default"},
		},
		Pods: []InitialPodSpec{{
			Name:       "p-t0",
			Namespace:  "default",
			IsInfinite: isInfinite,
			Manifest: &corev1.Pod{
				TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "p-t0",
					Namespace: "default",
					Labels: map[string]string{
						"kueue-optimizer.gke.io/initial-pod": "true",
						"kueue.x-k8s.io/managed":             "true",
						"kueue.x-k8s.io/pod-group-name":      "wl-t0",
					},
				},
			},
		}},
	}
}

func assertT0BootstrapOrder(t *testing.T, ops []string, podLabelsAtApply map[string]map[string]string, patchedManaged bool, orig *corev1.Pod) {
	t.Helper()
	want := []string{"pod-apply:p-t0", "pod-list", "wl-apply", "wl-status", "pod-patch-managed"}
	if len(ops) != len(want) {
		t.Fatalf("ops = %v, want %v", ops, want)
	}
	for i := range want {
		if ops[i] != want[i] {
			t.Fatalf("ops[%d] = %q, want %q (all=%v)", i, ops[i], want[i], ops)
		}
	}
	if _, hasManaged := podLabelsAtApply["p-t0"]["kueue.x-k8s.io/managed"]; hasManaged {
		t.Fatalf("expected kueue.x-k8s.io/managed stripped on initial pod apply, got labels %v", podLabelsAtApply["p-t0"])
	}
	if !patchedManaged {
		t.Fatalf("expected merge-patch to restore kueue.x-k8s.io/managed=true after workload apply")
	}
	if orig.Labels["kueue.x-k8s.io/managed"] != "true" {
		t.Fatalf("caller Pod manifest was mutated: %v", orig.Labels)
	}
}

func TestApplyScenarioQueuesAndWaitBootstrapsPodsBeforeWorkloads(t *testing.T) {
	for _, isInf := range []bool{false, true} {
		var mu sync.Mutex
		var ops []string
		podLabelsAtApply := make(map[string]map[string]string)
		patchedManaged := false
		client := newT0OrderRecordingServer(t, &mu, &ops, podLabelsAtApply, &patchedManaged)

		iwl := makeTestInitialWorkload(isInf)
		_, err := ApplyScenarioQueuesAndWait(context.Background(), client, nil, ApplyScenarioQueuesOptions{
			InitialWorkloads: []InitialWorkloadPodGroup{iwl},
		})
		if err != nil {
			t.Fatalf("ApplyScenarioQueuesAndWait(isInfinite=%v): %v", isInf, err)
		}
		assertT0BootstrapOrder(t, ops, podLabelsAtApply, patchedManaged, iwl.Pods[0].Manifest)
	}
}

func TestBootstrapClusterLocalInitialStateOrder(t *testing.T) {
	var mu sync.Mutex
	var ops []string
	podLabelsAtApply := make(map[string]map[string]string)
	patchedManaged := false
	client := newT0OrderRecordingServer(t, &mu, &ops, podLabelsAtApply, &patchedManaged)

	iwl := makeTestInitialWorkload(true)
	_, _, err := bootstrapClusterLocalInitialState(
		context.Background(),
		client,
		&ScenarioBundle{},
		[]InitialWorkloadPodGroup{iwl},
		"Management",
		time.Now().UTC(),
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("bootstrapClusterLocalInitialState: %v", err)
	}
	assertT0BootstrapOrder(t, ops, podLabelsAtApply, patchedManaged, iwl.Pods[0].Manifest)
}

func TestPrepareT0BootstrapPodsPrefersManifestNamespace(t *testing.T) {
	wlPods := []InitialPodSpec{
		{
			Name:       "wl-from-manifest",
			Namespace:  "",
			IsInfinite: true,
			Manifest: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "wl-from-manifest-doc",
					Namespace: "manifest-ns",
					Labels:    map[string]string{"kueue.x-k8s.io/managed": "true"},
				},
			},
		},
		{
			Name:       "wl-override",
			Namespace:  "spec-ns",
			IsInfinite: true,
			Manifest: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "wl-override",
					Namespace: "doc-ns",
					Labels:    map[string]string{"kueue.x-k8s.io/managed": "true"},
				},
			},
		},
		{
			Name:       "wl-fallback-spec",
			Namespace:  "spec-only-ns",
			IsInfinite: true,
			Manifest: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "wl-fallback-spec",
					Labels: map[string]string{"kueue.x-k8s.io/managed": "true"},
				},
			},
		},
		{
			Name:       "wl-fallback-default",
			IsInfinite: true,
			Manifest: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "wl-fallback-default",
				},
			},
		},
	}
	infraPods := []InitialPodSpec{
		{
			Name:       "infra-manifest-ns",
			Namespace:  "ignored-ns",
			IsInfinite: true,
			Manifest: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "infra-manifest-ns",
					Namespace: "infra-doc-ns",
				},
			},
		},
	}

	got := prepareT0BootstrapPods([]InitialWorkloadPodGroup{{Pods: wlPods}}, infraPods, false)

	wantWL := [][2]string{
		{"manifest-ns", "wl-from-manifest-doc"},
		{"doc-ns", "wl-override"},
		{"spec-only-ns", "wl-fallback-spec"},
		{schema.DefaultNamespace, "wl-fallback-default"},
	}
	if len(got.WLPodKeys) != len(wantWL) {
		t.Fatalf("len(WLPodKeys) = %d, want %d (%v)", len(got.WLPodKeys), len(wantWL), got.WLPodKeys)
	}
	for i := range wantWL {
		if got.WLPodKeys[i] != wantWL[i] {
			t.Errorf("WLPodKeys[%d] = %v, want %v", i, got.WLPodKeys[i], wantWL[i])
		}
	}

	wantManaged := [][2]string{
		{"manifest-ns", "wl-from-manifest-doc"},
		{"doc-ns", "wl-override"},
		{"spec-only-ns", "wl-fallback-spec"},
	}
	if len(got.ManagedPodKeys) != len(wantManaged) {
		t.Fatalf("len(ManagedPodKeys) = %d, want %d (%v)", len(got.ManagedPodKeys), len(wantManaged), got.ManagedPodKeys)
	}
	for i := range wantManaged {
		if got.ManagedPodKeys[i] != wantManaged[i] {
			t.Errorf("ManagedPodKeys[%d] = %v, want %v", i, got.ManagedPodKeys[i], wantManaged[i])
		}
	}

	wantInfra := [][2]string{{"infra-doc-ns", "infra-manifest-ns"}}
	if len(got.InfraPodKeys) != 1 || got.InfraPodKeys[0] != wantInfra[0] {
		t.Errorf("InfraPodKeys = %v, want %v", got.InfraPodKeys, wantInfra)
	}
}
