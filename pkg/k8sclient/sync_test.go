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
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func TestSyncKWOKNodesPreservesPodCIDRStampsNotReadyAndCleansStale(t *testing.T) {
	var (
		mu              sync.Mutex
		appliedNodes    = make(map[string]map[string]any)
		statusMergeBody = make(map[string][]map[string]any)
		statusSSABody   = make(map[string]map[string]any)
		statusSSACType  = make(map[string]string)
		deletedNodes    []string
	)
	var listCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			call := listCalls.Add(1)
			if call == 1 {
				// Pre-existing nodes before sync: node-a has immutable podCIDR/podCIDRs;
				// node-stale is an old KWOK node to delete; node-failed has stale gpu key.
				_ = json.NewEncoder(w).Encode(&corev1.NodeList{
					Items: []corev1.Node{
						{
							ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{"type": "kwok"}},
							Spec:       corev1.NodeSpec{PodCIDR: "10.244.0.0/24", PodCIDRs: []string{"10.244.0.0/24"}},
						},
						{
							ObjectMeta: metav1.ObjectMeta{Name: "node-stale", Labels: map[string]string{"type": "kwok"}},
						},
						{
							ObjectMeta: metav1.ObjectMeta{Name: "node-failed", Labels: map[string]string{"type": "kwok"}},
							Status: corev1.NodeStatus{
								Allocatable: corev1.ResourceList{
									corev1.ResourceCPU:              resource.MustParse("4"),
									"nvidia.com/gpu":                resource.MustParse("8"),
									corev1.ResourceEphemeralStorage: resource.MustParse("100Gi"),
								},
								Capacity: corev1.ResourceList{
									corev1.ResourceCPU:              resource.MustParse("4"),
									"nvidia.com/gpu":                resource.MustParse("8"),
									corev1.ResourceEphemeralStorage: resource.MustParse("100Gi"),
								},
							},
						},
					},
				})
				return
			}
			// Subsequent poll: node-a Ready=True (with stale gpu key + ephemeral-storage),
			// node-failed Ready=False, node-stale still present on first poll for deletion.
			_ = json.NewEncoder(w).Encode(&corev1.NodeList{
				Items: []corev1.Node{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{"type": "kwok"}},
						Status: corev1.NodeStatus{
							Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
							Allocatable: corev1.ResourceList{
								corev1.ResourceCPU:              resource.MustParse("8"),
								"nvidia.com/gpu":                resource.MustParse("4"),
								corev1.ResourceEphemeralStorage: resource.MustParse("50Gi"),
							},
							Capacity: corev1.ResourceList{
								corev1.ResourceCPU:              resource.MustParse("8"),
								"nvidia.com/gpu":                resource.MustParse("4"),
								corev1.ResourceEphemeralStorage: resource.MustParse("50Gi"),
							},
						},
					},
					{
						ObjectMeta: metav1.ObjectMeta{Name: "node-failed", Labels: map[string]string{"type": "kwok"}},
						Status: corev1.NodeStatus{
							Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}},
							Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
							Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
						},
					},
					{
						ObjectMeta: metav1.ObjectMeta{Name: "node-stale", Labels: map[string]string{"type": "kwok"}},
					},
				},
			})

		case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/api/v1/nodes/") && !strings.HasSuffix(r.URL.Path, "/status"):
			var doc map[string]any
			_ = json.Unmarshal(body, &doc)
			name := strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/")
			appliedNodes[name] = doc
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)

		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/status"):
			var doc map[string]any
			_ = json.Unmarshal(body, &doc)
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/"), "/status")
			if r.Header.Get("Content-Type") == string(types.MergePatchType) {
				statusMergeBody[name] = append(statusMergeBody[name], doc)
			} else {
				statusSSABody[name] = doc
				statusSSACType[name] = r.Header.Get("Content-Type")
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(&corev1.Node{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
				ObjectMeta: metav1.ObjectMeta{Name: name},
			})

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v1/nodes/"):
			deletedNodes = append(deletedNodes, strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/"))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)
	nodes := []*corev1.Node{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{"type": "kwok"}},
			Spec:       corev1.NodeSpec{PodCIDR: "10.100.0.0/24"}, // must be overwritten with existing 10.244.0.0/24
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
				Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "node-failed",
				Labels:      map[string]string{"type": "kwok"},
				Annotations: map[string]string{nodeFailedAnnotationKey: "true"},
			},
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
				Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
			},
		},
	}

	if err := c.SyncKWOKNodes(context.Background(), nodes, true, 5*time.Second); err != nil {
		t.Fatalf("SyncKWOKNodes: %v", err)
	}

	// Verify immutable podCIDR/podCIDRs preserved on node-a.
	specA := appliedNodes["node-a"]["spec"].(map[string]any)
	if specA["podCIDR"] != "10.244.0.0/24" {
		t.Fatalf("node-a podCIDR = %v, want 10.244.0.0/24", specA["podCIDR"])
	}
	// Verify caller's input slice was not mutated.
	if nodes[0].Spec.PodCIDR != "10.100.0.0/24" {
		t.Fatalf("SyncKWOKNodes mutated caller's Node: %+v", nodes[0].Spec)
	}
	// Verify node-failed received not-ready taint and immediate Ready=False merge patch with stale key nulled.
	taintsF := appliedNodes["node-failed"]["spec"].(map[string]any)["taints"].([]any)
	if len(taintsF) != 1 || taintsF[0].(map[string]any)["key"] != corev1.TaintNodeNotReady {
		t.Fatalf("unexpected node-failed taints: %+v", taintsF)
	}
	if len(statusMergeBody["node-failed"]) != 1 {
		t.Fatalf("expected 1 t0-NotReady status merge patch for node-failed, got %d", len(statusMergeBody["node-failed"]))
	}
	nfAlloc := statusMergeBody["node-failed"][0]["status"].(map[string]any)["allocatable"].(map[string]any)
	if val, exists := nfAlloc["nvidia.com/gpu"]; !exists || val != nil {
		t.Fatalf("expected stale nvidia.com/gpu nulled on node-failed, got %+v", nfAlloc)
	}
	if _, hasEph := nfAlloc["ephemeral-storage"]; hasEph {
		t.Fatalf("ephemeral-storage must never be nulled: %+v", nfAlloc)
	}

	// Verify stale node deleted.
	if len(deletedNodes) != 1 || deletedNodes[0] != "node-stale" {
		t.Fatalf("deletedNodes = %v, want [node-stale]", deletedNodes)
	}

	// Verify node-a had stale nvidia.com/gpu nulled (preserving ephemeral-storage) and SSA status updated to cpu=4.
	if len(statusMergeBody["node-a"]) != 1 {
		t.Fatalf("expected 1 stale-key merge patch for node-a, got %d", len(statusMergeBody["node-a"]))
	}
	naMergeAlloc := statusMergeBody["node-a"][0]["status"].(map[string]any)["allocatable"].(map[string]any)
	if val, exists := naMergeAlloc["nvidia.com/gpu"]; !exists || val != nil {
		t.Fatalf("expected nvidia.com/gpu nulled on node-a, got %+v", naMergeAlloc)
	}
	if _, hasEph := naMergeAlloc["ephemeral-storage"]; hasEph {
		t.Fatalf("ephemeral-storage must not be nulled on node-a: %+v", naMergeAlloc)
	}
	if statusSSACType["node-a"] != string(types.ApplyPatchType) {
		t.Fatalf("node-a SSA Content-Type = %q, want %q", statusSSACType["node-a"], types.ApplyPatchType)
	}
	naSSAAlloc := statusSSABody["node-a"]["status"].(map[string]any)["allocatable"].(map[string]any)
	if naSSAAlloc["cpu"] != "4" {
		t.Fatalf("node-a SSA allocatable.cpu = %v, want 4", naSSAAlloc["cpu"])
	}
}

func TestEnsureKueueWebhookNamespaceExclusions(t *testing.T) {
	var (
		mu      sync.Mutex
		patched = make(map[string]map[string]any)
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "kueue-mutating-webhook-configuration"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "admissionregistration.k8s.io/v1",
				"kind":       "MutatingWebhookConfiguration",
				"metadata":   map[string]any{"name": "kueue-mutating-webhook-configuration"},
				"webhooks": []any{
					map[string]any{
						"name": "mpod.kb.io",
						"namespaceSelector": map[string]any{
							"matchExpressions": []any{
								map[string]any{"key": "kubernetes.io/metadata.name", "operator": "NotIn", "values": []any{"kube-system"}},
							},
						},
					},
				},
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "kueue-validating-webhook-configuration"):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
		case r.Method == http.MethodPatch:
			body, _ := io.ReadAll(r.Body)
			var doc map[string]any
			_ = json.Unmarshal(body, &doc)
			patched[r.URL.Path] = doc
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		}
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)
	if err := c.EnsureKueueWebhookNamespaceExclusions(context.Background(), []string{"infra-pods"}); err != nil {
		t.Fatalf("EnsureKueueWebhookNamespaceExclusions: %v", err)
	}
	patchDoc := patched["/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/kueue-mutating-webhook-configuration"]
	if patchDoc == nil {
		t.Fatal("expected SSA patch on mutating webhook configuration")
	}
	wh := patchDoc["webhooks"].([]any)[0].(map[string]any)
	exprs := wh["namespaceSelector"].(map[string]any)["matchExpressions"].([]any)
	if len(exprs) != 2 {
		t.Fatalf("expected 2 namespaceSelector matchExpressions, got %+v", exprs)
	}
	nsVals := exprs[0].(map[string]any)["values"].([]any)
	if len(nsVals) != 2 || nsVals[1] != "infra-pods" {
		t.Fatalf("expected infra-pods appended, got %+v", nsVals)
	}
	objExprs := wh["objectSelector"].(map[string]any)["matchExpressions"].([]any)
	if len(objExprs) != 1 || objExprs[0].(map[string]any)["key"] != "kueue-optimizer.gke.io/initial-pod" {
		t.Fatalf("expected mpod.kb.io initial-pod objectSelector, got %+v", objExprs)
	}

	// Webhooks with nil NamespaceSelector (including mpod.kb.io) get initialized with
	// kubernetes.io/metadata.name NotIn and kueue.x-k8s.io/exclude NotIn plus objectSelector.
	var nilPatched map[string]map[string]any
	srvNil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "kueue-mutating-webhook-configuration"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "admissionregistration.k8s.io/v1",
				"kind":       "MutatingWebhookConfiguration",
				"metadata":   map[string]any{"name": "kueue-mutating-webhook-configuration"},
				"webhooks":   []any{map[string]any{"name": "mpod.kb.io"}},
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "kueue-validating-webhook-configuration"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "admissionregistration.k8s.io/v1",
				"kind":       "ValidatingWebhookConfiguration",
				"metadata":   map[string]any{"name": "kueue-validating-webhook-configuration"},
				"webhooks":   []any{map[string]any{"name": "vpod.kb.io"}},
			})
		case r.Method == http.MethodPatch:
			body, _ := io.ReadAll(r.Body)
			var doc map[string]any
			_ = json.Unmarshal(body, &doc)
			if nilPatched == nil {
				nilPatched = make(map[string]map[string]any)
			}
			nilPatched[r.URL.Path] = doc
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		}
	}))
	defer srvNil.Close()

	cNil := newTestChamberClient(t, srvNil.URL, nil)
	if err := cNil.EnsureKueueWebhookNamespaceExclusions(context.Background(), []string{"infra-pods", "infra-pods"}); err != nil {
		t.Fatalf("EnsureKueueWebhookNamespaceExclusions(nil selector): %v", err)
	}
	mDoc := nilPatched["/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/kueue-mutating-webhook-configuration"]
	if mDoc == nil {
		t.Fatal("expected patch for nil-selector mutating webhook")
	}
	mWH := mDoc["webhooks"].([]any)[0].(map[string]any)
	mExprs := mWH["namespaceSelector"].(map[string]any)["matchExpressions"].([]any)
	if len(mExprs) != 2 {
		t.Fatalf("expected 2 matchExpressions for nil-selector mpod.kb.io, got %+v", mExprs)
	}
	if vals := mExprs[0].(map[string]any)["values"].([]any); len(vals) != 1 || vals[0] != "infra-pods" {
		t.Fatalf("expected deduplicated infra-pods NotIn expression, got %+v", mExprs[0])
	}
	if mWH["objectSelector"] == nil {
		t.Fatalf("expected mpod.kb.io objectSelector to be populated even when namespaceSelector was nil")
	}
	if nilPatched["/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations/kueue-validating-webhook-configuration"] == nil {
		t.Fatal("expected patch for nil-selector validating webhook")
	}
	emptySel := &metav1.LabelSelector{}
	ensureTypedNamespaceSelectorExclusions(emptySel, nil)
	if len(emptySel.MatchExpressions) != 1 || emptySel.MatchExpressions[0].Key != kueueExcludeLabelKey {
		t.Fatalf("expected no empty NotIn metadata.name expression when excludedNamespaces is empty, got %+v", emptySel.MatchExpressions)
	}
}

func TestApplyAndWaitQueuesWavesAndTimeoutDiagnostics(t *testing.T) {
	var (
		mu       sync.Mutex
		applySeq []string
		cqActive atomic.Bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPatch:
			body, _ := io.ReadAll(r.Body)
			applySeq = append(applySeq, r.URL.Path)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues":
			status := metav1.ConditionFalse
			reason := "FlavorNotFound"
			if cqActive.Load() {
				status = metav1.ConditionTrue
				reason = "Ready"
			}
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.ClusterQueueList{
				Items: []kueuev1beta2.ClusterQueue{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "cq1"},
						Status: kueuev1beta2.ClusterQueueStatus{
							Conditions: []metav1.Condition{{Type: "Active", Status: status, Reason: reason, Message: "missing flavor"}},
						},
					},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/localqueues":
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.LocalQueueList{
				Items: []kueuev1beta2.LocalQueue{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "lq1", Namespace: "ai-lab"},
						Status: kueuev1beta2.LocalQueueStatus{
							Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue}},
						},
					},
				},
			})
		}
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)
	var typedNilNS *corev1.Namespace
	docs := []runtime.Object{
		nil,
		typedNilNS,
		&kueuev1beta2.LocalQueue{
			TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "LocalQueue"},
			ObjectMeta: metav1.ObjectMeta{Name: "lq1", Namespace: "ai-lab"},
		},
		&kueuev1beta2.ResourceFlavor{
			TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "ResourceFlavor"},
			ObjectMeta: metav1.ObjectMeta{Name: "rf1"},
		},
		&corev1.Namespace{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
			ObjectMeta: metav1.ObjectMeta{Name: "ai-lab"},
		},
		&kueuev1beta2.ClusterQueue{
			TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "ClusterQueue"},
			ObjectMeta: metav1.ObjectMeta{Name: "cq1"},
		},
	}

	// First verify timeout diagnostics when CQ is not Active.
	err := c.ApplyAndWaitQueues(context.Background(), docs, 25*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "ClusterQueue/cq1: status=False, reason=FlavorNotFound, message=missing flavor") {
		t.Fatalf("expected rich timeout diagnostics, got: %v", err)
	}
	// Verify 3-wave order: Namespace -> ResourceFlavor -> CQ/LQ.
	if len(applySeq) != 4 || applySeq[0] != "/api/v1/namespaces/ai-lab" || applySeq[1] != "/apis/kueue.x-k8s.io/v1beta2/resourceflavors/rf1" {
		t.Fatalf("unexpected apply wave order: %v", applySeq)
	}

	// Verify missing queue reports "missing" diagnostic.
	errMissing := c.ApplyAndWaitQueues(context.Background(), []runtime.Object{
		&kueuev1beta2.ClusterQueue{
			TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "ClusterQueue"},
			ObjectMeta: metav1.ObjectMeta{Name: "cq-absent"},
		},
	}, 20*time.Millisecond)
	if errMissing == nil || !strings.Contains(errMissing.Error(), "ClusterQueue/cq-absent: missing") {
		t.Fatalf("expected missing CQ diagnostic, got: %v", errMissing)
	}

	// Now flip CQ to Active=True and verify success.
	cqActive.Store(true)
	if err := c.ApplyAndWaitQueues(context.Background(), docs, time.Second); err != nil {
		t.Fatalf("ApplyAndWaitQueues active failed: %v", err)
	}
}

func TestWaitForPodsRunningFailFastAndSuccess(t *testing.T) {
	var mode atomic.Int32 // 0 = failed, 1 = running+not-ready, 2 = running+ready, 3 = multi-ns succeeded
	var lastPath atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastPath.Store(r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		switch mode.Load() {
		case 0:
			_ = json.NewEncoder(w).Encode(&corev1.PodList{
				Items: []corev1.Pod{{
					ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "ns1"},
					Status:     corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted", Message: "OOM"},
				}},
			})
		case 1:
			_ = json.NewEncoder(w).Encode(&corev1.PodList{
				Items: []corev1.Pod{{
					ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "ns1"},
					Status:     corev1.PodStatus{Phase: corev1.PodRunning},
				}},
			})
		case 2:
			_ = json.NewEncoder(w).Encode(&corev1.PodList{
				Items: []corev1.Pod{{
					ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "ns1"},
					Status: corev1.PodStatus{
						Phase:      corev1.PodRunning,
						Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
					},
				}},
			})
		case 3:
			_ = json.NewEncoder(w).Encode(&corev1.PodList{
				Items: []corev1.Pod{
					{ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "ns1"}, Status: corev1.PodStatus{Phase: corev1.PodSucceeded}},
					{ObjectMeta: metav1.ObjectMeta{Name: "p2", Namespace: "ns2"}, Status: corev1.PodStatus{Phase: corev1.PodSucceeded}},
				},
			})
		}
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)
	start := time.Now()
	err := c.WaitForPodsRunning(context.Background(), [][2]string{{"ns1", "p1"}}, 10*time.Second, false)
	if err == nil || !strings.Contains(err.Error(), "ns1/p1 (Evicted: OOM)") {
		t.Fatalf("expected fail-fast error, got: %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("WaitForPodsRunning did not fail fast on Failed pod")
	}
	if got := lastPath.Load().(string); got != "/api/v1/namespaces/ns1/pods" {
		t.Fatalf("single-ns pods list path = %q, want /api/v1/namespaces/ns1/pods", got)
	}

	mode.Store(1)
	if err := c.WaitForPodsRunning(context.Background(), [][2]string{{"ns1", "p1"}}, time.Second, false); err != nil {
		t.Fatalf("expected Running pod to pass with requireReady=false: %v", err)
	}
	if err := c.WaitForPodsRunning(context.Background(), [][2]string{{"ns1", "p1"}}, 20*time.Millisecond, true); err == nil {
		t.Fatal("expected timeout with requireReady=true when Ready condition is absent")
	}

	mode.Store(2)
	if err := c.WaitForPodsRunning(context.Background(), [][2]string{{"ns1", "p1"}}, time.Second, true); err != nil {
		t.Fatalf("expected Running+Ready pod to pass: %v", err)
	}

	mode.Store(3)
	if err := c.WaitForPodsRunning(context.Background(), [][2]string{{"ns1", "p1"}, {"ns2", "p2"}}, time.Second, true); err != nil {
		t.Fatalf("expected multi-ns Succeeded pods to pass: %v", err)
	}
	if got := lastPath.Load().(string); got != "/api/v1/pods" {
		t.Fatalf("multi-ns pods list path = %q, want /api/v1/pods", got)
	}
}

func TestWaitForPodsRunningFailFastOnMissingPods(t *testing.T) {
	t.Run("missing across 2 polls fails fast", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(&corev1.PodList{})
		}))
		defer srv.Close()

		c := newTestChamberClient(t, srv.URL, nil)
		start := time.Now()
		err := c.WaitForPodsRunning(context.Background(), [][2]string{{"ns1", "p-missing"}}, 10*time.Second, true)
		if err == nil || !strings.Contains(err.Error(), "ns1/p-missing") || !strings.Contains(err.Error(), "missing") {
			t.Fatalf("expected missing-pod fail-fast error, got: %v", err)
		}
		if time.Since(start) > 2*time.Second {
			t.Fatalf("WaitForPodsRunning did not fail fast on missing pod")
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("expected 2 list polls before failing fast, got %d", got)
		}
	})

	t.Run("present then deleted fails fast immediately", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				_ = json.NewEncoder(w).Encode(&corev1.PodList{
					Items: []corev1.Pod{{
						ObjectMeta: metav1.ObjectMeta{Name: "p-evicted", Namespace: "ns1"},
						Status:     corev1.PodStatus{Phase: corev1.PodPending},
					}},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(&corev1.PodList{})
		}))
		defer srv.Close()

		c := newTestChamberClient(t, srv.URL, nil)
		err := c.WaitForPodsRunning(context.Background(), [][2]string{{"ns1", "p-evicted"}}, 10*time.Second, true)
		if err == nil || !strings.Contains(err.Error(), "ns1/p-evicted") || !strings.Contains(err.Error(), "possible Kueue eviction") {
			t.Fatalf("expected eviction fail-fast error, got: %v", err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("expected 2 polls (present then vanished), got %d", got)
		}
	})

	t.Run("empty poll 1 then running ready poll 2 succeeds", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				_ = json.NewEncoder(w).Encode(&corev1.PodList{})
				return
			}
			_ = json.NewEncoder(w).Encode(&corev1.PodList{
				Items: []corev1.Pod{{
					ObjectMeta: metav1.ObjectMeta{Name: "p-delayed", Namespace: "ns1"},
					Status: corev1.PodStatus{
						Phase:      corev1.PodRunning,
						Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
					},
				}},
			})
		}))
		defer srv.Close()

		c := newTestChamberClient(t, srv.URL, nil)
		if err := c.WaitForPodsRunning(context.Background(), [][2]string{{"ns1", "p-delayed"}}, 10*time.Second, true); err != nil {
			t.Fatalf("expected transient empty poll 1 to succeed on poll 2, got: %v", err)
		}
	})
}

func TestWaitForCRDsClearNamespaceAndPreAdmittedWorkload(t *testing.T) {
	var (
		mu              sync.Mutex
		deletedPaths    []string
		statusFM        string
		statusPatchURL  string
		statusPatchBody map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/apis/apiextensions.k8s.io/v1/customresourcedefinitions":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "apiextensions.k8s.io/v1",
				"kind":       "CustomResourceDefinitionList",
				"items": []any{
					map[string]any{
						"apiVersion": "apiextensions.k8s.io/v1",
						"kind":       "CustomResourceDefinition",
						"metadata":   map[string]any{"name": "workloads.kueue.x-k8s.io"},
						"status":     map[string]any{"conditions": []any{map[string]any{"type": "Established", "status": "True"}}},
					},
				},
			})
		case r.Method == http.MethodDelete:
			deletedPaths = append(deletedPaths, r.URL.Path)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		case r.Method == http.MethodPatch:
			body, _ := io.ReadAll(r.Body)
			if strings.HasSuffix(r.URL.Path, "/status") {
				statusPatchURL = r.URL.Path
				statusFM = r.URL.Query().Get("fieldManager")
				_ = json.Unmarshal(body, &statusPatchBody)
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		}
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)
	if err := c.WaitForCRDs(context.Background(), []string{"workloads.kueue.x-k8s.io"}, time.Second); err != nil {
		t.Fatalf("WaitForCRDs: %v", err)
	}
	if err := c.ClearWorkloadNamespace(context.Background(), "ai-lab", true); err != nil {
		t.Fatalf("ClearWorkloadNamespace: %v", err)
	}
	if len(deletedPaths) != 8 || deletedPaths[0] != "/apis/jobset.x-k8s.io/v1alpha2/namespaces/ai-lab/jobsets" ||
		deletedPaths[7] != "/apis/kueue.x-k8s.io/v1beta2/clusterqueues/cluster-queue" {
		t.Fatalf("unexpected ClearWorkloadNamespace delete order: %v", deletedPaths)
	}

	wl := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl-1", Namespace: "ai-lab"},
	}
	st := kueuev1beta2.WorkloadStatus{
		Admission: &kueuev1beta2.Admission{ClusterQueue: "cq1"},
	}
	if err := c.ApplyPreAdmittedWorkload(context.Background(), wl, st); err != nil {
		t.Fatalf("ApplyPreAdmittedWorkload: %v", err)
	}
	if statusFM != "kueue-admission" || statusPatchURL != "/apis/kueue.x-k8s.io/v1beta2/namespaces/ai-lab/workloads/wl-1/status" {
		t.Fatalf("status patch = (%q, fm=%q)", statusPatchURL, statusFM)
	}
	// Verify zero-valued Workload.Spec (which lacks omitempty) is stripped from /status SSA payloads.
	if _, hasSpec := statusPatchBody["spec"]; hasSpec {
		t.Fatalf("unexpected spec field in /status SSA payload: %+v", statusPatchBody)
	}
	stMap, _ := statusPatchBody["status"].(map[string]any)
	admMap, _ := stMap["admission"].(map[string]any)
	if len(stMap) != 1 || admMap["clusterQueue"] != "cq1" {
		t.Fatalf("unexpected /status SSA payload body: %+v", statusPatchBody)
	}
}

func TestCaptureClusterSaturationSnapshotFallbackAndError(t *testing.T) {
	var failNodes atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/nodes":
			if failNodes.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","code":500}`))
				return
			}
			_ = json.NewEncoder(w).Encode(&corev1.NodeList{
				Items: []corev1.Node{{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}},
			})
		case "/apis/kueue.x-k8s.io/v1beta2/workloads":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
		case "/apis/kueue.x-k8s.io/v1beta1/workloads":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "kueue.x-k8s.io/v1beta1",
				"kind":       "WorkloadList",
				"items": []any{
					map[string]any{
						"apiVersion": "kueue.x-k8s.io/v1beta1",
						"kind":       "Workload",
						"metadata":   map[string]any{"name": "serving-1", "namespace": "ns1"},
						"spec":       map[string]any{"priorityClassName": "legacy-high"},
						"status": map[string]any{
							"conditions": []any{map[string]any{"type": "Finished", "status": "True", "reason": "OwnerNotFound"}},
						},
					},
				},
			})
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(&corev1.PodList{
				Items: []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "p1"}}},
			})
		case "/apis/kueue.x-k8s.io/v1beta2/workloadpriorityclasses":
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.WorkloadPriorityClassList{
				Items: []kueuev1beta2.WorkloadPriorityClass{{
					ObjectMeta: metav1.ObjectMeta{Name: "high"},
					Value:      100,
				}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)
	retired := []kueuev1beta2.Workload{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "serving-1", Namespace: "ns1", Annotations: map[string]string{"retired": "true"}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "serving-2", Namespace: "ns1", Annotations: map[string]string{"retired": "true"}},
		},
	}
	timeline := []NodeCapacityPoint{
		{Epoch: 0.0, Capacity: map[string]float64{"cpu": 4}},
		{Epoch: 10.0, Capacity: map[string]float64{"cpu": 8}},
	}

	snap, err := c.CaptureClusterSaturationSnapshotWithError(context.Background(), 1234.5, true, 5*time.Second, retired, timeline)
	if err != nil || snap == nil {
		t.Fatalf("expected non-nil saturation snapshot via v1beta1 fallback: snap=%v err=%v", snap, err)
	}
	if snap.CapturedAtEpoch != 1234.5 {
		t.Fatalf("capturedAtEpoch = %v, want 1234.5", snap.CapturedAtEpoch)
	}
	if len(snap.Nodes) != 1 || snap.Nodes[0].APIVersion != "v1" || snap.Nodes[0].Kind != "Node" {
		t.Fatalf("unexpected nodes: %+v", snap.Nodes)
	}
	if len(snap.Pods) != 1 || snap.Pods[0].APIVersion != "v1" || snap.Pods[0].Kind != "Pod" {
		t.Fatalf("unexpected pods: %+v", snap.Pods)
	}
	if snap.PriorityClasses["high"] != 100 {
		t.Fatalf("expected PriorityClasses[high]=100, got %+v", snap.PriorityClasses)
	}
	if got := snap.LegacyPriorityClassNames[[2]string{"ns1", "serving-1"}]; got != "legacy-high" {
		t.Fatalf("LegacyPriorityClassNames = %+v, want legacy-high", snap.LegacyPriorityClassNames)
	}
	if len(snap.Workloads) != 2 || snap.Workloads[0].Annotations["retired"] != "true" || snap.Workloads[1].Name != "serving-2" {
		t.Fatalf("expected retired serving workloads merged, got %+v", snap.Workloads)
	}
	if len(snap.NodeCapacityTimeline) != 2 || snap.NodeCapacityTimeline[1].Capacity["cpu"] != 8 {
		t.Fatalf("expected 2 timeline entries, got %+v", snap.NodeCapacityTimeline)
	}
	// Verify timeline was cloned (mutating caller slice does not mutate snapshot).
	timeline[0].Capacity["cpu"] = 999
	if snap.NodeCapacityTimeline[0].Capacity["cpu"] != 4 {
		t.Fatalf("snapshot timeline aliased caller map: %+v", snap.NodeCapacityTimeline)
	}

	// Single-point timeline is omitted.
	snapSingle, err := c.CaptureClusterSaturationSnapshotWithError(context.Background(), 1234.5, false, 5*time.Second, nil, timeline[:1])
	if err != nil || snapSingle == nil || len(snapSingle.NodeCapacityTimeline) != 0 {
		t.Fatalf("expected single-point timeline omitted, got snap=%+v err=%v", snapSingle, err)
	}

	// Any non-200 response returns an error and nil snapshot.
	failNodes.Store(true)
	if got, err := c.CaptureClusterSaturationSnapshotWithError(context.Background(), 1234.5, true, 5*time.Second, nil, nil); err == nil || got != nil {
		t.Fatalf("expected error and nil snapshot on non-200 nodes response, got snap=%+v err=%v", got, err)
	}
}

func TestNodeCapacityPointAndClusterSnapshotJSON(t *testing.T) {
	// NodeCapacityPoint: string epoch, fallback allocatable, numeric + quantity strings, filtering.
	rawPt := `{
		"epoch": "150.5",
		"allocatable": {
			"cpu": "500m",
			"memory": "64Gi",
			"nvidia.com/gpu": 4,
			"ephemeral-storage": "200Gi",
			"zero": 0,
			"neg": -2,
			"nilVal": null,
			"boolVal": true,
			"nanStr": "NaN"
		}
	}`
	var pt NodeCapacityPoint
	if err := json.Unmarshal([]byte(rawPt), &pt); err != nil {
		t.Fatalf("Unmarshal NodeCapacityPoint: %v", err)
	}
	if pt.Epoch != 150.5 || pt.Capacity["cpu"] != 0.5 || pt.Capacity["memory"] != 64 || pt.Capacity["nvidia.com/gpu"] != 4 {
		t.Fatalf("unexpected decoded NodeCapacityPoint: %+v", pt)
	}
	if len(pt.Capacity) != 3 {
		t.Fatalf("expected 3 filtered resources, got %+v", pt.Capacity)
	}

	// Numeric memory in capacity is preserved verbatim (already GiB), not divided by 1024^3.
	var numPt NodeCapacityPoint
	if err := json.Unmarshal([]byte(`{"epoch": 10, "capacity": {"memory": 32}}`), &numPt); err != nil {
		t.Fatalf("Unmarshal numeric NodeCapacityPoint: %v", err)
	}
	if numPt.Capacity["memory"] != 32 {
		t.Fatalf("numeric memory = %v, want 32", numPt.Capacity["memory"])
	}

	// Missing/invalid epoch returns error when decoding NodeCapacityPoint directly.
	var badPt NodeCapacityPoint
	if err := json.Unmarshal([]byte(`{"capacity": {"cpu": 4}}`), &badPt); err == nil {
		t.Fatal("expected error for missing epoch")
	}

	// ClusterSnapshot.UnmarshalJSON populates LegacyPriorityClassNames and skips invalid timeline entries.
	rawSnap := `{
		"capturedAtEpoch": 200,
		"nodes": [],
		"workloads": [
			{"metadata": {"name": "w-default"}, "spec": {"priorityClassName": "low"}},
			{"metadata": {"name": "w-ns", "namespace": "team"}, "spec": {"priorityClassName": "high"}}
		],
		"nodeCapacityTimeline": [
			null,
			{"epoch": "bad", "capacity": {"cpu": 1}},
			{"epoch": 100, "capacity": {"cpu": 8}}
		]
	}`
	snap, err := UnmarshalClusterSnapshot([]byte(rawSnap))
	if err != nil {
		t.Fatalf("UnmarshalClusterSnapshot: %v", err)
	}
	if snap.LegacyPriorityClassNames[[2]string{"default", "w-default"}] != "low" ||
		snap.LegacyPriorityClassNames[[2]string{"team", "w-ns"}] != "high" {
		t.Fatalf("unexpected LegacyPriorityClassNames: %+v", snap.LegacyPriorityClassNames)
	}
	if len(snap.NodeCapacityTimeline) != 1 || snap.NodeCapacityTimeline[0].Epoch != 100 {
		t.Fatalf("unexpected NodeCapacityTimeline: %+v", snap.NodeCapacityTimeline)
	}

	// UnmarshalClusterSnapshot accepts empty nodes/workloads, rejects {}, null, [].
	if _, err := UnmarshalClusterSnapshot([]byte(`{"nodes":[],"workloads":[]}`)); err != nil {
		t.Fatalf("expected empty nodes/workloads snapshot accepted: %v", err)
	}
	for _, invalid := range []string{`{}`, `null`, `[]`, `{"capturedAtEpoch": 1}`} {
		if _, err := UnmarshalClusterSnapshot([]byte(invalid)); err == nil {
			t.Errorf("expected UnmarshalClusterSnapshot(%s) to fail", invalid)
		}
	}
}

func TestChamberClientCRUDHelpersAndReadyz(t *testing.T) {
	var (
		mu             sync.Mutex
		requests       []string
		deleteColBody  metav1.DeleteOptions
		deleteObjBody  metav1.DeleteOptions
		readyzStatus   atomic.Int32
		patchSubresURL string
	)
	readyzStatus.Store(http.StatusOK)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		requests = append(requests, r.Method+" "+r.URL.RequestURI())
		mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/readyz":
			code := int(readyzStatus.Load())
			w.WriteHeader(code)
			if code == http.StatusOK {
				_, _ = w.Write([]byte("ok"))
			}
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ns1/configmaps/cm1":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "cm1", "namespace": "ns1"}})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ns1/configmaps":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "v1",
				"kind":       "ConfigMapList",
				"items":      []any{map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "cm1", "namespace": "ns1"}}},
			})
		case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/ns1/configmaps/cm1"):
			mu.Lock()
			if strings.HasSuffix(r.URL.Path, "/status") {
				patchSubresURL = r.URL.Path
			}
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "cm1", "namespace": "ns1"}})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/namespaces/ns1/configmaps/missing":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","message":"not found","code":404}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/namespaces/ns1/configmaps/cm1":
			mu.Lock()
			_ = json.Unmarshal(body, &deleteObjBody)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/namespaces/ns1/pods":
			mu.Lock()
			_ = json.Unmarshal(body, &deleteColBody)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		}
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)
	ctx := context.Background()

	if !c.ProbeReadyz(ctx, time.Second) {
		t.Fatal("expected ProbeReadyz == true")
	}
	readyzStatus.Store(http.StatusServiceUnavailable)
	if c.ProbeReadyz(ctx, time.Second) {
		t.Fatal("expected ProbeReadyz == false on 503")
	}
	var nilCC *ChamberClient
	if nilCC.ProbeReadyz(ctx, time.Second) {
		t.Fatal("expected nil ChamberClient.ProbeReadyz == false")
	}

	obj, err := c.GetUnstructured(ctx, "v1", "ConfigMap", "ns1", "cm1")
	if err != nil || obj.GetKind() != "ConfigMap" {
		t.Fatalf("GetUnstructured: obj=%+v err=%v", obj, err)
	}
	list, err := c.ListUnstructured(ctx, corev1.SchemeGroupVersion.WithResource("configmaps"), "ns1", metav1.ListOptions{})
	if err != nil || len(list) != 1 || list[0].GetName() != "cm1" {
		t.Fatalf("ListUnstructured: list=%+v err=%v", list, err)
	}
	if err := c.PatchObj(ctx, "v1", "ConfigMap", "ns1", "cm1", types.MergePatchType, []byte(`{"data":{"k":"v"}}`)); err != nil {
		t.Fatalf("PatchObj: %v", err)
	}
	if err := c.PatchObj(ctx, "v1", "ConfigMap", "ns1", "cm1", types.MergePatchType, struct{}{}, "status"); err != nil || patchSubresURL != "/api/v1/namespaces/ns1/configmaps/cm1/status" {
		t.Fatalf("PatchObj status: url=%q err=%v", patchSubresURL, err)
	}
	if err := c.DeleteObj(ctx, "v1", "ConfigMap", "ns1", "missing", true); err != nil {
		t.Fatalf("DeleteObj ignoreNotFound=true: %v", err)
	}
	err = c.DeleteObj(ctx, "v1", "ConfigMap", "ns1", "missing", false)
	if !IsStatusNotFound(err) {
		t.Fatalf("DeleteObj ignoreNotFound=false expected IsStatusNotFound, got: %v", err)
	}
	if err := c.DeleteObjWithOptions(ctx, "v1", "ConfigMap", "ns1", "cm1", metav1.DeleteOptions{
		PropagationPolicy: ptr.To(metav1.DeletePropagationForeground),
	}, false); err != nil {
		t.Fatalf("DeleteObjWithOptions: %v", err)
	}
	if deleteObjBody.PropagationPolicy == nil || *deleteObjBody.PropagationPolicy != metav1.DeletePropagationForeground {
		t.Fatalf("expected Foreground propagationPolicy on DeleteObjWithOptions, got %+v", deleteObjBody)
	}
	if err := c.DeleteCollectionByGVR(ctx, PodsV1GVR, "ns1", true); err != nil {
		t.Fatalf("DeleteCollectionByGVR background=true: %v", err)
	}
	if deleteColBody.PropagationPolicy == nil || *deleteColBody.PropagationPolicy != metav1.DeletePropagationBackground {
		t.Fatalf("expected Background propagationPolicy on DeleteCollectionByGVR, got %+v (requests=%v)", deleteColBody, requests)
	}
}

func TestPollLoopsReconnectOnTransientDropAndTypedQueueInference(t *testing.T) {
	// 1. WaitForCRDs triggers reconnectFn on transient dropped connection and succeeds.
	var crdReconnects atomic.Int32
	crdSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if crdReconnects.Load() == 0 {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"apiVersion": "apiextensions.k8s.io/v1",
			"kind":       "CustomResourceDefinitionList",
			"items": []any{
				map[string]any{
					"apiVersion": "apiextensions.k8s.io/v1",
					"kind":       "CustomResourceDefinition",
					"metadata":   map[string]any{"name": "workloads.kueue.x-k8s.io"},
					"status":     map[string]any{"conditions": []any{map[string]any{"type": "Established", "status": "True"}}},
				},
			},
		})
	}))
	defer crdSrv.Close()

	cCRD := newTestChamberClient(t, crdSrv.URL, func(context.Context) error {
		crdReconnects.Add(1)
		return nil
	})
	if err := cCRD.WaitForCRDs(context.Background(), []string{"workloads.kueue.x-k8s.io"}, 5*time.Second); err != nil {
		t.Fatalf("WaitForCRDs should reconnect and succeed: %v", err)
	}
	if crdReconnects.Load() < 1 {
		t.Fatalf("WaitForCRDs reconnects = %d, want >= 1", crdReconnects.Load())
	}

	// 2. SyncKWOKNodes poll loop triggers reconnectFn on transient drop and succeeds.
	var nodeListCalls atomic.Int32
	var nodeReconnects atomic.Int32
	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes" {
			call := nodeListCalls.Add(1)
			if call == 1 {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(&corev1.NodeList{})
				return
			}
			if nodeReconnects.Load() == 0 {
				conn, _, err := w.(http.Hijacker).Hijack()
				if err == nil {
					_ = conn.Close()
				}
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(&corev1.NodeList{
				Items: []corev1.Node{{
					ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"type": "kwok"}},
					Status: corev1.NodeStatus{
						Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
						Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
						Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
					},
				}},
			})
			return
		}
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	}))
	defer nodeSrv.Close()

	cNode := newTestChamberClient(t, nodeSrv.URL, func(context.Context) error {
		nodeReconnects.Add(1)
		return nil
	})
	err := cNode.SyncKWOKNodes(context.Background(), []*corev1.Node{{
		ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"type": "kwok"}},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
			Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
		},
	}}, false, 5*time.Second)
	if err != nil {
		t.Fatalf("SyncKWOKNodes should reconnect on poll drop and succeed: %v", err)
	}
	if nodeReconnects.Load() < 1 {
		t.Fatalf("SyncKWOKNodes poll reconnects = %d, want >= 1", nodeReconnects.Load())
	}

	// 3. ApplyAndWaitQueues infers Namespace/ClusterQueue/LocalQueue kinds when TypeMeta is empty.
	var mu sync.Mutex
	var appliedPaths []string
	qSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPatch:
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			appliedPaths = append(appliedPaths, r.URL.Path)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues":
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.ClusterQueueList{
				Items: []kueuev1beta2.ClusterQueue{{
					ObjectMeta: metav1.ObjectMeta{Name: "cq-typed"},
					Status: kueuev1beta2.ClusterQueueStatus{
						Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue}},
					},
				}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/localqueues":
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.LocalQueueList{
				Items: []kueuev1beta2.LocalQueue{{
					ObjectMeta: metav1.ObjectMeta{Name: "lq-typed", Namespace: "ns-typed"},
					Status: kueuev1beta2.LocalQueueStatus{
						Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue}},
					},
				}},
			})
		}
	}))
	defer qSrv.Close()

	cQ := newTestChamberClient(t, qSrv.URL, nil)
	// Pass typed structs with empty TypeMeta in reverse dependency order.
	nsObj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns-typed"}}
	cqObj := &kueuev1beta2.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cq-typed"}}
	lqObj := &kueuev1beta2.LocalQueue{ObjectMeta: metav1.ObjectMeta{Name: "lq-typed", Namespace: "ns-typed"}}
	if err := cQ.ApplyAndWaitQueues(context.Background(), []runtime.Object{lqObj, cqObj, nsObj}, 2*time.Second); err != nil {
		t.Fatalf("ApplyAndWaitQueues(empty TypeMeta): %v", err)
	}
	if len(appliedPaths) != 3 || appliedPaths[0] != "/api/v1/namespaces/ns-typed" {
		t.Fatalf("expected Namespace applied first, got %v", appliedPaths)
	}
	// Verify caller structs were not mutated.
	if nsObj.Kind != "" || cqObj.Kind != "" || lqObj.Kind != "" {
		t.Fatalf("ApplyAndWaitQueues mutated caller TypeMeta: ns=%q cq=%q lq=%q", nsObj.Kind, cqObj.Kind, lqObj.Kind)
	}
}

func TestSyncKWOKNodesT0NotReadyOmitsUnsetNodeInfoFields(t *testing.T) {
	if p := NewNodeSystemInfoPatch(corev1.NodeSystemInfo{}); p != nil {
		t.Fatalf("NewNodeSystemInfoPatch(empty) = %+v, want nil", p)
	}

	var mu sync.Mutex
	patches := make(map[string]map[string]any)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(&corev1.NodeList{
				Items: []corev1.Node{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "n-empty-info", Labels: map[string]string{"type": "kwok"}},
						Status: corev1.NodeStatus{
							Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}},
							Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
							Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
						},
					},
					{
						ObjectMeta: metav1.ObjectMeta{Name: "n-partial-info", Labels: map[string]string{"type": "kwok"}},
						Status: corev1.NodeStatus{
							Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}},
							Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
							Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
						},
					},
				},
			})
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/status"):
			var doc map[string]any
			_ = json.Unmarshal(body, &doc)
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/"), "/status")
			mu.Lock()
			patches[name] = doc
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
		case r.Method == http.MethodPatch:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		}
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)
	nodes := []*corev1.Node{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "n-empty-info",
				Labels:      map[string]string{"type": "kwok"},
				Annotations: map[string]string{nodeFailedAnnotationKey: "true"},
			},
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "n-partial-info",
				Labels:      map[string]string{"type": "kwok"},
				Annotations: map[string]string{nodeFailedAnnotationKey: "true"},
			},
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
				NodeInfo: corev1.NodeSystemInfo{
					KubeletVersion: "v1.32.0",
					Architecture:   "amd64",
				},
			},
		},
	}
	if err := c.SyncKWOKNodes(context.Background(), nodes, false, 5*time.Second); err != nil {
		t.Fatalf("SyncKWOKNodes: %v", err)
	}

	emptyStatus := patches["n-empty-info"]["status"].(map[string]any)
	if _, hasNodeInfo := emptyStatus["nodeInfo"]; hasNodeInfo {
		t.Fatalf("t0-NotReady patch with empty NodeInfo must omit nodeInfo entirely, got %+v", emptyStatus["nodeInfo"])
	}

	partialStatus := patches["n-partial-info"]["status"].(map[string]any)
	nodeInfo, ok := partialStatus["nodeInfo"].(map[string]any)
	if !ok {
		t.Fatalf("expected nodeInfo map in partial patch, got %+v", partialStatus)
	}
	if len(nodeInfo) != 2 || nodeInfo["kubeletVersion"] != "v1.32.0" || nodeInfo["architecture"] != "amd64" {
		t.Fatalf("partial NodeInfo patch emitted unexpected or empty fields: %+v", nodeInfo)
	}
}

func TestSSAApplyNodeStatusFallsBackOnEmptyNonNilCapacity(t *testing.T) {
	var ssaBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &ssaBody)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n-cap"}})
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n-cap"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("8"),
				corev1.ResourceMemory: resource.MustParse("32Gi"),
			},
			Capacity: corev1.ResourceList{}, // non-nil empty map
		},
	}
	if err := c.SSAApplyNodeStatus(context.Background(), node, nil, nil); err != nil {
		t.Fatalf("SSAApplyNodeStatus: %v", err)
	}
	stMap := ssaBody["status"].(map[string]any)
	capMap := stMap["capacity"].(map[string]any)
	if capMap["cpu"] != "8" || capMap["memory"] != "32Gi" {
		t.Fatalf("SSAApplyNodeStatus did not fall back to Allocatable on empty non-nil Capacity: %+v", capMap)
	}
}

func TestClusterSnapshotRoundTripGracefulDecodeAndClone(t *testing.T) {
	// 1. JSON round-trip preserves LegacyPriorityClassNames (only when PriorityClassRef == nil)
	// and SnapshotIsStale.
	orig := &ClusterSnapshot{
		CapturedAtEpoch: 456.75,
		SnapshotIsStale: true,
		Nodes: []corev1.Node{{
			ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"role": "worker"}},
		}},
		Pods: []corev1.Pod{{
			ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "ns1"},
		}},
		Workloads: []kueuev1beta2.Workload{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "w-default"},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "w-team", Namespace: "team-a"},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "w-v1beta2", Namespace: "team-a"},
				Spec: kueuev1beta2.WorkloadSpec{
					PriorityClassRef: &kueuev1beta2.PriorityClassRef{Name: "modern-pc"},
				},
			},
		},
		PriorityClasses: map[string]int32{"high": 100},
		NodeCapacityTimeline: []NodeCapacityPoint{
			{Epoch: 10.0, Capacity: map[string]float64{"cpu": 4}},
		},
		LegacyPriorityClassNames: map[[2]string]string{
			{"default", "w-default"}: "legacy-low",
			{"team-a", "w-team"}:     "legacy-high",
			{"team-a", "w-v1beta2"}:  "should-not-emit",
		},
	}

	raw, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("json.Marshal(orig): %v", err)
	}
	// Value marshal must also invoke MarshalJSON.
	if _, err := json.Marshal(*orig); err != nil {
		t.Fatalf("json.Marshal(*orig): %v", err)
	}
	var wire map[string]any
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatalf("unmarshal wire: %v", err)
	}
	if wire["snapshotIsStale"] != true {
		t.Fatalf("wire snapshotIsStale = %v, want true", wire["snapshotIsStale"])
	}
	wireWLs := wire["workloads"].([]any)
	if wireWLs[0].(map[string]any)["spec"].(map[string]any)["priorityClassName"] != "legacy-low" {
		t.Fatalf("wire w-default missing spec.priorityClassName: %+v", wireWLs[0])
	}
	if _, hasLegacy := wireWLs[2].(map[string]any)["spec"].(map[string]any)["priorityClassName"]; hasLegacy {
		t.Fatalf("wire w-v1beta2 with PriorityClassRef should not emit legacy priorityClassName: %+v", wireWLs[2])
	}

	decoded, err := UnmarshalClusterSnapshot(raw)
	if err != nil {
		t.Fatalf("UnmarshalClusterSnapshot round-trip: %v", err)
	}
	if !decoded.SnapshotIsStale || decoded.CapturedAtEpoch != 456.75 {
		t.Fatalf("round-trip metadata mismatch: stale=%v epoch=%v", decoded.SnapshotIsStale, decoded.CapturedAtEpoch)
	}
	if decoded.LegacyPriorityClassNames[[2]string{"default", "w-default"}] != "legacy-low" ||
		decoded.LegacyPriorityClassNames[[2]string{"team-a", "w-team"}] != "legacy-high" ||
		decoded.LegacyPriorityClassNames[[2]string{"team-a", "w-v1beta2"}] != "" {
		t.Fatalf("round-trip LegacyPriorityClassNames mismatch: %+v", decoded.LegacyPriorityClassNames)
	}

	// 2. Graceful decoding: string capturedAtEpoch, float priorityClasses, null/malformed slice entries.
	quirkyJSON := `{
		"capturedAtEpoch": "987.25",
		"snapshotIsStale": true,
		"priorityClasses": {"high": 100.0, "neg": -5.0, "badStr": "nope", "badBool": true},
		"nodes": [null, "malformed", {"metadata": {"name": "n-good"}}],
		"pods": [null, 42, {"metadata": {"name": "p-good", "namespace": "ns1"}}],
		"workloads": [null, "bad", {"metadata": {"name": "w-good"}, "spec": {"priorityClassName": "legacy-pc"}}]
	}`
	quirky, err := UnmarshalClusterSnapshot([]byte(quirkyJSON))
	if err != nil {
		t.Fatalf("UnmarshalClusterSnapshot quirky: %v", err)
	}
	if quirky.CapturedAtEpoch != 987.25 || !quirky.SnapshotIsStale {
		t.Fatalf("quirky epoch/stale = (%v, %v), want (987.25, true)", quirky.CapturedAtEpoch, quirky.SnapshotIsStale)
	}
	if len(quirky.PriorityClasses) != 2 || quirky.PriorityClasses["high"] != 100 || quirky.PriorityClasses["neg"] != -5 {
		t.Fatalf("quirky PriorityClasses = %+v, want {high:100, neg:-5}", quirky.PriorityClasses)
	}
	if len(quirky.Nodes) != 1 || quirky.Nodes[0].Name != "n-good" {
		t.Fatalf("quirky Nodes = %+v, want [n-good]", quirky.Nodes)
	}
	if len(quirky.Pods) != 1 || quirky.Pods[0].Name != "p-good" {
		t.Fatalf("quirky Pods = %+v, want [p-good]", quirky.Pods)
	}
	if len(quirky.Workloads) != 1 || quirky.Workloads[0].Name != "w-good" {
		t.Fatalf("quirky Workloads = %+v, want [w-good]", quirky.Workloads)
	}
	if quirky.LegacyPriorityClassNames[[2]string{"default", "w-good"}] != "legacy-pc" {
		t.Fatalf("quirky LegacyPriorityClassNames = %+v", quirky.LegacyPriorityClassNames)
	}

	// Null-only workloads slice must produce 0 workloads (no phantom zero Workload{}).
	nullOnly, err := UnmarshalClusterSnapshot([]byte(`{"workloads": [null]}`))
	if err != nil {
		t.Fatalf("UnmarshalClusterSnapshot null-only workloads: %v", err)
	}
	if len(nullOnly.Workloads) != 0 {
		t.Fatalf("workloads:[null] decoded %d phantom workload(s): %+v", len(nullOnly.Workloads), nullOnly.Workloads)
	}

	// 3. Clone isolates all mutations and handles nil safely.
	var nilSnap *ClusterSnapshot
	if nilSnap.Clone() != nil {
		t.Fatal("(*ClusterSnapshot)(nil).Clone() must return nil")
	}
	cloned := orig.Clone()
	cloned.CapturedAtEpoch = 999
	cloned.SnapshotIsStale = false
	cloned.Nodes[0].Labels["role"] = "mutated"
	cloned.Pods[0].Name = "mutated-pod"
	cloned.Workloads[2].Spec.PriorityClassRef.Name = "mutated-pc"
	cloned.PriorityClasses["high"] = 999
	cloned.NodeCapacityTimeline[0].Capacity["cpu"] = 999
	cloned.LegacyPriorityClassNames[[2]string{"default", "w-default"}] = "mutated-legacy"

	if orig.CapturedAtEpoch != 456.75 || !orig.SnapshotIsStale ||
		orig.Nodes[0].Labels["role"] != "worker" ||
		orig.Pods[0].Name != "p1" ||
		orig.Workloads[2].Spec.PriorityClassRef.Name != "modern-pc" ||
		orig.PriorityClasses["high"] != 100 ||
		orig.NodeCapacityTimeline[0].Capacity["cpu"] != 4 ||
		orig.LegacyPriorityClassNames[[2]string{"default", "w-default"}] != "legacy-low" {
		t.Fatalf("ClusterSnapshot.Clone did not isolate mutations; orig=%+v", orig)
	}
}

func TestApplyAndWaitQueuesSchemeGVKBackfillAndSSA(t *testing.T) {
	type recordedPatch struct {
		path string
		body map[string]any
	}
	var (
		mu      sync.Mutex
		patches []recordedPatch
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPatch:
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			_ = json.Unmarshal(raw, &body)
			mu.Lock()
			patches = append(patches, recordedPatch{path: r.URL.Path, body: body})
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(raw)
		case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues":
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.ClusterQueueList{
				Items: []kueuev1beta2.ClusterQueue{{
					ObjectMeta: metav1.ObjectMeta{Name: "cq-main"},
					Status: kueuev1beta2.ClusterQueueStatus{
						Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue}},
					},
				}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/localqueues":
			_ = json.NewEncoder(w).Encode(&kueuev1beta2.LocalQueueList{
				Items: []kueuev1beta2.LocalQueue{{
					ObjectMeta: metav1.ObjectMeta{Name: "lq-main", Namespace: "ai-team"},
					Status: kueuev1beta2.LocalQueueStatus{
						Conditions: []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue}},
					},
				}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)

	// 1. All 7 typed structs passed with completely empty TypeMeta in reverse dependency order.
	nsObj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ai-team"}}
	rfObj := &kueuev1beta2.ResourceFlavor{ObjectMeta: metav1.ObjectMeta{Name: "rf-gpu"}}
	cohortObj := &kueuev1beta2.Cohort{ObjectMeta: metav1.ObjectMeta{Name: "cohort-root"}}
	topoObj := &kueuev1beta2.Topology{ObjectMeta: metav1.ObjectMeta{Name: "topo-rack"}}
	pcObj := &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: "high-prio"}, Value: 1000}
	cqObj := &kueuev1beta2.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cq-main"}}
	lqObj := &kueuev1beta2.LocalQueue{ObjectMeta: metav1.ObjectMeta{Name: "lq-main", Namespace: "ai-team"}}

	docs := []runtime.Object{lqObj, cqObj, pcObj, topoObj, cohortObj, rfObj, nsObj}
	if err := c.ApplyAndWaitQueues(context.Background(), docs, 5*time.Second); err != nil {
		t.Fatalf("ApplyAndWaitQueues(empty TypeMeta): %v", err)
	}

	mu.Lock()
	gotPatches := append([]recordedPatch(nil), patches...)
	mu.Unlock()

	if len(gotPatches) != 7 {
		t.Fatalf("got %d SSA patches, want 7: %+v", len(gotPatches), gotPatches)
	}
	if gotPatches[0].path != "/api/v1/namespaces/ai-team" {
		t.Fatalf("wave 1 expected Namespace first, got %q", gotPatches[0].path)
	}
	prereqPaths := map[string]bool{
		"/apis/kueue.x-k8s.io/v1beta2/resourceflavors/rf-gpu":  true,
		"/apis/kueue.x-k8s.io/v1beta2/cohorts/cohort-root":     true,
		"/apis/kueue.x-k8s.io/v1beta2/topologies/topo-rack":    true,
		"/apis/scheduling.k8s.io/v1/priorityclasses/high-prio": true,
	}
	for _, p := range gotPatches[1:5] {
		if !prereqPaths[p.path] {
			t.Fatalf("wave 2 contained unexpected path %q (all=%+v)", p.path, gotPatches)
		}
	}
	queuePaths := map[string]bool{
		"/apis/kueue.x-k8s.io/v1beta2/clusterqueues/cq-main":                  true,
		"/apis/kueue.x-k8s.io/v1beta2/namespaces/ai-team/localqueues/lq-main": true,
	}
	for _, p := range gotPatches[5:7] {
		if !queuePaths[p.path] {
			t.Fatalf("wave 3 contained unexpected path %q (all=%+v)", p.path, gotPatches)
		}
	}

	wantGVKByPath := map[string][2]string{
		"/api/v1/namespaces/ai-team":                                          {"v1", "Namespace"},
		"/apis/kueue.x-k8s.io/v1beta2/resourceflavors/rf-gpu":                 {"kueue.x-k8s.io/v1beta2", "ResourceFlavor"},
		"/apis/kueue.x-k8s.io/v1beta2/cohorts/cohort-root":                    {"kueue.x-k8s.io/v1beta2", "Cohort"},
		"/apis/kueue.x-k8s.io/v1beta2/topologies/topo-rack":                   {"kueue.x-k8s.io/v1beta2", "Topology"},
		"/apis/scheduling.k8s.io/v1/priorityclasses/high-prio":                {"scheduling.k8s.io/v1", "PriorityClass"},
		"/apis/kueue.x-k8s.io/v1beta2/clusterqueues/cq-main":                  {"kueue.x-k8s.io/v1beta2", "ClusterQueue"},
		"/apis/kueue.x-k8s.io/v1beta2/namespaces/ai-team/localqueues/lq-main": {"kueue.x-k8s.io/v1beta2", "LocalQueue"},
	}
	for _, p := range gotPatches {
		want := wantGVKByPath[p.path]
		if p.body["apiVersion"] != want[0] || p.body["kind"] != want[1] {
			t.Errorf("patch %s had apiVersion=%v kind=%v, want %v/%v", p.path, p.body["apiVersion"], p.body["kind"], want[0], want[1])
		}
	}

	// Verify caller structs were never mutated.
	for _, obj := range docs {
		if gvk := obj.GetObjectKind().GroupVersionKind(); gvk.Version != "" || gvk.Kind != "" {
			t.Fatalf("ApplyAndWaitQueues mutated caller TypeMeta on %T: %+v", obj, gvk)
		}
	}

	// 2. Kind-only *kueuev1beta2.ClusterQueue gets canonical apiVersion in both URL and SSA JSON payload.
	mu.Lock()
	patches = nil
	mu.Unlock()
	kindOnlyCQ := &kueuev1beta2.ClusterQueue{
		TypeMeta:   metav1.TypeMeta{Kind: "ClusterQueue"},
		ObjectMeta: metav1.ObjectMeta{Name: "cq-kind-only"},
	}
	if err := c.SSAApply(context.Background(), kindOnlyCQ, ""); err != nil {
		t.Fatalf("SSAApply(kind-only ClusterQueue): %v", err)
	}
	mu.Lock()
	kindOnlyPatches := append([]recordedPatch(nil), patches...)
	mu.Unlock()
	if len(kindOnlyPatches) != 1 || kindOnlyPatches[0].path != "/apis/kueue.x-k8s.io/v1beta2/clusterqueues/cq-kind-only" {
		t.Fatalf("unexpected kind-only ClusterQueue patch: %+v", kindOnlyPatches)
	}
	if kindOnlyPatches[0].body["apiVersion"] != "kueue.x-k8s.io/v1beta2" || kindOnlyPatches[0].body["kind"] != "ClusterQueue" {
		t.Fatalf("kind-only ClusterQueue payload missing canonical GVK: %+v", kindOnlyPatches[0].body)
	}
	if kindOnlyCQ.APIVersion != "" {
		t.Fatalf("SSAApply mutated caller kind-only ClusterQueue.APIVersion = %q", kindOnlyCQ.APIVersion)
	}

	// 3. SSAPatchStatus also backfills missing TypeMeta without mutating caller struct or emitting spec.
	mu.Lock()
	patches = nil
	mu.Unlock()
	wlStatus := &kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl-empty-tm", Namespace: "ai-team"},
		Status: kueuev1beta2.WorkloadStatus{
			Admission: &kueuev1beta2.Admission{ClusterQueue: "cq-main"},
		},
	}
	if err := c.SSAPatchStatus(context.Background(), wlStatus, kueueAdmissionManager); err != nil {
		t.Fatalf("SSAPatchStatus(empty TypeMeta Workload): %v", err)
	}
	mu.Lock()
	statusPatches := append([]recordedPatch(nil), patches...)
	mu.Unlock()
	if len(statusPatches) != 1 || statusPatches[0].path != "/apis/kueue.x-k8s.io/v1beta2/namespaces/ai-team/workloads/wl-empty-tm/status" {
		t.Fatalf("unexpected SSAPatchStatus patch: %+v", statusPatches)
	}
	if statusPatches[0].body["apiVersion"] != "kueue.x-k8s.io/v1beta2" || statusPatches[0].body["kind"] != "Workload" {
		t.Fatalf("SSAPatchStatus payload missing canonical GVK: %+v", statusPatches[0].body)
	}
	if _, hasSpec := statusPatches[0].body["spec"]; hasSpec {
		t.Fatalf("SSAPatchStatus unexpectedly emitted spec: %+v", statusPatches[0].body)
	}
	if wlStatus.APIVersion != "" || wlStatus.Kind != "" {
		t.Fatalf("SSAPatchStatus mutated caller TypeMeta: %+v", wlStatus.TypeMeta)
	}
}

func TestSyncKWOKNodesPopulatesEmptyLiveCapacity(t *testing.T) {
	var (
		mu             sync.Mutex
		statusSSABody  = make(map[string]map[string]any)
		statusSSACType = make(map[string]string)
		mergePatches   int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			// Live nodes have matching allocatable, but nil or empty capacity.
			_ = json.NewEncoder(w).Encode(&corev1.NodeList{
				Items: []corev1.Node{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "n-nil-cap", Labels: map[string]string{"type": "kwok"}},
						Status: corev1.NodeStatus{
							Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
							Allocatable: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("8"),
								corev1.ResourceMemory: resource.MustParse("32Gi"),
							},
							Capacity: nil,
						},
					},
					{
						ObjectMeta: metav1.ObjectMeta{Name: "n-empty-cap", Labels: map[string]string{"type": "kwok"}},
						Status: corev1.NodeStatus{
							Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
							Allocatable: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("4"),
								corev1.ResourceMemory: resource.MustParse("16Gi"),
							},
							Capacity: corev1.ResourceList{},
						},
					},
				},
			})
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/status"):
			var doc map[string]any
			_ = json.Unmarshal(body, &doc)
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/"), "/status")
			mu.Lock()
			if r.Header.Get("Content-Type") == string(types.MergePatchType) {
				mergePatches++
			} else {
				statusSSABody[name] = doc
				statusSSACType[name] = r.Header.Get("Content-Type")
			}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(&corev1.Node{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
				ObjectMeta: metav1.ObjectMeta{Name: name},
			})
		case r.Method == http.MethodPatch:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)
	nodes := []*corev1.Node{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "n-nil-cap", Labels: map[string]string{"type": "kwok"}},
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("8"),
					corev1.ResourceMemory: resource.MustParse("32Gi"),
				},
				Capacity: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("8"),
					corev1.ResourceMemory: resource.MustParse("32Gi"),
				},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "n-empty-cap", Labels: map[string]string{"type": "kwok"}},
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("16Gi"),
				},
				// Target Capacity omitted: expectedCap falls back to Allocatable.
			},
		},
	}

	if err := c.SyncKWOKNodes(context.Background(), nodes, false, 5*time.Second); err != nil {
		t.Fatalf("SyncKWOKNodes: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if mergePatches != 0 {
		t.Fatalf("expected 0 stale-key merge patches, got %d", mergePatches)
	}
	for _, tc := range []struct {
		name string
		cpu  string
		mem  string
	}{
		{"n-nil-cap", "8", "32Gi"},
		{"n-empty-cap", "4", "16Gi"},
	} {
		if statusSSACType[tc.name] != string(types.ApplyPatchType) {
			t.Fatalf("%s: expected SSAApplyNodeStatus (%q), got %q", tc.name, types.ApplyPatchType, statusSSACType[tc.name])
		}
		st, _ := statusSSABody[tc.name]["status"].(map[string]any)
		capMap, _ := st["capacity"].(map[string]any)
		if capMap["cpu"] != tc.cpu || capMap["memory"] != tc.mem {
			t.Fatalf("%s: populated status.capacity = %+v, want cpu=%s memory=%s", tc.name, capMap, tc.cpu, tc.mem)
		}
	}
}
