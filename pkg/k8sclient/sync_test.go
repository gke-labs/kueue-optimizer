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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestSyncKWOKNodesPreservesPodCIDRStampsNotReadyAndCleansStale(t *testing.T) {
	var (
		mu              sync.Mutex
		appliedNodes    = make(map[string]map[string]any)
		statusMergeBody = make(map[string][]map[string]any)
		statusSSABody   = make(map[string]map[string]any)
		deletedNodes    []string
	)
	var listCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			call := listCalls.Add(1)
			if call == 1 {
				// Pre-existing nodes before sync: node-a has immutable podCIDR/podCIDRs;
				// node-stale is an old KWOK node to delete; node-failed has stale gpu key.
				resp := map[string]any{
					"items": []any{
						map[string]any{
							"metadata": map[string]any{"name": "node-a", "labels": map[string]any{"type": "kwok"}},
							"spec":     map[string]any{"podCIDR": "10.244.0.0/24", "podCIDRs": []any{"10.244.0.0/24"}},
						},
						map[string]any{
							"metadata": map[string]any{"name": "node-stale", "labels": map[string]any{"type": "kwok"}},
						},
						map[string]any{
							"metadata": map[string]any{"name": "node-failed", "labels": map[string]any{"type": "kwok"}},
							"status": map[string]any{
								"allocatable": map[string]any{"cpu": "4", "nvidia.com/gpu": "8", "ephemeral-storage": "100Gi"},
								"capacity":    map[string]any{"cpu": "4", "nvidia.com/gpu": "8", "ephemeral-storage": "100Gi"},
							},
						},
					},
				}
				_ = json.NewEncoder(w).Encode(resp)
				return
			}
			// Subsequent poll: node-a Ready=True (with stale gpu key + ephemeral-storage),
			// node-failed Ready=False, node-stale still present on first poll for deletion.
			resp := map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "node-a", "labels": map[string]any{"type": "kwok"}},
						"status": map[string]any{
							"conditions":  []any{map[string]any{"type": "Ready", "status": "True"}},
							"allocatable": map[string]any{"cpu": "8", "nvidia.com/gpu": "4", "ephemeral-storage": "50Gi"},
							"capacity":    map[string]any{"cpu": "8", "nvidia.com/gpu": "4", "ephemeral-storage": "50Gi"},
						},
					},
					map[string]any{
						"metadata": map[string]any{"name": "node-failed", "labels": map[string]any{"type": "kwok"}},
						"status": map[string]any{
							"conditions":  []any{map[string]any{"type": "Ready", "status": "False"}},
							"allocatable": map[string]any{"cpu": "4"},
							"capacity":    map[string]any{"cpu": "4"},
						},
					},
					map[string]any{
						"metadata": map[string]any{"name": "node-stale", "labels": map[string]any{"type": "kwok"}},
					},
				},
			}
			_ = json.NewEncoder(w).Encode(resp)

		case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/api/v1/nodes/") && !strings.HasSuffix(r.URL.Path, "/status"):
			var doc map[string]any
			_ = json.Unmarshal(body, &doc)
			name := strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/")
			appliedNodes[name] = doc
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)

		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/status"):
			var doc map[string]any
			_ = json.Unmarshal(body, &doc)
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/"), "/status")
			if r.Header.Get("Content-Type") == contentTypeMergePatchJSON {
				statusMergeBody[name] = append(statusMergeBody[name], doc)
			} else {
				statusSSABody[name] = doc
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "Node", "metadata": map[string]any{"name": name}})

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v1/nodes/"):
			deletedNodes = append(deletedNodes, strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/"))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)
	nodes := []map[string]any{
		{
			"apiVersion": "v1",
			"kind":       "Node",
			"metadata":   map[string]any{"name": "node-a", "labels": map[string]any{"type": "kwok"}},
			"spec":       map[string]any{"podCIDR": "10.100.0.0/24"}, // must be overwritten with existing 10.244.0.0/24
			"status": map[string]any{
				"allocatable": map[string]any{"cpu": "4"},
				"capacity":    map[string]any{"cpu": "4"},
			},
		},
		{
			"apiVersion": "v1",
			"kind":       "Node",
			"metadata": map[string]any{
				"name":        "node-failed",
				"labels":      map[string]any{"type": "kwok"},
				"annotations": map[string]any{"kueue-optimizer.gke.io/node-failed": "true"},
			},
			"status": map[string]any{
				"allocatable": map[string]any{"cpu": "4"},
				"capacity":    map[string]any{"cpu": "4"},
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
	// Verify node-failed received not-ready taint and immediate Ready=False merge patch with stale key nulled.
	taintsF := appliedNodes["node-failed"]["spec"].(map[string]any)["taints"].([]any)
	if len(taintsF) != 1 || taintsF[0].(map[string]any)["key"] != "node.kubernetes.io/not-ready" {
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
		switch {
		case r.Method == http.MethodPatch:
			body, _ := io.ReadAll(r.Body)
			applySeq = append(applySeq, r.URL.Path)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues":
			status := "False"
			reason := "FlavorNotFound"
			if cqActive.Load() {
				status = "True"
				reason = "Ready"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "cq1"},
						"status":   map[string]any{"conditions": []any{map[string]any{"type": "Active", "status": status, "reason": reason, "message": "missing flavor"}}},
					},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/localqueues":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "lq1", "namespace": "ai-lab"},
						"status":   map[string]any{"conditions": []any{map[string]any{"type": "Active", "status": "True"}}},
					},
				},
			})
		}
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)
	docs := []map[string]any{
		{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "LocalQueue", "metadata": map[string]any{"name": "lq1", "namespace": "ai-lab"}},
		{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": map[string]any{"name": "rf1"}},
		{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "ai-lab"}},
		{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue", "metadata": map[string]any{"name": "cq1"}},
	}

	// First verify timeout diagnostics when CQ is not Active.
	err := c.ApplyAndWaitQueues(context.Background(), docs, 20*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "ClusterQueue/cq1: status=False, reason=FlavorNotFound, message=missing flavor") {
		t.Fatalf("expected rich timeout diagnostics, got: %v", err)
	}
	// Verify 3-wave order: Namespace -> ResourceFlavor -> CQ/LQ.
	if len(applySeq) != 4 || applySeq[0] != "/api/v1/namespaces/ai-lab" || applySeq[1] != "/apis/kueue.x-k8s.io/v1beta2/resourceflavors/rf1" {
		t.Fatalf("unexpected apply wave order: %v", applySeq)
	}

	// Now flip CQ to Active=True and verify success.
	cqActive.Store(true)
	if err := c.ApplyAndWaitQueues(context.Background(), docs, time.Second); err != nil {
		t.Fatalf("ApplyAndWaitQueues active failed: %v", err)
	}
}

func TestWaitForPodsRunningFailFastAndSuccess(t *testing.T) {
	var mode atomic.Int32 // 0 = failed, 1 = running+not-ready, 2 = running+ready
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 0:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "p1", "namespace": "ns1"},
						"status":   map[string]any{"phase": "Failed", "reason": "Evicted", "message": "OOM"},
					},
				},
			})
		case 1:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "p1", "namespace": "ns1"},
						"status":   map[string]any{"phase": "Running"},
					},
				},
			})
		case 2:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "p1", "namespace": "ns1"},
						"status": map[string]any{
							"phase":      "Running",
							"conditions": []any{map[string]any{"type": "Ready", "status": "True"}},
						},
					},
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
}

func TestWaitForCRDsClearNamespaceAndPreAdmittedWorkload(t *testing.T) {
	var (
		mu             sync.Mutex
		deletedPaths   []string
		statusFM       string
		statusPatchURL string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/apis/apiextensions.k8s.io/v1/customresourcedefinitions":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "workloads.kueue.x-k8s.io"},
						"status":   map[string]any{"conditions": []any{map[string]any{"type": "Established", "status": "True"}}},
					},
				},
			})
		case r.Method == http.MethodDelete:
			deletedPaths = append(deletedPaths, r.URL.Path)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
		case r.Method == http.MethodPatch:
			body, _ := io.ReadAll(r.Body)
			if strings.HasSuffix(r.URL.Path, "/status") {
				statusPatchURL = r.URL.Path
				statusFM = r.URL.Query().Get("fieldManager")
			}
			w.Header().Set("Content-Type", "application/json")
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

	wlDoc := map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata":   map[string]any{"name": "wl-1", "namespace": "ai-lab"},
	}
	stObj := map[string]any{"admission": map[string]any{"clusterQueue": "cq1"}}
	if err := c.ApplyPreAdmittedWorkload(context.Background(), wlDoc, stObj); err != nil {
		t.Fatalf("ApplyPreAdmittedWorkload: %v", err)
	}
	if statusFM != "kueue-admission" || statusPatchURL != "/apis/kueue.x-k8s.io/v1beta2/namespaces/ai-lab/workloads/wl-1/status" {
		t.Fatalf("status patch = (%q, fm=%q)", statusPatchURL, statusFM)
	}
}

func TestCaptureClusterSaturationSnapshotFallbackAndError(t *testing.T) {
	var failNodes atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/nodes":
			if failNodes.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{map[string]any{"metadata": map[string]any{"name": "n1"}}}})
		case "/apis/kueue.x-k8s.io/v1beta2/workloads":
			w.WriteHeader(http.StatusNotFound)
		case "/apis/kueue.x-k8s.io/v1beta1/workloads":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "serving-1", "namespace": "ns1"},
						"status": map[string]any{
							"conditions": []any{map[string]any{"type": "Finished", "status": "True", "reason": "OwnerNotFound"}},
						},
					},
				},
			})
		case "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{map[string]any{"metadata": map[string]any{"name": "p1"}}}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, nil)
	retired := []map[string]any{
		{
			"metadata": map[string]any{"name": "serving-1", "namespace": "ns1"},
			"status":   map[string]any{"retiredMarker": true},
		},
		{
			"metadata": map[string]any{"name": "serving-2", "namespace": "ns1"},
			"status":   map[string]any{"retiredMarker": true},
		},
	}
	timeline := []map[string]any{{"t": 0.0}, {"t": 10.0}}

	snap := c.CaptureClusterSaturationSnapshot(context.Background(), 1234.5, true, 5*time.Second, retired, timeline)
	if snap == nil {
		t.Fatal("expected non-nil saturation snapshot via v1beta1 fallback")
	}
	if snap["capturedAtEpoch"] != 1234.5 {
		t.Fatalf("capturedAtEpoch = %v, want 1234.5", snap["capturedAtEpoch"])
	}
	wls := snap["workloads"].([]map[string]any)
	if len(wls) != 2 || wls[0]["status"].(map[string]any)["retiredMarker"] != true {
		t.Fatalf("expected retired serving workloads merged, got %+v", wls)
	}
	if tl := snap["nodeCapacityTimeline"].([]map[string]any); len(tl) != 2 {
		t.Fatalf("expected 2 timeline entries, got %+v", tl)
	}

	// Any non-200 response returns nil.
	failNodes.Store(true)
	if got := c.CaptureClusterSaturationSnapshot(context.Background(), 1234.5, true, 5*time.Second, nil, nil); got != nil {
		t.Fatalf("expected nil snapshot on non-200 nodes response, got %+v", got)
	}
}

func TestChamberClientCRUDHelpersAndReadyz(t *testing.T) {
	var (
		mu       sync.Mutex
		requests []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests = append(requests, r.Method+" "+r.URL.RequestURI())
		mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/readyz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/ns1/configmaps/cm1":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "cm1", "namespace": "ns1"}})
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/namespaces/ns1/configmaps/cm1":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "cm1", "namespace": "ns1"}})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/namespaces/ns1/configmaps/missing":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","message":"not found","code":404}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/namespaces/ns1/pods":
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
	obj, err := c.GetObj(ctx, "v1", "ConfigMap", "ns1", "cm1")
	if err != nil || obj["kind"] != "ConfigMap" {
		t.Fatalf("GetObj: obj=%+v err=%v", obj, err)
	}
	if err := c.MergePatch(ctx, "v1", "ConfigMap", "ns1", "cm1", map[string]any{"data": map[string]any{"k": "v"}}); err != nil {
		t.Fatalf("MergePatch: %v", err)
	}
	if err := c.DeleteObj(ctx, "v1", "ConfigMap", "ns1", "missing", true); err != nil {
		t.Fatalf("DeleteObj ignoreNotFound=true: %v", err)
	}
	err = c.DeleteObj(ctx, "v1", "ConfigMap", "ns1", "missing", false)
	if !IsStatusNotFound(err) {
		t.Fatalf("DeleteObj ignoreNotFound=false expected IsStatusNotFound, got: %v", err)
	}
	if err := c.DeleteCollection(ctx, "/api/v1/namespaces/ns1/pods", true); err != nil {
		t.Fatalf("DeleteCollection background=true: %v", err)
	}
	foundBG := false
	for _, req := range requests {
		if req == "DELETE /api/v1/namespaces/ns1/pods?propagationPolicy=Background" {
			foundBG = true
		}
	}
	if !foundBG {
		t.Fatalf("expected propagationPolicy=Background DELETE, requests=%v", requests)
	}
}
