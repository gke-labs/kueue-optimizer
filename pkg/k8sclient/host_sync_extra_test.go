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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	fakediscovery "k8s.io/client-go/discovery/fake"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/remotecommand"
)

func TestHostClientDeleteNamespaceCases(t *testing.T) {
	// 1. 404 on Delete returns nil immediately.
	cs404 := fake.NewSimpleClientset()
	hc404 := NewHostClientFromClients(&rest.Config{Host: "https://host"}, cs404, nil)
	hc404.deletePollInterval = 5 * time.Millisecond
	if err := hc404.DeleteNamespace(context.Background(), "missing"); err != nil {
		t.Fatalf("DeleteNamespace 404: %v", err)
	}

	// 2. Immediate delete (Delete removes object from tracker; first Get returns 404).
	csImm := fake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "imm"}})
	hcImm := NewHostClientFromClients(&rest.Config{Host: "https://host"}, csImm, nil)
	hcImm.deletePollInterval = 5 * time.Millisecond
	if err := hcImm.DeleteNamespace(context.Background(), "imm"); err != nil {
		t.Fatalf("DeleteNamespace immediate: %v", err)
	}

	// 3. Polling until 404 (first 2 Gets return Terminating, 3rd returns NotFound).
	csPoll := fake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "slow"}})
	var getCount atomic.Int32
	csPoll.PrependReactor("get", "namespaces", func(action k8stesting.Action) (bool, runtime.Object, error) {
		n := getCount.Add(1)
		if n <= 2 {
			return true, &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{Name: "slow"},
				Status:     corev1.NamespaceStatus{Phase: corev1.NamespaceTerminating},
			}, nil
		}
		return true, nil, apierrors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, "slow")
	})
	hcPoll := NewHostClientFromClients(&rest.Config{Host: "https://host"}, csPoll, nil)
	hcPoll.deletePollInterval = 5 * time.Millisecond
	if err := hcPoll.DeleteNamespace(context.Background(), "slow"); err != nil {
		t.Fatalf("DeleteNamespace polling: %v", err)
	}
	if getCount.Load() != 3 {
		t.Fatalf("DeleteNamespace poll count = %d, want 3", getCount.Load())
	}

	// 4. Context cancellation while terminating returns context.Canceled promptly.
	csCancel := fake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "stuck"}})
	csCancel.PrependReactor("get", "namespaces", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "stuck"}}, nil
	})
	hcCancel := NewHostClientFromClients(&rest.Config{Host: "https://host"}, csCancel, nil)
	hcCancel.deletePollInterval = 5 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	err := hcCancel.DeleteNamespace(ctx, "stuck")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("DeleteNamespace cancel err = %v, want context.Canceled", err)
	}
}

func TestHostClientServiceProxyGetReturnsRawBodyOnHTTPError(t *testing.T) {
	promErrBody := `{"status":"error","errorType":"bad_data","error":"exceeded maximum resolution"}`
	srvErrBody := `{"status":"error","errorType":"internal","error":"storage unavailable"}`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/ok"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"success","data":{}}`))
		case strings.Contains(r.URL.Path, "/bad"):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(promErrBody))
		case strings.Contains(r.URL.Path, "/fail500"):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(srvErrBody))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hc, err := NewHostClientFromConfig(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatalf("NewHostClientFromConfig: %v", err)
	}

	raw, err := hc.ServiceProxyGet(context.Background(), "ch1", "http", "prometheus", "9090", "/ok", map[string]string{"query": "up"})
	if err != nil || !strings.Contains(string(raw), `"status":"success"`) {
		t.Fatalf("ServiceProxyGet 200: raw=%q err=%v", string(raw), err)
	}

	raw400, err400 := hc.ServiceProxyGet(context.Background(), "ch1", "http", "prometheus", "9090", "/bad", nil)
	if err400 == nil {
		t.Fatal("expected error on HTTP 400")
	}
	if string(raw400) != promErrBody {
		t.Fatalf("ServiceProxyGet 400 raw = %q, want %q", string(raw400), promErrBody)
	}

	raw500, err500 := hc.ServiceProxyGet(context.Background(), "ch1", "http", "prometheus", "9090", "/fail500", nil)
	if err500 == nil {
		t.Fatal("expected error on HTTP 500")
	}
	if string(raw500) != srvErrBody {
		t.Fatalf("ServiceProxyGet 500 raw = %q, want %q", string(raw500), srvErrBody)
	}
}

type fakeRemoteExecutor struct {
	stdout string
	stderr string
	err    error
}

func (f *fakeRemoteExecutor) Stream(_ remotecommand.StreamOptions) error {
	return f.StreamWithContext(context.Background(), remotecommand.StreamOptions{})
}

func (f *fakeRemoteExecutor) StreamWithContext(_ context.Context, opts remotecommand.StreamOptions) error {
	if opts.Stdout != nil && f.stdout != "" {
		_, _ = io.WriteString(opts.Stdout, f.stdout)
	}
	if opts.Stderr != nil && f.stderr != "" {
		_, _ = io.WriteString(opts.Stderr, f.stderr)
	}
	return f.err
}

func TestHostClientExecInDeployment(t *testing.T) {
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "kwok-api", Namespace: "ch1"},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "api-0", Namespace: "ch1", Labels: map[string]string{"app": "api"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "apiserver"}}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	cs := fake.NewSimpleClientset(dep, pod)
	hc := NewHostClientFromClients(&rest.Config{Host: "https://host.local"}, cs, nil)

	var seenURL string
	hc.newExecExecutor = func(_ *rest.Config, reqURL *url.URL) (remotecommand.Executor, error) {
		seenURL = reqURL.String()
		return &fakeRemoteExecutor{stdout: "hello\n", stderr: "warn\n"}, nil
	}

	if _, _, err := hc.ExecInDeployment(context.Background(), "ch1", "kwok-api", "", nil); err == nil {
		t.Fatal("expected error for empty exec command")
	}
	out, errOut, err := hc.ExecInDeployment(context.Background(), "ch1", "kwok-api", "", []string{"echo", "hello"})
	if err != nil || out != "hello\n" || errOut != "warn\n" {
		t.Fatalf("ExecInDeployment = (%q, %q, %v)", out, errOut, err)
	}
	if !strings.Contains(seenURL, "/api/v1/namespaces/ch1/pods/api-0/exec") || !strings.Contains(seenURL, "container=apiserver") {
		t.Fatalf("unexpected exec URL: %s", seenURL)
	}
}

func TestDiscoveryRESTMapperFallbackHostAndChamber(t *testing.T) {
	// 1. HostClient.SSAApplyDocs consults discovery for unknown CRDs.
	cs := fake.NewSimpleClientset()
	fakeDisc := cs.Discovery().(*fakediscovery.FakeDiscovery)
	fakeDisc.Resources = []*metav1.APIResourceList{
		{
			GroupVersion: "example.com/v1",
			APIResources: []metav1.APIResource{
				{Name: "clusterwidgets", SingularName: "clusterwidget", Namespaced: false, Kind: "ClusterWidget"},
				{Name: "policies", SingularName: "policy", Namespaced: true, Kind: "Policy"},
			},
		},
	}
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	var patches []string
	dyn.PrependReactor("patch", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
		pa := action.(k8stesting.PatchAction)
		patches = append(patches, pa.GetNamespace()+"/"+pa.GetResource().Resource+"/"+pa.GetName())
		return true, &unstructured.Unstructured{}, nil
	})
	hc := NewHostClientFromClients(&rest.Config{Host: "https://host.local"}, cs, dyn)
	err := hc.SSAApplyDocs(context.Background(), []*unstructured.Unstructured{
		{Object: map[string]any{"apiVersion": "example.com/v1", "kind": "ClusterWidget", "metadata": map[string]any{"name": "cw1"}}},
		{Object: map[string]any{"apiVersion": "example.com/v1", "kind": "Policy", "metadata": map[string]any{"name": "p1"}}},
		{Object: map[string]any{"apiVersion": "unknown.io/v1", "kind": "Gadget", "metadata": map[string]any{"name": "g1"}}},
	}, "fm")
	if err != nil {
		t.Fatalf("HostClient.SSAApplyDocs with discovery: %v", err)
	}
	want := []string{"/clusterwidgets/cw1", "default/policies/p1", "default/gadgets/g1"}
	if strings.Join(patches, ",") != strings.Join(want, ",") {
		t.Fatalf("HostClient discovery patches = %v, want %v", patches, want)
	}

	// 2. ChamberClient.SSAApplyDoc consults discovery for unknown CRDs.
	var mu sync.Mutex
	var chamberPaths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api":
			_ = json.NewEncoder(w).Encode(metav1.APIVersions{Versions: []string{"v1"}})
		case "/api/v1":
			_ = json.NewEncoder(w).Encode(metav1.APIResourceList{GroupVersion: "v1"})
		case "/apis":
			_ = json.NewEncoder(w).Encode(metav1.APIGroupList{
				Groups: []metav1.APIGroup{{
					Name:             "example.com",
					Versions:         []metav1.GroupVersionForDiscovery{{GroupVersion: "example.com/v1", Version: "v1"}},
					PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "example.com/v1", Version: "v1"},
				}},
			})
		case "/apis/example.com/v1":
			_ = json.NewEncoder(w).Encode(metav1.APIResourceList{
				GroupVersion: "example.com/v1",
				APIResources: []metav1.APIResource{
					{Name: "clusterwidgets", Namespaced: false, Kind: "ClusterWidget"},
					{Name: "policies", Namespaced: true, Kind: "Policy"},
				},
			})
		default:
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			chamberPaths = append(chamberPaths, r.URL.Path)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			if len(body) > 0 {
				_, _ = w.Write(body)
			} else {
				_, _ = w.Write([]byte(`{"apiVersion":"example.com/v1","kind":"ClusterWidget","metadata":{"name":"ok"}}`))
			}
		}
	}))
	defer srv.Close()

	cc := newTestChamberClient(t, srv.URL, nil)
	cc.SetWorkloadNamespace("team-x")
	if err := cc.SSAApply(context.Background(), &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "example.com/v1",
		"kind":       "ClusterWidget",
		"metadata":   map[string]any{"name": "cw1"},
	}}, ""); err != nil {
		t.Fatalf("ChamberClient ClusterWidget SSA: %v", err)
	}
	if err := cc.SSAApply(context.Background(), &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "example.com/v1",
		"kind":       "Policy",
		"metadata":   map[string]any{"name": "p1"},
	}}, ""); err != nil {
		t.Fatalf("ChamberClient Policy SSA: %v", err)
	}
	mu.Lock()
	gotChamber := strings.Join(chamberPaths, ",")
	mu.Unlock()
	if gotChamber != "/apis/example.com/v1/clusterwidgets/cw1,/apis/example.com/v1/namespaces/team-x/policies/p1" {
		t.Fatalf("ChamberClient discovery paths = %s", gotChamber)
	}
}

func TestWaitLoopsBoundHungRequestsToTimeout(t *testing.T) {
	var listNodesOnce atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes" && listNodesOnce.CompareAndSwap(false, true) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(&corev1.NodeList{})
			return
		}
		if r.Method == http.MethodPatch {
			body, _ := io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			if len(body) > 0 {
				_, _ = w.Write(body)
			} else {
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Success"}`))
			}
			return
		}
		// Hang until request context expires.
		<-r.Context().Done()
	}))
	defer srv.Close()

	cc := newTestChamberClient(t, srv.URL, nil)
	const waitTimeout = 50 * time.Millisecond
	const maxAllowed = 600 * time.Millisecond

	start := time.Now()
	if err := cc.WaitForCRDs(context.Background(), []string{"workloads.kueue.x-k8s.io"}, waitTimeout); err == nil {
		t.Fatal("WaitForCRDs expected timeout")
	}
	if d := time.Since(start); d > maxAllowed {
		t.Fatalf("WaitForCRDs overshot deadline: took %v", d)
	}

	start = time.Now()
	err := cc.ApplyAndWaitQueues(context.Background(), []runtime.Object{
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue", "metadata": map[string]any{"name": "cq1"},
		}},
	}, waitTimeout)
	if err == nil {
		t.Fatal("ApplyAndWaitQueues expected timeout")
	}
	if d := time.Since(start); d > maxAllowed {
		t.Fatalf("ApplyAndWaitQueues overshot deadline: took %v", d)
	}

	start = time.Now()
	err = cc.WaitForPodsRunning(context.Background(), [][2]string{{"ns1", "p1"}}, waitTimeout, true)
	if err == nil {
		t.Fatal("WaitForPodsRunning expected timeout")
	}
	if d := time.Since(start); d > maxAllowed {
		t.Fatalf("WaitForPodsRunning overshot deadline: took %v", d)
	}

	start = time.Now()
	err = cc.SyncKWOKNodes(context.Background(), []*corev1.Node{
		{ObjectMeta: metav1.ObjectMeta{Name: "n1"}},
	}, false, waitTimeout)
	if err == nil {
		t.Fatal("SyncKWOKNodes expected timeout")
	}
	if d := time.Since(start); d > maxAllowed {
		t.Fatalf("SyncKWOKNodes overshot deadline: took %v", d)
	}
}

func TestSyncKWOKNodesQuantityEquivalenceAndSilentFailureFixes(t *testing.T) {
	// 1. Quantity equivalence: actual "1" / "1Gi" matches expected "1000m" / "1024Mi" with zero status patches.
	var statusPatches atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(&corev1.NodeList{
				Items: []corev1.Node{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"type": "kwok"}},
						Status: corev1.NodeStatus{
							Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
							Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
							Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi")},
						},
					},
				},
			})
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/status"):
			body, _ := io.ReadAll(r.Body)
			statusPatches.Add(1)
			w.WriteHeader(http.StatusOK)
			if len(body) > 0 {
				_, _ = w.Write(body)
			} else {
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Node","metadata":{"name":"n1"}}`))
			}
		case r.Method == http.MethodPatch:
			body, _ := io.ReadAll(r.Body)
			w.WriteHeader(http.StatusOK)
			if len(body) > 0 {
				_, _ = w.Write(body)
			} else {
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Node","metadata":{"name":"n1"}}`))
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cc := newTestChamberClient(t, srv.URL, nil)
	node := &corev1.Node{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
		ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"type": "kwok"}},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1000m"), corev1.ResourceMemory: resource.MustParse("1024Mi")},
			Capacity:    corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1000m"), corev1.ResourceMemory: resource.MustParse("1024Mi")},
		},
	}
	if err := cc.SyncKWOKNodes(context.Background(), []*corev1.Node{node}, false, 2*time.Second); err != nil {
		t.Fatalf("SyncKWOKNodes quantity equivalence: %v", err)
	}
	if statusPatches.Load() != 0 {
		t.Fatalf("expected 0 status patches for equivalent quantities (1000m==1, 1024Mi==1Gi), got %d", statusPatches.Load())
	}

	// 2. EnsureKueueWebhookNamespaceExclusions fails on 403 (does not silently skip non-404).
	srv403 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","message":"denied","code":403}`))
	}))
	defer srv403.Close()
	cc403 := newTestChamberClient(t, srv403.URL, nil)
	if err := cc403.EnsureKueueWebhookNamespaceExclusions(context.Background(), []string{"infra-pods"}); err == nil {
		t.Fatal("expected error on HTTP 403 for webhook exclusion")
	}

	// 3. SyncKWOKNodes surfaces initial /api/v1/nodes list error.
	if err := cc403.SyncKWOKNodes(context.Background(), []*corev1.Node{node}, false, time.Second); err == nil {
		t.Fatal("expected error when initial /api/v1/nodes list fails")
	}

	// 4. Transport wrapper propagates reconnectFn error on exhausted transport retries.
	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := deadSrv.URL
	deadSrv.Close()
	sentinelReconnect := errors.New("port-forward restart failed")
	ccDead := newTestChamberClient(t, deadURL, func(context.Context) error {
		return sentinelReconnect
	})
	ccDead.reconnectBackoffDelay = time.Millisecond
	_, err := ccDead.Clientset().CoreV1().Nodes().List(context.Background(), metav1.ListOptions{})
	if !errors.Is(err, sentinelReconnect) {
		t.Fatalf("expected wrapped reconnectFn error, got: %v", err)
	}

	// 5. Failed SSAApply does NOT trigger an extra synchronous GET storm for error formatting.
	var getCalls atomic.Int32
	srvGet := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			getCalls.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","message":"invalid","code":422}`))
	}))
	defer srvGet.Close()
	ccGet := newTestChamberClient(t, srvGet.URL, nil)
	if err := ccGet.SSAApply(context.Background(), &corev1.ConfigMap{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Name: "cm1", Namespace: "ns"},
	}, ""); err == nil || getCalls.Load() != 0 {
		t.Fatalf("failed SSAApply should return error without extra GET: err=%v getCalls=%d", err, getCalls.Load())
	}

	// 6. CaptureClusterSaturationSnapshotWithError returns error on 500 without falling back to v1beta1.
	var v1beta1Calls atomic.Int32
	srvSnap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/nodes":
			_ = json.NewEncoder(w).Encode(&corev1.NodeList{})
		case "/apis/kueue.x-k8s.io/v1beta2/workloads":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"InternalError","message":"boom","code":500}`))
		case "/apis/kueue.x-k8s.io/v1beta1/workloads":
			v1beta1Calls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta1", "kind": "WorkloadList", "items": []any{}})
		}
	}))
	defer srvSnap.Close()
	ccSnap := newTestChamberClient(t, srvSnap.URL, nil)
	if _, err := ccSnap.CaptureClusterSaturationSnapshotWithError(context.Background(), 100, true, time.Second, nil, nil); err == nil {
		t.Fatal("expected error on 500 v1beta2 workloads")
	}
	if v1beta1Calls.Load() != 0 {
		t.Fatalf("should not fall back to v1beta1 on HTTP 500, got %d calls", v1beta1Calls.Load())
	}
}
