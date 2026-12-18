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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

func newTestChamberClient(t *testing.T, srvURL string, reconnectFn func(context.Context) error) *ChamberClient {
	t.Helper()
	c, err := NewChamberClientFromConfig(&rest.Config{Host: srvURL}, reconnectFn)
	if err != nil {
		t.Fatalf("NewChamberClientFromConfig: %v", err)
	}
	c.pollInterval = 5 * time.Millisecond
	c.retryBaseDelay = 5 * time.Millisecond
	c.reconnectBackoffDelay = 5 * time.Millisecond
	return c
}

func TestResolveGVRAndRESTPathAll36KindsAndFallback(t *testing.T) {
	expected36 := []struct {
		kind       string
		apiVersion string
		resource   string
		namespaced bool
		wantPath   string
	}{
		{"Node", "v1", "nodes", false, "/api/v1/nodes/n1"},
		{"Namespace", "v1", "namespaces", false, "/api/v1/namespaces/n1"},
		{"Secret", "v1", "secrets", true, "/api/v1/namespaces/team-a/secrets/n1"},
		{"ConfigMap", "v1", "configmaps", true, "/api/v1/namespaces/team-a/configmaps/n1"},
		{"Service", "v1", "services", true, "/api/v1/namespaces/team-a/services/n1"},
		{"ServiceAccount", "v1", "serviceaccounts", true, "/api/v1/namespaces/team-a/serviceaccounts/n1"},
		{"Pod", "v1", "pods", true, "/api/v1/namespaces/team-a/pods/n1"},
		{"Job", "batch/v1", "jobs", true, "/apis/batch/v1/namespaces/team-a/jobs/n1"},
		{"Deployment", "apps/v1", "deployments", true, "/apis/apps/v1/namespaces/team-a/deployments/n1"},
		{"StatefulSet", "apps/v1", "statefulsets", true, "/apis/apps/v1/namespaces/team-a/statefulsets/n1"},
		{"ReplicaSet", "apps/v1", "replicasets", true, "/apis/apps/v1/namespaces/team-a/replicasets/n1"},
		{"LeaderWorkerSet", "leaderworkerset.x-k8s.io/v1", "leaderworkersets", true, "/apis/leaderworkerset.x-k8s.io/v1/namespaces/team-a/leaderworkersets/n1"},
		{"RayJob", "ray.io/v1", "rayjobs", true, "/apis/ray.io/v1/namespaces/team-a/rayjobs/n1"},
		{"RayCluster", "ray.io/v1", "rayclusters", true, "/apis/ray.io/v1/namespaces/team-a/rayclusters/n1"},
		{"RayService", "ray.io/v1", "rayservices", true, "/apis/ray.io/v1/namespaces/team-a/rayservices/n1"},
		{"JobSet", "jobset.x-k8s.io/v1alpha2", "jobsets", true, "/apis/jobset.x-k8s.io/v1alpha2/namespaces/team-a/jobsets/n1"},
		{"Topology", "kueue.x-k8s.io/v1beta2", "topologies", false, "/apis/kueue.x-k8s.io/v1beta2/topologies/n1"},
		{"ResourceFlavor", "kueue.x-k8s.io/v1beta2", "resourceflavors", false, "/apis/kueue.x-k8s.io/v1beta2/resourceflavors/n1"},
		{"AdmissionCheck", "kueue.x-k8s.io/v1beta2", "admissionchecks", false, "/apis/kueue.x-k8s.io/v1beta2/admissionchecks/n1"},
		{"MultiKueueConfig", "kueue.x-k8s.io/v1beta2", "multikueueconfigs", false, "/apis/kueue.x-k8s.io/v1beta2/multikueueconfigs/n1"},
		{"MultiKueueCluster", "kueue.x-k8s.io/v1beta2", "multikueueclusters", false, "/apis/kueue.x-k8s.io/v1beta2/multikueueclusters/n1"},
		{"ProvisioningRequestConfig", "kueue.x-k8s.io/v1beta2", "provisioningrequestconfigs", false, "/apis/kueue.x-k8s.io/v1beta2/provisioningrequestconfigs/n1"},
		{"WorkloadPriorityClass", "kueue.x-k8s.io/v1beta2", "workloadpriorityclasses", false, "/apis/kueue.x-k8s.io/v1beta2/workloadpriorityclasses/n1"},
		{"PriorityClass", "scheduling.k8s.io/v1", "priorityclasses", false, "/apis/scheduling.k8s.io/v1/priorityclasses/n1"},
		{"RuntimeClass", "node.k8s.io/v1", "runtimeclasses", false, "/apis/node.k8s.io/v1/runtimeclasses/n1"},
		{"Cohort", "kueue.x-k8s.io/v1beta2", "cohorts", false, "/apis/kueue.x-k8s.io/v1beta2/cohorts/n1"},
		{"ClusterQueue", "kueue.x-k8s.io/v1beta2", "clusterqueues", false, "/apis/kueue.x-k8s.io/v1beta2/clusterqueues/n1"},
		{"LocalQueue", "kueue.x-k8s.io/v1beta2", "localqueues", true, "/apis/kueue.x-k8s.io/v1beta2/namespaces/team-a/localqueues/n1"},
		{"Workload", "kueue.x-k8s.io/v1beta2", "workloads", true, "/apis/kueue.x-k8s.io/v1beta2/namespaces/team-a/workloads/n1"},
		{"Stage", "kwok.x-k8s.io/v1alpha1", "stages", false, "/apis/kwok.x-k8s.io/v1alpha1/stages/n1"},
		{"MutatingWebhookConfiguration", "admissionregistration.k8s.io/v1", "mutatingwebhookconfigurations", false, "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations/n1"},
		{"ValidatingWebhookConfiguration", "admissionregistration.k8s.io/v1", "validatingwebhookconfigurations", false, "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations/n1"},
		{"ClusterRole", "rbac.authorization.k8s.io/v1", "clusterroles", false, "/apis/rbac.authorization.k8s.io/v1/clusterroles/n1"},
		{"ClusterRoleBinding", "rbac.authorization.k8s.io/v1", "clusterrolebindings", false, "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/n1"},
		{"Role", "rbac.authorization.k8s.io/v1", "roles", true, "/apis/rbac.authorization.k8s.io/v1/namespaces/team-a/roles/n1"},
		{"RoleBinding", "rbac.authorization.k8s.io/v1", "rolebindings", true, "/apis/rbac.authorization.k8s.io/v1/namespaces/team-a/rolebindings/n1"},
	}

	for _, tc := range expected36 {
		gvr, namespaced := resolveGVR("", tc.kind)
		wantGroup, wantVersion := parseAPIVersion(tc.apiVersion)
		if gvr.Group != wantGroup || gvr.Version != wantVersion || gvr.Resource != tc.resource || namespaced != tc.namespaced {
			t.Errorf("resolveGVR(\"\", %q) = (%+v, %v), want (%s/%s %s, %v)", tc.kind, gvr, namespaced, wantGroup, wantVersion, tc.resource, tc.namespaced)
		}
		gotPath, err := resourceRESTPath("", tc.kind, "team-a", "n1")
		if err != nil {
			t.Fatalf("resourceRESTPath(%q): %v", tc.kind, err)
		}
		if gotPath != tc.wantPath {
			t.Errorf("resourceRESTPath(%q) = %q, want %q", tc.kind, gotPath, tc.wantPath)
		}
	}

	// API version override on known kind.
	gotOverride, err := resourceRESTPath("kueue.x-k8s.io/v1beta1", "Workload", "", "w1")
	if err != nil || gotOverride != "/apis/kueue.x-k8s.io/v1beta1/namespaces/default/workloads/w1" {
		t.Fatalf("version override = %q, err=%v", gotOverride, err)
	}

	// GroupKind collision check: ray.io/v1 Workload must not match kueue's Workload.
	if _, ok := lookupResourceAPIInfoByGK("ray.io/v1", "Workload"); ok {
		t.Fatalf("lookupResourceAPIInfoByGK(ray.io/v1, Workload) should not match kueue Workload")
	}
	if info, ok := lookupResourceAPIInfoByGK("kueue.x-k8s.io/v1beta1", "Workload"); !ok || info.Resource != "workloads" {
		t.Fatalf("lookupResourceAPIInfoByGK(kueue.x-k8s.io/v1beta1, Workload) = (%+v, %v)", info, ok)
	}

	// URL path escaping in resourceRESTPath / buildAPIPath.
	escapedPath, err := resourceRESTPath("v1", "Pod", "team/a?x=1", "a/b?c")
	if err != nil || escapedPath != "/api/v1/namespaces/team%2Fa%3Fx=1/pods/a%2Fb%3Fc" {
		t.Fatalf("escaped resourceRESTPath = %q (err=%v)", escapedPath, err)
	}

	// English pluralization fallbacks (unknown kinds default to namespaced + default namespace).
	fallbacks := []struct {
		kind     string
		wantRes  string
		ns       string
		wantPath string
	}{
		{"Policy", "policies", "ns1", "/apis/custom.io/v1/namespaces/ns1/policies/p1"},
		{"NetworkPolicy", "networkpolicies", "", "/apis/custom.io/v1/namespaces/default/networkpolicies/p1"},
		{"Gateway", "gateways", "ns1", "/apis/custom.io/v1/namespaces/ns1/gateways/p1"},
		{"Ingress", "ingresses", "ns1", "/apis/custom.io/v1/namespaces/ns1/ingresses/p1"},
		{"Sandbox", "sandboxes", "ns1", "/apis/custom.io/v1/namespaces/ns1/sandboxes/p1"},
		{"Quiz", "quizes", "ns1", "/apis/custom.io/v1/namespaces/ns1/quizes/p1"},
		{"Batch", "batches", "ns1", "/apis/custom.io/v1/namespaces/ns1/batches/p1"},
		{"Mesh", "meshes", "ns1", "/apis/custom.io/v1/namespaces/ns1/meshes/p1"},
		{"Widget", "widgets", "ns1", "/apis/custom.io/v1/namespaces/ns1/widgets/p1"},
	}
	for _, fb := range fallbacks {
		gvr, ns := resolveGVR("custom.io/v1", fb.kind)
		if gvr.Resource != fb.wantRes || !ns {
			t.Errorf("fallback resolveGVR(%q) = (%q, %v), want (%q, true)", fb.kind, gvr.Resource, ns, fb.wantRes)
		}
		p, err := resourceRESTPath("custom.io/v1", fb.kind, fb.ns, "p1")
		if err != nil || p != fb.wantPath {
			t.Errorf("fallback resourceRESTPath(%q) = %q (err=%v), want %q", fb.kind, p, err, fb.wantPath)
		}
	}

	if _, err := resourceRESTPath("v1", "Pod", "default", "  "); err == nil {
		t.Error("expected error for empty resource name")
	}
}

func TestParseYAMLDocuments(t *testing.T) {
	raw := `
# leading comment
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm1
  creationTimestamp: 2026-05-01T12:00:00Z
data:
  count: 42
---
# empty doc
---
apiVersion: v1
kind: Namespace
metadata:
  name: ns1
`
	docs, err := ParseYAMLDocuments(raw)
	if err != nil {
		t.Fatalf("ParseYAMLDocuments: %v", err)
	}
	if len(docs) != 2 {
		t.Fatalf("len(docs) = %d, want 2", len(docs))
	}
	if docs[0].GetKind() != "ConfigMap" || docs[0].GetName() != "cm1" {
		t.Fatalf("unexpected docs[0]: %s/%s", docs[0].GetKind(), docs[0].GetName())
	}
	if count, _, _ := unstructured.NestedInt64(docs[0].Object, "data", "count"); count != 42 {
		t.Fatalf("docs[0].data.count = %d, want 42", count)
	}
	// Verify deep copy safety with unstructured.Unstructured (rejects int and time.Time).
	_ = docs[0].DeepCopy()
}

func TestSecretRedactionAndFormatAPIError(t *testing.T) {
	secretVal := "SUPER_SECRET_TOKEN_XYZ"
	origSecret := map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata": map[string]any{
			"name":      "kwok-pki",
			"namespace": "chamber-1",
			"annotations": map[string]any{
				"kubectl.kubernetes.io/last-applied-configuration": `{"data":{"tls.key":"` + secretVal + `"}}`,
				"other": "keep-me",
			},
		},
		"data":       map[string]any{"tls.key": secretVal},
		"stringData": map[string]any{"password": secretVal},
	}

	redacted := RedactObjForLogging(origSecret, "", false).(map[string]any)
	// Caller input must remain unmutated.
	if origSecret["data"].(map[string]any)["tls.key"] != secretVal {
		t.Fatal("RedactObjForLogging mutated caller's map")
	}
	if redacted["data"].(map[string]any)["tls.key"] != "<REDACTED>" {
		t.Errorf("Secret data not redacted: %+v", redacted["data"])
	}
	if redacted["stringData"].(map[string]any)["password"] != "<REDACTED>" {
		t.Errorf("Secret stringData not redacted: %+v", redacted["stringData"])
	}
	anns := redacted["metadata"].(map[string]any)["annotations"].(map[string]any)
	if anns["kubectl.kubernetes.io/last-applied-configuration"] != "<REDACTED>" || anns["other"] != "keep-me" {
		t.Errorf("unexpected redacted annotations: %+v", anns)
	}

	// SecretList without per-item kind.
	secList := map[string]any{
		"apiVersion": "v1",
		"kind":       "SecretList",
		"items": []any{
			map[string]any{"metadata": map[string]any{"name": "s1"}, "data": map[string]any{"k": secretVal}},
		},
	}
	redSecList := RedactObjForLogging(secList, "", false).(map[string]any)
	if strings.Contains(FormatObjAsYAML(redSecList), secretVal) {
		t.Fatal("SecretList leaked secret value")
	}

	// Mixed List: ConfigMap kept, Secret redacted.
	mixedList := map[string]any{
		"apiVersion": "v1",
		"kind":       "List",
		"items": []any{
			map[string]any{"kind": "ConfigMap", "metadata": map[string]any{"name": "cm1"}, "data": map[string]any{"k": "public-val"}},
			map[string]any{"kind": "Secret", "metadata": map[string]any{"name": "s2"}, "data": map[string]any{"k": secretVal}},
		},
	}
	redMixedYAML := FormatObjAsYAML(RedactObjForLogging(mixedList, "", false))
	if strings.Contains(redMixedYAML, secretVal) || !strings.Contains(redMixedYAML, "public-val") {
		t.Fatalf("unexpected mixed List redaction:\n%s", redMixedYAML)
	}

	// Path-based redaction even when kind is omitted.
	kindless := map[string]any{"metadata": map[string]any{"name": "s3"}, "data": map[string]any{"k": secretVal}}
	if strings.Contains(FormatObjAsYAML(RedactObjForLogging(kindless, "/api/v1/namespaces/ns/secrets/s3?force=true", false)), secretVal) {
		t.Fatal("path-based /secrets redaction leaked secret value")
	}

	// Raw YAML & malformed text containing kind: Secret.
	rawYAML := "apiVersion: v1\nkind: Secret\nmetadata:\n  name: s4\ndata:\n  token: " + secretVal + "\n"
	outYAML := RedactRawTextForLogging(rawYAML, "", false)
	if strings.Contains(outYAML, secretVal) || !strings.Contains(outYAML, "<REDACTED>") {
		t.Fatalf("raw YAML secret redaction failed:\n%s", outYAML)
	}
	malformed := `{"kind": "Secret", "data": {"k": "` + secretVal + `"` // unclosed JSON
	outMalformed := RedactRawTextForLogging(malformed, "", false)
	if outMalformed != "<REDACTED Secret payload>" {
		t.Fatalf("malformed secret text = %q, want <REDACTED Secret payload>", outMalformed)
	}

	// FormatAPIError parses Status causes and redacts both submitted & server objects.
	statusBody := []byte(`{"kind":"Status","reason":"Invalid","message":"bad field","details":{"causes":[{"field":"data","reason":"FieldValueInvalid","message":"invalid base64"}]}}`)
	formatted := FormatAPIError("SSA PATCH", "/api/v1/namespaces/chamber-1/secrets/kwok-pki", 422, statusBody, origSecret, origSecret)
	if strings.Contains(formatted, secretVal) {
		t.Fatalf("FormatAPIError leaked secret:\n%s", formatted)
	}
	for _, want := range []string{"Reason : Invalid", "Message: bad field", "[data] FieldValueInvalid: invalid base64", "Existing Object YAML on API Server"} {
		if !strings.Contains(formatted, want) {
			t.Errorf("FormatAPIError missing %q in:\n%s", want, formatted)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestChamberTransportRetriesReconnectAndFastFail(t *testing.T) {
	ctx := context.Background()

	// 1. HTTP 429 honors Retry-After and replays POST bodies via client-go GetBody.
	var count429 atomic.Int32
	var seenNames []string
	var seenBodies [][]byte
	var mu sync.Mutex
	srv429 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var pod corev1.Pod
		if _, _, decErr := scheme.Codecs.UniversalDeserializer().Decode(body, nil, &pod); decErr != nil {
			_ = json.Unmarshal(body, &pod)
		}
		mu.Lock()
		seenNames = append(seenNames, pod.Name)
		seenBodies = append(seenBodies, body)
		mu.Unlock()
		if count429.Add(1) <= 2 {
			w.Header().Set("Retry-After", "0.01")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"TooManyRequests","message":"rate limited","code":429}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(&pod)
	}))
	defer srv429.Close()

	c429 := newTestChamberClient(t, srv429.URL, nil)
	created, err := c429.Clientset().CoreV1().Pods("default").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-429"},
	}, metav1.CreateOptions{})
	if err != nil || created.Name != "p-429" {
		t.Fatalf("429 POST retry failed: pod=%+v err=%v", created, err)
	}
	if got := count429.Load(); got != 3 {
		t.Fatalf("429 attempts = %d, want 3", got)
	}
	if strings.Join(seenNames, ",") != "p-429,p-429,p-429" || len(seenBodies) != 3 || len(seenBodies[0]) == 0 ||
		!bytes.Equal(seenBodies[0], seenBodies[1]) || !bytes.Equal(seenBodies[0], seenBodies[2]) {
		t.Fatalf("429 POST body not replayed identically across attempts: names=%v lens=%d", seenNames, len(seenBodies))
	}
	if d := computeRetryAfterDelay("120", 0, time.Second); d != 5*time.Second {
		t.Fatalf("Retry-After cap = %v, want 5s", d)
	}

	// 2. HTTP 503 retries for GET (idempotent) but NOT for POST, and WithFastFail disables GET retries.
	var count503 atomic.Int32
	srv503 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := count503.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"ServiceUnavailable","code":503}`))
			return
		}
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"ServiceUnavailable","code":503}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-ok", Namespace: "default"}})
	}))
	defer srv503.Close()

	c503 := newTestChamberClient(t, srv503.URL, nil)
	if _, err := c503.Clientset().CoreV1().Pods("default").Get(ctx, "p-ok", metav1.GetOptions{}); err != nil || count503.Load() != 2 {
		t.Fatalf("GET 503 retry failed: count=%d err=%v", count503.Load(), err)
	}

	count503.Store(0)
	if _, err := c503.Clientset().CoreV1().Pods("default").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-no-retry"},
	}, metav1.CreateOptions{}); err == nil || count503.Load() != 1 {
		t.Fatalf("non-idempotent POST should not retry 503: count=%d err=%v", count503.Load(), err)
	}

	count503.Store(0)
	ffCtx, ffCancel := WithFastFailTimeout(nil, time.Second) //nolint:staticcheck // intentionally verify nil parent handling
	defer ffCancel()
	if _, err := c503.Clientset().CoreV1().Pods("default").Get(ffCtx, "p-ok", metav1.GetOptions{}); err == nil || count503.Load() != 1 {
		t.Fatalf("WithFastFail GET 503 should not retry: count=%d err=%v", count503.Load(), err)
	}

	// 3. Transport error triggers reconnectFn on normal calls (including conn-refused POST),
	// redacts Secret body on SSAApply failure, and WithFastFail skips reconnect + retries.
	closedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := closedSrv.URL
	closedSrv.Close()

	var reconnectCalls atomic.Int32
	cDead := newTestChamberClient(t, deadURL, func(ctx context.Context) error {
		reconnectCalls.Add(1)
		return nil
	})
	secretObj := &corev1.Secret{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
		ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: "default"},
		StringData: map[string]string{"k": "SECRET_VAL_99"},
	}
	err = cDead.SSAApply(ctx, secretObj, "")
	if err == nil {
		t.Fatal("expected error against closed server")
	}
	if got := reconnectCalls.Load(); got != defaultChamberRetryAttempts-1 {
		t.Fatalf("reconnect calls = %d, want %d", got, defaultChamberRetryAttempts-1)
	}
	if strings.Contains(err.Error(), "SECRET_VAL_99") || !strings.Contains(err.Error(), "<REDACTED>") {
		t.Fatalf("transport error leaked secret:\n%v", err)
	}

	// POST connection-refused retries since request was never sent.
	reconnectCalls.Store(0)
	if _, err := cDead.Clientset().CoreV1().Pods("default").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-refused"},
	}, metav1.CreateOptions{}); err == nil {
		t.Fatal("expected conn-refused error on POST")
	}
	if got := reconnectCalls.Load(); got != defaultChamberRetryAttempts-1 {
		t.Fatalf("conn-refused POST reconnect calls = %d, want %d", got, defaultChamberRetryAttempts-1)
	}

	// WithFastFail skips reconnect on transport error and on watch error, and sets Close=true
	// without mutating the caller's *http.Request.
	reconnectCalls.Store(0)
	var observedClose atomic.Bool
	var observedAttempts atomic.Int32
	rt := &reconnectRoundTripper{
		client: cDead,
		base: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			observedAttempts.Add(1)
			observedClose.Store(r.Close)
			return nil, errors.New("dial failed")
		}),
	}
	origReq, err := http.NewRequestWithContext(WithFastFail(nil), http.MethodGet, "http://127.0.0.1:1/api/v1/nodes", nil) //nolint:staticcheck // verify nil parent
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.RoundTrip(origReq); err == nil {
		t.Fatal("expected dial error")
	}
	if observedAttempts.Load() != 1 || reconnectCalls.Load() != 0 || !observedClose.Load() || origReq.Close {
		t.Fatalf("fastFail mismatch: attempts=%d reconnects=%d observedClose=%v origReq.Close=%v",
			observedAttempts.Load(), reconnectCalls.Load(), observedClose.Load(), origReq.Close)
	}

	watchReq, err := http.NewRequestWithContext(WithFastFail(ctx), http.MethodGet, "http://127.0.0.1:1/api/v1/pods?watch=true", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.RoundTrip(watchReq); err == nil {
		t.Fatal("expected watch dial error")
	}
	if reconnectCalls.Load() != 0 {
		t.Fatalf("fastFail watch invoked reconnect %d time(s), want 0", reconnectCalls.Load())
	}
}

func TestChamberClientFromKubeconfigAndParallelApply(t *testing.T) {
	var mu sync.Mutex
	applied := make(map[string]string)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		applied[r.URL.Path] = r.URL.RawQuery
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "bad-cm") {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Invalid","message":"bad cm","code":422}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		if len(body) > 0 {
			_, _ = w.Write(body)
		} else {
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"ok"}}`))
		}
	}))
	defer srv.Close()

	kc := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: test
  cluster:
    server: %s
contexts:
- name: test
  context:
    cluster: test
    user: test
current-context: test
users:
- name: test
  user:
    token: dummy
`, srv.URL)
	tmpFile := filepath.Join(t.TempDir(), "chamber.kubeconfig")
	if err := os.WriteFile(tmpFile, []byte(kc), 0o600); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}
	c, err := NewChamberClientFromKubeconfig(tmpFile, nil)
	if err != nil {
		t.Fatalf("NewChamberClientFromKubeconfig: %v", err)
	}
	defer c.Close()
	if _, err := NewChamberClientFromConfig(&rest.Config{Host: "   "}, nil); err == nil {
		t.Fatal("expected error for empty rest.Config host")
	}
	if c.RESTConfig().QPS != 500 || c.RESTConfig().Burst != 1000 {
		t.Fatalf("unexpected QPS/Burst: %v/%v", c.RESTConfig().QPS, c.RESTConfig().Burst)
	}
	if c.Clientset() == nil || c.Kueue() == nil || c.Dynamic() == nil {
		t.Fatal("expected non-nil Clientset, Kueue, and Dynamic")
	}

	makeCM := func(name string) *corev1.ConfigMap {
		return &corev1.ConfigMap{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns1"},
		}
	}

	// Healthy parallel apply sends SSA query params cleanly.
	healthyObjs := []runtime.Object{makeCM("cm-1"), makeCM("cm-2")}
	if err := ApplySliceParallel(context.Background(), c, healthyObjs, 2, "custom-fm"); err != nil {
		t.Fatalf("ApplySliceParallel healthy: %v", err)
	}
	mu.Lock()
	gotQ := applied["/api/v1/namespaces/ns1/configmaps/cm-1"]
	mu.Unlock()
	if gotQ != "fieldManager=custom-fm&force=true" {
		t.Fatalf("SSA query = %q, want fieldManager=custom-fm&force=true", gotQ)
	}

	// Generic ApplySliceParallel accepts typed slices without manual conversion.
	if err := ApplySliceParallel(context.Background(), c, []*corev1.ConfigMap{makeCM("cm-slice")}, 2, "slice-fm"); err != nil {
		t.Fatalf("ApplySliceParallel: %v", err)
	}
	mu.Lock()
	gotSliceQ := applied["/api/v1/namespaces/ns1/configmaps/cm-slice"]
	mu.Unlock()
	if gotSliceQ != "fieldManager=slice-fm&force=true" {
		t.Fatalf("ApplySliceParallel query = %q, want fieldManager=slice-fm&force=true", gotSliceQ)
	}

	// Failing parallel apply fails fast on bad-cm without running unbounded remaining docs.
	objs := []runtime.Object{makeCM("bad-cm-1"), makeCM("bad-cm-2"), makeCM("cm-3")}
	err = ApplySliceParallel(context.Background(), c, objs, 2, "custom-fm")
	if err == nil || (!strings.Contains(err.Error(), "bad-cm-1") && !strings.Contains(err.Error(), "bad-cm-2")) {
		t.Fatalf("expected error for bad CM, got: %v", err)
	}
}

func TestIsLocalhostPortOpenAndServiceTargetResolution(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	boundPort := ln.Addr().(*net.TCPAddr).Port
	if !IsLocalhostPortOpen(boundPort, 250*time.Millisecond) {
		_ = ln.Close()
		t.Fatalf("expected IsLocalhostPortOpen(%d) == true while listener is active", boundPort)
	}

	// ServicePortForward.Start must refuse an occupied local port without adopting it.
	pf := NewServicePortForward()
	err = pf.Start(context.Background(), fake.NewSimpleClientset(), &rest.Config{Host: "https://127.0.0.1:6443"}, "ns", "svc", boundPort, 6443)
	if err == nil || !strings.Contains(err.Error(), "already in use") {
		_ = ln.Close()
		t.Fatalf("expected port-in-use error, got: %v", err)
	}

	_ = ln.Close()
	if !WaitLocalhostPortFree(context.Background(), boundPort, 2*time.Second) {
		t.Fatalf("expected port %d to become free after Close()", boundPort)
	}

	// Test ResolveServiceTargetPod: prefers Ready non-terminating Running pod + named targetPort.
	now := metav1.Now()
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "kwok-apiserver", Namespace: "ch1"},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "api"},
			Ports:    []corev1.ServicePort{{Port: 443, TargetPort: intstr.FromString("https")}},
		},
	}
	terminatingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "api-term", Namespace: "ch1", Labels: map[string]string{"app": "api"}, DeletionTimestamp: &now},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
	unreadyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "api-unready", Namespace: "ch1", Labels: map[string]string{"app": "api"}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	readyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "api-ready", Namespace: "ch1", Labels: map[string]string{"app": "api"}},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "api", Ports: []corev1.ContainerPort{{Name: "https", ContainerPort: 6443}}}},
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	cs := fake.NewSimpleClientset(svc, terminatingPod, unreadyPod, readyPod)
	podName, podPort, err := ResolveServiceTargetPod(context.Background(), cs, "ch1", "kwok-apiserver", 443)
	if err != nil {
		t.Fatalf("ResolveServiceTargetPod: %v", err)
	}
	if podName != "api-ready" || podPort != 6443 {
		t.Fatalf("got (%q, %d), want (api-ready, 6443)", podName, podPort)
	}
}

func TestHostClientOperationsWithFakes(t *testing.T) {
	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ch1", Labels: map[string]string{"kueue-optimizer.gke.io/chamber": "true"}}}
	sec := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "kwok-pki", Namespace: "ch1"}, Data: map[string][]byte{"ca.crt": []byte("cert")}}
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "kwok-registry", Namespace: "ch1"}, Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 5000, NodePort: 30500}}}}
	reps := int32(1)
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "kueue-controller-manager", Namespace: "ch1"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &reps,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "kueue"}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "kueue"}}},
		},
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "kueue-manager-config", Namespace: "ch1"}, Data: map[string]string{"a": "1"}}

	cs := fake.NewSimpleClientset(ns, sec, svc, dep, cm)
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	var appliedOrder []string
	dyn.PrependReactor("patch", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
		pa := action.(k8stesting.PatchAction)
		if pa.GetPatchType() != types.ApplyPatchType {
			return true, nil, fmt.Errorf("unexpected patch type: %s", pa.GetPatchType())
		}
		if pa.GetName() == "fail-secret" {
			return true, nil, errors.New("denied")
		}
		appliedOrder = append(appliedOrder, pa.GetResource().Resource+"/"+pa.GetName())
		return true, &unstructured.Unstructured{}, nil
	})

	hc := NewHostClientFromClients(&rest.Config{Host: "https://host.local"}, cs, dyn)

	gotNS, err := hc.InspectNamespace(ctx, "ch1")
	if err != nil || gotNS == nil || gotNS.Name != "ch1" {
		t.Fatalf("InspectNamespace existing: %v, %v", gotNS, err)
	}
	missingNS, err := hc.InspectNamespace(ctx, "absent")
	if err != nil || missingNS != nil {
		t.Fatalf("InspectNamespace absent: got (%v, %v), want (nil, nil)", missingNS, err)
	}
	if err := hc.DeleteNamespace(ctx, "absent"); err != nil {
		t.Fatalf("DeleteNamespace absent should ignore NotFound: %v", err)
	}
	if gotSec, err := hc.GetSecret(ctx, "ch1", "kwok-pki"); err != nil || string(gotSec.Data["ca.crt"]) != "cert" {
		t.Fatalf("GetSecret: %v, %v", gotSec, err)
	}
	if svcs, err := hc.ListAllServices(ctx); err != nil || len(svcs.Items) != 1 {
		t.Fatalf("ListAllServices: %v, %v", svcs, err)
	}
	if scaled, err := hc.ScaleDeployment(ctx, "ch1", "kueue-controller-manager", 3); err != nil || *scaled.Spec.Replicas != 3 {
		t.Fatalf("ScaleDeployment: %v, %v", scaled, err)
	}
	if restarted, err := hc.RestartDeployment(ctx, "ch1", "kueue-controller-manager"); err != nil || restarted.Spec.Template.Annotations[restartedAtAnnotationName] == "" {
		t.Fatalf("RestartDeployment: %v, %v", restarted, err)
	}
	patchCM, _ := json.Marshal(map[string]any{"data": map[string]any{"a": "2"}})
	if updatedCM, err := hc.PatchConfigMap(ctx, "ch1", "kueue-manager-config", types.MergePatchType, patchCM); err != nil || updatedCM.Data["a"] != "2" {
		t.Fatalf("PatchConfigMap: %v, %v", updatedCM, err)
	}

	// SSAApplyDocs applies Namespace before other resources.
	err = hc.SSAApplyDocs(ctx, []*unstructured.Unstructured{
		{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "cm1", "namespace": "ch2"}}},
		{Object: map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "ch2"}}},
	}, "test-fm")
	if err != nil {
		t.Fatalf("SSAApplyDocs: %v", err)
	}
	if strings.Join(appliedOrder, ",") != "namespaces/ch2,configmaps/cm1" {
		t.Fatalf("SSAApplyDocs order = %v, want namespaces/ch2 then configmaps/cm1", appliedOrder)
	}

	// SSAApplyDocs redacts Secret on failure.
	err = hc.SSAApplyDocs(ctx, []*unstructured.Unstructured{
		{Object: map[string]any{"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"name": "fail-secret", "namespace": "ch2"}, "data": map[string]any{"k": "TOP_SECRET"}}},
	}, "test-fm")
	if err == nil || strings.Contains(err.Error(), "TOP_SECRET") || !strings.Contains(err.Error(), "<REDACTED>") {
		t.Fatalf("SSAApplyDocs secret error redaction failed: %v", err)
	}
}

func TestFastFailSingleAttemptNoOuterRetry(t *testing.T) {
	ctx := context.Background()

	// 1. Hijacked EOF on GET must execute exactly 1 attempt for both Clientset and Dynamic.
	var eofAttempts atomic.Int32
	eofSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		eofAttempts.Add(1)
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Errorf("ResponseWriter does not implement http.Hijacker")
			return
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			t.Errorf("Hijack: %v", err)
			return
		}
		_ = conn.Close()
	}))
	defer eofSrv.Close()

	var reconnects atomic.Int32
	cEOF := newTestChamberClient(t, eofSrv.URL, func(context.Context) error {
		reconnects.Add(1)
		return nil
	})
	if _, err := cEOF.Clientset().CoreV1().Nodes().List(WithFastFail(ctx), metav1.ListOptions{}); err == nil {
		t.Fatal("expected hijacked EOF error on Clientset GET")
	}
	if got := eofAttempts.Load(); got != 1 || reconnects.Load() != 0 {
		t.Fatalf("WithFastFail Clientset hijacked EOF: attempts=%d reconnects=%d, want 1 and 0", got, reconnects.Load())
	}

	eofAttempts.Store(0)
	if _, err := cEOF.ListUnstructured(WithFastFail(ctx), NodesV1GVR, "", metav1.ListOptions{}); err == nil {
		t.Fatal("expected hijacked EOF error on Dynamic ListUnstructured")
	}
	if got := eofAttempts.Load(); got != 1 || reconnects.Load() != 0 {
		t.Fatalf("WithFastFail Dynamic hijacked EOF: attempts=%d reconnects=%d, want 1 and 0", got, reconnects.Load())
	}

	// 2. ECONNRESET on GET must execute exactly 1 attempt for both Clientset and Dynamic.
	var resetAttempts atomic.Int32
	resetErr := &net.OpError{
		Op:  "read",
		Net: "tcp",
		Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNRESET},
	}
	cReset, err := NewChamberClientFromConfig(&rest.Config{
		Host: "http://127.0.0.1:1",
		WrapTransport: func(http.RoundTripper) http.RoundTripper {
			return roundTripFunc(func(r *http.Request) (*http.Response, error) {
				resetAttempts.Add(1)
				return nil, resetErr
			})
		},
	}, func(context.Context) error {
		reconnects.Add(1)
		return nil
	})
	if err != nil {
		t.Fatalf("NewChamberClientFromConfig(reset): %v", err)
	}
	if _, err := cReset.Clientset().CoreV1().Nodes().List(WithFastFail(ctx), metav1.ListOptions{}); err == nil {
		t.Fatal("expected ECONNRESET error on Clientset GET")
	}
	if got := resetAttempts.Load(); got != 1 || reconnects.Load() != 0 {
		t.Fatalf("WithFastFail Clientset ECONNRESET: attempts=%d reconnects=%d, want 1 and 0", got, reconnects.Load())
	}

	resetAttempts.Store(0)
	if _, err := cReset.ListUnstructured(WithFastFail(ctx), NodesV1GVR, "", metav1.ListOptions{}); err == nil {
		t.Fatal("expected ECONNRESET error on Dynamic ListUnstructured")
	}
	if got := resetAttempts.Load(); got != 1 || reconnects.Load() != 0 {
		t.Fatalf("WithFastFail Dynamic ECONNRESET: attempts=%d reconnects=%d, want 1 and 0", got, reconnects.Load())
	}

	// 3. HTTP 429 and 503 with Retry-After: 1 must execute exactly 1 attempt (no client-go outer retry).
	for _, statusCode := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		var statusAttempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			statusAttempts.Add(1)
			w.Header().Set("Retry-After", "1")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(statusCode)
			_, _ = fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","message":"busy","code":%d}`, statusCode)
		}))
		cStatus := newTestChamberClient(t, srv.URL, nil)

		start := time.Now()
		if _, err := cStatus.Clientset().CoreV1().Nodes().List(WithFastFail(ctx), metav1.ListOptions{}); err == nil {
			srv.Close()
			t.Fatalf("expected HTTP %d error on Clientset GET", statusCode)
		}
		if got := statusAttempts.Load(); got != 1 || time.Since(start) > 500*time.Millisecond {
			srv.Close()
			t.Fatalf("WithFastFail Clientset HTTP %d Retry-After:1: attempts=%d elapsed=%v, want 1 fast attempt", statusCode, got, time.Since(start))
		}

		statusAttempts.Store(0)
		start = time.Now()
		if _, err := cStatus.ListUnstructured(WithFastFail(ctx), NodesV1GVR, "", metav1.ListOptions{}); err == nil {
			srv.Close()
			t.Fatalf("expected HTTP %d error on Dynamic ListUnstructured", statusCode)
		}
		if got := statusAttempts.Load(); got != 1 || time.Since(start) > 500*time.Millisecond {
			srv.Close()
			t.Fatalf("WithFastFail Dynamic HTTP %d Retry-After:1: attempts=%d elapsed=%v, want 1 fast attempt", statusCode, got, time.Since(start))
		}
		srv.Close()
	}

	// 4. WithFastFailTimeout defaults non-positive timeout to defaultFastFailTimeout (15s)
	// and attaches fast-fail, attempt timeout, and context deadline.
	ffDefaultCtx, cancelDefault := WithFastFailTimeout(nil, 0) //nolint:staticcheck // intentionally verify nil parent handling
	defer cancelDefault()
	deadline, hasDeadline := ffDefaultCtx.Deadline()
	if !isFastFail(ffDefaultCtx) || !hasDeadline {
		t.Fatalf("WithFastFailTimeout(nil, 0): isFastFail=%v hasDeadline=%v", isFastFail(ffDefaultCtx), hasDeadline)
	}
	if rem := time.Until(deadline); rem < defaultFastFailTimeout-2*time.Second || rem > defaultFastFailTimeout+time.Second {
		t.Fatalf("WithFastFailTimeout(nil, 0) remaining=%v, want ~%v", rem, defaultFastFailTimeout)
	}
	if got := attemptTimeoutFromContext(ffDefaultCtx, true); got != defaultFastFailTimeout {
		t.Fatalf("WithFastFailTimeout(nil, 0) attemptTimeout=%v, want %v", got, defaultFastFailTimeout)
	}
}

func TestNormalCallSingleRetryOwnershipAndNeutralization(t *testing.T) {
	ctx := context.Background()

	// 1. Persistent hijacked EOF on GET must cap at 6 attempts (not 66 via client-go outer retries).
	var eofAttempts atomic.Int32
	var eofReconnects atomic.Int32
	eofSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		eofAttempts.Add(1)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	defer eofSrv.Close()

	cEOF := newTestChamberClient(t, eofSrv.URL, func(context.Context) error {
		eofReconnects.Add(1)
		return nil
	})
	_, err := cEOF.Clientset().CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err == nil {
		t.Fatal("expected error on persistent hijacked EOF")
	}
	if got := eofAttempts.Load(); got != defaultChamberRetryAttempts {
		t.Fatalf("persistent EOF attempts = %d, want %d", got, defaultChamberRetryAttempts)
	}
	if got := eofReconnects.Load(); got != defaultChamberRetryAttempts-1 {
		t.Fatalf("persistent EOF reconnects = %d, want %d", got, defaultChamberRetryAttempts-1)
	}
	if utilnet.IsProbableEOF(err) || utilnet.IsConnectionReset(err) || utilnet.IsHTTP2ConnectionLost(err) {
		t.Fatalf("returned EOF error still triggers client-go outer retry checks: %v", err)
	}

	// 2. Persistent HTTP 429 with Retry-After: 1 must cap at 6 attempts (not 66).
	var rlAttempts atomic.Int32
	rlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rlAttempts.Add(1)
		w.Header().Set("Retry-After", "1")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"TooManyRequests","message":"throttled","code":429}`))
	}))
	defer rlSrv.Close()

	cRL := newTestChamberClient(t, rlSrv.URL, nil)
	if _, err := cRL.Clientset().CoreV1().Nodes().List(ctx, metav1.ListOptions{}); err == nil {
		t.Fatal("expected error on persistent HTTP 429")
	}
	if got := rlAttempts.Load(); got != defaultChamberRetryAttempts {
		t.Fatalf("persistent 429+Retry-After:1 attempts = %d, want %d", got, defaultChamberRetryAttempts)
	}

	// 3. Direct verification of neutralizeOuterRetryError across all 5 triggers + EOF sentinels.
	triggers := []struct {
		name string
		err  error
	}{
		{"io.EOF", io.EOF},
		{"io.ErrUnexpectedEOF", io.ErrUnexpectedEOF},
		{"ECONNRESET", &net.OpError{Op: "read", Net: "tcp", Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNRESET}}},
		{"connection reset string", errors.New("read tcp: connection reset by peer")},
		{"closed network mixed case", errors.New("read tcp: Use Of Closed Network Connection")},
		{"http2 GOAWAY", errors.New("http2: server sent GOAWAY and closed the connection; LastStreamID=1")},
		{"broken HTTP conn", errors.New("http: can't write HTTP request on broken connection")},
		{"http2 client lost", errors.New("http2: client connection lost")},
	}
	for _, tc := range triggers {
		out := neutralizeOuterRetryError(http.MethodGet, tc.err)
		if out == nil {
			t.Fatalf("%s: neutralizeOuterRetryError returned nil", tc.name)
		}
		if utilnet.IsProbableEOF(out) || utilnet.IsConnectionReset(out) || utilnet.IsHTTP2ConnectionLost(out) {
			t.Errorf("%s: neutralized error still matches utilnet predicates: %v", tc.name, out)
		}
		wrapped := &url.Error{Op: "Get", URL: "http://127.0.0.1/api/v1/nodes", Err: out}
		if utilnet.IsProbableEOF(wrapped) || utilnet.IsConnectionReset(wrapped) || utilnet.IsHTTP2ConnectionLost(wrapped) {
			t.Errorf("%s: url.Error-wrapped neutralized error still matches utilnet predicates: %v", tc.name, wrapped)
		}
	}
	if out := neutralizeOuterRetryError(http.MethodGet, io.EOF); !strings.Contains(out.Error(), "EOF") {
		t.Fatalf("neutralized io.EOF lost readable EOF text: %q", out.Error())
	}
	if out := neutralizeOuterRetryError(http.MethodPost, io.EOF); out != io.EOF {
		t.Fatalf("POST error should not be neutralized: got %v", out)
	}
	if out := neutralizeOuterRetryError(http.MethodGet, context.DeadlineExceeded); !errors.Is(out, context.DeadlineExceeded) {
		t.Fatalf("context.DeadlineExceeded should pass through unchanged: got %v", out)
	}
}

func TestHungServerAttemptTimeoutTriggersReconnectAndSucceeds(t *testing.T) {
	var attempts atomic.Int32
	var reconnects atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			// Simulate a hung/blackholed port-forward until the per-attempt timeout cancels it.
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(&corev1.NodeList{
			Items: []corev1.Node{{ObjectMeta: metav1.ObjectMeta{Name: "recovered-node"}}},
		})
	}))
	defer srv.Close()

	c := newTestChamberClient(t, srv.URL, func(context.Context) error {
		reconnects.Add(1)
		return nil
	})
	parentCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Nil parent and non-positive timeout safety check on WithAttemptTimeout.
	if got := attemptTimeoutFromContext(WithAttemptTimeout(nil, 0), false); got != defaultChamberRequestTimeout { //nolint:staticcheck // intentionally verify nil parent handling
		t.Fatalf("WithAttemptTimeout(nil, 0) = %v, want %v", got, defaultChamberRequestTimeout)
	}

	list, err := c.Clientset().CoreV1().Nodes().List(WithAttemptTimeout(parentCtx, 50*time.Millisecond), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("expected recovery after hung attempt + reconnect, got: %v", err)
	}
	if len(list.Items) != 1 || list.Items[0].Name != "recovered-node" {
		t.Fatalf("unexpected NodeList: %+v", list.Items)
	}
	if attempts.Load() != 2 || reconnects.Load() != 1 {
		t.Fatalf("hung server recovery: attempts=%d reconnects=%d, want 2 and 1", attempts.Load(), reconnects.Load())
	}

	// Verify nil resp.Body cancels attemptCtx immediately and cancelOnCloseReadCloser.Close is idempotent.
	var closedCount atomic.Int32
	rt := &reconnectRoundTripper{
		client: c,
		base: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: nil}, nil
		}),
	}
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://127.0.0.1/ok", nil)
	resp, err := rt.RoundTrip(req)
	if err != nil || resp == nil {
		t.Fatalf("nil-body RoundTrip: resp=%v err=%v", resp, err)
	}
	cancelCtx, cancelFn := context.WithCancel(context.Background())
	rc := &cancelOnCloseReadCloser{
		ReadCloser: io.NopCloser(strings.NewReader("ok")),
		cancel: func() {
			closedCount.Add(1)
			cancelFn()
		},
	}
	_ = rc.Close()
	_ = rc.Close()
	if closedCount.Load() != 1 || cancelCtx.Err() == nil {
		t.Fatalf("cancelOnCloseReadCloser not idempotent: cancelCount=%d err=%v", closedCount.Load(), cancelCtx.Err())
	}
}

func TestReconnectRoundTripperIdempotentRetryGuard(t *testing.T) {
	ctx := context.Background()

	// 1. Direct unit checks for isIdempotentAfterSend.
	idempotentCases := []struct {
		name        string
		method      string
		contentType string
		want        bool
	}{
		{"GET", http.MethodGet, "", true},
		{"HEAD", http.MethodHead, "", true},
		{"OPTIONS", http.MethodOptions, "", true},
		{"PATCH SSA", http.MethodPatch, string(types.ApplyPatchType), true},
		{"PATCH SSA with charset", http.MethodPatch, string(types.ApplyPatchType) + "; charset=utf-8", true},
		{"PATCH SSA uppercase", http.MethodPatch, "APPLICATION/APPLY-PATCH+YAML", true},
		{"PATCH SSA unparseable params", http.MethodPatch, string(types.ApplyPatchType) + "; bad=", true},
		{"PATCH Merge", http.MethodPatch, string(types.MergePatchType), true},
		{"PATCH Merge with charset", http.MethodPatch, string(types.MergePatchType) + "; charset=utf-8", true},
		{"PATCH JSONPatch", http.MethodPatch, string(types.JSONPatchType), false},
		{"PATCH StrategicMergePatch", http.MethodPatch, string(types.StrategicMergePatchType), false},
		{"PATCH empty Content-Type", http.MethodPatch, "", false},
		{"POST", http.MethodPost, "application/json", false},
		{"PUT", http.MethodPut, "application/json", false},
		{"DELETE", http.MethodDelete, "", false},
	}
	if isIdempotentAfterSend(nil) {
		t.Fatal("isIdempotentAfterSend(nil) = true, want false")
	}
	for _, tc := range idempotentCases {
		req, err := http.NewRequest(tc.method, "http://127.0.0.1/api/v1/namespaces/default/configmaps/cm1", nil)
		if err != nil {
			t.Fatalf("%s: NewRequest: %v", tc.name, err)
		}
		if tc.contentType != "" {
			req.Header.Set("Content-Type", tc.contentType)
		}
		if got := isIdempotentAfterSend(req); got != tc.want {
			t.Errorf("isIdempotentAfterSend(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}

	cmObj := func() *corev1.ConfigMap {
		return &corev1.ConfigMap{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{Name: "cm1", Namespace: "default"},
			Data:       map[string]string{"k": "v"},
		}
	}

	// 2. Post-send HTTP 503: DELETE, PUT, JSONPatch, StrategicMergePatch must NOT retry;
	// GET, ApplyPatch (SSA), and MergePatch MUST retry and recover.
	for _, mode := range []string{"503", "eof"} {
		t.Run("post_send_"+mode, func(t *testing.T) {
			var attempts atomic.Int32
			var reconnects atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.ReadAll(r.Body)
				if attempts.Add(1) == 1 {
					if mode == "503" {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusServiceUnavailable)
						_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"ServiceUnavailable","code":503}`))
						return
					}
					hj, ok := w.(http.Hijacker)
					if !ok {
						t.Errorf("ResponseWriter does not implement http.Hijacker")
						return
					}
					conn, _, err := hj.Hijack()
					if err == nil {
						_ = conn.Close()
					}
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(cmObj())
			}))
			defer srv.Close()

			c := newTestChamberClient(t, srv.URL, func(context.Context) error {
				reconnects.Add(1)
				return nil
			})

			nonIdempotentOps := []struct {
				name string
				fn   func() error
			}{
				{
					name: "DELETE",
					fn: func() error {
						return c.Clientset().CoreV1().ConfigMaps("default").Delete(ctx, "cm1", metav1.DeleteOptions{})
					},
				},
				{
					name: "PUT",
					fn: func() error {
						_, err := c.Clientset().CoreV1().ConfigMaps("default").Update(ctx, cmObj(), metav1.UpdateOptions{})
						return err
					},
				},
				{
					name: "PATCH_JSONPatch",
					fn: func() error {
						return c.PatchObj(ctx, "v1", "ConfigMap", "default", "cm1", types.JSONPatchType, []byte(`[{"op":"replace","path":"/data/k","value":"v2"}]`))
					},
				},
				{
					name: "PATCH_StrategicMergePatch",
					fn: func() error {
						_, err := c.Clientset().CoreV1().ConfigMaps("default").Patch(ctx, "cm1", types.StrategicMergePatchType, []byte(`{"data":{"k":"v2"}}`), metav1.PatchOptions{})
						return err
					},
				},
			}
			for _, op := range nonIdempotentOps {
				attempts.Store(0)
				reconnects.Store(0)
				err := op.fn()
				if err == nil {
					t.Errorf("%s (%s): expected error without retry, got nil", op.name, mode)
				}
				if got := attempts.Load(); got != 1 {
					t.Errorf("%s (%s): attempts = %d, want 1", op.name, mode, got)
				}
				if got := reconnects.Load(); got != 0 {
					t.Errorf("%s (%s): reconnects = %d, want 0", op.name, mode, got)
				}
			}

			idempotentOps := []struct {
				name string
				fn   func() error
			}{
				{
					name: "GET",
					fn: func() error {
						_, err := c.Clientset().CoreV1().ConfigMaps("default").Get(ctx, "cm1", metav1.GetOptions{})
						return err
					},
				},
				{
					name: "PATCH_ApplyPatch",
					fn: func() error {
						return c.SSAApply(ctx, cmObj(), "")
					},
				},
				{
					name: "PATCH_MergePatch",
					fn: func() error {
						return c.PatchObj(ctx, "v1", "ConfigMap", "default", "cm1", types.MergePatchType, []byte(`{"data":{"k":"v2"}}`))
					},
				},
			}
			for _, op := range idempotentOps {
				attempts.Store(0)
				reconnects.Store(0)
				if err := op.fn(); err != nil {
					t.Errorf("%s (%s): expected retry recovery, got err=%v", op.name, mode, err)
				}
				if got := attempts.Load(); got != 2 {
					t.Errorf("%s (%s): attempts = %d, want 2", op.name, mode, got)
				}
				wantReconnects := int32(0)
				if mode == "eof" {
					wantReconnects = 1
				}
				if got := reconnects.Load(); got != wantReconnects {
					t.Errorf("%s (%s): reconnects = %d, want %d", op.name, mode, got, wantReconnects)
				}
			}
		})
	}

	// 3. Pre-send ECONNREFUSED on DELETE and POST still retries and triggers reconnect.
	closedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := closedSrv.URL
	closedSrv.Close()

	var refusedReconnects atomic.Int32
	cDead := newTestChamberClient(t, deadURL, func(context.Context) error {
		refusedReconnects.Add(1)
		return nil
	})
	if err := cDead.Clientset().CoreV1().ConfigMaps("default").Delete(ctx, "cm1", metav1.DeleteOptions{}); err == nil {
		t.Fatal("expected ECONNREFUSED error on DELETE")
	}
	if got := refusedReconnects.Load(); got != defaultChamberRetryAttempts-1 {
		t.Fatalf("conn-refused DELETE reconnect calls = %d, want %d", got, defaultChamberRetryAttempts-1)
	}

	refusedReconnects.Store(0)
	if _, err := cDead.Clientset().CoreV1().ConfigMaps("default").Create(ctx, cmObj(), metav1.CreateOptions{}); err == nil {
		t.Fatal("expected ECONNREFUSED error on POST")
	}
	if got := refusedReconnects.Load(); got != defaultChamberRetryAttempts-1 {
		t.Fatalf("conn-refused POST reconnect calls = %d, want %d", got, defaultChamberRetryAttempts-1)
	}

	// 4. HTTP 429 (rejected pre-execution) still retries for DELETE and JSONPatch.
	var count429 atomic.Int32
	srv429 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		if count429.Add(1) == 1 {
			w.Header().Set("Retry-After", "0.01")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"TooManyRequests","code":429}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(cmObj())
	}))
	defer srv429.Close()
	c429 := newTestChamberClient(t, srv429.URL, nil)
	if err := c429.Clientset().CoreV1().ConfigMaps("default").Delete(ctx, "cm1", metav1.DeleteOptions{}); err != nil || count429.Load() != 2 {
		t.Fatalf("DELETE 429 retry failed: attempts=%d err=%v", count429.Load(), err)
	}
	count429.Store(0)
	if err := c429.PatchObj(ctx, "v1", "ConfigMap", "default", "cm1", types.JSONPatchType, []byte(`[{"op":"replace","path":"/data/k","value":"v2"}]`)); err != nil || count429.Load() != 2 {
		t.Fatalf("JSONPatch 429 retry failed: attempts=%d err=%v", count429.Load(), err)
	}
}
