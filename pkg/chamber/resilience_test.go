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

package chamber

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func makeFakeRepoRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	baseDir := filepath.Join(root, "deploy", "base")
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(baseDir, "kustomization.yaml"), []byte("apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return root
}

func TestResolveDeployDirE(t *testing.T) {
	fakeRepo := makeFakeRepoRoot(t)
	outsideDir := t.TempDir()

	// 1. Valid KUEUE_OPTIMIZER_ROOT takes precedence even when CWD is outside repo.
	t.Run("valid_env_root", func(t *testing.T) {
		t.Chdir(outsideDir)
		t.Setenv("KUEUE_OPTIMIZER_ROOT", fakeRepo)
		deployDir, rootDir, err := ResolveDeployDirE()
		if err != nil {
			t.Fatalf("ResolveDeployDirE: %v", err)
		}
		if rootDir != fakeRepo || deployDir != filepath.Join(fakeRepo, "deploy") {
			t.Errorf("got (%q, %q), want (%q, %q)", deployDir, rootDir, filepath.Join(fakeRepo, "deploy"), fakeRepo)
		}
	})

	// 2. Invalid KUEUE_OPTIMIZER_ROOT fails loudly naming KUEUE_OPTIMIZER_ROOT (does not fall back to CWD!).
	t.Run("invalid_env_root_fails_loudly", func(t *testing.T) {
		badRoot := t.TempDir()
		t.Setenv("KUEUE_OPTIMIZER_ROOT", badRoot)
		_, _, err := ResolveDeployDirE()
		if err == nil || !strings.Contains(err.Error(), "KUEUE_OPTIMIZER_ROOT") {
			t.Fatalf("expected error naming KUEUE_OPTIMIZER_ROOT, got %v", err)
		}
		d, r := ResolveDeployDir()
		if d != "" || r != "" {
			t.Errorf("ResolveDeployDir() on error = (%q, %q), want (\"\", \"\")", d, r)
		}
		if _, err := NewChamberManager(ChamberOptions{ChamberNamespace: "bad-env-test"}); err == nil || !strings.Contains(err.Error(), "KUEUE_OPTIMIZER_ROOT") {
			t.Errorf("NewChamberManager expected KUEUE_OPTIMIZER_ROOT error, got %v", err)
		}
	})

	// 3. Executable path ancestor walk (including symlinked binary) works from outside CWD.
	t.Run("executable_symlink_ancestor", func(t *testing.T) {
		binDir := filepath.Join(fakeRepo, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatal(err)
		}
		realBin := filepath.Join(binDir, "kueue-optimizer")
		if err := os.WriteFile(realBin, []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		linkBin := filepath.Join(outsideDir, "kueue-optimizer-link")
		if err := os.Symlink(realBin, linkBin); err != nil {
			t.Fatal(err)
		}
		deployDir, rootDir, err := resolveDeployDirFrom("", linkBin, outsideDir)
		if err != nil {
			t.Fatalf("resolveDeployDirFrom(symlink exe): %v", err)
		}
		resolvedRepo, _ := filepath.EvalSymlinks(fakeRepo)
		if rootDir != resolvedRepo || deployDir != filepath.Join(resolvedRepo, "deploy") {
			t.Errorf("got (%q, %q), want (%q, %q)", deployDir, rootDir, filepath.Join(resolvedRepo, "deploy"), resolvedRepo)
		}
	})

	// 4. Outside repo with unset KUEUE_OPTIMIZER_ROOT fails loudly (never fabricates <cwd>/deploy).
	t.Run("outside_repo_fails_loudly", func(t *testing.T) {
		t.Chdir(outsideDir)
		t.Setenv("KUEUE_OPTIMIZER_ROOT", "")
		deployDir, rootDir, err := ResolveDeployDirE()
		if err == nil {
			t.Fatalf("expected error outside repo, got (%q, %q)", deployDir, rootDir)
		}
		if !strings.Contains(err.Error(), "KUEUE_OPTIMIZER_ROOT") {
			t.Errorf("expected actionable error mentioning KUEUE_OPTIMIZER_ROOT, got: %v", err)
		}
		d, r := ResolveDeployDir()
		if d != "" || r != "" {
			t.Errorf("ResolveDeployDir() outside repo = (%q, %q), want empty", d, r)
		}
		if _, err := NewChamberManager(ChamberOptions{ChamberNamespace: "outside-repo-test"}); err == nil {
			t.Errorf("NewChamberManager outside repo should fail loudly")
		}
	})
}

func TestNoProxyHTTPClientNoGoroutineLeak(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	ctx := context.Background()

	// Warm up shared transport with 1 call so baseline includes the 1 reused keep-alive connection.
	if !probeHTTPReady(ctx, srv.URL, "/v2/", 2*time.Second) {
		t.Fatalf("warm-up probeHTTPReady failed")
	}
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	const iterations = 50
	for range iterations {
		if !probeHTTPReady(ctx, srv.URL, "/v2/", 2*time.Second) {
			t.Fatalf("probeHTTPReady returned false")
		}
	}
	runtime.GC()
	time.Sleep(30 * time.Millisecond)
	afterShared := runtime.NumGoroutine()
	if delta := afterShared - baseGoroutines; delta > 10 {
		t.Fatalf("goroutine leak detected in noProxyHTTPClient: baseline=%d after %d requests=%d (delta=%d)",
			baseGoroutines, iterations, afterShared, delta)
	}

	// Also verify ChamberManager-owned transport reuses connections and cleans up idle conns on Close().
	mgr, err := NewChamberManager(ChamberOptions{ChamberNamespace: "chamber-http-leak"})
	if err != nil {
		t.Fatal(err)
	}
	baseMgr := runtime.NumGoroutine()
	client := mgr.noProxyClient(2 * time.Second)
	for range iterations {
		if !probeHTTPReadyWithClient(ctx, client, srv.URL, "/-/ready", 2*time.Second) {
			t.Fatalf("probeHTTPReadyWithClient returned false")
		}
	}
	mgr.Close()
	// Wait briefly for closed keep-alive readLoop/writeLoop goroutines to exit.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseMgr+4 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if afterClose := runtime.NumGoroutine(); afterClose > baseMgr+8 {
		t.Fatalf("goroutines did not return near baseline after ChamberManager.Close(): baseline=%d after=%d", baseMgr, afterClose)
	}
}

func TestFeatureGateRecoveryPatchFailurePreservesGatesAndSurfacesError(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	cfgDir := filepath.Join(tmpDir, "config")
	if err := os.MkdirAll(cfgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	initialCfg := `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
featureGates:
  BadFutureGate: true
  TopologyAwareScheduling: true
`
	if err := os.WriteFile(filepath.Join(cfgDir, "controller_manager_config.yaml"), []byte(initialCfg), 0o644); err != nil {
		t.Fatal(err)
	}

	var restartCalls atomic.Int32
	hostSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/apis/apps/v1/namespaces/chamber-fg-fail/deployments":
			_ = json.NewEncoder(w).Encode(appsv1.DeploymentList{
				Items: []appsv1.Deployment{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "kueue-controller-manager", Namespace: "chamber-fg-fail", Generation: 1},
						Status:     appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 0, AvailableReplicas: 0},
					},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/chamber-fg-fail/pods":
			_ = json.NewEncoder(w).Encode(corev1.PodList{
				Items: []corev1.Pod{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "kueue-controller-manager-xyz", Namespace: "chamber-fg-fail"},
						Status: corev1.PodStatus{
							ContainerStatuses: []corev1.ContainerStatus{
								{
									Name: "manager",
									State: corev1.ContainerState{
										Terminated: &corev1.ContainerStateTerminated{ExitCode: 1},
									},
								},
							},
						},
					},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/chamber-fg-fail/pods/kueue-controller-manager-xyz/log":
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("failed to parse feature gates: unrecognized feature gate: BadFutureGate\n"))
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/namespaces/chamber-fg-fail/configmaps/kueue-manager-config":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","code":500,"message":"simulated configmap patch failure"}`))
		case r.Method == http.MethodPatch && r.URL.Path == "/apis/apps/v1/namespaces/chamber-fg-fail/deployments/kueue-controller-manager":
			restartCalls.Add(1)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(appsv1.Deployment{})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer hostSrv.Close()

	hc, err := k8sclient.NewHostClientFromConfig(&rest.Config{Host: hostSrv.URL, QPS: 1000, Burst: 1000})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-fg-fail",
		KueueImage:       "example.com/kueue:custom",
		HostClient:       hc,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.pollInterval = 20 * time.Millisecond

	// 1. Direct call: returns error, preserves BadFutureGate in fgState, does NOT restart Deployment.
	fgState := map[string]bool{
		"BadFutureGate":           true,
		"TopologyAwareScheduling": true,
	}
	recErr := mgr.maybeRecoverKueueFeatureGates(ctx, tmpDir, fgState)
	if recErr == nil {
		t.Fatalf("expected error when PatchConfigMap returns 500, got nil")
	}
	if !fgState["BadFutureGate"] {
		t.Errorf("BadFutureGate must NOT be deleted from fgState when PatchConfigMap fails: %v", fgState)
	}
	if got := restartCalls.Load(); got != 0 {
		t.Errorf("RestartDeployment must NOT be called when PatchConfigMap fails; got %d call(s)", got)
	}

	// 2. Rollout timeout surfaces the last feature-gate recovery error in its diagnostic.
	rolloutErr := mgr.waitForAllChamberDeployments(ctx, tmpDir, fgState, 120*time.Millisecond)
	if rolloutErr == nil {
		t.Fatalf("expected rollout timeout error")
	}
	if !strings.Contains(rolloutErr.Error(), "last feature-gate recovery error") ||
		!strings.Contains(rolloutErr.Error(), "simulated configmap patch failure") {
		t.Errorf("rollout timeout error missing recovery diagnostic: %v", rolloutErr)
	}
	if got := restartCalls.Load(); got != 0 {
		t.Errorf("RestartDeployment should remain 0 after failed recovery retries, got %d", got)
	}
}

func TestDockerRunnerTimeoutDetectionAndStderrStreaming(t *testing.T) {
	ctx := context.Background()

	// 1. Real subprocess killed by CommandContext deadline wraps context.DeadlineExceeded.
	_, err := execDockerCommand(ctx, "sh", 50*time.Millisecond, false, "-c", "sleep 5")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("execDockerCommand short timeout err = %v, want errors.Is(err, context.DeadlineExceeded)", err)
	}

	// 2. EnsureDockerAvailable and DockerImageExistsLocally trigger their timeout branches on real timeout.
	orig := dockerCmdRunner
	t.Cleanup(func() { dockerCmdRunner = orig })
	dockerCmdRunner = func(c context.Context, _ time.Duration, stream bool, _ ...string) (DockerExecResult, error) {
		return execDockerCommand(c, "sh", 50*time.Millisecond, stream, "-c", "sleep 5")
	}

	if err := EnsureDockerAvailable(ctx, "build test image"); err == nil || !strings.Contains(err.Error(), "Timed out verifying Docker daemon") {
		t.Errorf("EnsureDockerAvailable timeout err = %v, want 'Timed out verifying Docker daemon'", err)
	}
	if _, err := DockerImageExistsLocally(ctx, "local/kueue:dev"); err == nil || !strings.Contains(err.Error(), "Timed out inspecting local Docker image") {
		t.Errorf("DockerImageExistsLocally timeout err = %v, want 'Timed out inspecting local Docker image'", err)
	}

	// 3. streamOutput=true still captures stderr into DockerExecResult.Stderr via MultiWriter.
	res, err := execDockerCommand(ctx, "sh", 5*time.Second, true, "-c", "echo buildkit-progress-err >&2; exit 2")
	if err == nil || res.ExitCode != 2 {
		t.Fatalf("expected exit 2, got res=%+v err=%v", res, err)
	}
	if !strings.Contains(res.Stderr, "buildkit-progress-err") {
		t.Errorf("streamOutput=true failed to capture stderr tail: %q", res.Stderr)
	}

	// 4. tailBuffer caps memory and keeps the newest suffix.
	tb := newTailBuffer(16)
	_, _ = tb.Write([]byte("0123456789"))
	_, _ = tb.Write([]byte("abcdefghijkl"))
	got := tb.String()
	if !strings.HasPrefix(got, "...[truncated]...\n") || !strings.HasSuffix(got, "6789abcdefghijkl") {
		t.Errorf("tailBuffer unexpected result: %q", got)
	}
}

func TestEnsureRegistryStagedOrConnectedOnlyRestagesOnNotFound(t *testing.T) {
	cs := fake.NewClientset()
	cs.PrependReactor("get", "deployments", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
		return true, nil, apierrors.NewForbidden(k8sschema.GroupResource{Group: "apps", Resource: "deployments"}, "kwok-registry", errors.New("rbac denied"))
	})
	var createdOrPatched atomic.Int32
	cs.PrependReactor("create", "*", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
		createdOrPatched.Add(1)
		return false, nil, nil
	})
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)

	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-reg-rbac",
		HostClient:       host,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	err = mgr.ensureRegistryStagedOrConnected(context.Background(), true)
	if err == nil || !apierrors.IsForbidden(err) {
		t.Fatalf("expected Forbidden error without re-staging, got %v", err)
	}
	if createdOrPatched.Load() != 0 {
		t.Errorf("must not re-stage registry on non-NotFound GetDeployment error")
	}
}

func TestSyncKueueConfigurationToKWOKAPIServerAndApplyKWOKStages(t *testing.T) {
	ctx := context.Background()

	// Virtual apiserver mock recording SSA PATCH paths.
	var (
		mu         sync.Mutex
		patchPaths []string
	)
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPatch {
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			patchPaths = append(patchPaths, r.URL.Path)
			mu.Unlock()
			_, _ = w.Write(body)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer apiSrv.Close()

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: apiSrv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()

	// 1. 404 NotFound reading live ConfigMap -> returns nil (no error).
	csNotFound := fake.NewClientset()
	mgr404, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-sync-404",
		HostClient:       k8sclient.NewHostClientFromClients(nil, csNotFound, nil),
		ChamberClient:    cc,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr404.Close()
	if err := mgr404.SyncKueueConfigurationToKWOKAPIServer(ctx); err != nil {
		t.Fatalf("SyncKueueConfigurationToKWOKAPIServer(404) unexpected error: %v", err)
	}

	// 2. 403 Forbidden reading live ConfigMap -> returns error (must NOT hide read errors).
	csForb := fake.NewClientset()
	csForb.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
		return true, nil, apierrors.NewForbidden(k8sschema.GroupResource{Resource: "configmaps"}, "kueue-manager-config", errors.New("denied"))
	})
	mgr403, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-sync-403",
		HostClient:       k8sclient.NewHostClientFromClients(nil, csForb, nil),
		ChamberClient:    cc,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr403.Close()
	if err := mgr403.SyncKueueConfigurationToKWOKAPIServer(ctx); err == nil || !apierrors.IsForbidden(err) {
		t.Fatalf("SyncKueueConfigurationToKWOKAPIServer(403) = %v, want Forbidden error", err)
	}

	// 3. Valid live ConfigMap mirrors Namespace + ConfigMap via SSA, and ApplyKWOKStages applies stages.
	csGood := fake.NewClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "kueue-manager-config", Namespace: "chamber-sync-ok"},
		Data:       map[string]string{"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\n"},
	})
	mgrOK, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-sync-ok",
		HostClient:       k8sclient.NewHostClientFromClients(nil, csGood, nil),
		ChamberClient:    cc,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgrOK.Close()
	if err := mgrOK.SyncKueueConfigurationToKWOKAPIServer(ctx); err != nil {
		t.Fatalf("SyncKueueConfigurationToKWOKAPIServer(ok): %v", err)
	}
	if err := mgrOK.ApplyKWOKStages(ctx); err != nil {
		t.Fatalf("ApplyKWOKStages: %v", err)
	}

	mu.Lock()
	joined := strings.Join(patchPaths, "\n")
	mu.Unlock()
	if !strings.Contains(joined, "/api/v1/namespaces/kueue-system/configmaps/kueue-manager-config") {
		t.Errorf("expected mirrored ConfigMap SSA patch, got paths:\n%s", joined)
	}
	if !strings.Contains(joined, "/apis/kwok.x-k8s.io/v1alpha1/stages/") {
		t.Errorf("expected KWOK Stage SSA patches, got paths:\n%s", joined)
	}
}

func TestApplyExtensionVirtualResourcesTimeoutIncludesListError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
			return
		}
		if r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/admissionchecks" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","code":403,"message":"admissionchecks forbidden"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()

	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-ext-403",
		Extensions:       []*ChamberExtension{{Name: "ext1", AdmissionCheckNames: []string{"ext-ac"}}},
		ChamberClient:    cc,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.pollInterval = 10 * time.Millisecond

	err = mgr.ApplyExtensionVirtualResources(context.Background(), 100*time.Millisecond)
	if err == nil {
		t.Fatalf("expected timeout error")
	}
	if !strings.Contains(err.Error(), "last list error") || !strings.Contains(err.Error(), "403") {
		t.Errorf("timeout error should include last list error (403), got: %v", err)
	}
}

func TestUpdateKueueImageDoesNotMutatePublicFieldAndPortLockSafety(t *testing.T) {
	ctx := context.Background()
	cs := fake.NewClientset(&appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "kueue-controller-manager", Namespace: "chamber-hotswap", Generation: 1},
		Spec:       appsv1.DeploymentSpec{},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: 1,
			Replicas:           1,
			UpdatedReplicas:    1,
			ReadyReplicas:      1,
			AvailableReplicas:  1,
		},
	})
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-hotswap",
		KueueImage:       "registry.example.com/kueue:orig",
		HostClient:       host,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.pollInterval = 5 * time.Millisecond

	resolved, err := mgr.UpdateKueueImage(ctx, "registry.example.com/kueue:new", "", time.Second, false)
	if err != nil {
		t.Fatalf("UpdateKueueImage: %v", err)
	}
	if resolved != "registry.example.com/kueue:new" {
		t.Errorf("resolved = %q", resolved)
	}
	if mgr.KueueImage != "registry.example.com/kueue:orig" {
		t.Errorf("UpdateKueueImage mutated public KueueImage to %q, want original %q", mgr.KueueImage, "registry.example.com/kueue:orig")
	}

	// Concurrent reads/writes of RegistryPort and PrometheusPort via accessors must be race-free.
	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		for i := range 100 {
			mgr.setRegistryPort(30500+i, true)
		}
	}()
	go func() {
		defer wg.Done()
		for range 100 {
			_ = mgr.EffectiveRegistryPort()
			_ = mgr.registryBaseURL()
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 100 {
			mgr.setPrometheusPort(19090 + i)
		}
	}()
	go func() {
		defer wg.Done()
		for range 100 {
			_ = mgr.EffectivePrometheusPort()
		}
	}()
	wg.Wait()
}

func TestWritePKIFilesAtomicFreshAndOverwrite(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "pki-atomic")
	files1 := map[string][]byte{
		"ca.crt": []byte("ca-v1"),
		"ca.key": []byte("key-v1"),
	}
	if err := writePKIFilesAtomic(dir, files1); err != nil {
		t.Fatalf("writePKIFilesAtomic(fresh): %v", err)
	}
	st, err := os.Stat(dir)
	if err != nil || st.Mode().Perm() != 0o700 {
		t.Fatalf("fresh dir mode = %v, err=%v", st, err)
	}
	keySt, err := os.Stat(filepath.Join(dir, "ca.key"))
	if err != nil || keySt.Mode().Perm() != 0o600 {
		t.Fatalf("ca.key mode = %v, err=%v", keySt, err)
	}

	// Overwrite existing non-empty directory cleanly.
	files2 := map[string][]byte{
		"ca.crt": []byte("ca-v2"),
		"ca.key": []byte("key-v2"),
	}
	if err := writePKIFilesAtomic(dir, files2); err != nil {
		t.Fatalf("writePKIFilesAtomic(overwrite): %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil || string(got) != "ca-v2" {
		t.Fatalf("overwrite ca.crt = %q, err=%v", string(got), err)
	}
}

func TestPrepareExtensionImagesBeforeDeployAndRegistryMemoryUsageError(t *testing.T) {
	ctx := context.Background()

	// Registry mock serving HEAD manifest digest.
	regSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Docker-Content-Digest", "sha256:abcdef01")
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer regSrv.Close()

	fakeDocker := func(_ context.Context, _ time.Duration, _ bool, args ...string) (DockerExecResult, error) {
		if len(args) >= 3 && args[0] == "image" && args[1] == "inspect" && args[2] == "missing-never:v1" {
			return DockerExecResult{Stderr: "Error: No such image", ExitCode: 1}, errors.New("exit 1")
		}
		return DockerExecResult{}, nil
	}

	extOK := &ChamberExtension{
		Name: "ext-local",
		HostDocs: []*unstructured.Unstructured{
			{Object: map[string]any{
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata":   map[string]any{"name": "ext-ctrl"},
				"spec": map[string]any{
					"template": map[string]any{
						"spec": map[string]any{
							"containers": []any{
								map[string]any{"name": "ctrl", "image": "my-local-ext:dev"},
								map[string]any{"name": "sidecar", "image": "gcr.io/public/sidecar:v1"},
							},
						},
					},
				},
			}},
		},
		OverriddenContainers: map[[2]string]bool{},
	}
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-ext-img",
		Extensions:       []*ChamberExtension{extOK},
		HostClient:       k8sclient.NewHostClientFromClients(nil, fake.NewClientset(), nil),
		DockerRunner:     fakeDocker,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.registryBaseURLOverride = regSrv.URL

	resolved, err := mgr.PrepareExtensionImagesBeforeDeploy(ctx)
	if err != nil {
		t.Fatalf("PrepareExtensionImagesBeforeDeploy: %v", err)
	}
	wantPrefix := "localhost:30500/my-local-ext:dev@sha256:abcdef01"
	if got := resolved["my-local-ext:dev"]; got != wantPrefix {
		t.Errorf("resolved[my-local-ext:dev] = %q, want %q", got, wantPrefix)
	}
	if _, skipped := resolved["gcr.io/public/sidecar:v1"]; skipped {
		t.Errorf("remote unoverridden sidecar image should not be pushed")
	}

	// imagePullPolicy=Never with missing local image must fail fast.
	extNever := &ChamberExtension{
		Name: "ext-never",
		HostDocs: []*unstructured.Unstructured{
			{Object: map[string]any{
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata":   map[string]any{"name": "ext-ctrl"},
				"spec": map[string]any{
					"template": map[string]any{
						"spec": map[string]any{
							"containers": []any{
								map[string]any{"name": "ctrl", "image": "missing-never:v1", "imagePullPolicy": "Never"},
							},
						},
					},
				},
			}},
		},
		OverriddenContainers: map[[2]string]bool{},
	}
	mgrNever, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-ext-never",
		Extensions:       []*ChamberExtension{extNever},
		DockerRunner:     fakeDocker,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgrNever.Close()
	if _, err := mgrNever.PrepareExtensionImagesBeforeDeploy(ctx); err == nil || !strings.Contains(err.Error(), "imagePullPolicy=Never") {
		t.Fatalf("expected imagePullPolicy=Never error, got %v", err)
	}

	// GetChamberRegistryMemoryUsage returns a non-nil error (never nil, nil) when kwok-registry is missing.
	if usage, err := mgr.GetChamberRegistryMemoryUsage(ctx); err == nil || usage != nil {
		t.Errorf("GetChamberRegistryMemoryUsage(missing deployment) = (%+v, %v), want (nil, error)", usage, err)
	}
}

func TestFeatureGateRecoveryRetriesTransientRestartAndDropsChildOnParentRejection(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	cfgDir := filepath.Join(tmpDir, "config")
	if err := os.MkdirAll(cfgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	origCfg := ApacheYAMLHeader + "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nfeatureGates:\n  TASReplaceNodeOnPodTermination: true\n"
	cfgPath := filepath.Join(cfgDir, "controller_manager_config.yaml")
	if err := os.WriteFile(cfgPath, []byte(origCfg), 0o644); err != nil {
		t.Fatal(err)
	}

	var patchCalls atomic.Int32
	var restartCalls atomic.Int32
	failFirstRestart := atomic.Bool{}
	failFirstRestart.Store(true)

	hostSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods"):
			_ = json.NewEncoder(w).Encode(corev1.PodList{
				Items: []corev1.Pod{{
					ObjectMeta: metav1.ObjectMeta{Name: "kueue-cm-0", Namespace: "chamber-fg-retry"},
					Status: corev1.PodStatus{
						ContainerStatuses: []corev1.ContainerStatus{
							{Name: "sidecar", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
							{Name: "manager", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}}},
						},
					},
				}},
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/log"):
			// Reject parent gate TopologyAwareScheduling even though fgState only had child TASReplaceNodeOnPodTermination.
			_, _ = w.Write([]byte("error: unrecognized feature gate: TopologyAwareScheduling\n"))
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/configmaps/kueue-manager-config"):
			patchCalls.Add(1)
			_ = json.NewEncoder(w).Encode(corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "kueue-manager-config"}})
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/deployments/kueue-controller-manager"):
			n := restartCalls.Add(1)
			if n == 1 && failFirstRestart.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				_ = json.NewEncoder(w).Encode(metav1.Status{Status: "Failure", Message: "transient restart error", Code: 500})
				return
			}
			_ = json.NewEncoder(w).Encode(appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "kueue-controller-manager"}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer hostSrv.Close()

	hc, err := k8sclient.NewHostClientFromConfig(&rest.Config{Host: hostSrv.URL, QPS: 1000, Burst: 1000})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-fg-retry",
		KueueImage:       "example.com/kueue:custom",
		HostClient:       hc,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Only child gate is in fgState; parent TopologyAwareScheduling is rejected by Kueue.
	fgState := map[string]bool{"TASReplaceNodeOnPodTermination": true}
	err1 := mgr.maybeRecoverKueueFeatureGates(ctx, tmpDir, fgState)
	if err1 == nil || !strings.Contains(err1.Error(), "restart deployment/kueue-controller-manager") {
		t.Fatalf("first call expected RestartDeployment error, got %v", err1)
	}
	if len(fgState) != 0 {
		t.Errorf("expected child gate dropped from fgState after parent rejection, got %v", fgState)
	}
	if patchCalls.Load() != 1 || restartCalls.Load() != 1 {
		t.Fatalf("after call 1: patchCalls=%d restartCalls=%d, want 1, 1", patchCalls.Load(), restartCalls.Load())
	}

	// Second call with now-empty fgState MUST retry RestartDeployment cleanly without re-patching.
	if err2 := mgr.maybeRecoverKueueFeatureGates(ctx, tmpDir, fgState); err2 != nil {
		t.Fatalf("second call expected RestartDeployment retry to succeed, got %v", err2)
	}
	if patchCalls.Load() != 1 || restartCalls.Load() != 2 {
		t.Fatalf("after call 2: patchCalls=%d restartCalls=%d, want 1, 2", patchCalls.Load(), restartCalls.Load())
	}
}

func TestQueryClusterStatusNilManagerJobSetFallbackAndFastFailMidPoll(t *testing.T) {
	ctx := context.Background()
	// 1. Nil manager must not panic.
	nilSnap := QueryClusterStatus(ctx, nil, QueryClusterStatusOptions{})
	if nilSnap.Reachable {
		t.Errorf("expected Reachable=false for nil manager")
	}

	// 2. FastFail mid-poll outage: ClusterQueues succeeds, then server drops connection for JobSets/Pods.
	var calls atomic.Int32
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 1 && strings.Contains(r.URL.Path, "clusterqueues") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"cq1"},"status":{"admittedWorkloads":1}}]}`))
			return
		}
		// Simulate abrupt cluster death mid-poll.
		hj, ok := w.(http.Hijacker)
		if ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-status-midpoll",
		ChamberClient:    cc,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	snap := QueryClusterStatus(ctx, mgr, QueryClusterStatusOptions{
		FastFail:       true,
		RequestTimeout: 500 * time.Millisecond,
	})
	if snap.Reachable {
		t.Errorf("expected Reachable=false when apiserver dies mid-poll under FastFail, got true")
	}
}

func TestCloseClosesClientInstalledConcurrentlyUnderPFMu(t *testing.T) {
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-close-race",
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Simulate EnsureKWOKConnection holding pfMu while Close() enters Phase 1 and then blocks on pfMu.
	mgr.pfMu.Lock()
	closeDone := make(chan struct{})
	go func() {
		mgr.Close()
		close(closeDone)
	}()
	// Give Close() a moment to finish Phase 1 (seeing nil chamberClient) and block on pfMu.
	time.Sleep(40 * time.Millisecond)

	// Now "EnsureKWOKConnection" finishes and installs readyCC before releasing pfMu.
	readyCC, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: "https://127.0.0.1:16497"}, nil)
	if err != nil {
		mgr.pfMu.Unlock()
		t.Fatal(err)
	}
	mgr.mu.Lock()
	mgr.chamberClient = readyCC
	mgr.clientKubeconfigDigest = "digest-v1"
	mgr.mu.Unlock()
	mgr.pfMu.Unlock()

	select {
	case <-closeDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Close() did not complete")
	}

	if !readyCC.IsClosed() {
		t.Errorf("expected readyCC installed concurrently during Close() to be closed")
	}
	if mgr.ChamberClient() != nil {
		t.Errorf("expected mgr.ChamberClient() == nil after Close()")
	}
}

func TestQueryClusterStatusDeadWorkerFastFail404AndMidQueryWatchFallback(t *testing.T) {
	ctx := context.Background()

	// 1. Lightweight query (FastFail=false) against an unreachable dead worker MUST report Reachable=false.
	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	deadURL := deadSrv.URL
	deadSrv.Close() // closed immediately -> connection refused

	deadCC, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: deadURL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer deadCC.Close()
	deadMgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-dead-worker",
		ChamberClient:    deadCC,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer deadMgr.Close()

	// Use short context timeout so DefaultRequestOptions doesn't wait full backoff on closed port.
	shortCtx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancel()
	deadSnap := queryClusterStatusCore(shortCtx, deadMgr, clusterStatusQuerySpec{
		IncludeWorkloads: true,
		IncludePods:      true,
		FastFail:         false,
	})
	if deadSnap.Reachable {
		t.Errorf("dead worker under lightweight FastFail=false query reported Reachable=true, want false")
	}

	// 2. FastFail=true with 404/403 on ClusterQueues & JobSets but 200 on Pods MUST stay Reachable=true!
	partialSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "clusterqueues"):
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","code":404}`))
		case strings.Contains(r.URL.Path, "jobsets"):
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","code":403}`))
		case strings.Contains(r.URL.Path, "/pods"):
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"p1","namespace":"default"},"status":{"phase":"Running"}}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer partialSrv.Close()

	partialCC, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: partialSrv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer partialCC.Close()
	partialMgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-404-pods",
		ChamberClient:    partialCC,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer partialMgr.Close()

	partialSnap := QueryClusterStatus(ctx, partialMgr, QueryClusterStatusOptions{
		FastFail:       true,
		RequestTimeout: 500 * time.Millisecond,
	})
	if !partialSnap.Reachable {
		t.Errorf("FastFail with 404/403 on ClusterQueues/JobSets and 200 on Pods reported Reachable=false, want true")
	}
	if partialSnap.PodsRunning != 1 {
		t.Errorf("PodsRunning = %d, want 1", partialSnap.PodsRunning)
	}

	// 3. Mid-query WatchCache degradation: ClusterQueues served from synced watch cache (with watchJobSets=false),
	// JobSets hits REST server which simulates a watch drop via wc.MarkUnhealthy() while watches
	// cannot re-open, and subsequent Workloads + Pods steps MUST seamlessly fall back to live REST!
	csWC := fake.NewSimpleClientset()
	var blockReopen atomic.Bool
	csWC.PrependWatchReactor("pods", func(_ k8stesting.Action) (bool, watch.Interface, error) {
		if blockReopen.Load() {
			return true, nil, errors.New("watch outage")
		}
		return false, nil, nil
	})
	kueueCS := kueuefake.NewSimpleClientset(&kueuev1beta2.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "cq-cached"},
		Status:     kueuev1beta2.ClusterQueueStatus{AdmittedWorkloads: 2},
	})
	scheme := k8sruntime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[k8sschema.GroupVersionResource]string{})
	wc := k8sclient.NewClusterWatchCacheFromClients(csWC, kueueCS, dyn, false)
	if err := wc.Start(ctx, 5*time.Second); err != nil {
		t.Fatalf("wc.Start: %v", err)
	}
	defer wc.Stop()

	var restPodsHits atomic.Int32
	liveSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "jobsets"):
			// Watch cache goes unhealthy mid-query right after Step 1 (ClusterQueues) succeeded!
			blockReopen.Store(true)
			wc.MarkUnhealthy()
			_, _ = w.Write([]byte(`{"apiVersion":"jobset.x-k8s.io/v1alpha2","kind":"JobSetList","items":[]}`))
		case strings.Contains(r.URL.Path, "workloads"):
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"wl-live","namespace":"default"},"status":{"conditions":[{"type":"Admitted","status":"True"}]}}]}`))
		case strings.Contains(r.URL.Path, "/pods"):
			restPodsHits.Add(1)
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"p-live","namespace":"default"},"status":{"phase":"Running"}}]}`))
		default:
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	}))
	defer liveSrv.Close()
	liveCC, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: liveSrv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer liveCC.Close()
	liveMgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-wc-fallback",
		ChamberClient:    liveCC,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer liveMgr.Close()
	liveMgr.SetWatchCache(wc)

	liveSnap := QueryClusterStatus(ctx, liveMgr, QueryClusterStatusOptions{
		IncludeKueueWorkloads: true,
		FastFail:              false,
	})
	if !liveSnap.Reachable || !liveSnap.WorkloadsQueryOK || liveSnap.WorkloadsAdmitted != 1 || liveSnap.PodsRunning != 1 || restPodsHits.Load() == 0 {
		t.Errorf("mid-query watch degradation failed to fall back to REST: restPodsHits=%d snap=%+v", restPodsHits.Load(), liveSnap)
	}
}

func TestStartOrRestartAPIServerPFLockedDoesNotReuseClientWithUnknownDigestWhenDiskDigestKnown(t *testing.T) {
	// Pre-injected client has clientKubeconfigDigest == "". When startOrRestartAPIServerPFLocked
	// receives a non-empty kcDigest from fresh PKI on disk, canReuseCC must be false (never reuse
	// the stale client even if its /readyz responded before, forcing a reload from kcPath).
	var readyzCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			readyzCalls.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()

	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-digest-reload",
		ChamberClient:    cc,
		HostClient:       k8sclient.NewHostClientFromClients(nil, fake.NewClientset(), nil),
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Cancel context immediately so if it attempts to reconnect/reload (instead of wrongly returning cc),
	// it returns context.Canceled instead of reusing cc!
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	mgr.pfMu.Lock()
	gotCC, err := mgr.startOrRestartAPIServerPFLocked(cctx, "/nonexistent/kubeconfig", "fresh-sha256-digest", nil, mgr.closeGen.Load(), time.Second)
	mgr.pfMu.Unlock()
	if err == nil || gotCC == cc {
		t.Fatalf("expected startOrRestartAPIServerPFLocked to reject reusing client with unknown digest when fresh kcDigest is provided, got cc=%v err=%v", gotCC, err)
	}
	if readyzCalls.Load() != 0 {
		t.Errorf("expected stale unknown-digest client NOT to be probed for reuse, readyzCalls=%d", readyzCalls.Load())
	}

	// Same check on public EnsureKWOKConnection when diskDigest is already populated on mgr.
	mgr.mu.Lock()
	mgr.kubeconfigDigest = "rotated-disk-digest"
	mgr.mu.Unlock()
	gotCC2, err2 := mgr.EnsureKWOKConnection(cctx, false)
	if err2 == nil || gotCC2 == cc {
		t.Fatalf("EnsureKWOKConnection bypassed PKI rotation for unknown-digest client: cc=%v err=%v", gotCC2, err2)
	}
	if readyzCalls.Load() != 0 {
		t.Errorf("EnsureKWOKConnection probed stale unknown-digest client despite known diskDigest: readyzCalls=%d", readyzCalls.Load())
	}
}

func TestPass5CloseGenAbortsQueuedEnsureAndPreloadedDeadWorkerReachableFalse(t *testing.T) {
	ctx := context.Background()

	// 1. EnsureKWOKConnection queued on pfMu while Close() holds pfMu MUST abort post-Close()
	// instead of dialing a brand-new leaked connection.
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-close-queued",
		HostClient:       k8sclient.NewHostClientFromClients(nil, fake.NewClientset(), nil),
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	mgr.pfMu.Lock()
	ensureErrCh := make(chan error, 1)
	go func() {
		_, cErr := mgr.EnsureKWOKConnection(ctx, false)
		ensureErrCh <- cErr
	}()
	time.Sleep(30 * time.Millisecond)
	// Bump closeGen as Close() does before releasing pfMu.
	mgr.closeGen.Add(1)
	mgr.pfMu.Unlock()
	select {
	case cErr := <-ensureErrCh:
		if cErr == nil || !strings.Contains(cErr.Error(), "closed") {
			t.Fatalf("queued EnsureKWOKConnection expected close-abort error, got %v", cErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("queued EnsureKWOKConnection timed out")
	}

	// 2. queryClusterStatusCore with PreloadedWorkloads != nil + IncludePods == true MUST return
	// Reachable=false when worker is disconnected (cc == nil) or Pods returns 404/403!
	disconnMgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-preloaded-disconn",
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer disconnMgr.Close()
	disconnSnap := queryClusterStatusCore(ctx, disconnMgr, clusterStatusQuerySpec{
		IncludeWorkloads:   true,
		IncludePods:        true,
		PreloadedWorkloads: []*kueuev1beta2.Workload{},
		FastFail:           true,
	})
	if disconnSnap.Reachable {
		t.Errorf("disconnected worker with PreloadedWorkloads + IncludePods reported Reachable=true, want false")
	}

	// 404 Pods with PreloadedWorkloads + FastFail=true must also report Reachable=false (0 live steps succeeded).
	srv404 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv404.Close()
	cc404, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv404.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc404.Close()
	mgr404, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-preloaded-404",
		ChamberClient:    cc404,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr404.Close()
	snap404 := queryClusterStatusCore(ctx, mgr404, clusterStatusQuerySpec{
		IncludeWorkloads:   true,
		IncludePods:        true,
		PreloadedWorkloads: []*kueuev1beta2.Workload{},
		FastFail:           true,
		RequestTimeout:     500 * time.Millisecond,
	})
	if snap404.Reachable {
		t.Errorf("worker with 404 Pods + PreloadedWorkloads reported Reachable=true, want false")
	}

	// Manager lightweight query with ONLY PreloadedWorkloads (needsLive == false) stays Reachable=true.
	mgrPreSnap := queryClusterStatusCore(ctx, disconnMgr, clusterStatusQuerySpec{
		IncludeWorkloads:   true,
		PreloadedWorkloads: []*kueuev1beta2.Workload{},
	})
	if !mgrPreSnap.Reachable {
		t.Errorf("preloaded-only query (no live steps requested) expected Reachable=true")
	}
}

func TestPass6RegistryListTagsErrorAndWFPRDisableGateReconciliation(t *testing.T) {
	ctx := context.Background()

	// 1. listRegistryImagesWithClient returns an error on /v2/<repo>/tags/list HTTP 500 or malformed JSON
	// instead of silently returning an empty list, while skipping HTTP 404 (deleted/GC'd repo).
	reg500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/_catalog":
			_, _ = w.Write([]byte(`{"repositories":["kueue"]}`))
		case "/v2/kueue/tags/list":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer reg500.Close()
	if entries, err := listRegistryImagesWithClient(ctx, reg500.Client(), reg500.URL, "localhost:5000"); err == nil {
		t.Fatalf("listRegistryImagesWithClient swallowed HTTP 500 on tags/list and returned %+v", entries)
	}

	regBadJSON := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/_catalog":
			_, _ = w.Write([]byte(`{"repositories":["kueue"]}`))
		case "/v2/kueue/tags/list":
			_, _ = w.Write([]byte(`{not-json`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer regBadJSON.Close()
	if entries, err := listRegistryImagesWithClient(ctx, regBadJSON.Client(), regBadJSON.URL, "localhost:5000"); err == nil {
		t.Fatalf("listRegistryImagesWithClient swallowed invalid JSON on tags/list and returned %+v", entries)
	}

	reg404GC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/_catalog":
			_, _ = w.Write([]byte(`{"repositories":["gc-repo","live-repo"]}`))
		case "/v2/gc-repo/tags/list":
			w.WriteHeader(http.StatusNotFound)
		case "/v2/live-repo/tags/list":
			_, _ = w.Write([]byte(`{"tags":["v1"]}`))
		case "/v2/live-repo/manifests/v1":
			w.Header().Set("Docker-Content-Digest", "sha256:abc")
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer reg404GC.Close()
	gotEntries, err := listRegistryImagesWithClient(ctx, reg404GC.Client(), reg404GC.URL, "localhost:5000")
	if err != nil || len(gotEntries) != 1 || gotEntries[0].Repository != "live-repo" || gotEntries[0].Tag != "v1" {
		t.Fatalf("listRegistryImagesWithClient with GC'd 404 repo = (%+v, %v), want 1 live-repo:v1 entry", gotEntries, err)
	}

	// 2. ParseKueueConfigurationPayload with waitForPodsReady.enable=false MUST still reconcile
	// featureGates (rejecting WaitForPodsReadyUnscheduledTimeout=true together with DisableWaitForPodsReady).
	_, err = ParseKueueConfigurationPayload(map[string]any{
		"apiVersion": "config.kueue.x-k8s.io/v1beta2",
		"kind":       "Configuration",
		"waitForPodsReady": map[string]any{
			"enable": false,
		},
		"featureGates": map[string]any{
			"WaitForPodsReadyUnscheduledTimeout": true,
		},
	}, "test-config")
	if err == nil || !strings.Contains(err.Error(), "WaitForPodsReadyUnscheduledTimeout") {
		t.Fatalf("expected waitForPodsReady.enable=false + WaitForPodsReadyUnscheduledTimeout=true to be rejected, got err=%v", err)
	}
}

func TestPass7CloseCancelsInFlightConnectPortForwardLocked(t *testing.T) {
	inGet := make(chan struct{})
	var sawGet atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if sawGet.CompareAndSwap(false, true) {
			close(inGet)
		}
		<-r.Context().Done()
		w.WriteHeader(http.StatusRequestTimeout)
	}))
	defer srv.Close()

	host, err := k8sclient.NewHostClientFromConfig(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-close-dial",
		HostClient:       host,
		Out:              &bytes.Buffer{},
		ErrOut:           &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}

	dialErrCh := make(chan error, 1)
	go func() {
		startGen := mgr.closeGen.Load()
		mgr.pfMu.Lock()
		defer mgr.pfMu.Unlock()
		_, dErr := mgr.connectPortForwardLocked(context.Background(), startGen, portForwardConnectSpec{
			svcName:        "kwok-kube-apiserver",
			remotePort:     6443,
			allowEphemeral: true,
			startEphemeral: true,
			timeout:        60 * time.Second,
			dialTimeout:    30 * time.Second,
		})
		dialErrCh <- dErr
	}()

	<-inGet
	closeStart := time.Now()
	closeDone := make(chan struct{})
	go func() {
		mgr.Close()
		close(closeDone)
	}()

	select {
	case <-closeDone:
		if elapsed := time.Since(closeStart); elapsed > 2*time.Second {
			t.Fatalf("Close() stalled for %v waiting for connectPortForwardLocked", elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close() stalled behind in-flight connectPortForwardLocked")
	}

	select {
	case dErr := <-dialErrCh:
		if dErr == nil || !strings.Contains(dErr.Error(), "chamber manager closed") {
			t.Fatalf("connectPortForwardLocked err = %v, want 'chamber manager closed'", dErr)
		}
	case <-time.After(time.Second):
		t.Fatal("connectPortForwardLocked did not return after Close()")
	}

	// Sequential post-Close() reopen cycle must observe a fresh uncanceled context.
	reopenCtx, reopenCancel := mgr.withCloseContext(context.Background(), mgr.closeGen.Load())
	defer reopenCancel()
	if err := reopenCtx.Err(); err != nil {
		t.Fatalf("post-Close withCloseContext returned already-canceled ctx: %v", err)
	}
}

func TestPass7RegistryListHeadErrorsPaginationEscapingAndAdoptPort(t *testing.T) {
	ctx := context.Background()

	// 1. Pagination via Link: rel="next", repo sorting, trimming, deduplication, escaping,
	// and skipping HTTP 404 on HEAD manifest while propagating HTTP 500 and ctx cancellation.
	var sawNestedTags bool
	var sawEscapedTag bool
	var mu sync.Mutex
	regSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/_catalog" && r.URL.Query().Get("last") == "":
			w.Header().Set("Link", `</v2/_catalog?last=b&n=2>; rel="next"`)
			_, _ = w.Write([]byte(`{"repositories":["/z/img/","b"]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v2/_catalog" && r.URL.Query().Get("last") == "b":
			_, _ = w.Write([]byte(`{"repositories":["a","b"]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v2/a/tags/list":
			_, _ = w.Write([]byte(`{"tags":["gone","v1"]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v2/b/tags/list":
			_, _ = w.Write([]byte(`{"tags":["v?1"]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v2/z/img/tags/list":
			mu.Lock()
			sawNestedTags = true
			mu.Unlock()
			_, _ = w.Write([]byte(`{"tags":["latest"]}`))
		case r.Method == http.MethodHead && r.URL.Path == "/v2/a/manifests/gone":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodHead && r.URL.Path == "/v2/a/manifests/v1":
			w.Header().Set("Docker-Content-Digest", "sha256:aaa")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodHead && r.URL.Path == "/v2/b/manifests/v?1":
			mu.Lock()
			sawEscapedTag = r.URL.RawQuery == "" && strings.Contains(r.RequestURI, "v%3F1")
			mu.Unlock()
			w.Header().Set("Docker-Content-Digest", "sha256:bbb")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodHead && r.URL.Path == "/v2/z/img/manifests/latest":
			w.Header().Set("Docker-Content-Digest", "sha256:zzz")
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer regSrv.Close()

	entries, err := listRegistryImagesWithClient(ctx, regSrv.Client(), regSrv.URL, "localhost:30500")
	if err != nil {
		t.Fatalf("listRegistryImagesWithClient: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("entries len = %d, want 3: %+v", len(entries), entries)
	}
	wantRefs := []string{"localhost:30500/a:v1", "localhost:30500/b:v?1", "localhost:30500/z/img:latest"}
	for i, want := range wantRefs {
		if entries[i].ImageRef != want {
			t.Errorf("entries[%d].ImageRef = %q, want %q", i, entries[i].ImageRef, want)
		}
	}
	if !sawNestedTags || !sawEscapedTag {
		t.Errorf("expected nested repo path and escaped tag (sawNestedTags=%v sawEscapedTag=%v)", sawNestedTags, sawEscapedTag)
	}

	regHead500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/_catalog":
			_, _ = w.Write([]byte(`{"repositories":["kueue"]}`))
		case "/v2/kueue/tags/list":
			_, _ = w.Write([]byte(`{"tags":["v1"]}`))
		case "/v2/kueue/manifests/v1":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer regHead500.Close()
	if got, err := listRegistryImagesWithClient(ctx, regHead500.Client(), regHead500.URL, "localhost:30500"); err == nil {
		t.Fatalf("listRegistryImagesWithClient swallowed HTTP 500 on HEAD manifest: %+v", got)
	}

	// 2. AdoptExistingRegistryNodePort always inspects svc/kwok-registry (including with explicit
	// --registry-port), prevents EnsureRegistryConnection from listing cluster-wide Services, and
	// only sets registryPortResolved = true when an existing Service NodePort is actually adopted.
	cs := fake.NewClientset(
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "kwok-registry", Namespace: "has-reg"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 5000, NodePort: 30777}}},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "other-svc", Namespace: "other-ns"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 5000, NodePort: 30888}}},
		},
	)
	var listSvcCalls atomic.Int32
	var cancelOnList atomic.Pointer[context.CancelFunc]
	cs.PrependReactor("list", "services", func(_ k8stesting.Action) (bool, k8sruntime.Object, error) {
		listSvcCalls.Add(1)
		if fn := cancelOnList.Swap(nil); fn != nil {
			(*fn)()
		}
		return false, nil, nil
	})
	var failErr500 atomic.Bool
	failErr500.Store(true)
	cs.PrependReactor("get", "services", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		switch action.GetNamespace() {
		case "forbidden-reg":
			return true, nil, apierrors.NewForbidden(corev1.Resource("services"), "kwok-registry", errors.New("denied"))
		case "err500-reg":
			if failErr500.Load() {
				return true, nil, apierrors.NewInternalError(errors.New("transient apiserver failure"))
			}
			return true, &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{Name: "kwok-registry", Namespace: "err500-reg"},
				Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 5000, NodePort: 30912}}},
			}, nil
		}
		return false, nil, nil
	})
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)

	checkFlags := func(t *testing.T, m *ChamberManager, wantResolved, wantAttempted bool) {
		t.Helper()
		m.mu.Lock()
		resolved := m.registryPortResolved
		attempted := m.registryPortAdoptAttempted
		m.mu.Unlock()
		if resolved != wantResolved || attempted != wantAttempted {
			t.Fatalf("namespace %q: (resolved=%v, attempted=%v), want (%v, %v)", m.ChamberNamespace, resolved, attempted, wantResolved, wantAttempted)
		}
	}

	mMiss, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "missing-reg", HostClient: host})
	defer mMiss.Close()
	defPort := mMiss.EffectiveRegistryPort()
	if got := mMiss.AdoptExistingRegistryNodePort(ctx); got != defPort {
		t.Fatalf("AdoptExistingRegistryNodePort(404) = %d, want %d", got, defPort)
	}
	checkFlags(t, mMiss, false, true)
	// EnsureRegistryConnection must NOT fall back to cluster-wide ListAllServices after adoption miss.
	cCtx, cCancel := context.WithCancel(ctx)
	cCancel()
	_, _ = mMiss.EnsureRegistryConnection(cCtx, time.Second)
	if listSvcCalls.Load() != 0 {
		t.Fatalf("EnsureRegistryConnection listed cluster Services %d time(s) after AdoptExistingRegistryNodePort miss", listSvcCalls.Load())
	}
	// DeployChamber on the same manager after a 404 miss MUST still run the cluster-wide collision check.
	dCtx, dCancel := context.WithCancel(ctx)
	cancelOnList.Store(&dCancel)
	_ = mMiss.DeployChamber(dCtx, nil, false)
	dCancel()
	if listSvcCalls.Load() != 1 {
		t.Fatalf("DeployChamber after AdoptExistingRegistryNodePort 404 listed cluster Services %d time(s), want 1", listSvcCalls.Load())
	}

	m403, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "forbidden-reg", HostClient: host})
	defer m403.Close()
	if got := m403.AdoptExistingRegistryNodePort(ctx); got != m403.EffectiveRegistryPort() {
		t.Fatalf("AdoptExistingRegistryNodePort(403) = %d", got)
	}
	checkFlags(t, m403, false, true)
	before403 := listSvcCalls.Load()
	_, _ = m403.EnsureRegistryConnection(cCtx, time.Second)
	if listSvcCalls.Load() != before403 {
		t.Fatalf("EnsureRegistryConnection listed cluster Services after AdoptExistingRegistryNodePort 403")
	}

	mFound, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "has-reg", HostClient: host})
	defer mFound.Close()
	if got := mFound.AdoptExistingRegistryNodePort(ctx); got != 30777 {
		t.Fatalf("AdoptExistingRegistryNodePort(found) = %d, want 30777", got)
	}
	checkFlags(t, mFound, true, true)

	// Explicit --registry-port adopts live svc/kwok-registry NodePort when present.
	exp := 30888
	mExp, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "has-reg", RegistryPort: &exp, HostClient: host})
	defer mExp.Close()
	if got := mExp.AdoptExistingRegistryNodePort(ctx); got != 30777 {
		t.Fatalf("AdoptExistingRegistryNodePort(explicit, live service) = %d, want 30777", got)
	}
	checkFlags(t, mExp, true, true)

	// Explicit --registry-port keeps 30888 on 404, skips EnsureRegistryConnection cluster list,
	// and still runs DeployChamber's cluster-wide collision check (failing on other-ns/other-svc:30888).
	mExpMiss, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "missing-reg", RegistryPort: &exp, HostClient: host})
	defer mExpMiss.Close()
	if got := mExpMiss.AdoptExistingRegistryNodePort(ctx); got != 30888 {
		t.Fatalf("AdoptExistingRegistryNodePort(explicit, 404) = %d, want 30888", got)
	}
	checkFlags(t, mExpMiss, false, true)
	beforeExpMiss := listSvcCalls.Load()
	_, _ = mExpMiss.EnsureRegistryConnection(cCtx, time.Second)
	if listSvcCalls.Load() != beforeExpMiss {
		t.Fatalf("EnsureRegistryConnection listed cluster Services after explicit AdoptExistingRegistryNodePort 404")
	}
	if dErr := mExpMiss.DeployChamber(ctx, nil, false); dErr == nil || !strings.Contains(dErr.Error(), "30888") {
		t.Fatalf("DeployChamber after explicit AdoptExistingRegistryNodePort 404 = %v, want collision error on 30888", dErr)
	}
	if listSvcCalls.Load() != beforeExpMiss+1 {
		t.Fatalf("DeployChamber after explicit 404 expected 1 cluster Service list, got %d", listSvcCalls.Load()-beforeExpMiss)
	}

	// Transient 500 error MUST NOT latch registryPortAdoptAttempted: EnsureRegistryConnection still
	// attempts cluster resolution and a subsequent AdoptExistingRegistryNodePort adopts the live port.
	m500, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "err500-reg", HostClient: host})
	defer m500.Close()
	if got := m500.AdoptExistingRegistryNodePort(ctx); got != m500.EffectiveRegistryPort() {
		t.Fatalf("AdoptExistingRegistryNodePort(500) = %d", got)
	}
	checkFlags(t, m500, false, false)
	before500 := listSvcCalls.Load()
	eCtx, eCancel := context.WithCancel(ctx)
	cancelOnList.Store(&eCancel)
	_, _ = m500.EnsureRegistryConnection(eCtx, time.Second)
	eCancel()
	if listSvcCalls.Load() != before500+1 {
		t.Fatalf("EnsureRegistryConnection after 500 listed cluster Services %d time(s), want 1", listSvcCalls.Load()-before500)
	}
	failErr500.Store(false)
	if got := m500.AdoptExistingRegistryNodePort(ctx); got != 30912 {
		t.Fatalf("AdoptExistingRegistryNodePort(after 500 recovery) = %d, want 30912", got)
	}
	checkFlags(t, m500, true, true)

	// EnsureHostClient failure MUST NOT latch registryPortAdoptAttempted either.
	mNoHost, _ := NewChamberManager(ChamberOptions{
		ChamberNamespace:   "no-host-reg",
		HostKubeconfigPath: filepath.Join(t.TempDir(), "missing-host.kubeconfig"),
	})
	defer mNoHost.Close()
	_ = mNoHost.AdoptExistingRegistryNodePort(ctx)
	checkFlags(t, mNoHost, false, false)
}

func TestPass9CleanupChamberResetsRegistryPortState(t *testing.T) {
	ctx := context.Background()
	t.Setenv("LOCAL_REGISTRY_PORT", "")

	cs := fake.NewClientset(
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "owned-auto",
				Labels: map[string]string{schema.ChamberNamespaceLabelKey: schema.ChamberNamespaceLabelValue},
			},
		},
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "owned-exp",
				Labels: map[string]string{schema.ChamberNamespaceLabelKey: schema.ChamberNamespaceLabelValue},
			},
		},
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: "foreign-ns"},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "kwok-registry", Namespace: "owned-auto"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 5000, NodePort: 30777}}},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "kwok-registry", Namespace: "owned-exp"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 5000, NodePort: 30778}}},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "kwok-registry", Namespace: "foreign-ns"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 5000, NodePort: 30779}}},
		},
	)
	var listSvcCalls atomic.Int32
	var cancelOnList atomic.Pointer[context.CancelFunc]
	cs.PrependReactor("list", "services", func(_ k8stesting.Action) (bool, k8sruntime.Object, error) {
		listSvcCalls.Add(1)
		if fn := cancelOnList.Swap(nil); fn != nil {
			(*fn)()
		}
		return false, nil, nil
	})
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)

	assertState := func(t *testing.T, m *ChamberManager, wantPort int, wantResolved, wantAttempted bool) {
		t.Helper()
		m.mu.Lock()
		gotPort, gotRes, gotAtt := m.RegistryPort, m.registryPortResolved, m.registryPortAdoptAttempted
		m.mu.Unlock()
		if gotPort != wantPort || gotRes != wantResolved || gotAtt != wantAttempted {
			t.Fatalf("%s: (port=%d, resolved=%v, attempted=%v), want (%d, %v, %v)",
				m.ChamberNamespace, gotPort, gotRes, gotAtt, wantPort, wantResolved, wantAttempted)
		}
	}

	// 1. Owned namespace with auto registry port: CleanupChamber deletes namespace, resets flags,
	// restores computed default port, and a subsequent DeployChamber re-runs collision checks.
	mAuto, err := NewChamberManager(ChamberOptions{ChamberNamespace: "owned-auto", APIServerPort: 16450, HostClient: host})
	if err != nil {
		t.Fatal(err)
	}
	defer mAuto.Close()
	wantAutoDefault, err := schema.ComputeRegistryPort(16450, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := mAuto.AdoptExistingRegistryNodePort(ctx); got != 30777 {
		t.Fatalf("adopted = %d, want 30777", got)
	}
	assertState(t, mAuto, 30777, true, true)
	if err := mAuto.CleanupChamber(ctx); err != nil {
		t.Fatalf("CleanupChamber(owned-auto): %v", err)
	}
	assertState(t, mAuto, wantAutoDefault, false, false)
	dCtx, dCancel := context.WithCancel(ctx)
	cancelOnList.Store(&dCancel)
	_ = mAuto.DeployChamber(dCtx, nil, false)
	dCancel()
	if listSvcCalls.Load() != 1 {
		t.Fatalf("DeployChamber after CleanupChamber listed Services %d time(s), want 1", listSvcCalls.Load())
	}

	// 2. Owned namespace with explicit --registry-port: restores explicit port on cleanup.
	expPort := 31234
	mExp, err := NewChamberManager(ChamberOptions{ChamberNamespace: "owned-exp", RegistryPort: &expPort, HostClient: host})
	if err != nil {
		t.Fatal(err)
	}
	defer mExp.Close()
	if got := mExp.AdoptExistingRegistryNodePort(ctx); got != 30778 {
		t.Fatalf("adopted = %d, want 30778", got)
	}
	assertState(t, mExp, 30778, true, true)
	if err := mExp.CleanupChamber(ctx); err != nil {
		t.Fatalf("CleanupChamber(owned-exp): %v", err)
	}
	assertState(t, mExp, expPort, false, false)

	// 3. Already-absent namespace (nsObj == nil branch): also resets flags and restores port.
	mGone, err := NewChamberManager(ChamberOptions{ChamberNamespace: "gone-ns", APIServerPort: 16451, HostClient: host})
	if err != nil {
		t.Fatal(err)
	}
	defer mGone.Close()
	wantGoneDefault, err := schema.ComputeRegistryPort(16451, nil)
	if err != nil {
		t.Fatal(err)
	}
	mGone.mu.Lock()
	mGone.RegistryPort = 30999
	mGone.registryPortResolved = true
	mGone.registryPortAdoptAttempted = true
	mGone.mu.Unlock()
	if err := mGone.CleanupChamber(ctx); err != nil {
		t.Fatalf("CleanupChamber(gone-ns): %v", err)
	}
	assertState(t, mGone, wantGoneDefault, false, false)

	// 4. Foreign namespace refused: preserves existing registry port state.
	mForeign, err := NewChamberManager(ChamberOptions{ChamberNamespace: "foreign-ns", HostClient: host})
	if err != nil {
		t.Fatal(err)
	}
	defer mForeign.Close()
	if got := mForeign.AdoptExistingRegistryNodePort(ctx); got != 30779 {
		t.Fatalf("adopted = %d, want 30779", got)
	}
	if err := mForeign.CleanupChamber(ctx); err == nil {
		t.Fatal("expected CleanupChamber(foreign-ns) error")
	}
	assertState(t, mForeign, 30779, true, true)
}

func TestPass7ConfigValidationDurationStatusStripAndCleanup(t *testing.T) {
	ctx := context.Background()

	// 1. ParseKueueConfigurationPayload strict bool + null preemptionStrategies + non-negative backoffLimitCount.
	invalidDocs := []struct {
		name string
		doc  map[string]any
	}{
		{"fairSharing.enable string", map[string]any{"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration", "fairSharing": map[string]any{"enable": "false"}}},
		{"fairSharing.enable int", map[string]any{"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration", "fairSharing": map[string]any{"enable": 1}}},
		{"waitForPodsReady.enable string", map[string]any{"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration", "waitForPodsReady": map[string]any{"enable": "no"}}},
		{"negative backoffLimitCount", map[string]any{"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration", "waitForPodsReady": map[string]any{"requeuingStrategy": map[string]any{"backoffLimitCount": -1}}}},
	}
	for _, tc := range invalidDocs {
		if _, err := ParseKueueConfigurationPayload(tc.doc, tc.name); err == nil {
			t.Errorf("%s: expected validation error, got nil", tc.name)
		}
	}
	parsedNulls, err := ParseKueueConfigurationPayload(map[string]any{
		"apiVersion": "config.kueue.x-k8s.io/v1beta2",
		"kind":       "Configuration",
		"fairSharing": map[string]any{
			"enable":               nil,
			"preemptionStrategies": nil,
		},
		"waitForPodsReady": map[string]any{
			"enable":            nil,
			"requeuingStrategy": map[string]any{"backoffLimitCount": 0},
		},
	}, "nulls")
	if err != nil {
		t.Fatalf("expected null enable/preemptionStrategies and backoffLimitCount=0 to succeed, got %v", err)
	}
	if !parsedNulls.FairSharingEnabled {
		t.Errorf("expected FairSharingEnabled=true when enable is nil")
	}

	// 2. FormatGoDurationSeconds clamps (0, 0.1) to "100ms" instead of "0s".
	durCases := map[float64]string{
		-1:     "0s",
		0:      "0s",
		0.0001: "100ms",
		0.0009: "100ms",
		0.05:   "100ms",
		0.1:    "100ms",
		0.25:   "250ms",
		1.0:    "1s",
	}
	for in, want := range durCases {
		if got := FormatGoDurationSeconds(in); got != want {
			t.Errorf("FormatGoDurationSeconds(%v) = %q, want %q", in, got, want)
		}
	}

	// 3. status_cluster.go: sum accelUsed across multi-flavor reservations and honor RequestTimeout when FastFail=false.
	var slowHits atomic.Int32
	var slowAttemptCount atomic.Int32
	statusSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues" {
			if slowHits.Load() == 1 {
				slowAttemptCount.Add(1)
				select {
				case <-r.Context().Done():
					return
				case <-time.After(5 * time.Second):
					return
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{map[string]any{
					"metadata": map[string]any{"name": "cq-multi"},
					"status": map[string]any{
						"admittedWorkloads": 2,
						"pendingWorkloads":  0,
						"flavorsReservation": []any{
							map[string]any{"name": "flv-a", "resources": []any{map[string]any{"name": "nvidia.com/gpu", "total": "4"}}},
							map[string]any{"name": "flv-b", "resources": []any{map[string]any{"name": "nvidia.com/gpu", "total": "8"}}},
						},
					},
				}},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer statusSrv.Close()
	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: statusSrv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	mgr, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "ch-status", ChamberClient: cc})
	defer mgr.Close()

	snap := queryClusterStatusCore(ctx, mgr, clusterStatusQuerySpec{
		IncludeClusterQueues: true,
		AccelResource:        "nvidia.com/gpu",
	})
	if len(snap.CQSummary) != 1 || snap.CQSummary[0] != "cq-multi[adm=2,pend=0,gpu=12]" {
		t.Fatalf("multi-flavor CQSummary = %v, want [cq-multi[adm=2,pend=0,gpu=12]]", snap.CQSummary)
	}

	slowHits.Store(1)
	slowStart := time.Now()
	slowCtx, slowCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer slowCancel()
	slowSnap := queryClusterStatusCore(slowCtx, mgr, clusterStatusQuerySpec{
		IncludeClusterQueues: true,
		FastFail:             false,
		RequestTimeout:       60 * time.Millisecond,
	})
	if slowSnap.Reachable || time.Since(slowStart) > 2*time.Second || slowAttemptCount.Load() < 2 {
		t.Fatalf("expected FastFail=false RequestTimeout=60ms to fire multiple per-attempt timeouts (reachable=%v attempts=%d elapsed=%v)", slowSnap.Reachable, slowAttemptCount.Load(), time.Since(slowStart))
	}

	// 4. StripDescriptions preserves schema property named "description" and strips string docs,
	// and deploy/base/manifests/kueue-crds.yaml retains WorkloadPriorityClass.description.
	schemaDoc := map[string]any{
		"description": "top-level doc to strip",
		"properties": map[string]any{
			"description": map[string]any{
				"description": "field doc to strip",
				"type":        "string",
				"maxLength":   2048,
			},
			"properties": map[string]any{
				"description": "nested property named properties doc to strip",
				"type":        "object",
				"properties": map[string]any{
					"description": map[string]any{"type": "string"},
				},
			},
		},
	}
	StripDescriptions(schemaDoc)
	if _, exists := schemaDoc["description"]; exists {
		t.Errorf("top-level string description was not stripped")
	}
	props := schemaDoc["properties"].(map[string]any)
	descProp, ok := props["description"].(map[string]any)
	if !ok || descProp["type"] != "string" {
		t.Fatalf("properties.description schema field was stripped: %+v", props)
	}
	if _, exists := descProp["description"]; exists {
		t.Errorf("inner doc string inside properties.description was not stripped")
	}
	nestedProps := props["properties"].(map[string]any)
	if _, exists := nestedProps["description"]; exists {
		t.Errorf("doc string on field literally named properties was not stripped")
	}
	if _, ok := nestedProps["properties"].(map[string]any)["description"].(map[string]any); !ok {
		t.Errorf("nested properties.description was lost")
	}

	crdRaw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "base", "manifests", "kueue-crds.yaml"))
	if err != nil {
		t.Fatalf("read kueue-crds.yaml: %v", err)
	}
	crdDocs, err := k8sclient.ParseYAMLDocuments(string(crdRaw))
	if err != nil {
		t.Fatalf("parse kueue-crds.yaml: %v", err)
	}
	foundWPCDesc := false
	for _, d := range crdDocs {
		if d.GetName() != "workloadpriorityclasses.kueue.x-k8s.io" {
			continue
		}
		versions := d.Object["spec"].(map[string]any)["versions"].([]any)
		vProps := versions[0].(map[string]any)["schema"].(map[string]any)["openAPIV3Schema"].(map[string]any)["properties"].(map[string]any)
		if dp, ok := vProps["description"].(map[string]any); ok && dp["type"] == "string" {
			foundWPCDesc = true
		}
	}
	if !foundWPCDesc {
		t.Fatalf("WorkloadPriorityClass CRD in deploy/base/manifests/kueue-crds.yaml is missing properties.description")
	}

	// 5. CleanupChamberKueueResourcesViaAPI with DeleteAllQueues=false waits on ExtraNamespaces too.
	var muClean sync.Mutex
	var getPaths []string
	cleanSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			muClean.Lock()
			getPaths = append(getPaths, r.URL.Path)
			muClean.Unlock()
			writeEmptyK8sList(w, r.URL.Path)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	defer cleanSrv.Close()
	ccClean, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: cleanSrv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ccClean.Close()
	mgrClean, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "ch-clean", ChamberClient: ccClean})
	defer mgrClean.Close()
	if err := CleanupChamberKueueResourcesViaAPI(ctx, mgrClean, CleanupChamberKueueResourcesOptions{
		WorkloadNamespace: "ns-a",
		ExtraNamespaces:   []string{"ns-b"},
		DeleteAllQueues:   false,
		WaitTimeout:       time.Second,
	}); err != nil {
		t.Fatalf("CleanupChamberKueueResourcesViaAPI: %v", err)
	}
	joined := strings.Join(getPaths, "\n")
	for _, want := range []string{
		"/api/v1/namespaces/ns-a/pods",
		"/api/v1/namespaces/ns-b/pods",
		"/apis/kueue.x-k8s.io/v1beta2/namespaces/ns-a/workloads",
		"/apis/kueue.x-k8s.io/v1beta2/namespaces/ns-b/workloads",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("expected cleanup to wait on %s; saw GETs:\n%s", want, joined)
		}
	}

	// 6. startOrRestartAPIServerPFLocked marks attached watchCache unhealthy when restarting apiserverPF.
	csWC := fake.NewSimpleClientset()
	schemeWC := k8sruntime.NewScheme()
	dynWC := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(schemeWC, map[k8sschema.GroupVersionResource]string{
		k8sclient.WorkloadV1Beta2GVR:     "WorkloadList",
		k8sclient.ClusterQueueV1Beta2GVR: "ClusterQueueList",
	})
	wc := k8sclient.NewClusterWatchCacheFromClients(csWC, kueuefake.NewSimpleClientset(), dynWC, false)
	if err := wc.Start(ctx, 5*time.Second); err != nil {
		t.Fatalf("wc.Start: %v", err)
	}
	defer wc.Stop()
	// Block subsequent pod watch so unhealthy state remains observable after restart.
	csWC.PrependWatchReactor("pods", func(_ k8stesting.Action) (bool, watch.Interface, error) {
		return true, nil, errors.New("watch offline")
	})
	if !wc.IsHealthy() {
		t.Fatalf("expected wc healthy before restart")
	}
	mgrPF, _ := NewChamberManager(ChamberOptions{
		ChamberNamespace: "ch-pf-reset",
		HostClient:       k8sclient.NewHostClientFromClients(nil, fake.NewClientset(), nil),
	})
	defer mgrPF.Close()
	mgrPF.SetWatchCache(wc)
	mgrPF.pfMu.Lock()
	mgrPF.apiserverPF = k8sclient.NewServicePortForward()
	_, _ = mgrPF.startOrRestartAPIServerPFLocked(ctx, filepath.Join(t.TempDir(), "missing"), "", nil, mgrPF.closeGen.Load(), 50*time.Millisecond)
	mgrPF.pfMu.Unlock()
	if wc.IsHealthy() {
		t.Fatalf("expected startOrRestartAPIServerPFLocked to mark WatchCache unhealthy when tearing down apiserverPF")
	}
}

func TestPass8RestartAPIServerPFMarksUnhealthyAfterClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	csWC := fake.NewSimpleClientset()
	schemeWC := k8sruntime.NewScheme()
	dynWC := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(schemeWC, map[k8sschema.GroupVersionResource]string{
		k8sclient.WorkloadV1Beta2GVR:     "WorkloadList",
		k8sclient.ClusterQueueV1Beta2GVR: "ClusterQueueList",
	})

	var (
		listCalls atomic.Int32
		watchNum  atomic.Int32
		pfClosed  atomic.Bool
		watch2    = watch.NewFake()
	)
	csWC.PrependReactor("list", "pods", func(_ k8stesting.Action) (bool, k8sruntime.Object, error) {
		n := listCalls.Add(1)
		switch {
		case n == 1:
			return true, &corev1.PodList{
				ListMeta: metav1.ListMeta{ResourceVersion: "1"},
				Items:    []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "pod-initial", Namespace: "default", ResourceVersion: "1"}}},
			}, nil
		case !pfClosed.Load():
			return true, &corev1.PodList{
				ListMeta: metav1.ListMeta{ResourceVersion: "2"},
				Items:    []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "pod-stale-old-pf", Namespace: "default", ResourceVersion: "2"}}},
			}, nil
		default:
			return true, &corev1.PodList{
				ListMeta: metav1.ListMeta{ResourceVersion: "3"},
				Items:    []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "pod-fresh-new-pf", Namespace: "default", ResourceVersion: "3"}}},
			}, nil
		}
	})
	csWC.PrependWatchReactor("pods", func(_ k8stesting.Action) (bool, watch.Interface, error) {
		if watchNum.Add(1) == 2 {
			return true, watch2, nil
		}
		return true, watch.NewFake(), nil
	})

	wc := k8sclient.NewClusterWatchCacheFromClients(csWC, kueuefake.NewSimpleClientset(), dynWC, false)
	if err := wc.Start(ctx, 5*time.Second); err != nil {
		t.Fatalf("wc.Start: %v", err)
	}
	defer wc.Stop()

	mgrPF, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "ch-pf-order",
		HostClient:       k8sclient.NewHostClientFromClients(nil, fake.NewClientset(), nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgrPF.Close()
	mgrPF.SetWatchCache(wc)

	var unhealthyDuringTeardown bool
	mgrPF.closeAPIServerPFHook = func(pf *k8sclient.ServicePortForward) {
		unhealthyDuringTeardown = !wc.IsHealthy()
		// Wait while the old port-forward is still closing so a stale List + Watch completes
		// against it and deliver an event so clean EOF would not relist without another bump.
		waitEnd := time.Now().Add(4 * time.Second)
		for time.Now().Before(waitEnd) && !wc.IsHealthy() {
			time.Sleep(10 * time.Millisecond)
		}
		if !wc.IsHealthy() {
			pf.Close()
			pfClosed.Store(true)
			t.Fatalf("expected watch cache to become healthy via stale List+Watch before apiserverPF.Close()")
		}
		watch2.Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod-stale-event", Namespace: "default", ResourceVersion: "2"}})
		pf.Close()
		pfClosed.Store(true)
	}

	func() {
		mgrPF.pfMu.Lock()
		defer mgrPF.pfMu.Unlock()
		mgrPF.apiserverPF = k8sclient.NewServicePortForward()
		_, _ = mgrPF.startOrRestartAPIServerPFLocked(ctx, filepath.Join(t.TempDir(), "missing"), "", nil, mgrPF.closeGen.Load(), 50*time.Millisecond)
	}()

	if !unhealthyDuringTeardown {
		t.Fatal("expected watch cache to be marked unhealthy before apiserverPF.Close() started")
	}
	recDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(recDeadline) {
		if pods, pErr := wc.ListPods("default"); pErr == nil && len(pods) == 1 && pods[0].Name == "pod-fresh-new-pf" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	pods, pErr := wc.ListPods("default")
	t.Fatalf("expected post-close MarkUnhealthy to force relist [pod-fresh-new-pf], got (%+v, %v, listCalls=%d)", pods, pErr, listCalls.Load())
}

func TestPass11ChamberStatusReconnectFastFailAndDirectGVRDelete(t *testing.T) {
	ctx := context.Background()

	// 1. QueryClusterStatus with FastFail=false and RequestTimeout triggers reconnect on hung attempt and recovers.
	t.Run("status_hung_attempt_triggers_reconnect_and_recovers", func(t *testing.T) {
		var cqHits, reconnectCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues" {
				if cqHits.Add(1) == 1 {
					select {
					case <-r.Context().Done():
					case <-time.After(5 * time.Second):
					}
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"items": []any{map[string]any{
						"metadata": map[string]any{"name": "cq-recovered"},
						"status":   map[string]any{"admittedWorkloads": 3, "pendingWorkloads": 1},
					}},
				})
				return
			}
			writeEmptyK8sList(w, r.URL.Path)
		}))
		defer srv.Close()

		cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, func(context.Context) error {
			reconnectCalls.Add(1)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer cc.Close()
		mgr, err := NewChamberManager(ChamberOptions{ChamberNamespace: "ch-p11-rec", ChamberClient: cc})
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		snap := queryClusterStatusCore(ctx, mgr, clusterStatusQuerySpec{
			IncludeClusterQueues: true,
			FastFail:             false,
			RequestTimeout:       80 * time.Millisecond,
		})
		if !snap.Reachable {
			t.Fatalf("expected Reachable=true after reconnect recovery, got false")
		}
		if snap.CQAdmittedByName["cq-recovered"] != 3 || snap.CQPendingByName["cq-recovered"] != 1 {
			t.Fatalf("unexpected recovered CQ counts: adm=%v pend=%v", snap.CQAdmittedByName, snap.CQPendingByName)
		}
		if reconnectCalls.Load() < 1 || cqHits.Load() < 2 {
			t.Fatalf("expected reconnect + retry on hung status attempt, got reconnects=%d hits=%d", reconnectCalls.Load(), cqHits.Load())
		}
	})

	// 2. QueryClusterStatus with FastFail=true executes a single attempt with 0 reconnects on EOF.
	t.Run("status_fast_fail_single_attempt_on_eof", func(t *testing.T) {
		var cqHits, reconnectCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Connection", "close")
			if r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues" {
				cqHits.Add(1)
				if hj, ok := w.(http.Hijacker); ok {
					if conn, _, err := hj.Hijack(); err == nil {
						_ = conn.Close()
						return
					}
				}
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, func(context.Context) error {
			reconnectCalls.Add(1)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer cc.Close()
		mgr, err := NewChamberManager(ChamberOptions{ChamberNamespace: "ch-p11-ff", ChamberClient: cc})
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		start := time.Now()
		snap := queryClusterStatusCore(ctx, mgr, clusterStatusQuerySpec{
			IncludeClusterQueues: true,
			FastFail:             true,
			RequestTimeout:       500 * time.Millisecond,
		})
		if snap.Reachable {
			t.Fatalf("expected Reachable=false on FastFail EOF")
		}
		if cqHits.Load() != 1 {
			t.Fatalf("expected exactly 1 FastFail attempt on EOF, got %d", cqHits.Load())
		}
		if reconnectCalls.Load() != 0 {
			t.Fatalf("expected 0 reconnect calls on FastFail, got %d", reconnectCalls.Load())
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("FastFail EOF took too long: %v", elapsed)
		}
	})

	// 3. verifyMultiKueueConnectivity (fastFail=false) reconnects on hung GET/LIST and succeeds.
	t.Run("multikueue_connectivity_reconnects_on_hung_attempt", func(t *testing.T) {
		var mcHits, reconnectCalls atomic.Int32
		topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 1, NamespacePrefix: "mk-p11"})
		if err != nil {
			t.Fatal(err)
		}
		fed, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer fed.Close()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/apis/kueue.x-k8s.io/v1beta2/multikueueclusters":
				if mcHits.Add(1) == 1 {
					select {
					case <-r.Context().Done():
					case <-time.After(5 * time.Second):
					}
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"items": []any{map[string]any{
						"metadata": map[string]any{"name": topo.Workers[0].ClusterName},
						"status":   map[string]any{"conditions": []any{map[string]any{"type": "Active", "status": "True"}}},
					}},
				})
			case "/apis/kueue.x-k8s.io/v1beta2/admissionchecks/" + topo.AdmissionCheckName:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"metadata": map[string]any{"name": topo.AdmissionCheckName},
					"status":   map[string]any{"conditions": []any{map[string]any{"type": "Active", "status": "True"}}},
				})
			case "/apis/kueue.x-k8s.io/v1beta2/clusterqueues/" + topo.ClusterQueueName:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"metadata": map[string]any{"name": topo.ClusterQueueName},
					"status":   map[string]any{"conditions": []any{map[string]any{"type": "Active", "status": "True"}}},
				})
			case "/apis/kueue.x-k8s.io/v1beta2/namespaces/" + topo.WorkloadNamespace + "/localqueues/" + topo.LocalQueueName:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"metadata": map[string]any{"name": topo.LocalQueueName, "namespace": topo.WorkloadNamespace},
					"status":   map[string]any{"conditions": []any{map[string]any{"type": "Active", "status": "True"}}},
				})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, func(context.Context) error {
			reconnectCalls.Add(1)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer cc.Close()
		fed.Manager.chamberClient = cc

		rep, err := verifyMultiKueueConnectivity(ctx, fed, false, 80*time.Millisecond)
		if err != nil {
			t.Fatalf("verifyMultiKueueConnectivity: %v", err)
		}
		if !rep.AllReady {
			t.Fatalf("expected AllReady=true after reconnect recovery, got %+v", rep)
		}
		if reconnectCalls.Load() < 1 || mcHits.Load() < 2 {
			t.Fatalf("expected reconnect + retry on hung connectivity call, got reconnects=%d hits=%d", reconnectCalls.Load(), mcHits.Load())
		}
	})

	// 4. deleteAllClusterScopedByGVR deletes directly by GVR without discovery, ignores 404, surfaces 403.
	t.Run("delete_all_cluster_scoped_by_gvr_direct", func(t *testing.T) {
		var mu sync.Mutex
		deleted := map[string]bool{}
		var discoveryCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Path == "/api" || r.URL.Path == "/apis" || strings.HasPrefix(r.URL.Path, "/apis/kueue.x-k8s.io/v1beta2") && r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2" {
				discoveryCalls.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"apiVersion": "kueue.x-k8s.io/v1beta2",
					"kind":       "ClusterQueueList",
					"items": []any{
						map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue", "metadata": map[string]any{"name": "cq-ok"}},
						map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue", "metadata": map[string]any{"name": "cq-gone"}},
						map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue", "metadata": map[string]any{"name": "cq-skip"}},
					},
				})
			case r.Method == http.MethodDelete && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues/cq-ok":
				mu.Lock()
				deleted["cq-ok"] = true
				mu.Unlock()
				_, _ = w.Write([]byte(`{"kind":"Status","status":"Success"}`))
			case r.Method == http.MethodDelete && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues/cq-gone":
				mu.Lock()
				deleted["cq-gone"] = true
				mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
			case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/cohorts":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"apiVersion": "kueue.x-k8s.io/v1beta2",
					"kind":       "CohortList",
					"items": []any{
						map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "Cohort", "metadata": map[string]any{"name": "cohort-denied"}},
					},
				})
			case r.Method == http.MethodDelete && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/cohorts/cohort-denied":
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","reason":"Forbidden","code":403}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer cc.Close()

		n, err := deleteAllClusterScopedByGVR(ctx, cc, cleanupResourceSpec{
			gvr:   k8sclient.ClusterQueueV1Beta2GVR,
			label: "ClusterQueues",
		}, time.Second, func(name string) bool { return name != "cq-skip" })
		if err != nil {
			t.Fatalf("deleteAllClusterScopedByGVR(cq): unexpected err: %v", err)
		}
		if n != 2 || !deleted["cq-ok"] || !deleted["cq-gone"] || deleted["cq-skip"] {
			t.Fatalf("unexpected direct GVR delete results: n=%d deleted=%v", n, deleted)
		}
		if discoveryCalls.Load() != 0 {
			t.Fatalf("expected 0 discovery calls for direct GVR delete, got %d", discoveryCalls.Load())
		}

		nCohort, cohortErr := deleteAllClusterScopedByGVR(ctx, cc, cleanupResourceSpec{
			gvr:   k8sclient.CohortV1Beta2GVR,
			label: "Cohorts",
		}, time.Second, nil)
		if nCohort != 1 || cohortErr == nil || !strings.Contains(cohortErr.Error(), "cohort-denied") {
			t.Fatalf("expected 403 error mentioning cohort-denied, got n=%d err=%v", nCohort, cohortErr)
		}
	})
}

func TestPass12BoundedStatusAndConnectivityOnHungChamber(t *testing.T) {
	if att, rpc, query := statusQueryTimeouts(0); att != 10*time.Second || rpc != 30*time.Second || query != 45*time.Second {
		t.Fatalf("statusQueryTimeouts(0) = (%v, %v, %v), want (10s, 30s, 45s)", att, rpc, query)
	}

	newHungServer := func(t *testing.T, hits *atomic.Int32) *httptest.Server {
		t.Helper()
		done := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			if hits != nil {
				hits.Add(1)
			}
			select {
			case <-r.Context().Done():
			case <-done:
			}
		}))
		t.Cleanup(func() {
			close(done)
			srv.Close()
		})
		return srv
	}

	overrideStatusDefaults := func(t *testing.T, attempt, rpc, query time.Duration) {
		t.Helper()
		origAttempt, origRPC, origQuery := statusDefaultAttemptTimeout, statusDefaultRequestTimeout, statusDefaultQueryTimeout
		statusDefaultAttemptTimeout = attempt
		statusDefaultRequestTimeout = rpc
		statusDefaultQueryTimeout = query
		t.Cleanup(func() {
			statusDefaultAttemptTimeout = origAttempt
			statusDefaultRequestTimeout = origRPC
			statusDefaultQueryTimeout = origQuery
		})
	}

	// 1. QueryClusterStatus with FastFail=false and RequestTimeout=0 bounds dead/hung chambers
	// on both un-deadlined context.Background() and long-deadlined parent contexts while still
	// triggering reconnect before giving up.
	t.Run("status_default_timeout_bounded_on_hung_chamber", func(t *testing.T) {
		overrideStatusDefaults(t, 60*time.Millisecond, 350*time.Millisecond, 550*time.Millisecond)
		var hits, reconnectCalls atomic.Int32
		srv := newHungServer(t, &hits)

		cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, func(rCtx context.Context) error {
			reconnectCalls.Add(1)
			<-rCtx.Done()
			return rCtx.Err()
		})
		if err != nil {
			t.Fatal(err)
		}
		defer cc.Close()
		mgr, err := NewChamberManager(ChamberOptions{ChamberNamespace: "ch-p12-status-def", ChamberClient: cc})
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		start := time.Now()
		snap := QueryClusterStatus(context.Background(), mgr, QueryClusterStatusOptions{
			IncludeKueueWorkloads: true,
			FastFail:              false,
			RequestTimeout:        0,
		})
		elapsed := time.Since(start)
		if snap.Reachable {
			t.Fatalf("expected Reachable=false on permanently hung server, got true")
		}
		if reconnectCalls.Load() < 1 || hits.Load() < 1 {
			t.Fatalf("expected hung default status attempt to trigger reconnect before timing out, got hits=%d reconnects=%d", hits.Load(), reconnectCalls.Load())
		}
		if elapsed > 2*time.Second {
			t.Fatalf("QueryClusterStatus(RequestTimeout=0, context.Background()) took too long: %v", elapsed)
		}

		// Long parent deadline (30m) must also be tightened to the status query budget.
		beforeReconnects := reconnectCalls.Load()
		longCtx, longCancel := context.WithTimeout(context.Background(), 30*time.Minute)
		defer longCancel()
		start = time.Now()
		snapLong := QueryClusterStatus(longCtx, mgr, QueryClusterStatusOptions{
			IncludeKueueWorkloads: true,
			FastFail:              false,
			RequestTimeout:        0,
		})
		elapsed = time.Since(start)
		if snapLong.Reachable {
			t.Fatalf("expected Reachable=false on 30m parent ctx against hung server")
		}
		if reconnectCalls.Load() <= beforeReconnects {
			t.Fatalf("expected reconnect on 30m parent ctx hung attempt")
		}
		if elapsed > 2*time.Second {
			t.Fatalf("QueryClusterStatus(RequestTimeout=0, 30m ctx) took too long: %v", elapsed)
		}
	})

	// 2. QueryClusterStatus with FastFail=false and explicit RequestTimeout=50ms on un-deadlined
	// context.Background() triggers reconnect and terminates boundedly against a permanently hung server.
	t.Run("status_explicit_timeout_bounded_on_hung_chamber", func(t *testing.T) {
		var hits, reconnectCalls atomic.Int32
		srv := newHungServer(t, &hits)

		cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, func(context.Context) error {
			reconnectCalls.Add(1)
			return errors.New("simulated reconnect failure")
		})
		if err != nil {
			t.Fatal(err)
		}
		defer cc.Close()
		mgr, err := NewChamberManager(ChamberOptions{ChamberNamespace: "ch-p12-status-50ms", ChamberClient: cc})
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		start := time.Now()
		snap := QueryClusterStatus(context.Background(), mgr, QueryClusterStatusOptions{
			IncludeKueueWorkloads: true,
			FastFail:              false,
			RequestTimeout:        50 * time.Millisecond,
		})
		elapsed := time.Since(start)
		if snap.Reachable {
			t.Fatalf("expected Reachable=false on permanently hung server")
		}
		if reconnectCalls.Load() < 1 || hits.Load() < 2 {
			t.Fatalf("expected reconnect + retry before bounded termination, got hits=%d reconnects=%d", hits.Load(), reconnectCalls.Load())
		}
		if elapsed > 3*time.Second {
			t.Fatalf("QueryClusterStatus(RequestTimeout=50ms, context.Background()) took too long: %v", elapsed)
		}
	})

	// 3. VerifyMultiKueueConnectivity (fastFail=false, perReqTimeout=0) bounds dead/hung chambers
	// on un-deadlined context.Background() while still triggering reconnect.
	t.Run("multikueue_connectivity_default_timeout_bounded_on_hung_chamber", func(t *testing.T) {
		overrideStatusDefaults(t, 60*time.Millisecond, 350*time.Millisecond, 550*time.Millisecond)
		topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 1, NamespacePrefix: "mk-p12-def"})
		if err != nil {
			t.Fatal(err)
		}
		fed, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer fed.Close()

		var hits, reconnectCalls atomic.Int32
		srv := newHungServer(t, &hits)
		cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, func(rCtx context.Context) error {
			reconnectCalls.Add(1)
			<-rCtx.Done()
			return rCtx.Err()
		})
		if err != nil {
			t.Fatal(err)
		}
		defer cc.Close()
		fed.Manager.chamberClient = cc

		start := time.Now()
		rep, err := VerifyMultiKueueConnectivity(context.Background(), fed)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("VerifyMultiKueueConnectivity returned unexpected error: %v", err)
		}
		if rep == nil || rep.AllReady {
			t.Fatalf("expected AllReady=false on permanently hung server, got %+v", rep)
		}
		if reconnectCalls.Load() < 1 || hits.Load() < 1 {
			t.Fatalf("expected reconnect trigger on hung connectivity call, got hits=%d reconnects=%d", hits.Load(), reconnectCalls.Load())
		}
		if elapsed > 2*time.Second {
			t.Fatalf("VerifyMultiKueueConnectivity(context.Background()) took too long: %v", elapsed)
		}
	})

	// 4. verifyMultiKueueConnectivity (fastFail=false, perReqTimeout=50ms) on un-deadlined
	// context.Background() triggers reconnect and terminates boundedly even when reconnect hangs.
	t.Run("multikueue_connectivity_explicit_timeout_bounded_on_hung_chamber", func(t *testing.T) {
		topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 1, NamespacePrefix: "mk-p12-50ms"})
		if err != nil {
			t.Fatal(err)
		}
		fed, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer fed.Close()

		var hits, reconnectCalls atomic.Int32
		srv := newHungServer(t, &hits)
		cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, func(rCtx context.Context) error {
			reconnectCalls.Add(1)
			<-rCtx.Done()
			return rCtx.Err()
		})
		if err != nil {
			t.Fatal(err)
		}
		defer cc.Close()
		fed.Manager.chamberClient = cc

		start := time.Now()
		rep, err := verifyMultiKueueConnectivity(context.Background(), fed, false, 50*time.Millisecond)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("verifyMultiKueueConnectivity returned unexpected error: %v", err)
		}
		if rep == nil || rep.AllReady {
			t.Fatalf("expected AllReady=false on permanently hung server, got %+v", rep)
		}
		if reconnectCalls.Load() < 1 || hits.Load() < 1 {
			t.Fatalf("expected reconnect trigger on hung connectivity call, got hits=%d reconnects=%d", hits.Load(), reconnectCalls.Load())
		}
		if elapsed > 3*time.Second {
			t.Fatalf("verifyMultiKueueConnectivity(perReqTimeout=50ms, context.Background()) took too long: %v", elapsed)
		}
	})
}
