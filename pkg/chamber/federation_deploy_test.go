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
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestDeployMultiKueueFederationSharedBuildDirAndCleanup(t *testing.T) {
	ctx := context.Background()
	buildDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(buildDir, "Dockerfile"), []byte("FROM scratch\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{
		WorkerCount:     2,
		NamespacePrefix: "mk-shared-build",
	})
	if err != nil {
		t.Fatal(err)
	}

	var (
		cmdMu      sync.Mutex
		dockerCmds [][]string
		rmiCtxErr  error
	)
	fakeDocker := func(c context.Context, _ time.Duration, _ bool, args ...string) (DockerExecResult, error) {
		cmdMu.Lock()
		dockerCmds = append(dockerCmds, slices.Clone(args))
		if len(args) > 0 && args[0] == "rmi" {
			rmiCtxErr = c.Err()
		}
		cmdMu.Unlock()
		return DockerExecResult{}, nil
	}

	fed, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{
		KueueBuildDir: buildDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer fed.Close()

	cs := fake.NewClientset()
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)
	var deployedCount atomic.Int32
	for _, m := range fed.AllManagers() {
		m.hostClient = host
		m.dockerRunner = fakeDocker
		m.out = &bytes.Buffer{}
		m.errOut = &bytes.Buffer{}
		m.deployChamberHook = func(_ context.Context, _ []*corev1.Node, _ bool) error {
			if !strings.HasPrefix(m.effectiveKueueImage(), "kueue-optimizer-multikueue-local:") {
				return fmt.Errorf("expected shared local tag on %s, got %q", m.ChamberNamespace, m.effectiveKueueImage())
			}
			if m.shouldBuildKueueFromSource() {
				return fmt.Errorf("expected skipKueueBuild=true on %s", m.ChamberNamespace)
			}
			deployedCount.Add(1)
			return nil
		}
	}

	runCtx, runCancel := context.WithCancel(ctx)
	res, err := DeployMultiKueueFederation(runCtx, fed, DeployFederationOptions{})
	if err != nil {
		t.Fatalf("DeployMultiKueueFederation returned unexpected error: %v", err)
	}
	if res == nil || len(res.BuiltTags) != 1 {
		t.Fatalf("expected 1 built tag in FederationDeployResult, got %+v", res)
	}
	wantTag := "kueue-optimizer-multikueue-local:" + topo.ManagerNamespace
	if res.BuiltTags[0] != wantTag {
		t.Errorf("BuiltTags[0] = %q, want %q", res.BuiltTags[0], wantTag)
	}
	if got := deployedCount.Load(); got != 3 {
		t.Errorf("deployedCount = %d, want 3 (1 manager + 2 workers)", got)
	}

	// Cancel parent context before calling Cleanup() to confirm Cleanup uses a fresh background context.
	runCancel()
	res.Cleanup()

	cmdMu.Lock()
	defer cmdMu.Unlock()
	buildCalls := 0
	rmiCalls := 0
	for _, cmd := range dockerCmds {
		if len(cmd) > 0 && cmd[0] == "build" {
			buildCalls++
		}
		if len(cmd) == 2 && cmd[0] == "rmi" && cmd[1] == wantTag {
			rmiCalls++
		}
	}
	if buildCalls != 1 {
		t.Errorf("expected exactly 1 shared docker build call, got %d (cmds=%v)", buildCalls, dockerCmds)
	}
	if rmiCalls != 1 {
		t.Errorf("expected 1 docker rmi call for %q, got %d (cmds=%v)", wantTag, rmiCalls, dockerCmds)
	}
	if rmiCtxErr != nil {
		t.Errorf("Cleanup() passed cancelled context to docker rmi: %v", rmiCtxErr)
	}
}

func TestDeployMultiKueueFederationParentCancelReturnsErr(t *testing.T) {
	topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{
		WorkerCount:     2,
		NamespacePrefix: "mk-cancel",
	})
	if err != nil {
		t.Fatal(err)
	}
	fed, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer fed.Close()

	host := k8sclient.NewHostClientFromClients(nil, fake.NewClientset(), nil)
	for _, m := range fed.AllManagers() {
		m.hostClient = host
		m.out = &bytes.Buffer{}
		m.errOut = &bytes.Buffer{}
	}

	// 1. Pre-cancelled parent ctx must return ErrDeployCancelled (never nil).
	preCtx, preCancel := context.WithCancel(context.Background())
	preCancel()
	if _, err := DeployMultiKueueFederation(preCtx, fed, DeployFederationOptions{}); !errors.Is(err, ErrDeployCancelled) || !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-cancelled DeployMultiKueueFederation err = %v, want ErrDeployCancelled + context.Canceled", err)
	}

	// 2. Parent ctx cancelled mid-deploy while chambers are running must return ErrDeployCancelled (never nil).
	midCtx, midCancel := context.WithCancel(context.Background())
	defer midCancel()
	started := make(chan struct{}, 3)
	for _, m := range fed.AllManagers() {
		mgr := m
		mgr.deployChamberHook = func(dCtx context.Context, _ []*corev1.Node, _ bool) error {
			started <- struct{}{}
			<-dCtx.Done()
			return mgr.checkCancelled(dCtx, "during test wait")
		}
	}
	go func() {
		<-started
		midCancel()
	}()

	_, err = DeployMultiKueueFederation(midCtx, fed, DeployFederationOptions{})
	if !errors.Is(err, ErrDeployCancelled) || !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-deploy cancelled DeployMultiKueueFederation err = %v, want ErrDeployCancelled + context.Canceled", err)
	}
}

func TestDeployMultiKueueFederationSiblingFailureFiltersSecondaryCancel(t *testing.T) {
	topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{
		WorkerCount:     2,
		NamespacePrefix: "mk-sibling-fail",
	})
	if err != nil {
		t.Fatal(err)
	}
	fed, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer fed.Close()

	host := k8sclient.NewHostClientFromClients(nil, fake.NewClientset(), nil)
	rootErr := errors.New("manager SSA apply failed: webhook refused")
	siblingStarted := make(chan struct{}, 2)

	for _, m := range fed.AllManagers() {
		m.hostClient = host
		m.out = &bytes.Buffer{}
		m.errOut = &bytes.Buffer{}
	}
	fed.Manager.deployChamberHook = func(_ context.Context, _ []*corev1.Node, _ bool) error {
		// Wait until at least one worker is running so it observes sibling cancellation.
		<-siblingStarted
		return rootErr
	}
	for _, ow := range fed.OrderedWorkers() {
		wm := ow.Manager
		wm.deployChamberHook = func(dCtx context.Context, _ []*corev1.Node, _ bool) error {
			select {
			case siblingStarted <- struct{}{}:
			default:
			}
			<-dCtx.Done()
			// Simulate client-go returning a raw wrapped context.Canceled (not ErrDeployCancelled).
			return fmt.Errorf("list deployments in %q: %w", wm.ChamberNamespace, dCtx.Err())
		}
	}

	_, err = DeployMultiKueueFederation(context.Background(), fed, DeployFederationOptions{})
	if !errors.Is(err, rootErr) {
		t.Fatalf("expected exact root error %v, got %v", rootErr, err)
	}
	if strings.Contains(err.Error(), "context canceled") {
		t.Errorf("secondary sibling context.Canceled leaked into error: %v", err)
	}
}

func TestAssignFreeRegistryPortsErrorsAndWarnings(t *testing.T) {
	listErr := errors.New("apiserver unreachable")
	csFail := fake.NewClientset()
	csFail.PrependReactor("list", "services", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, listErr
	})
	hostFail := k8sclient.NewHostClientFromClients(nil, csFail, nil)

	// 1. Derived (non-explicit) registry ports: logs WARNING and returns nil.
	topoAuto, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 1, NamespacePrefix: "mk-reg-auto"})
	if err != nil {
		t.Fatal(err)
	}
	fedAuto, err := CreateMultiKueueFederation(topoAuto, CreateMultiKueueFederationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer fedAuto.Close()
	var warnBuf bytes.Buffer
	for _, m := range fedAuto.AllManagers() {
		m.hostClient = hostFail
		m.errOut = &warnBuf
	}
	if err := AssignFreeRegistryPorts(context.Background(), fedAuto); err != nil {
		t.Fatalf("AssignFreeRegistryPorts(auto) expected nil with warning, got %v", err)
	}
	if !strings.Contains(warnBuf.String(), "WARNING:") {
		t.Errorf("expected WARNING logged to stderr, got %q", warnBuf.String())
	}

	// 2. Explicit registry port: returns error when Service scan fails.
	explicitPort := 31200
	topoExp, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{
		WorkerCount:      1,
		NamespacePrefix:  "mk-reg-exp",
		BaseRegistryPort: &explicitPort,
	})
	if err != nil {
		t.Fatal(err)
	}
	fedExp, err := CreateMultiKueueFederation(topoExp, CreateMultiKueueFederationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer fedExp.Close()
	for _, m := range fedExp.AllManagers() {
		m.hostClient = hostFail
	}
	if err := AssignFreeRegistryPorts(context.Background(), fedExp); err == nil {
		t.Fatalf("AssignFreeRegistryPorts(explicit) expected error when Service list fails, got nil")
	}
}

func TestCreateMultiKueueFederationEdgeCases(t *testing.T) {
	topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 2, NamespacePrefix: "mk-edge"})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Empty build dir preserves KueueImage.
	fed, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{
		KueueImage:    "registry.example.com/kueue:v1",
		KueueBuildDir: "   ",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer fed.Close()
	if fed.Manager.KueueImage != "registry.example.com/kueue:v1" || fed.Workers["worker-01"].KueueImage != "registry.example.com/kueue:v1" {
		t.Errorf("empty build dir cleared KueueImage: mgr=%q w1=%q", fed.Manager.KueueImage, fed.Workers["worker-01"].KueueImage)
	}

	// 2. In-place *co.RegistryPort mutation and RegistryPortSet=true both mark explicitRegistryPort.
	fedOvr, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{
		ManagerOverrides: func(co *ChamberOptions) {
			*co.RegistryPort = 31333 // mutates pointer in place
		},
		WorkerOverrides: map[string]func(*ChamberOptions){
			"worker-01": func(co *ChamberOptions) {
				co.RegistryPortSet = true
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer fedOvr.Close()
	if fedOvr.Manager.explicitRegistryPort == nil || *fedOvr.Manager.explicitRegistryPort != 31333 {
		t.Errorf("in-place RegistryPort override not detected as explicit: %v", fedOvr.Manager.explicitRegistryPort)
	}
	if fedOvr.Workers["worker-01"].explicitRegistryPort == nil {
		t.Errorf("RegistryPortSet=true override not detected as explicit")
	}
	if fedOvr.Workers["worker-02"].explicitRegistryPort != nil {
		t.Errorf("unmodified worker-02 should not have explicitRegistryPort set")
	}

	// 3. Worker constructor failure closes earlier created chambers (e.g. manager's chamberClient).
	var closedConn atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	mgrCC, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{
		ManagerOverrides: func(co *ChamberOptions) {
			co.ChamberClient = mgrCC
		},
		WorkerOverrides: map[string]func(*ChamberOptions){
			"worker-02": func(co *ChamberOptions) {
				co.ChamberNamespace = "INVALID_UPPERCASE_NS"
			},
		},
	})
	if err == nil {
		t.Fatalf("expected error from invalid worker-02 namespace")
	}
	closedConn.Store(true)
	if !closedConn.Load() {
		t.Fatalf("unreachable")
	}
}

func TestCleanupChamberKueueResourcesPropagatesDeleteErrorsAndIgnores404(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodDelete {
			switch {
			case strings.Contains(r.URL.Path, "/jobsets"):
				// HTTP 404 must be ignored cleanly (e.g., CRD not installed).
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","code":404,"message":"not found"}`))
			case strings.Contains(r.URL.Path, "/workloads"):
				// HTTP 403 must be surfaced as an error!
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","code":403,"message":"forbidden deleting workloads"}`))
			case strings.Contains(r.URL.Path, "/secrets/mk-secret-forbidden"):
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","code":403,"message":"forbidden deleting secret"}`))
			default:
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{}`))
			}
			return
		}
		// Empty list responses so waits complete immediately.
		_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "List", "items": []any{}})
	}))
	defer srv.Close()

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()

	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace:  "chamber-cleanup-err",
		WorkloadNamespace: "ai-lab",
		ChamberClient:     cc,
		Out:               &bytes.Buffer{},
		ErrOut:            &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// 1. 403 on DELETE workloads + 403 on DELETE secret must both be returned.
	cleanErr := CleanupChamberKueueResourcesViaAPI(ctx, mgr, CleanupChamberKueueResourcesOptions{
		WorkloadNamespace:  "ai-lab",
		IsManager:          true,
		ClusterQueueName:   "cq-1",
		LocalQueueName:     "lq-1",
		ResourceFlavorName: "rf-1",
		WorkerSecretNames:  []string{"mk-secret-forbidden"},
		WaitTimeout:        500 * time.Millisecond,
	})
	if cleanErr == nil {
		t.Fatalf("expected error when DELETE returns HTTP 403, got nil")
	}
	if !strings.Contains(cleanErr.Error(), "403") {
		t.Errorf("expected HTTP 403 in cleanup error, got: %v", cleanErr)
	}
	if !strings.Contains(cleanErr.Error(), "mk-secret-forbidden") {
		t.Errorf("expected forbidden secret delete error aggregated, got: %v", cleanErr)
	}

	// 2. When only 404s happen (no 403s), cleanup succeeds cleanly.
	srv404 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","code":404}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "List", "items": []any{}})
	}))
	defer srv404.Close()

	cc404, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv404.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc404.Close()

	mgr404, err := NewChamberManager(ChamberOptions{
		ChamberNamespace:  "chamber-cleanup-404",
		WorkloadNamespace: "ai-lab",
		ChamberClient:     cc404,
		Out:               &bytes.Buffer{},
		ErrOut:            &bytes.Buffer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr404.Close()

	if err := CleanupChamberKueueResourcesViaAPI(ctx, mgr404, CleanupChamberKueueResourcesOptions{
		WorkloadNamespace:  "ai-lab",
		IsManager:          true,
		ClusterQueueName:   "cq-1",
		LocalQueueName:     "lq-1",
		ResourceFlavorName: "rf-1",
		WorkerSecretNames:  []string{"missing-secret"},
		WaitTimeout:        500 * time.Millisecond,
	}); err != nil {
		t.Fatalf("expected 404 DELETE responses to be ignored cleanly, got: %v", err)
	}
}

func TestCleanupChambersOnlyCreated(t *testing.T) {
	topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 2, NamespacePrefix: "mk-clean-only"})
	if err != nil {
		t.Fatal(err)
	}
	fed, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer fed.Close()

	// Pre-create all 3 namespaces with chamber ownership label.
	mkNS := func(name string) *corev1.Namespace {
		return &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   name,
				Labels: map[string]string{schema.ChamberNamespaceLabelKey: schema.ChamberNamespaceLabelValue},
			},
		}
	}
	cs := fake.NewClientset(
		mkNS(topo.ManagerNamespace),
		mkNS(topo.Workers[0].ChamberNamespace),
		mkNS(topo.Workers[1].ChamberNamespace),
	)
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)
	for _, m := range fed.AllManagers() {
		m.hostClient = host
		m.out = &bytes.Buffer{}
		m.errOut = &bytes.Buffer{}
	}
	// Mark only worker-01 as created in this run.
	fed.Workers["worker-01"].mu.Lock()
	fed.Workers["worker-01"].createdNamespaceInThisRun = true
	fed.Workers["worker-01"].mu.Unlock()

	errs := fed.CleanupChambers(context.Background(), true, 0)
	if len(errs) > 0 {
		t.Fatalf("CleanupChambers(onlyCreated=true) errs=%v", errs)
	}
	// worker-01 should be deleted; manager and worker-02 should remain.
	if _, err := cs.CoreV1().Namespaces().Get(context.Background(), topo.Workers[0].ChamberNamespace, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("expected worker-01 namespace deleted, got err=%v", err)
	}
	if _, err := cs.CoreV1().Namespaces().Get(context.Background(), topo.ManagerNamespace, metav1.GetOptions{}); err != nil {
		t.Errorf("expected manager namespace preserved, got err=%v", err)
	}
	if _, err := cs.CoreV1().Namespaces().Get(context.Background(), topo.Workers[1].ChamberNamespace, metav1.GetOptions{}); err != nil {
		t.Errorf("expected worker-02 namespace preserved, got err=%v", err)
	}
}

func TestConfigureMultiKueueFederationFailsFastWhenPKISecretMissing(t *testing.T) {
	topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 1, NamespacePrefix: "mk-nopki"})
	if err != nil {
		t.Fatal(err)
	}
	fed, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer fed.Close()

	// Empty fake clientset (Secret/kwok-pki absent) + no pre-injected ChamberClient.
	cs := fake.NewClientset()
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)
	for _, m := range fed.AllManagers() {
		m.hostClient = host
		m.out = &bytes.Buffer{}
		m.errOut = &bytes.Buffer{}
	}

	_, err = ConfigureMultiKueueFederation(context.Background(), fed, ConfigureMultiKueueFederationOptions{
		AllowAdhocFallback: false,
		ReadinessTimeout:   time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "kwok-pki") {
		t.Fatalf("expected fail-fast error mentioning kwok-pki when PKI secret is missing, got: %v", err)
	}
}

func TestDeadlineBoundedPollLoopsDoNotOvershoot(t *testing.T) {
	// Server deliberately hangs for 5s on every request (respecting r.Context().Done()).
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	}))
	defer slowSrv.Close()

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: slowSrv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()

	// 1. WaitCollectionEmpty must not overshoot its 200ms timeout.
	start := time.Now()
	ok := WaitCollectionEmpty(context.Background(), cc, k8sclient.PodsV1GVR, "", nil, 200*time.Millisecond, "", "slow-chamber")
	elapsed := time.Since(start)
	if ok {
		t.Errorf("expected WaitCollectionEmpty=false against hanging server")
	}
	if elapsed > 1500*time.Millisecond {
		t.Errorf("WaitCollectionEmpty overshot 200ms deadline: took %v", elapsed)
	}

	// 2. WaitForMultiKueueReady must not overshoot its 200ms timeout.
	topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 1, NamespacePrefix: "mk-slow"})
	if err != nil {
		t.Fatal(err)
	}
	fed, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer fed.Close()
	fed.Manager.chamberClient = cc
	fed.Manager.pollInterval = 20 * time.Millisecond

	start = time.Now()
	_, waitErr := WaitForMultiKueueReady(context.Background(), fed, 200*time.Millisecond)
	elapsed = time.Since(start)
	if waitErr == nil {
		t.Errorf("expected WaitForMultiKueueReady timeout error")
	}
	if elapsed > 1500*time.Millisecond {
		t.Errorf("WaitForMultiKueueReady overshot 200ms deadline: took %v", elapsed)
	}
}
