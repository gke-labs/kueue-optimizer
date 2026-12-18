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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueuefake "sigs.k8s.io/kueue/client-go/clientset/versioned/fake"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestIsDeploymentReadyEdgeCases(t *testing.T) {
	if IsDeploymentReady(nil) {
		t.Errorf("nil deployment should not be ready")
	}
	readyDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Generation: 3},
		Spec:       appsv1.DeploymentSpec{Replicas: ptr.To[int32](1)},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: 3,
			Replicas:           1,
			UpdatedReplicas:    1,
			AvailableReplicas:  1,
			ReadyReplicas:      1,
		},
	}
	if !IsDeploymentReady(readyDep) {
		t.Errorf("expected readyDep to be ready")
	}

	// Surge rollout still in progress (Replicas=2 > UpdatedReplicas=1).
	surgeDep := readyDep.DeepCopy()
	surgeDep.Status.Replicas = 2
	if IsDeploymentReady(surgeDep) {
		t.Errorf("surge deployment with old pods remaining should not be ready")
	}

	// Explicitly scaled to 0 replicas.
	zeroDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Generation: 2},
		Spec:       appsv1.DeploymentSpec{Replicas: ptr.To[int32](0)},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: 2,
			Replicas:           0,
			UpdatedReplicas:    0,
			AvailableReplicas:  0,
			ReadyReplicas:      0,
		},
	}
	if !IsDeploymentReady(zeroDep) {
		t.Errorf("expected 0-replica deployment with observedGeneration==generation to be ready")
	}
}

func TestChamberHealthAttributionAndVerification(t *testing.T) {
	ctx := context.Background()
	ns := "chamber-health-test"
	now := metav1.Now()

	readyCond := []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	mkPod := func(name, uid string, labels map[string]string, phase corev1.PodPhase, restarts int32, deleting bool) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(uid), Labels: labels},
			Status: corev1.PodStatus{
				Phase:             phase,
				Conditions:        readyCond,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "c", RestartCount: restarts}},
			},
		}
		if deleting {
			p.DeletionTimestamp = &now
		}
		return p
	}

	// Includes prefix-overlapping extension deployments: "cd-ctrl" vs "cd-ctrl-stub",
	// plus terminal Failed pod and terminating pod that must be ignored.
	cs := fake.NewClientset(
		mkPod("kwok-etcd-abc", "u1", map[string]string{"app.kubernetes.io/component": "etcd"}, corev1.PodRunning, 0, false),
		mkPod("cd-ctrl-111", "u2", map[string]string{"kueue-optimizer.gke.io/deployment": "cd-ctrl"}, corev1.PodRunning, 0, false),
		mkPod("cd-ctrl-stub-222", "u3", nil, corev1.PodRunning, 0, false), // longest-prefix match!
		mkPod("cd-ctrl-old-evicted", "u4", map[string]string{"kueue-optimizer.gke.io/deployment": "cd-ctrl"}, corev1.PodFailed, 5, false),
		mkPod("cd-ctrl-terminating", "u5", map[string]string{"kueue-optimizer.gke.io/deployment": "cd-ctrl"}, corev1.PodRunning, 3, true),
	)
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: ns,
		HostClient:       host,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	comps := map[string]string{
		"etcd":         "kwok-etcd",
		"cd-ctrl":      "cd-ctrl",
		"cd-ctrl-stub": "cd-ctrl-stub",
	}
	ok, issues, baseSnap := VerifyChamberControlPlaneHealth(ctx, mgr, nil, comps, 0, 0)
	if !ok || len(issues) != 0 {
		t.Fatalf("expected healthy baseline, got ok=%v issues=%v", ok, issues)
	}
	if baseSnap.Components["cd-ctrl"].TotalPods != 1 || baseSnap.Components["cd-ctrl-stub"].TotalPods != 1 {
		t.Errorf("prefix attribution mismatch: %+v", baseSnap.Components)
	}

	// Simulate pod restart + replacement since baseline.
	p2, _ := cs.CoreV1().Pods(ns).Get(ctx, "cd-ctrl-111", metav1.GetOptions{})
	p2.Status.ContainerStatuses[0].RestartCount = 2
	p2.UID = "u2-replaced"
	_, _ = cs.CoreV1().Pods(ns).Update(ctx, p2, metav1.UpdateOptions{})

	ok2, issues2, _ := VerifyChamberControlPlaneHealth(ctx, mgr, &baseSnap, comps, 0, 0)
	if ok2 || len(issues2) < 2 {
		t.Fatalf("expected restart and pod-replacement issues, got ok=%v issues=%v", ok2, issues2)
	}
}

func TestNamespaceOwnershipSafetyAndLiveFairSharing(t *testing.T) {
	ctx := context.Background()
	cs := fake.NewClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "foreign-ns"}},
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "owned-chamber",
				Labels: map[string]string{schema.ChamberNamespaceLabelKey: schema.ChamberNamespaceLabelValue},
			},
		},
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "kueue-manager-config", Namespace: "owned-chamber"},
			Data: map[string]string{
				"controller_manager_config.yaml": "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nfairSharing:\n  preemptionStrategies:\n  - LessThanInitialShare\n",
			},
		},
	)
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)

	// Foreign namespace rejected on apply and cleanup.
	mgrForeign, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "foreign-ns", HostClient: host})
	defer mgrForeign.Close()
	if _, err := mgrForeign.EnsureNamespaceSafeForApply(ctx, true); err == nil {
		t.Errorf("expected refusal to apply into foreign namespace")
	}
	if err := mgrForeign.CleanupChamber(ctx); err == nil {
		t.Errorf("expected refusal to delete foreign namespace")
	}

	// Absent namespace records creation when recordCreation=true.
	mgrNew, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "brand-new-chamber", HostClient: host})
	defer mgrNew.Close()
	existed, err := mgrNew.EnsureNamespaceSafeForApply(ctx, true)
	if err != nil || existed || !mgrNew.CreatedNamespaceInThisRun() {
		t.Fatalf("brand-new-chamber: existed=%v created=%v err=%v", existed, mgrNew.CreatedNamespaceInThisRun(), err)
	}

	// Cancelled context aborts DeployChamber cooperatively before touching namespace.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := mgrNew.DeployChamber(cancelCtx, nil, false); !errors.Is(err, ErrDeployCancelled) {
		t.Errorf("expected ErrDeployCancelled, got %v", err)
	}

	// Live fairSharing detection + CleanupChamber deletes namespace and local kubeconfig.
	kcFile := filepath.Join(t.TempDir(), "kwok-owned.kubeconfig")
	_ = os.WriteFile(kcFile, []byte("dummy"), 0o600)
	mgrOwned, _ := NewChamberManager(ChamberOptions{ChamberNamespace: "owned-chamber", HostClient: host, KubeconfigOut: kcFile})
	defer mgrOwned.Close()
	fsPtr, err := mgrOwned.ReadLiveKueueFairSharing(ctx)
	if err != nil || fsPtr == nil || !*fsPtr {
		t.Fatalf("ReadLiveKueueFairSharing = (%v, %v), want (true, nil)", fsPtr, err)
	}
	if err := mgrOwned.CleanupChamber(ctx); err != nil {
		t.Fatalf("CleanupChamber(owned-chamber): %v", err)
	}
	if _, err := os.Stat(kcFile); !os.IsNotExist(err) {
		t.Errorf("expected local kubeconfig removed after CleanupChamber")
	}
}

func TestQueryClusterStatusAndPrometheusScrapeWait(t *testing.T) {
	ctx := context.Background()

	// Virtual apiserver mock for QueryClusterStatus.
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/apis/kueue.x-k8s.io/v1beta2/clusterqueues":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "cq-1"},
						"status":   map[string]any{"admittedWorkloads": 5, "pendingWorkloads": 2},
					},
				},
			})
		case "/apis/jobset.x-k8s.io/v1alpha2/namespaces/ai-lab/jobsets":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "jobset.x-k8s.io/v1alpha2",
				"kind":       "JobSetList",
				"items": []any{
					map[string]any{
						"apiVersion": "jobset.x-k8s.io/v1alpha2",
						"kind":       "JobSet",
						"metadata":   map[string]any{"name": "js-1", "namespace": "ai-lab", "annotations": map[string]any{"kueue-optimizer.gke.io/job-id": "job-1"}},
						"status":     map[string]any{"conditions": []any{map[string]any{"type": "Completed", "status": "True"}}},
					},
				},
			})
		case "/apis/kueue.x-k8s.io/v1beta2/workloads":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					// Top-level JobSet Workload (Admitted).
					map[string]any{
						"metadata": map[string]any{
							"name":            "jobset-js-1-wl",
							"namespace":       "ai-lab",
							"ownerReferences": []any{map[string]any{"kind": "JobSet", "name": "js-1"}},
						},
						"status": map[string]any{"conditions": []any{map[string]any{"type": "Admitted", "status": "True"}}},
					},
					// Child Job Workload owned by same JobSet -> must be deduplicated!
					map[string]any{
						"metadata": map[string]any{
							"name":      "job-child-wl",
							"namespace": "ai-lab",
							"labels":    map[string]any{"jobset.sigs.k8s.io/jobset-name": "js-1"},
						},
						"status": map[string]any{"conditions": []any{map[string]any{"type": "Admitted", "status": "True"}}},
					},
				},
			})
		case "/api/v1/namespaces/ai-lab/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{"metadata": map[string]any{"name": "p1", "namespace": "ai-lab"}, "status": map[string]any{"phase": "Running"}},
					map[string]any{"metadata": map[string]any{"name": "p2", "namespace": "ai-lab"}, "status": map[string]any{"phase": "Succeeded"}},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer apiSrv.Close()

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: apiSrv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()

	// Prometheus mock for WaitForPrometheusScrape.
	promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/v1/query") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data": map[string]any{
					"result": []any{
						map[string]any{"value": []any{1700000000.0, "1700000001.2"}},
						map[string]any{"value": []any{1700000000.0, "1700000005.4"}},
					},
				},
			})
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer promSrv.Close()

	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace:  "chamber-status-test",
		WorkloadNamespace: "ai-lab",
		ScrapeInterval:    "500ms",
		ChamberClient:     cc,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.promBaseURLOverride = promSrv.URL
	mgr.pollInterval = 20 * time.Millisecond

	snap := QueryClusterStatus(ctx, mgr, QueryClusterStatusOptions{
		WorkloadNamespaces:    []string{"ai-lab"},
		IncludeKueueWorkloads: true,
	})
	if !snap.Reachable || !snap.WorkloadsQueryOK {
		t.Fatalf("expected reachable + workloads OK: %+v", snap)
	}
	if snap.WorkloadsAdmitted != 1 {
		t.Errorf("WorkloadsAdmitted = %d, want 1 (child JobSet workload should be deduped)", snap.WorkloadsAdmitted)
	}
	if snap.JobSetsComplete != 1 || !snap.CompletedJobIDs["job-1"] {
		t.Errorf("expected job-1 completed: %+v", snap)
	}
	if snap.PodsRunning != 1 || snap.PodsSucceeded != 1 {
		t.Errorf("unexpected pod counts: running=%d succeeded=%d", snap.PodsRunning, snap.PodsSucceeded)
	}

	// Empty namespace filter should NOT leak CQ-level admitted=5.
	snapOther := QueryClusterStatus(ctx, mgr, QueryClusterStatusOptions{
		WorkloadNamespaces:    []string{"empty-ns"},
		IncludeKueueWorkloads: true,
	})
	if snapOther.WorkloadsAdmitted != 0 {
		t.Errorf("empty-ns leaked WorkloadsAdmitted=%d, want 0", snapOther.WorkloadsAdmitted)
	}

	ts, err := mgr.WaitForPrometheusScrape(ctx, 1700000005.0)
	if err != nil || ts < 1700000006 {
		t.Errorf("WaitForPrometheusScrape = (%d, %v), want >= 1700000006", ts, err)
	}
}

func TestKueueFeatureGateCrashAutoRecovery(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	cfgDir := filepath.Join(tmpDir, "config")
	if err := os.MkdirAll(cfgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(cfgDir, "controller_manager_config.yaml")
	initialCfg := `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
featureGates:
  FutureGateX: true
  TopologyAwareScheduling: true
`
	if err := os.WriteFile(cfgPath, []byte(initialCfg), 0o644); err != nil {
		t.Fatal(err)
	}

	var (
		patchedCMBody string
		restartedDep  bool
		sawPrevious   bool
	)
	hostSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/chamber-fg/pods":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(corev1.PodList{
				Items: []corev1.Pod{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "kueue-controller-manager-abc", Namespace: "chamber-fg"},
						Status: corev1.PodStatus{
							ContainerStatuses: []corev1.ContainerStatus{
								{
									Name: "manager",
									State: corev1.ContainerState{
										Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"},
									},
									LastTerminationState: corev1.ContainerState{
										Terminated: &corev1.ContainerStateTerminated{ExitCode: 1},
									},
								},
							},
						},
					},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/chamber-fg/pods/kueue-controller-manager-abc/log":
			if r.URL.Query().Get("previous") == "true" {
				sawPrevious = true
			}
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("E0101 failed to parse feature gates: unrecognized feature gate: FutureGateX\nunrecognized feature gate: SchedulerLibraryIntegration\n"))
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/namespaces/chamber-fg/configmaps/kueue-manager-config":
			bodyBytes, _ := io.ReadAll(r.Body)
			patchedCMBody = string(bodyBytes)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "kueue-manager-config", Namespace: "chamber-fg"}})
		case r.Method == http.MethodPatch && r.URL.Path == "/apis/apps/v1/namespaces/chamber-fg/deployments/kueue-controller-manager":
			restartedDep = true
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "kueue-controller-manager", Namespace: "chamber-fg"}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer hostSrv.Close()

	hc, err := k8sclient.NewHostClientFromConfig(&rest.Config{Host: hostSrv.URL})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-fg",
		KueueImage:       "example.com/kueue:custom",
		HostClient:       hc,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	fgState := map[string]bool{
		"FutureGateX":                     true,
		"SchedulerLibraryIntegration":     true,
		"SchedulerLibraryDeepIntegration": true,
		"TopologyAwareScheduling":         true,
	}
	if err := mgr.maybeRecoverKueueFeatureGates(ctx, tmpDir, fgState); err != nil {
		t.Fatalf("maybeRecoverKueueFeatureGates: %v", err)
	}

	if !sawPrevious {
		t.Errorf("expected GetPodLogs with previous=true for CrashLoopBackOff container")
	}
	if _, stillHas := fgState["FutureGateX"]; stillHas {
		t.Errorf("FutureGateX should be removed from fgState: %v", fgState)
	}
	if _, stillHas := fgState["SchedulerLibraryIntegration"]; stillHas {
		t.Errorf("rejected parent SchedulerLibraryIntegration should be removed from fgState: %v", fgState)
	}
	if _, stillHas := fgState["SchedulerLibraryDeepIntegration"]; stillHas {
		t.Errorf("dependent child SchedulerLibraryDeepIntegration should be transitively removed from fgState: %v", fgState)
	}
	if !fgState["TopologyAwareScheduling"] {
		t.Errorf("TopologyAwareScheduling should remain in fgState: %v", fgState)
	}
	if strings.Contains(patchedCMBody, "FutureGateX") ||
		strings.Contains(patchedCMBody, "SchedulerLibraryIntegration") ||
		strings.Contains(patchedCMBody, "SchedulerLibraryDeepIntegration") ||
		!strings.Contains(patchedCMBody, "TopologyAwareScheduling") {
		t.Errorf("patched ConfigMap body unexpected (parent gate must not be re-added by sanitizer): %s", patchedCMBody)
	}
	if !restartedDep {
		t.Errorf("expected RestartDeployment on kueue-controller-manager")
	}
}

func TestApplyExtensionVirtualResources(t *testing.T) {
	ctx := context.Background()
	pkiDir := t.TempDir()
	for _, k := range schema.PKIRequiredKeys {
		content := "placeholder\n"
		if k == "ca.crt" {
			content = "FAKE-CA-CERT\n"
		}
		if err := os.WriteFile(filepath.Join(pkiDir, k), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	ext := &ChamberExtension{
		Name:     "sample-ext",
		CRDNames: []string{"tickets.sample.io"},
		CRDDocs: []*unstructured.Unstructured{
			{Object: map[string]any{
				"apiVersion": "apiextensions.k8s.io/v1",
				"kind":       "CustomResourceDefinition",
				"metadata":   map[string]any{"name": "tickets.sample.io"},
			}},
		},
		ManifestDocs: []*unstructured.Unstructured{
			{Object: map[string]any{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "AdmissionCheck",
				"metadata":   map[string]any{"name": "sample-ac"},
				"spec": map[string]any{
					"controllerName": "sample.io/controller",
					"caBundle":       schema.CABundlePlaceholder,
				},
			}},
			{Object: map[string]any{
				"apiVersion": "v1",
				"kind":       "Namespace",
				"metadata":   map[string]any{"name": "sample-ext-ns"},
			}},
		},
		AdmissionCheckNames: []string{"sample-ac"},
		AdmissionCheckPolicy: ExtensionAdmissionCheckPolicy{
			DefinedChecks: []DefinedAdmissionCheck{{Name: "sample-ac", ControllerName: "sample.io/controller"}},
		},
	}

	var (
		appliedPaths []string
		acPatchBody  string
	)
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPatch {
			bodyBytes, _ := io.ReadAll(r.Body)
			appliedPaths = append(appliedPaths, r.URL.Path)
			if strings.Contains(r.URL.Path, "/admissionchecks/sample-ac") {
				acPatchBody = string(bodyBytes)
			}
			_, _ = w.Write(bodyBytes)
			return
		}
		switch r.URL.Path {
		case "/apis/apiextensions.k8s.io/v1/customresourcedefinitions":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "apiextensions.k8s.io/v1",
				"kind":       "CustomResourceDefinitionList",
				"items": []any{
					map[string]any{
						"apiVersion": "apiextensions.k8s.io/v1",
						"kind":       "CustomResourceDefinition",
						"metadata":   map[string]any{"name": "tickets.sample.io"},
						"status":     map[string]any{"conditions": []any{map[string]any{"type": "Established", "status": "True"}}},
					},
				},
			})
		case "/apis/kueue.x-k8s.io/v1beta2/admissionchecks":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []any{
					map[string]any{
						"metadata": map[string]any{"name": "sample-ac"},
						"status":   map[string]any{"conditions": []any{map[string]any{"type": "Active", "status": "True"}}},
					},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer apiSrv.Close()

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: apiSrv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()

	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-ext-vr",
		Extensions:       []*ChamberExtension{ext},
		ChamberClient:    cc,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.tmpPKIDir = pkiDir
	mgr.pollInterval = 10 * time.Millisecond

	if err := mgr.ApplyExtensionVirtualResources(ctx, 5*time.Second); err != nil {
		t.Fatalf("ApplyExtensionVirtualResources: %v", err)
	}
	// Namespace must be applied before AdmissionCheck!
	nsIdx, acIdx := -1, -1
	for i, p := range appliedPaths {
		if strings.HasSuffix(p, "/namespaces/sample-ext-ns") {
			nsIdx = i
		}
		if strings.HasSuffix(p, "/admissionchecks/sample-ac") {
			acIdx = i
		}
	}
	if nsIdx < 0 || acIdx < 0 || nsIdx >= acIdx {
		t.Errorf("expected Namespace applied before AdmissionCheck, paths=%v", appliedPaths)
	}
	if strings.Contains(acPatchBody, schema.CABundlePlaceholder) || !strings.Contains(acPatchBody, "RkFLRS1DQS1DRVJUCg==") {
		t.Errorf("expected CA bundle substituted in AdmissionCheck patch: %s", acPatchBody)
	}
}

func TestVerifyChamberControlPlaneHealthStopsOnCancelDuringRetryDelay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var attempts atomic.Int32
	hostSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		// Cancel during the retry delay after the first failed query.
		go func() {
			time.Sleep(15 * time.Millisecond)
			cancel()
		}()
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer hostSrv.Close()

	hc, err := k8sclient.NewHostClientFromConfig(&rest.Config{Host: hostSrv.URL})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-cancel-health",
		HostClient:       hc,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	ok, _, snap := VerifyChamberControlPlaneHealth(ctx, mgr, nil, map[string]string{"etcd": "kwok-etcd"}, 5, 5*time.Second)
	if ok || snap.QueryOK {
		t.Fatalf("expected failed query on cancelled context, got ok=%v snap=%+v", ok, snap)
	}
	if got := attempts.Load(); got != 1 {
		t.Errorf("attempts = %d, want 1 (should not perform extra poll after cancellation during retryDelay)", got)
	}
}

func TestWaitForPrometheusScrapeUsesBareVectorTimestampAndWaitsForFreshScrape(t *testing.T) {
	ctx := context.Background()

	t.Run("query_expr_and_multi_poll", func(t *testing.T) {
		var polls atomic.Int32
		var seenQuery string
		promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seenQuery = r.URL.Query().Get("query")
			n := polls.Add(1)
			sampleTS := "1700000003.4"
			if n >= 2 {
				sampleTS = "1700000005.4"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data": map[string]any{
					"result": []any{
						map[string]any{"value": []any{1700000004.0, sampleTS}},
					},
				},
			})
		}))
		defer promSrv.Close()

		mgr, err := NewChamberManager(ChamberOptions{
			ChamberNamespace: "chamber-prom-wait-test",
			ScrapeInterval:   "500ms",
		})
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		mgr.promBaseURLOverride = promSrv.URL
		mgr.pollInterval = 15 * time.Millisecond

		ts, err := mgr.WaitForPrometheusScrape(ctx, 1700000005.0)
		if err != nil {
			t.Fatalf("WaitForPrometheusScrape returned error: %v", err)
		}
		wantQuery := `timestamp(up{job="kueue-metrics"}) and (up{job="kueue-metrics"}==1)`
		if seenQuery != wantQuery {
			t.Errorf("PromQL query = %q, want %q", seenQuery, wantQuery)
		}
		if got := polls.Load(); got != 2 {
			t.Errorf("polls = %d, want 2 (must keep polling until sampleTS >= targetEpoch)", got)
		}
		if ts < 1700000006 {
			t.Errorf("returned queryEnd = %d, want >= 1700000006", ts)
		}
	})

	t.Run("clock_skew_compensation", func(t *testing.T) {
		var polls atomic.Int32
		now := float64(time.Now().UnixNano()) / 1e9
		skew := 5.0
		promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := polls.Add(1)
			curLocal := float64(time.Now().UnixNano()) / 1e9
			evalTS := curLocal + skew
			// Poll 1: scrape at now+1.0 (ahead of local targetEpoch, but stale on Prom's +5s clock).
			sampleTS := now + 1.0
			if n >= 2 {
				sampleTS = now + skew + 0.4
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data": map[string]any{
					"result": []any{
						map[string]any{"value": []any{evalTS, fmt.Sprintf("%.3f", sampleTS)}},
					},
				},
			})
		}))
		defer promSrv.Close()

		mgr, err := NewChamberManager(ChamberOptions{
			ChamberNamespace: "chamber-prom-skew-test",
			ScrapeInterval:   "500ms",
		})
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		mgr.promBaseURLOverride = promSrv.URL
		mgr.pollInterval = 15 * time.Millisecond

		ts, err := mgr.WaitForPrometheusScrape(ctx, now)
		if err != nil {
			t.Fatalf("WaitForPrometheusScrape returned error: %v", err)
		}
		if got := polls.Load(); got != 2 {
			t.Errorf("polls = %d, want 2 (stale scrape on +5s skewed Prom clock must be rejected)", got)
		}
		wantMin := int64(now + skew + 0.4)
		if ts < wantMin {
			t.Errorf("returned queryEnd = %d, want >= %d to cover skewed scrape timestamp", ts, wantMin)
		}
	})
}

func TestQueryClusterStatusUsesWatchCache(t *testing.T) {
	ctx := context.Background()
	cs := fake.NewClientset(
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "p-run", Namespace: "ai-lab"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "p-succ", Namespace: "ai-lab"},
			Status:     corev1.PodStatus{Phase: corev1.PodSucceeded},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "p-sys", Namespace: "kube-system"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		},
	)
	kueueCS := kueuefake.NewSimpleClientset(
		&kueuev1beta2.ClusterQueue{
			ObjectMeta: metav1.ObjectMeta{Name: "cq-main"},
			Status:     kueuev1beta2.ClusterQueueStatus{AdmittedWorkloads: 1, PendingWorkloads: 2},
		},
		&kueuev1beta2.Workload{
			ObjectMeta: metav1.ObjectMeta{Name: "wl-1", Namespace: "ai-lab"},
			Status: kueuev1beta2.WorkloadStatus{
				Conditions: []metav1.Condition{{Type: kueuev1beta2.WorkloadAdmitted, Status: metav1.ConditionTrue}},
			},
		},
	)
	sch := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(sch, map[k8sschema.GroupVersionResource]string{
		k8sclient.JobSetV1Alpha2GVR: "JobSetList",
	},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata":   map[string]any{"name": "js-1", "namespace": "ai-lab"},
			"status": map[string]any{
				"conditions": []any{map[string]any{"type": "Completed", "status": "True"}},
			},
		}},
	)
	wc := k8sclient.NewClusterWatchCacheFromClients(cs, kueueCS, dyn, true)
	if err := wc.Start(ctx, 5*time.Second); err != nil {
		t.Fatalf("wc.Start: %v", err)
	}
	defer wc.Stop()

	// ChamberManager has NO ChamberClient -> proves QueryClusterStatus serves entirely from SharedInformer cache.
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace:  "watch-cache-test",
		WorkloadNamespace: "ai-lab",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetWatchCache(wc)

	snap := QueryClusterStatus(ctx, mgr, QueryClusterStatusOptions{
		WorkloadNamespaces:    []string{"ai-lab"},
		IncludeKueueWorkloads: true,
	})
	if !snap.Reachable {
		t.Fatalf("expected Reachable=true from synced ClusterWatchCache")
	}
	if snap.CQAdmittedByName["cq-main"] != 1 || snap.CQPendingByName["cq-main"] != 2 {
		t.Errorf("unexpected CQ counts: adm=%v pend=%v", snap.CQAdmittedByName, snap.CQPendingByName)
	}
	if snap.JobSetsComplete != 1 || snap.WorkloadsAdmitted != 1 {
		t.Errorf("unexpected JobSet/Workload counts: jsComplete=%d wlAdm=%d", snap.JobSetsComplete, snap.WorkloadsAdmitted)
	}
	if snap.PodsRunning != 1 || snap.PodsSucceeded != 1 {
		t.Errorf("unexpected Pod counts: run=%d succ=%d", snap.PodsRunning, snap.PodsSucceeded)
	}

	// Empty WorkloadNamespaces must scope Pods/JobSets to mgr.WorkloadNamespace ("ai-lab"),
	// excluding kube-system pods just like the non-cache REST path.
	scopedSnap := QueryClusterStatus(ctx, mgr, QueryClusterStatusOptions{})
	if scopedSnap.PodsRunning != 1 || scopedSnap.PodsSucceeded != 1 {
		t.Errorf("empty WorkloadNamespaces leaked non-workload pods: run=%d succ=%d, want 1/1", scopedSnap.PodsRunning, scopedSnap.PodsSucceeded)
	}

	// FastFail == true must bypass WatchCache so outages are never masked by stale informer state.
	ffSnap := QueryClusterStatus(ctx, mgr, QueryClusterStatusOptions{FastFail: true})
	if ffSnap.Reachable {
		t.Errorf("FastFail=true with nil ChamberClient must report Reachable=false, not stale WatchCache")
	}

	// ChamberManager.Close() must stop and clear WatchCache so no orphaned informers survive outages.
	mgr.Close()
	if mgr.WatchCache() != nil || wc.HasSynced() || wc.IsHealthy() {
		t.Errorf("ChamberManager.Close() did not stop/clear WatchCache: ptr=%v synced=%v healthy=%v", mgr.WatchCache(), wc.HasSynced(), wc.IsHealthy())
	}
}

func TestPass9NewChamberManagerPortValidationAndPromCancel(t *testing.T) {
	t.Setenv("LOCAL_PROMETHEUS_PORT", "")
	t.Setenv("LOCAL_REGISTRY_PORT", "")

	// Zero APIServerPort normalizes to DefaultAPIServerPort (16443).
	mgr, err := NewChamberManager(ChamberOptions{ChamberNamespace: "port-default", APIServerPort: 0})
	if err != nil {
		t.Fatalf("NewChamberManager(APIServerPort=0): %v", err)
	}
	defer mgr.Close()
	if mgr.APIServerPort != schema.DefaultAPIServerPort {
		t.Fatalf("APIServerPort = %d, want %d", mgr.APIServerPort, schema.DefaultAPIServerPort)
	}

	for _, bad := range []int{-1, 65536, 70000} {
		if _, err := NewChamberManager(ChamberOptions{ChamberNamespace: "port-bad-api", APIServerPort: bad}); err == nil {
			t.Errorf("NewChamberManager(APIServerPort=%d) succeeded, want error", bad)
		}
	}
	for _, bad := range []int{-1, 0, 70000} {
		if _, err := NewChamberManager(ChamberOptions{ChamberNamespace: "port-bad-prom", PrometheusPort: ptr.To(bad)}); err == nil {
			t.Errorf("NewChamberManager(PrometheusPort=%d) succeeded, want error", bad)
		}
	}
	for _, bad := range []int{-1, 70000} {
		if _, err := NewChamberManager(ChamberOptions{ChamberNamespace: "port-bad-reg", RegistryPort: ptr.To(bad)}); err == nil {
			t.Errorf("NewChamberManager(RegistryPort=%d) succeeded, want error", bad)
		}
	}
	t.Run("invalid LOCAL_PROMETHEUS_PORT", func(t *testing.T) {
		t.Setenv("LOCAL_PROMETHEUS_PORT", "70000")
		if _, err := NewChamberManager(ChamberOptions{ChamberNamespace: "port-bad-env-prom"}); err == nil {
			t.Errorf("NewChamberManager with LOCAL_PROMETHEUS_PORT=70000 succeeded, want error")
		}
	})

	// WaitForPrometheusScrape returns (0, ctx.Err()) immediately when ctx is already done.
	promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Errorf("unexpected Prometheus HTTP request on canceled context")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer promSrv.Close()
	mgr.promBaseURLOverride = promSrv.URL

	cCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if ts, err := mgr.WaitForPrometheusScrape(cCtx, 1700000000.0); ts != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitForPrometheusScrape(canceled) = (%d, %v), want (0, context.Canceled)", ts, err)
	}
}
