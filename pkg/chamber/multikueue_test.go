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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func writeEmptyK8sList(w http.ResponseWriter, path string) {
	apiVersion, kind := "v1", "List"
	switch {
	case strings.HasSuffix(path, "/nodes"):
		apiVersion, kind = "v1", "NodeList"
	case strings.HasSuffix(path, "/namespaces"):
		apiVersion, kind = "v1", "NamespaceList"
	case strings.HasSuffix(path, "/secrets"):
		apiVersion, kind = "v1", "SecretList"
	case strings.HasSuffix(path, "/pods"):
		apiVersion, kind = "v1", "PodList"
	case strings.HasSuffix(path, "/workloads"):
		apiVersion, kind = "kueue.x-k8s.io/v1beta2", "WorkloadList"
	case strings.HasSuffix(path, "/localqueues"):
		apiVersion, kind = "kueue.x-k8s.io/v1beta2", "LocalQueueList"
	case strings.HasSuffix(path, "/clusterqueues"):
		apiVersion, kind = "kueue.x-k8s.io/v1beta2", "ClusterQueueList"
	case strings.HasSuffix(path, "/admissionchecks"):
		apiVersion, kind = "kueue.x-k8s.io/v1beta2", "AdmissionCheckList"
	case strings.HasSuffix(path, "/multikueueconfigs"):
		apiVersion, kind = "kueue.x-k8s.io/v1beta2", "MultiKueueConfigList"
	case strings.HasSuffix(path, "/multikueueclusters"):
		apiVersion, kind = "kueue.x-k8s.io/v1beta2", "MultiKueueClusterList"
	case strings.HasSuffix(path, "/resourceflavors"):
		apiVersion, kind = "kueue.x-k8s.io/v1beta2", "ResourceFlavorList"
	case strings.HasSuffix(path, "/topologies"):
		apiVersion, kind = "kueue.x-k8s.io/v1beta2", "TopologyList"
	case strings.HasSuffix(path, "/cohorts"):
		apiVersion, kind = "kueue.x-k8s.io/v1beta2", "CohortList"
	case strings.HasSuffix(path, "/workloadpriorityclasses"):
		apiVersion, kind = "kueue.x-k8s.io/v1beta2", "WorkloadPriorityClassList"
	case strings.HasSuffix(path, "/runtimeclasses"):
		apiVersion, kind = "node.k8s.io/v1", "RuntimeClassList"
	case strings.HasSuffix(path, "/priorityclasses"):
		apiVersion, kind = "scheduling.k8s.io/v1", "PriorityClassList"
	case strings.HasSuffix(path, "/jobsets"):
		apiVersion, kind = "jobset.x-k8s.io/v1alpha2", "JobSetList"
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": apiVersion, "kind": kind, "items": []any{}})
}

func TestAllocateFederationPortsAndTopologyNaming(t *testing.T) {
	t.Setenv("LOCAL_PROMETHEUS_PORT", "")
	t.Setenv("LOCAL_REGISTRY_PORT", "")

	// 1. Default 3-worker topology
	topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 3})
	if err != nil {
		t.Fatalf("BuildMultiKueueTopology: %v", err)
	}
	if topo.ManagerNamespace != "kueue-optimizer-mk-mgr" || topo.WorkerCount() != 3 {
		t.Fatalf("unexpected topology: mgr=%q workers=%d", topo.ManagerNamespace, topo.WorkerCount())
	}
	if topo.Workers[0].ClusterName != "worker-01" || topo.Workers[0].SecretName != "multikueue-worker-01-kubeconfig" {
		t.Errorf("unexpected worker-01: %+v", topo.Workers[0])
	}
	if topo.Workers[2].APIServerPort != schema.DefaultAPIServerPort+3 {
		t.Errorf("worker-03 apiserver port = %d", topo.Workers[2].APIServerPort)
	}

	// 2. Long (>52 char) namespace prefix + DNS-subdomain cluster name hashing stays <= 63 chars and dot-free.
	longPrefix := strings.Repeat("a", 56)
	mgrNS, err := ManagerChamberNamespace(longPrefix)
	if err != nil || len(mgrNS) > 63 || !strings.HasSuffix(mgrNS, "-mgr") {
		t.Errorf("ManagerChamberNamespace(long) = (%q, %v)", mgrNS, err)
	}
	wrkNS, err := WorkerChamberNamespace(longPrefix, "cluster.us-east.prod")
	if err != nil || len(wrkNS) > 63 || strings.ContainsRune(wrkNS, '.') {
		t.Errorf("WorkerChamberNamespace(long) = (%q, %v)", wrkNS, err)
	}
	secName, err := DefaultWorkerSecretName("cluster.us-east.prod")
	if err != nil || len(secName) > 63 || strings.ContainsRune(secName, '.') || !strings.HasPrefix(secName, "mk-") {
		t.Errorf("DefaultWorkerSecretName(dotted) = (%q, %v)", secName, err)
	}

	// 3. Reserved cluster names & duplicates rejected.
	if _, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 1, WorkerClusterNames: []string{"management"}}); err == nil {
		t.Errorf("expected error for reserved cluster name 'management'")
	}
	if _, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 2, WorkerClusterNames: []string{"w1", "w1"}}); err == nil {
		t.Errorf("expected error for duplicate worker cluster names")
	}

	// 4. Explicit registry port overflow rejected; default wraps cleanly.
	nearMax := schema.NodePortMax
	if _, _, err := AllocateFederationPorts(AllocateFederationPortsOptions{
		ManagerNamespace: "mgr",
		WorkerNamespaces: []string{"w1"},
		BasePort:         16443,
		BaseRegistryPort: &nearMax,
	}); err == nil {
		t.Errorf("expected overflow error for explicit BaseRegistryPort=%d + 1", nearMax)
	}

	// 5. Cross-role port collision rejected.
	collidingProm := 16444
	if _, _, err := AllocateFederationPorts(AllocateFederationPortsOptions{
		ManagerNamespace:   "mgr",
		WorkerNamespaces:   []string{"w1"},
		BasePort:           16443,
		BasePrometheusPort: &collidingProm,
	}); err == nil {
		t.Errorf("expected port collision error between manager prometheus and worker-1 apiserver")
	}
}

func TestMultiKueueManifestsFederationAndRegistryPorts(t *testing.T) {
	topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 2, NodesPerWorker: 4, NodeCPU: 4, NodeMemoryGB: 16})
	if err != nil {
		t.Fatal(err)
	}
	wNodes, wQueues, err := BuildWorkerChamberManifests(topo, topo.Workers[0], true, nil)
	if err != nil {
		t.Fatalf("BuildWorkerChamberManifests: %v", err)
	}
	if len(wNodes) != 4 || len(wQueues) != 4 {
		t.Errorf("worker manifests: nodes=%d queues=%d, want 4/4", len(wNodes), len(wQueues))
	}

	mkDocs, mQueues, err := BuildManagerChamberManifests(topo, nil, true, nil)
	if err != nil {
		t.Fatalf("BuildManagerChamberManifests: %v", err)
	}
	// 2*(Secret+MultiKueueCluster) + MultiKueueConfig + AdmissionCheck = 6 docs.
	if len(mkDocs) != 6 || len(mQueues) != 4 {
		t.Errorf("manager manifests: mkDocs=%d queues=%d, want 6/4", len(mkDocs), len(mQueues))
	}

	// CreateMultiKueueFederation validates unknown worker override keys & sets 5 default frameworks.
	if _, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{
		WorkerOverrides: map[string]func(*ChamberOptions){"nonexistent": func(*ChamberOptions) {}},
	}); err == nil {
		t.Errorf("expected error for unknown worker in WorkerOverrides")
	}

	fed, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{
		KueueImage:        "shared/kueue:v1",
		ManagerKueueImage: "mgr/kueue:v2",
	})
	if err != nil {
		t.Fatalf("CreateMultiKueueFederation: %v", err)
	}
	defer fed.Close()

	if fed.Manager.KueueImage != "mgr/kueue:v2" || fed.Workers["worker-01"].KueueImage != "shared/kueue:v1" {
		t.Errorf("unexpected image precedence: mgr=%q w1=%q", fed.Manager.KueueImage, fed.Workers["worker-01"].KueueImage)
	}
	if !slices.Equal(fed.Manager.KueueIntegrationsFrameworks, schema.ChamberInstalledIntegrationFrameworks) {
		t.Errorf("expected 5 default installed integration frameworks, got %v", fed.Manager.KueueIntegrationsFrameworks)
	}

	// AssignFreeRegistryPorts avoids occupied ports and preserves existing federation chamber port.
	cs := fake.NewClientset(
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "foreign-svc", Namespace: "other"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 5000, NodePort: int32(topo.ManagerRegistryPort)}}},
		},
		&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "kwok-registry", Namespace: topo.Workers[0].ChamberNamespace},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 5000, NodePort: 31111}}},
		},
	)
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)
	for _, m := range fed.AllManagers() {
		m.hostClient = host
	}
	if err := AssignFreeRegistryPorts(context.Background(), fed); err != nil {
		t.Fatalf("AssignFreeRegistryPorts: %v", err)
	}
	if fed.Manager.RegistryPort == topo.ManagerRegistryPort {
		t.Errorf("expected manager port reassigned away from occupied %d", topo.ManagerRegistryPort)
	}
	if fed.Workers["worker-01"].RegistryPort != 31111 {
		t.Errorf("expected worker-01 to preserve own port 31111, got %d", fed.Workers["worker-01"].RegistryPort)
	}
}

func TestMultiKueueConnectivityStatusAnd5WaveCleanup(t *testing.T) {
	ctx := context.Background()
	topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 2})
	if err != nil {
		t.Fatal(err)
	}

	var (
		mu          sync.Mutex
		deleteOrder []string
		mkClusters  = map[string]bool{"worker-01": true, "worker-02": true}
	)
	mgrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodDelete {
			mu.Lock()
			deleteOrder = append(deleteOrder, r.URL.Path)
			const mkPrefix = "/apis/kueue.x-k8s.io/v1beta2/multikueueclusters/"
			if name, ok := strings.CutPrefix(r.URL.Path, mkPrefix); ok {
				delete(mkClusters, name)
			}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
			return
		}
		switch r.URL.Path {
		case "/apis/kueue.x-k8s.io/v1beta2/multikueueclusters":
			mu.Lock()
			items := make([]any, 0, len(mkClusters))
			for _, name := range []string{"worker-01", "worker-02"} {
				if mkClusters[name] {
					items = append(items, map[string]any{
						"apiVersion": "kueue.x-k8s.io/v1beta2",
						"kind":       "MultiKueueCluster",
						"metadata":   map[string]any{"name": name},
						"status":     map[string]any{"conditions": []any{map[string]any{"type": "Active", "status": "True"}}},
					})
				}
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "MultiKueueClusterList", "items": items})
		case "/apis/kueue.x-k8s.io/v1beta2/admissionchecks/" + topo.AdmissionCheckName,
			"/apis/kueue.x-k8s.io/v1beta2/clusterqueues/" + topo.ClusterQueueName,
			"/apis/kueue.x-k8s.io/v1beta2/namespaces/" + topo.WorkloadNamespace + "/localqueues/" + topo.LocalQueueName:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": map[string]any{"conditions": []any{map[string]any{"type": "Active", "status": "True"}}},
			})
		case "/apis/kueue.x-k8s.io/v1beta2/namespaces/ai-lab/workloads", "/apis/kueue.x-k8s.io/v1beta2/workloads",
			"/apis/kueue.x-k8s.io/v1beta2/admissionchecks",
			"/apis/kueue.x-k8s.io/v1beta2/multikueueconfigs",
			"/apis/kueue.x-k8s.io/v1beta2/clusterqueues",
			"/api/v1/namespaces/ai-lab/pods", "/api/v1/pods",
			"/api/v1/namespaces/kueue-system/secrets":
			writeEmptyK8sList(w, r.URL.Path)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer mgrSrv.Close()

	mgrCC, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: mgrSrv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgrCC.Close()

	fed, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer fed.Close()
	fed.Manager.chamberClient = mgrCC
	fed.Manager.pollInterval = 10 * time.Millisecond

	// WaitForMultiKueueReady succeeds immediately when all Active=True.
	rep, err := WaitForMultiKueueReady(ctx, fed, 5*time.Second)
	if err != nil || !rep.AllReady {
		t.Fatalf("WaitForMultiKueueReady: rep=%+v err=%v", rep, err)
	}

	// QueryMultiKueueStatus counts only confirmed status.clusterName, never nominatedClusterNames,
	// and excludes failed finishes (including spaced failure tokens like "backoff limit").
	preloadedMgrWLs := []*kueuev1beta2.Workload{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "wl-ok", Namespace: "ai-lab"},
			Status: kueuev1beta2.WorkloadStatus{
				ClusterName: ptr.To("worker-01"),
				Conditions:  []metav1.Condition{{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: "Succeeded"}},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "wl-failed", Namespace: "ai-lab"},
			Status: kueuev1beta2.WorkloadStatus{
				ClusterName: ptr.To("worker-01"),
				Conditions:  []metav1.Condition{{Type: kueuev1beta2.WorkloadFinished, Status: metav1.ConditionTrue, Reason: "JobFailed", Message: "Job reached backoff limit"}},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "wl-nominated-only", Namespace: "ai-lab"},
			Status: kueuev1beta2.WorkloadStatus{
				NominatedClusterNames: []string{"worker-02"},
				Conditions:            []metav1.Condition{{Type: kueuev1beta2.WorkloadQuotaReserved, Status: metav1.ConditionTrue}},
			},
		},
	}
	status := QueryMultiKueueStatus(ctx, fed, QueryMultiKueueStatusOptions{
		OfflineWorkers:            []string{"worker-01", "worker-02"},
		IncludeClusterQueues:      false,
		IncludeJobSets:            false,
		PreloadedManagerWorkloads: preloadedMgrWLs,
		FastFail:                  true,
	})
	if status.DispatchedByWorker["worker-01"] != 2 || status.FinishedByWorker["worker-01"] != 1 {
		t.Errorf("worker-01 dispatch/finish = %d/%d, want 2/1", status.DispatchedByWorker["worker-01"], status.FinishedByWorker["worker-01"])
	}
	if status.DispatchedByWorker["worker-02"] != 0 {
		t.Errorf("nominatedClusterNames must not count as dispatched: got %d", status.DispatchedByWorker["worker-02"])
	}

	// 5-wave cleanup deletes parent workloads before jobs/pods, then workloads, queues, MultiKueue CRs, flavors.
	if err := CleanupChamberKueueResourcesViaAPI(ctx, fed.Manager, CleanupChamberKueueResourcesOptions{
		WorkloadNamespace:    "ai-lab",
		IsManager:            true,
		ClusterQueueName:     topo.ClusterQueueName,
		LocalQueueName:       topo.LocalQueueName,
		ResourceFlavorName:   topo.ResourceFlavorName,
		AdmissionCheckName:   topo.AdmissionCheckName,
		MultiKueueConfigName: topo.MultiKueueConfigName,
		WorkerClusterNames:   []string{"worker-01", "worker-02"},
		WaitTimeout:          2 * time.Second,
	}); err != nil {
		t.Fatalf("CleanupChamberKueueResourcesViaAPI: %v", err)
	}
	idxOf := func(sub string) int {
		for i, p := range deleteOrder {
			if strings.Contains(p, sub) {
				return i
			}
		}
		return -1
	}
	if !(idxOf("/jobsets") < idxOf("/pods") &&
		idxOf("/pods") < idxOf("/workloads") &&
		idxOf("/workloads") < idxOf("/clusterqueues/") &&
		idxOf("/clusterqueues/") < idxOf("/admissionchecks/") &&
		idxOf("/admissionchecks/") < idxOf("/multikueueconfigs/") &&
		idxOf("/multikueueconfigs/") < idxOf("/resourceflavors/")) {
		t.Errorf("5-wave delete order violated: %v", deleteOrder)
	}
}

func TestCleanupChamberWaitsForTopologiesAndCohortsFinalizers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var (
		mu              sync.Mutex
		topoDeleted     bool
		cohortDeleted   bool
		topoPostPolls   int
		cohortPostPolls int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/topologies/tas-topo"):
			topoDeleted = true
			_, _ = w.Write([]byte(`{}`))
			return
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/cohorts/cohort-a"):
			cohortDeleted = true
			_, _ = w.Write([]byte(`{}`))
			return
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/topologies"):
			if !topoDeleted {
				_, _ = w.Write([]byte(`{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"TopologyList","items":[{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"Topology","metadata":{"name":"tas-topo"}}]}`))
				return
			}
			topoPostPolls++
			if topoPostPolls < 2 {
				_, _ = w.Write([]byte(`{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"TopologyList","items":[{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"Topology","metadata":{"name":"tas-topo","deletionTimestamp":"2026-01-01T00:00:00Z"}}]}`))
				return
			}
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/cohorts"):
			if !cohortDeleted {
				_, _ = w.Write([]byte(`{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"CohortList","items":[{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"Cohort","metadata":{"name":"cohort-a"}}]}`))
				return
			}
			cohortPostPolls++
			if cohortPostPolls < 2 {
				_, _ = w.Write([]byte(`{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"CohortList","items":[{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"Cohort","metadata":{"name":"cohort-a","deletionTimestamp":"2026-01-01T00:00:00Z"}}]}`))
				return
			}
		}
		if r.Method == http.MethodDelete {
			_, _ = w.Write([]byte(`{}`))
			return
		}
		writeEmptyK8sList(w, r.URL.Path)
	}))
	defer srv.Close()

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace:  "chamber-cleanup-finalizers",
		WorkloadNamespace: "default",
		ChamberClient:     cc,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	if err := CleanupChamberKueueResourcesViaAPI(ctx, mgr, CleanupChamberKueueResourcesOptions{
		WorkloadNamespace: "default",
		DeleteAllQueues:   true,
		WaitTimeout:       5 * time.Second,
	}); err != nil {
		t.Fatalf("CleanupChamberKueueResourcesViaAPI: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !topoDeleted || topoPostPolls < 2 {
		t.Errorf("expected cleanup to delete Topology and poll until empty: deleted=%v postPolls=%d", topoDeleted, topoPostPolls)
	}
	if !cohortDeleted || cohortPostPolls < 2 {
		t.Errorf("expected cleanup to delete Cohort and poll until empty: deleted=%v postPolls=%d", cohortDeleted, cohortPostPolls)
	}
}

func TestPass8WaitCollectionEmptyExpiredSharedDeadline(t *testing.T) {
	var getCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodDelete {
			_, _ = w.Write([]byte(`{}`))
			return
		}
		getCalls.Add(1)
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
			_, _ = w.Write([]byte(`{"items":[]}`))
		}
	}))
	defer srv.Close()

	cc, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()

	// Non-positive timeout must return false immediately without issuing any RPC (or warning).
	if ok := WaitCollectionEmpty(context.Background(), cc, k8sclient.PodsV1GVR, "", nil, 0, "Pods", "ch"); ok {
		t.Fatal("expected WaitCollectionEmpty(0) = false")
	}
	if ok := WaitCollectionEmpty(context.Background(), cc, k8sclient.PodsV1GVR, "", nil, -10*time.Millisecond, "Pods", "ch"); ok {
		t.Fatal("expected WaitCollectionEmpty(-10ms) = false")
	}
	if got := getCalls.Load(); got != 0 {
		t.Fatalf("expected 0 GET calls for non-positive timeouts, got %d", got)
	}

	// HTTP 404 from List is treated as empty and returns true immediately.
	srv404 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv404.Close()
	cc404, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: srv404.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cc404.Close()
	if ok := WaitCollectionEmpty(context.Background(), cc404, k8sclient.PodsV1GVR, "gone", nil, time.Second, "", "ch"); !ok {
		t.Fatal("expected WaitCollectionEmpty on HTTP 404 = true")
	}

	// Shared deadline across 5 namespaces must not grant a full 5s RPC to each remaining namespace.
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace:  "ch-shared-deadline",
		WorkloadNamespace: "ns-1",
		ChamberClient:     cc,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	start := time.Now()
	_ = CleanupChamberKueueResourcesViaAPI(context.Background(), mgr, CleanupChamberKueueResourcesOptions{
		WorkloadNamespace: "ns-1",
		ExtraNamespaces:   []string{"ns-2", "ns-3", "ns-4", "ns-5"},
		DeleteAllQueues:   false,
		WaitTimeout:       30 * time.Millisecond,
	})
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("CleanupChamberKueueResourcesViaAPI across 5 namespaces took %v with 30ms WaitTimeout", elapsed)
	}
	if got := getCalls.Load(); got > 2 {
		t.Fatalf("expected <= 2 GET calls across 5 namespaces under expired shared deadlines (pods + workloads), got %d", got)
	}
}

func TestPass8ConfigureMultiKueueFederationCancelAndFastFailDiag(t *testing.T) {
	allCRDs := make([]any, 0, len(schema.RequiredKWOKCRDs)+len(schema.MultiKueueCRDs))
	for _, name := range append(slices.Clone(schema.RequiredKWOKCRDs), schema.MultiKueueCRDs...) {
		allCRDs = append(allCRDs, map[string]any{
			"apiVersion": "apiextensions.k8s.io/v1",
			"kind":       "CustomResourceDefinition",
			"metadata":   map[string]any{"name": name},
			"status": map[string]any{
				"conditions": []any{map[string]any{"type": "Established", "status": "True"}},
			},
		})
	}
	newMockCRDAndWriteHandler := func(onReq func(http.ResponseWriter, *http.Request) bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if onReq != nil && onReq(w, r) {
				return
			}
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/readyz":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("ok"))
			case r.Method == http.MethodGet && r.URL.Path == "/apis/apiextensions.k8s.io/v1/customresourcedefinitions":
				_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinitionList", "items": allCRDs})
			case r.Method == http.MethodGet:
				writeEmptyK8sList(w, r.URL.Path)
			default:
				body, _ := io.ReadAll(r.Body)
				w.WriteHeader(http.StatusOK)
				if len(bytes.TrimSpace(body)) > 0 {
					_, _ = w.Write(body)
				} else {
					_, _ = w.Write([]byte(`{}`))
				}
			}
		}
	}

	setupFed := func(t *testing.T, prefix string, mgrHandler http.HandlerFunc, reconnectFn func(context.Context) error) *MultiKueueFederation {
		t.Helper()
		topo, err := BuildMultiKueueTopology(MultiKueueTopologyOptions{WorkerCount: 1, NamespacePrefix: prefix})
		if err != nil {
			t.Fatal(err)
		}
		fed, err := CreateMultiKueueFederation(topo, CreateMultiKueueFederationOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { fed.Close() })

		wrkSrv := httptest.NewServer(newMockCRDAndWriteHandler(nil))
		t.Cleanup(wrkSrv.Close)
		wrkCC, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: wrkSrv.URL}, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { wrkCC.Close() })

		mgrSrv := httptest.NewServer(mgrHandler)
		t.Cleanup(mgrSrv.Close)
		mgrCC, err := k8sclient.NewChamberClientFromConfig(&rest.Config{Host: mgrSrv.URL}, reconnectFn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { mgrCC.Close() })

		host := k8sclient.NewHostClientFromClients(nil, fake.NewClientset(), nil)
		for _, m := range fed.AllManagers() {
			m.hostClient = host
			m.out = &bytes.Buffer{}
			m.errOut = &bytes.Buffer{}
		}
		fed.Manager.chamberClient = mgrCC
		fed.Workers[topo.Workers[0].ClusterName].chamberClient = wrkCC
		return fed
	}

	// 1. Canceled context skips connectivity diagnostics completely and returns promptly.
	t.Run("canceled_context_skips_diagnostics", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var diagCalls, reconnectCalls atomic.Int32
		fed := setupFed(t, "mk-cancel", newMockCRDAndWriteHandler(func(w http.ResponseWriter, r *http.Request) bool {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/clusterqueues":
				cancel()
				select {
				case <-r.Context().Done():
				case <-time.After(5 * time.Second):
				}
				return true
			case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/multikueueclusters":
				diagCalls.Add(1)
				select {
				case <-r.Context().Done():
				case <-time.After(5 * time.Second):
				}
				return true
			}
			return false
		}), func(context.Context) error {
			reconnectCalls.Add(1)
			return errors.New("unexpected reconnect")
		})
		start := time.Now()
		_, err := ConfigureMultiKueueFederation(ctx, fed, ConfigureMultiKueueFederationOptions{
			AllowAdhocFallback: true,
			ReadinessTimeout:   5 * time.Second,
			WorkerManifestsByCluster: map[string]WorkerManifestBundle{
				fed.Topology.Workers[0].ClusterName: {},
			},
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if diagCalls.Load() != 0 {
			t.Fatalf("expected 0 diagnostic calls after context.Canceled, got %d", diagCalls.Load())
		}
		if reconnectCalls.Load() != 0 {
			t.Fatalf("expected 0 reconnect calls, got %d", reconnectCalls.Load())
		}
		if elapsed := time.Since(start); elapsed > 3*time.Second {
			t.Fatalf("canceled ConfigureMultiKueueFederation took %v", elapsed)
		}
	})

	// 2. Non-canceled ApplyAndWaitQueues failure runs fast-fail, non-reconnecting diagnostics once.
	t.Run("non_canceled_error_uses_fast_fail_diagnostics", func(t *testing.T) {
		var diagClusterCalls, diagACCalls, reconnectCalls atomic.Int32
		fed := setupFed(t, "mk-fastdiag", newMockCRDAndWriteHandler(func(w http.ResponseWriter, r *http.Request) bool {
			// Prevent http.DefaultTransport from pooling prior responses so net/http does not
			// synthesize transparent retries for an idle-connection EOF on the hijacked GET below.
			w.Header().Set("Connection", "close")
			switch {
			case r.Method != http.MethodGet && strings.Contains(r.URL.Path, "/clusterqueues/"):
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","reason":"Invalid","message":"bad cq","code":422}`))
				return true
			case r.Method == http.MethodGet && r.URL.Path == "/apis/kueue.x-k8s.io/v1beta2/multikueueclusters":
				diagClusterCalls.Add(1)
				if hj, ok := w.(http.Hijacker); ok {
					if conn, _, hErr := hj.Hijack(); hErr == nil {
						_ = conn.Close()
						return true
					}
				}
				w.WriteHeader(http.StatusServiceUnavailable)
				return true
			case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/admissionchecks/"):
				diagACCalls.Add(1)
				w.WriteHeader(http.StatusServiceUnavailable)
				return true
			case r.Method == http.MethodGet && (strings.Contains(r.URL.Path, "/clusterqueues/") || strings.Contains(r.URL.Path, "/localqueues/")):
				w.WriteHeader(http.StatusServiceUnavailable)
				return true
			}
			return false
		}), func(context.Context) error {
			reconnectCalls.Add(1)
			return errors.New("unexpected reconnect")
		})
		start := time.Now()
		_, err := ConfigureMultiKueueFederation(context.Background(), fed, ConfigureMultiKueueFederationOptions{
			AllowAdhocFallback: true,
			ReadinessTimeout:   5 * time.Second,
			WorkerManifestsByCluster: map[string]WorkerManifestBundle{
				fed.Topology.Workers[0].ClusterName: {},
			},
		})
		if err == nil || !strings.Contains(err.Error(), "MultiKueue diagnostics on") {
			t.Fatalf("expected error annotated with MultiKueue diagnostics, got %v", err)
		}
		if diagClusterCalls.Load() != 1 || diagACCalls.Load() != 1 {
			t.Fatalf("expected single fast-fail diagnostic attempt per endpoint, got clusters=%d ac=%d", diagClusterCalls.Load(), diagACCalls.Load())
		}
		if reconnectCalls.Load() != 0 {
			t.Fatalf("expected 0 reconnect calls during fast-fail diagnostics, got %d", reconnectCalls.Load())
		}
		if elapsed := time.Since(start); elapsed > 3*time.Second {
			t.Fatalf("fast-fail diagnostic ConfigureMultiKueueFederation took %v", elapsed)
		}
	})
}
