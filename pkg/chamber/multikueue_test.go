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
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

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
						"metadata": map[string]any{"name": name},
						"status":   map[string]any{"conditions": []any{map[string]any{"type": "Active", "status": "True"}}},
					})
				}
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case "/apis/kueue.x-k8s.io/v1beta2/admissionchecks/" + topo.AdmissionCheckName,
			"/apis/kueue.x-k8s.io/v1beta2/clusterqueues/" + topo.ClusterQueueName,
			"/apis/kueue.x-k8s.io/v1beta2/namespaces/" + topo.WorkloadNamespace + "/localqueues/" + topo.LocalQueueName:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": map[string]any{"conditions": []any{map[string]any{"type": "Active", "status": "True"}}},
			})
		case "/apis/kueue.x-k8s.io/v1beta2/namespaces/ai-lab/workloads", "/apis/kueue.x-k8s.io/v1beta2/workloads":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case "/api/v1/namespaces/ai-lab/pods", "/api/v1/pods",
			"/apis/kueue.x-k8s.io/v1beta2/admissionchecks",
			"/apis/kueue.x-k8s.io/v1beta2/multikueueconfigs",
			"/api/v1/namespaces/kueue-system/secrets":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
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
	preloadedMgrWLs := []map[string]any{
		{
			"metadata": map[string]any{"name": "wl-ok", "namespace": "ai-lab"},
			"status": map[string]any{
				"clusterName": "worker-01",
				"conditions":  []any{map[string]any{"type": "Finished", "status": "True", "reason": "Succeeded"}},
			},
		},
		{
			"metadata": map[string]any{"name": "wl-failed", "namespace": "ai-lab"},
			"status": map[string]any{
				"clusterName": "worker-01",
				"conditions":  []any{map[string]any{"type": "Finished", "status": "True", "reason": "JobFailed", "message": "Job reached backoff limit"}},
			},
		},
		{
			"metadata": map[string]any{"name": "wl-nominated-only", "namespace": "ai-lab"},
			"status": map[string]any{
				"nominatedClusterNames": []any{"worker-02"},
				"conditions":            []any{map[string]any{"type": "QuotaReserved", "status": "True"}},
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
				_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"tas-topo"}}]}`))
				return
			}
			topoPostPolls++
			if topoPostPolls < 2 {
				_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"tas-topo","deletionTimestamp":"2026-01-01T00:00:00Z"}}]}`))
				return
			}
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/cohorts"):
			if !cohortDeleted {
				_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"cohort-a"}}]}`))
				return
			}
			cohortPostPolls++
			if cohortPostPolls < 2 {
				_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"cohort-a","deletionTimestamp":"2026-01-01T00:00:00Z"}}]}`))
				return
			}
		}
		if r.Method == http.MethodDelete {
			_, _ = w.Write([]byte(`{}`))
			return
		}
		_, _ = w.Write([]byte(`{"items":[]}`))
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
