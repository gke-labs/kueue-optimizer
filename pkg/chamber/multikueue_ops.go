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
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// ConnectivityConditionStatus summarizes the Active condition of a single MultiKueue CR.
type ConnectivityConditionStatus struct {
	Name   string `json:"name,omitempty"`
	Active bool   `json:"active"`
	Detail string `json:"detail"`
}

// MultiKueueConnectivityReport summarizes connectivity readiness on the MultiKueue manager chamber.
type MultiKueueConnectivityReport struct {
	Clusters       map[string]ConnectivityConditionStatus `json:"clusters"`
	AdmissionCheck ConnectivityConditionStatus            `json:"admissionCheck"`
	ClusterQueue   ConnectivityConditionStatus            `json:"clusterQueue"`
	LocalQueue     ConnectivityConditionStatus            `json:"localQueue"`
	AllReady       bool                                   `json:"allReady"`
	Error          string                                 `json:"error,omitempty"`
}

// MultiKueueStatus combines live status snapshots across the manager and reachable workers.
type MultiKueueStatus struct {
	ManagerStatus      ClusterStatusSnapshot
	WorkerStatuses     map[string]ClusterStatusSnapshot
	DispatchedByWorker map[string]int
	FinishedByWorker   map[string]int
}

// ExtractWorkerExternalKubeconfig reads a worker chamber's cross-chamber external-kubeconfig
// and verifies its server URL matches https://kwok-kube-apiserver.<workerNS>.svc:6443.
func ExtractWorkerExternalKubeconfig(ctx context.Context, workerMgr *ChamberManager, preferCluster, allowAdhocFallback bool) (string, error) {
	pkiDir, err := workerMgr.EnsurePKI(ctx, preferCluster, allowAdhocFallback)
	if err != nil {
		return "", err
	}
	extKCPath := filepath.Join(pkiDir, "external-kubeconfig")
	raw, err := os.ReadFile(extKCPath)
	if err != nil {
		return "", fmt.Errorf("missing external-kubeconfig in PKI directory for worker chamber %q: %w", workerMgr.ChamberNamespace, err)
	}
	text := string(raw)
	expectedServer := fmt.Sprintf("server: https://kwok-kube-apiserver.%s.svc:6443", workerMgr.ChamberNamespace)
	if !strings.Contains(text, expectedServer) {
		return "", fmt.Errorf(
			"unexpected server URL in external-kubeconfig for worker chamber %q (expected %q)",
			workerMgr.ChamberNamespace, expectedServer,
		)
	}
	return text, nil
}

func getSingleObject(ctx context.Context, cc *k8sclient.ChamberClient, path string) (map[string]any, string) {
	stCode, raw, err := cc.APIRequest(ctx, http.MethodGet, path, nil, "", k8sclient.DefaultRequestOptions())
	if err != nil {
		return nil, err.Error()
	}
	if stCode == http.StatusOK && len(raw) > 0 {
		var obj map[string]any
		if json.Unmarshal(raw, &obj) == nil {
			return obj, ""
		}
	}
	return nil, fmt.Sprintf("GET HTTP %d", stCode)
}

// VerifyMultiKueueConnectivity queries MultiKueueCluster, AdmissionCheck, ClusterQueue,
// and LocalQueue conditions on the management chamber.
func VerifyMultiKueueConnectivity(ctx context.Context, federation *MultiKueueFederation) (*MultiKueueConnectivityReport, error) {
	topo := federation.Topology
	cc := federation.Manager.ChamberClient()
	if cc == nil {
		return nil, fmt.Errorf("manager chamber %q is not connected", topo.ManagerNamespace)
	}
	const api = "/apis/kueue.x-k8s.io/v1beta2"

	listedClusters, listErr := cc.ListItems(ctx, api+"/multikueueclusters", k8sclient.DefaultRequestOptions())
	mcByName := map[string]map[string]any{}
	missingDetail := "MultiKueueCluster missing"
	if listErr != nil {
		missingDetail = "MultiKueueCluster list failed"
	} else {
		for _, it := range listedClusters {
			mcByName[strVal(mapVal(it["metadata"])["name"])] = it
		}
	}

	clusters := make(map[string]ConnectivityConditionStatus, len(topo.Workers))
	allClustersActive := len(topo.Workers) > 0
	for _, ws := range topo.Workers {
		if item, ok := mcByName[ws.ClusterName]; ok {
			active, detail := summarizeObjectCondition(item, "Active")
			clusters[ws.ClusterName] = ConnectivityConditionStatus{Active: active, Detail: detail}
			if !active {
				allClustersActive = false
			}
		} else {
			clusters[ws.ClusterName] = ConnectivityConditionStatus{Active: false, Detail: missingDetail}
			allClustersActive = false
		}
	}

	querySingleton := func(name, path string) ConnectivityConditionStatus {
		obj, errMsg := getSingleObject(ctx, cc, path)
		if obj == nil {
			return ConnectivityConditionStatus{Name: name, Active: false, Detail: errMsg}
		}
		active, detail := summarizeObjectCondition(obj, "Active")
		return ConnectivityConditionStatus{Name: name, Active: active, Detail: detail}
	}

	acStatus := querySingleton(topo.AdmissionCheckName, fmt.Sprintf("%s/admissionchecks/%s", api, topo.AdmissionCheckName))
	cqStatus := querySingleton(topo.ClusterQueueName, fmt.Sprintf("%s/clusterqueues/%s", api, topo.ClusterQueueName))
	lqStatus := querySingleton(topo.LocalQueueName, fmt.Sprintf("%s/namespaces/%s/localqueues/%s", api, topo.WorkloadNamespace, topo.LocalQueueName))

	return &MultiKueueConnectivityReport{
		Clusters:       clusters,
		AdmissionCheck: acStatus,
		ClusterQueue:   cqStatus,
		LocalQueue:     lqStatus,
		AllReady:       allClustersActive && acStatus.Active && cqStatus.Active && lqStatus.Active,
	}, nil
}

// WaitForMultiKueueReady polls VerifyMultiKueueConnectivity until all MultiKueueClusters,
// AdmissionCheck, ClusterQueue, and LocalQueue report Active=True. Always polls at least once.
func WaitForMultiKueueReady(ctx context.Context, federation *MultiKueueFederation, timeout time.Duration) (*MultiKueueConnectivityReport, error) {
	if timeout < 0 {
		timeout = 0
	}
	deadline := time.Now().Add(timeout)
	step := federation.Manager.effectivePollInterval(500 * time.Millisecond)
	var lastReport *MultiKueueConnectivityReport
	for {
		rep, err := VerifyMultiKueueConnectivity(ctx, federation)
		if err != nil {
			lastReport = &MultiKueueConnectivityReport{AllReady: false, Error: err.Error()}
		} else {
			lastReport = rep
		}
		if lastReport.AllReady {
			return lastReport, nil
		}
		if time.Now().After(deadline) {
			break
		}
		timer := time.NewTimer(step)
		select {
		case <-ctx.Done():
			timer.Stop()
			return lastReport, ctx.Err()
		case <-timer.C:
		}
	}
	diagBytes, _ := json.MarshalIndent(lastReport, "", "  ")
	return lastReport, fmt.Errorf(
		"timed out waiting for MultiKueue federation connectivity on manager %q: %s",
		federation.Topology.ManagerNamespace, string(diagBytes),
	)
}

// WorkerManifestBundle holds pre-built (Nodes, Queues) manifests for one worker chamber.
type WorkerManifestBundle struct {
	Nodes  []map[string]any
	Queues []map[string]any
}

// ConfigureMultiKueueFederationOptions configures ConfigureMultiKueueFederation.
type ConfigureMultiKueueFederationOptions struct {
	EnableFairSharing        bool
	FairSharingWeight        any
	CleanupExistingWorkloads bool
	ReadinessTimeout         time.Duration
	WorkerManifestsByCluster map[string]WorkerManifestBundle
	AllowAdhocFallback       bool
}

// ConfigureMultiKueueFederation connects all 1+N chambers, initializes CRDs/stages/configs,
// syncs worker nodes & queues, wires manager MultiKueue CRs, and waits for Active=True connectivity.
func ConfigureMultiKueueFederation(
	ctx context.Context,
	federation *MultiKueueFederation,
	opts ConfigureMultiKueueFederationOptions,
) (*MultiKueueConnectivityReport, error) {
	topo := federation.Topology
	mgr := federation.Manager
	readinessTimeout := opts.ReadinessTimeout
	if readinessTimeout <= 0 {
		readinessTimeout = 120 * time.Second
	}

	workerSecretNames := make([]string, len(topo.Workers))
	for i, w := range topo.Workers {
		workerSecretNames[i] = w.SecretName
	}

	type initEntry struct {
		cm        *ChamberManager
		isManager bool
	}
	allInit := make([]initEntry, 0, 1+len(topo.Workers))
	allInit = append(allInit, initEntry{cm: mgr, isManager: true})
	for _, ow := range federation.OrderedWorkers() {
		allInit = append(allInit, initEntry{cm: ow.Manager, isManager: false})
	}

	initOne := func(entry initEntry) error {
		cc, err := entry.cm.EnsureKWOKConnection(ctx, opts.AllowAdhocFallback)
		if err != nil {
			return err
		}
		crds := slices.Clone(schema.RequiredKWOKCRDs)
		if entry.isManager {
			crds = append(crds, schema.MultiKueueCRDs...)
		}
		if err := cc.WaitForCRDs(ctx, crds, readinessTimeout); err != nil {
			return err
		}
		if err := entry.cm.ApplyKWOKStages(ctx); err != nil {
			return err
		}
		if err := entry.cm.SyncKueueConfigurationToKWOKAPIServer(ctx); err != nil {
			return err
		}
		if opts.CleanupExistingWorkloads {
			var secNames []string
			if entry.isManager {
				secNames = workerSecretNames
			}
			if err := CleanupChamberKueueResourcesViaAPI(ctx, entry.cm, CleanupChamberKueueResourcesOptions{
				WorkloadNamespace:     topo.WorkloadNamespace,
				IsManager:             entry.isManager,
				DeleteAllQueues:       true,
				WorkerSecretNames:     secNames,
				DeleteNamespace:       false,
				BackgroundPropagation: true,
				WaitTimeout:           min(readinessTimeout, 30*time.Second),
			}); err != nil {
				return err
			}
		}
		return nil
	}

	if err := runFederationParallel(allInit, initOne); err != nil {
		return nil, err
	}

	var (
		kcMu           sync.Mutex
		workerKConfigs = make(map[string]string, len(topo.Workers))
	)
	configureWorker := func(ow OrderedWorkerHandle) error {
		var nodeDocs, queueDocs []map[string]any
		if bundle, ok := opts.WorkerManifestsByCluster[ow.Spec.ClusterName]; ok {
			nodeDocs, queueDocs = bundle.Nodes, bundle.Queues
		} else {
			var err error
			nodeDocs, queueDocs, err = BuildWorkerChamberManifests(topo, ow.Spec, opts.EnableFairSharing, opts.FairSharingWeight)
			if err != nil {
				return err
			}
		}
		cc := ow.Manager.ChamberClient()
		if err := cc.SyncKWOKNodes(ctx, nodeDocs, true, 180*time.Second); err != nil {
			return err
		}
		if err := cc.ApplyAndWaitQueues(ctx, queueDocs, readinessTimeout); err != nil {
			return err
		}
		kcText, err := ExtractWorkerExternalKubeconfig(ctx, ow.Manager, true, opts.AllowAdhocFallback)
		if err != nil {
			return err
		}
		kcMu.Lock()
		workerKConfigs[ow.Spec.ClusterName] = kcText
		kcMu.Unlock()
		return nil
	}

	if err := runFederationParallel(federation.OrderedWorkers(), configureWorker); err != nil {
		return nil, err
	}

	mkDocs, mgrQueueDocs, err := BuildManagerChamberManifests(topo, workerKConfigs, opts.EnableFairSharing, opts.FairSharingWeight)
	if err != nil {
		return nil, err
	}

	var secretDocs, clusterDocs, cfgACDocs []map[string]any
	for _, d := range mkDocs {
		switch strVal(d["kind"]) {
		case "Secret":
			secretDocs = append(secretDocs, d)
		case "MultiKueueCluster":
			clusterDocs = append(clusterDocs, d)
		case "MultiKueueConfig", "AdmissionCheck":
			cfgACDocs = append(cfgACDocs, d)
		}
	}

	mgrCC := mgr.ChamberClient()
	if err := mgrCC.ApplyManifestsParallel(ctx, secretDocs, 8, ""); err != nil {
		return nil, err
	}
	if err := mgrCC.ApplyManifestsParallel(ctx, clusterDocs, 8, ""); err != nil {
		return nil, err
	}
	if err := mgrCC.ApplyManifestsParallel(ctx, cfgACDocs, 8, ""); err != nil {
		return nil, err
	}
	if err := mgrCC.ApplyAndWaitQueues(ctx, mgrQueueDocs, readinessTimeout); err != nil {
		diagRep, diagErr := VerifyMultiKueueConnectivity(ctx, federation)
		diagStr := ""
		if diagErr != nil {
			diagStr = fmt.Sprintf("<diagnostics failed: %v>", diagErr)
		} else {
			b, _ := json.MarshalIndent(diagRep, "", "  ")
			diagStr = string(b)
		}
		return nil, fmt.Errorf("%w\nMultiKueue diagnostics on %q: %s", err, topo.ManagerNamespace, diagStr)
	}

	return WaitForMultiKueueReady(ctx, federation, readinessTimeout)
}

func runFederationParallel[T any](items []T, fn func(T) error) error {
	if len(items) == 0 {
		return nil
	}
	if len(items) == 1 {
		return fn(items[0])
	}
	poolSize := min(len(items), maxFederationPoolWorkers)
	ch := make(chan T, len(items))
	for _, it := range items {
		ch <- it
	}
	close(ch)

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	wg.Add(poolSize)
	for range poolSize {
		go func() {
			defer wg.Done()
			for it := range ch {
				if err := fn(it); err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}

// QueryMultiKueueStatusOptions configures QueryMultiKueueStatus.
type QueryMultiKueueStatusOptions struct {
	IncludeKueueWorkloads     bool
	OfflineWorkers            []string
	WorkloadNamespaces        []string
	FastFail                  bool
	RequestTimeout            time.Duration
	IncludeClusterQueues      bool
	IncludeJobSets            bool
	PreloadedManagerWorkloads []map[string]any
	PreloadedWorkerWorkloads  map[string][]map[string]any
}

func queryLightweightClusterStatus(
	ctx context.Context,
	mgr *ChamberManager,
	nsScope []string,
	includeWorkloads, includePods bool,
	preloaded []map[string]any,
	fastFail bool,
	requestTimeout time.Duration,
) ClusterStatusSnapshot {
	snap := newClusterStatusSnapshot()
	cc := mgr.ChamberClient()
	if cc == nil && preloaded == nil {
		snap.Reachable = false
		return snap
	}
	var nsFilter map[string]bool
	if len(nsScope) > 0 {
		nsFilter = make(map[string]bool, len(nsScope))
		for _, ns := range nsScope {
			nsFilter[ns] = true
		}
	}
	reqOpts := k8sclient.DefaultRequestOptions()
	if fastFail {
		to := requestTimeout
		if to <= 0 {
			to = 3 * time.Second
		}
		reqOpts = k8sclient.FastFailRequestOptions(to)
	}
	anyOK := false

	if includeWorkloads {
		if preloaded != nil {
			anyOK = true
			SummarizeWorkloadsIntoSnapshot(&snap, preloaded, nsFilter, false)
		} else if cc != nil {
			wlPath := "/apis/kueue.x-k8s.io/v1beta2/workloads"
			if len(nsScope) == 1 {
				wlPath = fmt.Sprintf("/apis/kueue.x-k8s.io/v1beta2/namespaces/%s/workloads", nsScope[0])
			}
			if stCode, raw, err := cc.APIRequest(ctx, http.MethodGet, wlPath, nil, "", reqOpts); err == nil && stCode == http.StatusOK && len(raw) > 0 {
				anyOK = true
				var parsed struct {
					Items []map[string]any `json:"items"`
				}
				if json.Unmarshal(raw, &parsed) == nil {
					SummarizeWorkloadsIntoSnapshot(&snap, parsed.Items, nsFilter, false)
				}
			} else if err != nil && fastFail && !anyOK {
				snap.Reachable = false
				return snap
			}
		}
	}

	if includePods && cc != nil {
		podPath := fmt.Sprintf("/api/v1/namespaces/%s/pods", mgr.WorkloadNamespace)
		if nsFilter != nil && (len(nsFilter) > 1 || !nsFilter[mgr.WorkloadNamespace]) {
			podPath = "/api/v1/pods"
		}
		if stCode, raw, err := cc.APIRequest(ctx, http.MethodGet, podPath, nil, "", reqOpts); err == nil && stCode == http.StatusOK && len(raw) > 0 {
			anyOK = true
			var parsed struct {
				Items []map[string]any `json:"items"`
			}
			if json.Unmarshal(raw, &parsed) == nil {
				for _, p := range parsed.Items {
					ns := strVal(mapVal(p["metadata"])["namespace"])
					if ns == "" {
						ns = "default"
					}
					if nsFilter != nil && !nsFilter[ns] {
						continue
					}
					switch strVal(mapVal(p["status"])["phase"]) {
					case "Running":
						snap.PodsRunning++
					case "Pending":
						snap.PodsPending++
					case "Succeeded":
						snap.PodsSucceeded++
					case "Failed":
						snap.PodsFailed++
					}
				}
			}
		} else if err != nil && fastFail && !anyOK {
			snap.Reachable = false
			return snap
		}
	}

	if fastFail && !anyOK {
		snap.Reachable = false
	}
	return snap
}

// QueryMultiKueueStatus concurrently inspects manager and online worker chambers,
// counting dispatched_by_worker strictly from confirmed status.clusterName.
func QueryMultiKueueStatus(ctx context.Context, federation *MultiKueueFederation, opts QueryMultiKueueStatusOptions) MultiKueueStatus {
	offlineSet := map[string]bool{}
	for _, w := range opts.OfflineWorkers {
		offlineSet[w] = true
	}
	nsScope := opts.WorkloadNamespaces
	if nsScope == nil {
		nsScope = []string{federation.Topology.WorkloadNamespace}
	}

	dispatched := make(map[string]int, len(federation.Topology.Workers))
	finished := make(map[string]int, len(federation.Topology.Workers))
	for _, w := range federation.Topology.Workers {
		dispatched[w.ClusterName] = 0
		finished[w.ClusterName] = 0
	}

	lightweight := !opts.IncludeClusterQueues && !opts.IncludeJobSets
	var mgrStatus ClusterStatusSnapshot
	workerStatuses := map[string]ClusterStatusSnapshot{}
	var mu sync.Mutex
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		var snap ClusterStatusSnapshot
		if lightweight {
			snap = queryLightweightClusterStatus(
				ctx, federation.Manager, nsScope, true, false,
				opts.PreloadedManagerWorkloads, opts.FastFail, opts.RequestTimeout,
			)
		} else {
			snap = QueryClusterStatus(ctx, federation.Manager, QueryClusterStatusOptions{
				WorkloadNamespaces:    nsScope,
				IncludeKueueWorkloads: true,
				FastFail:              opts.FastFail,
				RequestTimeout:        opts.RequestTimeout,
			})
		}
		for _, wl := range snap.RawWorkloads {
			st := mapVal(wl["status"])
			// Count only confirmed status.clusterName dispatches (never speculative nominatedClusterNames).
			cluster := strings.TrimSpace(strVal(st["clusterName"]))
			if cluster == "" {
				continue
			}
			mu.Lock()
			dispatched[cluster]++
			for _, rawC := range sliceVal(st["conditions"]) {
				cm := mapVal(rawC)
				if cm != nil && strVal(cm["type"]) == "Finished" && strVal(cm["status"]) == "True" {
					if !IsFailedFinishCondition(strVal(cm["reason"]), strVal(cm["message"])) {
						finished[cluster]++
					}
					break
				}
			}
			mu.Unlock()
		}
		mu.Lock()
		mgrStatus = snap
		mu.Unlock()
	}()

	for _, ow := range federation.OrderedWorkers() {
		if offlineSet[ow.Spec.ClusterName] {
			continue
		}
		wg.Add(1)
		go func(ow OrderedWorkerHandle) {
			defer wg.Done()
			var wSnap ClusterStatusSnapshot
			if lightweight {
				var preWLs []map[string]any
				if opts.PreloadedWorkerWorkloads != nil {
					preWLs = opts.PreloadedWorkerWorkloads[ow.Spec.ClusterName]
				}
				wSnap = queryLightweightClusterStatus(
					ctx, ow.Manager, nsScope, opts.IncludeKueueWorkloads, true,
					preWLs, opts.FastFail, opts.RequestTimeout,
				)
			} else {
				wSnap = QueryClusterStatus(ctx, ow.Manager, QueryClusterStatusOptions{
					WorkloadNamespaces:    nsScope,
					IncludeKueueWorkloads: opts.IncludeKueueWorkloads,
					FastFail:              opts.FastFail,
					RequestTimeout:        opts.RequestTimeout,
				})
			}
			if wSnap.Reachable {
				mu.Lock()
				workerStatuses[ow.Spec.ClusterName] = wSnap
				mu.Unlock()
			}
		}(ow)
	}
	wg.Wait()

	return MultiKueueStatus{
		ManagerStatus:      mgrStatus,
		WorkerStatuses:     workerStatuses,
		DispatchedByWorker: dispatched,
		FinishedByWorker:   finished,
	}
}

// CaptureFederationEndSnapshots concurrently captures immediate saturation snapshots across
// the management chamber (fastFail=false) and all online workers (fastFail=true).
func CaptureFederationEndSnapshots(
	ctx context.Context,
	federation *MultiKueueFederation,
	evalEpoch float64,
	offlineWorkers, unreachableWorkers []string,
	timeout time.Duration,
) map[string]map[string]any {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	downSet := map[string]bool{}
	for _, w := range offlineWorkers {
		downSet[w] = true
	}
	for _, w := range unreachableWorkers {
		downSet[w] = true
	}

	type capTarget struct {
		key      string
		mgr      *ChamberManager
		isWorker bool
	}
	targets := []capTarget{{key: "__manager__", mgr: federation.Manager, isWorker: false}}
	for _, ow := range federation.OrderedWorkers() {
		if !downSet[ow.Spec.ClusterName] {
			targets = append(targets, capTarget{key: ow.Spec.ClusterName, mgr: ow.Manager, isWorker: true})
		}
	}

	results := make(map[string]map[string]any, len(targets))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, t := range targets {
		wg.Add(1)
		go func(t capTarget) {
			defer wg.Done()
			var snap map[string]any
			if cc := t.mgr.ChamberClient(); cc != nil {
				snap = cc.CaptureClusterSaturationSnapshot(ctx, evalEpoch, t.isWorker, timeout, nil, nil)
				if snap != nil {
					if _, has := snap["capturedAtEpoch"]; !has {
						snap["capturedAtEpoch"] = evalEpoch
					}
				}
			}
			mu.Lock()
			results[t.key] = snap
			mu.Unlock()
		}(t)
	}
	wg.Wait()
	return results
}
