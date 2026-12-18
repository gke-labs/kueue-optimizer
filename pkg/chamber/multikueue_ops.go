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

func getSingleObject(ctx context.Context, cc *k8sclient.ChamberClient, path string, reqOpts k8sclient.RequestOptions) (map[string]any, string) {
	stCode, raw, err := cc.APIRequest(ctx, http.MethodGet, path, nil, "", reqOpts)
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
	return verifyMultiKueueConnectivity(ctx, federation, k8sclient.DefaultRequestOptions())
}

func verifyMultiKueueConnectivity(
	ctx context.Context,
	federation *MultiKueueFederation,
	reqOpts k8sclient.RequestOptions,
) (*MultiKueueConnectivityReport, error) {
	topo := federation.Topology
	cc := federation.Manager.ChamberClient()
	if cc == nil {
		return nil, fmt.Errorf("manager chamber %q is not connected", topo.ManagerNamespace)
	}
	const api = "/apis/kueue.x-k8s.io/v1beta2"

	listedClusters, listErr := cc.ListItems(ctx, api+"/multikueueclusters", reqOpts)
	mcByName := map[string]map[string]any{}
	missingDetail := "MultiKueueCluster missing"
	if listErr != nil {
		missingDetail = "MultiKueueCluster list failed"
	} else {
		for _, it := range listedClusters {
			mcByName[schema.MetaName(it)] = it
		}
	}

	clusters := make(map[string]ConnectivityConditionStatus, len(topo.Workers))
	allClustersActive := len(topo.Workers) > 0
	for _, ws := range topo.Workers {
		if item, ok := mcByName[ws.ClusterName]; ok {
			active := schema.HasConditionTrue(item, "Active")
			clusters[ws.ClusterName] = ConnectivityConditionStatus{Active: active, Detail: schema.SummarizeObjectCondition(item, "Active")}
			if !active {
				allClustersActive = false
			}
		} else {
			clusters[ws.ClusterName] = ConnectivityConditionStatus{Active: false, Detail: missingDetail}
			allClustersActive = false
		}
	}

	querySingleton := func(name, path string) ConnectivityConditionStatus {
		obj, errMsg := getSingleObject(ctx, cc, path, reqOpts)
		if obj == nil {
			return ConnectivityConditionStatus{Name: name, Active: false, Detail: errMsg}
		}
		return ConnectivityConditionStatus{
			Name:   name,
			Active: schema.HasConditionTrue(obj, "Active"),
			Detail: schema.SummarizeObjectCondition(obj, "Active"),
		}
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
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return lastReport, err
		}
		rem := time.Until(deadline)
		if attempt > 0 && rem <= 0 {
			break
		}
		iterTimeout := 5 * time.Second
		if rem > 0 && rem < iterTimeout {
			iterTimeout = rem
		}
		iterCtx, cancel := context.WithTimeout(ctx, iterTimeout)
		rep, err := verifyMultiKueueConnectivity(iterCtx, federation, k8sclient.FastFailRequestOptions(iterTimeout))
		cancel()
		if err != nil {
			lastReport = &MultiKueueConnectivityReport{AllReady: false, Error: err.Error()}
		} else {
			lastReport = rep
		}
		if lastReport.AllReady {
			return lastReport, nil
		}
		rem = time.Until(deadline)
		if rem <= 0 {
			break
		}
		if err := schema.SleepContext(ctx, min(step, rem)); err != nil {
			return lastReport, err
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

	initOne := func(runCtx context.Context, entry initEntry) error {
		cc, err := entry.cm.EnsureKWOKConnection(runCtx, opts.AllowAdhocFallback)
		if err != nil {
			return err
		}
		crds := slices.Clone(schema.RequiredKWOKCRDs)
		if entry.isManager {
			crds = append(crds, schema.MultiKueueCRDs...)
		}
		if err := cc.WaitForCRDs(runCtx, crds, readinessTimeout); err != nil {
			return err
		}
		if err := entry.cm.ApplyKWOKStages(runCtx); err != nil {
			return err
		}
		if err := entry.cm.SyncKueueConfigurationToKWOKAPIServer(runCtx); err != nil {
			return err
		}
		if opts.CleanupExistingWorkloads {
			var secNames []string
			if entry.isManager {
				secNames = workerSecretNames
			}
			if err := CleanupChamberKueueResourcesViaAPI(runCtx, entry.cm, CleanupChamberKueueResourcesOptions{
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

	if err := schema.RunBounded(ctx, allInit, maxFederationPoolWorkers, initOne); err != nil {
		return nil, err
	}

	var (
		kcMu           sync.Mutex
		workerKConfigs = make(map[string]string, len(topo.Workers))
	)
	configureWorker := func(runCtx context.Context, ow OrderedWorkerHandle) error {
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
		if cc == nil {
			return fmt.Errorf("worker chamber %q is not connected", ow.Manager.ChamberNamespace)
		}
		if err := cc.SyncKWOKNodes(runCtx, nodeDocs, true, 180*time.Second); err != nil {
			return err
		}
		if err := cc.ApplyAndWaitQueues(runCtx, queueDocs, readinessTimeout); err != nil {
			return err
		}
		kcText, err := ExtractWorkerExternalKubeconfig(runCtx, ow.Manager, true, opts.AllowAdhocFallback)
		if err != nil {
			return err
		}
		kcMu.Lock()
		workerKConfigs[ow.Spec.ClusterName] = kcText
		kcMu.Unlock()
		return nil
	}

	if err := schema.RunBounded(ctx, federation.OrderedWorkers(), maxFederationPoolWorkers, configureWorker); err != nil {
		return nil, err
	}

	mkDocs, mgrQueueDocs, err := BuildManagerChamberManifests(topo, workerKConfigs, opts.EnableFairSharing, opts.FairSharingWeight)
	if err != nil {
		return nil, err
	}

	var secretDocs, clusterDocs, cfgACDocs []map[string]any
	for _, d := range mkDocs {
		switch schema.AsString(d["kind"]) {
		case "Secret":
			secretDocs = append(secretDocs, d)
		case "MultiKueueCluster":
			clusterDocs = append(clusterDocs, d)
		case "MultiKueueConfig", "AdmissionCheck":
			cfgACDocs = append(cfgACDocs, d)
		}
	}

	mgrCC := mgr.ChamberClient()
	if mgrCC == nil {
		return nil, fmt.Errorf("manager chamber %q is not connected", topo.ManagerNamespace)
	}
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
		if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
			return nil, err
		}
		const diagTimeout = 10 * time.Second
		diagCtx, diagCancel := context.WithTimeout(context.WithoutCancel(ctx), diagTimeout)
		diagRep, diagErr := verifyMultiKueueConnectivity(diagCtx, federation, k8sclient.FastFailRequestOptions(min(diagTimeout, 5*time.Second)))
		diagCancel()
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
		snap := queryClusterStatusCore(ctx, federation.Manager, clusterStatusQuerySpec{
			WorkloadNamespaces:     nsScope,
			IncludeClusterQueues:   opts.IncludeClusterQueues,
			IncludeJobSets:         opts.IncludeJobSets,
			IncludeWorkloads:       true,
			IncludePods:            !lightweight,
			PreserveCQIfEmpty:      opts.IncludeClusterQueues,
			ScopeSingleNSWorkloads: lightweight,
			PreloadedWorkloads:     opts.PreloadedManagerWorkloads,
			FastFail:               opts.FastFail,
			RequestTimeout:         opts.RequestTimeout,
		})
		for _, wl := range snap.RawWorkloads {
			st := schema.AsMap(wl["status"])
			// Count only confirmed status.clusterName dispatches (never speculative nominatedClusterNames).
			cluster := strings.TrimSpace(schema.AnyToString(st["clusterName"]))
			if cluster == "" {
				continue
			}
			mu.Lock()
			dispatched[cluster]++
			if fin := schema.GetCondition(wl, "Finished"); fin != nil && schema.AsString(fin["status"]) == "True" {
				if !IsFailedFinishCondition(schema.AnyToString(fin["reason"]), schema.AnyToString(fin["message"])) {
					finished[cluster]++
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
			var preWLs []map[string]any
			if opts.PreloadedWorkerWorkloads != nil {
				preWLs = opts.PreloadedWorkerWorkloads[ow.Spec.ClusterName]
			}
			wSnap := queryClusterStatusCore(ctx, ow.Manager, clusterStatusQuerySpec{
				WorkloadNamespaces:     nsScope,
				IncludeClusterQueues:   opts.IncludeClusterQueues,
				IncludeJobSets:         opts.IncludeJobSets,
				IncludeWorkloads:       opts.IncludeKueueWorkloads,
				IncludePods:            true,
				PreserveCQIfEmpty:      opts.IncludeClusterQueues,
				ScopeSingleNSWorkloads: lightweight,
				PreloadedWorkloads:     preWLs,
				FastFail:               opts.FastFail,
				RequestTimeout:         opts.RequestTimeout,
			})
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
	targets := []capTarget{{key: schema.ManagerSnapshotKey, mgr: federation.Manager, isWorker: false}}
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
