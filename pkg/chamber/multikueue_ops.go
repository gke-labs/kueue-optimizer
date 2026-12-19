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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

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

// QueryMultiKueueStatusOptions configures QueryMultiKueueStatus.
type QueryMultiKueueStatusOptions struct {
	IncludeKueueWorkloads     bool
	OfflineWorkers            []string
	WorkloadNamespaces        []string
	FastFail                  bool
	RequestTimeout            time.Duration
	IncludeClusterQueues      bool
	IncludeJobSets            bool
	PreloadedManagerWorkloads []*kueuev1beta2.Workload
	PreloadedWorkerWorkloads  map[string][]*kueuev1beta2.Workload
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
			if wl == nil || wl.Status.ClusterName == nil {
				continue
			}
			// Count only confirmed status.clusterName dispatches (never speculative nominatedClusterNames).
			cluster := strings.TrimSpace(*wl.Status.ClusterName)
			if cluster == "" {
				continue
			}
			mu.Lock()
			dispatched[cluster]++
			if fin := schema.FindLastMetaCondition(wl.Status.Conditions, kueuev1beta2.WorkloadFinished); fin != nil && fin.Status == metav1.ConditionTrue {
				if !schema.IsFailedFinishCondition(fin.Reason, fin.Message) {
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
			var preWLs []*kueuev1beta2.Workload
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
) map[string]*k8sclient.ClusterSnapshot {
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

	results := make(map[string]*k8sclient.ClusterSnapshot, len(targets))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, t := range targets {
		wg.Add(1)
		go func(t capTarget) {
			defer wg.Done()
			var snap *k8sclient.ClusterSnapshot
			if cc := t.mgr.ChamberClient(); cc != nil {
				var err error
				snap, err = cc.CaptureClusterSaturationSnapshotWithError(ctx, evalEpoch, t.isWorker, timeout, nil, nil)
				if err != nil {
					t.mgr.warnf("WARNING: Failed to capture end saturation snapshot for %q: %v\n", t.key, err)
					snap = nil
				} else if snap != nil && snap.CapturedAtEpoch == 0 && evalEpoch != 0 {
					snap.CapturedAtEpoch = evalEpoch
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
