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
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// OrderedWorkerHandle pairs a WorkerChamberSpec with its runtime ChamberManager.
type OrderedWorkerHandle struct {
	Spec    WorkerChamberSpec
	Manager *ChamberManager
}

// MultiKueueFederation holds runtime ChamberManager handles for 1 manager and N workers.
type MultiKueueFederation struct {
	Topology *MultiKueueTopology
	Manager  *ChamberManager
	Workers  map[string]*ChamberManager
}

// OrderedWorkers returns worker specs and managers in topology declaration order.
func (f *MultiKueueFederation) OrderedWorkers() []OrderedWorkerHandle {
	out := make([]OrderedWorkerHandle, 0, len(f.Topology.Workers))
	for _, w := range f.Topology.Workers {
		out = append(out, OrderedWorkerHandle{Spec: w, Manager: f.Workers[w.ClusterName]})
	}
	return out
}

// AllManagers returns [manager, worker-1, ..., worker-N].
func (f *MultiKueueFederation) AllManagers() []*ChamberManager {
	out := make([]*ChamberManager, 0, 1+len(f.Topology.Workers))
	if f.Manager != nil {
		out = append(out, f.Manager)
	}
	for _, w := range f.Topology.Workers {
		if wm := f.Workers[w.ClusterName]; wm != nil {
			out = append(out, wm)
		}
	}
	return out
}

// Close closes every ChamberManager in the federation.
func (f *MultiKueueFederation) Close() {
	for _, mgr := range f.AllManagers() {
		mgr.Close()
	}
}

// CleanupChambers tears down federation chambers concurrently and closes all handles.
func (f *MultiKueueFederation) CleanupChambers(ctx context.Context, onlyCreated bool, maxWorkers int) []string {
	defer f.Close()
	var targets []*ChamberManager
	for _, mgr := range f.AllManagers() {
		if !onlyCreated || mgr.CreatedNamespaceInThisRun() {
			targets = append(targets, mgr)
		}
	}
	return CleanupChamberTargets(ctx, targets, maxWorkers)
}

// CleanupChamberTargets tears down targets concurrently, closing every handle even on failure.
func CleanupChamberTargets(ctx context.Context, targets []*ChamberManager, maxWorkers int) []string {
	if len(targets) == 0 {
		return nil
	}
	defer func() {
		for _, m := range targets {
			m.Close()
		}
	}()
	poolSize := min(len(targets), maxFederationPoolWorkers)
	if maxWorkers > 0 && maxWorkers < poolSize {
		poolSize = maxWorkers
	}
	if poolSize < 1 {
		poolSize = 1
	}

	ch := make(chan *ChamberManager, len(targets))
	for _, t := range targets {
		ch <- t
	}
	close(ch)

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []string
	)
	wg.Add(poolSize)
	for range poolSize {
		go func() {
			defer wg.Done()
			for m := range ch {
				if err := m.CleanupChamber(ctx); err != nil {
					mu.Lock()
					errs = append(errs, fmt.Sprintf("%s: %v", m.ChamberNamespace, err))
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	sort.Strings(errs)
	return errs
}

// CreateMultiKueueFederationOptions configures CreateMultiKueueFederation.
type CreateMultiKueueFederationOptions struct {
	ScrapeInterval              string
	RegistryMemoryLimit         string
	ResourceProfile             string
	KueueImage                  string
	KueueBuildDir               string
	ManagerKueueImage           string
	WorkerKueueImage            string
	EnableFairSharing           *bool
	FairSharingStrategies       []string
	KueueFeatureGates           map[string]bool
	KueueFeatureGatesRaw        string
	KueueIntegrationsFrameworks []string
	DeployDir                   string
	RootDir                     string
	HostKubeconfigPath          string
	ManagerOverrides            func(*ChamberOptions)
	WorkerOverrides             map[string]func(*ChamberOptions)
}

// CreateMultiKueueFederation instantiates ChamberManager handles for manager and all workers.
func CreateMultiKueueFederation(topology *MultiKueueTopology, opts CreateMultiKueueFederationOptions) (*MultiKueueFederation, error) {
	knownWorkers := make(map[string]bool, len(topology.Workers))
	for _, w := range topology.Workers {
		knownWorkers[w.ClusterName] = true
	}
	var unknown []string
	for k := range opts.WorkerOverrides {
		if !knownWorkers[k] {
			unknown = append(unknown, k)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return nil, fmt.Errorf("unknown worker cluster name(s) in WorkerOverrides: %v", unknown)
	}

	cleanSharedImg := strings.TrimSpace(opts.KueueImage)
	cleanMgrImg := strings.TrimSpace(opts.ManagerKueueImage)
	cleanWrkImg := strings.TrimSpace(opts.WorkerKueueImage)
	cleanBuildDir := strings.TrimSpace(opts.KueueBuildDir)

	var mgrImg, mgrBuildDir, wrkImg, wrkBuildDir string
	if cleanBuildDir != "" {
		mgrImg = cleanMgrImg
		if cleanMgrImg == "" {
			mgrBuildDir = cleanBuildDir
		}
		wrkImg = cleanWrkImg
		if cleanWrkImg == "" {
			wrkBuildDir = cleanBuildDir
		}
	} else {
		mgrImg = cleanMgrImg
		if mgrImg == "" {
			mgrImg = cleanSharedImg
		}
		wrkImg = cleanWrkImg
		if wrkImg == "" {
			wrkImg = cleanSharedImg
		}
	}

	frameworks := opts.KueueIntegrationsFrameworks
	if frameworks == nil {
		frameworks = slices.Clone(schema.ChamberInstalledIntegrationFrameworks)
	}

	buildChamber := func(ns string, apiPort, promPort, regPort int, img, bdir string, ovr func(*ChamberOptions)) (*ChamberManager, error) {
		pPort := promPort
		rPort := regPort
		co := ChamberOptions{
			ChamberNamespace:            ns,
			WorkloadNamespace:           topology.WorkloadNamespace,
			APIServerPort:               apiPort,
			PrometheusPort:              &pPort,
			ScrapeInterval:              opts.ScrapeInterval,
			ScopeKubeconfigByNamespace:  true,
			RegistryPort:                &rPort,
			RegistryMemoryLimit:         opts.RegistryMemoryLimit,
			ResourceProfile:             opts.ResourceProfile,
			KueueImage:                  img,
			KueueBuildDir:               bdir,
			EnableFairSharing:           opts.EnableFairSharing,
			FairSharingStrategies:       opts.FairSharingStrategies,
			KueueFeatureGates:           opts.KueueFeatureGates,
			KueueFeatureGatesRaw:        opts.KueueFeatureGatesRaw,
			KueueIntegrationsFrameworks: frameworks,
			DeployDir:                   opts.DeployDir,
			RootDir:                     opts.RootDir,
			HostKubeconfigPath:          opts.HostKubeconfigPath,
		}
		regWasSet := false
		if ovr != nil {
			origReg := co.RegistryPort
			origImg := co.KueueImage
			origDir := co.KueueBuildDir
			ovr(&co)
			if co.RegistryPort != origReg {
				regWasSet = true
			}
			if co.KueueImage != origImg && co.KueueBuildDir == origDir && strings.TrimSpace(co.KueueImage) != "" {
				co.KueueBuildDir = ""
			} else if co.KueueBuildDir != origDir && co.KueueImage == origImg && strings.TrimSpace(co.KueueBuildDir) != "" {
				co.KueueImage = ""
			}
		}
		mgr, err := NewChamberManager(co)
		if err != nil {
			return nil, err
		}
		if !topology.RegistryPortExplicit && !regWasSet {
			mgr.explicitRegistryPort = nil
		}
		return mgr, nil
	}

	var created []*ChamberManager
	rollback := func() {
		for _, c := range created {
			c.Close()
		}
	}

	manager, err := buildChamber(
		topology.ManagerNamespace, topology.ManagerAPIServerPort, topology.ManagerPrometheusPort,
		topology.ManagerRegistryPort, mgrImg, mgrBuildDir, opts.ManagerOverrides,
	)
	if err != nil {
		rollback()
		return nil, err
	}
	created = append(created, manager)

	workers := make(map[string]*ChamberManager, len(topology.Workers))
	for _, ws := range topology.Workers {
		var ovr func(*ChamberOptions)
		if opts.WorkerOverrides != nil {
			ovr = opts.WorkerOverrides[ws.ClusterName]
		}
		wm, err := buildChamber(ws.ChamberNamespace, ws.APIServerPort, ws.PrometheusPort, ws.RegistryPort, wrkImg, wrkBuildDir, ovr)
		if err != nil {
			rollback()
			return nil, err
		}
		created = append(created, wm)
		workers[ws.ClusterName] = wm
	}

	return &MultiKueueFederation{
		Topology: topology,
		Manager:  manager,
		Workers:  workers,
	}, nil
}

// AssignFreeRegistryPorts performs a single cluster-wide Service scan across all 1+N chambers
// to allocate collision-free NodePorts before parallel deployment.
func AssignFreeRegistryPorts(ctx context.Context, federation *MultiKueueFederation) error {
	allMgrs := federation.AllManagers()
	if len(allMgrs) == 0 {
		return nil
	}
	host, err := allMgrs[0].EnsureHostClient()
	if err != nil {
		return nil
	}
	svcList, err := host.ListAllServices(ctx)
	if err != nil {
		return nil
	}

	allNS := make(map[string]bool, len(allMgrs))
	for _, m := range allMgrs {
		allNS[m.ChamberNamespace] = true
	}

	occupiedPorts := map[int]string{}
	ownPorts := map[string]int{}
	for _, svc := range svcList.Items {
		for _, p := range svc.Spec.Ports {
			if p.NodePort <= 0 {
				continue
			}
			np := int(p.NodePort)
			if allNS[svc.Namespace] && svc.Name == "kwok-registry" {
				ownPorts[svc.Namespace] = np
			} else {
				occupiedPorts[np] = fmt.Sprintf("%s/%s", svc.Namespace, svc.Name)
			}
		}
	}

	const span = schema.NodePortMax - schema.NodePortMin + 1
	reserved := map[int]bool{}
	for p := range occupiedPorts {
		reserved[p] = true
	}
	for _, p := range ownPorts {
		reserved[p] = true
	}

	for _, mgr := range allMgrs {
		var chosen int
		if existing, ok := ownPorts[mgr.ChamberNamespace]; ok {
			chosen = existing
		} else {
			cand := mgr.RegistryPort
			if reserved[cand] {
				if mgr.explicitRegistryPort != nil {
					holder := occupiedPorts[cand]
					if holder == "" {
						holder = "another federation chamber"
					}
					return fmt.Errorf("requested registry NodePort %d for chamber %q is already in use by %q", cand, mgr.ChamberNamespace, holder)
				}
				chosen = -1
				for offset := 1; offset < span; offset++ {
					probe := schema.NodePortMin + ((cand - schema.NodePortMin + offset) % span)
					if !reserved[probe] {
						chosen = probe
						break
					}
				}
				if chosen < 0 {
					return fmt.Errorf("no free Kubernetes NodePort available in %d..%d for chamber %q", schema.NodePortMin, schema.NodePortMax, mgr.ChamberNamespace)
				}
			} else {
				chosen = cand
			}
			reserved[chosen] = true
		}
		mgr.mu.Lock()
		mgr.RegistryPort = chosen
		mgr.registryPortResolved = true
		mgr.mu.Unlock()
	}
	return nil
}

// EnsureSharedKueueBuildTag builds a shared local Kueue image once when >1 chamber shares KueueBuildDir.
func EnsureSharedKueueBuildTag(ctx context.Context, federation *MultiKueueFederation) ([]string, error) {
	byDir := map[string][]*ChamberManager{}
	var dirOrder []string
	for _, m := range federation.AllManagers() {
		if m.KueueBuildDir != "" && m.KueueImage == "" {
			if _, exists := byDir[m.KueueBuildDir]; !exists {
				dirOrder = append(dirOrder, m.KueueBuildDir)
			}
			byDir[m.KueueBuildDir] = append(byDir[m.KueueBuildDir], m)
		}
	}
	var sharedDirs []string
	for _, d := range dirOrder {
		if len(byDir[d]) > 1 {
			sharedDirs = append(sharedDirs, d)
		}
	}
	if len(sharedDirs) == 0 {
		return nil, nil
	}

	var builtTags []string
	for idx, srcDir := range sharedDirs {
		mgrs := byDir[srcDir]
		suffix := ""
		if len(sharedDirs) > 1 {
			suffix = fmt.Sprintf("-%d", idx)
		}
		localTag := fmt.Sprintf("kueue-optimizer-multikueue-local:%s%s", federation.Topology.ManagerNamespace, suffix)
		if _, err := BuildSharedKueueLocalImage(ctx, srcDir, localTag, fmt.Sprintf("for %d chambers", len(mgrs))); err != nil {
			RemoveLocalDockerTags(context.Background(), builtTags)
			return nil, err
		}
		builtTags = append(builtTags, localTag)
		for _, m := range mgrs {
			m.KueueImage = localTag
			m.skipKueueBuild = true
		}
	}
	return builtTags, nil
}

// DeployFederationOptions configures DeployMultiKueueFederation.
type DeployFederationOptions struct {
	WorkerInitialNodes map[string][]map[string]any
	MaxWorkers         int
}

// DeployMultiKueueFederation pre-checks namespaces, builds any shared Kueue image, assigns free
// registry NodePorts, and deploys manager + workers in parallel with cooperative cancellation.
func DeployMultiKueueFederation(ctx context.Context, federation *MultiKueueFederation, opts DeployFederationOptions) ([]string, error) {
	for _, mgr := range federation.AllManagers() {
		if _, err := mgr.EnsureNamespaceSafeForApply(ctx, false); err != nil {
			return nil, err
		}
	}
	builtTags, err := EnsureSharedKueueBuildTag(ctx, federation)
	if err != nil {
		return nil, err
	}
	if err := AssignFreeRegistryPorts(ctx, federation); err != nil {
		RemoveLocalDockerTags(context.Background(), builtTags)
		return nil, err
	}

	type deployTarget struct {
		mgr             *ChamberManager
		initialNodes    []map[string]any
		setInitialNodes bool
	}
	targets := []deployTarget{{mgr: federation.Manager, initialNodes: []map[string]any{}, setInitialNodes: true}}
	for _, ow := range federation.OrderedWorkers() {
		nodes, hasNodes := opts.WorkerInitialNodes[ow.Spec.ClusterName]
		targets = append(targets, deployTarget{mgr: ow.Manager, initialNodes: nodes, setInitialNodes: hasNodes})
	}

	poolSize := min(len(targets), maxFederationPoolWorkers)
	if opts.MaxWorkers > 0 && opts.MaxWorkers < poolSize {
		poolSize = opts.MaxWorkers
	}
	if poolSize < 1 {
		poolSize = 1
	}

	deployCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch := make(chan deployTarget, len(targets))
	for _, t := range targets {
		ch <- t
	}
	close(ch)

	type deployErr struct {
		ns  string
		err error
	}
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		errList []deployErr
	)
	wg.Add(poolSize)
	for range poolSize {
		go func() {
			defer wg.Done()
			for t := range ch {
				if deployCtx.Err() != nil {
					return
				}
				if dErr := t.mgr.DeployChamber(deployCtx, t.initialNodes, t.setInitialNodes); dErr != nil && !errors.Is(dErr, ErrDeployCancelled) {
					mu.Lock()
					errList = append(errList, deployErr{ns: t.mgr.ChamberNamespace, err: dErr})
					mu.Unlock()
					cancel()
				}
			}
		}()
	}
	wg.Wait()

	if len(errList) == 1 {
		return builtTags, errList[0].err
	}
	if len(errList) > 1 {
		details := make([]string, len(errList))
		for i, de := range errList {
			details[i] = fmt.Sprintf("%s: %v", de.ns, de.err)
		}
		return builtTags, fmt.Errorf("MultiKueue chamber deployment failed across %d chambers (%s)", len(errList), strings.Join(details, "; "))
	}
	return builtTags, nil
}
