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
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"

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

func clampFederationWorkers(n, maxWorkers int) int {
	poolSize := min(n, maxFederationPoolWorkers)
	if maxWorkers > 0 && maxWorkers < poolSize {
		poolSize = maxWorkers
	}
	return max(1, poolSize)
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
	var (
		mu   sync.Mutex
		errs []string
	)
	_ = schema.RunBounded(context.Background(), targets, clampFederationWorkers(len(targets), maxWorkers), func(_ context.Context, m *ChamberManager) error {
		if err := m.CleanupChamber(ctx); err != nil {
			mu.Lock()
			errs = append(errs, fmt.Sprintf("%s: %v", m.ChamberNamespace, err))
			mu.Unlock()
		}
		return nil
	})
	slices.Sort(errs)
	return errs
}

// CreateMultiKueueFederationOptions configures CreateMultiKueueFederation.
type CreateMultiKueueFederationOptions struct {
	ScrapeInterval              string
	RegistryMemoryLimit         string
	ResourceProfile             string
	APIServerResourceProfile    string
	EtcdResourceProfile         string
	KueueResourceProfile        string
	StrictFeatureGates          bool
	EnablePprof                 bool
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
		slices.Sort(unknown)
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
			APIServerResourceProfile:    opts.APIServerResourceProfile,
			EtcdResourceProfile:         opts.EtcdResourceProfile,
			KueueResourceProfile:        opts.KueueResourceProfile,
			StrictFeatureGates:          opts.StrictFeatureGates,
			EnablePprof:                 opts.EnablePprof,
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
			origRegVal := 0
			if origReg != nil {
				origRegVal = *origReg
			}
			origImg := co.KueueImage
			origDir := co.KueueBuildDir
			ovr(&co)
			if co.RegistryPortSet || co.RegistryPort != origReg || (co.RegistryPort != nil && *co.RegistryPort != origRegVal) {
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
	if err := ctx.Err(); err != nil {
		return err
	}
	allMgrs := federation.AllManagers()
	if len(allMgrs) == 0 {
		return nil
	}
	hasExplicit := false
	for _, m := range allMgrs {
		if m.explicitRegistryPort != nil {
			hasExplicit = true
			break
		}
	}
	host, err := allMgrs[0].EnsureHostClient()
	if err != nil {
		if hasExplicit {
			return fmt.Errorf("cannot verify explicit registry NodePort(s): failed to initialize host client: %w", err)
		}
		allMgrs[0].warnf("WARNING: Could not initialize host client to check federation NodePort collisions (keeping derived registry ports): %v\n", err)
		return nil
	}
	listCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	svcList, err := host.ListAllServices(listCtx)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if hasExplicit {
			return fmt.Errorf("cannot verify explicit registry NodePort(s): failed to list host cluster Services: %w", err)
		}
		allMgrs[0].warnf("WARNING: Could not list host cluster Services to check federation NodePort collisions (keeping derived registry ports): %v\n", err)
		return nil
	}
	return assignRegistryPortsFromServices(svcList, allMgrs, false)
}

// EnsureSharedKueueBuildTag builds a shared local Kueue image once when >1 chamber shares KueueBuildDir.
func EnsureSharedKueueBuildTag(ctx context.Context, federation *MultiKueueFederation) ([]string, error) {
	byDir := map[string][]*ChamberManager{}
	var dirOrder []string
	for _, m := range federation.AllManagers() {
		if m.KueueBuildDir != "" && m.effectiveKueueImage() == "" {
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

	var runner DockerCmdRunner
	if federation.Manager != nil {
		runner = federation.Manager.getDockerRunner()
	}
	var builtTags []string
	for idx, srcDir := range sharedDirs {
		mgrs := byDir[srcDir]
		suffix := ""
		if len(sharedDirs) > 1 {
			suffix = fmt.Sprintf("-%d", idx)
		}
		localTag := fmt.Sprintf("kueue-optimizer-multikueue-local:%s%s", federation.Topology.ManagerNamespace, suffix)
		var out io.Writer
		if federation.Manager != nil {
			out = federation.Manager.out
		}
		if _, err := buildSharedKueueLocalImageWithRunner(ctx, runner, out, srcDir, localTag, fmt.Sprintf("for %d chambers", len(mgrs))); err != nil {
			if len(builtTags) > 0 {
				rmCtx, rmCancel := context.WithTimeout(context.Background(), 30*time.Second)
				removeLocalDockerTagsWithRunner(rmCtx, runner, builtTags)
				rmCancel()
			}
			return nil, err
		}
		builtTags = append(builtTags, localTag)
		for _, m := range mgrs {
			m.setSharedKueueBuildImage(localTag)
		}
	}
	return builtTags, nil
}

// DeployFederationOptions configures DeployMultiKueueFederation.
type DeployFederationOptions struct {
	WorkerInitialNodes map[string][]*corev1.Node
	MaxWorkers         int
}

// FederationDeployResult describes temporary build artifacts produced by DeployMultiKueueFederation.
// Callers should defer result.Cleanup() to remove temporary local Docker tags once chambers are torn down.
type FederationDeployResult struct {
	BuiltTags    []string
	dockerRunner DockerCmdRunner
}

// Cleanup removes any temporary local Docker tags built for the federation using
// a fresh 30s background timeout independent of any cancelled caller context.
func (r *FederationDeployResult) Cleanup() {
	if r == nil || len(r.BuiltTags) == 0 {
		return
	}
	rmCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	removeLocalDockerTagsWithRunner(rmCtx, r.dockerRunner, r.BuiltTags)
}

// DeployMultiKueueFederation pre-checks namespaces, builds any shared Kueue image, assigns free
// registry NodePorts, and deploys manager + workers in parallel with cooperative cancellation.
func DeployMultiKueueFederation(ctx context.Context, federation *MultiKueueFederation, opts DeployFederationOptions) (*FederationDeployResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrDeployCancelled, err)
	}
	for _, mgr := range federation.AllManagers() {
		if _, err := mgr.EnsureNamespaceSafeForApply(ctx, false); err != nil {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("%w: %w", ErrDeployCancelled, ctx.Err())
			}
			return nil, err
		}
	}
	var runner DockerCmdRunner
	if federation.Manager != nil {
		runner = federation.Manager.getDockerRunner()
	}
	builtTags, err := EnsureSharedKueueBuildTag(ctx, federation)
	if err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%w: %w", ErrDeployCancelled, ctx.Err())
		}
		return nil, err
	}
	res := &FederationDeployResult{
		BuiltTags:    builtTags,
		dockerRunner: runner,
	}
	if err := AssignFreeRegistryPorts(ctx, federation); err != nil {
		res.Cleanup()
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%w: %w", ErrDeployCancelled, ctx.Err())
		}
		return nil, err
	}

	type deployTarget struct {
		mgr             *ChamberManager
		initialNodes    []*corev1.Node
		setInitialNodes bool
	}
	targets := []deployTarget{{mgr: federation.Manager, initialNodes: []*corev1.Node{}, setInitialNodes: true}}
	for _, ow := range federation.OrderedWorkers() {
		nodes, hasNodes := opts.WorkerInitialNodes[ow.Spec.ClusterName]
		targets = append(targets, deployTarget{mgr: ow.Manager, initialNodes: nodes, setInitialNodes: hasNodes})
	}

	deployCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	type deployErr struct {
		ns  string
		err error
	}
	var (
		mu          sync.Mutex
		errList     []deployErr
		siblingStop bool
	)
	_ = schema.RunBounded(deployCtx, targets, clampFederationWorkers(len(targets), opts.MaxWorkers), func(dCtx context.Context, t deployTarget) error {
		var dErr error
		if t.mgr.deployChamberHook != nil {
			dErr = t.mgr.deployChamberHook(dCtx, t.initialNodes, t.setInitialNodes)
		} else {
			dErr = t.mgr.DeployChamber(dCtx, t.initialNodes, t.setInitialNodes)
		}
		if dErr == nil {
			return nil
		}
		mu.Lock()
		isSecondaryCancel := siblingStop && (errors.Is(dErr, ErrDeployCancelled) || errors.Is(dErr, context.Canceled))
		if isSecondaryCancel {
			mu.Unlock()
			return nil
		}
		if ctx.Err() != nil && (errors.Is(dErr, ErrDeployCancelled) || errors.Is(dErr, context.Canceled) || errors.Is(dErr, context.DeadlineExceeded)) {
			mu.Unlock()
			return nil
		}
		errList = append(errList, deployErr{ns: t.mgr.ChamberNamespace, err: dErr})
		siblingStop = true
		mu.Unlock()
		cancel()
		return nil
	})

	if len(errList) == 1 {
		return res, errList[0].err
	}
	if len(errList) > 1 {
		details := make([]string, len(errList))
		for i, de := range errList {
			details[i] = fmt.Sprintf("%s: %v", de.ns, de.err)
		}
		return res, fmt.Errorf("MultiKueue chamber deployment failed across %d chambers (%s)", len(errList), strings.Join(details, "; "))
	}
	if err := ctx.Err(); err != nil {
		return res, fmt.Errorf("%w: %w", ErrDeployCancelled, err)
	}
	return res, nil
}
