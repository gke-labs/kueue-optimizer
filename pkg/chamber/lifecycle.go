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
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var pkgOutputMu sync.Mutex

func chamberPrintf(w io.Writer, format string, args ...any) {
	if w == nil {
		w = os.Stdout
	}
	pkgOutputMu.Lock()
	defer pkgOutputMu.Unlock()
	_, _ = fmt.Fprintf(w, format, args...)
}

func chamberWarnf(w io.Writer, format string, args ...any) {
	if w == nil {
		w = os.Stderr
	}
	pkgOutputMu.Lock()
	defer pkgOutputMu.Unlock()
	_, _ = fmt.Fprintf(w, format, args...)
}

// ErrDeployCancelled is returned when DeployChamber aborts cooperatively due to context cancellation.
var ErrDeployCancelled = errors.New("chamber deployment cancelled")

// ChamberOptions configures NewChamberManager.
type ChamberOptions struct {
	ChamberNamespace             string
	WorkloadNamespace            string
	APIServerPort                int
	PrometheusPort               *int
	ScrapeInterval               string
	KubeconfigOut                string
	ScopeKubeconfigByNamespace   bool
	RegistryPort                 *int
	RegistryPortSet              bool
	RegistryMemoryLimit          string
	ResourceProfile              string
	APIServerResourceProfile     string
	EtcdResourceProfile          string
	KueueResourceProfile         string
	StrictFeatureGates           bool
	EnablePprof                  bool
	SinglePod                    bool
	KueueImage                   string
	KueueBuildDir                string
	EnableFairSharing            *bool
	FairSharingStrategies        []string
	AdmissionFairSharing         *AdmissionFairSharingConfig
	WaitForPodsReady             *WaitForPodsReadyConfig
	MultiKueueConfig             *MultiKueueConfigSettings
	KueueFeatureGates            map[string]bool
	KueueFeatureGatesRaw         string
	KueueResourcesConfig         map[string]any
	ManageJobsWithoutQueueName   *bool
	ManagedJobsNamespaceSelector map[string]any
	KueueIntegrationsFrameworks  []string
	Extensions                   []*ChamberExtension
	DeployDir                    string
	RootDir                      string
	HostKubeconfigPath           string
	InCluster                    bool
	InClusterPKIDir              string
	InClusterPrometheusURL       string
	HostClient                   *k8sclient.HostClient
	ChamberClient                *k8sclient.ChamberClient
	Out                          io.Writer
	ErrOut                       io.Writer
	DockerRunner                 DockerCmdRunner
}

// ChamberManager manages a kueue-optimizer chamber on the host Kubernetes cluster and its virtual KWOK apiserver.
type ChamberManager struct {
	ChamberNamespace             string
	WorkloadNamespace            string
	APIServerPort                int
	PrometheusPort               int
	RegistryPort                 int
	RegistryMemoryLimit          string
	ResourceProfile              string
	APIServerResourceProfile     string
	EtcdResourceProfile          string
	KueueResourceProfile         string
	StrictFeatureGates           bool
	EnablePprof                  bool
	SinglePod                    bool
	KueueImage                   string
	KueueBuildDir                string
	EnableFairSharing            bool
	FairSharingStrategies        []string
	AdmissionFairSharing         *AdmissionFairSharingConfig
	WaitForPodsReady             *WaitForPodsReadyConfig
	MultiKueueConfig             *MultiKueueConfigSettings
	KueueFeatureGates            map[string]bool
	KueueResourcesConfig         map[string]any
	ManageJobsWithoutQueueName   *bool
	ManagedJobsNamespaceSelector map[string]any
	KueueIntegrationsFrameworks  []string
	Extensions                   []*ChamberExtension
	ScrapeInterval               string
	KubeconfigPath               string
	DeployDir                    string
	RootDir                      string
	HostKubeconfigPath           string
	InCluster                    bool
	InClusterPKIDir              string
	InClusterPrometheusURL       string

	explicitPrometheusPort *int
	explicitRegistryPort   *int
	skipKueueBuild         bool

	// Lock hierarchy: always acquire pfMu before mu when both are needed.
	pfMu                                sync.Mutex
	mu                                  sync.Mutex
	closeGen                            atomic.Uint64
	closeCtx                            context.Context
	closeCancel                         context.CancelFunc
	out                                 io.Writer
	errOut                              io.Writer
	dockerRunner                        DockerCmdRunner
	httpTransport                       *http.Transport
	hostClient                          *k8sclient.HostClient
	chamberClient                       *k8sclient.ChamberClient
	clientKubeconfigDigest              string
	kubeconfigDigest                    string
	watchCache                          *k8sclient.ClusterWatchCache
	apiserverPF                         *k8sclient.ServicePortForward
	promPF                              *k8sclient.ServicePortForward
	promPFPort                          int
	registryPF                          *k8sclient.ServicePortForward
	registryPFPort                      int
	registryPortResolved                bool
	registryPortAdoptAttempted          bool
	resolvedKueueImage                  string
	resolvedExtensionImages             map[string]string
	renderedControllerManagerConfigYAML string
	effectiveWFPRConfig                 *WaitForPodsReadyConfig
	effectiveFeatureGates               map[string]bool
	strippedFeatureGates                []string
	pendingKueueRestart                 bool
	createdNamespaceInThisRun           bool
	standaloneRegistryStaged            bool
	tmpDeployDir                        string
	tmpPKIDir                           string
	pkiSource                           string

	// Test hooks.
	pollInterval            time.Duration
	promBaseURLOverride     string
	registryBaseURLOverride string
	deployChamberHook       func(ctx context.Context, initialNodes []*corev1.Node, setInitialNodes bool) error
	closeAPIServerPFHook    func(pf *k8sclient.ServicePortForward)
}

func hasDeployKustomization(root string) bool {
	if strings.TrimSpace(root) == "" {
		return false
	}
	info, err := os.Stat(filepath.Join(root, "deploy", "base", "kustomization.yaml"))
	return err == nil && !info.IsDir()
}

func isValidDeployDir(deployDir string) bool {
	if strings.TrimSpace(deployDir) == "" {
		return false
	}
	info, err := os.Stat(filepath.Join(deployDir, "base", "kustomization.yaml"))
	return err == nil && !info.IsDir()
}

func walkAncestorsForDeploy(startDir string) (deployDir, rootDir string, ok bool) {
	if strings.TrimSpace(startDir) == "" {
		return "", "", false
	}
	dir := filepath.Clean(startDir)
	for {
		if hasDeployKustomization(dir) {
			return filepath.Join(dir, "deploy"), dir, true
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", "", false
		}
		dir = parent
	}
}

func resolveDeployDirFrom(envRoot, exePath, cwd string) (deployDir, rootDir string, err error) {
	if trimmed := strings.TrimSpace(envRoot); trimmed != "" {
		if !hasDeployKustomization(trimmed) {
			return "", "", fmt.Errorf(
				"KUEUE_OPTIMIZER_ROOT=%q is invalid: missing %s; set KUEUE_OPTIMIZER_ROOT to the kueue-optimizer repository root",
				trimmed, filepath.Join(trimmed, "deploy", "base", "kustomization.yaml"),
			)
		}
		return filepath.Join(trimmed, "deploy"), trimmed, nil
	}
	if strings.TrimSpace(exePath) != "" {
		resolvedExe := exePath
		if eval, evalErr := filepath.EvalSymlinks(exePath); evalErr == nil {
			resolvedExe = eval
		}
		if d, r, ok := walkAncestorsForDeploy(filepath.Dir(resolvedExe)); ok {
			return d, r, nil
		}
	}
	if d, r, ok := walkAncestorsForDeploy(cwd); ok {
		return d, r, nil
	}
	return "", "", errors.New("cannot locate kueue-optimizer deploy/ directory; set KUEUE_OPTIMIZER_ROOT or run from within the repository")
}

// ResolveDeployDirE locates the repository's `deploy/` and root directories in strict order:
//  1. KUEUE_OPTIMIZER_ROOT env var (returns an explicit error if set to an invalid path),
//  2. ancestors of os.Executable() (resolved through filepath.EvalSymlinks),
//  3. ancestors of os.Getwd().
func ResolveDeployDirE() (deployDir, rootDir string, err error) {
	envRoot := os.Getenv("KUEUE_OPTIMIZER_ROOT")
	exePath, _ := os.Executable()
	cwd, _ := os.Getwd()
	return resolveDeployDirFrom(envRoot, exePath, cwd)
}

// ResolveDeployDir locates the repository's `deploy/` directory via ResolveDeployDirE,
// returning ("", "") on error rather than silently fabricating `<cwd>/deploy`.
func ResolveDeployDir() (deployDir, rootDir string) {
	d, r, err := ResolveDeployDirE()
	if err != nil {
		return "", ""
	}
	return d, r
}

// NewChamberManager validates options and initializes a ChamberManager.
func NewChamberManager(opts ChamberOptions) (*ChamberManager, error) {
	chamberNS := opts.ChamberNamespace
	if strings.TrimSpace(chamberNS) == "" {
		chamberNS = schema.DefaultChamberNamespace
	}
	chamberNS, err := schema.ValidateDNSLabel(chamberNS, "chamber namespace")
	if err != nil {
		return nil, err
	}

	workloadNS := opts.WorkloadNamespace
	if strings.TrimSpace(workloadNS) == "" {
		workloadNS = "default"
	}
	workloadNS, err = schema.ValidateDNSLabel(workloadNS, "workload namespace")
	if err != nil {
		return nil, err
	}

	apiPort := opts.APIServerPort
	if apiPort == 0 {
		apiPort = schema.DefaultAPIServerPort
	}
	apiPort, err = schema.ValidateTCPPort(apiPort, "apiserver")
	if err != nil {
		return nil, err
	}
	promPort, err := schema.ComputePrometheusPort(apiPort, opts.PrometheusPort)
	if err != nil {
		return nil, err
	}
	promPort, err = schema.ValidateTCPPort(promPort, "Prometheus")
	if err != nil {
		return nil, err
	}
	regPort, err := schema.ComputeRegistryPort(apiPort, opts.RegistryPort)
	if err != nil {
		return nil, err
	}

	regMemLimit := strings.TrimSpace(opts.RegistryMemoryLimit)
	if regMemLimit == "" {
		regMemLimit = schema.DefaultRegistryMemoryLimit
	}
	profile, err := schema.NormalizeResourceProfile(opts.ResourceProfile)
	if err != nil {
		return nil, err
	}
	apiProfile, err := schema.NormalizeComponentResourceProfile(opts.APIServerResourceProfile, "--apiserver-resource-profile")
	if err != nil {
		return nil, err
	}
	etcdProfile, err := schema.NormalizeComponentResourceProfile(opts.EtcdResourceProfile, "--etcd-resource-profile")
	if err != nil {
		return nil, err
	}
	kueueProfile, err := schema.NormalizeComponentResourceProfile(opts.KueueResourceProfile, "--kueue-resource-profile")
	if err != nil {
		return nil, err
	}

	enableFS := true
	if opts.EnableFairSharing != nil {
		enableFS = *opts.EnableFairSharing
	}
	fsStrats, err := ParseFairSharingStrategies(opts.FairSharingStrategies, "fairSharing.preemptionStrategies")
	if err != nil {
		return nil, err
	}

	fgMap := make(map[string]bool)
	if strings.TrimSpace(opts.KueueFeatureGatesRaw) != "" {
		parsed, fgErr := ParseFeatureGatesArg(opts.KueueFeatureGatesRaw)
		if fgErr != nil {
			return nil, fgErr
		}
		maps.Copy(fgMap, parsed)
	}
	for k, v := range opts.KueueFeatureGates {
		if cleanK := strings.TrimSpace(k); cleanK != "" {
			fgMap[cleanK] = v
		}
	}

	var buildDir string
	if strings.TrimSpace(opts.KueueBuildDir) != "" {
		abs, absErr := filepath.Abs(strings.TrimSpace(opts.KueueBuildDir))
		if absErr != nil {
			return nil, fmt.Errorf("resolve kueue build dir %q: %w", opts.KueueBuildDir, absErr)
		}
		buildDir = abs
	}

	var cleanFws []string
	for _, fw := range opts.KueueIntegrationsFrameworks {
		if s := strings.TrimSpace(fw); s != "" {
			cleanFws = append(cleanFws, s)
		}
	}

	deployDir := strings.TrimSpace(opts.DeployDir)
	rootDir := strings.TrimSpace(opts.RootDir)
	if deployDir == "" {
		if rootDir != "" && hasDeployKustomization(rootDir) {
			deployDir = filepath.Join(rootDir, "deploy")
		} else {
			defDeploy, defRoot, resolveErr := ResolveDeployDirE()
			if resolveErr != nil {
				return nil, resolveErr
			}
			deployDir = defDeploy
			if rootDir == "" {
				rootDir = defRoot
			}
		}
	} else {
		if !isValidDeployDir(deployDir) {
			return nil, fmt.Errorf("invalid deploy directory %q: missing base/kustomization.yaml; set KUEUE_OPTIMIZER_ROOT or pass a valid deploy directory", deployDir)
		}
		if rootDir == "" {
			rootDir = filepath.Dir(deployDir)
		}
	}

	var kcPath string
	inClusterPKIDir := strings.TrimSpace(opts.InClusterPKIDir)
	inClusterPromURL := strings.TrimRight(strings.TrimSpace(opts.InClusterPrometheusURL), "/")
	if opts.InCluster {
		kcPath = strings.TrimSpace(opts.KubeconfigOut)
		if kcPath == "" && inClusterPKIDir != "" {
			kcPath = filepath.Join(inClusterPKIDir, "kubeconfig")
		}
		if kcPath == "" {
			kcPath = ChamberKubeconfigPath
		}
		if inClusterPromURL == "" {
			if opts.SinglePod {
				inClusterPromURL = "http://127.0.0.1:9090"
			} else {
				inClusterPromURL = fmt.Sprintf("http://prometheus.%s.svc:9090", chamberNS)
			}
		}
	} else {
		kcPath = schema.ResolveKubeconfigPath(chamberNS, opts.KubeconfigOut, rootDir, opts.ScopeKubeconfigByNamespace)
	}

	var expProm, expReg *int
	if opts.PrometheusPort != nil {
		v := *opts.PrometheusPort
		expProm = &v
	}
	if opts.RegistryPort != nil {
		v := *opts.RegistryPort
		expReg = &v
	} else if opts.RegistryPortSet {
		v := regPort
		expReg = &v
	}

	mgr := &ChamberManager{
		ChamberNamespace:             chamberNS,
		WorkloadNamespace:            workloadNS,
		APIServerPort:                apiPort,
		PrometheusPort:               promPort,
		RegistryPort:                 regPort,
		RegistryMemoryLimit:          regMemLimit,
		ResourceProfile:              profile,
		APIServerResourceProfile:     apiProfile,
		EtcdResourceProfile:          etcdProfile,
		KueueResourceProfile:         kueueProfile,
		StrictFeatureGates:           opts.StrictFeatureGates,
		EnablePprof:                  opts.EnablePprof,
		SinglePod:                    opts.SinglePod,
		KueueImage:                   strings.TrimSpace(opts.KueueImage),
		KueueBuildDir:                buildDir,
		EnableFairSharing:            enableFS,
		FairSharingStrategies:        fsStrats,
		AdmissionFairSharing:         opts.AdmissionFairSharing,
		WaitForPodsReady:             opts.WaitForPodsReady,
		MultiKueueConfig:             opts.MultiKueueConfig,
		KueueFeatureGates:            fgMap,
		KueueResourcesConfig:         schema.DeepCopyMap(opts.KueueResourcesConfig),
		ManageJobsWithoutQueueName:   opts.ManageJobsWithoutQueueName,
		ManagedJobsNamespaceSelector: schema.DeepCopyMap(opts.ManagedJobsNamespaceSelector),
		KueueIntegrationsFrameworks:  cleanFws,
		Extensions:                   slices.Clone(opts.Extensions),
		ScrapeInterval:               schema.NormalizeScrapeInterval(opts.ScrapeInterval),
		KubeconfigPath:               kcPath,
		DeployDir:                    deployDir,
		RootDir:                      rootDir,
		HostKubeconfigPath:           opts.HostKubeconfigPath,
		InCluster:                    opts.InCluster,
		InClusterPKIDir:              inClusterPKIDir,
		InClusterPrometheusURL:       inClusterPromURL,
		explicitPrometheusPort:       expProm,
		explicitRegistryPort:         expReg,
		out:                          opts.Out,
		errOut:                       opts.ErrOut,
		dockerRunner:                 opts.DockerRunner,
		hostClient:                   opts.HostClient,
		chamberClient:                opts.ChamberClient,
		resolvedExtensionImages:      map[string]string{},
		effectiveFeatureGates:        map[string]bool{},
	}
	if mgr.chamberClient != nil {
		mgr.chamberClient.SetWorkloadNamespace(workloadNS)
	}
	return mgr, nil
}

// StrippedFeatureGates returns a copy of all Kueue feature gates stripped or omitted during
// pre-deploy config rendering or startup crash recovery.
func (m *ChamberManager) StrippedFeatureGates() []string {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.strippedFeatureGates)
}

func (m *ChamberManager) printf(format string, args ...any) {
	chamberPrintf(m.out, format, args...)
}

func (m *ChamberManager) warnf(format string, args ...any) {
	chamberWarnf(m.errOut, format, args...)
}

func (m *ChamberManager) getDockerRunner() DockerCmdRunner {
	m.mu.Lock()
	r := m.dockerRunner
	m.mu.Unlock()
	if r != nil {
		return r
	}
	return defaultDockerCmdRunner
}

// SetWatchCache attaches (or clears when nil) a client-go SharedInformer cache for fast status reads,
// stopping any previously attached cache so background informer goroutines are never leaked.
func (m *ChamberManager) SetWatchCache(wc *k8sclient.ClusterWatchCache) {
	if m == nil {
		return
	}
	m.mu.Lock()
	oldWC := m.watchCache
	m.watchCache = wc
	m.mu.Unlock()
	if oldWC != nil && oldWC != wc {
		oldWC.Stop()
	}
}

// WatchCache returns the currently attached ClusterWatchCache, or nil if none is active.
func (m *ChamberManager) WatchCache() *k8sclient.ClusterWatchCache {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.watchCache
}

// EffectiveRegistryPort returns the current per-chamber registry NodePort in a thread-safe manner.
func (m *ChamberManager) EffectiveRegistryPort() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.RegistryPort
}

func (m *ChamberManager) setRegistryPort(port int, resolved bool) {
	m.mu.Lock()
	m.RegistryPort = port
	m.registryPortResolved = resolved
	m.mu.Unlock()
}

// EffectivePrometheusPort returns the current local Prometheus port in a thread-safe manner.
func (m *ChamberManager) EffectivePrometheusPort() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.PrometheusPort
}

func (m *ChamberManager) setPrometheusPort(port int) {
	m.mu.Lock()
	m.PrometheusPort = port
	m.mu.Unlock()
}

func (m *ChamberManager) effectiveKueueImage() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.KueueImage
}

func (m *ChamberManager) shouldBuildKueueFromSource() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.KueueBuildDir != "" && !m.skipKueueBuild
}

func (m *ChamberManager) setSharedKueueBuildImage(tag string) {
	m.mu.Lock()
	m.KueueImage = tag
	m.skipKueueBuild = true
	m.mu.Unlock()
}

func (m *ChamberManager) ensureDeployDir() (string, error) {
	m.mu.Lock()
	dir := strings.TrimSpace(m.DeployDir)
	m.mu.Unlock()
	if dir == "" {
		resolved, root, err := ResolveDeployDirE()
		if err != nil {
			return "", err
		}
		m.mu.Lock()
		m.DeployDir = resolved
		if m.RootDir == "" {
			m.RootDir = root
		}
		m.mu.Unlock()
		return resolved, nil
	}
	if !isValidDeployDir(dir) {
		return "", fmt.Errorf("invalid deploy directory %q: missing base/kustomization.yaml; set KUEUE_OPTIMIZER_ROOT or pass a valid deploy directory", dir)
	}
	return dir, nil
}

// CreatedNamespaceInThisRun reports true only when this ChamberManager created a previously absent namespace.
func (m *ChamberManager) CreatedNamespaceInThisRun() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.createdNamespaceInThisRun
}

// ExtensionDeploymentNames returns all host Deployment names belonging to loaded ChamberExtensions.
func (m *ChamberManager) ExtensionDeploymentNames() []string {
	var out []string
	for _, ext := range m.Extensions {
		if ext != nil {
			out = append(out, ext.DeploymentNames...)
		}
	}
	return out
}

// HealthComponents maps component/key -> Deployment name monitored during chamber replay health checks.
func (m *ChamberManager) HealthComponents() map[string]string {
	core := schema.ChamberCoreHealthComponents
	if m.SinglePod {
		core = schema.SinglePodChamberCoreHealthComponents
	}
	comps := make(map[string]string, len(core)+len(m.Extensions)+1)
	maps.Copy(comps, core)
	m.mu.Lock()
	hasStandaloneReg := m.standaloneRegistryStaged
	m.mu.Unlock()
	if m.SinglePod && hasStandaloneReg {
		comps["registry"] = "kwok-registry"
	}
	for _, dep := range m.ExtensionDeploymentNames() {
		if _, exists := comps[dep]; !exists {
			comps[dep] = dep
		}
	}
	return comps
}

// withCloseContext derives a context from parent that is immediately canceled if Close()
// runs for startGen (or if closeGen already advanced past startGen), without acquiring pfMu.
func (m *ChamberManager) withCloseContext(parent context.Context, startGen uint64) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	m.mu.Lock()
	if m.closeGen.Load() != startGen {
		m.mu.Unlock()
		cancel()
		return ctx, cancel
	}
	if m.closeCtx == nil || m.closeCtx.Err() != nil {
		m.closeCtx, m.closeCancel = context.WithCancel(context.Background())
	}
	closeCtx := m.closeCtx
	m.mu.Unlock()

	stop := context.AfterFunc(closeCtx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

// Close releases all port-forwards, HTTP keep-alive connections, and temporary directories.
// Ordering is two-phase:
//  1. Immediately detach and close any active ChamberClient + stop SharedInformers before
//     acquiring pfMu so in-flight reconnect callbacks waiting on or holding pfMu unblock promptly.
//  2. Acquire pfMu -> mu (honoring lock hierarchy pfMu before mu) to tear down all port-forwards
//     and also capture/close any ChamberClient, ClusterWatchCache, transport, or temp dirs that
//     a concurrent EnsureKWOKConnection installed while phase 1 waited on pfMu.
func (m *ChamberManager) Close() {
	if m == nil {
		return
	}
	// Bump closeGen and cancel closeCtx under mu (never waiting on pfMu) so any concurrent
	// Ensure*Connection goroutine queued behind pfMu or blocked inside connectPortForwardLocked
	// aborts promptly without stalling Close() or leaking live port-forwards / ChamberClients.
	// Sequential post-outage reconnects starting after Close() observe the new closeGen and
	// lazily allocate a fresh closeCtx.
	m.mu.Lock()
	m.closeGen.Add(1)
	oldCloseCancel := m.closeCancel
	m.closeCtx = nil
	m.closeCancel = nil
	wc := m.watchCache
	m.watchCache = nil
	cc := m.chamberClient
	m.chamberClient = nil
	m.clientKubeconfigDigest = ""
	m.kubeconfigDigest = ""
	m.mu.Unlock()

	if oldCloseCancel != nil {
		oldCloseCancel()
	}
	if cc != nil {
		cc.Close()
	}
	if wc != nil {
		wc.Stop()
	}

	m.pfMu.Lock()
	apiPF, promPF, regPF := m.apiserverPF, m.promPF, m.registryPF
	m.apiserverPF = nil
	m.promPF = nil
	m.promPFPort = 0
	m.registryPF = nil
	m.registryPFPort = 0

	m.mu.Lock()
	wc2 := m.watchCache
	m.watchCache = nil
	cc2 := m.chamberClient
	m.chamberClient = nil
	m.clientKubeconfigDigest = ""
	m.kubeconfigDigest = ""
	tr := m.httpTransport
	m.httpTransport = nil
	tmpDeploy := m.tmpDeployDir
	tmpPKI := m.tmpPKIDir
	m.tmpDeployDir = ""
	m.tmpPKIDir = ""
	m.pkiSource = ""
	m.mu.Unlock()
	m.pfMu.Unlock()

	if cc2 != nil && cc2 != cc {
		cc2.Close()
	}
	if wc2 != nil && wc2 != wc {
		wc2.Stop()
	}
	if apiPF != nil {
		apiPF.Close()
	}
	if promPF != nil {
		promPF.Close()
	}
	if regPF != nil {
		regPF.Close()
	}
	if tr != nil {
		tr.CloseIdleConnections()
	}
	if tmpDeploy != "" {
		_ = os.RemoveAll(tmpDeploy)
	}
	if tmpPKI != "" {
		_ = os.RemoveAll(tmpPKI)
	}
}

// EnsureHostClient lazily initializes and returns the host cluster HostClient.
func (m *ChamberManager) EnsureHostClient() (*k8sclient.HostClient, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.hostClient != nil {
		return m.hostClient, nil
	}
	hc, err := k8sclient.NewHostClient(m.HostKubeconfigPath)
	if err != nil {
		return nil, err
	}
	m.hostClient = hc
	return hc, nil
}

// ChamberClient returns the current virtual KWOK apiserver client, or nil if not connected yet.
func (m *ChamberManager) ChamberClient() *k8sclient.ChamberClient {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.chamberClient
}

// SetChamberClient injects a virtual KWOK apiserver client (used by tests and custom harnesses).
func (m *ChamberManager) SetChamberClient(cc *k8sclient.ChamberClient) {
	if m == nil {
		return
	}
	m.mu.Lock()
	var oldWC *k8sclient.ClusterWatchCache
	if m.chamberClient != cc {
		oldWC = m.watchCache
		m.watchCache = nil
		m.clientKubeconfigDigest = ""
	}
	m.chamberClient = cc
	m.mu.Unlock()
	if oldWC != nil {
		oldWC.Stop()
	}
}

// InspectChamberNamespace fetches the target host Namespace and verifies the chamber ownership label.
// Returns (nil, nil) if the Namespace does not exist.
func (m *ChamberManager) InspectChamberNamespace(ctx context.Context, action, refusePrefix string) (*corev1.Namespace, error) {
	host, err := m.EnsureHostClient()
	if err != nil {
		return nil, err
	}
	nsObj, err := host.InspectNamespace(ctx, m.ChamberNamespace)
	if err != nil {
		return nil, fmt.Errorf("failed to inspect namespace %q %s: %w", m.ChamberNamespace, action, err)
	}
	if nsObj == nil {
		return nil, nil
	}
	if nsObj.Labels[schema.ChamberNamespaceLabelKey] != schema.ChamberNamespaceLabelValue {
		return nil, fmt.Errorf(
			"%s %q: missing chamber ownership label ('%s=%s')",
			refusePrefix, m.ChamberNamespace, schema.ChamberNamespaceLabelKey, schema.ChamberNamespaceLabelValue,
		)
	}
	return nsObj, nil
}

// EnsureNamespaceSafeForApply verifies target host namespace ownership before SSA apply.
// Returns (true, nil) if namespace already exists with ownership label, (false, nil) if absent.
func (m *ChamberManager) EnsureNamespaceSafeForApply(ctx context.Context, recordCreation bool) (bool, error) {
	nsObj, err := m.InspectChamberNamespace(ctx, "before apply", "refusing to deploy chamber into existing namespace")
	if err != nil {
		return false, err
	}
	if nsObj == nil {
		if recordCreation {
			m.mu.Lock()
			m.createdNamespaceInThisRun = true
			m.mu.Unlock()
		}
		return false, nil
	}
	return true, nil
}

func (m *ChamberManager) ensureTempDir(slot *string, prefix, label string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if *slot != "" {
		if _, err := os.Stat(*slot); err == nil {
			return *slot, nil
		}
	}
	dir, err := os.MkdirTemp("", prefix)
	if err != nil {
		return "", fmt.Errorf("create temp %s dir: %w", label, err)
	}
	*slot = dir
	return dir, nil
}

// EnsurePKI obtains chamber PKI from host Secret/kwok-pki or generates ad-hoc pure-Go PKI.
func (m *ChamberManager) EnsurePKI(ctx context.Context, preferCluster, allowAdhocFallback bool) (string, error) {
	if strings.TrimSpace(m.InClusterPKIDir) != "" {
		return m.InClusterPKIDir, nil
	}
	pkiDir, err := m.ensureTempDir(&m.tmpPKIDir, "kueue-optimizer-pki-", "PKI")
	if err != nil {
		return "", err
	}

	var host *k8sclient.HostClient
	if preferCluster && !allPKIFilesCached(pkiDir) {
		host, err = m.EnsureHostClient()
		if err != nil {
			return "", err
		}
	}
	extraSANs, err := CollectExtensionPKISANs(m.Extensions, m.ChamberNamespace)
	if err != nil {
		return "", err
	}
	dir, source, err := EnsurePKIDir(ctx, host, m.ChamberNamespace, pkiDir, preferCluster, allowAdhocFallback, extraSANs)
	if err != nil {
		return "", err
	}
	m.mu.Lock()
	if m.pkiSource == "" {
		m.pkiSource = source
	}
	m.mu.Unlock()
	return dir, nil
}

// CleanupChamber closes handles, verifies namespace ownership, deletes the host namespace,
// and removes the local chamber kubeconfig file.
func (m *ChamberManager) CleanupChamber(ctx context.Context) error {
	m.printf("==> Cleaning up chamber in host cluster namespace '%s'...\n", m.ChamberNamespace)
	m.Close()

	removeKubeconfig := func() {
		if m.KubeconfigPath != "" {
			if err := os.Remove(m.KubeconfigPath); err == nil {
				m.printf("    Removed %s\n", m.KubeconfigPath)
			}
		}
	}
	resetRegistryPort := func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.registryPortResolved = false
		m.registryPortAdoptAttempted = false
		if m.explicitRegistryPort != nil {
			m.RegistryPort = *m.explicitRegistryPort
		} else if defPort, pErr := schema.ComputeRegistryPort(m.APIServerPort, nil); pErr == nil {
			m.RegistryPort = defPort
		}
	}

	nsObj, err := m.InspectChamberNamespace(ctx, "before cleanup", "refusing to delete namespace")
	if err != nil {
		return err
	}
	if nsObj == nil {
		resetRegistryPort()
		removeKubeconfig()
		m.printf("==> Chamber namespace '%s' does not exist; cleanup complete.\n", m.ChamberNamespace)
		return nil
	}

	host, err := m.EnsureHostClient()
	if err != nil {
		return err
	}
	if err := host.DeleteNamespace(ctx, m.ChamberNamespace); err != nil {
		return fmt.Errorf("failed to delete chamber namespace %q: %w", m.ChamberNamespace, err)
	}
	resetRegistryPort()
	removeKubeconfig()
	m.printf("==> Chamber '%s' cleanup complete.\n", m.ChamberNamespace)
	return nil
}
