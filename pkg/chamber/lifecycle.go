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
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// ErrDeployCancelled is returned when DeployChamber aborts cooperatively due to context cancellation.
var ErrDeployCancelled = errors.New("chamber deployment cancelled")

// ChamberOptions configures NewChamberManager.
type ChamberOptions struct {
	ChamberNamespace            string
	WorkloadNamespace           string
	APIServerPort               int
	PrometheusPort              *int
	ScrapeInterval              string
	KubeconfigOut               string
	ScopeKubeconfigByNamespace  bool
	RegistryPort                *int
	RegistryMemoryLimit         string
	ResourceProfile             string
	KueueImage                  string
	KueueBuildDir               string
	EnableFairSharing           *bool
	FairSharingStrategies       []string
	AdmissionFairSharing        *AdmissionFairSharingConfig
	WaitForPodsReady            *WaitForPodsReadyConfig
	MultiKueueConfig            *MultiKueueConfigSettings
	KueueFeatureGates           map[string]bool
	KueueFeatureGatesRaw        string
	KueueResourcesConfig        map[string]any
	ManageJobsWithoutQueueName  *bool
	KueueIntegrationsFrameworks []string
	Extensions                  []*ChamberExtension
	DeployDir                   string
	RootDir                     string
	HostKubeconfigPath          string
	HostClient                  *k8sclient.HostClient
	ChamberClient               *k8sclient.ChamberClient
}

// ChamberManager manages a kueue-optimizer chamber on the host Kubernetes cluster and its virtual KWOK apiserver.
type ChamberManager struct {
	ChamberNamespace            string
	WorkloadNamespace           string
	APIServerPort               int
	PrometheusPort              int
	RegistryPort                int
	RegistryMemoryLimit         string
	ResourceProfile             string
	KueueImage                  string
	KueueBuildDir               string
	EnableFairSharing           bool
	FairSharingStrategies       []string
	AdmissionFairSharing        *AdmissionFairSharingConfig
	WaitForPodsReady            *WaitForPodsReadyConfig
	MultiKueueConfig            *MultiKueueConfigSettings
	KueueFeatureGates           map[string]bool
	KueueResourcesConfig        map[string]any
	ManageJobsWithoutQueueName  *bool
	KueueIntegrationsFrameworks []string
	Extensions                  []*ChamberExtension
	ScrapeInterval              string
	KubeconfigPath              string
	DeployDir                   string
	RootDir                     string
	HostKubeconfigPath          string

	explicitPrometheusPort *int
	explicitRegistryPort   *int
	skipKueueBuild         bool

	mu                                  sync.Mutex
	pfMu                                sync.Mutex
	hostClient                          *k8sclient.HostClient
	chamberClient                       *k8sclient.ChamberClient
	apiserverPF                         *k8sclient.ServicePortForward
	promPF                              *k8sclient.ServicePortForward
	promPFPort                          int
	registryPF                          *k8sclient.ServicePortForward
	registryPFPort                      int
	registryPortResolved                bool
	resolvedKueueImage                  string
	resolvedExtensionImages             map[string]string
	renderedControllerManagerConfigYAML string
	effectiveWFPRConfig                 *WaitForPodsReadyConfig
	effectiveFeatureGates               map[string]bool
	createdNamespaceInThisRun           bool
	tmpDeployDir                        string
	tmpPKIDir                           string
	pkiSource                           string

	// Test hooks.
	pollInterval            time.Duration
	promBaseURLOverride     string
	registryBaseURLOverride string
}

// ResolveDeployDir locates the repository's `deploy/` directory by checking KUEUE_OPTIMIZER_ROOT
// and walking parent directories from cwd for `deploy/base/kustomization.yaml`.
func ResolveDeployDir() (deployDir, rootDir string) {
	if envRoot := strings.TrimSpace(os.Getenv("KUEUE_OPTIMIZER_ROOT")); envRoot != "" {
		cand := filepath.Join(envRoot, "deploy")
		if _, err := os.Stat(filepath.Join(cand, "base", "kustomization.yaml")); err == nil {
			return cand, envRoot
		}
	}
	cwd, err := os.Getwd()
	if err != nil {
		return "deploy", "."
	}
	dir := cwd
	for {
		cand := filepath.Join(dir, "deploy")
		if _, err := os.Stat(filepath.Join(cand, "base", "kustomization.yaml")); err == nil {
			return cand, dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return filepath.Join(cwd, "deploy"), cwd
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
	promPort, err := schema.ComputePrometheusPort(apiPort, opts.PrometheusPort)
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
	if deployDir == "" || rootDir == "" {
		defDeploy, defRoot := ResolveDeployDir()
		if deployDir == "" {
			deployDir = defDeploy
		}
		if rootDir == "" {
			rootDir = defRoot
		}
	}

	kcPath := schema.ResolveKubeconfigPath(chamberNS, opts.KubeconfigOut, rootDir, opts.ScopeKubeconfigByNamespace)

	var expProm, expReg *int
	if opts.PrometheusPort != nil {
		v := *opts.PrometheusPort
		expProm = &v
	}
	if opts.RegistryPort != nil {
		v := *opts.RegistryPort
		expReg = &v
	}

	mgr := &ChamberManager{
		ChamberNamespace:            chamberNS,
		WorkloadNamespace:           workloadNS,
		APIServerPort:               apiPort,
		PrometheusPort:              promPort,
		RegistryPort:                regPort,
		RegistryMemoryLimit:         regMemLimit,
		ResourceProfile:             profile,
		KueueImage:                  strings.TrimSpace(opts.KueueImage),
		KueueBuildDir:               buildDir,
		EnableFairSharing:           enableFS,
		FairSharingStrategies:       fsStrats,
		AdmissionFairSharing:        opts.AdmissionFairSharing,
		WaitForPodsReady:            opts.WaitForPodsReady,
		MultiKueueConfig:            opts.MultiKueueConfig,
		KueueFeatureGates:           fgMap,
		KueueResourcesConfig:        deepCopyMap(opts.KueueResourcesConfig),
		ManageJobsWithoutQueueName:  opts.ManageJobsWithoutQueueName,
		KueueIntegrationsFrameworks: cleanFws,
		Extensions:                  slices.Clone(opts.Extensions),
		ScrapeInterval:              schema.NormalizeScrapeInterval(opts.ScrapeInterval),
		KubeconfigPath:              kcPath,
		DeployDir:                   deployDir,
		RootDir:                     rootDir,
		HostKubeconfigPath:          opts.HostKubeconfigPath,
		explicitPrometheusPort:      expProm,
		explicitRegistryPort:        expReg,
		hostClient:                  opts.HostClient,
		chamberClient:               opts.ChamberClient,
		resolvedExtensionImages:     map[string]string{},
		effectiveFeatureGates:       map[string]bool{},
	}
	if mgr.chamberClient != nil {
		mgr.chamberClient.SetWorkloadNamespace(workloadNS)
	}
	return mgr, nil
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
	comps := make(map[string]string, len(schema.ChamberCoreHealthComponents)+len(m.Extensions))
	maps.Copy(comps, schema.ChamberCoreHealthComponents)
	for _, dep := range m.ExtensionDeploymentNames() {
		if _, exists := comps[dep]; !exists {
			comps[dep] = dep
		}
	}
	return comps
}

// Close releases all port-forwards, HTTP keep-alive connections, and temporary directories.
func (m *ChamberManager) Close() {
	m.pfMu.Lock()
	apiPF, promPF, regPF := m.apiserverPF, m.promPF, m.registryPF
	m.apiserverPF = nil
	m.promPF = nil
	m.promPFPort = 0
	m.registryPF = nil
	m.registryPFPort = 0
	m.pfMu.Unlock()

	if apiPF != nil {
		apiPF.Close()
	}
	if promPF != nil {
		promPF.Close()
	}
	if regPF != nil {
		regPF.Close()
	}

	m.mu.Lock()
	cc := m.chamberClient
	m.chamberClient = nil
	tmpDeploy := m.tmpDeployDir
	tmpPKI := m.tmpPKIDir
	m.tmpDeployDir = ""
	m.tmpPKIDir = ""
	m.pkiSource = ""
	m.mu.Unlock()

	if cc != nil {
		cc.Close()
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
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.chamberClient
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

// EnsurePKI obtains chamber PKI from host Secret/kwok-pki or generates ad-hoc pure-Go PKI.
func (m *ChamberManager) EnsurePKI(ctx context.Context, preferCluster, allowAdhocFallback bool) (string, error) {
	m.mu.Lock()
	pkiDir := m.tmpPKIDir
	if pkiDir == "" {
		dir, err := os.MkdirTemp("", "kueue-optimizer-pki-")
		if err != nil {
			m.mu.Unlock()
			return "", fmt.Errorf("create temp PKI dir: %w", err)
		}
		pkiDir = dir
		m.tmpPKIDir = dir
	} else if _, err := os.Stat(pkiDir); err != nil {
		dir, mkErr := os.MkdirTemp("", "kueue-optimizer-pki-")
		if mkErr != nil {
			m.mu.Unlock()
			return "", fmt.Errorf("recreate temp PKI dir: %w", mkErr)
		}
		pkiDir = dir
		m.tmpPKIDir = dir
	}
	m.mu.Unlock()

	allCached := true
	for _, k := range schema.PKIRequiredKeys {
		if _, err := os.Stat(filepath.Join(pkiDir, k)); err != nil {
			allCached = false
			break
		}
	}

	var host *k8sclient.HostClient
	if preferCluster && !allCached {
		var err error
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
	fmt.Printf("==> Cleaning up chamber in host cluster namespace '%s'...\n", m.ChamberNamespace)
	m.Close()

	removeKubeconfig := func() {
		if m.KubeconfigPath != "" {
			if err := os.Remove(m.KubeconfigPath); err == nil {
				fmt.Printf("    Removed %s\n", m.KubeconfigPath)
			}
		}
	}

	nsObj, err := m.InspectChamberNamespace(ctx, "before cleanup", "refusing to delete namespace")
	if err != nil {
		return err
	}
	if nsObj == nil {
		removeKubeconfig()
		fmt.Printf("==> Chamber namespace '%s' does not exist; cleanup complete.\n", m.ChamberNamespace)
		return nil
	}

	host, err := m.EnsureHostClient()
	if err != nil {
		return err
	}
	if err := host.DeleteNamespace(ctx, m.ChamberNamespace); err != nil {
		return fmt.Errorf("failed to delete chamber namespace %q: %w", m.ChamberNamespace, err)
	}
	removeKubeconfig()
	fmt.Printf("==> Chamber '%s' cleanup complete.\n", m.ChamberNamespace)
	return nil
}

// SyncKueueConfigurationToKWOKAPIServer mirrors ConfigMap/kueue-manager-config into virtual
// kueue-system inside kwok-kube-apiserver via idempotent SSA.
func (m *ChamberManager) SyncKueueConfigurationToKWOKAPIServer(ctx context.Context) error {
	m.mu.Lock()
	cfgYAML := m.renderedControllerManagerConfigYAML
	m.mu.Unlock()
	if strings.TrimSpace(cfgYAML) == "" {
		live, err := m.ReadLiveKueueConfigYAML(ctx)
		if err != nil || strings.TrimSpace(live) == "" {
			return nil
		}
		cfgYAML = live
	}
	cc := m.ChamberClient()
	if cc == nil {
		var err error
		cc, err = m.EnsureKWOKConnection(ctx, true)
		if err != nil {
			return err
		}
	}
	nsDoc := map[string]any{
		"apiVersion": "v1",
		"kind":       "Namespace",
		"metadata":   map[string]any{"name": "kueue-system"},
	}
	if err := cc.SSAApplyDoc(ctx, nsDoc, ""); err != nil {
		return err
	}
	cmDoc := map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      "kueue-manager-config",
			"namespace": "kueue-system",
		},
		"data": map[string]any{
			"controller_manager_config.yaml": cfgYAML,
		},
	}
	return cc.SSAApplyDoc(ctx, cmDoc, "")
}

// ApplyKWOKStages reads deploy/base/manifests/kwok-stages.yaml and SSA-applies all Stage docs concurrently.
func (m *ChamberManager) ApplyKWOKStages(ctx context.Context) error {
	cc := m.ChamberClient()
	if cc == nil {
		var err error
		cc, err = m.EnsureKWOKConnection(ctx, true)
		if err != nil {
			return err
		}
	}
	stagesPath := filepath.Join(m.DeployDir, "base", "manifests", "kwok-stages.yaml")
	raw, err := os.ReadFile(stagesPath)
	if err != nil {
		return fmt.Errorf("read %q: %w", stagesPath, err)
	}
	docs, err := k8sclient.ParseYAMLDocuments(string(raw))
	if err != nil {
		return fmt.Errorf("parse %q: %w", stagesPath, err)
	}
	return cc.ApplyManifestsParallel(ctx, docs, 8, "")
}
