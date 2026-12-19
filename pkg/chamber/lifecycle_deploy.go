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
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// PrepareDeployOptions configures PrepareTmpDeployDir.
type PrepareDeployOptions struct {
	InitialNodes      []*corev1.Node
	SetInitialNodes   bool
	IncludeOverlays   bool
	PreferClusterPKI  bool
	CheckClusterPorts bool
}

// PrepareTmpDeployDir stages deploy/base/ (and optional overlays/) into an isolated temporary
// directory with chamber PKI, CA bundles, controller config, resource profile, and extensions patched.
func (m *ChamberManager) PrepareTmpDeployDir(ctx context.Context, opts PrepareDeployOptions) (string, error) {
	deployDir, err := m.ensureDeployDir()
	if err != nil {
		return "", err
	}
	if opts.CheckClusterPorts {
		if _, err := m.ResolveClusterRegistryPort(ctx, true); err != nil {
			return "", err
		}
	}

	deployTmp, err := m.ensureTempDir(&m.tmpDeployDir, "kueue-optimizer-chamber-deploy-", "deploy")
	if err != nil {
		return "", err
	}

	baseDst := filepath.Join(deployTmp, "base")
	_ = os.RemoveAll(baseDst)
	if err := copyDirRecursive(filepath.Join(deployDir, "base"), baseDst); err != nil {
		return "", fmt.Errorf("copy deploy/base to %q: %w", baseDst, err)
	}

	pkiSrc, err := m.EnsurePKI(ctx, opts.PreferClusterPKI, true)
	if err != nil {
		return "", err
	}
	pkiDst := filepath.Join(baseDst, "pki")
	_ = os.RemoveAll(pkiDst)
	if err := copyDirRecursive(pkiSrc, pkiDst); err != nil {
		return "", fmt.Errorf("copy PKI to %q: %w", pkiDst, err)
	}
	caPEM, err := os.ReadFile(filepath.Join(pkiDst, "ca.crt"))
	if err != nil {
		return "", fmt.Errorf("read ca.crt: %w", err)
	}
	if err := InjectCABundleIntoManifests(filepath.Join(baseDst, "manifests"), caPEM); err != nil {
		return "", err
	}

	if opts.SetInitialNodes || opts.InitialNodes != nil {
		nodesFile := filepath.Join(baseDst, "manifests", "kwok-nodes.yaml")
		if len(opts.InitialNodes) > 0 && len(opts.InitialNodes) <= 50 {
			nodesYAML, nErr := nodesToPrettyYAML(opts.InitialNodes)
			if nErr != nil {
				return "", fmt.Errorf("render kwok-nodes.yaml: %w", nErr)
			}
			if err := os.WriteFile(nodesFile, []byte(nodesYAML), 0o644); err != nil {
				return "", fmt.Errorf("write kwok-nodes.yaml: %w", err)
			}
		} else {
			if err := os.WriteFile(nodesFile, []byte("# Managed by ChamberManager\n"), 0o644); err != nil {
				return "", fmt.Errorf("write placeholder kwok-nodes.yaml: %w", err)
			}
		}
	}

	if err := PatchPrometheusScrapeInterval(filepath.Join(baseDst, "config", "prometheus.yaml"), m.ScrapeInterval); err != nil {
		return "", err
	}
	if err := PatchNamespaceManifest(filepath.Join(baseDst, "namespace.yaml"), m.ChamberNamespace); err != nil {
		return "", err
	}
	if err := PatchKustomizationNamespace(filepath.Join(baseDst, "kustomization.yaml"), m.ChamberNamespace); err != nil {
		return "", err
	}

	if m.SinglePod {
		m.mu.Lock()
		keepReg := m.standaloneRegistryStaged
		m.mu.Unlock()
		if err := prepareSinglePodDeployDir(baseDst, deployDir, keepReg); err != nil {
			return "", err
		}
	}

	effWFPR, effFG, err := ReconcileWaitForPodsReadyFeatureGates(m.WaitForPodsReady, m.KueueFeatureGates, nil, nil)
	if err != nil {
		return "", err
	}
	allowUnknownFG := m.effectiveKueueImage() != "" && m.KueueBuildDir == ""
	if err := PatchRegistryManifest(baseDst, m.EffectiveRegistryPort(), m.RegistryMemoryLimit); err != nil {
		return "", err
	}

	enableFS := m.EnableFairSharing
	pprofAddr := ""
	if m.EnablePprof {
		pprofAddr = fmt.Sprintf(":%d", schema.DefaultKueuePprofPort)
	}
	renderedCfg, sanitizedFG, _, strippedFG, err := RenderKueueControllerConfigDetailed(baseDst, RenderKueueControllerConfigOptions{
		EnableFairSharing:               &enableFS,
		FairSharingStrategies:           m.FairSharingStrategies,
		SetAFS:                          true,
		AFSConfig:                       m.AdmissionFairSharing,
		SetWFPR:                         true,
		WFPRConfig:                      effWFPR,
		SetMultiKueue:                   true,
		MultiKueueConfig:                m.MultiKueueConfig,
		SetFeatureGates:                 true,
		FeatureGates:                    effFG,
		KueueBuildDir:                   m.KueueBuildDir,
		AllowUnknownFeatureGates:        allowUnknownFG,
		StrictFeatureGates:              m.StrictFeatureGates,
		EmitFeatureGateWarnings:         true,
		SetPprofBindAddress:             m.EnablePprof,
		PprofBindAddress:                pprofAddr,
		SetResources:                    true,
		ResourcesBlock:                  m.KueueResourcesConfig,
		SetManageJobsWithoutQueue:       true,
		ManageJobsWithoutQueueName:      m.ManageJobsWithoutQueueName,
		SetManagedJobsNamespaceSelector: m.ManagedJobsNamespaceSelector != nil,
		ManagedJobsNamespaceSelector:    m.ManagedJobsNamespaceSelector,
		IntegrationsFrameworks:          m.KueueIntegrationsFrameworks,
	})
	if err != nil {
		return "", err
	}

	m.mu.Lock()
	m.effectiveWFPRConfig = effWFPR
	m.effectiveFeatureGates = sanitizedFG
	m.strippedFeatureGates = slices.Clone(strippedFG)
	if renderedCfg != "" {
		m.renderedControllerManagerConfigYAML = renderedCfg
	}
	activeKueueImg := m.resolvedKueueImage
	if activeKueueImg == "" {
		activeKueueImg = m.KueueImage
	}
	extImgs := maps.Clone(m.resolvedExtensionImages)
	m.mu.Unlock()

	if activeKueueImg != "" {
		if err := PatchKustomizeKueueImage(baseDst, activeKueueImg); err != nil {
			return "", err
		}
	}
	if err := PatchChamberResourceProfile(baseDst, m.ResourceProfile); err != nil {
		return "", err
	}
	if err := PatchComponentResourceProfiles(baseDst, m.APIServerResourceProfile, m.EtcdResourceProfile, m.KueueResourceProfile); err != nil {
		return "", err
	}
	if m.EnablePprof {
		if err := PatchKueuePprofManifest(baseDst, schema.DefaultKueuePprofPort); err != nil {
			return "", err
		}
	}

	if len(m.Extensions) > 0 {
		var extResourceFiles []string
		var extCRDCms [][2]string
		for _, ext := range m.Extensions {
			renderedDocs, err := RenderExtensionHostManifests(ext, extImgs)
			if err != nil {
				return "", err
			}
			if len(renderedDocs) > 0 {
				extRel := fmt.Sprintf("ext-%s.yaml", ext.Name)
				if err := os.WriteFile(filepath.Join(baseDst, extRel), []byte(unstructuredDocsToPrettyYAML(renderedDocs)), 0o644); err != nil {
					return "", fmt.Errorf("write extension manifest %q: %w", extRel, err)
				}
				extResourceFiles = append(extResourceFiles, extRel)
			}
			if len(ext.CRDDocs) > 0 {
				crdRel := fmt.Sprintf("manifests/ext-%s-crds.yaml", ext.Name)
				crdPath := filepath.Join(baseDst, crdRel)
				if err := os.MkdirAll(filepath.Dir(crdPath), 0o755); err != nil {
					return "", err
				}
				if err := os.WriteFile(crdPath, []byte(unstructuredDocsToPrettyYAML(ext.CRDDocs)), 0o644); err != nil {
					return "", fmt.Errorf("write extension CRDs %q: %w", crdRel, err)
				}
				extCRDCms = append(extCRDCms, [2]string{fmt.Sprintf("ext-%s-crds", ext.Name), crdRel})
			}
			if len(ext.BootstrapManifestDocs) > 0 {
				bootRel := fmt.Sprintf("manifests/ext-%s-bootstrap.yaml", ext.Name)
				bootPath := filepath.Join(baseDst, bootRel)
				if err := os.MkdirAll(filepath.Dir(bootPath), 0o755); err != nil {
					return "", err
				}
				bootYAML, bErr := RenderExtensionBootstrapYAML(ext.BootstrapManifestDocs, caPEM)
				if bErr != nil {
					return "", bErr
				}
				if err := os.WriteFile(bootPath, []byte(bootYAML), 0o644); err != nil {
					return "", fmt.Errorf("write extension bootstrap %q: %w", bootRel, err)
				}
				extCRDCms = append(extCRDCms, [2]string{fmt.Sprintf("ext-%s-bootstrap", ext.Name), bootRel})
			}
		}
		if err := PatchKustomizationExtensions(filepath.Join(baseDst, "kustomization.yaml"), extResourceFiles, extCRDCms); err != nil {
			return "", err
		}
		if err := PatchPrometheusExtensionScrapes(filepath.Join(baseDst, "config", "prometheus.yaml"), m.Extensions); err != nil {
			return "", err
		}
	}

	if opts.IncludeOverlays {
		overlaysDst := filepath.Join(deployTmp, "overlays")
		_ = os.RemoveAll(overlaysDst)
		if err := copyDirRecursive(filepath.Join(deployDir, "overlays"), overlaysDst); err != nil {
			return "", fmt.Errorf("copy deploy/overlays: %w", err)
		}
		ovKust := filepath.Join(overlaysDst, "with-sample-queues", "kustomization.yaml")
		if _, statErr := os.Stat(ovKust); statErr == nil {
			if err := PatchKustomizationNamespace(ovKust, m.ChamberNamespace); err != nil {
				return "", err
			}
		}
		rootKustSrc := filepath.Join(deployDir, "kustomization.yaml")
		rootKustDst := filepath.Join(deployTmp, "kustomization.yaml")
		rawRoot, err := os.ReadFile(rootKustSrc)
		if err != nil {
			return "", fmt.Errorf("read %q: %w", rootKustSrc, err)
		}
		if err := os.WriteFile(rootKustDst, rawRoot, 0o644); err != nil {
			return "", fmt.Errorf("write %q: %w", rootKustDst, err)
		}
		if err := PatchKustomizationNamespace(rootKustDst, m.ChamberNamespace); err != nil {
			return "", err
		}
	}
	return baseDst, nil
}

// RenderKustomizeManifests renders a staged Kustomize directory offline without cluster contact.
func (m *ChamberManager) RenderKustomizeManifests(ctx context.Context, dir string) (string, error) {
	return k8sclient.RenderKustomize(ctx, dir)
}

// ApplyChamberManifests renders a staged Kustomize directory offline and applies every object
// to the host cluster via Server-Side Apply using HostClient.SSAApplyDocs.
func (m *ChamberManager) ApplyChamberManifests(ctx context.Context, dir string) error {
	host, err := m.EnsureHostClient()
	if err != nil {
		return err
	}
	rendered, err := m.RenderKustomizeManifests(ctx, dir)
	if err != nil {
		return err
	}
	docs, err := schema.ParseYAMLUnstructured(rendered)
	if err != nil {
		return fmt.Errorf("parse rendered kustomize manifests from %q: %w", dir, err)
	}
	return host.SSAApplyDocs(ctx, docs, "kueue-optimizer")
}

// DeployChamber stages images, prepares manifests, applies them via SSA, and waits for all
// core + extension Deployments to become Available (with Kueue feature-gate crash auto-recovery).
func (m *ChamberManager) DeployChamber(ctx context.Context, initialNodes []*corev1.Node, setInitialNodes bool) error {
	if err := m.checkCancelled(ctx, "before start"); err != nil {
		return err
	}
	if _, err := m.ensureDeployDir(); err != nil {
		return err
	}
	if _, err := m.EnsureNamespaceSafeForApply(ctx, false); err != nil {
		return err
	}
	if err := m.checkCancelled(ctx, "before registry port check"); err != nil {
		return err
	}
	m.mu.Lock()
	resolvedPort := m.registryPortResolved
	m.mu.Unlock()
	if _, err := m.ResolveClusterRegistryPort(ctx, !resolvedPort); err != nil {
		return err
	}
	if err := m.checkCancelled(ctx, "before Kueue image staging"); err != nil {
		return err
	}
	if err := m.PrepareAdhocKueueImageBeforeDeploy(ctx); err != nil {
		return err
	}
	if err := m.checkCancelled(ctx, "before extension image staging"); err != nil {
		return err
	}
	extImgs, err := m.PrepareExtensionImagesBeforeDeploy(ctx)
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.resolvedExtensionImages = extImgs
	m.mu.Unlock()

	if err := m.checkCancelled(ctx, "before manifest staging"); err != nil {
		return err
	}
	baseDst, err := m.PrepareTmpDeployDir(ctx, PrepareDeployOptions{
		InitialNodes:      initialNodes,
		SetInitialNodes:   setInitialNodes,
		PreferClusterPKI:  true,
		CheckClusterPorts: false,
	})
	if err != nil {
		return err
	}
	if err := m.checkCancelled(ctx, "before apply"); err != nil {
		return err
	}

	m.mu.Lock()
	effFG := maps.Clone(m.effectiveFeatureGates)
	m.mu.Unlock()

	if _, err := m.EnsureNamespaceSafeForApply(ctx, true); err != nil {
		return err
	}
	if err := m.ApplyChamberManifests(ctx, baseDst); err != nil {
		return err
	}
	if err := m.checkCancelled(ctx, "after apply"); err != nil {
		return err
	}
	m.printf("==> Waiting for chamber control-plane Deployments in '%s' to become Available...\n", m.ChamberNamespace)
	return m.waitForAllChamberDeployments(ctx, baseDst, effFG, 300*time.Second)
}

// VerifyExtensionDeploymentsPresent checks that every loaded extension Deployment exists and is ready.
func (m *ChamberManager) VerifyExtensionDeploymentsPresent(ctx context.Context) error {
	if len(m.Extensions) == 0 {
		return nil
	}
	host, err := m.EnsureHostClient()
	if err != nil {
		return err
	}
	var missing, notReady []string
	for _, depName := range m.ExtensionDeploymentNames() {
		dep, gErr := host.GetDeployment(ctx, m.ChamberNamespace, depName)
		if gErr != nil || dep == nil {
			missing = append(missing, depName)
			continue
		}
		if !IsDeploymentReady(dep) {
			notReady = append(notReady, depName)
		}
	}
	if len(missing) > 0 || len(notReady) > 0 {
		var parts []string
		if len(missing) > 0 {
			parts = append(parts, "missing: "+strings.Join(missing, ", "))
		}
		if len(notReady) > 0 {
			parts = append(parts, "unready: "+strings.Join(notReady, ", "))
		}
		return fmt.Errorf(
			"reused chamber %q is missing or has unready extension Deployment(s) (%s). "+
				"Re-run without --skip-chamber-deploy so extensions are deployed into the chamber",
			m.ChamberNamespace, strings.Join(parts, "; "),
		)
	}
	return nil
}

// ApplyExtensionVirtualResources installs extension CRDs and virtual manifests into kwok-kube-apiserver
// and waits until all extension AdmissionChecks report Active=True.
func (m *ChamberManager) ApplyExtensionVirtualResources(ctx context.Context, timeout time.Duration) error {
	if len(m.Extensions) == 0 {
		return nil
	}
	if timeout <= 0 {
		timeout = 90 * time.Second
	}
	cc, err := m.EnsureKWOKConnection(ctx, true)
	if err != nil {
		return err
	}

	var allCRDDocs, allManifestDocs []*unstructured.Unstructured
	var allCRDNames, allACNames []string
	seenAC := map[string]bool{}
	for _, ext := range m.Extensions {
		allCRDDocs = append(allCRDDocs, ext.CRDDocs...)
		allCRDNames = append(allCRDNames, ext.CRDNames...)
		allManifestDocs = append(allManifestDocs, ext.ManifestDocs...)
		for _, ac := range ext.AdmissionCheckNames {
			if !seenAC[ac] {
				seenAC[ac] = true
				allACNames = append(allACNames, ac)
			}
		}
	}

	if len(allCRDDocs) > 0 {
		m.printf("==> Ensuring %d extension CRD(s) on virtual kwok-kube-apiserver...\n", len(allCRDNames))
		if err := k8sclient.ApplySliceParallel(ctx, cc, allCRDDocs, 8, "kueue-optimizer"); err != nil {
			return err
		}
		if err := cc.WaitForCRDs(ctx, allCRDNames, timeout); err != nil {
			return err
		}
	}

	if len(allManifestDocs) > 0 {
		pkiDir, err := m.EnsurePKI(ctx, true, true)
		if err != nil {
			return err
		}
		caPEM, err := os.ReadFile(filepath.Join(pkiDir, "ca.crt"))
		if err != nil {
			return fmt.Errorf("read ca.crt: %w", err)
		}
		subbed, err := SubstituteCABundleInDocs(allManifestDocs, caPEM)
		if err != nil {
			return err
		}
		ordered := schema.OrderNamespacesFirst(subbed)
		m.printf("==> Applying %d extension virtual manifest(s) to kwok-kube-apiserver...\n", len(ordered))
		// Apply Namespace docs first, then remaining manifests.
		var nsDocs, restDocs []*unstructured.Unstructured
		for _, d := range ordered {
			if d != nil && d.GetKind() == "Namespace" {
				nsDocs = append(nsDocs, d)
			} else {
				restDocs = append(restDocs, d)
			}
		}
		if err := k8sclient.ApplySliceParallel(ctx, cc, nsDocs, 8, "kueue-optimizer"); err != nil {
			return err
		}
		if err := k8sclient.ApplySliceParallel(ctx, cc, restDocs, 8, "kueue-optimizer"); err != nil {
			return err
		}
	}

	if len(allACNames) == 0 {
		return nil
	}

	m.printf("==> Waiting for extension AdmissionCheck(s) to become Active: %s...\n", strings.Join(allACNames, ", "))
	waitStart := time.Now()
	deadline := waitStart.Add(timeout)
	lastACMap := map[string]*kueuev1beta2.AdmissionCheck{}
	var lastListErr error

	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		rem := time.Until(deadline)
		if attempt > 0 && rem <= 0 {
			break
		}
		reqTimeout := 5 * time.Second
		if rem > 0 && rem < reqTimeout {
			reqTimeout = rem
		}
		reqCtx, cancel := k8sclient.WithFastFailTimeout(ctx, reqTimeout)
		acList, listErr := cc.Kueue().KueueV1beta2().AdmissionChecks().List(reqCtx, metav1.ListOptions{})
		cancel()
		if listErr == nil {
			lastListErr = nil
			lastACMap = make(map[string]*kueuev1beta2.AdmissionCheck, len(acList.Items))
			active := map[string]bool{}
			for i := range acList.Items {
				ac := &acList.Items[i]
				lastACMap[ac.Name] = ac
				if schema.HasMetaConditionTrue(ac.Status.Conditions, kueuev1beta2.AdmissionCheckActive) {
					active[ac.Name] = true
				}
			}
			allActive := true
			for _, req := range allACNames {
				if !active[req] {
					allActive = false
					break
				}
			}
			if allActive {
				return nil
			}
		} else if lastListErr == nil || !errors.Is(listErr, context.DeadlineExceeded) {
			lastListErr = listErr
		}
		rem = time.Until(deadline)
		if rem <= 0 {
			break
		}
		waited := time.Since(waitStart)
		step := 500 * time.Millisecond
		if waited < 2*time.Second {
			step = 100 * time.Millisecond
		} else if waited < 5*time.Second {
			step = 250 * time.Millisecond
		}
		if m.pollInterval > 0 && m.pollInterval < step {
			step = m.pollInterval
		}
		if err := schema.SleepContext(ctx, min(step, rem)); err != nil {
			return err
		}
	}

	sortedACs := slices.Clone(allACNames)
	slices.Sort(sortedACs)
	diagParts := make([]string, 0, len(sortedACs))
	for _, acName := range sortedACs {
		detail := "missing"
		if ac := lastACMap[acName]; ac != nil {
			detail = schema.SummarizeMetaCondition(ac.Status.Conditions, kueuev1beta2.AdmissionCheckActive)
		}
		diagParts = append(diagParts, fmt.Sprintf("AdmissionCheck/%s: %s", acName, detail))
	}
	if lastListErr != nil {
		return fmt.Errorf(
			"timed out waiting for extension AdmissionCheck(s) to become Active: %s (last list error: %v)",
			strings.Join(diagParts, "; "), lastListErr,
		)
	}
	return fmt.Errorf("timed out waiting for extension AdmissionCheck(s) to become Active: %s", strings.Join(diagParts, "; "))
}

// SyncKueueConfigurationToKWOKAPIServer mirrors ConfigMap/kueue-manager-config into virtual
// kueue-system inside kwok-kube-apiserver via idempotent SSA.
func (m *ChamberManager) SyncKueueConfigurationToKWOKAPIServer(ctx context.Context) error {
	m.mu.Lock()
	cfgYAML := m.renderedControllerManagerConfigYAML
	m.mu.Unlock()
	if strings.TrimSpace(cfgYAML) == "" {
		live, err := m.ReadLiveKueueConfigYAML(ctx)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return fmt.Errorf("read ConfigMap/kueue-manager-config in namespace %q before syncing to virtual apiserver: %w", m.ChamberNamespace, err)
		}
		if strings.TrimSpace(live) == "" {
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
	nsDoc := &corev1.Namespace{
		TypeMeta: metav1.TypeMeta{
			APIVersion: corev1.SchemeGroupVersion.String(),
			Kind:       "Namespace",
		},
		ObjectMeta: metav1.ObjectMeta{Name: "kueue-system"},
	}
	if err := cc.SSAApply(ctx, nsDoc, ""); err != nil {
		return err
	}
	cmDoc := &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{
			APIVersion: corev1.SchemeGroupVersion.String(),
			Kind:       "ConfigMap",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kueue-manager-config",
			Namespace: "kueue-system",
		},
		Data: map[string]string{
			"controller_manager_config.yaml": cfgYAML,
		},
	}
	return cc.SSAApply(ctx, cmDoc, "")
}

// ApplyKWOKStages reads deploy/base/manifests/kwok-stages.yaml and SSA-applies all Stage docs concurrently.
func (m *ChamberManager) ApplyKWOKStages(ctx context.Context) error {
	deployDir, err := m.ensureDeployDir()
	if err != nil {
		return err
	}
	cc := m.ChamberClient()
	if cc == nil {
		cc, err = m.EnsureKWOKConnection(ctx, true)
		if err != nil {
			return err
		}
	}
	stagesPath := filepath.Join(deployDir, "base", "manifests", "kwok-stages.yaml")
	raw, err := os.ReadFile(stagesPath)
	if err != nil {
		return fmt.Errorf("read %q: %w", stagesPath, err)
	}
	docs, err := schema.ParseYAMLUnstructured(string(raw))
	if err != nil {
		return fmt.Errorf("parse %q: %w", stagesPath, err)
	}
	return k8sclient.ApplySliceParallel(ctx, cc, docs, 8, "")
}
