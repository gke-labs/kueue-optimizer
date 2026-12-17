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
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// PrepareDeployOptions configures PrepareTmpDeployDir.
type PrepareDeployOptions struct {
	InitialNodes      []map[string]any
	SetInitialNodes   bool
	IncludeOverlays   bool
	PreferClusterPKI  bool
	CheckClusterPorts bool
}

// PrepareTmpDeployDir stages deploy/base/ (and optional overlays/) into an isolated temporary
// directory with chamber PKI, CA bundles, controller config, resource profile, and extensions patched.
func (m *ChamberManager) PrepareTmpDeployDir(ctx context.Context, opts PrepareDeployOptions) (string, error) {
	if opts.CheckClusterPorts {
		if _, err := m.ResolveClusterRegistryPort(ctx, true); err != nil {
			return "", err
		}
	}

	m.mu.Lock()
	deployTmp := m.tmpDeployDir
	if deployTmp == "" {
		d, err := os.MkdirTemp("", "kueue-optimizer-chamber-deploy-")
		if err != nil {
			m.mu.Unlock()
			return "", fmt.Errorf("create temp deploy dir: %w", err)
		}
		deployTmp = d
		m.tmpDeployDir = d
	} else if _, err := os.Stat(deployTmp); err != nil {
		d, err := os.MkdirTemp("", "kueue-optimizer-chamber-deploy-")
		if err != nil {
			m.mu.Unlock()
			return "", fmt.Errorf("recreate temp deploy dir: %w", err)
		}
		deployTmp = d
		m.tmpDeployDir = d
	}
	m.mu.Unlock()

	baseDst := filepath.Join(deployTmp, "base")
	_ = os.RemoveAll(baseDst)
	if err := copyDirRecursive(filepath.Join(m.DeployDir, "base"), baseDst); err != nil {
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
			if err := os.WriteFile(nodesFile, []byte(schema.DocsToPrettyYAML(opts.InitialNodes)), 0o644); err != nil {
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

	effWFPR, effFG, err := ReconcileWaitForPodsReadyFeatureGates(m.WaitForPodsReady, m.KueueFeatureGates, nil, nil)
	if err != nil {
		return "", err
	}
	allowUnknownFG := m.KueueImage != "" && m.KueueBuildDir == ""
	if err := PatchRegistryManifest(baseDst, m.RegistryPort, m.RegistryMemoryLimit); err != nil {
		return "", err
	}

	enableFS := m.EnableFairSharing
	renderedCfg, sanitizedFG, _, err := RenderKueueControllerConfig(baseDst, RenderKueueControllerConfigOptions{
		EnableFairSharing:          &enableFS,
		FairSharingStrategies:      m.FairSharingStrategies,
		SetAFS:                     true,
		AFSConfig:                  m.AdmissionFairSharing,
		SetWFPR:                    true,
		WFPRConfig:                 effWFPR,
		SetMultiKueue:              true,
		MultiKueueConfig:           m.MultiKueueConfig,
		SetFeatureGates:            true,
		FeatureGates:               effFG,
		KueueBuildDir:              m.KueueBuildDir,
		AllowUnknownFeatureGates:   allowUnknownFG,
		EmitFeatureGateWarnings:    true,
		SetResources:               true,
		ResourcesBlock:             m.KueueResourcesConfig,
		SetManageJobsWithoutQueue:  true,
		ManageJobsWithoutQueueName: m.ManageJobsWithoutQueueName,
		IntegrationsFrameworks:     m.KueueIntegrationsFrameworks,
	})
	if err != nil {
		return "", err
	}

	m.mu.Lock()
	m.effectiveWFPRConfig = effWFPR
	m.effectiveFeatureGates = sanitizedFG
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

	if len(m.Extensions) > 0 {
		var extResourceFiles []string
		var extCRDCms [][2]string
		for _, ext := range m.Extensions {
			renderedDocs := RenderExtensionHostManifests(ext, extImgs)
			if len(renderedDocs) > 0 {
				extRel := fmt.Sprintf("ext-%s.yaml", ext.Name)
				if err := os.WriteFile(filepath.Join(baseDst, extRel), []byte(schema.DocsToPrettyYAML(renderedDocs)), 0o644); err != nil {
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
				if err := os.WriteFile(crdPath, []byte(schema.DocsToPrettyYAML(ext.CRDDocs)), 0o644); err != nil {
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
		if err := copyDirRecursive(filepath.Join(m.DeployDir, "overlays"), overlaysDst); err != nil {
			return "", fmt.Errorf("copy deploy/overlays: %w", err)
		}
		ovKust := filepath.Join(overlaysDst, "with-sample-queues", "kustomization.yaml")
		if _, statErr := os.Stat(ovKust); statErr == nil {
			if err := PatchKustomizationNamespace(ovKust, m.ChamberNamespace); err != nil {
				return "", err
			}
		}
		rootKustSrc := filepath.Join(m.DeployDir, "kustomization.yaml")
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
	docs, err := k8sclient.ParseYAMLDocuments(rendered)
	if err != nil {
		return fmt.Errorf("parse rendered kustomize manifests from %q: %w", dir, err)
	}
	return host.SSAApplyDocs(ctx, docs, "kueue-optimizer")
}

// DeployChamber stages images, prepares manifests, applies them via SSA, and waits for all
// core + extension Deployments to become Available (with Kueue feature-gate crash auto-recovery).
func (m *ChamberManager) DeployChamber(ctx context.Context, initialNodes []map[string]any, setInitialNodes bool) error {
	if err := m.checkCancelled(ctx, "before start"); err != nil {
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
	fmt.Printf("==> Waiting for chamber control-plane Deployments in '%s' to become Available...\n", m.ChamberNamespace)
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

	var allCRDDocs, allManifestDocs []map[string]any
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
		fmt.Printf("==> Ensuring %d extension CRD(s) on virtual kwok-kube-apiserver...\n", len(allCRDNames))
		if err := cc.ApplyManifestsParallel(ctx, allCRDDocs, 8, "kueue-optimizer"); err != nil {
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
		ordered := OrderNamespacesFirst(subbed)
		fmt.Printf("==> Applying %d extension virtual manifest(s) to kwok-kube-apiserver...\n", len(ordered))
		// Apply Namespace docs first, then remaining manifests.
		var nsDocs, restDocs []map[string]any
		for _, d := range ordered {
			if strVal(d["kind"]) == "Namespace" {
				nsDocs = append(nsDocs, d)
			} else {
				restDocs = append(restDocs, d)
			}
		}
		if err := cc.ApplyManifestsParallel(ctx, nsDocs, 8, "kueue-optimizer"); err != nil {
			return err
		}
		if err := cc.ApplyManifestsParallel(ctx, restDocs, 8, "kueue-optimizer"); err != nil {
			return err
		}
	}

	if len(allACNames) == 0 {
		return nil
	}

	fmt.Printf("==> Waiting for extension AdmissionCheck(s) to become Active: %s...\n", strings.Join(allACNames, ", "))
	waitStart := time.Now()
	deadline := waitStart.Add(timeout)
	lastACMap := map[string]map[string]any{}

	for {
		items, listErr := cc.ListItems(ctx, "/apis/kueue.x-k8s.io/v1beta2/admissionchecks", k8sclient.DefaultRequestOptions())
		if listErr == nil {
			lastACMap = make(map[string]map[string]any, len(items))
			active := map[string]bool{}
			for _, it := range items {
				name := strVal(mapVal(it["metadata"])["name"])
				lastACMap[name] = it
				if ok, _ := summarizeObjectCondition(it, "Active"); ok {
					active[name] = true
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
		}
		if time.Now().After(deadline) {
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
		timer := time.NewTimer(step)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}

	sortedACs := slices.Clone(allACNames)
	sort.Strings(sortedACs)
	diagParts := make([]string, 0, len(sortedACs))
	for _, acName := range sortedACs {
		obj := lastACMap[acName]
		if obj == nil {
			diagParts = append(diagParts, fmt.Sprintf("AdmissionCheck/%s: missing", acName))
			continue
		}
		_, detail := summarizeObjectCondition(obj, "Active")
		diagParts = append(diagParts, fmt.Sprintf("AdmissionCheck/%s: %s", acName, detail))
	}
	return fmt.Errorf("timed out waiting for extension AdmissionCheck(s) to become Active: %s", strings.Join(diagParts, "; "))
}
