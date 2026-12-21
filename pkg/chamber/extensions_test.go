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
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestMockAdmissionCheckExtensionAndOfflineKustomize(t *testing.T) {
	deployDir, rootDir := ResolveDeployDir()
	mockExtDir := filepath.Join(rootDir, "examples", "extensions", "mock-admission-check")
	if _, err := os.Stat(filepath.Join(mockExtDir, "extension.yaml")); err != nil {
		t.Skipf("mock-admission-check example not found at %q: %v", mockExtDir, err)
	}

	ext, err := LoadChamberExtension(mockExtDir)
	if err != nil {
		t.Fatalf("LoadChamberExtension(mock-admission-check): %v", err)
	}
	if ext.Name != "mock-admission-check" {
		t.Errorf("ext.Name = %q, want mock-admission-check", ext.Name)
	}
	if len(ext.CRDDocs) == 0 || len(ext.ManifestDocs) == 0 || len(ext.DeploymentNames) == 0 {
		t.Errorf("expected non-empty CRDs/manifests/deployments, got crds=%d manifests=%d deps=%v",
			len(ext.CRDDocs), len(ext.ManifestDocs), ext.DeploymentNames)
	}
	if !ext.AdmissionCheckPolicy.IsActive() {
		t.Errorf("expected active AdmissionCheckPolicy")
	}

	// Find the first Deployment image in ext.HostDocs to test image rewriting.
	var origImg string
	for _, d := range ext.HostDocs {
		if d.GetKind() != "Deployment" {
			continue
		}
		ctrs, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "containers")
		if len(ctrs) > 0 {
			origImg = schema.FormatScalar(schema.AsMap(ctrs[0])["image"])
			break
		}
	}
	if origImg == "" {
		t.Fatalf("expected at least one Deployment container image in mock-admission-check")
	}

	// Render host manifests and verify security/wiring invariants.
	rendered, err := RenderExtensionHostManifests(ext, map[string]string{
		origImg: "localhost:30500/mock:dev",
	})
	if err != nil {
		t.Fatalf("RenderExtensionHostManifests: %v", err)
	}
	foundDep := false
	for _, d := range rendered {
		if d.GetKind() != "Deployment" {
			continue
		}
		foundDep = true
		depName := d.GetName()
		tplLabels, _, _ := unstructured.NestedStringMap(d.Object, "spec", "template", "metadata", "labels")
		if tplLabels["kueue-optimizer.gke.io/deployment"] != depName {
			t.Errorf("expected pod template deployment label %q", depName)
		}
		podSpec, _, _ := unstructured.NestedMap(d.Object, "spec", "template", "spec")
		if podSpec["automountServiceAccountToken"] != false {
			t.Errorf("expected automountServiceAccountToken=false")
		}
		if _, hasSA := podSpec["serviceAccountName"]; hasSA {
			t.Errorf("serviceAccountName should be stripped")
		}
		inits := schema.AsSlice(podSpec["initContainers"])
		if len(inits) < 2 {
			t.Fatalf("expected apply-ext-crds + wait-ext-crds initContainers, got %d", len(inits))
		}
		firstInit := schema.AsMap(inits[0])
		if schema.FormatScalar(firstInit["name"]) != "apply-ext-crds" {
			t.Errorf("first initContainer = %q, want apply-ext-crds", firstInit["name"])
		}
		runAsUser, _ := schema.AsInt(schema.AsMap(firstInit["securityContext"])["runAsUser"])
		if runAsUser != 65532 {
			t.Errorf("initContainer runAsUser = %d, want 65532", runAsUser)
		}
		ctr := schema.AsMap(schema.AsSlice(podSpec["containers"])[0])
		hasKC := false
		for _, e := range schema.SliceOfMaps(ctr["env"]) {
			if schema.FormatScalar(e["name"]) == "KUBECONFIG" && schema.FormatScalar(e["value"]) == ChamberKubeconfigPath {
				hasKC = true
			}
		}
		if !hasKC {
			t.Errorf("expected KUBECONFIG env injected into container")
		}
	}
	if !foundDep {
		t.Fatalf("no Deployment rendered for mock-admission-check")
	}

	// Stage full chamber deploy dir with extension and run offline kubectl kustomize if kubectl is installed.
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-ext-kustomize",
		DeployDir:        deployDir,
		RootDir:          rootDir,
		Extensions:       []*ChamberExtension{ext},
		ResourceProfile:  "small",
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgr.Close()

	baseDst, err := mgr.PrepareTmpDeployDir(context.Background(), PrepareDeployOptions{
		PreferClusterPKI:  false,
		CheckClusterPorts: false,
	})
	if err != nil {
		t.Fatalf("PrepareTmpDeployDir: %v", err)
	}

	if _, lookErr := exec.LookPath("kubectl"); lookErr == nil {
		yamlOut, err := k8sclient.RenderKustomize(context.Background(), baseDst)
		if err != nil {
			t.Fatalf("offline kubectl kustomize failed: %v", err)
		}
		docs, err := schema.ParseYAMLUnstructured(yamlOut)
		if err != nil {
			t.Fatalf("parse kustomize output: %v", err)
		}
		foundExtCM := false
		foundExtDep := false
		for _, d := range docs {
			k := d.GetKind()
			n := d.GetName()
			if k == "ConfigMap" && n == "ext-mock-admission-check-crds" {
				foundExtCM = true
			}
			if k == "Deployment" && slices.Contains(ext.DeploymentNames, n) {
				foundExtDep = true
			}
		}
		if !foundExtCM || !foundExtDep {
			t.Errorf("expected extension ConfigMap (%v) and Deployment (%v) in kustomize output", foundExtCM, foundExtDep)
		}
	}
}

func TestExtensionValidationCollisionsAndOverrides(t *testing.T) {
	writeExt := func(dir, name, extraSpec, deployYAML string) string {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(dir, "dep.yaml"), []byte(deployYAML), 0o644)
		extYAML := "apiVersion: kueue-optimizer.gke.io/v1alpha1\nkind: ChamberExtension\nmetadata:\n  name: " + name + "\nspec:\n  deployments:\n  - dep.yaml\n" + extraSpec
		p := filepath.Join(dir, "extension.yaml")
		_ = os.WriteFile(p, []byte(extYAML), 0o644)
		return p
	}

	// Disallowed host RBAC kind rejected.
	rbacDir := filepath.Join(t.TempDir(), "rbac")
	pRBAC := writeExt(rbacDir, "bad-rbac", "", `apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: my-role
rules: []
`)
	if _, err := LoadChamberExtension(pRBAC); err == nil || !strings.Contains(err.Error(), "disallowed") {
		t.Errorf("expected disallowed RBAC error, got %v", err)
	}

	// Core chamber resource name collision rejected.
	coreDir := filepath.Join(t.TempDir(), "core")
	pCore := writeExt(coreDir, "bad-core", "", `apiVersion: apps/v1
kind: Deployment
metadata:
  name: kueue-controller-manager
spec:
  template:
    spec:
      containers:
      - name: c
        image: busybox
`)
	if _, err := LoadChamberExtension(pCore); err == nil || !strings.Contains(err.Error(), "collides with core") {
		t.Errorf("expected core resource collision error, got %v", err)
	}

	// Multi-container ambiguity and EXT:DEP/CTR disambiguation.
	goodDir := filepath.Join(t.TempDir(), "good")
	pGood := writeExt(goodDir, "ext-a", "", `apiVersion: apps/v1
kind: Deployment
metadata:
  name: my-ctrl
spec:
  template:
    spec:
      containers:
      - name: manager
        image: myorg/ctrl:v1
      - name: sidecar
        image: myorg/sidecar:v1
---
apiVersion: v1
kind: Service
metadata:
  name: my-ctrl-svc
spec:
  ports:
  - port: 8443
`)
	if _, err := LoadChamberExtensions(nil, []string{"my-ctrl=img:dev"}); err == nil {
		t.Errorf("expected error for --extension-image without --extension")
	}
	if _, err := LoadChamberExtensions([]string{pGood}, []string{"my-ctrl=img:dev"}); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Errorf("expected ambiguity error for multi-container Deployment, got %v", err)
	}
	exts, err := LoadChamberExtensions([]string{pGood}, []string{"ext-a:my-ctrl/manager=local-ctrl:dev"})
	if err != nil {
		t.Fatalf("disambiguated override failed: %v", err)
	}
	if !exts[0].OverriddenContainers[[2]string{"my-ctrl", "manager"}] {
		t.Errorf("expected overridden container tracked")
	}
	sans, err := CollectExtensionPKISANs(exts, "chamber-01")
	if err != nil {
		t.Fatalf("CollectExtensionPKISANs: %v", err)
	}
	if !slices.Contains(sans, "my-ctrl-svc.chamber-01.svc.cluster.local") {
		t.Errorf("missing host Service SAN in %v", sans)
	}

	// schema.OrderNamespacesFirst + RenderExtensionBootstrapYAML.
	bootDocs := []*unstructured.Unstructured{
		{Object: map[string]any{"apiVersion": "v1", "kind": "Service", "metadata": map[string]any{"name": "s", "namespace": "ns-a"}, "caBundle": "__KWOK_CA_BUNDLE__"}},
		{Object: map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "ns-a"}}},
	}
	ordered := schema.OrderNamespacesFirst(bootDocs)
	if ordered[0].GetKind() != "Namespace" {
		t.Errorf("expected Namespace first, got %v", ordered[0].GetKind())
	}
	bootYAML, err := RenderExtensionBootstrapYAML(bootDocs, []byte("CA-PEM"))
	if err != nil {
		t.Fatalf("RenderExtensionBootstrapYAML: %v", err)
	}
	if strings.Contains(bootYAML, "__KWOK_CA_BUNDLE__") {
		t.Errorf("expected placeholder substituted in bootstrap YAML")
	}
}

func TestRenderExtensionHostManifestsMalformedDeploymentError(t *testing.T) {
	if docs, err := RenderExtensionHostManifests(nil, nil); err != nil || docs != nil {
		t.Fatalf("RenderExtensionHostManifests(nil) = (%v, %v), want (nil, nil)", docs, err)
	}

	ext := &ChamberExtension{
		Name: "broken-ext",
		HostDocs: []*unstructured.Unstructured{
			{Object: map[string]any{
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
				"metadata":   map[string]any{"name": "bad-ctrl"},
				"spec": map[string]any{
					"replicas": "not-an-integer",
				},
			}},
		},
	}
	rendered, err := RenderExtensionHostManifests(ext, nil)
	if err == nil {
		t.Fatalf("expected RenderExtensionHostManifests to fail on malformed Deployment, got %d rendered docs", len(rendered))
	}
	if !strings.Contains(err.Error(), "broken-ext") || !strings.Contains(err.Error(), "bad-ctrl") {
		t.Errorf("expected error mentioning extension and Deployment name, got: %v", err)
	}
}
