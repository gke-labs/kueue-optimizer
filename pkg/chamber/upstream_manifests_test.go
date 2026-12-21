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
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestUpstreamRenderNodesPatchConfigAndHeartbeat(t *testing.T) {
	// 1. RenderKWOKNodes
	zero, err := RenderKWOKNodes(0, 4, 16)
	if err != nil || zero != ApacheYAMLHeader {
		t.Fatalf("RenderKWOKNodes(0): got err=%v", err)
	}
	if _, err := RenderKWOKNodes(257, 4, 16); err == nil {
		t.Errorf("expected error for nodeCount > 256")
	}
	three, err := RenderKWOKNodes(3, 8, 32)
	if err != nil {
		t.Fatalf("RenderKWOKNodes(3): %v", err)
	}
	if !strings.HasPrefix(three, "# Copyright 2026 Google LLC") {
		t.Errorf("missing Apache header")
	}
	nodeDocs, err := schema.ParseYAMLUnstructured(three)
	if err != nil || len(nodeDocs) != 3 {
		t.Fatalf("parsed nodes = %d, err=%v", len(nodeDocs), err)
	}
	if got, _, _ := unstructured.NestedString(nodeDocs[2].Object, "spec", "podCIDR"); got != "10.244.2.0/24" {
		t.Errorf("unexpected podCIDR: %q (%v)", got, nodeDocs[2].Object["spec"])
	}

	// 2. PatchKWOKConfig
	cfgPath := filepath.Join(t.TempDir(), "kwok.yaml")
	_ = os.WriteFile(cfgPath, []byte("kind: KwokConfiguration\noptions:\n  nodeLeaseParallelism: 1\n"), 0o644)
	if err := PatchKWOKConfig(cfgPath); err != nil {
		t.Fatalf("PatchKWOKConfig: %v", err)
	}
	gotCfg, _ := os.ReadFile(cfgPath)
	cfgStr := string(gotCfg)
	if !strings.Contains(cfgStr, "podPlayStageParallelism: 256") ||
		!strings.Contains(cfgStr, "podsOnNodeSyncParallelism: 64") ||
		!strings.Contains(cfgStr, "enableDebuggingHandlers: false") ||
		!strings.HasPrefix(cfgStr, "# Copyright 2026 Google LLC") {
		t.Errorf("unexpected kwok.yaml:\n%s", cfgStr)
	}

	// 3. UpdateKWOKHeartbeat preserves custom stages, comments, and literal block scalars.
	stagesPath := filepath.Join(t.TempDir(), "kwok-stages.yaml")
	initialStages := `# Custom stages header
apiVersion: kwok.x-k8s.io/v1alpha1
kind: Stage
metadata:
  name: node-initialize
spec:
  resourceRef:
    apiGroup: v1
    kind: Node
---
apiVersion: kwok.x-k8s.io/v1alpha1
kind: Stage
metadata:
  name: pod-complete
spec:
  next:
    statusTemplate: |
      phase: Succeeded
`
	_ = os.WriteFile(stagesPath, []byte(initialStages), 0o644)
	upstreamHB := `apiVersion: kwok.x-k8s.io/v1alpha1
kind: Stage
metadata:
  name: node-heartbeat-with-lease
spec:
  selector:
    matchExpressions:
    - key: .metadata.annotations["kwok.x-k8s.io/node"]
      operator: In
      values:
      - fake
  next:
    statusTemplate: |
      conditions:
      - type: Ready
        status: "True"
`
	if err := UpdateKWOKHeartbeat(stagesPath, upstreamHB); err != nil {
		t.Fatalf("UpdateKWOKHeartbeat: %v", err)
	}
	gotStages, _ := os.ReadFile(stagesPath)
	sText := string(gotStages)
	if !strings.Contains(sText, nodeFailedSelectorKey) {
		t.Errorf("expected node-failed selector injected:\n%s", sText)
	}
	if !strings.Contains(sText, "statusTemplate: |") {
		t.Errorf("expected literal block scalar preserved:\n%s", sText)
	}
	// Inserted immediately after node-initialize, before pod-complete.
	idxInit := strings.Index(sText, "name: node-initialize")
	idxHB := strings.Index(sText, "name: node-heartbeat-with-lease")
	idxPod := strings.Index(sText, "name: pod-complete")
	if !(idxInit < idxHB && idxHB < idxPod) {
		t.Errorf("expected heartbeat inserted between node-initialize and pod-complete")
	}
}

func TestTransformKueueAndJobSet(t *testing.T) {
	dir := t.TempDir()

	// Kueue transform test
	rawKueue := `apiVersion: v1
kind: Namespace
metadata:
  name: kueue-system
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: kueue-manager-config
data:
  controller_manager_config.yaml: |
    apiVersion: config.kueue.x-k8s.io/v1beta2
    kind: Configuration
---
apiVersion: v1
kind: Service
metadata:
  name: kueue-webhook-service
spec:
  selector:
    app: kueue
  ports:
  - port: 443
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: workloads.kueue.x-k8s.io
  annotations:
    cert-manager.io/inject-ca-from: kueue-system/cert
spec:
  conversion:
    strategy: Webhook
    webhook:
      clientConfig:
        service:
          port: 443
  versions:
  - name: v1beta2
    schema:
      openAPIV3Schema:
        description: "strip me"
        properties:
          spec:
            description: "strip me too"
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: clusterqueues.kueue.x-k8s.io
spec:
  versions: []
---
apiVersion: admissionregistration.k8s.io/v1
kind: MutatingWebhookConfiguration
metadata:
  name: kueue-mutating-webhook-configuration
webhooks:
- name: mpod.kb.io
  namespaceSelector:
    matchExpressions:
    - key: kubernetes.io/metadata.name
      operator: NotIn
      values:
      - kube-system
      - kueue-system
  clientConfig:
    service:
      port: 443
`
	rawKueuePath := filepath.Join(dir, "raw-kueue.yaml")
	_ = os.WriteFile(rawKueuePath, []byte(rawKueue), 0o644)

	outCfg := filepath.Join(dir, "kueue-cfg.yaml")
	outCRDs := filepath.Join(dir, "kueue-crds.yaml")
	outWL := filepath.Join(dir, "kueue-wl.json")
	outBoot := filepath.Join(dir, "kueue-boot.yaml")

	if err := TransformKueue(TransformKueueOptions{
		RawManifestPath:     rawKueuePath,
		CABundle:            "__KWOK_CA_BUNDLE__",
		ExternalName:        "kwok-kueue",
		OutConfigPath:       outCfg,
		OutCRDsPath:         outCRDs,
		OutWorkloadsCRDPath: outWL,
		OutBootstrapPath:    outBoot,
	}); err != nil {
		t.Fatalf("TransformKueue: %v", err)
	}
	wlRaw, _ := os.ReadFile(outWL)
	if strings.Contains(string(wlRaw), "strip me") || !strings.Contains(string(wlRaw), "__KWOK_CA_BUNDLE__") {
		t.Errorf("workloads CRD not properly transformed: %s", wlRaw)
	}
	bootRaw, _ := os.ReadFile(outBoot)
	if !strings.Contains(string(bootRaw), "externalName: kwok-kueue") ||
		!strings.Contains(string(bootRaw), initialPodLabelKey) ||
		!strings.Contains(string(bootRaw), schema.ChamberInfraNamespace) ||
		!strings.Contains(string(bootRaw), "kueue.x-k8s.io/exclude") ||
		!strings.Contains(string(bootRaw), "kueue-metrics-reader") {
		t.Errorf("bootstrap output missing expected transforms:\n%s", bootRaw)
	}

	// JobSet multi-CRD -> List JSON
	rawJobSet := `apiVersion: v1
kind: ConfigMap
metadata:
  name: jobset-manager-config
data:
  controller_manager_config.yaml: |
    apiVersion: config.jobset.x-k8s.io/v1alpha1
    kind: Configuration
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: jobsets.jobset.x-k8s.io
spec:
  versions: []
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: extra.jobset.x-k8s.io
spec:
  versions: []
`
	rawJSPath := filepath.Join(dir, "raw-js.yaml")
	_ = os.WriteFile(rawJSPath, []byte(rawJobSet), 0o644)
	jsCRDOut := filepath.Join(dir, "js-crds.json")
	if err := TransformJobSet(TransformJobSetOptions{
		RawManifestPath:  rawJSPath,
		CABundle:         "__KWOK_CA_BUNDLE__",
		ExternalName:     "kwok-jobset",
		OutConfigPath:    filepath.Join(dir, "js-cfg.yaml"),
		OutCRDsPath:      jsCRDOut,
		OutBootstrapPath: filepath.Join(dir, "js-boot.yaml"),
	}); err != nil {
		t.Fatalf("TransformJobSet: %v", err)
	}
	var listObj map[string]any
	jsCRDBytes, _ := os.ReadFile(jsCRDOut)
	if err := json.Unmarshal(jsCRDBytes, &listObj); err != nil {
		t.Fatalf("parse jobset crds JSON: %v", err)
	}
	if schema.AsString(listObj["kind"]) != "List" || len(schema.AsSlice(listObj["items"])) != 2 {
		t.Errorf("expected v1 List of 2 JobSet CRDs, got %v", listObj)
	}
}

func TestTransformKueueDeduplicatesAndSortsCRDs(t *testing.T) {
	dir := t.TempDir()
	rawKueue := `apiVersion: v1
kind: ConfigMap
metadata:
  name: kueue-manager-config
data:
  controller_manager_config.yaml: |
    apiVersion: config.kueue.x-k8s.io/v1beta2
    kind: Configuration
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: workloads.kueue.x-k8s.io
spec:
  versions: []
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: preemptionconfigs.kueue.x-k8s.io
spec:
  versions: []
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: admissionchecks.kueue.x-k8s.io
spec:
  versions: []
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: preemptionconfigs.kueue.x-k8s.io
spec:
  versions:
  - name: duplicate
`
	rawPath := filepath.Join(dir, "raw.yaml")
	if err := os.WriteFile(rawPath, []byte(rawKueue), 0o644); err != nil {
		t.Fatal(err)
	}
	outCRDs := filepath.Join(dir, "kueue-crds.yaml")
	if err := TransformKueue(TransformKueueOptions{
		RawManifestPath:     rawPath,
		CABundle:            "__KWOK_CA_BUNDLE__",
		ExternalName:        "kwok-kueue",
		OutConfigPath:       filepath.Join(dir, "cfg.yaml"),
		OutCRDsPath:         outCRDs,
		OutWorkloadsCRDPath: filepath.Join(dir, "wl.json"),
		OutBootstrapPath:    filepath.Join(dir, "boot.yaml"),
	}); err != nil {
		t.Fatalf("TransformKueue: %v", err)
	}
	raw, err := os.ReadFile(outCRDs)
	if err != nil {
		t.Fatal(err)
	}
	docs, err := schema.ParseYAMLUnstructured(string(raw))
	if err != nil {
		t.Fatalf("ParseYAMLUnstructured: %v", err)
	}
	var gotNames []string
	for _, d := range docs {
		gotNames = append(gotNames, d.GetName())
	}
	wantNames := []string{"admissionchecks.kueue.x-k8s.io", "preemptionconfigs.kueue.x-k8s.io"}
	if len(gotNames) != len(wantNames) || gotNames[0] != wantNames[0] || gotNames[1] != wantNames[1] {
		t.Fatalf("got CRD names %v, want %v", gotNames, wantNames)
	}
	if strings.Contains(string(raw), "duplicate") {
		t.Fatalf("expected first CRD occurrence to be kept on deduplication")
	}
}

func TestBundledKueueCRDsIncludeAlphaCRDs(t *testing.T) {
	deployDir, _ := ResolveDeployDir()
	crdPath := filepath.Join(deployDir, "base", "manifests", "kueue-crds.yaml")
	raw, err := os.ReadFile(crdPath)
	if err != nil {
		t.Skipf("deploy/base/manifests/kueue-crds.yaml not found at %q: %v", crdPath, err)
	}
	if len(raw) >= 512*1024 {
		t.Errorf("kueue-crds.yaml size %d bytes exceeds 512 KiB budget", len(raw))
	}
	docs, err := schema.ParseYAMLUnstructured(string(raw))
	if err != nil {
		t.Fatalf("parse kueue-crds.yaml: %v", err)
	}
	seen := make(map[string]bool, len(docs))
	for _, d := range docs {
		name := d.GetName()
		if seen[name] {
			t.Errorf("duplicate CRD %q in kueue-crds.yaml", name)
		}
		seen[name] = true
	}
	for gate, reqCRDs := range KueueFeatureGateRequiredCRDs {
		for _, crd := range reqCRDs {
			if !seen[crd] {
				t.Errorf("bundled kueue-crds.yaml missing %q required by feature gate %q", crd, gate)
			}
		}
	}
}
