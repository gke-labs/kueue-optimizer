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
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestPatchChamberResourceProfileAndGOMEMLIMIT(t *testing.T) {
	deployDir, _ := ResolveDeployDir()
	baseSrc := filepath.Join(deployDir, "base")
	if _, err := os.Stat(filepath.Join(baseSrc, "kustomization.yaml")); err != nil {
		t.Skipf("deploy/base not found at %q: %v", baseSrc, err)
	}

	tmpBase := filepath.Join(t.TempDir(), "base")
	if err := copyDirRecursive(baseSrc, tmpBase); err != nil {
		t.Fatalf("copy deploy/base: %v", err)
	}

	// Shrink registry memory limit to 32Mi before applying small profile to verify clamping.
	if err := PatchRegistryManifest(tmpBase, 30555, "32Mi"); err != nil {
		t.Fatalf("PatchRegistryManifest: %v", err)
	}
	if err := PatchChamberResourceProfile(tmpBase, "small"); err != nil {
		t.Fatalf("PatchChamberResourceProfile(small): %v", err)
	}

	// Verify kwok-kube-apiserver small requests shrink to 150m/256Mi while GOMEMLIMIT stays
	// anchored to limits.memory (21Gi * 0.8 > 9GiB, so 9GiB is preserved rather than throttled to 205MiB).
	apiBytes, err := os.ReadFile(filepath.Join(tmpBase, "kube-apiserver.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	apiDocs, err := schema.ParseYAMLUnstructured(string(apiBytes))
	if err != nil {
		t.Fatal(err)
	}
	foundAPI := false
	for _, d := range apiDocs {
		if d.GetKind() != "Deployment" || d.GetName() != "kwok-kube-apiserver" {
			continue
		}
		foundAPI = true
		ctrs, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "containers")
		ctr := schema.AsMap(ctrs[0])
		reqs := schema.AsMap(schema.AsMap(ctr["resources"])["requests"])
		if schema.FormatScalar(reqs["cpu"]) != "150m" || schema.FormatScalar(reqs["memory"]) != "256Mi" {
			t.Errorf("apiserver small requests = %v, want 150m/256Mi", reqs)
		}
		gotGOMEM := ""
		for _, em := range schema.SliceOfMaps(ctr["env"]) {
			if schema.FormatScalar(em["name"]) == "GOMEMLIMIT" {
				gotGOMEM = schema.FormatScalar(em["value"])
			}
		}
		if gotGOMEM != "9GiB" {
			t.Errorf("apiserver GOMEMLIMIT = %q, want 9GiB (unchanged by --resource-profile small)", gotGOMEM)
		}
	}
	if !foundAPI {
		t.Fatalf("kwok-kube-apiserver Deployment not found")
	}

	// Verify kwok-registry clamped 64Mi small request down to 32Mi limit AND reserved headroom
	// below limits.memory (24Mi emptyDir.sizeLimit < 32Mi limits.memory) to prevent OOMKill.
	regBytes, err := os.ReadFile(filepath.Join(tmpBase, "registry.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	regDocs, err := schema.ParseYAMLUnstructured(string(regBytes))
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range regDocs {
		if d.GetKind() == "Service" && d.GetName() == "kwok-registry" {
			ports, _, _ := unstructured.NestedSlice(d.Object, "spec", "ports")
			np, _ := schema.AsInt(schema.AsMap(ports[0])["nodePort"])
			if np != 30555 {
				t.Errorf("registry Service nodePort = %d, want 30555", np)
			}
		}
		if d.GetKind() == "Deployment" && d.GetName() == "kwok-registry" {
			podSpec, _, _ := unstructured.NestedMap(d.Object, "spec", "template", "spec")
			ctrs := schema.AsSlice(podSpec["containers"])
			reqs := schema.AsMap(schema.AsMap(schema.AsMap(ctrs[0])["resources"])["requests"])
			if schema.FormatScalar(reqs["memory"]) != "32Mi" || schema.FormatScalar(reqs["cpu"]) != "25m" {
				t.Errorf("registry small clamped requests = %v, want 25m/32Mi", reqs)
			}
			vols := schema.SliceOfMaps(podSpec["volumes"])
			if len(vols) == 0 {
				t.Fatalf("registry volumes missing")
			}
			sizeLim := schema.FormatScalar(schema.AsMap(vols[0]["emptyDir"])["sizeLimit"])
			if sizeLim != "24Mi" {
				t.Errorf("registry emptyDir.sizeLimit = %q, want 24Mi (< 32Mi limits.memory)", sizeLim)
			}
		}
	}
	for _, tc := range []struct {
		in   string
		want string
	}{
		{"4Gi", "3584Mi"},
		{"1Mi", "768Ki"},
		{"512Ki", "384Ki"},
		{"2M", "1465Ki"},
	} {
		got, err := registryTmpfsSizeLimit(tc.in)
		if err != nil {
			t.Errorf("registryTmpfsSizeLimit(%q) unexpected error: %v", tc.in, err)
		} else if got != tc.want {
			t.Errorf("registryTmpfsSizeLimit(%q) = %q, want %q", tc.in, got, tc.want)
		}
		if schema.ParseK8sQuantity(got, "memory") >= schema.ParseK8sQuantity(tc.in, "memory") {
			t.Errorf("registryTmpfsSizeLimit(%q) = %q must be strictly below limit", tc.in, got)
		}
	}
	for _, bad := range []string{"bogus", "0", "-1Gi", "1Ki"} {
		if _, err := registryTmpfsSizeLimit(bad); err == nil {
			t.Errorf("registryTmpfsSizeLimit(%q) = nil error, want error", bad)
		}
		if err := PatchRegistryManifest(tmpBase, 30555, bad); err == nil {
			t.Errorf("PatchRegistryManifest(%q) = nil error, want error", bad)
		}
	}
}

func TestEtcdManifestPeriodicCompaction(t *testing.T) {
	deployDir, _ := ResolveDeployDir()
	cases := []struct {
		name           string
		relPath        string
		deploymentName string
		containerField string
		containerName  string
	}{
		{
			name:           "multi-pod",
			relPath:        filepath.Join("base", "etcd.yaml"),
			deploymentName: "kwok-etcd",
			containerField: "containers",
			containerName:  "etcd",
		},
		{
			name:           "single-pod",
			relPath:        filepath.Join("single-pod", "chamber.yaml"),
			deploymentName: "kwok-chamber",
			containerField: "initContainers",
			containerName:  "etcd",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(deployDir, tc.relPath)
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Skipf("%s not found at %q: %v", tc.relPath, path, err)
			}
			docs, err := schema.ParseYAMLUnstructured(string(raw))
			if err != nil {
				t.Fatalf("parse %s: %v", tc.relPath, err)
			}
			var dep *unstructured.Unstructured
			for _, d := range docs {
				if d.GetKind() == "Deployment" && d.GetName() == tc.deploymentName {
					dep = d
					break
				}
			}
			if dep == nil {
				t.Fatalf("Deployment/%s not found in %s", tc.deploymentName, tc.relPath)
			}
			rawCtrs, _, _ := unstructured.NestedSlice(dep.Object, "spec", "template", "spec", tc.containerField)
			var etcdCtr map[string]any
			for _, c := range schema.SliceOfMaps(rawCtrs) {
				if schema.FormatScalar(c["name"]) == tc.containerName {
					etcdCtr = c
					break
				}
			}
			if etcdCtr == nil {
				t.Fatalf("%s container %q not found in %s", tc.containerField, tc.containerName, tc.relPath)
			}
			var args []string
			for _, a := range schema.AsSlice(etcdCtr["args"]) {
				args = append(args, schema.FormatScalar(a))
			}
			if !slices.Contains(args, "--auto-compaction-mode=periodic") {
				t.Errorf("%s etcd args %v missing --auto-compaction-mode=periodic", tc.relPath, args)
			}
			if !slices.Contains(args, "--auto-compaction-retention=2m") {
				t.Errorf("%s etcd args %v missing --auto-compaction-retention=2m", tc.relPath, args)
			}
			if slices.Contains(args, "--auto-compaction-retention=1") {
				t.Errorf("%s etcd args %v still contains hourly --auto-compaction-retention=1", tc.relPath, args)
			}
		})
	}
}

func TestRenderKueueControllerConfigPreservesHeaderAndSiblings(t *testing.T) {
	dir := t.TempDir()
	cfgDir := filepath.Join(dir, "config")
	if err := os.MkdirAll(cfgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	orig := ApacheYAMLHeader + `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
integrations:
  frameworks:
  - batch/job
  - kubeflow.org/mpijob
  podOptions:
    namespaceSelector:
      matchLabels:
        keep: "yes"
fairSharing:
  preemptionStrategies:
  - LessThanOrEqualToFinalShare
internalCertManagement:
  enable: false
`
	cfgPath := filepath.Join(cfgDir, "controller_manager_config.yaml")
	if err := os.WriteFile(cfgPath, []byte(orig), 0o644); err != nil {
		t.Fatal(err)
	}

	enableFS := true
	enWFPR := true
	maxRun := 120.0
	wfpr, err := ResolveWaitForPodsReadyConfig(ResolveWaitForPodsReadyOptions{
		Enabled:       &enWFPR,
		RawTimeout:    "10m",
		Speedup:       10.0,
		MaxRunSeconds: &maxRun,
	})
	if err != nil {
		t.Fatalf("ResolveWaitForPodsReadyConfig: %v", err)
	}
	afs, err := ResolveAdmissionFairSharingConfig(ResolveAdmissionFairSharingOptions{
		RawUsageHalfLife:         "2m",
		RawUsageSamplingInterval: "1m",
		ResourceWeights:          "cpu=2,nvidia.com/gpu=10",
		Speedup:                  10.0,
	})
	if err != nil {
		t.Fatalf("ResolveAdmissionFairSharingConfig: %v", err)
	}

	rendered, sanitizedFG, warnings, err := RenderKueueControllerConfig(dir, RenderKueueControllerConfigOptions{
		EnableFairSharing:       &enableFS,
		FairSharingStrategies:   []string{"LessThanInitialShare"},
		SetAFS:                  true,
		AFSConfig:               afs,
		SetWFPR:                 true,
		WFPRConfig:              wfpr,
		SetFeatureGates:         true,
		FeatureGates:            map[string]bool{"KueueDRAIntegrationDeviceTaints": true, "TLSOptions": false, "UnknownRemovedGate": true},
		EmitFeatureGateWarnings: false,
		IntegrationsFrameworks:  []string{"batch/job", "pod"},
	})
	if err != nil {
		t.Fatalf("RenderKueueControllerConfig: %v", err)
	}
	if !strings.HasPrefix(rendered, "# Copyright 2026 Google LLC") {
		t.Errorf("expected Apache header preserved in rendered config")
	}
	// Verify internalCertManagement stays at the bottom.
	icIdx := strings.Index(rendered, "internalCertManagement:")
	fgIdx := strings.Index(rendered, "featureGates:")
	if icIdx < 0 || fgIdx < 0 || icIdx < fgIdx {
		t.Errorf("expected internalCertManagement after featureGates:\n%s", rendered)
	}
	// Verify transitive ancestors auto-enabled and GA-locked / unknown dropped.
	if !sanitizedFG["KueueDRAIntegrationDeviceTaints"] || !sanitizedFG["KueueDRADeviceFeasibility"] {
		t.Errorf("expected transitive default-off ancestor KueueDRADeviceFeasibility auto-enabled, got %v", sanitizedFG)
	}
	if _, has := sanitizedFG["TLSOptions"]; has {
		t.Errorf("expected GA-locked TLSOptions dropped, got %v", sanitizedFG)
	}
	if _, has := sanitizedFG["UnknownRemovedGate"]; has {
		t.Errorf("expected unknown gate dropped, got %v", sanitizedFG)
	}
	if len(warnings) < 2 {
		t.Errorf("expected >= 2 feature gate warnings, got %v", warnings)
	}

	docs, err := schema.ParseYAMLUnstructured(rendered)
	if err != nil || len(docs) != 1 {
		t.Fatalf("re-parse rendered config: len=%d err=%v", len(docs), err)
	}
	cfg := docs[0].Object
	// Sibling integrations.podOptions preserved.
	if schema.AsMap(schema.AsMap(cfg["integrations"])["podOptions"]) == nil {
		t.Errorf("integrations.podOptions sibling key was lost")
	}
	if gotFws := schema.AsSlice(schema.AsMap(cfg["integrations"])["frameworks"]); len(gotFws) != 2 {
		t.Errorf("integrations.frameworks = %v, want 2 entries", gotFws)
	}
	if schema.AsMap(cfg["admissionFairSharing"]) == nil {
		t.Errorf("admissionFairSharing block missing")
	}
	if schema.AsMap(cfg["waitForPodsReady"]) == nil {
		t.Errorf("waitForPodsReady block missing")
	}
}

func TestFeatureGateSanitizationAndDiscovery(t *testing.T) {
	// Transitive ancestor disabled drops child.
	cleaned, warns := SanitizeKueueFeatureGates(map[string]bool{
		"TopologyAwareScheduling":         false,
		"KueueDRAIntegrationDeviceTaints": true,
	}, "", false)
	if _, exists := cleaned["KueueDRAIntegrationDeviceTaints"]; exists {
		t.Errorf("expected child gate dropped when transitive ancestor TopologyAwareScheduling=false: %v", cleaned)
	}
	if len(warns) == 0 {
		t.Errorf("expected warning for dropped child gate")
	}

	// Discover from synthetic source checkout.
	srcDir := t.TempDir()
	fgFile := filepath.Join(srcDir, "pkg", "features", "kube_features.go")
	if err := os.MkdirAll(filepath.Dir(fgFile), 0o755); err != nil {
		t.Fatal(err)
	}
	sampleGo := `package features
const (
	CustomExperimentalGate featuregate.Feature = "CustomExperimentalGate"
	LockedGate featuregate.Feature = "LockedGate"
	OldSunsetGate featuregate.Feature = "OldSunsetGate"
)
var defaultVersionedFeatureGates = map[featuregate.Feature]featuregate.VersionedSpecs{
	CustomExperimentalGate: {
		{Version: version.MustParse("0.20"), Default: false, PreRelease: featuregate.Alpha},
	},
	LockedGate: {
		{Version: version.MustParse("0.20"), Default: true, PreRelease: featuregate.GA, LockToDefault: true},
	},
	OldSunsetGate: {
		{Version: version.MustParse("0.20"), Default: false, PreRelease: featuregate.Deprecated},
	},
}
`
	if err := os.WriteFile(fgFile, []byte(sampleGo), 0o644); err != nil {
		t.Fatal(err)
	}
	disc, ok := DiscoverKueueFeatureGatesFromSource(srcDir)
	if !ok {
		t.Fatalf("DiscoverKueueFeatureGatesFromSource failed")
	}
	if !disc.Known["CustomExperimentalGate"] || !disc.DefaultOff["CustomExperimentalGate"] {
		t.Errorf("unexpected CustomExperimentalGate discovery: %+v", disc)
	}
	if !disc.Locked["LockedGate"] {
		t.Errorf("expected LockedGate in Locked map")
	}
	if _, isDep := disc.Deprecated["OldSunsetGate"]; !isDep {
		t.Errorf("expected OldSunsetGate in Deprecated map")
	}
}

func TestParseKueueConfigurationPayloadLegacyAndValidation(t *testing.T) {
	// Legacy v1beta1 waitForPodsReady.enable=false converts to DisableWaitForPodsReady=true.
	parsed, err := ParseKueueConfigurationPayload(map[string]any{
		"apiVersion": "config.kueue.x-k8s.io/v1beta1",
		"kind":       "Configuration",
		"waitForPodsReady": map[string]any{
			"enable": false,
		},
		"fairSharing": map[string]any{
			"preemptionStrategies": []any{"LessThanInitialShare"},
		},
	}, "test")
	if err != nil {
		t.Fatalf("ParseKueueConfigurationPayload: %v", err)
	}
	if !parsed.FeatureGates["DisableWaitForPodsReady"] {
		t.Errorf("expected DisableWaitForPodsReady=true from legacy v1beta1 enable:false")
	}
	if !parsed.FairSharingEnabled || !slices.Equal(parsed.FairSharingStrategies, []string{"LessThanInitialShare"}) {
		t.Errorf("unexpected FairSharing: enabled=%v strategies=%v", parsed.FairSharingEnabled, parsed.FairSharingStrategies)
	}

	// Reject boolean weights / invalid strategies.
	if _, err := ParseAFSResourceWeights(map[string]any{"cpu": true}, "test"); err == nil {
		t.Errorf("expected error for boolean AFS weight")
	}
	if _, err := ParseFairSharingStrategies([]string{"InvalidStrat"}, "test"); err == nil {
		t.Errorf("expected error for invalid fair sharing strategy")
	}
}

func TestPatchKustomizeKueueImageAndManifestBuilders(t *testing.T) {
	dir := t.TempDir()
	kueueYAML := `apiVersion: apps/v1
kind: Deployment
metadata:
  name: kueue-controller-manager
spec:
  template:
    spec:
      containers:
      - name: manager
        image: us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue:main
        imagePullPolicy: IfNotPresent
`
	kustYAML := `apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
images:
- name: us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue
  newTag: old
`
	_ = os.WriteFile(filepath.Join(dir, "kueue.yaml"), []byte(kueueYAML), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "kustomization.yaml"), []byte(kustYAML), 0o644)

	if err := PatchKustomizeKueueImage(dir, "localhost:30500/kueue:dev@sha256:abc"); err != nil {
		t.Fatalf("PatchKustomizeKueueImage: %v", err)
	}
	gotKueue, _ := os.ReadFile(filepath.Join(dir, "kueue.yaml"))
	if !strings.Contains(string(gotKueue), "localhost:30500/kueue:dev@sha256:abc") || !strings.Contains(string(gotKueue), "imagePullPolicy: Always") {
		t.Errorf("unexpected kueue.yaml:\n%s", gotKueue)
	}
	gotKust, _ := os.ReadFile(filepath.Join(dir, "kustomization.yaml"))
	if strings.Contains(string(gotKust), "images:") {
		t.Errorf("expected images block popped from kustomization.yaml:\n%s", gotKust)
	}

	// Builders smoke checks.
	if BuildRuntimeClassManifest("rc", "gvisor").Handler != "gvisor" {
		t.Errorf("unexpected RuntimeClass manifest")
	}
	if BuildPriorityClassManifest("pc", 100, false, "desc").Kind != "PriorityClass" {
		t.Errorf("unexpected PriorityClass manifest")
	}
}

func TestParseKueueConfigurationPreservesEmptyAFS(t *testing.T) {
	parsed, err := ParseKueueConfigurationPayload(map[string]any{
		"apiVersion":           "config.kueue.x-k8s.io/v1beta2",
		"kind":                 "Configuration",
		"admissionFairSharing": map[string]any{},
	}, "empty-afs")
	if err != nil {
		t.Fatalf("ParseKueueConfigurationPayload(empty AFS): %v", err)
	}
	if parsed.AFSRaw == nil || len(parsed.AFSRaw) != 0 {
		t.Fatalf("expected non-nil empty AFSRaw for admissionFairSharing: {}, got %#v", parsed.AFSRaw)
	}
	afsCfg, err := ResolveAdmissionFairSharingConfig(ResolveAdmissionFairSharingOptions{
		ScenarioAFS: parsed.AFSRaw,
		Speedup:     1.0,
	})
	if err != nil {
		t.Fatalf("ResolveAdmissionFairSharingConfig(empty AFS): %v", err)
	}
	if !afsCfg.Enabled {
		t.Fatalf("expected AFS enabled with Kueue defaults for admissionFairSharing: {}, got disabled")
	}
	if len(afsCfg.ToKueueMap()) == 0 {
		t.Fatalf("expected non-empty ToKueueMap for default-enabled AFS")
	}

	for _, tc := range []struct {
		name string
		doc  map[string]any
	}{
		{"null", map[string]any{"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration", "admissionFairSharing": nil}},
		{"omitted", map[string]any{"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration"}},
	} {
		p, err := ParseKueueConfigurationPayload(tc.doc, tc.name)
		if err != nil {
			t.Fatalf("ParseKueueConfigurationPayload(%s): %v", tc.name, err)
		}
		if p.AFSRaw != nil {
			t.Errorf("%s: expected nil AFSRaw, got %#v", tc.name, p.AFSRaw)
		}
		cfg, err := ResolveAdmissionFairSharingConfig(ResolveAdmissionFairSharingOptions{ScenarioAFS: p.AFSRaw, Speedup: 1.0})
		if err != nil || cfg.Enabled {
			t.Errorf("%s: expected AFS disabled, got enabled=%v err=%v", tc.name, cfg != nil && cfg.Enabled, err)
		}
	}
}

func TestManagedJobsNamespaceSelectorAndAFSNullSampling(t *testing.T) {
	// 1. ParseKueueConfigurationPayload preserves explicit empty {} while keeping null/omitted nil.
	parsedEmpty, err := ParseKueueConfigurationPayload(map[string]any{
		"apiVersion":                   "config.kueue.x-k8s.io/v1beta2",
		"kind":                         "Configuration",
		"managedJobsNamespaceSelector": map[string]any{},
	}, "empty-selector")
	if err != nil {
		t.Fatalf("ParseKueueConfigurationPayload(empty selector): %v", err)
	}
	if parsedEmpty.ManagedJobsNamespaceSelector == nil || len(parsedEmpty.ManagedJobsNamespaceSelector) != 0 {
		t.Fatalf("expected non-nil empty ManagedJobsNamespaceSelector, got %#v", parsedEmpty.ManagedJobsNamespaceSelector)
	}

	for _, tc := range []struct {
		name string
		doc  map[string]any
	}{
		{"null", map[string]any{"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration", "managedJobsNamespaceSelector": nil}},
		{"omitted", map[string]any{"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration"}},
	} {
		p, err := ParseKueueConfigurationPayload(tc.doc, tc.name)
		if err != nil {
			t.Fatalf("ParseKueueConfigurationPayload(%s): %v", tc.name, err)
		}
		if p.ManagedJobsNamespaceSelector != nil {
			t.Errorf("%s: expected nil ManagedJobsNamespaceSelector, got %#v", tc.name, p.ManagedJobsNamespaceSelector)
		}
	}

	// 2. RenderKueueControllerConfig emits `{}` for non-nil empty map and deletes key for nil.
	renderWith := func(set bool, sel map[string]any) (string, map[string]any) {
		t.Helper()
		dir := t.TempDir()
		cfgDir := filepath.Join(dir, "config")
		if err := os.MkdirAll(cfgDir, 0o755); err != nil {
			t.Fatal(err)
		}
		orig := `apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
managedJobsNamespaceSelector:
  matchLabels:
    team: alpha
internalCertManagement:
  enable: false
`
		if err := os.WriteFile(filepath.Join(cfgDir, "controller_manager_config.yaml"), []byte(orig), 0o644); err != nil {
			t.Fatal(err)
		}
		rendered, _, _, err := RenderKueueControllerConfig(dir, RenderKueueControllerConfigOptions{
			SetManagedJobsNamespaceSelector: set,
			ManagedJobsNamespaceSelector:    sel,
		})
		if err != nil {
			t.Fatalf("RenderKueueControllerConfig: %v", err)
		}
		docs, err := schema.ParseYAMLUnstructured(rendered)
		if err != nil || len(docs) != 1 {
			t.Fatalf("re-parse rendered config: len=%d err=%v", len(docs), err)
		}
		return rendered, docs[0].Object
	}

	renderedEmpty, docEmpty := renderWith(true, parsedEmpty.ManagedJobsNamespaceSelector)
	if !strings.Contains(renderedEmpty, "managedJobsNamespaceSelector: {}") {
		t.Errorf("expected rendered YAML to contain `managedJobsNamespaceSelector: {}`, got:\n%s", renderedEmpty)
	}
	rawSel, exists := docEmpty["managedJobsNamespaceSelector"]
	if !exists {
		t.Fatalf("expected managedJobsNamespaceSelector key present in re-parsed doc")
	}
	if m := schema.AsMap(rawSel); m == nil || len(m) != 0 {
		t.Errorf("expected re-parsed empty map for managedJobsNamespaceSelector, got %#v", rawSel)
	}

	_, docNil := renderWith(true, nil)
	if _, exists := docNil["managedJobsNamespaceSelector"]; exists {
		t.Errorf("expected managedJobsNamespaceSelector deleted when nil and SetManagedJobsNamespaceSelector=true, got %#v", docNil["managedJobsNamespaceSelector"])
	}

	_, docUnset := renderWith(false, nil)
	if schema.AsMap(docUnset["managedJobsNamespaceSelector"]) == nil {
		t.Errorf("expected existing managedJobsNamespaceSelector preserved when SetManagedJobsNamespaceSelector=false")
	}

	// 3. admissionFairSharing.usageSamplingInterval: null defaults to 5m (matching usageHalfLifeTime: null).
	afsDoc := map[string]any{
		"apiVersion": "config.kueue.x-k8s.io/v1beta2",
		"kind":       "Configuration",
		"admissionFairSharing": map[string]any{
			"usageHalfLifeTime":     nil,
			"usageSamplingInterval": nil,
		},
	}
	parsedAFS, err := ParseKueueConfigurationPayload(afsDoc, "afs-null-sampling")
	if err != nil {
		t.Fatalf("ParseKueueConfigurationPayload(afs-null-sampling): %v", err)
	}
	afsCfg, err := ResolveAdmissionFairSharingConfig(ResolveAdmissionFairSharingOptions{
		ScenarioAFS: parsedAFS.AFSRaw,
		Speedup:     1.0,
	})
	if err != nil {
		t.Fatalf("ResolveAdmissionFairSharingConfig(null sampling): %v", err)
	}
	if !afsCfg.Enabled || afsCfg.RawUsageHalfLifeSec != 0 || afsCfg.RawUsageSamplingIntervalSec != 300 {
		t.Errorf("unexpected AFS config for null fields: enabled=%v halfLife=%v sampling=%v, want (true, 0, 300)",
			afsCfg.Enabled, afsCfg.RawUsageHalfLifeSec, afsCfg.RawUsageSamplingIntervalSec)
	}
}

func TestFeatureGateTablesAndSourceDiscovery(t *testing.T) {
	cleaned, _ := SanitizeKueueFeatureGates(map[string]bool{
		"AssignQueueLabelsForPods":                     false,
		"RemoveFinalizersWithStrictPatch":              false,
		"TASHandleOverlappingFlavors":                  false,
		"TASProfileMixed":                              false,
		"MultiKueueManagerQuotaAutomation":             true,
		"TASReplaceNodeDueToNotReadyOverFixedTime":     true,
		"DeferRayServiceFinalizationForRedisCleanup":   true,
		"DisableWaitForPodsReady":                      true,
		"DQOLocalCapacityProvider":                     true,
		"AllowAddingPodTemplateTolerations":            false,
		"JobsWatchWorkloadPriorityClasses":             true,
		"ValidateEffectiveRequestsOnPodTemplateUpdate": true,
	}, "", false)

	for _, dropped := range []string{
		"AssignQueueLabelsForPods",
		"RemoveFinalizersWithStrictPatch",
		"TASHandleOverlappingFlavors",
		"TASProfileMixed",
		"MultiKueueManagerQuotaAutomation",
		"TASReplaceNodeDueToNotReadyOverFixedTime",
		"DeferRayServiceFinalizationForRedisCleanup",
	} {
		if _, ok := cleaned[dropped]; ok {
			t.Errorf("expected feature gate %q to be dropped, got %v", dropped, cleaned)
		}
	}
	if !cleaned["DisableWaitForPodsReady"] {
		t.Errorf("expected DisableWaitForPodsReady=true preserved (not treated as dropped deprecated gate), got %v", cleaned)
	}
	if !cleaned["DQOLocalCapacityProvider"] || !cleaned["DynamicQuotaOrchestration"] {
		t.Errorf("expected DQOLocalCapacityProvider=true and auto-enabled DynamicQuotaOrchestration=true, got %v", cleaned)
	}
	if v, ok := cleaned["AllowAddingPodTemplateTolerations"]; !ok || v {
		t.Errorf("expected AllowAddingPodTemplateTolerations=false preserved, got (%v, %v)", v, ok)
	}
	for _, kept := range []string{
		"JobsWatchWorkloadPriorityClasses",
		"ValidateEffectiveRequestsOnPodTemplateUpdate",
	} {
		if !cleaned[kept] {
			t.Errorf("expected feature gate %q=true preserved, got %v", kept, cleaned)
		}
	}

	// Verify internal consistency of the static fallback tables.
	checkTableInvariants := func(label string, known, locked, deprecated, defaultOff map[string]bool) {
		t.Helper()
		for g := range locked {
			if !known[g] {
				t.Errorf("%s: Locked gate %q missing from Known", label, g)
			}
			if _, ok := deprecated[g]; ok {
				t.Errorf("%s: gate %q present in both Locked and Deprecated", label, g)
			}
			if defaultOff[g] {
				t.Errorf("%s: gate %q present in both Locked and DefaultOff", label, g)
			}
		}
		for g := range deprecated {
			if !known[g] {
				t.Errorf("%s: Deprecated gate %q missing from Known", label, g)
			}
			if defaultOff[g] {
				t.Errorf("%s: gate %q present in both Deprecated and DefaultOff", label, g)
			}
		}
		for g := range defaultOff {
			if !known[g] {
				t.Errorf("%s: DefaultOff gate %q missing from Known", label, g)
			}
		}
	}
	checkTableInvariants("static", KnownKueueFeatureGates, LockedGAKueueFeatureGates, DeprecatedKueueFeatureGates, DefaultOffKueueFeatureGates)
	if !DefaultOffKueueFeatureGates["DisableWaitForPodsReady"] {
		t.Errorf("expected DisableWaitForPodsReady in DefaultOffKueueFeatureGates")
	}
	if _, ok := DeprecatedKueueFeatureGates["DisableWaitForPodsReady"]; ok {
		t.Errorf("DisableWaitForPodsReady must not be in DeprecatedKueueFeatureGates")
	}
	for child, parents := range KueueFeatureGateDependencies {
		if !KnownKueueFeatureGates[child] {
			t.Errorf("KueueFeatureGateDependencies child %q missing from KnownKueueFeatureGates", child)
		}
		for _, p := range parents {
			if !KnownKueueFeatureGates[p] {
				t.Errorf("KueueFeatureGateDependencies parent %q (of %q) missing from KnownKueueFeatureGates", p, child)
			}
		}
		if slices.Contains(allFeatureGateAncestors(child), child) {
			t.Errorf("KueueFeatureGateDependencies contains cycle involving %q", child)
		}
	}
	for gate := range KueueFeatureGateRequiredCRDs {
		if !KnownKueueFeatureGates[gate] {
			t.Errorf("KueueFeatureGateRequiredCRDs contains unknown gate %q", gate)
		}
	}

	// Verify DiscoverKueueFeatureGatesFromSource cleanly parses the pinned sigs.k8s.io/kueue
	// module's kube_features.go. Intentionally do NOT assert exact set equality against the
	// static tables above: Dependabot bumps sigs.k8s.io/kueue in go.mod independently of the
	// chamber image in deploy/base/kueue.yaml, and maybeRecoverKueueFeatureGates strips any
	// gate rejected at startup by the deployed Kueue image.
	cmd := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "sigs.k8s.io/kueue")
	cmd.Env = append(os.Environ(), "GOWORK=off")
	out, err := cmd.Output()
	if err != nil {
		t.Skipf("skipping module AST discovery check (go list sigs.k8s.io/kueue failed: %v)", err)
	}
	kueueDir := strings.TrimSpace(string(out))
	disc, ok := DiscoverKueueFeatureGatesFromSource(kueueDir)
	if !ok {
		t.Fatalf("DiscoverKueueFeatureGatesFromSource(%q) returned ok=false", kueueDir)
	}
	if len(disc.Known) < 100 {
		t.Errorf("DiscoverKueueFeatureGatesFromSource(%q) parsed only %d known gates, want >= 100", kueueDir, len(disc.Known))
	}
	if len(disc.DefaultOff) == 0 {
		t.Errorf("DiscoverKueueFeatureGatesFromSource(%q) parsed 0 default-off gates", kueueDir)
	}
	for _, coreGate := range []string{"TopologyAwareScheduling", "MultiKueue", "AdmissionFairSharing", "PartialAdmission"} {
		if !disc.Known[coreGate] {
			t.Errorf("DiscoverKueueFeatureGatesFromSource(%q) missing core gate %q", kueueDir, coreGate)
		}
	}
	checkTableInvariants("discovered", disc.Known, disc.Locked, disc.Deprecated, disc.DefaultOff)
}

func TestRenderKueueControllerConfigDisablesGatesWithMissingCRDs(t *testing.T) {
	writeStage := func(crdsYAML string) string {
		t.Helper()
		baseDst := t.TempDir()
		cfgDir := filepath.Join(baseDst, "config")
		manDir := filepath.Join(baseDst, "manifests")
		if err := os.MkdirAll(cfgDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(manDir, 0o755); err != nil {
			t.Fatal(err)
		}
		baseCfg := "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\n"
		if err := os.WriteFile(filepath.Join(cfgDir, "controller_manager_config.yaml"), []byte(baseCfg), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(manDir, "kueue-crds.yaml"), []byte(crdsYAML), 0o644); err != nil {
			t.Fatal(err)
		}
		return baseDst
	}

	minimalCRDs := `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: clusterqueues.kueue.x-k8s.io
`
	missingBase := writeStage(minimalCRDs)
	_, gotFG, warns, err := RenderKueueControllerConfig(missingBase, RenderKueueControllerConfigOptions{
		SetFeatureGates: true,
		FeatureGates: map[string]bool{
			"DynamicQuotaOrchestration": true,
			"DQOLocalCapacityProvider":  true,
			"ConfigurablePreemptions":   true,
		},
	})
	if err != nil {
		t.Fatalf("RenderKueueControllerConfig(missing CRDs): %v", err)
	}
	for _, g := range []string{"DynamicQuotaOrchestration", "DQOLocalCapacityProvider", "ConfigurablePreemptions"} {
		val, present := gotFG[g]
		if !present || val {
			t.Errorf("expected gate %q explicitly set to false when required CRD missing, got present=%v val=%v (all=%v)", g, present, val, gotFG)
		}
	}
	if len(warns) < 3 {
		t.Errorf("expected warnings for disabled gates, got %v", warns)
	}

	fullCRDs := minimalCRDs + `---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: dynamicquotaorchestrators.kueue.x-k8s.io
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: capacityproviders.kueue.x-k8s.io
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: preemptionconfigs.kueue.x-k8s.io
`
	fullBase := writeStage(fullCRDs)
	_, gotFGFull, warnsFull, err := RenderKueueControllerConfig(fullBase, RenderKueueControllerConfigOptions{
		SetFeatureGates: true,
		FeatureGates: map[string]bool{
			"DynamicQuotaOrchestration": true,
			"DQOLocalCapacityProvider":  true,
			"ConfigurablePreemptions":   true,
		},
	})
	if err != nil {
		t.Fatalf("RenderKueueControllerConfig(full CRDs): %v", err)
	}
	for _, g := range []string{"DynamicQuotaOrchestration", "DQOLocalCapacityProvider", "ConfigurablePreemptions"} {
		if !gotFGFull[g] {
			t.Errorf("expected gate %q to remain true when required CRDs are bundled, got %v (warns=%v)", g, gotFGFull, warnsFull)
		}
	}

	partialDQOCRDs := minimalCRDs + `---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: dynamicquotaorchestrators.kueue.x-k8s.io
`
	partialBase := writeStage(partialDQOCRDs)
	_, gotFGPartial, warnsPartial, err := RenderKueueControllerConfig(partialBase, RenderKueueControllerConfigOptions{
		SetFeatureGates: true,
		FeatureGates: map[string]bool{
			"DynamicQuotaOrchestration": true,
		},
	})
	if err != nil {
		t.Fatalf("RenderKueueControllerConfig(partial DQO CRDs): %v", err)
	}
	if val, present := gotFGPartial["DynamicQuotaOrchestration"]; !present || val {
		t.Errorf("expected DynamicQuotaOrchestration disabled when capacityproviders CRD is missing, got present=%v val=%v", present, val)
	}
	if !strings.Contains(strings.Join(warnsPartial, "\n"), "capacityproviders.kueue.x-k8s.io") {
		t.Errorf("expected warning mentioning capacityproviders.kueue.x-k8s.io, got %v", warnsPartial)
	}

	_, _, _, gotStripped, strictErr := RenderKueueControllerConfigDetailed(partialBase, RenderKueueControllerConfigOptions{
		SetFeatureGates:    true,
		StrictFeatureGates: true,
		FeatureGates: map[string]bool{
			"DynamicQuotaOrchestration": true,
		},
	})
	if !errors.Is(strictErr, ErrStrictFeatureGateRejected) {
		t.Errorf("expected ErrStrictFeatureGateRejected when required CRD is missing under StrictFeatureGates, got %v", strictErr)
	}
	if len(gotStripped) == 0 || !strings.Contains(gotStripped[0], "capacityproviders.kueue.x-k8s.io") {
		t.Errorf("expected stripped summary mentioning missing capacityproviders CRD, got %v", gotStripped)
	}
}

func TestRenderKueueControllerConfigPrunesAutoEnabledParentsOnMissingCRD(t *testing.T) {
	writeStage := func(crdNames ...string) string {
		t.Helper()
		baseDst := t.TempDir()
		cfgDir := filepath.Join(baseDst, "config")
		manDir := filepath.Join(baseDst, "manifests")
		if err := os.MkdirAll(cfgDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(manDir, 0o755); err != nil {
			t.Fatal(err)
		}
		baseCfg := "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\n"
		if err := os.WriteFile(filepath.Join(cfgDir, "controller_manager_config.yaml"), []byte(baseCfg), 0o644); err != nil {
			t.Fatal(err)
		}
		var docs []string
		for _, name := range crdNames {
			docs = append(docs, "apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata:\n  name: "+name+"\n")
		}
		if err := os.WriteFile(filepath.Join(manDir, "kueue-crds.yaml"), []byte(strings.Join(docs, "---\n")), 0o644); err != nil {
			t.Fatal(err)
		}
		return baseDst
	}

	// 1. Child CRD missing while parent CRD is present: auto-enabled parent is pruned without warning.
	baseChildMissing := writeStage("preemptionconfigs.kueue.x-k8s.io")
	_, gotFG, warns, err := RenderKueueControllerConfig(baseChildMissing, RenderKueueControllerConfigOptions{
		SetFeatureGates: true,
		FeatureGates: map[string]bool{
			"ConfigurablePreemptionLimits": true,
		},
	})
	if err != nil {
		t.Fatalf("case 1 RenderKueueControllerConfig: %v", err)
	}
	if val, present := gotFG["ConfigurablePreemptionLimits"]; !present || val {
		t.Errorf("case 1: expected ConfigurablePreemptionLimits=false, got present=%v val=%v (all=%v)", present, val, gotFG)
	}
	if _, present := gotFG["ConfigurablePreemptions"]; present {
		t.Errorf("case 1: expected auto-enabled ConfigurablePreemptions pruned, got %v", gotFG)
	}
	if len(warns) != 1 || !strings.Contains(warns[0], "preemptionlimits.kueue.x-k8s.io") || strings.Contains(warns[0], "ConfigurablePreemptions") {
		t.Errorf("case 1: expected single warning for preemptionlimits without ConfigurablePreemptions, got %v", warns)
	}

	// 2. Parent CRD missing when caller passes only child: no extra warning or =false for auto-enabled parent.
	baseParentMissing := writeStage("capacityproviders.kueue.x-k8s.io")
	_, gotFG2, warns2, err := RenderKueueControllerConfig(baseParentMissing, RenderKueueControllerConfigOptions{
		SetFeatureGates: true,
		FeatureGates: map[string]bool{
			"DQOLocalCapacityProvider": true,
		},
	})
	if err != nil {
		t.Fatalf("case 2 RenderKueueControllerConfig: %v", err)
	}
	if val, present := gotFG2["DQOLocalCapacityProvider"]; !present || val {
		t.Errorf("case 2: expected DQOLocalCapacityProvider=false, got present=%v val=%v (all=%v)", present, val, gotFG2)
	}
	if _, present := gotFG2["DynamicQuotaOrchestration"]; present {
		t.Errorf("case 2: expected auto-enabled DynamicQuotaOrchestration pruned, got %v", gotFG2)
	}
	if len(warns2) != 1 || !strings.Contains(warns2[0], "DQOLocalCapacityProvider") || !strings.Contains(warns2[0], "dynamicquotaorchestrators.kueue.x-k8s.io") {
		t.Errorf("case 2: expected single warning for DQOLocalCapacityProvider mentioning dynamicquotaorchestrators, got %v", warns2)
	}
	_, _, _, stripped2, strictErr := RenderKueueControllerConfigDetailed(baseParentMissing, RenderKueueControllerConfigOptions{
		SetFeatureGates:    true,
		StrictFeatureGates: true,
		FeatureGates: map[string]bool{
			"DQOLocalCapacityProvider": true,
		},
	})
	if !errors.Is(strictErr, ErrStrictFeatureGateRejected) {
		t.Errorf("case 2: expected ErrStrictFeatureGateRejected, got %v", strictErr)
	}
	if len(stripped2) != 1 || !strings.Contains(stripped2[0], "DQOLocalCapacityProvider") {
		t.Errorf("case 2: expected single stripped entry for DQOLocalCapacityProvider, got %v", stripped2)
	}

	// 3. Two children share an auto-enabled parent; one child CRD is missing and the other is present.
	baseOneChildOK := writeStage("dynamicquotaorchestrators.kueue.x-k8s.io", "capacityproviders.kueue.x-k8s.io")
	_, gotFG3, _, err := RenderKueueControllerConfig(baseOneChildOK, RenderKueueControllerConfigOptions{
		SetFeatureGates: true,
		FeatureGates: map[string]bool{
			"DQOLocalCapacityProvider":      true,
			"DQOMultiKueueCapacityProvider": true,
		},
	})
	if err != nil {
		t.Fatalf("case 3 RenderKueueControllerConfig: %v", err)
	}
	if val, present := gotFG3["DQOMultiKueueCapacityProvider"]; !present || val {
		t.Errorf("case 3: expected DQOMultiKueueCapacityProvider=false, got present=%v val=%v (all=%v)", present, val, gotFG3)
	}
	if !gotFG3["DQOLocalCapacityProvider"] {
		t.Errorf("case 3: expected DQOLocalCapacityProvider=true, got %v", gotFG3)
	}
	if !gotFG3["DynamicQuotaOrchestration"] {
		t.Errorf("case 3: expected shared auto-enabled DynamicQuotaOrchestration=true kept, got %v", gotFG3)
	}

	// 4. Explicit parent + child when child CRD is missing: explicit parent stays enabled.
	_, gotFG4, _, err := RenderKueueControllerConfig(baseChildMissing, RenderKueueControllerConfigOptions{
		SetFeatureGates: true,
		FeatureGates: map[string]bool{
			"ConfigurablePreemptions":      true,
			"ConfigurablePreemptionLimits": true,
		},
	})
	if err != nil {
		t.Fatalf("case 4 RenderKueueControllerConfig: %v", err)
	}
	if val, present := gotFG4["ConfigurablePreemptionLimits"]; !present || val {
		t.Errorf("case 4: expected ConfigurablePreemptionLimits=false, got present=%v val=%v (all=%v)", present, val, gotFG4)
	}
	if !gotFG4["ConfigurablePreemptions"] {
		t.Errorf("case 4: expected explicit ConfigurablePreemptions=true kept, got %v", gotFG4)
	}
}
