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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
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
	// anchored to limits.memory (21Gi * 0.8 > 7GiB, so 7GiB is preserved rather than throttled to 205MiB).
	apiBytes, err := os.ReadFile(filepath.Join(tmpBase, "kube-apiserver.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	apiDocs, err := k8sclient.ParseYAMLDocuments(string(apiBytes))
	if err != nil {
		t.Fatal(err)
	}
	foundAPI := false
	for _, d := range apiDocs {
		if schema.AsString(d["kind"]) != "Deployment" || schema.MetaName(d) != "kwok-kube-apiserver" {
			continue
		}
		foundAPI = true
		ctrs := schema.AsSlice(schema.AsMap(schema.AsMap(schema.AsMap(d["spec"])["template"])["spec"])["containers"])
		ctr := schema.AsMap(ctrs[0])
		reqs := schema.AsMap(schema.AsMap(ctr["resources"])["requests"])
		if schema.AnyToString(reqs["cpu"]) != "150m" || schema.AnyToString(reqs["memory"]) != "256Mi" {
			t.Errorf("apiserver small requests = %v, want 150m/256Mi", reqs)
		}
		gotGOMEM := ""
		for _, em := range schema.SliceOfMaps(ctr["env"]) {
			if schema.AnyToString(em["name"]) == "GOMEMLIMIT" {
				gotGOMEM = schema.AnyToString(em["value"])
			}
		}
		if gotGOMEM != "7GiB" {
			t.Errorf("apiserver GOMEMLIMIT = %q, want 7GiB (unchanged by --resource-profile small)", gotGOMEM)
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
	regDocs, err := k8sclient.ParseYAMLDocuments(string(regBytes))
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range regDocs {
		if schema.AsString(d["kind"]) == "Service" && schema.MetaName(d) == "kwok-registry" {
			ports := schema.AsSlice(schema.AsMap(d["spec"])["ports"])
			np, _ := schema.AsInt(schema.AsMap(ports[0])["nodePort"])
			if np != 30555 {
				t.Errorf("registry Service nodePort = %d, want 30555", np)
			}
		}
		if schema.AsString(d["kind"]) == "Deployment" && schema.MetaName(d) == "kwok-registry" {
			podSpec := schema.AsMap(schema.AsMap(schema.AsMap(d["spec"])["template"])["spec"])
			ctrs := schema.AsSlice(podSpec["containers"])
			reqs := schema.AsMap(schema.AsMap(schema.AsMap(ctrs[0])["resources"])["requests"])
			if schema.AnyToString(reqs["memory"]) != "32Mi" || schema.AnyToString(reqs["cpu"]) != "25m" {
				t.Errorf("registry small clamped requests = %v, want 25m/32Mi", reqs)
			}
			vols := schema.SliceOfMaps(podSpec["volumes"])
			if len(vols) == 0 {
				t.Fatalf("registry volumes missing")
			}
			sizeLim := schema.AnyToString(schema.AsMap(vols[0]["emptyDir"])["sizeLimit"])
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

	docs, err := k8sclient.ParseYAMLDocuments(rendered)
	if err != nil || len(docs) != 1 {
		t.Fatalf("re-parse rendered config: len=%d err=%v", len(docs), err)
	}
	cfg := docs[0]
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
	node := BuildKWOKNodeManifest(KWOKNodeOptions{Name: "kwok-node-0", NodeIdx: 0, CPU: 4, MemGi: 16, AccelResource: "nvidia.com/gpu", AccelCount: 2, UseLegacyCIDR: true})
	if schema.AnyToString(schema.AsMap(node["spec"])["podCIDR"]) != "10.244.0.0/24" {
		t.Errorf("unexpected legacy CIDR: %v", node["spec"])
	}
	cq, err := BuildClusterQueueManifest(ClusterQueueOptions{
		Name:              "cq-a",
		FlavorName:        schema.DefaultFlavorName,
		Resources:         []ClusterQueueResource{{Name: "cpu", NominalQuota: "10"}},
		EnablePreemption:  true,
		EnableFairSharing: false,
		AdmissionChecks:   []string{"ac-1"},
	})
	if err != nil {
		t.Fatalf("BuildClusterQueueManifest: %v", err)
	}
	if schema.AsMap(schema.AsMap(cq["spec"])["preemption"])["borrowWithinCohort"] == nil {
		t.Errorf("expected borrowWithinCohort when fairSharing=false")
	}
	if _, err := BuildClusterQueueManifest(ClusterQueueOptions{Name: "cq-dup", AdmissionChecks: []string{"ac-1", "ac-1"}}); err == nil {
		t.Errorf("expected duplicate AdmissionCheck error")
	}
	if _, err := BuildMultiKueueConfigManifest("mk-empty", nil); err == nil {
		t.Errorf("expected error for 0 clusters in MultiKueueConfig")
	}
	if schema.AsString(BuildRuntimeClassManifest("rc", "gvisor")["handler"]) != "gvisor" {
		t.Errorf("unexpected RuntimeClass manifest")
	}
	if schema.AsString(BuildPriorityClassManifest("pc", 100, false, "desc")["kind"]) != "PriorityClass" {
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
