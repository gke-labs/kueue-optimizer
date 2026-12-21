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
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestPatchComponentResourceProfilesAndPprofManifest(t *testing.T) {
	deployDir, _ := ResolveDeployDir()
	baseSrc := filepath.Join(deployDir, "base")
	if _, err := os.Stat(filepath.Join(baseSrc, "kustomization.yaml")); err != nil {
		t.Skipf("deploy/base not found at %q: %v", baseSrc, err)
	}

	tmpBase := filepath.Join(t.TempDir(), "base")
	if err := copyDirRecursive(baseSrc, tmpBase); err != nil {
		t.Fatalf("copy deploy/base: %v", err)
	}

	// Chamber-wide small baseline overridden independently by large apiserver, xlarge etcd, default kueue.
	if err := PatchChamberResourceProfile(tmpBase, "small"); err != nil {
		t.Fatalf("PatchChamberResourceProfile: %v", err)
	}
	if err := PatchComponentResourceProfiles(tmpBase, "large", "xlarge", "default"); err != nil {
		t.Fatalf("PatchComponentResourceProfiles: %v", err)
	}
	if err := PatchKueuePprofManifest(tmpBase, 6060); err != nil {
		t.Fatalf("PatchKueuePprofManifest: %v", err)
	}

	// Verify kwok-kube-apiserver got large (4 CPU / 8Gi req, 24Gi mem lim, no CPU cap, GOMEMLIMIT=18GiB).
	apiBytes, err := os.ReadFile(filepath.Join(tmpBase, "kube-apiserver.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	apiDocs, err := schema.ParseYAMLUnstructured(string(apiBytes))
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range apiDocs {
		if d.GetKind() != "Deployment" || d.GetName() != "kwok-kube-apiserver" {
			continue
		}
		ctrs, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "containers")
		ctr := schema.AsMap(ctrs[0])
		reqs := schema.AsMap(schema.AsMap(ctr["resources"])["requests"])
		lims := schema.AsMap(schema.AsMap(ctr["resources"])["limits"])
		if schema.FormatScalar(reqs["cpu"]) != "4" || schema.FormatScalar(reqs["memory"]) != "8Gi" {
			t.Errorf("apiserver large requests = %v, want 4/8Gi", reqs)
		}
		if _, hasCPU := lims["cpu"]; hasCPU || schema.FormatScalar(lims["memory"]) != "24Gi" {
			t.Errorf("apiserver large limits = %v, want memory=24Gi with no CPU cap", lims)
		}
		gotGOMEM := ""
		for _, em := range schema.SliceOfMaps(ctr["env"]) {
			if schema.FormatScalar(em["name"]) == "GOMEMLIMIT" {
				gotGOMEM = schema.FormatScalar(em["value"])
			}
		}
		if gotGOMEM != "18GiB" {
			t.Errorf("apiserver large GOMEMLIMIT = %q, want 18GiB", gotGOMEM)
		}
	}

	// Verify kwok-etcd got xlarge (4 CPU / 8Gi req, 24Gi mem lim, no CPU cap, GOMEMLIMIT=8GiB,
	// etcd-data tmpfs 12Gi > --quota-backend-bytes=10737418240).
	etcdBytes, err := os.ReadFile(filepath.Join(tmpBase, "etcd.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	etcdDocs, err := schema.ParseYAMLUnstructured(string(etcdBytes))
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range etcdDocs {
		if d.GetKind() != "Deployment" || d.GetName() != "kwok-etcd" {
			continue
		}
		ctrs, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "containers")
		ctr := schema.AsMap(ctrs[0])
		reqs := schema.AsMap(schema.AsMap(ctr["resources"])["requests"])
		lims := schema.AsMap(schema.AsMap(ctr["resources"])["limits"])
		if schema.FormatScalar(reqs["cpu"]) != "4" || schema.FormatScalar(reqs["memory"]) != "8Gi" {
			t.Errorf("etcd xlarge requests = %v, want 4/8Gi", reqs)
		}
		if _, hasCPU := lims["cpu"]; hasCPU || schema.FormatScalar(lims["memory"]) != "24Gi" {
			t.Errorf("etcd xlarge limits = %v, want memory=24Gi with no CPU cap", lims)
		}
		gotGOMEM := ""
		for _, em := range schema.SliceOfMaps(ctr["env"]) {
			if schema.FormatScalar(em["name"]) == "GOMEMLIMIT" {
				gotGOMEM = schema.FormatScalar(em["value"])
			}
		}
		if gotGOMEM != "8GiB" {
			t.Errorf("etcd xlarge GOMEMLIMIT = %q, want 8GiB", gotGOMEM)
		}
		gotQuota := ""
		for _, a := range schema.AsSlice(ctr["args"]) {
			s := schema.FormatScalar(a)
			if strings.HasPrefix(s, "--quota-backend-bytes=") {
				gotQuota = s
			}
		}
		if gotQuota != "--quota-backend-bytes=10737418240" {
			t.Errorf("etcd xlarge quota arg = %q, want --quota-backend-bytes=10737418240", gotQuota)
		}
		vols, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "volumes")
		gotTmpfs := ""
		for _, v := range vols {
			vm := schema.AsMap(v)
			if schema.FormatScalar(vm["name"]) == "etcd-data" {
				gotTmpfs = schema.FormatScalar(schema.AsMap(vm["emptyDir"])["sizeLimit"])
			}
		}
		if gotTmpfs != "12Gi" {
			t.Errorf("etcd xlarge etcd-data sizeLimit = %q, want 12Gi", gotTmpfs)
		}
	}

	// Verify kueue-controller-manager got default requests/limits/GOMEMLIMIT (no CPU cap)
	// AND pprof port 6060 on both Service and Deployment.
	kueueBytes, err := os.ReadFile(filepath.Join(tmpBase, "kueue.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	kueueDocs, err := schema.ParseYAMLUnstructured(string(kueueBytes))
	if err != nil {
		t.Fatal(err)
	}
	foundSvcPprof, foundDepPprof := false, false
	for _, d := range kueueDocs {
		if d.GetKind() == "Service" && d.GetName() == "kwok-kueue" {
			ports, _, _ := unstructured.NestedSlice(d.Object, "spec", "ports")
			for _, p := range ports {
				pm := schema.AsMap(p)
				if schema.FormatScalar(pm["name"]) == "pprof" && schema.FormatScalar(pm["port"]) == "6060" {
					foundSvcPprof = true
				}
			}
		}
		if d.GetKind() == "Deployment" && d.GetName() == "kueue-controller-manager" {
			ctrs, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "containers")
			ctr := schema.AsMap(ctrs[0])
			reqs := schema.AsMap(schema.AsMap(ctr["resources"])["requests"])
			lims := schema.AsMap(schema.AsMap(ctr["resources"])["limits"])
			if schema.FormatScalar(reqs["cpu"]) != "1350m" || schema.FormatScalar(reqs["memory"]) != "1382Mi" {
				t.Errorf("kueue default requests = %v, want 1350m/1382Mi", reqs)
			}
			if _, hasCPU := lims["cpu"]; hasCPU || schema.FormatScalar(lims["memory"]) != "11059Mi" {
				t.Errorf("kueue default limits = %v, want memory=11059Mi with no CPU cap", lims)
			}
			gotGOMEM := ""
			for _, em := range schema.SliceOfMaps(ctr["env"]) {
				if schema.FormatScalar(em["name"]) == "GOMEMLIMIT" {
					gotGOMEM = schema.FormatScalar(em["value"])
				}
			}
			if gotGOMEM != "2560MiB" {
				t.Errorf("kueue default GOMEMLIMIT = %q, want 2560MiB", gotGOMEM)
			}
			for _, p := range schema.SliceOfMaps(ctr["ports"]) {
				if schema.FormatScalar(p["name"]) == "pprof" && schema.FormatScalar(p["containerPort"]) == "6060" {
					foundDepPprof = true
				}
			}
		}
	}
	if !foundSvcPprof || !foundDepPprof {
		t.Errorf("expected pprof port 6060 on both Service (%v) and Deployment (%v)", foundSvcPprof, foundDepPprof)
	}

	// Verify small etcd + xlarge kueue profiles scale GOMEMLIMIT and etcd tmpfs/quota consistently.
	if err := PatchComponentResourceProfiles(tmpBase, "small", "small", "xlarge"); err != nil {
		t.Fatalf("PatchComponentResourceProfiles(small/small/xlarge): %v", err)
	}
	for tier, spec := range schema.ComponentResourceProfiles["kwok-etcd"] {
		memLim := schema.ParseK8sQuantity(spec.Limits["memory"], "memory")
		goMem := schema.ParseK8sQuantity(strings.TrimSuffix(spec.GoMemLimit, "B"), "memory")
		tmpfs := schema.ParseK8sQuantity(spec.EtcdTmpfsSizeLimit, "memory")
		quota := schema.ParseK8sQuantity(spec.EtcdQuotaBackendBytes, "memory")
		if quota >= tmpfs {
			t.Errorf("etcd profile %q: quota %v >= tmpfs %v", tier, quota, tmpfs)
		}
		if goMem+tmpfs > memLim {
			t.Errorf("etcd profile %q: GOMEMLIMIT(%v)+tmpfs(%v) > limits.memory(%v)", tier, goMem, tmpfs, memLim)
		}
	}
}

func TestStrictFeatureGatesPreDeployAndRuntimeRejection(t *testing.T) {
	dir := t.TempDir()
	cfgDir := filepath.Join(dir, "config")
	if err := os.MkdirAll(cfgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cfgDir, "controller_manager_config.yaml"), []byte(
		"apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}

	// Non-strict mode strips unknown/deprecated gates and reports them in stripped slice.
	rendered, sanitized, _, stripped, err := RenderKueueControllerConfigDetailed(dir, RenderKueueControllerConfigOptions{
		SetFeatureGates:          true,
		FeatureGates:             map[string]bool{"UnknownLegacyGate": true, "TopologyAwareScheduling": true},
		AllowUnknownFeatureGates: false,
		StrictFeatureGates:       false,
		SetPprofBindAddress:      true,
		PprofBindAddress:         ":6060",
	})
	if err != nil {
		t.Fatalf("non-strict RenderKueueControllerConfigDetailed failed: %v", err)
	}
	if sanitized["UnknownLegacyGate"] || !sanitized["TopologyAwareScheduling"] {
		t.Errorf("unexpected sanitized gates: %v", sanitized)
	}
	if len(stripped) != 1 || !strings.Contains(stripped[0], "UnknownLegacyGate=true") {
		t.Errorf("expected stripped=[UnknownLegacyGate=true ...], got %v", stripped)
	}
	if !strings.Contains(rendered, `pprofBindAddress: ":6060"`) && !strings.Contains(rendered, `pprofBindAddress: :6060`) {
		t.Errorf("expected pprofBindAddress in rendered config:\n%s", rendered)
	}

	// Strict mode fails fast on unrecognized gate.
	_, _, _, _, err = RenderKueueControllerConfigDetailed(dir, RenderKueueControllerConfigOptions{
		SetFeatureGates:          true,
		FeatureGates:             map[string]bool{"UnknownLegacyGate": true},
		AllowUnknownFeatureGates: false,
		StrictFeatureGates:       true,
	})
	if !errors.Is(err, ErrStrictFeatureGateRejected) {
		t.Fatalf("expected ErrStrictFeatureGateRejected, got %v", err)
	}

	// Strict mode also allows a benign GA-locked gate set to its locked default value.
	_, _, _, _, err = RenderKueueControllerConfigDetailed(dir, RenderKueueControllerConfigOptions{
		SetFeatureGates:          true,
		FeatureGates:             map[string]bool{"AssignQueueLabelsForPods": true},
		AllowUnknownFeatureGates: false,
		StrictFeatureGates:       true,
	})
	if err != nil {
		t.Fatalf("strict mode should allow GA-locked gate matching default value, got: %v", err)
	}

	// Strict mode fails fast if GA-locked gate conflicts with its locked value.
	_, _, _, _, err = RenderKueueControllerConfigDetailed(dir, RenderKueueControllerConfigOptions{
		SetFeatureGates:          true,
		FeatureGates:             map[string]bool{"AssignQueueLabelsForPods": false},
		AllowUnknownFeatureGates: false,
		StrictFeatureGates:       true,
	})
	if !errors.Is(err, ErrStrictFeatureGateRejected) {
		t.Fatalf("expected ErrStrictFeatureGateRejected on conflicting GA-locked value, got %v", err)
	}

	// Verify runtime crash recovery fails fast under StrictFeatureGates when fake pod crashes.
	cs := fake.NewSimpleClientset(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kueue-0",
			Namespace: "ch-strict",
			Labels:    map[string]string{"app.kubernetes.io/component": "kueue-controller-manager"},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "manager",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 1},
				},
			}},
		},
	})
	// Note: fake clientset GetLogs returns "fake logs", which won't match unrecognizedFGRe,
	// so verify the non-crashing branch returns nil cleanly.
	host := k8sclient.NewHostClientFromClients(nil, cs, nil)
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace:   "ch-strict",
		StrictFeatureGates: true,
		HostClient:         host,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgr.Close()
	if err := mgr.maybeRecoverKueueFeatureGates(context.Background(), dir, map[string]bool{"SchedulerLongRequeueInterval": true}); err != nil {
		t.Fatalf("expected nil when pod logs have no FG error, got %v", err)
	}
}
