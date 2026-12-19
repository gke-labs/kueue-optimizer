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
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestSinglePodPrepareAndKustomizeRender(t *testing.T) {
	deployDir, rootDir, err := ResolveDeployDirE()
	if err != nil {
		t.Fatalf("ResolveDeployDirE: %v", err)
	}

	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace:         "chamber-sp-test",
		DeployDir:                deployDir,
		RootDir:                  rootDir,
		SinglePod:                true,
		ResourceProfile:          "small",
		APIServerResourceProfile: "large",
		EnablePprof:              true,
		KueueImage:               "example.com/kueue:custom",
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
		t.Fatalf("PrepareTmpDeployDir(single-pod): %v", err)
	}

	// Verify loopback-kubeconfig uses 127.0.0.1 while kubeconfig remains Service DNS for external pods.
	lbBytes, err := os.ReadFile(filepath.Join(baseDst, "pki", "loopback-kubeconfig"))
	if err != nil {
		t.Fatalf("read loopback-kubeconfig: %v", err)
	}
	if !strings.Contains(string(lbBytes), "https://127.0.0.1:6443") {
		t.Errorf("loopback-kubeconfig missing 127.0.0.1:6443:\n%s", lbBytes)
	}
	kcBytes, err := os.ReadFile(filepath.Join(baseDst, "pki", "kubeconfig"))
	if err != nil {
		t.Fatalf("read kubeconfig: %v", err)
	}
	if !strings.Contains(string(kcBytes), "https://kwok-kube-apiserver:6443") {
		t.Errorf("kubeconfig should keep Service DNS for external pods:\n%s", kcBytes)
	}

	// Verify Prometheus targets rewritten to 127.0.0.1 for both kueue and kube-apiserver.
	promBytes, err := os.ReadFile(filepath.Join(baseDst, "config", "prometheus.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	promStr := string(promBytes)
	if !strings.Contains(promStr, "127.0.0.1:8443") || !strings.Contains(promStr, "127.0.0.1:6443") {
		t.Errorf("single-pod prometheus.yaml missing loopback targets:\n%s", promStr)
	}
	if !strings.Contains(promStr, "server_name: kwok-kueue") || !strings.Contains(promStr, "server_name: kwok-kube-apiserver") {
		t.Errorf("single-pod prometheus.yaml lost TLS server_name:\n%s", promStr)
	}

	// Verify JobSet config & manifests rewritten to ports 9444/8444/8083 and localhost ExternalName.
	jsCfgBytes, err := os.ReadFile(filepath.Join(baseDst, "config", "jobset_controller_manager_config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	jsCfg := string(jsCfgBytes)
	if !strings.Contains(jsCfg, ":8083") || !strings.Contains(jsCfg, ":8444") || !strings.Contains(jsCfg, "port: 9444") || !strings.Contains(jsCfg, "qps: 5000") {
		t.Errorf("unexpected single-pod jobset config:\n%s", jsCfg)
	}
	jsBoot, _ := os.ReadFile(filepath.Join(baseDst, "manifests", "jobset-bootstrap.yaml"))
	if strings.Contains(string(jsBoot), "externalName: kwok-jobset") || !strings.Contains(string(jsBoot), "externalName: localhost") || !strings.Contains(string(jsBoot), "port: 9444") {
		t.Errorf("single-pod jobset-bootstrap.yaml not rewritten cleanly")
	}
	jsCRD, _ := os.ReadFile(filepath.Join(baseDst, "manifests", "jobset-crds.json"))
	if !strings.Contains(string(jsCRD), `"port":9444`) {
		t.Errorf("single-pod jobset-crds.json conversion port not rewritten to 9444")
	}
	kueueBoot, _ := os.ReadFile(filepath.Join(baseDst, "manifests", "kueue-bootstrap.yaml"))
	if strings.Contains(string(kueueBoot), "externalName: kwok-kueue") || !strings.Contains(string(kueueBoot), "externalName: localhost") {
		t.Errorf("single-pod kueue-bootstrap.yaml ExternalName not rewritten to localhost")
	}

	// Render full Kustomize output offline and validate rendered Deployment/kwok-chamber.
	rendered, err := mgr.RenderKustomizeManifests(context.Background(), baseDst)
	if err != nil {
		t.Fatalf("RenderKustomizeManifests(single-pod): %v", err)
	}
	docs, err := schema.ParseYAMLUnstructured(rendered)
	if err != nil {
		t.Fatalf("ParseYAMLUnstructured: %v", err)
	}

	var (
		foundChamberDep bool
		foundSchedCM    bool
		foundKueuePprof bool
		depCount        int
	)
	for _, d := range docs {
		switch {
		case d.GetKind() == "ConfigMap" && d.GetName() == "kube-scheduler-config":
			foundSchedCM = true
		case d.GetKind() == "Service" && d.GetName() == "kwok-kueue":
			ports, _, _ := unstructured.NestedSlice(d.Object, "spec", "ports")
			for _, p := range ports {
				if schema.FormatScalar(schema.AsMap(p)["name"]) == "pprof" {
					foundKueuePprof = true
				}
			}
		case d.GetKind() == "Deployment":
			depCount++
			if d.GetName() != schema.SinglePodChamberDeploymentName {
				t.Errorf("unexpected extra Deployment %q in single-pod render", d.GetName())
				continue
			}
			foundChamberDep = true
			ann, _, _ := unstructured.NestedStringMap(d.Object, "spec", "template", "metadata", "annotations")
			if ann["cluster-autoscaler.kubernetes.io/safe-to-evict"] != "false" {
				t.Errorf("kwok-chamber missing safe-to-evict=false annotation: %v", ann)
			}
			autoMount, foundAM, _ := unstructured.NestedBool(d.Object, "spec", "template", "spec", "automountServiceAccountToken")
			if !foundAM || autoMount {
				t.Errorf("kwok-chamber must set automountServiceAccountToken=false")
			}

			// Verify apiserver (initContainer) received large override (4 CPU / 8Gi / 18GiB GOMEMLIMIT)
			// while etcd (initContainer) received small profile (100m / 128Mi).
			inits, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "initContainers")
			for _, ic := range inits {
				m := schema.AsMap(ic)
				name := schema.FormatScalar(m["name"])
				reqs := schema.AsMap(schema.AsMap(m["resources"])["requests"])
				switch name {
				case "kube-apiserver":
					if schema.FormatScalar(reqs["cpu"]) != "4" || schema.FormatScalar(reqs["memory"]) != "8Gi" {
						t.Errorf("single-pod apiserver large requests = %v, want 4/8Gi", reqs)
					}
					gotMemLim := ""
					for _, em := range schema.SliceOfMaps(m["env"]) {
						if schema.FormatScalar(em["name"]) == "GOMEMLIMIT" {
							gotMemLim = schema.FormatScalar(em["value"])
						}
					}
					if gotMemLim != "18GiB" {
						t.Errorf("single-pod apiserver large GOMEMLIMIT = %q, want 18GiB", gotMemLim)
					}
				case "etcd":
					if schema.FormatScalar(reqs["cpu"]) != "100m" || schema.FormatScalar(reqs["memory"]) != "128Mi" {
						t.Errorf("single-pod etcd small requests = %v, want 100m/128Mi", reqs)
					}
				}
			}

			// Verify manager container received custom Kueue image + small profile + pprof port.
			ctrs, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "containers")
			for _, c := range ctrs {
				m := schema.AsMap(c)
				if schema.FormatScalar(m["name"]) != "manager" {
					continue
				}
				if schema.FormatScalar(m["image"]) != "example.com/kueue:custom" {
					t.Errorf("single-pod manager image = %q, want example.com/kueue:custom", m["image"])
				}
				reqs := schema.AsMap(schema.AsMap(m["resources"])["requests"])
				if schema.FormatScalar(reqs["cpu"]) != "100m" || schema.FormatScalar(reqs["memory"]) != "128Mi" {
					t.Errorf("single-pod manager small requests = %v, want 100m/128Mi", reqs)
				}
				hasPprofPort := false
				for _, p := range schema.SliceOfMaps(m["ports"]) {
					if schema.FormatScalar(p["name"]) == "pprof" && schema.FormatScalar(p["containerPort"]) == "6060" {
						hasPprofPort = true
					}
				}
				if !hasPprofPort {
					t.Errorf("single-pod manager missing pprof port 6060")
				}
			}
		}
	}
	if !foundChamberDep || depCount != 1 {
		t.Errorf("expected exactly 1 Deployment/kwok-chamber, foundChamberDep=%v depCount=%d", foundChamberDep, depCount)
	}
	if !foundSchedCM {
		t.Errorf("expected ConfigMap/kube-scheduler-config in rendered manifests")
	}
	if !foundKueuePprof {
		t.Errorf("expected pprof port on Service/kwok-kueue")
	}
}

func TestSinglePodPreservesStandaloneStagedRegistry(t *testing.T) {
	deployDir, rootDir, err := ResolveDeployDirE()
	if err != nil {
		t.Fatalf("ResolveDeployDirE: %v", err)
	}
	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace: "chamber-sp-reg",
		DeployDir:        deployDir,
		RootDir:          rootDir,
		SinglePod:        true,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgr.Close()
	mgr.standaloneRegistryStaged = true

	baseDst, err := mgr.PrepareTmpDeployDir(context.Background(), PrepareDeployOptions{
		PreferClusterPKI:  false,
		CheckClusterPorts: false,
	})
	if err != nil {
		t.Fatalf("PrepareTmpDeployDir: %v", err)
	}
	rendered, err := mgr.RenderKustomizeManifests(context.Background(), baseDst)
	if err != nil {
		t.Fatalf("RenderKustomizeManifests: %v", err)
	}
	docs, err := schema.ParseYAMLUnstructured(rendered)
	if err != nil {
		t.Fatalf("ParseYAMLUnstructured: %v", err)
	}

	var regSvcCount, regDepCount, spDepCount int
	for _, d := range docs {
		if d.GetKind() == "Service" && d.GetName() == "kwok-registry" {
			regSvcCount++
			sel, _, _ := unstructured.NestedStringMap(d.Object, "spec", "selector")
			if sel["app.kubernetes.io/component"] != "registry" {
				t.Errorf("expected standalone Service/kwok-registry selector=registry, got %v", sel)
			}
		}
		if d.GetKind() == "Deployment" && d.GetName() == "kwok-registry" {
			regDepCount++
		}
		if d.GetKind() == "Deployment" && d.GetName() == schema.SinglePodChamberDeploymentName {
			spDepCount++
			ctrs, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "containers")
			for _, c := range ctrs {
				if schema.FormatScalar(schema.AsMap(c)["name"]) == "registry" {
					t.Errorf("expected in-pod registry container stripped when standalone registry is staged")
				}
			}
		}
	}
	if regSvcCount != 1 || regDepCount != 1 || spDepCount != 1 {
		t.Errorf("unexpected counts: regSvc=%d regDep=%d spDep=%d (want 1, 1, 1)", regSvcCount, regDepCount, spDepCount)
	}
}
