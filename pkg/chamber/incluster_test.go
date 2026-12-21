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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestInClusterChamberManagerDirectConnections(t *testing.T) {
	deployDir, rootDir, err := ResolveDeployDirE()
	if err != nil {
		t.Fatalf("ResolveDeployDirE: %v", err)
	}

	// Fake in-cluster virtual apiserver (/readyz) and Prometheus (/-/ready).
	apiSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer apiSrv.Close()

	promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/-/ready" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("Prometheus Server is Ready."))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer promSrv.Close()

	tmpDir := t.TempDir()
	pkiDir := filepath.Join(tmpDir, "pki")
	if err := os.MkdirAll(pkiDir, 0o700); err != nil {
		t.Fatal(err)
	}
	kcPath := filepath.Join(pkiDir, "kubeconfig")
	kcYAML := "apiVersion: v1\nkind: Config\nclusters:\n- name: test\n  cluster:\n    server: " + apiSrv.URL + "\n    insecure-skip-tls-verify: true\ncontexts:\n- name: test\n  context:\n    cluster: test\n    user: test\ncurrent-context: test\nusers:\n- name: test\n  user:\n    token: dummy\n"
	if err := os.WriteFile(kcPath, []byte(kcYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewChamberManager(ChamberOptions{
		ChamberNamespace:       "chamber-incluster-test",
		DeployDir:              deployDir,
		RootDir:                rootDir,
		InCluster:              true,
		InClusterPKIDir:        pkiDir,
		InClusterPrometheusURL: promSrv.URL,
	})
	if err != nil {
		t.Fatalf("NewChamberManager: %v", err)
	}
	defer mgr.Close()

	if mgr.KubeconfigPath != kcPath {
		t.Fatalf("expected KubeconfigPath=%q, got %q", kcPath, mgr.KubeconfigPath)
	}
	if mgr.EffectivePrometheusURL() != promSrv.URL {
		t.Fatalf("expected EffectivePrometheusURL=%q, got %q", promSrv.URL, mgr.EffectivePrometheusURL())
	}

	gotPKI, err := mgr.EnsurePKI(context.Background(), true, false)
	if err != nil || gotPKI != pkiDir {
		t.Fatalf("EnsurePKI returned (%q, %v), want (%q, nil)", gotPKI, err, pkiDir)
	}

	cc, err := mgr.EnsureKWOKConnection(context.Background(), false)
	if err != nil || cc == nil {
		t.Fatalf("EnsureKWOKConnection in-cluster failed: cc=%v err=%v", cc, err)
	}
	if mgr.apiserverPF != nil {
		t.Fatalf("in-cluster EnsureKWOKConnection must not start a ServicePortForward")
	}

	port, err := mgr.EnsurePrometheusConnection(context.Background(), 5*time.Second)
	if err != nil || port != 9090 {
		t.Fatalf("EnsurePrometheusConnection in-cluster returned (%d, %v), want (9090, nil)", port, err)
	}
	if mgr.promPF != nil {
		t.Fatalf("in-cluster EnsurePrometheusConnection must not start a ServicePortForward")
	}
}

func TestSerializeExtensionFilesRoundTrip(t *testing.T) {
	_, rootDir, err := ResolveDeployDirE()
	if err != nil {
		t.Fatalf("ResolveDeployDirE: %v", err)
	}
	srcExtDir := filepath.Join(rootDir, "examples", "extensions", "mock-admission-check")
	ext, err := LoadChamberExtension(srcExtDir)
	if err != nil {
		t.Fatalf("LoadChamberExtension(%q): %v", srcExtDir, err)
	}

	files, err := SerializeExtensionFiles(ext)
	if err != nil {
		t.Fatalf("SerializeExtensionFiles: %v", err)
	}
	if len(files["extension.yaml"]) == 0 {
		t.Fatalf("expected non-empty extension.yaml")
	}

	dstDir := t.TempDir()
	for rel, content := range files {
		if err := os.WriteFile(filepath.Join(dstDir, rel), content, 0o644); err != nil {
			t.Fatalf("write %q: %v", rel, err)
		}
	}

	reloaded, err := LoadChamberExtension(dstDir)
	if err != nil {
		t.Fatalf("LoadChamberExtension round-trip failed: %v", err)
	}
	if reloaded.Name != ext.Name {
		t.Fatalf("name mismatch: got %q, want %q", reloaded.Name, ext.Name)
	}
	if !slices.Equal(reloaded.DeploymentNames, ext.DeploymentNames) {
		t.Fatalf("deployment names mismatch: got %v, want %v", reloaded.DeploymentNames, ext.DeploymentNames)
	}
	if !slices.Equal(reloaded.AdmissionCheckNames, ext.AdmissionCheckNames) {
		t.Fatalf("AdmissionCheckNames mismatch: got %v, want %v", reloaded.AdmissionCheckNames, ext.AdmissionCheckNames)
	}
	if len(reloaded.ManifestDocs) != len(ext.ManifestDocs) || len(reloaded.HostDocs) != len(ext.HostDocs) {
		t.Fatalf("doc count mismatch: manifests %d vs %d, host %d vs %d",
			len(reloaded.ManifestDocs), len(ext.ManifestDocs), len(reloaded.HostDocs), len(ext.HostDocs))
	}
}
