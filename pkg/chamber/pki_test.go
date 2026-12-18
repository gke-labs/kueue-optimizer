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
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	pkgschema "github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func parseCertFromFile(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read cert %q: %v", path, err)
	}
	blk, _ := pem.Decode(raw)
	if blk == nil {
		t.Fatalf("failed to decode PEM in %q", path)
	}
	cert, err := x509.ParseCertificate(blk.Bytes)
	if err != nil {
		t.Fatalf("parse cert %q: %v", path, err)
	}
	return cert
}

func TestGenerateAdhocPKI(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "pki")
	extraSANs := []string{
		"ext-svc.my-chamber.svc",
		"ext-svc.my-chamber.svc.cluster.local",
		"localhost", // duplicate of base SAN should be deduped
		"ext-svc.my-chamber.svc",
	}

	if err := GenerateAdhocPKI("my-chamber", dir, extraSANs); err != nil {
		t.Fatalf("GenerateAdhocPKI failed: %v", err)
	}

	// Verify directory permissions 0700.
	dirInfo, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat pki dir: %v", err)
	}
	if got := dirInfo.Mode().Perm(); got != 0o700 {
		t.Errorf("pki dir mode = %o, want 0700", got)
	}

	// Verify required files and permissions, including per-chamber random metrics-reader-token.
	for _, fname := range append(slices.Clone(pkgschema.PKIRequiredKeys), "token.csv", "metrics-reader-token") {
		p := filepath.Join(dir, fname)
		st, err := os.Stat(p)
		if err != nil {
			t.Fatalf("missing PKI file %q: %v", fname, err)
		}
		if st.Size() == 0 {
			t.Errorf("empty PKI file %q", fname)
		}
		if got, want := st.Mode().Perm(), PKIFileMode(fname); got != want {
			t.Errorf("file %q mode = %o, want %o", fname, got, want)
		}
	}
	tokValBytes, err := os.ReadFile(filepath.Join(dir, "metrics-reader-token"))
	if err != nil {
		t.Fatal(err)
	}
	tokVal := strings.TrimSpace(string(tokValBytes))
	if len(tokVal) != 64 || tokVal == "metrics-reader-token" {
		t.Errorf("expected 64-char random hex metrics-reader-token, got %q", tokVal)
	}
	tokCSVBytes, err := os.ReadFile(filepath.Join(dir, "token.csv"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(tokCSVBytes), tokVal+",kwok-metrics-reader,") {
		t.Errorf("token.csv %q does not match metrics-reader-token %q", string(tokCSVBytes), tokVal)
	}

	// Verify CA certificate properties.
	caCert := parseCertFromFile(t, filepath.Join(dir, "ca.crt"))
	if caCert.Subject.CommonName != "kwok-ca" {
		t.Errorf("CA CN = %q, want kwok-ca", caCert.Subject.CommonName)
	}
	if !caCert.BasicConstraintsValid || !caCert.IsCA || caCert.MaxPathLen != 0 || !caCert.MaxPathLenZero {
		t.Errorf("CA basic constraints invalid: valid=%v isCA=%v maxPathLen=%d zero=%v",
			caCert.BasicConstraintsValid, caCert.IsCA, caCert.MaxPathLen, caCert.MaxPathLenZero)
	}
	wantCAUsage := x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature
	if caCert.KeyUsage&wantCAUsage != wantCAUsage {
		t.Errorf("CA KeyUsage = %v, want %v", caCert.KeyUsage, wantCAUsage)
	}
	caPub, ok := caCert.PublicKey.(*rsa.PublicKey)
	if !ok || caPub.N.BitLen() != 2048 {
		t.Errorf("CA public key not 2048-bit RSA")
	}
	if caCert.NotAfter.Sub(caCert.NotBefore) < 3649*24*time.Hour {
		t.Errorf("CA validity < 10y: %v", caCert.NotAfter.Sub(caCert.NotBefore))
	}

	// Verify admin/server certificate properties and SANs.
	adminCert := parseCertFromFile(t, filepath.Join(dir, "admin.crt"))
	if adminCert.Subject.CommonName != "kwok-admin" {
		t.Errorf("admin CN = %q, want kwok-admin", adminCert.Subject.CommonName)
	}
	if !slices.Equal(adminCert.Subject.Organization, []string{"system:masters"}) {
		t.Errorf("admin O = %v, want [system:masters]", adminCert.Subject.Organization)
	}
	if adminCert.IsCA {
		t.Errorf("admin cert should not be CA")
	}
	if !slices.Contains(adminCert.ExtKeyUsage, x509.ExtKeyUsageServerAuth) ||
		!slices.Contains(adminCert.ExtKeyUsage, x509.ExtKeyUsageClientAuth) {
		t.Errorf("admin ExtKeyUsage = %v, want ServerAuth + ClientAuth", adminCert.ExtKeyUsage)
	}
	baseSANs := BasePKIDNSSANs("my-chamber")
	if len(baseSANs) != 41 {
		t.Fatalf("BasePKIDNSSANs count = %d, want 41", len(baseSANs))
	}
	// Expect 41 base + 2 unique extra SANs = 43.
	if len(adminCert.DNSNames) != 43 {
		t.Errorf("admin DNSNames count = %d, want 43 (%v)", len(adminCert.DNSNames), adminCert.DNSNames)
	}
	for _, wantDNS := range append(baseSANs, "ext-svc.my-chamber.svc", "ext-svc.my-chamber.svc.cluster.local") {
		if !slices.Contains(adminCert.DNSNames, wantDNS) {
			t.Errorf("missing DNS SAN %q", wantDNS)
		}
	}
	wantIPs := []string{"127.0.0.1", "10.0.0.1"}
	gotIPs := make([]string, len(adminCert.IPAddresses))
	for i, ip := range adminCert.IPAddresses {
		gotIPs[i] = ip.String()
	}
	for _, wip := range wantIPs {
		if !slices.Contains(gotIPs, wip) {
			t.Errorf("missing IP SAN %q in %v", wip, gotIPs)
		}
	}

	// Verify certificate chains for both ServerAuth and ClientAuth.
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	if _, err := adminCert.Verify(x509.VerifyOptions{
		Roots:     pool,
		DNSName:   "kwok-kube-apiserver.my-chamber.svc",
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		t.Errorf("ServerAuth verification failed: %v", err)
	}
	if _, err := adminCert.Verify(x509.VerifyOptions{
		Roots:     pool,
		DNSName:   net.ParseIP("127.0.0.1").String(),
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		t.Errorf("IP ServerAuth verification failed: %v", err)
	}
	if _, err := adminCert.Verify(x509.VerifyOptions{
		Roots:     pool,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}); err != nil {
		t.Errorf("ClientAuth verification failed: %v", err)
	}

	// Verify kubeconfig and external-kubeconfig parse with client-go.
	kcBytes, err := os.ReadFile(filepath.Join(dir, "kubeconfig"))
	if err != nil {
		t.Fatalf("read kubeconfig: %v", err)
	}
	restCfg, err := clientcmd.RESTConfigFromKubeConfig(kcBytes)
	if err != nil {
		t.Fatalf("RESTConfigFromKubeConfig(kubeconfig): %v", err)
	}
	if restCfg.Host != "https://kwok-kube-apiserver:6443" {
		t.Errorf("kubeconfig host = %q, want https://kwok-kube-apiserver:6443", restCfg.Host)
	}

	extKCBytes, err := os.ReadFile(filepath.Join(dir, "external-kubeconfig"))
	if err != nil {
		t.Fatalf("read external-kubeconfig: %v", err)
	}
	extCfg, err := clientcmd.RESTConfigFromKubeConfig(extKCBytes)
	if err != nil {
		t.Fatalf("RESTConfigFromKubeConfig(external-kubeconfig): %v", err)
	}
	if extCfg.Host != "https://kwok-kube-apiserver.my-chamber.svc:6443" {
		t.Errorf("external-kubeconfig host = %q", extCfg.Host)
	}
}

func TestGenerateAdhocPKIRejectsSANInjection(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "pki")
	err := GenerateAdhocPKI("chamber-01", dir, []string{"good.svc", "evil\nIP.3 = 1.2.3.4"})
	if err == nil {
		t.Fatalf("expected error on newline SAN injection, got nil")
	}
}

func TestFetchPKIFromClusterAndEnsurePKIDir(t *testing.T) {
	ctx := context.Background()
	ns := "chamber-pki-test"

	// 1. NotFound returns (false, nil).
	csEmpty := fake.NewClientset()
	hostEmpty := k8sclient.NewHostClientFromClients(nil, csEmpty, nil)
	found, err := FetchPKIFromCluster(ctx, hostEmpty, ns, filepath.Join(t.TempDir(), "pki1"))
	if err != nil || found {
		t.Fatalf("NotFound: got (%v, %v), want (false, nil)", found, err)
	}

	// 2. EnsurePKIDir with allowAdhocFallback=false refuses fallback.
	if _, _, err := EnsurePKIDir(ctx, hostEmpty, ns, filepath.Join(t.TempDir(), "pki-no-fallback"), true, false, nil); err == nil {
		t.Fatalf("expected error when Secret missing and allowAdhocFallback=false")
	}

	// 3. RBAC / non-NotFound error returns error instead of falling back.
	csForbidden := fake.NewClientset()
	csForbidden.PrependReactor("get", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, pkgschema.PKISecretName, errors.New("rbac denied"))
	})
	hostForbidden := k8sclient.NewHostClientFromClients(nil, csForbidden, nil)
	if _, _, err := EnsurePKIDir(ctx, hostForbidden, ns, filepath.Join(t.TempDir(), "pki-forb"), true, true, nil); err == nil {
		t.Fatalf("expected RBAC error to propagate without ad-hoc fallback")
	}

	// 4. Malformed secret missing required key returns error and leaves no partial files.
	badDir := filepath.Join(t.TempDir(), "pki-bad")
	csBad := fake.NewClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: pkgschema.PKISecretName, Namespace: ns},
		Data:       map[string][]byte{"ca.crt": []byte("abc")},
	})
	hostBad := k8sclient.NewHostClientFromClients(nil, csBad, nil)
	if _, err := FetchPKIFromCluster(ctx, hostBad, ns, badDir); err == nil {
		t.Fatalf("expected error for incomplete Secret/kwok-pki")
	}
	if _, err := os.Stat(badDir); !os.IsNotExist(err) {
		t.Errorf("expected no partial files written to %q", badDir)
	}

	// 5. Valid Secret without token.csv fetches cleanly and backfills token.csv.
	goodData := map[string][]byte{}
	for _, k := range pkgschema.PKIRequiredKeys {
		goodData[k] = []byte("dummy-" + k)
	}
	csGood := fake.NewClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: pkgschema.PKISecretName, Namespace: ns},
		Data:       goodData,
	})
	hostGood := k8sclient.NewHostClientFromClients(nil, csGood, nil)
	goodDir := filepath.Join(t.TempDir(), "pki-good")
	_, src, err := EnsurePKIDir(ctx, hostGood, ns, goodDir, true, false, nil)
	if err != nil || src != "cluster" {
		t.Fatalf("EnsurePKIDir(cluster): got (%q, %v), want (cluster, nil)", src, err)
	}
	tokBytes, err := os.ReadFile(filepath.Join(goodDir, "token.csv"))
	if err != nil || string(tokBytes) != pkgschema.MetricsTokenCSV {
		t.Errorf("backfilled token.csv = %q, err=%v", string(tokBytes), err)
	}

	// 6. Second call returns "cached" and backfills token.csv if deleted.
	_ = os.Remove(filepath.Join(goodDir, "token.csv"))
	_, src2, err := EnsurePKIDir(ctx, hostEmpty, ns, goodDir, true, false, nil)
	if err != nil || src2 != "cached" {
		t.Fatalf("EnsurePKIDir(cached): got (%q, %v), want (cached, nil)", src2, err)
	}
	if _, err := os.Stat(filepath.Join(goodDir, "token.csv")); err != nil {
		t.Errorf("expected cached EnsurePKIDir to backfill token.csv: %v", err)
	}
}

func TestInjectCABundle(t *testing.T) {
	caPEM := []byte("-----BEGIN CERTIFICATE-----\nFAKECA\n-----END CERTIFICATE-----\n")
	wantB64 := base64.StdEncoding.EncodeToString(caPEM)

	yamlIn := "clientConfig:\n  caBundle: __KWOK_CA_BUNDLE__\nother:\n  caBundle: OLDVAL==\nquoted:\n  caBundle: 'OLDQUOTED=='\nempty:\n  caBundle: \"\"\n"
	out, changed := InjectCABundleText(yamlIn, caPEM)
	if !changed {
		t.Fatalf("expected changed=true")
	}
	if strings.Contains(out, "__KWOK_CA_BUNDLE__") || strings.Contains(out, "OLDVAL==") || strings.Contains(out, "OLDQUOTED==") {
		t.Errorf("unreplaced caBundle in %q", out)
	}
	if strings.Count(out, wantB64) != 4 {
		t.Errorf("expected 4 occurrences of %q in %q", wantB64, out)
	}

	dir := t.TempDir()
	jsonPath := filepath.Join(dir, "jobset-crds.json")
	if err := os.WriteFile(jsonPath, []byte(`{"caBundle":"OLDJSON=="}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := InjectCABundleIntoManifests(dir, caPEM); err != nil {
		t.Fatalf("InjectCABundleIntoManifests: %v", err)
	}
	got, _ := os.ReadFile(jsonPath)
	if !strings.Contains(string(got), `"caBundle":"`+wantB64+`"`) {
		t.Errorf("unexpected JSON output: %s", got)
	}
}
