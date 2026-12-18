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
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

var (
	caBundleYAMLRe = regexp.MustCompile(`(caBundle:\s*)(?:"[^"]*"|'[^']*'|[A-Za-z0-9+/=_]+)`)
	caBundleJSONRe = regexp.MustCompile(`("caBundle":\s*")[A-Za-z0-9+/=_]*(")`)
)

func isPKIPrivateKey(key string) bool {
	switch key {
	case "ca.key", "admin.key", "kubeconfig", "external-kubeconfig", "token.csv", "metrics-reader-token":
		return true
	default:
		return false
	}
}

func generateMetricsReaderToken() (string, error) {
	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate random metrics reader token: %w", err)
	}
	return hex.EncodeToString(buf[:]), nil
}

func formatMetricsTokenCSV(token string) string {
	return token + ",kwok-metrics-reader,1001,\"kwok-metrics-readers\"\n"
}

func extractMetricsTokenFromCSV(csvBytes []byte) string {
	line := strings.TrimSpace(strings.SplitN(string(csvBytes), "\n", 2)[0])
	if line == "" {
		return ""
	}
	tok, _, ok := strings.Cut(line, ",")
	if !ok {
		return ""
	}
	return strings.TrimSpace(tok)
}

// PKIFileMode returns 0600 for private keys/kubeconfigs/tokens and 0644 for public certificates.
func PKIFileMode(key string) os.FileMode {
	if isPKIPrivateKey(key) {
		return 0o600
	}
	return 0o644
}

func stageTempFile(dir, baseName string, data []byte, mode os.FileMode) (string, error) {
	tmp, err := os.CreateTemp(dir, fmt.Sprintf(".%s.tmp.*", baseName))
	if err != nil {
		return "", fmt.Errorf("create temp file for %q: %w", baseName, err)
	}
	tmpPath := tmp.Name()
	fail := func(step string, err error) (string, error) {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("%s temp file for %q: %w", step, baseName, err)
	}
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return fail("chmod", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fail("write", err)
	}
	if err := tmp.Close(); err != nil {
		return fail("close", err)
	}
	if err := os.Chmod(tmpPath, mode); err != nil {
		return fail("enforce permissions on", err)
	}
	return tmpPath, nil
}

// WriteFileMode atomically writes data to path with strict POSIX permissions,
// avoiding any transient world-readable window.
func WriteFileMode(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create parent directory %q: %w", dir, err)
	}
	tmpName, err := stageTempFile(dir, filepath.Base(path), data, mode)
	if err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("rename temp file to %q: %w", path, err)
	}
	return nil
}

func serviceDNSSANs(svc, ns string) [4]string {
	return [4]string{
		svc,
		svc + "." + ns,
		svc + "." + ns + ".svc",
		svc + "." + ns + ".svc.cluster.local",
	}
}

// BasePKIDNSSANs returns the 41 base DNS SANs included on every chamber admin/server/webhook certificate.
func BasePKIDNSSANs(chamberNamespace string) []string {
	services := [][2]string{
		{"kubernetes", "default"},
		{"kwok-kube-apiserver", chamberNamespace},
		{"kwok-controller", chamberNamespace},
		{"kwok-kueue", chamberNamespace},
		{"kueue-webhook-service", "kueue-system"},
		{"kueue-visibility-server", "kueue-system"},
		{"kueue-controller-manager-metrics-service", "kueue-system"},
		{"kwok-jobset", chamberNamespace},
		{"jobset-webhook-service", "jobset-system"},
		{"jobset-controller-manager-metrics-service", "jobset-system"},
	}
	sans := make([]string, 0, len(services)*4+1)
	for _, svc := range services {
		v := serviceDNSSANs(svc[0], svc[1])
		sans = append(sans, v[:]...)
	}
	return append(sans, "localhost")
}

// BuildKubeconfigYAML renders a self-contained mTLS kubeconfig YAML document targeting serverURL.
func BuildKubeconfigYAML(chamberNamespace, serverURL string, caPEM, certPEM, keyPEM []byte) string {
	caB64 := base64.StdEncoding.EncodeToString(caPEM)
	certB64 := base64.StdEncoding.EncodeToString(certPEM)
	keyB64 := base64.StdEncoding.EncodeToString(keyPEM)
	ctxName := "kwok-" + chamberNamespace
	userName := "kwok-" + chamberNamespace + "-admin"
	return fmt.Sprintf(
		"apiVersion: v1\n"+
			"kind: Config\n"+
			"clusters:\n"+
			"- cluster:\n"+
			"    certificate-authority-data: %s\n"+
			"    server: %s\n"+
			"  name: %s\n"+
			"contexts:\n"+
			"- context:\n"+
			"    cluster: %s\n"+
			"    user: %s\n"+
			"  name: %s\n"+
			"current-context: %s\n"+
			"preferences: {}\n"+
			"users:\n"+
			"- name: %s\n"+
			"  user:\n"+
			"    client-certificate-data: %s\n"+
			"    client-key-data: %s\n",
		caB64, serverURL, ctxName,
		ctxName, userName, ctxName,
		ctxName,
		userName, certB64, keyB64,
	)
}

func randomSerialNumber() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	n, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, err
	}
	if n.Sign() <= 0 {
		n = big.NewInt(1)
	}
	return n, nil
}

func subjectKeyID(pub *rsa.PublicKey) ([]byte, error) {
	pubBytes, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return nil, err
	}
	sum := sha1.Sum(pubBytes)
	return sum[:], nil
}

// GenerateAdhocPKI generates a pure-Go 2048-bit RSA CA, signed admin/server/webhook cert,
// in-cluster & cross-chamber kubeconfigs, and token.csv inside targetPKIDir with strict permissions.
func GenerateAdhocPKI(chamberNamespace, targetPKIDir string, extraSANs []string) error {
	ns, err := schema.ValidateDNSLabel(chamberNamespace, "chamber namespace")
	if err != nil {
		return err
	}
	validatedExtra := make([]string, 0, len(extraSANs))
	for idx, raw := range extraSANs {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		valid, valErr := schema.ValidateDNSSubdomain(trimmed, fmt.Sprintf("extra_sans[%d]", idx))
		if valErr != nil {
			return valErr
		}
		validatedExtra = append(validatedExtra, valid)
	}

	now := time.Now().UTC()
	notBefore := now.Add(-5 * time.Minute)
	notAfter := now.Add(3650 * 24 * time.Hour)

	// 1. 2048-bit RSA CA key and self-signed certificate.
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return fmt.Errorf("generate CA RSA key: %w", err)
	}
	caSerial, err := randomSerialNumber()
	if err != nil {
		return fmt.Errorf("generate CA serial number: %w", err)
	}
	caSKI, err := subjectKeyID(&caKey.PublicKey)
	if err != nil {
		return fmt.Errorf("compute CA subjectKeyId: %w", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          caSerial,
		Subject:               pkix.Name{CommonName: "kwok-ca"},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		SubjectKeyId:          caSKI,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		return fmt.Errorf("create CA certificate: %w", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return fmt.Errorf("parse generated CA certificate: %w", err)
	}

	// 2. 2048-bit RSA Admin/Server/Webhook key and signed certificate.
	adminKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return fmt.Errorf("generate admin RSA key: %w", err)
	}
	adminSerial, err := randomSerialNumber()
	if err != nil {
		return fmt.Errorf("generate admin serial number: %w", err)
	}
	adminSKI, err := subjectKeyID(&adminKey.PublicKey)
	if err != nil {
		return fmt.Errorf("compute admin subjectKeyId: %w", err)
	}

	dnsNames := BasePKIDNSSANs(ns)
	seenDNS := make(map[string]struct{}, len(dnsNames)+len(validatedExtra))
	for _, d := range dnsNames {
		seenDNS[d] = struct{}{}
	}
	for _, extra := range validatedExtra {
		if _, dup := seenDNS[extra]; !dup {
			seenDNS[extra] = struct{}{}
			dnsNames = append(dnsNames, extra)
		}
	}

	adminTmpl := &x509.Certificate{
		SerialNumber: adminSerial,
		Subject: pkix.Name{
			CommonName:   "kwok-admin",
			Organization: []string{"system:masters"},
		},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		BasicConstraintsValid: true,
		IsCA:                  false,
		KeyUsage:              x509.KeyUsageContentCommitment | x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		SubjectKeyId:          adminSKI,
		AuthorityKeyId:        caSKI,
		DNSNames:              dnsNames,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1").To4(), net.ParseIP("10.0.0.1").To4()},
	}
	adminDER, err := x509.CreateCertificate(rand.Reader, adminTmpl, caCert, &adminKey.PublicKey, caKey)
	if err != nil {
		return fmt.Errorf("create admin certificate: %w", err)
	}

	caKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(caKey)})
	caCertPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	adminKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(adminKey)})
	adminCertPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: adminDER})

	internalKC := BuildKubeconfigYAML(ns, "https://kwok-kube-apiserver:6443", caCertPEM, adminCertPEM, adminKeyPEM)
	externalKC := BuildKubeconfigYAML(ns, fmt.Sprintf("https://kwok-kube-apiserver.%s.svc:6443", ns), caCertPEM, adminCertPEM, adminKeyPEM)

	metricsToken, err := generateMetricsReaderToken()
	if err != nil {
		return err
	}
	files := map[string][]byte{
		"ca.key":               caKeyPEM,
		"ca.crt":               caCertPEM,
		"admin.key":            adminKeyPEM,
		"admin.crt":            adminCertPEM,
		"kubeconfig":           []byte(internalKC),
		"external-kubeconfig":  []byte(externalKC),
		"token.csv":            []byte(formatMetricsTokenCSV(metricsToken)),
		"metrics-reader-token": []byte(metricsToken + "\n"),
	}
	return writePKIFilesAtomic(targetPKIDir, files)
}

// writePKIFilesAtomic stages all PKI files into a sibling temporary directory (mode 0700)
// and swaps it into place as a single atomic directory rename when targetPKIDir is absent or empty.
// If targetPKIDir already exists and is non-empty, it falls back to deterministic per-file atomic renames.
func writePKIFilesAtomic(targetPKIDir string, files map[string][]byte) error {
	cleanTarget := filepath.Clean(targetPKIDir)
	parentDir := filepath.Dir(cleanTarget)
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return fmt.Errorf("create PKI parent directory %q: %w", parentDir, err)
	}

	stageDir, err := os.MkdirTemp(parentDir, ".pki-stage-*")
	if err != nil {
		return fmt.Errorf("create PKI staging directory in %q: %w", parentDir, err)
	}
	defer func() {
		if stageDir != "" {
			_ = os.RemoveAll(stageDir)
		}
	}()
	if err := os.Chmod(stageDir, 0o700); err != nil {
		return fmt.Errorf("chmod PKI staging directory %q: %w", stageDir, err)
	}

	keys := schema.SortedKeys(files)
	for _, key := range keys {
		tmpPath, sErr := stageTempFile(stageDir, key, files[key], PKIFileMode(key))
		if sErr != nil {
			return sErr
		}
		if rErr := os.Rename(tmpPath, filepath.Join(stageDir, key)); rErr != nil {
			_ = os.Remove(tmpPath)
			return fmt.Errorf("stage PKI file %q: %w", key, rErr)
		}
	}

	// Single atomic directory swap when targetPKIDir does not exist or is an empty directory.
	if err := os.Rename(stageDir, cleanTarget); err == nil {
		stageDir = ""
		return nil
	}

	// Target already exists and is non-empty: perform per-file atomic renames in deterministic key order.
	if err := os.MkdirAll(cleanTarget, 0o700); err != nil {
		return fmt.Errorf("create PKI directory %q: %w", cleanTarget, err)
	}
	if err := os.Chmod(cleanTarget, 0o700); err != nil {
		return fmt.Errorf("chmod PKI directory %q: %w", cleanTarget, err)
	}
	for _, key := range keys {
		srcPath := filepath.Join(stageDir, key)
		dstPath := filepath.Join(cleanTarget, key)
		if err := os.Rename(srcPath, dstPath); err != nil {
			return fmt.Errorf("rename staged PKI file %q: %w", dstPath, err)
		}
	}
	return nil
}

// FetchPKIFromCluster reads existing Secret/kwok-pki from chamberNamespace on the host cluster.
// Returns (true, nil) if written, (false, nil) ONLY when the Secret or Namespace does not exist,
// and an error on auth/RBAC/network/malformed-secret failures.
func FetchPKIFromCluster(ctx context.Context, host *k8sclient.HostClient, chamberNamespace, targetPKIDir string) (bool, error) {
	if host == nil {
		return false, fmt.Errorf("host client must not be nil when fetching Secret/%s in namespace %q", schema.PKISecretName, chamberNamespace)
	}
	sec, err := host.GetSecret(ctx, chamberNamespace, schema.PKISecretName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("failed to read Secret/%s in namespace %q: %w", schema.PKISecretName, chamberNamespace, err)
	}
	if sec == nil || sec.Data == nil {
		return false, fmt.Errorf("Secret/%s in namespace %q has missing 'data' field", schema.PKISecretName, chamberNamespace)
	}

	var missing []string
	for _, k := range schema.PKIRequiredKeys {
		if _, ok := sec.Data[k]; !ok {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 {
		return false, fmt.Errorf("Secret/%s in namespace %q is missing required keys: %s", schema.PKISecretName, chamberNamespace, strings.Join(missing, ", "))
	}

	decoded := make(map[string][]byte, len(schema.PKIRequiredKeys)+2)
	for _, k := range schema.PKIRequiredKeys {
		val := sec.Data[k]
		if len(val) == 0 {
			return false, fmt.Errorf("Secret/%s in namespace %q has empty bytes for required key %q", schema.PKISecretName, chamberNamespace, k)
		}
		decoded[k] = val
	}
	if tokCSV, ok := sec.Data["token.csv"]; ok && len(tokCSV) > 0 {
		decoded["token.csv"] = tokCSV
		if rawTok, hasTok := sec.Data["metrics-reader-token"]; hasTok && len(rawTok) > 0 {
			decoded["metrics-reader-token"] = rawTok
		} else if parsed := extractMetricsTokenFromCSV(tokCSV); parsed != "" {
			decoded["metrics-reader-token"] = []byte(parsed + "\n")
		} else {
			decoded["metrics-reader-token"] = []byte(schema.LegacyMetricsReaderToken + "\n")
		}
	} else {
		decoded["token.csv"] = []byte(schema.MetricsTokenCSV)
		decoded["metrics-reader-token"] = []byte(schema.LegacyMetricsReaderToken + "\n")
	}

	if err := writePKIFilesAtomic(targetPKIDir, decoded); err != nil {
		return false, fmt.Errorf("failed to write Secret/%s from namespace %q: %w", schema.PKISecretName, chamberNamespace, err)
	}
	return true, nil
}

func allPKIFilesCached(dir string) bool {
	for _, k := range schema.PKIRequiredKeys {
		if _, err := os.Stat(filepath.Join(dir, k)); err != nil {
			return false
		}
	}
	return true
}

// EnsurePKIDir ensures all required PKI files exist in targetPKIDir, returning (dir, source, err)
// where source is "cached", "cluster", or "adhoc".
func EnsurePKIDir(
	ctx context.Context,
	host *k8sclient.HostClient,
	chamberNamespace, targetPKIDir string,
	preferCluster, allowAdhocFallback bool,
	extraSANs []string,
) (string, string, error) {
	if allPKIFilesCached(targetPKIDir) {
		tokenPath := filepath.Join(targetPKIDir, "token.csv")
		metricsTokenPath := filepath.Join(targetPKIDir, "metrics-reader-token")
		tokBytes, tokErr := os.ReadFile(tokenPath)
		if os.IsNotExist(tokErr) {
			tokBytes = []byte(schema.MetricsTokenCSV)
			if err := WriteFileMode(tokenPath, tokBytes, PKIFileMode("token.csv")); err != nil {
				return "", "", err
			}
		} else if tokErr != nil {
			return "", "", tokErr
		}
		if _, err := os.Stat(metricsTokenPath); os.IsNotExist(err) {
			parsed := extractMetricsTokenFromCSV(tokBytes)
			if parsed == "" {
				parsed = schema.LegacyMetricsReaderToken
			}
			if err := WriteFileMode(metricsTokenPath, []byte(parsed+"\n"), PKIFileMode("metrics-reader-token")); err != nil {
				return "", "", err
			}
		}
		return targetPKIDir, "cached", nil
	}

	if preferCluster {
		fetched, err := FetchPKIFromCluster(ctx, host, chamberNamespace, targetPKIDir)
		if err != nil {
			return "", "", err
		}
		if fetched {
			return targetPKIDir, "cluster", nil
		}
	}

	if !allowAdhocFallback {
		return "", "", fmt.Errorf(
			"could not read Secret/%s from chamber namespace %q; refusing to substitute untrusted ad-hoc PKI for an already-running chamber",
			schema.PKISecretName, chamberNamespace,
		)
	}
	if err := GenerateAdhocPKI(chamberNamespace, targetPKIDir, extraSANs); err != nil {
		return "", "", err
	}
	return targetPKIDir, "adhoc", nil
}

// InjectCABundleText replaces __KWOK_CA_BUNDLE__ placeholders and existing YAML/JSON caBundle fields.
func InjectCABundleText(rawText string, caCertPEM []byte) (string, bool) {
	caB64 := base64.StdEncoding.EncodeToString(caCertPEM)
	text := strings.ReplaceAll(rawText, schema.CABundlePlaceholder, caB64)
	text = caBundleYAMLRe.ReplaceAllString(text, "${1}"+caB64)
	text = caBundleJSONRe.ReplaceAllString(text, "${1}"+caB64+"${2}")
	return text, text != rawText
}

// InjectCABundleIntoManifests injects the base64-encoded CA certificate into webhook/CRD caBundle fields.
func InjectCABundleIntoManifests(manifestsDir string, caCertPEM []byte) error {
	for _, fname := range schema.CABundleManifestFiles {
		fpath := filepath.Join(manifestsDir, fname)
		raw, err := os.ReadFile(fpath)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return fmt.Errorf("read manifest %q: %w", fpath, err)
		}
		updated, _ := InjectCABundleText(string(raw), caCertPEM)
		if err := os.WriteFile(fpath, []byte(updated), 0o644); err != nil {
			return fmt.Errorf("write manifest %q: %w", fpath, err)
		}
	}
	return nil
}
