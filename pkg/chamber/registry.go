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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const ociManifestAcceptHeader = "application/vnd.oci.image.index.v1+json, " +
	"application/vnd.oci.image.manifest.v1+json, " +
	"application/vnd.docker.distribution.manifest.list.v2+json, " +
	"application/vnd.docker.distribution.manifest.v2+json"

var invalidTagCharsRe = regexp.MustCompile(`[^A-Za-z0-9_.-]+`)

// RegistryImageEntry describes an image tag stored in a per-chamber OCI Distribution v2 registry.
type RegistryImageEntry struct {
	Repository string `json:"repository"`
	Tag        string `json:"tag"`
	Digest     string `json:"digest"`
	ImageRef   string `json:"image_ref"`
}

// RegistryMemoryUsage describes tmpfs utilization inside deployment/kwok-registry.
type RegistryMemoryUsage struct {
	Filesystem   string  `json:"filesystem"`
	TotalMiB     float64 `json:"total_mib"`
	UsedMiB      float64 `json:"used_mib"`
	AvailableMiB float64 `json:"available_mib"`
	UsePercent   string  `json:"use_percent"`
	Mountpoint   string  `json:"mountpoint"`
}

func sanitizeRegistryTag(raw string) string {
	clean := invalidTagCharsRe.ReplaceAllString(strings.TrimSpace(raw), "-")
	clean = strings.Trim(clean, ".-")
	if clean == "" {
		return "adhoc"
	}
	return clean
}

// ProbeRegistryReady checks GET <baseURL>/v2/ bypassing any ambient HTTP proxy.
func ProbeRegistryReady(ctx context.Context, baseURL string, timeout time.Duration) bool {
	if timeout <= 0 {
		timeout = 1500 * time.Millisecond
	}
	client := noProxyHTTPClient(timeout)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/v2/", nil)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}

// FetchRegistryManifestDigest queries HEAD <baseURL>/v2/<repo>/manifests/<tag> and returns Docker-Content-Digest.
func FetchRegistryManifestDigest(ctx context.Context, baseURL, repo, tag string) (string, error) {
	client := noProxyHTTPClient(10 * time.Second)
	u := fmt.Sprintf("%s/v2/%s/manifests/%s", strings.TrimRight(baseURL, "/"), strings.Trim(repo, "/"), tag)
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", ociManifestAcceptHeader)
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("HEAD %s returned HTTP %d", u, resp.StatusCode)
	}
	return strings.TrimSpace(resp.Header.Get("Docker-Content-Digest")), nil
}

// ListRegistryImages queries /v2/_catalog, /v2/<repo>/tags/list, and HEAD digests on an OCI v2 registry.
func ListRegistryImages(ctx context.Context, baseURL, displayHost string) ([]RegistryImageEntry, error) {
	client := noProxyHTTPClient(10 * time.Second)
	cleanBase := strings.TrimRight(baseURL, "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, cleanBase+"/v2/_catalog", nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	body, rErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if rErr != nil {
		return nil, rErr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("GET /v2/_catalog returned HTTP %d", resp.StatusCode)
	}
	var catalog struct {
		Repositories []string `json:"repositories"`
	}
	if err := json.Unmarshal(body, &catalog); err != nil {
		return nil, fmt.Errorf("decode /v2/_catalog: %w", err)
	}

	var entries []RegistryImageEntry
	for _, repo := range catalog.Repositories {
		var tags []string
		tReq, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/v2/%s/tags/list", cleanBase, repo), nil)
		if err == nil {
			if tResp, tErr := client.Do(tReq); tErr == nil {
				tBody, _ := io.ReadAll(tResp.Body)
				_ = tResp.Body.Close()
				if tResp.StatusCode >= 200 && tResp.StatusCode < 300 {
					var td struct {
						Tags []string `json:"tags"`
					}
					if json.Unmarshal(tBody, &td) == nil {
						tags = td.Tags
					}
				}
			}
		}
		sort.Strings(tags)
		for _, t := range tags {
			digest, _ := FetchRegistryManifestDigest(ctx, cleanBase, repo, t)
			ref := fmt.Sprintf("%s/%s:%s", displayHost, repo, t)
			if displayHost == "" {
				ref = fmt.Sprintf("%s:%s", repo, t)
			}
			entries = append(entries, RegistryImageEntry{
				Repository: repo,
				Tag:        t,
				Digest:     digest,
				ImageRef:   ref,
			})
		}
	}
	return entries, nil
}

// DeleteRegistryManifest issues DELETE <baseURL>/v2/<repo>/manifests/<digest>.
func DeleteRegistryManifest(ctx context.Context, baseURL, repo, digest string) error {
	if strings.TrimSpace(digest) == "" {
		return errors.New("manifest digest must be non-empty")
	}
	client := noProxyHTTPClient(15 * time.Second)
	u := fmt.Sprintf("%s/v2/%s/manifests/%s", strings.TrimRight(baseURL, "/"), strings.Trim(repo, "/"), strings.TrimSpace(digest))
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, u, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("DELETE %s returned HTTP %d: %s", u, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func (m *ChamberManager) registryBaseURL() string {
	if m.registryBaseURLOverride != "" {
		return strings.TrimRight(m.registryBaseURLOverride, "/")
	}
	return fmt.Sprintf("http://127.0.0.1:%d", m.RegistryPort)
}

// ResolveClusterRegistryPort inspects all host Services to reuse an existing kwok-registry NodePort
// or linear-probe a collision-free NodePort in 30000..32767.
func (m *ChamberManager) ResolveClusterRegistryPort(ctx context.Context, checkCluster bool) (int, error) {
	if !checkCluster {
		return m.RegistryPort, nil
	}
	host, err := m.EnsureHostClient()
	if err != nil {
		fmt.Fprintf(os.Stderr, "WARN: Could not initialize host client to check NodePort collisions (keeping registry port %d): %v\n", m.RegistryPort, err)
		return m.RegistryPort, nil
	}
	listCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	svcList, err := host.ListAllServices(listCtx)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "WARN: Could not list host cluster Services to check NodePort collisions (keeping registry port %d): %v\n", m.RegistryPort, err)
		return m.RegistryPort, nil
	}

	otherUsed := make(map[int]string)
	for _, svc := range svcList.Items {
		for _, p := range svc.Spec.Ports {
			if p.NodePort <= 0 {
				continue
			}
			np := int(p.NodePort)
			if svc.Namespace == m.ChamberNamespace && svc.Name == "kwok-registry" {
				m.mu.Lock()
				m.RegistryPort = np
				m.registryPortResolved = true
				m.mu.Unlock()
				return np, nil
			}
			otherUsed[np] = fmt.Sprintf("%s/%s", svc.Namespace, svc.Name)
		}
	}

	if _, conflict := otherUsed[m.RegistryPort]; !conflict {
		m.mu.Lock()
		m.registryPortResolved = true
		m.mu.Unlock()
		return m.RegistryPort, nil
	}

	if m.explicitRegistryPort != nil {
		holder := otherUsed[m.RegistryPort]
		return 0, fmt.Errorf(
			"requested --registry-port %d is already allocated by Service %q; choose an unused NodePort in %d..%d or tear down that chamber first",
			m.RegistryPort, holder, schema.NodePortMin, schema.NodePortMax,
		)
	}

	prevPort := m.RegistryPort
	holder := otherUsed[prevPort]
	span := schema.NodePortMax - schema.NodePortMin + 1
	for offset := 1; offset < span; offset++ {
		cand := schema.NodePortMin + ((prevPort - schema.NodePortMin + offset) % span)
		if _, taken := otherUsed[cand]; !taken {
			m.mu.Lock()
			m.RegistryPort = cand
			m.registryPortResolved = true
			m.mu.Unlock()
			fmt.Fprintf(
				os.Stderr,
				"    Note: NodePort %d is in use by '%s'; selected free per-chamber registry NodePort %d for '%s'.\n",
				prevPort, holder, cand, m.ChamberNamespace,
			)
			return cand, nil
		}
	}
	return 0, fmt.Errorf("no free Kubernetes NodePorts available in %d..%d", schema.NodePortMin, schema.NodePortMax)
}

// StageRegistryOnly deploys Namespace + per-chamber in-memory kwok-registry before full rollout and connects PF.
func (m *ChamberManager) StageRegistryOnly(ctx context.Context, timeout time.Duration) (string, error) {
	if _, err := m.EnsureNamespaceSafeForApply(ctx, false); err != nil {
		return "", err
	}
	m.mu.Lock()
	resolved := m.registryPortResolved
	m.mu.Unlock()
	if _, err := m.ResolveClusterRegistryPort(ctx, !resolved); err != nil {
		return "", err
	}

	stageDir, err := os.MkdirTemp("", "kueue-optimizer-registry-stage-")
	if err != nil {
		return "", fmt.Errorf("create registry stage dir: %w", err)
	}
	defer os.RemoveAll(stageDir)

	for _, fname := range []string{"namespace.yaml", "registry.yaml"} {
		raw, rErr := os.ReadFile(filepath.Join(m.DeployDir, "base", fname))
		if rErr != nil {
			return "", fmt.Errorf("read deploy/base/%s: %w", fname, rErr)
		}
		if wErr := os.WriteFile(filepath.Join(stageDir, fname), raw, 0o644); wErr != nil {
			return "", fmt.Errorf("write staged %s: %w", fname, wErr)
		}
	}
	if err := PatchNamespaceManifest(filepath.Join(stageDir, "namespace.yaml"), m.ChamberNamespace); err != nil {
		return "", err
	}
	if err := PatchRegistryManifest(stageDir, m.RegistryPort, m.RegistryMemoryLimit); err != nil {
		return "", err
	}
	if err := PatchChamberResourceProfile(stageDir, m.ResourceProfile); err != nil {
		return "", err
	}
	kustContent := fmt.Sprintf(
		"apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\nnamespace: %s\nresources:\n- namespace.yaml\n- registry.yaml\n",
		m.ChamberNamespace,
	)
	if err := os.WriteFile(filepath.Join(stageDir, "kustomization.yaml"), []byte(kustContent), 0o644); err != nil {
		return "", err
	}

	fmt.Printf(
		"==> Staging per-chamber in-memory image registry in '%s' (NodePort %d, memory limit %s)...\n",
		m.ChamberNamespace, m.RegistryPort, m.RegistryMemoryLimit,
	)
	if _, err := m.EnsureNamespaceSafeForApply(ctx, true); err != nil {
		return "", err
	}
	if err := m.ApplyChamberManifests(ctx, stageDir); err != nil {
		return "", err
	}
	if timeout <= 0 {
		timeout = 180 * time.Second
	}
	if err := m.waitForDeploymentReady(ctx, "kwok-registry", timeout); err != nil {
		return "", err
	}
	return m.EnsureRegistryConnection(ctx, 60*time.Second)
}

// EnsureRegistryConnection ensures an in-process SPDY ServicePortForward on 127.0.0.1:<RegistryPort> -> svc/kwok-registry:5000.
func (m *ChamberManager) EnsureRegistryConnection(ctx context.Context, timeout time.Duration) (string, error) {
	if m.registryBaseURLOverride != "" {
		return fmt.Sprintf("localhost:%d", m.RegistryPort), nil
	}
	m.mu.Lock()
	resolved := m.registryPortResolved
	m.mu.Unlock()
	if _, err := m.ResolveClusterRegistryPort(ctx, !resolved); err != nil {
		return "", err
	}
	if timeout <= 0 {
		timeout = 45 * time.Second
	}

	m.pfMu.Lock()
	defer m.pfMu.Unlock()

	if m.registryPF != nil && m.registryPFPort == m.RegistryPort && ProbeRegistryReady(ctx, m.registryBaseURL(), 1500*time.Millisecond) {
		return fmt.Sprintf("localhost:%d", m.RegistryPort), nil
	}
	if m.registryPF != nil {
		m.registryPF.Close()
		m.registryPF = nil
		m.registryPFPort = 0
	}

	if !k8sclient.WaitLocalhostPortFree(ctx, m.RegistryPort, 1500*time.Millisecond) {
		return "", fmt.Errorf(
			"local port 127.0.0.1:%d is already in use by another process/chamber; refusing to connect to an unverified registry for namespace %q",
			m.RegistryPort, m.ChamberNamespace,
		)
	}

	host, err := m.EnsureHostClient()
	if err != nil {
		return "", err
	}

	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			break
		}
		pfCtx, pfCancel := context.WithTimeout(ctx, min(10*time.Second, rem))
		pf, pfErr := host.PortForwardService(pfCtx, m.ChamberNamespace, "kwok-registry", m.RegistryPort, 5000)
		pfCancel()
		if pfErr != nil {
			lastErr = pfErr
		} else {
			ready := false
			for probe := 0; probe < 10 && time.Now().Before(deadline); probe++ {
				if ProbeRegistryReady(ctx, m.registryBaseURL(), 1500*time.Millisecond) {
					ready = true
					break
				}
				timer := time.NewTimer(300 * time.Millisecond)
				select {
				case <-ctx.Done():
					timer.Stop()
					pf.Close()
					return "", ctx.Err()
				case <-timer.C:
				}
			}
			if ready {
				m.registryPF = pf
				m.registryPFPort = pf.LocalPort()
				return fmt.Sprintf("localhost:%d", m.RegistryPort), nil
			}
			pf.Close()
			lastErr = fmt.Errorf("registry /v2/ probe failed on 127.0.0.1:%d", m.RegistryPort)
		}
		if time.Now().After(deadline) {
			break
		}
		timer := time.NewTimer(500 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", ctx.Err()
		case <-timer.C:
		}
	}
	return "", fmt.Errorf(
		"timed out waiting to connect to per-chamber registry svc/kwok-registry in namespace %q on localhost:%d: %v",
		m.ChamberNamespace, m.RegistryPort, lastErr,
	)
}

func (m *ChamberManager) ensureRegistryStagedOrConnected(ctx context.Context, stageIfNeeded bool) error {
	if m.registryBaseURLOverride != "" {
		return nil
	}
	if stageIfNeeded {
		host, err := m.EnsureHostClient()
		if err != nil {
			return err
		}
		checkCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		_, gErr := host.GetDeployment(checkCtx, m.ChamberNamespace, "kwok-registry")
		cancel()
		if gErr != nil {
			_, err := m.StageRegistryOnly(ctx, 180*time.Second)
			return err
		}
	}
	_, err := m.EnsureRegistryConnection(ctx, 45*time.Second)
	return err
}

// ListChamberRegistryImages connects to the chamber registry and lists all stored images and digests.
func (m *ChamberManager) ListChamberRegistryImages(ctx context.Context) ([]RegistryImageEntry, error) {
	if _, err := m.EnsureRegistryConnection(ctx, 30*time.Second); err != nil {
		return nil, err
	}
	return ListRegistryImages(ctx, m.registryBaseURL(), fmt.Sprintf("localhost:%d", m.RegistryPort))
}

// DeleteChamberRegistryImage deletes an image ref (tag or @sha256:digest) from the chamber registry
// and optionally runs garbage collection to reclaim tmpfs RAM.
func (m *ChamberManager) DeleteChamberRegistryImage(ctx context.Context, imageRef string, runGC bool) (string, error) {
	if _, err := m.EnsureRegistryConnection(ctx, 30*time.Second); err != nil {
		return "", err
	}
	_, repoPath, qual, err := schema.ParseImageRef(imageRef)
	if err != nil {
		return "", err
	}
	digest := qual
	if !strings.HasPrefix(digest, "sha256:") {
		d, dErr := FetchRegistryManifestDigest(ctx, m.registryBaseURL(), repoPath, qual)
		if dErr != nil {
			return "", dErr
		}
		if d == "" {
			return "", fmt.Errorf("registry did not return Docker-Content-Digest for %s:%s", repoPath, qual)
		}
		digest = d
	}
	if err := DeleteRegistryManifest(ctx, m.registryBaseURL(), repoPath, digest); err != nil {
		return "", err
	}
	if runGC {
		if _, err := m.GarbageCollectChamberRegistry(ctx, true); err != nil {
			return digest, err
		}
	}
	return digest, nil
}

// GetChamberRegistryMemoryUsage inspects tmpfs (/var/lib/registry) usage via HostClient.ExecInDeployment.
func (m *ChamberManager) GetChamberRegistryMemoryUsage(ctx context.Context) (*RegistryMemoryUsage, error) {
	host, err := m.EnsureHostClient()
	if err != nil {
		return nil, err
	}
	execCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	stdout, _, err := host.ExecInDeployment(execCtx, m.ChamberNamespace, "kwok-registry", "", []string{"df", "-k", "/var/lib/registry"})
	if err != nil || strings.TrimSpace(stdout) == "" {
		return nil, err
	}
	return parseDFOutput(stdout)
}

func parseDFOutput(stdout string) (*RegistryMemoryUsage, error) {
	var lines []string
	for _, ln := range strings.Split(strings.TrimSpace(stdout), "\n") {
		if t := strings.TrimSpace(ln); t != "" {
			lines = append(lines, t)
		}
	}
	if len(lines) < 2 {
		return nil, fmt.Errorf("unexpected df output: %q", stdout)
	}
	parts := strings.Fields(lines[len(lines)-1])
	if len(parts) < 6 {
		return nil, fmt.Errorf("unexpected df line: %q", lines[len(lines)-1])
	}
	totalKiB, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return nil, err
	}
	usedKiB, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil {
		return nil, err
	}
	availKiB, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil {
		return nil, err
	}
	round2 := func(v float64) float64 { return math.Round(v*100.0) / 100.0 }
	return &RegistryMemoryUsage{
		Filesystem:   parts[0],
		TotalMiB:     round2(float64(totalKiB) / 1024.0),
		UsedMiB:      round2(float64(usedKiB) / 1024.0),
		AvailableMiB: round2(float64(availKiB) / 1024.0),
		UsePercent:   parts[4],
		Mountpoint:   parts[5],
	}, nil
}

// GarbageCollectChamberRegistry runs `registry garbage-collect` inside deployment/kwok-registry.
func (m *ChamberManager) GarbageCollectChamberRegistry(ctx context.Context, deleteUntagged bool) (string, error) {
	host, err := m.EnsureHostClient()
	if err != nil {
		return "", err
	}
	cmd := []string{"registry", "garbage-collect"}
	if deleteUntagged {
		cmd = append(cmd, "--delete-untagged=true")
	}
	cmd = append(cmd, "/etc/docker/registry/config.yml")
	execCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	stdout, stderr, err := host.ExecInDeployment(execCtx, m.ChamberNamespace, "kwok-registry", "", cmd)
	if err != nil {
		return stdout + stderr, err
	}
	return stdout + stderr, nil
}
