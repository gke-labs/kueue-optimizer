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
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const ociManifestAcceptHeader = "application/vnd.oci.image.index.v1+json, " +
	"application/vnd.oci.image.manifest.v1+json, " +
	"application/vnd.docker.distribution.manifest.list.v2+json, " +
	"application/vnd.docker.distribution.manifest.v2+json"

var (
	invalidTagCharsRe = regexp.MustCompile(`[^A-Za-z0-9_.-]+`)
	linkHeaderEntryRe = regexp.MustCompile(`<([^>]+)>([^,]*)`)
)

const maxRegistryCatalogPages = 100

type registryHTTPError struct {
	method     string
	url        string
	statusCode int
}

func (e *registryHTTPError) Error() string {
	return fmt.Sprintf("%s %s returned HTTP %d", e.method, e.url, e.statusCode)
}

func escapeRegistryRepoPath(repo string) string {
	trimmed := strings.Trim(repo, "/")
	if trimmed == "" {
		return ""
	}
	parts := strings.Split(trimmed, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return strings.Join(parts, "/")
}

func parseRegistryNextLink(base *url.URL, headers []string) (string, error) {
	for _, h := range headers {
		for _, m := range linkHeaderEntryRe.FindAllStringSubmatch(h, -1) {
			rawRef := strings.TrimSpace(m[1])
			params := strings.Split(m[2], ";")
			isNext := false
			for _, p := range params {
				kv := strings.SplitN(strings.TrimSpace(p), "=", 2)
				if len(kv) != 2 || !strings.EqualFold(strings.TrimSpace(kv[0]), "rel") {
					continue
				}
				val := strings.Trim(strings.TrimSpace(kv[1]), `"`)
				for _, tok := range strings.Fields(val) {
					if strings.EqualFold(tok, "next") {
						isNext = true
						break
					}
				}
			}
			if !isNext || rawRef == "" {
				continue
			}
			ref, err := url.Parse(rawRef)
			if err != nil {
				return "", fmt.Errorf("parse registry Link header %q: %w", rawRef, err)
			}
			resolved := base.ResolveReference(ref)
			if resolved.Scheme != base.Scheme || resolved.Host != base.Host {
				return "", fmt.Errorf("registry Link header %q points outside %s://%s", rawRef, base.Scheme, base.Host)
			}
			return resolved.String(), nil
		}
	}
	return "", nil
}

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
	return probeHTTPReady(ctx, baseURL, "/v2/", timeout)
}

// FetchRegistryManifestDigest queries HEAD <baseURL>/v2/<repo>/manifests/<tag> and returns Docker-Content-Digest.
func FetchRegistryManifestDigest(ctx context.Context, baseURL, repo, tag string) (string, error) {
	return fetchRegistryManifestDigestWithClient(ctx, noProxyHTTPClient(10*time.Second), baseURL, repo, tag)
}

func fetchRegistryManifestDigestWithClient(ctx context.Context, client *http.Client, baseURL, repo, tag string) (string, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	u := fmt.Sprintf("%s/v2/%s/manifests/%s", strings.TrimRight(baseURL, "/"), escapeRegistryRepoPath(repo), url.PathEscape(tag))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodHead, u, nil)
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
		return "", &registryHTTPError{method: http.MethodHead, url: u, statusCode: resp.StatusCode}
	}
	return strings.TrimSpace(resp.Header.Get("Docker-Content-Digest")), nil
}

// ListRegistryImages queries /v2/_catalog, /v2/<repo>/tags/list, and HEAD digests on an OCI v2 registry.
func ListRegistryImages(ctx context.Context, baseURL, displayHost string) ([]RegistryImageEntry, error) {
	return listRegistryImagesWithClient(ctx, noProxyHTTPClient(0), baseURL, displayHost)
}

func listRegistryImagesWithClient(ctx context.Context, client *http.Client, baseURL, displayHost string) ([]RegistryImageEntry, error) {
	cleanBase := strings.TrimRight(baseURL, "/")
	baseParsed, err := url.Parse(cleanBase)
	if err != nil {
		return nil, fmt.Errorf("parse registry base URL %q: %w", baseURL, err)
	}

	var repos []string
	nextURL := cleanBase + "/v2/_catalog"
	seenURLs := make(map[string]bool)
	for page := 0; nextURL != ""; page++ {
		if page >= maxRegistryCatalogPages {
			return nil, fmt.Errorf("GET /v2/_catalog exceeded %d pages", maxRegistryCatalogPages)
		}
		if seenURLs[nextURL] {
			break
		}
		seenURLs[nextURL] = true

		catCtx, catCancel := context.WithTimeout(ctx, 10*time.Second)
		req, err := http.NewRequestWithContext(catCtx, http.MethodGet, nextURL, nil)
		if err != nil {
			catCancel()
			return nil, err
		}
		resp, err := client.Do(req)
		if err != nil {
			catCancel()
			return nil, err
		}
		body, rErr := io.ReadAll(resp.Body)
		linkHeaders := resp.Header.Values("Link")
		statusCode := resp.StatusCode
		_ = resp.Body.Close()
		catCancel()
		if rErr != nil {
			return nil, rErr
		}
		if statusCode < 200 || statusCode >= 300 {
			return nil, fmt.Errorf("GET /v2/_catalog returned HTTP %d", statusCode)
		}
		var catalog struct {
			Repositories []string `json:"repositories"`
		}
		if err := json.Unmarshal(body, &catalog); err != nil {
			return nil, fmt.Errorf("decode /v2/_catalog: %w", err)
		}
		for _, r := range catalog.Repositories {
			if trimmed := strings.Trim(r, "/"); trimmed != "" {
				repos = append(repos, trimmed)
			}
		}
		nextURL, err = parseRegistryNextLink(baseParsed, linkHeaders)
		if err != nil {
			return nil, err
		}
	}
	slices.Sort(repos)
	repos = slices.Compact(repos)

	var entries []RegistryImageEntry
	for _, repo := range repos {
		escRepo := escapeRegistryRepoPath(repo)
		tCtx, tCancel := context.WithTimeout(ctx, 10*time.Second)
		tReq, err := http.NewRequestWithContext(tCtx, http.MethodGet, fmt.Sprintf("%s/v2/%s/tags/list", cleanBase, escRepo), nil)
		if err != nil {
			tCancel()
			return nil, fmt.Errorf("build /v2/%s/tags/list request: %w", repo, err)
		}
		tResp, tErr := client.Do(tReq)
		if tErr != nil {
			tCancel()
			return nil, fmt.Errorf("GET /v2/%s/tags/list: %w", repo, tErr)
		}
		tBody, rErr := io.ReadAll(tResp.Body)
		_ = tResp.Body.Close()
		tCancel()
		if rErr != nil {
			return nil, fmt.Errorf("read /v2/%s/tags/list response: %w", repo, rErr)
		}
		if tResp.StatusCode == http.StatusNotFound {
			// Repository deleted/GC'd between /v2/_catalog and /v2/<repo>/tags/list.
			continue
		}
		if tResp.StatusCode < 200 || tResp.StatusCode >= 300 {
			return nil, fmt.Errorf("GET /v2/%s/tags/list returned HTTP %d", repo, tResp.StatusCode)
		}
		var td struct {
			Tags []string `json:"tags"`
		}
		if err := json.Unmarshal(tBody, &td); err != nil {
			return nil, fmt.Errorf("decode /v2/%s/tags/list: %w", repo, err)
		}
		tags := td.Tags
		slices.Sort(tags)
		for _, t := range tags {
			digest, dErr := fetchRegistryManifestDigestWithClient(ctx, client, cleanBase, repo, t)
			if dErr != nil {
				var httpErr *registryHTTPError
				if errors.As(dErr, &httpErr) && httpErr.statusCode == http.StatusNotFound {
					// Tag deleted/GC'd between /v2/<repo>/tags/list and HEAD manifest.
					continue
				}
				return nil, fmt.Errorf("HEAD /v2/%s/manifests/%s: %w", repo, t, dErr)
			}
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
	return deleteRegistryManifestWithClient(ctx, noProxyHTTPClient(0), baseURL, repo, digest)
}

func deleteRegistryManifestWithClient(ctx context.Context, client *http.Client, baseURL, repo, digest string) error {
	if strings.TrimSpace(digest) == "" {
		return errors.New("manifest digest must be non-empty")
	}
	reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	u := fmt.Sprintf("%s/v2/%s/manifests/%s", strings.TrimRight(baseURL, "/"), escapeRegistryRepoPath(repo), url.PathEscape(strings.TrimSpace(digest)))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodDelete, u, nil)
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
	return fmt.Sprintf("http://127.0.0.1:%d", m.EffectiveRegistryPort())
}

func assignRegistryPortsFromServices(svcList *corev1.ServiceList, mgrs []*ChamberManager, warnOnReassign bool) error {
	targetNS := make(map[string]bool, len(mgrs))
	for _, m := range mgrs {
		targetNS[m.ChamberNamespace] = true
	}

	occupiedPorts := map[int]string{}
	ownPorts := map[string]int{}
	for _, svc := range svcList.Items {
		for _, p := range svc.Spec.Ports {
			if p.NodePort <= 0 {
				continue
			}
			np := int(p.NodePort)
			if targetNS[svc.Namespace] && svc.Name == "kwok-registry" {
				ownPorts[svc.Namespace] = np
			} else {
				occupiedPorts[np] = fmt.Sprintf("%s/%s", svc.Namespace, svc.Name)
			}
		}
	}

	const span = schema.NodePortMax - schema.NodePortMin + 1
	reserved := make(map[int]bool, len(occupiedPorts)+len(ownPorts))
	for p := range occupiedPorts {
		reserved[p] = true
	}
	for _, p := range ownPorts {
		reserved[p] = true
	}

	for _, mgr := range mgrs {
		var chosen int
		if existing, ok := ownPorts[mgr.ChamberNamespace]; ok {
			chosen = existing
		} else {
			cand := mgr.EffectiveRegistryPort()
			if !reserved[cand] {
				chosen = cand
			} else {
				holder := occupiedPorts[cand]
				if mgr.explicitRegistryPort != nil {
					if warnOnReassign {
						return fmt.Errorf(
							"requested --registry-port %d is already allocated by Service %q; choose an unused NodePort in %d..%d or tear down that chamber first",
							cand, holder, schema.NodePortMin, schema.NodePortMax,
						)
					}
					if holder == "" {
						holder = "another federation chamber"
					}
					return fmt.Errorf("requested registry NodePort %d for chamber %q is already in use by %q", cand, mgr.ChamberNamespace, holder)
				}
				chosen = -1
				for offset := 1; offset < span; offset++ {
					probe := schema.NodePortMin + ((cand - schema.NodePortMin + offset) % span)
					if !reserved[probe] {
						chosen = probe
						break
					}
				}
				if chosen < 0 {
					return fmt.Errorf("no free Kubernetes NodePorts available in %d..%d for chamber %q", schema.NodePortMin, schema.NodePortMax, mgr.ChamberNamespace)
				}
				if warnOnReassign {
					mgr.warnf(
						"    Note: NodePort %d is in use by '%s'; selected free per-chamber registry NodePort %d for '%s'.\n",
						cand, holder, chosen, mgr.ChamberNamespace,
					)
				}
			}
			reserved[chosen] = true
		}
		mgr.setRegistryPort(chosen, true)
	}
	return nil
}

// AdoptExistingRegistryNodePort inspects only this chamber's own kwok-registry Service
// (never listing unrelated namespaces' Services or printing collision warnings) and adopts
// its live NodePort whenever one is assigned (including when --registry-port was set,
// matching assignRegistryPortsFromServices). It latches registryPortAdoptAttempted only
// when a NodePort is adopted or the Service lookup returns NotFound/Forbidden (so
// EnsureRegistryConnection does not fall back to a cluster-wide Service list, while
// transient client/timeout/5xx/network errors remain retryable). It sets
// registryPortResolved only when an existing Service NodePort was actually adopted so a
// subsequent DeployChamber or StageRegistryOnly still runs cluster-wide collision checks
// when the Service does not exist.
func (m *ChamberManager) AdoptExistingRegistryNodePort(ctx context.Context) int {
	var (
		chosen  int
		adopted bool
		latch   bool
	)
	if host, err := m.EnsureHostClient(); err == nil && host != nil && host.Clientset() != nil {
		svcCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		svc, getErr := host.Clientset().CoreV1().Services(m.ChamberNamespace).Get(svcCtx, "kwok-registry", metav1.GetOptions{})
		cancel()
		if getErr == nil && svc != nil {
			for _, p := range svc.Spec.Ports {
				if p.NodePort > 0 {
					chosen = int(p.NodePort)
					adopted = true
					break
				}
			}
		} else if apierrors.IsNotFound(getErr) || apierrors.IsForbidden(getErr) {
			latch = true
		}
	}
	m.mu.Lock()
	if adopted || latch {
		m.registryPortAdoptAttempted = true
	}
	if adopted {
		m.RegistryPort = chosen
		m.registryPortResolved = true
	}
	result := m.RegistryPort
	m.mu.Unlock()
	return result
}

// ResolveClusterRegistryPort inspects all host Services to reuse an existing kwok-registry NodePort
// or linear-probe a collision-free NodePort in 30000..32767.
func (m *ChamberManager) ResolveClusterRegistryPort(ctx context.Context, checkCluster bool) (int, error) {
	curPort := m.EffectiveRegistryPort()
	if !checkCluster {
		return curPort, nil
	}
	host, err := m.EnsureHostClient()
	if err != nil {
		if m.explicitRegistryPort != nil {
			return 0, fmt.Errorf("explicit --registry-port %d could not be verified against host cluster: %w", curPort, err)
		}
		m.warnf("WARN: Could not initialize host client to check NodePort collisions (keeping registry port %d): %v\n", curPort, err)
		return curPort, nil
	}
	listCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	svcList, err := host.ListAllServices(listCtx)
	cancel()
	if err != nil {
		if m.explicitRegistryPort != nil {
			return 0, fmt.Errorf("explicit --registry-port %d could not be verified (list host Services failed): %w", curPort, err)
		}
		m.warnf("WARN: Could not list host cluster Services to check NodePort collisions (keeping registry port %d): %v\n", curPort, err)
		return curPort, nil
	}
	if err := assignRegistryPortsFromServices(svcList, []*ChamberManager{m}, true); err != nil {
		return 0, err
	}
	return m.EffectiveRegistryPort(), nil
}

// StageRegistryOnly deploys Namespace + per-chamber in-memory kwok-registry before full rollout and connects PF.
func (m *ChamberManager) StageRegistryOnly(ctx context.Context, timeout time.Duration) (string, error) {
	deployDir, err := m.ensureDeployDir()
	if err != nil {
		return "", err
	}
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
		raw, rErr := os.ReadFile(filepath.Join(deployDir, "base", fname))
		if rErr != nil {
			return "", fmt.Errorf("read deploy/base/%s: %w", fname, rErr)
		}
		if wErr := os.WriteFile(filepath.Join(stageDir, fname), raw, 0o644); wErr != nil {
			return "", fmt.Errorf("write staged %s: %w", fname, wErr)
		}
	}
	regPort := m.EffectiveRegistryPort()
	if err := PatchNamespaceManifest(filepath.Join(stageDir, "namespace.yaml"), m.ChamberNamespace); err != nil {
		return "", err
	}
	if err := PatchRegistryManifest(stageDir, regPort, m.RegistryMemoryLimit); err != nil {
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

	m.printf(
		"==> Staging per-chamber in-memory image registry in '%s' (NodePort %d, memory limit %s)...\n",
		m.ChamberNamespace, regPort, m.RegistryMemoryLimit,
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
		return fmt.Sprintf("localhost:%d", m.EffectiveRegistryPort()), nil
	}
	m.mu.Lock()
	skipClusterResolve := m.registryPortResolved || m.registryPortAdoptAttempted
	m.mu.Unlock()
	if _, err := m.ResolveClusterRegistryPort(ctx, !skipClusterResolve); err != nil {
		return "", err
	}
	if timeout <= 0 {
		timeout = 45 * time.Second
	}

	startGen := m.closeGen.Load()
	m.pfMu.Lock()
	defer m.pfMu.Unlock()
	if m.closeGen.Load() != startGen {
		return "", fmt.Errorf("chamber manager closed while establishing registry connection")
	}
	ctx, cancel := m.withCloseContext(ctx, startGen)
	defer cancel()

	regPort := m.EffectiveRegistryPort()
	client := m.noProxyClient(0)
	regURL := m.registryBaseURL()
	if m.registryPF != nil && m.registryPFPort == regPort && probeHTTPReadyWithClient(ctx, client, regURL, "/v2/", 1500*time.Millisecond) {
		return fmt.Sprintf("localhost:%d", regPort), nil
	}
	if m.registryPF != nil {
		m.registryPF.Close()
		m.registryPF = nil
		m.registryPFPort = 0
	}

	pf, err := m.connectPortForwardLocked(ctx, startGen, portForwardConnectSpec{
		svcName:     "kwok-registry",
		localPort:   regPort,
		remotePort:  5000,
		timeout:     timeout,
		dialTimeout: 10 * time.Second,
		inUseMsg: fmt.Sprintf(
			"local port 127.0.0.1:%d is already in use by another process/chamber; refusing to connect to an unverified registry for namespace %q",
			regPort, m.ChamberNamespace,
		),
		probeFailMsg: func(boundPort int) string {
			return fmt.Sprintf("registry /v2/ probe failed on 127.0.0.1:%d", boundPort)
		},
		timeoutMsg: func(_ int, _ int, lastErr error) string {
			return fmt.Sprintf("timed out waiting to connect to per-chamber registry svc/kwok-registry in namespace %q on localhost:%d: %v", m.ChamberNamespace, regPort, lastErr)
		},
		onDial: func(_ *k8sclient.ServicePortForward, deadline time.Time) (bool, func(), error) {
			ready, pErr := probeUntilReady(ctx, deadline, 10, 300*time.Millisecond, func(probeCtx context.Context, rem time.Duration) bool {
				return probeHTTPReadyWithClient(probeCtx, client, regURL, "/v2/", min(1500*time.Millisecond, rem))
			})
			return ready, nil, pErr
		},
	})
	if err != nil {
		return "", err
	}
	if m.closeGen.Load() != startGen {
		pf.Close()
		return "", fmt.Errorf("chamber manager closed during registry port-forward setup")
	}
	m.registryPF = pf
	m.registryPFPort = pf.LocalPort()
	return fmt.Sprintf("localhost:%d", regPort), nil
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
			if !apierrors.IsNotFound(gErr) {
				return fmt.Errorf("check deployment/kwok-registry in namespace %q before staging: %w", m.ChamberNamespace, gErr)
			}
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
	return listRegistryImagesWithClient(ctx, m.noProxyClient(0), m.registryBaseURL(), fmt.Sprintf("localhost:%d", m.EffectiveRegistryPort()))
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
	client := m.noProxyClient(0)
	digest := qual
	if !strings.HasPrefix(digest, "sha256:") {
		d, dErr := fetchRegistryManifestDigestWithClient(ctx, client, m.registryBaseURL(), repoPath, qual)
		if dErr != nil {
			return "", dErr
		}
		if d == "" {
			return "", fmt.Errorf("registry did not return Docker-Content-Digest for %s:%s", repoPath, qual)
		}
		digest = d
	}
	if err := deleteRegistryManifestWithClient(ctx, client, m.registryBaseURL(), repoPath, digest); err != nil {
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
	stdout, stderr, err := host.ExecInDeployment(execCtx, m.ChamberNamespace, "kwok-registry", "", []string{"df", "-Pk", "/var/lib/registry"})
	if err != nil {
		if msg := strings.TrimSpace(stderr); msg != "" {
			return nil, fmt.Errorf("exec df in deployment/kwok-registry (%s): %w: %s", m.ChamberNamespace, err, msg)
		}
		return nil, fmt.Errorf("exec df in deployment/kwok-registry (%s): %w", m.ChamberNamespace, err)
	}
	if strings.TrimSpace(stdout) == "" {
		if msg := strings.TrimSpace(stderr); msg != "" {
			return nil, fmt.Errorf("df -Pk /var/lib/registry in deployment/kwok-registry (%s) produced empty stdout: %s", m.ChamberNamespace, msg)
		}
		return nil, fmt.Errorf("df -Pk /var/lib/registry in deployment/kwok-registry (%s) produced empty stdout", m.ChamberNamespace)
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
