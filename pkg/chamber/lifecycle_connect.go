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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func newNoProxyHTTPTransport() *http.Transport {
	var tr *http.Transport
	if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
		tr = dt.Clone()
	} else {
		tr = &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   30 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
		}
	}
	tr.Proxy = nil
	tr.MaxIdleConns = 32
	tr.MaxIdleConnsPerHost = 4
	tr.IdleConnTimeout = 30 * time.Second
	return tr
}

func (m *ChamberManager) getHTTPTransport() *http.Transport {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.httpTransport == nil {
		m.httpTransport = newNoProxyHTTPTransport()
	}
	return m.httpTransport
}

func (m *ChamberManager) noProxyClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: m.getHTTPTransport(),
	}
}

// WriteLocalKubeconfig writes m.KubeconfigPath (mode 0600) pointing to https://127.0.0.1:<APIServerPort>.
func (m *ChamberManager) WriteLocalKubeconfig(ctx context.Context, preferCluster, allowAdhocFallback bool) (string, error) {
	pkiDir, err := m.EnsurePKI(ctx, preferCluster, allowAdhocFallback)
	if err != nil {
		return "", err
	}
	rawKC, err := os.ReadFile(filepath.Join(pkiDir, "kubeconfig"))
	if err != nil {
		return "", fmt.Errorf("read PKI kubeconfig: %w", err)
	}
	kcText := strings.ReplaceAll(
		string(rawKC),
		"https://kwok-kube-apiserver:6443",
		fmt.Sprintf("https://127.0.0.1:%d", m.APIServerPort),
	)
	kcText = strings.ReplaceAll(
		kcText,
		"https://127.0.0.1:6443",
		fmt.Sprintf("https://127.0.0.1:%d", m.APIServerPort),
	)
	kcBytes := []byte(kcText)
	if err := WriteFileMode(m.KubeconfigPath, kcBytes, 0o600); err != nil {
		return "", err
	}
	sum := sha256.Sum256(kcBytes)
	m.mu.Lock()
	m.kubeconfigDigest = hex.EncodeToString(sum[:])
	m.mu.Unlock()
	return m.KubeconfigPath, nil
}

// EffectivePrometheusURL returns the active HTTP base URL for querying chamber Prometheus
// (in-cluster service DNS when m.InCluster is set, otherwise localhost:<EffectivePrometheusPort>).
func (m *ChamberManager) EffectivePrometheusURL() string {
	if m == nil {
		return ""
	}
	if u := strings.TrimRight(strings.TrimSpace(m.promBaseURLOverride), "/"); u != "" {
		return u
	}
	if m.InCluster {
		if u := strings.TrimRight(strings.TrimSpace(m.InClusterPrometheusURL), "/"); u != "" {
			return u
		}
		if m.SinglePod {
			return "http://127.0.0.1:9090"
		}
		return fmt.Sprintf("http://prometheus.%s.svc:9090", m.ChamberNamespace)
	}
	if port := m.EffectivePrometheusPort(); port > 0 {
		return fmt.Sprintf("http://127.0.0.1:%d", port)
	}
	return ""
}

// EnsureKWOKConnection writes the local chamber kubeconfig, establishes an in-process SPDY
// ServicePortForward to svc/kwok-kube-apiserver:6443 (or connects directly in-cluster),
// and returns a ready ChamberClient.
func (m *ChamberManager) EnsureKWOKConnection(ctx context.Context, allowAdhocFallback bool) (*k8sclient.ChamberClient, error) {
	startGen := m.closeGen.Load()
	m.pfMu.Lock()
	defer m.pfMu.Unlock()
	if m.closeGen.Load() != startGen {
		return nil, fmt.Errorf("chamber manager closed while establishing apiserver connection")
	}
	ctx, cancel := m.withCloseContext(ctx, startGen)
	defer cancel()

	// If a pre-injected or active ChamberClient is already attached, open, matches current PKI
	// on disk (rejecting unknown client digest when diskDigest is known), and healthy, return it.
	m.mu.Lock()
	existingCC := m.chamberClient
	existingCCDigest := m.clientKubeconfigDigest
	diskDigest := m.kubeconfigDigest
	m.mu.Unlock()
	if existingCC != nil && !existingCC.IsClosed() &&
		(diskDigest == "" || existingCCDigest == diskDigest) &&
		existingCC.ProbeReadyz(ctx, 2*time.Second) {
		if m.closeGen.Load() != startGen || existingCC.IsClosed() {
			return nil, fmt.Errorf("chamber manager closed while probing apiserver connection")
		}
		return existingCC, nil
	}

	if m.InCluster {
		return m.connectDirectInClusterLocked(ctx, startGen, 60*time.Second)
	}

	kcPath, err := m.WriteLocalKubeconfig(ctx, true, allowAdhocFallback)
	if err != nil {
		return nil, err
	}
	if m.closeGen.Load() != startGen {
		return nil, fmt.Errorf("chamber manager closed while writing local kubeconfig")
	}
	m.mu.Lock()
	kcDigest := m.kubeconfigDigest
	m.mu.Unlock()
	return m.startOrRestartAPIServerPFLocked(ctx, kcPath, kcDigest, nil, startGen, 60*time.Second)
}

func (m *ChamberManager) connectDirectInClusterLocked(ctx context.Context, startGen uint64, timeout time.Duration) (*k8sclient.ChamberClient, error) {
	kcPath := strings.TrimSpace(m.KubeconfigPath)
	if kcPath == "" {
		return nil, fmt.Errorf("in-cluster chamber %q has empty kubeconfig path", m.ChamberNamespace)
	}
	kcBytes, err := os.ReadFile(kcPath)
	if err != nil {
		return nil, fmt.Errorf("read in-cluster kubeconfig %q for chamber %q: %w", kcPath, m.ChamberNamespace, err)
	}
	sum := sha256.Sum256(kcBytes)
	kcDigest := hex.EncodeToString(sum[:])

	newCC, err := k8sclient.NewChamberClientFromKubeconfig(kcPath, nil)
	if err != nil {
		return nil, fmt.Errorf("build in-cluster chamber client for %q: %w", m.ChamberNamespace, err)
	}
	newCC.SetWorkloadNamespace(m.WorkloadNamespace)

	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	deadline := time.Now().Add(timeout)
	step := m.effectivePollInterval(300 * time.Millisecond)
	ready, pErr := probeUntilReady(ctx, deadline, 0, step, func(probeCtx context.Context, rem time.Duration) bool {
		return newCC.ProbeReadyz(probeCtx, min(2*time.Second, rem))
	})
	if pErr != nil {
		newCC.Close()
		return nil, pErr
	}
	if !ready {
		newCC.Close()
		return nil, fmt.Errorf("timed out waiting for in-cluster kwok-kube-apiserver /readyz in chamber %q", m.ChamberNamespace)
	}
	if m.closeGen.Load() != startGen {
		newCC.Close()
		return nil, fmt.Errorf("chamber manager closed during in-cluster apiserver setup")
	}

	m.mu.Lock()
	oldCC := m.chamberClient
	oldWC := m.watchCache
	if oldCC != nil && oldCC != newCC {
		m.watchCache = nil
	} else {
		oldCC = nil
		oldWC = nil
	}
	m.chamberClient = newCC
	m.kubeconfigDigest = kcDigest
	m.clientKubeconfigDigest = kcDigest
	m.mu.Unlock()
	if oldCC != nil {
		oldCC.Close()
	}
	if oldWC != nil {
		oldWC.Stop()
	}
	return newCC, nil
}

func probeHTTPReadyWithClient(ctx context.Context, client *http.Client, baseURL, path string, timeout time.Duration) bool {
	if timeout <= 0 {
		timeout = 1500 * time.Millisecond
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, strings.TrimRight(baseURL, "/")+path, nil)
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

func probeUntilReady(
	ctx context.Context,
	deadline time.Time,
	maxProbes int,
	interval time.Duration,
	probeFn func(probeCtx context.Context, rem time.Duration) bool,
) (bool, error) {
	for i := 0; maxProbes <= 0 || i < maxProbes; i++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			break
		}
		probeCtx, cancel := context.WithTimeout(ctx, rem)
		ok := probeFn(probeCtx, rem)
		cancel()
		if ok {
			return true, nil
		}
		rem = time.Until(deadline)
		if rem <= 0 {
			break
		}
		if err := schema.SleepContext(ctx, min(interval, rem)); err != nil {
			return false, err
		}
	}
	return false, nil
}

type portForwardConnectSpec struct {
	svcName        string
	localPort      int
	remotePort     int
	timeout        time.Duration
	dialTimeout    time.Duration
	allowEphemeral bool
	startEphemeral bool
	maxAttempts    int
	inUseMsg       string
	probeFailMsg   func(boundPort int) string
	timeoutMsg     func(lastTargetPort, attempts int, lastErr error) string
	onDial         func(pf *k8sclient.ServicePortForward, deadline time.Time) (ready bool, cleanup func(), err error)
}

// connectPortForwardLocked waits for localPort (when fixed), dials svcName:remotePort with retries
// bounded by spec.timeout, and invokes spec.onDial to verify readiness on each established port-forward.
// It aborts promptly if Close() advances m.closeGen past startGen.
func (m *ChamberManager) connectPortForwardLocked(ctx context.Context, startGen uint64, spec portForwardConnectSpec) (*k8sclient.ServicePortForward, error) {
	if m.closeGen.Load() != startGen {
		return nil, errors.New("chamber manager closed")
	}
	ctx, cancel := m.withCloseContext(ctx, startGen)
	defer cancel()

	if !spec.allowEphemeral && !spec.startEphemeral {
		if !k8sclient.WaitLocalhostPortFree(ctx, spec.localPort, 1500*time.Millisecond) {
			if m.closeGen.Load() != startGen {
				return nil, errors.New("chamber manager closed")
			}
			return nil, fmt.Errorf("%s", spec.inUseMsg)
		}
	}
	host, err := m.EnsureHostClient()
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(spec.timeout)
	var lastErr error
	lastTargetPort := spec.localPort
	if spec.startEphemeral {
		lastTargetPort = 0
	}
	attempts := 0
	for {
		if m.closeGen.Load() != startGen {
			return nil, errors.New("chamber manager closed")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if spec.maxAttempts > 0 && attempts >= spec.maxAttempts {
			break
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			break
		}
		reqPort := spec.localPort
		if spec.startEphemeral || (spec.allowEphemeral && attempts > 0) {
			reqPort = 0
		}
		lastTargetPort = reqPort
		attempts++

		pfCtx, pfCancel := context.WithTimeout(ctx, min(spec.dialTimeout, rem))
		pf, pfErr := host.PortForwardService(pfCtx, m.ChamberNamespace, spec.svcName, reqPort, spec.remotePort)
		pfCancel()
		if pfErr != nil {
			if m.closeGen.Load() != startGen {
				return nil, errors.New("chamber manager closed")
			}
			lastErr = pfErr
		} else {
			boundPort := pf.LocalPort()
			ready, cleanup, dialErr := spec.onDial(pf, deadline)
			if m.closeGen.Load() != startGen {
				pf.Close()
				if cleanup != nil {
					cleanup()
				}
				return nil, errors.New("chamber manager closed")
			}
			if dialErr != nil {
				pf.Close()
				if cleanup != nil {
					cleanup()
				}
				return nil, dialErr
			}
			if ready {
				return pf, nil
			}
			pf.Close()
			if cleanup != nil {
				cleanup()
			}
			if spec.probeFailMsg != nil {
				lastErr = fmt.Errorf("%s", spec.probeFailMsg(boundPort))
			} else {
				lastErr = fmt.Errorf("readiness probe failed on localhost:%d", boundPort)
			}
		}
		if spec.maxAttempts > 0 && attempts >= spec.maxAttempts {
			break
		}
		rem = time.Until(deadline)
		if rem <= 0 {
			break
		}
		if err := schema.SleepContext(ctx, min(500*time.Millisecond, rem)); err != nil {
			if m.closeGen.Load() != startGen {
				return nil, errors.New("chamber manager closed")
			}
			return nil, err
		}
	}
	if spec.timeoutMsg != nil {
		return nil, fmt.Errorf("%s", spec.timeoutMsg(lastTargetPort, attempts, lastErr))
	}
	return nil, fmt.Errorf("timed out waiting to connect to svc/%s in namespace %q: %v", spec.svcName, m.ChamberNamespace, lastErr)
}

func (m *ChamberManager) startOrRestartAPIServerPFLocked(
	ctx context.Context,
	kcPath string,
	kcDigest string,
	forClient *k8sclient.ChamberClient,
	startGen uint64,
	timeout time.Duration,
) (*k8sclient.ChamberClient, error) {
	if m.closeGen.Load() != startGen {
		return nil, fmt.Errorf("chamber manager closed; aborting port-forward reconnect")
	}
	ctx, cancel := m.withCloseContext(ctx, startGen)
	defer cancel()
	// Check if existing client + PF is already healthy (and abort reconnects for closed/detached clients).
	m.mu.Lock()
	cc := m.chamberClient
	ccDigest := m.clientKubeconfigDigest
	m.mu.Unlock()
	if forClient != nil && (forClient.IsClosed() || cc != forClient) {
		return nil, fmt.Errorf("chamber client closed or detached; aborting port-forward reconnect")
	}
	canReuseCC := cc != nil && !cc.IsClosed() && (kcDigest == "" || ccDigest == kcDigest)
	if canReuseCC && m.apiserverPF != nil && m.apiserverPF.LocalPort() == m.APIServerPort && cc.ProbeReadyz(ctx, 2*time.Second) {
		if m.closeGen.Load() != startGen || cc.IsClosed() {
			return nil, fmt.Errorf("chamber manager closed during readiness probe")
		}
		return cc, nil
	}

	hadOldPF := m.apiserverPF != nil
	if hadOldPF {
		if wc := m.WatchCache(); wc != nil {
			wc.MarkUnhealthy()
		}
		oldPF := m.apiserverPF
		m.apiserverPF = nil
		if m.closeAPIServerPFHook != nil {
			m.closeAPIServerPFHook(oldPF)
		} else {
			oldPF.Close()
		}
		if cc != nil {
			cc.CloseIdleConnections()
		}
		// Mark unhealthy again strictly after tearing down the old port-forward and idle
		// sockets so no List executed over the old tunnel during teardown can satisfy the
		// bumped relistEpoch.
		if wc := m.WatchCache(); wc != nil {
			wc.MarkUnhealthy()
		}
	}
	if timeout <= 0 {
		timeout = 60 * time.Second
	}

	var readyCC *k8sclient.ChamberClient
	reusingCC := false
	pf, err := m.connectPortForwardLocked(ctx, startGen, portForwardConnectSpec{
		svcName:     "kwok-kube-apiserver",
		localPort:   m.APIServerPort,
		remotePort:  6443,
		timeout:     timeout,
		dialTimeout: 15 * time.Second,
		inUseMsg: fmt.Sprintf(
			"local port 127.0.0.1:%d is already in use by another process/chamber; refusing to adopt an unverified apiserver listener for namespace %q",
			m.APIServerPort, m.ChamberNamespace,
		),
		probeFailMsg: func(boundPort int) string {
			return fmt.Sprintf("kwok-kube-apiserver /readyz probe failed on 127.0.0.1:%d", boundPort)
		},
		timeoutMsg: func(_ int, _ int, lastErr error) string {
			return fmt.Sprintf("timed out waiting to connect to svc/kwok-kube-apiserver in namespace %q on 127.0.0.1:%d: %v", m.ChamberNamespace, m.APIServerPort, lastErr)
		},
		onDial: func(_ *k8sclient.ServicePortForward, deadline time.Time) (bool, func(), error) {
			// When reconnecting an existing open ChamberClient whose PKI matches disk on the same
			// local port, reuse the existing instance (flushing stale idle connections) so in-flight
			// callers and SharedInformers holding references to it are not orphaned.
			if canReuseCC {
				cc.CloseIdleConnections()
				ready, pErr := probeUntilReady(ctx, deadline, 10, 300*time.Millisecond, func(probeCtx context.Context, rem time.Duration) bool {
					return cc.ProbeReadyz(probeCtx, min(2*time.Second, rem))
				})
				if pErr != nil {
					return false, nil, pErr
				}
				if !ready {
					return false, nil, nil
				}
				readyCC = cc
				reusingCC = true
				return true, nil, nil
			}
			var createdCC *k8sclient.ChamberClient
			reconnectFn := func(rCtx context.Context) error {
				rGen := m.closeGen.Load()
				rCtx, rCancel := m.withCloseContext(rCtx, rGen)
				defer rCancel()
				m.pfMu.Lock()
				defer m.pfMu.Unlock()
				if m.closeGen.Load() != rGen || createdCC == nil || createdCC.IsClosed() {
					return fmt.Errorf("chamber client closed; aborting port-forward reconnect")
				}
				m.mu.Lock()
				curDigest := m.kubeconfigDigest
				m.mu.Unlock()
				if curDigest == "" {
					curDigest = kcDigest
				}
				_, rErr := m.startOrRestartAPIServerPFLocked(rCtx, kcPath, curDigest, createdCC, rGen, 30*time.Second)
				return rErr
			}
			newCC, ccErr := k8sclient.NewChamberClientFromKubeconfig(kcPath, reconnectFn)
			if ccErr != nil {
				return false, nil, ccErr
			}
			createdCC = newCC
			newCC.SetWorkloadNamespace(m.WorkloadNamespace)
			ready, pErr := probeUntilReady(ctx, deadline, 10, 300*time.Millisecond, func(probeCtx context.Context, rem time.Duration) bool {
				return newCC.ProbeReadyz(probeCtx, min(2*time.Second, rem))
			})
			if pErr != nil {
				return false, newCC.Close, pErr
			}
			if !ready {
				return false, newCC.Close, nil
			}
			readyCC = newCC
			return true, nil, nil
		},
	})
	if err != nil {
		return nil, err
	}

	if m.closeGen.Load() != startGen {
		pf.Close()
		if !reusingCC && readyCC != nil {
			readyCC.Close()
		}
		return nil, fmt.Errorf("chamber manager closed during apiserver port-forward setup")
	}
	if forClient != nil {
		m.mu.Lock()
		detached := forClient.IsClosed() || m.chamberClient != forClient
		m.mu.Unlock()
		if detached {
			pf.Close()
			if !reusingCC && readyCC != nil {
				readyCC.Close()
			}
			return nil, fmt.Errorf("chamber client closed or detached during reconnect")
		}
	}

	m.apiserverPF = pf
	if !reusingCC {
		m.mu.Lock()
		oldCC := m.chamberClient
		oldWC := m.watchCache
		if oldCC != nil && oldCC != readyCC {
			m.watchCache = nil
		} else {
			oldCC = nil
			oldWC = nil
		}
		m.chamberClient = readyCC
		m.clientKubeconfigDigest = kcDigest
		m.mu.Unlock()
		if oldCC != nil {
			oldCC.Close()
		}
		if oldWC != nil {
			oldWC.Stop()
		}
	} else if hadOldPF {
		if wc := m.WatchCache(); wc != nil {
			wc.MarkUnhealthy()
		}
	}
	return readyCC, nil
}

// EnsurePrometheusConnection establishes an in-process SPDY ServicePortForward to svc/prometheus:9090
// (or directly probes the in-cluster Prometheus Service when m.InCluster is set),
// falling back to an OS-assigned ephemeral local port (0) if the default derived port is occupied.
func (m *ChamberManager) EnsurePrometheusConnection(ctx context.Context, timeout time.Duration) (int, error) {
	if m.promBaseURLOverride != "" {
		return m.EffectivePrometheusPort(), nil
	}
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	if m.InCluster {
		baseURL := m.EffectivePrometheusURL()
		client := m.noProxyClient(0)
		deadline := time.Now().Add(timeout)
		step := m.effectivePollInterval(500 * time.Millisecond)
		ready, err := probeUntilReady(ctx, deadline, 0, step, func(probeCtx context.Context, rem time.Duration) bool {
			return probeHTTPReadyWithClient(probeCtx, client, baseURL, "/-/ready", min(1500*time.Millisecond, rem))
		})
		if err != nil {
			return 0, err
		}
		if !ready {
			return 0, fmt.Errorf("timed out waiting for in-cluster Prometheus %s/-/ready in chamber %q", baseURL, m.ChamberNamespace)
		}
		return 9090, nil
	}

	startGen := m.closeGen.Load()
	m.pfMu.Lock()
	defer m.pfMu.Unlock()
	if m.closeGen.Load() != startGen {
		return 0, fmt.Errorf("chamber manager closed while establishing Prometheus connection")
	}
	ctx, cancel := m.withCloseContext(ctx, startGen)
	defer cancel()

	curPort := m.EffectivePrometheusPort()
	client := m.noProxyClient(0)
	if m.promPF != nil && m.promPFPort == curPort &&
		probeHTTPReadyWithClient(ctx, client, fmt.Sprintf("http://127.0.0.1:%d", curPort), "/-/ready", 1500*time.Millisecond) {
		return curPort, nil
	}
	if m.promPF != nil {
		m.promPF.Close()
		m.promPF = nil
		m.promPFPort = 0
	}

	portOccupied := k8sclient.IsLocalhostPortOpen(curPort, 250*time.Millisecond) ||
		probeHTTPReadyWithClient(ctx, client, fmt.Sprintf("http://127.0.0.1:%d", curPort), "/-/ready", 500*time.Millisecond)
	prevPort := curPort
	useEphemeral := false
	if portOccupied {
		if m.explicitPrometheusPort != nil {
			return 0, fmt.Errorf(
				"requested local Prometheus port 127.0.0.1:%d is already in use by another process/chamber "+
					"(not owned by chamber %q); choose an unused --prometheus-port to preserve per-chamber metrics isolation",
				curPort, m.ChamberNamespace,
			)
		}
		useEphemeral = true
		m.printf(
			"    Note: Local Prometheus port %d is in use by another process; requesting an OS-assigned local port for chamber '%s'.\n",
			prevPort, m.ChamberNamespace,
		)
	}

	allowEphemeral := m.explicitPrometheusPort == nil
	maxAttempts := 3
	if !allowEphemeral {
		maxAttempts = 1
	}

	pf, err := m.connectPortForwardLocked(ctx, startGen, portForwardConnectSpec{
		svcName:        "prometheus",
		localPort:      curPort,
		remotePort:     9090,
		timeout:        timeout,
		dialTimeout:    min(10*time.Second, timeout),
		allowEphemeral: allowEphemeral,
		startEphemeral: useEphemeral,
		maxAttempts:    maxAttempts,
		inUseMsg: fmt.Sprintf(
			"requested local Prometheus port 127.0.0.1:%d is already in use by another process/chamber "+
				"(not owned by chamber %q); choose an unused --prometheus-port to preserve per-chamber metrics isolation",
			curPort, m.ChamberNamespace,
		),
		probeFailMsg: func(boundPort int) string {
			return fmt.Sprintf("prometheus /-/ready probe failed on localhost:%d", boundPort)
		},
		timeoutMsg: func(lastTargetPort, attempts int, lastErr error) string {
			portDesc := "an OS-assigned local port"
			if lastTargetPort > 0 {
				portDesc = fmt.Sprintf("localhost:%d", lastTargetPort)
			}
			return fmt.Sprintf(
				"timed out waiting to connect to Prometheus svc/prometheus in namespace %q on %s after %d attempt(s): %v",
				m.ChamberNamespace, portDesc, attempts, lastErr,
			)
		},
		onDial: func(pf *k8sclient.ServicePortForward, deadline time.Time) (bool, func(), error) {
			baseURL := fmt.Sprintf("http://127.0.0.1:%d", pf.LocalPort())
			ready, pErr := probeUntilReady(ctx, deadline, 0, time.Second, func(probeCtx context.Context, rem time.Duration) bool {
				return probeHTTPReadyWithClient(probeCtx, client, baseURL, "/-/ready", min(1500*time.Millisecond, rem))
			})
			return ready, nil, pErr
		},
	})
	if err != nil {
		return 0, err
	}

	if m.closeGen.Load() != startGen {
		pf.Close()
		return 0, fmt.Errorf("chamber manager closed during Prometheus port-forward setup")
	}
	boundPort := pf.LocalPort()
	m.promPF = pf
	m.promPFPort = boundPort
	m.setPrometheusPort(boundPort)
	if boundPort != prevPort {
		m.printf("    Note: Bound chamber '%s' Prometheus port-forward on localhost:%d.\n", m.ChamberNamespace, boundPort)
	}
	return boundPort, nil
}

// WaitForPrometheusScrape waits for at least one Prometheus scrape of kueue-metrics at or after targetEpoch.
func (m *ChamberManager) WaitForPrometheusScrape(ctx context.Context, targetEpoch float64) (int64, error) {
	if _, err := m.EnsurePrometheusConnection(ctx, 15*time.Second); err != nil {
		return 0, err
	}
	intervalSec := 10.0
	if parsed, ok, err := schema.ParseDurationSeconds(m.ScrapeInterval); err == nil && ok && parsed > 0 {
		intervalSec = parsed
	}
	maxWait := math.Max(3.0, intervalSec+5.0)
	pollStep := math.Min(0.5, math.Max(0.1, intervalSec/2.0))
	if m.pollInterval > 0 {
		pollStep = m.pollInterval.Seconds()
		maxWait = math.Min(maxWait, math.Max(0.5, pollStep*10.0))
	}

	// In PromQL, timestamp(up{...}==1) wraps a binary operator whose output sample
	// timestamp is rewritten to the query evaluation time, causing this wait to return
	// immediately without waiting for a fresh scrape. Applying timestamp() directly to
	// the bare VectorSelector extracts the true TSDB scrape timestamp, while
	// `and (up{...}==1)` filters out down targets (up==0).
	const promQueryPath = "/api/v1/query"
	const promQueryVal = `timestamp(up{job="kueue-metrics"}) and (up{job="kueue-metrics"}==1)`
	fullQueryPath := promQueryPath + "?query=" + url.QueryEscape(promQueryVal)

	client := m.noProxyClient(0)
	getLastScrapeTS := func(rem time.Duration) (float64, float64) {
		baseURL := m.EffectivePrometheusURL()
		var rawBytes []byte
		httpTimeout := min(3*time.Second, rem)
		if httpTimeout <= 0 {
			httpTimeout = 500 * time.Millisecond
		}
		reqCtx, reqCancel := context.WithTimeout(ctx, httpTimeout)
		req, reqErr := http.NewRequestWithContext(reqCtx, http.MethodGet, strings.TrimRight(baseURL, "/")+fullQueryPath, nil)
		if reqErr == nil {
			if resp, doErr := client.Do(req); doErr == nil {
				if resp.StatusCode == http.StatusOK {
					rawBytes, _ = io.ReadAll(resp.Body)
				} else {
					_, _ = io.Copy(io.Discard, resp.Body)
				}
				_ = resp.Body.Close()
			}
		}
		reqCancel()
		if len(rawBytes) == 0 && m.promBaseURLOverride == "" && ctx.Err() == nil {
			if host, hErr := m.EnsureHostClient(); hErr == nil {
				proxyTimeout := min(10*time.Second, rem)
				if proxyTimeout > 0 {
					proxyCtx, cancel := context.WithTimeout(ctx, proxyTimeout)
					rawBytes, _ = host.ServiceProxyGet(proxyCtx, m.ChamberNamespace, "http", "prometheus", "9090", promQueryPath, map[string]string{"query": promQueryVal})
					cancel()
				}
			}
		}
		if len(rawBytes) == 0 {
			return 0.0, 0.0
		}
		var parsed struct {
			Data struct {
				Result []struct {
					Value []any `json:"value"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rawBytes, &parsed); err != nil || len(parsed.Data.Result) == 0 {
			return 0.0, 0.0
		}
		maxSampleTS := 0.0
		maxEvalTS := 0.0
		for _, r := range parsed.Data.Result {
			if len(r.Value) < 2 {
				continue
			}
			if ts, ok := schema.ParseFloat64(r.Value[1]); ok && ts > maxSampleTS {
				maxSampleTS = ts
			}
			if ev, ok := schema.ParseFloat64(r.Value[0]); ok && ev > maxEvalTS {
				maxEvalTS = ev
			}
		}
		return maxSampleTS, maxEvalTS
	}

	deadline := time.Now().Add(time.Duration(maxWait * float64(time.Second)))
	lastTS := 0.0
	effectiveTarget := targetEpoch
	skewCalibrated := false
	for {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			break
		}
		tBefore := float64(time.Now().UnixNano()) / 1e9
		sampleTS, evalTS := getLastScrapeTS(rem)
		tAfter := float64(time.Now().UnixNano()) / 1e9
		lastTS = sampleTS
		if !skewCalibrated && evalTS > 0 {
			skewCalibrated = true
			localMid := (tBefore + tAfter) / 2.0
			// Translate targetEpoch into Prometheus's server clock when querying a live
			// instance (skip for synthetic/historical timestamps in tests).
			if math.Abs(evalTS-localMid) < 60.0 && math.Abs(targetEpoch-localMid) < 3600.0 {
				effectiveTarget = targetEpoch + (evalTS - localMid)
			}
		}
		if lastTS >= effectiveTarget {
			break
		}
		rem = time.Until(deadline)
		if rem <= 0 {
			break
		}
		stepDur := min(time.Duration(pollStep*float64(time.Second)), rem)
		if err := schema.SleepContext(ctx, stepDur); err != nil {
			return 0, err
		}
	}

	nowSec := float64(time.Now().UnixNano()) / 1e9
	best := math.Max(targetEpoch, math.Max(lastTS, nowSec))
	return int64(math.Ceil(best)), nil
}
