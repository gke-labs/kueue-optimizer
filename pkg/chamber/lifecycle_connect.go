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
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func noProxyHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			Proxy: nil,
		},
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
	if err := WriteFileMode(m.KubeconfigPath, []byte(kcText), 0o600); err != nil {
		return "", err
	}
	return m.KubeconfigPath, nil
}

// EnsureKWOKConnection writes the local chamber kubeconfig, establishes an in-process SPDY
// ServicePortForward to svc/kwok-kube-apiserver:6443, and returns a ready ChamberClient.
func (m *ChamberManager) EnsureKWOKConnection(ctx context.Context, allowAdhocFallback bool) (*k8sclient.ChamberClient, error) {
	// If a pre-injected ChamberClient (e.g. in unit tests) is already attached and healthy, return it.
	m.mu.Lock()
	existingCC := m.chamberClient
	m.mu.Unlock()
	if existingCC != nil && existingCC.ProbeReadyz(ctx, 2*time.Second) {
		return existingCC, nil
	}

	kcPath, err := m.WriteLocalKubeconfig(ctx, true, allowAdhocFallback)
	if err != nil {
		return nil, err
	}

	m.pfMu.Lock()
	defer m.pfMu.Unlock()
	return m.startOrRestartAPIServerPFLocked(ctx, kcPath, 60*time.Second)
}

func probeHTTPReady(ctx context.Context, baseURL, path string, timeout time.Duration) bool {
	if timeout <= 0 {
		timeout = 1500 * time.Millisecond
	}
	client := noProxyHTTPClient(timeout)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+path, nil)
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

func probeUntilReady(ctx context.Context, deadline time.Time, maxProbes int, interval time.Duration, probeFn func() bool) (bool, error) {
	for i := 0; (maxProbes <= 0 || i < maxProbes) && time.Now().Before(deadline); i++ {
		if probeFn() {
			return true, nil
		}
		if err := schema.SleepContext(ctx, interval); err != nil {
			return false, err
		}
	}
	return false, nil
}

// connectFixedPortForwardLocked waits for localPort to be free, dials svcName:remotePort with retries
// until timeout, and invokes onDial to verify readiness on each established port-forward.
func (m *ChamberManager) connectFixedPortForwardLocked(
	ctx context.Context,
	svcName string,
	localPort, remotePort int,
	timeout, dialTimeout time.Duration,
	inUseMsg, probeFailMsg, timeoutLabel string,
	onDial func(pf *k8sclient.ServicePortForward, deadline time.Time) (ready bool, cleanup func(), err error),
) (*k8sclient.ServicePortForward, error) {
	if !k8sclient.WaitLocalhostPortFree(ctx, localPort, 1500*time.Millisecond) {
		return nil, fmt.Errorf("%s", inUseMsg)
	}
	host, err := m.EnsureHostClient()
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			break
		}
		pfCtx, pfCancel := context.WithTimeout(ctx, min(dialTimeout, rem))
		pf, pfErr := host.PortForwardService(pfCtx, m.ChamberNamespace, svcName, localPort, remotePort)
		pfCancel()
		if pfErr != nil {
			lastErr = pfErr
		} else {
			ready, cleanup, dialErr := onDial(pf, deadline)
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
			lastErr = fmt.Errorf("%s", probeFailMsg)
		}
		if time.Now().After(deadline) {
			break
		}
		if err := schema.SleepContext(ctx, 500*time.Millisecond); err != nil {
			return nil, err
		}
	}
	return nil, fmt.Errorf("timed out waiting to connect to %s: %v", timeoutLabel, lastErr)
}

func (m *ChamberManager) startOrRestartAPIServerPFLocked(
	ctx context.Context,
	kcPath string,
	timeout time.Duration,
) (*k8sclient.ChamberClient, error) {
	// Check if existing client + PF is already healthy.
	m.mu.Lock()
	cc := m.chamberClient
	m.mu.Unlock()
	if cc != nil && m.apiserverPF != nil && m.apiserverPF.LocalPort() == m.APIServerPort && cc.ProbeReadyz(ctx, 2*time.Second) {
		return cc, nil
	}

	if m.apiserverPF != nil {
		m.apiserverPF.Close()
		m.apiserverPF = nil
	}
	if timeout <= 0 {
		timeout = 60 * time.Second
	}

	var readyCC *k8sclient.ChamberClient
	pf, err := m.connectFixedPortForwardLocked(
		ctx,
		"kwok-kube-apiserver", m.APIServerPort, 6443,
		timeout, 15*time.Second,
		fmt.Sprintf(
			"local port 127.0.0.1:%d is already in use by another process/chamber; refusing to adopt an unverified apiserver listener for namespace %q",
			m.APIServerPort, m.ChamberNamespace,
		),
		fmt.Sprintf("kwok-kube-apiserver /readyz probe failed on 127.0.0.1:%d", m.APIServerPort),
		fmt.Sprintf("svc/kwok-kube-apiserver in namespace %q on 127.0.0.1:%d", m.ChamberNamespace, m.APIServerPort),
		func(_ *k8sclient.ServicePortForward, deadline time.Time) (bool, func(), error) {
			reconnectFn := func(rCtx context.Context) error {
				m.pfMu.Lock()
				defer m.pfMu.Unlock()
				_, rErr := m.startOrRestartAPIServerPFLocked(rCtx, kcPath, 30*time.Second)
				return rErr
			}
			newCC, ccErr := k8sclient.NewChamberClientFromKubeconfig(kcPath, reconnectFn)
			if ccErr != nil {
				return false, nil, ccErr
			}
			newCC.SetWorkloadNamespace(m.WorkloadNamespace)
			ready, pErr := probeUntilReady(ctx, deadline, 10, 300*time.Millisecond, func() bool {
				return newCC.ProbeReadyz(ctx, 2*time.Second)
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
	)
	if err != nil {
		return nil, err
	}

	m.apiserverPF = pf
	m.mu.Lock()
	if m.chamberClient != nil {
		m.chamberClient.Close()
	}
	m.chamberClient = readyCC
	m.mu.Unlock()
	return readyCC, nil
}

// EnsurePrometheusConnection establishes an in-process SPDY ServicePortForward to svc/prometheus:9090,
// falling back to an OS-assigned ephemeral local port (0) if the default derived port is occupied.
func (m *ChamberManager) EnsurePrometheusConnection(ctx context.Context, timeout time.Duration) (int, error) {
	if m.promBaseURLOverride != "" {
		return m.PrometheusPort, nil
	}
	if timeout <= 0 {
		timeout = 15 * time.Second
	}

	m.pfMu.Lock()
	defer m.pfMu.Unlock()

	if m.promPF != nil && m.promPFPort == m.PrometheusPort &&
		probeHTTPReady(ctx, fmt.Sprintf("http://127.0.0.1:%d", m.PrometheusPort), "/-/ready", 1500*time.Millisecond) {
		return m.PrometheusPort, nil
	}
	if m.promPF != nil {
		m.promPF.Close()
		m.promPF = nil
		m.promPFPort = 0
	}

	portOccupied := k8sclient.IsLocalhostPortOpen(m.PrometheusPort, 250*time.Millisecond) ||
		probeHTTPReady(ctx, fmt.Sprintf("http://127.0.0.1:%d", m.PrometheusPort), "/-/ready", 500*time.Millisecond)
	prevPort := m.PrometheusPort
	useEphemeral := false
	if portOccupied {
		if m.explicitPrometheusPort != nil {
			return 0, fmt.Errorf(
				"requested local Prometheus port 127.0.0.1:%d is already in use by another process/chamber "+
					"(not owned by chamber %q); choose an unused --prometheus-port to preserve per-chamber metrics isolation",
				m.PrometheusPort, m.ChamberNamespace,
			)
		}
		useEphemeral = true
		fmt.Printf(
			"    Note: Local Prometheus port %d is in use by another process; requesting an OS-assigned local port for chamber '%s'.\n",
			prevPort, m.ChamberNamespace,
		)
	}

	host, err := m.EnsureHostClient()
	if err != nil {
		return 0, err
	}

	maxAttempts := 3
	if m.explicitPrometheusPort != nil {
		maxAttempts = 1
	}
	var lastErr error
	lastTargetPort := m.PrometheusPort
	if useEphemeral {
		lastTargetPort = 0
	}

	for attempt := 0; attempt < maxAttempts; attempt++ {
		reqPort := m.PrometheusPort
		if useEphemeral || attempt > 0 {
			reqPort = 0
		}
		lastTargetPort = reqPort

		attemptDeadline := time.Now().Add(timeout)
		pfCtx, pfCancel := context.WithTimeout(ctx, min(10*time.Second, timeout))
		pf, pfErr := host.PortForwardService(pfCtx, m.ChamberNamespace, "prometheus", reqPort, 9090)
		pfCancel()
		if pfErr != nil {
			lastErr = pfErr
			continue
		}
		boundPort := pf.LocalPort()
		baseURL := fmt.Sprintf("http://127.0.0.1:%d", boundPort)
		ready, pErr := probeUntilReady(ctx, attemptDeadline, 0, time.Second, func() bool {
			return probeHTTPReady(ctx, baseURL, "/-/ready", 1500*time.Millisecond)
		})
		if pErr != nil {
			pf.Close()
			return 0, pErr
		}
		if ready {
			m.promPF = pf
			m.PrometheusPort = boundPort
			m.promPFPort = boundPort
			if boundPort != prevPort {
				fmt.Printf("    Note: Bound chamber '%s' Prometheus port-forward on localhost:%d.\n", m.ChamberNamespace, boundPort)
			}
			return boundPort, nil
		}
		pf.Close()
		lastErr = fmt.Errorf("prometheus /-/ready probe failed on localhost:%d", boundPort)
	}

	portDesc := "an OS-assigned local port"
	if lastTargetPort > 0 {
		portDesc = fmt.Sprintf("localhost:%d", lastTargetPort)
	}
	return 0, fmt.Errorf(
		"timed out waiting to connect to Prometheus svc/prometheus in namespace %q on %s after %d attempt(s): %v",
		m.ChamberNamespace, portDesc, maxAttempts, lastErr,
	)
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
	pollStep := math.Min(1.0, math.Max(0.1, intervalSec))
	if m.pollInterval > 0 {
		pollStep = m.pollInterval.Seconds()
		maxWait = math.Min(maxWait, math.Max(0.5, pollStep*10.0))
	}

	const promQueryPath = "/api/v1/query"
	const promQueryVal = `timestamp(up{job="kueue-metrics"}==1)`
	const fullQueryPath = "/api/v1/query?query=timestamp(up%7Bjob%3D%22kueue-metrics%22%7D%3D%3D1)"

	client := noProxyHTTPClient(3 * time.Second)
	getLastScrapeTS := func() float64 {
		baseURL := m.promBaseURLOverride
		if baseURL == "" {
			baseURL = fmt.Sprintf("http://127.0.0.1:%d", m.PrometheusPort)
		}
		var rawBytes []byte
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+fullQueryPath, nil)
		if reqErr == nil {
			if resp, doErr := client.Do(req); doErr == nil {
				if resp.StatusCode == http.StatusOK {
					rawBytes, _ = io.ReadAll(resp.Body)
				}
				_ = resp.Body.Close()
			}
		}
		if len(rawBytes) == 0 && m.promBaseURLOverride == "" {
			if host, hErr := m.EnsureHostClient(); hErr == nil {
				proxyCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				rawBytes, _ = host.ServiceProxyGet(proxyCtx, m.ChamberNamespace, "http", "prometheus", "9090", promQueryPath, map[string]string{"query": promQueryVal})
				cancel()
			}
		}
		if len(rawBytes) == 0 {
			return 0.0
		}
		var parsed struct {
			Data struct {
				Result []struct {
					Value []any `json:"value"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rawBytes, &parsed); err != nil || len(parsed.Data.Result) == 0 {
			return 0.0
		}
		maxTS := 0.0
		for _, r := range parsed.Data.Result {
			if len(r.Value) < 2 {
				continue
			}
			ts, err := strconv.ParseFloat(schema.AnyToString(r.Value[1]), 64)
			if err == nil && ts > maxTS {
				maxTS = ts
			}
		}
		return maxTS
	}

	deadline := time.Now().Add(time.Duration(maxWait * float64(time.Second)))
	lastTS := 0.0
	for {
		if time.Now().After(deadline) || ctx.Err() != nil {
			break
		}
		lastTS = getLastScrapeTS()
		if lastTS >= targetEpoch {
			break
		}
		rem := time.Until(deadline)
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
