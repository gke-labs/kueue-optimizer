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

package metrics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

// DefaultMaxQueryRangePoints leaves headroom below Prometheus's hard 11,000-point HTTP 400 cap.
const DefaultMaxQueryRangePoints = 10000

// SamplePair represents a single Prometheus [timestamp, "value"] sample.
type SamplePair struct {
	Timestamp float64
	Value     string
}

// UnmarshalJSON decodes a Prometheus 2-element JSON array `[1700000000.5, "12.3"]`.
func (s *SamplePair) UnmarshalJSON(data []byte) error {
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if len(raw) < 2 {
		return fmt.Errorf("expected 2-element Prometheus sample pair, got %d", len(raw))
	}
	var ts float64
	if err := json.Unmarshal(raw[0], &ts); err != nil {
		var tsStr string
		if err2 := json.Unmarshal(raw[0], &tsStr); err2 != nil {
			return fmt.Errorf("invalid sample timestamp %s: %w", string(raw[0]), err)
		}
		parsed, err2 := strconv.ParseFloat(strings.TrimSpace(tsStr), 64)
		if err2 != nil {
			return fmt.Errorf("invalid sample timestamp %q: %w", tsStr, err2)
		}
		ts = parsed
	}
	var valStr string
	if err := json.Unmarshal(raw[1], &valStr); err != nil {
		var valNum json.Number
		if err2 := json.Unmarshal(raw[1], &valNum); err2 == nil {
			valStr = valNum.String()
		} else {
			valStr = strings.TrimSpace(string(raw[1]))
		}
	}
	s.Timestamp = ts
	s.Value = valStr
	return nil
}

// MarshalJSON encodes a SamplePair as `[timestamp, "value"]`.
func (s SamplePair) MarshalJSON() ([]byte, error) {
	return json.Marshal([]any{s.Timestamp, s.Value})
}

// Series represents a Prometheus matrix (`query_range`) or vector (`query_instant`) time-series.
type Series struct {
	Metric map[string]string `json:"metric"`
	Values []SamplePair      `json:"values,omitempty"`
	Value  *SamplePair       `json:"value,omitempty"`
}

// CounterPoint holds a monotonic reset-adjusted cumulative counter sample.
type CounterPoint struct {
	Timestamp float64
	Value     float64
}

// BucketPoint represents one cumulative histogram (le, count) bucket.
type BucketPoint struct {
	Upper float64
	Count float64
}

// PromQuerier abstracts Prometheus instant and range query operations for testability.
type PromQuerier interface {
	QueryInstant(ctx context.Context, expr string, evalTime float64) ([]Series, error)
	QueryRange(ctx context.Context, expr string, start, end, step float64) ([]Series, error)
	Close()
}

// HostPrometheusConnector abstracts the subset of *k8sclient.HostClient needed by PrometheusClient.
type HostPrometheusConnector interface {
	PortForwardService(ctx context.Context, ns, serviceName string, localPort, remotePort int) (*k8sclient.ServicePortForward, error)
	ServiceProxyGet(ctx context.Context, ns, schemeName, service, port, path string, query map[string]string) ([]byte, error)
}

// PrometheusClientOptions configures PrometheusClient connectivity.
type PrometheusClientOptions struct {
	PrometheusURL     string
	Namespace         string
	Service           string
	Port              int
	ProbeDefaultPorts *bool
	HostClient        *k8sclient.HostClient
	HostConnector     HostPrometheusConnector
	HostKubeconfig    string
	HTTPClient        *http.Client
}

// PrometheusClient queries Prometheus via explicit HTTP URL, in-process k8sclient ServicePortForward,
// or k8sclient ServiceProxyGet fallback (zero kubectl subprocesses).
type PrometheusClient struct {
	mu                sync.Mutex
	prometheusURL     string
	namespace         string
	service           string
	port              int
	probeDefaultPorts bool
	hostConnector     HostPrometheusConnector
	hostKubeconfig    string
	httpClient        *http.Client
	portForward       *k8sclient.ServicePortForward
	urlReady          bool
}

// ComputeEffectiveStep returns a query_range step >= requestedStep keeping point count <= maxPoints.
// Prometheus returns floor((end - start) / step) + 1 points and rejects > 11,000 points with HTTP 400.
func ComputeEffectiveStep(rangeStart, queryEnd, requestedStep float64, maxPoints int) float64 {
	baseStep := requestedStep
	if math.IsNaN(baseStep) || math.IsInf(baseStep, 0) || baseStep <= 0 {
		baseStep = 1.0
	}
	if maxPoints == 0 {
		maxPoints = DefaultMaxQueryRangePoints
	}
	span := math.Max(0.0, queryEnd-rangeStart)
	if maxPoints < 0 || span <= 0.0 {
		return baseStep
	}
	maxIntervals := maxPoints - 1
	if maxIntervals < 1 {
		maxIntervals = 1
	}
	if int(math.Floor(span/baseStep+1e-9))+1 <= maxPoints {
		return baseStep
	}
	return math.Max(baseStep, math.Ceil(span/float64(maxIntervals)))
}

// ResolveQueryEndEpoch resolves the Prometheus query upper bound, padding integer-truncated or
// omitted epochs so fractional scrapes are never excluded.
func ResolveQueryEndEpoch(endEpoch, queryEndEpoch float64) (float64, error) {
	if math.IsNaN(queryEndEpoch) || math.IsInf(queryEndEpoch, 0) {
		return 0, fmt.Errorf("query_end_epoch (%v) must be finite.", queryEndEpoch)
	}
	if queryEndEpoch <= 0.0 {
		return endEpoch + 1.0, nil
	}
	var padded float64
	if queryEndEpoch == math.Trunc(queryEndEpoch) {
		padded = queryEndEpoch + 1.0
	} else {
		padded = queryEndEpoch + 0.005
	}
	return math.Max(endEpoch, padded), nil
}

func openPromClient(
	ctx context.Context,
	factory func(context.Context, PrometheusClientOptions) PromQuerier,
	opts PrometheusClientOptions,
) PromQuerier {
	if factory != nil {
		return factory(ctx, opts)
	}
	return NewPrometheusClient(ctx, opts)
}

// NewPrometheusClient initializes a PrometheusClient and establishes an HTTP connection
// (explicit URL -> default local ports if namespace is empty -> in-process ServicePortForward).
func NewPrometheusClient(ctx context.Context, opts PrometheusClientOptions) *PrometheusClient {
	cleanURL := strings.TrimRight(strings.TrimSpace(opts.PrometheusURL), "/")
	ns := strings.TrimSpace(opts.Namespace)
	svc := strings.TrimSpace(opts.Service)
	if svc == "" {
		svc = "prometheus"
	}
	port := opts.Port
	if port <= 0 {
		port = 9090
	}
	probeDefaults := ns == ""
	if opts.ProbeDefaultPorts != nil {
		probeDefaults = *opts.ProbeDefaultPorts
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		// Bypass HTTP_PROXY/HTTPS_PROXY for localhost port-forward and direct Prometheus URLs.
		httpClient = &http.Client{
			Transport: &http.Transport{
				Proxy: nil,
			},
		}
	}
	conn := opts.HostConnector
	if conn == nil && opts.HostClient != nil {
		conn = opts.HostClient
	}

	c := &PrometheusClient{
		prometheusURL:     cleanURL,
		namespace:         ns,
		service:           svc,
		port:              port,
		probeDefaultPorts: probeDefaults,
		hostConnector:     conn,
		hostKubeconfig:    strings.TrimSpace(opts.HostKubeconfig),
		httpClient:        httpClient,
		urlReady:          cleanURL != "",
	}
	c.ensureConnection(ctx)
	return c
}

// URL returns the active Prometheus base HTTP URL, if connected via direct HTTP or port-forward.
func (c *PrometheusClient) URL() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.prometheusURL
}

func (c *PrometheusClient) getHostConnector() (HostPrometheusConnector, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.hostConnector != nil {
		return c.hostConnector, nil
	}
	hc, err := k8sclient.NewHostClient(c.hostKubeconfig)
	if err != nil {
		return nil, err
	}
	c.hostConnector = hc
	return hc, nil
}

func (c *PrometheusClient) isURLReady(ctx context.Context, baseURL string, timeout time.Duration) bool {
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, baseURL+"/-/ready", nil)
	if err != nil {
		return false
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (c *PrometheusClient) ensureConnection(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.prometheusURL != "" {
		if c.isURLReady(ctx, c.prometheusURL, 1500*time.Millisecond) {
			c.urlReady = true
			return
		}
		c.urlReady = false
	}

	if c.prometheusURL == "" && c.probeDefaultPorts {
		for _, defaultPort := range []int{19090, 9090} {
			candidate := fmt.Sprintf("http://127.0.0.1:%d", defaultPort)
			if c.isURLReady(ctx, candidate, 500*time.Millisecond) {
				c.prometheusURL = candidate
				c.urlReady = true
				return
			}
		}
	}

	if c.namespace == "" {
		return
	}

	conn, err := c.getHostConnector()
	if err != nil {
		return
	}

	deadline := time.Now().Add(10 * time.Second)
	pfCtx, pfCancel := context.WithDeadline(ctx, deadline)
	pf, err := conn.PortForwardService(pfCtx, c.namespace, c.service, 0, c.port)
	pfCancel()
	if err != nil || pf == nil {
		return
	}

	c.mu.Lock()
	c.portForward = pf
	c.mu.Unlock()

	localPort := pf.LocalPort()
	if localPort > 0 {
		candidateURL := fmt.Sprintf("http://127.0.0.1:%d", localPort)
		for {
			select {
			case <-pf.Done():
				c.Close()
				return
			default:
			}
			if c.isURLReady(ctx, candidateURL, time.Second) {
				select {
				case <-pf.Done():
					c.Close()
					return
				default:
					c.mu.Lock()
					c.prometheusURL = candidateURL
					c.urlReady = true
					c.mu.Unlock()
					return
				}
			}
			if time.Now().After(deadline) || ctx.Err() != nil {
				break
			}
			timer := time.NewTimer(200 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				c.Close()
				return
			case <-pf.Done():
				timer.Stop()
				c.Close()
				return
			case <-timer.C:
			}
		}
	}

	c.Close()
}

// Close cleanly terminates any in-process ServicePortForward owned by this client.
func (c *PrometheusClient) Close() {
	c.mu.Lock()
	pf := c.portForward
	c.portForward = nil
	c.mu.Unlock()
	if pf != nil {
		pf.Close()
	}
}

type promAPIResponse struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
	Data      struct {
		Result []Series `json:"result"`
	} `json:"data"`
}

func (c *PrometheusClient) getJSON(ctx context.Context, path string, params map[string]string) (*promAPIResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	values := url.Values{}
	for k, v := range params {
		values.Set(k, v)
	}
	fullPath := path + "?" + values.Encode()

	c.mu.Lock()
	promURL := c.prometheusURL
	ready := c.urlReady
	ns := c.namespace
	svc := c.service
	port := c.port
	c.mu.Unlock()

	if promURL != "" && ready {
		reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, promURL+fullPath, nil)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("build Prometheus request %s: %w", fullPath, err)
		}
		resp, doErr := c.httpClient.Do(req)
		if doErr == nil {
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			cancel()
			if readErr == nil {
				if resp.StatusCode < 200 || resp.StatusCode >= 300 {
					return nil, fmt.Errorf("Prometheus HTTP %d on %s: %s", resp.StatusCode, fullPath, strings.TrimSpace(string(body)))
				}
				var parsed promAPIResponse
				if err := json.Unmarshal(body, &parsed); err != nil {
					return nil, fmt.Errorf("decode Prometheus JSON from %s: %w", fullPath, err)
				}
				return &parsed, nil
			}
			doErr = readErr
		} else {
			cancel()
		}

		c.mu.Lock()
		c.urlReady = false
		c.mu.Unlock()
		if ns == "" {
			return nil, fmt.Errorf("Failed to query Prometheus at %s%s: %w", promURL, fullPath, doErr)
		}
	}

	if ns == "" {
		return nil, fmt.Errorf("Failed to query Prometheus (%s): endpoint is unreachable and no namespace is configured.", fullPath)
	}

	conn, err := c.getHostConnector()
	if err != nil {
		return nil, fmt.Errorf("Failed to query Prometheus (%s): %w", fullPath, err)
	}
	proxyCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	raw, err := conn.ServiceProxyGet(proxyCtx, ns, "http", svc, strconv.Itoa(port), path, params)
	if err != nil {
		return nil, fmt.Errorf("Failed to query Prometheus (%s): %w", fullPath, err)
	}
	var parsed promAPIResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("decode Prometheus proxy JSON from %s: %w", fullPath, err)
	}
	return &parsed, nil
}

func extractPromResult(resp *promAPIResponse) ([]Series, error) {
	if resp == nil {
		return nil, errors.New("Prometheus query returned empty response")
	}
	if resp.Status != "success" {
		errType := strings.TrimSpace(resp.ErrorType)
		if errType == "" {
			errType = "unknown"
		}
		errMsg := strings.TrimSpace(resp.Error)
		if errMsg == "" {
			errMsg = resp.Status
		}
		return nil, fmt.Errorf("Prometheus query failed (%s): %s", errType, errMsg)
	}
	return resp.Data.Result, nil
}

// QueryInstant executes `/api/v1/query` at evalTime.
func (c *PrometheusClient) QueryInstant(ctx context.Context, expr string, evalTime float64) ([]Series, error) {
	resp, err := c.getJSON(ctx, "/api/v1/query", map[string]string{
		"query": expr,
		"time":  fmt.Sprintf("%.3f", evalTime),
	})
	if err != nil {
		return nil, err
	}
	return extractPromResult(resp)
}

// QueryRange executes `/api/v1/query_range` over [start, end] at step seconds.
func (c *PrometheusClient) QueryRange(ctx context.Context, expr string, start, end, step float64) ([]Series, error) {
	if end < start {
		end = start
	}
	resp, err := c.getJSON(ctx, "/api/v1/query_range", map[string]string{
		"query": expr,
		"start": fmt.Sprintf("%.3f", start),
		"end":   fmt.Sprintf("%.3f", end),
		"step":  fmt.Sprintf("%g", step),
	})
	if err != nil {
		return nil, err
	}
	return extractPromResult(resp)
}
