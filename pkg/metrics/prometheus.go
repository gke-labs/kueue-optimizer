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
	"bytes"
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
const (
	DefaultMaxQueryRangePoints = 10000

	// DefaultQueryRangeSampleBackoffRetries and DefaultQueryRangeSampleBackoffFactor control
	// automatic step backoff when Prometheus returns HTTP 422 (too many samples) or hits the
	// per-request timeout.
	DefaultQueryRangeSampleBackoffRetries = 4
	DefaultQueryRangeSampleBackoffFactor  = 5.0

	defaultDirectRequestTimeout = 15 * time.Second
	defaultProxyRequestTimeout  = 20 * time.Second

	maxPromErrorBodyBytes = 512
)

// PromHTTPError represents a non-2xx HTTP response returned by Prometheus.
type PromHTTPError struct {
	StatusCode int
	Path       string
	ErrorType  string
	ErrorMsg   string
}

func (e *PromHTTPError) Error() string {
	if e == nil {
		return ""
	}
	if e.ErrorType != "" {
		return fmt.Sprintf("Prometheus HTTP %d on %s (%s): %s", e.StatusCode, e.Path, e.ErrorType, e.ErrorMsg)
	}
	return fmt.Sprintf("Prometheus HTTP %d on %s: %s", e.StatusCode, e.Path, e.ErrorMsg)
}

// IsPromTooManySamplesError reports whether err indicates a Prometheus HTTP 422 sample-cap
// or maximum-resolution rejection that can be mitigated by increasing query_range step or
// chunking the selector into smaller metric groups.
func IsPromTooManySamplesError(err error) bool {
	if err == nil {
		return false
	}
	var httpErr *PromHTTPError
	if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusUnprocessableEntity {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "prometheus http 422") ||
		strings.Contains(lower, "too many samples") ||
		strings.Contains(lower, "exceeded maximum resolution") ||
		strings.Contains(lower, "unprocessable entity")
}

// rangeBackoffReason returns why a failed query_range is worth a retry with a larger step, or "" if
// it is not. It does not retry when the context of the caller is done.
func rangeBackoffReason(ctx context.Context, err error) string {
	switch {
	case IsPromTooManySamplesError(err):
		return "HTTP 422 sample cap"
	case ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded):
		return "request timeout"
	}
	return ""
}

// promErrorBodySnippet returns the start of a response body for error messages. A range query that
// times out can leave hundreds of MB of partial response.
func promErrorBodySnippet(body []byte) string {
	body = bytes.TrimSpace(body)
	if len(body) <= maxPromErrorBodyBytes {
		return string(body)
	}
	return fmt.Sprintf("%s... (%d bytes)", bytes.ToValidUTF8(body[:maxPromErrorBodyBytes], nil), len(body))
}

// QueryRangeWithBackoff executes client.QueryRange and automatically retries with
// step *= DefaultQueryRangeSampleBackoffFactor (up to DefaultQueryRangeSampleBackoffRetries
// additional attempts) whenever Prometheus rejects the query with HTTP 422 / too-many-samples
// or hits the per-request timeout while ctx is still live.
// Returns the series, the effective step that succeeded, and any diagnostic note.
func QueryRangeWithBackoff(
	ctx context.Context,
	client PromQuerier,
	expr string,
	start, end, step float64,
	warnOut io.Writer,
) ([]Series, float64, string, error) {
	if step <= 0 || math.IsNaN(step) || math.IsInf(step, 0) {
		step = 1.0
	}
	curStep := step
	var (
		lastErr     error
		firstReason string
	)
	for attempt := 0; attempt <= DefaultQueryRangeSampleBackoffRetries; attempt++ {
		series, err := client.QueryRange(ctx, expr, start, end, curStep)
		if err == nil {
			note := ""
			if attempt > 0 {
				note = fmt.Sprintf(
					"Prometheus query_range hit %s at step=%gs; succeeded after %d backoff step(s) at step=%gs.",
					firstReason, step, attempt, curStep,
				)
				if warnOut != nil {
					_, _ = fmt.Fprintf(warnOut, "  Note: %s\n", note)
				}
			}
			return series, curStep, note, nil
		}
		lastErr = err
		reason := rangeBackoffReason(ctx, err)
		if reason == "" || attempt == DefaultQueryRangeSampleBackoffRetries {
			break
		}
		if firstReason == "" {
			firstReason = reason
		}
		nextStep := curStep * DefaultQueryRangeSampleBackoffFactor
		if warnOut != nil {
			_, _ = fmt.Fprintf(
				warnOut,
				"  Note: Prometheus %s on query_range (step=%gs, attempt %d/%d); retrying with step=%gs...\n",
				reason, curStep, attempt+1, DefaultQueryRangeSampleBackoffRetries+1, nextStep,
			)
		}
		curStep = nextStep
	}
	return nil, curStep, "", lastErr
}

// QueryCatalogRangeWithFallback fetches all catalog Gauge & Counter range series, starting with
// the single batch selector + HTTP 422 step backoff and falling back to per-section (and
// per-metric) chunking if the wide batch selector still exceeds Prometheus's sample cap.
func QueryCatalogRangeWithFallback(
	ctx context.Context,
	client PromQuerier,
	catalog []MetricSpec,
	rangeExpr string,
	start, end, step float64,
	warnOut io.Writer,
) ([]Series, float64, []string, error) {
	series, effStep, note, err := QueryRangeWithBackoff(ctx, client, rangeExpr, start, end, step, warnOut)
	if err == nil {
		var notes []string
		if note != "" {
			notes = append(notes, note)
		}
		return series, effStep, notes, nil
	}
	if !IsPromTooManySamplesError(err) {
		return nil, effStep, nil, err
	}

	if warnOut != nil {
		_, _ = fmt.Fprintln(warnOut, "  Note: Batch query_range still hit Prometheus sample cap after step backoff; falling back to metric-group chunking...")
	}
	chunks := BuildCatalogRangeChunkSelectors(catalog)
	var merged []Series
	maxStep := step
	var notes []string
	chunkedBackoff := false
	for _, ch := range chunks {
		chSeries, chStep, _, chErr := QueryRangeWithBackoff(ctx, client, ch.Expr, start, end, step, nil)
		if chErr == nil {
			merged = append(merged, chSeries...)
			if chStep > maxStep {
				maxStep = chStep
				chunkedBackoff = true
			}
			continue
		}
		if !IsPromTooManySamplesError(chErr) {
			return nil, maxStep, notes, fmt.Errorf("chunk %q: %w", ch.Section, chErr)
		}
		// Section itself still hit the sample cap (e.g., thousands of LocalQueues): query individual metrics.
		for _, mName := range ch.Metrics {
			mSeries, mStep, _, mErr := QueryRangeWithBackoff(ctx, client, mName, start, end, step, nil)
			if mErr != nil {
				return nil, maxStep, notes, fmt.Errorf("metric %q in chunk %q: %w", mName, ch.Section, mErr)
			}
			merged = append(merged, mSeries...)
			if mStep > maxStep {
				maxStep = mStep
				chunkedBackoff = true
			}
		}
	}
	chunkNote := fmt.Sprintf("Prometheus batch query_range exceeded sample cap; recovered via metric-group chunking (%d sections, max step=%gs).", len(chunks), maxStep)
	if chunkedBackoff {
		notes = append(notes, chunkNote)
	} else {
		notes = append(notes, fmt.Sprintf("Prometheus batch query_range exceeded sample cap; recovered via metric-group chunking (%d sections at step=%gs).", len(chunks), maxStep))
	}
	if warnOut != nil {
		_, _ = fmt.Fprintf(warnOut, "  Note: %s\n", notes[len(notes)-1])
	}
	return merged, maxStep, notes, nil
}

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
	RequestTimeout    time.Duration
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
	ownsHTTPClient    bool
	requestTimeout    time.Duration
	portForward       *k8sclient.ServicePortForward
	urlReady          bool
	connErr           error
	closed            bool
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
	span, ok := validEvalWindow(rangeStart, queryEnd)
	if maxPoints < 0 || !ok {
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
		return 0, fmt.Errorf("query_end_epoch (%v) must be finite", queryEndEpoch)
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

func newDefaultPromHTTPClient() *http.Client {
	var transport *http.Transport
	if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
		transport = dt.Clone()
	} else {
		transport = &http.Transport{}
	}
	// Bypass HTTP_PROXY/HTTPS_PROXY for localhost port-forward and direct Prometheus URLs.
	transport.Proxy = nil
	transport.MaxIdleConnsPerHost = 4
	transport.IdleConnTimeout = 30 * time.Second
	return &http.Client{Transport: transport}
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
	ownsHTTPClient := false
	if httpClient == nil {
		httpClient = newDefaultPromHTTPClient()
		ownsHTTPClient = true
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
		ownsHTTPClient:    ownsHTTPClient,
		requestTimeout:    opts.RequestTimeout,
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

func (c *PrometheusClient) probeURLReady(ctx context.Context, baseURL string, timeout time.Duration) error {
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, baseURL+"/-/ready", nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d from %s/-/ready", resp.StatusCode, baseURL)
	}
	return nil
}

func (c *PrometheusClient) closePortForward() {
	c.mu.Lock()
	pf := c.portForward
	c.portForward = nil
	c.mu.Unlock()
	if pf != nil {
		pf.Close()
	}
}

func (c *PrometheusClient) setConnErr(err error) {
	c.mu.Lock()
	c.connErr = err
	c.mu.Unlock()
}

func (c *PrometheusClient) ensureConnection(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	promURL := c.prometheusURL
	probeDefaults := c.probeDefaultPorts
	ns := c.namespace
	svc := c.service
	port := c.port
	reqTimeout := c.requestTimeout
	c.mu.Unlock()

	if promURL != "" {
		probeTimeout := 1500 * time.Millisecond
		if reqTimeout > 0 && reqTimeout < probeTimeout {
			probeTimeout = reqTimeout
		}
		if err := c.probeURLReady(ctx, promURL, probeTimeout); err == nil {
			c.mu.Lock()
			c.urlReady = true
			c.connErr = nil
			c.mu.Unlock()
			return
		} else {
			c.mu.Lock()
			c.urlReady = false
			c.connErr = fmt.Errorf("probe %s/-/ready: %w", promURL, err)
			c.mu.Unlock()
		}
	}

	if promURL == "" && probeDefaults {
		for _, defaultPort := range []int{19090, 9090} {
			candidate := fmt.Sprintf("http://127.0.0.1:%d", defaultPort)
			if err := c.probeURLReady(ctx, candidate, 500*time.Millisecond); err == nil {
				c.mu.Lock()
				c.prometheusURL = candidate
				c.urlReady = true
				c.connErr = nil
				c.mu.Unlock()
				return
			}
		}
	}

	if ns == "" {
		return
	}

	conn, err := c.getHostConnector()
	if err != nil {
		c.setConnErr(fmt.Errorf("host connector: %w", err))
		return
	}

	deadline := time.Now().Add(10 * time.Second)
	pfCtx, pfCancel := context.WithDeadline(ctx, deadline)
	pf, err := conn.PortForwardService(pfCtx, ns, svc, 0, port)
	pfCancel()
	if err != nil {
		c.setConnErr(fmt.Errorf("port-forward %s/%s:%d: %w", ns, svc, port, err))
		return
	}
	if pf == nil {
		c.setConnErr(fmt.Errorf("port-forward %s/%s:%d returned nil handle", ns, svc, port))
		return
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		pf.Close()
		return
	}
	c.portForward = pf
	c.mu.Unlock()

	localPort := pf.LocalPort()
	if localPort > 0 {
		candidateURL := fmt.Sprintf("http://127.0.0.1:%d", localPort)
		var lastProbeErr error
		for {
			select {
			case <-pf.Done():
				if pfErr := pf.Err(); pfErr != nil {
					c.setConnErr(fmt.Errorf("port-forward %s/%s exited: %w", ns, svc, pfErr))
				} else {
					c.setConnErr(fmt.Errorf("port-forward %s/%s exited before ready", ns, svc))
				}
				c.closePortForward()
				return
			default:
			}
			if err := c.probeURLReady(ctx, candidateURL, time.Second); err == nil {
				select {
				case <-pf.Done():
					if pfErr := pf.Err(); pfErr != nil {
						c.setConnErr(fmt.Errorf("port-forward %s/%s exited: %w", ns, svc, pfErr))
					} else {
						c.setConnErr(fmt.Errorf("port-forward %s/%s exited before ready", ns, svc))
					}
					c.closePortForward()
					return
				default:
					c.mu.Lock()
					if c.closed {
						c.mu.Unlock()
						c.closePortForward()
						return
					}
					c.prometheusURL = candidateURL
					c.urlReady = true
					c.connErr = nil
					c.mu.Unlock()
					return
				}
			} else {
				lastProbeErr = err
			}
			if time.Now().After(deadline) || ctx.Err() != nil {
				break
			}
			timer := time.NewTimer(200 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				c.setConnErr(fmt.Errorf("port-forward %s/%s readiness wait cancelled: %w", ns, svc, ctx.Err()))
				c.closePortForward()
				return
			case <-pf.Done():
				timer.Stop()
				if pfErr := pf.Err(); pfErr != nil {
					c.setConnErr(fmt.Errorf("port-forward %s/%s exited: %w", ns, svc, pfErr))
				} else {
					c.setConnErr(fmt.Errorf("port-forward %s/%s exited before ready", ns, svc))
				}
				c.closePortForward()
				return
			case <-timer.C:
			}
		}
		if lastProbeErr != nil {
			c.setConnErr(fmt.Errorf("port-forward %s/%s readiness timed out: %w", ns, svc, lastProbeErr))
		} else {
			c.setConnErr(fmt.Errorf("port-forward %s/%s readiness timed out", ns, svc))
		}
	} else {
		c.setConnErr(fmt.Errorf("port-forward %s/%s bound invalid local port %d", ns, svc, localPort))
	}

	c.closePortForward()
}

// Close cleanly terminates any in-process ServicePortForward and idle HTTP connections owned by this client.
func (c *PrometheusClient) Close() {
	c.mu.Lock()
	c.closed = true
	pf := c.portForward
	c.portForward = nil
	ownsClient := c.ownsHTTPClient
	httpClient := c.httpClient
	c.mu.Unlock()
	if pf != nil {
		pf.Close()
	}
	if ownsClient && httpClient != nil {
		httpClient.CloseIdleConnections()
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

func parsePromErrorBody(body []byte) (string, string, bool) {
	if len(body) == 0 {
		return "", "", false
	}
	var parsed promAPIResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", "", false
	}
	if parsed.Status != "error" && strings.TrimSpace(parsed.ErrorType) == "" && strings.TrimSpace(parsed.Error) == "" {
		return "", "", false
	}
	errType := strings.TrimSpace(parsed.ErrorType)
	if errType == "" {
		errType = "unknown"
	}
	errMsg := strings.TrimSpace(parsed.Error)
	if errMsg == "" {
		errMsg = strings.TrimSpace(parsed.Status)
	}
	if errMsg == "" {
		return "", "", false
	}
	return errType, errMsg, true
}

func isPortForwardAlive(pf *k8sclient.ServicePortForward) bool {
	if pf == nil {
		return true
	}
	select {
	case <-pf.Done():
		return false
	default:
		return true
	}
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
	connErr := c.connErr
	pf := c.portForward
	reqTimeout := c.requestTimeout
	c.mu.Unlock()

	directTimeout := reqTimeout
	if directTimeout <= 0 {
		directTimeout = defaultDirectRequestTimeout
	}
	proxyTimeout := reqTimeout
	if proxyTimeout <= 0 {
		proxyTimeout = defaultProxyRequestTimeout
	}

	// Allow recovery from a transient direct-HTTP failure or delayed readiness probe.
	if promURL != "" && !ready && isPortForwardAlive(pf) {
		reprobeTimeout := 500 * time.Millisecond
		if directTimeout < reprobeTimeout {
			reprobeTimeout = directTimeout
		}
		if err := c.probeURLReady(ctx, promURL, reprobeTimeout); err == nil {
			ready = true
			connErr = nil
			c.mu.Lock()
			c.urlReady = true
			c.connErr = nil
			c.mu.Unlock()
		} else if connErr == nil {
			connErr = fmt.Errorf("probe %s/-/ready: %w", promURL, err)
		}
	}

	if promURL != "" && ready {
		reqCtx, cancel := context.WithTimeout(ctx, directTimeout)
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
					if errType, errMsg, ok := parsePromErrorBody(body); ok {
						return nil, &PromHTTPError{
							StatusCode: resp.StatusCode,
							Path:       fullPath,
							ErrorType:  errType,
							ErrorMsg:   errMsg,
						}
					}
					return nil, &PromHTTPError{
						StatusCode: resp.StatusCode,
						Path:       fullPath,
						ErrorMsg:   promErrorBodySnippet(body),
					}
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
		c.connErr = doErr
		c.mu.Unlock()
		connErr = doErr
		if ns == "" {
			return nil, fmt.Errorf("failed to query Prometheus at %s%s: %w", promURL, fullPath, doErr)
		}
	}

	if ns == "" {
		if connErr != nil {
			return nil, fmt.Errorf("failed to query Prometheus (%s): endpoint is unreachable and no namespace is configured: %w", fullPath, connErr)
		}
		return nil, fmt.Errorf("failed to query Prometheus (%s): endpoint is unreachable and no namespace is configured", fullPath)
	}

	conn, err := c.getHostConnector()
	if err != nil {
		if connErr != nil {
			return nil, fmt.Errorf("failed to query Prometheus (%s): %w (initial connection error: %v)", fullPath, err, connErr)
		}
		return nil, fmt.Errorf("failed to query Prometheus (%s): %w", fullPath, err)
	}
	proxyCtx, cancel := context.WithTimeout(ctx, proxyTimeout)
	defer cancel()
	raw, err := conn.ServiceProxyGet(proxyCtx, ns, "http", svc, strconv.Itoa(port), path, params)
	if err != nil {
		if errType, errMsg, ok := parsePromErrorBody(raw); ok {
			return nil, fmt.Errorf("Prometheus proxy query failed on %s (%s): %s: %w", fullPath, errType, errMsg, err)
		}
		if snippet := promErrorBodySnippet(raw); snippet != "" {
			err = fmt.Errorf("%s: %w", snippet, err)
		}
		if connErr != nil {
			return nil, fmt.Errorf("failed to query Prometheus (%s): %w (initial connection error: %v)", fullPath, err, connErr)
		}
		return nil, fmt.Errorf("failed to query Prometheus (%s): %w", fullPath, err)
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
