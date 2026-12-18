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

package k8sclient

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
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/flowcontrol"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	chamberClientQPS               = 500
	chamberClientBurst             = 1000
	defaultChamberFieldManager     = "kueue-optimizer-runner"
	defaultChamberRequestTimeout   = 30 * time.Second
	defaultChamberRetryAttempts    = 6
	defaultChamberRetryBaseDelay   = 250 * time.Millisecond
	defaultChamberReconnectDelay   = 150 * time.Millisecond
	defaultChamberParallelWorkers  = 24
	contentTypeApplyPatchYAML      = "application/apply-patch+yaml"
	contentTypeMergePatchJSON      = "application/merge-patch+json"
	contentTypeJSON                = "application/json"
	maxRetryAfterDelay             = 5 * time.Second
	maxTransientStatusBackoffDelay = 2 * time.Second
	maxTransportBackoffDelay       = 1 * time.Second
)

// RequestOptions configures retry, timeout, reconnect, keep-alive, and header behavior for ChamberClient.APIRequest.
type RequestOptions struct {
	MaxAttempts        int
	Timeout            time.Duration
	AllowReconnect     bool
	RetryNonIdempotent bool
	DisableKeepAlives  bool
	Headers            map[string]string
}

// DefaultRequestOptions returns resilient defaults (6 attempts, 30s timeout, reconnect enabled).
func DefaultRequestOptions() RequestOptions {
	return RequestOptions{
		MaxAttempts:    defaultChamberRetryAttempts,
		Timeout:        defaultChamberRequestTimeout,
		AllowReconnect: true,
	}
}

// FastFailRequestOptions returns single-attempt, no-reconnect options for fast probes and snapshots.
func FastFailRequestOptions(timeout time.Duration) RequestOptions {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	return RequestOptions{
		MaxAttempts:       1,
		Timeout:           timeout,
		AllowReconnect:    false,
		DisableKeepAlives: true,
	}
}

// APIError represents a non-2xx HTTP response from the virtual chamber kube-apiserver.
type APIError struct {
	Operation  string
	Path       string
	StatusCode int
	RawBody    []byte
	Message    string
	Err        error
}

func (e *APIError) Error() string {
	return e.Message
}

func (e *APIError) Unwrap() error {
	return e.Err
}

// IsStatusNotFound reports whether err is a Kubernetes 404 NotFound error (either from client-go
// apierrors or wrapped in an APIError).
func IsStatusNotFound(err error) bool {
	if apierrors.IsNotFound(err) {
		return true
	}
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound
}

// ChamberClient connects to a chamber's virtual kwok-kube-apiserver via mTLS
// using client-go typed, dynamic, informer, and rate-limited HTTP clients with QPS=500, Burst=1000.
type ChamberClient struct {
	restConfig  *rest.Config
	clientset   kubernetes.Interface
	dynamic     dynamic.Interface
	gvrResolver *discoveryGVRResolver
	httpClient  *http.Client
	rateLimiter flowcontrol.RateLimiter
	baseURL     string
	reconnectFn func(context.Context) error

	reconnectMu       sync.Mutex
	reconnectGen      uint64
	reconnectInFlight chan struct{}
	lastReconnectErr  error
	closedCh          chan struct{}
	mu                sync.RWMutex
	wrappedTransports []*reconnectRoundTripper
	closed            atomic.Bool

	workloadNamespace     string
	pollInterval          time.Duration
	retryBaseDelay        time.Duration
	reconnectBackoffDelay time.Duration
}

type reconnectRoundTripper struct {
	base   http.RoundTripper
	client *ChamberClient
}

func (rt *reconnectRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	// Watch streams are managed by client-go's Reflector; only trigger reconnect on initial dial error.
	if req.URL != nil && req.URL.Query().Get("watch") == "true" {
		resp, err := rt.base.RoundTrip(req)
		if err != nil && ctx.Err() == nil && rt.client != nil && !rt.client.closed.Load() && rt.client.reconnectFn != nil {
			rt.closeIdle()
			rt.client.triggerReconnect(ctx)
		}
		return resp, err
	}

	canReplayBody := req.Body == nil || req.GetBody != nil
	canRetryAfterSend := strings.ToUpper(req.Method) != http.MethodPost
	maxAttempts := defaultChamberRetryAttempts
	if !canReplayBody {
		maxAttempts = 1
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		attemptReq := req
		if attempt > 0 {
			attemptReq = req.Clone(ctx)
			if req.Body != nil {
				bodyCopy, err := req.GetBody()
				if err != nil {
					return nil, err
				}
				attemptReq.Body = bodyCopy
			}
		}

		resp, err := rt.base.RoundTrip(attemptReq)
		if err == nil {
			if attempt < maxAttempts-1 {
				if resp.StatusCode == http.StatusTooManyRequests {
					delay := computeRetryAfterDelay(resp.Header.Get("Retry-After"), attempt, rt.client.baseRetryDelay())
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if sleepErr := schema.SleepContext(ctx, delay); sleepErr != nil {
						return nil, sleepErr
					}
					continue
				}
				if isTransientServerStatus(resp.StatusCode) && canRetryAfterSend {
					delay := min(maxTransientStatusBackoffDelay, rt.client.baseRetryDelay()*time.Duration(attempt+1))
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if sleepErr := schema.SleepContext(ctx, delay); sleepErr != nil {
						return nil, sleepErr
					}
					continue
				}
			}
			return resp, nil
		}

		lastErr = err
		rt.closeIdle()
		if attempt >= maxAttempts-1 || ctx.Err() != nil || (!canRetryAfterSend && !isConnRefusedError(err)) {
			return nil, err
		}
		if rt.client != nil && !rt.client.closed.Load() && rt.client.reconnectFn != nil {
			rt.client.triggerReconnect(ctx)
		}
		delay := min(maxTransportBackoffDelay, rt.client.baseReconnectDelay()*time.Duration(attempt+1))
		if sleepErr := schema.SleepContext(ctx, delay); sleepErr != nil {
			return nil, sleepErr
		}
	}
	return nil, lastErr
}

func (rt *reconnectRoundTripper) WrappedRoundTripper() http.RoundTripper {
	if rt == nil {
		return nil
	}
	return rt.base
}

func (rt *reconnectRoundTripper) closeIdle() {
	if rt != nil && rt.base != nil {
		utilnet.CloseIdleConnectionsFor(rt.base)
	}
}

func closeHTTPClientIdle(hc *http.Client) {
	if hc == nil {
		return
	}
	if hc.Transport != nil {
		utilnet.CloseIdleConnectionsFor(hc.Transport)
		return
	}
	hc.CloseIdleConnections()
}

func (c *ChamberClient) runReconnectLeader(ctx context.Context, ch chan struct{}) (err error) {
	defer func() {
		if r := recover(); r != nil {
			c.reconnectMu.Lock()
			c.lastReconnectErr = fmt.Errorf("reconnect panic: %v", r)
			c.reconnectGen++
			c.reconnectInFlight = nil
			close(ch)
			c.reconnectMu.Unlock()
			panic(r)
		}
		c.reconnectMu.Lock()
		c.lastReconnectErr = err
		c.reconnectGen++
		c.reconnectInFlight = nil
		close(ch)
		c.reconnectMu.Unlock()
	}()
	return c.reconnectFn(ctx)
}

func (c *ChamberClient) triggerReconnect(ctx context.Context) error {
	if c == nil || c.closed.Load() || c.reconnectFn == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	c.reconnectMu.Lock()
	seenGen := c.reconnectGen
	for {
		if c.closed.Load() {
			c.reconnectMu.Unlock()
			return nil
		}
		if err := ctx.Err(); err != nil {
			c.reconnectMu.Unlock()
			return err
		}
		// Singleflight deduplication: if another goroutine completed a successful reconnect while
		// we waited, reuse that success instead of running N serial port-forward reconnects.
		// Never poison healthy waiters with a prior caller's failure (e.g. a canceled or
		// short-deadline context): let the waiting caller attempt reconnect with its own ctx.
		if c.reconnectGen != seenGen && c.lastReconnectErr == nil {
			c.reconnectMu.Unlock()
			return nil
		}
		if c.reconnectInFlight != nil {
			waitCh := c.reconnectInFlight
			if c.closedCh == nil {
				c.closedCh = make(chan struct{})
			}
			closedCh := c.closedCh
			c.reconnectMu.Unlock()
			select {
			case <-waitCh:
				c.reconnectMu.Lock()
				continue
			case <-closedCh:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		ch := make(chan struct{})
		c.reconnectInFlight = ch
		c.reconnectMu.Unlock()
		return c.runReconnectLeader(ctx, ch)
	}
}

// NewChamberClientFromKubeconfig loads a chamber kubeconfig file and returns a ChamberClient.
func NewChamberClientFromKubeconfig(kubeconfigPath string, reconnectFn func(context.Context) error) (*ChamberClient, error) {
	data, err := os.ReadFile(kubeconfigPath)
	if err != nil {
		return nil, fmt.Errorf("read chamber kubeconfig %q: %w", kubeconfigPath, err)
	}
	return NewChamberClientFromKubeconfigBytes(data, reconnectFn)
}

// NewChamberClientFromKubeconfigBytes parses raw mTLS kubeconfig YAML bytes and returns a ChamberClient.
func NewChamberClientFromKubeconfigBytes(kubeconfigBytes []byte, reconnectFn func(context.Context) error) (*ChamberClient, error) {
	cfg, err := clientcmd.RESTConfigFromKubeConfig(kubeconfigBytes)
	if err != nil {
		return nil, fmt.Errorf("parse chamber kubeconfig: %w", err)
	}
	return NewChamberClientFromConfig(cfg, reconnectFn)
}

// NewChamberClientFromConfig initializes a ChamberClient from an existing rest.Config.
func NewChamberClientFromConfig(cfg *rest.Config, reconnectFn func(context.Context) error) (*ChamberClient, error) {
	if cfg == nil {
		return nil, errors.New("rest.Config must not be nil")
	}
	cfgCopy := rest.CopyConfig(cfg)
	cfgCopy.QPS = chamberClientQPS
	cfgCopy.Burst = chamberClientBurst

	baseURL, err := normalizeBaseURL(cfgCopy.Host)
	if err != nil {
		return nil, err
	}

	cc := &ChamberClient{
		baseURL:               baseURL,
		reconnectFn:           reconnectFn,
		closedCh:              make(chan struct{}),
		rateLimiter:           flowcontrol.NewTokenBucketRateLimiter(chamberClientQPS, chamberClientBurst),
		workloadNamespace:     "default",
		retryBaseDelay:        defaultChamberRetryBaseDelay,
		reconnectBackoffDelay: defaultChamberReconnectDelay,
	}

	// Build raw HTTP client before wrapping WrapTransport so APIRequest manages its own
	// explicit RequestOptions (e.g. FastFailRequestOptions with MaxAttempts=1, AllowReconnect=false).
	rawHTTPClient, err := rest.HTTPClientFor(cfgCopy)
	if err != nil {
		return nil, fmt.Errorf("create chamber HTTP client: %w", err)
	}
	rawHTTPClient.Timeout = 0
	cc.httpClient = rawHTTPClient

	// Attach reconnect+retry RoundTripper onto cfgCopy for client-go Clientset, Dynamic,
	// Discovery, and SharedInformers (which also enforce cfgCopy.QPS/Burst via RESTClientFor).
	existingWrap := cfgCopy.WrapTransport
	cfgCopy.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		if existingWrap != nil {
			rt = existingWrap(rt)
		}
		wrapper := &reconnectRoundTripper{base: rt, client: cc}
		cc.mu.Lock()
		cc.wrappedTransports = append(cc.wrappedTransports, wrapper)
		cc.mu.Unlock()
		return wrapper
	}

	cs, err := kubernetes.NewForConfig(cfgCopy)
	if err != nil {
		return nil, fmt.Errorf("create chamber kubernetes clientset: %w", err)
	}
	dyn, err := dynamic.NewForConfig(cfgCopy)
	if err != nil {
		return nil, fmt.Errorf("create chamber dynamic client: %w", err)
	}

	discCfg := rest.CopyConfig(cfgCopy)
	if discCfg.Timeout <= 0 {
		discCfg.Timeout = 10 * time.Second
	}
	var discClient discovery.DiscoveryInterface
	if dc, discErr := discovery.NewDiscoveryClientForConfig(discCfg); discErr == nil {
		discClient = dc
	} else {
		discClient = cs.Discovery()
	}

	cc.restConfig = cfgCopy
	cc.clientset = cs
	cc.dynamic = dyn
	cc.gvrResolver = newDiscoveryGVRResolver(discClient)
	return cc, nil
}

func normalizeBaseURL(host string) (string, error) {
	trimmed := strings.TrimSpace(host)
	if trimmed == "" {
		return "", errors.New("rest.Config host must be non-empty")
	}
	if !strings.Contains(trimmed, "://") {
		trimmed = "https://" + trimmed
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("parse chamber host %q: %w", host, err)
	}
	return strings.TrimRight(u.String(), "/"), nil
}

// Clientset returns the typed Kubernetes clientset for the virtual chamber apiserver.
func (c *ChamberClient) Clientset() kubernetes.Interface { return c.clientset }

// Dynamic returns the dynamic Kubernetes client for the virtual chamber apiserver.
func (c *ChamberClient) Dynamic() dynamic.Interface { return c.dynamic }

// RESTConfig returns a copy of the underlying chamber rest.Config.
func (c *ChamberClient) RESTConfig() *rest.Config {
	if c.restConfig == nil {
		return nil
	}
	return rest.CopyConfig(c.restConfig)
}

// HTTPClient returns the underlying mTLS *http.Client constructed via rest.HTTPClientFor.
func (c *ChamberClient) HTTPClient() *http.Client { return c.httpClient }

// WorkloadNamespace returns the default namespace used when namespaced objects omit metadata.namespace.
func (c *ChamberClient) WorkloadNamespace() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.workloadNamespace == "" {
		return "default"
	}
	return c.workloadNamespace
}

// SetWorkloadNamespace overrides the default namespace used for namespaced objects.
func (c *ChamberClient) SetWorkloadNamespace(ns string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	trimmed := strings.TrimSpace(ns)
	if trimmed == "" {
		trimmed = "default"
	}
	c.workloadNamespace = trimmed
}

// CloseIdleConnections flushes idle keep-alive sockets across both the raw HTTP client and
// all client-go wrapped transports (clientset, dynamic, discovery, informers) without closing
// the client permanently, for use across port-forward restarts.
func (c *ChamberClient) CloseIdleConnections() {
	if c == nil {
		return
	}
	closeHTTPClientIdle(c.httpClient)
	c.mu.RLock()
	wrappers := append([]*reconnectRoundTripper(nil), c.wrappedTransports...)
	c.mu.RUnlock()
	for _, w := range wrappers {
		if w != nil {
			w.closeIdle()
		}
	}
}

// IsClosed reports whether Close has been called on this ChamberClient.
func (c *ChamberClient) IsClosed() bool {
	return c == nil || c.closed.Load()
}

// Close marks the ChamberClient closed (suppressing further automatic reconnect attempts)
// and releases all idle keep-alive connections across every underlying HTTP transport.
func (c *ChamberClient) Close() {
	if c == nil {
		return
	}
	c.closed.Store(true)
	c.reconnectMu.Lock()
	if c.closedCh != nil {
		select {
		case <-c.closedCh:
		default:
			close(c.closedCh)
		}
	}
	c.reconnectMu.Unlock()
	c.CloseIdleConnections()
}

// ProbeReadyz returns true if GET /readyz responds with HTTP 200 within timeout.
func (c *ChamberClient) ProbeReadyz(ctx context.Context, timeout time.Duration) bool {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	status, _, err := c.APIRequest(ctx, http.MethodGet, "/readyz", nil, "", FastFailRequestOptions(timeout))
	return err == nil && status == http.StatusOK
}

// APIRequest executes an authenticated HTTP/mTLS request against the chamber apiserver
// with resilient retry and reconnect semantics:
//   - HTTP 429 always retries (honoring Retry-After capped at 5s)
//   - HTTP 500/502/503/504 retry only if method != POST or opts.RetryNonIdempotent
//   - Transport errors trigger reconnectFn when opts.AllowReconnect is true;
//     connection-refused errors may retry even for POST since the request was not sent
//   - Errors redact Secret payloads before formatting request bodies.
func (c *ChamberClient) APIRequest(
	ctx context.Context,
	method, path string,
	body any,
	contentType string,
	opts RequestOptions,
) (int, []byte, error) {
	payload, err := marshalRequestBody(body)
	if err != nil {
		return 0, nil, fmt.Errorf("marshal body for %s %s: %w", method, path, err)
	}

	attempts := opts.MaxAttempts
	if attempts <= 0 {
		if opts.AllowReconnect {
			attempts = defaultChamberRetryAttempts
		} else {
			attempts = 1
		}
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultChamberRequestTimeout
	}

	cleanPath := path
	if !strings.HasPrefix(cleanPath, "/") {
		cleanPath = "/" + cleanPath
	}
	fullURL := c.baseURL + cleanPath
	canRetryAfterSend := strings.ToUpper(method) != http.MethodPost || opts.RetryNonIdempotent

	var lastReconnectErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			if lastReconnectErr != nil {
				return 0, nil, fmt.Errorf("%w (last reconnect error: %w)", err, lastReconnectErr)
			}
			return 0, nil, err
		}
		if c.rateLimiter != nil {
			if err := c.rateLimiter.Wait(ctx); err != nil {
				return 0, nil, err
			}
		}

		reqCtx, cancel := context.WithTimeout(ctx, timeout)
		var bodyReader io.Reader
		if len(payload) > 0 {
			bodyReader = bytes.NewReader(payload)
		}
		req, reqErr := http.NewRequestWithContext(reqCtx, method, fullURL, bodyReader)
		if reqErr != nil {
			cancel()
			return 0, nil, fmt.Errorf("build request %s %s: %w", method, path, reqErr)
		}
		req.Header.Set("Accept", contentTypeJSON)
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		for k, v := range opts.Headers {
			req.Header.Set(k, v)
		}
		if opts.DisableKeepAlives {
			req.Close = true
		}

		resp, doErr := c.httpClient.Do(req)
		if doErr == nil {
			data, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			cancel()
			if readErr == nil {
				if attempt < attempts-1 {
					if resp.StatusCode == http.StatusTooManyRequests {
						delay := computeRetryAfterDelay(resp.Header.Get("Retry-After"), attempt, c.baseRetryDelay())
						if sleepErr := schema.SleepContext(ctx, delay); sleepErr != nil {
							return 0, nil, sleepErr
						}
						continue
					}
					if isTransientServerStatus(resp.StatusCode) && canRetryAfterSend {
						delay := min(maxTransientStatusBackoffDelay, c.baseRetryDelay()*time.Duration(attempt+1))
						if sleepErr := schema.SleepContext(ctx, delay); sleepErr != nil {
							return 0, nil, sleepErr
						}
						continue
					}
				}
				return resp.StatusCode, data, nil
			}
			doErr = readErr
		} else {
			cancel()
		}

		closeHTTPClientIdle(c.httpClient)
		isConnRefused := isConnRefusedError(doErr)
		canRetryExc := (attempt < attempts-1) && (canRetryAfterSend || isConnRefused) && ctx.Err() == nil
		if !canRetryExc {
			if len(payload) > 0 {
				safeBody := RedactObjForLogging(payload, cleanPath, false)
				prettyBody := FormatObjAsYAML(safeBody)
				if lastReconnectErr != nil {
					return 0, nil, fmt.Errorf(
						"API request %s %s failed: %w (last reconnect error: %w)\n\n--- Object YAML that caused the issue (%s %s) ---\n%s\n---",
						method, cleanPath, doErr, lastReconnectErr, method, cleanPath, prettyBody,
					)
				}
				return 0, nil, fmt.Errorf(
					"API request %s %s failed: %w\n\n--- Object YAML that caused the issue (%s %s) ---\n%s\n---",
					method, cleanPath, doErr, method, cleanPath, prettyBody,
				)
			}
			if lastReconnectErr != nil {
				return 0, nil, fmt.Errorf("API request %s %s failed: %w (last reconnect error: %w)", method, cleanPath, doErr, lastReconnectErr)
			}
			return 0, nil, fmt.Errorf("API request %s %s failed: %w", method, cleanPath, doErr)
		}

		if opts.AllowReconnect && !c.closed.Load() && c.reconnectFn != nil {
			if rErr := c.triggerReconnect(ctx); rErr != nil {
				lastReconnectErr = rErr
			}
		}

		delay := min(maxTransportBackoffDelay, c.baseReconnectDelay()*time.Duration(attempt+1))
		if sleepErr := schema.SleepContext(ctx, delay); sleepErr != nil {
			if lastReconnectErr != nil {
				return 0, nil, fmt.Errorf("%w (last reconnect error: %w)", sleepErr, lastReconnectErr)
			}
			return 0, nil, sleepErr
		}
	}
	return 0, nil, fmt.Errorf("failed API request: %s %s", method, path)
}

func (c *ChamberClient) baseRetryDelay() time.Duration {
	if c != nil && c.retryBaseDelay > 0 {
		return c.retryBaseDelay
	}
	return defaultChamberRetryBaseDelay
}

func (c *ChamberClient) baseReconnectDelay() time.Duration {
	if c != nil && c.reconnectBackoffDelay > 0 {
		return c.reconnectBackoffDelay
	}
	return defaultChamberReconnectDelay
}

func marshalRequestBody(body any) ([]byte, error) {
	switch tv := body.(type) {
	case nil:
		return nil, nil
	case []byte:
		return tv, nil
	case string:
		return []byte(tv), nil
	default:
		return json.Marshal(tv)
	}
}

func isTransientServerStatus(code int) bool {
	switch code {
	case http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func computeRetryAfterDelay(rawHeader string, attempt int, baseDelay time.Duration) time.Duration {
	delay := min(maxTransientStatusBackoffDelay, baseDelay*time.Duration(attempt+1))
	trimmed := strings.TrimSpace(rawHeader)
	if trimmed == "" {
		return delay
	}
	if sec, err := strconv.ParseFloat(trimmed, 64); err == nil {
		if !math.IsNaN(sec) && !math.IsInf(sec, 0) && sec >= 0 {
			if sec >= maxRetryAfterDelay.Seconds() {
				return maxRetryAfterDelay
			}
			return min(maxRetryAfterDelay, time.Duration(sec*float64(time.Second)))
		}
	}
	if t, err := http.ParseTime(trimmed); err == nil {
		d := time.Until(t)
		if d < 0 {
			d = 0
		}
		return min(maxRetryAfterDelay, d)
	}
	return delay
}
