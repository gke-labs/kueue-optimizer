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
	"syscall"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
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

// RequestOptions configures retry, timeout, reconnect, and header behavior for ChamberClient.APIRequest.
type RequestOptions struct {
	MaxAttempts        int
	Timeout            time.Duration
	AllowReconnect     bool
	RetryNonIdempotent bool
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
		MaxAttempts:    1,
		Timeout:        timeout,
		AllowReconnect: false,
	}
}

// APIError represents a non-2xx HTTP response from the virtual chamber kube-apiserver.
type APIError struct {
	Operation  string
	Path       string
	StatusCode int
	RawBody    []byte
	Message    string
}

func (e *APIError) Error() string {
	return e.Message
}

// IsStatusNotFound reports whether err wraps an APIError with HTTP 404.
func IsStatusNotFound(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound
}

// ChamberClient connects to a chamber's virtual kwok-kube-apiserver via mTLS
// using client-go typed, dynamic, and HTTP clients with QPS=500, Burst=1000.
type ChamberClient struct {
	restConfig  *rest.Config
	clientset   kubernetes.Interface
	dynamic     dynamic.Interface
	httpClient  *http.Client
	baseURL     string
	reconnectFn func(context.Context) error

	reconnectMu sync.Mutex
	mu          sync.RWMutex

	workloadNamespace     string
	pollInterval          time.Duration
	retryBaseDelay        time.Duration
	reconnectBackoffDelay time.Duration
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

	cs, err := kubernetes.NewForConfig(cfgCopy)
	if err != nil {
		return nil, fmt.Errorf("create chamber kubernetes clientset: %w", err)
	}
	dyn, err := dynamic.NewForConfig(cfgCopy)
	if err != nil {
		return nil, fmt.Errorf("create chamber dynamic client: %w", err)
	}
	httpClient, err := rest.HTTPClientFor(cfgCopy)
	if err != nil {
		return nil, fmt.Errorf("create chamber HTTP client: %w", err)
	}
	httpClient.Timeout = 0

	baseURL, err := normalizeBaseURL(cfgCopy.Host)
	if err != nil {
		return nil, err
	}

	return &ChamberClient{
		restConfig:            cfgCopy,
		clientset:             cs,
		dynamic:               dyn,
		httpClient:            httpClient,
		baseURL:               baseURL,
		reconnectFn:           reconnectFn,
		workloadNamespace:     "default",
		retryBaseDelay:        defaultChamberRetryBaseDelay,
		reconnectBackoffDelay: defaultChamberReconnectDelay,
	}, nil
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

// Close releases idle keep-alive connections held by the chamber HTTP client.
func (c *ChamberClient) Close() {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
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
// with k8s_client.py-compatible retry and reconnect semantics:
//   - HTTP 429 always retries (honoring Retry-After capped at 5s)
//   - HTTP 500/502/503/504 retry only if method != POST or opts.RetryNonIdempotent
//   - Transport errors trigger reconnectFn when opts.AllowReconnect is true;
//     ConnectionRefusedError may retry even for POST since the request was not sent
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

	for attempt := 0; attempt < attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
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
		if !opts.AllowReconnect {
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
						if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
							return 0, nil, sleepErr
						}
						continue
					}
					if isTransientServerStatus(resp.StatusCode) && canRetryAfterSend {
						delay := minDuration(maxTransientStatusBackoffDelay, c.baseRetryDelay()*time.Duration(attempt+1))
						if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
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

		c.httpClient.CloseIdleConnections()
		isConnRefused := errors.Is(doErr, syscall.ECONNREFUSED)
		canRetryExc := (attempt < attempts-1) && (canRetryAfterSend || isConnRefused) && ctx.Err() == nil
		if !canRetryExc {
			if len(payload) > 0 {
				safeBody := RedactObjForLogging(payload, cleanPath, false)
				prettyBody := FormatObjAsYAML(safeBody)
				return 0, nil, fmt.Errorf(
					"API request %s %s failed: %w\n\n--- Object YAML that caused the issue (%s %s) ---\n%s\n---",
					method, cleanPath, doErr, method, cleanPath, prettyBody,
				)
			}
			return 0, nil, fmt.Errorf("API request %s %s failed: %w", method, cleanPath, doErr)
		}

		if opts.AllowReconnect && c.reconnectFn != nil {
			c.reconnectMu.Lock()
			_ = c.reconnectFn(ctx)
			c.reconnectMu.Unlock()
		}

		delay := minDuration(maxTransportBackoffDelay, c.baseReconnectDelay()*time.Duration(attempt+1))
		if sleepErr := sleepWithContext(ctx, delay); sleepErr != nil {
			return 0, nil, sleepErr
		}
	}
	return 0, nil, fmt.Errorf("failed API request: %s %s", method, path)
}

func (c *ChamberClient) baseRetryDelay() time.Duration {
	if c.retryBaseDelay > 0 {
		return c.retryBaseDelay
	}
	return defaultChamberRetryBaseDelay
}

func (c *ChamberClient) baseReconnectDelay() time.Duration {
	if c.reconnectBackoffDelay > 0 {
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
	delay := minDuration(maxTransientStatusBackoffDelay, baseDelay*time.Duration(attempt+1))
	trimmed := strings.TrimSpace(rawHeader)
	if trimmed == "" {
		return delay
	}
	if sec, err := strconv.ParseFloat(trimmed, 64); err == nil {
		if !math.IsNaN(sec) && !math.IsInf(sec, 0) && sec >= 0 {
			d := time.Duration(sec * float64(time.Second))
			return minDuration(maxRetryAfterDelay, d)
		}
	}
	if t, err := http.ParseTime(trimmed); err == nil {
		d := time.Until(t)
		if d < 0 {
			d = 0
		}
		return minDuration(maxRetryAfterDelay, d)
	}
	return delay
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
