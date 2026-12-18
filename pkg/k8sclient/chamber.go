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
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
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
	kueueclientset "sigs.k8s.io/kueue/client-go/clientset/versioned"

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
	maxRetryAfterDelay             = 5 * time.Second
	maxTransientStatusBackoffDelay = 2 * time.Second
	maxTransportBackoffDelay       = 1 * time.Second
)

type fastFailContextKey struct{}

// WithFastFail returns a derived context instructing ChamberClient's transport wrapper
// to execute at most one attempt without invoking reconnectFn and with req.Close=true.
// If ctx is nil, context.Background() is used.
func WithFastFail(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, fastFailContextKey{}, true)
}

// WithFastFailTimeout wraps ctx with WithFastFail and, when timeout > 0, context.WithTimeout.
// If ctx is nil, context.Background() is used.
func WithFastFailTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	ffCtx := WithFastFail(ctx)
	if timeout > 0 {
		return context.WithTimeout(ffCtx, timeout)
	}
	return ffCtx, func() {}
}

func isFastFail(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(fastFailContextKey{}).(bool)
	return v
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

// ChamberClient connects to a kueue-optimizer chamber's virtual kwok-kube-apiserver via mTLS
// using typed Kubernetes, typed Kueue, dynamic, discovery, and informer clients with QPS=500, Burst=1000.
type ChamberClient struct {
	restConfig  *rest.Config
	clientset   kubernetes.Interface
	kueue       kueueclientset.Interface
	dynamic     dynamic.Interface
	gvrResolver *discoveryGVRResolver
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

func wrapLastReconnectError(err, lastReconnectErr error) error {
	if err == nil || lastReconnectErr == nil {
		return err
	}
	return fmt.Errorf("%w (last reconnect error: %w)", err, lastReconnectErr)
}

func (rt *reconnectRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	fastFail := isFastFail(ctx)
	// Watch streams are managed by client-go's Reflector; only trigger reconnect on initial dial error.
	if req.URL != nil && req.URL.Query().Get("watch") == "true" {
		resp, err := rt.base.RoundTrip(req)
		if err != nil && ctx.Err() == nil {
			rt.closeIdle()
			if !fastFail && rt.client != nil && !rt.client.closed.Load() && rt.client.reconnectFn != nil {
				_ = rt.client.triggerReconnect(ctx)
			}
		}
		return resp, err
	}

	canReplayBody := req.Body == nil || req.GetBody != nil
	canRetryAfterSend := strings.ToUpper(req.Method) != http.MethodPost
	maxAttempts := defaultChamberRetryAttempts
	if fastFail || !canReplayBody {
		maxAttempts = 1
	}

	var lastErr error
	var lastReconnectErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return nil, wrapLastReconnectError(ctx.Err(), lastReconnectErr)
		}
		attemptReq := req
		if attempt > 0 {
			attemptReq = req.Clone(ctx)
			if req.Body != nil {
				bodyCopy, err := req.GetBody()
				if err != nil {
					return nil, wrapLastReconnectError(err, lastReconnectErr)
				}
				attemptReq.Body = bodyCopy
			}
		} else if fastFail {
			attemptReq = req.Clone(ctx)
			attemptReq.Close = true
		}

		resp, err := rt.base.RoundTrip(attemptReq)
		if err == nil {
			if attempt < maxAttempts-1 {
				if resp.StatusCode == http.StatusTooManyRequests {
					delay := computeRetryAfterDelay(resp.Header.Get("Retry-After"), attempt, rt.client.baseRetryDelay())
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if sleepErr := schema.SleepContext(ctx, delay); sleepErr != nil {
						return nil, wrapLastReconnectError(sleepErr, lastReconnectErr)
					}
					continue
				}
				if isTransientServerStatus(resp.StatusCode) && canRetryAfterSend {
					delay := min(maxTransientStatusBackoffDelay, rt.client.baseRetryDelay()*time.Duration(attempt+1))
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if sleepErr := schema.SleepContext(ctx, delay); sleepErr != nil {
						return nil, wrapLastReconnectError(sleepErr, lastReconnectErr)
					}
					continue
				}
			}
			return resp, nil
		}

		lastErr = err
		rt.closeIdle()
		if attempt >= maxAttempts-1 || ctx.Err() != nil || (!canRetryAfterSend && !isConnRefusedError(err)) {
			return nil, wrapLastReconnectError(err, lastReconnectErr)
		}
		if !fastFail && rt.client != nil && !rt.client.closed.Load() && rt.client.reconnectFn != nil {
			if rErr := rt.client.triggerReconnect(ctx); rErr != nil {
				lastReconnectErr = rErr
			}
		}
		delay := min(maxTransportBackoffDelay, rt.client.baseReconnectDelay()*time.Duration(attempt+1))
		if sleepErr := schema.SleepContext(ctx, delay); sleepErr != nil {
			return nil, wrapLastReconnectError(sleepErr, lastReconnectErr)
		}
	}
	return nil, wrapLastReconnectError(lastErr, lastReconnectErr)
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
	if strings.TrimSpace(cfgCopy.Host) == "" {
		return nil, errors.New("rest.Config host must be non-empty")
	}
	cfgCopy.QPS = chamberClientQPS
	cfgCopy.Burst = chamberClientBurst

	cc := &ChamberClient{
		reconnectFn:           reconnectFn,
		closedCh:              make(chan struct{}),
		workloadNamespace:     schema.DefaultNamespace,
		retryBaseDelay:        defaultChamberRetryBaseDelay,
		reconnectBackoffDelay: defaultChamberReconnectDelay,
	}

	// Attach reconnect+retry RoundTripper onto cfgCopy for client-go Clientset, Kueue,
	// Dynamic, Discovery, and SharedInformers (which also enforce cfgCopy.QPS/Burst via RESTClientFor).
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
	kueueClient, err := kueueclientset.NewForConfig(cfgCopy)
	if err != nil {
		return nil, fmt.Errorf("create chamber kueue clientset: %w", err)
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
	cc.kueue = kueueClient
	cc.dynamic = dyn
	cc.gvrResolver = newDiscoveryGVRResolver(discClient)
	return cc, nil
}

// Clientset returns the typed Kubernetes clientset for the virtual chamber apiserver.
func (c *ChamberClient) Clientset() kubernetes.Interface { return c.clientset }

// Kueue returns the typed Kueue clientset for the virtual chamber apiserver.
func (c *ChamberClient) Kueue() kueueclientset.Interface { return c.kueue }

// Dynamic returns the dynamic Kubernetes client for the virtual chamber apiserver.
func (c *ChamberClient) Dynamic() dynamic.Interface { return c.dynamic }

// RESTConfig returns a copy of the underlying chamber rest.Config.
func (c *ChamberClient) RESTConfig() *rest.Config {
	if c.restConfig == nil {
		return nil
	}
	return rest.CopyConfig(c.restConfig)
}

// WorkloadNamespace returns the default namespace used when namespaced objects omit metadata.namespace.
func (c *ChamberClient) WorkloadNamespace() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.workloadNamespace == "" {
		return schema.DefaultNamespace
	}
	return c.workloadNamespace
}

// SetWorkloadNamespace overrides the default namespace used for namespaced objects.
func (c *ChamberClient) SetWorkloadNamespace(ns string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	trimmed := strings.TrimSpace(ns)
	if trimmed == "" {
		trimmed = schema.DefaultNamespace
	}
	c.workloadNamespace = trimmed
}

// CloseIdleConnections flushes idle keep-alive sockets across all client-go wrapped transports
// (clientset, kueue, dynamic, discovery, informers) without closing the client permanently,
// for use across port-forward restarts.
func (c *ChamberClient) CloseIdleConnections() {
	if c == nil {
		return
	}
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
	if c == nil || c.clientset == nil {
		return false
	}
	restClient := c.clientset.Discovery().RESTClient()
	if restClient == nil {
		return false
	}
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	ffCtx, cancel := WithFastFailTimeout(ctx, timeout)
	defer cancel()
	res := restClient.Get().AbsPath("/readyz").MaxRetries(0).Do(ffCtx)
	if res.Error() != nil {
		return false
	}
	var code int
	res.StatusCode(&code)
	return code == http.StatusOK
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
