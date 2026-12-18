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
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/proxy"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
	streamhttp "k8s.io/streaming/pkg/httpstream"
	streamspdy "k8s.io/streaming/pkg/httpstream/spdy"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// IsLocalhostPortOpen reports whether localhost:<port> (IPv4 127.0.0.1 or IPv6 ::1)
// currently has a listening or bound socket. It uses both an active TCP connect probe
// (to catch wildcard listeners on 0.0.0.0/::) and a SO_REUSEADDR bind probe (ignoring
// residual TIME_WAIT sockets while detecting EADDRINUSE/EACCES).
func IsLocalhostPortOpen(port int, timeout time.Duration) bool {
	if port <= 0 || port > 65535 {
		return false
	}
	if timeout <= 0 {
		timeout = 250 * time.Millisecond
	}

	portStr := strconv.Itoa(port)
	probes := []struct {
		network string
		addr    string
		ipv6    bool
	}{
		{network: "tcp4", addr: net.JoinHostPort("127.0.0.1", portStr), ipv6: false},
		{network: "tcp6", addr: net.JoinHostPort("::1", portStr), ipv6: true},
	}

	// 1. Active TCP connect catches listeners on 127.0.0.1, 0.0.0.0, ::1, and ::.
	for _, p := range probes {
		conn, err := net.DialTimeout(p.network, p.addr, timeout)
		if err == nil {
			_ = conn.Close()
			return true
		}
	}

	// 2. Bind probe with SO_REUSEADDR (+ IPV6_V6ONLY on Unix) avoids TIME_WAIT false
	// positives while still catching non-listening bound sockets and privileged ports.
	for _, p := range probes {
		lc := listenConfigForPortProbe(p.ipv6)
		ln, err := lc.Listen(context.Background(), p.network, p.addr)
		if err != nil {
			if isBindInUseOrAccessError(err) {
				return true
			}
			continue
		}
		_ = ln.Close()
	}

	return false
}

// WaitLocalhostPortFree waits until localhost:<port> becomes free or wait expires.
func WaitLocalhostPortFree(ctx context.Context, port int, wait time.Duration) bool {
	if wait < 0 {
		wait = 0
	}
	deadline := time.Now().Add(wait)
	for {
		probeTimeout := 200 * time.Millisecond
		if rem := time.Until(deadline); rem > 0 && rem < probeTimeout {
			probeTimeout = rem
		}
		if !IsLocalhostPortOpen(port, probeTimeout) {
			return true
		}
		if !time.Now().Before(deadline) || ctx.Err() != nil {
			return false
		}
		sleepDur := min(100*time.Millisecond, time.Until(deadline))
		if err := schema.SleepContext(ctx, sleepDur); err != nil {
			return false
		}
	}
}

// ResolveServiceTargetPod looks up a Kubernetes Service, finds a backing Pod matching
// its selector (preferring a non-terminating Running+Ready Pod), and maps remotePort
// through the Service's targetPort (numeric or named container port).
func ResolveServiceTargetPod(
	ctx context.Context,
	clientset kubernetes.Interface,
	namespace, serviceName string,
	remotePort int,
) (podName string, podPort int, err error) {
	if clientset == nil {
		return "", 0, errors.New("clientset must not be nil")
	}
	if remotePort <= 0 || remotePort > 65535 {
		return "", 0, fmt.Errorf("invalid remote port %d for service %s/%s", remotePort, namespace, serviceName)
	}
	svc, err := clientset.CoreV1().Services(namespace).Get(ctx, serviceName, metav1.GetOptions{})
	if err != nil {
		return "", 0, fmt.Errorf("get service %s/%s: %w", namespace, serviceName, err)
	}
	if len(svc.Spec.Selector) == 0 {
		return "", 0, fmt.Errorf("service %s/%s has no pod selector", namespace, serviceName)
	}

	selector := labels.Set(svc.Spec.Selector).AsSelector().String()
	podList, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return "", 0, fmt.Errorf("list pods for service %s/%s (selector %q): %w", namespace, serviceName, selector, err)
	}
	pod, err := selectReadyPod(podList.Items)
	if err != nil {
		return "", 0, fmt.Errorf("service %s/%s: %w", namespace, serviceName, err)
	}

	resolvedPort, err := resolveServicePortToPodPort(svc, pod, remotePort)
	if err != nil {
		return "", 0, fmt.Errorf("service %s/%s pod %s: %w", namespace, serviceName, pod.Name, err)
	}
	return pod.Name, resolvedPort, nil
}

func selectReadyPod(pods []corev1.Pod) (*corev1.Pod, error) {
	var readyRunning []corev1.Pod
	var otherRunning []corev1.Pod

	for _, p := range pods {
		if p.DeletionTimestamp != nil {
			continue
		}
		if p.Status.Phase != corev1.PodRunning {
			continue
		}
		if isPodReady(&p) {
			readyRunning = append(readyRunning, p)
		} else {
			otherRunning = append(otherRunning, p)
		}
	}

	pick := func(candidates []corev1.Pod) *corev1.Pod {
		sort.Slice(candidates, func(i, j int) bool {
			ti := candidates[i].CreationTimestamp.Time
			tj := candidates[j].CreationTimestamp.Time
			if !ti.Equal(tj) {
				return ti.Before(tj)
			}
			return candidates[i].Name < candidates[j].Name
		})
		chosen := candidates[0]
		return &chosen
	}

	if len(readyRunning) > 0 {
		return pick(readyRunning), nil
	}
	if len(otherRunning) > 0 {
		return pick(otherRunning), nil
	}
	return nil, errors.New("no running non-terminating pods found")
}

func isPodReady(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func resolveServicePortToPodPort(svc *corev1.Service, pod *corev1.Pod, remotePort int) (int, error) {
	for _, sp := range svc.Spec.Ports {
		if int(sp.Port) != remotePort {
			continue
		}
		switch sp.TargetPort.Type {
		case intstr.Int:
			if sp.TargetPort.IntVal > 0 {
				return int(sp.TargetPort.IntVal), nil
			}
			return remotePort, nil
		case intstr.String:
			if sp.TargetPort.StrVal == "" {
				return remotePort, nil
			}
			return lookupNamedPodPort(pod, sp.TargetPort.StrVal)
		default:
			return remotePort, nil
		}
	}
	return remotePort, nil
}

func lookupNamedPodPort(pod *corev1.Pod, portName string) (int, error) {
	for _, c := range pod.Spec.Containers {
		for _, cp := range c.Ports {
			if cp.Name == portName && cp.ContainerPort > 0 {
				return int(cp.ContainerPort), nil
			}
		}
	}
	for _, ic := range pod.Spec.InitContainers {
		for _, cp := range ic.Ports {
			if cp.Name == portName && cp.ContainerPort > 0 {
				return int(cp.ContainerPort), nil
			}
		}
	}
	return 0, fmt.Errorf("named targetPort %q not found on pod %s", portName, pod.Name)
}

func buildPodSubresourceURL(restCfg *rest.Config, namespace, podName, subresource string, query url.Values) (*url.URL, error) {
	if restCfg == nil || strings.TrimSpace(restCfg.Host) == "" {
		return nil, errors.New("rest.Config host must be non-empty")
	}
	rawHost := strings.TrimSpace(restCfg.Host)
	if !strings.Contains(rawHost, "://") {
		rawHost = "https://" + rawHost
	}
	u, err := url.Parse(rawHost)
	if err != nil {
		return nil, fmt.Errorf("parse rest.Config host %q: %w", restCfg.Host, err)
	}
	basePath := strings.TrimRight(u.Path, "/")
	baseRawPath := strings.TrimRight(u.EscapedPath(), "/")
	u.Path = fmt.Sprintf(
		"%s/api/v1/namespaces/%s/pods/%s/%s",
		basePath,
		namespace,
		podName,
		subresource,
	)
	u.RawPath = fmt.Sprintf(
		"%s/api/v1/namespaces/%s/pods/%s/%s",
		baseRawPath,
		url.PathEscape(namespace),
		url.PathEscape(podName),
		url.PathEscape(subresource),
	)
	if len(query) > 0 {
		u.RawQuery = query.Encode()
	}
	return u, nil
}

// lockedBuffer is a concurrency-safe bounded writer for PortForwarder stdout/stderr.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
	max int
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	origLen := len(p)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.max > 0 && b.buf.Len()+len(p) > b.max {
		excess := b.buf.Len() + len(p) - b.max
		if excess >= b.buf.Len() {
			b.buf.Reset()
		} else {
			b.buf.Next(excess)
		}
		if len(p) > b.max {
			p = p[len(p)-b.max:]
		}
	}
	if _, err := b.buf.Write(p); err != nil {
		return 0, err
	}
	return origLen, nil
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.TrimSpace(b.buf.String())
}

func shouldFallbackToSPDY(err error) bool {
	// client-go's WebSocket round-tripper returns error types from k8s.io/streaming/pkg/httpstream,
	// while legacy callers/dialers may wrap k8s.io/apimachinery/pkg/util/httpstream types.
	return streamhttp.IsUpgradeFailure(err) || streamhttp.IsHTTPSProxyError(err) ||
		httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
}

const (
	defaultPortForwardDialTimeout = 15 * time.Second
	defaultPortForwardCloseWait   = 2 * time.Second
)

type (
	upgradeGuardContextKey struct{}
	upgradeReqContextKey   struct{}
)

// upgradeConnGuard tracks connections dialed during an in-flight HTTP upgrade handshake,
// bounding post-connect reads/writes with deadline and closing them if aborted before HTTP 101.
// Once disarmed (after HTTP 101), subsequent aborts never touch the upgraded connection.
type upgradeConnGuard struct {
	mu       sync.Mutex
	deadline time.Time
	conns    []net.Conn
	aborted  bool
	abortErr error
	disarmed bool
}

func (g *upgradeConnGuard) track(c net.Conn) error {
	if c == nil {
		return nil
	}
	g.mu.Lock()
	if g.aborted {
		err := g.abortErr
		g.mu.Unlock()
		_ = c.Close()
		return err
	}
	if g.disarmed {
		g.mu.Unlock()
		return nil
	}
	if !g.deadline.IsZero() {
		if err := c.SetDeadline(g.deadline); err != nil {
			g.mu.Unlock()
			_ = c.Close()
			return err
		}
	}
	if !slices.Contains(g.conns, c) {
		g.conns = append(g.conns, c)
	}
	g.mu.Unlock()
	return nil
}

func trackUpgradeConn(ctx context.Context, conn net.Conn) error {
	if guard, ok := ctx.Value(upgradeGuardContextKey{}).(*upgradeConnGuard); ok && guard != nil {
		return guard.track(conn)
	}
	return nil
}

func (g *upgradeConnGuard) abort(err error) {
	if err == nil {
		err = context.Canceled
	}
	g.mu.Lock()
	if g.disarmed || g.aborted {
		g.mu.Unlock()
		return
	}
	g.aborted = true
	g.abortErr = err
	conns := g.conns
	g.conns = nil
	g.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (g *upgradeConnGuard) disarm(clearDeadline bool) error {
	g.mu.Lock()
	if g.aborted {
		err := g.abortErr
		g.mu.Unlock()
		return err
	}
	if g.disarmed {
		g.mu.Unlock()
		return nil
	}
	g.disarmed = true
	conns := g.conns
	g.conns = nil
	g.mu.Unlock()
	if clearDeadline {
		var firstErr error
		for _, c := range conns {
			if err := c.SetDeadline(time.Time{}); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if firstErr != nil {
			for _, c := range conns {
				_ = c.Close()
			}
			return firstErr
		}
	}
	return nil
}

type cleanupReadCloser struct {
	io.ReadCloser
	once    sync.Once
	cleanup func()
}

func (c *cleanupReadCloser) Close() error {
	c.once.Do(c.cleanup)
	return c.ReadCloser.Close()
}

// upgradeTimeoutRoundTripper bounds only the HTTP upgrade dial/handshake (including stalled
// post-connect writes/reads before HTTP 101 and any non-101 error body, never the hijacked
// long-lived WebSocket or SPDY stream) and aborts promptly when req.Context() is done or
// stopCh closes. For WebSocket upgrades through an HTTP(S) proxy, client-go's
// websocket.RoundTripper applies the context deadline to CONNECT while firing GotConn only
// after CONNECT returns, so timeout bounds a stalled CONNECT and stopCh/ctx.Done() aborts
// post-CONNECT handshakes promptly.
type upgradeTimeoutRoundTripper struct {
	base    http.RoundTripper
	timeout time.Duration
	stopCh  <-chan struct{}
}

func (u *upgradeTimeoutRoundTripper) isStopped() bool {
	if u.stopCh == nil {
		return false
	}
	select {
	case <-u.stopCh:
		return true
	default:
		return false
	}
}

func (u *upgradeTimeoutRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if u.isStopped() {
		return nil, context.Canceled
	}
	var (
		dCtx   context.Context
		cancel context.CancelFunc
	)
	if u.timeout > 0 {
		dCtx, cancel = context.WithTimeout(req.Context(), u.timeout)
	} else {
		dCtx, cancel = context.WithCancel(req.Context())
	}
	deadline, _ := dCtx.Deadline()
	guard := &upgradeConnGuard{deadline: deadline}
	dCtx = context.WithValue(dCtx, upgradeGuardContextKey{}, guard)
	dCtx = context.WithValue(dCtx, upgradeReqContextKey{}, req)
	// gorilla/websocket reports its dialed net.Conn via httptrace.ClientTrace.GotConn after any
	// proxy CONNECT completes; tracking it lets stopCh/ctx.Done() abort post-CONNECT handshakes
	// without waiting for the deadline (while the context deadline itself bounds CONNECT).
	dCtx = httptrace.WithClientTrace(dCtx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			_ = guard.track(info.Conn)
		},
	})
	go func() {
		if u.stopCh == nil {
			<-dCtx.Done()
			guard.abort(context.Cause(dCtx))
			return
		}
		select {
		case <-u.stopCh:
			guard.abort(context.Canceled)
			cancel()
		case <-dCtx.Done():
			guard.abort(context.Cause(dCtx))
		}
	}()

	resp, err := u.base.RoundTrip(req.Clone(dCtx))
	if err != nil {
		abortErr := guard.disarm(false)
		ctxErr := context.Cause(dCtx)
		cancel()
		if abortErr != nil {
			return nil, abortErr
		}
		if u.isStopped() {
			return nil, context.Canceled
		}
		if errors.Is(ctxErr, context.DeadlineExceeded) && !errors.Is(err, context.DeadlineExceeded) {
			return nil, fmt.Errorf("%w: %v", context.DeadlineExceeded, err)
		}
		return nil, err
	}
	if resp != nil && resp.StatusCode == http.StatusSwitchingProtocols {
		// Disarm and clear deadlines strictly before canceling dCtx so the watcher goroutine
		// cannot close the upgraded connection once HTTP 101 has completed.
		if abortErr := guard.disarm(true); abortErr != nil {
			if resp.Body != nil {
				_ = resp.Body.Close()
			}
			cancel()
			return nil, abortErr
		}
		cancel()
		return resp, nil
	}
	// Keep the guard armed while the caller reads a non-101 error body (e.g. spdy.NewConnection).
	if resp != nil && resp.Body != nil && resp.Body != http.NoBody {
		resp.Body = &cleanupReadCloser{
			ReadCloser: resp.Body,
			cleanup: func() {
				_ = guard.disarm(false)
				cancel()
			},
		}
		return resp, nil
	}
	_ = guard.disarm(false)
	cancel()
	return resp, nil
}

func (u *upgradeTimeoutRoundTripper) WrappedRoundTripper() http.RoundTripper {
	return u.base
}

func dialHTTPProxyTunnel(
	ctx context.Context,
	dial func(ctx context.Context, network, addr string) (net.Conn, error),
	proxyURL *url.URL,
	tlsConfig *tls.Config,
	targetAddr string,
) (net.Conn, error) {
	// Match upstream streamspdy: only explicit "http" uses plaintext/port 80;
	// "https" and schemeless proxy URLs default to TLS/port 443.
	useTLS := !strings.EqualFold(proxyURL.Scheme, "http")
	proxyHost := proxyURL.Hostname()
	proxyPort := proxyURL.Port()
	if proxyPort == "" {
		if useTLS {
			proxyPort = "443"
		} else {
			proxyPort = "80"
		}
	}
	conn, err := dial(ctx, "tcp", net.JoinHostPort(proxyHost, proxyPort))
	if err != nil {
		return nil, err
	}
	if useTLS {
		var pTLS *tls.Config
		if tlsConfig != nil {
			pTLS = tlsConfig.Clone()
		} else {
			pTLS = &tls.Config{}
		}
		pTLS.ServerName = proxyHost
		pTLS.NextProtos = []string{"http/1.1"}
		tConn := tls.Client(conn, pTLS)
		if err := tConn.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			return nil, err
		}
		conn = tConn
	}
	hdr := make(http.Header)
	if proxyURL.User != nil {
		pass, _ := proxyURL.User.Password()
		cred := base64.StdEncoding.EncodeToString([]byte(proxyURL.User.Username() + ":" + pass))
		hdr.Set("Proxy-Authorization", "Basic "+cred)
	}
	connectReq := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Opaque: targetAddr},
		Host:   targetAddr,
		Header: hdr,
	}
	if err := connectReq.Write(conn); err != nil {
		_ = conn.Close()
		return nil, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, connectReq)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	br.Reset(bytes.NewReader(nil))
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_ = conn.Close()
		return nil, fmt.Errorf("CONNECT request to %s returned response: %s", proxyURL.Redacted(), resp.Status)
	}
	return conn, nil
}

type contextDialerFunc func(ctx context.Context, network, addr string) (net.Conn, error)

func (f contextDialerFunc) Dial(network, addr string) (net.Conn, error) {
	return f(context.Background(), network, addr)
}

func (f contextDialerFunc) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return f(ctx, network, addr)
}

func dialThroughProxy(
	ctx context.Context,
	trackedDial func(ctx context.Context, network, addr string) (net.Conn, error),
	proxyURL *url.URL,
	tlsConfig *tls.Config,
	network, addr string,
) (net.Conn, error) {
	switch strings.ToLower(proxyURL.Scheme) {
	case "", "http", "https":
		return dialHTTPProxyTunnel(ctx, trackedDial, proxyURL, tlsConfig, addr)
	case "socks5":
		u := *proxyURL
		u.Scheme = "socks5"
		d, err := proxy.FromURL(&u, contextDialerFunc(trackedDial))
		if err != nil {
			return nil, err
		}
		cd, ok := d.(proxy.ContextDialer)
		if !ok {
			return nil, errors.New("SOCKS5 dialer must implement proxy.ContextDialer")
		}
		conn, err := cd.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		// x/net/proxy clears the conn deadline when the SOCKS5 handshake returns; re-arm it.
		if err := trackUpgradeConn(ctx, conn); err != nil {
			return nil, err
		}
		return conn, nil
	default:
		return nil, fmt.Errorf("proxy URL scheme not supported: %s", proxyURL.Scheme)
	}
}

func newTrackedSPDYRoundTripperFor(cfg *rest.Config, dialTimeout time.Duration) (http.RoundTripper, spdy.Upgrader, error) {
	tlsConfig, err := rest.TLSConfigFor(cfg)
	if err != nil {
		return nil, nil, err
	}
	// streamspdy's UpgradeTransport path substitutes InsecureSkipVerify when TLSClientConfig is nil;
	// pass an empty non-nil tls.Config so default TLS certificate verification remains enabled.
	transportTLS := tlsConfig
	if transportTLS == nil {
		transportTLS = &tls.Config{}
	}
	proxyFn := cfg.Proxy
	if proxyFn == nil {
		proxyFn = utilnet.NewProxierWithNoProxyCIDR(http.ProxyFromEnvironment)
	}
	baseDial := cfg.Dial
	if baseDial == nil {
		d := &net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}
		baseDial = d.DialContext
	}
	trackedDial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, dErr := baseDial(ctx, network, addr)
		if dErr != nil {
			return nil, dErr
		}
		if tErr := trackUpgradeConn(ctx, conn); tErr != nil {
			return nil, tErr
		}
		return conn, nil
	}
	upgradeTransport := &http.Transport{
		TLSClientConfig: transportTLS,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			proxyReq, ok := ctx.Value(upgradeReqContextKey{}).(*http.Request)
			if !ok || proxyReq == nil {
				proxyReq = &http.Request{URL: &url.URL{Scheme: "https", Host: addr}}
			}
			proxyURL, pErr := proxyFn(proxyReq)
			if pErr != nil {
				return nil, pErr
			}
			if proxyURL != nil {
				return dialThroughProxy(ctx, trackedDial, proxyURL, tlsConfig, network, addr)
			}
			return trackedDial(ctx, network, addr)
		},
	}
	spdyRT, err := streamspdy.NewRoundTripperWithConfig(streamspdy.RoundTripperConfig{
		PingPeriod:       5 * time.Second,
		UpgradeTransport: upgradeTransport,
	})
	if err != nil {
		return nil, nil, err
	}
	wrapper, err := rest.HTTPWrappersForConfig(cfg, spdyRT)
	if err != nil {
		return nil, nil, err
	}
	return wrapper, spdy.NewUpgraderForStreaming(spdyRT), nil
}

func prepareUpgradeConfig(restCfg *rest.Config, stopCh <-chan struct{}) (*rest.Config, time.Duration, error) {
	if restCfg == nil {
		return nil, 0, errors.New("rest.Config must not be nil")
	}
	cfgCopy := rest.CopyConfig(restCfg)
	dialTimeout := cfgCopy.Timeout
	if dialTimeout <= 0 {
		dialTimeout = defaultPortForwardDialTimeout
		cfgCopy.Timeout = dialTimeout
	}
	// Wrap both WebSocket and SPDY round trippers so pre-101 upgrade handshakes share one
	// bounded timeout and abort promptly on stopCh/ctx.Done() (client-go's websocket.RoundTripper
	// relies on the context deadline during proxy CONNECT because GotConn fires after CONNECT;
	// SPDY tracks the socket directly inside UpgradeTransport.DialContext, including proxy dials).
	prevWrap := cfgCopy.WrapTransport
	cfgCopy.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		if prevWrap != nil {
			rt = prevWrap(rt)
		}
		return &upgradeTimeoutRoundTripper{base: rt, timeout: dialTimeout, stopCh: stopCh}
	}
	return cfgCopy, dialTimeout, nil
}

func newPortForwardDialer(restCfg *rest.Config, reqURL *url.URL) (httpstream.Dialer, error) {
	return newPortForwardDialerWithStop(restCfg, reqURL, nil)
}

func newPortForwardDialerWithStop(restCfg *rest.Config, reqURL *url.URL, stopCh <-chan struct{}) (httpstream.Dialer, error) {
	cfgCopy, dialTimeout, err := prepareUpgradeConfig(restCfg, stopCh)
	if err != nil {
		return nil, err
	}
	transport, upgrader, err := newTrackedSPDYRoundTripperFor(cfgCopy, dialTimeout)
	if err != nil {
		return nil, fmt.Errorf("create SPDY round tripper: %w", err)
	}
	// upgradeTimeoutRoundTripper is the single timeout mechanism for the SPDY upgrade handshake.
	spdyDialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, reqURL)
	wsDialer, wsErr := portforward.NewSPDYOverWebsocketDialer(reqURL, cfgCopy)
	if wsErr != nil {
		return spdyDialer, nil
	}
	return portforward.NewFallbackDialer(wsDialer, spdyDialer, shouldFallbackToSPDY), nil
}

// stopClosingDialer closes each established httpstream.Connection as soon as stopCh closes,
// without racing on PortForwarder's unlocked listeners slice.
type stopClosingDialer struct {
	base   httpstream.Dialer
	stopCh <-chan struct{}
}

func (d *stopClosingDialer) Dial(protocols ...string) (httpstream.Connection, string, error) {
	conn, proto, err := d.base.Dial(protocols...)
	if err != nil || conn == nil || d.stopCh == nil {
		return conn, proto, err
	}
	select {
	case <-d.stopCh:
		_ = conn.Close()
		return nil, "", context.Canceled
	default:
	}
	go func() {
		select {
		case <-d.stopCh:
			_ = conn.Close()
		case <-conn.CloseChan():
		}
	}()
	return conn, proto, nil
}

type onceClosePortForwarder struct {
	*portforward.PortForwarder
	started bool
}

func (f *onceClosePortForwarder) ForwardPorts() error {
	f.started = true
	return f.PortForwarder.ForwardPorts()
}

func (f *onceClosePortForwarder) Close() {
	if !f.started {
		f.PortForwarder.Close()
	}
}

type portForwardRunner interface {
	ForwardPorts() error
	GetPorts() ([]portforward.ForwardedPort, error)
	Close()
}

type portForwarderFactory func(
	restCfg *rest.Config,
	reqURL *url.URL,
	portMapping string,
	stopCh, readyCh chan struct{},
	outBuf, errBuf io.Writer,
) (portForwardRunner, error)

func defaultPortForwarderFactory(
	restCfg *rest.Config,
	reqURL *url.URL,
	portMapping string,
	stopCh, readyCh chan struct{},
	outBuf, errBuf io.Writer,
) (portForwardRunner, error) {
	dialer, err := newPortForwardDialerWithStop(restCfg, reqURL, stopCh)
	if err != nil {
		return nil, err
	}
	dialer = &stopClosingDialer{base: dialer, stopCh: stopCh}
	fw, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"}, []string{portMapping}, stopCh, readyCh, outBuf, errBuf)
	if err != nil {
		return nil, err
	}
	return &onceClosePortForwarder{PortForwarder: fw}, nil
}

// ServicePortForward manages a single-use in-process Kubernetes Service port-forward
// (WebSocket with SPDY fallback) bound exclusively on 127.0.0.1 with zero subprocesses.
type ServicePortForward struct {
	mu           sync.RWMutex
	started      bool
	running      bool
	closed       bool
	localPort    int
	stopCh       chan struct{}
	readyCh      chan struct{}
	doneCh       chan struct{}
	stopOnce     sync.Once
	readyOnce    sync.Once
	doneOnce     sync.Once
	fw           portForwardRunner
	err          error
	newForwarder portForwarderFactory
	closeWait    time.Duration
}

// NewServicePortForward allocates an unstarted single-use ServicePortForward instance.
func NewServicePortForward() *ServicePortForward {
	return &ServicePortForward{
		stopCh:  make(chan struct{}),
		readyCh: make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
}

func (p *ServicePortForward) ensureChannelsLocked() {
	if p.stopCh == nil {
		p.stopCh = make(chan struct{})
	}
	if p.readyCh == nil {
		p.readyCh = make(chan struct{})
	}
	if p.doneCh == nil {
		p.doneCh = make(chan struct{})
	}
}

func (p *ServicePortForward) closeStop(stopCh chan struct{}) {
	p.stopOnce.Do(func() {
		close(stopCh)
	})
}

func (p *ServicePortForward) closeReady(readyCh chan struct{}) {
	p.readyOnce.Do(func() {
		close(readyCh)
	})
}

func (p *ServicePortForward) closeDone(doneCh chan struct{}) {
	p.doneOnce.Do(func() {
		close(doneCh)
	})
}

// StartServicePortForward creates and starts an in-process Service port-forward.
func StartServicePortForward(
	ctx context.Context,
	clientset kubernetes.Interface,
	restCfg *rest.Config,
	namespace, serviceName string,
	localPort, remotePort int,
) (*ServicePortForward, error) {
	pf := NewServicePortForward()
	if err := pf.Start(ctx, clientset, restCfg, namespace, serviceName, localPort, remotePort); err != nil {
		return nil, err
	}
	return pf, nil
}

// Start resolves the Service to a ready backing Pod, checks local port availability
// when localPort > 0, binds 127.0.0.1:<localPort> (or an OS-assigned ephemeral port
// when localPort == 0), and runs WebSocket/SPDY port-forwarding in a background goroutine.
// ServicePortForward is single-use; every error exit closes Ready() and Done().
func (p *ServicePortForward) Start(
	ctx context.Context,
	clientset kubernetes.Interface,
	restCfg *rest.Config,
	namespace, serviceName string,
	localPort, remotePort int,
) error {
	p.mu.Lock()
	p.ensureChannelsLocked()
	if p.started {
		p.mu.Unlock()
		return errors.New("ServicePortForward is already started")
	}
	if p.closed {
		p.mu.Unlock()
		return errors.New("ServicePortForward is already closed")
	}
	p.started = true
	stopCh := p.stopCh
	readyCh := p.readyCh
	doneCh := p.doneCh
	factory := p.newForwarder
	p.mu.Unlock()

	if factory == nil {
		factory = defaultPortForwarderFactory
	}

	failBeforeRun := func(err error) error {
		p.mu.Lock()
		if p.err == nil {
			p.err = err
		}
		p.mu.Unlock()
		p.closeStop(stopCh)
		p.closeReady(readyCh)
		p.closeDone(doneCh)
		return err
	}

	if localPort < 0 || localPort > 65535 {
		return failBeforeRun(fmt.Errorf("invalid local port %d", localPort))
	}
	if localPort > 0 && IsLocalhostPortOpen(localPort, 250*time.Millisecond) {
		return failBeforeRun(fmt.Errorf(
			"local port 127.0.0.1:%d is already in use; refusing to adopt an unverified listener for service %s/%s",
			localPort, namespace, serviceName,
		))
	}

	podName, podPort, err := ResolveServiceTargetPod(ctx, clientset, namespace, serviceName, remotePort)
	if err != nil {
		return failBeforeRun(err)
	}

	reqURL, err := buildPodSubresourceURL(restCfg, namespace, podName, "portforward", nil)
	if err != nil {
		return failBeforeRun(err)
	}

	fwReadyCh := make(chan struct{})
	outBuf := &lockedBuffer{max: 8192}
	errBuf := &lockedBuffer{max: 8192}
	portMapping := fmt.Sprintf("%d:%d", localPort, podPort)

	fw, err := factory(restCfg, reqURL, portMapping, stopCh, fwReadyCh, outBuf, errBuf)
	if err != nil {
		return failBeforeRun(fmt.Errorf("create port-forwarder for %s/%s (%s): %w", namespace, serviceName, portMapping, err))
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		fw.Close()
		return failBeforeRun(errors.New("ServicePortForward was closed before start completed"))
	}
	p.fw = fw
	p.running = true
	p.mu.Unlock()

	errCh := make(chan error, 1)
	go func() {
		defer p.closeDone(doneCh)
		defer fw.Close()
		runErr := fw.ForwardPorts()
		p.mu.Lock()
		if p.err == nil {
			p.err = runErr
		}
		p.mu.Unlock()
		errCh <- runErr
	}()

	failAfterRun := func(err error) error {
		p.mu.Lock()
		if p.err == nil {
			p.err = err
		}
		p.mu.Unlock()
		p.closeReady(readyCh)
		p.Close()
		return err
	}

	select {
	case <-fwReadyCh:
		forwarded, portErr := fw.GetPorts()
		if portErr != nil {
			return failAfterRun(fmt.Errorf("read bound port for %s/%s: %w", namespace, serviceName, portErr))
		}
		if len(forwarded) == 0 {
			return failAfterRun(fmt.Errorf("read bound port for %s/%s: port-forwarder returned no bound ports", namespace, serviceName))
		}
		boundPort := int(forwarded[0].Local)
		if localPort > 0 && boundPort != localPort {
			return failAfterRun(fmt.Errorf("expected port-forward on 127.0.0.1:%d, got %d", localPort, boundPort))
		}
		p.mu.Lock()
		p.localPort = boundPort
		p.mu.Unlock()
		p.closeReady(readyCh)
		return nil

	case runErr := <-errCh:
		detail := errBuf.String()
		if detail != "" {
			return failAfterRun(fmt.Errorf("port-forward to %s/%s (pod %s:%d) failed: %w: %s", namespace, serviceName, podName, podPort, runErr, detail))
		}
		return failAfterRun(fmt.Errorf("port-forward to %s/%s (pod %s:%d) failed: %w", namespace, serviceName, podName, podPort, runErr))

	case <-ctx.Done():
		return failAfterRun(fmt.Errorf("port-forward to %s/%s timed out or cancelled: %w", namespace, serviceName, ctx.Err()))
	}
}

// LocalPort returns the actual bound local TCP port on 127.0.0.1 (including OS-assigned ephemeral ports).
func (p *ServicePortForward) LocalPort() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.localPort
}

// Ready returns a channel that is closed once the local port is bound and forwarding is active
// (or when Start exits with an error or Close is called).
func (p *ServicePortForward) Ready() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ensureChannelsLocked()
	return p.readyCh
}

// Done returns a channel that is closed when the forwarding goroutine exits
// (or immediately when an unstarted instance is closed). Always returns the same channel.
func (p *ServicePortForward) Done() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ensureChannelsLocked()
	return p.doneCh
}

// Err returns the terminal error from Start or ForwardPorts, if any.
func (p *ServicePortForward) Err() error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.err
}

// Close cleanly terminates the in-process port-forward and waits briefly for socket teardown.
// Calling Close on an unstarted instance returns immediately without blocking.
func (p *ServicePortForward) Close() {
	p.mu.Lock()
	p.ensureChannelsLocked()
	p.closed = true
	wasRunning := p.running
	stopCh := p.stopCh
	readyCh := p.readyCh
	doneCh := p.doneCh
	fw := p.fw
	wait := p.closeWait
	p.mu.Unlock()

	p.closeStop(stopCh)
	if !wasRunning {
		p.closeReady(readyCh)
		p.closeDone(doneCh)
		if fw != nil {
			fw.Close()
		}
		return
	}

	if wait <= 0 {
		wait = defaultPortForwardCloseWait
	}
	// Do not call fw.Close() here if ForwardPorts is still running; it runs via defer on the
	// ForwardPorts goroutine so it cannot race on PortForwarder's unlocked listeners slice.
	timer := time.NewTimer(wait)
	select {
	case <-doneCh:
	case <-timer.C:
	}
	timer.Stop()
}
