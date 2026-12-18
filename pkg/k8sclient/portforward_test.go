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
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/tools/remotecommand"
	streamhttp "k8s.io/streaming/pkg/httpstream"
)

type fakePortForwarder struct {
	stopCh  chan struct{}
	readyCh chan struct{}
	errBuf  io.Writer

	ports        []portforward.ForwardedPort
	portsErr     error
	forwardErr   error
	blockOnStart bool
	stderrMsg    string
	closeCalled  chan struct{}
	closeOnce    sync.Once
}

func (f *fakePortForwarder) ForwardPorts() error {
	if f.stderrMsg != "" && f.errBuf != nil {
		_, _ = io.WriteString(f.errBuf, f.stderrMsg)
	}
	if f.forwardErr != nil {
		return f.forwardErr
	}
	if f.blockOnStart {
		<-f.stopCh
		return nil
	}
	close(f.readyCh)
	<-f.stopCh
	return nil
}

func (f *fakePortForwarder) GetPorts() ([]portforward.ForwardedPort, error) {
	return f.ports, f.portsErr
}

func (f *fakePortForwarder) Close() {
	f.closeOnce.Do(func() {
		if f.closeCalled != nil {
			close(f.closeCalled)
		}
	})
}

func newFakeServiceClientset() *fake.Clientset {
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "kwok-api", Namespace: "ch1"},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "api"},
			Ports:    []corev1.ServicePort{{Port: 443, TargetPort: intstr.FromInt(6443)}},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "api-0", Namespace: "ch1", Labels: map[string]string{"app": "api"}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	return fake.NewSimpleClientset(svc, pod)
}

func TestServicePortForwardCloseUnstartedIsImmediateAndIdempotent(t *testing.T) {
	pf := NewServicePortForward()
	readyCh := pf.Ready()
	doneCh := pf.Done()

	start := time.Now()
	pf.Close()
	elapsed := time.Since(start)
	if elapsed > 200*time.Millisecond {
		t.Fatalf("Close() on unstarted ServicePortForward took %v, expected immediate return", elapsed)
	}

	select {
	case <-readyCh:
	default:
		t.Fatal("expected Ready() to be closed after Close()")
	}
	select {
	case <-doneCh:
	default:
		t.Fatal("expected Done() to be closed after Close()")
	}

	// Double Close() must also be immediate and panic-free.
	start = time.Now()
	pf.Close()
	if time.Since(start) > 200*time.Millisecond {
		t.Fatal("second Close() blocked unexpectedly")
	}

	// Starting a closed instance must fail cleanly.
	err := pf.Start(context.Background(), newFakeServiceClientset(), &rest.Config{Host: "https://127.0.0.1:6443"}, "ch1", "kwok-api", 0, 443)
	if err == nil || !strings.Contains(err.Error(), "already closed") {
		t.Fatalf("expected already-closed error, got: %v", err)
	}
}

func TestServicePortForwardLifecycleSuccessAndChannelIdentity(t *testing.T) {
	pf := NewServicePortForward()
	readyBefore := pf.Ready()
	doneBefore := pf.Done()

	pf.newForwarder = func(_ *rest.Config, _ *url.URL, portMapping string, stopCh, readyCh chan struct{}, _, errBuf io.Writer) (portForwardRunner, error) {
		if portMapping != "0:6443" {
			return nil, fmt.Errorf("unexpected portMapping %q", portMapping)
		}
		return &fakePortForwarder{
			stopCh:  stopCh,
			readyCh: readyCh,
			errBuf:  errBuf,
			ports:   []portforward.ForwardedPort{{Local: 41234, Remote: 6443}},
		}, nil
	}

	if err := pf.Start(context.Background(), newFakeServiceClientset(), &rest.Config{Host: "https://127.0.0.1:6443"}, "ch1", "kwok-api", 0, 443); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if pf.Ready() != readyBefore {
		t.Fatal("Ready() returned a different channel after Start()")
	}
	if pf.Done() != doneBefore {
		t.Fatal("Done() returned a different channel after Start()")
	}
	if pf.LocalPort() != 41234 {
		t.Fatalf("LocalPort() = %d, want 41234", pf.LocalPort())
	}
	select {
	case <-readyBefore:
	default:
		t.Fatal("Ready() was not closed after Start() succeeded")
	}
	select {
	case <-doneBefore:
		t.Fatal("Done() closed prematurely while running")
	default:
	}

	// Single-use: second Start must be rejected.
	if err := pf.Start(context.Background(), newFakeServiceClientset(), &rest.Config{Host: "https://127.0.0.1:6443"}, "ch1", "kwok-api", 0, 443); err == nil {
		t.Fatal("expected error on second Start()")
	}

	pf.Close()
	select {
	case <-doneBefore:
	case <-time.After(time.Second):
		t.Fatal("Done() did not close after Close()")
	}
	if pf.Err() != nil {
		t.Fatalf("unexpected Err() after clean Close(): %v", pf.Err())
	}
}

func TestServicePortForwardFailedStartPathsCloseReadyAndDone(t *testing.T) {
	cases := []struct {
		name      string
		localPort int
		ctxFn     func() (context.Context, context.CancelFunc)
		factory   portForwarderFactory
		wantSub   string
	}{
		{
			name:      "invalid local port",
			localPort: -1,
			wantSub:   "invalid local port",
		},
		{
			name:      "factory error",
			localPort: 0,
			factory: func(_ *rest.Config, _ *url.URL, _ string, _, _ chan struct{}, _, _ io.Writer) (portForwardRunner, error) {
				return nil, errors.New("dialer init boom")
			},
			wantSub: "dialer init boom",
		},
		{
			name:      "ForwardPorts error with stderr",
			localPort: 0,
			factory: func(_ *rest.Config, _ *url.URL, _ string, stopCh, readyCh chan struct{}, _, errBuf io.Writer) (portForwardRunner, error) {
				return &fakePortForwarder{
					stopCh:     stopCh,
					readyCh:    readyCh,
					errBuf:     errBuf,
					forwardErr: errors.New("spdy reset"),
					stderrMsg:  "connection lost",
				}, nil
			},
			wantSub: "connection lost",
		},
		{
			name:      "GetPorts error",
			localPort: 0,
			factory: func(_ *rest.Config, _ *url.URL, _ string, stopCh, readyCh chan struct{}, _, errBuf io.Writer) (portForwardRunner, error) {
				return &fakePortForwarder{
					stopCh:   stopCh,
					readyCh:  readyCh,
					errBuf:   errBuf,
					portsErr: errors.New("no ports"),
				}, nil
			},
			wantSub: "read bound port",
		},
		{
			name:      "bound port mismatch",
			localPort: 59123,
			factory: func(_ *rest.Config, _ *url.URL, _ string, stopCh, readyCh chan struct{}, _, errBuf io.Writer) (portForwardRunner, error) {
				return &fakePortForwarder{
					stopCh:  stopCh,
					readyCh: readyCh,
					errBuf:  errBuf,
					ports:   []portforward.ForwardedPort{{Local: 59124, Remote: 6443}},
				}, nil
			},
			wantSub: "expected port-forward on 127.0.0.1:59123, got 59124",
		},
		{
			name:      "context timeout waiting for ready",
			localPort: 0,
			ctxFn: func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), 20*time.Millisecond)
			},
			factory: func(_ *rest.Config, _ *url.URL, _ string, stopCh, readyCh chan struct{}, _, errBuf io.Writer) (portForwardRunner, error) {
				return &fakePortForwarder{
					stopCh:       stopCh,
					readyCh:      readyCh,
					errBuf:       errBuf,
					blockOnStart: true,
				}, nil
			},
			wantSub: "timed out or cancelled",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pf := NewServicePortForward()
			pf.newForwarder = tc.factory
			readyCh := pf.Ready()
			doneCh := pf.Done()

			ctx := context.Background()
			if tc.ctxFn != nil {
				var cancel context.CancelFunc
				ctx, cancel = tc.ctxFn()
				defer cancel()
			}

			err := pf.Start(ctx, newFakeServiceClientset(), &rest.Config{Host: "https://127.0.0.1:6443"}, "ch1", "kwok-api", tc.localPort, 443)
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("Start err = %v, want substring %q", err, tc.wantSub)
			}
			select {
			case <-readyCh:
			default:
				t.Fatal("Ready() must be closed after failed Start()")
			}
			select {
			case <-doneCh:
			case <-time.After(time.Second):
				t.Fatal("Done() must be closed after failed Start()")
			}
			if pf.Err() == nil {
				t.Fatal("expected non-nil Err() after failed Start()")
			}
			// Subsequent Close must be immediate.
			start := time.Now()
			pf.Close()
			if time.Since(start) > 200*time.Millisecond {
				t.Fatal("Close() after failed Start() blocked")
			}
		})
	}
}

func TestServicePortForwardConcurrentStartAndCloseRaceFree(t *testing.T) {
	for range 10 {
		pf := NewServicePortForward()
		pf.newForwarder = func(_ *rest.Config, _ *url.URL, _ string, stopCh, readyCh chan struct{}, _, errBuf io.Writer) (portForwardRunner, error) {
			return &fakePortForwarder{
				stopCh:  stopCh,
				readyCh: readyCh,
				errBuf:  errBuf,
				ports:   []portforward.ForwardedPort{{Local: 45555, Remote: 6443}},
			}, nil
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = pf.Start(context.Background(), newFakeServiceClientset(), &rest.Config{Host: "https://127.0.0.1:6443"}, "ch1", "kwok-api", 0, 443)
		}()
		go func() {
			defer wg.Done()
			pf.Close()
		}()
		wg.Wait()
		pf.Close()
	}
}

func TestLockedBufferTruncationAndBuildPodSubresourceURL(t *testing.T) {
	buf := &lockedBuffer{max: 8}
	_, _ = buf.Write([]byte("12345"))
	_, _ = buf.Write([]byte("67890"))
	if got := buf.String(); got != "34567890" {
		t.Fatalf("lockedBuffer sliding window = %q, want 34567890", got)
	}
	n, err := buf.Write([]byte("abcdefghijklmnop"))
	if err != nil || n != 16 {
		t.Fatalf("lockedBuffer oversized Write = (%d, %v), want (16, nil)", n, err)
	}
	if got := buf.String(); got != "ijklmnop" {
		t.Fatalf("lockedBuffer oversized write = %q, want ijklmnop", got)
	}

	u, err := buildPodSubresourceURL(
		&rest.Config{Host: "https://api.example.com:6443/prefix/"},
		"ns/1",
		"pod?a",
		"exec",
		url.Values{"container": []string{"main"}},
	)
	if err != nil {
		t.Fatalf("buildPodSubresourceURL: %v", err)
	}
	if u.EscapedPath() != "/prefix/api/v1/namespaces/ns%2F1/pods/pod%3Fa/exec" || u.RawQuery != "container=main" {
		t.Fatalf("unexpected subresource URL: %s", u.String())
	}
	if _, err := buildPodSubresourceURL(nil, "ns", "pod", "exec", nil); err == nil {
		t.Fatal("expected error for nil rest.Config")
	}

	// WebSocket+SPDY fallback helpers construct cleanly and recognize UpgradeFailureError.
	cfg := &rest.Config{Host: "https://127.0.0.1:6443"}
	if _, err := newPortForwardDialer(cfg, u); err != nil {
		t.Fatalf("newPortForwardDialer: %v", err)
	}
	if _, err := newRemoteCommandExecutor(cfg, u); err != nil {
		t.Fatalf("newRemoteCommandExecutor: %v", err)
	}
	if !shouldFallbackToSPDY(&streamhttp.UpgradeFailureError{Cause: errors.New("403")}) {
		t.Fatal("expected shouldFallbackToSPDY to return true for k8s.io/streaming UpgradeFailureError")
	}
	if !shouldFallbackToSPDY(&httpstream.UpgradeFailureError{Cause: errors.New("403")}) {
		t.Fatal("expected shouldFallbackToSPDY to return true for apimachinery UpgradeFailureError")
	}
	if shouldFallbackToSPDY(errors.New("unrelated")) {
		t.Fatal("expected shouldFallbackToSPDY to return false for unrelated error")
	}

	// Real HTTP server rejecting WebSocket upgrades must trigger SPDY fallback for both
	// newPortForwardDialer and newRemoteCommandExecutor (client-go emits streaming httpstream errors).
	var (
		reqMu     sync.Mutex
		reqProtos []string
	)
	wsRejectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqMu.Lock()
		reqProtos = append(reqProtos, r.Method+":"+r.Header.Get("Upgrade"))
		reqMu.Unlock()
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			http.Error(w, "websocket upgrade disabled", http.StatusForbidden)
			return
		}
		http.Error(w, "spdy reached", http.StatusTeapot)
	}))
	defer wsRejectSrv.Close()
	wsRejectCfg := &rest.Config{Host: wsRejectSrv.URL, Timeout: 2 * time.Second}
	pfURL, err := url.Parse(wsRejectSrv.URL + "/api/v1/namespaces/ch/pods/p/portforward")
	if err != nil {
		t.Fatal(err)
	}
	fbDialer, err := newPortForwardDialer(wsRejectCfg, pfURL)
	if err != nil {
		t.Fatalf("newPortForwardDialer(wsReject): %v", err)
	}
	if conn, _, dErr := fbDialer.Dial("portforward.k8s.io"); dErr == nil {
		_ = conn.Close()
		t.Fatal("expected port-forward fallback dial to return error from rejected SPDY endpoint")
	}
	reqMu.Lock()
	gotPF := append([]string(nil), reqProtos...)
	reqProtos = nil
	reqMu.Unlock()
	if len(gotPF) != 2 || !strings.EqualFold(gotPF[0], "GET:websocket") || !strings.HasPrefix(strings.ToUpper(gotPF[1]), "POST:SPDY/") {
		t.Fatalf("port-forward WebSocket rejection did not fall back to SPDY: saw requests %v", gotPF)
	}

	execURL, err := url.Parse(wsRejectSrv.URL + "/api/v1/namespaces/ch/pods/p/exec?command=true&stdout=true")
	if err != nil {
		t.Fatal(err)
	}
	fbExec, err := newRemoteCommandExecutor(wsRejectCfg, execURL)
	if err != nil {
		t.Fatalf("newRemoteCommandExecutor(wsReject): %v", err)
	}
	if sErr := fbExec.StreamWithContext(context.Background(), remotecommand.StreamOptions{Stdout: io.Discard}); sErr == nil {
		t.Fatal("expected exec fallback stream to return error from rejected SPDY endpoint")
	}
	reqMu.Lock()
	gotExec := append([]string(nil), reqProtos...)
	reqMu.Unlock()
	if len(gotExec) != 2 || !strings.EqualFold(gotExec[0], "GET:websocket") || !strings.HasPrefix(strings.ToUpper(gotExec[1]), "POST:SPDY/") {
		t.Fatalf("exec WebSocket rejection did not fall back to SPDY: saw requests %v", gotExec)
	}

	// Hanging HTTP upgrade handshake must be bounded by restCfg.Timeout without hanging indefinitely.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			t.Cleanup(func() { _ = c.Close() })
		}
	}()
	hangURL, err := url.Parse("http://" + ln.Addr().String() + "/api/v1/namespaces/ch/pods/p/portforward")
	if err != nil {
		t.Fatal(err)
	}
	dialer, err := newPortForwardDialer(&rest.Config{Host: "http://" + ln.Addr().String(), Timeout: 120 * time.Millisecond}, hangURL)
	if err != nil {
		t.Fatalf("newPortForwardDialer(timeout): %v", err)
	}
	dialStart := time.Now()
	if conn, _, dErr := dialer.Dial("portforward.k8s.io"); dErr == nil {
		_ = conn.Close()
		t.Fatal("expected hanging port-forward upgrade to time out")
	} else if elapsed := time.Since(dialStart); elapsed > 2*time.Second {
		t.Fatalf("hanging port-forward upgrade took %v, want bounded near 120ms (err=%v)", elapsed, dErr)
	}
}

type deadlineRecordingConn struct {
	net.Conn
	mu        sync.Mutex
	deadlines []time.Time
	closed    bool
}

func (c *deadlineRecordingConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadlines = append(c.deadlines, t)
	c.mu.Unlock()
	return c.Conn.SetDeadline(t)
}

func (c *deadlineRecordingConn) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return c.Conn.Close()
}

func TestPass8PortForwardUpgradeHandshakeBoundsAndStopCh(t *testing.T) {
	readUpgradeHeader := func(c net.Conn) string {
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		req, err := http.ReadRequest(bufio.NewReader(c))
		_ = c.SetReadDeadline(time.Time{})
		if err != nil {
			return ""
		}
		return req.Header.Get("Upgrade")
	}

	// 1. WebSocket 403 -> SPDY fallback connects and stalls before HTTP 101: must time out near 120ms.
	t.Run("spdy_fallback_stalled_before_101_times_out", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		spdySeen := make(chan struct{})
		var spdyOnce sync.Once
		go func() {
			for {
				c, aErr := ln.Accept()
				if aErr != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					upg := readUpgradeHeader(conn)
					if strings.EqualFold(upg, "websocket") {
						_, _ = io.WriteString(conn, "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
						return
					}
					spdyOnce.Do(func() { close(spdySeen) })
					<-time.After(5 * time.Second)
				}(c)
			}
		}()
		u, _ := url.Parse("http://" + ln.Addr().String() + "/api/v1/namespaces/ch/pods/p/portforward")
		dialer, err := newPortForwardDialerWithStop(&rest.Config{Host: "http://" + ln.Addr().String(), Timeout: 120 * time.Millisecond}, u, nil)
		if err != nil {
			t.Fatalf("newPortForwardDialerWithStop: %v", err)
		}
		start := time.Now()
		conn, _, dErr := dialer.Dial("portforward.k8s.io")
		elapsed := time.Since(start)
		if dErr == nil {
			_ = conn.Close()
			t.Fatal("expected SPDY fallback stall to time out")
		}
		select {
		case <-spdySeen:
		default:
			t.Fatalf("expected SPDY fallback connection to be accepted before timeout (err=%v)", dErr)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("stalled SPDY fallback took %v, want bounded near 120ms (err=%v)", elapsed, dErr)
		}
	})

	// 2. Closing stopCh mid-handshake interrupts stalled WebSocket handshake without waiting for Timeout.
	t.Run("stopCh_interrupts_stalled_websocket_handshake", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		accepted := make(chan struct{})
		var once sync.Once
		go func() {
			for {
				c, aErr := ln.Accept()
				if aErr != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					_ = readUpgradeHeader(conn)
					once.Do(func() { close(accepted) })
					<-time.After(10 * time.Second)
				}(c)
			}
		}()
		stopCh := make(chan struct{})
		u, _ := url.Parse("http://" + ln.Addr().String() + "/api/v1/namespaces/ch/pods/p/portforward")
		dialer, err := newPortForwardDialerWithStop(&rest.Config{Host: "http://" + ln.Addr().String(), Timeout: 10 * time.Second}, u, stopCh)
		if err != nil {
			t.Fatalf("newPortForwardDialerWithStop: %v", err)
		}
		errCh := make(chan error, 1)
		go func() {
			conn, _, dErr := dialer.Dial("portforward.k8s.io")
			if conn != nil {
				_ = conn.Close()
			}
			errCh <- dErr
		}()
		select {
		case <-accepted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for WebSocket TCP accept")
		}
		cancelAt := time.Now()
		close(stopCh)
		select {
		case dErr := <-errCh:
			if !errors.Is(dErr, context.Canceled) {
				t.Fatalf("expected context.Canceled on stopCh close, got %v", dErr)
			}
			if elapsed := time.Since(cancelAt); elapsed > time.Second {
				t.Fatalf("WebSocket stopCh abort took %v, want prompt return", elapsed)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("stalled WebSocket handshake did not abort on stopCh close")
		}
	})

	// 3. Closing stopCh mid-handshake interrupts stalled SPDY fallback handshake promptly.
	t.Run("stopCh_interrupts_stalled_spdy_fallback_handshake", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		spdyAccepted := make(chan struct{})
		var once sync.Once
		go func() {
			for {
				c, aErr := ln.Accept()
				if aErr != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					if strings.EqualFold(readUpgradeHeader(conn), "websocket") {
						_, _ = io.WriteString(conn, "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
						return
					}
					once.Do(func() { close(spdyAccepted) })
					<-time.After(10 * time.Second)
				}(c)
			}
		}()
		stopCh := make(chan struct{})
		u, _ := url.Parse("http://" + ln.Addr().String() + "/api/v1/namespaces/ch/pods/p/portforward")
		dialer, err := newPortForwardDialerWithStop(&rest.Config{Host: "http://" + ln.Addr().String(), Timeout: 10 * time.Second}, u, stopCh)
		if err != nil {
			t.Fatalf("newPortForwardDialerWithStop: %v", err)
		}
		errCh := make(chan error, 1)
		go func() {
			conn, _, dErr := dialer.Dial("portforward.k8s.io")
			if conn != nil {
				_ = conn.Close()
			}
			errCh <- dErr
		}()
		select {
		case <-spdyAccepted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for SPDY fallback TCP accept")
		}
		cancelAt := time.Now()
		close(stopCh)
		select {
		case dErr := <-errCh:
			// spdy.Negotiate formats client.Do errors with %v rather than %w, so also check text.
			if dErr == nil || (!errors.Is(dErr, context.Canceled) && !strings.Contains(dErr.Error(), context.Canceled.Error())) {
				t.Fatalf("expected context.Canceled on stopCh close, got %v", dErr)
			}
			if elapsed := time.Since(cancelAt); elapsed > time.Second {
				t.Fatalf("SPDY stopCh abort took %v, want prompt return", elapsed)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("stalled SPDY fallback handshake did not abort on stopCh close")
		}
	})

	// 4. Stalled non-101 SPDY error body also remains bounded by Timeout.
	t.Run("spdy_stalled_error_body_times_out", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		go func() {
			for {
				c, aErr := ln.Accept()
				if aErr != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					if strings.EqualFold(readUpgradeHeader(conn), "websocket") {
						_, _ = io.WriteString(conn, "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
						return
					}
					_, _ = io.WriteString(conn, "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 100\r\n\r\n")
					<-time.After(5 * time.Second)
				}(c)
			}
		}()
		u, _ := url.Parse("http://" + ln.Addr().String() + "/api/v1/namespaces/ch/pods/p/portforward")
		dialer, err := newPortForwardDialerWithStop(&rest.Config{Host: "http://" + ln.Addr().String(), Timeout: 120 * time.Millisecond}, u, nil)
		if err != nil {
			t.Fatalf("newPortForwardDialerWithStop: %v", err)
		}
		start := time.Now()
		if conn, _, dErr := dialer.Dial("portforward.k8s.io"); dErr == nil {
			_ = conn.Close()
			t.Fatal("expected stalled SPDY 500 body to fail")
		} else if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("stalled SPDY 500 body took %v, want bounded near 120ms (err=%v)", elapsed, dErr)
		}
	})

	// 5. Successful SPDY HTTP 101 clears the deadline and disarms stopCh watcher on the upgraded conn.
	t.Run("successful_spdy_upgrade_clears_deadline_and_disarms_guard", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		serverDone := make(chan struct{})
		defer close(serverDone)
		go func() {
			for {
				c, aErr := ln.Accept()
				if aErr != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					if strings.EqualFold(readUpgradeHeader(conn), "websocket") {
						_, _ = io.WriteString(conn, "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
						return
					}
					_, _ = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: portforward.k8s.io\r\n\r\n")
					<-serverDone
				}(c)
			}
		}()

		var (
			recMu sync.Mutex
			rec   *deadlineRecordingConn
		)
		stopCh := make(chan struct{})
		cfg := &rest.Config{
			Host:    "http://" + ln.Addr().String(),
			Timeout: 120 * time.Millisecond,
			Dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
				raw, dErr := (&net.Dialer{}).DialContext(ctx, network, addr)
				if dErr != nil {
					return nil, dErr
				}
				wrapped := &deadlineRecordingConn{Conn: raw}
				recMu.Lock()
				rec = wrapped
				recMu.Unlock()
				return wrapped, nil
			},
		}
		u, _ := url.Parse("http://" + ln.Addr().String() + "/api/v1/namespaces/ch/pods/p/portforward")
		dialer, err := newPortForwardDialerWithStop(cfg, u, stopCh)
		if err != nil {
			t.Fatalf("newPortForwardDialerWithStop: %v", err)
		}
		conn, proto, err := dialer.Dial("portforward.k8s.io")
		if err != nil {
			t.Fatalf("SPDY fallback Dial failed: %v", err)
		}
		defer conn.Close()
		if proto != "portforward.k8s.io" {
			t.Fatalf("negotiated proto = %q, want portforward.k8s.io", proto)
		}

		// Wait past the 120ms handshake timeout and close stopCh; upgraded conn must remain untouched.
		time.Sleep(200 * time.Millisecond)
		close(stopCh)
		time.Sleep(30 * time.Millisecond)

		recMu.Lock()
		gotRec := rec
		recMu.Unlock()
		if gotRec == nil {
			t.Fatal("expected custom Dial to be invoked for SPDY upgrade")
		}
		gotRec.mu.Lock()
		deadlines := append([]time.Time(nil), gotRec.deadlines...)
		wasClosed := gotRec.closed
		gotRec.mu.Unlock()
		if len(deadlines) < 2 || deadlines[0].IsZero() || !deadlines[len(deadlines)-1].IsZero() {
			t.Fatalf("expected non-zero handshake deadline cleared to zero on HTTP 101; got %v", deadlines)
		}
		if wasClosed {
			t.Fatal("upgraded SPDY net.Conn was closed after HTTP 101 by timeout or stopCh")
		}
		select {
		case <-conn.CloseChan():
			t.Fatal("upgraded SPDY httpstream.Connection closed unexpectedly after HTTP 101")
		default:
		}
	})

	// 6. Pre-closed stopCh fails immediately without dialing.
	t.Run("preclosed_stopCh_skips_dial", func(t *testing.T) {
		var dialCount atomic.Int32
		stopCh := make(chan struct{})
		close(stopCh)
		u, _ := url.Parse("http://127.0.0.1:1/api/v1/namespaces/ch/pods/p/portforward")
		dialer, err := newPortForwardDialerWithStop(&rest.Config{
			Host: "http://127.0.0.1:1",
			Dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
				dialCount.Add(1)
				return (&net.Dialer{}).DialContext(ctx, network, addr)
			},
		}, u, stopCh)
		if err != nil {
			t.Fatal(err)
		}
		if conn, _, dErr := dialer.Dial("portforward.k8s.io"); !errors.Is(dErr, context.Canceled) {
			if conn != nil {
				_ = conn.Close()
			}
			t.Fatalf("expected context.Canceled, got %v", dErr)
		}
		if dialCount.Load() != 0 {
			t.Fatalf("expected 0 dials on pre-closed stopCh, got %d", dialCount.Load())
		}
	})
}
