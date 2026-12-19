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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/transport/spdy"
	streamhttp "k8s.io/streaming/pkg/httpstream"
)

type fakePortForwarder struct {
	stopCh  chan struct{}
	readyCh chan struct{}
	errBuf  io.Writer

	ports          []portforward.ForwardedPort
	portsErr       error
	forwardErr     error
	blockOnStart   bool
	releaseForward <-chan struct{}
	stderrMsg      string
	closeCalled    chan struct{}
	closeOnce      sync.Once
	unlockedState  int
}

func (f *fakePortForwarder) ForwardPorts() error {
	f.unlockedState++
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
	if f.releaseForward != nil {
		<-f.releaseForward
		f.unlockedState++
		return nil
	}
	<-f.stopCh
	return nil
}

func (f *fakePortForwarder) GetPorts() ([]portforward.ForwardedPort, error) {
	return f.ports, f.portsErr
}

func (f *fakePortForwarder) Close() {
	f.unlockedState++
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
	if _, err := newPortForwardDialerWithStop(cfg, u, nil); err != nil {
		t.Fatalf("newPortForwardDialerWithStop: %v", err)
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
	// newPortForwardDialerWithStop and newRemoteCommandExecutor (client-go emits streaming httpstream errors).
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
	fbDialer, err := newPortForwardDialerWithStop(wsRejectCfg, pfURL, nil)
	if err != nil {
		t.Fatalf("newPortForwardDialerWithStop(wsReject): %v", err)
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
	dialer, err := newPortForwardDialerWithStop(&rest.Config{Host: "http://" + ln.Addr().String(), Timeout: 120 * time.Millisecond}, hangURL, nil)
	if err != nil {
		t.Fatalf("newPortForwardDialerWithStop(timeout): %v", err)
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
		done := make(chan struct{})
		t.Cleanup(func() { close(done) })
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
					<-done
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
		done := make(chan struct{})
		t.Cleanup(func() { close(done) })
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
					<-done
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
		done := make(chan struct{})
		t.Cleanup(func() { close(done) })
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
					<-done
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
		done := make(chan struct{})
		t.Cleanup(func() { close(done) })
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
					<-done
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

type fakeHTTPStreamConn struct {
	closeOnce sync.Once
	closeCh   chan bool
}

func newFakeHTTPStreamConn() *fakeHTTPStreamConn {
	return &fakeHTTPStreamConn{closeCh: make(chan bool)}
}

func (c *fakeHTTPStreamConn) CreateStream(http.Header) (httpstream.Stream, error) {
	return nil, errors.New("not implemented")
}

func (c *fakeHTTPStreamConn) Close() error {
	c.closeOnce.Do(func() { close(c.closeCh) })
	return nil
}

func (c *fakeHTTPStreamConn) CloseChan() <-chan bool             { return c.closeCh }
func (c *fakeHTTPStreamConn) SetIdleTimeout(time.Duration)       {}
func (c *fakeHTTPStreamConn) RemoveStreams(...httpstream.Stream) {}

type fakeHTTPStreamDialer struct {
	conn *fakeHTTPStreamConn
}

func (d fakeHTTPStreamDialer) Dial(protocols ...string) (httpstream.Connection, string, error) {
	proto := ""
	if len(protocols) > 0 {
		proto = protocols[0]
	}
	return d.conn, proto, nil
}

func generateTestSelfSignedCert(t *testing.T, dnsName string) (tls.Certificate, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: dnsName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{dnsName},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func newTestSPDYDialer(t *testing.T, cfg *rest.Config, reqURL *url.URL, stopCh <-chan struct{}) (http.RoundTripper, httpstream.Dialer) {
	t.Helper()
	cfgCopy, dialTimeout, err := prepareUpgradeConfig(cfg, stopCh)
	if err != nil {
		t.Fatalf("prepareUpgradeConfig: %v", err)
	}
	transport, upgrader, err := newTrackedSPDYRoundTripperFor(cfgCopy, dialTimeout)
	if err != nil {
		t.Fatalf("newTrackedSPDYRoundTripperFor: %v", err)
	}
	return transport, spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, reqURL)
}

func TestPass9PortForwardProxyAndExecAndClose(t *testing.T) {
	const spdy101 = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\nX-Stream-Protocol-Version: portforward.k8s.io\r\n\r\n"

	serveConnectThenSPDY := func(conn net.Conn, done <-chan struct{}) (target, proxyAuth string, err error) {
		br := bufio.NewReader(conn)
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		connectReq, err := http.ReadRequest(br)
		if err != nil {
			return "", "", err
		}
		if connectReq.Method != http.MethodConnect {
			return "", "", fmt.Errorf("expected CONNECT, got %s", connectReq.Method)
		}
		if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			return "", "", err
		}
		upgReq, err := http.ReadRequest(br)
		_ = conn.SetReadDeadline(time.Time{})
		if err != nil {
			return "", "", err
		}
		if !strings.HasPrefix(strings.ToUpper(upgReq.Header.Get("Upgrade")), "SPDY/") {
			return "", "", fmt.Errorf("expected SPDY upgrade, got %q", upgReq.Header.Get("Upgrade"))
		}
		if _, err := io.WriteString(conn, spdy101); err != nil {
			return "", "", err
		}
		<-done
		return connectReq.Host, connectReq.Header.Get("Proxy-Authorization"), nil
	}

	t.Run("http_proxy_connect_with_auth", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		done := make(chan struct{})
		var doneOnce sync.Once
		closeDone := func() { doneOnce.Do(func() { close(done) }) }
		t.Cleanup(closeDone)

		var (
			mu       sync.Mutex
			gotHost  string
			gotAuth  string
			serveErr error
		)
		served := make(chan struct{})
		go func() {
			defer close(served)
			c, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			defer c.Close()
			h, a, sErr := serveConnectThenSPDY(c, done)
			mu.Lock()
			gotHost, gotAuth, serveErr = h, a, sErr
			mu.Unlock()
		}()

		proxyURL, _ := url.Parse("http://alice:s3cr3t@" + ln.Addr().String())
		targetURL, _ := url.Parse("http://apiserver.example.test:8080/api/v1/namespaces/ch/pods/p/portforward")
		cfg := &rest.Config{
			Host:    "http://apiserver.example.test:8080",
			Timeout: 2 * time.Second,
			Proxy:   http.ProxyURL(proxyURL),
		}
		_, dialer := newTestSPDYDialer(t, cfg, targetURL, nil)
		conn, proto, err := dialer.Dial("portforward.k8s.io")
		if err != nil {
			t.Fatalf("Dial via HTTP proxy failed: %v", err)
		}
		_ = conn.Close()
		if proto != "portforward.k8s.io" {
			t.Fatalf("proto = %q, want portforward.k8s.io", proto)
		}
		closeDone()
		<-served

		mu.Lock()
		defer mu.Unlock()
		wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("alice:s3cr3t"))
		if serveErr != nil || gotHost != "apiserver.example.test:8080" || gotAuth != wantAuth {
			t.Fatalf("proxy CONNECT = (host=%q auth=%q err=%v), want (apiserver.example.test:8080, %q, nil)", gotHost, gotAuth, serveErr, wantAuth)
		}
	})

	proxyCert, proxyCertPEM := generateTestSelfSignedCert(t, "proxy.example.test")

	startTLSProxy := func(t *testing.T) (addr string, getHello func() (string, []string)) {
		t.Helper()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		done := make(chan struct{})
		t.Cleanup(func() { close(done) })

		var (
			mu     sync.Mutex
			sni    string
			protos []string
		)
		tlsCfg := &tls.Config{
			Certificates: []tls.Certificate{proxyCert},
			NextProtos:   []string{"h2", "http/1.1"},
			GetConfigForClient: func(hi *tls.ClientHelloInfo) (*tls.Config, error) {
				mu.Lock()
				sni = hi.ServerName
				protos = append([]string(nil), hi.SupportedProtos...)
				mu.Unlock()
				return nil, nil
			},
		}
		go func() {
			for {
				c, aErr := ln.Accept()
				if aErr != nil {
					return
				}
				go func(raw net.Conn) {
					defer raw.Close()
					tc := tls.Server(raw, tlsCfg)
					_, _, _ = serveConnectThenSPDY(tc, done)
				}(c)
			}
		}()
		return ln.Addr().String(), func() (string, []string) {
			mu.Lock()
			defer mu.Unlock()
			return sni, append([]string(nil), protos...)
		}
	}

	t.Run("https_proxy_overrides_servername_and_nextprotos", func(t *testing.T) {
		proxyAddr, getHello := startTLSProxy(t)
		proxyURL, _ := url.Parse("https://proxy.example.test:8443")
		targetURL, _ := url.Parse("http://apiserver.example.test:8080/api/v1/namespaces/ch/pods/p/portforward")
		cfg := &rest.Config{
			Host:    "http://apiserver.example.test:8080",
			Timeout: 2 * time.Second,
			TLSClientConfig: rest.TLSClientConfig{
				CAData:     proxyCertPEM,
				ServerName: "apiserver.example.test",
				NextProtos: []string{"h2", "http/1.1"},
			},
			Proxy: http.ProxyURL(proxyURL),
			Dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
				if addr != "proxy.example.test:8443" {
					return nil, fmt.Errorf("unexpected dial addr %q", addr)
				}
				return (&net.Dialer{}).DialContext(ctx, network, proxyAddr)
			},
		}
		transport, dialer := newTestSPDYDialer(t, cfg, targetURL, nil)
		conn, _, err := dialer.Dial("portforward.k8s.io")
		if err != nil {
			t.Fatalf("Dial via HTTPS proxy failed: %v", err)
		}
		_ = conn.Close()

		gotSNI, gotProtos := getHello()
		if gotSNI != "proxy.example.test" {
			t.Fatalf("HTTPS proxy SNI = %q, want proxy.example.test", gotSNI)
		}
		if !slices.Equal(gotProtos, []string{"http/1.1"}) {
			t.Fatalf("HTTPS proxy ALPN = %v, want [http/1.1]", gotProtos)
		}
		// TLSClientConfigHolder remains intact and unmutated on the wrapped transport.
		holderTLS, err := utilnet.TLSClientConfig(transport)
		if err != nil || holderTLS == nil || holderTLS.ServerName != "apiserver.example.test" {
			t.Fatalf("TLSClientConfig(transport) = (%v, %v), want ServerName apiserver.example.test", holderTLS, err)
		}
	})

	t.Run("schemeless_proxy_defaults_to_tls_and_443", func(t *testing.T) {
		proxyAddr, getHello := startTLSProxy(t)
		targetURL, _ := url.Parse("http://apiserver.example.test:8080/api/v1/namespaces/ch/pods/p/portforward")

		// Without explicit port, defaults to port 443 (not 80).
		var dialedAddr string
		sentinel := errors.New("stop-after-addr")
		cfgNoPort := &rest.Config{
			Host:    "http://apiserver.example.test:8080",
			Timeout: time.Second,
			Proxy:   func(*http.Request) (*url.URL, error) { return &url.URL{Host: "proxy.example.test"}, nil },
			Dial: func(_ context.Context, _, addr string) (net.Conn, error) {
				dialedAddr = addr
				return nil, sentinel
			},
		}
		_, dNoPort := newTestSPDYDialer(t, cfgNoPort, targetURL, nil)
		if _, _, err := dNoPort.Dial("portforward.k8s.io"); err == nil || dialedAddr != "proxy.example.test:443" {
			t.Fatalf("schemeless proxy without port dialed %q (err=%v), want proxy.example.test:443", dialedAddr, err)
		}

		// With explicit port, uses TLS (not plaintext).
		cfgWithPort := &rest.Config{
			Host:            "http://apiserver.example.test:8080",
			Timeout:         2 * time.Second,
			TLSClientConfig: rest.TLSClientConfig{CAData: proxyCertPEM},
			Proxy:           func(*http.Request) (*url.URL, error) { return &url.URL{Host: "proxy.example.test:8443"}, nil },
			Dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, proxyAddr)
			},
		}
		_, dWithPort := newTestSPDYDialer(t, cfgWithPort, targetURL, nil)
		conn, _, err := dWithPort.Dial("portforward.k8s.io")
		if err != nil {
			t.Fatalf("schemeless proxy TLS Dial failed: %v", err)
		}
		_ = conn.Close()
		if gotSNI, _ := getHello(); gotSNI != "proxy.example.test" {
			t.Fatalf("schemeless proxy SNI = %q, want proxy.example.test", gotSNI)
		}
	})

	t.Run("socks5_proxy_routing_and_unsupported_scheme", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		done := make(chan struct{})
		t.Cleanup(func() { close(done) })

		var (
			mu          sync.Mutex
			seenVersion byte
		)
		go func() {
			for {
				c, aErr := ln.Accept()
				if aErr != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					hdr := make([]byte, 2)
					if _, rErr := io.ReadFull(conn, hdr); rErr == nil {
						mu.Lock()
						seenVersion = hdr[0]
						mu.Unlock()
						methods := make([]byte, hdr[1])
						_, _ = io.ReadFull(conn, methods)
						_, _ = conn.Write([]byte{0x04, 0x00}) // invalid SOCKS version reply
					}
					<-done
				}(c)
			}
		}()

		targetURL, _ := url.Parse("http://apiserver.example.test:8080/api/v1/namespaces/ch/pods/p/portforward")
		socksURL, _ := url.Parse("socks5://user:pass@" + ln.Addr().String())
		_, socksDialer := newTestSPDYDialer(t, &rest.Config{
			Host:    "http://apiserver.example.test:8080",
			Timeout: time.Second,
			Proxy:   http.ProxyURL(socksURL),
		}, targetURL, nil)
		if conn, _, dErr := socksDialer.Dial("portforward.k8s.io"); dErr == nil {
			_ = conn.Close()
			t.Fatal("expected SOCKS5 error on invalid proxy reply")
		}
		mu.Lock()
		ver := seenVersion
		mu.Unlock()
		if ver != 0x05 {
			t.Fatalf("SOCKS greeting version = 0x%02x, want 0x05", ver)
		}

		// Unsupported proxy scheme returns a clear error matching streamspdy.
		ftpURL, _ := url.Parse("ftp://proxy.example.test:21")
		_, ftpDialer := newTestSPDYDialer(t, &rest.Config{
			Host:    "http://apiserver.example.test:8080",
			Timeout: time.Second,
			Proxy:   http.ProxyURL(ftpURL),
		}, targetURL, nil)
		if conn, _, dErr := ftpDialer.Dial("portforward.k8s.io"); dErr == nil || !strings.Contains(dErr.Error(), "proxy URL scheme not supported: ftp") {
			if conn != nil {
				_ = conn.Close()
			}
			t.Fatalf("expected unsupported scheme error, got %v", dErr)
		}
	})

	t.Run("exec_spdy_post_connect_stall_bounded_by_ctx", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		done := make(chan struct{})
		t.Cleanup(func() { close(done) })

		spdySeen := make(chan struct{}, 2)
		go func() {
			for {
				c, aErr := ln.Accept()
				if aErr != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
					req, rErr := http.ReadRequest(bufio.NewReader(conn))
					_ = conn.SetReadDeadline(time.Time{})
					if rErr != nil {
						return
					}
					if strings.EqualFold(req.Header.Get("Upgrade"), "websocket") {
						_, _ = io.WriteString(conn, "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
						return
					}
					spdySeen <- struct{}{}
					<-done
				}(c)
			}
		}()

		execURL, _ := url.Parse("http://" + ln.Addr().String() + "/api/v1/namespaces/ch/pods/p/exec?command=true&stdout=true")
		cfg := &rest.Config{Host: "http://" + ln.Addr().String(), Timeout: 10 * time.Second}

		// Bounded by ctx timeout shorter than cfg.Timeout.
		exec1, err := newRemoteCommandExecutor(cfg, execURL)
		if err != nil {
			t.Fatal(err)
		}
		tCtx, tCancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
		defer tCancel()
		start := time.Now()
		if sErr := exec1.StreamWithContext(tCtx, remotecommand.StreamOptions{Stdout: io.Discard}); sErr == nil {
			t.Fatal("expected exec SPDY stall to fail on ctx timeout")
		} else if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("exec SPDY stall took %v, want bounded near 120ms (err=%v)", elapsed, sErr)
		}
		select {
		case <-spdySeen:
		default:
			t.Fatal("expected SPDY fallback connection before ctx timeout")
		}

		// Bounded by early ctx cancel.
		exec2, err := newRemoteCommandExecutor(cfg, execURL)
		if err != nil {
			t.Fatal(err)
		}
		cCtx, cCancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			errCh <- exec2.StreamWithContext(cCtx, remotecommand.StreamOptions{Stdout: io.Discard})
		}()
		select {
		case <-spdySeen:
		case <-time.After(2 * time.Second):
			cCancel()
			t.Fatal("timed out waiting for second SPDY exec connection")
		}
		cancelAt := time.Now()
		cCancel()
		select {
		case sErr := <-errCh:
			if sErr == nil {
				t.Fatal("expected error on ctx cancel")
			}
			if elapsed := time.Since(cancelAt); elapsed > time.Second {
				t.Fatalf("exec SPDY cancel took %v, want prompt return", elapsed)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("exec SPDY stall did not abort on ctx cancel")
		}
	})

	t.Run("close_timeout_does_not_race_and_stopCh_closes_streamConn", func(t *testing.T) {
		// stopClosingDialer closes the active httpstream.Connection when stopCh closes.
		stopCh := make(chan struct{})
		streamConn := newFakeHTTPStreamConn()
		wrapped := &stopClosingDialer{base: fakeHTTPStreamDialer{conn: streamConn}, stopCh: stopCh}
		if _, _, err := wrapped.Dial("portforward.k8s.io"); err != nil {
			t.Fatalf("stopClosingDialer.Dial: %v", err)
		}
		close(stopCh)
		select {
		case <-streamConn.CloseChan():
		case <-time.After(time.Second):
			t.Fatal("expected stopCh close to close active streamConn")
		}

		// Pre-closed stopCh closes the returned connection immediately and returns context.Canceled.
		preConn := newFakeHTTPStreamConn()
		preWrapped := &stopClosingDialer{base: fakeHTTPStreamDialer{conn: preConn}, stopCh: stopCh}
		if _, _, err := preWrapped.Dial("portforward.k8s.io"); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled for pre-closed stopCh, got %v", err)
		}
		select {
		case <-preConn.CloseChan():
		default:
			t.Fatal("expected pre-closed stopCh to close streamConn immediately")
		}

		// ServicePortForward.Close returns after closeWait without calling fw.Close() concurrently
		// while ForwardPorts() is still blocked; fw.Close() runs once ForwardPorts() exits.
		release := make(chan struct{})
		closeCalled := make(chan struct{})
		pf := NewServicePortForward()
		pf.closeWait = 80 * time.Millisecond
		pf.newForwarder = func(_ *rest.Config, _ *url.URL, _ string, sc, rc chan struct{}, _, errBuf io.Writer) (portForwardRunner, error) {
			return &fakePortForwarder{
				stopCh:         sc,
				readyCh:        rc,
				errBuf:         errBuf,
				ports:          []portforward.ForwardedPort{{Local: 43210, Remote: 6443}},
				releaseForward: release,
				closeCalled:    closeCalled,
			}, nil
		}
		if err := pf.Start(context.Background(), newFakeServiceClientset(), &rest.Config{Host: "https://127.0.0.1:6443"}, "ch1", "kwok-api", 0, 443); err != nil {
			t.Fatalf("Start: %v", err)
		}
		closeAt := time.Now()
		pf.Close()
		if elapsed := time.Since(closeAt); elapsed > time.Second {
			t.Fatalf("Close() blocked %v, want bounded near 80ms", elapsed)
		}
		select {
		case <-closeCalled:
			t.Fatal("fw.Close() must not run while ForwardPorts() is still executing")
		default:
		}
		select {
		case <-pf.Done():
			t.Fatal("Done() must not close while ForwardPorts() is still executing")
		default:
		}

		close(release)
		select {
		case <-closeCalled:
		case <-time.After(time.Second):
			t.Fatal("expected fw.Close() to run once ForwardPorts() exited")
		}
		select {
		case <-pf.Done():
		case <-time.After(time.Second):
			t.Fatal("expected Done() to close once ForwardPorts() exited")
		}
	})
}
