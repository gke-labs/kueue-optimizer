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
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPrometheusClientNoGoroutineLeakOnClose(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/-/ready":
			w.WriteHeader(http.StatusOK)
		case "/api/v1/query":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data": map[string]any{
					"result": []any{
						map[string]any{
							"metric": map[string]string{"__name__": "up"},
							"value":  []any{100.0, "1"},
						},
					},
				},
			})
		}
	}))
	defer srv.Close()

	// Warm up one client so runtime/net/http one-time goroutines are already counted in baseline.
	probeFalse := false
	warm := NewPrometheusClient(context.Background(), PrometheusClientOptions{
		PrometheusURL:     srv.URL,
		ProbeDefaultPorts: &probeFalse,
	})
	if _, err := warm.QueryInstant(context.Background(), "up", 100.0); err != nil {
		t.Fatalf("warmup QueryInstant: %v", err)
	}
	warm.Close()
	time.Sleep(50 * time.Millisecond)

	baseline := runtime.NumGoroutine()
	const rounds = 20
	for range rounds {
		c := NewPrometheusClient(context.Background(), PrometheusClientOptions{
			PrometheusURL:     srv.URL,
			ProbeDefaultPorts: &probeFalse,
		})
		if c.URL() != srv.URL {
			t.Fatalf("expected URL %q, got %q", srv.URL, c.URL())
		}
		if _, err := c.QueryInstant(context.Background(), "up", 100.0); err != nil {
			c.Close()
			t.Fatalf("QueryInstant round failed: %v", err)
		}
		c.Close()
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseline+4 {
			return
		}
		runtime.Gosched()
		time.Sleep(20 * time.Millisecond)
	}
	after := runtime.NumGoroutine()
	t.Fatalf("goroutine leak detected after %d NewPrometheusClient/Close rounds: baseline=%d after=%d", rounds, baseline, after)
}

func TestPrometheusClientDirectAndProxyErrorSurfacing(t *testing.T) {
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/-/ready" {
			w.WriteHeader(http.StatusOK)
			return
		}
		switch mode.Load() {
		case 1:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"status":"error","errorType":"bad_data","error":"exceeded maximum resolution of 11,000 points per timeseries"}`))
		case 2:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"status":"error","errorType":"execution","error":"query processing would load too many samples"}`))
		case 3:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"error","errorType":"timeout","error":"query timed out in expression evaluation"}`))
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
		}
	}))
	defer srv.Close()

	probeFalse := false
	client := NewPrometheusClient(context.Background(), PrometheusClientOptions{
		PrometheusURL:     srv.URL,
		ProbeDefaultPorts: &probeFalse,
	})
	defer client.Close()

	mode.Store(1)
	_, err := client.QueryRange(context.Background(), "up", 0, 100, 1)
	if err == nil || !strings.Contains(err.Error(), "Prometheus HTTP 400") || !strings.Contains(err.Error(), "bad_data") || !strings.Contains(err.Error(), "11,000 points") {
		t.Errorf("direct HTTP 400 JSON error not surfaced: %v", err)
	}

	mode.Store(2)
	_, err = client.QueryInstant(context.Background(), "up", 100)
	if err == nil || !strings.Contains(err.Error(), "Prometheus HTTP 500") || !strings.Contains(err.Error(), "execution") || !strings.Contains(err.Error(), "too many samples") {
		t.Errorf("direct HTTP 500 JSON error not surfaced: %v", err)
	}

	mode.Store(3)
	_, err = client.QueryInstant(context.Background(), "up", 100)
	if err == nil || !strings.Contains(err.Error(), "timeout") || !strings.Contains(err.Error(), "expression evaluation") {
		t.Errorf("direct HTTP 200 status=error not surfaced: %v", err)
	}

	// Proxy path: ServiceProxyGet returns (rawJSON, err) on HTTP 400/422/500.
	conn := &fakeHostConnector{
		proxyBody: []byte(`{"status":"error","errorType":"bad_data","error":"parse error at char 1"}`),
		proxyErr:  errors.New("the server rejected our request for an unknown reason"),
	}
	proxyClient := NewPrometheusClient(context.Background(), PrometheusClientOptions{
		Namespace:         "chamber-err",
		ProbeDefaultPorts: &probeFalse,
		HostConnector:     conn,
	})
	defer proxyClient.Close()

	_, err = proxyClient.QueryInstant(context.Background(), "invalid{", 100)
	if err == nil || !strings.Contains(err.Error(), "bad_data") || !strings.Contains(err.Error(), "parse error at char 1") {
		t.Errorf("proxy non-2xx JSON errorType/error not surfaced: %v", err)
	}

	// Proxy path: non-JSON raw body still surfaced alongside proxy error.
	conn.proxyBody = []byte("upstream gateway timeout")
	_, err = proxyClient.QueryInstant(context.Background(), "up", 100)
	if err == nil || !strings.Contains(err.Error(), "upstream gateway timeout") {
		t.Errorf("proxy non-JSON error body not surfaced: %v", err)
	}

	// Proxy path: 2xx with status=error in JSON body.
	conn.proxyErr = nil
	conn.proxyBody = []byte(`{"status":"error","errorType":"canceled","error":"context canceled"}`)
	_, err = proxyClient.QueryInstant(context.Background(), "up", 100)
	if err == nil || !strings.Contains(err.Error(), "canceled") || !strings.Contains(err.Error(), "context canceled") {
		t.Errorf("proxy 2xx status=error not surfaced: %v", err)
	}

	// extractPromResult nil / empty fields edge cases.
	if _, err := extractPromResult(nil); err == nil {
		t.Errorf("expected error for nil promAPIResponse")
	}
	if _, err := extractPromResult(&promAPIResponse{Status: "error"}); err == nil || !strings.Contains(err.Error(), "unknown") {
		t.Errorf("expected unknown errorType fallback, got %v", err)
	}
}

func TestPrometheusClientDirectToProxyFallbackTimeoutRecoveryAndConnErr(t *testing.T) {
	probeFalse := false

	// 1. Direct HTTP transport failure falls back to ServiceProxyGet when namespace is set.
	var ready atomic.Bool
	ready.Store(true)
	var dropConn atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/-/ready" {
			if !ready.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		if dropConn.Load() {
			hj, ok := w.(http.Hijacker)
			if ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
					return
				}
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "success",
			"data": map[string]any{
				"result": []any{
					map[string]any{"metric": map[string]string{"__name__": "direct_ok"}, "value": []any{100.0, "7"}},
				},
			},
		})
	}))
	defer srv.Close()

	proxyPayload, _ := json.Marshal(map[string]any{
		"status": "success",
		"data": map[string]any{
			"result": []any{
				map[string]any{"metric": map[string]string{"__name__": "proxy_ok"}, "value": []any{100.0, "9"}},
			},
		},
	})
	conn := &fakeHostConnector{proxyBody: proxyPayload}
	client := NewPrometheusClient(context.Background(), PrometheusClientOptions{
		PrometheusURL:     srv.URL,
		Namespace:         "chamber-fb",
		ProbeDefaultPorts: &probeFalse,
		HostConnector:     conn,
	})
	defer client.Close()

	dropConn.Store(true)
	res, err := client.QueryInstant(context.Background(), "up", 100.0)
	if err != nil || len(res) != 1 || res[0].Metric["__name__"] != "proxy_ok" || conn.proxyCalls.Load() != 1 {
		t.Fatalf("direct->proxy fallback failed: res=%#v err=%v proxyCalls=%d", res, err, conn.proxyCalls.Load())
	}

	// Recovery: when direct server becomes healthy again, re-probe restores direct HTTP path.
	dropConn.Store(false)
	res, err = client.QueryInstant(context.Background(), "up", 100.0)
	if err != nil || len(res) != 1 || res[0].Metric["__name__"] != "direct_ok" || conn.proxyCalls.Load() != 1 {
		t.Fatalf("expected direct recovery without second proxy call: res=%#v err=%v proxyCalls=%d", res, err, conn.proxyCalls.Load())
	}

	// 2. Unreachable URL with Namespace=="" records ConnErr and includes it in query error.
	ready.Store(false)
	unreadyClient := NewPrometheusClient(context.Background(), PrometheusClientOptions{
		PrometheusURL:     srv.URL,
		ProbeDefaultPorts: &probeFalse,
	})
	defer unreadyClient.Close()
	if unreadyClient.ConnErr() == nil || !strings.Contains(unreadyClient.ConnErr().Error(), "HTTP 503") {
		t.Errorf("expected HTTP 503 ConnErr, got %v", unreadyClient.ConnErr())
	}
	if _, err := unreadyClient.QueryInstant(context.Background(), "up", 100.0); err == nil || !strings.Contains(err.Error(), "HTTP 503") {
		t.Errorf("expected query failure to include ConnErr (HTTP 503), got %v", err)
	}
	// Delayed readiness recovery when server later returns 200 on /-/ready.
	ready.Store(true)
	res, err = unreadyClient.QueryInstant(context.Background(), "up", 100.0)
	if err != nil || len(res) != 1 || res[0].Metric["__name__"] != "direct_ok" {
		t.Fatalf("delayed explicit URL readiness recovery failed: res=%#v err=%v", res, err)
	}

	// 3. RequestTimeout is enforced on slow server.
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/-/ready" {
			w.WriteHeader(http.StatusOK)
			return
		}
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer slowSrv.Close()

	timeoutClient := NewPrometheusClient(context.Background(), PrometheusClientOptions{
		PrometheusURL:     slowSrv.URL,
		ProbeDefaultPorts: &probeFalse,
		RequestTimeout:    80 * time.Millisecond,
	})
	defer timeoutClient.Close()

	start := time.Now()
	if _, err := timeoutClient.QueryInstant(context.Background(), "up", 100.0); err == nil {
		t.Errorf("expected timeout error from slow server")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("RequestTimeout not respected; took %v", elapsed)
	}

	// 4. SamplePair JSON round-trip and string timestamp decoding.
	sp := SamplePair{Timestamp: 123.5, Value: "42"}
	b, err := json.Marshal(sp)
	if err != nil {
		t.Fatalf("SamplePair.MarshalJSON: %v", err)
	}
	var decoded SamplePair
	if err := json.Unmarshal(b, &decoded); err != nil || decoded.Timestamp != 123.5 || decoded.Value != "42" {
		t.Fatalf("SamplePair round-trip mismatch: %+v err=%v", decoded, err)
	}
	var strTS SamplePair
	if err := json.Unmarshal([]byte(`["456.25", 99]`), &strTS); err != nil || strTS.Timestamp != 456.25 || strTS.Value != "99" {
		t.Fatalf("SamplePair string ts / numeric value mismatch: %+v err=%v", strTS, err)
	}
}

func TestPrometheusClientRangeResponseSlowerThanTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/-/ready":
			w.WriteHeader(http.StatusOK)
		case "/api/v1/query_range":
			stepVal, _ := strconv.ParseFloat(r.URL.Query().Get("step"), 64)
			if stepVal < 5.0 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"status":"success","data":{"result":[`))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				<-r.Context().Done()
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data": map[string]any{
					"result": []any{
						map[string]any{
							"metric": map[string]string{"__name__": "up"},
							"values": [][]any{{100.0, "1"}},
						},
					},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	probeFalse := false
	conn := &fakeHostConnector{
		proxyBody: bytes.Repeat([]byte("x"), 1<<20),
		proxyErr:  fmt.Errorf("proxy timeout: %w", context.DeadlineExceeded),
	}
	client := NewPrometheusClient(context.Background(), PrometheusClientOptions{
		PrometheusURL:     srv.URL,
		Namespace:         "chamber-slow",
		ProbeDefaultPorts: &probeFalse,
		RequestTimeout:    300 * time.Millisecond,
		HostConnector:     conn,
	})
	defer client.Close()

	_, err := client.QueryRange(context.Background(), "up", 0, 300, 1.0)
	if err == nil {
		t.Fatalf("expected timeout error from QueryRange(step=1)")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected errors.Is(err, context.DeadlineExceeded), got: %v", err)
	}
	if len(err.Error()) >= 2048 {
		t.Errorf("error message not truncated: len=%d (>= 2048)", len(err.Error()))
	}
	if !strings.Contains(err.Error(), "initial connection error") {
		t.Errorf("expected error to include 'initial connection error', got: %q", err.Error())
	}

	series, effStep, note, err := QueryRangeWithBackoff(context.Background(), client, "up", 0, 300, 1.0, nil)
	if err != nil {
		t.Fatalf("QueryRangeWithBackoff failed: %v", err)
	}
	if effStep != 5.0 {
		t.Errorf("effStep = %g, want 5", effStep)
	}
	if len(series) != 1 {
		t.Errorf("expected 1 series, got %d", len(series))
	}
	if !strings.Contains(note, "request timeout") {
		t.Errorf("note = %q, want substring 'request timeout'", note)
	}
}
