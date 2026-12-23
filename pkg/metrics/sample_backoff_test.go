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
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func TestQueryRangeWithBackoffOnHTTP422(t *testing.T) {
	var (
		mu    sync.Mutex
		steps []float64
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/-/ready" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path == "/api/v1/query_range" {
			stepVal, _ := strconv.ParseFloat(r.URL.Query().Get("step"), 64)
			mu.Lock()
			steps = append(steps, stepVal)
			mu.Unlock()
			if stepVal < 25.0 {
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = w.Write([]byte(`{"status":"error","errorType":"execution","error":"query processing would load too many samples into memory in query execution"}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data": map[string]any{
					"result": []any{
						map[string]any{
							"metric": map[string]string{"__name__": "kueue_pending_workloads"},
							"values": [][]any{{100.0, "3"}},
						},
					},
				},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	probeFalse := false
	client := NewPrometheusClient(context.Background(), PrometheusClientOptions{
		PrometheusURL:     srv.URL,
		ProbeDefaultPorts: &probeFalse,
	})
	defer client.Close()

	var warnBuf bytes.Buffer
	series, effStep, note, err := QueryRangeWithBackoff(context.Background(), client, `{__name__=~"kueue_.*"}`, 0, 300, 1.0, &warnBuf)
	if err != nil {
		t.Fatalf("QueryRangeWithBackoff failed: %v", err)
	}
	if effStep != 25.0 {
		t.Errorf("effStep = %g, want 25", effStep)
	}
	if len(series) != 1 {
		t.Fatalf("expected 1 series, got %d", len(series))
	}
	if !strings.Contains(note, "HTTP 422") || !strings.Contains(note, "step=25s") {
		t.Errorf("unexpected backoff note: %q", note)
	}
	mu.Lock()
	gotSteps := append([]float64(nil), steps...)
	mu.Unlock()
	if len(gotSteps) != 3 || gotSteps[0] != 1 || gotSteps[1] != 5 || gotSteps[2] != 25 {
		t.Errorf("expected 5x backoff steps [1, 5, 25], got %v", gotSteps)
	}
}

type chunkingMockProm struct {
	mu      sync.Mutex
	queries []string
}

func (m *chunkingMockProm) QueryInstant(_ context.Context, _ string, _ float64) ([]Series, error) {
	return nil, nil
}

func (m *chunkingMockProm) QueryRange(_ context.Context, expr string, _, _, step float64) ([]Series, error) {
	m.mu.Lock()
	m.queries = append(m.queries, expr)
	m.mu.Unlock()
	// Fail the batch regex even at max backoff so chunking is exercised.
	if strings.Contains(expr, "__name__!~") {
		return nil, &PromHTTPError{
			StatusCode: http.StatusUnprocessableEntity,
			Path:       "/api/v1/query_range",
			ErrorType:  "execution",
			ErrorMsg:   "query processing would load too many samples",
		}
	}
	// Succeed on section chunks (with a single 5x backoff on LocalQueue section).
	if strings.Contains(expr, "kueue_local_queue_") && step < 5.0 {
		return nil, &PromHTTPError{
			StatusCode: http.StatusUnprocessableEntity,
			Path:       "/api/v1/query_range",
			ErrorType:  "execution",
			ErrorMsg:   "query processing would load too many samples",
		}
	}
	return []Series{
		{
			Metric: map[string]string{"__name__": "kueue_pending_workloads"},
			Values: []SamplePair{{Timestamp: 100, Value: "1"}},
		},
	}, nil
}

func (m *chunkingMockProm) Close() {}

func TestQueryCatalogRangeWithFallbackChunksOnPersistent422(t *testing.T) {
	mock := &chunkingMockProm{}
	rangeExpr, _, _ := BuildCatalogPromQLSelectors(KueueMetricsCatalog)
	var warnBuf bytes.Buffer
	series, maxStep, notes, err := QueryCatalogRangeWithFallback(
		context.Background(), mock, KueueMetricsCatalog, rangeExpr, 0, 120, 1.0, &warnBuf,
	)
	if err != nil {
		t.Fatalf("QueryCatalogRangeWithFallback failed: %v", err)
	}
	if len(series) == 0 {
		t.Fatalf("expected merged chunked series")
	}
	if maxStep != 5.0 {
		t.Errorf("maxStep = %g, want 5", maxStep)
	}
	if len(notes) == 0 || !strings.Contains(notes[0], "metric-group chunking") {
		t.Errorf("expected chunking note, got %v", notes)
	}
	if !IsPromTooManySamplesError(errors.New("Prometheus HTTP 422 on /api/v1/query_range: too many samples")) {
		t.Errorf("expected IsPromTooManySamplesError to match HTTP 422 string")
	}
	if IsPromTooManySamplesError(errors.New("Prometheus HTTP 500 on /api/v1/query_range: internal error")) {
		t.Errorf("did not expect IsPromTooManySamplesError to match generic HTTP 500")
	}
}

type stepRecordingProm struct {
	steps []float64
	err   error
}

func (m *stepRecordingProm) QueryInstant(_ context.Context, _ string, _ float64) ([]Series, error) {
	return nil, nil
}

func (m *stepRecordingProm) QueryRange(_ context.Context, _ string, _, _, step float64) ([]Series, error) {
	m.steps = append(m.steps, step)
	if step < 5.0 {
		return nil, m.err
	}
	return []Series{
		{
			Metric: map[string]string{"__name__": "kueue_pending_workloads"},
			Values: []SamplePair{{Timestamp: 100, Value: "1"}},
		},
	}, nil
}

func (m *stepRecordingProm) Close() {}

func TestQueryRangeWithBackoffRetryableErrors(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		cancelCtx bool
		wantSteps []float64
		wantErr   bool
		wantNote  string
	}{
		{
			name:      "wrapped deadline exceeded with live ctx retries",
			err:       fmt.Errorf("query_range failed: %w", context.DeadlineExceeded),
			cancelCtx: false,
			wantSteps: []float64{1, 5},
			wantErr:   false,
			wantNote:  "request timeout",
		},
		{
			name:      "wrapped deadline exceeded with expired caller ctx does not retry",
			err:       fmt.Errorf("query_range failed: %w", context.DeadlineExceeded),
			cancelCtx: true,
			wantSteps: []float64{1},
			wantErr:   true,
		},
		{
			name:      "non-timeout transport error does not retry",
			err:       errors.New("connection refused"),
			cancelCtx: false,
			wantSteps: []float64{1},
			wantErr:   true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.cancelCtx {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			mock := &stepRecordingProm{err: tc.err}
			_, _, note, err := QueryRangeWithBackoff(ctx, mock, "up", 0, 300, 1.0, nil)
			if tc.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(mock.steps, tc.wantSteps) {
				t.Errorf("steps = %v, want %v", mock.steps, tc.wantSteps)
			}
			if tc.wantNote != "" && !strings.Contains(note, tc.wantNote) {
				t.Errorf("note = %q, want substring %q", note, tc.wantNote)
			}
		})
	}
}
