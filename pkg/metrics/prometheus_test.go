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
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

func TestComputeEffectiveStepBoundaries(t *testing.T) {
	// M8: inclusive 10,000-point boundary: 9999s -> 10000 points -> 1s; 10000s -> 10001 points -> 2s.
	if got := ComputeEffectiveStep(0, 9999, 1.0, DefaultMaxQueryRangePoints); got != 1.0 {
		t.Errorf("9999s span: want 1.0, got %v", got)
	}
	if got := ComputeEffectiveStep(0, 10000, 1.0, DefaultMaxQueryRangePoints); got != 2.0 {
		t.Errorf("10000s span: want 2.0, got %v", got)
	}
	// 4-day window (345600s): ceil(345600 / 9999) = 35s.
	if got := ComputeEffectiveStep(0, 4*86400, 1.0, DefaultMaxQueryRangePoints); got != 35.0 {
		t.Errorf("4-day span: want 35.0, got %v", got)
	}
}

func TestResolveQueryEndEpoch(t *testing.T) {
	// Omitted (<= 0) -> end + 1.0
	if got, err := ResolveQueryEndEpoch(1000.25, 0); err != nil || got != 1001.25 {
		t.Errorf("omitted queryEnd: want 1001.25, got %v (err=%v)", got, err)
	}
	// Integer -> +1.0
	if got, err := ResolveQueryEndEpoch(1000.0, 1005.0); err != nil || got != 1006.0 {
		t.Errorf("integer queryEnd: want 1006.0, got %v (err=%v)", got, err)
	}
	// Fractional -> +0.005
	if got, err := ResolveQueryEndEpoch(1000.0, 1005.5); err != nil || math.Abs(got-1005.505) > 1e-9 {
		t.Errorf("fractional queryEnd: want 1005.505, got %v (err=%v)", got, err)
	}
	// Clamped >= endEpoch
	if got, err := ResolveQueryEndEpoch(1010.0, 1005.0); err != nil || got != 1010.0 {
		t.Errorf("clamped queryEnd: want 1010.0, got %v (err=%v)", got, err)
	}
	// Non-finite rejected
	if _, err := ResolveQueryEndEpoch(1000.0, math.NaN()); err == nil {
		t.Errorf("expected error for NaN queryEnd")
	}
}

func TestCounterResetD2AndMergeInstant(t *testing.T) {
	// D2: counter reset mid-run (10 -> 25 -> 0 -> 8) => delta = (25-10) + 0 + 8 = 23.0
	s := Series{
		Metric: map[string]string{"__name__": "kueue_admitted_workloads_total", "cluster_queue": "cq1"},
		Values: []SamplePair{
			{Timestamp: 99, Value: "10"},
			{Timestamp: 110, Value: "25"},
			{Timestamp: 120, Value: "0"},
			{Timestamp: 130, Value: "8"},
		},
	}
	inc := CounterSeriesTotalIncrease(s, 100)
	if math.Abs(inc-23.0) > 1e-9 {
		t.Errorf("D2 counter reset: want 23.0, got %v", inc)
	}

	// MergeInstantCounterSamples appends trailing point and adds absent series.
	rangeByName := IndexSeriesByName([]Series{s})
	MergeInstantCounterSamples(rangeByName, []Series{
		{
			Metric: map[string]string{"__name__": "kueue_admitted_workloads_total", "cluster_queue": "cq1"},
			Value:  &SamplePair{Timestamp: 135, Value: "12"},
		},
		{
			Metric: map[string]string{"__name__": "kueue_admitted_workloads_total", "cluster_queue": "cq2"},
			Value:  &SamplePair{Timestamp: 135, Value: "3"},
		},
	})
	if len(rangeByName["kueue_admitted_workloads_total"]) != 2 {
		t.Fatalf("expected 2 series after merge, got %d", len(rangeByName["kueue_admitted_workloads_total"]))
	}
	if inc2 := CounterSeriesTotalIncrease(rangeByName["kueue_admitted_workloads_total"][0], 100); math.Abs(inc2-27.0) > 1e-9 {
		t.Errorf("merged counter increase: want 27.0, got %v", inc2)
	}
	if incNew := CounterSeriesTotalIncrease(rangeByName["kueue_admitted_workloads_total"][1], 100); math.Abs(incNew-3.0) > 1e-9 {
		t.Errorf("new merged counter increase: want 3.0, got %v", incNew)
	}
}

func TestExtractObservedGaugeTimestampsAndInstantValues(t *testing.T) {
	// M9: CQ anchor prioritized over kueue_build_info.
	end := 200.0
	rbn := map[string][]Series{
		"kueue_build_info": {{
			Metric: map[string]string{"__name__": "kueue_build_info"},
			Values: []SamplePair{{100, "1"}, {110, "1"}, {120, "1"}},
		}},
		"kueue_cluster_queue_nominal_quota": {{
			Metric: map[string]string{"__name__": "kueue_cluster_queue_nominal_quota", "cluster_queue": "cq"},
			Values: []SamplePair{{110, "10"}, {120, "10"}},
		}},
	}
	tsSet := ExtractObservedGaugeTimestamps(rbn, 100, &end)
	if len(tsSet) != 2 {
		t.Fatalf("expected 2 CQ anchor timestamps, got %v", tsSet)
	}
	if _, ok := tsSet[100]; ok {
		t.Errorf("pre-CQ scrape ts 100 should not be in CQ anchor set")
	}

	vals := ExtractInstantMetricValues([]Series{
		{Metric: map[string]string{"__name__": "up", "job": "a"}, Value: &SamplePair{100, "1"}},
		{Metric: map[string]string{"__name__": "up", "job": "b"}, Value: &SamplePair{100, "1"}},
		{Metric: map[string]string{"__name__": "up", "job": "c"}, Value: &SamplePair{100, "NaN"}},
	})
	if vals["up"] != 2.0 {
		t.Errorf("ExtractInstantMetricValues: want 2.0, got %v", vals["up"])
	}
}

type fakeHostConnector struct {
	pfCalls    atomic.Int32
	proxyCalls atomic.Int32
	proxyBody  []byte
	proxyErr   error
}

func (f *fakeHostConnector) PortForwardService(_ context.Context, _, _ string, _, _ int) (*k8sclient.ServicePortForward, error) {
	f.pfCalls.Add(1)
	return nil, errors.New("port-forward unavailable in unit test")
}

func (f *fakeHostConnector) ServiceProxyGet(_ context.Context, _, _, _, _, _ string, _ map[string]string) ([]byte, error) {
	f.proxyCalls.Add(1)
	return f.proxyBody, f.proxyErr
}

func TestPrometheusClientHTTPAndProxyFallback(t *testing.T) {
	var failNext atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/-/ready":
			w.WriteHeader(http.StatusOK)
		case "/api/v1/query":
			if failNext.Load() {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte("bad promql"))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data": map[string]any{
					"result": []any{
						map[string]any{
							"metric": map[string]string{"__name__": "kueue_build_info"},
							"value":  []any{100.0, "1"},
						},
					},
				},
			})
		case "/api/v1/query_range":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data": map[string]any{
					"result": []any{
						map[string]any{
							"metric": map[string]string{"__name__": "kueue_pending_workloads"},
							"values": [][]any{{100.0, "2"}, {101.0, "1"}},
						},
					},
				},
			})
		}
	}))
	defer srv.Close()

	probeFalse := false
	client := NewPrometheusClient(context.Background(), PrometheusClientOptions{
		PrometheusURL:     srv.URL,
		ProbeDefaultPorts: &probeFalse,
	})
	defer client.Close()

	inst, err := client.QueryInstant(context.Background(), "kueue_build_info", 100.0)
	if err != nil || len(inst) != 1 || inst[0].Value == nil || inst[0].Value.Value != "1" {
		t.Fatalf("QueryInstant failed: inst=%#v err=%v", inst, err)
	}
	rng, err := client.QueryRange(context.Background(), "kueue_pending_workloads", 100.0, 101.0, 1.0)
	if err != nil || len(rng) != 1 || len(rng[0].Values) != 2 {
		t.Fatalf("QueryRange failed: rng=%#v err=%v", rng, err)
	}

	// HTTP 400 fails immediately without falling back.
	failNext.Store(true)
	if _, err := client.QueryInstant(context.Background(), "bad", 100.0); err == nil || !strings.Contains(err.Error(), "Prometheus HTTP 400") {
		t.Errorf("expected HTTP 400 error, got %v", err)
	}

	// Transport failure with namespace falls back to HostConnector.ServiceProxyGet (zero kubectl subprocesses).
	proxyPayload, _ := json.Marshal(map[string]any{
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
	conn := &fakeHostConnector{proxyBody: proxyPayload}
	proxyClient := NewPrometheusClient(context.Background(), PrometheusClientOptions{
		Namespace:         "chamber-test",
		ProbeDefaultPorts: &probeFalse,
		HostConnector:     conn,
	})
	defer proxyClient.Close()

	if conn.pfCalls.Load() != 1 {
		t.Errorf("expected 1 PortForwardService attempt, got %d", conn.pfCalls.Load())
	}
	res, err := proxyClient.QueryInstant(context.Background(), "up", 100.0)
	if err != nil || len(res) != 1 || conn.proxyCalls.Load() != 1 {
		t.Fatalf("ServiceProxyGet fallback failed: res=%#v err=%v calls=%d", res, err, conn.proxyCalls.Load())
	}
}
