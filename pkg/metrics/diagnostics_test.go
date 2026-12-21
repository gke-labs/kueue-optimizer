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
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestComputeControlPlaneDiagnostics(t *testing.T) {
	startByName := map[string][]Series{
		"go_gc_duration_seconds_sum": {
			{Metric: map[string]string{"__name__": "go_gc_duration_seconds_sum", "component": "kueue-controller-manager"}, Value: &SamplePair{Timestamp: 99, Value: "0.005"}},
		},
		"go_gc_duration_seconds_count": {
			{Metric: map[string]string{"__name__": "go_gc_duration_seconds_count", "component": "kueue-controller-manager"}, Value: &SamplePair{Timestamp: 99, Value: "10"}},
		},
		"apiserver_request_duration_seconds_bucket": {
			{Metric: map[string]string{"__name__": "apiserver_request_duration_seconds_bucket", "verb": "POST", "le": "0.05"}, Value: &SamplePair{Timestamp: 99, Value: "10"}},
			{Metric: map[string]string{"__name__": "apiserver_request_duration_seconds_bucket", "verb": "POST", "le": "0.1"}, Value: &SamplePair{Timestamp: 99, Value: "10"}},
			{Metric: map[string]string{"__name__": "apiserver_request_duration_seconds_bucket", "verb": "POST", "le": "+Inf"}, Value: &SamplePair{Timestamp: 99, Value: "10"}},
		},
		"apiserver_request_duration_seconds_sum": {
			{Metric: map[string]string{"__name__": "apiserver_request_duration_seconds_sum", "verb": "POST"}, Value: &SamplePair{Timestamp: 99, Value: "0.2"}},
		},
		"apiserver_request_duration_seconds_count": {
			{Metric: map[string]string{"__name__": "apiserver_request_duration_seconds_count", "verb": "POST"}, Value: &SamplePair{Timestamp: 99, Value: "10"}},
		},
		"kueue_admission_attempt_duration_seconds_sum": {
			{Metric: map[string]string{"__name__": "kueue_admission_attempt_duration_seconds_sum", "result": "success"}, Value: &SamplePair{Timestamp: 99, Value: "0.1"}},
		},
		"kueue_admission_attempt_duration_seconds_count": {
			{Metric: map[string]string{"__name__": "kueue_admission_attempt_duration_seconds_count", "result": "success"}, Value: &SamplePair{Timestamp: 99, Value: "5"}},
		},
	}
	endByName := map[string][]Series{
		"go_gc_duration_seconds_sum": {
			{Metric: map[string]string{"__name__": "go_gc_duration_seconds_sum", "component": "kueue-controller-manager"}, Value: &SamplePair{Timestamp: 200, Value: "0.030"}},
		},
		"go_gc_duration_seconds_count": {
			{Metric: map[string]string{"__name__": "go_gc_duration_seconds_count", "component": "kueue-controller-manager"}, Value: &SamplePair{Timestamp: 200, Value: "20"}},
		},
		"apiserver_request_duration_seconds_bucket": {
			{Metric: map[string]string{"__name__": "apiserver_request_duration_seconds_bucket", "verb": "POST", "le": "0.05"}, Value: &SamplePair{Timestamp: 200, Value: "60"}},
			{Metric: map[string]string{"__name__": "apiserver_request_duration_seconds_bucket", "verb": "POST", "le": "0.1"}, Value: &SamplePair{Timestamp: 200, Value: "100"}},
			{Metric: map[string]string{"__name__": "apiserver_request_duration_seconds_bucket", "verb": "POST", "le": "+Inf"}, Value: &SamplePair{Timestamp: 200, Value: "110"}},
		},
		"apiserver_request_duration_seconds_sum": {
			{Metric: map[string]string{"__name__": "apiserver_request_duration_seconds_sum", "verb": "POST"}, Value: &SamplePair{Timestamp: 200, Value: "4.2"}},
		},
		"apiserver_request_duration_seconds_count": {
			{Metric: map[string]string{"__name__": "apiserver_request_duration_seconds_count", "verb": "POST"}, Value: &SamplePair{Timestamp: 200, Value: "110"}},
		},
		"kueue_admission_attempt_duration_seconds_sum": {
			{Metric: map[string]string{"__name__": "kueue_admission_attempt_duration_seconds_sum", "result": "success"}, Value: &SamplePair{Timestamp: 200, Value: "2.1"}},
		},
		"kueue_admission_attempt_duration_seconds_count": {
			{Metric: map[string]string{"__name__": "kueue_admission_attempt_duration_seconds_count", "result": "success"}, Value: &SamplePair{Timestamp: 200, Value: "105"}},
		},
	}

	diag := ComputeControlPlaneDiagnostics(startByName, endByName, 100.0, 50, 500.0, 10.0)
	if !diag.HasData() {
		t.Fatal("expected diagnostic data")
	}
	// Bootstrap GC: 0.005s / 10 = 0.5ms
	if diag.BootstrapGCSTWPauseMs == nil || math.Abs(*diag.BootstrapGCSTWPauseMs-0.5) > 1e-6 {
		t.Errorf("BootstrapGCSTWPauseMs = %v, want 0.5", diag.BootstrapGCSTWPauseMs)
	}
	// Replay GC: (0.030 - 0.005) / (20 - 10) = 2.5ms (> 2.0ms -> should emit warning)
	if diag.ReplayGCSTWPauseMs == nil || math.Abs(*diag.ReplayGCSTWPauseMs-2.5) > 1e-6 {
		t.Errorf("ReplayGCSTWPauseMs = %v, want 2.5", diag.ReplayGCSTWPauseMs)
	}
	if len(diag.Warnings) == 0 || !strings.Contains(diag.Warnings[0], "replay GC STW pause") {
		t.Errorf("expected elevated replay GC warning, got %v", diag.Warnings)
	}
	// APIServer writes: 100 writes, avg = 4.0s / 100 = 40ms
	if diag.APIServerWriteCount != 100 || diag.APIServerWriteLatencyAvgMs == nil || math.Abs(*diag.APIServerWriteLatencyAvgMs-40.0) > 1e-6 {
		t.Errorf("unexpected apiserver writes: count=%d avg=%v", diag.APIServerWriteCount, diag.APIServerWriteLatencyAvgMs)
	}
	// Attempt rate: 100 attempts / 100s = 1.0/s vs scraped (50 / 500s) * 10x = 1.0/s -> ratio 1.0x
	if diag.ChamberAdmissionAttemptRatePerSec == nil || math.Abs(*diag.ChamberAdmissionAttemptRatePerSec-1.0) > 1e-6 {
		t.Errorf("ChamberAdmissionAttemptRatePerSec = %v, want 1.0", diag.ChamberAdmissionAttemptRatePerSec)
	}
	if diag.AttemptRateRatio == nil || math.Abs(*diag.AttemptRateRatio-1.0) > 1e-6 {
		t.Errorf("AttemptRateRatio = %v, want 1.0", diag.AttemptRateRatio)
	}
	lines := FormatControlPlaneDiagnosticsLines(diag)
	if len(lines) != 3 {
		t.Errorf("expected 3 diagnostic summary lines, got %d: %v", len(lines), lines)
	}
}

type fakeDiagPromClient struct {
	startInstant []Series
	endInstant   []Series
}

func (f *fakeDiagPromClient) QueryInstant(_ context.Context, _ string, evalTime float64) ([]Series, error) {
	if evalTime < 150 {
		return f.startInstant, nil
	}
	return f.endInstant, nil
}

func (f *fakeDiagPromClient) QueryRange(_ context.Context, _ string, _, _, _ float64) ([]Series, error) {
	return nil, nil
}

func (f *fakeDiagPromClient) Close() {}

func TestRunSingleChamberReportSeparatesAdvisoryWarningsFromReportWarnings(t *testing.T) {
	fakeProm := &fakeDiagPromClient{
		startInstant: []Series{
			{Metric: map[string]string{"__name__": "go_gc_duration_seconds_sum", "component": "kueue-controller-manager"}, Value: &SamplePair{Timestamp: 99, Value: "0.001"}},
			{Metric: map[string]string{"__name__": "go_gc_duration_seconds_count", "component": "kueue-controller-manager"}, Value: &SamplePair{Timestamp: 99, Value: "1"}},
		},
		endInstant: []Series{
			// 5 replay GC cycles averaging 10.0ms/cycle (> 2.0ms and >= gcSTWMinCyclesForWarn).
			{Metric: map[string]string{"__name__": "go_gc_duration_seconds_sum", "component": "kueue-controller-manager"}, Value: &SamplePair{Timestamp: 200, Value: "0.051"}},
			{Metric: map[string]string{"__name__": "go_gc_duration_seconds_count", "component": "kueue-controller-manager"}, Value: &SamplePair{Timestamp: 200, Value: "6"}},
		},
	}

	// Single noisy GC cycle (< gcSTWMinCyclesForWarn) must not emit an elevated STW warning.
	singleCycleDiag := ComputeControlPlaneDiagnostics(
		map[string][]Series{
			"go_gc_duration_seconds_sum":   {{Metric: map[string]string{"component": "kueue-controller-manager"}, Value: &SamplePair{Timestamp: 99, Value: "0.001"}}},
			"go_gc_duration_seconds_count": {{Metric: map[string]string{"component": "kueue-controller-manager"}, Value: &SamplePair{Timestamp: 99, Value: "1"}}},
		},
		map[string][]Series{
			"go_gc_duration_seconds_sum":   {{Metric: map[string]string{"component": "kueue-controller-manager"}, Value: &SamplePair{Timestamp: 200, Value: "0.01153"}}},
			"go_gc_duration_seconds_count": {{Metric: map[string]string{"component": "kueue-controller-manager"}, Value: &SamplePair{Timestamp: 200, Value: "2"}}},
		},
		100.0, 0, 0, 1.0,
	)
	if len(singleCycleDiag.Warnings) != 0 {
		t.Errorf("expected single-cycle GC pause not to warn (< %d cycles), got %v", gcSTWMinCyclesForWarn, singleCycleDiag.Warnings)
	}

	placementWarn := `Host-node co-location in chamber 'kueue-optimizer-e2e-st02': kueue-controller-manager and kwok-kube-apiserver share node "kind-control-plane" (may skew GC pauses and replay CPU).`
	jsonPath := filepath.Join(t.TempDir(), "st02-metrics.json")
	var out bytes.Buffer
	opts := DefaultSingleChamberReportOptions()
	opts.Namespace = "kueue-optimizer-e2e-st02"
	opts.StartEpoch = 100
	opts.EndEpoch = 200
	opts.QueryEndEpoch = 200
	opts.JSONOut = jsonPath
	opts.PlacementWarnings = []string{placementWarn}
	opts.PromClientFactory = func(_ context.Context, _ PrometheusClientOptions) PromQuerier { return fakeProm }

	if err := RunSingleChamberReport(context.Background(), opts, &out); err != nil {
		t.Fatalf("RunSingleChamberReport: %v", err)
	}
	rendered := out.String()
	if !strings.Contains(rendered, "WARNING Placement") {
		t.Errorf("expected WARNING Placement in text header, got:\n%s", rendered)
	}
	if !strings.Contains(rendered, "WARNING Control Plane") {
		t.Errorf("expected WARNING Control Plane in text header, got:\n%s", rendered)
	}

	raw, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("read JSON report: %v", err)
	}
	var rep SingleChamberReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		t.Fatalf("unmarshal JSON report: %v", err)
	}
	if len(rep.Metadata.PlacementWarnings) != 1 || rep.Metadata.PlacementWarnings[0] != placementWarn {
		t.Errorf("expected PlacementWarnings preserved in metadata, got %v", rep.Metadata.PlacementWarnings)
	}
	if rep.Diagnostics == nil || len(rep.Diagnostics.Warnings) != 1 || !strings.Contains(rep.Diagnostics.Warnings[0], "replay GC STW pause") {
		t.Errorf("expected elevated GC warning in diagnostics.warnings, got %+v", rep.Diagnostics)
	}
	if len(rep.Warnings) != 0 {
		t.Errorf("expected advisory placement/GC notices NOT to pollute report.warnings, got %v", rep.Warnings)
	}

	// Stripped feature gates must still surface in report.warnings.
	jsonPath2 := filepath.Join(t.TempDir(), "stripped-metrics.json")
	opts.JSONOut = jsonPath2
	opts.StrippedFeatureGates = []string{"DeprecatedGate=true"}
	if err := RunSingleChamberReport(context.Background(), opts, &bytes.Buffer{}); err != nil {
		t.Fatalf("RunSingleChamberReport (stripped gates): %v", err)
	}
	raw2, err := os.ReadFile(jsonPath2)
	if err != nil {
		t.Fatalf("read JSON report 2: %v", err)
	}
	var rep2 SingleChamberReport
	if err := json.Unmarshal(raw2, &rep2); err != nil {
		t.Fatalf("unmarshal JSON report 2: %v", err)
	}
	if len(rep2.Warnings) != 1 || !strings.Contains(rep2.Warnings[0], "Stripped feature gates") {
		t.Errorf("expected Stripped feature gates in report.warnings, got %v", rep2.Warnings)
	}
}
