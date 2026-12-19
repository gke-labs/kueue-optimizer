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
	"math"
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
