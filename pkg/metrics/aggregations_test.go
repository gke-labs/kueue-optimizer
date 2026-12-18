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
	"strings"
	"testing"
)

func TestReportGaugeM9RestartFallbackAndInf(t *testing.T) {
	end := 130.0
	anchor := map[float64]struct{}{100: {}, 110: {}, 120: {}, 130: {}}

	// Non-static gauge with controller restart + deleted-at-0 timestamps -> merged and zero-filled to 4 samples.
	rows := ReportGauge([]Series{
		{
			Metric: map[string]string{"__name__": "kueue_pending_workloads", "cluster_queue": "cq1", "instance": "pod-1"},
			Values: []SamplePair{{100, "4"}, {110, "4"}},
		},
		{
			Metric: map[string]string{"__name__": "kueue_pending_workloads", "cluster_queue": "cq1", "instance": "pod-2"},
			Values: []SamplePair{{110, "8"}},
		},
	}, 100, &end, 10, "kueue_pending_workloads", anchor)
	if len(rows) != 1 {
		t.Fatalf("expected 1 merged gauge row, got %d", len(rows))
	}
	// Values: 4, 8 (max at 110), 0, 0 -> avg = 3.00
	if rows[0].Avg != "3.00" {
		t.Errorf("expected avg 3.00 after restart merge + anchored zero-fill, got %+v", rows[0])
	}

	// Ultra-short run fallback: only post-end sample exists -> used without zero-fill.
	fbRows := ReportGauge([]Series{{
		Metric: map[string]string{"__name__": "kueue_pending_workloads", "cluster_queue": "cq1"},
		Values: []SamplePair{{135, "6"}},
	}}, 100, &end, 10, "kueue_pending_workloads", anchor)
	if len(fbRows) != 1 || fbRows[0].Avg != "6.00" {
		t.Errorf("ultra-short fallback failed: %+v", fbRows)
	}

	// -Inf sign preservation, +Inf, and mixed infinities -> n/a.
	infRows := ReportGauge([]Series{
		{Metric: map[string]string{"a": "neg"}, Values: []SamplePair{{100, "-Inf"}}},
		{Metric: map[string]string{"a": "pos"}, Values: []SamplePair{{100, "+Inf"}}},
		{Metric: map[string]string{"a": "mix"}, Values: []SamplePair{{100, "+Inf"}, {110, "-Inf"}}},
	}, 100, &end, 10, "kueue_cluster_queue_status", nil)
	if len(infRows) != 3 || infRows[0].Avg != "n/a" || infRows[1].Avg != "-Inf" || infRows[2].Avg != "+Inf" {
		t.Errorf("Inf sign preservation failed: %+v", infRows)
	}

	// D8: memory formatted with binary Gi units.
	memRows := ReportGauge([]Series{{
		Metric: map[string]string{"__name__": "kueue_cluster_queue_nominal_quota", "resource": "memory"},
		Values: []SamplePair{{100, "1073741824"}},
	}}, 100, &end, 10, "kueue_cluster_queue_nominal_quota", nil)
	if len(memRows) != 1 || memRows[0].Avg != "1.00Gi" {
		t.Errorf("D8 byte formatting failed: %+v", memRows)
	}
}

func TestReportCounterTrailingEndRestartAndStaleSkip(t *testing.T) {
	// Restarted pods share formatted labels; stale pre-run series (< start) is skipped;
	// trailing end sample (105.5) outside integer grid is included in evalTimes.
	rows := ReportCounter([]Series{
		{
			Metric: map[string]string{"cluster_queue": "cq1", "instance": "pod-1"},
			Values: []SamplePair{{100, "2"}, {105.5, "5"}},
		},
		{
			Metric: map[string]string{"cluster_queue": "cq1", "instance": "pod-2"},
			Values: []SamplePair{{102, "3"}},
		},
		{
			Metric: map[string]string{"cluster_queue": "stale"},
			Values: []SamplePair{{90, "10"}, {99, "10"}},
		},
	}, 100, 105.5, 2.0, 30.0)
	if len(rows) != 1 || rows[0].Labels != "cluster_queue=cq1" {
		t.Fatalf("expected only cq1 row (stale suppressed), got %+v", rows)
	}
	// pod-1 starts at exact startEpoch (100) with baseline 2 -> delta 5-2 = 3;
	// pod-2 appears after startEpoch (102) with baseline 0 -> delta 3; total = 6.00.
	if rows[0].TotalInc != "6.00" {
		t.Errorf("expected restarted-pod TotalInc 6.00, got %+v", rows[0])
	}
}

func TestHistogramD3D7M5AndSection52WaitTime(t *testing.T) {
	// D3 HA leader + follower sum, D7 non-monotonic bucket delta clamping, M5 counter reset on one replica.
	startByName := map[string][]Series{
		"kueue_admission_wait_time_seconds_bucket": {
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "leader", "le": "1"}, Value: &SamplePair{99, "5"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "leader", "le": "10"}, Value: &SamplePair{99, "5"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "leader", "le": "+Inf"}, Value: &SamplePair{99, "5"}},
			// Follower had 4 before restart, then reset to 2 at end -> reset detected!
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "follower", "le": "1"}, Value: &SamplePair{99, "4"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "follower", "le": "+Inf"}, Value: &SamplePair{99, "4"}},
		},
		"kueue_admission_wait_time_seconds_sum": {
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "leader"}, Value: &SamplePair{99, "10"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "follower"}, Value: &SamplePair{99, "8"}},
		},
		"kueue_admission_wait_time_seconds_count": {
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "leader"}, Value: &SamplePair{99, "5"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "follower"}, Value: &SamplePair{99, "4"}},
		},
	}
	endByName := map[string][]Series{
		"kueue_admission_wait_time_seconds_bucket": {
			// Non-monotonic delta on leader (le=1 delta=3, le=10 delta=2 -> clamped monotonically to 3!)
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "leader", "le": "1"}, Value: &SamplePair{150, "8"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "leader", "le": "10"}, Value: &SamplePair{150, "7"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "leader", "le": "+Inf"}, Value: &SamplePair{150, "8"}},
			// Follower post-reset: 2 observations in <=1s.
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "follower", "le": "1"}, Value: &SamplePair{150, "2"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "follower", "le": "+Inf"}, Value: &SamplePair{150, "2"}},
		},
		"kueue_admission_wait_time_seconds_sum": {
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "leader"}, Value: &SamplePair{150, "13"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "follower"}, Value: &SamplePair{150, "1"}},
		},
		"kueue_admission_wait_time_seconds_count": {
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "leader"}, Value: &SamplePair{150, "8"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "priority_class": "high", "replica_role": "follower"}, Value: &SamplePair{150, "2"}},
		},
	}
	var resets []string
	rows := ReportAggregatedWaitTimeByPriority(endByName, startByName, "", &resets)
	if len(rows) != 1 || rows[0][0] != "high" || rows[0][5] != "5" {
		t.Fatalf("expected 1 high row with 5 admissions (3 leader + 2 post-reset follower), got %+v", rows)
	}
	if len(resets) != 1 || resets[0] != "kueue_admission_wait_time_seconds (high)" {
		t.Errorf("expected reset warning for high, got %v", resets)
	}

	// Fallback to kueue_quota_reserved_wait_time_seconds + missing _count fallback to +Inf in ALL row.
	fbEnd := map[string][]Series{
		"kueue_quota_reserved_wait_time_seconds_bucket": {
			{Metric: map[string]string{"priority_class": "high", "le": "1"}, Value: &SamplePair{150, "2"}},
			{Metric: map[string]string{"priority_class": "high", "le": "+Inf"}, Value: &SamplePair{150, "2"}},
			{Metric: map[string]string{"priority_class": "low", "le": "10"}, Value: &SamplePair{150, "3"}},
			{Metric: map[string]string{"priority_class": "low", "le": "+Inf"}, Value: &SamplePair{150, "3"}},
		},
		"kueue_quota_reserved_wait_time_seconds_sum": {
			{Metric: map[string]string{"priority_class": "high"}, Value: &SamplePair{150, "1"}},
			{Metric: map[string]string{"priority_class": "low"}, Value: &SamplePair{150, "15"}},
		},
	}
	fbRows := ReportAggregatedWaitTimeByPriority(fbEnd, map[string][]Series{}, "", nil)
	if len(fbRows) != 3 || fbRows[2][0] != "ALL (Across All Priorities)" || fbRows[2][5] != "5" {
		t.Fatalf("fallback + ALL row failed: %+v", fbRows)
	}
}

func TestSection51QuotaD9M7AndR2_22(t *testing.T) {
	end := 110.0
	// M7: cohort-owned extra nominal quota (cohort=20 > cq1=10 + cq2=0) + pure borrower cq2 + D9 Per-CQ omitted when only 1 CQ has quota > 0.
	// R2 #22: usage has pre-window sample for cq1 so falls back to reservation for cq1.
	rbn := map[string][]Series{
		"kueue_cluster_queue_nominal_quota": {
			{Metric: map[string]string{"cluster_queue": "cq1", "cohort": "c-root", "flavor": "f1", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {110, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq2", "cohort": "c-root", "flavor": "f1", "resource": "cpu"}, Values: []SamplePair{{100, "0"}, {110, "0"}}},
		},
		"kueue_cluster_queue_resource_usage": {
			// Pre-window sample only for cq1 -> ignored, falls back to reservation!
			{Metric: map[string]string{"cluster_queue": "cq1", "cohort": "c-root", "flavor": "f1", "resource": "cpu"}, Values: []SamplePair{{90, "1"}}},
			{Metric: map[string]string{"cluster_queue": "cq2", "cohort": "c-root", "flavor": "f1", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {110, "10"}}},
		},
		"kueue_cluster_queue_resource_reservation": {
			{Metric: map[string]string{"cluster_queue": "cq1", "cohort": "c-root", "flavor": "f1", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {110, "10"}}},
		},
		"kueue_cohort_subtree_quota": {
			{Metric: map[string]string{"cohort": "c-root", "flavor": "f1", "resource": "cpu"}, Values: []SamplePair{{100, "20"}, {110, "20"}}},
		},
		"kueue_cohort_subtree_resource_reservations": {
			{Metric: map[string]string{"cohort": "c-root", "flavor": "f1", "resource": "cpu"}, Values: []SamplePair{{100, "20"}, {110, "20"}}},
		},
	}
	rows := ReportAggregatedQuotaUtilization(rbn, 100, &end)
	foundAll := false
	foundPerCQ := false
	foundPureBorrower := false
	for _, r := range rows {
		if r[0] == "ClusterQueue Quotas (All)" {
			foundAll = true
			// Total used = 10 + 10 = 20, total quota = max(cohort=20, sum_cq=10) = 20 -> 100.00%
			if r[5] != "100.00%" {
				t.Errorf("M7 ClusterQueue Quotas (All) AVG: want 100.00%%, got %v", r)
			}
		}
		if strings.Contains(r[0], "Per-CQ") {
			foundPerCQ = true
		}
		if r[0] == "ClusterQueue: cq2" {
			foundPureBorrower = true
			if r[5] != "50.00% (cohort)" || r[6] != "50.00% (cohort)" || !strings.Contains(r[7], "(borrowed)") {
				t.Errorf("M7 pure borrower row mismatch: %v", r)
			}
		}
	}
	if !foundAll || !foundPureBorrower || foundPerCQ {
		t.Errorf("unexpected Section 5.1 rows (foundAll=%v foundPerCQ=%v foundPureBorrower=%v): %+v", foundAll, foundPerCQ, foundPureBorrower, rows)
	}
}

func TestSection53EvictionsReclaimsD10M6C31(t *testing.T) {
	// D10 + M6: ConfigurablePreemption named "reclaim-idle-gpus" must NOT inflate Total Reclaims;
	// reclaims split across evicted (InCohortReclamation=2) and preempted (InCohortReclaimWhileBorrowing=3) sum to 5.
	c1 := ComputeEvictionsAndReclaimsStats(map[string][]Series{
		"kueue_evicted_workloads_total": {
			{Metric: map[string]string{"reason": "Preempted", "underlying_cause": "InCohortReclamation", "priority_class": "low"}, Values: []SamplePair{{100, "0"}, {120, "2"}}},
		},
		"kueue_evicted_workloads_once_total": {
			{Metric: map[string]string{"reason": "Preempted"}, Values: []SamplePair{{100, "0"}, {120, "2"}}},
		},
		"kueue_preempted_workloads_total": {
			{Metric: map[string]string{"reason": "InCohortReclaimWhileBorrowing"}, Values: []SamplePair{{100, "0"}, {120, "3"}}},
			{Metric: map[string]string{"reason": "reclaim-idle-gpus"}, Values: []SamplePair{{100, "0"}, {120, "7"}}},
			{Metric: map[string]string{"reason": "ConfigurablePreemption"}, Values: []SamplePair{{100, "0"}, {120, "1"}}},
		},
	}, 100)
	if c1.TotalReclaims != 5 || c1.InCohortReclamation != 2 || c1.ReclaimWhileBorrowing != 3 {
		t.Fatalf("D10/M6 reclaim math failed: %+v", c1)
	}
	// C31: additive merge across clusters with heterogeneous sources.
	c2 := ComputeEvictionsAndReclaimsStats(map[string][]Series{
		"kueue_preempted_workloads_total": {
			{Metric: map[string]string{"reason": "InCohortReclamation"}, Values: []SamplePair{{100, "0"}, {120, "4"}}},
		},
	}, 100)
	merged := MergeEvictionsAndReclaimsStats([]EvictionsAndReclaimsStats{c1, c2})
	if merged.TotalReclaims != 9 || merged.InCohortReclamation != 6 || merged.ReclaimWhileBorrowing != 3 {
		t.Fatalf("C31 additive merge failed: %+v", merged)
	}
	summary, breakdown := FormatEvictionsAndReclaimsRows(merged)
	if summary[1][0] != "Total Reclaims" || summary[1][2] != "9" {
		t.Errorf("summary Total Reclaims row mismatch: %v", summary[1])
	}
	if !strings.Contains(summary[2][3], "ConfigurablePreemption=1") || !strings.Contains(summary[2][3], "reclaim-idle-gpus=7") {
		t.Errorf("preemptions details mismatch: %v", summary[2][3])
	}
	if len(breakdown) == 0 {
		t.Errorf("expected non-empty breakdown rows")
	}
}

type fakePromQuerier struct {
	rangeCalls   int
	instantCalls int
	rangeData    []Series
	endInstant   []Series
	startInstant []Series
}

func (f *fakePromQuerier) QueryRange(_ context.Context, _ string, _, _, _ float64) ([]Series, error) {
	f.rangeCalls++
	return f.rangeData, nil
}

func (f *fakePromQuerier) QueryInstant(_ context.Context, _ string, _ float64) ([]Series, error) {
	f.instantCalls++
	if f.instantCalls == 1 {
		return f.endInstant, nil
	}
	return f.startInstant, nil
}

func (f *fakePromQuerier) Close() {}

func TestRunSingleChamberReportEndToEndContract(t *testing.T) {
	fake := &fakePromQuerier{
		rangeData: []Series{
			{
				Metric: map[string]string{"__name__": "kueue_admitted_workloads_total", "cluster_queue": "cq1"},
				Values: []SamplePair{{100, "0"}, {110, "2"}},
			},
			{
				Metric: map[string]string{"__name__": "kueue_evicted_workloads_total", "reason": "Preempted", "underlying_cause": "InCohortReclamation"},
				Values: []SamplePair{{100, "0"}, {110, "1"}},
			},
		},
		endInstant: []Series{
			// Trailing instant counter sample at EndEpoch merged in 3 total queries!
			{
				Metric: map[string]string{"__name__": "kueue_admitted_workloads_total", "cluster_queue": "cq1"},
				Value:  &SamplePair{120, "4"},
			},
			// Admission checks histogram for checks_wait_ CI contract.
			{
				Metric: map[string]string{"__name__": "kueue_admission_checks_wait_time_seconds_bucket", "cluster_queue": "cq1", "priority_class": "high", "le": "5"},
				Value:  &SamplePair{121, "4"},
			},
			{
				Metric: map[string]string{"__name__": "kueue_admission_checks_wait_time_seconds_bucket", "cluster_queue": "cq1", "priority_class": "high", "le": "+Inf"},
				Value:  &SamplePair{121, "4"},
			},
			{
				Metric: map[string]string{"__name__": "kueue_admission_checks_wait_time_seconds_sum", "cluster_queue": "cq1", "priority_class": "high"},
				Value:  &SamplePair{121, "8"},
			},
			{
				Metric: map[string]string{"__name__": "kueue_admission_checks_wait_time_seconds_count", "cluster_queue": "cq1", "priority_class": "high"},
				Value:  &SamplePair{121, "4"},
			},
		},
	}

	opts := DefaultSingleChamberReportOptions()
	opts.Namespace = "chamber-e2e"
	opts.StartEpoch = 100
	opts.EndEpoch = 120
	opts.JobSetCount = 4
	opts.TotalPods = 8
	opts.PromClientFactory = func(_ context.Context, _ PrometheusClientOptions) PromQuerier { return fake }

	var buf bytes.Buffer
	if err := RunSingleChamberReport(context.Background(), opts, &buf); err != nil {
		t.Fatalf("RunSingleChamberReport failed: %v", err)
	}
	if fake.rangeCalls != 1 || fake.instantCalls != 2 {
		t.Errorf("expected exactly 3 Prometheus queries (1 range + 2 instant), got %d+%d", fake.rangeCalls, fake.instantCalls)
	}
	out := buf.String()
	for _, want := range []string{
		"KUEUE-OPTIMIZER CHAMBER SUMMARY",
		"=== 1. Kueue Gauge Metrics (P50, P90, P99, AVG over eval window) ===",
		"=== 2. Kueue Counter Metrics (P50, P90, P99, AVG of 30s-window increase) ===",
		"=== 3. Kueue Histogram Metrics (P50, P90, MAX_BOUND, AVG, COUNT, Bucket Distribution) ===",
		"=== 4. Catalog Metrics Not Emitted in This Run (Inactive Features / Zero Events) ===",
		"=== 5.1 ClusterQueue & Cohort Quota Utilization per Resource Type (P50, P90, P99, AVG, MAX) ===",
		"=== 5.2 Wait Time Across All ClusterQueues per Workload Priority (P50, P90, P99, AVG) ===",
		"re-admissions after preemption/eviction",
		"=== 5.3 Total Evictions and Reclaims ===",
		"=== 5.4 Effective Uninterrupted Cluster Saturation ===",
		"4.00", // merged trailing instant counter sample
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report missing expected string %q", want)
		}
	}

	// Split at Section 4 to verify e2e-kind.yml checks_wait_ assertion.
	parts := strings.SplitN(out, "=== 4. Catalog Metrics Not Emitted", 2)
	if len(parts) != 2 {
		t.Fatalf("failed to split at Section 4")
	}
	if !strings.Contains(parts[0], "checks_wait_") {
		t.Errorf("expected checks_wait_ in Section 3")
	}
	if strings.Contains(parts[1], "kueue_admission_checks_wait_time_seconds") {
		t.Errorf("kueue_admission_checks_wait_time_seconds must be absent from Section 4")
	}

	// Validation errors.
	badOpts := opts
	badOpts.EndEpoch = 90
	if err := RunSingleChamberReport(context.Background(), badOpts, &buf); err == nil {
		t.Errorf("expected error for end < start")
	}
	badOpts = opts
	badOpts.Step = 0
	if err := RunSingleChamberReport(context.Background(), badOpts, &buf); err == nil {
		t.Errorf("expected error for step <= 0")
	}
}
