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
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

func TestCounterExactStartBaselineAndEndEpochBound(t *testing.T) {
	// Pre-existing series starting at exact startEpoch (100) with value 10 must use 10 as baseline
	// (delta = 15 - 10 = 5, NOT 15). Post-run sample at 125 must be excluded by endEpoch = 120.
	existing := Series{
		Metric: map[string]string{"cluster_queue": "cq1"},
		Values: []SamplePair{
			{Timestamp: 100, Value: "10"},
			{Timestamp: 110, Value: "13"},
			{Timestamp: 120, Value: "15"},
			{Timestamp: 125, Value: "99"},
		},
	}
	if got := CounterSeriesTotalIncreaseInWindow(existing, 100, 120); math.Abs(got-5.0) > 1e-9 {
		t.Fatalf("existing series at exact startEpoch with endEpoch bound: want 5.0, got %v", got)
	}

	// Brand-new series appearing strictly after startEpoch (105 > 100) has baseline 0.0 -> delta 7.0.
	brandNew := Series{
		Metric: map[string]string{"cluster_queue": "cq2"},
		Values: []SamplePair{
			{Timestamp: 105, Value: "3"},
			{Timestamp: 120, Value: "7"},
			{Timestamp: 130, Value: "50"},
		},
	}
	if got := CounterSeriesTotalIncreaseInWindow(brandNew, 100, 120); math.Abs(got-7.0) > 1e-9 {
		t.Fatalf("brand-new series after startEpoch bounded by endEpoch: want 7.0, got %v", got)
	}

	// Series appearing ONLY after endEpoch (post-run cleanup) must contribute 0 and be omitted from ReportCounter.
	postRunOnly := Series{
		Metric: map[string]string{"cluster_queue": "cleanup-only"},
		Values: []SamplePair{
			{Timestamp: 125, Value: "4"},
		},
	}
	if got := CounterSeriesTotalIncreaseInWindow(postRunOnly, 100, 120); got != 0.0 {
		t.Fatalf("post-run only series must return 0, got %v", got)
	}

	// Counter reset mid-window starting from exact startEpoch baseline 10:
	// raw 10 -> 18 (+8) -> 2 (+2) -> 6 (+4) => 14, ignoring post-end 130 -> 50.
	withReset := Series{
		Metric: map[string]string{"cluster_queue": "cq-reset"},
		Values: []SamplePair{
			{Timestamp: 100, Value: "10"},
			{Timestamp: 110, Value: "18"},
			{Timestamp: 115, Value: "2"},
			{Timestamp: 120, Value: "6"},
			{Timestamp: 130, Value: "50"},
		},
	}
	if got := CounterSeriesTotalIncreaseInWindow(withReset, 100, 120); math.Abs(got-14.0) > 1e-9 {
		t.Fatalf("exact startEpoch + reset + endEpoch bound: want 14.0, got %v", got)
	}

	// ReportCounter must respect both exact startEpoch baseline and endEpoch upper bound.
	rows := ReportCounter([]Series{existing, brandNew, postRunOnly}, 100, 120, 5, 30)
	if len(rows) != 2 {
		t.Fatalf("expected 2 in-window counter rows (cleanup-only excluded), got %+v", rows)
	}
	if rows[0].Labels != "cluster_queue=cq1" || rows[0].TotalInc != "5.00" {
		t.Errorf("cq1 TotalInc mismatch: got %+v", rows[0])
	}
	if rows[1].Labels != "cluster_queue=cq2" || rows[1].TotalInc != "7.00" {
		t.Errorf("cq2 TotalInc mismatch: got %+v", rows[1])
	}
}

func TestReportCounterExcludes30sRampUpPrefix(t *testing.T) {
	// Constant rate of 1/sec over [100, 190] (span = 90s >= 30s).
	// Excluding truncated ramp-up prefix t < 130 gives exact 30.00 across all percentiles and AVG.
	vals := make([]SamplePair, 0, 91)
	for i := 0; i <= 90; i++ {
		vals = append(vals, SamplePair{
			Timestamp: 100.0 + float64(i),
			Value:     strconv.Itoa(100 + i), // pre-existing baseline 100 at t=100
		})
	}
	rows := ReportCounter([]Series{{
		Metric: map[string]string{"cluster_queue": "steady"},
		Values: vals,
	}}, 100, 190, 1.0, 30.0)
	if len(rows) != 1 {
		t.Fatalf("expected 1 counter row, got %+v", rows)
	}
	r := rows[0]
	if r.P50 != "30.00" || r.P90 != "30.00" || r.P99 != "30.00" || r.Avg != "30.00" || r.TotalInc != "90.00" {
		t.Fatalf("30s ramp-up exclusion failed: want all 30.00 / TotalInc 90.00, got %+v", r)
	}

	// Exact boundary span == windowSec (30s): evaluates single full window [100, 130] -> 30.00.
	boundaryRows := ReportCounter([]Series{{
		Metric: map[string]string{"cluster_queue": "boundary"},
		Values: vals[:31],
	}}, 100, 130, 1.0, 30.0)
	if len(boundaryRows) != 1 || boundaryRows[0].Avg != "30.00" || boundaryRows[0].TotalInc != "30.00" {
		t.Fatalf("exact windowSec boundary failed: got %+v", boundaryRows)
	}

	// Short run (span = 10s < 30s) falls back to all timestamps without dropping the series.
	shortRows := ReportCounter([]Series{{
		Metric: map[string]string{"cluster_queue": "short"},
		Values: vals[:11],
	}}, 100, 110, 1.0, 30.0)
	if len(shortRows) != 1 || shortRows[0].P50 != "5.00" || shortRows[0].TotalInc != "10.00" {
		t.Fatalf("short run fallback failed: got %+v", shortRows)
	}
}

func TestHistogramUpperBoundAndExactWorkloadWaitTimes(t *testing.T) {
	// 1. Finite populated upper bound (<=5s, ignoring empty le=10s bucket).
	finiteEnd := map[string][]Series{
		"kueue_admission_wait_time_seconds_bucket": {
			{Metric: map[string]string{"cluster_queue": "cq1", "le": "1"}, Value: &SamplePair{200, "2"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "le": "5"}, Value: &SamplePair{200, "5"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "le": "10"}, Value: &SamplePair{200, "5"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "le": "+Inf"}, Value: &SamplePair{200, "5"}},
		},
		"kueue_admission_wait_time_seconds_sum":   {{Metric: map[string]string{"cluster_queue": "cq1"}, Value: &SamplePair{200, "12"}}},
		"kueue_admission_wait_time_seconds_count": {{Metric: map[string]string{"cluster_queue": "cq1"}, Value: &SamplePair{200, "5"}}},
	}
	hRows := ReportHistogram(finiteEnd, nil, MetricSpec{Name: "kueue_admission_wait_time_seconds", MetricType: MetricTypeHistogram}, nil)
	if len(hRows) != 1 || hRows[0].Max != "<=5s" {
		t.Fatalf("expected honest upper populated finite bucket bound <=5s, got %+v", hRows)
	}

	// 2. Overflow into +Inf bucket: must report >5s (never bogus 5.00s).
	overflowEnd := map[string][]Series{
		"kueue_admission_wait_time_seconds_bucket": {
			{Metric: map[string]string{"cluster_queue": "cq1", "le": "1"}, Value: &SamplePair{200, "1"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "le": "5"}, Value: &SamplePair{200, "3"}},
			{Metric: map[string]string{"cluster_queue": "cq1", "le": "+Inf"}, Value: &SamplePair{200, "5"}},
		},
		"kueue_admission_wait_time_seconds_sum":   {{Metric: map[string]string{"cluster_queue": "cq1"}, Value: &SamplePair{200, "80"}}},
		"kueue_admission_wait_time_seconds_count": {{Metric: map[string]string{"cluster_queue": "cq1"}, Value: &SamplePair{200, "5"}}},
	}
	ovRows := ReportHistogram(overflowEnd, nil, MetricSpec{Name: "kueue_admission_wait_time_seconds", MetricType: MetricTypeHistogram}, nil)
	if len(ovRows) != 1 || ovRows[0].Max != ">5s" {
		t.Fatalf("expected honest overflow bound >5s, got %+v", ovRows)
	}

	// 3. Exact Workload wait times from typed ClusterSnapshot workloads sorted by WorkloadPriorityClass.Value.
	makePrioWL := func(name, pc string, createdEp, admitEp float64) kueuev1beta2.Workload {
		return makeWorkload(name, "ai-lab",
			[]kueuev1beta2.PodSet{makePodSet("main", 1, "1", nil, nil)},
			[]metav1.Condition{makeCond("Admitted", metav1.ConditionTrue, admitEp, "", "")},
			func(w *kueuev1beta2.Workload) {
				w.CreationTimestamp = epochTime(createdEp)
				w.Spec.PriorityClassRef = &kueuev1beta2.PriorityClassRef{
					Group: "kueue.x-k8s.io",
					Kind:  "WorkloadPriorityClass",
					Name:  pc,
				}
			},
		)
	}
	snap := &k8sclient.ClusterSnapshot{
		PriorityClasses: map[string]int32{
			"zebra-top":    1000,
			"critical-low": 10,
		},
		Workloads: []kueuev1beta2.Workload{
			makePrioWL("wl-z1", "zebra-top", 100, 102),    // wait = 2s
			makePrioWL("wl-z2", "zebra-top", 100, 106),    // wait = 6s
			makePrioWL("wl-c1", "critical-low", 100, 110), // wait = 10s
			makePrioWL("wl-c2", "critical-low", 100, 130), // wait = 30s
			makePrioWL("wl-pre", "zebra-top", 50, 60),     // pre-window -> excluded
			makePrioWL("wl-post", "zebra-top", 210, 220),  // post-window -> excluded
		},
	}
	exact := ComputeExactWorkloadWaitTimes(snap, 100, 200)
	if exact == nil || len(exact.ByPriority) != 2 || exact.Overall == nil {
		t.Fatalf("unexpected exact wait summary: %+v", exact)
	}
	// zebra-top (1000) must sort BEFORE critical-low (10) despite name heuristic!
	if exact.ByPriority[0].PriorityClass != "zebra-top" || exact.ByPriority[1].PriorityClass != "critical-low" {
		t.Fatalf("expected priority sort by WorkloadPriorityClass.Value descending, got %+v", exact.ByPriority)
	}
	if exact.ByPriority[0].Count != 2 || exact.ByPriority[0].AvgSec != 4.0 || exact.ByPriority[0].MaxSec != 6.0 {
		t.Errorf("zebra-top exact wait mismatch: %+v", exact.ByPriority[0])
	}
	if exact.ByPriority[1].Count != 2 || exact.ByPriority[1].AvgSec != 20.0 || exact.ByPriority[1].MaxSec != 30.0 {
		t.Errorf("critical-low exact wait mismatch: %+v", exact.ByPriority[1])
	}
	// Overall waits: [2, 6, 10, 30] -> P50 = 8, AVG = 12, MAX = 30.
	if exact.Overall.Count != 4 || exact.Overall.P50Sec != 8.0 || exact.Overall.AvgSec != 12.0 || exact.Overall.MaxSec != 30.0 {
		t.Errorf("overall exact wait mismatch: %+v", exact.Overall)
	}
	rows := FormatExactWaitTimeRows(exact)
	if len(rows) != 3 || rows[2][0] != "ALL (Across All Priorities)" || rows[2][5] != "30.00s" || rows[2][6] != "4" {
		t.Errorf("FormatExactWaitTimeRows mismatch: %+v", rows)
	}

	// 4. Legacy v1beta1 spec.priorityClassName round-trips via k8sclient.UnmarshalClusterSnapshot into LegacyPriorityClassNames.
	legacySnap, err := k8sclient.UnmarshalClusterSnapshot([]byte(`{
		"nodes": [],
		"workloads": [
			{
				"metadata": {"name": "wl-legacy", "creationTimestamp": "1970-01-01T00:01:40Z"},
				"spec": {"priorityClassName": "legacy-top", "priority": 250},
				"status": {"conditions": [{"type": "Admitted", "status": "True", "lastTransitionTime": "1970-01-01T00:01:44Z"}]}
			}
		]
	}`))
	if err != nil {
		t.Fatalf("UnmarshalClusterSnapshot legacy workload: %v", err)
	}
	if vals := ExtractPriorityClassValues(legacySnap); vals["legacy-top"] != 250 {
		t.Errorf("ExtractPriorityClassValues legacy priority = %+v, want legacy-top=250", vals)
	}
	legacyExact := ComputeExactWorkloadWaitTimes(legacySnap, 100, 200)
	if legacyExact == nil || len(legacyExact.ByPriority) != 1 || legacyExact.ByPriority[0].PriorityClass != "legacy-top" || legacyExact.ByPriority[0].AvgSec != 4.0 {
		t.Errorf("ComputeExactWorkloadWaitTimes legacy priority mismatch: %+v", legacyExact)
	}
}

func TestQuotaPerCQEntityAveragingUsageVsReservationAndJainFairness(t *testing.T) {
	// CQ-A has 10 timestamps at 10% (time-avg = 10%), CQ-B has 2 timestamps at 90% (time-avg = 90%).
	// Pooling raw samples would give AVG 23.33% and P50 10%.
	// Per-entity time-averaging first gives entity averages [10, 90]:
	// P50 = 50.00%, P90 = 82.00%, P99 = 89.20%, AVG = 50.00%, MAX = 90.00%.
	cqAQ := make([]SamplePair, 0, 10)
	cqAU := make([]SamplePair, 0, 10)
	for i := 0; i < 10; i++ {
		ts := 100.0 + float64(i)
		cqAQ = append(cqAQ, SamplePair{ts, "10"})
		cqAU = append(cqAU, SamplePair{ts, "1"})
	}
	end := 110.0
	rbn := map[string][]Series{
		"kueue_cluster_queue_nominal_quota": {
			{Metric: map[string]string{"cluster_queue": "cq-a", "cohort": "coh-1", "flavor": "f", "resource": "cpu"}, Values: cqAQ},
			{Metric: map[string]string{"cluster_queue": "cq-b", "cohort": "coh-1", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {101, "10"}}},
		},
		"kueue_cluster_queue_resource_usage": {
			{Metric: map[string]string{"cluster_queue": "cq-a", "cohort": "coh-1", "flavor": "f", "resource": "cpu"}, Values: cqAU},
			{Metric: map[string]string{"cluster_queue": "cq-b", "cohort": "coh-1", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "9"}, {101, "9"}}},
		},
		// Reservation differs from usage (e.g., quota-reserved awaiting AdmissionCheck) -> used for Cohort fallback, NOT CQ usage!
		"kueue_cluster_queue_resource_reservation": {
			{Metric: map[string]string{"cluster_queue": "cq-a", "cohort": "coh-1", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "5"}, {101, "5"}}},
			{Metric: map[string]string{"cluster_queue": "cq-b", "cohort": "coh-1", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {101, "10"}}},
		},
	}

	rows, fairness := ReportAggregatedQuotaUtilizationWithFairness(rbn, 100, &end)
	foundPerCQ := false
	foundCohort := false
	for _, r := range rows {
		if r[0] == "ClusterQueue Quotas (Per-CQ, n=2)" {
			foundPerCQ = true
			if r[2] != "50.00%" || r[3] != "82.00%" || r[4] != "89.20%" || r[5] != "50.00%" || r[6] != "90.00%" {
				t.Errorf("Per-CQ entity-averaged stats mismatch: %v", r)
			}
		}
		if r[0] == "Cohort: coh-1" {
			foundCohort = true
			// At t=100,101 reservations = 5+10 = 15 out of 20 -> 75%; t=102..109 reservation=0/10 -> 0%
			// Confirms Cohort fallback used reservations (max 75%), NOT usage (max 50%)!
			if r[6] != "75.00%" {
				t.Errorf("Cohort fallback should use reservation metric (max 75.00%%), got %v", r)
			}
		}
	}
	if !foundPerCQ || !foundCohort {
		t.Fatalf("missing expected Per-CQ or Cohort rows: %+v", rows)
	}

	// Jain's fairness for [10, 90]: (100)^2 / (2 * (100 + 8100)) = 10000 / 16400 = 0.609756...
	wantJain := (100.0 * 100.0) / (2.0 * (10.0*10.0 + 90.0*90.0))
	if len(fairness.ByResource) != 1 || fairness.ByResource[0].Resource != "cpu" ||
		fairness.ByResource[0].ActiveCQCount != 2 || math.Abs(fairness.ByResource[0].JainFairnessIndex-wantJain) > 1e-6 {
		t.Fatalf("Jain fairness mismatch: want %.6f, got %+v", wantJain, fairness)
	}

	// Direct JainFairnessIndex edge cases.
	if got := JainFairnessIndex([]float64{50, 50}); math.Abs(got-1.0) > 1e-9 {
		t.Errorf("equal allocations Jain: want 1.0, got %v", got)
	}
	if got := JainFairnessIndex([]float64{100, 0}); math.Abs(got-0.5) > 1e-9 {
		t.Errorf("1-of-2 allocation Jain: want 0.5, got %v", got)
	}
	if got := JainFairnessIndex([]float64{100, 0, 0, 0}); math.Abs(got-0.25) > 1e-9 {
		t.Errorf("1-of-4 allocation Jain: want 0.25, got %v", got)
	}
	if got := JainFairnessIndex([]float64{0, 0}); math.Abs(got-1.0) > 1e-9 {
		t.Errorf("all-zero allocation Jain: want 1.0, got %v", got)
	}
	if got := JainFairnessIndex(nil); got != 0.0 {
		t.Errorf("empty Jain: want 0.0, got %v", got)
	}
}

func TestMultiKueueQuotaNoBackwardFillBeforeWorkerFirstSample(t *testing.T) {
	// worker-01 starts at t=100 (100% util at 100, 110, 120).
	// worker-02's first observed scrape is wFirst = 110 (100% at 110, 0% at 120).
	// worker-02 MUST NOT be backward-filled into t=100!
	bundle := &MultiKueueMetricsBundle{
		StartEpoch: 100,
		EndEpoch:   120,
		Step:       10,
		Workers: map[string]*ChamberMetricsPayload{
			"worker-01": {
				Name:      "worker-01",
				Namespace: "mk-w1",
				RangeByName: map[string][]Series{
					"kueue_cluster_queue_nominal_quota": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {110, "10"}, {120, "10"}}},
					},
					"kueue_cluster_queue_resource_usage": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {110, "10"}, {120, "10"}}},
					},
				},
			},
			"worker-02": {
				Name:      "worker-02",
				Namespace: "mk-w2",
				RangeByName: map[string][]Series{
					"kueue_cluster_queue_nominal_quota": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{110, "10"}, {120, "10"}}},
					},
					"kueue_cluster_queue_resource_usage": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{110, "10"}, {120, "0"}}},
					},
				},
			},
		},
	}

	rows := AggregateWorkerQuotaUtilization(bundle)
	foundW2 := false
	foundFleet := false
	for _, r := range rows {
		if r[0] == "Worker: worker-02/cq" {
			foundW2 = true
			// Observed only at 110 (100%) and 120 (0%) -> AVG = 50.00% (old buggy backward-fill gave 66.67%!).
			if r[5] != "50.00%" {
				t.Errorf("worker-02 must not backward-fill into t=100: want AVG 50.00%%, got %v", r)
			}
		}
		if r[0] == "Worker Fleet Total (All)" {
			foundFleet = true
			// t=100: worker-01 only (10/10=100%); t=110: both (20/20=100%); t=120: both (10/20=50%) -> AVG = 83.33%.
			if r[5] != "83.33%" {
				t.Errorf("fleet total must exclude worker-02 before wFirst=110: want AVG 83.33%%, got %v", r)
			}
		}
	}
	if !foundW2 || !foundFleet {
		t.Fatalf("missing expected rows: %+v", rows)
	}
}

func TestMultiKueueQuotaPreStartValBeforeWorkerFirstSample(t *testing.T) {
	// worker-01 starts at t=100 (10/16 at 100, 110, 120).
	// worker-02's first in-window scrape is wFirst=110 (staggered scrape), with pre-start
	// samples at t=95 (usage=8, quota=16). Both static quota and usage MUST carry preStartVal
	// into t=100 so Worker Fleet Total (All) is not understated (32 nominal quota, not 26.67).
	bundle := &MultiKueueMetricsBundle{
		StartEpoch: 100,
		EndEpoch:   120,
		Step:       10,
		Workers: map[string]*ChamberMetricsPayload{
			"worker-01": {
				Name:      "worker-01",
				Namespace: "mk-w1",
				RangeByName: map[string][]Series{
					"kueue_cluster_queue_nominal_quota": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "16"}, {110, "16"}, {120, "16"}}},
					},
					"kueue_cluster_queue_resource_usage": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "8"}, {110, "8"}, {120, "8"}}},
					},
				},
			},
			"worker-02": {
				Name:      "worker-02",
				Namespace: "mk-w2",
				RangeByName: map[string][]Series{
					"kueue_cluster_queue_nominal_quota": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{95, "16"}, {110, "16"}, {120, "16"}}},
						// Live CQ present at wFirst=110 whose usage sample is omitted at wFirst=110.
						{Metric: map[string]string{"cluster_queue": "cq-idle-wfirst", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{95, "8"}, {110, "8"}, {120, "8"}}},
						// Recreated CQ with pre-start sample but absent at wFirst=110 (seriesFirst=120) must NOT fill at t=100.
						{Metric: map[string]string{"cluster_queue": "cq-recreated", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{95, "4"}, {120, "4"}}},
						// Deleted CQ with pre-start sample only must NOT fill at t=100.
						{Metric: map[string]string{"cluster_queue": "cq-deleted", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{95, "4"}}},
					},
					"kueue_cluster_queue_resource_usage": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{95, "8"}, {110, "8"}, {120, "8"}}},
						{Metric: map[string]string{"cluster_queue": "cq-idle-wfirst", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{95, "3"}, {120, "3"}}},
						{Metric: map[string]string{"cluster_queue": "cq-recreated", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{95, "2"}, {120, "2"}}},
						{Metric: map[string]string{"cluster_queue": "cq-deleted", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{95, "2"}}},
					},
				},
			},
		},
	}

	merged := mergeWorkerQuotaSeries(bundle)
	findSeries := func(metric, cq string) []SamplePair {
		for _, s := range merged[metric] {
			if s.Metric["cluster_queue"] == cq {
				return s.Values
			}
		}
		return nil
	}
	wantFull16 := []SamplePair{{100, "16"}, {110, "16"}, {120, "16"}}
	wantFull8 := []SamplePair{{100, "8"}, {110, "8"}, {120, "8"}}
	if got := findSeries("kueue_cluster_queue_nominal_quota", "worker-02/cq"); fmt.Sprint(got) != fmt.Sprint(wantFull16) {
		t.Errorf("worker-02/cq nominal quota = %v, want %v", got, wantFull16)
	}
	if got := findSeries("kueue_cluster_queue_resource_usage", "worker-02/cq"); fmt.Sprint(got) != fmt.Sprint(wantFull8) {
		t.Errorf("worker-02/cq usage = %v, want %v", got, wantFull8)
	}
	wantRecreated := []SamplePair{{120, "4"}}
	if got := findSeries("kueue_cluster_queue_nominal_quota", "worker-02/cq-recreated"); fmt.Sprint(got) != fmt.Sprint(wantRecreated) {
		t.Errorf("worker-02/cq-recreated nominal quota = %v, want %v (must not fill when seriesFirst > wFirst)", got, wantRecreated)
	}
	wantRecreatedUsage := []SamplePair{{120, "2"}}
	if got := findSeries("kueue_cluster_queue_resource_usage", "worker-02/cq-recreated"); fmt.Sprint(got) != fmt.Sprint(wantRecreatedUsage) {
		t.Errorf("worker-02/cq-recreated usage = %v, want %v (must not emit preStartVal when static series absent at wFirst)", got, wantRecreatedUsage)
	}
	if got := findSeries("kueue_cluster_queue_resource_usage", "worker-02/cq-deleted"); len(got) != 0 {
		t.Errorf("worker-02/cq-deleted usage = %v, want empty (must not emit preStartVal for deleted CQ)", got)
	}
	wantIdleWFirstUsage := []SamplePair{{100, "3"}, {120, "3"}}
	if got := findSeries("kueue_cluster_queue_resource_usage", "worker-02/cq-idle-wfirst"); fmt.Sprint(got) != fmt.Sprint(wantIdleWFirstUsage) {
		t.Errorf("worker-02/cq-idle-wfirst usage = %v, want %v", got, wantIdleWFirstUsage)
	}

	// Usage preStartVal must NOT be emitted when the worker is down at gTS or had an outage in [StartEpoch, gTS).
	upAt := 105.0
	outageBundle := &MultiKueueMetricsBundle{
		StartEpoch: 100,
		EndEpoch:   120,
		Step:       5,
		WorkerOutageIntervals: map[string][]OutageInterval{
			"worker-02": {{DownAt: 100, UpAt: &upAt}},
		},
		Workers: map[string]*ChamberMetricsPayload{
			"worker-01": {
				Name:      "worker-01",
				Namespace: "mk-w1",
				RangeByName: map[string][]Series{
					"kueue_cluster_queue_nominal_quota": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "16"}, {105, "16"}, {110, "16"}, {120, "16"}}},
					},
				},
			},
			"worker-02": {
				Name:      "worker-02",
				Namespace: "mk-w2",
				RangeByName: map[string][]Series{
					"kueue_cluster_queue_nominal_quota": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{95, "16"}, {110, "16"}, {120, "16"}}},
					},
					"kueue_cluster_queue_resource_usage": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{95, "8"}, {110, "8"}, {120, "8"}}},
					},
				},
			},
		},
	}
	mergedOutage := mergeWorkerQuotaSeries(outageBundle)
	var gotQuota, gotUsage []SamplePair
	for _, s := range mergedOutage["kueue_cluster_queue_nominal_quota"] {
		if s.Metric["cluster_queue"] == "worker-02/cq" {
			gotQuota = s.Values
		}
	}
	for _, s := range mergedOutage["kueue_cluster_queue_resource_usage"] {
		if s.Metric["cluster_queue"] == "worker-02/cq" {
			gotUsage = s.Values
		}
	}
	wantQuotaOutage := []SamplePair{{100, "16"}, {105, "16"}, {110, "16"}, {120, "16"}}
	wantUsageOutage := []SamplePair{{110, "8"}, {120, "8"}}
	if fmt.Sprint(gotQuota) != fmt.Sprint(wantQuotaOutage) {
		t.Errorf("outage worker-02/cq nominal quota = %v, want %v", gotQuota, wantQuotaOutage)
	}
	if fmt.Sprint(gotUsage) != fmt.Sprint(wantUsageOutage) {
		t.Errorf("outage worker-02/cq usage = %v, want %v (must suppress preStartVal at down t=100 and post-outage t=105)", gotUsage, wantUsageOutage)
	}

	// A stale static sample observed during a later outage (t > wFirst) on a worker without
	// preStartVal must NOT poison preStartVal and leak backward into earlier online gTS < wFirst.
	lateOutageBundle := &MultiKueueMetricsBundle{
		StartEpoch: 100,
		EndEpoch:   120,
		Step:       10,
		OfflineWorkers: map[string]bool{
			"worker-02": true,
			"worker-03": true,
		},
		WorkerOutageIntervals: map[string][]OutageInterval{
			"worker-02": {{DownAt: 120}},
			"worker-03": {{DownAt: 100}},
		},
		Workers: map[string]*ChamberMetricsPayload{
			"worker-01": {
				Name:      "worker-01",
				Namespace: "mk-w1",
				RangeByName: map[string][]Series{
					"kueue_cluster_queue_nominal_quota": {
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "16"}, {110, "16"}, {120, "16"}}},
					},
				},
			},
			"worker-02": {
				Name:      "worker-02",
				Namespace: "mk-w2",
				RangeByName: map[string][]Series{
					"up": {
						{Metric: map[string]string{"job": "kueue-metrics"}, Values: []SamplePair{{110, "1"}, {120, "0"}}},
					},
					"kueue_cluster_queue_nominal_quota": {
						// No pre-start sample; live at wFirst=110; stale sample "99" at down t=120.
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{110, "16"}, {120, "99"}}},
					},
				},
			},
			"worker-03": {
				Name:      "worker-03",
				Namespace: "mk-w3",
				RangeByName: map[string][]Series{
					"kueue_cluster_queue_nominal_quota": {
						// Down throughout [100,120], no pre-start sample, earliest down sample at t=110.
						{Metric: map[string]string{"cluster_queue": "cq", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{110, "12"}}},
					},
				},
			},
		},
	}
	mergedLate := mergeWorkerQuotaSeries(lateOutageBundle)
	findLate := func(cq string) []SamplePair {
		for _, s := range mergedLate["kueue_cluster_queue_nominal_quota"] {
			if s.Metric["cluster_queue"] == cq {
				return s.Values
			}
		}
		return nil
	}
	wantLateW2 := []SamplePair{{110, "16"}, {120, "16"}}
	if got := findLate("worker-02/cq"); fmt.Sprint(got) != fmt.Sprint(wantLateW2) {
		t.Errorf("late-outage worker-02/cq nominal quota = %v, want %v (must not backfill t=100 from down t=120)", got, wantLateW2)
	}
	wantLateW3 := []SamplePair{{110, "12"}, {120, "12"}}
	if got := findLate("worker-03/cq"); fmt.Sprint(got) != fmt.Sprint(wantLateW3) {
		t.Errorf("down-only worker-03/cq nominal quota = %v, want %v (must not backfill t=100 before earliestDownTS=110)", got, wantLateW3)
	}
}

func TestEvictionsVsReclaimsLabelsAndPreemptedDueToCQReclaim(t *testing.T) {
	// Non-reclaim evictions (Deactivated, InClusterQueue) must NOT be counted as Total Reclaims;
	// PreemptedDueToClusterQueueReclaim MUST be attributed to Total Reclaims;
	// post-endEpoch events at t=130 must be ignored when end=120.
	rbn := map[string][]Series{
		"kueue_evicted_workloads_total": {
			{Metric: map[string]string{"reason": "Deactivated", "priority_class": "low"}, Values: []SamplePair{{100, "0"}, {115, "3"}, {130, "10"}}},
			{Metric: map[string]string{"reason": "Preempted", "underlying_cause": "InClusterQueue", "priority_class": "low"}, Values: []SamplePair{{100, "0"}, {115, "2"}}},
			{Metric: map[string]string{"reason": "PreemptedDueToClusterQueueReclaim", "priority_class": "low"}, Values: []SamplePair{{100, "0"}, {115, "4"}, {130, "9"}}},
		},
		"kueue_preempted_workloads_total": {
			{Metric: map[string]string{"reason": "InClusterQueue"}, Values: []SamplePair{{100, "0"}, {115, "2"}}},
			{Metric: map[string]string{"reason": "PreemptedDueToClusterQueueReclaim"}, Values: []SamplePair{{100, "0"}, {115, "4"}, {130, "9"}}},
		},
	}
	stats := ComputeEvictionsAndReclaimsStatsInWindow(rbn, 100, 120)
	if stats.TotalEvictions != 9 {
		t.Errorf("TotalEvictions bounded to [100,120]: want 9 (3+2+4), got %v", stats.TotalEvictions)
	}
	if stats.TotalReclaims != 4 || stats.ClusterQueueReclaim != 4 {
		t.Errorf("TotalReclaims must only count reclaim reasons (PreemptedDueToClusterQueueReclaim=4), got %+v", stats)
	}
	summary, breakdown := FormatEvictionsAndReclaimsRows(stats)
	if summary[0][0] != "Total Evictions" || summary[0][1] != "kueue_evicted_workloads_total" || summary[0][2] != "9" {
		t.Errorf("Total Evictions row mismatch: %v", summary[0])
	}
	if summary[1][0] != "Total Reclaims" || summary[1][1] != "kueue_preempted_workloads_total" || summary[1][2] != "4" || !strings.Contains(summary[1][3], "PreemptedDueToClusterQueueReclaim=4") {
		t.Errorf("Total Reclaims row mismatch: %v", summary[1])
	}
	foundReclaimBrk := false
	foundPreemptBrk := false
	for _, b := range breakdown {
		if b[0] == "Reclaim (by reason)" && b[1] == "reason=PreemptedDueToClusterQueueReclaim" && b[2] == "4" {
			foundReclaimBrk = true
		}
		if b[0] == "Preemption (by reason)" && b[1] == "reason=InClusterQueue" && b[2] == "2" {
			foundPreemptBrk = true
		}
	}
	if !foundReclaimBrk || !foundPreemptBrk {
		t.Errorf("expected separated Reclaim vs Preemption breakdown labels, got %+v", breakdown)
	}
}

func TestDispatchSummaryConsistencyAndEndEpochBounds(t *testing.T) {
	bundle := &MultiKueueMetricsBundle{
		StartEpoch: 100,
		EndEpoch:   200,
		Step:       1,
		Manager: &ChamberMetricsPayload{
			Name:      "manager",
			Namespace: "mk-mgr",
			RangeByName: map[string][]Series{
				"multikueue_workloads_dispatched_total": {
					{Metric: map[string]string{"cluster": "worker-01"}, Values: []SamplePair{{100, "0"}, {190, "9"}, {220, "99"}}},
					{Metric: map[string]string{"cluster": "worker-02"}, Values: []SamplePair{{100, "0"}, {190, "3"}, {220, "99"}}},
				},
				"multikueue_workloads_admitted_total": {
					{Metric: map[string]string{"cluster": "worker-01"}, Values: []SamplePair{{100, "0"}, {190, "9"}, {220, "99"}}},
					{Metric: map[string]string{"cluster": "worker-02"}, Values: []SamplePair{{100, "0"}, {190, "3"}, {220, "99"}}},
				},
			},
		},
		Workers: map[string]*ChamberMetricsPayload{
			"worker-01": {
				Name:      "worker-01",
				Namespace: "mk-w1",
				RangeByName: map[string][]Series{
					"kueue_admitted_workloads_total": {{Metric: map[string]string{"cluster_queue": "cq"}, Values: []SamplePair{{100, "0"}, {190, "9"}, {220, "50"}}}},
					"kueue_finished_workloads_total": {{Metric: map[string]string{"cluster_queue": "cq"}, Values: []SamplePair{{100, "0"}, {190, "9"}, {220, "50"}}}},
				},
			},
			"worker-02": {
				Name:      "worker-02",
				Namespace: "mk-w2",
				RangeByName: map[string][]Series{
					"kueue_admitted_workloads_total": {{Metric: map[string]string{"cluster_queue": "cq"}, Values: []SamplePair{{100, "0"}, {190, "3"}, {220, "50"}}}},
					"kueue_finished_workloads_total": {{Metric: map[string]string{"cluster_queue": "cq"}, Values: []SamplePair{{100, "0"}, {190, "3"}, {220, "50"}}}},
				},
			},
		},
	}

	_, ds := AggregateMultiKueueDispatchAndLoadBalance(bundle)
	if ds.TotalManagerAdmitted != 12 || ds.TotalWorkerFinished != 12 {
		t.Fatalf("expected post-endEpoch (220) counter jumps excluded: got %+v", ds)
	}
	if ds.MinWorkerShareCount != 3 || ds.MaxWorkerShareCount != 9 || ds.AvgWorkerShareCount != 6.0 {
		t.Errorf("share count stats mismatch: %+v", ds)
	}
	if ds.MinWorkerAdmitted != 3 || ds.MaxWorkerAdmitted != 9 || ds.AvgWorkerAdmitted != 6.0 {
		t.Errorf("compat admitted stats mismatch: %+v", ds)
	}
	if math.Abs(ds.ImbalanceRatio-1.5) > 1e-9 {
		t.Errorf("ImbalanceRatio: want 1.5 (9/6), got %v", ds.ImbalanceRatio)
	}

	// Zero-share worker must produce finite JSON-serializable ImbalanceRatio (never +Inf/NaN).
	bundle.Manager.RangeByName["multikueue_workloads_admitted_total"][1].Values = []SamplePair{{100, "0"}, {190, "0"}}
	_, dsZero := AggregateMultiKueueDispatchAndLoadBalance(bundle)
	if math.Abs(dsZero.ImbalanceRatio-2.0) > 1e-9 {
		t.Errorf("zero-min ImbalanceRatio: want 2.0 (9/4.5), got %v", dsZero.ImbalanceRatio)
	}
	if _, err := json.Marshal(dsZero); err != nil {
		t.Fatalf("DispatchSummary must marshal cleanly to JSON: %v", err)
	}
}

func TestFormatSaturationMemorySecondsAndSIUnitsNoBCollision(t *testing.T) {
	acc := NewSaturationAccumulator()
	acc.EffResSecCompleted["memory"] = 1536.0 // 1.50 TiB-s
	acc.EffResSecCompleted["cpu"] = 2.5e9     // 2.50G core-s
	acc.EffResSecCompleted["nvidia.com/gpu"] = 5e6
	capRes := map[string]float64{
		"memory":         2048.0,
		"cpu":            5.0e9,
		"nvidia.com/gpu": 1.0e7,
	}
	avgCap := map[string]float64{
		"memory":         20.48,
		"cpu":            5.0e7,
		"nvidia.com/gpu": 1.0e5,
	}
	rows, _ := FormatSaturationReport(capRes, avgCap, acc, 100.0)
	byRes := map[string]string{}
	for _, r := range rows {
		byRes[r[0]] = r[6]
	}
	if byRes["memory"] != "1.50 / 2.00 TiB-s" {
		t.Errorf("memory TiB-s formatting: want '1.50 / 2.00 TiB-s', got %q", byRes["memory"])
	}
	if byRes["cpu"] != "2.50G / 5.00G core-s" {
		t.Errorf("cpu G core-s formatting: want '2.50G / 5.00G core-s', got %q", byRes["cpu"])
	}
	if byRes["nvidia.com/gpu"] != "5.00M / 10.00M gpu-s" {
		t.Errorf("gpu M gpu-s formatting: want '5.00M / 10.00M gpu-s', got %q", byRes["nvidia.com/gpu"])
	}

	// Huge memory-seconds (PiB-s and EiB-s) must NEVER contain "B GiB-s".
	for _, tc := range []struct {
		used, cap float64
		wantUnit  string
	}{
		{2.0 * 1024 * 1024, 4.0 * 1024 * 1024, "PiB-s"},
		{2.0 * 1024 * 1024 * 1024, 4.0 * 1024 * 1024 * 1024, "EiB-s"},
	} {
		got := formatMemorySecondsPair(tc.used, tc.cap)
		if !strings.HasSuffix(got, tc.wantUnit) || strings.Contains(got, "B GiB-s") {
			t.Errorf("formatMemorySecondsPair(%v, %v) = %q, want suffix %q without B collision", tc.used, tc.cap, got, tc.wantUnit)
		}
	}
}

func TestPrioritySortKeyTokenBoundaryAndNegation(t *testing.T) {
	cases := []struct {
		name     string
		wantTier int
	}{
		{"non-critical", 4},
		{"non_critical", 4},
		{"not-critical", 4},
		{"non-urgent", 4},
		{"not-high", 4},
		{"non-critical-low", 3},
		{"webgpu", 4},
		{"subgraph", 4},
		{"subgraph-eval", 4},
		{"critical", 0},
		{"prod-critical", 0},
		{"bg-batch", 3},
		{"team/bg.worker", 3},
		{"medium-tier", 2},
		{"prio-train-high", 1},
	}
	for _, tc := range cases {
		tier, _ := PrioritySortKey(tc.name)
		if tier != tc.wantTier {
			t.Errorf("PrioritySortKey(%q): want tier %d, got %d", tc.name, tc.wantTier, tier)
		}
	}
}

func TestTypedSnapshotLimitDefaultingAndStarvationAndSingleChamberJSONOut(t *testing.T) {
	// Typed snapshot with:
	// - Pod template using limits-only (tests schema.ExtractTypedPodResources limit->request defaulting)
	// - WorkloadPriorityClasses overriding name heuristic (zebra-p1=500 > critical-p2=10)
	// - 1 admitted workload (wait=5s), 2 unadmitted workloads (waits 90s and 40s), 1 deactivated workload (ignored)
	wlAdmitted := makeWorkload("wl-adm", "ai-lab",
		[]kueuev1beta2.PodSet{
			{
				Name:  "main",
				Count: 1,
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{AnnPodExecTime: "50"}},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{
								Name: "c",
								// Limits-only: ExtractTypedPodResources defaults requests from limits!
								Resources: corev1.ResourceRequirements{
									Limits: corev1.ResourceList{
										corev1.ResourceCPU:    resource.MustParse("2"),
										corev1.ResourceMemory: resource.MustParse("4Gi"),
									},
								},
							},
						},
					},
				},
			},
		},
		[]metav1.Condition{
			makeCond("Admitted", metav1.ConditionTrue, 105, "", ""),
			makeCond("Finished", metav1.ConditionTrue, 155, "Succeeded", ""),
		},
		func(w *kueuev1beta2.Workload) {
			w.CreationTimestamp = epochTime(100)
			w.Spec.PriorityClassRef = &kueuev1beta2.PriorityClassRef{Name: "zebra-p1"}
		},
	)

	wlStarvedLong := makeWorkload("wl-starve-long", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "2", nil, nil)},
		nil,
		func(w *kueuev1beta2.Workload) { w.CreationTimestamp = epochTime(110) },
	)
	wlStarvedShort := makeWorkload("wl-starve-short", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "2", nil, nil)},
		[]metav1.Condition{makeCond("Admitted", metav1.ConditionFalse, 0, "", "")},
		func(w *kueuev1beta2.Workload) { w.CreationTimestamp = epochTime(160) },
	)
	inactiveFlag := false
	wlDeactivated := makeWorkload("wl-deactivated", "ai-lab",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "2", nil, nil)},
		nil,
		func(w *kueuev1beta2.Workload) {
			w.CreationTimestamp = epochTime(100)
			w.Spec.Active = &inactiveFlag
		},
	)

	snap := &k8sclient.ClusterSnapshot{
		Nodes: []corev1.Node{makeNode("n1", "4", "8Gi", 90, 0)},
		PriorityClasses: map[string]int32{
			"zebra-p1":    500,
			"critical-p2": 10,
		},
		Workloads: []kueuev1beta2.Workload{wlAdmitted, wlStarvedLong, wlStarvedShort, wlDeactivated},
		Pods:      []corev1.Pod{},
	}

	// Verify JSON round-trip via k8sclient.UnmarshalClusterSnapshot + limit->request defaulting.
	snapBytes, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal ClusterSnapshot: %v", err)
	}
	typedSnap, err := k8sclient.UnmarshalClusterSnapshot(snapBytes)
	if err != nil || typedSnap == nil || len(typedSnap.Nodes) != 1 || len(typedSnap.Workloads) != 4 || typedSnap.PriorityClasses["zebra-p1"] != 500 {
		t.Fatalf("UnmarshalClusterSnapshot unexpected result: %+v err=%v", typedSnap, err)
	}
	comp := ComputeSaturationComponents(typedSnap, 100, 200)
	// 2 cores * 50s = 100 core-s out of 4*100=400 -> 25% CPU; 4Gi * 50s = 200 GiB-s.
	if comp == nil || math.Abs(comp.Acc.EffResSecCompleted["cpu"]-100.0) > 1e-6 || math.Abs(comp.Acc.EffResSecCompleted["memory"]-200.0) > 1e-6 {
		t.Fatalf("typed limit->request defaulting saturation mismatch: %+v", comp)
	}

	// Starvation summary: 2 active unadmitted (110 -> 90s, 160 -> 40s), deactivated excluded.
	starv := ComputeStarvationSummary(typedSnap, 100, 200)
	if starv == nil || starv.UnadmittedCount != 2 || math.Abs(starv.MaxUnadmittedWaitSec-90.0) > 1e-6 {
		t.Fatalf("StarvationSummary mismatch: want count=2 maxWait=90s, got %+v", starv)
	}

	// End-to-end RunSingleChamberReport with JSONOut, post-end cleanup leak guard,
	// Section 5.1 Jain fairness, Section 5.2 WorkloadPriorityClass sorting + 5.2b exact wait times,
	// Section 5.4 starvation.
	fake := &fakePromQuerier{
		rangeData: []Series{
			{
				Metric: map[string]string{"__name__": "kueue_cluster_queue_nominal_quota", "cluster_queue": "cq-1", "flavor": "f", "resource": "cpu"},
				Values: []SamplePair{{100, "10"}, {150, "10"}, {200, "10"}},
			},
			{
				Metric: map[string]string{"__name__": "kueue_cluster_queue_nominal_quota", "cluster_queue": "cq-2", "flavor": "f", "resource": "cpu"},
				Values: []SamplePair{{100, "10"}, {150, "10"}, {200, "10"}},
			},
			{
				Metric: map[string]string{"__name__": "kueue_cluster_queue_resource_usage", "cluster_queue": "cq-1", "flavor": "f", "resource": "cpu"},
				Values: []SamplePair{{100, "10"}, {150, "10"}, {200, "10"}},
			},
			{
				Metric: map[string]string{"__name__": "kueue_cluster_queue_resource_usage", "cluster_queue": "cq-2", "flavor": "f", "resource": "cpu"},
				Values: []SamplePair{{100, "0"}, {150, "0"}, {200, "0"}},
			},
			// cq-2 had pending demand during the window -> legitimately starved competitor in Jain's index.
			{
				Metric: map[string]string{"__name__": "kueue_pending_workloads", "cluster_queue": "cq-2", "status": "active"},
				Values: []SamplePair{{100, "1"}, {150, "1"}, {200, "1"}},
			},
			{
				Metric: map[string]string{"__name__": "kueue_evicted_workloads_total", "reason": "Deactivated"},
				// Only occurs at t=210 (after QueryEndEpoch=203 cleanup!) -> MUST NOT leak into Section 5.3!
				Values: []SamplePair{{210, "5"}},
			},
			{
				Metric: map[string]string{"__name__": "kueue_finished_workloads_total", "cluster_queue": "cq-1"},
				// Arrives on the final Prometheus scrape flush at t=202 (between EndEpoch=200 and QueryEndEpoch=203).
				Values: []SamplePair{{202, "4"}},
			},
		},
		endInstant: []Series{
			{Metric: map[string]string{"__name__": "kueue_admission_wait_time_seconds_bucket", "priority_class": "critical-p2", "le": "10"}, Value: &SamplePair{201, "1"}},
			{Metric: map[string]string{"__name__": "kueue_admission_wait_time_seconds_bucket", "priority_class": "critical-p2", "le": "+Inf"}, Value: &SamplePair{201, "1"}},
			{Metric: map[string]string{"__name__": "kueue_admission_wait_time_seconds_sum", "priority_class": "critical-p2"}, Value: &SamplePair{201, "8"}},
			{Metric: map[string]string{"__name__": "kueue_admission_wait_time_seconds_count", "priority_class": "critical-p2"}, Value: &SamplePair{201, "1"}},
			{Metric: map[string]string{"__name__": "kueue_admission_wait_time_seconds_bucket", "priority_class": "zebra-p1", "le": "10"}, Value: &SamplePair{201, "1"}},
			{Metric: map[string]string{"__name__": "kueue_admission_wait_time_seconds_bucket", "priority_class": "zebra-p1", "le": "+Inf"}, Value: &SamplePair{201, "1"}},
			{Metric: map[string]string{"__name__": "kueue_admission_wait_time_seconds_sum", "priority_class": "zebra-p1"}, Value: &SamplePair{201, "5"}},
			{Metric: map[string]string{"__name__": "kueue_admission_wait_time_seconds_count", "priority_class": "zebra-p1"}, Value: &SamplePair{201, "1"}},
		},
	}

	jsonPath := filepath.Join(t.TempDir(), "out", "single-report.json")
	opts := DefaultSingleChamberReportOptions()
	opts.Namespace = "chamber-json"
	opts.StartEpoch = 100
	opts.EndEpoch = 200
	opts.QueryEndEpoch = 203
	opts.JobSetCount = 4
	opts.TotalPods = 4
	opts.Snapshot = snap
	opts.JSONOut = jsonPath
	opts.PromClientFactory = func(_ context.Context, _ PrometheusClientOptions) PromQuerier { return fake }

	var buf bytes.Buffer
	if err := RunSingleChamberReport(context.Background(), opts, &buf); err != nil {
		t.Fatalf("RunSingleChamberReport failed: %v", err)
	}
	textOut := buf.String()
	for _, want := range []string{
		"Jain's Fairness Index (equal-weight utilization ratio across nominal-quota CQs with demand): cpu=0.5000 (n=2)",
		"-- 5.2b. First-Admission Wait Time from ClusterSnapshot Workloads",
		"Starvation: UnadmittedCount=2, MaxUnadmittedWaitSec=90.0s",
		"Wrote single-chamber metrics JSON to " + jsonPath,
	} {
		if !strings.Contains(textOut, want) {
			t.Errorf("report missing %q\nGOT:\n%s", want, textOut)
		}
	}

	raw, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("read JSONOut %s: %v", jsonPath, err)
	}
	var decoded SingleChamberReport
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal SingleChamberReport: %v", err)
	}
	if decoded.Metadata.ChamberNamespace != "chamber-json" || decoded.Metadata.DurationSec != 100.0 {
		t.Errorf("JSON metadata mismatch: %+v", decoded.Metadata)
	}
	// Section 5.2 Prometheus rows must sort zebra-p1 (500) before critical-p2 (10)!
	if len(decoded.WaitTimeByPriority) != 3 || decoded.WaitTimeByPriority[0][0] != "zebra-p1" || decoded.WaitTimeByPriority[1][0] != "critical-p2" {
		t.Errorf("Section 5.2 priority sort by WorkloadPriorityClass.Value failed: %+v", decoded.WaitTimeByPriority)
	}
	// Post-end eviction at t=210 must NOT leak -> Total Evictions == "0".
	if len(decoded.EvictionsSummary) == 0 || decoded.EvictionsSummary[0][2] != "0" {
		t.Errorf("post-endEpoch cleanup eviction leaked into JSON EvictionsSummary: %+v", decoded.EvictionsSummary)
	}
	if len(decoded.Fairness.ByResource) != 1 || math.Abs(decoded.Fairness.ByResource[0].JainFairnessIndex-0.5) > 1e-6 {
		t.Errorf("JSON fairness mismatch: %+v", decoded.Fairness)
	}
	if decoded.ExactWaitTimes == nil || decoded.ExactWaitTimes.Overall == nil || decoded.ExactWaitTimes.Overall.MaxSec != 5.0 {
		t.Errorf("JSON exactWaitTimes mismatch: %+v", decoded.ExactWaitTimes)
	}
	if decoded.Starvation == nil || decoded.Starvation.UnadmittedCount != 2 || decoded.Starvation.MaxUnadmittedWaitSec != 90.0 {
		t.Errorf("JSON starvation mismatch: %+v", decoded.Starvation)
	}
}

func TestQueryEndEpochIncludesFinalFlushScrapeAndExcludesLaterSamples(t *testing.T) {
	// Final counter scrape arrives at QueryEndEpoch=203 (after EndEpoch=200 when workloads finished);
	// a post-cleanup spike at t=210 (after QueryEndEpoch) must still be excluded.
	series := []Series{
		{
			Metric: map[string]string{"cluster_queue": "cq-a"},
			Values: []SamplePair{
				{Timestamp: 199.0, Value: "5"},
				{Timestamp: 202.0, Value: "8"}, // final scrape flush waited for by waitForPromScrape
				{Timestamp: 210.0, Value: "99"},
			},
		},
	}
	rows := ReportCounterWithQueryEnd(series, 100.0, 200.0, 203.0, 1.0, 30.0)
	if len(rows) != 1 || rows[0].TotalInc != "8.00" {
		t.Fatalf("ReportCounterWithQueryEnd TOTAL_INC = %+v, want 8.00 (including t=202 flush, excluding t=210)", rows)
	}
	// Short run where completions only appear on the post-end flush scrape must NOT print 0.00 across all rolling cols.
	flushOnly := []Series{
		{
			Metric: map[string]string{"cluster_queue": "cq-a"},
			Values: []SamplePair{{Timestamp: 121.0, Value: "8"}, {Timestamp: 130.0, Value: "99"}},
		},
	}
	shortRows := ReportCounterWithQueryEnd(flushOnly, 100.0, 119.5, 122.0, 1.0, 30.0)
	if len(shortRows) != 1 || shortRows[0].TotalInc != "8.00" || shortRows[0].P99 == "0.00" || shortRows[0].Avg == "0.00" {
		t.Fatalf("ReportCounterWithQueryEnd flush-only short run must reflect terminal completions in P99/AVG: %+v", shortRows)
	}

	// Idle 0-demand CQ must NOT be counted as starved in Jain's Fairness Index, and n=1 is suppressed.
	endIdle := 200.0
	_, idleFairness := ReportAggregatedQuotaUtilizationWithFairness(map[string][]Series{
		"kueue_cluster_queue_nominal_quota": {
			{Metric: map[string]string{"cluster_queue": "cq-busy", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {200, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq-idle", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {200, "10"}}},
		},
		"kueue_cluster_queue_resource_usage": {
			{Metric: map[string]string{"cluster_queue": "cq-busy", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {200, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq-idle", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "0"}, {200, "0"}}},
		},
	}, 100.0, &endIdle)
	if len(idleFairness.ByResource) != 0 {
		t.Fatalf("idle 0-demand CQ must not trigger bogus Jain fairness entry (and n=1 must be suppressed): %+v", idleFairness)
	}

	// Preempted/re-admitted workloads must be excluded from Section 5.2b first-admission wait times
	// so prior execution time does not contaminate admission wait time.
	pastExec := int32(10)
	waitSnap := &k8sclient.ClusterSnapshot{
		Workloads: []kueuev1beta2.Workload{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "wl-clean", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(100, 0).UTC())},
				Status: kueuev1beta2.WorkloadStatus{
					Conditions: []metav1.Condition{
						{Type: "Admitted", Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Unix(102, 0).UTC())},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "wl-preempted-readmitted", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(100, 0).UTC())},
				Status: kueuev1beta2.WorkloadStatus{
					AccumulatedPastExecutionTimeSeconds: &pastExec,
					Conditions: []metav1.Condition{
						{Type: "Evicted", Status: metav1.ConditionFalse, Reason: "Preempted", LastTransitionTime: metav1.NewTime(time.Unix(110, 0).UTC())},
						{Type: "Admitted", Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Unix(120, 0).UTC())},
					},
				},
			},
		},
	}
	wSum := ComputeExactWorkloadWaitTimes(waitSnap, 100, 200)
	if wSum == nil || wSum.Overall == nil || wSum.Overall.Count != 1 || wSum.Overall.MaxSec != 2.0 || wSum.ExcludedPreemptedCount != 1 {
		t.Fatalf("preempted/re-admitted workload contaminated Section 5.2b wait times: %+v", wSum)
	}

	// Same for MultiKueue dispatch summary when QueryEndEpoch > EndEpoch.
	bundle := &MultiKueueMetricsBundle{
		StartEpoch:    100.0,
		EndEpoch:      200.0,
		QueryEndEpoch: 203.0,
		Workers: map[string]*ChamberMetricsPayload{
			"worker-01": {
				Namespace: "mk-w1",
				RangeByName: map[string][]Series{
					"kueue_finished_workloads_total": series,
				},
			},
		},
	}
	_, summary := AggregateMultiKueueDispatchAndLoadBalance(bundle)
	if summary.TotalWorkerFinished != 8 {
		t.Fatalf("TotalWorkerFinished = %d, want 8 (including QueryEndEpoch flush, excluding t=210)", summary.TotalWorkerFinished)
	}
}

func TestGarbageCollectedServingAndPerResourceFairnessExclusions(t *testing.T) {
	// 1. GarbageCollected serving workload (Admitted=True, Finished=True, reason=GarbageCollected, 0 pods)
	// must NOT receive completed saturation credit.
	gcWL := makeWorkload("wl-gc", "ns",
		[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", nil, nil)},
		[]metav1.Condition{
			{Type: "Admitted", Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))},
			{Type: "Finished", Status: metav1.ConditionTrue, Reason: "GarbageCollected", Message: "Serving Deployment replica workload disappeared prior to completion", LastTransitionTime: metav1.NewTime(time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC))},
		},
	)
	res := ClassifyWorkloadForSaturation(&gcWL, nil, float64(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix()), float64(time.Date(2026, 1, 1, 0, 2, 0, 0, time.UTC).Unix()))
	if res.Outcome == "completed" || res.EffResSec["cpu"] > 0 {
		t.Fatalf("GarbageCollected serving workload must not be classified as completed with credit: %+v", res)
	}

	// 2. Per-resource pending demand: CPU-pending CQ must NOT contaminate nvidia.com/gpu Jain fairness.
	end := 200.0
	_, fairness := ReportAggregatedQuotaUtilizationWithFairness(map[string][]Series{
		"kueue_cluster_queue_nominal_quota": {
			{Metric: map[string]string{"cluster_queue": "cq-gpu", "flavor": "f", "resource": "nvidia.com/gpu"}, Values: []SamplePair{{100, "8"}, {200, "8"}}},
			{Metric: map[string]string{"cluster_queue": "cq-cpu-only", "flavor": "f", "resource": "nvidia.com/gpu"}, Values: []SamplePair{{100, "8"}, {200, "8"}}},
			{Metric: map[string]string{"cluster_queue": "cq-gpu", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "8"}, {200, "8"}}},
			{Metric: map[string]string{"cluster_queue": "cq-cpu-only", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "8"}, {200, "8"}}},
		},
		"kueue_cluster_queue_resource_usage": {
			{Metric: map[string]string{"cluster_queue": "cq-gpu", "flavor": "f", "resource": "nvidia.com/gpu"}, Values: []SamplePair{{100, "8"}, {200, "8"}}},
			{Metric: map[string]string{"cluster_queue": "cq-cpu-only", "flavor": "f", "resource": "nvidia.com/gpu"}, Values: []SamplePair{{100, "0"}, {200, "0"}}},
			{Metric: map[string]string{"cluster_queue": "cq-gpu", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "8"}, {200, "8"}}},
			{Metric: map[string]string{"cluster_queue": "cq-cpu-only", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "0"}, {200, "0"}}},
		},
		"kueue_pending_workloads": {
			{Metric: map[string]string{"cluster_queue": "cq-cpu-only"}, Values: []SamplePair{{150, "5"}}},
		},
		"kueue_cluster_queue_resource_pending": {
			{Metric: map[string]string{"cluster_queue": "cq-cpu-only", "resource": "cpu"}, Values: []SamplePair{{150, "16"}}},
		},
	}, 100.0, &end)
	for _, rf := range fairness.ByResource {
		if rf.Resource == "nvidia.com/gpu" {
			t.Fatalf("CPU-only pending demand contaminated nvidia.com/gpu Jain fairness: %+v", fairness)
		}
	}
	if len(fairness.ByResource) != 1 || fairness.ByResource[0].Resource != "cpu" || fairness.ByResource[0].ActiveCQCount != 2 {
		t.Fatalf("expected only cpu Jain fairness (n=2), got %+v", fairness)
	}

	// 3. ReportCounterWithQueryEnd must NOT widen the terminal 30s rolling window to 30s+(counterEnd-end).
	steadyVals := make([]SamplePair, 0, 110)
	for ts := 100; ts <= 205; ts++ {
		steadyVals = append(steadyVals, SamplePair{Timestamp: float64(ts), Value: strconv.Itoa(ts - 100)})
	}
	steadyRows := ReportCounterWithQueryEnd([]Series{{Metric: map[string]string{"cq": "a"}, Values: steadyVals}}, 100, 200, 205, 1.0, 30.0)
	if len(steadyRows) != 1 || steadyRows[0].P99 != "30.00" || steadyRows[0].Avg != "30.00" {
		t.Fatalf("steady 1/s counter inflated terminal 30s window: %+v, want P99=30.00 AVG=30.00", steadyRows)
	}

	// 4. Section 5.2b exclusions: deactivated workloads must not inflate ExcludedNotAdmittedCount,
	// and currently-evicted/pending-readmission workloads must count under ExcludedPreemptedCount.
	inactive := false
	exclSnap := &k8sclient.ClusterSnapshot{
		Workloads: []kueuev1beta2.Workload{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "wl-deactivated", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(105, 0).UTC())},
				Spec:       kueuev1beta2.WorkloadSpec{Active: &inactive},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "wl-evicted-pending", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(105, 0).UTC())},
				Status: kueuev1beta2.WorkloadStatus{
					Conditions: []metav1.Condition{
						{Type: "Admitted", Status: metav1.ConditionFalse, LastTransitionTime: metav1.NewTime(time.Unix(115, 0).UTC())},
						{Type: "Evicted", Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(time.Unix(115, 0).UTC())},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "wl-never-admitted", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(105, 0).UTC())},
			},
		},
	}
	exclSum := ComputeExactWorkloadWaitTimes(exclSnap, 100, 200)
	if exclSum == nil || exclSum.ExcludedPreemptedCount != 1 || exclSum.ExcludedNotAdmittedCount != 1 {
		t.Fatalf("Section 5.2b exclusion counts mismatch: %+v (want preempted=1, notAdmitted=1)", exclSum)
	}
}

func TestCounterQueryEndFallbackFairnessAndDeactivatedWaitStats(t *testing.T) {
	// 1. ReportCounterWithQueryEnd on 30s run (span == windowSec) with QueryEnd > End:
	// early completion at t=102 must NOT be dropped by shifting t=130 to 135!
	rows30s := ReportCounterWithQueryEnd([]Series{
		{
			Metric: map[string]string{"cluster_queue": "cq-a"},
			Values: []SamplePair{
				{Timestamp: 100.0, Value: "0"},
				{Timestamp: 102.0, Value: "1"},
				{Timestamp: 130.0, Value: "1"},
				{Timestamp: 135.0, Value: "1"},
			},
		},
	}, 100.0, 130.0, 135.0, 1.0, 30.0)
	if len(rows30s) != 1 || rows30s[0].TotalInc != "1.00" || rows30s[0].P50 != "1.00" || rows30s[0].P90 != "1.00" || rows30s[0].P99 != "1.00" || rows30s[0].Avg != "1.00" {
		t.Fatalf("30s run with no post-end increment diluted by trailing zero slot: got %+v, want TOTAL_INC=1.00 P50=P90=P99=AVG=1.00", rows30s)
	}

	// 2. Jain's Fairness Index:
	//   (a) resource=="pods" MUST fall back to kueue_pending_workloads even when
	//       kueue_cluster_queue_resource_pending exists (upstream Kueue never emits resource="pods").
	//   (b) Out-of-window kueue_cluster_queue_resource_pending (t=90 < start=100) must NOT suppress fallback.
	//   (c) Partial-CQ resource_pending must fall back per-CQ for CQs lacking in-window resource_pending.
	end := 200.0
	_, fairness := ReportAggregatedQuotaUtilizationWithFairness(map[string][]Series{
		"kueue_cluster_queue_nominal_quota": {
			{Metric: map[string]string{"cluster_queue": "cq-1", "flavor": "f", "resource": "pods"}, Values: []SamplePair{{100, "10"}, {200, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq-2", "flavor": "f", "resource": "pods"}, Values: []SamplePair{{100, "10"}, {200, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq-1", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {200, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq-3", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {200, "10"}}},
		},
		"kueue_cluster_queue_resource_usage": {
			{Metric: map[string]string{"cluster_queue": "cq-1", "flavor": "f", "resource": "pods"}, Values: []SamplePair{{100, "10"}, {200, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq-2", "flavor": "f", "resource": "pods"}, Values: []SamplePair{{100, "0"}, {200, "0"}}},
			{Metric: map[string]string{"cluster_queue": "cq-1", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {200, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq-3", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "0"}, {200, "0"}}},
		},
		"kueue_pending_workloads": {
			{Metric: map[string]string{"cluster_queue": "cq-2"}, Values: []SamplePair{{150, "3"}}},
			{Metric: map[string]string{"cluster_queue": "cq-3"}, Values: []SamplePair{{150, "2"}}},
		},
		"kueue_cluster_queue_resource_pending": {
			// In-window cpu=0 for cq-2 (so pods still falls back to pending_workloads), and
			// out-of-window sample at t=90 for cq-3 (so cq-3 falls back to pending_workloads for cpu).
			{Metric: map[string]string{"cluster_queue": "cq-2", "resource": "cpu"}, Values: []SamplePair{{150, "0"}}},
			{Metric: map[string]string{"cluster_queue": "cq-3", "resource": "cpu"}, Values: []SamplePair{{90, "0"}}},
		},
	}, 100.0, &end)
	gotFairByRes := map[string]ResourceFairness{}
	for _, rf := range fairness.ByResource {
		gotFairByRes[rf.Resource] = rf
	}
	if rf, ok := gotFairByRes["pods"]; !ok || rf.ActiveCQCount != 2 || math.Abs(rf.JainFairnessIndex-0.5) > 1e-6 {
		t.Errorf("pods fairness broken when resource_pending exists: %+v", fairness.ByResource)
	}
	if rf, ok := gotFairByRes["cpu"]; !ok || rf.ActiveCQCount != 2 || math.Abs(rf.JainFairnessIndex-0.5) > 1e-6 {
		t.Errorf("cpu fairness broken on out-of-window/partial resource_pending: %+v", fairness.ByResource)
	}

	// 3. Section 5.2b wait stats:
	//   (a) Deactivated workload (Active=false) with latched Admitted=True + Evicted=True must be
	//       skipped completely (NOT inflating ExcludedPreemptedCount).
	//   (b) Preempted workload that subsequently Finished=True (e.g., timed out before re-admission)
	//       with Admitted=False MUST count in ExcludedPreemptedCount.
	inactive := false
	wSnap := &k8sclient.ClusterSnapshot{
		Workloads: []kueuev1beta2.Workload{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "wl-deactivated-latched-admitted", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(105, 0).UTC())},
				Spec:       kueuev1beta2.WorkloadSpec{Active: &inactive},
				Status: kueuev1beta2.WorkloadStatus{
					Conditions: []metav1.Condition{
						{Type: "Admitted", Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Unix(110, 0).UTC())},
						{Type: "Evicted", Status: metav1.ConditionTrue, Reason: "Deactivated", LastTransitionTime: metav1.NewTime(time.Unix(120, 0).UTC())},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "wl-preempted-then-finished", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(105, 0).UTC())},
				Status: kueuev1beta2.WorkloadStatus{
					Conditions: []metav1.Condition{
						{Type: "Admitted", Status: metav1.ConditionFalse, LastTransitionTime: metav1.NewTime(time.Unix(115, 0).UTC())},
						{Type: "Evicted", Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(time.Unix(115, 0).UTC())},
						{Type: "Finished", Status: metav1.ConditionTrue, Reason: "Failed", LastTransitionTime: metav1.NewTime(time.Unix(130, 0).UTC())},
					},
				},
			},
		},
	}
	wSum := ComputeExactWorkloadWaitTimes(wSnap, 100, 200)
	if wSum == nil || wSum.ExcludedPreemptedCount != 1 || wSum.ExcludedNotAdmittedCount != 0 {
		t.Fatalf("Section 5.2b latched-admitted deactivated / preempted-then-finished mismatch: %+v (want preempted=1, notAdmitted=0)", wSum)
	}
}

func TestResourcePendingFallbackAndCrossSectionWindowBoundaries(t *testing.T) {
	// 1. (Item 8) Jain's Fairness Index: when CQ has in-window kueue_cluster_queue_resource_pending
	// with cpu=0 (no gpu series at all) and kueue_pending_workloads > 0, it MUST NOT fall back to
	// kueue_pending_workloads for unrelated resources like nvidia.com/gpu!
	end := 200.0
	_, fair := ReportAggregatedQuotaUtilizationWithFairness(map[string][]Series{
		"kueue_cluster_queue_nominal_quota": {
			{Metric: map[string]string{"cluster_queue": "cq-gpu-1", "flavor": "f", "resource": "nvidia.com/gpu"}, Values: []SamplePair{{100, "8"}, {200, "8"}}},
			{Metric: map[string]string{"cluster_queue": "cq-gpu-2", "flavor": "f", "resource": "nvidia.com/gpu"}, Values: []SamplePair{{100, "8"}, {200, "8"}}},
			{Metric: map[string]string{"cluster_queue": "cq-cpu", "flavor": "f", "resource": "nvidia.com/gpu"}, Values: []SamplePair{{100, "8"}, {200, "8"}}},
		},
		"kueue_cluster_queue_resource_usage": {
			{Metric: map[string]string{"cluster_queue": "cq-gpu-1", "flavor": "f", "resource": "nvidia.com/gpu"}, Values: []SamplePair{{100, "8"}, {200, "8"}}},
			{Metric: map[string]string{"cluster_queue": "cq-gpu-2", "flavor": "f", "resource": "nvidia.com/gpu"}, Values: []SamplePair{{100, "8"}, {200, "8"}}},
			{Metric: map[string]string{"cluster_queue": "cq-cpu", "flavor": "f", "resource": "nvidia.com/gpu"}, Values: []SamplePair{{100, "0"}, {200, "0"}}},
		},
		"kueue_pending_workloads": {
			{Metric: map[string]string{"cluster_queue": "cq-cpu"}, Values: []SamplePair{{150, "2"}}},
		},
		"kueue_cluster_queue_resource_pending": {
			{Metric: map[string]string{"cluster_queue": "cq-cpu", "resource": "cpu"}, Values: []SamplePair{{150, "0"}}},
		},
	}, 100.0, &end)
	if len(fair.ByResource) != 1 || fair.ByResource[0].Resource != "nvidia.com/gpu" || fair.ByResource[0].ActiveCQCount != 2 || math.Abs(fair.ByResource[0].JainFairnessIndex-1.0) > 1e-6 {
		t.Errorf("cq-cpu with cpu=0 resource_pending contaminated nvidia.com/gpu JFI: %+v (want ActiveCQCount=2 JFI=1.0)", fair.ByResource)
	}

	// 2. (Item 9) ReportCounterWithQueryEnd:
	//   (a) Post-end flush within (end, queryEnd] with queryEnd-end < windowSec IS captured.
	//   (b) Delayed scrape (queryEnd-end >= windowSec) does NOT append a disconnected slot.
	flushRows := ReportCounterWithQueryEnd([]Series{
		{
			Metric: map[string]string{"cluster_queue": "cq-a"},
			Values: []SamplePair{{100.0, "0"}, {119.5, "0"}, {121.0, "8"}},
		},
	}, 100.0, 119.5, 122.0, 1.0, 30.0)
	if len(flushRows) != 1 || flushRows[0].TotalInc != "8.00" || flushRows[0].P99 == "0.00" || flushRows[0].Avg == "0.00" {
		t.Errorf("short-run post-end flush lost: %+v", flushRows)
	}
	delayedRows := ReportCounterWithQueryEnd([]Series{
		{
			Metric: map[string]string{"cluster_queue": "cq-a"},
			Values: []SamplePair{{100.0, "0"}, {102.0, "1"}, {130.0, "1"}, {170.0, "2"}},
		},
	}, 100.0, 130.0, 170.0, 1.0, 30.0)
	if len(delayedRows) != 1 || delayedRows[0].P50 != "1.00" || delayedRows[0].Avg != "1.00" {
		t.Errorf("delayed scrape (queryEnd-end>=windowSec) polluted rolling window stats: %+v", delayedRows)
	}

	// 3. (Item 11) Cross-section consistency:
	//   (a) Deactivated never-admitted workload -> Saturation classifies out_of_window (not pending).
	//   (b) Preempted workload re-admitted at endEpoch+1s -> WaitStats counts ExcludedPreemptedCount=1.
	//   (c) Unadmitted workload created at tCreated == endEpoch -> Starvation counts UnadmittedCount=1.
	inactive := false
	deactWL := kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl-deact-never-admitted", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(110, 0).UTC())},
		Spec:       kueuev1beta2.WorkloadSpec{Active: &inactive},
	}
	cls := classifyTypedWorkloadForSaturation(&deactWL, nil, 100, 200)
	if cls.Outcome != "out_of_window" {
		t.Errorf("deactivated never-admitted workload classified as %q, want out_of_window", cls.Outcome)
	}

	preemptReAdmitAfterEnd := kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl-preempt-readmit-after-end", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(120, 0).UTC())},
		Status: kueuev1beta2.WorkloadStatus{
			Conditions: []metav1.Condition{
				{Type: "Evicted", Status: metav1.ConditionFalse, Reason: "Preempted", LastTransitionTime: metav1.NewTime(time.Unix(150, 0).UTC())},
				{Type: "Admitted", Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Unix(201, 0).UTC())},
			},
		},
	}
	unadmittedAtBoundary := kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl-at-end-boundary", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(200, 0).UTC())},
	}
	snap := &k8sclient.ClusterSnapshot{Workloads: []kueuev1beta2.Workload{deactWL, preemptReAdmitAfterEnd, unadmittedAtBoundary}}
	ws := ComputeExactWorkloadWaitTimes(snap, 100, 200)
	if ws == nil || ws.ExcludedPreemptedCount != 1 || ws.ExcludedNotAdmittedCount != 1 {
		t.Errorf("wait stats cross-section mismatch: %+v (want preempted=1, notAdmitted=1)", ws)
	}
	starv := ComputeStarvationSummary(snap, 100, 200)
	// preemptReAdmitAfterEnd was re-admitted after endEpoch (overwriting both Admitted and Evicted
	// timestamps), so it must NOT be counted or inflate MaxUnadmittedWaitSec with prior runtime.
	// Only unadmittedAtBoundary (created at t=200) is counted with 0s wait.
	if starv == nil || starv.UnadmittedCount != 1 || starv.MaxUnadmittedWaitSec != 0.0 {
		t.Errorf("starvation boundary mismatch at endEpoch=200: %+v (want UnadmittedCount=1 MaxUnadmittedWaitSec=0)", starv)
	}
	starvBoundaryOnly := ComputeStarvationSummary(&k8sclient.ClusterSnapshot{Workloads: []kueuev1beta2.Workload{deactWL, unadmittedAtBoundary}}, 100, 200)
	if starvBoundaryOnly == nil || starvBoundaryOnly.UnadmittedCount != 1 {
		t.Errorf("starvation boundary mismatch at tCreated==endEpoch: %+v (want UnadmittedCount=1)", starvBoundaryOnly)
	}
}

func TestWindowBoundaryParityAndOutOfWindowQuotaSeriesFiltering(t *testing.T) {
	// 1. (Item #6) Window boundary and interruption parity across Saturation, WaitStats, and Starvation:
	//   (a) Workload created AFTER endEpoch -> Saturation returns out_of_window (not pending).
	//   (b) Unadmitted workload with Evicted=False (Reason=Preempted) -> Saturation returns excluded_interrupted.
	//   (c) Non-preempted workload created inside window and admitted AFTER endEpoch (no active pods):
	//       - Saturation returns pending (not admitted_pending_pods),
	//       - WaitStats increments ExcludedNotAdmittedCount,
	//       - Starvation counts UnadmittedCount.
	postWindowWL := kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl-post-window", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(210, 0).UTC())},
	}
	if cls := classifyTypedWorkloadForSaturation(&postWindowWL, nil, 100, 200); cls.Outcome != "out_of_window" {
		t.Errorf("post-window workload classified as %q, want out_of_window", cls.Outcome)
	}

	evictedFalsePreempted := kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl-evicted-false-preempt", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(110, 0).UTC())},
		Status: kueuev1beta2.WorkloadStatus{
			Conditions: []metav1.Condition{
				{Type: "Evicted", Status: metav1.ConditionFalse, Reason: "Preempted", LastTransitionTime: metav1.NewTime(time.Unix(140, 0).UTC())},
				{Type: "Admitted", Status: metav1.ConditionFalse, Reason: "Evicted", LastTransitionTime: metav1.NewTime(time.Unix(140, 0).UTC())},
			},
		},
	}
	if cls := classifyTypedWorkloadForSaturation(&evictedFalsePreempted, nil, 100, 200); cls.Outcome != "excluded_interrupted" {
		t.Errorf("unadmitted Evicted=False(Preempted) workload classified as %q, want excluded_interrupted", cls.Outcome)
	}

	admittedAfterEnd := kueuev1beta2.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl-admit-after-end", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(120, 0).UTC())},
		Status: kueuev1beta2.WorkloadStatus{
			Conditions: []metav1.Condition{
				{Type: "Admitted", Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Unix(205, 0).UTC())},
			},
		},
	}
	if cls := classifyTypedWorkloadForSaturation(&admittedAfterEnd, []*corev1.Pod{{Status: corev1.PodStatus{Phase: corev1.PodPending}}}, 100, 200); cls.Outcome != "pending" {
		t.Errorf("workload admitted after endEpoch classified as %q, want pending (not admitted_pending_pods)", cls.Outcome)
	}

	snap := &k8sclient.ClusterSnapshot{Workloads: []kueuev1beta2.Workload{postWindowWL, admittedAfterEnd}}
	ws := ComputeExactWorkloadWaitTimes(snap, 100, 200)
	if ws == nil || ws.ExcludedNotAdmittedCount != 1 || ws.ExcludedPreemptedCount != 0 {
		t.Errorf("WaitStats for workload admitted after endEpoch = %+v, want ExcludedNotAdmittedCount=1", ws)
	}
	starv := ComputeStarvationSummary(snap, 100, 200)
	if starv == nil || starv.UnadmittedCount != 1 || math.Abs(starv.MaxUnadmittedWaitSec-80.0) > 1e-6 {
		t.Errorf("Starvation for workload admitted after endEpoch = %+v, want UnadmittedCount=1 MaxUnadmittedWaitSec=80", starv)
	}

	// 2. (Item #12) indexQuotaSeriesByResource must NOT insert an entity with only out-of-window or NaN samples.
	end := 200.0
	resMap, entitiesByRes := indexQuotaSeriesByResource([]Series{
		{
			Metric: map[string]string{"cluster_queue": "cq-live", "flavor": "f", "resource": "cpu"},
			Values: []SamplePair{{150, "4"}},
		},
		{
			Metric: map[string]string{"cluster_queue": "cq-out-of-window", "flavor": "f", "resource": "cpu"},
			Values: []SamplePair{{50, "4"}, {250, "4"}},
		},
		{
			Metric: map[string]string{"cluster_queue": "cq-nan-only", "flavor": "f", "resource": "cpu"},
			Values: []SamplePair{{150, "NaN"}, {160, "+Inf"}},
		},
		{
			Metric: map[string]string{"cluster_queue": "cq-ghost-res", "flavor": "f", "resource": "nvidia.com/gpu"},
			Values: []SamplePair{{50, "8"}},
		},
	}, 100.0, "cluster_queue", &end, false, nil, false)
	if _, ok := entitiesByRes["cpu"]["cq-live"]; !ok {
		t.Errorf("expected cq-live in entitiesByRes[cpu]")
	}
	if _, leaked := entitiesByRes["cpu"]["cq-out-of-window"]; leaked {
		t.Errorf("out-of-window CQ leaked into entitiesByRes[cpu]")
	}
	if _, leaked := entitiesByRes["cpu"]["cq-nan-only"]; leaked {
		t.Errorf("NaN/Inf-only CQ leaked into entitiesByRes[cpu]")
	}
	if _, leaked := resMap["nvidia.com/gpu"]; leaked {
		t.Errorf("out-of-window resource leaked into resMap")
	}
}

func TestPostEndParityMultiKueueConcurrentErrOutAndCohortCycles(t *testing.T) {
	// 1. (#12) Cross-section parity at endEpoch and for workloads admitted-and-finished after endEpoch.
	mkWL := func(name string, created, admit, finish float64, conds ...metav1.Condition) *kueuev1beta2.Workload {
		var allConds []metav1.Condition
		if admit >= 0 {
			allConds = append(allConds, makeCond("Admitted", metav1.ConditionTrue, admit, "", ""))
		}
		if finish >= 0 {
			allConds = append(allConds, makeCond("Finished", metav1.ConditionTrue, finish, "Succeeded", ""))
		}
		allConds = append(allConds, conds...)
		wl := makeWorkload(name, "ns",
			[]kueuev1beta2.PodSet{makePodSet("main", 1, "4", nil, nil)},
			allConds,
			func(w *kueuev1beta2.Workload) { w.CreationTimestamp = epochTime(created) },
		)
		return &wl
	}
	succPodAfter := []*corev1.Pod{{
		ObjectMeta: metav1.ObjectMeta{Name: "p-succ", Namespace: "ns"},
		Status:     corev1.PodStatus{Phase: corev1.PodSucceeded, StartTime: epochTimePtr(205)},
	}}
	if cls := ClassifyWorkloadForSaturation(mkWL("wl-af-tol", 120, 201, 202), nil, 100, 200); cls.Outcome != "pending" {
		t.Errorf("admitted+finished after endEpoch (within evalEndWithTol): got %q, want pending", cls.Outcome)
	}
	if cls := ClassifyWorkloadForSaturation(mkWL("wl-af-late", 120, 205, 210), succPodAfter, 100, 200); cls.Outcome != "pending" {
		t.Errorf("admitted+finished after endEpoch (past evalEndWithTol): got %q, want pending", cls.Outcome)
	}
	if cls := ClassifyWorkloadForSaturation(
		mkWL("wl-af-preempt", 120, 201, 205, makeCond("Evicted", metav1.ConditionFalse, 201, "Preempted", "")),
		nil, 100, 200,
	); cls.Outcome != "excluded_interrupted" {
		t.Errorf("preempted then re-admitted+finished after endEpoch: got %q, want excluded_interrupted", cls.Outcome)
	}
	if cls := ClassifyWorkloadForSaturation(mkWL("wl-post-created", 205, 206, 207), nil, 100, 200); cls.Outcome != "out_of_window" {
		t.Errorf("created after endEpoch: got %q, want out_of_window", cls.Outcome)
	}
	if dEff, dFull := RunningEffectiveDuration(200, 100, 200, nil); dEff != 0 || dFull != 0 || math.IsNaN(dEff) || math.IsNaN(dFull) {
		t.Errorf("RunningEffectiveDuration at endEpoch: got (%v, %v), want (0, 0)", dEff, dFull)
	}
	runPodAtEnd := []*corev1.Pod{{
		ObjectMeta: metav1.ObjectMeta{Name: "p-run", Namespace: "ns"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning, StartTime: epochTimePtr(200)},
	}}
	wlAtEnd := mkWL("wl-at-end", 120, 200, -1)
	if cls := ClassifyWorkloadForSaturation(wlAtEnd, nil, 100, 200); cls.Outcome != "active_at_end" || cls.EffResSec["cpu"] != 0 || math.IsNaN(cls.EffResSec["cpu"]) {
		t.Errorf("admitted at endEpoch (no pods): got %+v, want active_at_end with cpu=0", cls)
	}
	if cls := ClassifyWorkloadForSaturation(wlAtEnd, runPodAtEnd, 100, 200); cls.Outcome != "active_at_end" || cls.EffResSec["cpu"] != 0 || math.IsNaN(cls.EffResSec["cpu"]) {
		t.Errorf("admitted at endEpoch (running pod): got %+v, want active_at_end with cpu=0", cls)
	}
	if cls := ClassifyWorkloadForSaturation(mkWL("wl-at-end-fin-late", 120, 200, 205), succPodAfter, 100, 200); cls.Outcome != "active_at_end" || cls.EffResSec["cpu"] != 0 || math.IsNaN(cls.EffResSec["cpu"]) {
		t.Errorf("admitted at endEpoch, finished after evalEndWithTol: got %+v, want active_at_end with cpu=0", cls)
	}
	if cls := ClassifyWorkloadForSaturation(mkWL("wl-at-end-fin-tol", 120, 200, 201), nil, 100, 200); cls.Outcome != "completed" || cls.EffResSec["cpu"] != 0 || math.IsNaN(cls.EffResSec["cpu"]) {
		t.Errorf("admitted at endEpoch, finished within evalEndWithTol: got %+v, want completed with cpu=0", cls)
	}
	snap12 := &k8sclient.ClusterSnapshot{Workloads: []kueuev1beta2.Workload{
		*wlAtEnd,
		*mkWL("wl-af-late-2", 120, 205, 210),
	}}
	ws12 := ComputeExactWorkloadWaitTimes(snap12, 100, 200)
	if ws12 == nil || ws12.Overall == nil || ws12.Overall.Count != 1 || ws12.Overall.MaxSec != 80 || ws12.ExcludedNotAdmittedCount != 1 {
		t.Errorf("WaitStats parity at/after endEpoch: got %+v", ws12)
	}
	st12 := ComputeStarvationSummary(snap12, 100, 200)
	if st12 == nil || st12.UnadmittedCount != 1 || math.Abs(st12.MaxUnadmittedWaitSec-80.0) > 1e-6 {
		t.Errorf("Starvation parity at/after endEpoch: got %+v", st12)
	}

	// 2. (#13) ComputeStarvationSummary excludes post-end re-admitted preempted workloads and post-end evictions.
	pastExec := int32(60)
	starvSnap := &k8sclient.ClusterSnapshot{Workloads: []kueuev1beta2.Workload{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "wl-preempt-readmit", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(110, 0).UTC())},
			Status: kueuev1beta2.WorkloadStatus{
				AccumulatedPastExecutionTimeSeconds: &pastExec,
				Conditions: []metav1.Condition{
					{Type: "Evicted", Status: metav1.ConditionFalse, Reason: "Preempted", LastTransitionTime: metav1.NewTime(time.Unix(205, 0).UTC())},
					{Type: "Admitted", Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Unix(205, 0).UTC())},
				},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "wl-evicted-after-end", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(110, 0).UTC())},
			Status: kueuev1beta2.WorkloadStatus{
				Conditions: []metav1.Condition{
					{Type: "Admitted", Status: metav1.ConditionFalse, LastTransitionTime: metav1.NewTime(time.Unix(205, 0).UTC())},
					{Type: "Evicted", Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(time.Unix(205, 0).UTC())},
				},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "wl-evicted-before-end", Namespace: "ns", CreationTimestamp: metav1.NewTime(time.Unix(110, 0).UTC())},
			Status: kueuev1beta2.WorkloadStatus{
				Conditions: []metav1.Condition{
					{Type: "Admitted", Status: metav1.ConditionFalse, LastTransitionTime: metav1.NewTime(time.Unix(170, 0).UTC())},
					{Type: "Evicted", Status: metav1.ConditionTrue, Reason: "Preempted", LastTransitionTime: metav1.NewTime(time.Unix(170, 0).UTC())},
				},
			},
		},
	}}
	st13 := ComputeStarvationSummary(starvSnap, 100, 200)
	if st13 == nil || st13.UnadmittedCount != 1 || math.Abs(st13.MaxUnadmittedWaitSec-30.0) > 1e-6 {
		t.Errorf("Starvation #13 mismatch: got %+v, want UnadmittedCount=1 MaxUnadmittedWaitSec=30", st13)
	}

	// 3. (#14) indexQuotaSeriesByResource must not record recordCQCohort for out-of-window or NaN/Inf-only series.
	end := 200.0
	cqCohort := make(map[string]string)
	indexQuotaSeriesByResource([]Series{
		{Metric: map[string]string{"cluster_queue": "cq-1", "cohort": "stale-oow", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{50, "4"}, {250, "4"}}},
		{Metric: map[string]string{"cluster_queue": "cq-1", "cohort": "live", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{150, "4"}}},
		{Metric: map[string]string{"cluster_queue": "cq-1", "cohort": "poison-nan", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{160, "NaN"}, {170, "+Inf"}}},
		{Metric: map[string]string{"cluster_queue": "cq-oow", "cohort": "ghost", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{50, "4"}}},
		{Metric: map[string]string{"cluster_queue": "cq-nan", "cohort": "ghost", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{150, "NaN"}}},
	}, 100, "cluster_queue", &end, false, cqCohort, true)
	if cqCohort["cq-1"] != "live" || len(cqCohort) != 1 {
		t.Errorf("recordCQCohort poisoned by out-of-window/NaN series: got %+v, want map[cq-1:live]", cqCohort)
	}

	// 4. (#18) CollectMultiKueueMetrics synchronizes concurrent ErrOut writes to an unsynchronized *bytes.Buffer.
	badKC := filepath.Join(t.TempDir(), "bad.kubeconfig")
	if err := os.WriteFile(badKC, []byte("not: [valid: kubeconfig"), 0o600); err != nil {
		t.Fatalf("write bad kubeconfig: %v", err)
	}
	const numWorkers = 12
	targets := make([]WorkerTarget, 0, numWorkers)
	for i := 0; i < numWorkers; i++ {
		name := "worker-" + strconv.Itoa(i+1)
		wt := WorkerTarget{
			ClusterName:      name,
			ChamberNamespace: "ns-" + name,
		}
		if i < 4 {
			wt.KubeconfigPath = badKC
		}
		targets = append(targets, wt)
	}
	var errBuf bytes.Buffer
	var logBuf bytes.Buffer
	if _, err := CollectMultiKueueMetrics(context.Background(), MultiKueueCollectOptions{
		WorkerTargets: targets,
		StartEpoch:    100,
		EndEpoch:      200,
		Step:          1,
		ErrOut:        &errBuf,
		LogOut:        &logBuf,
		PromClientFactory: func(_ context.Context, _ PrometheusClientOptions) PromQuerier {
			return errPromQuerier{err: errors.New("synthetic prom failure")}
		},
	}); err != nil {
		t.Fatalf("CollectMultiKueueMetrics failed: %v", err)
	}
	if got := strings.Count(errBuf.String(), "Prometheus metrics unavailable"); got != numWorkers {
		t.Errorf("concurrent ErrOut Prometheus warning count: got %d, want %d\n%s", got, numWorkers, errBuf.String())
	}
	if got := strings.Count(errBuf.String(), "Failed to capture cluster saturation snapshot"); got != 4 {
		t.Errorf("concurrent ErrOut snapshot warning count: got %d, want 4\n%s", got, errBuf.String())
	}

	// 5. (Slop #6) Multi-hop cohort ancestry deduplication (missing intermediate cohort) and cycle safety.
	cohRows, _ := ReportAggregatedQuotaUtilizationWithFairness(map[string][]Series{
		"kueue_cohort_subtree_quota": {
			{Metric: map[string]string{"cohort": "root", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}, {200, "10"}}},
			{Metric: map[string]string{"cohort": "leaf", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "4"}, {200, "4"}}},
			{Metric: map[string]string{"cohort": "cyc-a", "flavor": "f", "resource": "gpu"}, Values: []SamplePair{{100, "4"}}},
			{Metric: map[string]string{"cohort": "cyc-b", "flavor": "f", "resource": "gpu"}, Values: []SamplePair{{100, "4"}}},
		},
		"kueue_cohort_subtree_resource_reservations": {
			{Metric: map[string]string{"cohort": "root", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "6"}, {200, "6"}}},
			{Metric: map[string]string{"cohort": "leaf", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "2"}, {200, "2"}}},
			{Metric: map[string]string{"cohort": "cyc-a", "flavor": "f", "resource": "gpu"}, Values: []SamplePair{{100, "2"}}},
			{Metric: map[string]string{"cohort": "cyc-b", "flavor": "f", "resource": "gpu"}, Values: []SamplePair{{100, "2"}}},
		},
		"kueue_cohort_info": {
			{Metric: map[string]string{"cohort": "leaf", "parent_cohort": "mid"}, Values: []SamplePair{{100, "1"}}},
			{Metric: map[string]string{"cohort": "mid", "parent_cohort": "root"}, Values: []SamplePair{{100, "1"}}},
			{Metric: map[string]string{"cohort": "cyc-a", "parent_cohort": "cyc-b"}, Values: []SamplePair{{100, "1"}}},
			{Metric: map[string]string{"cohort": "cyc-b", "parent_cohort": "cyc-a"}, Values: []SamplePair{{100, "1"}}},
		},
	}, 100, &end)
	foundCPUTot := false
	for _, r := range cohRows {
		if r[0] == "Cohort Quotas (All)" && r[1] == "cpu" {
			foundCPUTot = true
			if r[5] != "60.00%" {
				t.Errorf("multi-hop cohort total double-counted leaf: got %v, want AVG 60.00%%", r)
			}
		}
	}
	if !foundCPUTot {
		t.Errorf("missing Cohort Quotas (All) cpu row: %+v", cohRows)
	}

	// 6. (Slop #7) Pending demand indexing rejects NaN/Inf timestamps and trims whitespace around values.
	_, fairTrim := ReportAggregatedQuotaUtilizationWithFairness(map[string][]Series{
		"kueue_cluster_queue_nominal_quota": {
			{Metric: map[string]string{"cluster_queue": "cq-busy", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq-nan-ts", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq-inf-ts", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq-trim", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}}},
		},
		"kueue_cluster_queue_resource_usage": {
			{Metric: map[string]string{"cluster_queue": "cq-busy", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq-nan-ts", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "0"}}},
			{Metric: map[string]string{"cluster_queue": "cq-inf-ts", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "0"}}},
			{Metric: map[string]string{"cluster_queue": "cq-trim", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "0"}}},
		},
		"kueue_cluster_queue_resource_pending": {
			{Metric: map[string]string{"cluster_queue": "cq-nan-ts", "resource": "cpu"}, Values: []SamplePair{{math.NaN(), "5"}}},
			{Metric: map[string]string{"cluster_queue": "cq-trim", "resource": "cpu"}, Values: []SamplePair{{150, " 3 "}}},
		},
		"kueue_pending_workloads": {
			{Metric: map[string]string{"cluster_queue": "cq-inf-ts"}, Values: []SamplePair{{math.Inf(1), "4"}}},
		},
	}, 100, nil)
	if len(fairTrim.ByResource) != 1 || fairTrim.ByResource[0].ActiveCQCount != 2 {
		t.Errorf("pending demand NaN/Inf timestamp or TrimSpace mismatch: got %+v, want ActiveCQCount=2 (cq-busy + cq-trim)", fairTrim.ByResource)
	}
	_, fairPendingTrim := ReportAggregatedQuotaUtilizationWithFairness(map[string][]Series{
		"kueue_cluster_queue_nominal_quota": {
			{Metric: map[string]string{"cluster_queue": "cq-busy", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq-trim-pw", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}}},
		},
		"kueue_cluster_queue_resource_usage": {
			{Metric: map[string]string{"cluster_queue": "cq-busy", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "10"}}},
			{Metric: map[string]string{"cluster_queue": "cq-trim-pw", "flavor": "f", "resource": "cpu"}, Values: []SamplePair{{100, "0"}}},
		},
		"kueue_pending_workloads": {
			{Metric: map[string]string{"cluster_queue": "cq-trim-pw"}, Values: []SamplePair{{150, " 2 "}}},
		},
	}, 100, &end)
	if len(fairPendingTrim.ByResource) != 1 || fairPendingTrim.ByResource[0].ActiveCQCount != 2 {
		t.Errorf("kueue_pending_workloads TrimSpace mismatch: got %+v, want ActiveCQCount=2", fairPendingTrim.ByResource)
	}

	// 7. (Slop #8) Multi-slice PSA supplement must not overcount "pods" when psaPodCount > totalPodsCur.
	wlMultiPSA := makeWorkload("wl-multi-psa-pods", "ns",
		[]kueuev1beta2.PodSet{
			makePodSet("ps-a", 1, "2", nil, nil),
			makePodSet("ps-b", 1, "2", nil, nil),
		},
		nil,
		func(w *kueuev1beta2.Workload) {
			w.Status.Admission = &kueuev1beta2.Admission{
				PodSetAssignments: []kueuev1beta2.PodSetAssignment{
					{
						Name:  "combined",
						Count: int32Ptr(4),
						ResourceUsage: corev1.ResourceList{
							corev1.ResourceCPU:  resource.MustParse("8"),
							corev1.ResourcePods: resource.MustParse("4"),
						},
					},
				},
			}
		},
	)
	sl := ExtractWorkloadPodSetSlices(&wlMultiPSA, nil)
	if len(sl) != 2 || sl[0].PodCount != 3 || sl[1].PodCount != 1 || sl[0].Resources["pods"] != 3 || sl[1].Resources["pods"] != 1 {
		t.Errorf("multi-slice PSA pods overcount: got %+v, want pods 3 and 1 (total 4)", sl)
	}

	// 8. (Slop #9) WriteReportJSON disables HTML escaping and writes a trailing newline.
	mkJSONPath := filepath.Join(t.TempDir(), "mk-report.json")
	if err := WriteReportJSON(mkJSONPath, &MultiKueueReport{
		Metadata: MultiKueueReportMetadata{
			QueueingStrategy:   "<none>",
			CollectionWarnings: []string{"a < b & c > d"},
		},
	}); err != nil {
		t.Fatalf("WriteReportJSON failed: %v", err)
	}
	rawJSON, err := os.ReadFile(mkJSONPath)
	if err != nil {
		t.Fatalf("read WriteReportJSON output: %v", err)
	}
	textJSON := string(rawJSON)
	if !strings.HasSuffix(textJSON, "\n") {
		t.Errorf("WriteReportJSON output missing trailing newline")
	}
	if strings.Contains(textJSON, `\u003c`) || strings.Contains(textJSON, `\u003e`) || strings.Contains(textJSON, `\u0026`) {
		t.Errorf("WriteReportJSON escaped HTML characters: %s", textJSON)
	}
	if !strings.Contains(textJSON, `"<none>"`) || !strings.Contains(textJSON, `"a < b & c > d"`) {
		t.Errorf("WriteReportJSON missing literal HTML characters: %s", textJSON)
	}
}

type errPromQuerier struct{ err error }

func (e errPromQuerier) QueryInstant(context.Context, string, float64) ([]Series, error) {
	return nil, e.err
}

func (e errPromQuerier) QueryRange(context.Context, string, float64, float64, float64) ([]Series, error) {
	return nil, e.err
}

func (errPromQuerier) Close() {}
