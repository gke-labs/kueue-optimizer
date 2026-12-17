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
	"strings"
	"testing"
)

func TestCatalogInvariants(t *testing.T) {
	if len(KueueMetricsCatalog) != 68 {
		t.Fatalf("expected 68 catalog entries, got %d", len(KueueMetricsCatalog))
	}
	seen := make(map[string]bool, len(KueueMetricsCatalog))
	var gauges, counters, histograms int
	sections := make(map[string]int)

	for _, spec := range KueueMetricsCatalog {
		if seen[spec.Name] {
			t.Errorf("duplicate catalog metric name: %s", spec.Name)
		}
		seen[spec.Name] = true
		for _, badSuf := range []string{"_bucket", "_sum", "_count"} {
			if strings.HasSuffix(spec.Name, badSuf) {
				t.Errorf("catalog entry %q must not end in %s", spec.Name, badSuf)
			}
		}
		sections[spec.Section]++
		switch spec.MetricType {
		case MetricTypeGauge:
			gauges++
		case MetricTypeCounter:
			counters++
		case MetricTypeHistogram:
			histograms++
		default:
			t.Errorf("unexpected metric type %q for %s", spec.MetricType, spec.Name)
		}
	}
	if gauges != 32 || counters != 17 || histograms != 19 {
		t.Errorf("expected 32/17/19 gauge/counter/histogram counts, got %d/%d/%d", gauges, counters, histograms)
	}
	expectedSections := map[string]int{
		"Kueue Health":                      8,
		"ClusterQueue Status":               25,
		"LocalQueue Status":                 17,
		"Cohort Status":                     6,
		"ClusterQueue Resources (Optional)": 6,
		"WaitForPodsReady (Optional)":       6,
	}
	for sec, want := range expectedSections {
		if got := sections[sec]; got != want {
			t.Errorf("section %q count: want %d, got %d", sec, want, got)
		}
	}
}

func TestFormatLabelsAndRawSeriesIdentity(t *testing.T) {
	m := map[string]string{
		"__name__":      "kueue_admitted_workloads_total",
		"instance":      "10.0.0.1:8080",
		"job":           "kueue-metrics",
		"component":     "controller",
		"replica_role":  "leader",
		"cluster_queue": "cq-a",
		"priority":      "high",
		"empty_lbl":     "",
	}
	got := FormatLabels(m, nil)
	want := "cluster_queue=cq-a\npriority=high"
	if got != want {
		t.Errorf("FormatLabels: want %q, got %q", want, got)
	}
	if def := FormatLabels(map[string]string{"instance": "x", "empty": ""}, nil); def != "default" {
		t.Errorf("FormatLabels empty: want default, got %q", def)
	}
	if ex := FormatLabels(map[string]string{"le": "1.0", "cluster_queue": "cq-a"}, map[string]bool{"le": true}); ex != "cluster_queue=cq-a" {
		t.Errorf("FormatLabels extraExclude: got %q", ex)
	}

	mFollower := map[string]string{
		"__name__":      "kueue_admitted_workloads_total",
		"instance":      "10.0.0.2:8080",
		"replica_role":  "follower",
		"cluster_queue": "cq-a",
	}
	if RawSeriesIdentity(m, nil) == RawSeriesIdentity(mFollower, nil) {
		t.Errorf("RawSeriesIdentity must distinguish different instances/replica_role")
	}
	// Collision-freedom test: k="a=1" v="b" vs k="a" v="1=b"
	id1 := RawSeriesIdentity(map[string]string{"a=1": "b"}, nil)
	id2 := RawSeriesIdentity(map[string]string{"a": "1=b"}, nil)
	if id1 == id2 {
		t.Errorf("RawSeriesIdentity collided between distinct key/value splits")
	}
}

func TestPrioritySortKeyAndPromQLSelectors(t *testing.T) {
	cases := []struct {
		prio     string
		wantTier int
	}{
		{"hero-tier", 0},
		{"urgent-gpu", 0},
		{"critical", 0},
		{"high-priority", 1},
		{"medium", 2},
		{"mid", 2},
		{"normal", 2},
		{"low", 3},
		{"bg-batch", 3},
		{"background", 3},
		{"custom-other", 4},
	}
	for _, tc := range cases {
		tier, _ := PrioritySortKey(tc.prio)
		if tier != tc.wantTier {
			t.Errorf("PrioritySortKey(%q): want tier %d, got %d", tc.prio, tc.wantTier, tier)
		}
	}

	rangeExpr, endExpr, startHistExpr := BuildCatalogPromQLSelectors(KueueMetricsCatalog)
	if rangeExpr != `{__name__=~"(?:kueue|multikueue)_.*",__name__!~".*_(bucket|sum|count)"}` {
		t.Errorf("unexpected rangeExpr: %s", rangeExpr)
	}
	if endExpr != `{__name__=~"(?:kueue|multikueue)_.*_(bucket|sum|count)|(?:kueue|multikueue)_.*_total"}` {
		t.Errorf("unexpected endExpr: %s", endExpr)
	}
	if startHistExpr != `{__name__=~"(?:kueue|multikueue)_.*_(bucket|sum|count)"}` {
		t.Errorf("unexpected startHistExpr: %s", startHistExpr)
	}

	// Custom catalog prefix derivation (R4).
	r2, e2, s2 := BuildCatalogPromQLSelectors([]MetricSpec{
		{Name: "custom_metric_total", MetricType: MetricTypeCounter},
		{Name: "kueue_foo", MetricType: MetricTypeGauge},
	})
	if !strings.Contains(r2, "(?:custom|kueue)_.*") || !strings.Contains(e2, "(?:custom|kueue)") || !strings.Contains(s2, "(?:custom|kueue)") {
		t.Errorf("custom prefix derivation failed: %s | %s | %s", r2, e2, s2)
	}
}

func TestWrapCellFourTiersAndChecksWaitContract(t *testing.T) {
	// Tier 1: comma-space
	got := WrapCell("<=1s:5, <=10s:2, <=60s:1", 16)
	if len(got) != 2 || got[0] != "<=1s:5, <=10s:2," || got[1] != "<=60s:1" {
		t.Errorf("tier 1 wrap mismatch: %#v", got)
	}

	// Tier 2: space
	got2 := WrapCell("ClusterQueue Resources (Optional)", 16)
	for _, ln := range got2 {
		if len(ln) > 16 {
			t.Errorf("tier 2 exceeded width 16: %q", ln)
		}
	}

	// Tier 3: delimiter wrap on kueue_admission_checks_wait_time_seconds produces "checks_wait_"
	got3 := WrapCell("kueue_admission_checks_wait_time_seconds", 16)
	joined := strings.Join(got3, "\n")
	if !strings.Contains(joined, "checks_wait_") {
		t.Errorf("expected checks_wait_ in wrapped metric name, got %#v", got3)
	}

	// Tier 4: hard slice fallback
	got4 := WrapCell("abcdefghijklmnop", 6)
	if len(got4) != 3 || got4[0] != "abcdef" || got4[1] != "ghijkl" || got4[2] != "mnop" {
		t.Errorf("tier 4 hard slice mismatch: %#v", got4)
	}

	// Exact Section 3 120-col table contract asserted by e2e-kind.yml.
	headers := []string{"SECTION", "METRIC (HISTOGRAM)", "LABELS", "P50", "P90", "MAX", "AVG", "COUNT", "POPULATED_BUCKETS"}
	rows := [][]string{
		{
			"ClusterQueue Status",
			"kueue_admission_checks_wait_time_seconds",
			"cluster_queue=main-cluster-queue\npriority_class=high-priority-class",
			"1.50s",
			"2.80s",
			"5.00s",
			"1.75s",
			"12",
			"<=1s:4, <=5s:8",
		},
	}
	var buf bytes.Buffer
	PrintTable(&buf, headers, rows, MaxTerminalWidth)
	rendered := buf.String()
	wantExact := strings.Join([]string{
		"  SECTION      | METRIC (HISTOGRAM) | LABELS               | P50   | P90   | MAX   | AVG   | COUNT | POPULATED_BUCKETS",
		"  -------------+--------------------+----------------------+-------+-------+-------+-------+-------+------------------",
		"  ClusterQueue | kueue_admission_   | cluster_queue=main-  | 1.50s | 2.80s | 5.00s | 1.75s | 12    | <=1s:4, <=5s:8",
		"  Status       | checks_wait_time_  | cluster-queue        |       |       |       |       |       |",
		"               | seconds            | priority_class=high- |       |       |       |       |       |",
		"               |                    | priority-class       |       |       |       |       |       |",
		"",
	}, "\n")
	if rendered != wantExact {
		t.Errorf("Section 3 120-col table byte-for-byte mismatch vs Python:\nWANT:\n%s\nGOT:\n%s", wantExact, rendered)
	}
	if !strings.Contains(rendered, "checks_wait_") {
		t.Errorf("Section 3 120-col table must wrap kueue_admission_checks_wait_time_seconds to contain checks_wait_, got:\n%s", rendered)
	}
	for _, line := range strings.Split(strings.TrimSuffix(rendered, "\n"), "\n") {
		if len(line) > MaxTerminalWidth {
			t.Errorf("rendered table line exceeds %d columns (%d): %q", MaxTerminalWidth, len(line), line)
		}
	}
}

func TestFormatHistogramResetWarning(t *testing.T) {
	w := FormatHistogramResetWarning([]string{"m1 (a)", "m2 (b)", "m3 (c)", "m4 (d)"}, "priority series")
	if !strings.Contains(w, "WARNING: Counter reset detected between baseline and end snapshots for 4 priority series (m1 (a), m2 (b), m3 (c), ...);") {
		t.Errorf("unexpected reset warning: %s", w)
	}
}
