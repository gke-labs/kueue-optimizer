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

package scenarioreadme

import (
	"math"
	"path/filepath"
	"strings"
	"testing"
)

func TestSampleScrapeLimitsClassificationAndReadmeRows(t *testing.T) {
	scDir := filepath.Join("..", "..", "testscenarios", "sample-scrape")
	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatalf("AnalyzeScenario(sample-scrape): %v", err)
	}
	limits := a.SpeedupFidelityLimits()
	if limits == nil {
		t.Fatalf("expected non-nil SpeedupFidelityLimits for sample-scrape")
	}
	if limits.WorkloadsPerSec == nil || math.Abs(*limits.WorkloadsPerSec-4000.0/21600.0) > 1e-6 {
		t.Fatalf("unexpected WorkloadsPerSec: %v", limits.WorkloadsPerSec)
	}
	dg := limits.Tiers["decision-grade"]
	scr := limits.Tiers["screening"]
	if dg.Binding != "harmonic-mean job duration" {
		t.Errorf("decision-grade binding = %q, want harmonic-mean job duration", dg.Binding)
	}
	if scr.Binding != "workload arrival rate" {
		t.Errorf("screening binding = %q, want workload arrival rate", scr.Binding)
	}
	if math.Abs(dg.MaxSpeedup-23.11) > 0.05 {
		t.Errorf("decision-grade MaxSpeedup = %v, want ~23.11", dg.MaxSpeedup)
	}
	if math.Abs(scr.MaxSpeedup-35.1) > 0.05 {
		t.Errorf("screening MaxSpeedup = %v, want ~35.1", scr.MaxSpeedup)
	}

	cases := []struct {
		speedup float64
		want    string
	}{
		{0.5, ""},
		{1.0, ""},
		{20.0, "decision-grade"},
		{23.0, "decision-grade"},
		{23.4, "screening"},
		{24.0, "screening"},
		{35.0, "screening"},
		{35.05, "smoke-only"},
		{36.0, "smoke-only"},
		{144.0, "smoke-only"},
	}
	for _, tc := range cases {
		if got := a.ClassifySpeedupFidelity(tc.speedup); got != tc.want {
			t.Errorf("ClassifySpeedupFidelity(%v) = %q, want %q", tc.speedup, got, tc.want)
		}
	}

	md := RenderScenarioReadme(a, RenderOptions{})
	if strings.Contains(md, "Recommended") {
		t.Errorf("sample-scrape README must not contain 'Recommended'")
	}
	for _, want := range []string{
		"| **3. `100%`-Saturation Replay Settings (`5m` & `10m`)** |",
		"| **4. Time-Compression Fidelity Limits (`SPEEDUP.md`)** |",
		"*(smoke-only)*",
		"`--speedup <= 23`",
		"`--speedup <= 35`",
		"`--duration 940s` (`15.7m`)",
		"`--duration 618s` (`10.3m`)",
		"#### `SPEEDUP.md` Trace-Content Limits: Largest `--speedup` for This Trace",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("sample-scrape README missing %q", want)
		}
	}
}

func TestDemoPlansWithoutCompressionNotClassified(t *testing.T) {
	scDir := filepath.Join("..", "..", "testscenarios", "demo")
	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatalf("AnalyzeScenario(demo): %v", err)
	}
	if p5 := a.BuildTargetWindowPlan(300.0, "5m"); p5 != nil {
		t.Errorf("expected nil 5m plan for demo, got %+v", p5)
	}
	if p10 := a.BuildTargetWindowPlan(600.0, "10m"); p10 != nil {
		t.Errorf("expected nil 10m plan for demo, got %+v", p10)
	}
	md := RenderScenarioReadme(a, RenderOptions{})
	if strings.Contains(md, "Recommended") {
		t.Errorf("demo README must not contain 'Recommended'")
	}
	if strings.Contains(md, "Time-Compression Fidelity") {
		t.Errorf("demo README must not render Time-Compression Fidelity rows when no plan compresses time")
	}
}

func TestSub1xCapsUseAnyTimeCompressedSmokeOnlyWording(t *testing.T) {
	// Short job durations (10s) on a long arrival window force both tier caps below 1.0x:
	// screening HM cap = 10 / 15 = 0.67 < 1.0, decision-grade HM cap = 10 / 25 = 0.40 < 1.0.
	// Cluster capacity 1 CPU with 60 jobs x 10s = 600s total work (T_100% = 600s, so 5m=2x and 10m=1x).
	wfs := make([]*ParsedWorkload, 0, 60)
	for i := range 60 {
		wfs = append(wfs, &ParsedWorkload{
			Name:          "short",
			Kind:          "Job",
			TotalPods:     1,
			TotalRequests: map[string]float64{"cpu": 1},
			DurationSec:   10.0,
			FoundDuration: true,
			ArrivalEpoch:  float64(i * 10),
		})
	}
	a := &ScenarioAnalysis{
		ClusterCap:         map[string]float64{"cpu": 1},
		PrimarySatResource: "cpu",
		PrimarySatLabel:    "`cpu`",
		TestLengthSec:      590.0,
		UnadmittedWFs:      wfs,
	}
	plan5m := a.BuildTargetWindowPlan(300.0, "5m")
	if plan5m == nil || plan5m.Fidelity != "smoke-only" {
		t.Fatalf("expected smoke-only 5m plan, got %+v", plan5m)
	}
	summary := fidelityLimitsSummary(a, plan5m)
	for _, want := range []string{
		"decision-grade: not reachable with time compression",
		"screening: not reachable with time compression",
		". Any time-compressed replay is smoke-only.",
	} {
		if !strings.Contains(summary, want) {
			t.Errorf("summary %q missing %q", summary, want)
		}
	}
	if strings.Contains(summary, "Faster replays are smoke-only.") {
		t.Errorf("sub-1x summary should not say 'Faster replays are smoke-only.': %q", summary)
	}
	part := strings.Join(renderFidelityLimitsPart(a, plan5m), "\n")
	if !strings.Contains(part, "| **decision-grade** | not reachable with time compression |") {
		t.Errorf("expected sub-1x decision-grade row in part:\n%s", part)
	}
	if !strings.Contains(part, "| **screening** | not reachable with time compression |") {
		t.Errorf("expected sub-1x screening row in part:\n%s", part)
	}
}
