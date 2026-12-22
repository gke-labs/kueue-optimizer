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

package selftestverify

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/multikueue"
	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/selftests"
	"github.com/gke-labs/kueue-optimizer/pkg/metrics"
)

func intPtr(v int) *int { return &v }

func writeJSONFixture(t *testing.T, path string, v any) {
	t.Helper()
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatalf("marshal fixture %s: %v", path, err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatalf("write fixture %s: %v", path, err)
	}
}

func countNewNodes(events []common.OrderedObj) int {
	n := 0
	for _, ev := range events {
		et, _ := ev["eventType"].(string)
		if et != "New" {
			continue
		}
		if payload, ok := ev["payload"].(common.OrderedObj); ok && payload["kind"] == "Node" {
			n++
		}
	}
	return n
}

func TestSingleClusterExpectationsCoverAll101Scenarios(t *testing.T) {
	scenarios := selftests.BuildAll101Scenarios()
	if len(scenarios) != 101 {
		t.Fatalf("expected 101 single-cluster scenarios, got %d", len(scenarios))
	}
	exps := SingleClusterExpectations()
	if len(exps) != len(scenarios) {
		t.Fatalf("expected %d single-cluster expectations, got %d", len(scenarios), len(exps))
	}
	seen := make(map[string]bool, len(scenarios))
	for _, sc := range scenarios {
		id := sc.ScenarioID
		seen[id] = true
		exp, ok := exps[id]
		if !ok {
			t.Errorf("missing SingleClusterExpectation for %s (%s)", id, sc.DirName())
			continue
		}
		if exp.ID != id {
			t.Errorf("%s: expectation ID mismatch %q", id, exp.ID)
		}
		if strings.TrimSpace(exp.Description) == "" {
			t.Errorf("%s: empty description", id)
		}
		groups := 0
		if len(exp.Quota) > 0 {
			groups++
		}
		if len(exp.Waits) > 0 || len(exp.WaitOrders) > 0 {
			groups++
		}
		if exp.Evictions != nil {
			groups++
		}
		if len(exp.Saturation) > 0 {
			groups++
		}
		if exp.Workloads != nil {
			groups++
		}
		if groups < 2 {
			t.Errorf("%s: expectation must define at least 2 concrete check groups, got %d", id, groups)
		}
	}
	for id := range exps {
		if !seen[id] {
			t.Errorf("orphaned single-cluster expectation %q not in BuildAll101Scenarios()", id)
		}
	}
}

func TestMultiKueueExpectationsCoverAll30ScenariosAndExactTopology(t *testing.T) {
	scenarios, err := multikueue.BuildAll30Scenarios(nil)
	if err != nil {
		t.Fatalf("BuildAll30Scenarios: %v", err)
	}
	if len(scenarios) != 30 {
		t.Fatalf("expected 30 MultiKueue scenarios, got %d", len(scenarios))
	}
	exps := MultiKueueExpectations()
	if len(exps) != len(scenarios) {
		t.Fatalf("expected %d MultiKueue expectations, got %d", len(scenarios), len(exps))
	}
	seen := make(map[string]bool, len(scenarios))
	for _, sc := range scenarios {
		id := sc.ScenarioID
		seen[id] = true
		exp, ok := exps[id]
		if !ok {
			t.Errorf("missing MultiKueueExpectation for %s (%s)", id, sc.DirName())
			continue
		}
		if exp.ID != id {
			t.Errorf("%s: expectation ID mismatch %q", id, exp.ID)
		}
		if strings.TrimSpace(exp.Description) == "" {
			t.Errorf("%s: empty description", id)
		}
		wantWorkers := len(sc.WorkerNames())
		if exp.WorkerCount != wantWorkers {
			t.Errorf("%s: WorkerCount=%d, generated scenario has %d workers", id, exp.WorkerCount, wantWorkers)
		}
		wantNodes := 0
		for _, wn := range sc.WorkerNames() {
			wantNodes += countNewNodes(sc.Workers[wn].Infra)
		}
		if exp.TotalNodes != wantNodes {
			t.Errorf("%s: TotalNodes=%d, generated scenario has %d worker nodes", id, exp.TotalNodes, wantNodes)
		}
		if exp.TotalFinished == nil {
			t.Errorf("%s: TotalFinished expectation should be set", id)
		}
	}
	for id := range exps {
		if !seen[id] {
			t.Errorf("orphaned MultiKueue expectation %q not in BuildAll30Scenarios()", id)
		}
	}
}

func TestPairExpectationsValidity(t *testing.T) {
	single := SingleClusterExpectations()
	mk := MultiKueueExpectations()
	pairs := PairExpectations()
	if len(pairs) < 20 {
		t.Fatalf("expected >= 20 registered A/B pairs, got %d", len(pairs))
	}
	validKinds := map[string]bool{
		"sat_eff_b_minus_a":          true,
		"sat_eff_ratio_b_over_a":     true,
		"sat_eff_parity":             true,
		"evictions_b_minus_a":        true,
		"mgr_evictions_b_minus_a":    true,
		"worker_evictions_b_minus_a": true,
		"wait_avg_a_minus_b":         true,
		"wait_p50_a_minus_b":         true,
		"quota_max_b_minus_a":        true,
	}
	seenIDs := make(map[string]bool, len(pairs))
	for _, p := range pairs {
		if seenIDs[p.ID] {
			t.Errorf("duplicate pair ID %q", p.ID)
		}
		seenIDs[p.ID] = true
		if p.ID != p.ScenarioA+":"+p.ScenarioB {
			t.Errorf("pair ID %q != %s:%s", p.ID, p.ScenarioA, p.ScenarioB)
		}
		if p.IsMultiKueue {
			if _, ok := mk[p.ScenarioA]; !ok {
				t.Errorf("pair %s references unknown MultiKueue ScenarioA %q", p.ID, p.ScenarioA)
			}
			if _, ok := mk[p.ScenarioB]; !ok {
				t.Errorf("pair %s references unknown MultiKueue ScenarioB %q", p.ID, p.ScenarioB)
			}
		} else {
			if _, ok := single[p.ScenarioA]; !ok {
				t.Errorf("pair %s references unknown single-cluster ScenarioA %q", p.ID, p.ScenarioA)
			}
			if _, ok := single[p.ScenarioB]; !ok {
				t.Errorf("pair %s references unknown single-cluster ScenarioB %q", p.ID, p.ScenarioB)
			}
		}
		if len(p.Deltas) == 0 {
			t.Errorf("pair %s has no delta checks", p.ID)
		}
		for _, d := range p.Deltas {
			if !validKinds[d.Kind] {
				t.Errorf("pair %s uses unsupported delta kind %q", p.ID, d.Kind)
			}
			if d.Range == nil {
				t.Errorf("pair %s delta %q missing Range", p.ID, d.Kind)
			}
		}
		if got, ok := PairExpectationByID(p.ID); !ok || got.ID != p.ID {
			t.Errorf("PairExpectationByID(%q) lookup failed", p.ID)
		}
	}
	// Directory-style lookup works too.
	if got, ok := PairExpectationByID("st06-strict-fifo-hol-blocking:st07-best-effort-fifo-backfill"); !ok || got.ID != "st06:st07" {
		t.Errorf("PairExpectationByID directory form failed: got=%+v ok=%v", got, ok)
	}
}

func makeSingleReport(quotaAvg, quotaMax, satEff string, waitRows [][]string, evTotal, evInCQ, evReclaim, evFS int, breakdown [][]string, subtitle string) metrics.SingleChamberReport {
	return metrics.SingleChamberReport{
		QuotaRows: [][]string{
			{"ClusterQueue Quotas (All)", "google.com/tpu", quotaAvg, quotaMax, quotaMax, quotaAvg, quotaMax, "32 / 32"},
		},
		WaitTimeByPriority: waitRows,
		EvictionsSummary: [][]string{
			{"Total Evictions", "kueue_evicted_workloads_total", itoa(evTotal), "Unique workloads evicted once: " + itoa(evTotal)},
			{"Total Reclaims", "kueue_preempted_workloads_total", itoa(evReclaim), "InCohortReclamation=" + itoa(evReclaim)},
			{"Total Preemptions", "kueue_preempted_workloads_total", itoa(evInCQ + evFS), "InClusterQueue=" + itoa(evInCQ) + ", FairSharing=" + itoa(evFS)},
		},
		EvictionsBreakdown: breakdown,
		SaturationSubtitle: subtitle,
		SaturationRows: [][]string{
			{"google.com/tpu", "32", satEff, satEff, "0.00%", satEff, "100 / 100"},
		},
	}
}

func itoa(v int) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestVerifySingleClusterPassFailAndShortChamberSlack(t *testing.T) {
	tmp := t.TempDir()

	// 1. st02 healthy pass + exactWaitTimes fallback when waitTimeByPriority is empty.
	st02Path := filepath.Join(tmp, "st02.json")
	rep02 := makeSingleReport("97.50%", "100.00%", "96.40%", nil, 0, 0, 0, 0, nil,
		"Qualifying Workloads: 8 (completed=8 [8 pods], active_at_end=0 [0 pods]) | Excluded (evicted/failed): 0 | Unadmitted: 0")
	rep02.ExactWaitTimes = &metrics.ExactWorkloadWaitSummary{
		Overall: &metrics.WaitTimeDistribution{Count: 8, P50Sec: 0.2, P90Sec: 0.4, AvgSec: 0.25},
	}
	writeJSONFixture(t, st02Path, rep02)

	res, err := VerifyScenarioByID("st02-100pct-full-cluster-saturation", VerifyInputOptions{MetricsJSONPath: st02Path})
	if err != nil {
		t.Fatalf("VerifyScenarioByID(st02): %v", err)
	}
	if !res.OK() {
		t.Fatalf("expected st02 pass, got failures: %v", res.Failures)
	}

	// 2. st02 regression: unexpected eviction + low saturation must fail.
	bad02Path := filepath.Join(tmp, "st02-bad.json")
	bad02 := makeSingleReport("40.00%", "50.00%", "42.00%", [][]string{{"ALL", "0.5s", "0.8s", "0.9s", "0.5s", "8"}}, 2, 2, 0, 0, nil,
		"Qualifying Workloads: 8 (completed=8 [8 pods], active_at_end=0 [0 pods]) | Excluded: 0 | Unadmitted: 0")
	writeJSONFixture(t, bad02Path, bad02)
	resBad, err := VerifyScenarioByID("st02", VerifyInputOptions{MetricsJSONPath: bad02Path})
	if err != nil {
		t.Fatalf("VerifyScenarioByID(st02 bad): %v", err)
	}
	if resBad.OK() || len(resBad.Failures) < 3 {
		t.Fatalf("expected >=3 failures on bad st02, got ok=%v failures=%v", resBad.OK(), resBad.Failures)
	}

	// 3. st01 short-chamber slack: 42.5% passes with default slack (4.0pp) and fails under --strict-long-chamber.
	st01Path := filepath.Join(tmp, "st01.json")
	rep01 := makeSingleReport("92.00%", "100.00%", "42.50%", [][]string{{"ALL", "0.8s", "20.2s", "20.5s", "10.2s", "8"}}, 0, 0, 0, 0, nil,
		"Qualifying Workloads: 8 (completed=8, active_at_end=0) | Excluded: 0 | Unadmitted: 0")
	writeJSONFixture(t, st01Path, rep01)

	resSlack, err := VerifyScenarioByID("st01", VerifyInputOptions{MetricsJSONPath: st01Path, StrictLongChamber: false})
	if err != nil {
		t.Fatalf("st01 slack: %v", err)
	}
	if !resSlack.OK() {
		t.Fatalf("expected st01 to pass with short-chamber slack, got: %v", resSlack.Failures)
	}
	resStrict, err := VerifyScenarioByID("st01", VerifyInputOptions{MetricsJSONPath: st01Path, StrictLongChamber: true})
	if err != nil {
		t.Fatalf("st01 strict: %v", err)
	}
	if resStrict.OK() {
		t.Fatalf("expected st01 42.5%% to fail under --strict-long-chamber")
	}

	// 3b. st02 short-chamber slack: 87.48% passes with default slack (4.0pp) and fails under --strict-long-chamber.
	st02SlackPath := filepath.Join(tmp, "st02-slack.json")
	rep02Slack := makeSingleReport("90.00%", "100.00%", "87.48%", [][]string{{"ALL", "0.5s", "0.9s", "0.99s", "0.94s", "8"}}, 0, 0, 0, 0, nil,
		"Qualifying Workloads: 8 (completed=8 [8 pods], active_at_end=0 [0 pods]) | Excluded (evicted/failed): 0 | Unadmitted: 0")
	rep02Slack.ExactWaitTimes = &metrics.ExactWorkloadWaitSummary{
		Overall: &metrics.WaitTimeDistribution{Count: 8, P50Sec: 0.2, P90Sec: 0.4, AvgSec: 0.25},
	}
	writeJSONFixture(t, st02SlackPath, rep02Slack)

	res02Slack, err := VerifyScenarioByID("st02", VerifyInputOptions{MetricsJSONPath: st02SlackPath, StrictLongChamber: false})
	if err != nil {
		t.Fatalf("st02 slack: %v", err)
	}
	if !res02Slack.OK() {
		t.Fatalf("expected st02 87.48%% to pass with short-chamber slack, got: %v", res02Slack.Failures)
	}
	res02Strict, err := VerifyScenarioByID("st02", VerifyInputOptions{MetricsJSONPath: st02SlackPath, StrictLongChamber: true})
	if err != nil {
		t.Fatalf("st02 strict: %v", err)
	}
	if res02Strict.OK() {
		t.Fatalf("expected st02 87.48%% to fail under --strict-long-chamber")
	}

	// 4. Speedup scaling: st11 replayed at --speedup 2 has raw wait 10.5s -> 21.0s scenario seconds (passes).
	st11Path := filepath.Join(tmp, "st11.json")
	rep11 := makeSingleReport("78.00%", "100.00%", "78.00%", [][]string{{"p-high", "10.5s", "10.8s", "11.0s", "10.5s", "4"}}, 0, 0, 0, 0, nil,
		"Qualifying Workloads: 12 (completed=12, active_at_end=0) | Excluded: 0")
	writeJSONFixture(t, st11Path, rep11)
	res11, err := VerifyScenarioByID("st11", VerifyInputOptions{MetricsJSONPath: st11Path, Speedup: 2.0})
	if err != nil {
		t.Fatalf("st11 speedup=2: %v", err)
	}
	if !res11.OK() {
		t.Fatalf("expected st11 at speedup=2 to pass, got: %v", res11.Failures)
	}

	// 5. Forbidden priority eviction detection on st12 (evicting p-high must fail).
	st12BadPath := filepath.Join(tmp, "st12-bad.json")
	rep12Bad := makeSingleReport("74.00%", "100.00%", "66.00%", [][]string{{"p-high", "0.8s", "1.0s", "1.1s", "0.9s", "4"}}, 4, 4, 0, 0,
		[][]string{{"Preempted", "InClusterQueue", "p-high", "1"}, {"Preempted", "InClusterQueue", "p-low", "3"}},
		"Qualifying Workloads: 12 (completed=12, active_at_end=0) | Excluded: 0")
	writeJSONFixture(t, st12BadPath, rep12Bad)
	res12Bad, err := VerifyScenarioByID("st12", VerifyInputOptions{MetricsJSONPath: st12BadPath})
	if err != nil {
		t.Fatalf("st12 bad: %v", err)
	}
	if res12Bad.OK() {
		t.Fatalf("expected st12 with p-high eviction to fail")
	}

	// 6. Wait order check on st79 (p-light < p-heavy passes; reversed order fails).
	st79Path := filepath.Join(tmp, "st79.json")
	rep79 := makeSingleReport("88.00%", "100.00%", "84.00%", [][]string{
		{"p-light", "7.2s", "8.0s", "8.5s", "7.4s", "4"},
		{"p-heavy", "16.0s", "24.0s", "26.0s", "17.2s", "12"},
	}, 0, 0, 0, 0, nil, "Qualifying Workloads: 16 (completed=16, active_at_end=0) | Excluded: 0")
	writeJSONFixture(t, st79Path, rep79)
	res79, err := VerifyScenarioByID("st79", VerifyInputOptions{MetricsJSONPath: st79Path})
	if err != nil || !res79.OK() {
		t.Fatalf("expected st79 pass, err=%v failures=%v", err, res79.Failures)
	}
}

func TestVerifyScrapeLeakAndDictChecks(t *testing.T) {
	tmp := t.TempDir()
	metricsPath := filepath.Join(tmp, "st96.json")
	rep := metrics.SingleChamberReport{
		QuotaRows: [][]string{
			{"Cohort: h-0123456789abcdef", "google.com/tpu", "78.00%", "100.00%", "100.00%", "76.00%", "100.00%", "24 / 32"},
		},
		WaitTimeByPriority: [][]string{
			{"prio-train-high", "0.8s", "1.2s", "1.5s", "1.0s", "4"},
			{"prio-batch-low", "0.5s", "18.0s", "19.0s", "6.2s", "12"},
		},
		EvictionsSummary: [][]string{
			{"Total Evictions", "kueue_evicted_workloads_total", "4", "Unique workloads evicted once: 4"},
			{"Total Reclaims", "kueue_preempted_workloads_total", "4", "InCohortReclamation=4"},
			{"Total Preemptions", "kueue_preempted_workloads_total", "0", ""},
		},
		SaturationSubtitle: "Qualifying Workloads: 12 (completed=12, active_at_end=0) | Excluded: 0",
		SaturationRows: [][]string{
			{"google.com/tpu", "32", "68.00%", "68.00%", "0.00%", "68.00%", "68 / 100"},
		},
	}
	writeJSONFixture(t, metricsPath, rep)

	scrapeDir := filepath.Join(tmp, "st96-anon")
	if err := os.MkdirAll(scrapeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Write minimal valid anonymized JSONL files + README.md
	var infraLines strings.Builder
	for i := range 8 {
		infraLines.WriteString(`{"timestamp":"2026-01-01T00:00:00Z","eventType":"New","payload":{"apiVersion":"v1","kind":"Node","metadata":{"name":"h-node-` + itoa(i) + `"}}}` + "\n")
	}
	if err := os.WriteFile(filepath.Join(scrapeDir, "infra.json"), []byte(infraLines.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scrapeDir, "workflows.json"), []byte(`{"timestamp":"2026-01-01T00:00:01Z","eventType":"New","payload":{"kind":"JobSet","metadata":{"name":"h-js-0","namespace":"h-ns-0"}}}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var execLines strings.Builder
	for i := range 12 {
		execLines.WriteString(`{"timestamp":"2026-01-01T00:00:25Z","eventType":"FullExecution","workloadName":"h-wl-` + itoa(i) + `","executionDurationSeconds":10.0}` + "\n")
	}
	if err := os.WriteFile(filepath.Join(scrapeDir, "execution-time.json"), []byte(execLines.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scrapeDir, "README.md"), []byte("# Scenario\n## 1. Scenario Overview\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	dictPath := filepath.Join(tmp, "st96-dict.txt")
	dictContent := "h-coh cohort-enterprise-ai\nh-cq1 cq-research-gpu\nh-cq2 cq-ads-serving\nh-ns1 org-ml-research\nh-n0 kwok-node-0\n"
	if err := os.WriteFile(dictPath, []byte(dictContent), 0o600); err != nil {
		t.Fatal(err)
	}

	resOK, err := VerifyScenarioByID("st96", VerifyInputOptions{
		MetricsJSONPath: metricsPath,
		ScrapeDir:       scrapeDir,
		DictFile:        dictPath,
	})
	if err != nil {
		t.Fatalf("st96 clean scrape: %v", err)
	}
	if !resOK.OK() {
		t.Fatalf("expected clean st96 scrape pass, got: %v", resOK.Failures)
	}

	// Introduce a plaintext leak and loose permissions -> must fail both.
	if err := os.Chmod(dictPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scrapeDir, "workflows.json"),
		[]byte(`{"timestamp":"2026-01-01T00:00:01Z","eventType":"New","payload":{"kind":"JobSet","metadata":{"name":"res-pretrain-00","namespace":"h-ns-0"}}}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	resLeak, err := VerifyScenarioByID("st96", VerifyInputOptions{
		MetricsJSONPath: metricsPath,
		ScrapeDir:       scrapeDir,
		DictFile:        dictPath,
	})
	if err != nil {
		t.Fatalf("st96 leaked scrape: %v", err)
	}
	if resLeak.OK() || len(resLeak.Failures) < 2 {
		t.Fatalf("expected leak + mode failures, got ok=%v failures=%v", resLeak.OK(), resLeak.Failures)
	}
}

func TestVerifyMultiKueueAndPairAndResultsDir(t *testing.T) {
	tmp := t.TempDir()

	// Single-cluster pair st06:st07 inside resultsDir
	rep06 := makeSingleReport("53.00%", "100.00%", "52.00%", [][]string{{"ALL", "35.0s", "44.0s", "45.0s", "35.5s", "8"}}, 0, 0, 0, 0, nil,
		"Qualifying Workloads: 8 (completed=8) | Excluded: 0 | Unadmitted: 0")
	rep07 := makeSingleReport("71.00%", "100.00%", "70.00%", [][]string{{"ALL", "1.1s", "28.0s", "29.0s", "4.8s", "8"}}, 0, 0, 0, 0, nil,
		"Qualifying Workloads: 8 (completed=8) | Excluded: 0 | Unadmitted: 0")
	writeJSONFixture(t, filepath.Join(tmp, "st06-metrics.json"), rep06)
	writeJSONFixture(t, filepath.Join(tmp, "st07-metrics.json"), rep07)

	// MultiKueue pair mk16:mk17 inside resultsDir
	mk16 := metrics.MultiKueueReport{
		Metadata: metrics.MultiKueueReportMetadata{WorkerCount: 2, JobSetCount: 12},
		DispatchSummary: metrics.DispatchSummary{
			WorkerCount: 2, TotalNodes: 8, TotalWorkerFinished: 12, TotalEvicted: 0, MinWorkerAdmitted: 6,
			Workers: []metrics.WorkerDispatchStat{
				{Worker: "worker-01", WorkerAdmitted: intPtr(6), WorkerFinished: intPtr(6), Evicted: intPtr(0)},
				{Worker: "worker-02", WorkerAdmitted: intPtr(6), WorkerFinished: intPtr(6), Evicted: intPtr(0)},
			},
		},
		Latencies: metrics.MultiKueueLatencies{
			ManagerAdmissionWait: [][]string{{"p-high", "12.0s", "13.0s", "13.5s", "12.2s", "4"}},
		},
		ManagerEvictionsSummary: [][]string{
			{"Manager Total Evictions", "kueue_evicted_workloads_total", "0", ""},
		},
	}
	mk17 := metrics.MultiKueueReport{
		Metadata: metrics.MultiKueueReportMetadata{WorkerCount: 2, JobSetCount: 12},
		DispatchSummary: metrics.DispatchSummary{
			WorkerCount: 2, TotalNodes: 8, TotalWorkerFinished: 12, TotalEvicted: 0, MinWorkerAdmitted: 6,
			Workers: []metrics.WorkerDispatchStat{
				{Worker: "worker-01", WorkerAdmitted: intPtr(6), WorkerFinished: intPtr(6), Evicted: intPtr(0)},
				{Worker: "worker-02", WorkerAdmitted: intPtr(6), WorkerFinished: intPtr(6), Evicted: intPtr(0)},
			},
		},
		Latencies: metrics.MultiKueueLatencies{
			ManagerAdmissionWait: [][]string{{"p-high", "1.4s", "2.1s", "2.3s", "1.6s", "4"}},
		},
		ManagerEvictionsSummary: [][]string{
			{"Manager Total Evictions", "kueue_evicted_workloads_total", "4", "Unique workloads evicted once: 4"},
			{"Manager Total Preemptions", "kueue_preempted_workloads_total", "4", "InClusterQueue=4"},
		},
		ManagerEvictionsBreakdown: [][]string{
			{"Preempted", "InClusterQueue", "p-low", "4"},
		},
	}
	writeJSONFixture(t, filepath.Join(tmp, "mk16.json"), mk16)
	writeJSONFixture(t, filepath.Join(tmp, "mk17.json"), mk17)

	// Also add mk03 to verify WorkerGroupCheck
	mk03 := metrics.MultiKueueReport{
		Metadata: metrics.MultiKueueReportMetadata{WorkerCount: 4, JobSetCount: 10},
		DispatchSummary: metrics.DispatchSummary{
			WorkerCount: 4, TotalNodes: 16, TotalWorkerFinished: 10, TotalEvicted: 0,
			Workers: []metrics.WorkerDispatchStat{
				{Worker: "worker-01", WorkerFinished: intPtr(3), Evicted: intPtr(0)},
				{Worker: "worker-02", WorkerFinished: intPtr(3), Evicted: intPtr(0)},
				{Worker: "worker-03", WorkerFinished: intPtr(2), Evicted: intPtr(0)},
				{Worker: "worker-04", WorkerFinished: intPtr(2), Evicted: intPtr(0)},
			},
		},
		ManagerEvictionsSummary: [][]string{{"Manager Total Evictions", "kueue_evicted_workloads_total", "0", ""}},
	}
	writeJSONFixture(t, filepath.Join(tmp, "mk03.json"), mk03)

	results, err := VerifyResultsDir(tmp, false)
	if err != nil {
		t.Fatalf("VerifyResultsDir: %v", err)
	}
	// Expect 5 individual scenarios (mk03, mk16, mk17, st06, st07) + 2 auto-discovered pairs (st06:st07, mk16:mk17) = 7 results.
	if len(results) != 7 {
		t.Fatalf("expected 7 results (5 scenarios + 2 pairs), got %d", len(results))
	}
	for _, r := range results {
		if !r.OK() {
			t.Errorf("target %s failed unexpectedly: %v", r.Target, r.Failures)
		}
	}

	// Verify pool-isolation failure detection on mk03 if pool-a/pool-b counts drift.
	mk03Bad := mk03
	mk03Bad.DispatchSummary.Workers = []metrics.WorkerDispatchStat{
		{Worker: "worker-01", WorkerFinished: intPtr(5), Evicted: intPtr(0)},
		{Worker: "worker-02", WorkerFinished: intPtr(0), Evicted: intPtr(0)},
		{Worker: "worker-03", WorkerFinished: intPtr(3), Evicted: intPtr(0)},
		{Worker: "worker-04", WorkerFinished: intPtr(2), Evicted: intPtr(0)},
	}
	mk03BadPath := filepath.Join(tmp, "bad-mk03.json")
	writeJSONFixture(t, mk03BadPath, mk03Bad)
	resBadMK03, err := VerifyScenarioByID("mk03", VerifyInputOptions{MetricsJSONPath: mk03BadPath})
	if err != nil {
		t.Fatalf("mk03 bad: %v", err)
	}
	if resBadMK03.OK() || len(resBadMK03.Failures) != 2 {
		t.Fatalf("expected 2 pool-isolation failures on bad mk03, got ok=%v failures=%v", resBadMK03.OK(), resBadMK03.Failures)
	}
}

func TestVerifyPairMK04MK05TheoreticalMargin(t *testing.T) {
	tmp := t.TempDir()
	makeMK := func(p50, p90, avg string) metrics.MultiKueueReport {
		return metrics.MultiKueueReport{
			Metadata: metrics.MultiKueueReportMetadata{WorkerCount: 2, JobSetCount: 9},
			DispatchSummary: metrics.DispatchSummary{
				WorkerCount: 2, TotalNodes: 8, TotalWorkerFinished: 9, TotalEvicted: 0,
			},
			Latencies: metrics.MultiKueueLatencies{
				ManagerAdmissionWait: [][]string{
					{"p-standard", p50, p90, p90, avg, "9"},
				},
			},
			ManagerEvictionsSummary: [][]string{{"Manager Total Evictions", "kueue_evicted_workloads_total", "0", ""}},
		}
	}
	aPath := filepath.Join(tmp, "mk04.json")
	bPath := filepath.Join(tmp, "mk05.json")
	writeJSONFixture(t, aPath, makeMK("1.2s", "11.8s", "5.45s"))
	writeJSONFixture(t, bPath, makeMK("1.0s", "11.5s", "2.60s"))

	pair, ok := PairExpectationByID("mk04:mk05")
	if !ok {
		t.Fatal("mk04:mk05 pair not found")
	}
	res, err := VerifyPair(pair, VerifyInputOptions{MetricsJSONPath: aPath}, VerifyInputOptions{MetricsJSONPath: bPath})
	if err != nil {
		t.Fatalf("VerifyPair(mk04:mk05): %v", err)
	}
	if !res.OK() {
		t.Fatalf("expected mk04:mk05 (A=5.45s, B=2.60s, delta=2.85s) to pass, got failures: %v", res.Failures)
	}

	// Regression: no meaningful BestEffortFIFO relief (delta=0.50s < 1.5s) must fail.
	bSlowPath := filepath.Join(tmp, "mk05-slow.json")
	writeJSONFixture(t, bSlowPath, makeMK("1.0s", "11.5s", "4.95s"))
	resBad, err := VerifyPair(pair, VerifyInputOptions{MetricsJSONPath: aPath}, VerifyInputOptions{MetricsJSONPath: bSlowPath})
	if err != nil {
		t.Fatalf("VerifyPair(mk04:mk05 slow): %v", err)
	}
	if resBad.OK() {
		t.Fatal("expected mk04:mk05 with 0.50s delta to fail")
	}
}
