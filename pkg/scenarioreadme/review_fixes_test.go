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
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestTestrunnerLabelAndCustomCmdHeadings(t *testing.T) {
	labelCases := []struct {
		label string
		cmd   string
		want  string
	}{
		{"", "", DefaultTestrunnerLabel},
		{"", DefaultTestrunnerCmd, DefaultTestrunnerLabel},
		{"", "kueue-optimizer/bin/kueue-optimizer testrunner", "kueue-optimizer testrunner"},
		{"", "python3 deploy/scripts/testrunner.py", "testrunner.py"},
		{"", "bash ./scripts/run-chamber.sh --fast", "run-chamber.sh --fast"},
		{"", "./tools/custom-runner replay", "custom-runner replay"},
		{"explicit-runner", "python3 deploy/scripts/testrunner.py", "explicit-runner"},
	}
	for _, tc := range labelCases {
		if got := resolveTestrunnerLabel(tc.label, tc.cmd); got != tc.want {
			t.Errorf("resolveTestrunnerLabel(%q, %q) = %q, want %q", tc.label, tc.cmd, got, tc.want)
		}
	}

	// Build a minimal scenario containing BOTH a Kueue Configuration (Section 5.0)
	// and a workload (Section 7.0 Part 3).
	t0 := "2026-08-01T00:00:00Z"
	t1 := "2026-08-01T00:00:10Z"
	scDir := filepath.Join(t.TempDir(), "custom-headings")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "8", "32Gi", "110", nil, nil)},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "config.kueue.x-k8s.io/v1beta2",
			"kind":       "Configuration",
		}},
	})
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), []map[string]any{
		{
			"timestamp": t1, "eventType": "New", "workloadState": "NotAdmitted",
			"payload": map[string]any{
				"objectKind": "Job", "name": "j1", "namespace": "team-a", "localQueueName": "lq",
				"object": makeTestJob("j1", "team-a", "lq", "4", "8Gi", map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "1800"}),
			},
		},
	})
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	// 1. Default options keep exact canonical heading.
	mdDef, err := GenerateReadmeForScenario(scDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"When replaying this scenario, `kueue-optimizer testrunner` applies",
		"#### Part 3 — Recommended `kueue-optimizer testrunner` Settings",
	} {
		if !strings.Contains(mdDef, want) {
			t.Errorf("default README missing %q", want)
		}
	}

	// 2. Custom TestrunnerCmd derives matching label in BOTH Section 5.0 and Section 7.0 Part 3.
	mdCustomCmd, err := GenerateReadmeForScenarioWithOptions(scDir, RenderOptions{
		TestrunnerCmd: "./tools/my-runner replay",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"When replaying this scenario, `my-runner replay` applies",
		"#### Part 3 — Recommended `my-runner replay` Settings",
		"./tools/my-runner replay ",
	} {
		if !strings.Contains(mdCustomCmd, want) {
			t.Errorf("custom TestrunnerCmd README missing %q", want)
		}
	}

	// 3. Explicit TestrunnerLabel overrides derived label via RunOptions too.
	outPath := filepath.Join(scDir, "CUSTOM.md")
	var stdout, stderr bytes.Buffer
	code := Run(RunOptions{
		Scenarios:       []string{scDir},
		Filename:        "CUSTOM.md",
		TestrunnerCmd:   "./tools/my-runner replay",
		TestrunnerLabel: "custom-label-v2",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run with TestrunnerLabel exited %d: stderr=%s", code, stderr.String())
	}
	raw, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"When replaying this scenario, `custom-label-v2` applies",
		"#### Part 3 — Recommended `custom-label-v2` Settings",
	} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("Run README with TestrunnerLabel missing %q", want)
		}
	}
}

func TestGitFallbackRepoRootDetectionAndMultiRepoRun(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	writeMinimalScenario := func(dir string) {
		t.Helper()
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		writeJSONL(t, filepath.Join(dir, "infra.json"), []map[string]any{
			{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "4", "16Gi", "110", nil, nil)},
		})
		writeJSONL(t, filepath.Join(dir, "workflows.json"), nil)
		writeJSONL(t, filepath.Join(dir, "execution-time.json"), nil)
	}

	// 1. External repo with a .git directory (no go.mod, no deploy/base/kustomization.yaml).
	repoDir := filepath.Join(t.TempDir(), "external-repo")
	if err := os.MkdirAll(filepath.Join(repoDir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	scDir := filepath.Join(repoDir, "testscenarios", "nested", "sc-git-dir")
	writeMinimalScenario(scDir)

	gotRoot := findRepoRootFrom(scDir)
	if gotRoot != resolvePathAbs(repoDir) {
		t.Fatalf("findRepoRootFrom(.git dir) = %q, want %q", gotRoot, resolvePathAbs(repoDir))
	}
	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatalf("AnalyzeScenario: %v", err)
	}
	if a.RelDir != "testscenarios/nested/sc-git-dir" {
		t.Errorf("expected relative path from .git dir root, got %q", a.RelDir)
	}

	// 2. External git worktree with a .git regular file.
	wtDir := filepath.Join(t.TempDir(), "external-worktree")
	if err := os.MkdirAll(wtDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wtDir, ".git"), []byte("gitdir: /tmp/fake.git/worktrees/wt\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	scWT := filepath.Join(wtDir, "testscenarios", "sc-git-file")
	writeMinimalScenario(scWT)

	gotWTRoot := findRepoRootFrom(scWT)
	if gotWTRoot != resolvePathAbs(wtDir) {
		t.Fatalf("findRepoRootFrom(.git file) = %q, want %q", gotWTRoot, resolvePathAbs(wtDir))
	}

	// 3. Running Run() with scenarios from two distinct .git repos resolves each against its own root.
	var stdout, stderr bytes.Buffer
	code := Run(RunOptions{Scenarios: []string{scDir, scWT}}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run across two .git repos exited %d: stderr=%s", code, stderr.String())
	}
	mdA, err := os.ReadFile(filepath.Join(scDir, "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	mdB, err := os.ReadFile(filepath.Join(scWT, "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(mdA), "`testscenarios/nested/sc-git-dir`") {
		t.Errorf("repo A README did not resolve relative to repo A root:\n%s", string(mdA))
	}
	if !strings.Contains(string(mdB), "`testscenarios/sc-git-file`") {
		t.Errorf("repo B README did not resolve relative to repo B root:\n%s", string(mdB))
	}

	// 4. Running Run(All: true) from a nested subdirectory of a .git repo discovers <repo>/testscenarios.
	subDir := filepath.Join(repoDir, "some", "deep", "subdir")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(subDir)
	stdout.Reset()
	stderr.Reset()
	code = Run(RunOptions{All: true, Check: true}, &stdout, &stderr)
	if code != 0 || !strings.Contains(stdout.String(), "OK: All 1 scenario README file(s) are in sync") {
		t.Fatalf("Run(--all --check) from subdirectory of .git repo failed: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
}

func TestDeterministicCohortNominalQuotaSummation(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	scDir := filepath.Join(t.TempDir(), "det-cohort-sum")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	records := []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "100", "256Gi", "110", nil, nil)},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "ClusterQueue",
			"metadata":   map[string]any{"name": "cq-main"},
			"spec": map[string]any{
				"cohortName": "cohort-00",
				"resourceGroups": []any{map[string]any{
					"coveredResources": []any{"cpu"},
					"flavors": []any{map[string]any{
						"name":      "f1",
						"resources": []any{map[string]any{"name": "cpu", "nominalQuota": "333m"}},
					}},
				}},
			},
		}},
	}
	// Add 25 cohorts with fractional CPU quotas that exhibit IEEE-754 non-associativity under random map order.
	fracMillis := []string{"100m", "200m", "300m", "700m", "1100m", "1300m", "1700m"}
	for i := range 25 {
		records = append(records, map[string]any{
			"timestamp": t0,
			"eventType": "New",
			"payload": map[string]any{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Cohort",
				"metadata":   map[string]any{"name": fmt.Sprintf("cohort-%02d", i)},
				"spec": map[string]any{
					"resourceGroups": []any{map[string]any{
						"coveredResources": []any{"cpu"},
						"flavors": []any{map[string]any{
							"name":      "f1",
							"resources": []any{map[string]any{"name": "cpu", "nominalQuota": fracMillis[i%len(fracMillis)]}},
						}},
					}},
				},
			},
		})
	}
	writeJSONL(t, filepath.Join(scDir, "infra.json"), records)
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), nil)
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatal(err)
	}
	first := RenderScenarioReadme(a, RenderOptions{})
	for i := range 30 {
		got := RenderScenarioReadme(a, RenderOptions{})
		if got != first {
			t.Fatalf("non-deterministic README render on iteration %d:\n%s", i, firstLineDiff(got, first))
		}
	}
}

func TestSystemNamespacesAndLabelSelectorMatching(t *testing.T) {
	// Default unmanaged namespaces must match schema.Contract.SystemNamespacesWithoutDefault().
	for _, sysNS := range []string{"kube-system", "kube-public", "kube-node-lease", "kueue-system", "jobset-system", "infra-pods"} {
		if isNamespaceKueueManaged(sysNS, nil, nil) {
			t.Errorf("system namespace %q should be unmanaged by default", sysNS)
		}
	}
	for _, userNS := range []string{"default", "team-a"} {
		if !isNamespaceKueueManaged(userNS, nil, nil) {
			t.Errorf("user namespace %q should be managed by default", userNS)
		}
	}

	nsLabels := map[string]string{
		"kubernetes.io/metadata.name": "team-a",
		"env":                         "prod",
		"tier":                        "gold",
	}
	cases := []struct {
		name string
		sel  *metav1.LabelSelector
		want bool
	}{
		{"empty_matches_all", &metav1.LabelSelector{}, true},
		{"matchLabels_hit", &metav1.LabelSelector{MatchLabels: map[string]string{"env": "prod"}}, true},
		{"matchLabels_miss", &metav1.LabelSelector{MatchLabels: map[string]string{"env": "dev"}}, false},
		{"expr_In_hit", &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "tier", Operator: metav1.LabelSelectorOpIn, Values: []string{"gold", "silver"}}}}, true},
		{"expr_NotIn_miss", &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "env", Operator: metav1.LabelSelectorOpNotIn, Values: []string{"prod"}}}}, false},
		{"expr_Exists_hit", &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "tier", Operator: metav1.LabelSelectorOpExists}}}, true},
		{"expr_DoesNotExist_hit", &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "exclude", Operator: metav1.LabelSelectorOpDoesNotExist}}}, true},
		{"invalid_operator_fails_closed", &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "env", Operator: "BogusOp", Values: []string{"prod"}}}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := matchesLabelSelector(nsLabels, tc.sel); got != tc.want {
				t.Errorf("matchesLabelSelector(%v) = %v, want %v", tc.sel, got, tc.want)
			}
		})
	}
}

func TestBuildTargetWindowPlanNoSlowMotionAndP90Drain(t *testing.T) {
	// 1. Short scenario (T100 = 120s < 300s): never recommend slow-motion (--speedup < 1.0).
	shortA := &ScenarioAnalysis{
		ClusterCap:         map[string]float64{"cpu": 10},
		PrimarySatResource: "cpu",
		PrimarySatLabel:    "`cpu`",
		TestLengthSec:      60,
		UnadmittedWFs: []*ParsedWorkload{
			{Kind: "Job", TotalRequests: map[string]float64{"cpu": 10}, DurationSec: 120, FoundDuration: true},
		},
	}
	if p := shortA.BuildTargetWindowPlan(300.0, "5m"); p != nil {
		t.Errorf("expected nil 5m plan for T100=120s, got %+v", p)
	}
	if p := shortA.BuildTargetWindowPlan(600.0, "10m"); p != nil {
		t.Errorf("expected nil 10m plan for T100=120s, got %+v", p)
	}

	// 2. Medium scenario (T100 = 450s): 5m plan >= 1.0x succeeds, 10m plan returns nil.
	medA := &ScenarioAnalysis{
		ClusterCap:         map[string]float64{"cpu": 10},
		PrimarySatResource: "cpu",
		PrimarySatLabel:    "`cpu`",
		TestLengthSec:      100,
		UnadmittedWFs: []*ParsedWorkload{
			{Kind: "Job", TotalRequests: map[string]float64{"cpu": 10}, DurationSec: 450, FoundDuration: true},
		},
	}
	p5 := medA.BuildTargetWindowPlan(300.0, "5m")
	if p5 == nil || p5.SpeedupStr != "1.500" {
		t.Fatalf("expected 5m plan with speedup 1.500, got %+v", p5)
	}
	if p10 := medA.BuildTargetWindowPlan(600.0, "10m"); p10 != nil {
		t.Errorf("expected nil 10m plan for T100=450s, got %+v", p10)
	}

	// 3. Heavy-tail durations with compArrivalSec > targetSec: fullDrainSec must use P90, not P50.
	// 9 jobs at 10s + 1 job at 1000s (each 10 CPU on 10 CPU cluster):
	// T100 = 1090s, targetSec = 300s -> speedup = 1090/300 = 3.6333...
	// TestLengthSec = 3000s -> compArrivalSec = 3000 / 3.6333 = 825.688s (> 300s).
	// P50 = 10s -> compP50 = 2.75s -> ceil(828.44) = 829s.
	// P90 = 109s (linear interp at pos=0.9*9=8.1 -> 10 + 0.1*990 = 109s) -> compP90 = 30.0s -> ceil(855.69) = 856s.
	wfs := make([]*ParsedWorkload, 0, 10)
	for i := range 9 {
		wfs = append(wfs, &ParsedWorkload{
			Name: fmt.Sprintf("short-%d", i), Kind: "Job",
			TotalRequests: map[string]float64{"cpu": 10}, DurationSec: 10, FoundDuration: true,
		})
	}
	wfs = append(wfs, &ParsedWorkload{
		Name: "tail", Kind: "Job",
		TotalRequests: map[string]float64{"cpu": 10}, DurationSec: 1000, FoundDuration: true,
	})
	tailA := &ScenarioAnalysis{
		ClusterCap:         map[string]float64{"cpu": 10},
		PrimarySatResource: "cpu",
		PrimarySatLabel:    "`cpu`",
		TestLengthSec:      3000,
		UnadmittedWFs:      wfs,
	}
	pTail := tailA.BuildTargetWindowPlan(300.0, "5m")
	if pTail == nil {
		t.Fatal("expected non-nil 5m plan for heavy-tail scenario")
	}
	if !strings.Contains(pTail.Note, "--duration 856s") {
		t.Errorf("expected P90-based fullDrainSec (--duration 856s), got note: %s", pTail.Note)
	}
}

func TestExtractRGTotalsMultiFlavorLimitsNoOverwrite(t *testing.T) {
	qtyPtr := func(s string) *resource.Quantity {
		q := resource.MustParse(s)
		return &q
	}
	// Single-flavor CQ keeps plain value without flavor prefix.
	single := ExtractRGTotals([]kueuev1beta2.ResourceGroup{{
		Flavors: []kueuev1beta2.FlavorQuotas{{
			Name: "f1",
			Resources: []kueuev1beta2.ResourceQuota{
				{Name: "cpu", NominalQuota: resource.MustParse("16"), BorrowingLimit: qtyPtr("8"), LendingLimit: qtyPtr("4")},
			},
		}},
	}})
	if single.BorrowLimits["cpu"] != "8" || single.LendLimits["cpu"] != "4" {
		t.Fatalf("unexpected single-flavor limits: borrow=%v lend=%v", single.BorrowLimits, single.LendLimits)
	}

	// Multi-flavor CQ preserves per-flavor limits instead of overwriting previous flavor.
	multi := ExtractRGTotals([]kueuev1beta2.ResourceGroup{{
		Flavors: []kueuev1beta2.FlavorQuotas{
			{
				Name: "flavor-a",
				Resources: []kueuev1beta2.ResourceQuota{
					{Name: "cpu", NominalQuota: resource.MustParse("16"), BorrowingLimit: qtyPtr("10"), LendingLimit: qtyPtr("5")},
					{Name: "google.com/tpu", NominalQuota: resource.MustParse("4"), BorrowingLimit: qtyPtr("2")},
				},
			},
			{
				Name: "flavor-b",
				Resources: []kueuev1beta2.ResourceQuota{
					{Name: "cpu", NominalQuota: resource.MustParse("32"), BorrowingLimit: qtyPtr("20"), LendingLimit: qtyPtr("15")},
					{Name: "google.com/tpu", NominalQuota: resource.MustParse("8")},
				},
			},
		},
	}})
	if got := multi.BorrowLimits["cpu"]; got != "flavor-a:10, flavor-b:20" {
		t.Errorf("multi-flavor cpu BorrowLimits = %q, want %q", got, "flavor-a:10, flavor-b:20")
	}
	if got := multi.LendLimits["cpu"]; got != "flavor-a:5, flavor-b:15" {
		t.Errorf("multi-flavor cpu LendLimits = %q, want %q", got, "flavor-a:5, flavor-b:15")
	}
	if got := multi.BorrowLimits["google.com/tpu"]; got != "flavor-a:2" {
		t.Errorf("multi-flavor partial tpu BorrowLimits = %q, want %q", got, "flavor-a:2")
	}
}

func TestArrivalRateFencepostSinglePriorityAndSubSecondHistogram(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	t1 := "2026-08-01T00:01:00Z"

	// 1. Two arrivals 60s apart, single priority -> (2-1)/60s = 1.00/min (60.0/hr), and ONLY 1 duration histogram.
	scFence := filepath.Join(t.TempDir(), "fencepost")
	if err := os.MkdirAll(scFence, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(scFence, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "8", "32Gi", "110", nil, nil)},
	})
	writeJSONL(t, filepath.Join(scFence, "workflows.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{
			"objectKind": "Job", "name": "j1", "namespace": "team-a", "localQueueName": "lq",
			"object": makeTestJob("j1", "team-a", "lq", "4", "8Gi", map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "60"}),
		}},
		{"timestamp": t1, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{
			"objectKind": "Job", "name": "j2", "namespace": "team-a", "localQueueName": "lq",
			"object": makeTestJob("j2", "team-a", "lq", "4", "8Gi", map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "60"}),
		}},
	})
	writeJSONL(t, filepath.Join(scFence, "execution-time.json"), nil)

	mdFence, err := GenerateReadmeForScenario(scFence)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(mdFence, "**1.00 workloads/min** (**60.0 workloads/hour**)") {
		t.Errorf("expected fencepost-corrected arrival rate 1.00/min (60.0/hr):\n%s", mdFence)
	}
	if strings.Contains(mdFence, "#### Per-Priority Duration Histograms") {
		t.Errorf("single priority class must not duplicate duration histogram")
	}
	if strings.Contains(mdFence, "--speedup 0.") {
		t.Errorf("short scenario must not recommend slow-motion --speedup < 1.0")
	}

	// 2. Sub-second burst (0.3s span): skip arrival rate AND skip degenerate arrival histogram bins.
	burstH := RenderTimelineArrivalHistogram([]float64{0.0, 0.1, 0.2, 0.3}, 0.3, 12, 32)
	if !strings.Contains(burstH, "sub-second burst") || strings.Contains(burstH, "0.1s -") {
		t.Errorf("expected sub-second burst summary without duplicate bins, got:\n%s", burstH)
	}

	// 3. 1.0s span with 12 buckets uses 2-decimal precision so no [x - x] duplicate endpoints appear.
	oneSecH := RenderTimelineArrivalHistogram([]float64{0.0, 0.5, 1.0}, 1.0, 12, 32)
	for _, line := range strings.Split(oneSecH, "\n") {
		if strings.Contains(line, "[") && strings.Contains(line, " - ") {
			start := strings.Index(line, "[")
			end := strings.Index(line, "]")
			if start >= 0 && end > start {
				lo, hi, ok := strings.Cut(line[start+1:end], " - ")
				if ok && strings.TrimSpace(lo) == strings.TrimSpace(hi) {
					t.Errorf("found degenerate equal bin endpoints in %q", line)
				}
			}
		}
	}

	// 4. Two priority classes must emit BOTH aggregated and per-priority duration histograms.
	scMultiP := filepath.Join(t.TempDir(), "multi-prio")
	if err := os.MkdirAll(scMultiP, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(scMultiP, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "8", "32Gi", "110", nil, nil)},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "WorkloadPriorityClass", "metadata": map[string]any{"name": "high"}, "value": 100}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "WorkloadPriorityClass", "metadata": map[string]any{"name": "low"}, "value": 10}},
	})
	jHigh := makeTestJob("j-hi", "team-a", "lq", "2", "4Gi", map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "30"})
	jHigh["metadata"].(map[string]any)["labels"].(map[string]any)["kueue.x-k8s.io/priority-class"] = "high"
	jLow := makeTestJob("j-lo", "team-a", "lq", "2", "4Gi", map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "90"})
	jLow["metadata"].(map[string]any)["labels"].(map[string]any)["kueue.x-k8s.io/priority-class"] = "low"
	writeJSONL(t, filepath.Join(scMultiP, "workflows.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Job", "name": "j-hi", "namespace": "team-a", "localQueueName": "lq", "object": jHigh}},
		{"timestamp": t1, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Job", "name": "j-lo", "namespace": "team-a", "localQueueName": "lq", "object": jLow}},
	})
	writeJSONL(t, filepath.Join(scMultiP, "execution-time.json"), nil)

	mdMultiP, err := GenerateReadmeForScenario(scMultiP)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"#### Aggregated Duration Histogram (All Unadmitted Workloads)",
		"#### Per-Priority Duration Histograms",
		"Priority: high (value=100)",
		"Priority: low (value=10)",
	} {
		if !strings.Contains(mdMultiP, want) {
			t.Errorf("multi-priority README missing %q", want)
		}
	}
}

func TestKubernetesPriorityClassValueResolvedInReadme(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	scDir := filepath.Join(t.TempDir(), "k8s-pc-prio")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "8", "32Gi", "110", nil, nil)},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "scheduling.k8s.io/v1",
			"kind":       "PriorityClass",
			"metadata":   map[string]any{"name": "k8s-gold"},
			"value":      750,
		}},
	})
	j := makeTestJob("j-gold", "team-a", "lq", "2", "4Gi", map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "30"})
	j["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["priorityClassName"] = "k8s-gold"
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Job", "name": "j-gold", "namespace": "team-a", "localQueueName": "lq", "object": j}},
	})
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatalf("AnalyzeScenario: %v", err)
	}
	if got := a.PriorityValueByName["k8s-gold"]; got != 750 {
		t.Fatalf("PriorityValueByName[k8s-gold] = %d, want 750", got)
	}
	if len(a.UnadmittedWFs) != 1 || a.UnadmittedWFs[0].PriorityValue != 750 {
		t.Fatalf("UnadmittedWFs[0].PriorityValue = %+v, want 750", a.UnadmittedWFs)
	}
	md, err := GenerateReadmeForScenario(scDir)
	if err != nil {
		t.Fatalf("GenerateReadmeForScenario(k8s-pc-only): %v", err)
	}
	if strings.Contains(md, "all workloads run at default priority") {
		t.Errorf("Section 5.2 contradicted Section 7.1 when K8s PriorityClass is defined:\n%s", md)
	}
	for _, want := range []string{"**1** `PriorityClass`(es)", "`k8s-gold`", "**`750`**"} {
		if !strings.Contains(md, want) {
			t.Errorf("K8s PriorityClass README missing %q", want)
		}
	}
}

func TestSeparateWPCAndK8sPriorityClassCollisionAndGlobalDefault(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	scDir := filepath.Join(t.TempDir(), "prio-sep")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "8", "32Gi", "110", nil, nil)},
		// Same name "gold" across WPC (100) and K8s PriorityClass (900), plus k8s-only (500) and globalDefault (50).
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "WorkloadPriorityClass",
			"metadata":   map[string]any{"name": "gold"},
			"value":      100,
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "scheduling.k8s.io/v1",
			"kind":       "PriorityClass",
			"metadata":   map[string]any{"name": "gold"},
			"value":      900,
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "scheduling.k8s.io/v1",
			"kind":       "PriorityClass",
			"metadata":   map[string]any{"name": "k8s-only"},
			"value":      500,
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion":    "scheduling.k8s.io/v1",
			"kind":          "PriorityClass",
			"metadata":      map[string]any{"name": "cluster-default"},
			"value":         50,
			"globalDefault": true,
		}},
	})

	// 1. Job referencing WPC "gold" -> must resolve to 100 (NOT 900).
	jWPC := makeTestJob("j-wpc-gold", "team-a", "lq", "1", "2Gi", map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "30"})
	jWPC["metadata"].(map[string]any)["labels"].(map[string]any)["kueue.x-k8s.io/priority-class"] = "gold"

	// 2. Job referencing K8s PriorityClass "gold" -> must resolve to 900 (NOT 100).
	jK8s := makeTestJob("j-k8s-gold", "team-a", "lq", "1", "2Gi", map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "30"})
	jK8s["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["priorityClassName"] = "gold"

	// 3. Job referencing WPC "k8s-only" (does NOT exist as WPC, only as K8s PriorityClass) -> must NOT cross-lookup (value=0).
	jCross := makeTestJob("j-cross", "team-a", "lq", "1", "2Gi", map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "30"})
	jCross["metadata"].(map[string]any)["labels"].(map[string]any)["kueue.x-k8s.io/priority-class"] = "k8s-only"

	// 4. Job with no explicit priority -> must inherit K8s globalDefault "cluster-default" (value=50).
	jDef := makeTestJob("j-default", "team-a", "lq", "1", "2Gi", map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "30"})

	// 5. JobSet with a zero-replica first replicatedJob (priorityClassName=k8s-only) and active second replicatedJob (priorityClassName=gold).
	jsZero := map[string]any{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind":       "JobSet",
		"metadata": map[string]any{
			"name":        "js-zero-tpl",
			"namespace":   "team-a",
			"labels":      map[string]any{"kueue.x-k8s.io/queue-name": "lq"},
			"annotations": map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "30"},
		},
		"spec": map[string]any{
			"replicatedJobs": []any{
				map[string]any{
					"name":     "disabled",
					"replicas": 0,
					"template": map[string]any{"spec": map[string]any{"parallelism": 1, "template": map[string]any{"spec": map[string]any{
						"priorityClassName": "k8s-only",
						"containers":        []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}},
					}}}},
				},
				map[string]any{
					"name":     "active",
					"replicas": 1,
					"template": map[string]any{"spec": map[string]any{"parallelism": 1, "template": map[string]any{"spec": map[string]any{
						"priorityClassName": "gold",
						"containers":        []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}},
					}}}},
				},
			},
		},
	}

	writeJSONL(t, filepath.Join(scDir, "workflows.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Job", "name": "j-wpc-gold", "namespace": "team-a", "localQueueName": "lq", "object": jWPC}},
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Job", "name": "j-k8s-gold", "namespace": "team-a", "localQueueName": "lq", "object": jK8s}},
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Job", "name": "j-cross", "namespace": "team-a", "localQueueName": "lq", "object": jCross}},
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Job", "name": "j-default", "namespace": "team-a", "localQueueName": "lq", "object": jDef}},
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "JobSet", "name": "js-zero-tpl", "namespace": "team-a", "localQueueName": "lq", "object": jsZero}},
	})
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatalf("AnalyzeScenario: %v", err)
	}
	if len(a.K8sPCByName) != 3 || len(a.WPCByName) != 1 {
		t.Fatalf("expected K8sPCByName=3 WPCByName=1, got %d / %d", len(a.K8sPCByName), len(a.WPCByName))
	}
	byName := map[string]*ParsedWorkload{}
	for _, w := range a.UnadmittedWFs {
		byName[w.Name] = w
	}
	if byName["j-wpc-gold"].PriorityValue != 100 {
		t.Errorf("WPC gold resolved to %d, want 100", byName["j-wpc-gold"].PriorityValue)
	}
	if byName["j-k8s-gold"].PriorityValue != 900 {
		t.Errorf("K8s PriorityClass gold resolved to %d, want 900", byName["j-k8s-gold"].PriorityValue)
	}
	if byName["j-cross"].PriorityValue != 0 {
		t.Errorf("cross-kind WPC reference to K8s-only PC resolved to %d, want 0", byName["j-cross"].PriorityValue)
	}
	if byName["j-default"].PriorityClass != "cluster-default" || byName["j-default"].PriorityValue != 50 {
		t.Errorf("globalDefault K8s PC not applied: got (%q, %d), want (cluster-default, 50)", byName["j-default"].PriorityClass, byName["j-default"].PriorityValue)
	}
	if byName["js-zero-tpl"].PriorityClass != "gold" || byName["js-zero-tpl"].PriorityValue != 900 {
		t.Errorf("JobSet should skip replicas=0 template and pick active gold (900), got (%q, %d)", byName["js-zero-tpl"].PriorityClass, byName["js-zero-tpl"].PriorityValue)
	}

	md, err := GenerateReadmeForScenario(scDir)
	if err != nil {
		t.Fatalf("GenerateReadmeForScenario: %v", err)
	}
	for _, want := range []string{
		"**1** `WorkloadPriorityClass`(es) · **3** `PriorityClass`(es)",
		"#### Kubernetes Priority Classes (`PriorityClass`)",
		"`globalDefault: true`",
		"`gold (PriorityClass)` | `900`",
		"`gold (WPC)` | `100`",
		"`gold (PriorityClass)`:2",
		"`gold (WPC)`:1",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("rendered README missing %q", want)
		}
	}
}

func TestK8sGlobalDefaultPriorityAndPodGroupPriorityResolution(t *testing.T) {
	scDir := t.TempDir()
	t0 := "2026-08-01T00:00:00Z"

	// K8s-only PriorityClasses (zero WPCs) with TWO globalDefault=true classes:
	// Kubernetes Priority admission plugin picks the lowest numeric value (10 < 500).
	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "16", "64Gi", "110", nil, nil)},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass",
			"metadata": map[string]any{"name": "aaa-high-default"}, "value": 500, "globalDefault": true,
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass",
			"metadata": map[string]any{"name": "zzz-low-default"}, "value": 10, "globalDefault": true,
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass",
			"metadata": map[string]any{"name": "burst"}, "value": 900,
		}},
	})

	// 1. Job with malformed/empty priority annotation must NOT shadow globalDefault ("zzz-low-default"=10).
	jBadAnn := makeTestJob("j-bad-ann", "team-a", "lq", "1", "2Gi", map[string]any{
		"kueue-optimizer.gke.io/pod-execution-time-seconds": "30",
		"kueue-optimizer.gke.io/priority":                   "not-a-number",
	})
	// 2. PodGroup where member 1 has no explicit priority and member 2 specifies priorityClassName="burst".
	podPG1 := map[string]any{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{
			"name": "pg-pod-0", "namespace": "team-a", "creationTimestamp": t0,
			"labels":      map[string]any{"kueue.x-k8s.io/queue-name": "lq", "kueue.x-k8s.io/pod-group-name": "pg-backfill"},
			"annotations": map[string]any{"kueue.x-k8s.io/pod-group-total-count": "2", "kueue-optimizer.gke.io/pod-execution-time-seconds": "30"},
		},
		"spec": map[string]any{"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}}},
	}
	podPG2 := map[string]any{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{
			"name": "pg-pod-1", "namespace": "team-a", "creationTimestamp": t0,
			"labels":      map[string]any{"kueue.x-k8s.io/queue-name": "lq", "kueue.x-k8s.io/pod-group-name": "pg-backfill"},
			"annotations": map[string]any{"kueue.x-k8s.io/pod-group-total-count": "2", "kueue-optimizer.gke.io/pod-execution-time-seconds": "30"},
		},
		"spec": map[string]any{
			"priorityClassName": "burst",
			"containers":        []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}},
		},
	}

	writeJSONL(t, filepath.Join(scDir, "workflows.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Job", "name": "j-bad-ann", "namespace": "team-a", "localQueueName": "lq", "object": jBadAnn}},
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Pod", "name": "pg-pod-0", "namespace": "team-a", "localQueueName": "lq", "object": podPG1}},
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Pod", "name": "pg-pod-1", "namespace": "team-a", "localQueueName": "lq", "object": podPG2}},
	})
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatalf("AnalyzeScenario: %v", err)
	}
	byName := map[string]*ParsedWorkload{}
	for _, w := range a.UnadmittedWFs {
		byName[w.Name] = w
	}
	if got := byName["j-bad-ann"]; got == nil || got.PriorityClass != "zzz-low-default" || got.PriorityValue != 10 {
		t.Errorf("malformed priority annotation shadowed lowest-value globalDefault: got %+v, want (zzz-low-default, 10)", got)
	}
	if got := byName["pg-backfill"]; got == nil || got.PriorityClass != "burst" || got.PriorityValue != 900 {
		t.Errorf("PodGroup failed to backfill explicit priority from later member: got %+v, want (burst, 900)", got)
	}
	md, err := GenerateReadmeForScenario(scDir)
	if err != nil {
		t.Fatalf("GenerateReadmeForScenario: %v", err)
	}
	if !strings.Contains(md, "#### Kubernetes Priority Classes (`PriorityClass`)") {
		t.Errorf("K8s-only PriorityClass scenario missing explicit Kubernetes Priority Classes heading")
	}
}

func TestEmptyCQResourceGroupsT0ConfigRetentionAndPodGroupMerge(t *testing.T) {
	t0 := "2026-08-01T00:00:00Z"
	tLater := "2026-08-01T00:00:30Z"
	scDir := filepath.Join(t.TempDir(), "pass6-readme")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "8", "32Gi", "110", nil, nil)},
		// CQ with empty resourceGroups -> zero quota resources, must render valid GFM table!
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue",
			"metadata": map[string]any{"name": "cq-empty-rg"},
			"spec":     map[string]any{"resourceGroups": []any{}},
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "WorkloadPriorityClass",
			"metadata": map[string]any{"name": "wpc-top"}, "value": 1000,
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass",
			"metadata": map[string]any{"name": "k8s-mid"}, "value": 500,
		}},
		// Configuration at t0 followed by post-t0 Deleted event -> must keep t0 Configuration!
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration",
			"fairSharing": map[string]any{"enable": true},
		}},
		{"timestamp": tLater, "eventType": "Deleted", "payload": map[string]any{
			"apiVersion": "config.kueue.x-k8s.io/v1beta2", "kind": "Configuration",
		}},
	})
	// PodGroup where member 0 has Admitted + K8s PC (500) and NO pod-group-total-count,
	// while member 1 has NotAdmitted + WPC (1000) + pod-group-total-count="2".
	podPG0 := map[string]any{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{
			"name": "pg-rank-0", "namespace": "team-a", "creationTimestamp": t0,
			"labels":      map[string]any{"kueue.x-k8s.io/queue-name": "lq", "kueue.x-k8s.io/pod-group-name": "pg-rank"},
			"annotations": map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "30"},
		},
		"spec": map[string]any{
			"priorityClassName": "k8s-mid",
			"containers":        []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}},
		},
	}
	podPG1 := map[string]any{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{
			"name": "pg-rank-1", "namespace": "team-a", "creationTimestamp": t0,
			"labels": map[string]any{
				"kueue.x-k8s.io/queue-name":     "lq",
				"kueue.x-k8s.io/pod-group-name": "pg-rank",
				"kueue.x-k8s.io/priority-class": "wpc-top",
			},
			"annotations": map[string]any{
				"kueue.x-k8s.io/pod-group-total-count":              "2",
				"kueue-optimizer.gke.io/pod-execution-time-seconds": "30",
			},
		},
		"spec": map[string]any{
			"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}},
		},
	}
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "workloadState": "Admitted", "payload": map[string]any{"objectKind": "Pod", "name": "pg-rank-0", "namespace": "team-a", "localQueueName": "lq", "object": podPG0}},
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Pod", "name": "pg-rank-1", "namespace": "team-a", "localQueueName": "lq", "object": podPG1}},
	})
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatalf("AnalyzeScenario: %v", err)
	}
	if a.KueueConfiguration == nil {
		t.Errorf("post-t0 Configuration Deleted event wiped out t0 KueueConfiguration")
	}
	if len(a.UnadmittedWFs) != 1 {
		t.Fatalf("expected PodGroup backfilled to NotAdmitted in UnadmittedWFs, got unadmitted=%d", len(a.UnadmittedWFs))
	}
	pg := a.UnadmittedWFs[0]
	if pg.PriorityClass != "wpc-top" || pg.PriorityValue != 1000 || pg.PriorityKind != "WPC" {
		t.Errorf("PodGroup failed to upgrade PriorityClass -> WPC: got (%q, %d, %q)", pg.PriorityClass, pg.PriorityValue, pg.PriorityKind)
	}
	if pg.PGTotalCount == nil || *pg.PGTotalCount != 2 {
		t.Errorf("PodGroup failed to backfill PGTotalCount=2 from later member: got %v", pg.PGTotalCount)
	}

	md, err := GenerateReadmeForScenario(scDir)
	if err != nil {
		t.Fatalf("GenerateReadmeForScenario: %v", err)
	}
	if strings.Contains(md, "|  |") {
		t.Errorf("empty-resourceGroups ClusterQueue rendered malformed GFM empty column '|  |':\n%s", md)
	}
	if !strings.Contains(md, "| `cq-empty-rg` |") {
		t.Errorf("expected cq-empty-rg row in ClusterQueue table")
	}
}

func TestPodGroupTotalCountValidationAndMissingLocalQueueEscaping(t *testing.T) {
	// 1. (#21) parsePodGroupTotalCount rejects zero, negative, and non-integer values.
	for _, raw := range []string{"", "0", "-1", "-42", "abc"} {
		if got := parsePodGroupTotalCount(map[string]string{"kueue.x-k8s.io/pod-group-total-count": raw}, nil); got != nil {
			t.Errorf("parsePodGroupTotalCount(%q) = %d, want nil", raw, *got)
		}
	}
	if got := parsePodGroupTotalCount(map[string]string{"kueue.x-k8s.io/pod-group-total-count": "2"}, nil); got == nil || *got != 2 {
		t.Errorf("parsePodGroupTotalCount(\"2\") = %v, want 2", got)
	}

	t0 := "2026-08-01T00:00:00Z"
	t10 := "2026-08-01T00:00:10Z"
	scDir := filepath.Join(t.TempDir(), "pass7-readme")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(scDir, "infra.json"), []map[string]any{
		{"timestamp": t0, "eventType": "New", "payload": makeTestNode("n-0", "8", "32Gi", "110", nil, nil)},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "Cohort",
			"metadata": map[string]any{"name": "cohort-pad"},
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ClusterQueue",
			"metadata": map[string]any{"name": "cq-pad"},
			"spec":     map[string]any{"cohortName": " cohort-pad "},
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion":  "kueue.x-k8s.io/v1beta2",
			"kind":        "WorkloadPriorityClass",
			"metadata":    map[string]any{"name": "wpc-desc"},
			"value":       100,
			"description": "tier | alpha\nline2\r\nline3",
		}},
		{"timestamp": t0, "eventType": "New", "payload": map[string]any{
			"apiVersion":  "scheduling.k8s.io/v1",
			"kind":        "PriorityClass",
			"metadata":    map[string]any{"name": "k8s-desc"},
			"value":       50,
			"description": "k8s | beta\nnext",
		}},
	})

	makePGPod := func(name, pgName, created, totalCount string) map[string]any {
		return map[string]any{
			"apiVersion": "v1", "kind": "Pod",
			"metadata": map[string]any{
				"name": name, "namespace": "team-a", "creationTimestamp": created,
				"labels": map[string]any{
					"kueue.x-k8s.io/queue-name":     "lq",
					"kueue.x-k8s.io/pod-group-name": pgName,
				},
				"annotations": map[string]any{
					"kueue.x-k8s.io/pod-group-total-count":              totalCount,
					"kueue-optimizer.gke.io/pod-execution-time-seconds": "30",
				},
			},
			"spec": map[string]any{
				"containers": []any{map[string]any{"name": "c", "resources": map[string]any{"requests": map[string]any{"cpu": "1"}}}},
			},
		}
	}
	jNoLQ := makeTestJob("j-no-lq", "team-a", "", "1", "2Gi", map[string]any{
		"kueue-optimizer.gke.io/pod-execution-time-seconds": "30",
	})
	jNoLQLabels := jNoLQ["metadata"].(map[string]any)["labels"].(map[string]any)
	delete(jNoLQLabels, "kueue.x-k8s.io/queue-name")
	jNoLQLabels["kueue.x-k8s.io/priority-class"] = "wpc-desc"

	writeJSONL(t, filepath.Join(scDir, "workflows.json"), []map[string]any{
		// pod-group-total-count "0" then "2" (>0.5s later): must stay 1 PodGroup and backfill 2.
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Pod", "name": "pgz-0", "namespace": "team-a", "localQueueName": "lq", "object": makePGPod("pgz-0", "pg-zero", t0, "0")}},
		{"timestamp": t10, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Pod", "name": "pgz-1", "namespace": "team-a", "localQueueName": "lq", "object": makePGPod("pgz-1", "pg-zero", t10, "2")}},
		// pod-group-total-count "-1" then "3" (>0.5s later): must stay 1 PodGroup and backfill 3.
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Pod", "name": "pgn-0", "namespace": "team-a", "localQueueName": "lq", "object": makePGPod("pgn-0", "pg-neg", t0, "-1")}},
		{"timestamp": t10, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Pod", "name": "pgn-1", "namespace": "team-a", "localQueueName": "lq", "object": makePGPod("pgn-1", "pg-neg", t10, "3")}},
		// Job with no LocalQueue -> renders <none> HTML-escaped inside <summary><code>.
		{"timestamp": t0, "eventType": "New", "workloadState": "NotAdmitted", "payload": map[string]any{"objectKind": "Job", "name": "j-no-lq", "namespace": "team-a", "localQueueName": "", "object": jNoLQ}},
	})
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	a, err := AnalyzeScenario(scDir)
	if err != nil {
		t.Fatalf("AnalyzeScenario: %v", err)
	}
	var pgZero, pgNeg []*ParsedWorkload
	for _, w := range a.UnadmittedWFs {
		switch w.Name {
		case "pg-zero":
			pgZero = append(pgZero, w)
		case "pg-neg":
			pgNeg = append(pgNeg, w)
		}
	}
	if len(pgZero) != 1 || pgZero[0].TotalPods != 2 || pgZero[0].PGTotalCount == nil || *pgZero[0].PGTotalCount != 2 {
		t.Errorf("pg-zero split or failed backfill: count=%d entries=%+v", len(pgZero), pgZero)
	}
	if len(pgNeg) != 1 || pgNeg[0].TotalPods != 2 || pgNeg[0].PGTotalCount == nil || *pgNeg[0].PGTotalCount != 3 {
		t.Errorf("pg-neg split or failed backfill: count=%d entries=%+v", len(pgNeg), pgNeg)
	}

	md, err := GenerateReadmeForScenario(scDir)
	if err != nil {
		t.Fatalf("GenerateReadmeForScenario: %v", err)
	}
	if !strings.Contains(md, "LocalQueue <code>team-a/&lt;none&gt;</code>") {
		t.Errorf("expected HTML-escaped <none> in LocalQueue summary")
	}
	if strings.Contains(md, "LocalQueue <code>team-a/<none></code>") {
		t.Errorf("found unescaped <none> tag in LocalQueue summary")
	}
	for _, want := range []string{
		`| ` + "`wpc-desc`" + ` | **` + "`100`" + `** | ` + "`kueue.x-k8s.io/v1beta2`" + ` | tier \| alpha line2 line3 |`,
		`| ` + "`k8s-desc`" + ` | **` + "`50`" + `** | ` + "`scheduling.k8s.io/v1`" + ` | k8s \| beta next |`,
		`**1** (` + "`cq-pad`" + `)`,
	} {
		if !strings.Contains(md, want) {
			t.Errorf("rendered README missing %q", want)
		}
	}
}

func TestAggregatedPodLifetimeSamplesCapped(t *testing.T) {
	const hugeCount = 1_000_000_000
	delEp := 142.0
	stats := collectInitialPodStats([]schema.ScrapedPodEntry{
		{
			Namespace:   "infra-pods",
			PodName:     "unmanaged-pods-node-0",
			DeleteEpoch: &delEp,
			Payload: &schema.ScrapedPodPayload{
				AggregatedPodCount: hugeCount,
				Placement:          "node-0",
				ResourceRequest:    schema.FlexStringMap{"cpu": "4"},
			},
		},
	}, 100.0)
	if stats.aggregatedRealPods != hugeCount || stats.observedRealPods != hugeCount {
		t.Fatalf("expected raw pod counts preserved (%d), got agg=%d obs=%d", hugeCount, stats.aggregatedRealPods, stats.observedRealPods)
	}
	if len(stats.lifetimes) != maxAggregatedPodLifetimeSamples {
		t.Fatalf("len(stats.lifetimes) = %d, want capped at %d", len(stats.lifetimes), maxAggregatedPodLifetimeSamples)
	}
	summary := schema.CalcSummaryStats(stats.lifetimes)
	if summary.Min != 42.0 || summary.P50 != 42.0 || summary.Max != 42.0 {
		t.Errorf("unexpected lifetime summary: %+v, want all 42", summary)
	}

	synthEnd := 160.0
	stats.recordSynthesized("team-a", hugeCount, map[string]float64{"cpu": 1}, &synthEnd, 100.0)
	if len(stats.lifetimes) != 2*maxAggregatedPodLifetimeSamples {
		t.Fatalf("len(stats.lifetimes) after recordSynthesized = %d, want %d", len(stats.lifetimes), 2*maxAggregatedPodLifetimeSamples)
	}
}
