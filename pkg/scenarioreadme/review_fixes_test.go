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
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func TestPyStrFloatFormattingParity(t *testing.T) {
	negZero := math.Copysign(0, -1)
	cases := []struct {
		name string
		in   any
		want string
	}{
		{"zero", 0.0, "0.0"},
		{"neg_zero", negZero, "-0.0"},
		{"one", 1.0, "1.0"},
		{"neg_one", -1.0, "-1.0"},
		{"eight", 8.0, "8.0"},
		{"hundred", 100.0, "100.0"},
		{"half", 1.5, "1.5"},
		{"1e12", 1e12, "1000000000000.0"},
		{"1e15", 1e15, "1000000000000000.0"},
		{"below_1e16", 9999999999999998.0, "9999999999999998.0"},
		{"1e16", 1e16, "1e+16"},
		{"neg_1e16", -1e16, "-1e+16"},
		{"1.5e16", 1.5e16, "1.5e+16"},
		{"1e-4", 1e-4, "0.0001"},
		{"below_1e-4", math.Nextafter(1e-4, 0), "9.999999999999999e-05"},
		{"1e-5", 1e-5, "1e-05"},
		{"neg_1e-5", -1e-5, "-1e-05"},
		{"1.23e-5", 1.23e-5, "1.23e-05"},
		{"nan", math.NaN(), "nan"},
		{"pos_inf", math.Inf(1), "inf"},
		{"neg_inf", math.Inf(-1), "-inf"},
		{"float32", float32(4.0), "4.0"},
		{"pyfloat", schema.PyFloat(8.0), "8.0"},
		{"json_number_big", json.Number("12345678901234567890"), "12345678901234567890"},
		{"nil", nil, "None"},
		{"true", true, "True"},
		{"false", false, "False"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := pyStr(tc.in); got != tc.want {
				t.Errorf("pyStr(%#v) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}

	// End-to-end README rendering with float borrowingLimit, lendingLimit, and node capacity.
	t0 := "2026-08-01T00:00:00Z"
	scDir := filepath.Join(t.TempDir(), "float-limits")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	rawInfra := strings.Join([]string{
		`{"timestamp":"` + t0 + `","eventType":"New","payload":{"apiVersion":"v1","kind":"Node","metadata":{"name":"n-0","labels":{"kubernetes.io/hostname":"n-0"}},"status":{"capacity":{"cpu":"16","memory":"64Gi","pods":"110","google.com/tpu":4.0},"allocatable":{"cpu":"16","memory":"64Gi","pods":"110","google.com/tpu":4.0}}}}`,
		`{"timestamp":"` + t0 + `","eventType":"New","payload":{"apiVersion":"kueue.x-k8s.io/v1beta2","kind":"ClusterQueue","metadata":{"name":"cq-float"},"spec":{"resourceGroups":[{"coveredResources":["cpu","google.com/tpu"],"flavors":[{"name":"f1","resources":[{"name":"cpu","nominalQuota":"16","lendingLimit":1000000000000.0},{"name":"google.com/tpu","nominalQuota":"4","borrowingLimit":8.0}]}]}]}}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(filepath.Join(scDir, "infra.json"), []byte(rawInfra), 0o644); err != nil {
		t.Fatal(err)
	}
	writeJSONL(t, filepath.Join(scDir, "workflows.json"), nil)
	writeJSONL(t, filepath.Join(scDir, "execution-time.json"), nil)

	md, err := GenerateReadmeForScenario(scDir)
	if err != nil {
		t.Fatalf("GenerateReadmeForScenario: %v", err)
	}
	for _, want := range []string{
		"borrow: `google.com/tpu=8.0`",
		"lend: `cpu=1000000000000.0`",
		"| 4.0 |",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("README missing Python-formatted float %q", want)
		}
	}
}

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
				"object": makeTestJob("j1", "team-a", "lq", "4", "8Gi", map[string]any{"kueue-optimizer.gke.io/pod-execution-time-seconds": "60"}),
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
