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

package schema

import (
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestShlexSplitQuoteJoin(t *testing.T) {
	splitCases := []struct {
		in   string
		want []string
	}{
		{"", nil},
		{"   \t  ", nil},
		{"./bin/kueue-optimizer testrunner --speedup 10", []string{"./bin/kueue-optimizer", "testrunner", "--speedup", "10"}},
		{`--msg "hello world" --single 'a b\'`, []string{"--msg", "hello world", "--single", `a b\`}},
		{`escaped\ space "in\"quote" ''`, []string{"escaped space", `in"quote`, ""}},
	}
	for _, tc := range splitCases {
		got, err := ShlexSplit(tc.in)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Errorf("ShlexSplit(%q) = (%v, %v), want (%v, nil)", tc.in, got, err, tc.want)
		}
	}
	for _, bad := range []string{`'unclosed`, `"unclosed`, `trailing\`} {
		if _, err := ShlexSplit(bad); err == nil {
			t.Errorf("ShlexSplit(%q) expected error", bad)
		}
	}

	if got := ShlexQuote(""); got != "''" {
		t.Errorf("ShlexQuote(empty) = %q", got)
	}
	if got := ShlexQuote("safe/path-1.0_a@b"); got != "safe/path-1.0_a@b" {
		t.Errorf("ShlexQuote(safe) = %q", got)
	}
	if got := ShlexQuote("it's a test"); got != `'it'"'"'s a test'` {
		t.Errorf("ShlexQuote(apostrophe) = %q", got)
	}

	tokens := []string{"cmd", "--flag=a:b/c", "hello world", "it's", ""}
	joined := ShlexJoin(tokens)
	roundTrip, err := ShlexSplit(joined)
	if err != nil || !slices.Equal(roundTrip, tokens) {
		t.Errorf("ShlexJoin/Split round-trip failed: joined=%q got=%v err=%v", joined, roundTrip, err)
	}
}

func TestExtractChamberLengthWarning(t *testing.T) {
	// Code-fence, indented-block, \r handling, empty block, and overwritten begin marker.
	md := strings.Join([]string{
		"# Scenario",
		"```markdown",
		ChamberLengthWarningBegin,
		"ignored inside backtick fence",
		ChamberLengthWarningEnd,
		"```",
		"~~~",
		ChamberLengthWarningBegin,
		"ignored inside tilde fence",
		ChamberLengthWarningEnd,
		"~~~",
		"    " + ChamberLengthWarningBegin,
		"    ignored inside 4-space indent",
		"    " + ChamberLengthWarningEnd,
		"\t" + ChamberLengthWarningBegin,
		"\tignored inside tab indent",
		"\t" + ChamberLengthWarningEnd,
		ChamberLengthWarningBegin,
		"   ",
		ChamberLengthWarningEnd,
		ChamberLengthWarningBegin,
		"unclosed earlier warning",
		ChamberLengthWarningBegin,
		"> [!WARNING]",
		"> Real chamber-length warning.",
		ChamberLengthWarningEnd,
	}, "\r\n") + "\rtrailing"

	want := strings.Join([]string{
		ChamberLengthWarningBegin,
		"> [!WARNING]",
		"> Real chamber-length warning.",
		ChamberLengthWarningEnd,
	}, "\n")
	if got := ExtractChamberLengthWarningFromText(md); got != want {
		t.Fatalf("ExtractChamberLengthWarningFromText mismatch:\ngot:\n%s\nwant:\n%s", got, want)
	}

	// Direct AGENTS.md in scenario dir.
	tmp := t.TempDir()
	scDir := filepath.Join(tmp, "sc1")
	if err := os.MkdirAll(scDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if got := ExtractChamberLengthWarning(scDir); got != "" {
		t.Fatalf("expected empty warning when AGENTS.md absent, got %q", got)
	}
	if err := os.WriteFile(filepath.Join(scDir, "AGENTS.md"), []byte(md), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := ExtractChamberLengthWarning(scDir); got != want {
		t.Fatalf("ExtractChamberLengthWarning(direct) = %q, want %q", got, want)
	}

	// MultiKueue parent AGENTS.md fallback when parent/management/infra.json exists.
	mkRoot := filepath.Join(tmp, "mk01")
	mkMgmt := filepath.Join(mkRoot, "management")
	mkWorker := filepath.Join(mkRoot, "worker-1")
	if err := os.MkdirAll(mkMgmt, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(mkWorker, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mkMgmt, "infra.json"), []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mkRoot, "AGENTS.md"), []byte(want+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	gotMK, err := ExtractChamberLengthWarningE(mkWorker)
	if err != nil || gotMK != want {
		t.Fatalf("ExtractChamberLengthWarningE(MultiKueue fallback) = (%q, %v), want %q", gotMK, err, want)
	}
}

func TestFormatCommaHelpers(t *testing.T) {
	if got := FormatCommaDigits("123"); got != "123" {
		t.Errorf("FormatCommaDigits(123) = %q", got)
	}
	if got := FormatCommaDigits("1234567"); got != "1,234,567" {
		t.Errorf("FormatCommaDigits(1234567) = %q", got)
	}
	if got := FormatCommaInt(-1234567); got != "-1,234,567" {
		t.Errorf("FormatCommaInt(-1234567) = %q", got)
	}
	if got := FormatCommaInt(0); got != "0" {
		t.Errorf("FormatCommaInt(0) = %q", got)
	}
	if got := FormatCommaFloat(12345.678, 2); got != "12,345.68" {
		t.Errorf("FormatCommaFloat = %q", got)
	}
	if got := FormatCommaFloat(-9876.5, 0); got != "-9,876" && got != "-9,877" {
		t.Errorf("FormatCommaFloat(neg, 0) = %q", got)
	}
}

func TestT0SharedHelpers(t *testing.T) {
	if !IsNonAccelResource("cpu") || !IsNonAccelResource("memory") ||
		!IsNonAccelResource("pods") || !IsNonAccelResource("ephemeral-storage") ||
		!IsNonAccelResource("hugepages-2Mi") || IsNonAccelResource("nvidia.com/gpu") ||
		IsNonAccelResource("google.com/tpu") {
		t.Fatalf("IsNonAccelResource classification mismatch")
	}

	parsed := ParseResourceQuantityMap(map[string]any{
		"cpu":               "500m",
		"memory":            "16Gi",
		"nvidia.com/gpu":    "4",
		"ephemeral-storage": "10Gi",
		"pods":              "1",
		"zero":              "0",
	})
	if parsed["cpu"] != 0.5 || parsed["memory"] != 16.0 || parsed["nvidia.com/gpu"] != 4.0 {
		t.Fatalf("ParseResourceQuantityMap = %+v", parsed)
	}
	if _, hasZero := parsed["zero"]; hasZero {
		t.Fatalf("ParseResourceQuantityMap should omit zero quantities")
	}

	fullKey := CanonicalResourceProfile(parsed)
	if fullKey != "3:cpu=0.500000;6:memory=16.000000;14:nvidia.com/gpu=4.000000;" {
		t.Errorf("CanonicalResourceProfile = %q", fullKey)
	}
	accelKey := CanonicalAccelProfile(parsed)
	if accelKey != "14:nvidia.com/gpu=4.000000;" {
		t.Errorf("CanonicalAccelProfile = %q", accelKey)
	}

	// ExtractExistingPodExecSeconds & ExtractWorkflowTrueDurationAndMultiplier
	jobWithTopAnn := map[string]any{
		"kind": "Job",
		"metadata": map[string]any{
			"name": "j1",
			"annotations": map[string]any{
				"kueue-optimizer.gke.io/real-duration-sec":           "2m",
				"kueue-optimizer.gke.io/true-execution-time-seconds": "5m",
				"kueue-optimizer.gke.io/missing-duration-multiplier": "2.5",
			},
		},
	}
	if sec, ok := ExtractExistingPodExecSeconds(jobWithTopAnn); !ok || sec != 120.0 {
		t.Errorf("ExtractExistingPodExecSeconds(top) = (%v, %v), want (120, true)", sec, ok)
	}
	td, mult := ExtractWorkflowTrueDurationAndMultiplier(jobWithTopAnn)
	if td == nil || *td != 300.0 || mult == nil || *mult != 2.5 {
		t.Errorf("ExtractWorkflowTrueDurationAndMultiplier = (%v, %v)", td, mult)
	}

	jobWithTplAnn := map[string]any{
		"kind": "Job",
		"spec": map[string]any{
			"template": map[string]any{
				"metadata": map[string]any{
					"annotations": map[string]any{
						"kueue-optimizer.gke.io/pod-execution-time-seconds": "45",
					},
				},
			},
		},
	}
	if sec, ok := ExtractExistingPodExecSeconds(jobWithTplAnn); !ok || sec != 45.0 {
		t.Errorf("ExtractExistingPodExecSeconds(tpl) = (%v, %v), want (45, true)", sec, ok)
	}

	// SummarizePodSetShapes
	shapes := []PodSetShape{
		{PodSetName: "leader", PodCount: 1, PerPodRequests: map[string]float64{"cpu": 2, "memory": 4}},
		{PodSetName: "worker", PodCount: 3, PerPodRequests: map[string]float64{"cpu": 4, "nvidia.com/gpu": 2}},
	}
	totPods, totReqs, sample := SummarizePodSetShapes(shapes)
	if totPods != 4 || totReqs["cpu"] != 14 || totReqs["nvidia.com/gpu"] != 6 || totReqs["pods"] != 4 ||
		!reflect.DeepEqual(sample, map[string]float64{"cpu": 2, "memory": 4}) {
		t.Errorf("SummarizePodSetShapes = (%d, %+v, %+v)", totPods, totReqs, sample)
	}
}
