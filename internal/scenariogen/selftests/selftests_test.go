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

package selftests

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
)

var (
	cachedScenarios  = sync.OnceValue(BuildAll101Scenarios)
	cachedSuiteJSONL = sync.OnceValues(func() (map[string]string, error) {
		return buildSuiteJSONL(cachedScenarios())
	})
)

func init() {
	buildScenariosFn = cachedScenarios
	buildSuiteJSONLFn = func(_ []*ScenarioSpec) (map[string]string, error) {
		return cachedSuiteJSONL()
	}
}

func repoSuiteDir(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	// file is <repo>/internal/scenariogen/selftests/selftests_test.go
	repoRoot := filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", ".."))
	return filepath.Join(repoRoot, "testscenarios", "self-tests")
}

func firstLineDiff(got, want string) (int, string, string) {
	gotLines := strings.Split(got, "\n")
	wantLines := strings.Split(want, "\n")
	maxLen := len(gotLines)
	if len(wantLines) > maxLen {
		maxLen = len(wantLines)
	}
	for i := 0; i < maxLen; i++ {
		var g, w string
		if i < len(gotLines) {
			g = gotLines[i]
		}
		if i < len(wantLines) {
			w = wantLines[i]
		}
		if g != w {
			return i + 1, g, w
		}
	}
	return 0, "", ""
}

func TestSelfTests406FilesByteForByteParity(t *testing.T) {
	suiteDir := repoSuiteDir(t)
	if _, err := os.Stat(suiteDir); err != nil {
		t.Fatalf("committed self-tests dir not found at %s: %v", suiteDir, err)
	}

	scenarios := cachedScenarios()
	if len(scenarios) != 101 {
		t.Fatalf("expected 101 scenarios, got %d", len(scenarios))
	}

	expected, err := BuildExpectedSuiteFiles(nil)
	if err != nil {
		t.Fatalf("BuildExpectedSuiteFiles failed: %v", err)
	}
	if len(expected) != 406 {
		t.Fatalf("expected 406 generator-owned suite files, got %d", len(expected))
	}

	relKeys := make([]string, 0, len(expected))
	for k := range expected {
		relKeys = append(relKeys, k)
	}
	sort.Strings(relKeys)

	matched := 0
	mismatches := 0
	for _, rel := range relKeys {
		diskPath := filepath.Join(suiteDir, filepath.FromSlash(rel))
		raw, err := os.ReadFile(diskPath)
		if err != nil {
			t.Errorf("MISSING %s: %v", rel, err)
			mismatches++
			continue
		}
		want := string(raw)
		got := expected[rel]
		if got != want {
			mismatches++
			if mismatches <= 10 {
				ln, g, w := firstLineDiff(got, want)
				if len(g) > 240 {
					g = g[:240] + "..."
				}
				if len(w) > 240 {
					w = w[:240] + "..."
				}
				t.Errorf("DIFF %s (line %d, gotLen=%d wantLen=%d):\n  got : %q\n  want: %q", rel, ln, len(got), len(want), g, w)
			}
		} else {
			matched++
		}
	}
	if mismatches > 0 {
		t.Fatalf("byte-for-byte parity failed: %d/406 matched, %d mismatched", matched, mismatches)
	}

	if err := Check(suiteDir, &CheckOptions{SkipReadmes: true}); err != nil {
		t.Fatalf("Check(SkipReadmes: true) failed on committed suite: %v", err)
	}
	t.Logf("PASS: %d/406 committed self-test suite files match 100%% byte-for-byte.", matched)
}

func TestCheckDetectsStaleDirsAndStrayFiles(t *testing.T) {
	tmp := t.TempDir()
	var buf bytes.Buffer
	if err := Generate(tmp, nil, &buf); err != nil {
		t.Fatalf("Generate failed: %v", err)
	}
	if err := Check(tmp, &CheckOptions{SkipReadmes: true}); err != nil {
		t.Fatalf("fresh generated suite failed Check: %v", err)
	}

	// Idempotent second run writes 0 files.
	buf.Reset()
	if err := Generate(tmp, nil, &buf); err != nil {
		t.Fatalf("second Generate failed: %v", err)
	}
	if !strings.Contains(buf.String(), "(0 updated, 406 unchanged)") {
		t.Fatalf("expected idempotent 0 updated, got: %s", buf.String())
	}

	// Inject stale st* directory and stray file inside st01.
	staleDir := filepath.Join(tmp, "st999-stale-scenario")
	if err := os.MkdirAll(staleDir, 0o755); err != nil {
		t.Fatal(err)
	}
	strayFile := filepath.Join(tmp, "st01-50pct-single-cq-quota-cap", "stray-debug.txt")
	if err := os.WriteFile(strayFile, []byte("junk"), 0o644); err != nil {
		t.Fatal(err)
	}

	drifted, err := CheckSuiteSync(tmp, &CheckOptions{SkipReadmes: true})
	if err != nil {
		t.Fatalf("CheckSuiteSync failed: %v", err)
	}
	foundStale, foundStray := false, false
	for _, d := range drifted {
		if d == "EXTRA SCENARIO DIR: st999-stale-scenario" {
			foundStale = true
		}
		if d == "EXTRA SCENARIO FILE: st01-50pct-single-cq-quota-cap/stray-debug.txt" {
			foundStray = true
		}
	}
	if !foundStale || !foundStray {
		t.Fatalf("expected stale dir and stray file errors, got: %v", drifted)
	}
}

func TestCustomTestrunnerCmdAndReadmeHooks(t *testing.T) {
	tmp := t.TempDir()
	customCmd := "kueue-optimizer run"
	renderOpts := RenderOptions{TestrunnerCmd: customCmd}

	if err := Generate(tmp, &renderOpts, nil); err != nil {
		t.Fatalf("Generate with custom TestrunnerCmd failed: %v", err)
	}

	// Verify custom command appears in st01 AGENTS.md, st96 round-trip protocol, suite AGENTS.md, and suite README.md.
	for _, rel := range []string{
		"st01-50pct-single-cq-quota-cap/AGENTS.md",
		"st96-full-anonymization-cohort-reclaim/AGENTS.md",
		"AGENTS.md",
		"README.md",
	} {
		data, err := os.ReadFile(filepath.Join(tmp, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		text := string(data)
		if !strings.Contains(text, customCmd) {
			t.Errorf("%s does not contain custom command %q", rel, customCmd)
		}
		if rel != "AGENTS.md" && strings.Contains(text, DefaultTestrunnerCmd) {
			t.Errorf("%s still contains default command %q", rel, DefaultTestrunnerCmd)
		}
	}

	// Populate per-scenario README.md files with matching warning blocks from AGENTS.md.
	scenarios := cachedScenarios()
	readmeByDir := make(map[string]string, len(scenarios))
	for _, sc := range scenarios {
		scDir := filepath.Join(tmp, sc.DirName())
		warn := ExtractChamberLengthWarning(scDir)
		content := "# Stub README for " + sc.DirName() + "\n"
		if warn != "" {
			content += "\n" + warn + "\n"
		}
		readmeByDir[scDir] = content
		if err := os.WriteFile(filepath.Join(scDir, "README.md"), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	checkOpts := &CheckOptions{
		SkipReadmes: false,
		Render:      renderOpts,
		CheckReadmeFn: func(scDir string) (string, error) {
			return readmeByDir[scDir], nil
		},
	}
	if err := Check(tmp, checkOpts); err != nil {
		t.Fatalf("Check with matching CheckReadmeFn and warning parity failed: %v", err)
	}

	// Verify missing warning block on st01 (which has a chamber-length warning) and stray warning block on st02 (which does not).
	st01Dir := filepath.Join(tmp, "st01-50pct-single-cq-quota-cap")
	st02Dir := filepath.Join(tmp, "st02-100pct-full-cluster-saturation")
	if ExtractChamberLengthWarning(st01Dir) == "" {
		t.Fatal("expected st01 to have a chamber-length warning block")
	}
	if ExtractChamberLengthWarning(st02Dir) != "" {
		t.Fatal("expected st02 NOT to have a chamber-length warning block")
	}

	if err := os.WriteFile(filepath.Join(st01Dir, "README.md"), []byte("# Missing warning\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(st02Dir, "README.md"), []byte("# Stray\n"+ChamberLengthWarningBegin+"\nstray\n"+ChamberLengthWarningEnd+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	drifted, err := CheckSuiteSync(tmp, &CheckOptions{
		SkipReadmes: false,
		Render:      renderOpts,
		CheckReadmeFn: func(scDir string) (string, error) {
			raw, err := os.ReadFile(filepath.Join(scDir, "README.md"))
			return string(raw), err
		},
		ExtractWarningFn: ExtractChamberLengthWarning,
	})
	if err != nil {
		t.Fatalf("CheckSuiteSync failed: %v", err)
	}
	foundMissingWarn, foundStrayWarn := false, false
	for _, d := range drifted {
		if strings.Contains(d, "WARNING PARITY DRIFT: st01-50pct-single-cq-quota-cap/README.md missing AGENTS.md warning block") {
			foundMissingWarn = true
		}
		if strings.Contains(d, "WARNING PARITY DRIFT: st02-100pct-full-cluster-saturation/README.md has stray warning block") {
			foundStrayWarn = true
		}
	}
	if !foundMissingWarn || !foundStrayWarn {
		t.Fatalf("expected missing and stray warning parity errors, got: %v", drifted)
	}
}

func TestFmtDurGPrecision(t *testing.T) {
	cases := []struct {
		in   float64
		want string
	}{
		{0.0, "0s"},
		{12.0, "12s"},
		{12.5, "12.5s"},
		{12.3456789, "12.3457s"},
		{1234567.0, "1.23457e+06s"},
	}
	for _, tc := range cases {
		if got := fmtDurG(tc.in); got != tc.want {
			t.Errorf("fmtDurG(%g) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
