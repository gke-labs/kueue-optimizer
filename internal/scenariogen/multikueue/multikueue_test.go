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

package multikueue

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

func repoMultiKueueDir(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatalf("runtime.Caller failed")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", "..", "testscenarios", "self-test-multikueue"))
}

func TestMultiKueue392FilesByteForByteParity(t *testing.T) {
	suiteDir := repoMultiKueueDir(t)

	specs, err := BuildAll30Scenarios(nil)
	if err != nil {
		t.Fatalf("BuildAll30Scenarios: %v", err)
	}
	if len(specs) != 30 {
		t.Fatalf("expected 30 scenarios, got %d", len(specs))
	}

	files, err := RenderSuiteFiles(specs, nil)
	if err != nil {
		t.Fatalf("RenderSuiteFiles: %v", err)
	}
	const wantFileCount = 392 // 330 JSONL + 30 mkXX/AGENTS.md + 30 mkXX/README.md + suite AGENTS.md + suite README.md
	if len(files) != wantFileCount {
		t.Fatalf("expected %d generator-owned files, got %d", wantFileCount, len(files))
	}

	if err := Check(suiteDir, &CheckOptions{SkipReadmes: true}); err != nil {
		// Emit detailed first-diff diagnostics for any mismatched file.
		keys := make([]string, 0, len(files))
		for k := range files {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		reported := 0
		for _, rel := range keys {
			wantBytes, readErr := os.ReadFile(filepath.Join(suiteDir, filepath.FromSlash(rel)))
			if readErr != nil {
				t.Errorf("%s read error: %v", rel, readErr)
				reported++
				continue
			}
			got := files[rel]
			if string(wantBytes) != got {
				gotLines := strings.Split(got, "\n")
				wantLines := strings.Split(string(wantBytes), "\n")
				t.Errorf("%s mismatch (got %dB/%dL, want %dB/%dL)", rel, len(got), len(gotLines), len(wantBytes), len(wantLines))
				for i := 0; i < min(len(gotLines), len(wantLines)); i++ {
					if gotLines[i] != wantLines[i] {
						t.Errorf("  first diff line %d:\n    got:  %q\n    want: %q", i+1, gotLines[i], wantLines[i])
						break
					}
				}
				reported++
				if reported >= 10 {
					break
				}
			}
		}
		t.Fatalf("MultiKueue 392-file byte-for-byte parity failed: %v", err)
	}
}

func TestValidateScenariosCallbacksAndErrorDetection(t *testing.T) {
	cmdFlagCalls := 0
	configCalls := 0
	specs, err := BuildAll30Scenarios(&ValidateOptions{
		ValidateCmdFlagsFn: func(tokens []string) error {
			cmdFlagCalls++
			if len(tokens) == 0 {
				return errors.New("empty tokens")
			}
			return nil
		},
		ValidateConfigFn: func(cfg map[string]any, sourceDesc string) error {
			configCalls++
			if cfg["kind"] != "Configuration" {
				return fmt.Errorf("unexpected kind in %s", sourceDesc)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("BuildAll30Scenarios with callbacks: %v", err)
	}
	if cmdFlagCalls == 0 || configCalls == 0 {
		t.Fatalf("expected callbacks to be invoked: cmdFlagCalls=%d, configCalls=%d", cmdFlagCalls, configCalls)
	}

	// Verify boolean resourceWeights rejection.
	broken := specs[0]
	brokenCfg := common.MakeKueueConfiguration(common.KueueConfigOptions{
		AdmissionFairSharing: common.Obj(
			common.K("resourceWeights", common.Obj(common.K("google.com/tpu", true))),
		),
	})
	broken.Management.AddInfra(brokenCfg)
	if err := ValidateScenarios(specs, nil); err == nil || !strings.Contains(err.Error(), "must be numeric, not bool") {
		t.Fatalf("expected bool resourceWeights validation error, got %v", err)
	}

	// Verify unclosed quote in cmd_flags and broken paired_with symmetry are caught.
	specs2, err := BuildAll30Scenarios(nil)
	if err != nil {
		t.Fatalf("BuildAll30Scenarios(2): %v", err)
	}
	specs2[0].CmdFlags = `--duration "20s`
	specs2[1].PairedWith = "mk01"
	if err := ValidateScenarios(specs2, nil); err == nil || !strings.Contains(err.Error(), "no closing quotation") || !strings.Contains(err.Error(), "not reciprocal") {
		t.Fatalf("expected cmd_flags + paired_with errors, got %v", err)
	}
}

func TestGenerateAndCheckWithReadmeCallback(t *testing.T) {
	tmpDir := t.TempDir()
	var buf bytes.Buffer
	if err := Generate(tmpDir, nil, nil, &buf); err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if !strings.Contains(buf.String(), "30 MultiKueue scenarios") || !strings.Contains(buf.String(), "392/392 file(s) updated") {
		t.Fatalf("unexpected generate output: %s", buf.String())
	}

	readmeCallbackCalled := false
	if err := Check(tmpDir, &CheckOptions{
		SkipReadmes: false,
		CheckReadmesFn: func(dir string) error {
			readmeCallbackCalled = true
			if dir != tmpDir {
				return fmt.Errorf("unexpected dir %s", dir)
			}
			return nil
		},
	}); err != nil {
		t.Fatalf("Check with readme callback: %v", err)
	}
	if !readmeCallbackCalled {
		t.Fatalf("expected CheckReadmesFn to be called when SkipReadmes=false")
	}

	// Verify parameterized TestrunnerCmd renders cleanly.
	customDir := t.TempDir()
	customOpts := &RenderOptions{TestrunnerCmd: "kueue-optimizer run"}
	if err := Generate(customDir, customOpts, nil, nil); err != nil {
		t.Fatalf("Generate custom cmd: %v", err)
	}
	readmeBytes, err := os.ReadFile(filepath.Join(customDir, "mk01-greenfield-2w-symmetric-baseline", "README.md"))
	if err != nil {
		t.Fatalf("ReadFile custom README: %v", err)
	}
	if !strings.Contains(string(readmeBytes), "kueue-optimizer run testscenarios/self-test-multikueue/mk01-greenfield-2w-symmetric-baseline") {
		t.Fatalf("custom TestrunnerCmd not reflected in README.md:\n%s", readmeBytes)
	}
	if err := Check(customDir, &CheckOptions{SkipReadmes: true, Render: *customOpts}); err != nil {
		t.Fatalf("Check with custom RenderOptions failed: %v", err)
	}
}

func TestWorkerNamesDeterministicFallback(t *testing.T) {
	spec := &MultiKueueScenarioSpec{
		Management: &ClusterEvents{Name: Management},
		Workers: map[string]*ClusterEvents{
			"worker-04": {Name: "worker-04"},
			"worker-01": {Name: "worker-01"},
			"worker-03": {Name: "worker-03"},
			"worker-02": {Name: "worker-02"},
		},
	}
	wantSorted := []string{"worker-01", "worker-02", "worker-03", "worker-04"}
	for range 50 {
		if got := spec.WorkerNames(); !slices.Equal(got, wantSorted) {
			t.Fatalf("WorkerNames() fallback = %v, want %v", got, wantSorted)
		}
	}

	spec.WorkerOrder = []string{"worker-02", "worker-01", "worker-04", "worker-03"}
	gotOrdered := spec.WorkerNames()
	if !slices.Equal(gotOrdered, spec.WorkerOrder) {
		t.Fatalf("WorkerNames() with WorkerOrder = %v, want %v", gotOrdered, spec.WorkerOrder)
	}
	gotOrdered[0] = "mutated"
	if spec.WorkerOrder[0] != "worker-02" {
		t.Fatalf("mutating WorkerNames() result mutated spec.WorkerOrder: %v", spec.WorkerOrder)
	}
}

func TestFmtDurStrPrecision(t *testing.T) {
	cases := []struct {
		in   float64
		want string
	}{
		{0.0, "0"},
		{12.0, "12"},
		{864000.0, "864000"},
		{12.5, "12.5"},
		{12.3456789, "12.3457"},
		{1234567.5, "1.23457e+06"},
	}
	for _, tc := range cases {
		if got := fmtDurStr(tc.in); got != tc.want {
			t.Errorf("fmtDurStr(%g) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestScenarioProblemsNilManagementReturnsEarly(t *testing.T) {
	specs, err := BuildAll30Scenarios(nil)
	if err != nil {
		t.Fatalf("BuildAll30Scenarios: %v", err)
	}
	specs[0].Management = nil
	err = ValidateScenarios(specs, nil)
	if err == nil {
		t.Fatalf("expected validation error when spec.Management is nil, got nil")
	}
	if !strings.Contains(err.Error(), "management events are missing") {
		t.Errorf("expected missing management events error, got: %v", err)
	}
}
