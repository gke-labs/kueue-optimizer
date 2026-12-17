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
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func firstLineDiff(got, want string) string {
	gotLines := strings.Split(got, "\n")
	wantLines := strings.Split(want, "\n")
	n := len(gotLines)
	if len(wantLines) < n {
		n = len(wantLines)
	}
	for i := 0; i < n; i++ {
		if gotLines[i] != wantLines[i] {
			return "line " + schema.FormatCommaInt(int64(i+1)) + ":\n  got:  " + gotLines[i] + "\n  want: " + wantLines[i]
		}
	}
	if len(gotLines) != len(wantLines) {
		return "line count mismatch: got " + schema.FormatCommaInt(int64(len(gotLines))) + " vs want " + schema.FormatCommaInt(int64(len(wantLines)))
	}
	return "unknown diff"
}

func TestParityAllCommittedScenarios(t *testing.T) {
	repoRoot := resolvePathAbs(filepath.Join("..", ".."))
	testScenariosRoot := filepath.Join(repoRoot, "testscenarios")

	dirs, err := DiscoverScenarioDirs(testScenariosRoot)
	if err != nil {
		t.Fatalf("DiscoverScenarioDirs(%s): %v", testScenariosRoot, err)
	}
	if len(dirs) < 200 {
		t.Fatalf("expected 200+ committed scenario dirs under %s, got %d", testScenariosRoot, len(dirs))
	}

	workers := runtime.GOMAXPROCS(0)
	if workers < 2 {
		workers = 2
	}
	if workers > 8 {
		workers = 8
	}

	jobs := make(chan string, len(dirs))
	for _, sdir := range dirs {
		jobs <- sdir
	}
	close(jobs)

	var drifted atomic.Int64
	var mu sync.Mutex
	var errs []string
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for sdir := range jobs {
				rel := relativeToRepo(sdir, repoRoot)
				readmePath := filepath.Join(sdir, "README.md")
				wantBytes, err := os.ReadFile(readmePath)
				if err != nil {
					drifted.Add(1)
					mu.Lock()
					errs = append(errs, rel+": failed to read committed README.md: "+err.Error())
					mu.Unlock()
					continue
				}
				got, err := GenerateReadmeForScenarioWithOptions(sdir, RenderOptions{RepoRoot: repoRoot})
				if err != nil {
					drifted.Add(1)
					mu.Lock()
					errs = append(errs, rel+": GenerateReadmeForScenarioWithOptions error: "+err.Error())
					mu.Unlock()
					continue
				}
				if got != string(wantBytes) {
					n := drifted.Add(1)
					if n <= 15 {
						mu.Lock()
						errs = append(errs, rel+": byte-for-byte drift ("+
							schema.FormatCommaInt(int64(len(got)))+" got vs "+schema.FormatCommaInt(int64(len(wantBytes)))+" want bytes):\n"+
							firstLineDiff(got, string(wantBytes)))
						mu.Unlock()
					}
				}
			}
		}()
	}
	wg.Wait()

	for _, e := range errs {
		t.Error(e)
	}
	if d := drifted.Load(); d > 0 {
		t.Fatalf("%d / %d committed scenario README(s) drifted from Go renderer", d, len(dirs))
	}

	// Verify Run(--check) end-to-end across representative single-cluster & MultiKueue scenarios.
	sampleDirs := []string{
		filepath.Join(testScenariosRoot, "demo"),
		filepath.Join(testScenariosRoot, "sample-scrape"),
		filepath.Join(testScenariosRoot, "self-tests", "st01-50pct-single-cq-quota-cap"),
		filepath.Join(testScenariosRoot, "self-tests", "st97-full-anonymization-dual-flavor-tas-t0"),
		filepath.Join(testScenariosRoot, "self-test-multikueue", "mk01-greenfield-2w-symmetric-baseline", "management"),
		filepath.Join(testScenariosRoot, "self-test-multikueue", "mk01-greenfield-2w-symmetric-baseline", "worker-01"),
	}
	var stdout, stderr bytes.Buffer
	code := Run(RunOptions{
		Scenarios: sampleDirs,
		Check:     true,
		RepoRoot:  repoRoot,
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run(--check) exited %d: stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "OK: All 6 scenario README file(s) are in sync with zero drift.") {
		t.Fatalf("unexpected Run stdout: %q", stdout.String())
	}
	t.Logf("Verified 100%% byte-for-byte parity across all %d committed scenario README.md files!", len(dirs))
}
