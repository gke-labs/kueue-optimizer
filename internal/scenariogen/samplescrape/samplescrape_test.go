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

package samplescrape

import (
	"bytes"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

type cachedSampleScrape struct {
	files map[string]string
	specs []WorkloadSpec
}

var loadCachedSampleScrape = sync.OnceValues(func() (*cachedSampleScrape, error) {
	files, specs, err := RenderFiles()
	if err != nil {
		return nil, err
	}
	return &cachedSampleScrape{files: files, specs: specs}, nil
})

func init() {
	renderFilesFn = func() (map[string]string, []WorkloadSpec, error) {
		c, err := loadCachedSampleScrape()
		if err != nil {
			return nil, nil, err
		}
		return maps.Clone(c.files), slices.Clone(c.specs), nil
	}
}

func repoSampleScrapeDir(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatalf("runtime.Caller failed")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", "..", "testscenarios", "sample-scrape"))
}

func TestSampleScrapeByteForByteParity(t *testing.T) {
	dir := repoSampleScrapeDir(t)
	if err := Check(dir); err != nil {
		// Provide first differing line diagnostic if drift occurs.
		files, _, renderErr := RenderFiles()
		if renderErr == nil {
			for _, fname := range expectedFileNames {
				got := []byte(files[fname])
				want, readErr := os.ReadFile(filepath.Join(dir, fname))
				if readErr != nil {
					t.Errorf("%s read error: %v", fname, readErr)
					continue
				}
				if !bytes.Equal(got, want) {
					gotLines := strings.Split(string(got), "\n")
					wantLines := strings.Split(string(want), "\n")
					t.Errorf("%s mismatch: got %d bytes (%d lines), want %d bytes (%d lines)", fname, len(got), len(gotLines), len(want), len(wantLines))
					for i := 0; i < min(len(gotLines), len(wantLines)); i++ {
						if gotLines[i] != wantLines[i] {
							t.Errorf("%s first diff at line %d:\n  got:  %s\n  want: %s", fname, i+1, gotLines[i], wantLines[i])
							break
						}
					}
				}
			}
		}
		t.Fatalf("sample-scrape byte-for-byte parity failed: %v", err)
	}
}

func TestSampleScrapeGenerateAndDriftDetection(t *testing.T) {
	tmpDir := t.TempDir()
	var buf bytes.Buffer
	if err := Generate(tmpDir, &buf); err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if !strings.Contains(buf.String(), "320 nodes (1280 TPUs), 4000 workloads") {
		t.Fatalf("unexpected summary output: %s", buf.String())
	}
	if err := Check(tmpDir); err != nil {
		t.Fatalf("Check after Generate: %v", err)
	}

	// Corrupt one byte and verify Check reports drift.
	infraPath := filepath.Join(tmpDir, "infra.json")
	data, err := os.ReadFile(infraPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	data[len(data)-1] = ' '
	if err := os.WriteFile(infraPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := Check(tmpDir); err == nil || !strings.Contains(err.Error(), "infra.json (content mismatch)") {
		t.Fatalf("expected infra.json mismatch error, got %v", err)
	}
}
