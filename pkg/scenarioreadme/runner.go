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
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// DiscoverScenarioDirs finds all unique sorted directories under root containing a file named infra.json.
func DiscoverScenarioDirs(root string) ([]string, error) {
	resolvedRoot := resolvePathAbs(root)
	if !dirExists(resolvedRoot) {
		return []string{}, nil
	}
	dirSet := make(map[string]bool)
	err := filepath.WalkDir(resolvedRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && d.Name() == "infra.json" {
			dirSet[filepath.Dir(path)] = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(dirSet) == 0 {
		return []string{}, nil
	}
	return slices.Sorted(maps.Keys(dirSet)), nil
}

// Run executes scenario README generation or byte-for-byte drift checking
// (0 on success/zero drift, 1 on error/drift).
func Run(opts RunOptions, stdout, stderr io.Writer) int {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	repoRoot := opts.RepoRoot
	if repoRoot == "" {
		if opts.Root != "" {
			repoRoot = resolveRepoRoot(opts.Root, "")
		} else if len(opts.Scenarios) > 0 {
			repoRoot = resolveRepoRoot(opts.Scenarios[0], "")
		} else if wd, err := os.Getwd(); err == nil {
			repoRoot = resolveRepoRoot(wd, "")
		}
	} else {
		repoRoot = resolvePathAbs(repoRoot)
	}

	defaultRoot := filepath.Join(repoRoot, "testscenarios")
	rootArg := opts.Root
	if rootArg == "" {
		rootArg = defaultRoot
	}
	filename := opts.Filename
	if filename == "" {
		filename = "README.md"
	}

	var targets []string
	if opts.All || len(opts.Scenarios) == 0 {
		discovered, err := DiscoverScenarioDirs(rootArg)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: Failed to discover scenario directories under %s: %v\n", rootArg, err)
			return 1
		}
		targets = append(targets, discovered...)
	}
	for _, s := range opts.Scenarios {
		targets = append(targets, resolvePathAbs(s))
	}

	seen := make(map[string]bool, len(targets))
	uniqueTargets := make([]string, 0, len(targets))
	for _, t := range targets {
		if !seen[t] {
			seen[t] = true
			uniqueTargets = append(uniqueTargets, t)
		}
	}

	if len(uniqueTargets) == 0 {
		fmt.Fprintln(stderr, "ERROR: No scenario directories found.")
		return 1
	}
	if opts.Output != "" && len(uniqueTargets) > 1 {
		fmt.Fprintln(stderr, "ERROR: --output can only be specified when generating for a single scenario directory.")
		return 1
	}

	for _, sdir := range uniqueTargets {
		if !dirExists(sdir) {
			fmt.Fprintf(stderr, "ERROR: Scenario directory does not exist: %s\n", sdir)
			return 1
		}
		if !isRegularFile(filepath.Join(sdir, "infra.json")) {
			if isRegularFile(filepath.Join(sdir, "management", "infra.json")) {
				fmt.Fprintf(
					stderr,
					"ERROR: '%s' is a MultiKueue scenario root (contains 'management/infra.json' "+
						"rather than a top-level 'infra.json'). Pass a cluster subdirectory (e.g. "+
						"'%s/management' or '%s/worker-01') or run with '--all --root %s'.\n",
					sdir, sdir, sdir, sdir,
				)
			} else {
				fmt.Fprintf(
					stderr,
					"ERROR: Scenario directory '%s' is missing 'infra.json'. "+
						"Pass a single-cluster scenario directory containing 'infra.json' or use '--all'.\n",
					sdir,
				)
			}
			return 1
		}
	}

	var drifted []string
	total := len(uniqueTargets)
	for i, sdir := range uniqueTargets {
		idx := i + 1
		outPath := filepath.Join(sdir, filename)
		if opts.Output != "" {
			outPath = resolvePathAbs(opts.Output)
		}
		scenarioRepoRoot := repoRoot
		if opts.RepoRoot == "" {
			scenarioRepoRoot = resolveRepoRoot(sdir, "")
		}
		content, err := GenerateReadmeForScenarioWithOptions(sdir, RenderOptions{
			RepoRoot:        scenarioRepoRoot,
			GeneratorRef:    opts.GeneratorRef,
			TestrunnerCmd:   opts.TestrunnerCmd,
			TestrunnerLabel: opts.TestrunnerLabel,
			CommandRewrite:  opts.CommandRewrite,
		})
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: Failed to generate README for %s: %v\n", sdir, err)
			return 1
		}

		relOut := relativeToRepo(outPath, scenarioRepoRoot)
		if opts.Check {
			if !isRegularFile(outPath) {
				drifted = append(drifted, fmt.Sprintf("MISSING: %s", relOut))
			} else {
				existing, err := os.ReadFile(outPath)
				if err != nil {
					fmt.Fprintf(stderr, "ERROR: Failed to read %s: %v\n", outPath, err)
					return 1
				}
				if string(existing) != content {
					drifted = append(drifted, fmt.Sprintf("DRIFT:   %s", relOut))
				}
			}
			continue
		}

		unchanged := false
		if isRegularFile(outPath) {
			if existing, err := os.ReadFile(outPath); err == nil && string(existing) == content {
				unchanged = true
			}
		}
		byteCountStr := schema.FormatCommaInt(int64(len(content)))
		if unchanged {
			fmt.Fprintf(stdout, "[%2d/%2d] Unchanged %s (%s bytes)\n", idx, total, relOut, byteCountStr)
		} else {
			if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
				fmt.Fprintf(stderr, "ERROR: Failed to create directory for %s: %v\n", outPath, err)
				return 1
			}
			if err := os.WriteFile(outPath, []byte(content), 0o644); err != nil {
				fmt.Fprintf(stderr, "ERROR: Failed to write %s: %v\n", outPath, err)
				return 1
			}
			fmt.Fprintf(stdout, "[%2d/%2d] Wrote %s (%s bytes)\n", idx, total, relOut, byteCountStr)
		}
	}

	if opts.Check {
		if len(drifted) > 0 {
			fmt.Fprintf(stderr, "ERROR: %d scenario README file(s) out of sync:\n", len(drifted))
			for _, item := range drifted {
				fmt.Fprintf(stderr, "  %s\n", item)
			}
			regenParts := opts.RegenCommandPrefix
			if len(regenParts) == 0 {
				regenParts = []string{"./bin/kueue-optimizer", "scenario-readme"}
			} else {
				regenParts = slices.Clone(regenParts)
			}
			if opts.All || len(opts.Scenarios) == 0 {
				regenParts = append(regenParts, "--all")
				if resolvePathAbs(rootArg) != resolvePathAbs(defaultRoot) {
					regenParts = append(regenParts, "--root", rootArg)
				}
			}
			regenParts = append(regenParts, opts.Scenarios...)
			if filename != "README.md" {
				regenParts = append(regenParts, "--filename", filename)
			}
			if opts.Output != "" {
				regenParts = append(regenParts, "--output", opts.Output)
			}
			fmt.Fprintf(stderr, "Run: %s\n", schema.ShlexJoin(regenParts))
			return 1
		}
		fmt.Fprintf(stdout, "OK: All %d scenario README file(s) are in sync with zero drift.\n", total)
	}
	return 0
}
