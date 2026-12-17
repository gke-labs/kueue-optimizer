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

package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/multikueue"
	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/samplescrape"
	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/selftests"
	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/scenarioreadme"
)

const genScenariosRootUsage = `kueue-optimizer gen-scenarios — Generate or drift-check deterministic scenario suites

Usage:
  kueue-optimizer gen-scenarios <suite> [flags]

Suites:
  sample-scrape          Generate or verify testscenarios/sample-scrape (320-node TPU v7x bundle)
  self-tests             Generate or verify the 101-scenario single-cluster self-test suite (st01-st101)
  self-tests-multikueue  Generate or verify the 30-scenario MultiKueue self-test suite (mk01-mk30)`

func runGenScenariosCmd(_ context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, genScenariosRootUsage)
		return 2
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "-h", "--help", "help":
		if sub == "help" && len(rest) > 0 {
			return runGenScenariosCmd(context.Background(), append([]string{rest[0], "--help"}, rest[1:]...), stdout, stderr)
		}
		fmt.Fprintln(stdout, genScenariosRootUsage)
		return 0
	case "sample-scrape":
		return runGenSampleScrape(rest, stdout, stderr)
	case "self-tests":
		return runGenSelfTests(rest, stdout, stderr)
	case "self-tests-multikueue":
		return runGenMultiKueueSelfTests(rest, stdout, stderr)
	default:
		fmt.Fprintf(stderr, "ERROR: unknown gen-scenarios suite %q\n\n%s\n", sub, genScenariosRootUsage)
		return 2
	}
}

func runGenSampleScrape(args []string, stdout, stderr io.Writer) int {
	_, repoRoot := chamber.ResolveDeployDir()
	outputDir := filepath.Join(repoRoot, "testscenarios", "sample-scrape")
	check := false

	fs := newFlagSet("gen-scenarios sample-scrape", io.Discard)
	fs.StringVar(&outputDir, "output-dir", outputDir,
		"Destination directory for infra.json, workflows.json, and execution-time.json")
	fs.BoolVar(&check, "check", false,
		"Verify committed JSONL files match the generator byte-for-byte without writing")

	const usage = "Usage:\n  kueue-optimizer gen-scenarios sample-scrape [--output-dir <dir>] [--check]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}

	if check {
		if err := samplescrape.Check(outputDir); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "OK: %s matches sample-scrape generator byte-for-byte (3/3 JSONL files).\n", outputDir)
		return 0
	}
	if err := samplescrape.Generate(outputDir, stdout); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func runGenSelfTests(args []string, stdout, stderr io.Writer) int {
	_, repoRoot := chamber.ResolveDeployDir()
	outputDir := filepath.Join(repoRoot, "testscenarios", "self-tests")
	check := false
	skipReadmes := false
	testrunnerCmd := ""

	fs := newFlagSet("gen-scenarios self-tests", io.Discard)
	fs.StringVar(&outputDir, "output-dir", outputDir,
		"Suite directory for st01-st101 scenarios, AGENTS.md, and README.md")
	fs.BoolVar(&check, "check", false,
		"Verify all generated JSONL, AGENTS.md, and README.md files match the generator with zero drift")
	fs.BoolVar(&skipReadmes, "skip-readmes", false,
		"With --check, skip per-scenario README.md verification")
	fs.StringVar(&testrunnerCmd, "testrunner-cmd", "",
		"Optional testrunner command prefix rendered into suite docs")

	const usage = "Usage:\n  kueue-optimizer gen-scenarios self-tests [--output-dir <dir>] [--check] [--skip-readmes]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}

	renderOpts := selftests.RenderOptions{TestrunnerCmd: testrunnerCmd}
	if check {
		checkOpts := &selftests.CheckOptions{
			SkipReadmes: skipReadmes,
			Render:      renderOpts,
			CheckReadmeFn: func(scDir string) (string, error) {
				return scenarioreadme.GenerateReadmeForScenarioWithOptions(scDir, scenarioreadme.RenderOptions{
					RepoRoot:      repoRoot,
					TestrunnerCmd: testrunnerCmd,
				})
			},
		}
		if err := selftests.Check(outputDir, checkOpts); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		if skipReadmes {
			fmt.Fprintf(stdout, "OK: All 406 generated files in %s are 100%% in sync (README check skipped).\n", outputDir)
		} else {
			fmt.Fprintf(stdout, "OK: All 406 generated files + 101 per-scenario README.md files in %s are 100%% in sync.\n", outputDir)
		}
		return 0
	}

	if err := selftests.Generate(outputDir, &renderOpts, stdout); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func runGenMultiKueueSelfTests(args []string, stdout, stderr io.Writer) int {
	_, repoRoot := chamber.ResolveDeployDir()
	outputDir := filepath.Join(repoRoot, "testscenarios", "self-test-multikueue")
	check := false
	skipReadmes := false
	testrunnerCmd := ""

	fs := newFlagSet("gen-scenarios self-tests-multikueue", io.Discard)
	fs.StringVar(&outputDir, "output-dir", outputDir,
		"Suite directory for mk01-mk30 MultiKueue scenarios and docs")
	fs.BoolVar(&check, "check", false,
		"Verify generated scenario files, per-cluster READMEs, and directory hygiene with zero drift")
	fs.BoolVar(&skipReadmes, "skip-readmes", false,
		"With --check, skip per-cluster README.md verification")
	fs.StringVar(&testrunnerCmd, "testrunner-cmd", "",
		"Optional testrunner command prefix rendered into suite docs")

	const usage = "Usage:\n  kueue-optimizer gen-scenarios self-tests-multikueue [--output-dir <dir>] [--check] [--skip-readmes]"
	if done, code := parseFlags(fs, args, stdout, stderr, usage); done {
		return code
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "ERROR: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}

	renderOpts := multikueue.RenderOptions{TestrunnerCmd: testrunnerCmd}
	validateOpts := &multikueue.ValidateOptions{
		ValidateCmdFlagsFn: ValidateTestrunnerCLIArgs,
		ValidateConfigFn: func(cfg map[string]any, sourceDesc string) error {
			_, err := chamber.ParseKueueConfigurationPayload(cfg, sourceDesc)
			return err
		},
	}

	if check {
		checkOpts := &multikueue.CheckOptions{
			SkipReadmes: skipReadmes,
			Render:      renderOpts,
			Validate:    validateOpts,
			CheckReadmesFn: func(suiteDir string) error {
				return checkMultiKueueClusterReadmes(suiteDir, repoRoot, testrunnerCmd)
			},
		}
		if err := multikueue.Check(outputDir, checkOpts); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "Successfully verified with zero drift: 30 MultiKueue scenarios under %s.\n", outputDir)
		return 0
	}

	if err := multikueue.Generate(outputDir, &renderOpts, validateOpts, stdout); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func checkMultiKueueClusterReadmes(suiteDir, repoRoot, testrunnerCmd string) error {
	dirs, err := scenarioreadme.DiscoverScenarioDirs(suiteDir)
	if err != nil {
		return fmt.Errorf("discover MultiKueue cluster dirs under %s: %w", suiteDir, err)
	}
	var errs []string
	for _, clusterDir := range dirs {
		rel, rErr := filepath.Rel(suiteDir, clusterDir)
		if rErr != nil {
			rel = clusterDir
		}
		rel = filepath.ToSlash(rel)
		rmPath := filepath.Join(clusterDir, "README.md")
		actual, readErr := os.ReadFile(rmPath)
		if readErr != nil {
			if os.IsNotExist(readErr) {
				errs = append(errs, fmt.Sprintf("Missing per-cluster README: %s/README.md", rel))
				continue
			}
			return fmt.Errorf("read %s: %w", rmPath, readErr)
		}
		expected, genErr := scenarioreadme.GenerateReadmeForScenarioWithOptions(clusterDir, scenarioreadme.RenderOptions{
			RepoRoot:      repoRoot,
			TestrunnerCmd: testrunnerCmd,
		})
		if genErr != nil {
			return fmt.Errorf("generate README for %s: %w", rel, genErr)
		}
		if string(actual) != expected {
			errs = append(errs, fmt.Sprintf("Drifted per-cluster README: %s/README.md", rel))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "\n  - "))
	}
	return nil
}
