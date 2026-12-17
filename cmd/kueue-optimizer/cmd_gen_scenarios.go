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

var genScenariosSubcommands = map[string]subcommandHandler{
	"sample-scrape":         runGenSampleScrape,
	"self-tests":            runGenSelfTests,
	"self-tests-multikueue": runGenMultiKueueSelfTests,
}

func runGenScenariosCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return dispatchSubcommand(ctx, "gen-scenarios suite", genScenariosRootUsage, args, stdout, stderr, genScenariosSubcommands)
}

func resolveSuiteOutputDir(explicitOut, explicitRoot, relSuite string) (outputDir, repoRoot string, err error) {
	repoRoot = strings.TrimSpace(explicitRoot)
	var rootErr error
	if repoRoot == "" {
		_, repoRoot, rootErr = chamber.ResolveDeployDirE()
	}
	if strings.TrimSpace(explicitOut) != "" {
		return explicitOut, repoRoot, nil
	}
	if repoRoot == "" {
		return "", "", fmt.Errorf("cannot determine default --output-dir: %w", rootErr)
	}
	return filepath.Join(repoRoot, "testscenarios", relSuite), repoRoot, nil
}

func runGenSampleScrape(_ context.Context, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("gen-scenarios sample-scrape")
	opts := bindGenScenarioCheckFlags(
		fs,
		"Destination directory for infra.json, workflows.json, and execution-time.json",
		"Verify committed JSONL files match the generator byte-for-byte without writing",
		false,
	)

	const usage = "Usage:\n  kueue-optimizer gen-scenarios sample-scrape [--output-dir <dir>] [--check]"
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0); done {
		return code
	}

	outDir, _, err := resolveSuiteOutputDir(opts.outputDir, opts.rootDir, "sample-scrape")
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}

	if opts.check {
		if err := samplescrape.Check(outDir); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "OK: %s matches sample-scrape generator byte-for-byte (3/3 JSONL files).\n", outDir)
		return 0
	}
	if err := samplescrape.Generate(outDir, stdout); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func runGenSelfTests(_ context.Context, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("gen-scenarios self-tests")
	opts := bindGenScenarioCheckFlags(
		fs,
		"Suite directory for st01-st101 scenarios, AGENTS.md, and README.md",
		"Verify all generated JSONL, AGENTS.md, and README.md files match the generator with zero drift",
		true,
	)

	const usage = "Usage:\n  kueue-optimizer gen-scenarios self-tests [--output-dir <dir>] [--check] [--skip-readmes]"
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0); done {
		return code
	}

	outDir, repoRoot, err := resolveSuiteOutputDir(opts.outputDir, opts.rootDir, "self-tests")
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}

	renderOpts := selftests.RenderOptions{TestrunnerCmd: opts.testrunnerCmd}
	if opts.check {
		checkOpts := &selftests.CheckOptions{
			SkipReadmes: opts.skipReadmes,
			Render:      renderOpts,
			CheckReadmeFn: func(scDir string) (string, error) {
				return scenarioreadme.GenerateReadmeForScenarioWithOptions(scDir, scenarioreadme.RenderOptions{
					RepoRoot:      repoRoot,
					TestrunnerCmd: opts.testrunnerCmd,
				})
			},
		}
		if err := selftests.Check(outDir, checkOpts); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		specs := selftests.BuildAll101Scenarios()
		fileCount := len(specs)*4 + 2
		if opts.skipReadmes {
			fmt.Fprintf(stdout, "OK: All %d generated files in %s are 100%% in sync (README check skipped).\n", fileCount, outDir)
		} else {
			fmt.Fprintf(stdout, "OK: All %d generated files + %d per-scenario README.md files in %s are 100%% in sync.\n", fileCount, len(specs), outDir)
		}
		return 0
	}

	if err := selftests.Generate(outDir, &renderOpts, stdout); err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	return 0
}

func runGenMultiKueueSelfTests(_ context.Context, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("gen-scenarios self-tests-multikueue")
	opts := bindGenScenarioCheckFlags(
		fs,
		"Suite directory for mk01-mk30 MultiKueue scenarios and docs",
		"Verify generated scenario files, per-cluster READMEs, and directory hygiene with zero drift",
		true,
	)

	const usage = "Usage:\n  kueue-optimizer gen-scenarios self-tests-multikueue [--output-dir <dir>] [--check] [--skip-readmes]"
	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0); done {
		return code
	}

	outDir, repoRoot, err := resolveSuiteOutputDir(opts.outputDir, opts.rootDir, "self-test-multikueue")
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}

	renderOpts := multikueue.RenderOptions{TestrunnerCmd: opts.testrunnerCmd}
	validateOpts := &multikueue.ValidateOptions{
		ValidateCmdFlagsFn: validateTestrunnerCLIArgs,
		ValidateConfigFn: func(cfg map[string]any, sourceDesc string) error {
			_, err := chamber.ParseKueueConfigurationPayload(cfg, sourceDesc)
			return err
		},
	}

	if opts.check {
		checkOpts := &multikueue.CheckOptions{
			SkipReadmes: opts.skipReadmes,
			Render:      renderOpts,
			Validate:    validateOpts,
			CheckReadmesFn: func(suiteDir string) error {
				return checkMultiKueueClusterReadmes(suiteDir, repoRoot, opts.testrunnerCmd)
			},
		}
		if err := multikueue.Check(outDir, checkOpts); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		mkSpecs, _ := multikueue.BuildAll30Scenarios(nil)
		fmt.Fprintf(stdout, "Successfully verified with zero drift: %d MultiKueue scenarios under %s.\n", len(mkSpecs), outDir)
		return 0
	}

	if err := multikueue.Generate(outDir, &renderOpts, validateOpts, stdout); err != nil {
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
