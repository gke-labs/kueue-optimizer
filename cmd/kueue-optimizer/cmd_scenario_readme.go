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
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/scenarioreadme"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const scenarioReadmeUsageHeader = `kueue-optimizer scenario-readme — Generate or drift-check auto-generated scenario README.md summaries

Usage:
  kueue-optimizer scenario-readme [scenarios...] [flags]`

func runScenarioReadmeCmd(_ context.Context, args []string, stdout, stderr io.Writer) int {
	var opts scenarioreadme.RunOptions
	opts.Filename = "README.md"
	regenCmd := ""

	fs := newFlagSet("scenario-readme")
	fs.BoolVar(&opts.All, "all", false,
		"Discover all scenario directories under --root containing infra.json")
	fs.StringVar(&opts.Root, "root", "",
		"Search root when --all or no positional scenarios are provided (default: <repo-root>/testscenarios)")
	fs.StringVar(&opts.Filename, "filename", "README.md",
		"Output filename written inside each scenario directory")
	fs.StringVarP(&opts.Output, "output", "o", "",
		"Explicit output file path (allowed only for a single target scenario)")
	fs.BoolVar(&opts.Check, "check", false,
		"Verify generated READMEs match on-disk files byte-for-byte without writing")
	fs.StringVar(&opts.RepoRoot, "repo-root", "",
		"Override repository root used for relative paths in generated README links")
	fs.StringVar(&opts.GeneratorRef, "generator-ref", "",
		"Override generator reference path rendered in README header attribution")
	fs.StringVar(&opts.TestrunnerCmd, "testrunner-cmd", "",
		"Override testrunner command prefix rendered in Quick Run / Section 7.0 blocks")
	fs.StringVar(&opts.TestrunnerLabel, "testrunner-label", "",
		"Optional short label used in README headings when --testrunner-cmd is overridden")
	fs.StringVar(&regenCmd, "regen-cmd", "",
		"Override regeneration command prefix printed on --check drift failure")

	if done, code := parseFlags(fs, args, stdout, stderr, scenarioReadmeUsageHeader); done {
		return code
	}

	opts.Scenarios = fs.Args()
	if strings.TrimSpace(regenCmd) != "" {
		prefix, err := schema.ShlexSplit(regenCmd)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: invalid --regen-cmd %q: %v\n", regenCmd, err)
			return 2
		}
		opts.RegenCommandPrefix = prefix
	}

	return scenarioreadme.Run(opts, stdout, stderr)
}
