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
	"slices"
	"strings"

	"github.com/gke-labs/kueue-optimizer/internal/selftestverify"
)

func runVerifySelfTest(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	var (
		listOnly          bool
		scenarioID        string
		metricsJSON       string
		logPath           string
		scrapeDir         string
		dictFile          string
		resultsDir        string
		speedup           float64 = 1.0
		strictLongChamber bool
		checkNamespaces   bool
	)

	fs := newFlagSet("verify self-test")
	fs.BoolVar(&listOnly, "list", false, "List all 131 registered self-test scenarios and 25 A/B pairs")
	fs.StringVar(&scenarioID, "scenario", "", "Self-test scenario ID or directory name (st01-st101 or mk01-mk30)")
	fs.StringVar(&metricsJSON, "metrics-json", "", "Path to structured metrics JSON report produced by --metrics-json-out")
	fs.StringVar(&logPath, "log", "", "Optional path to captured testrunner log file")
	fs.StringVar(&scrapeDir, "scrape-dir", "", "Optional path to scraped scenario directory for anonymization/integrity checks")
	fs.StringVar(&dictFile, "dict-file", "", "Optional path to scraper deanonymization dictionary file")
	fs.StringVar(&resultsDir, "results-dir", "", "Directory containing <stXX|mkXX>.json or <stXX|mkXX>-metrics.json files for batch verification")
	fs.Float64Var(&speedup, "speedup", 1.0, "Speedup factor used during replay (scales wait-time bounds to scenario seconds)")
	fs.BoolVar(&strictLongChamber, "strict-long-chamber", false, "Disable short-chamber lower-bound slack on scenarios with documented chamber-length sensitivity")
	fs.BoolVar(&checkNamespaces, "check-namespaces", false, "Verify no leftover chamber namespaces exist on the host cluster")

	const usage = `Usage:
  kueue-optimizer verify self-test --list
  kueue-optimizer verify self-test --scenario <stXX|mkXX> --metrics-json <path> [--log <path>] [--scrape-dir <dir>] [--dict-file <path>] [--speedup <S>] [--strict-long-chamber] [--check-namespaces]
  kueue-optimizer verify self-test --results-dir <dir> [--strict-long-chamber] [--check-namespaces]`

	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0); done {
		return code
	}

	if listOnly {
		return printSelfTestInventory(stdout)
	}

	if strings.TrimSpace(resultsDir) != "" && strings.TrimSpace(scenarioID) != "" {
		fmt.Fprintln(stderr, "ERROR: --results-dir and --scenario are mutually exclusive")
		return 2
	}

	if strings.TrimSpace(resultsDir) != "" {
		results, err := selftestverify.VerifyResultsDir(resultsDir, strictLongChamber)
		if err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
		failed := 0
		for _, r := range results {
			printVerifyResult(stdout, stderr, r)
			if !r.OK() {
				failed++
			}
		}
		if failed > 0 {
			fmt.Fprintf(stderr, "FAIL: %d/%d self-test target(s) failed verification.\n", failed, len(results))
			return 1
		}
		if checkNamespaces {
			if err := verifyNoLeftoverChamberNamespaces(ctx, "verify self-test --results-dir"); err != nil {
				fmt.Fprintf(stderr, "ERROR: %v\n", err)
				return 1
			}
		}
		fmt.Fprintf(stdout, "OK: all %d self-test target(s) passed verification.\n", len(results))
		return 0
	}

	if strings.TrimSpace(scenarioID) == "" || strings.TrimSpace(metricsJSON) == "" {
		fmt.Fprintln(stderr, "ERROR: specify --list, --results-dir <dir>, or both --scenario <id> and --metrics-json <path>")
		fmt.Fprintln(stderr, usage)
		return 2
	}
	if speedup <= 0 {
		fmt.Fprintf(stderr, "ERROR: --speedup must be > 0, got %g\n", speedup)
		return 2
	}

	res, err := selftestverify.VerifyScenarioByID(scenarioID, selftestverify.VerifyInputOptions{
		MetricsJSONPath:   metricsJSON,
		LogPath:           logPath,
		ScrapeDir:         scrapeDir,
		DictFile:          dictFile,
		Speedup:           speedup,
		StrictLongChamber: strictLongChamber,
	})
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	printVerifyResult(stdout, stderr, res)
	if !res.OK() {
		return 1
	}
	if checkNamespaces {
		if err := verifyNoLeftoverChamberNamespaces(ctx, res.Target); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
	}
	return 0
}

func runVerifySelfTestPair(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	var (
		pairID            string
		aMetrics          string
		bMetrics          string
		aLog              string
		bLog              string
		aSpeedup          float64 = 1.0
		bSpeedup          float64 = 1.0
		strictLongChamber bool
		checkNamespaces   bool
	)

	fs := newFlagSet("verify self-test-pair")
	fs.StringVar(&pairID, "pair", "", "Registered A/B pair ID in canonical <idA>:<idB> form (e.g. st06:st07, mk16:mk17)")
	fs.StringVar(&aMetrics, "a-metrics", "", "Path to Scenario A metrics JSON report (required)")
	fs.StringVar(&bMetrics, "b-metrics", "", "Path to Scenario B metrics JSON report (required)")
	fs.StringVar(&aLog, "a-log", "", "Optional path to Scenario A testrunner log file")
	fs.StringVar(&bLog, "b-log", "", "Optional path to Scenario B testrunner log file")
	fs.Float64Var(&aSpeedup, "a-speedup", 1.0, "Speedup factor used for Scenario A")
	fs.Float64Var(&bSpeedup, "b-speedup", 1.0, "Speedup factor used for Scenario B")
	fs.BoolVar(&strictLongChamber, "strict-long-chamber", false, "Disable short-chamber lower-bound slack")
	fs.BoolVar(&checkNamespaces, "check-namespaces", false, "Verify no leftover chamber namespaces exist on the host cluster")

	const usage = `Usage:
  kueue-optimizer verify self-test-pair --pair <idA:idB> --a-metrics <path> --b-metrics <path> [--a-log <path>] [--b-log <path>] [--a-speedup <S>] [--b-speedup <S>] [--strict-long-chamber] [--check-namespaces]`

	if done, code := parseFlagsStrict(fs, args, stdout, stderr, usage, 0, "pair", "a-metrics", "b-metrics"); done {
		return code
	}
	if aSpeedup <= 0 || bSpeedup <= 0 {
		fmt.Fprintf(stderr, "ERROR: --a-speedup and --b-speedup must be > 0 (got %g, %g)\n", aSpeedup, bSpeedup)
		return 2
	}

	pair, ok := selftestverify.PairExpectationByID(pairID)
	if !ok {
		fmt.Fprintf(stderr, "ERROR: unknown self-test pair %q (run 'kueue-optimizer verify self-test --list' to see registered pairs)\n", pairID)
		return 2
	}

	res, err := selftestverify.VerifyPair(
		pair,
		selftestverify.VerifyInputOptions{
			MetricsJSONPath:   aMetrics,
			LogPath:           aLog,
			Speedup:           aSpeedup,
			StrictLongChamber: strictLongChamber,
		},
		selftestverify.VerifyInputOptions{
			MetricsJSONPath:   bMetrics,
			LogPath:           bLog,
			Speedup:           bSpeedup,
			StrictLongChamber: strictLongChamber,
		},
	)
	if err != nil {
		fmt.Fprintf(stderr, "ERROR: %v\n", err)
		return 1
	}
	printVerifyResult(stdout, stderr, res)
	if !res.OK() {
		return 1
	}
	if checkNamespaces {
		if err := verifyNoLeftoverChamberNamespaces(ctx, res.Target); err != nil {
			fmt.Fprintf(stderr, "ERROR: %v\n", err)
			return 1
		}
	}
	return 0
}

func printVerifyResult(stdout, stderr io.Writer, res *selftestverify.VerifyResult) {
	if res.OK() {
		fmt.Fprintf(stdout, "OK: %s verified (%d checks passed).\n", res.Target, res.Passed)
		for _, n := range res.Notes {
			fmt.Fprintf(stdout, "  note: %s\n", n)
		}
		return
	}
	fmt.Fprintf(stderr, "FAIL: %s (%d passed, %d failed):\n", res.Target, res.Passed, len(res.Failures))
	for _, f := range res.Failures {
		fmt.Fprintf(stderr, "  - %s\n", f)
	}
}

func printSelfTestInventory(stdout io.Writer) int {
	single := selftestverify.SingleClusterExpectations()
	mk := selftestverify.MultiKueueExpectations()
	pairs := selftestverify.PairExpectations()

	singleIDs := make([]string, 0, len(single))
	for id := range single {
		singleIDs = append(singleIDs, id)
	}
	slices.SortFunc(singleIDs, compareScenarioIDs)

	mkIDs := make([]string, 0, len(mk))
	for id := range mk {
		mkIDs = append(mkIDs, id)
	}
	slices.SortFunc(mkIDs, compareScenarioIDs)

	fmt.Fprintf(stdout, "Single-cluster self-tests (%d):\n", len(singleIDs))
	for _, id := range singleIDs {
		fmt.Fprintf(stdout, "  %-6s %s\n", id, single[id].Description)
	}
	fmt.Fprintf(stdout, "\nMultiKueue self-tests (%d):\n", len(mkIDs))
	for _, id := range mkIDs {
		fmt.Fprintf(stdout, "  %-6s %s\n", id, mk[id].Description)
	}
	fmt.Fprintf(stdout, "\nRegistered A/B pairs (%d):\n", len(pairs))
	for _, p := range pairs {
		fmt.Fprintf(stdout, "  %-10s %s\n", p.ID, p.Description)
	}
	fmt.Fprintf(stdout, "\nTotal automated coverage: %d single-cluster + %d MultiKueue = %d/131 scenarios, %d A/B pairs.\n",
		len(singleIDs), len(mkIDs), len(singleIDs)+len(mkIDs), len(pairs))
	return 0
}

func compareScenarioIDs(a, b string) int {
	if len(a) != len(b) {
		return len(a) - len(b)
	}
	return strings.Compare(a, b)
}
