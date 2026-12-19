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
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

// MaxReportedErrors caps the number of drift items listed in Check error messages.
const MaxReportedErrors = 25

var (
	twinSuffixRe = regexp.MustCompile(`\s*\(Twin of mk\d+\)\s*$`)
	twinInlineRe = regexp.MustCompile(`\s*[—–-]\s*Twin of mk\d+\)`)
)

// RenderOptions parameterizes Markdown command templates rendered into suite docs.
type RenderOptions struct {
	// TestrunnerCmd overrides the base command prefix emitted in scenario README.md and AGENTS.md.
	// Defaults to DefaultTestrunnerCmd ("./bin/kueue-optimizer testrunner").
	TestrunnerCmd string
}

// CheckOptions configures Check for drift and hygiene verification.
type CheckOptions struct {
	SkipReadmes bool
	Render      RenderOptions
	Validate    *ValidateOptions
	// CheckReadmesFn optionally verifies per-cluster README.md files under suiteDir
	// when SkipReadmes is false. Because rendered cluster READMEs embed paths relative
	// to the repository root, checking a suite copy staged outside the repo requires
	// setting SkipReadmes: true or supplying a CheckReadmesFn configured for that location.
	CheckReadmesFn func(suiteDir string) error
}

func recommendedBasePort(spec *MultiKueueScenarioSpec) int {
	idx, err := strconv.Atoi(spec.ScenarioID[2:])
	if err != nil {
		return 16450
	}
	return 16450 + (idx-1)*10
}

func renderScenarioAgentsMD(spec *MultiKueueScenarioSpec, twin *MultiKueueScenarioSpec, testrunnerCmd string) string {
	wNames := slices.Clone(spec.WorkerNames())
	slices.Sort(wNames)
	basePort := recommendedBasePort(spec)

	lines := []string{
		fmt.Sprintf("# `%s` — %s", spec.DirName(), spec.Title),
		"",
		"> Auto-generated via `make self-tests-multikueue`. See [`../AGENTS.md`](../AGENTS.md) for chamber isolation, port-stride, and concurrency rules; setup & cluster links in [`README.md`](README.md).",
		"",
		fmt.Sprintf("- **Topology:** `1` management + `%d` workers (`%s`; `%d` chambers total)", len(wNames), strings.Join(wNames, ", "), 1+len(wNames)),
	}
	if twin != nil {
		lines = append(lines, fmt.Sprintf("- **Paired Counterpart:** [`%s`](../%s/AGENTS.md)", twin.DirName(), twin.DirName()))
	}
	lines = append(lines,
		"- **Run:**",
		"  ```bash",
		fmt.Sprintf("  %s --namespace-prefix %s --base-port %d", spec.RecommendedCmd(testrunnerCmd), spec.ScenarioID, basePort),
		"  ```",
		"",
		"## Expected Metrics & Invariants",
		"",
	)
	for _, m := range spec.ExpectedMetrics {
		lines = append(lines, "- "+m)
	}
	lines = append(lines,
		"",
		"## Failure Signals (Must Not Happen)",
		"",
	)
	for _, bad := range spec.MustNotHappen {
		lines = append(lines, "- "+bad)
	}
	lines = append(lines, "")
	return strings.Join(lines, "\n")
}

func renderScenarioReadmeMD(spec *MultiKueueScenarioSpec, testrunnerCmd string) string {
	wNames := slices.Clone(spec.WorkerNames())
	slices.Sort(wNames)
	workerLinks := make([]string, len(wNames))
	for i, w := range wNames {
		workerLinks[i] = fmt.Sprintf("[`%s`](%s/README.md)", w, w)
	}
	lines := []string{
		fmt.Sprintf("# %s: %s", strings.ToUpper(spec.ScenarioID), spec.Title),
		"",
		"> Auto-generated via `make self-tests-multikueue`. See [`AGENTS.md`](AGENTS.md) for verification criteria, [`../AGENTS.md`](../AGENTS.md) for chamber isolation & concurrency rules, and [`../README.md`](../README.md) for the suite catalog.",
		"",
		fmt.Sprintf("- **Category:** %s", spec.Category),
		fmt.Sprintf("- **Cluster Topology:** `1` Management ([`management`](management/README.md)) + `%d` Workers (%s)", len(wNames), strings.Join(workerLinks, ", ")),
		fmt.Sprintf("- **Feature Focus:** %s", spec.FeatureFocus),
		fmt.Sprintf("- **Setup:** %s", spec.SetupSummary),
		fmt.Sprintf("- **Expected Behavior:** %s", spec.ExpectedBehavior),
		"",
		"```bash",
		spec.RecommendedCmd(testrunnerCmd),
		"```",
		"",
	}
	return strings.Join(lines, "\n")
}

func renderSuiteReadmeMD(scenarios []*MultiKueueScenarioSpec) string {
	lines := []string{
		"# MultiKueue Self-Test Suite (`mk01`–`mk30`)",
		"",
		"Deterministic **30-scenario** multi-cluster benchmark & regression suite (`2–4` worker clusters + `1` management cluster each) generated from `internal/scenariogen/multikueue/`. See [`AGENTS.md`](AGENTS.md) for chamber isolation, port-stride, concurrency rules, and paired A/B controls.",
		"",
		"## Regeneration & Drift Check",
		"",
		"```bash",
		"make self-tests-multikueue",
		"make self-tests-multikueue-check",
		"```",
		"",
		"## Scenario Catalog (`30` MultiKueue Scenarios)",
		"",
		"| ID | Workers | Category | Focus | Directory |",
		"| :--- | :---: | :--- | :--- | :--- |",
	}
	for _, s := range scenarios {
		lines = append(lines, fmt.Sprintf(
			"| `%s` | `%d` | %s | %s | [`%s`](%s/README.md) ([`AGENTS`](%s/AGENTS.md)) |",
			s.ScenarioID, len(s.Workers), s.Category, s.Title, s.DirName(), s.DirName(), s.DirName(),
		))
	}
	lines = append(lines, "")
	return strings.Join(lines, "\n")
}

func cleanPairProperty(title string) string {
	cleaned := twinSuffixRe.ReplaceAllString(title, "")
	cleaned = twinInlineRe.ReplaceAllString(cleaned, ")")
	return strings.TrimSpace(cleaned)
}

func renderSuiteAgentsMD(scenarios []*MultiKueueScenarioSpec) string {
	lines := []string{
		"# MultiKueue Self-Test Suite Agent Instructions",
		"",
		"> Auto-generated via `make self-tests-multikueue` from `internal/scenariogen/multikueue/`. See [`README.md`](README.md) for the 30-scenario catalog.",
		"",
		"## Rules",
		"",
		"1. Always refer to isolated environments as **`kueue-optimizer` chambers** (never `KWOK chambers`).",
		"2. **Chamber Isolation, Naming & Concurrency:** Always pass a unique `--namespace-prefix` (e.g. `mkXX`) and disjoint `--base-port` (stride `>= 1 + workers`, typically `10`, starting at `16450 + (XX-1)*10`) when running concurrently. Never reuse chambers across paired scenarios, and keep at most **8 concurrent active chambers** running simultaneously within host cluster capacity (see [`DETAILS.md#prerequisites`](../../DETAILS.md#prerequisites)).",
		"3. **Automated Verification & Paired Cross-Examination:** Always pass `--metrics-json-out /tmp/mk-results/mkXX-metrics.json` and validate single runs, paired A/B controls (`mk04:mk05`, `mk11:mk12`, `mk16:mk17`, `mk20:mk21`, `mk24:mk25`), or a full results directory deterministically via `./bin/kueue-optimizer verify self-test` / `verify self-test-pair` (`internal/selftestverify/`):",
		"   ```bash",
		"   ./bin/kueue-optimizer verify self-test --scenario mk01 --metrics-json /tmp/mk-results/mk01-metrics.json --log /tmp/mk-results/mk01.log",
		"   ./bin/kueue-optimizer verify self-test-pair --pair mk16:mk17 --a-metrics /tmp/mk-results/mk16-metrics.json --b-metrics /tmp/mk-results/mk17-metrics.json",
		"   ./bin/kueue-optimizer verify self-test --results-dir /tmp/mk-results",
		"   ```",
		"4. **Zero-Drift Regeneration:** After any change to `internal/scenariogen/multikueue/`, regenerate and verify:",
		"   ```bash",
		"   make self-tests-multikueue",
		"   make self-tests-multikueue-check",
		"   ```",
		"",
		"## Paired A/B Control Verification Pairs",
		"",
		"| Control | Experimental | Property Under Test |",
		"| :--- | :--- | :--- |",
	}
	for _, s := range scenarios {
		if s.PairedWith != "" && s.ScenarioID < s.PairedWith {
			lines = append(lines, fmt.Sprintf("| `%s` | `%s` | %s |", s.ScenarioID, s.PairedWith, cleanPairProperty(s.Title)))
		}
	}
	lines = append(lines, "")
	return strings.Join(lines, "\n")
}

func parseEventTS(ev common.OrderedObj) (time.Time, error) {
	ts := ev.GetString("timestamp")
	t, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return time.Time{}, fmt.Errorf("parsing event timestamp %q: %w", ts, err)
	}
	return t.UTC(), nil
}

func toJSONL(events []common.OrderedObj) (string, error) {
	if len(events) == 0 {
		return "", nil
	}
	type stampedEvent struct {
		ts time.Time
		ev common.OrderedObj
	}
	stamped := make([]stampedEvent, len(events))
	for i, ev := range events {
		ts, err := parseEventTS(ev)
		if err != nil {
			return "", err
		}
		stamped[i] = stampedEvent{ts: ts, ev: ev}
	}
	slices.SortStableFunc(stamped, func(a, b stampedEvent) int {
		return a.ts.Compare(b.ts)
	})
	ordered := make([]common.OrderedObj, len(stamped))
	for i := range stamped {
		ordered[i] = stamped[i].ev
	}
	return common.FormatJSONL(ordered)
}

// RenderSuiteFiles maps every generator-owned file (POSIX path relative to the suite directory)
// to its exact expected content (392 files total: 330 JSONL + 60 scenario docs + 2 suite docs).
func RenderSuiteFiles(specs []*MultiKueueScenarioSpec, opts *RenderOptions) (map[string]string, error) {
	testrunnerCmd := DefaultTestrunnerCmd
	if opts != nil && opts.TestrunnerCmd != "" {
		testrunnerCmd = opts.TestrunnerCmd
	}
	byID := make(map[string]*MultiKueueScenarioSpec, len(specs))
	for _, s := range specs {
		byID[s.ScenarioID] = s
	}
	files := map[string]string{
		"README.md": renderSuiteReadmeMD(specs),
		"AGENTS.md": renderSuiteAgentsMD(specs),
	}
	for _, spec := range specs {
		files[fmt.Sprintf("%s/AGENTS.md", spec.DirName())] = renderScenarioAgentsMD(spec, byID[spec.PairedWith], testrunnerCmd)
		files[fmt.Sprintf("%s/README.md", spec.DirName())] = renderScenarioReadmeMD(spec, testrunnerCmd)
		for _, cluster := range spec.Clusters() {
			clusterDir := fmt.Sprintf("%s/%s", spec.DirName(), cluster.Name)
			infraStr, err := toJSONL(cluster.Infra)
			if err != nil {
				return nil, fmt.Errorf("%s/infra.json: %w", clusterDir, err)
			}
			wfStr, err := toJSONL(cluster.Workflows)
			if err != nil {
				return nil, fmt.Errorf("%s/workflows.json: %w", clusterDir, err)
			}
			execStr, err := toJSONL(cluster.ExecTimes)
			if err != nil {
				return nil, fmt.Errorf("%s/execution-time.json: %w", clusterDir, err)
			}
			files[clusterDir+"/infra.json"] = infraStr
			files[clusterDir+"/workflows.json"] = wfStr
			files[clusterDir+"/execution-time.json"] = execStr
		}
	}
	return files, nil
}

func findStaleDirs(suiteDir string, files map[string]string) ([]string, error) {
	expectedDirs := make(map[string]bool)
	for relPath := range files {
		dir := path.Dir(relPath)
		if dir != "." {
			expectedDirs[dir] = true
		}
	}
	entries, err := os.ReadDir(suiteDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var stale []string
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "mk") {
			continue
		}
		scRel := entry.Name()
		if !expectedDirs[scRel] {
			stale = append(stale, scRel)
			continue
		}
		subEntries, err := os.ReadDir(filepath.Join(suiteDir, scRel))
		if err != nil {
			return nil, err
		}
		for _, sub := range subEntries {
			if !sub.IsDir() {
				continue
			}
			subRel := scRel + "/" + sub.Name()
			if !expectedDirs[subRel] {
				stale = append(stale, subRel)
			}
		}
	}
	slices.Sort(stale)
	return stale, nil
}

func findDrift(suiteDir string, files map[string]string) ([]string, error) {
	keys := make([]string, 0, len(files))
	for k := range files {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var errs []string
	for _, relPath := range keys {
		fullPath := filepath.Join(suiteDir, filepath.FromSlash(relPath))
		data, err := os.ReadFile(fullPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				errs = append(errs, fmt.Sprintf("Missing file: %s", relPath))
				continue
			}
			return nil, fmt.Errorf("reading %s: %w", fullPath, err)
		}
		if string(data) != files[relPath] {
			errs = append(errs, fmt.Sprintf("Drifted content: %s", relPath))
		}
	}
	return errs, nil
}

func findStrayFiles(suiteDir string, specs []*MultiKueueScenarioSpec, files map[string]string) ([]string, error) {
	expected := make(map[string]bool, len(files)+120)
	for rel := range files {
		expected[rel] = true
	}
	for _, spec := range specs {
		for _, cluster := range spec.Clusters() {
			expected[fmt.Sprintf("%s/%s/README.md", spec.DirName(), cluster.Name)] = true
		}
	}

	entries, err := os.ReadDir(suiteDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var errs []string
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "mk") {
			continue
		}
		scPath := filepath.Join(suiteDir, entry.Name())
		walkErr := filepath.WalkDir(scPath, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				return nil
			}
			rel, err := filepath.Rel(suiteDir, p)
			if err != nil {
				return err
			}
			relPosix := filepath.ToSlash(rel)
			if !expected[relPosix] {
				errs = append(errs, fmt.Sprintf("Unexpected stray file: %s", relPosix))
			}
			return nil
		})
		if walkErr != nil {
			return nil, walkErr
		}
	}
	slices.Sort(errs)
	return errs, nil
}

func prepareSuite(suiteDir string, renderOpts *RenderOptions, validateOpts *ValidateOptions) ([]*MultiKueueScenarioSpec, map[string]string, []string, error) {
	specs, err := BuildAll30Scenarios(validateOpts)
	if err != nil {
		return nil, nil, nil, err
	}
	files, err := RenderSuiteFiles(specs, renderOpts)
	if err != nil {
		return nil, nil, nil, err
	}
	staleDirs, err := findStaleDirs(suiteDir, files)
	if err != nil {
		return nil, nil, nil, err
	}
	return specs, files, staleDirs, nil
}

// Check validates all 30 scenarios and verifies zero drift, zero stale directories,
// zero stray files, and (when !SkipReadmes and CheckReadmesFn is set) per-cluster README parity.
func Check(suiteDir string, opts *CheckOptions) error {
	var validateOpts *ValidateOptions
	var renderOpts *RenderOptions
	skipReadmes := false
	var checkReadmesFn func(string) error
	if opts != nil {
		validateOpts = opts.Validate
		renderOpts = &opts.Render
		skipReadmes = opts.SkipReadmes
		checkReadmesFn = opts.CheckReadmesFn
	}

	specs, files, staleDirs, err := prepareSuite(suiteDir, renderOpts, validateOpts)
	if err != nil {
		return err
	}

	var issues []string
	for _, d := range staleDirs {
		issues = append(issues, fmt.Sprintf("Unexpected directory: %s", d))
	}
	drift, err := findDrift(suiteDir, files)
	if err != nil {
		return err
	}
	issues = append(issues, drift...)
	if !skipReadmes && checkReadmesFn != nil {
		if readmeErr := checkReadmesFn(suiteDir); readmeErr != nil {
			issues = append(issues, readmeErr.Error())
		}
	}
	stray, err := findStrayFiles(suiteDir, specs, files)
	if err != nil {
		return err
	}
	issues = append(issues, stray...)

	if len(issues) > 0 {
		var b strings.Builder
		fmt.Fprintf(&b, "found %d drift/consistency issue(s) in MultiKueue suite:", len(issues))
		limit := min(len(issues), MaxReportedErrors)
		for _, issue := range issues[:limit] {
			b.WriteString("\n  - ")
			b.WriteString(issue)
		}
		if len(issues) > MaxReportedErrors {
			fmt.Fprintf(&b, "\n  ... and %d more", len(issues)-MaxReportedErrors)
		}
		return errors.New(b.String())
	}
	return nil
}

// Generate removes stale mk* directories and writes all 392 generator-owned files idempotently.
func Generate(suiteDir string, renderOpts *RenderOptions, validateOpts *ValidateOptions, out io.Writer) error {
	specs, files, staleDirs, err := prepareSuite(suiteDir, renderOpts, validateOpts)
	if err != nil {
		return err
	}
	for _, relDir := range staleDirs {
		if err := os.RemoveAll(filepath.Join(suiteDir, filepath.FromSlash(relDir))); err != nil {
			return fmt.Errorf("removing stale directory %s: %w", relDir, err)
		}
	}

	written, err := common.WriteFilesSorted(suiteDir, files)
	if err != nil {
		return err
	}
	if out != nil {
		fmt.Fprintf(out, "Successfully generated cleanly: %d MultiKueue scenarios under %s (%d/%d file(s) updated).\n", len(specs), suiteDir, written, len(files))
	}
	return nil
}
