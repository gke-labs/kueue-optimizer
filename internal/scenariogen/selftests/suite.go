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
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/internal/scenariogen/common"
)

// CheckOptions configures drift and hygiene checks against a self-tests suite directory.
type CheckOptions struct {
	SkipReadmes bool
	Render      RenderOptions
	// CheckReadmeFn optionally computes expected README.md text for a scenario directory
	// when SkipReadmes is false, keeping selftests decoupled from pkg/scenarioreadme.
	CheckReadmeFn func(scDir string) (expected string, err error)
	// ExtractWarningFn optionally extracts the chamber-length warning block from scDir/AGENTS.md.
	// When nil, ExtractChamberLengthWarning is used.
	ExtractWarningFn func(scDir string) string
}

var fenceOpenRe = regexp.MustCompile("^ {0,3}(`{3,}|~{3,})(.*)$")

// BuildAll101Scenarios constructs all 101 deterministic single-cluster self-test scenarios (st01-st101).
func BuildAll101Scenarios() []*ScenarioSpec {
	scenarios := make([]*ScenarioSpec, 0, 101)
	scenarios = append(scenarios, buildCat01To03Scenarios()...)
	scenarios = append(scenarios, buildCat04To06Scenarios()...)
	scenarios = append(scenarios, buildCat07To09Scenarios()...)
	scenarios = append(scenarios, buildScale15Scenarios()...)
	scenarios = append(scenarios, buildFailurePreemption15Scenarios()...)
	scenarios = append(scenarios, buildKueueConfig5Scenarios()...)
	scenarios = append(scenarios, buildDeployment10Scenarios()...)
	scenarios = append(scenarios, buildHashing5Scenarios()...)
	scenarios = append(scenarios, buildFullAnonymization3Scenarios()...)
	scenarios = append(scenarios, buildLabelAnonymization3Scenarios()...)
	if len(scenarios) != 101 {
		panic(fmt.Sprintf("expected exactly 101 scenarios, got %d", len(scenarios)))
	}
	return scenarios
}

// BuildExpectedSuiteFiles returns the exact relative-POSIX-path -> UTF-8 content map
// for all 406 generator-owned self-test suite artifacts.
func BuildExpectedSuiteFiles(opts *RenderOptions) (map[string]string, error) {
	scenarios := BuildAll101Scenarios()
	byID := make(map[string]*ScenarioSpec, len(scenarios))
	for _, sc := range scenarios {
		byID[sc.ScenarioID] = sc
	}
	pairings := allScenarioPairings()
	if len(pairings) != len(byID) {
		return nil, fmt.Errorf("scenario pairings count mismatch: pairings=%d scenarios=%d", len(pairings), len(byID))
	}
	for id := range byID {
		if _, ok := pairings[id]; !ok {
			return nil, fmt.Errorf("scenario %q missing from pairings map", id)
		}
	}
	for id := range pairings {
		if _, ok := byID[id]; !ok {
			return nil, fmt.Errorf("unknown scenario %q in pairings map", id)
		}
	}
	for sid, info := range shortChamberFindings {
		if _, ok := byID[sid]; !ok {
			return nil, fmt.Errorf("shortChamberFindings has unknown scenario ID %q", sid)
		}
		for _, c := range info.Causes {
			if _, ok := chamberLengthCauses[c]; !ok {
				return nil, fmt.Errorf("shortChamberFindings[%q] has unknown cause %q", sid, c)
			}
			if _, ok := chamberLengthCauseLabels[c]; !ok {
				return nil, fmt.Errorf("shortChamberFindings[%q] has unknown cause label %q", sid, c)
			}
		}
	}

	trCmd := effectiveTestrunnerCmd(opts)
	expected := make(map[string]string, len(scenarios)*4+2)
	for _, sc := range scenarios {
		dir := sc.DirName()
		infraStr, err := common.FormatJSONL(sc.InfraEvents)
		if err != nil {
			return nil, fmt.Errorf("%s infra.json: %w", dir, err)
		}
		wfStr, err := common.FormatJSONL(sc.WorkflowEvents)
		if err != nil {
			return nil, fmt.Errorf("%s workflows.json: %w", dir, err)
		}
		exStr, err := common.FormatJSONL(sc.ExecEvents)
		if err != nil {
			return nil, fmt.Errorf("%s execution-time.json: %w", dir, err)
		}
		agentsStr, err := generateScenarioAgentsMD(sc, byID, pairings, trCmd)
		if err != nil {
			return nil, fmt.Errorf("%s AGENTS.md: %w", dir, err)
		}
		expected[path.Join(dir, "infra.json")] = infraStr
		expected[path.Join(dir, "workflows.json")] = wfStr
		expected[path.Join(dir, "execution-time.json")] = exStr
		expected[path.Join(dir, "AGENTS.md")] = agentsStr
	}

	expected["AGENTS.md"] = generateSuiteAgentsMD(scenarios, byID, pairings, trCmd)
	expected["README.md"] = generateMasterReadme(scenarios, byID, pairings, trCmd)
	return expected, nil
}

// ExtractChamberLengthWarning extracts the marked chamber-length warning block
// (markers included) from scDir/AGENTS.md, matching pkg/scenarioreadme.
func ExtractChamberLengthWarning(scDir string) string {
	agentsPath := filepath.Join(scDir, "AGENTS.md")
	data, err := os.ReadFile(agentsPath)
	if err != nil {
		return ""
	}
	lines := strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")
	var fenceChar byte
	fenceLen := 0
	beginIdx := -1
	for idx, line := range lines {
		if fenceChar != 0 {
			strippedLead := strings.TrimLeft(line, " ")
			leadSpaces := len(line) - len(strippedLead)
			if leadSpaces <= 3 && strings.HasPrefix(strippedLead, strings.Repeat(string(fenceChar), fenceLen)) &&
				strings.Trim(strings.TrimSpace(strippedLead), string(fenceChar)) == "" {
				fenceChar = 0
				fenceLen = 0
			}
			continue
		}
		if m := fenceOpenRe.FindStringSubmatch(line); m != nil {
			markerRun, info := m[1], m[2]
			if markerRun[0] == '~' || !strings.ContainsRune(info, '`') {
				fenceChar = markerRun[0]
				fenceLen = len(markerRun)
				continue
			}
		}
		leadingWS := line[:len(line)-len(strings.TrimLeft(line, " \t"))]
		if strings.ContainsRune(leadingWS, '\t') || len(leadingWS) > 3 {
			continue
		}
		stripped := strings.TrimSpace(line)
		if stripped == ChamberLengthWarningBegin {
			beginIdx = idx
		} else if stripped == ChamberLengthWarningEnd && beginIdx >= 0 {
			body := strings.TrimSpace(strings.Join(lines[beginIdx+1:idx], "\n"))
			if body != "" {
				return strings.TrimSpace(strings.Join(lines[beginIdx:idx+1], "\n"))
			}
			beginIdx = -1
		}
	}
	return ""
}

// CheckSuiteSync compares suiteDir on disk against the generator output and returns
// a list of missing, drifted, or unexpected file/directory findings.
func CheckSuiteSync(suiteDir string, opts *CheckOptions) ([]string, error) {
	var renderOpts *RenderOptions
	skipReadmes := false
	var checkReadmeFn func(string) (string, error)
	extractWarningFn := ExtractChamberLengthWarning
	if opts != nil {
		renderOpts = &opts.Render
		skipReadmes = opts.SkipReadmes
		checkReadmeFn = opts.CheckReadmeFn
		if opts.ExtractWarningFn != nil {
			extractWarningFn = opts.ExtractWarningFn
		}
	}

	expected, err := BuildExpectedSuiteFiles(renderOpts)
	if err != nil {
		return nil, err
	}

	relKeys := make([]string, 0, len(expected))
	for k := range expected {
		relKeys = append(relKeys, k)
	}
	sort.Strings(relKeys)

	var drifted []string
	expectedSCDirs := make(map[string]struct{})
	for _, rel := range relKeys {
		expText := expected[rel]
		fullPath := filepath.Join(suiteDir, filepath.FromSlash(rel))
		if dir := path.Dir(rel); dir != "." {
			expectedSCDirs[dir] = struct{}{}
		}
		info, statErr := os.Stat(fullPath)
		if statErr != nil || info.IsDir() {
			drifted = append(drifted, "MISSING: "+rel)
			continue
		}
		actualBytes, readErr := os.ReadFile(fullPath)
		if readErr != nil {
			return nil, fmt.Errorf("read %s: %w", fullPath, readErr)
		}
		if string(actualBytes) != expText {
			drifted = append(drifted, "DRIFTED: "+rel)
		}
	}

	if entries, err := os.ReadDir(suiteDir); err == nil {
		var extraDirs []string
		for _, e := range entries {
			if e.IsDir() && strings.HasPrefix(e.Name(), "st") {
				if _, ok := expectedSCDirs[e.Name()]; !ok {
					extraDirs = append(extraDirs, e.Name())
				}
			}
		}
		sort.Strings(extraDirs)
		for _, d := range extraDirs {
			drifted = append(drifted, "EXTRA SCENARIO DIR: "+d)
		}
	}

	sortedDirs := make([]string, 0, len(expectedSCDirs))
	for d := range expectedSCDirs {
		sortedDirs = append(sortedDirs, d)
	}
	sort.Strings(sortedDirs)

	expectedSCFiles := map[string]struct{}{
		"infra.json":          {},
		"workflows.json":      {},
		"execution-time.json": {},
		"AGENTS.md":           {},
		"README.md":           {},
	}

	for _, dirName := range sortedDirs {
		scDir := filepath.Join(suiteDir, dirName)
		if !skipReadmes {
			rmRel := path.Join(dirName, "README.md")
			rmPath := filepath.Join(scDir, "README.md")
			rmInfo, rmErr := os.Stat(rmPath)
			if rmErr != nil || rmInfo.IsDir() {
				drifted = append(drifted, "MISSING SCENARIO README: "+rmRel)
			} else if infraInfo, infraErr := os.Stat(filepath.Join(scDir, "infra.json")); infraErr == nil && !infraInfo.IsDir() {
				actualRMBytes, readErr := os.ReadFile(rmPath)
				if readErr != nil {
					return nil, fmt.Errorf("read %s: %w", rmPath, readErr)
				}
				actualRM := string(actualRMBytes)
				if checkReadmeFn != nil {
					expectedRM, fnErr := checkReadmeFn(scDir)
					if fnErr != nil {
						return nil, fmt.Errorf("check readme %s: %w", rmRel, fnErr)
					}
					if actualRM != expectedRM {
						drifted = append(drifted, "DRIFTED SCENARIO README: "+rmRel)
					}
				}
				warningBlock := extractWarningFn(scDir)
				if warningBlock != "" {
					if !strings.Contains(actualRM, warningBlock) {
						drifted = append(drifted, fmt.Sprintf("WARNING PARITY DRIFT: %s missing AGENTS.md warning block", rmRel))
					}
				} else if strings.Contains(actualRM, ChamberLengthWarningBegin) {
					drifted = append(drifted, fmt.Sprintf("WARNING PARITY DRIFT: %s has stray warning block", rmRel))
				}
			}
		}
		if children, err := os.ReadDir(scDir); err == nil {
			var extraFiles []string
			for _, child := range children {
				if _, ok := expectedSCFiles[child.Name()]; !ok {
					extraFiles = append(extraFiles, path.Join(dirName, child.Name()))
				}
			}
			sort.Strings(extraFiles)
			for _, ef := range extraFiles {
				drifted = append(drifted, "EXTRA SCENARIO FILE: "+ef)
			}
		}
	}

	return drifted, nil
}

// Check verifies that suiteDir is 100% synchronized with the generator, returning an error listing all drift items.
func Check(suiteDir string, opts *CheckOptions) error {
	drifted, err := CheckSuiteSync(suiteDir, opts)
	if err != nil {
		return err
	}
	if len(drifted) > 0 {
		return fmt.Errorf("self-test suite synchronization check failed (%d issue(s)):\n  - %s", len(drifted), strings.Join(drifted, "\n  - "))
	}
	return nil
}

// Generate writes all 406 generator-owned self-test suite files into suiteDir.
func Generate(suiteDir string, opts *RenderOptions, out io.Writer) error {
	expected, err := BuildExpectedSuiteFiles(opts)
	if err != nil {
		return err
	}
	relKeys := make([]string, 0, len(expected))
	for k := range expected {
		relKeys = append(relKeys, k)
	}
	sort.Strings(relKeys)

	written := 0
	for _, rel := range relKeys {
		fullPath := filepath.Join(suiteDir, filepath.FromSlash(rel))
		changed, err := common.WriteTextIfChanged(fullPath, expected[rel])
		if err != nil {
			return fmt.Errorf("write %s: %w", fullPath, err)
		}
		if changed {
			written++
		}
	}
	if out != nil {
		numScenarios := (len(expected) - 2) / 4
		fmt.Fprintf(
			out,
			"Generated %d suite artifacts across %d scenarios in %s (%d updated, %d unchanged):\n"+
				"  - %d trace files (infra.json, workflows.json, execution-time.json)\n"+
				"  - %d per-scenario AGENTS.md guides\n"+
				"  - 1 top-level AGENTS.md\n"+
				"  - 1 top-level README.md\n",
			len(expected), numScenarios, suiteDir, written, len(expected)-written,
			numScenarios*3, numScenarios,
		)
	}
	return nil
}
