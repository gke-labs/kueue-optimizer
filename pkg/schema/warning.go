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

package schema

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	// ChamberLengthWarningBegin marks the start of an AGENTS.md chamber-length warning block.
	ChamberLengthWarningBegin = "<!-- chamber-length-warning:begin -->"
	// ChamberLengthWarningEnd marks the end of an AGENTS.md chamber-length warning block.
	ChamberLengthWarningEnd = "<!-- chamber-length-warning:end -->"
)

var warningFenceOpenRe = regexp.MustCompile("^[ ]{0,3}(`{3,}|~{3,})(.*)$")

func isRegularFile(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && !fi.IsDir()
}

func resolvePathAbs(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		return filepath.Clean(p)
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved
	}
	return abs
}

func resolveAgentsMDForWarning(scenarioDir string) string {
	resolvedDir := resolvePathAbs(scenarioDir)
	agentsMD := filepath.Join(resolvedDir, "AGENTS.md")
	if isRegularFile(agentsMD) {
		return agentsMD
	}
	parent := filepath.Dir(resolvedDir)
	if parent != resolvedDir &&
		isRegularFile(filepath.Join(parent, "management", "infra.json")) &&
		isRegularFile(filepath.Join(parent, "AGENTS.md")) {
		return filepath.Join(parent, "AGENTS.md")
	}
	return ""
}

// splitLinesPython mirrors Python str.splitlines() for UTF-8 Markdown files (handles \r\n, \n, \r).
func splitLinesPython(text string) []string {
	if text == "" {
		return nil
	}
	var lines []string
	start := 0
	for i := 0; i < len(text); i++ {
		switch text[i] {
		case '\n':
			lines = append(lines, text[start:i])
			start = i + 1
		case '\r':
			lines = append(lines, text[start:i])
			if i+1 < len(text) && text[i+1] == '\n' {
				i++
			}
			start = i + 1
		}
	}
	if start < len(text) {
		lines = append(lines, text[start:])
	}
	return lines
}

// ExtractChamberLengthWarningFromText extracts the marked chamber-length warning block
// (markers included) from raw Markdown text, ignoring fenced or 4-space/tab-indented
// code blocks, overwriting an unclosed earlier begin marker, and skipping empty bodies.
func ExtractChamberLengthWarningFromText(raw string) string {
	lines := splitLinesPython(raw)
	var fenceChar byte
	fenceLen := 0
	beginIdx := -1

	for idx, line := range lines {
		if fenceChar != 0 {
			strippedLead := strings.TrimLeft(line, " ")
			leadSpaces := len(line) - len(strippedLead)
			fencePrefix := strings.Repeat(string(fenceChar), fenceLen)
			if leadSpaces <= 3 &&
				strings.HasPrefix(strippedLead, fencePrefix) &&
				strings.Trim(strings.TrimSpace(strippedLead), string(fenceChar)) == "" {
				fenceChar = 0
				fenceLen = 0
			}
			continue
		}
		if m := warningFenceOpenRe.FindStringSubmatch(line); m != nil {
			markerRun, info := m[1], m[2]
			if markerRun[0] == '~' || !strings.ContainsRune(info, '`') {
				fenceChar = markerRun[0]
				fenceLen = len(markerRun)
				continue
			}
		}
		trimmedWS := strings.TrimLeft(line, " \t")
		leadingWS := line[:len(line)-len(trimmedWS)]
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

// ExtractChamberLengthWarningE returns the marked chamber-length warning block of AGENTS.md
// (markers included) with MultiKueue parent AGENTS.md fallback, returning any file read error.
func ExtractChamberLengthWarningE(scenarioDir string) (string, error) {
	agentsMD := resolveAgentsMDForWarning(scenarioDir)
	if agentsMD == "" {
		return "", nil
	}
	raw, err := os.ReadFile(agentsMD)
	if err != nil {
		return "", err
	}
	return ExtractChamberLengthWarningFromText(string(raw)), nil
}

// ExtractChamberLengthWarning returns the marked chamber-length warning block of AGENTS.md
// (markers included) with MultiKueue parent AGENTS.md fallback, or "" if absent or unreadable.
func ExtractChamberLengthWarning(scenarioDir string) string {
	w, _ := ExtractChamberLengthWarningE(scenarioDir)
	return w
}
