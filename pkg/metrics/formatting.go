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

package metrics

import (
	"fmt"
	"io"
	"math"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// MaxTerminalWidth is the maximum rendered terminal table width in columns.
const MaxTerminalWidth = 120

var (
	wrapTokenRe = regexp.MustCompile(`[^_=\-/:]+[_=\-/:]*`)

	quotaTableHeaders         = []string{"QUOTA SCOPE", "RESOURCE", "P50", "P90", "P99", "AVG", "AVG USED / QUOTA"}
	waitTimePriorityHeaders   = []string{"PRIORITY CLASS", "P50", "P90", "P99", "AVG", "ADMISSIONS"}
	evictionsSummaryHeaders   = []string{"CATEGORY", "METRIC", "TOTAL", "DETAILS"}
	evictionsBreakdownHeaders = []string{"BREAKDOWN TYPE", "LABELS", "COUNT"}
)

func formatUTCSecondISO(epoch float64) string {
	return time.Unix(int64(math.Floor(epoch)), 0).UTC().Format("2006-01-02T15:04:05Z")
}

func validateEpochAndStep(startEpoch, endEpoch, step float64) error {
	if math.IsNaN(startEpoch) || math.IsInf(startEpoch, 0) ||
		math.IsNaN(endEpoch) || math.IsInf(endEpoch, 0) {
		return fmt.Errorf("start_epoch (%v) and end_epoch (%v) must be finite.", startEpoch, endEpoch)
	}
	if endEpoch < startEpoch {
		return fmt.Errorf("end_epoch (%v) must be >= start_epoch (%v).", endEpoch, startEpoch)
	}
	if math.IsNaN(step) || math.IsInf(step, 0) || step <= 0.0 {
		return fmt.Errorf("step (%v) must be finite and > 0.", step)
	}
	return nil
}

// FormatHistogramResetWarning formats a concise multi-series counter-reset warning line
// for 2-snapshot histogram queries.
func FormatHistogramResetWarning(warnings []string, subject string) string {
	if subject == "" {
		subject = "histogram series"
	}
	preview := strings.Join(warnings[:min(len(warnings), 3)], ", ")
	more := ""
	if len(warnings) > 3 {
		more = ", ..."
	}
	return fmt.Sprintf(
		"    WARNING: Counter reset detected between baseline and end snapshots for %d %s (%s%s); "+
			"pre-restart observations after start_epoch are omitted (2-snapshot instant query).",
		len(warnings), subject, preview, more,
	)
}

func splitLines(s string) []string {
	if s == "" {
		return nil
	}
	normalized := strings.ReplaceAll(s, "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\r", "\n")
	normalized = strings.TrimSuffix(normalized, "\n")
	return strings.Split(normalized, "\n")
}

func runeLen(s string) int {
	return utf8.RuneCountInString(s)
}

func sliceRunes(s string, width int) []string {
	runes := []rune(s)
	out := make([]string, 0, (len(runes)+width-1)/width)
	for i := 0; i < len(runes); i += width {
		out = append(out, string(runes[i:min(i+width, len(runes))]))
	}
	return out
}

func packDelimitedParts(parts []string, width int) []string {
	var lines []string
	cur := ""
	for _, part := range parts {
		candidate := part
		if cur != "" {
			candidate = cur + " " + part
		}
		if runeLen(candidate) <= width {
			cur = candidate
		} else {
			if cur != "" {
				lines = append(lines, wrapSingleLine(cur, width)...)
			}
			if runeLen(part) <= width {
				cur = part
			} else {
				lines = append(lines, wrapSingleLine(part, width)...)
				cur = ""
			}
		}
	}
	if cur != "" {
		lines = append(lines, wrapSingleLine(cur, width)...)
	}
	return lines
}

func wrapSingleLine(line string, width int) []string {
	if runeLen(line) <= width || width <= 0 {
		return []string{line}
	}

	// 1. Prefer wrapping comma-separated lists (e.g. labels or buckets "<=1s:5, <=10s:2").
	if strings.Contains(line, ", ") {
		parts := strings.Split(line, ", ")
		for i := 0; i < len(parts)-1; i++ {
			parts[i] += ","
		}
		return packDelimitedParts(parts, width)
	}

	// 2. Next prefer wrapping on spaces (e.g. SECTION names like "ClusterQueue Resources (Optional)").
	if strings.Contains(line, " ") {
		return packDelimitedParts(strings.Split(line, " "), width)
	}

	// 3. Next wrap on identifier/label delimiters (_, =, -, /, :) so metric names
	//    and key=value pairs break cleanly at token boundaries (e.g. "checks_wait_").
	if tokens := wrapTokenRe.FindAllString(line, -1); len(tokens) > 1 {
		var lines []string
		cur := ""
		for _, tok := range tokens {
			if runeLen(cur)+runeLen(tok) <= width {
				cur += tok
			} else {
				if cur != "" {
					lines = append(lines, cur)
					cur = ""
				}
				if runeLen(tok) <= width {
					cur = tok
				} else {
					for _, chunk := range sliceRunes(tok, width) {
						if runeLen(chunk) == width {
							lines = append(lines, chunk)
						} else {
							cur = chunk
						}
					}
				}
			}
		}
		if cur != "" {
			lines = append(lines, cur)
		}
		return lines
	}

	// 4. Fallback hard slice for single contiguous tokens exceeding width.
	return sliceRunes(line, width)
}

// WrapCell wraps a potentially multi-line cell string so every line is <= width characters.
func WrapCell(cell string, width int) []string {
	if cell == "" {
		return []string{""}
	}
	rawLines := splitLines(cell)
	out := make([]string, 0, len(rawLines))
	for _, rawLine := range rawLines {
		out = append(out, wrapSingleLine(rawLine, width)...)
	}
	if len(out) == 0 {
		return []string{""}
	}
	return out
}

// RenderTable renders headers and rows as a fixed-width ASCII table constrained to maxWidth
// (defaults to MaxTerminalWidth when maxWidth <= 0). Returns "" when rows is empty.
func RenderTable(headers []string, rows [][]string, maxWidth int) string {
	if len(rows) == 0 || len(headers) == 0 {
		return ""
	}
	if maxWidth <= 0 {
		maxWidth = MaxTerminalWidth
	}
	numCols := len(headers)
	borderOverhead := 2 + 3*(numCols-1)
	availableWidth := max(maxWidth-borderOverhead, numCols*4)

	cellAt := func(row []string, idx int) string {
		if idx < len(row) {
			return row[idx]
		}
		return ""
	}

	computeActualWidths := func(limits []int) []int {
		widths := make([]int, numCols)
		for i := range numCols {
			for _, ln := range WrapCell(headers[i], limits[i]) {
				widths[i] = max(widths[i], runeLen(ln))
			}
		}
		for _, row := range rows {
			for i := range numCols {
				for _, ln := range WrapCell(cellAt(row, i), limits[i]) {
					widths[i] = max(widths[i], runeLen(ln))
				}
			}
		}
		return widths
	}

	naturalWidths := make([]int, numCols)
	headerLineMax := make([]int, numCols)
	for i, h := range headers {
		for _, ln := range splitLines(h) {
			headerLineMax[i] = max(headerLineMax[i], runeLen(ln))
		}
		naturalWidths[i] = headerLineMax[i]
	}
	for _, row := range rows {
		for idx := range numCols {
			for _, ln := range splitLines(cellAt(row, idx)) {
				naturalWidths[idx] = max(naturalWidths[idx], runeLen(ln))
			}
		}
	}

	colWidths := append([]int(nil), naturalWidths...)
	sumInts := func(xs []int) int {
		tot := 0
		for _, v := range xs {
			tot += v
		}
		return tot
	}

	// First wrap column 0 (SECTION) at word boundaries (<= 16 chars) if table exceeds availableWidth.
	if sumInts(colWidths) > availableWidth && colWidths[0] > 16 {
		colWidths[0] = 16
		colWidths = computeActualWidths(colWidths)
	}

	// Protect compact columns (<= 12 chars) from wrapping, iteratively shrinking the widest column.
	minWidths := make([]int, numCols)
	for i := range numCols {
		if naturalWidths[i] <= 12 {
			minWidths[i] = colWidths[i]
		} else {
			minWidths[i] = min(max(headerLineMax[i], 10), 14)
		}
	}

	findWidestAbove := func(floor func(int) int) int {
		widestIdx := -1
		for i := range numCols {
			if colWidths[i] > floor(i) && (widestIdx == -1 || colWidths[i] > colWidths[widestIdx]) {
				widestIdx = i
			}
		}
		return widestIdx
	}

	for sumInts(colWidths) > availableWidth {
		widestIdx := findWidestAbove(func(i int) int { return minWidths[i] })
		if widestIdx == -1 {
			widestIdx = findWidestAbove(func(int) int { return 4 })
			if widestIdx == -1 {
				break
			}
		}
		colWidths[widestIdx]--
		colWidths = computeActualWidths(colWidths)
	}

	actualWidths := make([]int, numCols)
	wrappedHeaders := make([][]string, numCols)
	for i := range numCols {
		wrappedHeaders[i] = WrapCell(headers[i], colWidths[i])
		for _, ln := range wrappedHeaders[i] {
			actualWidths[i] = max(actualWidths[i], runeLen(ln))
		}
	}
	wrappedRows := make([][][]string, len(rows))
	hasMultilineRows := false
	for rIdx, row := range rows {
		wrow := make([][]string, numCols)
		for i := range numCols {
			wrow[i] = WrapCell(cellAt(row, i), colWidths[i])
			if len(wrow[i]) > 1 {
				hasMultilineRows = true
			}
			for _, ln := range wrow[i] {
				actualWidths[i] = max(actualWidths[i], runeLen(ln))
			}
		}
		wrappedRows[rIdx] = wrow
	}

	formatLine := func(cells []string) string {
		var lb strings.Builder
		lb.WriteString("  ")
		for i, cell := range cells {
			if i > 0 {
				lb.WriteString(" | ")
			}
			lb.WriteString(cell)
			if pad := actualWidths[i] - runeLen(cell); pad > 0 {
				lb.WriteString(strings.Repeat(" ", pad))
			}
		}
		return strings.TrimRightFunc(lb.String(), unicode.IsSpace)
	}

	sepParts := make([]string, numCols)
	for i, w := range actualWidths {
		sepParts[i] = strings.Repeat("-", w)
	}
	sep := "  " + strings.Join(sepParts, "-+-")

	var out strings.Builder
	lineCells := make([]string, numCols)
	emitWrappedRow := func(wrow [][]string) {
		height := 0
		for _, cellLines := range wrow {
			height = max(height, len(cellLines))
		}
		for lineIdx := range height {
			for colIdx := range numCols {
				if lineIdx < len(wrow[colIdx]) {
					lineCells[colIdx] = wrow[colIdx][lineIdx]
				} else {
					lineCells[colIdx] = ""
				}
			}
			out.WriteString(formatLine(lineCells))
			out.WriteByte('\n')
		}
	}

	emitWrappedRow(wrappedHeaders)
	out.WriteString(sep)
	out.WriteByte('\n')

	for rowIdx, wrow := range wrappedRows {
		emitWrappedRow(wrow)
		if hasMultilineRows && rowIdx < len(wrappedRows)-1 {
			out.WriteString(sep)
			out.WriteByte('\n')
		}
	}
	return out.String()
}

// PrintTable writes RenderTable(headers, rows, maxWidth) to w.
func PrintTable(w io.Writer, headers []string, rows [][]string, maxWidth int) {
	if w == nil || len(rows) == 0 {
		return
	}
	_, _ = io.WriteString(w, RenderTable(headers, rows, maxWidth))
}
