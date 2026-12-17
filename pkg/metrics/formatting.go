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
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxTerminalWidth is the maximum rendered terminal table width in columns.
const MaxTerminalWidth = 120

var wrapTokenRe = regexp.MustCompile(`[^_=\-/:]+[_=\-/:]*`)

// FormatHistogramResetWarning formats a concise multi-series counter-reset warning line
// for 2-snapshot histogram queries.
func FormatHistogramResetWarning(warnings []string, subject string) string {
	if subject == "" {
		subject = "histogram series"
	}
	limit := len(warnings)
	if limit > 3 {
		limit = 3
	}
	preview := strings.Join(warnings[:limit], ", ")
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
		end := i + width
		if end > len(runes) {
			end = len(runes)
		}
		out = append(out, string(runes[i:end]))
	}
	return out
}

func wrapSingleLine(line string, width int) []string {
	if runeLen(line) <= width || width <= 0 {
		return []string{line}
	}

	// 1. Prefer wrapping comma-separated lists (e.g. labels or buckets "<=1s:5, <=10s:2").
	if strings.Contains(line, ", ") {
		rawParts := strings.Split(line, ", ")
		parts := make([]string, len(rawParts))
		for i, p := range rawParts {
			if i < len(rawParts)-1 {
				parts[i] = p + ","
			} else {
				parts[i] = p
			}
		}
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

	// 2. Next prefer wrapping on spaces (e.g. SECTION names like "ClusterQueue Resources (Optional)").
	if strings.Contains(line, " ") {
		words := strings.Split(line, " ")
		var lines []string
		cur := ""
		for _, word := range words {
			candidate := word
			if cur != "" {
				candidate = cur + " " + word
			}
			if runeLen(candidate) <= width {
				cur = candidate
			} else {
				if cur != "" {
					lines = append(lines, wrapSingleLine(cur, width)...)
				}
				if runeLen(word) <= width {
					cur = word
				} else {
					lines = append(lines, wrapSingleLine(word, width)...)
					cur = ""
				}
			}
		}
		if cur != "" {
			lines = append(lines, wrapSingleLine(cur, width)...)
		}
		return lines
	}

	// 3. Next wrap on identifier/label delimiters (_, =, -, /, :) so metric names
	//    and key=value pairs break cleanly at token boundaries (e.g. "checks_wait_").
	tokens := wrapTokenRe.FindAllString(line, -1)
	if len(tokens) > 1 {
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
	availableWidth := maxWidth - borderOverhead
	if minAvail := numCols * 4; availableWidth < minAvail {
		availableWidth = minAvail
	}

	cellAt := func(row []string, idx int) string {
		if idx < len(row) {
			return row[idx]
		}
		return ""
	}

	computeActualWidths := func(limits []int) []int {
		widths := make([]int, numCols)
		for i := 0; i < numCols; i++ {
			for _, ln := range WrapCell(headers[i], limits[i]) {
				if rl := runeLen(ln); rl > widths[i] {
					widths[i] = rl
				}
			}
		}
		for _, row := range rows {
			for i := 0; i < numCols; i++ {
				for _, ln := range WrapCell(cellAt(row, i), limits[i]) {
					if rl := runeLen(ln); rl > widths[i] {
						widths[i] = rl
					}
				}
			}
		}
		return widths
	}

	naturalWidths := make([]int, numCols)
	headerLineMax := make([]int, numCols)
	for i, h := range headers {
		for _, ln := range splitLines(h) {
			if rl := runeLen(ln); rl > headerLineMax[i] {
				headerLineMax[i] = rl
			}
		}
		naturalWidths[i] = headerLineMax[i]
	}
	for _, row := range rows {
		for idx := 0; idx < numCols; idx++ {
			for _, ln := range splitLines(cellAt(row, idx)) {
				if rl := runeLen(ln); rl > naturalWidths[idx] {
					naturalWidths[idx] = rl
				}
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
	for i := 0; i < numCols; i++ {
		if naturalWidths[i] <= 12 {
			minWidths[i] = colWidths[i]
		} else {
			mw := headerLineMax[i]
			if mw > 14 {
				mw = 14
			}
			if mw < 10 {
				mw = 10
			}
			minWidths[i] = mw
		}
	}

	for sumInts(colWidths) > availableWidth {
		widestIdx := -1
		for i := 0; i < numCols; i++ {
			if colWidths[i] > minWidths[i] {
				if widestIdx == -1 || colWidths[i] > colWidths[widestIdx] {
					widestIdx = i
				}
			}
		}
		if widestIdx == -1 {
			for i := 0; i < numCols; i++ {
				if colWidths[i] > 4 {
					if widestIdx == -1 || colWidths[i] > colWidths[widestIdx] {
						widestIdx = i
					}
				}
			}
			if widestIdx == -1 {
				break
			}
		}
		colWidths[widestIdx]--
		colWidths = computeActualWidths(colWidths)
	}

	wrappedHeaders := make([][]string, numCols)
	for i := 0; i < numCols; i++ {
		wrappedHeaders[i] = WrapCell(headers[i], colWidths[i])
	}
	wrappedRows := make([][][]string, len(rows))
	hasMultilineRows := false
	for rIdx, row := range rows {
		wrow := make([][]string, numCols)
		for i := 0; i < numCols; i++ {
			wrow[i] = WrapCell(cellAt(row, i), colWidths[i])
			if len(wrow[i]) > 1 {
				hasMultilineRows = true
			}
		}
		wrappedRows[rIdx] = wrow
	}
	actualWidths := computeActualWidths(colWidths)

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
	headerHeight := 0
	for _, cellLines := range wrappedHeaders {
		if len(cellLines) > headerHeight {
			headerHeight = len(cellLines)
		}
	}
	for lineIdx := 0; lineIdx < headerHeight; lineIdx++ {
		lineCells := make([]string, numCols)
		for colIdx := 0; colIdx < numCols; colIdx++ {
			if lineIdx < len(wrappedHeaders[colIdx]) {
				lineCells[colIdx] = wrappedHeaders[colIdx][lineIdx]
			}
		}
		out.WriteString(formatLine(lineCells))
		out.WriteByte('\n')
	}
	out.WriteString(sep)
	out.WriteByte('\n')

	for rowIdx, wrow := range wrappedRows {
		rowHeight := 0
		for _, cellLines := range wrow {
			if len(cellLines) > rowHeight {
				rowHeight = len(cellLines)
			}
		}
		for lineIdx := 0; lineIdx < rowHeight; lineIdx++ {
			lineCells := make([]string, numCols)
			for colIdx := 0; colIdx < numCols; colIdx++ {
				if lineIdx < len(wrow[colIdx]) {
					lineCells[colIdx] = wrow[colIdx][lineIdx]
				}
			}
			out.WriteString(formatLine(lineCells))
			out.WriteByte('\n')
		}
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
