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
	"math"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// DurationBin defines a half-open [Low, High) duration histogram bucket in seconds.
type DurationBin struct {
	Label string
	Low   float64
	High  float64
}

// DurationBins defines the standard 10 execution-duration buckets rendered in README Section 7.3.
var DurationBins = []DurationBin{
	{Label: "< 1m   (0-60s)", Low: 0.0, High: 60.0},
	{Label: "1-5m   (60-300s)", Low: 60.0, High: 300.0},
	{Label: "5-10m  (300-600s)", Low: 300.0, High: 600.0},
	{Label: "10-15m (600-900s)", Low: 600.0, High: 900.0},
	{Label: "15-20m (900-1200s)", Low: 900.0, High: 1200.0},
	{Label: "20-30m (1200-1800s)", Low: 1200.0, High: 1800.0},
	{Label: "30-45m (1800-2700s)", Low: 1800.0, High: 2700.0},
	{Label: "45-60m (2700-3600s)", Low: 2700.0, High: 3600.0},
	{Label: "1-2h   (3600-7200s)", Low: 3600.0, High: 7200.0},
	{Label: ">= 2h  (7200s+)", Low: 7200.0, High: math.Inf(1)},
}

func formatBarRow(label string, count, total, peak, maxBarWidth int) string {
	pct := 0.0
	if total > 0 {
		pct = 100.0 * float64(count) / float64(total)
	}
	barLen := 0
	if peak > 0 && count > 0 {
		barLen = int(math.RoundToEven((float64(count) / float64(peak)) * float64(maxBarWidth)))
	}
	if count > 0 && barLen == 0 {
		barLen = 1
	}
	bar := strings.Repeat("█", barLen)
	countStr := formatCommaInt(int64(count))
	return fmt.Sprintf("  %s | %5s (%5.1f%%) | %s", label, countStr, pct, bar)
}

// RenderDurationHistogram renders a self-contained ASCII bar histogram of execution durations
// with summary quantiles. Passing nil bins uses DurationBins; maxBarWidth <= 0 defaults to 32.
func RenderDurationHistogram(title string, durations []float64, bins []DurationBin, maxBarWidth int) string {
	if len(bins) == 0 {
		bins = DurationBins
	}
	if maxBarWidth <= 0 {
		maxBarWidth = 32
	}
	if len(durations) == 0 {
		return fmt.Sprintf("=== %s (count=0) ===\n  (no workloads)", title)
	}

	st := schema.CalcSummaryStats(durations)
	n := int(st.Count)
	binCounts := make([]int, len(bins))
	for _, d := range durations {
		placed := false
		for i, b := range bins {
			if (b.Low <= d && d < b.High) || (i == len(bins)-1 && d >= b.Low) {
				binCounts[i]++
				placed = true
				break
			}
		}
		if !placed {
			binCounts[0]++
		}
	}

	peak := 1
	if len(binCounts) > 0 {
		peak = binCounts[0]
		for _, c := range binCounts[1:] {
			if c > peak {
				peak = c
			}
		}
	}

	header := fmt.Sprintf(
		"=== %s | count=%s | min=%.0fs, p50=%.0fs (%.1fm), avg=%.1fs (%.1fm), p90=%.0fs (%.1fm), p99=%.0fs (%.1fm), max=%.0fs ===",
		title,
		formatCommaInt(int64(n)),
		st.Min,
		st.P50, st.P50/60.0,
		st.Avg, st.Avg/60.0,
		st.P90, st.P90/60.0,
		st.P99, st.P99/60.0,
		st.Max,
	)

	lastNonZero := 0
	for i, c := range binCounts {
		if c > 0 {
			lastNonZero = i
		}
	}
	minVisible := len(bins)
	if minVisible > 6 {
		minVisible = 6
	}
	visibleEnd := lastNonZero + 1
	if visibleEnd < minVisible {
		visibleEnd = minVisible
	}

	lines := make([]string, 0, 1+visibleEnd)
	lines = append(lines, header)
	for i := 0; i < visibleEnd; i++ {
		lines = append(lines, formatBarRow(fmt.Sprintf("%-20s", bins[i].Label), binCounts[i], n, peak, maxBarWidth))
	}
	return strings.Join(lines, "\n")
}

// RenderTimelineArrivalHistogram renders an ASCII arrival histogram across numBuckets equal time windows.
// Passing numBuckets <= 0 defaults to 12; maxBarWidth <= 0 defaults to 32.
func RenderTimelineArrivalHistogram(arrivalsOffsetSec []float64, testDurationSec float64, numBuckets, maxBarWidth int) string {
	if numBuckets <= 0 {
		numBuckets = 12
	}
	if maxBarWidth <= 0 {
		maxBarWidth = 32
	}
	if len(arrivalsOffsetSec) == 0 {
		return "  (no unadmitted workload arrivals)"
	}
	if testDurationSec <= 0 {
		return fmt.Sprintf("  All %s unadmitted workloads arrive simultaneously at t = 0.0s.", formatCommaInt(int64(len(arrivalsOffsetSec))))
	}

	bucketWidth := testDurationSec / float64(numBuckets)
	counts := make([]int, numBuckets)
	for _, off := range arrivalsOffsetSec {
		b := 0
		if bucketWidth > 0 {
			b = int(off / bucketWidth)
		}
		if b < 0 {
			b = 0
		}
		if b >= numBuckets {
			b = numBuckets - 1
		}
		counts[b]++
	}

	n := len(arrivalsOffsetSec)
	peak := 1
	if len(counts) > 0 {
		peak = counts[0]
		for _, c := range counts[1:] {
			if c > peak {
				peak = c
			}
		}
	}

	lines := make([]string, 0, 1+numBuckets)
	lines = append(lines, fmt.Sprintf(
		"=== Unadmitted Workload Arrival Distribution Across %d Equal Time Windows (total=%s, span=%s) ===",
		numBuckets,
		formatCommaInt(int64(n)),
		schema.FormatDurationHuman(testDurationSec),
	))
	for b := 0; b < numBuckets; b++ {
		lo := float64(b) * bucketWidth
		hi := float64(b+1) * bucketWidth
		var lbl string
		if testDurationSec >= 3600 {
			lbl = fmt.Sprintf("%5.2fh - %5.2fh", lo/3600.0, hi/3600.0)
		} else {
			lbl = fmt.Sprintf("%6.1fs - %6.1fs", lo, hi)
		}
		lines = append(lines, formatBarRow("["+lbl+"]", counts[b], n, peak, maxBarWidth))
	}
	return strings.Join(lines, "\n")
}
