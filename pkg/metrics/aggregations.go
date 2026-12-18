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
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// staticGaugeMetrics are configuration/status gauges whose absence before the first scrape does not mean 0.
var staticGaugeMetrics = map[string]bool{
	"kueue_build_info":                    true,
	"kueue_cluster_queue_info":            true,
	"kueue_cohort_info":                   true,
	"kueue_cluster_queue_status":          true,
	"kueue_local_queue_status":            true,
	"multikueue_cluster_status":           true,
	"kueue_cluster_queue_nominal_quota":   true,
	"kueue_cluster_queue_borrowing_limit": true,
	"kueue_cluster_queue_lending_limit":   true,
	"kueue_cohort_subtree_quota":          true,
}

// GaugeRow holds one formatted row of Section 1 gauge output (LABELS, P50, P90, P99, AVG).
type GaugeRow struct {
	Labels string
	P50    string
	P90    string
	P99    string
	Avg    string
}

// CounterRow holds one formatted row of Section 2 counter output.
type CounterRow struct {
	Labels   string
	P50      string
	P90      string
	P99      string
	Avg      string
	TotalInc string
}

// ReportGauge computes P50, P90, P99, and AVG over [start, end] for Gauge series,
// merging restarted pods/HA replicas by timestamp (`max`) and zero-filling deleted-at-0 non-static gauges.
func ReportGauge(
	seriesList []Series,
	start float64,
	end *float64,
	step float64,
	metricName string,
	observedTimestamps map[float64]struct{},
) []GaugeRow {
	anchorTS := make(map[float64]struct{})
	for ts := range observedTimestamps {
		if ts >= start-1e-9 && (end == nil || ts <= *end+1e-9) {
			anchorTS[ts] = struct{}{}
		}
	}

	type mergedEntry struct {
		metricName string
		isBytes    bool
		inWindow   map[float64]float64
		fallback   map[float64]float64
	}
	merged := make(map[string]*mergedEntry)

	for _, s := range seriesList {
		lblStr := FormatLabels(s.Metric, nil)
		effName := strings.TrimSpace(s.Metric["__name__"])
		if effName == "" {
			effName = strings.TrimSpace(metricName)
		}
		resLabel := strings.TrimSpace(s.Metric["resource"])
		isBytes := resLabel == "memory" || resLabel == "ephemeral-storage"

		entry := merged[lblStr]
		if entry == nil {
			entry = &mergedEntry{
				metricName: effName,
				isBytes:    isBytes,
				inWindow:   make(map[float64]float64),
				fallback:   make(map[float64]float64),
			}
			merged[lblStr] = entry
		} else {
			if entry.metricName == "" && effName != "" {
				entry.metricName = effName
			}
			entry.isBytes = entry.isBytes || isBytes
		}

		for _, sp := range s.Values {
			tsVal := sp.Timestamp
			if math.IsNaN(tsVal) || math.IsInf(tsVal, 0) || tsVal < start-1e-9 {
				continue
			}
			vVal, err := strconv.ParseFloat(strings.TrimSpace(sp.Value), 64)
			if err != nil || math.IsNaN(vVal) {
				continue
			}
			if prev, ok := entry.fallback[tsVal]; !ok || vVal > prev {
				entry.fallback[tsVal] = vVal
			}
			if end == nil || tsVal <= *end+1e-9 {
				if prev, ok := entry.inWindow[tsVal]; !ok || vVal > prev {
					entry.inWindow[tsVal] = vVal
				}
			}
		}
	}

	rows := make([]GaugeRow, 0, len(merged))
	for lblStr, entry := range merged {
		var valsByTS map[float64]float64
		usedFallback := false
		if len(entry.inWindow) > 0 {
			valsByTS = entry.inWindow
		} else if len(entry.fallback) > 0 {
			valsByTS = entry.fallback
			usedFallback = true
		} else {
			continue
		}

		rawVals := make([]float64, 0, len(valsByTS))
		allInf := true
		allPosInf := true
		allNegInf := true
		for _, ts := range slices.Sorted(maps.Keys(valsByTS)) {
			v := valsByTS[ts]
			rawVals = append(rawVals, v)
			if !math.IsInf(v, 0) {
				allInf = false
				allPosInf = false
				allNegInf = false
			} else if v > 0 {
				allNegInf = false
			} else {
				allPosInf = false
			}
		}
		if allInf {
			infLbl := "n/a"
			if allPosInf {
				infLbl = "+Inf"
			} else if allNegInf {
				infLbl = "-Inf"
			}
			rows = append(rows, GaugeRow{
				Labels: lblStr,
				P50:    infLbl,
				P90:    infLbl,
				P99:    infLbl,
				Avg:    infLbl,
			})
			continue
		}

		if !usedFallback && !staticGaugeMetrics[entry.metricName] {
			missing := 0
			if len(anchorTS) > 0 {
				for ts := range anchorTS {
					if _, exists := valsByTS[ts]; !exists {
						missing++
					}
				}
			} else if end != nil && *end > start && step > 0 {
				expectedSteps := int(math.Floor((*end-start)/step+1e-9)) + 1
				if expectedSteps < len(rawVals) {
					expectedSteps = len(rawVals)
				}
				missing = expectedSteps - len(rawVals)
			}
			for i := 0; i < missing; i++ {
				rawVals = append(rawVals, 0.0)
			}
		}

		p50, p90, p99, avg, ok := schema.SummarizeSamples(rawVals)
		if !ok {
			continue
		}
		rows = append(rows, GaugeRow{
			Labels: lblStr,
			P50:    schema.FormatNum(p50, "", entry.isBytes),
			P90:    schema.FormatNum(p90, "", entry.isBytes),
			P99:    schema.FormatNum(p99, "", entry.isBytes),
			Avg:    schema.FormatNum(avg, "", entry.isBytes),
		})
	}

	slices.SortFunc(rows, func(a, b GaugeRow) int {
		return strings.Compare(a.Labels, b.Labels)
	})
	return rows
}

// ReportCounter computes P50, P90, P99, and AVG of the sliding-window counter increase
// plus TOTAL_INC across [start, end], merging restarted controller pods sharing normalized labels.
func ReportCounter(
	seriesList []Series,
	start, end, step, windowSec float64,
) []CounterRow {
	return ReportCounterWithQueryEnd(seriesList, start, end, end, step, windowSec)
}

// ReportCounterWithQueryEnd evaluates sliding-window counter percentiles across [start, end]
// while integrating TOTAL_INC up to counterEnd = max(end, queryEnd) so the final Prometheus
// scrape waited for after end (and merged via MergeInstantCounterSamples) is not truncated.
func ReportCounterWithQueryEnd(
	seriesList []Series,
	start, end, queryEnd, step, windowSec float64,
) []CounterRow {
	if !isFiniteFloat(start) || !isFiniteFloat(end) {
		return nil
	}
	counterEnd := end
	if isFiniteFloat(queryEnd) && queryEnd > counterEnd {
		counterEnd = queryEnd
	}
	effStep := step
	if math.IsNaN(effStep) || math.IsInf(effStep, 0) || effStep <= 0 {
		effStep = 1.0
	}
	if windowSec <= 0 {
		windowSec = 30.0
	}
	span := math.Max(0.0, end-start)
	numSteps := int(math.Floor((span+1e-9)/effStep)) + 1
	if numSteps < 1 {
		numSteps = 1
	}
	evalTimes := make([]float64, numSteps)
	for i := 0; i < numSteps; i++ {
		evalTimes[i] = start + float64(i)*effStep
	}
	if evalTimes[len(evalTimes)-1] < end-1e-6 {
		evalTimes = append(evalTimes, end)
	}
	// Exclude truncated ramp-up prefix timestamps (t < start + windowSec) whenever the
	// evaluation window is at least windowSec long so rolling-window percentiles are not biased low.
	if span >= windowSec-1e-9 {
		cutoff := start + windowSec - 1e-9
		fullWinTimes := make([]float64, 0, len(evalTimes))
		for _, t := range evalTimes {
			if t >= cutoff {
				fullWinTimes = append(fullWinTimes, t)
			}
		}
		if len(fullWinTimes) > 0 {
			evalTimes = fullWinTimes
		}
	}
	// Only consider an extra trailing flush slot at t=counterEnd when counterEnd extends past
	// end by strictly less than windowSec (so [counterEnd-windowSec, counterEnd] still overlaps
	// [start, end]) AND a label group actually observed a post-end counter increment in (end, counterEnd].
	// Avoiding unconditional trailing zero slots prevents a 30s run (span==windowSec) with no
	// post-end increments from diluting [1.0] into [1.0, 0.0] (halving P50/AVG).
	allowFlushSlot := counterEnd > end+1e-6 &&
		(counterEnd-end) < windowSec-1e-9 &&
		(len(evalTimes) == 0 || evalTimes[len(evalTimes)-1] < counterEnd-1e-6)

	groupIncreases := make(map[string][]float64)
	groupFlushInc := make(map[string]float64)
	groupHasPostEndInc := make(map[string]bool)
	groupTotals := make(map[string]float64)

	for _, s := range seriesList {
		pts := BuildMonotonicCounterPoints(s.Values)
		if len(pts) == 0 {
			continue
		}
		// Bound counter integration to [start, counterEnd] so post-query events (t > counterEnd)
		// and stale pre-run series (t < start) are excluded while preserving the final scrape at queryEnd.
		endIdx := sort.Search(len(pts), func(i int) bool {
			return pts[i].Timestamp > counterEnd+1e-9
		}) - 1
		if endIdx < 0 || pts[endIdx].Timestamp < start-1e-9 {
			continue
		}
		boundedPts := pts[:endIdx+1]
		lblStr := FormatLabels(s.Metric, nil)
		increases := groupIncreases[lblStr]
		if increases == nil {
			increases = make([]float64, len(evalTimes))
			groupIncreases[lblStr] = increases
		}

		baselineAtStart := counterBaselineAtStart(boundedPts, start)

		nPts := len(boundedPts)
		curIdx := -1
		prevIdx := -1
		for idxT, t := range evalTimes {
			for curIdx+1 < nPts && boundedPts[curIdx+1].Timestamp <= t+1e-9 {
				curIdx++
			}
			curVal := baselineAtStart
			if curIdx >= 0 {
				curVal = boundedPts[curIdx].Value
			}
			prevT := t - windowSec
			prevVal := baselineAtStart
			if prevT >= start-1e-9 {
				for prevIdx+1 < nPts && boundedPts[prevIdx+1].Timestamp <= prevT+1e-9 {
					prevIdx++
				}
				if prevIdx >= 0 {
					prevVal = boundedPts[prevIdx].Value
				}
			}
			if diff := curVal - prevVal; diff > 0 {
				increases[idxT] += diff
			}
		}

		if allowFlushSlot {
			endPtIdx := curIdx
			for endPtIdx+1 < nPts && boundedPts[endPtIdx+1].Timestamp <= end+1e-9 {
				endPtIdx++
			}
			valAtEnd := baselineAtStart
			if endPtIdx >= 0 {
				valAtEnd = boundedPts[endPtIdx].Value
			}
			if boundedPts[nPts-1].Value > valAtEnd+1e-9 {
				groupHasPostEndInc[lblStr] = true
			}
			flushCurVal := boundedPts[nPts-1].Value
			flushPrevT := counterEnd - windowSec
			flushPrevVal := baselineAtStart
			if flushPrevT >= start-1e-9 {
				fPrevIdx := prevIdx
				for fPrevIdx+1 < nPts && boundedPts[fPrevIdx+1].Timestamp <= flushPrevT+1e-9 {
					fPrevIdx++
				}
				if fPrevIdx >= 0 {
					flushPrevVal = boundedPts[fPrevIdx].Value
				}
			}
			if diff := flushCurVal - flushPrevVal; diff > 0 {
				groupFlushInc[lblStr] += diff
			}
		}

		if totalInc := boundedPts[nPts-1].Value - baselineAtStart; totalInc > 0 {
			groupTotals[lblStr] += totalInc
		}
	}

	keys := slices.Sorted(maps.Keys(groupIncreases))

	rows := make([]CounterRow, 0, len(keys))
	for _, lblStr := range keys {
		samples := groupIncreases[lblStr]
		if allowFlushSlot && groupHasPostEndInc[lblStr] {
			samples = append(append([]float64(nil), samples...), groupFlushInc[lblStr])
		}
		p50, p90, p99, avg, ok := schema.SummarizeSamples(samples)
		if !ok {
			continue
		}
		rows = append(rows, CounterRow{
			Labels:   lblStr,
			P50:      schema.FormatNum(p50, "", false),
			P90:      schema.FormatNum(p90, "", false),
			P99:      schema.FormatNum(p99, "", false),
			Avg:      schema.FormatNum(avg, "", false),
			TotalInc: schema.FormatNum(groupTotals[lblStr], "", false),
		})
	}
	return rows
}
