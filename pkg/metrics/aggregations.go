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
	"math"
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
		for _, v := range valsByTS {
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

	sort.Slice(rows, func(i, j int) bool {
		return rows[i].Labels < rows[j].Labels
	})
	return rows
}

// ReportCounter computes P50, P90, P99, and AVG of the sliding-window counter increase
// plus TOTAL_INC across [start, end], merging restarted controller pods sharing normalized labels.
func ReportCounter(
	seriesList []Series,
	start, end, step, windowSec float64,
) []CounterRow {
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

	groupIncreases := make(map[string][]float64)
	groupTotals := make(map[string]float64)

	for _, s := range seriesList {
		pts := BuildMonotonicCounterPoints(s.Values)
		if len(pts) == 0 {
			continue
		}
		// Skip stale pre-run series with no samples at or after start.
		if pts[len(pts)-1].Timestamp < start-1e-9 {
			continue
		}
		lblStr := FormatLabels(s.Metric, nil)
		increases := groupIncreases[lblStr]
		if increases == nil {
			increases = make([]float64, len(evalTimes))
			groupIncreases[lblStr] = increases
		}

		startIdx := sort.Search(len(pts), func(i int) bool {
			return pts[i].Timestamp > start-1e-9
		}) - 1
		baselineAtStart := 0.0
		if startIdx >= 0 {
			baselineAtStart = pts[startIdx].Value
		}

		nPts := len(pts)
		curIdx := -1
		prevIdx := -1
		for idxT, t := range evalTimes {
			for curIdx+1 < nPts && pts[curIdx+1].Timestamp <= t+1e-9 {
				curIdx++
			}
			curVal := baselineAtStart
			if curIdx >= 0 {
				curVal = pts[curIdx].Value
			}
			prevT := t - windowSec
			prevVal := baselineAtStart
			if prevT >= start-1e-9 {
				for prevIdx+1 < nPts && pts[prevIdx+1].Timestamp <= prevT+1e-9 {
					prevIdx++
				}
				if prevIdx >= 0 {
					prevVal = pts[prevIdx].Value
				}
			}
			if diff := curVal - prevVal; diff > 0 {
				increases[idxT] += diff
			}
		}

		if totalInc := pts[nPts-1].Value - baselineAtStart; totalInc > 0 {
			groupTotals[lblStr] += totalInc
		}
	}

	keys := make([]string, 0, len(groupIncreases))
	for k := range groupIncreases {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	rows := make([]CounterRow, 0, len(keys))
	for _, lblStr := range keys {
		p50, p90, p99, avg, ok := schema.SummarizeSamples(groupIncreases[lblStr])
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

// HistogramQuantileFromBuckets implements standard Prometheus histogram_quantile
