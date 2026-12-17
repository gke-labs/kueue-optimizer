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
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// HistogramRow holds one formatted row of Section 3 histogram output.
type HistogramRow struct {
	Labels           string
	P50              string
	P90              string
	Max              string
	Avg              string
	Count            string
	PopulatedBuckets string
}

// HistogramDeltas holds reset-aware per-group and combined histogram deltas.
type HistogramDeltas struct {
	GroupBuckets map[string][]BucketPoint
	GroupSums    map[string]float64
	GroupCounts  map[string]float64
	AllBuckets   []BucketPoint
	AllSum       float64
	AllCount     float64
}

// ReportGauge computes P50, P90, P99, and AVG over [start, end] for Gauge series,
// over cumulative (Upper, Count) bucket pairs.
func HistogramQuantileFromBuckets(q float64, buckets []BucketPoint) float64 {
	if len(buckets) == 0 {
		return math.NaN()
	}
	sortedB := make([]BucketPoint, len(buckets))
	copy(sortedB, buckets)
	sort.Slice(sortedB, func(i, j int) bool {
		return sortedB[i].Upper < sortedB[j].Upper
	})
	total := sortedB[len(sortedB)-1].Count
	if total <= 0 {
		return math.NaN()
	}
	rank := q * total
	for i, b := range sortedB {
		if b.Count >= rank {
			if math.IsInf(b.Upper, 0) {
				if i > 0 {
					return sortedB[i-1].Upper
				}
				return math.NaN()
			}
			prevUpper := 0.0
			prevCount := 0.0
			if i > 0 {
				prevUpper = sortedB[i-1].Upper
				prevCount = sortedB[i-1].Count
			}
			bucketCount := b.Count - prevCount
			if bucketCount <= 0 {
				return b.Upper
			}
			return prevUpper + ((rank-prevCount)/bucketCount)*(b.Upper-prevUpper)
		}
	}
	return sortedB[len(sortedB)-1].Upper
}

var excludeLELabel = map[string]bool{"le": true}

type histScalarEntry struct {
	metric map[string]string
	val    float64
}

func parseHistogramBucketMap(
	items []Series,
	groupKeyFn func(map[string]string) string,
	rawGroup map[string]string,
) map[string]map[float64]float64 {
	out := make(map[string]map[float64]float64)
	for _, item := range items {
		if item.Value == nil {
			continue
		}
		leStr := item.Metric["le"]
		var leVal float64
		if leStr == "+Inf" {
			leVal = math.Inf(1)
		} else {
			parsed, err := strconv.ParseFloat(strings.TrimSpace(leStr), 64)
			if err != nil {
				continue
			}
			leVal = parsed
		}
		cnt, err := strconv.ParseFloat(strings.TrimSpace(item.Value.Value), 64)
		if err != nil || math.IsNaN(cnt) {
			continue
		}
		rawID := RawSeriesIdentity(item.Metric, excludeLELabel)
		if groupKeyFn != nil && rawGroup != nil {
			if _, exists := rawGroup[rawID]; !exists {
				rawGroup[rawID] = groupKeyFn(item.Metric)
			}
		}
		bMap := out[rawID]
		if bMap == nil {
			bMap = make(map[float64]float64)
			out[rawID] = bMap
		}
		bMap[leVal] = cnt
	}
	return out
}

func parseHistogramScalarMap(items []Series) map[string]histScalarEntry {
	out := make(map[string]histScalarEntry)
	for _, item := range items {
		if item.Value == nil {
			continue
		}
		val, err := strconv.ParseFloat(strings.TrimSpace(item.Value.Value), 64)
		if err != nil || math.IsNaN(val) {
			continue
		}
		rawID := RawSeriesIdentity(item.Metric, excludeLELabel)
		out[rawID] = histScalarEntry{metric: item.Metric, val: val}
	}
	return out
}

func histogramSeriesWasReset(
	rawID string,
	endBMap map[float64]float64,
	startBMap map[float64]float64,
	endCntByRaw map[string]histScalarEntry,
	startCntByRaw map[string]histScalarEntry,
	endSumByRaw map[string]histScalarEntry,
	startSumByRaw map[string]histScalarEntry,
) bool {
	if ec, ok := endCntByRaw[rawID]; ok {
		if sc, ok2 := startCntByRaw[rawID]; ok2 && ec.val < sc.val-1e-9 {
			return true
		}
	}
	if es, ok := endSumByRaw[rawID]; ok {
		if ss, ok2 := startSumByRaw[rawID]; ok2 && es.val < ss.val-1e-9 {
			return true
		}
	}
	if len(endBMap) > 0 && len(startBMap) > 0 {
		for leVal, endC := range endBMap {
			if startC, ok := startBMap[leVal]; ok && endC < startC-1e-9 {
				return true
			}
		}
	}
	return false
}

func appendUniqueString(dst *[]string, s string) {
	if dst == nil {
		return
	}
	if !slices.Contains(*dst, s) {
		*dst = append(*dst, s)
	}
}

// DetectHistogramResets detects histogram counter resets between start and end snapshots
// without computing quantiles, appending unique `<metricName> (<groupKey>)` descriptions to resetWarnings.
func DetectHistogramResets(
	endByName map[string][]Series,
	startByName map[string][]Series,
	metricName string,
	groupKeyFn func(map[string]string) string,
	resetWarnings *[]string,
) {
	endBuckets := endByName[metricName+"_bucket"]
	if len(endBuckets) == 0 {
		return
	}
	startBByRaw := parseHistogramBucketMap(startByName[metricName+"_bucket"], nil, nil)
	rawGroup := make(map[string]string)
	endBByRaw := parseHistogramBucketMap(endBuckets, groupKeyFn, rawGroup)

	endSumByRaw := parseHistogramScalarMap(endByName[metricName+"_sum"])
	startSumByRaw := parseHistogramScalarMap(startByName[metricName+"_sum"])
	endCntByRaw := parseHistogramScalarMap(endByName[metricName+"_count"])
	startCntByRaw := parseHistogramScalarMap(startByName[metricName+"_count"])

	for rawID, entry := range endSumByRaw {
		if _, exists := rawGroup[rawID]; !exists {
			rawGroup[rawID] = groupKeyFn(entry.metric)
		}
	}
	for rawID, entry := range endCntByRaw {
		if _, exists := rawGroup[rawID]; !exists {
			rawGroup[rawID] = groupKeyFn(entry.metric)
		}
	}

	rawIDSet := make(map[string]struct{}, len(endBByRaw)+len(endSumByRaw)+len(endCntByRaw))
	for k := range endBByRaw {
		rawIDSet[k] = struct{}{}
	}
	for k := range endSumByRaw {
		rawIDSet[k] = struct{}{}
	}
	for k := range endCntByRaw {
		rawIDSet[k] = struct{}{}
	}
	allRawIDs := make([]string, 0, len(rawIDSet))
	for k := range rawIDSet {
		allRawIDs = append(allRawIDs, k)
	}
	sort.Strings(allRawIDs)

	for _, rawID := range allRawIDs {
		if !histogramSeriesWasReset(
			rawID,
			endBByRaw[rawID],
			startBByRaw[rawID],
			endCntByRaw,
			startCntByRaw,
			endSumByRaw,
			startSumByRaw,
		) {
			continue
		}
		appendUniqueString(resetWarnings, fmt.Sprintf("%s (%s)", metricName, rawGroup[rawID]))
	}
}

func sumMonotonicSeries(seriesMaps []map[float64]float64, sortedLEs []float64) []BucketPoint {
	totals := make([]float64, len(sortedLEs))
	for _, leMap := range seriesMaps {
		runningMax := 0.0
		for i, leVal := range sortedLEs {
			if c, ok := leMap[leVal]; ok && c > runningMax {
				runningMax = c
			}
			totals[i] += runningMax
		}
	}
	out := make([]BucketPoint, len(sortedLEs))
	for i, leVal := range sortedLEs {
		out[i] = BucketPoint{Upper: leVal, Count: totals[i]}
	}
	return out
}

// ComputeHistogramDeltasByGroup computes reset-aware per-group and combined histogram deltas
// from 2-snapshot instant queries, with per-series monotonic bucket clamping.
func ComputeHistogramDeltasByGroup(
	endByName map[string][]Series,
	startByName map[string][]Series,
	metricName string,
	groupKeyFn func(map[string]string) string,
	resetWarnings *[]string,
) HistogramDeltas {
	endBuckets := endByName[metricName+"_bucket"]
	if len(endBuckets) == 0 {
		return HistogramDeltas{}
	}

	startBByRaw := parseHistogramBucketMap(startByName[metricName+"_bucket"], nil, nil)
	rawGroup := make(map[string]string)
	endBByRaw := parseHistogramBucketMap(endBuckets, groupKeyFn, rawGroup)

	endSumByRaw := parseHistogramScalarMap(endByName[metricName+"_sum"])
	startSumByRaw := parseHistogramScalarMap(startByName[metricName+"_sum"])
	endCntByRaw := parseHistogramScalarMap(endByName[metricName+"_count"])
	startCntByRaw := parseHistogramScalarMap(startByName[metricName+"_count"])

	for rawID, entry := range endSumByRaw {
		if _, exists := rawGroup[rawID]; !exists {
			rawGroup[rawID] = groupKeyFn(entry.metric)
		}
	}
	for rawID, entry := range endCntByRaw {
		if _, exists := rawGroup[rawID]; !exists {
			rawGroup[rawID] = groupKeyFn(entry.metric)
		}
	}

	rawIDSet := make(map[string]struct{}, len(endBByRaw)+len(endSumByRaw)+len(endCntByRaw))
	for k := range endBByRaw {
		rawIDSet[k] = struct{}{}
	}
	for k := range endSumByRaw {
		rawIDSet[k] = struct{}{}
	}
	for k := range endCntByRaw {
		rawIDSet[k] = struct{}{}
	}
	allRawIDs := make([]string, 0, len(rawIDSet))
	for k := range rawIDSet {
		allRawIDs = append(allRawIDs, k)
	}
	sort.Strings(allRawIDs)

	groupSeriesBuckets := make(map[string]map[string]map[float64]float64)
	groupSums := make(map[string]float64)
	groupCnts := make(map[string]float64)
	allSum := 0.0
	allCnt := 0.0

	for _, rawID := range allRawIDs {
		gkey := rawGroup[rawID]
		endBMap := endBByRaw[rawID]
		startBMap := startBByRaw[rawID]

		isReset := histogramSeriesWasReset(
			rawID,
			endBMap,
			startBMap,
			endCntByRaw,
			startCntByRaw,
			endSumByRaw,
			startSumByRaw,
		)
		if isReset && resetWarnings != nil {
			appendUniqueString(resetWarnings, fmt.Sprintf("%s (%s)", metricName, gkey))
		}

		var deltaLEMap map[float64]float64
		if len(endBMap) > 0 {
			deltaLEMap = make(map[float64]float64, len(endBMap))
			for leVal, endC := range endBMap {
				baseC := 0.0
				if !isReset {
					baseC = startBMap[leVal]
				}
				deltaLEMap[leVal] = math.Max(0.0, endC-baseC)
			}
			if groupSeriesBuckets[gkey] == nil {
				groupSeriesBuckets[gkey] = make(map[string]map[float64]float64)
			}
			groupSeriesBuckets[gkey][rawID] = deltaLEMap
		}

		if es, ok := endSumByRaw[rawID]; ok {
			startS := 0.0
			if !isReset {
				startS = startSumByRaw[rawID].val
			}
			deltaS := math.Max(0.0, es.val-startS)
			groupSums[gkey] += deltaS
			allSum += deltaS
		}

		if ec, ok := endCntByRaw[rawID]; ok {
			startC := 0.0
			if !isReset {
				startC = startCntByRaw[rawID].val
			}
			deltaC := math.Max(0.0, ec.val-startC)
			groupCnts[gkey] += deltaC
			allCnt += deltaC
		} else if len(deltaLEMap) > 0 {
			fallbackC, okInf := deltaLEMap[math.Inf(1)]
			if !okInf {
				for _, v := range deltaLEMap {
					if v > fallbackC {
						fallbackC = v
					}
				}
			}
			groupCnts[gkey] += fallbackC
			allCnt += fallbackC
		}
	}

	groupBuckets := make(map[string][]BucketPoint, len(groupSeriesBuckets))
	var allSeriesMaps []map[float64]float64
	allLESet := make(map[float64]struct{})

	for gkey, seriesDict := range groupSeriesBuckets {
		gMaps := make([]map[float64]float64, 0, len(seriesDict))
		gLESet := make(map[float64]struct{})
		for _, leMap := range seriesDict {
			gMaps = append(gMaps, leMap)
			for leVal := range leMap {
				gLESet[leVal] = struct{}{}
				allLESet[leVal] = struct{}{}
			}
		}
		if len(gLESet) > 0 {
			gLEs := make([]float64, 0, len(gLESet))
			for leVal := range gLESet {
				gLEs = append(gLEs, leVal)
			}
			sort.Float64s(gLEs)
			groupBuckets[gkey] = sumMonotonicSeries(gMaps, gLEs)
			allSeriesMaps = append(allSeriesMaps, gMaps...)
		}
	}

	var allBuckets []BucketPoint
	if len(allLESet) > 0 {
		allLEs := make([]float64, 0, len(allLESet))
		for leVal := range allLESet {
			allLEs = append(allLEs, leVal)
		}
		sort.Float64s(allLEs)
		allBuckets = sumMonotonicSeries(allSeriesMaps, allLEs)
	}

	return HistogramDeltas{
		GroupBuckets: groupBuckets,
		GroupSums:    groupSums,
		GroupCounts:  groupCnts,
		AllBuckets:   allBuckets,
		AllSum:       allSum,
		AllCount:     allCnt,
	}
}

// ReportHistogram computes P50, P90, MAX, AVG, COUNT, and differential bucket distribution for spec.
func ReportHistogram(
	endByName map[string][]Series,
	startByName map[string][]Series,
	spec MetricSpec,
	resetWarnings *[]string,
) []HistogramRow {
	deltas := ComputeHistogramDeltasByGroup(
		endByName,
		startByName,
		spec.Name,
		func(m map[string]string) string { return FormatLabels(m, excludeLELabel) },
		resetWarnings,
	)
	if len(deltas.GroupBuckets) == 0 {
		return nil
	}

	gkeys := make([]string, 0, len(deltas.GroupBuckets))
	for k := range deltas.GroupBuckets {
		gkeys = append(gkeys, k)
	}
	sort.Strings(gkeys)

	rows := make([]HistogramRow, 0, len(gkeys))
	for _, gkey := range gkeys {
		bSorted := deltas.GroupBuckets[gkey]
		if len(bSorted) == 0 {
			continue
		}
		totalCnt, hasCnt := deltas.GroupCounts[gkey]
		if !hasCnt {
			totalCnt = bSorted[len(bSorted)-1].Count
		}
		totalSum := deltas.GroupSums[gkey]
		if totalCnt <= 0 {
			continue
		}

		p50 := HistogramQuantileFromBuckets(0.50, bSorted)
		p90 := HistogramQuantileFromBuckets(0.90, bSorted)
		histMax := HistogramQuantileFromBuckets(1.00, bSorted)
		avg := totalSum / totalCnt
		if totalCnt == 1 && totalSum > 0 {
			histMax = totalSum
		} else if !math.IsNaN(avg) && histMax < avg {
			histMax = avg
		}

		var nonEmptyBins []string
		prevCum := 0.0
		for _, b := range bSorted {
			diff := int(math.RoundToEven(math.Max(0.0, b.Count-prevCum)))
			if b.Count > prevCum {
				prevCum = b.Count
			}
			if diff > 0 {
				leLabel := "+Inf"
				if !math.IsInf(b.Upper, 0) {
					leLabel = fmt.Sprintf("%gs", b.Upper)
				}
				nonEmptyBins = append(nonEmptyBins, fmt.Sprintf("<=%s:%d", leLabel, diff))
			}
		}
		bucketSummary := "none"
		if len(nonEmptyBins) > 0 {
			var lines []string
			for i := 0; i < len(nonEmptyBins); i += 2 {
				endIdx := i + 2
				if endIdx > len(nonEmptyBins) {
					endIdx = len(nonEmptyBins)
				}
				lines = append(lines, strings.Join(nonEmptyBins[i:endIdx], ", "))
			}
			bucketSummary = strings.Join(lines, "\n")
		}

		rows = append(rows, HistogramRow{
			Labels:           gkey,
			P50:              schema.FormatNum(p50, "s", false),
			P90:              schema.FormatNum(p90, "s", false),
			Max:              schema.FormatNum(histMax, "s", false),
			Avg:              schema.FormatNum(avg, "s", false),
			Count:            strconv.Itoa(int(math.RoundToEven(totalCnt))),
			PopulatedBuckets: bucketSummary,
		})
	}
	return rows
}

// ReportAggregatedWaitTimeByPriority computes P50, P90, P99, AVG, and ADMISSIONS aggregated
// across all ClusterQueues per workload priority class (Section 5.2).
// When metricName is empty or "kueue_admission_wait_time_seconds" and its `_bucket` series are
// absent, automatically falls back to "kueue_quota_reserved_wait_time_seconds".
func ReportAggregatedWaitTimeByPriority(
	endByName map[string][]Series,
	startByName map[string][]Series,
	metricName string,
	resetWarnings *[]string,
) [][]string {
	if metricName == "" {
		metricName = "kueue_admission_wait_time_seconds"
	}
	if len(endByName[metricName+"_bucket"]) == 0 && metricName == "kueue_admission_wait_time_seconds" {
		alt := "kueue_quota_reserved_wait_time_seconds"
		if len(endByName[alt+"_bucket"]) > 0 {
			return ReportAggregatedWaitTimeByPriority(endByName, startByName, alt, resetWarnings)
		}
		return [][]string{}
	}

	deltas := ComputeHistogramDeltasByGroup(
		endByName,
		startByName,
		metricName,
		func(m map[string]string) string {
			if pc := strings.TrimSpace(m["priority_class"]); pc != "" {
				return pc
			}
			return "<none>"
		},
		resetWarnings,
	)
	if len(deltas.GroupBuckets) == 0 {
		return [][]string{}
	}

	prios := make([]string, 0, len(deltas.GroupBuckets))
	for p := range deltas.GroupBuckets {
		prios = append(prios, p)
	}
	sort.Slice(prios, func(i, j int) bool {
		return ComparePriorityClass(prios[i], prios[j]) < 0
	})

	rows := make([][]string, 0, len(prios)+1)
	for _, prio := range prios {
		bSorted := deltas.GroupBuckets[prio]
		if len(bSorted) == 0 {
			continue
		}
		totalCnt, hasCnt := deltas.GroupCounts[prio]
		if !hasCnt {
			totalCnt = bSorted[len(bSorted)-1].Count
		}
		totalSum := deltas.GroupSums[prio]
		if totalCnt <= 0 {
			continue
		}
		p50 := HistogramQuantileFromBuckets(0.50, bSorted)
		p90 := HistogramQuantileFromBuckets(0.90, bSorted)
		p99 := HistogramQuantileFromBuckets(0.99, bSorted)
		avg := totalSum / totalCnt
		rows = append(rows, []string{
			prio,
			schema.FormatNum(p50, "s", false),
			schema.FormatNum(p90, "s", false),
			schema.FormatNum(p99, "s", false),
			schema.FormatNum(avg, "s", false),
			strconv.Itoa(int(math.RoundToEven(totalCnt))),
		})
	}

	if len(rows) > 1 && len(deltas.AllBuckets) > 0 {
		totalCnt := deltas.AllCount
		if totalCnt <= 0 {
			totalCnt = deltas.AllBuckets[len(deltas.AllBuckets)-1].Count
		}
		if totalCnt > 0 {
			p50 := HistogramQuantileFromBuckets(0.50, deltas.AllBuckets)
			p90 := HistogramQuantileFromBuckets(0.90, deltas.AllBuckets)
			p99 := HistogramQuantileFromBuckets(0.99, deltas.AllBuckets)
			avg := deltas.AllSum / totalCnt
			rows = append(rows, []string{
				"ALL (Across All Priorities)",
				schema.FormatNum(p50, "s", false),
				schema.FormatNum(p90, "s", false),
				schema.FormatNum(p99, "s", false),
				schema.FormatNum(avg, "s", false),
				strconv.Itoa(int(math.RoundToEven(totalCnt))),
			})
		}
	}

	return rows
}
