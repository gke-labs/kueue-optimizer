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
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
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

// HistogramQuantileFromBuckets implements standard Prometheus histogram_quantile
// over cumulative (Upper, Count) bucket pairs.
func HistogramQuantileFromBuckets(q float64, buckets []BucketPoint) float64 {
	if len(buckets) == 0 {
		return math.NaN()
	}
	sortedB := slices.Clone(buckets)
	slices.SortFunc(sortedB, func(a, b BucketPoint) int {
		return cmp.Compare(a.Upper, b.Upper)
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

func priorityClassGroupKey(m map[string]string) string {
	if pc := strings.TrimSpace(m["priority_class"]); pc != "" {
		return pc
	}
	return "<none>"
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

type parsedHistogramSeries struct {
	endBByRaw     map[string]map[float64]float64
	startBByRaw   map[string]map[float64]float64
	endSumByRaw   map[string]histScalarEntry
	startSumByRaw map[string]histScalarEntry
	endCntByRaw   map[string]histScalarEntry
	startCntByRaw map[string]histScalarEntry
	rawGroup      map[string]string
	allRawIDs     []string
}

func parseHistogramSeries(
	endByName map[string][]Series,
	startByName map[string][]Series,
	metricName string,
	groupKeyFn func(map[string]string) string,
) (*parsedHistogramSeries, bool) {
	endBuckets := endByName[metricName+"_bucket"]
	if len(endBuckets) == 0 {
		return nil, false
	}
	rawGroup := make(map[string]string)
	p := &parsedHistogramSeries{
		startBByRaw:   parseHistogramBucketMap(startByName[metricName+"_bucket"], nil, nil),
		endBByRaw:     parseHistogramBucketMap(endBuckets, groupKeyFn, rawGroup),
		endSumByRaw:   parseHistogramScalarMap(endByName[metricName+"_sum"]),
		startSumByRaw: parseHistogramScalarMap(startByName[metricName+"_sum"]),
		endCntByRaw:   parseHistogramScalarMap(endByName[metricName+"_count"]),
		startCntByRaw: parseHistogramScalarMap(startByName[metricName+"_count"]),
		rawGroup:      rawGroup,
	}
	for _, m := range []map[string]histScalarEntry{p.endSumByRaw, p.endCntByRaw} {
		for rawID, entry := range m {
			if _, exists := rawGroup[rawID]; !exists {
				rawGroup[rawID] = groupKeyFn(entry.metric)
			}
		}
	}
	rawIDSet := make(map[string]struct{}, len(p.endBByRaw)+len(p.endSumByRaw)+len(p.endCntByRaw))
	for k := range p.endBByRaw {
		rawIDSet[k] = struct{}{}
	}
	for k := range p.endSumByRaw {
		rawIDSet[k] = struct{}{}
	}
	for k := range p.endCntByRaw {
		rawIDSet[k] = struct{}{}
	}
	p.allRawIDs = slices.Sorted(maps.Keys(rawIDSet))
	return p, true
}

func (p *parsedHistogramSeries) isReset(rawID string) bool {
	if ec, ok := p.endCntByRaw[rawID]; ok {
		if sc, ok2 := p.startCntByRaw[rawID]; ok2 && ec.val < sc.val-1e-9 {
			return true
		}
	}
	if es, ok := p.endSumByRaw[rawID]; ok {
		if ss, ok2 := p.startSumByRaw[rawID]; ok2 && es.val < ss.val-1e-9 {
			return true
		}
	}
	endBMap := p.endBByRaw[rawID]
	startBMap := p.startBByRaw[rawID]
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
	p, ok := parseHistogramSeries(endByName, startByName, metricName, groupKeyFn)
	if !ok {
		return
	}
	for _, rawID := range p.allRawIDs {
		if p.isReset(rawID) {
			appendUniqueString(resetWarnings, fmt.Sprintf("%s (%s)", metricName, p.rawGroup[rawID]))
		}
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
	p, ok := parseHistogramSeries(endByName, startByName, metricName, groupKeyFn)
	if !ok {
		return HistogramDeltas{}
	}

	groupSeriesBuckets := make(map[string]map[string]map[float64]float64)
	groupSums := make(map[string]float64)
	groupCnts := make(map[string]float64)
	allSum := 0.0
	allCnt := 0.0

	for _, rawID := range p.allRawIDs {
		gkey := p.rawGroup[rawID]
		endBMap := p.endBByRaw[rawID]
		startBMap := p.startBByRaw[rawID]

		isReset := p.isReset(rawID)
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

		if es, ok := p.endSumByRaw[rawID]; ok {
			startS := 0.0
			if !isReset {
				startS = p.startSumByRaw[rawID].val
			}
			deltaS := math.Max(0.0, es.val-startS)
			groupSums[gkey] += deltaS
			allSum += deltaS
		}

		if ec, ok := p.endCntByRaw[rawID]; ok {
			startC := 0.0
			if !isReset {
				startC = p.startCntByRaw[rawID].val
			}
			deltaC := math.Max(0.0, ec.val-startC)
			groupCnts[gkey] += deltaC
			allCnt += deltaC
		} else if len(deltaLEMap) > 0 {
			fallbackC, okInf := deltaLEMap[math.Inf(1)]
			if !okInf {
				for _, v := range deltaLEMap {
					fallbackC = max(fallbackC, v)
				}
			}
			groupCnts[gkey] += fallbackC
			allCnt += fallbackC
		}
	}

	groupBuckets := make(map[string][]BucketPoint, len(groupSeriesBuckets))
	var allSeriesMaps []map[float64]float64
	allLESet := make(map[float64]struct{})

	for _, gkey := range slices.Sorted(maps.Keys(groupSeriesBuckets)) {
		seriesDict := groupSeriesBuckets[gkey]
		gMaps := make([]map[float64]float64, 0, len(seriesDict))
		gLESet := make(map[float64]struct{})
		for _, rawID := range slices.Sorted(maps.Keys(seriesDict)) {
			leMap := seriesDict[rawID]
			gMaps = append(gMaps, leMap)
			for leVal := range leMap {
				gLESet[leVal] = struct{}{}
				allLESet[leVal] = struct{}{}
			}
		}
		if len(gLESet) > 0 {
			groupBuckets[gkey] = sumMonotonicSeries(gMaps, slices.Sorted(maps.Keys(gLESet)))
			allSeriesMaps = append(allSeriesMaps, gMaps...)
		}
	}

	var allBuckets []BucketPoint
	if len(allLESet) > 0 {
		allBuckets = sumMonotonicSeries(allSeriesMaps, slices.Sorted(maps.Keys(allLESet)))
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

// HistogramUpperBound returns an honest upper-bound string for a Prometheus histogram's
// populated buckets: "<=Xs" for the highest populated finite bucket, or ">Xs" when observations
// exceed the highest finite `le` bucket (falling into `+Inf`).
func HistogramUpperBound(buckets []BucketPoint, totalCnt float64) string {
	if len(buckets) == 0 {
		return "n/a"
	}
	sortedB := slices.Clone(buckets)
	slices.SortFunc(sortedB, func(a, b BucketPoint) int {
		return cmp.Compare(a.Upper, b.Upper)
	})
	prevCum := 0.0
	highestFiniteLE := math.NaN()
	lastFiniteCount := 0.0
	upperPopulatedFiniteLE := math.NaN()
	infOverflow := false
	for _, b := range sortedB {
		diff := b.Count - prevCum
		if b.Count > prevCum {
			prevCum = b.Count
		}
		if math.IsInf(b.Upper, 1) {
			if diff > 1e-9 {
				infOverflow = true
			}
			continue
		}
		if math.IsNaN(b.Upper) || math.IsInf(b.Upper, -1) {
			continue
		}
		highestFiniteLE = b.Upper
		lastFiniteCount = prevCum
		if diff > 1e-9 {
			upperPopulatedFiniteLE = b.Upper
		}
	}
	if !infOverflow && isFiniteFloat(totalCnt) && totalCnt > lastFiniteCount+1e-9 {
		infOverflow = true
	}
	if infOverflow {
		if !math.IsNaN(highestFiniteLE) {
			return fmt.Sprintf(">%.6gs", highestFiniteLE)
		}
		return "+Inf"
	}
	if !math.IsNaN(upperPopulatedFiniteLE) {
		return fmt.Sprintf("<=%.6gs", upperPopulatedFiniteLE)
	}
	return "n/a"
}

// ReportHistogram computes P50, P90, MAX_BOUND (upper populated bucket bound), AVG, COUNT,
// and differential bucket distribution for spec.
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

	gkeys := slices.Sorted(maps.Keys(deltas.GroupBuckets))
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
		maxBound := HistogramUpperBound(bSorted, totalCnt)
		avg := totalSum / totalCnt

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
					leLabel = fmt.Sprintf("%.6gs", b.Upper)
				}
				nonEmptyBins = append(nonEmptyBins, fmt.Sprintf("<=%s:%d", leLabel, diff))
			}
		}
		bucketSummary := "none"
		if len(nonEmptyBins) > 0 {
			var lines []string
			for i := 0; i < len(nonEmptyBins); i += 2 {
				lines = append(lines, strings.Join(nonEmptyBins[i:min(i+2, len(nonEmptyBins))], ", "))
			}
			bucketSummary = strings.Join(lines, "\n")
		}

		rows = append(rows, HistogramRow{
			Labels:           gkey,
			P50:              schema.FormatNum(p50, "s", false),
			P90:              schema.FormatNum(p90, "s", false),
			Max:              maxBound,
			Avg:              schema.FormatNum(avg, "s", false),
			Count:            strconv.Itoa(int(math.RoundToEven(totalCnt))),
			PopulatedBuckets: bucketSummary,
		})
	}
	return rows
}

func formatWaitTimeRow(label string, buckets []BucketPoint, totalSum, totalCnt float64) []string {
	return []string{
		label,
		schema.FormatNum(HistogramQuantileFromBuckets(0.50, buckets), "s", false),
		schema.FormatNum(HistogramQuantileFromBuckets(0.90, buckets), "s", false),
		schema.FormatNum(HistogramQuantileFromBuckets(0.99, buckets), "s", false),
		schema.FormatNum(totalSum/totalCnt, "s", false),
		strconv.Itoa(int(math.RoundToEven(totalCnt))),
	}
}

// ReportAggregatedWaitTimeByPriorityWithValues computes P50, P90, P99, AVG, and ADMISSIONS
// aggregated across all ClusterQueues per workload priority class (Section 5.2), sorting priority
// classes descending by numeric WorkloadPriorityClass.Value when present in priorityValues.
func ReportAggregatedWaitTimeByPriorityWithValues(
	endByName map[string][]Series,
	startByName map[string][]Series,
	metricName string,
	priorityValues map[string]int32,
	resetWarnings *[]string,
) [][]string {
	if metricName == "" {
		metricName = "kueue_admission_wait_time_seconds"
	}
	if len(endByName[metricName+"_bucket"]) == 0 && metricName == "kueue_admission_wait_time_seconds" {
		alt := "kueue_quota_reserved_wait_time_seconds"
		if len(endByName[alt+"_bucket"]) > 0 {
			return ReportAggregatedWaitTimeByPriorityWithValues(endByName, startByName, alt, priorityValues, resetWarnings)
		}
		return [][]string{}
	}

	deltas := ComputeHistogramDeltasByGroup(
		endByName,
		startByName,
		metricName,
		priorityClassGroupKey,
		resetWarnings,
	)
	if len(deltas.GroupBuckets) == 0 {
		return [][]string{}
	}

	prios := slices.SortedFunc(maps.Keys(deltas.GroupBuckets), func(a, b string) int {
		return ComparePriorityClassWithValues(a, b, priorityValues)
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
		if totalCnt <= 0 {
			continue
		}
		rows = append(rows, formatWaitTimeRow(prio, bSorted, deltas.GroupSums[prio], totalCnt))
	}

	if len(rows) > 1 && len(deltas.AllBuckets) > 0 {
		totalCnt := deltas.AllCount
		if totalCnt <= 0 {
			totalCnt = deltas.AllBuckets[len(deltas.AllBuckets)-1].Count
		}
		if totalCnt > 0 {
			rows = append(rows, formatWaitTimeRow("ALL (Across All Priorities)", deltas.AllBuckets, deltas.AllSum, totalCnt))
		}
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
	return ReportAggregatedWaitTimeByPriorityWithValues(endByName, startByName, metricName, nil, resetWarnings)
}
