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
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// BuildMonotonicCounterPoints converts raw Prometheus counter samples into reset-adjusted
// cumulative CounterPoints (matching Prometheus increase()).
func BuildMonotonicCounterPoints(values []SamplePair) []CounterPoint {
	rawPts := make([]CounterPoint, 0, len(values))
	for _, sp := range values {
		val, err := strconv.ParseFloat(strings.TrimSpace(sp.Value), 64)
		if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}
		if math.IsNaN(sp.Timestamp) || math.IsInf(sp.Timestamp, 0) {
			continue
		}
		rawPts = append(rawPts, CounterPoint{Timestamp: sp.Timestamp, Value: val})
	}
	if len(rawPts) == 0 {
		return nil
	}
	slices.SortStableFunc(rawPts, func(a, b CounterPoint) int {
		return cmp.Compare(a.Timestamp, b.Timestamp)
	})
	cumPts := make([]CounterPoint, len(rawPts))
	cumPts[0] = rawPts[0]
	prevRaw := rawPts[0].Value
	cumVal := rawPts[0].Value
	for i := 1; i < len(rawPts); i++ {
		val := rawPts[i].Value
		if val >= prevRaw {
			cumVal += val - prevRaw
		} else {
			cumVal += math.Max(0.0, val)
		}
		prevRaw = val
		cumPts[i] = CounterPoint{Timestamp: rawPts[i].Timestamp, Value: cumVal}
	}
	return cumPts
}

func counterBaselineAtStart(pts []CounterPoint, start float64) float64 {
	startIdx := sort.Search(len(pts), func(i int) bool {
		return pts[i].Timestamp > start+1e-9
	}) - 1
	if startIdx >= 0 {
		return pts[startIdx].Value
	}
	return 0.0
}

// CounterSeriesTotalIncreaseInWindow computes the total monotonic increase of a counter series
// bounded to [start, end] (inclusive of samples with Timestamp <= end + 1e-9).
func CounterSeriesTotalIncreaseInWindow(series Series, start, end float64) float64 {
	if !isFiniteFloat(start) || math.IsNaN(end) || end < start-1e-9 {
		return 0.0
	}
	pts := BuildMonotonicCounterPoints(series.Values)
	if len(pts) == 0 {
		return 0.0
	}
	endIdx := sort.Search(len(pts), func(i int) bool {
		return pts[i].Timestamp > end+1e-9
	}) - 1
	if endIdx < 0 || pts[endIdx].Timestamp < start-1e-9 {
		return 0.0
	}
	return math.Max(0.0, pts[endIdx].Value-counterBaselineAtStart(pts, start))
}

// CounterSeriesTotalIncrease computes the total monotonic increase of a counter series from start onward.
func CounterSeriesTotalIncrease(series Series, start float64) float64 {
	return CounterSeriesTotalIncreaseInWindow(series, start, math.Inf(1))
}

// IndexSeriesByName groups Prometheus series by their `__name__` label.
func IndexSeriesByName(series []Series) map[string][]Series {
	byName := make(map[string][]Series)
	for _, item := range series {
		mname := item.Metric["__name__"]
		if mname != "" {
			byName[mname] = append(byName[mname], item)
		}
	}
	return byName
}

// MergeInstantCounterSamples appends instant end-boundary counter samples onto range series
// so step-aligned grid tails never clip counter totals.
func MergeInstantCounterSamples(rangeByName map[string][]Series, instantSeries []Series) {
	if len(instantSeries) == 0 || rangeByName == nil {
		return
	}
	type seriesKey struct {
		name string
		id   string
	}
	instantNames := make(map[string]struct{})
	for _, item := range instantSeries {
		if mname := item.Metric["__name__"]; mname != "" {
			instantNames[mname] = struct{}{}
		}
	}
	if len(instantNames) == 0 {
		return
	}
	byKey := make(map[seriesKey]*Series)
	for mname := range instantNames {
		slice := rangeByName[mname]
		for i := range slice {
			byKey[seriesKey{name: mname, id: RawSeriesIdentity(slice[i].Metric, nil)}] = &slice[i]
		}
	}

	// Track newly appended series separately so slice reallocation never invalidates pointers.
	appended := make(map[seriesKey]*Series)
	var appendedOrder []seriesKey
	for _, item := range instantSeries {
		mname := item.Metric["__name__"]
		if mname == "" || item.Value == nil {
			continue
		}
		ts := item.Value.Timestamp
		if math.IsNaN(ts) || math.IsInf(ts, 0) {
			continue
		}
		pt := SamplePair{Timestamp: ts, Value: item.Value.Value}
		key := seriesKey{name: mname, id: RawSeriesIdentity(item.Metric, nil)}
		existing := byKey[key]
		if existing == nil {
			existing = appended[key]
		}
		if existing == nil {
			ns := &Series{Metric: maps.Clone(item.Metric), Values: []SamplePair{pt}}
			appended[key] = ns
			appendedOrder = append(appendedOrder, key)
			continue
		}
		if len(existing.Values) == 0 {
			existing.Values = append(existing.Values, pt)
			continue
		}
		lastTS := existing.Values[len(existing.Values)-1].Timestamp
		if ts > lastTS+1e-6 {
			existing.Values = append(existing.Values, pt)
		}
	}
	for _, key := range appendedOrder {
		rangeByName[key.name] = append(rangeByName[key.name], *appended[key])
	}
}

var (
	cqAnchorGaugeMetrics = []string{
		"kueue_cluster_queue_nominal_quota",
		"kueue_cluster_queue_status",
	}
	fallbackAnchorGaugeMetrics = []string{
		"kueue_build_info",
	}
)

func collectTimestampsForMetrics(rangeByName map[string][]Series, metricNames []string, start float64, end *float64) map[float64]struct{} {
	tsSet := make(map[float64]struct{})
	for _, name := range metricNames {
		for _, s := range rangeByName[name] {
			for _, sp := range s.Values {
				tsVal := sp.Timestamp
				if math.IsNaN(tsVal) || math.IsInf(tsVal, 0) {
					continue
				}
				if tsVal >= start-1e-9 && (end == nil || tsVal <= *end+1e-9) {
					tsSet[tsVal] = struct{}{}
				}
			}
		}
	}
	return tsSet
}

// ExtractObservedGaugeTimestamps collects query_range timestamps in [start, end] where Kueue
// ClusterQueues were actively scraped, prioritizing CQ gauges over kueue_build_info.
func ExtractObservedGaugeTimestamps(rangeByName map[string][]Series, start float64, end *float64) map[float64]struct{} {
	if cqTS := collectTimestampsForMetrics(rangeByName, cqAnchorGaugeMetrics, start, end); len(cqTS) > 0 {
		return cqTS
	}
	if fbTS := collectTimestampsForMetrics(rangeByName, fallbackAnchorGaugeMetrics, start, end); len(fbTS) > 0 {
		return fbTS
	}
	return collectTimestampsForMetrics(rangeByName, slices.Collect(maps.Keys(rangeByName)), start, end)
}
