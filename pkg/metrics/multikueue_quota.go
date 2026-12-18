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
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// ==============================================================================
// Grid alignment & Section 2 quota aggregation
// ==============================================================================

func snapTSToGrid(ts, startEpoch, step float64) float64 {
	if step <= 0.0 {
		snapped := startEpoch + math.RoundToEven((ts-startEpoch)*1000.0)/1000.0
		if ts >= startEpoch-0.001 && snapped < startEpoch {
			return startEpoch
		}
		return snapped
	}
	// Round half up so neighboring half-step samples never merge.
	bucket := math.Floor((ts-startEpoch)/step + 0.5)
	return startEpoch + bucket*step
}

func parseInWindowGridTS(tsVal, startEpoch, endEpoch, step float64) (float64, bool) {
	if math.IsNaN(tsVal) || math.IsInf(tsVal, 0) {
		return 0, false
	}
	if tsVal < startEpoch-0.001 || tsVal > endEpoch+0.001 {
		return 0, false
	}
	snapped := snapTSToGrid(tsVal, startEpoch, step)
	if snapped < startEpoch {
		snapped = startEpoch
	} else if snapped > endEpoch {
		snapped = endEpoch
	}
	return snapped, true
}

func extractWorkerOutageState(
	bundle *MultiKueueMetricsBundle,
	outageIntervalsByWorker map[string][]OutageInterval,
) (map[string]map[float64]float64, map[string]bool, map[string]*float64) {
	upByWorker := make(map[string]map[float64]float64, len(bundle.Workers))
	recoveredAfterOutage := make(map[string]bool, len(bundle.Workers))
	lastLiveTSByWorker := make(map[string]*float64, len(bundle.Workers))

	for wName, payload := range bundle.Workers {
		if payload.PrometheusError != "" {
			upByWorker[wName] = map[float64]float64{}
			recoveredAfterOutage[wName] = false
			continue
		}
		upMap := make(map[float64]float64)
		rawUp := payload.RangeByName["up"]
		var kueueUp []Series
		for _, s := range rawUp {
			if strings.TrimSpace(s.Metric["job"]) == "kueue-metrics" {
				kueueUp = append(kueueUp, s)
			}
		}
		selectedUp := rawUp
		if len(kueueUp) > 0 {
			selectedUp = kueueUp
		}
		for _, s := range selectedUp {
			for _, sp := range s.Values {
				gTS, ok := parseInWindowGridTS(sp.Timestamp, bundle.StartEpoch, bundle.EndEpoch, bundle.Step)
				if !ok {
					continue
				}
				val, err := strconv.ParseFloat(strings.TrimSpace(sp.Value), 64)
				if err != nil || math.IsNaN(val) {
					continue
				}
				if prev, exists := upMap[gTS]; !exists || val > prev {
					upMap[gTS] = val
				}
			}
		}
		upByWorker[wName] = upMap

		var openOutageEp *float64
		for _, iv := range outageIntervalsByWorker[wName] {
			if iv.UpAt == nil {
				if openOutageEp == nil || iv.DownAt < *openOutageEp {
					d := iv.DownAt
					openOutageEp = &d
				}
			}
		}
		var maxLive float64
		hasLive := false
		recovered := false
		for ts, v := range upMap {
			if v >= 0.5 {
				if !hasLive || ts > maxLive {
					maxLive = ts
					hasLive = true
				}
				if openOutageEp != nil && ts > *openOutageEp+1e-6 {
					recovered = true
				}
			}
		}
		recoveredAfterOutage[wName] = recovered
		if hasLive {
			ml := maxLive
			lastLiveTSByWorker[wName] = &ml
		}
	}
	return upByWorker, recoveredAfterOutage, lastLiveTSByWorker
}

func mergeWorkerQuotaSeries(bundle *MultiKueueMetricsBundle) map[string][]Series {
	startF := bundle.StartEpoch
	endF := bundle.EndEpoch
	stepF := bundle.Step

	outageIntervalsByWorker := collectWorkerOutageIntervals(bundle)
	upByWorker, recoveredAfterOutage, lastLiveTSByWorker := extractWorkerOutageState(bundle, outageIntervalsByWorker)

	// Fallback last_live_ts from observed nominal quota when `up` metric was not supplied.
	for wName, payload := range bundle.Workers {
		if payload.PrometheusError != "" || !bundle.OfflineWorkers[wName] || lastLiveTSByWorker[wName] != nil {
			continue
		}
		var maxTS float64
		hasTS := false
		for mname := range mkQuotaStaticMetrics {
			for _, rawS := range payload.RangeByName[mname] {
				for _, sp := range rawS.Values {
					if gTS, ok := parseInWindowGridTS(sp.Timestamp, startF, endF, stepF); ok {
						if !hasTS || gTS > maxTS {
							maxTS = gTS
							hasTS = true
						}
					}
				}
			}
		}
		if hasTS {
			mt := maxTS
			lastLiveTSByWorker[wName] = &mt
		}
	}

	isWorkerDownAt := func(wName string, gTS float64) bool {
		if upVal, ok := upByWorker[wName][gTS]; ok && upVal < 0.5 {
			return true
		}
		isOffline := bundle.OfflineWorkers[wName]
		for _, iv := range outageIntervalsByWorker[wName] {
			if iv.UpAt != nil {
				if gTS >= iv.DownAt-1e-6 && gTS < *iv.UpAt-1e-6 {
					return true
				}
			} else if gTS >= iv.DownAt-1e-6 {
				if isOffline || !recoveredAfterOutage[wName] {
					return true
				}
			}
		}
		if isOffline {
			lastLive := lastLiveTSByWorker[wName]
			if lastLive == nil || gTS > *lastLive+1e-6 {
				return true
			}
		}
		return false
	}

	type parsedQuotaSeries struct {
		wName           string
		mname           string
		metric          map[string]string
		ptsByTS         map[float64]string
		preStartVal     *string
		earliestDownTS  float64
		earliestDownVal *string
	}
	var parsedStatic []parsedQuotaSeries
	var parsedUsage []parsedQuotaSeries
	merged := make(map[string][]Series)
	workerLiveScrapeTS := make(map[string]map[float64]struct{})
	fleetGridSet := make(map[float64]struct{})

	parseQuotaSamples := func(wName string, values []SamplePair, isStatic bool) (map[float64]string, *string, float64, *string) {
		ptsByTS := make(map[float64]string)
		preStartTS := math.Inf(-1)
		var preStartVal *string
		earliestDownTS := math.Inf(1)
		var earliestDownVal *string
		for _, sp := range values {
			rawT := sp.Timestamp
			if math.IsNaN(rawT) || math.IsInf(rawT, 0) {
				continue
			}
			if rawT < startF-0.001 {
				if rawT >= preStartTS {
					preStartTS = rawT
					v := sp.Value
					preStartVal = &v
				}
				continue
			}
			gTS, ok := parseInWindowGridTS(rawT, startF, endF, stepF)
			if !ok {
				continue
			}
			if isStatic {
				fleetGridSet[gTS] = struct{}{}
			}
			if !isWorkerDownAt(wName, gTS) {
				ptsByTS[gTS] = sp.Value
				if isStatic {
					if workerLiveScrapeTS[wName] == nil {
						workerLiveScrapeTS[wName] = make(map[float64]struct{})
					}
					workerLiveScrapeTS[wName][gTS] = struct{}{}
				}
			} else if isStatic {
				// Keep in-window down-timestamp samples separate from preStartVal so a
				// later outage never leaks backward into earlier online timestamps.
				if _, exists := ptsByTS[gTS]; !exists && (earliestDownVal == nil || gTS < earliestDownTS) {
					earliestDownTS = gTS
					v := sp.Value
					earliestDownVal = &v
				}
			}
		}
		return ptsByTS, preStartVal, earliestDownTS, earliestDownVal
	}

	for _, wName := range schema.SortedKeys(bundle.Workers) {
		payload := bundle.Workers[wName]
		if payload.PrometheusError != "" {
			continue
		}
		for _, mname := range mkQuotaAllMetrics {
			for _, rawS := range payload.RangeByName[mname] {
				metricCopy := maps.Clone(rawS.Metric)
				if metricCopy == nil {
					metricCopy = make(map[string]string)
				}
				metricCopy["kueue_optimizer_worker"] = wName
				for _, scopedLbl := range []string{"cluster_queue", "cohort", "parent_cohort", "root_cohort"} {
					if origVal := strings.TrimSpace(metricCopy[scopedLbl]); origVal != "" {
						metricCopy[scopedLbl] = wName + "/" + origVal
					}
				}

				switch {
				case mkQuotaStaticMetrics[mname]:
					ptsByTS, preStartVal, earliestDownTS, earliestDownVal := parseQuotaSamples(wName, rawS.Values, true)
					parsedStatic = append(parsedStatic, parsedQuotaSeries{wName, mname, metricCopy, ptsByTS, preStartVal, earliestDownTS, earliestDownVal})

				case mkQuotaUsageMetrics[mname]:
					ptsByTS, preStartVal, earliestDownTS, earliestDownVal := parseQuotaSamples(wName, rawS.Values, false)
					parsedUsage = append(parsedUsage, parsedQuotaSeries{wName, mname, metricCopy, ptsByTS, preStartVal, earliestDownTS, earliestDownVal})

				default:
					var alignedVals []SamplePair
					for _, sp := range rawS.Values {
						if gTS, ok := parseInWindowGridTS(sp.Timestamp, startF, endF, stepF); ok {
							alignedVals = append(alignedVals, SamplePair{Timestamp: gTS, Value: sp.Value})
						}
					}
					merged[mname] = append(merged[mname], Series{Metric: metricCopy, Values: alignedVals})
				}
			}
		}
	}

	for _, upMap := range upByWorker {
		for ts := range upMap {
			fleetGridSet[ts] = struct{}{}
		}
	}
	fleetGrid := slices.Sorted(maps.Keys(fleetGridSet))

	workerLiveSorted := make(map[string][]float64, len(workerLiveScrapeTS))
	for wName, tsSet := range workerLiveScrapeTS {
		workerLiveSorted[wName] = slices.Sorted(maps.Keys(tsSet))
	}
	workerDownTSSorted := make(map[string][]float64, len(upByWorker))
	for wName, upMap := range upByWorker {
		var downs []float64
		for ts, v := range upMap {
			if v < 0.5 {
				downs = append(downs, ts)
			}
		}
		slices.Sort(downs)
		workerDownTSSorted[wName] = downs
	}

	outageBetween := func(wName string, tsA, tsB float64) bool {
		lo, hi := math.Min(tsA, tsB), math.Max(tsA, tsB)
		if hi-lo <= 1e-6 {
			return false
		}
		for _, iv := range outageIntervalsByWorker[wName] {
			if iv.UpAt == nil {
				if iv.DownAt >= lo-1e-6 && iv.DownAt < hi-1e-6 {
					return true
				}
			} else if iv.DownAt < hi-1e-6 && *iv.UpAt > lo+1e-6 {
				return true
			}
		}
		if downList := workerDownTSSorted[wName]; len(downList) > 0 {
			idx := bisectRightFloat(downList, lo-1e-6)
			if idx < len(downList) && downList[idx] < hi-1e-6 {
				return true
			}
		}
		return false
	}

	type quotaSeriesIdentity struct {
		worker       string
		clusterQueue string
		cohort       string
		flavor       string
		resource     string
	}
	seriesIdentity := func(metric map[string]string) quotaSeriesIdentity {
		return quotaSeriesIdentity{
			worker:       strings.TrimSpace(metric["kueue_optimizer_worker"]),
			clusterQueue: strings.TrimSpace(metric["cluster_queue"]),
			cohort:       strings.TrimSpace(metric["cohort"]),
			flavor:       strings.TrimSpace(metric["flavor"]),
			resource:     strings.TrimSpace(metric["resource"]),
		}
	}
	staticPresentAtWFirst := make(map[quotaSeriesIdentity]bool)

	for _, item := range parsedStatic {
		obsTSSorted := slices.Sorted(maps.Keys(item.ptsByTS))
		if len(obsTSSorted) == 0 && item.preStartVal == nil && item.earliestDownVal == nil {
			continue
		}
		wLiveSet := workerLiveScrapeTS[item.wName]
		wLiveList := workerLiveSorted[item.wName]
		hasWFirst := len(wLiveList) > 0
		var wFirst float64
		if hasWFirst {
			wFirst = wLiveList[0]
		}
		hasSeriesFirst := len(obsTSSorted) > 0
		var seriesFirst float64
		if hasSeriesFirst {
			seriesFirst = obsTSSorted[0]
		}
		if hasWFirst && hasSeriesFirst && seriesFirst == wFirst {
			staticPresentAtWFirst[seriesIdentity(item.metric)] = true
		}

		var filledVals []SamplePair
		for _, gTS := range fleetGrid {
			if val, ok := item.ptsByTS[gTS]; ok {
				filledVals = append(filledVals, SamplePair{Timestamp: gTS, Value: val})
				continue
			}
			if isWorkerDownAt(item.wName, gTS) {
				prevWIdx := bisectRightFloat(wLiveList, gTS) - 1
				var carry string
				hasCarry := false
				if prevWIdx >= 0 {
					carry, hasCarry = item.ptsByTS[wLiveList[prevWIdx]]
				} else if item.preStartVal != nil {
					carry, hasCarry = *item.preStartVal, true
				} else if item.earliestDownVal != nil && gTS >= item.earliestDownTS-1e-6 {
					carry, hasCarry = *item.earliestDownVal, true
				}
				if hasCarry {
					filledVals = append(filledVals, SamplePair{Timestamp: gTS, Value: carry})
				}
				continue
			}
			if !hasSeriesFirst {
				if item.preStartVal != nil && !hasWFirst {
					filledVals = append(filledVals, SamplePair{Timestamp: gTS, Value: *item.preStartVal})
				}
				continue
			}
			if _, inLive := wLiveSet[gTS]; inLive {
				continue
			}
			// Carry pre-start quota into grid timestamps gTS < wFirst when the series was
			// already present before StartEpoch and still present at wFirst, without
			// backward-filling future samples when preStartVal is absent.
			if hasWFirst && gTS < wFirst {
				if item.preStartVal != nil && seriesFirst == wFirst {
					filledVals = append(filledVals, SamplePair{Timestamp: gTS, Value: *item.preStartVal})
				}
				continue
			}
			prevWIdx := bisectRightFloat(wLiveList, gTS) - 1
			if prevWIdx >= 0 {
				if carry, ok := item.ptsByTS[wLiveList[prevWIdx]]; ok {
					filledVals = append(filledVals, SamplePair{Timestamp: gTS, Value: carry})
				}
			}
		}
		merged[item.mname] = append(merged[item.mname], Series{Metric: item.metric, Values: filledVals})
	}

	for _, item := range parsedUsage {
		wLiveSet := workerLiveScrapeTS[item.wName]
		wLiveList := workerLiveSorted[item.wName]
		if len(wLiveList) == 0 || len(fleetGrid) == 0 {
			obsTS := slices.Sorted(maps.Keys(item.ptsByTS))
			alignedVals := make([]SamplePair, len(obsTS))
			for i, ts := range obsTS {
				alignedVals[i] = SamplePair{Timestamp: ts, Value: item.ptsByTS[ts]}
			}
			merged[item.mname] = append(merged[item.mname], Series{Metric: item.metric, Values: alignedVals})
			continue
		}
		wFirst := wLiveList[0]
		hasStaticAtWFirst := staticPresentAtWFirst[seriesIdentity(item.metric)]
		var filledVals []SamplePair
		for _, gTS := range fleetGrid {
			if isWorkerDownAt(item.wName, gTS) {
				continue
			}
			if val, ok := item.ptsByTS[gTS]; ok {
				filledVals = append(filledVals, SamplePair{Timestamp: gTS, Value: val})
				continue
			}
			if _, inLive := wLiveSet[gTS]; inLive {
				continue
			}
			// Carry pre-start usage into grid timestamps gTS < wFirst only when the
			// corresponding static quota series was still present at wFirst and no outage
			// intervened, so deleted/recreated CQs do not emit stale pre-start usage.
			if gTS < wFirst {
				if item.preStartVal != nil && hasStaticAtWFirst && !outageBetween(item.wName, startF, gTS) {
					filledVals = append(filledVals, SamplePair{Timestamp: gTS, Value: *item.preStartVal})
				}
				continue
			}
			prevWIdx := bisectRightFloat(wLiveList, gTS) - 1
			if prevWIdx >= 0 {
				srcTS := wLiveList[prevWIdx]
				if carry, ok := item.ptsByTS[srcTS]; ok && !outageBetween(item.wName, srcTS, gTS) {
					filledVals = append(filledVals, SamplePair{Timestamp: gTS, Value: carry})
				}
			}
		}
		merged[item.mname] = append(merged[item.mname], Series{Metric: item.metric, Values: filledVals})
	}

	return merged
}

// AggregateWorkerQuotaUtilization aggregates worker ClusterQueue & Cohort quota utilization (Section 2).
func AggregateWorkerQuotaUtilization(bundle *MultiKueueMetricsBundle) [][]string {
	combined := mergeWorkerQuotaSeries(bundle)
	endEpoch := bundle.EndEpoch
	rawRows := ReportAggregatedQuotaUtilization(combined, bundle.StartEpoch, &endEpoch)
	renamed := make([][]string, 0, len(rawRows))
	for _, row := range rawRows {
		if len(row) == 0 {
			continue
		}
		scope := row[0]
		switch {
		case scope == "ClusterQueue Quotas (All)":
			scope = "Worker Fleet Total (All)"
		case strings.HasPrefix(scope, "ClusterQueue Quotas (Per-CQ"):
			scope = strings.Replace(scope, "ClusterQueue Quotas", "Worker ClusterQueues", 1)
		case strings.HasPrefix(scope, "ClusterQueue: "):
			scope = "Worker: " + strings.TrimPrefix(scope, "ClusterQueue: ")
		}
		outRow := make([]string, len(row))
		outRow[0] = scope
		copy(outRow[1:], row[1:])
		renamed = append(renamed, outRow)
	}
	return renamed
}
