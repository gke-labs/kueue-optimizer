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
	"math"
	"slices"
	"strconv"
	"strings"
)

const (
	// controlPlaneDiagInstantSuffix appends Kueue Go runtime GC summary metrics and
	// kwok-kube-apiserver write latency histograms to the existing batch instant PromQL
	// selectors so zero extra Prometheus round-trips are added.
	controlPlaneDiagInstantSuffix = `|go_gc_duration_seconds_(sum|count)|apiserver_request_duration_seconds_(bucket|sum|count)`

	gcSTWHighPauseWarnMs         = 2.0
	gcSTWMinCyclesForWarn        = 5
	apiWriteHighP99LatencyWarnMs = 500.0
)

// ControlPlaneDiagnostics captures chamber control-plane contention and fidelity signals
// computed from Prometheus metrics and scenario metadata.
type ControlPlaneDiagnostics struct {
	BootstrapGCSTWPauseMs             *float64 `json:"bootstrapGCSTWPauseMs,omitempty"`
	BootstrapGCCycles                 int64    `json:"bootstrapGCCycles,omitempty"`
	ReplayGCSTWPauseMs                *float64 `json:"replayGCSTWPauseMs,omitempty"`
	ReplayGCCycles                    int64    `json:"replayGCCycles,omitempty"`
	APIServerWriteLatencyP50Ms        *float64 `json:"apiServerWriteLatencyP50Ms,omitempty"`
	APIServerWriteLatencyP90Ms        *float64 `json:"apiServerWriteLatencyP90Ms,omitempty"`
	APIServerWriteLatencyP99Ms        *float64 `json:"apiServerWriteLatencyP99Ms,omitempty"`
	APIServerWriteLatencyAvgMs        *float64 `json:"apiServerWriteLatencyAvgMs,omitempty"`
	APIServerWriteCount               int64    `json:"apiServerWriteCount,omitempty"`
	ChamberAdmissionAttemptRatePerSec *float64 `json:"chamberAdmissionAttemptRatePerSec,omitempty"`
	ChamberAdmissionAttemptsTotal     int64    `json:"chamberAdmissionAttemptsTotal,omitempty"`
	ChamberAdmissionAttemptAvgMs      *float64 `json:"chamberAdmissionAttemptAvgMs,omitempty"`
	ScrapedAdmissionRatePerSec        *float64 `json:"scrapedAdmissionRatePerSec,omitempty"`
	AttemptRateRatio                  *float64 `json:"attemptRateRatio,omitempty"`
	Warnings                          []string `json:"warnings,omitempty"`
}

// HasData returns true when at least one diagnostic signal was populated.
func (d *ControlPlaneDiagnostics) HasData() bool {
	if d == nil {
		return false
	}
	return d.BootstrapGCSTWPauseMs != nil ||
		d.ReplayGCSTWPauseMs != nil ||
		d.APIServerWriteLatencyP50Ms != nil ||
		d.ChamberAdmissionAttemptRatePerSec != nil ||
		d.ScrapedAdmissionRatePerSec != nil
}

// augmentInstantSelectorWithControlPlaneDiagnostics appends GC and apiserver latency metric
// matchers inside a `{__name__=~"..."}` selector while preserving the single-query structure.
func augmentInstantSelectorWithControlPlaneDiagnostics(expr string) string {
	const suffix = `"}`
	if strings.HasSuffix(expr, suffix) && strings.Contains(expr, `__name__=~"`) {
		return strings.TrimSuffix(expr, suffix) + controlPlaneDiagInstantSuffix + suffix
	}
	return expr
}

func instantSeriesFloatVal(s Series) (float64, bool) {
	if s.Value != nil {
		v, err := strconv.ParseFloat(strings.TrimSpace(s.Value.Value), 64)
		if err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) {
			return v, true
		}
	}
	if len(s.Values) > 0 {
		v, err := strconv.ParseFloat(strings.TrimSpace(s.Values[len(s.Values)-1].Value), 64)
		if err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) {
			return v, true
		}
	}
	return 0, false
}

func isKueueMetricsSeries(metric map[string]string) bool {
	comp := strings.TrimSpace(metric["component"])
	job := strings.TrimSpace(metric["job"])
	if comp == "kueue-controller-manager" || job == "kueue-metrics" {
		return true
	}
	// Accept unlabeled synthetic series when component/job are omitted (e.g. unit tests),
	// while excluding kube-apiserver / extension scrapes.
	return comp == "" && job == ""
}

func sumInstantSeriesByID(series []Series, filter func(map[string]string) bool) map[string]float64 {
	out := make(map[string]float64)
	for _, s := range series {
		if filter != nil && !filter(s.Metric) {
			continue
		}
		v, ok := instantSeriesFloatVal(s)
		if !ok {
			continue
		}
		id := RawSeriesIdentity(s.Metric, nil)
		out[id] = v
	}
	return out
}

func computeSummaryAvgPauseMs(startMap, endMap map[string]float64, startCntMap, endCntMap map[string]float64) (avgMs *float64, cycles int64) {
	var deltaSum, deltaCount float64
	for id, endCount := range endCntMap {
		endSum, hasSum := endMap[id]
		if !hasSum {
			continue
		}
		startCount := startCntMap[id]
		startSum := startMap[id]
		dCnt := endCount - startCount
		dSum := endSum - startSum
		if dCnt < 0 || dSum < 0 {
			// Counter reset during window; use post-reset cumulative value.
			dCnt = endCount
			dSum = endSum
		}
		if dCnt > 0 && dSum >= 0 {
			deltaCount += dCnt
			deltaSum += dSum
		}
	}
	if deltaCount <= 0 {
		return nil, 0
	}
	ms := (deltaSum / deltaCount) * 1000.0
	return &ms, int64(math.Round(deltaCount))
}

func isMutatingAPIServerSeries(metric map[string]string) bool {
	switch strings.ToUpper(strings.TrimSpace(metric["verb"])) {
	case "POST", "PUT", "PATCH", "DELETE":
		return true
	default:
		return false
	}
}

func computeAPIServerWriteLatency(startByName, endByName map[string][]Series) (p50, p90, p99, avg *float64, count int64) {
	startBuckets := make(map[string]map[float64]float64)
	for _, s := range startByName["apiserver_request_duration_seconds_bucket"] {
		if !isMutatingAPIServerSeries(s.Metric) {
			continue
		}
		le, err := strconv.ParseFloat(strings.TrimSpace(s.Metric["le"]), 64)
		if err != nil {
			continue
		}
		v, ok := instantSeriesFloatVal(s)
		if !ok {
			continue
		}
		id := RawSeriesIdentity(s.Metric, map[string]bool{"le": true})
		if startBuckets[id] == nil {
			startBuckets[id] = make(map[float64]float64)
		}
		startBuckets[id][le] = v
	}

	endBuckets := make(map[string]map[float64]float64)
	for _, s := range endByName["apiserver_request_duration_seconds_bucket"] {
		if !isMutatingAPIServerSeries(s.Metric) {
			continue
		}
		le, err := strconv.ParseFloat(strings.TrimSpace(s.Metric["le"]), 64)
		if err != nil {
			continue
		}
		v, ok := instantSeriesFloatVal(s)
		if !ok {
			continue
		}
		id := RawSeriesIdentity(s.Metric, map[string]bool{"le": true})
		if endBuckets[id] == nil {
			endBuckets[id] = make(map[float64]float64)
		}
		endBuckets[id][le] = v
	}

	aggBuckets := make(map[float64]float64)
	for id, eMap := range endBuckets {
		sMap := startBuckets[id]
		reset := false
		for le, ev := range eMap {
			if sv, ok := sMap[le]; ok && ev < sv {
				reset = true
				break
			}
		}
		for le, ev := range eMap {
			delta := ev
			if !reset && sMap != nil {
				delta = ev - sMap[le]
			}
			if delta < 0 {
				delta = 0
			}
			aggBuckets[le] += delta
		}
	}

	startSum := sumInstantSeriesByID(startByName["apiserver_request_duration_seconds_sum"], isMutatingAPIServerSeries)
	endSum := sumInstantSeriesByID(endByName["apiserver_request_duration_seconds_sum"], isMutatingAPIServerSeries)
	startCnt := sumInstantSeriesByID(startByName["apiserver_request_duration_seconds_count"], isMutatingAPIServerSeries)
	endCnt := sumInstantSeriesByID(endByName["apiserver_request_duration_seconds_count"], isMutatingAPIServerSeries)
	avgMs, totalWrites := computeSummaryAvgPauseMs(startSum, endSum, startCnt, endCnt)

	if len(aggBuckets) == 0 && totalWrites == 0 {
		return nil, nil, nil, nil, 0
	}
	pts := make([]BucketPoint, 0, len(aggBuckets))
	for le, c := range aggBuckets {
		pts = append(pts, BucketPoint{Upper: le, Count: c})
	}
	if len(pts) > 0 {
		slices.SortFunc(pts, func(a, b BucketPoint) int {
			return cmp.Compare(a.Upper, b.Upper)
		})
		if q50 := HistogramQuantileFromBuckets(0.50, pts); !math.IsNaN(q50) && !math.IsInf(q50, 0) {
			v := q50 * 1000.0
			p50 = &v
		}
		if q90 := HistogramQuantileFromBuckets(0.90, pts); !math.IsNaN(q90) && !math.IsInf(q90, 0) {
			v := q90 * 1000.0
			p90 = &v
		}
		if q99 := HistogramQuantileFromBuckets(0.99, pts); !math.IsNaN(q99) && !math.IsInf(q99, 0) {
			v := q99 * 1000.0
			p99 = &v
		}
		if totalWrites == 0 {
			for _, bp := range pts {
				if math.IsInf(bp.Upper, 1) && bp.Count > 0 {
					totalWrites = int64(math.Round(bp.Count))
				}
			}
		}
	}
	return p50, p90, p99, avgMs, totalWrites
}

// ComputeControlPlaneDiagnostics derives GC STW pause, apiserver write latency, and
// chamber vs. scraped admission attempt-rate fidelity diagnostics from collected series.
func ComputeControlPlaneDiagnostics(
	startInstantByName, endInstantByName map[string][]Series,
	evalDurationSec float64,
	scrapedAdmissions int,
	scrapedSpanSec float64,
	speedup float64,
) *ControlPlaneDiagnostics {
	diag := &ControlPlaneDiagnostics{}

	// 1. Kueue Go GC STW pause per cycle: bootstrap (cumulative at baselineTime) and replay delta.
	startGCSum := sumInstantSeriesByID(startInstantByName["go_gc_duration_seconds_sum"], isKueueMetricsSeries)
	startGCCnt := sumInstantSeriesByID(startInstantByName["go_gc_duration_seconds_count"], isKueueMetricsSeries)
	endGCSum := sumInstantSeriesByID(endInstantByName["go_gc_duration_seconds_sum"], isKueueMetricsSeries)
	endGCCnt := sumInstantSeriesByID(endInstantByName["go_gc_duration_seconds_count"], isKueueMetricsSeries)

	if len(startGCSum) > 0 && len(startGCCnt) > 0 {
		bootMs, bootCycles := computeSummaryAvgPauseMs(nil, startGCSum, nil, startGCCnt)
		diag.BootstrapGCSTWPauseMs = bootMs
		diag.BootstrapGCCycles = bootCycles
	}
	if len(endGCSum) > 0 && len(endGCCnt) > 0 {
		repMs, repCycles := computeSummaryAvgPauseMs(startGCSum, endGCSum, startGCCnt, endGCCnt)
		diag.ReplayGCSTWPauseMs = repMs
		diag.ReplayGCCycles = repCycles
	}

	if diag.BootstrapGCSTWPauseMs != nil && *diag.BootstrapGCSTWPauseMs > gcSTWHighPauseWarnMs && diag.BootstrapGCCycles >= gcSTWMinCyclesForWarn {
		diag.Warnings = append(diag.Warnings, fmt.Sprintf(
			"Elevated Kueue bootstrap GC STW pause (%.2fms/cycle across %d cycles; > %.1fms threshold — check host CPU contention).",
			*diag.BootstrapGCSTWPauseMs, diag.BootstrapGCCycles, gcSTWHighPauseWarnMs,
		))
	}
	if diag.ReplayGCSTWPauseMs != nil && *diag.ReplayGCSTWPauseMs > gcSTWHighPauseWarnMs && diag.ReplayGCCycles >= gcSTWMinCyclesForWarn {
		diag.Warnings = append(diag.Warnings, fmt.Sprintf(
			"Elevated Kueue replay GC STW pause (%.2fms/cycle across %d cycles; > %.1fms threshold — check host CPU contention).",
			*diag.ReplayGCSTWPauseMs, diag.ReplayGCCycles, gcSTWHighPauseWarnMs,
		))
	}

	// 2. kwok-kube-apiserver mutating request (POST/PUT/PATCH/DELETE) write latency.
	p50, p90, p99, avg, writes := computeAPIServerWriteLatency(startInstantByName, endInstantByName)
	diag.APIServerWriteLatencyP50Ms = p50
	diag.APIServerWriteLatencyP90Ms = p90
	diag.APIServerWriteLatencyP99Ms = p99
	diag.APIServerWriteLatencyAvgMs = avg
	diag.APIServerWriteCount = writes
	if p99 != nil && *p99 > apiWriteHighP99LatencyWarnMs && writes >= 10 {
		diag.Warnings = append(diag.Warnings, fmt.Sprintf(
			"Elevated kwok-kube-apiserver write latency (P99=%.1fms across %d writes; consider --apiserver-resource-profile=large or --etcd-resource-profile=large).",
			*p99, writes,
		))
	}

	// 3. Chamber admission attempt rate vs. scraped trace admission rate (scaled by speedup).
	startAttSum := sumInstantSeriesByID(startInstantByName["kueue_admission_attempt_duration_seconds_sum"], nil)
	endAttSum := sumInstantSeriesByID(endInstantByName["kueue_admission_attempt_duration_seconds_sum"], nil)
	startAttCnt := sumInstantSeriesByID(startInstantByName["kueue_admission_attempt_duration_seconds_count"], nil)
	endAttCnt := sumInstantSeriesByID(endInstantByName["kueue_admission_attempt_duration_seconds_count"], nil)
	attAvgMs, attTotal := computeSummaryAvgPauseMs(startAttSum, endAttSum, startAttCnt, endAttCnt)
	if attTotal > 0 && evalDurationSec > 0 {
		rate := float64(attTotal) / evalDurationSec
		diag.ChamberAdmissionAttemptRatePerSec = &rate
		diag.ChamberAdmissionAttemptsTotal = attTotal
		diag.ChamberAdmissionAttemptAvgMs = attAvgMs
	}
	if scrapedAdmissions > 0 && scrapedSpanSec > 0 && speedup > 0 {
		scrapedRate := (float64(scrapedAdmissions) / scrapedSpanSec) * speedup
		diag.ScrapedAdmissionRatePerSec = &scrapedRate
		if diag.ChamberAdmissionAttemptRatePerSec != nil && scrapedRate > 0 {
			ratio := *diag.ChamberAdmissionAttemptRatePerSec / scrapedRate
			diag.AttemptRateRatio = &ratio
		}
	}

	return diag
}

// FormatControlPlaneDiagnosticsLines renders compact header lines for single-chamber reports.
func FormatControlPlaneDiagnosticsLines(d *ControlPlaneDiagnostics) []string {
	if !d.HasData() {
		return nil
	}
	var lines []string
	if d.BootstrapGCSTWPauseMs != nil || d.ReplayGCSTWPauseMs != nil {
		var parts []string
		if d.BootstrapGCSTWPauseMs != nil {
			parts = append(parts, fmt.Sprintf("bootstrap=%.2fms/cycle (n=%d)", *d.BootstrapGCSTWPauseMs, d.BootstrapGCCycles))
		}
		if d.ReplayGCSTWPauseMs != nil {
			parts = append(parts, fmt.Sprintf("replay=%.2fms/cycle (n=%d)", *d.ReplayGCSTWPauseMs, d.ReplayGCCycles))
		}
		lines = append(lines, fmt.Sprintf("  Kueue GC STW Pause      : %s", strings.Join(parts, ", ")))
	}
	if d.APIServerWriteCount > 0 && (d.APIServerWriteLatencyP50Ms != nil || d.APIServerWriteLatencyAvgMs != nil) {
		var parts []string
		if d.APIServerWriteLatencyP50Ms != nil {
			parts = append(parts, fmt.Sprintf("P50=%.1fms", *d.APIServerWriteLatencyP50Ms))
		}
		if d.APIServerWriteLatencyP90Ms != nil {
			parts = append(parts, fmt.Sprintf("P90=%.1fms", *d.APIServerWriteLatencyP90Ms))
		}
		if d.APIServerWriteLatencyP99Ms != nil {
			parts = append(parts, fmt.Sprintf("P99=%.1fms", *d.APIServerWriteLatencyP99Ms))
		}
		if d.APIServerWriteLatencyAvgMs != nil {
			parts = append(parts, fmt.Sprintf("AVG=%.1fms", *d.APIServerWriteLatencyAvgMs))
		}
		lines = append(lines, fmt.Sprintf("  APIServer Write Latency : %s (n=%d writes)", strings.Join(parts, ", "), d.APIServerWriteCount))
	}
	if d.ChamberAdmissionAttemptRatePerSec != nil {
		extra := ""
		if d.ChamberAdmissionAttemptAvgMs != nil {
			extra = fmt.Sprintf(", avg_cycle=%.1fms", *d.ChamberAdmissionAttemptAvgMs)
		}
		if d.ScrapedAdmissionRatePerSec != nil && d.AttemptRateRatio != nil {
			extra += fmt.Sprintf(" vs scraped=%.2f/s (ratio=%.2fx)", *d.ScrapedAdmissionRatePerSec, *d.AttemptRateRatio)
		}
		lines = append(lines, fmt.Sprintf("  Admission Attempt Rate  : %.2f/s (n=%d%s)", *d.ChamberAdmissionAttemptRatePerSec, d.ChamberAdmissionAttemptsTotal, extra))
	}
	return lines
}
