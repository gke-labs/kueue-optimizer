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
	"maps"
	"math"
	"strconv"
	"strings"
)

// WorkerDispatchStat holds per-worker dispatch, admission, completion, and eviction counts for JSON output.
type WorkerDispatchStat struct {
	Worker              string  `json:"worker"`
	Namespace           string  `json:"namespace"`
	Nodes               int     `json:"nodes"`
	Offline             bool    `json:"offline"`
	PrometheusAvailable bool    `json:"prometheusAvailable"`
	Dispatched          *int    `json:"dispatched"`
	MgrAdmitted         *int    `json:"mgrAdmitted"`
	WorkerAdmitted      *int    `json:"workerAdmitted"`
	WorkerFinished      *int    `json:"workerFinished"`
	Evicted             *int    `json:"evicted"`
	SharePct            float64 `json:"sharePct"`
}

// DispatchSummary holds fleet-wide dispatch and load-balance summary statistics for JSON output.
type DispatchSummary struct {
	WorkerCount          int                  `json:"workerCount"`
	TotalNodes           int                  `json:"totalNodes"`
	TotalDispatched      int                  `json:"totalDispatched"`
	TotalManagerAdmitted int                  `json:"totalManagerAdmitted"`
	TotalWorkerAdmitted  int                  `json:"totalWorkerAdmitted"`
	TotalWorkerFinished  int                  `json:"totalWorkerFinished"`
	TotalEvicted         int                  `json:"totalEvicted"`
	ShareBasis           string               `json:"shareBasis"`
	MinWorkerAdmitted    int                  `json:"minWorkerAdmitted"`
	MaxWorkerAdmitted    int                  `json:"maxWorkerAdmitted"`
	AvgWorkerAdmitted    float64              `json:"avgWorkerAdmitted"`
	Workers              []WorkerDispatchStat `json:"workers"`
}

// MultiKueueLatencies holds Section 3 worker and manager wait/execution latency tables and reset warnings.
type MultiKueueLatencies struct {
	WorkerAdmissionWait       [][]string `json:"workerAdmissionWait"`
	WorkerExecutionTime       [][]string `json:"workerExecutionTime"`
	PerWorkerAdmissionWait    [][]string `json:"perWorkerAdmissionWait"`
	ManagerAdmissionWait      [][]string `json:"managerAdmissionWait"`
	ManagerAdmissionCheckWait [][]string `json:"managerAdmissionCheckWait"`
	ResetWarnings             []string   `json:"resetWarnings"`
}

// ==============================================================================
// Section 1: Dispatch & load balance
// ==============================================================================

func sumCounterByCluster(seriesList []Series, startEpoch float64, clusterLabel string) map[string]float64 {
	if clusterLabel == "" {
		clusterLabel = "cluster"
	}
	totals := make(map[string]float64)
	for _, s := range seriesList {
		cName := strings.TrimSpace(s.Metric[clusterLabel])
		if cName == "" {
			continue
		}
		if inc := CounterSeriesTotalIncrease(s, startEpoch); inc > 0.0 {
			totals[cName] += inc
		}
	}
	return totals
}

func sumCounterTotal(seriesList []Series, startEpoch float64) float64 {
	total := 0.0
	for _, s := range seriesList {
		if inc := CounterSeriesTotalIncrease(s, startEpoch); inc > 0.0 {
			total += inc
		}
	}
	return total
}

func countSnapshotWorkloadsByCluster(
	managerSnapshot map[string]any,
	startEpoch, endEpoch *float64,
) (map[string]int, map[string]int) {
	admitted := make(map[string]int)
	finished := make(map[string]int)
	if managerSnapshot == nil {
		return admitted, finished
	}

	for _, wl := range IterDeduplicatedKueueWorkloads(asMapSlice(managerSnapshot["workloads"])) {
		meta := asMap(wl["metadata"])
		st := asMap(wl["status"])
		cName := strings.TrimSpace(asString(st["clusterName"]))
		if cName == "" {
			continue
		}
		conds := make(map[string]map[string]any)
		for _, c := range asMapSlice(st["conditions"]) {
			if t := asString(c["type"]); t != "" {
				conds[t] = c
			}
		}
		cAdm := conds["Admitted"]
		cFin := conds["Finished"]
		isAdmitted := cAdm != nil && asString(cAdm["status"]) == "True"
		isFinished := cFin != nil && asString(cFin["status"]) == "True"
		if !isAdmitted && !isFinished {
			continue
		}

		finReason := strings.ToLower(asString(cFin["reason"]))
		finMsg := strings.ToLower(asString(cFin["message"]))
		isFailedFinish := false
		if isFinished {
			for _, tok := range failedFinishTokens {
				if strings.Contains(finReason, tok) || strings.Contains(finMsg, tok) {
					isFailedFinish = true
					break
				}
			}
		}
		wasAdmitted := isAdmitted || (isFinished && !isFailedFinish && (len(asMap(st["admission"])) > 0 || finReason == "succeeded"))

		var tAdm float64
		hasTAdm := false
		if isAdmitted {
			tAdm, hasTAdm = parseRFC3339Opt(cAdm["lastTransitionTime"])
		}
		if !hasTAdm {
			tAdm, hasTAdm = parseRFC3339Opt(meta["creationTimestamp"])
		}
		var tFin float64
		hasTFin := false
		if isFinished {
			tFin, hasTFin = parseRFC3339Opt(cFin["lastTransitionTime"])
		}

		if startEpoch != nil && isFinished && hasTFin && tFin <= *startEpoch {
			continue
		}
		if endEpoch != nil && hasTAdm && tAdm >= *endEpoch {
			continue
		}

		// Tolerate 1-second RFC3339 truncation on lastTransitionTime so first-second admissions are not dropped.
		if wasAdmitted {
			inWindowAdm := true
			if startEpoch != nil && hasTAdm && tAdm < math.Floor(*startEpoch)-1e-6 {
				inWindowAdm = false
			}
			if inWindowAdm {
				admitted[cName]++
			}
		}

		if isFinished {
			inWindowFin := true
			if startEpoch != nil && hasTFin && tFin <= *startEpoch {
				inWindowFin = false
			}
			if endEpoch != nil && hasTFin && tFin > *endEpoch+2.0 {
				inWindowFin = false
			}
			if inWindowFin {
				finished[cName]++
			}
		}
	}
	return admitted, finished
}

func intPtr(v int) *int { return &v }

func fmtOptInt(p *int) string {
	if p == nil {
		return "N/A"
	}
	return strconv.Itoa(*p)
}

// AggregateMultiKueueDispatchAndLoadBalance aggregates Section 1 dispatch, admission,
// completion, and eviction distribution across workers.
func AggregateMultiKueueDispatchAndLoadBalance(bundle *MultiKueueMetricsBundle) ([][]string, DispatchSummary) {
	mgrPromOK := bundle.Manager != nil && bundle.Manager.PrometheusError == ""
	var mgrRange map[string][]Series
	if mgrPromOK {
		mgrRange = bundle.Manager.RangeByName
	}
	_, hasMgrDispKey := mgrRange["multikueue_workloads_dispatched_total"]
	_, hasMgrAdmKey := mgrRange["multikueue_workloads_admitted_total"]
	hasMgrMKDispSeries := mgrPromOK && hasMgrDispKey
	hasMgrMKAdmSeries := mgrPromOK && hasMgrAdmKey

	mgrDisp := sumCounterByCluster(mgrRange["multikueue_workloads_dispatched_total"], bundle.StartEpoch, "cluster")
	mgrAdm := sumCounterByCluster(mgrRange["multikueue_workloads_admitted_total"], bundle.StartEpoch, "cluster")

	var mgrSnap map[string]any
	if bundle.Manager != nil {
		mgrSnap = bundle.Manager.Snapshot
	}
	startEp, endEp := bundle.StartEpoch, bundle.EndEpoch
	snapAdm, _ := countSnapshotWorkloadsByCluster(mgrSnap, &startEp, &endEp)
	hasMgrSnap := mgrSnap != nil

	workerNames := sortedWorkerKeys(bundle.Workers)
	perWorkerStats := make([]WorkerDispatchStat, 0, len(workerNames))
	totNodes := 0
	totMgrDisp := 0
	totMgrAdm := 0
	totWrkAdm := 0
	totWrkFin := 0
	totEvict := 0
	anyMgrDisp := false
	anyMgrAdm := false
	anyWrkProm := false

	for _, wName := range workerNames {
		payload := bundle.Workers[wName]
		isOffline := bundle.OfflineWorkers[wName]
		wNodes := len(asMapSlice(payload.Snapshot["nodes"]))
		wPromOK := payload.PrometheusError == "" && !(isOffline && len(payload.RangeByName) == 0)

		var wAdm, wFin, wEvict *int
		if wPromOK {
			anyWrkProm = true
			va := int(math.RoundToEven(sumCounterTotal(payload.RangeByName["kueue_admitted_workloads_total"], bundle.StartEpoch)))
			vf := int(math.RoundToEven(sumCounterTotal(payload.RangeByName["kueue_finished_workloads_total"], bundle.StartEpoch)))
			ve := int(math.RoundToEven(sumCounterTotal(payload.RangeByName["kueue_evicted_workloads_total"], bundle.StartEpoch)))
			wAdm, wFin, wEvict = intPtr(va), intPtr(vf), intPtr(ve)
			totWrkAdm += va
			totWrkFin += vf
			totEvict += ve
		}

		var mDisp, mAdm *int
		if hasMgrMKDispSeries {
			v := int(math.RoundToEven(mgrDisp[wName]))
			mDisp = intPtr(v)
			anyMgrDisp = true
			totMgrDisp += v
		}
		if hasMgrMKAdmSeries {
			v := int(math.RoundToEven(mgrAdm[wName]))
			mAdm = intPtr(v)
			anyMgrAdm = true
			totMgrAdm += v
		} else if hasMgrSnap {
			v := snapAdm[wName]
			mAdm = intPtr(v)
			anyMgrAdm = true
			totMgrAdm += v
		}

		totNodes += wNodes
		perWorkerStats = append(perWorkerStats, WorkerDispatchStat{
			Worker:              wName,
			Namespace:           payload.Namespace,
			Nodes:               wNodes,
			Offline:             isOffline,
			PrometheusAvailable: wPromOK,
			Dispatched:          mDisp,
			MgrAdmitted:         mAdm,
			WorkerAdmitted:      wAdm,
			WorkerFinished:      wFin,
			Evicted:             wEvict,
		})
	}

	var shareBasis string
	var denomShare int
	switch {
	case anyMgrAdm && totMgrAdm > 0:
		shareBasis = "mgrAdmitted"
		denomShare = totMgrAdm
	case totWrkFin > 0:
		shareBasis = "workerFinished"
		denomShare = totWrkFin
	case totWrkAdm > 0:
		shareBasis = "workerAdmitted"
		denomShare = totWrkAdm
	default:
		if anyMgrAdm {
			shareBasis = "mgrAdmitted"
		} else {
			shareBasis = "workerAdmitted"
		}
		denomShare = 0
	}

	rows := make([][]string, 0, len(perWorkerStats)+1)
	var basisCounts []int
	for i := range perWorkerStats {
		st := &perWorkerStats[i]
		var rawBasis *int
		switch shareBasis {
		case "mgrAdmitted":
			rawBasis = st.MgrAdmitted
		case "workerFinished":
			rawBasis = st.WorkerFinished
		default:
			rawBasis = st.WorkerAdmitted
		}
		basisVal := 0
		if rawBasis != nil {
			basisVal = *rawBasis
		}
		if rawBasis != nil || shareBasis == "mgrAdmitted" {
			basisCounts = append(basisCounts, basisVal)
		}
		if denomShare > 0 {
			st.SharePct = (float64(basisVal) / float64(denomShare)) * 100.0
		}

		var nodesCell string
		if st.Offline {
			if st.Nodes > 0 {
				nodesCell = fmt.Sprintf("%d (offline)", st.Nodes)
			} else {
				nodesCell = "offline"
			}
		} else {
			if st.Nodes > 0 {
				nodesCell = strconv.Itoa(st.Nodes)
			} else {
				nodesCell = "-"
			}
		}
		rows = append(rows, []string{
			st.Worker,
			st.Namespace,
			nodesCell,
			fmt.Sprintf("%s / %s", fmtOptInt(st.Dispatched), fmtOptInt(st.MgrAdmitted)),
			fmtOptInt(st.WorkerAdmitted),
			fmtOptInt(st.WorkerFinished),
			fmtOptInt(st.Evicted),
			fmt.Sprintf("%.1f%%", st.SharePct),
		})
	}

	totDispStr := "N/A"
	if anyMgrDisp {
		totDispStr = strconv.Itoa(totMgrDisp)
	}
	totMAdmStr := "N/A"
	if anyMgrAdm {
		totMAdmStr = strconv.Itoa(totMgrAdm)
	}
	totNodesStr := "-"
	if totNodes > 0 {
		totNodesStr = strconv.Itoa(totNodes)
	}
	totWAdmStr, totWFinStr, totEvStr := "N/A", "N/A", "N/A"
	if anyWrkProm {
		totWAdmStr = strconv.Itoa(totWrkAdm)
		totWFinStr = strconv.Itoa(totWrkFin)
		totEvStr = strconv.Itoa(totEvict)
	}
	totShareStr := "0.0%"
	if denomShare > 0 {
		totShareStr = "100.0%"
	}
	rows = append(rows, []string{
		fmt.Sprintf("FLEET TOTAL (%d workers)", len(perWorkerStats)),
		"-",
		totNodesStr,
		fmt.Sprintf("%s / %s", totDispStr, totMAdmStr),
		totWAdmStr,
		totWFinStr,
		totEvStr,
		totShareStr,
	})

	minW, maxW := 0, 0
	avgW := 0.0
	if len(basisCounts) > 0 {
		minW, maxW = basisCounts[0], basisCounts[0]
		sumB := 0
		for _, c := range basisCounts {
			if c < minW {
				minW = c
			}
			if c > maxW {
				maxW = c
			}
			sumB += c
		}
		avgW = float64(sumB) / float64(len(basisCounts))
	}

	summary := DispatchSummary{
		WorkerCount:          len(perWorkerStats),
		TotalNodes:           totNodes,
		TotalDispatched:      totMgrDisp,
		TotalManagerAdmitted: totMgrAdm,
		TotalWorkerAdmitted:  totWrkAdm,
		TotalWorkerFinished:  totWrkFin,
		TotalEvicted:         totEvict,
		ShareBasis:           shareBasis,
		MinWorkerAdmitted:    minW,
		MaxWorkerAdmitted:    maxW,
		AvgWorkerAdmitted:    avgW,
		Workers:              perWorkerStats,
	}
	return rows, summary
}

// ==============================================================================
// Section 3 & 4: Latencies, Evictions & Reclaims
// ==============================================================================

func mergeWorkerHistSeries(workers map[string]*ChamberMetricsPayload, useEnd bool) map[string][]Series {
	merged := make(map[string][]Series)
	for _, wName := range sortedWorkerKeys(workers) {
		payload := workers[wName]
		useQuotaReservedForAdm := len(payload.EndHistByName["kueue_admission_wait_time_seconds_bucket"]) == 0 &&
			len(payload.EndHistByName["kueue_quota_reserved_wait_time_seconds_bucket"]) > 0

		src := payload.StartHistByName
		if useEnd {
			src = payload.EndHistByName
		}
		for mname, seriesList := range src {
			if !mkHistSeriesNames[mname] {
				continue
			}
			targetName := mname
			if useQuotaReservedForAdm && strings.HasPrefix(mname, "kueue_quota_reserved_wait_time_seconds_") {
				targetName = strings.Replace(mname, "kueue_quota_reserved_wait_time_seconds_", "kueue_admission_wait_time_seconds_", 1)
			} else if useQuotaReservedForAdm && strings.HasPrefix(mname, "kueue_admission_wait_time_seconds_") {
				// Skip stale start_hist admission_wait series so they never collide with renamed quota_reserved.
				continue
			} else if !useQuotaReservedForAdm && strings.HasPrefix(mname, "kueue_quota_reserved_wait_time_seconds_") {
				continue
			}
			for _, rawS := range seriesList {
				metric := maps.Clone(rawS.Metric)
				if metric == nil {
					metric = make(map[string]string)
				}
				metric["kueue_optimizer_worker"] = wName
				if targetName != mname {
					if _, exists := metric["__name__"]; exists {
						metric["__name__"] = targetName
					}
				}
				var valCopy *SamplePair
				if rawS.Value != nil {
					v := *rawS.Value
					valCopy = &v
				}
				merged[targetName] = append(merged[targetName], Series{Metric: metric, Value: valCopy})
			}
		}
	}
	return merged
}

// AggregateWorkerAndManagerLatencies computes Section 3 wait and execution histograms across workers and manager.
func AggregateWorkerAndManagerLatencies(bundle *MultiKueueMetricsBundle) MultiKueueLatencies {
	mergedEnd := mergeWorkerHistSeries(bundle.Workers, true)
	mergedStart := mergeWorkerHistSeries(bundle.Workers, false)
	resetWarnings := make([]string, 0)

	workerWaitRows := ReportAggregatedWaitTimeByPriority(mergedEnd, mergedStart, "kueue_admission_wait_time_seconds", nil)
	workerExecRows := ReportAggregatedWaitTimeByPriority(mergedEnd, mergedStart, "kueue_execution_time_seconds", nil)

	perWorkerWaitRows := make([][]string, 0)
	for _, wName := range sortedWorkerKeys(bundle.Workers) {
		payload := bundle.Workers[wName]
		var wResets []string
		wRows := ReportAggregatedWaitTimeByPriority(
			payload.EndHistByName,
			payload.StartHistByName,
			"kueue_admission_wait_time_seconds",
			&wResets,
		)
		DetectHistogramResets(
			payload.EndHistByName,
			payload.StartHistByName,
			"kueue_execution_time_seconds",
			func(m map[string]string) string {
				if pc := strings.TrimSpace(m["priority_class"]); pc != "" {
					return pc
				}
				return "<none>"
			},
			&wResets,
		)
		for _, wr := range wRows {
			row := make([]string, 0, len(wr)+1)
			row = append(row, wName)
			row = append(row, wr...)
			perWorkerWaitRows = append(perWorkerWaitRows, row)
		}
		for _, warn := range wResets {
			appendUniqueString(&resetWarnings, fmt.Sprintf("%s: %s", wName, warn))
		}
	}

	mgrAdmRows := make([][]string, 0)
	mgrCheckRows := make([][]string, 0)
	if bundle.Manager != nil {
		var mgrResets []string
		mgrAdmRows = ReportAggregatedWaitTimeByPriority(
			bundle.Manager.EndHistByName,
			bundle.Manager.StartHistByName,
			"kueue_admission_wait_time_seconds",
			&mgrResets,
		)
		mgrCheckRows = ReportAggregatedWaitTimeByPriority(
			bundle.Manager.EndHistByName,
			bundle.Manager.StartHistByName,
			"kueue_admission_checks_wait_time_seconds",
			&mgrResets,
		)
		for _, warn := range mgrResets {
			appendUniqueString(&resetWarnings, fmt.Sprintf("manager: %s", warn))
		}
	}

	return MultiKueueLatencies{
		WorkerAdmissionWait:       workerWaitRows,
		WorkerExecutionTime:       workerExecRows,
		PerWorkerAdmissionWait:    perWorkerWaitRows,
		ManagerAdmissionWait:      mgrAdmRows,
		ManagerAdmissionCheckWait: mgrCheckRows,
		ResetWarnings:             resetWarnings,
	}
}

// AggregateWorkerEvictionsAndReclaims sums Section 4 eviction, reclaim, and preemption counters across workers.
func AggregateWorkerEvictionsAndReclaims(bundle *MultiKueueMetricsBundle) (fleetSummary [][]string, fleetBreakdown [][]string, perWorkerRows [][]string) {
	workerNames := sortedWorkerKeys(bundle.Workers)
	var perWorkerStats []EvictionsAndReclaimsStats
	perWorkerRows = make([][]string, 0, len(workerNames))

	for _, wName := range workerNames {
		payload := bundle.Workers[wName]
		isOffline := bundle.OfflineWorkers[wName]
		wPromOK := payload.PrometheusError == "" && !(isOffline && len(payload.RangeByName) == 0)
		if !wPromOK {
			perWorkerRows = append(perWorkerRows, []string{wName, payload.Namespace, "N/A", "N/A", "N/A", "N/A"})
			continue
		}
		wStats := ComputeEvictionsAndReclaimsStats(payload.RangeByName, bundle.StartEpoch)
		perWorkerStats = append(perWorkerStats, wStats)
		perWorkerRows = append(perWorkerRows, []string{
			wName,
			payload.Namespace,
			strconv.Itoa(int(math.RoundToEven(wStats.TotalEvictions))),
			strconv.Itoa(int(math.RoundToEven(wStats.TotalUniqueEvictions))),
			strconv.Itoa(int(math.RoundToEven(wStats.TotalReclaims))),
			strconv.Itoa(int(math.RoundToEven(wStats.TotalPreemptions))),
		})
	}

	fleetStats := MergeEvictionsAndReclaimsStats(perWorkerStats)
	fleetSummary, fleetBreakdown = FormatEvictionsAndReclaimsRows(fleetStats)
	return fleetSummary, fleetBreakdown, perWorkerRows
}

// AggregateManagerQuotaAndEvictions computes Sections 2b and 4b for the management cluster.
func AggregateManagerQuotaAndEvictions(bundle *MultiKueueMetricsBundle) (mgrQuota [][]string, mgrEvSum [][]string, mgrEvBrk [][]string) {
	if bundle.Manager == nil || bundle.Manager.PrometheusError != "" {
		return [][]string{}, [][]string{}, [][]string{}
	}
	endEpoch := bundle.EndEpoch
	mgrQuota = ReportAggregatedQuotaUtilization(bundle.Manager.RangeByName, bundle.StartEpoch, &endEpoch)
	mgrEvSum, mgrEvBrk = ReportAggregatedEvictionsAndReclaims(bundle.Manager.RangeByName, bundle.StartEpoch)
	return mgrQuota, mgrEvSum, mgrEvBrk
}
