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

type entityFlavorKey struct {
	entity string
	subKey string
}

func sortedEntityFlavorKeys(m map[entityFlavorKey]float64) []entityFlavorKey {
	return slices.SortedFunc(maps.Keys(m), func(a, b entityFlavorKey) int {
		return cmp.Or(cmp.Compare(a.entity, b.entity), cmp.Compare(a.subKey, b.subKey))
	})
}

type quotaResourceMap map[string]map[float64]map[entityFlavorKey]float64

func putMaxQuotaSample(bucket map[entityFlavorKey]float64, key entityFlavorKey, val float64) {
	if prev, ok := bucket[key]; !ok || val > prev {
		bucket[key] = val
	}
}

func indexQuotaSeriesByResource(
	seriesList []Series,
	start float64,
	primaryLabel string,
	end *float64,
	secondaryFromCQFlavor bool,
	recordCQCohort map[string]string,
	overwriteCQCohort bool,
) (quotaResourceMap, map[string]map[string]struct{}) {
	resMap := make(quotaResourceMap)
	entitiesByRes := make(map[string]map[string]struct{})

	for _, s := range seriesList {
		res := strings.TrimSpace(s.Metric["resource"])
		entity := strings.TrimSpace(s.Metric[primaryLabel])
		flv := strings.TrimSpace(s.Metric["flavor"])
		if res == "" || entity == "" {
			continue
		}
		if recordCQCohort != nil {
			cohortLbl := strings.TrimSpace(s.Metric["cohort"])
			if cohortLbl != "" {
				if _, exists := recordCQCohort[entity]; overwriteCQCohort || !exists {
					recordCQCohort[entity] = cohortLbl
				}
			}
		}
		if entitiesByRes[res] == nil {
			entitiesByRes[res] = make(map[string]struct{})
		}
		entitiesByRes[res][entity] = struct{}{}

		if resMap[res] == nil {
			resMap[res] = make(map[float64]map[entityFlavorKey]float64)
		}
		resTSMap := resMap[res]
		subKey := flv
		if secondaryFromCQFlavor {
			subKey = strings.TrimSpace(s.Metric["cluster_queue"]) + ":" + flv
		}
		efKey := entityFlavorKey{entity: entity, subKey: subKey}
		for _, sp := range s.Values {
			ts := sp.Timestamp
			val, err := strconv.ParseFloat(strings.TrimSpace(sp.Value), 64)
			if err != nil || math.IsNaN(ts) || math.IsInf(ts, 0) || math.IsNaN(val) || math.IsInf(val, 0) {
				continue
			}
			if ts >= start-1e-9 && (end == nil || ts <= *end+1e-9) {
				bucket := resTSMap[ts]
				if bucket == nil {
					bucket = make(map[entityFlavorKey]float64)
					resTSMap[ts] = bucket
				}
				putMaxQuotaSample(bucket, efKey, val)
			}
		}
	}
	return resMap, entitiesByRes
}

func resolveRootCohort(cohortName string, cohortParentMap map[string]string, knownCohorts map[string]struct{}) string {
	cur := cohortName
	best := ""
	if _, ok := knownCohorts[cur]; ok {
		best = cur
	}
	visited := make(map[string]struct{})
	for cur != "" {
		if _, seen := visited[cur]; seen {
			break
		}
		visited[cur] = struct{}{}
		if _, ok := knownCohorts[cur]; ok {
			best = cur
		}
		cur = cohortParentMap[cur]
	}
	return best
}

// ResourceFairness holds Jain's fairness index across active ClusterQueues' time-averaged
// utilization for one resource type.
type ResourceFairness struct {
	Resource          string  `json:"resource"`
	ActiveCQCount     int     `json:"activeCQCount"`
	JainFairnessIndex float64 `json:"jainFairnessIndex"`
}

// FairnessSummary holds Jain's fairness index results across all resources.
type FairnessSummary struct {
	ByResource []ResourceFairness `json:"byResource"`
}

// JainFairnessIndex computes Jain's fairness index: (sum x_i)^2 / (n * sum x_i^2)
// across non-negative finite values. Returns 0 when empty, and 1.0 when all values are 0.
func JainFairnessIndex(vals []float64) float64 {
	var finite []float64
	for _, v := range vals {
		if isFiniteFloat(v) && v >= 0.0 {
			finite = append(finite, v)
		}
	}
	n := len(finite)
	if n == 0 {
		return 0.0
	}
	sum := 0.0
	sumSq := 0.0
	for _, v := range finite {
		sum += v
		sumSq += v * v
	}
	if sumSq == 0.0 {
		return 1.0
	}
	return (sum * sum) / (float64(n) * sumSq)
}

func buildQuotaScopeRows(
	quotaMap quotaResourceMap,
	usageMap quotaResourceMap,
	scopePlural string,
	perEntityTag string,
	perEntityNote string,
	entityPrefix string,
	aggregateTotalsFn func(res string, ts float64, qByEntity, uByEntity map[string]float64) (float64, float64),
	zeroQuotaFallbackFn func(res string, ts float64, entity string) float64,
	pendingDemandFn func(res, entity string) bool,
	fairnessOut *[]ResourceFairness,
) [][]string {
	resources := slices.Sorted(maps.Keys(quotaMap))

	var rows [][]string
	for _, res := range resources {
		isBytes := res == "memory" || res == "ephemeral-storage"
		tsQuota := quotaMap[res]
		tsUsage := usageMap[res]

		timestamps := slices.Sorted(maps.Keys(tsQuota))

		var totalUtilSamples []float64
		perEntityUtilByName := make(map[string][]float64)
		perEntityFallbackUtilByName := make(map[string][]float64)
		perEntityUsedByName := make(map[string][]float64)
		perEntityQuotaByName := make(map[string][]float64)
		allEntitiesSeen := make(map[string]struct{})
		activeEntitiesForRatio := make(map[string]struct{})
		var totalUsedSamples []float64
		var totalQuotaSamples []float64

		for _, ts := range timestamps {
			qEntries := tsQuota[ts]
			uEntries := tsUsage[ts]

			qByEntity := make(map[string]float64)
			uByEntity := make(map[string]float64)
			for _, ef := range sortedEntityFlavorKeys(qEntries) {
				qByEntity[ef.entity] += qEntries[ef]
			}
			for _, ef := range sortedEntityFlavorKeys(uEntries) {
				uByEntity[ef.entity] += uEntries[ef]
			}

			totU, totQ := aggregateTotalsFn(res, ts, qByEntity, uByEntity)
			if totQ > 0 {
				totalUtilSamples = append(totalUtilSamples, (totU/totQ)*100.0)
				totalUsedSamples = append(totalUsedSamples, totU)
				totalQuotaSamples = append(totalQuotaSamples, totQ)
			}

			entitySet := make(map[string]struct{}, len(qByEntity)+len(uByEntity))
			for e := range qByEntity {
				entitySet[e] = struct{}{}
			}
			for e := range uByEntity {
				entitySet[e] = struct{}{}
			}
			entities := slices.Sorted(maps.Keys(entitySet))

			for _, entity := range entities {
				allEntitiesSeen[entity] = struct{}{}
				eQ := qByEntity[entity]
				eU := uByEntity[entity]
				perEntityUsedByName[entity] = append(perEntityUsedByName[entity], eU)
				perEntityQuotaByName[entity] = append(perEntityQuotaByName[entity], eQ)
				if eQ > 0 {
					activeEntitiesForRatio[entity] = struct{}{}
					ratio := (eU / eQ) * 100.0
					perEntityUtilByName[entity] = append(perEntityUtilByName[entity], ratio)
				} else if zeroQuotaFallbackFn != nil {
					if fbQ := zeroQuotaFallbackFn(res, ts, entity); fbQ > 0 {
						perEntityFallbackUtilByName[entity] = append(perEntityFallbackUtilByName[entity], (eU/fbQ)*100.0)
					}
				}
			}
		}

		if totStats := schema.CalcSummaryStats(totalUtilSamples); totStats.Count > 0 {
			avgU := meanSlice(totalUsedSamples)
			avgQ := meanSlice(totalQuotaSamples)
			rows = append(rows, []string{
				fmt.Sprintf("%s (All)", scopePlural),
				res,
				schema.FormatPct(totStats.P50),
				schema.FormatPct(totStats.P90),
				schema.FormatPct(totStats.P99),
				schema.FormatPct(totStats.Avg),
				schema.FormatPct(totStats.Max),
				fmt.Sprintf("%s / %s", schema.FormatNum(avgU, "", isBytes), schema.FormatNum(avgQ, "", isBytes)),
			})
		}

		// Compute time-averaged utilization per active entity first, then summarize
		// (P50 / P90 / P99 / AVG / MAX) across nominal-quota entities so entities with
		// different sample counts receive equal weight. For Jain's fairness index, include
		// only entities that had actual demand during the window (usage > 0 or pending > 0)
		// and require at least 2 competing entities (suppressing vacuous n=1 and idle-CQ noise).
		activeEntitiesSorted := slices.Sorted(maps.Keys(activeEntitiesForRatio))
		entityTimeAvgs := make([]float64, 0, len(activeEntitiesSorted))
		demandTimeAvgs := make([]float64, 0, len(activeEntitiesSorted))
		for _, entity := range activeEntitiesSorted {
			if samples := perEntityUtilByName[entity]; len(samples) > 0 {
				avgUtil := meanSlice(samples)
				entityTimeAvgs = append(entityTimeAvgs, avgUtil)
				if avgUtil > 0 || (pendingDemandFn != nil && pendingDemandFn(res, entity)) {
					demandTimeAvgs = append(demandTimeAvgs, avgUtil)
				}
			}
		}
		if fairnessOut != nil && len(demandTimeAvgs) >= 2 {
			*fairnessOut = append(*fairnessOut, ResourceFairness{
				Resource:          res,
				ActiveCQCount:     len(demandTimeAvgs),
				JainFairnessIndex: JainFairnessIndex(demandTimeAvgs),
			})
		}
		if len(entityTimeAvgs) > 1 {
			if entStats := schema.CalcSummaryStats(entityTimeAvgs); entStats.Count > 0 {
				rows = append(rows, []string{
					fmt.Sprintf("%s (%s, n=%d)", scopePlural, perEntityTag, len(entityTimeAvgs)),
					res,
					schema.FormatPct(entStats.P50),
					schema.FormatPct(entStats.P90),
					schema.FormatPct(entStats.P99),
					schema.FormatPct(entStats.Avg),
					schema.FormatPct(entStats.Max),
					perEntityNote,
				})
			}
		}

		sortedEntities := slices.Sorted(maps.Keys(allEntitiesSeen))

		for _, entity := range sortedEntities {
			eAvgU := meanSlice(perEntityUsedByName[entity])
			eAvgQ := meanSlice(perEntityQuotaByName[entity])
			if eStats := schema.CalcSummaryStats(perEntityUtilByName[entity]); eStats.Count > 0 {
				rows = append(rows, []string{
					fmt.Sprintf("%s: %s", entityPrefix, entity),
					res,
					schema.FormatPct(eStats.P50),
					schema.FormatPct(eStats.P90),
					schema.FormatPct(eStats.P99),
					schema.FormatPct(eStats.Avg),
					schema.FormatPct(eStats.Max),
					fmt.Sprintf("%s / %s", schema.FormatNum(eAvgU, "", isBytes), schema.FormatNum(eAvgQ, "", isBytes)),
				})
			} else {
				usedQuotaStr := fmt.Sprintf("%s / %s", schema.FormatNum(eAvgU, "", isBytes), schema.FormatNum(eAvgQ, "", isBytes))
				if eAvgU > 0 {
					usedQuotaStr += " (borrowed)"
				}
				if fbStats := schema.CalcSummaryStats(perEntityFallbackUtilByName[entity]); fbStats.Count > 0 {
					rows = append(rows, []string{
						fmt.Sprintf("%s: %s", entityPrefix, entity),
						res,
						fmt.Sprintf("%s (cohort)", schema.FormatPct(fbStats.P50)),
						fmt.Sprintf("%s (cohort)", schema.FormatPct(fbStats.P90)),
						fmt.Sprintf("%s (cohort)", schema.FormatPct(fbStats.P99)),
						fmt.Sprintf("%s (cohort)", schema.FormatPct(fbStats.Avg)),
						fmt.Sprintf("%s (cohort)", schema.FormatPct(fbStats.Max)),
						usedQuotaStr,
					})
				} else {
					rows = append(rows, []string{
						fmt.Sprintf("%s: %s", entityPrefix, entity),
						res,
						"N/A (0 quota)",
						"N/A (0 quota)",
						"N/A (0 quota)",
						"N/A (0 quota)",
						"N/A (0 quota)",
						usedQuotaStr,
					})
				}
			}
		}
	}
	return rows
}

func meanSlice(xs []float64) float64 {
	if len(xs) == 0 {
		return 0.0
	}
	sum := 0.0
	for _, v := range xs {
		sum += v
	}
	return sum / float64(len(xs))
}

func buildCQQuotaRows(
	cqQuotaMap quotaResourceMap,
	cqUsageMap quotaResourceMap,
	cohortQuotaMap quotaResourceMap,
	cqCohortByName map[string]string,
	allCohortsByRes map[string]map[string]struct{},
	cohortParentMap map[string]string,
	pendingDemandFn func(res, entity string) bool,
	fairnessOut *[]ResourceFairness,
) [][]string {
	cohortQByResTS := make(map[string]map[float64]map[string]float64, len(cohortQuotaMap))
	for res, tsMap := range cohortQuotaMap {
		resTSTotals := make(map[float64]map[string]float64, len(tsMap))
		for ts, entries := range tsMap {
			totals := make(map[string]float64)
			for _, ef := range sortedEntityFlavorKeys(entries) {
				totals[ef.entity] += entries[ef]
			}
			resTSTotals[ts] = totals
		}
		cohortQByResTS[res] = resTSTotals
	}

	cqTotals := func(res string, ts float64, qByCQ, uByCQ map[string]float64) (float64, float64) {
		totU := 0.0
		for _, cq := range slices.Sorted(maps.Keys(uByCQ)) {
			totU += uByCQ[cq]
		}
		knownCohorts := allCohortsByRes[res]
		qByCohortTS := cohortQByResTS[res][ts]
		standaloneQ := 0.0
		cqQByRoot := make(map[string]float64)
		coveredRoots := make(map[string]struct{})

		cqs := make(map[string]struct{}, len(qByCQ)+len(uByCQ))
		for cq := range qByCQ {
			cqs[cq] = struct{}{}
		}
		for cq := range uByCQ {
			cqs[cq] = struct{}{}
		}
		for _, cq := range slices.Sorted(maps.Keys(cqs)) {
			cName := cqCohortByName[cq]
			rootC := ""
			if cName != "" {
				rootC = resolveRootCohort(cName, cohortParentMap, knownCohorts)
			}
			if rootC != "" {
				coveredRoots[rootC] = struct{}{}
				cqQByRoot[rootC] += qByCQ[cq]
			} else {
				standaloneQ += qByCQ[cq]
			}
		}
		totQ := standaloneQ
		for _, r := range slices.Sorted(maps.Keys(coveredRoots)) {
			totQ += math.Max(qByCohortTS[r], cqQByRoot[r])
		}
		return totU, totQ
	}

	cqZeroQuotaFallback := func(res string, ts float64, cq string) float64 {
		parentCohort := cqCohortByName[cq]
		if parentCohort == "" {
			return 0.0
		}
		qByCohortTS := cohortQByResTS[res][ts]
		if directQ := qByCohortTS[parentCohort]; directQ > 0 {
			return directQ
		}
		rootC := resolveRootCohort(parentCohort, cohortParentMap, allCohortsByRes[res])
		if rootC != "" {
			return qByCohortTS[rootC]
		}
		return 0.0
	}

	return buildQuotaScopeRows(
		cqQuotaMap,
		cqUsageMap,
		"ClusterQueue Quotas",
		"Per-CQ",
		"per-CQ time-avg usage",
		"ClusterQueue",
		cqTotals,
		cqZeroQuotaFallback,
		pendingDemandFn,
		fairnessOut,
	)
}

func buildCohortQuotaRows(
	cohortQuotaMap quotaResourceMap,
	cohortUsageMap quotaResourceMap,
	allCohortsByRes map[string]map[string]struct{},
	cohortParentMap map[string]string,
) [][]string {
	rootCohortsByRes := make(map[string]map[string]struct{}, len(cohortQuotaMap))
	for res := range cohortQuotaMap {
		cohortsForRes := allCohortsByRes[res]
		roots := make(map[string]struct{})
		for c := range cohortsForRes {
			parent := cohortParentMap[c]
			if parent == "" {
				roots[c] = struct{}{}
			} else if _, inRes := cohortsForRes[parent]; !inRes {
				roots[c] = struct{}{}
			}
		}
		if len(roots) == 0 {
			for c := range cohortsForRes {
				roots[c] = struct{}{}
			}
		}
		rootCohortsByRes[res] = roots
	}

	cohortTotals := func(res string, _ float64, qByCohort, uByCohort map[string]float64) (float64, float64) {
		roots := rootCohortsByRes[res]
		totQ := 0.0
		totU := 0.0
		for _, c := range slices.Sorted(maps.Keys(qByCohort)) {
			if _, isRoot := roots[c]; isRoot {
				totQ += qByCohort[c]
			}
		}
		for _, c := range slices.Sorted(maps.Keys(uByCohort)) {
			if _, isRoot := roots[c]; isRoot {
				totU += uByCohort[c]
			}
		}
		return totU, totQ
	}

	return buildQuotaScopeRows(
		cohortQuotaMap,
		cohortUsageMap,
		"Cohort Quotas",
		"Per-Cohort",
		"per-cohort time-avg resv",
		"Cohort",
		cohortTotals,
		nil,
		nil,
		nil,
	)
}

func seriesHasInWindowSample(s Series, start float64, end *float64) bool {
	for _, sp := range s.Values {
		ts := sp.Timestamp
		val, err := strconv.ParseFloat(strings.TrimSpace(sp.Value), 64)
		if err != nil || math.IsNaN(ts) || math.IsInf(ts, 0) || math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}
		if ts >= start-1e-9 && (end == nil || ts <= *end+1e-9) {
			return true
		}
	}
	return false
}

func hasAnyQuotaSamples(m quotaResourceMap) bool {
	for _, tsMap := range m {
		if len(tsMap) > 0 {
			return true
		}
	}
	return false
}

// ReportAggregatedQuotaUtilizationWithFairness computes P50, P90, P99, AVG, and MAX utilization (%)
// of ClusterQueue (admitted usage) and Cohort (subtree reservations) quotas per resource type
// (Section 5.1), along with Jain's fairness index across active ClusterQueues' time-averaged utilization.
func ReportAggregatedQuotaUtilizationWithFairness(
	rangeByName map[string][]Series,
	start float64,
	end *float64,
) ([][]string, FairnessSummary) {
	cqQuotaSeries := rangeByName["kueue_cluster_queue_nominal_quota"]
	cqUsageRaw := rangeByName["kueue_cluster_queue_resource_usage"]
	cqResvRaw := rangeByName["kueue_cluster_queue_resource_reservation"]

	cohortQuotaSeries := rangeByName["kueue_cohort_subtree_quota"]
	cohortUsageSeries := rangeByName["kueue_cohort_subtree_resource_reservations"]

	type cqFlvRes struct {
		cq  string
		flv string
		res string
	}

	mergePrimaryWithFallback := func(primary, fallback []Series, upperEnd *float64) []Series {
		if len(primary) == 0 {
			return fallback
		}
		if len(fallback) == 0 {
			return primary
		}
		covered := make(map[cqFlvRes]struct{}, len(primary))
		for _, s := range primary {
			if seriesHasInWindowSample(s, start, upperEnd) {
				covered[cqFlvRes{
					cq:  strings.TrimSpace(s.Metric["cluster_queue"]),
					flv: strings.TrimSpace(s.Metric["flavor"]),
					res: strings.TrimSpace(s.Metric["resource"]),
				}] = struct{}{}
			}
		}
		merged := make([]Series, len(primary), len(primary)+len(fallback))
		copy(merged, primary)
		for _, s := range fallback {
			key := cqFlvRes{
				cq:  strings.TrimSpace(s.Metric["cluster_queue"]),
				flv: strings.TrimSpace(s.Metric["flavor"]),
				res: strings.TrimSpace(s.Metric["resource"]),
			}
			if _, ok := covered[key]; !ok {
				merged = append(merged, s)
			}
		}
		return merged
	}

	indexAll := func(upperEnd *float64) (
		map[string]string,
		quotaResourceMap,
		quotaResourceMap,
		quotaResourceMap,
		quotaResourceMap,
		map[string]map[string]struct{},
		map[string]map[string]struct{},
	) {
		// CQ rows measure usage (falling back to reservation only if usage is absent).
		cqUsageSeries := mergePrimaryWithFallback(cqUsageRaw, cqResvRaw, upperEnd)
		// Cohort fallback rows measure reservations (falling back to usage only if reservation is absent).
		cqResvForCohortFallback := mergePrimaryWithFallback(cqResvRaw, cqUsageRaw, upperEnd)

		cohortByName := make(map[string]string)
		cqq, _ := indexQuotaSeriesByResource(cqQuotaSeries, start, "cluster_queue", upperEnd, false, cohortByName, true)
		cqu, _ := indexQuotaSeriesByResource(cqUsageSeries, start, "cluster_queue", upperEnd, false, cohortByName, false)

		var cohq, cohu quotaResourceMap
		var cohsQ, cohsU map[string]map[string]struct{}

		if len(cohortQuotaSeries) > 0 {
			cohq, cohsQ = indexQuotaSeriesByResource(cohortQuotaSeries, start, "cohort", upperEnd, false, nil, false)
			cohu, cohsU = indexQuotaSeriesByResource(cohortUsageSeries, start, "cohort", upperEnd, false, nil, false)

			hasMissingCohort := false
			for _, s := range cqQuotaSeries {
				cLbl := strings.TrimSpace(s.Metric["cohort"])
				rLbl := strings.TrimSpace(s.Metric["resource"])
				if cLbl != "" && rLbl != "" {
					if _, ok := cohsQ[rLbl][cLbl]; !ok {
						hasMissingCohort = true
						break
					}
				}
			}
			if hasMissingCohort {
				cqCohQ, cqCohsQ := indexQuotaSeriesByResource(cqQuotaSeries, start, "cohort", upperEnd, true, nil, false)
				cqCohU, _ := indexQuotaSeriesByResource(cqResvForCohortFallback, start, "cohort", upperEnd, true, nil, false)
				for res, cNames := range cqCohsQ {
					missingC := make(map[string]struct{})
					for c := range cNames {
						if _, ok := cohsQ[res][c]; !ok {
							missingC[c] = struct{}{}
						}
					}
					if len(missingC) == 0 {
						continue
					}
					if cohsQ[res] == nil {
						cohsQ[res] = make(map[string]struct{})
					}
					for c := range missingC {
						cohsQ[res][c] = struct{}{}
					}
					mergeMissing := func(dst, src quotaResourceMap, track map[string]map[string]struct{}) {
						if dst[res] == nil {
							dst[res] = make(map[float64]map[entityFlavorKey]float64)
						}
						for ts, entries := range src[res] {
							for ef, val := range entries {
								if _, ok := missingC[ef.entity]; !ok {
									continue
								}
								if track != nil {
									if track[res] == nil {
										track[res] = make(map[string]struct{})
									}
									track[res][ef.entity] = struct{}{}
								}
								if dst[res][ts] == nil {
									dst[res][ts] = make(map[entityFlavorKey]float64)
								}
								putMaxQuotaSample(dst[res][ts], ef, val)
							}
						}
					}
					mergeMissing(cohq, cqCohQ, nil)
					mergeMissing(cohu, cqCohU, cohsU)
				}
			}
		} else {
			cohq, cohsQ = indexQuotaSeriesByResource(cqQuotaSeries, start, "cohort", upperEnd, true, nil, false)
			cohu, cohsU = indexQuotaSeriesByResource(cqResvForCohortFallback, start, "cohort", upperEnd, true, nil, false)
		}
		return cohortByName, cqq, cqu, cohq, cohu, cohsQ, cohsU
	}

	effectiveEnd := end
	cqCohortByName, cqQuotaMap, cqUsageMap, cohortQuotaMap, cohortUsageMap, allCohortsQ, allCohortsU := indexAll(effectiveEnd)
	if effectiveEnd != nil && !hasAnyQuotaSamples(cqQuotaMap) && !hasAnyQuotaSamples(cohortQuotaMap) {
		effectiveEnd = nil
		cqCohortByName, cqQuotaMap, cqUsageMap, cohortQuotaMap, cohortUsageMap, allCohortsQ, allCohortsU = indexAll(nil)
	}

	cohortParentMap := make(map[string]string)
	for _, s := range rangeByName["kueue_cohort_info"] {
		cName := strings.TrimSpace(s.Metric["cohort"])
		pName := strings.TrimSpace(s.Metric["parent_cohort"])
		if cName != "" {
			cohortParentMap[cName] = pName
		}
	}

	allCohortsByRes := make(map[string]map[string]struct{})
	for _, src := range []map[string]map[string]struct{}{allCohortsQ, allCohortsU} {
		for res, names := range src {
			if allCohortsByRes[res] == nil {
				allCohortsByRes[res] = make(map[string]struct{})
			}
			maps.Copy(allCohortsByRes[res], names)
		}
	}

	// Track per-resource pending demand from kueue_cluster_queue_resource_pending per CQ (strictly
	// from finite in-window samples) so a CQ with pending CPU jobs is NOT falsely pulled into
	// unrelated GPU/TPU Jain's Fairness Index calculations. Always also index kueue_pending_workloads
	// so we fall back cleanly for:
	//   - resource == "pods" (upstream Kueue never populates resource="pods" in resource_pending),
	//   - CQs with no in-window kueue_cluster_queue_resource_pending samples, and
	//   - legacy Kueue versions that omit kueue_cluster_queue_resource_pending altogether.
	cqsWithPendingByRes := make(map[string]map[string]bool)
	cqsWithResPendingByResInWindow := make(map[string]map[string]bool)
	cqsWithAnyResPendingPos := make(map[string]bool)
	for _, s := range rangeByName["kueue_cluster_queue_resource_pending"] {
		cqName := strings.TrimSpace(s.Metric["cluster_queue"])
		resName := strings.TrimSpace(s.Metric["resource"])
		if cqName == "" || resName == "" {
			continue
		}
		for _, pt := range s.Values {
			if pt.Timestamp < start-1e-9 {
				continue
			}
			if effectiveEnd != nil && pt.Timestamp > *effectiveEnd+1e-9 {
				continue
			}
			val, err := strconv.ParseFloat(pt.Value, 64)
			if err != nil || !isFiniteFloat(val) {
				continue
			}
			if cqsWithResPendingByResInWindow[resName] == nil {
				cqsWithResPendingByResInWindow[resName] = make(map[string]bool)
			}
			cqsWithResPendingByResInWindow[resName][cqName] = true
			if val > 0 {
				cqsWithAnyResPendingPos[cqName] = true
				if cqsWithPendingByRes[resName] == nil {
					cqsWithPendingByRes[resName] = make(map[string]bool)
				}
				cqsWithPendingByRes[resName][cqName] = true
				break
			}
		}
	}
	cqsWithAnyPending := make(map[string]bool)
	for _, s := range rangeByName["kueue_pending_workloads"] {
		cqName := strings.TrimSpace(s.Metric["cluster_queue"])
		if cqName == "" {
			continue
		}
		for _, pt := range s.Values {
			if pt.Timestamp < start-1e-9 {
				continue
			}
			if effectiveEnd != nil && pt.Timestamp > *effectiveEnd+1e-9 {
				continue
			}
			val, err := strconv.ParseFloat(pt.Value, 64)
			if err == nil && isFiniteFloat(val) && val > 0 {
				cqsWithAnyPending[cqName] = true
				break
			}
		}
	}
	pendingDemandFn := func(res, entity string) bool {
		if res == "pods" {
			return cqsWithPendingByRes[res][entity] || cqsWithAnyPending[entity]
		}
		if cqsWithResPendingByResInWindow[res][entity] || cqsWithAnyResPendingPos[entity] {
			return cqsWithPendingByRes[res][entity]
		}
		return cqsWithAnyPending[entity]
	}

	fairnessByRes := make([]ResourceFairness, 0)
	rows := buildCQQuotaRows(cqQuotaMap, cqUsageMap, cohortQuotaMap, cqCohortByName, allCohortsByRes, cohortParentMap, pendingDemandFn, &fairnessByRes)
	rows = append(rows, buildCohortQuotaRows(cohortQuotaMap, cohortUsageMap, allCohortsByRes, cohortParentMap)...)
	if rows == nil {
		rows = [][]string{}
	}
	return rows, FairnessSummary{ByResource: fairnessByRes}
}

// ReportAggregatedQuotaUtilization computes P50, P90, P99, AVG, and MAX utilization (%) of
// ClusterQueue and Cohort quotas per resource type (Section 5.1).
func ReportAggregatedQuotaUtilization(rangeByName map[string][]Series, start float64, end *float64) [][]string {
	rows, _ := ReportAggregatedQuotaUtilizationWithFairness(rangeByName, start, end)
	return rows
}
