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
	"sort"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type entityFlavorKey struct {
	entity string
	subKey string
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

func buildQuotaScopeRows(
	quotaMap quotaResourceMap,
	usageMap quotaResourceMap,
	scopePlural string,
	perEntityTag string,
	perEntityNote string,
	entityPrefix string,
	aggregateTotalsFn func(res string, ts float64, qByEntity, uByEntity map[string]float64) (float64, float64),
	zeroQuotaFallbackFn func(res string, ts float64, entity string) float64,
) [][]string {
	resources := make([]string, 0, len(quotaMap))
	for res := range quotaMap {
		resources = append(resources, res)
	}
	sort.Strings(resources)

	var rows [][]string
	for _, res := range resources {
		isBytes := res == "memory" || res == "ephemeral-storage"
		tsQuota := quotaMap[res]
		tsUsage := usageMap[res]

		timestamps := make([]float64, 0, len(tsQuota))
		for ts := range tsQuota {
			timestamps = append(timestamps, ts)
		}
		sort.Float64s(timestamps)

		var totalUtilSamples []float64
		var perEntityUtilSamples []float64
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
			for ef, qVal := range qEntries {
				qByEntity[ef.entity] += qVal
			}
			for ef, uVal := range uEntries {
				uByEntity[ef.entity] += uVal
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
			entities := make([]string, 0, len(entitySet))
			for e := range entitySet {
				entities = append(entities, e)
			}
			sort.Strings(entities)

			for _, entity := range entities {
				allEntitiesSeen[entity] = struct{}{}
				eQ := qByEntity[entity]
				eU := uByEntity[entity]
				perEntityUsedByName[entity] = append(perEntityUsedByName[entity], eU)
				perEntityQuotaByName[entity] = append(perEntityQuotaByName[entity], eQ)
				if eQ > 0 {
					activeEntitiesForRatio[entity] = struct{}{}
					ratio := (eU / eQ) * 100.0
					perEntityUtilSamples = append(perEntityUtilSamples, ratio)
					perEntityUtilByName[entity] = append(perEntityUtilByName[entity], ratio)
				} else if zeroQuotaFallbackFn != nil {
					if fbQ := zeroQuotaFallbackFn(res, ts, entity); fbQ > 0 {
						perEntityFallbackUtilByName[entity] = append(perEntityFallbackUtilByName[entity], (eU/fbQ)*100.0)
					}
				}
			}
		}

		if p50, p90, p99, avg, ok := schema.SummarizeSamples(totalUtilSamples); ok {
			avgU := meanSlice(totalUsedSamples)
			avgQ := meanSlice(totalQuotaSamples)
			rows = append(rows, []string{
				fmt.Sprintf("%s (All)", scopePlural),
				res,
				schema.FormatPct(p50),
				schema.FormatPct(p90),
				schema.FormatPct(p99),
				schema.FormatPct(avg),
				fmt.Sprintf("%s / %s", schema.FormatNum(avgU, "", isBytes), schema.FormatNum(avgQ, "", isBytes)),
			})
		}

		if len(activeEntitiesForRatio) > 1 && len(perEntityUtilSamples) > 0 {
			if p50, p90, p99, avg, ok := schema.SummarizeSamples(perEntityUtilSamples); ok {
				rows = append(rows, []string{
					fmt.Sprintf("%s (%s, n=%d)", scopePlural, perEntityTag, len(activeEntitiesForRatio)),
					res,
					schema.FormatPct(p50),
					schema.FormatPct(p90),
					schema.FormatPct(p99),
					schema.FormatPct(avg),
					perEntityNote,
				})
			}
		}

		sortedEntities := make([]string, 0, len(allEntitiesSeen))
		for e := range allEntitiesSeen {
			sortedEntities = append(sortedEntities, e)
		}
		sort.Strings(sortedEntities)

		for _, entity := range sortedEntities {
			eAvgU := meanSlice(perEntityUsedByName[entity])
			eAvgQ := meanSlice(perEntityQuotaByName[entity])
			if eP50, eP90, eP99, eAvg, ok := schema.SummarizeSamples(perEntityUtilByName[entity]); ok {
				rows = append(rows, []string{
					fmt.Sprintf("%s: %s", entityPrefix, entity),
					res,
					schema.FormatPct(eP50),
					schema.FormatPct(eP90),
					schema.FormatPct(eP99),
					schema.FormatPct(eAvg),
					fmt.Sprintf("%s / %s", schema.FormatNum(eAvgU, "", isBytes), schema.FormatNum(eAvgQ, "", isBytes)),
				})
			} else {
				usedQuotaStr := fmt.Sprintf("%s / %s", schema.FormatNum(eAvgU, "", isBytes), schema.FormatNum(eAvgQ, "", isBytes))
				if eAvgU > 0 {
					usedQuotaStr += " (borrowed)"
				}
				if fbP50, fbP90, fbP99, fbAvg, ok := schema.SummarizeSamples(perEntityFallbackUtilByName[entity]); ok {
					rows = append(rows, []string{
						fmt.Sprintf("%s: %s", entityPrefix, entity),
						res,
						fmt.Sprintf("%s (cohort)", schema.FormatPct(fbP50)),
						fmt.Sprintf("%s (cohort)", schema.FormatPct(fbP90)),
						fmt.Sprintf("%s (cohort)", schema.FormatPct(fbP99)),
						fmt.Sprintf("%s (cohort)", schema.FormatPct(fbAvg)),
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
) [][]string {
	cohortQByResTS := make(map[string]map[float64]map[string]float64, len(cohortQuotaMap))
	for res, tsMap := range cohortQuotaMap {
		resTSTotals := make(map[float64]map[string]float64, len(tsMap))
		for ts, entries := range tsMap {
			totals := make(map[string]float64)
			for ef, cVal := range entries {
				totals[ef.entity] += cVal
			}
			resTSTotals[ts] = totals
		}
		cohortQByResTS[res] = resTSTotals
	}

	cqTotals := func(res string, ts float64, qByCQ, uByCQ map[string]float64) (float64, float64) {
		totU := 0.0
		for _, u := range uByCQ {
			totU += u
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
		for cq := range cqs {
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
		for r := range coveredRoots {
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
		"per-queue ratio",
		"ClusterQueue",
		cqTotals,
		cqZeroQuotaFallback,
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
		for c, v := range qByCohort {
			if _, isRoot := roots[c]; isRoot {
				totQ += v
			}
		}
		for c, v := range uByCohort {
			if _, isRoot := roots[c]; isRoot {
				totU += v
			}
		}
		return totU, totQ
	}

	return buildQuotaScopeRows(
		cohortQuotaMap,
		cohortUsageMap,
		"Cohort Quotas",
		"Per-Cohort",
		"per-cohort ratio",
		"Cohort",
		cohortTotals,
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

// ReportAggregatedQuotaUtilization computes P50, P90, P99, and AVG utilization (%) of
// ClusterQueue and Cohort quotas per resource type (Section 5.1).
func ReportAggregatedQuotaUtilization(rangeByName map[string][]Series, start float64, end *float64) [][]string {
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

	indexAll := func(upperEnd *float64) (
		map[string]string,
		quotaResourceMap,
		quotaResourceMap,
		quotaResourceMap,
		quotaResourceMap,
		map[string]map[string]struct{},
		map[string]map[string]struct{},
	) {
		var cqUsageSeries []Series
		if len(cqUsageRaw) == 0 {
			cqUsageSeries = cqResvRaw
		} else if len(cqResvRaw) == 0 {
			cqUsageSeries = cqUsageRaw
		} else {
			covered := make(map[cqFlvRes]struct{}, len(cqUsageRaw))
			for _, s := range cqUsageRaw {
				if seriesHasInWindowSample(s, start, upperEnd) {
					covered[cqFlvRes{
						cq:  strings.TrimSpace(s.Metric["cluster_queue"]),
						flv: strings.TrimSpace(s.Metric["flavor"]),
						res: strings.TrimSpace(s.Metric["resource"]),
					}] = struct{}{}
				}
			}
			cqUsageSeries = make([]Series, len(cqUsageRaw), len(cqUsageRaw)+len(cqResvRaw))
			copy(cqUsageSeries, cqUsageRaw)
			for _, s := range cqResvRaw {
				key := cqFlvRes{
					cq:  strings.TrimSpace(s.Metric["cluster_queue"]),
					flv: strings.TrimSpace(s.Metric["flavor"]),
					res: strings.TrimSpace(s.Metric["resource"]),
				}
				if _, ok := covered[key]; !ok {
					cqUsageSeries = append(cqUsageSeries, s)
				}
			}
		}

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
				cqCohU, _ := indexQuotaSeriesByResource(cqUsageSeries, start, "cohort", upperEnd, true, nil, false)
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
					if cohq[res] == nil {
						cohq[res] = make(map[float64]map[entityFlavorKey]float64)
					}
					for ts, entries := range cqCohQ[res] {
						for ef, val := range entries {
							if _, ok := missingC[ef.entity]; ok {
								if cohq[res][ts] == nil {
									cohq[res][ts] = make(map[entityFlavorKey]float64)
								}
								putMaxQuotaSample(cohq[res][ts], ef, val)
							}
						}
					}
					if cohu[res] == nil {
						cohu[res] = make(map[float64]map[entityFlavorKey]float64)
					}
					for ts, entries := range cqCohU[res] {
						for ef, val := range entries {
							if _, ok := missingC[ef.entity]; ok {
								if cohsU[res] == nil {
									cohsU[res] = make(map[string]struct{})
								}
								cohsU[res][ef.entity] = struct{}{}
								if cohu[res][ts] == nil {
									cohu[res][ts] = make(map[entityFlavorKey]float64)
								}
								putMaxQuotaSample(cohu[res][ts], ef, val)
							}
						}
					}
				}
			}
		} else {
			cohq, cohsQ = indexQuotaSeriesByResource(cqQuotaSeries, start, "cohort", upperEnd, true, nil, false)
			cohu, cohsU = indexQuotaSeriesByResource(cqUsageSeries, start, "cohort", upperEnd, true, nil, false)
		}
		return cohortByName, cqq, cqu, cohq, cohu, cohsQ, cohsU
	}

	cqCohortByName, cqQuotaMap, cqUsageMap, cohortQuotaMap, cohortUsageMap, allCohortsQ, allCohortsU := indexAll(end)
	if end != nil && !hasAnyQuotaSamples(cqQuotaMap) && !hasAnyQuotaSamples(cohortQuotaMap) {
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
	for res, names := range allCohortsQ {
		if allCohortsByRes[res] == nil {
			allCohortsByRes[res] = make(map[string]struct{})
		}
		for c := range names {
			allCohortsByRes[res][c] = struct{}{}
		}
	}
	for res, names := range allCohortsU {
		if allCohortsByRes[res] == nil {
			allCohortsByRes[res] = make(map[string]struct{})
		}
		for c := range names {
			allCohortsByRes[res][c] = struct{}{}
		}
	}

	rows := buildCQQuotaRows(cqQuotaMap, cqUsageMap, cohortQuotaMap, cqCohortByName, allCohortsByRes, cohortParentMap)
	rows = append(rows, buildCohortQuotaRows(cohortQuotaMap, cohortUsageMap, allCohortsByRes, cohortParentMap)...)
	if rows == nil {
		return [][]string{}
	}
	return rows
}
