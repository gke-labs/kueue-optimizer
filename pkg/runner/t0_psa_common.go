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

package runner

import (
	"fmt"
	"math"
	"slices"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// extractCQResourceGroupFlavors extracts coveredResource -> flavor names and an ordered deduplicated
// list of all flavor names referenced by cqDoc.spec.resourceGroups.
func extractCQResourceGroupFlavors(cqDoc map[string]any) (map[string][]string, []string) {
	coveredToFlavors := make(map[string][]string)
	var allFlavors []string
	seen := make(map[string]bool)
	for _, rawRG := range asSlice(asMap(cqDoc["spec"])["resourceGroups"]) {
		rg := asMap(rawRG)
		if rg == nil {
			continue
		}
		var flvs []string
		for _, rawF := range asSlice(rg["flavors"]) {
			if fn := asString(asMap(rawF)["name"]); fn != "" {
				flvs = append(flvs, fn)
				if !seen[fn] {
					seen[fn] = true
					allFlavors = append(allFlavors, fn)
				}
			}
		}
		for _, rawCR := range asSlice(rg["coveredResources"]) {
			if cr := asString(rawCR); cr != "" {
				coveredToFlavors[cr] = flvs
			}
		}
	}
	return coveredToFlavors, allFlavors
}

// flavorFitsNode reports whether flvDoc's nodeLabels match nodeDoc (when non-nil) and flvDoc's
// nodeTaints are tolerated by podSpec (when non-nil).
func flavorFitsNode(nodeDoc, flvDoc, podSpec map[string]any) bool {
	if flvDoc == nil {
		return true
	}
	flvSpec := asMap(flvDoc["spec"])
	if nodeDoc != nil {
		required := asMap(flvSpec["nodeLabels"])
		if len(required) > 0 {
			nodeLabels := asMap(asMap(nodeDoc["metadata"])["labels"])
			for k, v := range required {
				nv, exists := nodeLabels[k]
				if !exists || asString(nv) != asString(v) {
					return false
				}
			}
		}
	}
	if podSpec != nil {
		for _, rawT := range asSlice(flvSpec["nodeTaints"]) {
			if t := asMap(rawT); t != nil && !PodToleratesTaint(podSpec, t, false) {
				return false
			}
		}
	}
	return true
}

func nodeMatchesFlavor(nodeDoc, flvDoc map[string]any) bool {
	return flavorFitsNode(nodeDoc, flvDoc, nil)
}

func formatRequestQuantities(parsed map[string]float64) map[string]string {
	out := make(map[string]string, len(parsed))
	for res, val := range parsed {
		if val <= 0 {
			continue
		}
		switch res {
		case "cpu":
			mcpu := int64(math.Round(val * 1000))
			if mcpu <= 0 {
				continue
			}
			if mcpu%1000 == 0 {
				out[res] = fmt.Sprintf("%d", mcpu/1000)
			} else {
				out[res] = fmt.Sprintf("%dm", mcpu)
			}
		case "memory":
			const (
				ki = int64(1024)
				mi = ki * 1024
				gi = mi * 1024
			)
			memBytes := int64(math.Round(val * float64(gi)))
			if memBytes <= 0 {
				continue
			}
			switch {
			case memBytes%gi == 0:
				out[res] = fmt.Sprintf("%dGi", memBytes/gi)
			case memBytes%mi == 0:
				out[res] = fmt.Sprintf("%dMi", memBytes/mi)
			case memBytes%ki == 0:
				out[res] = fmt.Sprintf("%dKi", memBytes/ki)
			default:
				out[res] = fmt.Sprintf("%d", memBytes)
			}
		default:
			out[res] = fmt.Sprintf("%d", int64(math.Round(val)))
		}
	}
	return out
}

func extractTopologyLevels(topoDoc map[string]any) []string {
	var levels []string
	for _, lvItem := range asSlice(asMap(topoDoc["spec"])["levels"]) {
		if nl := asString(asMap(lvItem)["nodeLabel"]); nl != "" {
			levels = append(levels, nl)
		}
	}
	return levels
}

func selectTargetResources(reqs map[string]string, coveredToFlavors map[string][]string, fallbackOnlyIfUncovered bool) []string {
	var targetResources []string
	if fallbackOnlyIfUncovered && len(coveredToFlavors) > 0 {
		for rk := range reqs {
			if _, ok := coveredToFlavors[rk]; ok {
				targetResources = append(targetResources, rk)
			}
		}
	} else {
		for rk := range reqs {
			if _, ok := coveredToFlavors[rk]; ok {
				targetResources = append(targetResources, rk)
			}
		}
		if len(targetResources) == 0 {
			for rk := range reqs {
				if rk != "ephemeral-storage" {
					targetResources = append(targetResources, rk)
				}
			}
		}
	}
	slices.Sort(targetResources)
	return targetResources
}

type psaEntryResult struct {
	PSA          map[string]any
	AssignedFlvs map[string]bool
	TASTopology  string
}

func buildPodSetAssignmentEntry(
	name string,
	count int,
	targetResources []string,
	reqs map[string]string,
	coveredToFlavors map[string][]string,
	allCQFlavors []string,
	flavorsByName map[string]map[string]any,
	sampleNode map[string]any,
	podSpec map[string]any,
	pickScraped func(rk string, cands []string) string,
) psaEntryResult {
	flavorsMap := make(map[string]any, len(targetResources))
	assignedFlvs := make(map[string]bool, len(targetResources))
	resourceUsage := make(map[string]any, len(targetResources))
	tasTopology := ""

	for _, rk := range targetResources {
		cands := coveredToFlavors[rk]
		if len(cands) == 0 {
			cands = allCQFlavors
		}
		flvName := ""
		if pickScraped != nil {
			flvName = pickScraped(rk, cands)
		}
		if flvName == "" {
			for _, fn := range cands {
				if flavorFitsNode(sampleNode, flavorsByName[fn], podSpec) {
					flvName = fn
					break
				}
			}
			if flvName == "" {
				if len(cands) > 0 {
					flvName = cands[0]
				} else {
					flvName = "default-flavor"
				}
			}
		}
		flavorsMap[rk] = flvName
		assignedFlvs[flvName] = true
		rawQty := reqs[rk]
		if rawQty == "" {
			rawQty = "0"
		}
		resourceUsage[rk] = schema.MultiplyK8sQuantityExact(rawQty, count, rk)
		if tasTopology == "" {
			if flvDoc := flavorsByName[flvName]; flvDoc != nil {
				tasTopology = asString(asMap(flvDoc["spec"])["topologyName"])
			}
		}
	}

	return psaEntryResult{
		PSA: map[string]any{
			"name":          name,
			"count":         count,
			"flavors":       flavorsMap,
			"resourceUsage": resourceUsage,
		},
		AssignedFlvs: assignedFlvs,
		TASTopology:  tasTopology,
	}
}

func buildPreAdmittedWorkloadStatus(
	clusterQueue string,
	podSetAssignments []any,
	ts, admittedMsg string,
	admissionChecks []string,
	checkMsg string,
) map[string]any {
	cond := func(condType, reason, msg string) map[string]any {
		return map[string]any{
			"type":               condType,
			"status":             "True",
			"reason":             reason,
			"message":            msg,
			"lastTransitionTime": ts,
			"observedGeneration": 1,
		}
	}
	statusDoc := map[string]any{
		"admission": map[string]any{
			"clusterQueue":      clusterQueue,
			"podSetAssignments": podSetAssignments,
		},
		"conditions": []any{
			cond("QuotaReserved", "QuotaReserved", admittedMsg),
			cond("Admitted", "Admitted", admittedMsg),
			cond("PodsReady", "Started", "All pods reached readiness and the workload is running"),
		},
	}
	if len(admissionChecks) > 0 {
		acList := make([]any, 0, len(admissionChecks))
		for _, acName := range admissionChecks {
			acList = append(acList, map[string]any{
				"name":               acName,
				"state":              "Ready",
				"lastTransitionTime": ts,
				"message":            checkMsg,
			})
		}
		statusDoc["admissionChecks"] = acList
	}
	return statusDoc
}
