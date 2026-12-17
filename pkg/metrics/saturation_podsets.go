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

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// IterDeduplicatedKueueWorkloads returns non-system Kueue Workloads, skipping duplicate child
// Job Workloads owned by a JobSet that already has its own Workload in the same namespace.
func IterDeduplicatedKueueWorkloads(workloads []map[string]any) []map[string]any {
	jobsetOwners := make(map[NamespacedKey]struct{})
	for _, wl := range workloads {
		if wl == nil {
			continue
		}
		meta := asMap(wl["metadata"])
		wlNS := defaultNamespace(asString(meta["namespace"]))
		for _, oref := range asMapSlice(meta["ownerReferences"]) {
			if asString(oref["kind"]) == "JobSet" {
				if name := asString(oref["name"]); name != "" {
					jobsetOwners[NamespacedKey{Namespace: wlNS, Name: name}] = struct{}{}
				}
			}
		}
	}

	out := make([]map[string]any, 0, len(workloads))
	for _, wl := range workloads {
		if wl == nil {
			continue
		}
		meta := asMap(wl["metadata"])
		wlNS := defaultNamespace(asString(meta["namespace"]))
		if SatSystemNamespaces[wlNS] {
			continue
		}
		orefs := asMapSlice(meta["ownerReferences"])
		hasJobSetOwner := false
		for _, o := range orefs {
			if asString(o["kind"]) == "JobSet" {
				hasJobSetOwner = true
				break
			}
		}
		if len(jobsetOwners) > 0 && !hasJobSetOwner {
			parentJS := asString(asMap(meta["labels"])["jobset.sigs.k8s.io/jobset-name"])
			if parentJS == "" {
				spec := asMap(wl["spec"])
				for _, ps := range asMapSlice(spec["podSets"]) {
					tpl := asMap(ps["template"])
					tplLabels := asMap(asMap(tpl["metadata"])["labels"])
					if v := asString(tplLabels["jobset.sigs.k8s.io/jobset-name"]); v != "" {
						parentJS = v
						break
					}
				}
			}
			if parentJS != "" {
				if _, dup := jobsetOwners[NamespacedKey{Namespace: wlNS, Name: parentJS}]; dup {
					continue
				}
			}
		}
		out = append(out, wl)
	}
	return out
}

// PartitionAndIndexPods performs a single-pass pod index returning (podsByWLKey, podsByPodName, infraPods).
func PartitionAndIndexPods(
	pods []map[string]any,
) (map[NamespacedKey][]map[string]any, map[NamespacedKey][]map[string]any, []map[string]any) {
	podsByWLKey := make(map[NamespacedKey][]map[string]any)
	podsByPodName := make(map[NamespacedKey][]map[string]any)
	var infraPods []map[string]any

	for _, pod := range pods {
		if pod == nil {
			continue
		}
		pMeta := asMap(pod["metadata"])
		pNS := defaultNamespace(asString(pMeta["namespace"]))
		if pNS == schema.ChamberInfraNamespace {
			infraPods = append(infraPods, pod)
			continue
		}
		if SatSystemNamespaces[pNS] {
			continue
		}
		if pName := asString(pMeta["name"]); pName != "" {
			k := NamespacedKey{Namespace: pNS, Name: pName}
			podsByPodName[k] = append(podsByPodName[k], pod)
		}
		pLabels := asMap(pMeta["labels"])
		pAnns := asMap(pMeta["annotations"])

		candidateSet := make(map[string]struct{})
		addCandidate := func(v string) {
			if v != "" {
				candidateSet[v] = struct{}{}
			}
		}
		addCandidate(asString(pAnns["kueue.x-k8s.io/pod-group-name"]))
		addCandidate(asString(pLabels["kueue.x-k8s.io/pod-group-name"]))
		addCandidate(asString(pAnns["kueue.x-k8s.io/prebuilt-workload-name"]))
		addCandidate(asString(pLabels["kueue.x-k8s.io/prebuilt-workload-name"]))
		addCandidate(asString(pAnns["kueue.x-k8s.io/workload"]))
		addCandidate(asString(pAnns["kueue.x-k8s.io/workload-slice-name"]))
		addCandidate(asString(pLabels["jobset.sigs.k8s.io/jobset-name"]))
		addCandidate(asString(pAnns["jobset.sigs.k8s.io/jobset-name"]))
		addCandidate(asString(pLabels["batch.kubernetes.io/job-name"]))
		addCandidate(asString(pLabels["job-name"]))
		addCandidate(asString(pLabels["leaderworkerset.sigs.k8s.io/name"]))
		addCandidate(asString(pLabels["ray.io/cluster"]))
		addCandidate(asString(pLabels["ray.io/job"]))
		addCandidate(asString(pLabels["training.kubeflow.org/job-name"]))
		addCandidate(asString(pLabels["kubeflow.org/job-name"]))

		for _, oref := range asMapSlice(pMeta["ownerReferences"]) {
			if podOwnerRefKinds[asString(oref["kind"])] {
				addCandidate(asString(oref["name"]))
			}
		}
		for kName := range candidateSet {
			k := NamespacedKey{Namespace: pNS, Name: kName}
			podsByWLKey[k] = append(podsByWLKey[k], pod)
		}
	}
	return podsByWLKey, podsByPodName, infraPods
}

func podSpecHasMissingResourceKey(podSpec map[string]any, existingTotals map[string]float64) bool {
	if podSpec == nil {
		return false
	}
	for _, section := range []string{"containers", "initContainers"} {
		for _, c := range asMapSlice(podSpec[section]) {
			res := asMap(c["resources"])
			for _, bucket := range []map[string]any{asMap(res["requests"]), asMap(res["limits"])} {
				for rk := range bucket {
					if rk != "ephemeral-storage" && existingTotals[rk] <= 0.0 {
						return true
					}
				}
			}
		}
	}
	for rk := range asMap(podSpec["overhead"]) {
		if rk != "ephemeral-storage" && existingTotals[rk] <= 0.0 {
			return true
		}
	}
	return false
}

func supplementSlicesFromPSA(
	slices []PodSetSlice,
	psaList []map[string]any,
	wlDur *float64,
	wlIsInf bool,
) []PodSetSlice {
	psaTotals := make(map[string]float64)
	psaPodCount := 0
	for _, psa := range psaList {
		if c, ok := asIntVal(psa["count"]); ok && c > 0 {
			psaPodCount += c
		}
		for rk, rv := range asMap(psa["resourceUsage"]) {
			if rk == "ephemeral-storage" {
				continue
			}
			parsedV := schema.ParseK8sQuantity(rv, rk)
			if !math.IsNaN(parsedV) && !math.IsInf(parsedV, 0) && parsedV > 0.0 {
				psaTotals[rk] += parsedV
			}
		}
	}

	if len(slices) == 0 {
		if psaPodCount > 0 {
			psaTotals["pods"] = float64(psaPodCount)
		}
		return []PodSetSlice{{
			Name:       "admission",
			PodCount:   psaPodCount,
			Resources:  psaTotals,
			CfgDurSec:  wlDur,
			IsInfinite: wlIsInf,
		}}
	}

	existingTotals := make(map[string]float64)
	totalPodsCur := 0
	for _, s := range slices {
		totalPodsCur += s.PodCount
		for rk, rv := range s.Resources {
			existingTotals[rk] += rv
		}
	}
	extraByRK := make(map[string]float64)
	for rk, rv := range psaTotals {
		if rv > existingTotals[rk] {
			extraByRK[rk] = rv - existingTotals[rk]
		}
	}
	if len(extraByRK) == 0 && psaPodCount <= totalPodsCur {
		return slices
	}

	updated := make([]PodSetSlice, len(slices))
	weightDenom := float64(len(slices))
	if totalPodsCur > 0 {
		weightDenom = float64(totalPodsCur)
	}
	for idx, s := range slices {
		newRes := maps.Clone(s.Resources)
		if newRes == nil {
			newRes = make(map[string]float64)
		}
		weight := 1.0 / weightDenom
		if totalPodsCur > 0 {
			weight = float64(s.PodCount) / weightDenom
		}
		for rk, delta := range extraByRK {
			newRes[rk] += delta * weight
		}
		newCnt := s.PodCount
		if idx == 0 && psaPodCount > totalPodsCur {
			newCnt += psaPodCount - totalPodsCur
			newRes["pods"] = float64(newCnt)
		}
		updated[idx] = PodSetSlice{
			Name:              s.Name,
			PodCount:          newCnt,
			Resources:         newRes,
			CfgDurSec:         s.CfgDurSec,
			IsInfinite:        s.IsInfinite,
			RequestedPodCount: s.RequestedPodCount,
		}
	}
	return updated
}

func supplementSlicesFromPods(
	slices []PodSetSlice,
	validPods []map[string]any,
	wlDur *float64,
	wlIsInf bool,
) []PodSetSlice {
	if len(slices) == 0 {
		podResTotals := map[string]float64{"pods": float64(len(validPods))}
		var podDurs []float64
		for _, pod := range validPods {
			pAnns := asMap(asMap(pod["metadata"])["annotations"])
			if !isTrueString(pAnns[AnnInfiniteDuration]) {
				if d, ok := schema.ParsePositiveDurationAnnotation(pAnns, AnnPodExecTime); ok {
					podDurs = append(podDurs, d)
				}
			}
			for rk, rv := range schema.ExtractPodSpecResources(asMap(pod["spec"]), false) {
				if !math.IsNaN(rv) && !math.IsInf(rv, 0) && rv > 0.0 {
					podResTotals[rk] += rv
				}
			}
		}
		cfgDur := wlDur
		if len(podDurs) > 0 {
			maxD := maxFloatSlice(podDurs)
			cfgDur = &maxD
		}
		return []PodSetSlice{{
			Name:       "pods",
			PodCount:   len(validPods),
			Resources:  podResTotals,
			CfgDurSec:  cfgDur,
			IsInfinite: wlIsInf && len(podDurs) == 0,
		}}
	}

	existingTotals := make(map[string]float64)
	totalPods := 0
	for _, s := range slices {
		totalPods += s.PodCount
		for rk, rv := range s.Resources {
			existingTotals[rk] += rv
		}
	}

	missingKeyTotals := make(map[string]float64)
	hasMissing := false
	if totalPods > 0 {
		for _, p := range validPods {
			if podSpecHasMissingResourceKey(asMap(p["spec"]), existingTotals) {
				hasMissing = true
				break
			}
		}
	}
	if hasMissing {
		podResList := make([]map[string]float64, len(validPods))
		allPodKeys := make(map[string]struct{})
		for i, p := range validPods {
			pr := schema.ExtractPodSpecResources(asMap(p["spec"]), false)
			podResList[i] = pr
			for rk := range pr {
				allPodKeys[rk] = struct{}{}
			}
		}
		for rk := range allPodKeys {
			if existingTotals[rk] > 0.0 {
				continue
			}
			if len(podResList) == totalPods {
				sum := 0.0
				for _, pr := range podResList {
					sum += pr[rk]
				}
				missingKeyTotals[rk] = sum
			} else {
				maxV := 0.0
				for _, pr := range podResList {
					if pr[rk] > maxV {
						maxV = pr[rk]
					}
				}
				missingKeyTotals[rk] = maxV * float64(totalPods)
			}
		}
	}

	needDur := false
	var sliceNamesNeedingDur []string
	for _, s := range slices {
		if s.CfgDurSec == nil && !s.IsInfinite {
			needDur = true
			sliceNamesNeedingDur = append(sliceNamesNeedingDur, s.Name)
		}
	}
	if len(missingKeyTotals) == 0 && !needDur {
		return slices
	}

	var allPodDurs []float64
	anyPodInf := false
	matchedBySlice := make(map[string][]map[string]any)
	if needDur {
		for _, p := range validPods {
			pAnns := asMap(asMap(p["metadata"])["annotations"])
			if isTrueString(pAnns[AnnInfiniteDuration]) {
				anyPodInf = true
			} else if d, ok := schema.ParsePositiveDurationAnnotation(pAnns, AnnPodExecTime); ok {
				allPodDurs = append(allPodDurs, d)
			}
			for _, sName := range sliceNamesNeedingDur {
				if podMatchesPodSet(p, sName) {
					matchedBySlice[sName] = append(matchedBySlice[sName], p)
				}
			}
		}
	}

	allUniformPodDur := false
	if len(allPodDurs) > 0 && len(allPodDurs) == len(validPods) {
		allUniformPodDur = true
		for _, d := range allPodDurs[1:] {
			if d != allPodDurs[0] {
				allUniformPodDur = false
				break
			}
		}
	}

	updated := make([]PodSetSlice, len(slices))
	for i, s := range slices {
		newRes := maps.Clone(s.Resources)
		if newRes == nil {
			newRes = make(map[string]float64)
		}
		if len(missingKeyTotals) > 0 && s.PodCount > 0 && totalPods > 0 {
			weight := float64(s.PodCount) / float64(totalPods)
			for rk, totalV := range missingKeyTotals {
				newRes[rk] = totalV * weight
			}
		}
		newDur := s.CfgDurSec
		newIsInf := s.IsInfinite
		if newDur == nil && !newIsInf {
			matchedPods := matchedBySlice[s.Name]
			if len(matchedPods) > 0 {
				var matchedDurs []float64
				matchedHasInf := false
				for _, p := range matchedPods {
					pAnns := asMap(asMap(p["metadata"])["annotations"])
					if isTrueString(pAnns[AnnInfiniteDuration]) {
						matchedHasInf = true
						continue
					}
					if d, ok := schema.ParsePositiveDurationAnnotation(pAnns, AnnPodExecTime); ok {
						matchedDurs = append(matchedDurs, d)
					}
				}
				if len(matchedDurs) > 0 {
					maxD := maxFloatSlice(matchedDurs)
					newDur = &maxD
				} else if matchedHasInf {
					newIsInf = true
				}
			} else if len(slices) == 1 {
				if len(allPodDurs) > 0 {
					maxD := maxFloatSlice(allPodDurs)
					newDur = &maxD
				} else if anyPodInf {
					newIsInf = true
				}
			} else if allUniformPodDur {
				d := allPodDurs[0]
				newDur = &d
			}
		}
		updated[i] = PodSetSlice{
			Name:              s.Name,
			PodCount:          s.PodCount,
			Resources:         newRes,
			CfgDurSec:         newDur,
			IsInfinite:        newIsInf,
			RequestedPodCount: s.RequestedPodCount,
		}
	}
	return updated
}

// ExtractWorkloadPodSetSlices extracts per-PodSet resource footprints and configured durations
// for a Kueue Workload, handling partial admission, zero-count PodSets, per-PodSet durations/infinite,
// non-1:1 podSetAssignments, and supplementation from associated Kubernetes Pods.
func ExtractWorkloadPodSetSlices(wl map[string]any, assocPods []map[string]any) []PodSetSlice {
	meta := asMap(wl["metadata"])
	spec := asMap(wl["spec"])
	validPodSets := asMapSlice(spec["podSets"])
	admission := asMap(asMap(wl["status"])["admission"])
	psaList := asMapSlice(admission["podSetAssignments"])

	wlAnns := asMap(meta["annotations"])
	wlIsInf := isTrueString(wlAnns[AnnInfiniteDuration])
	var wlDur *float64
	if !wlIsInf {
		if d, ok := schema.ParsePositiveDurationAnnotation(wlAnns, AnnPodExecTime); ok {
			wlDur = &d
		}
	}

	psaByName := make(map[string]map[string]any, len(psaList))
	for _, psa := range psaList {
		if name := asString(psa["name"]); name != "" {
			psaByName[name] = psa
		}
	}
	psNames := make([]string, len(validPodSets))
	allPSInPSA := true
	for i, ps := range validPodSets {
		psNames[i] = asString(ps["name"])
		if _, ok := psaByName[psNames[i]]; !ok {
			allPSInPSA = false
		}
	}
	is1to1PSA := len(psaList) > 0 && len(psaList) == len(validPodSets) &&
		((len(psaByName) == len(psaList) && allPSInPSA) || len(validPodSets) == 1)

	slices := make([]PodSetSlice, 0, len(validPodSets))
	for idx, ps := range validPodSets {
		psName := psNames[idx]
		if psName == "" {
			psName = fmt.Sprintf("podset-%d", idx)
		}
		psSpecCount := 1
		if rawCnt, exists := ps["count"]; exists && rawCnt != nil {
			if c, ok := asIntVal(rawCnt); ok {
				if c < 0 {
					c = 0
				}
				psSpecCount = c
			}
		}

		var matchedPSA map[string]any
		if is1to1PSA {
			if m, ok := psaByName[psNames[idx]]; ok {
				matchedPSA = m
			} else {
				matchedPSA = psaList[idx]
			}
		}

		effCount := psSpecCount
		if matchedPSA != nil && matchedPSA["count"] != nil {
			if c, ok := asIntVal(matchedPSA["count"]); ok {
				if c < 0 {
					c = 0
				}
				effCount = c
			}
		}
		var reqCount *int
		if ps["minCount"] != nil && psSpecCount > effCount {
			rc := psSpecCount
			reqCount = &rc
		}

		tpl := asMap(ps["template"])
		tplAnns := asMap(asMap(tpl["metadata"])["annotations"])
		var tplDur *float64
		if d, ok := schema.ParsePositiveDurationAnnotation(tplAnns, AnnPodExecTime); ok {
			tplDur = &d
		}
		isPSInf := isTrueString(tplAnns[AnnInfiniteDuration]) || (wlIsInf && tplDur == nil)
		var psDur *float64
		if !isPSInf {
			if tplDur != nil {
				psDur = tplDur
			} else {
				psDur = wlDur
			}
		}

		psRes := make(map[string]float64)
		if effCount > 0 {
			perPod := schema.ExtractPodSpecResources(asMap(tpl["spec"]), false)
			for rk, rv := range perPod {
				if !math.IsNaN(rv) && !math.IsInf(rv, 0) && rv > 0.0 {
					psRes[rk] = rv * float64(effCount)
				}
			}
			if matchedPSA != nil {
				for rk, rv := range asMap(matchedPSA["resourceUsage"]) {
					if rk == "ephemeral-storage" {
						continue
					}
					parsedV := schema.ParseK8sQuantity(rv, rk)
					if !math.IsNaN(parsedV) && !math.IsInf(parsedV, 0) && parsedV >= 0.0 {
						psRes[rk] = parsedV
					}
				}
			}
			psRes["pods"] = float64(effCount)
		}

		slices = append(slices, PodSetSlice{
			Name:              psName,
			PodCount:          effCount,
			Resources:         psRes,
			CfgDurSec:         psDur,
			IsInfinite:        isPSInf,
			RequestedPodCount: reqCount,
		})
	}

	if len(psaList) > 0 && !is1to1PSA {
		slices = supplementSlicesFromPSA(slices, psaList, wlDur, wlIsInf)
	}

	validPods := make([]map[string]any, 0, len(assocPods))
	for _, p := range assocPods {
		if p != nil {
			validPods = append(validPods, p)
		}
	}
	if len(validPods) > 0 {
		slices = supplementSlicesFromPods(slices, validPods, wlDur, wlIsInf)
	}

	return slices
}

// ExtractWorkloadResourceSizeAndCfgDuration returns total workload resource requests
// and maximum configured execution duration across PodSets.
func ExtractWorkloadResourceSizeAndCfgDuration(wl map[string]any, assocPods []map[string]any) (map[string]float64, *float64) {
	slices := ExtractWorkloadPodSetSlices(wl, assocPods)
	totals := make(map[string]float64)
	var cfgDurs []float64
	totalPods := 0
	for _, s := range slices {
		totalPods += s.PodCount
		for rk, rv := range s.Resources {
			totals[rk] += rv
		}
		if s.CfgDurSec != nil {
			cfgDurs = append(cfgDurs, *s.CfgDurSec)
		}
	}
	if _, ok := totals["pods"]; !ok {
		totals["pods"] = float64(totalPods)
	}
	if len(cfgDurs) == 0 {
		return totals, nil
	}
	maxD := maxFloatSlice(cfgDurs)
	return totals, &maxD
}
