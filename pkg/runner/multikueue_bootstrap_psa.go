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
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	kueueAPI                   = "/apis/kueue.x-k8s.io/v1beta2"
	queueNameLabel             = "kueue.x-k8s.io/queue-name"
	prebuiltWorkloadKey        = "kueue.x-k8s.io/prebuilt-workload-name"
	multiKueueOriginLabel      = "kueue.x-k8s.io/multikueue-origin"
	managedLabel               = "kueue.x-k8s.io/managed"
	multiKueueManagedBy        = "kueue.x-k8s.io/multikueue"
	admissionGate              = "kueue.x-k8s.io/admission"
	legacyPodGate              = "kueue.x-k8s.io/pod"
	workloadAnnotation         = "kueue.x-k8s.io/workload"
	hostnameLabel              = "kubernetes.io/hostname"
	annotationPrefix           = "kueue-optimizer.gke.io/"
	longRunningAnnotation      = annotationPrefix + "long-running-pod"
	infiniteDurationAnnotation = annotationPrefix + "infinite-duration"
)

type clusterResourceCatalog struct {
	NodesByName      map[string]map[string]any
	FlavorsByName    map[string]map[string]any
	TopologiesByName map[string]map[string]any
	CQsByName        map[string]map[string]any
	LQToCQ           map[[2]string]string
}

func buildClusterResourceCatalog(bundle *ScenarioBundle) *clusterResourceCatalog {
	cat := &clusterResourceCatalog{
		NodesByName:      make(map[string]map[string]any),
		FlavorsByName:    docsByName(bundle, "ResourceFlavor"),
		TopologiesByName: docsByName(bundle, "Topology"),
		CQsByName:        docsByName(bundle, "ClusterQueue"),
		LQToCQ:           make(map[[2]string]string),
	}
	if bundle != nil {
		for _, n := range bundle.Nodes {
			if name := metaName(n); name != "" {
				cat.NodesByName[name] = n
			}
		}
		for _, lq := range docsOfKind(bundle, "LocalQueue") {
			meta := asMap(lq["metadata"])
			lqName := asString(meta["name"])
			cqRef := asString(asMap(lq["spec"])["clusterQueue"])
			if lqName != "" && cqRef != "" {
				ns := asString(meta["namespace"])
				if ns == "" {
					ns = "default"
				}
				cat.LQToCQ[[2]string{ns, lqName}] = cqRef
			}
		}
	}
	return cat
}

func metaName(doc map[string]any) string {
	return asString(asMap(doc["metadata"])["name"])
}

func docsOfKind(bundle *ScenarioBundle, kinds ...string) []map[string]any {
	if bundle == nil {
		return nil
	}
	want := make(map[string]bool, len(kinds))
	for _, k := range kinds {
		want[k] = true
	}
	var out []map[string]any
	for _, d := range bundle.PrereqAndQueueDocs {
		if want[asString(d["kind"])] {
			out = append(out, d)
		}
	}
	return out
}

func docsByName(bundle *ScenarioBundle, kind string) map[string]map[string]any {
	out := make(map[string]map[string]any)
	for _, d := range docsOfKind(bundle, kind) {
		if n := metaName(d); n != "" {
			out[n] = d
		}
	}
	return out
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

func canonicalProfileString(reqs map[string]any) string {
	keys := sortedMapKeys(reqs)
	var parts []string
	for _, rk := range keys {
		if rk == "ephemeral-storage" {
			continue
		}
		var val float64
		switch v := reqs[rk].(type) {
		case float64:
			val = v
		case int:
			val = float64(v)
		case int64:
			val = float64(v)
		default:
			val = schema.ParseK8sQuantity(v, rk)
		}
		if val > 0 {
			parts = append(parts, fmt.Sprintf("%s=%.6f", rk, roundTo(val, 6)))
		}
	}
	return strings.Join(parts, "|")
}

func matchPodPlacementsForPodSets(podSets []map[string]any, placements []string, pods []InitialPodSpec) [][]string {
	if len(pods) == 0 {
		result := make([][]string, 0, len(podSets))
		cursor := 0
		for _, ps := range podSets {
			cnt := podSetCount(ps)
			end := min(len(placements), cursor+cnt)
			var slice []string
			if cursor < end {
				slice = append(slice, placements[cursor:end]...)
			}
			result = append(result, slice)
			cursor += cnt
		}
		return result
	}

	used := make(map[int]bool)
	podHints := make([]map[string]bool, len(pods))
	podProfiles := make([]string, len(pods))
	for i, pod := range pods {
		pMeta := asMap(pod.Manifest["metadata"])
		pAnns := asMap(pMeta["annotations"])
		pLbls := asMap(pMeta["labels"])
		hints := make(map[string]bool)
		for _, v := range []string{
			strings.TrimSpace(asString(pAnns["kueue.x-k8s.io/podset"])),
			strings.TrimSpace(asString(pAnns["kueue.x-k8s.io/role-hash"])),
			strings.TrimSpace(asString(pLbls["jobset.sigs.k8s.io/replicatedjob-name"])),
		} {
			if v != "" {
				hints[v] = true
			}
		}
		podHints[i] = hints
		podProfiles[i] = canonicalProfileString(strMapToAnyMap(pod.ResourceRequest))
	}

	type psInfo struct {
		name string
		cnt  int
		prof string
	}
	psInfos := make([]psInfo, len(podSets))
	for i, ps := range podSets {
		psName := asString(ps["name"])
		if psName == "" {
			psName = "main"
		}
		cnt := podSetCount(ps)
		prof := ""
		if cnt > 0 {
			psSpec := asMap(asMap(ps["template"])["spec"])
			parsed := schema.ExtractPodSpecResources(psSpec, false)
			anyMap := make(map[string]any, len(parsed))
			for rk, rv := range parsed {
				anyMap[rk] = rv
			}
			prof = canonicalProfileString(anyMap)
		}
		psInfos[i] = psInfo{name: psName, cnt: cnt, prof: prof}
	}

	chosenByPS := make([][]int, len(psInfos))

	// Pass 1: exact podSet / replicatedJob / role-hash metadata match.
	for psIdx, info := range psInfos {
		if info.cnt == 0 {
			continue
		}
		for idx, hints := range podHints {
			if !used[idx] && hints[info.name] {
				chosenByPS[psIdx] = append(chosenByPS[psIdx], idx)
				used[idx] = true
				if len(chosenByPS[psIdx]) >= info.cnt {
					break
				}
			}
		}
	}

	// Pass 2: exact canonical resource profile match.
	for psIdx, info := range psInfos {
		if len(chosenByPS[psIdx]) >= info.cnt || info.prof == "" {
			continue
		}
		for idx, prof := range podProfiles {
			if !used[idx] && prof == info.prof {
				chosenByPS[psIdx] = append(chosenByPS[psIdx], idx)
				used[idx] = true
				if len(chosenByPS[psIdx]) >= info.cnt {
					break
				}
			}
		}
	}

	// Pass 3: remaining unmatched pods in deterministic order.
	for psIdx, info := range psInfos {
		if len(chosenByPS[psIdx]) >= info.cnt {
			continue
		}
		for idx := range pods {
			if !used[idx] {
				chosenByPS[psIdx] = append(chosenByPS[psIdx], idx)
				used[idx] = true
				if len(chosenByPS[psIdx]) >= info.cnt {
					break
				}
			}
		}
	}

	out := make([][]string, len(chosenByPS))
	for i, chosen := range chosenByPS {
		pl := make([]string, len(chosen))
		for j, idx := range chosen {
			pl[j] = strings.TrimSpace(pods[idx].Placement)
		}
		out[i] = pl
	}
	return out
}

func podSetCount(ps map[string]any) int {
	raw, ok := ps["count"]
	if !ok || raw == nil {
		return 1
	}
	if v, exact := asIntExact(raw); exact {
		if v == 0 {
			return 0
		}
		return max(1, v)
	}
	return 1
}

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

func hasTopologyRequest(topoReq map[string]any) bool {
	if topoReq == nil {
		return false
	}
	return asString(topoReq["required"]) != "" ||
		asString(topoReq["preferred"]) != "" ||
		asBool(topoReq["unconstrained"]) ||
		asString(topoReq["podSetSliceRequiredTopology"]) != ""
}

type buildPSAOptions struct {
	WLSpec               map[string]any
	CQDoc                map[string]any
	Bundle               *ScenarioBundle
	Placements           []string
	ScrapedPSAs          []map[string]any
	DelayedTopologyReady bool
	OverrideTASByPS      map[string]map[string]any
	Pods                 []InitialPodSpec
	Catalog              *clusterResourceCatalog
}

func buildPodSetAssignments(opts buildPSAOptions) ([]map[string]any, map[string]map[string]any) {
	cat := opts.Catalog
	if cat == nil {
		cat = buildClusterResourceCatalog(opts.Bundle)
	}
	coveredToFlavors := make(map[string][]string)
	var allCQFlavors []string
	seenFlv := make(map[string]bool)
	for _, rawRG := range asSlice(asMap(opts.CQDoc["spec"])["resourceGroups"]) {
		rg := asMap(rawRG)
		if rg == nil {
			continue
		}
		var flvs []string
		for _, rawF := range asSlice(rg["flavors"]) {
			if fn := asString(asMap(rawF)["name"]); fn != "" {
				flvs = append(flvs, fn)
				if !seenFlv[fn] {
					seenFlv[fn] = true
					allCQFlavors = append(allCQFlavors, fn)
				}
			}
		}
		for _, rawCR := range asSlice(rg["coveredResources"]) {
			if cr := asString(rawCR); cr != "" {
				coveredToFlavors[cr] = flvs
			}
		}
	}

	scrapedByName := make(map[string]map[string]any)
	for _, s := range opts.ScrapedPSAs {
		if n := asString(s["name"]); n != "" {
			scrapedByName[n] = s
		}
	}
	var podSets []map[string]any
	for _, rawPS := range asSlice(opts.WLSpec["podSets"]) {
		if ps := asMap(rawPS); ps != nil {
			podSets = append(podSets, ps)
		}
	}
	matchedPlacements := matchPodPlacementsForPodSets(podSets, opts.Placements, opts.Pods)

	outPSAs := make([]map[string]any, 0, len(podSets))
	taByPS := make(map[string]map[string]any)
	for idx, ps := range podSets {
		psName := asString(ps["name"])
		if psName == "" {
			psName = "main"
		}
		cnt := podSetCount(ps)
		var validPlacements []string
		for _, p := range matchedPlacements[idx] {
			if p != "" {
				validPlacements = append(validPlacements, p)
			}
		}
		var sampleNode map[string]any
		if len(validPlacements) > 0 {
			sampleNode = cat.NodesByName[validPlacements[0]]
		}

		psPodSpec := asMap(asMap(ps["template"])["spec"])
		reqs := formatRequestQuantities(schema.ExtractPodSpecResources(psPodSpec, false))
		if _, coveredPods := coveredToFlavors["pods"]; coveredPods {
			if _, hasPods := reqs["pods"]; !hasPods {
				reqs["pods"] = "1"
			}
		}
		var targetRes []string
		if len(coveredToFlavors) > 0 {
			for r := range reqs {
				if _, ok := coveredToFlavors[r]; ok {
					targetRes = append(targetRes, r)
				}
			}
		} else {
			for r := range reqs {
				if r != "ephemeral-storage" {
					targetRes = append(targetRes, r)
				}
			}
		}
		sort.Strings(targetRes)

		sPSA := scrapedByName[psName]
		if sPSA == nil && len(opts.ScrapedPSAs) == 1 {
			sPSA = opts.ScrapedPSAs[0]
		}
		rawScrapedFlvs := asMap(sPSA["flavors"])

		flavorsMap := make(map[string]any, len(targetRes))
		resourceUsage := make(map[string]any, len(targetRes))
		tasTopology := ""
		for _, res := range targetRes {
			cands := coveredToFlavors[res]
			if len(cands) == 0 {
				cands = allCQFlavors
			}
			candSet := make(map[string]bool, len(cands))
			for _, c := range cands {
				candSet[c] = true
			}
			scrapedFlv := asString(rawScrapedFlvs[res])
			flavor := ""
			if scrapedFlv != "" && (len(candSet) == 0 || candSet[scrapedFlv]) && flavorFitsNode(sampleNode, cat.FlavorsByName[scrapedFlv], psPodSpec) {
				flavor = scrapedFlv
			}
			if flavor == "" {
				for _, c := range cands {
					if flavorFitsNode(sampleNode, cat.FlavorsByName[c], psPodSpec) {
						flavor = c
						break
					}
				}
				if flavor == "" {
					if len(cands) > 0 {
						flavor = cands[0]
					} else {
						flavor = "default-flavor"
					}
				}
			}
			flavorsMap[res] = flavor
			rawReq := reqs[res]
			if rawReq == "" {
				rawReq = "0"
			}
			resourceUsage[res] = schema.MultiplyK8sQuantityExact(rawReq, cnt, res)
			if tasTopology == "" {
				tasTopology = asString(asMap(cat.FlavorsByName[flavor]["spec"])["topologyName"])
			}
		}

		psa := map[string]any{
			"name":          psName,
			"count":         cnt,
			"flavors":       flavorsMap,
			"resourceUsage": resourceUsage,
		}
		hasTopoReq := hasTopologyRequest(asMap(ps["topologyRequest"]))
		var assignment map[string]any
		fromOverride := false
		computedHere := false
		if ov, ok := opts.OverrideTASByPS[psName]; ok && ov != nil {
			assignment = deepCopyMap(ov)
			fromOverride = true
		} else if topoDoc, hasTopo := cat.TopologiesByName[tasTopology]; hasTopo && cnt > 0 && len(validPlacements) == cnt && hasTopoReq {
			allKnown := true
			for _, p := range validPlacements {
				if _, ok := cat.NodesByName[p]; !ok {
					allKnown = false
					break
				}
			}
			if allKnown {
				var levels []string
				for _, rawLv := range asSlice(asMap(topoDoc["spec"])["levels"]) {
					if nl := asString(asMap(rawLv)["nodeLabel"]); nl != "" {
						levels = append(levels, nl)
					}
				}
				assignment = schema.BuildTopologyAssignment(validPlacements, levels, cat.NodesByName)
				computedHere = true
			}
		} else if sPSA != nil && asMap(sPSA["topologyAssignment"]) != nil && hasTopoReq {
			assignment = deepCopyMap(asMap(sPSA["topologyAssignment"]))
		}
		if assignment != nil {
			psa["topologyAssignment"] = assignment
			if !fromOverride {
				taByPS[psName] = assignment
			}
		}
		if opts.DelayedTopologyReady && (assignment != nil || (hasTopoReq && !computedHere)) {
			psa["delayedTopologyRequest"] = "Ready"
		}
		outPSAs = append(outPSAs, psa)
	}
	return outPSAs, taByPS
}
