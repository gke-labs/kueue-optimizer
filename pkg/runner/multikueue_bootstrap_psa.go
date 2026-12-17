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
	"slices"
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
			if name := schema.MetaName(n); name != "" {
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
		if n := schema.MetaName(d); n != "" {
			out[n] = d
		}
	}
	return out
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
		podProfiles[i] = canonicalResourceProfileKeyStr(pod.ResourceRequest)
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
			prof = schema.CanonicalResourceProfile(schema.ExtractPodSpecResources(psSpec, false))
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
	coveredToFlavors, allCQFlavors := extractCQResourceGroupFlavors(opts.CQDoc)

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
		targetRes := selectTargetResources(reqs, coveredToFlavors, true)

		sPSA := scrapedByName[psName]
		if sPSA == nil && len(opts.ScrapedPSAs) == 1 {
			sPSA = opts.ScrapedPSAs[0]
		}
		rawScrapedFlvs := asMap(sPSA["flavors"])

		entry := buildPodSetAssignmentEntry(
			psName, cnt, targetRes, reqs,
			coveredToFlavors, allCQFlavors, cat.FlavorsByName, sampleNode, psPodSpec,
			func(res string, cands []string) string {
				scrapedFlv := asString(rawScrapedFlvs[res])
				if scrapedFlv != "" && (len(cands) == 0 || slices.Contains(cands, scrapedFlv)) && flavorFitsNode(sampleNode, cat.FlavorsByName[scrapedFlv], psPodSpec) {
					return scrapedFlv
				}
				return ""
			},
		)
		psa := entry.PSA
		hasTopoReq := hasTopologyRequest(asMap(ps["topologyRequest"]))
		var assignment map[string]any
		fromOverride := false
		computedHere := false
		if ov, ok := opts.OverrideTASByPS[psName]; ok && ov != nil {
			assignment = deepCopyMap(ov)
			fromOverride = true
		} else if topoDoc, hasTopo := cat.TopologiesByName[entry.TASTopology]; hasTopo && cnt > 0 && len(validPlacements) == cnt && hasTopoReq {
			allKnown := true
			for _, p := range validPlacements {
				if _, ok := cat.NodesByName[p]; !ok {
					allKnown = false
					break
				}
			}
			if allKnown {
				assignment = schema.BuildTopologyAssignment(validPlacements, extractTopologyLevels(topoDoc), cat.NodesByName)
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
