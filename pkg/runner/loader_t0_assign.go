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
	"sort"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func resolveCQAndLQForCandidate(
	cand *admittedInitialCandidate,
	pi *parsedInfra,
	manageJobsWithoutQueueName bool,
) (string, string) {
	ns := cand.Namespace
	rawMeta := asMap(cand.RawObj["metadata"])
	rawLabels := asMap(rawMeta["labels"])
	rawAnns := asMap(rawMeta["annotations"])

	tplLQ := ""
	if len(cand.RawObj) > 0 {
		for _, wfTpl := range schema.IterWorkflowPodTemplates(cand.RawObj, cand.Kind) {
			if tMeta := asMap(wfTpl.Template["metadata"]); tMeta != nil {
				tplLQ = firstNonEmpty(
					strings.TrimSpace(asString(asMap(tMeta["labels"])["kueue.x-k8s.io/queue-name"])),
					strings.TrimSpace(asString(asMap(tMeta["annotations"])["kueue.x-k8s.io/queue-name"])),
				)
				if tplLQ != "" {
					break
				}
			}
		}
	}

	execLQ := ""
	cqName := ""
	if cand.ExecInfo != nil {
		execLQ = cand.ExecInfo.LocalQueueName
		cqName = cand.ExecInfo.ClusterQueueName
	}
	lqName := firstNonEmpty(
		cand.LocalQueueName,
		execLQ,
		asString(rawLabels["kueue.x-k8s.io/queue-name"]),
		asString(rawAnns["kueue.x-k8s.io/queue-name"]),
		tplLQ,
	)

	hasKueueSignal := lqName != "" || cqName != "" || cand.ExecInfo != nil || schema.HasKueueQueueOrDomain(cand.RawObj, lqName, false)
	if cand.FromWorkflowsJSON && !hasKueueSignal {
		if schema.SystemNamespaces[cand.OrigNamespace] || !manageJobsWithoutQueueName {
			return "", ""
		}
	}

	if lqName != "" && cqName == "" {
		if lqDoc, ok := pi.LQsByKey[schema.NamespaceNameKey{Namespace: ns, Name: lqName}]; ok {
			cqName = asString(asMap(lqDoc["spec"])["clusterQueue"])
		}
	}

	sortedLQKeys := make([]schema.NamespaceNameKey, 0, len(pi.LQsByKey))
	for k := range pi.LQsByKey {
		sortedLQKeys = append(sortedLQKeys, k)
	}
	sort.Slice(sortedLQKeys, func(i, j int) bool {
		if sortedLQKeys[i].Namespace != sortedLQKeys[j].Namespace {
			return sortedLQKeys[i].Namespace < sortedLQKeys[j].Namespace
		}
		return sortedLQKeys[i].Name < sortedLQKeys[j].Name
	})

	if lqName == "" && cqName != "" {
		for _, k := range sortedLQKeys {
			if k.Namespace == ns && asString(asMap(pi.LQsByKey[k]["spec"])["clusterQueue"]) == cqName {
				lqName = k.Name
				break
			}
		}
	}

	if lqName == "" {
		var nsLQs []schema.NamespaceNameKey
		for _, k := range sortedLQKeys {
			if k.Namespace == ns {
				nsLQs = append(nsLQs, k)
			}
		}
		if len(nsLQs) == 1 {
			lqName = nsLQs[0].Name
			if cqName == "" {
				cqName = asString(asMap(pi.LQsByKey[nsLQs[0]]["spec"])["clusterQueue"])
			}
		}
	}

	if cqName == "" && len(pi.CQsByName) == 1 {
		for k := range pi.CQsByName {
			cqName = k
		}
	}

	if cqName != "" {
		if _, exists := pi.CQsByName[cqName]; exists && lqName == "" {
			synthLQ := schema.SanitizeK8sName(cqName+"-init-lq", MaxK8sNameLen)
			k := schema.NamespaceNameKey{Namespace: ns, Name: synthLQ}
			if _, ok := pi.LQsByKey[k]; !ok {
				pi.LQsByKey[k] = chamber.BuildLocalQueueManifest(synthLQ, ns, cqName)
			}
			lqName = synthLQ
		}
	}

	if cqName != "" {
		if _, exists := pi.CQsByName[cqName]; !exists {
			return "", ""
		}
	}
	if lqName != "" && cqName != "" {
		k := schema.NamespaceNameKey{Namespace: ns, Name: lqName}
		if _, exists := pi.LQsByKey[k]; !exists && !pi.PostT0LQKeys[k] {
			pi.LQsByKey[k] = chamber.BuildLocalQueueManifest(lqName, ns, cqName)
		}
	}
	return lqName, cqName
}

func resolvePodSetAssignmentForGroup(
	roleHash string,
	count int,
	reqs map[string]string,
	placements []string,
	cqDoc map[string]any,
	pi *parsedInfra,
	scrapedPSAs []map[string]any,
	psHint string,
	groupIndex, totalGroups int,
) (map[string]any, bool) {
	cqRGs := asSlice(asMap(cqDoc["spec"])["resourceGroups"])
	coveredToFlavors := map[string][]string{}
	var allCQFlavors []string
	seenAllFlv := map[string]bool{}
	for _, rgItem := range cqRGs {
		rg := asMap(rgItem)
		if rg == nil {
			continue
		}
		var flvs []string
		for _, fItem := range asSlice(rg["flavors"]) {
			if fm := asMap(fItem); fm != nil {
				if fn := asString(fm["name"]); fn != "" {
					flvs = append(flvs, fn)
					if !seenAllFlv[fn] {
						seenAllFlv[fn] = true
						allCQFlavors = append(allCQFlavors, fn)
					}
				}
			}
		}
		for _, cr := range asSlice(rg["coveredResources"]) {
			coveredToFlavors[asString(cr)] = flvs
		}
	}

	firstPlaced := ""
	for _, p := range placements {
		if p != "" {
			firstPlaced = p
			break
		}
	}
	var sampleNode map[string]any
	if firstPlaced != "" {
		sampleNode = pi.NodesByName[firstPlaced]
	}

	pickFlavor := func(candidates []string) string {
		for _, fn := range candidates {
			if nodeMatchesFlavor(sampleNode, pi.FlavorsByName[fn]) {
				return fn
			}
		}
		if len(candidates) > 0 {
			return candidates[0]
		}
		return "default-flavor"
	}

	var targetResources []string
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
	sort.Strings(targetResources)

	validPSAFlavors := func(sPSA map[string]any) map[string]string {
		out := map[string]string{}
		for rk, fnVal := range asMap(sPSA["flavors"]) {
			fn := asString(fnVal)
			if _, ok := pi.FlavorsByName[fn]; ok {
				out[rk] = fn
			}
		}
		return out
	}

	psaMatchesNode := func(sPSA map[string]any) bool {
		flvs := validPSAFlavors(sPSA)
		if len(flvs) == 0 {
			return false
		}
		if sampleNode == nil {
			return true
		}
		for _, fn := range flvs {
			if !nodeMatchesFlavor(sampleNode, pi.FlavorsByName[fn]) {
				return false
			}
		}
		return true
	}

	var matchedPSA map[string]any
	if len(scrapedPSAs) > 0 {
		for _, sPSA := range scrapedPSAs {
			n := asString(sPSA["name"])
			if n != "" && (n == psHint || n == roleHash) {
				matchedPSA = sPSA
				break
			}
		}
		if matchedPSA == nil && len(scrapedPSAs) == 1 {
			matchedPSA = scrapedPSAs[0]
		}
		if matchedPSA == nil {
			var nodeCompat []map[string]any
			for _, sPSA := range scrapedPSAs {
				if psaMatchesNode(sPSA) {
					nodeCompat = append(nodeCompat, sPSA)
				}
			}
			if len(nodeCompat) == 1 {
				matchedPSA = nodeCompat[0]
			} else if len(nodeCompat) > 1 {
				var countMatches []map[string]any
				for _, sPSA := range nodeCompat {
					if iv, ok := asIntExact(sPSA["count"]); ok && iv == count {
						countMatches = append(countMatches, sPSA)
					}
				}
				if len(countMatches) == 1 {
					matchedPSA = countMatches[0]
				}
			}
		}
		if matchedPSA == nil && len(scrapedPSAs) == totalGroups && groupIndex >= 0 && groupIndex < len(scrapedPSAs) && psaMatchesNode(scrapedPSAs[groupIndex]) {
			matchedPSA = scrapedPSAs[groupIndex]
		}
	}

	scrapedFlavors := map[string]string{}
	if matchedPSA != nil {
		scrapedFlavors = validPSAFlavors(matchedPSA)
	} else {
		flavorsSeen := map[string]map[string]bool{}
		for _, sPSA := range scrapedPSAs {
			for rk, fn := range validPSAFlavors(sPSA) {
				if flavorsSeen[rk] == nil {
					flavorsSeen[rk] = map[string]bool{}
				}
				flavorsSeen[rk][fn] = true
			}
		}
		for rk, fns := range flavorsSeen {
			if len(fns) == 1 {
				for fn := range fns {
					scrapedFlavors[rk] = fn
				}
			}
		}
	}

	flavorsMap := map[string]any{}
	resourceUsage := map[string]any{}
	assignedTASTopology := ""

	for _, rk := range targetResources {
		flvName := scrapedFlavors[rk]
		if flvName == "" {
			cands := coveredToFlavors[rk]
			if len(cands) == 0 {
				cands = allCQFlavors
			}
			flvName = pickFlavor(cands)
		}
		flavorsMap[rk] = flvName
		rawQty := reqs[rk]
		if rawQty == "" {
			rawQty = "0"
		}
		resourceUsage[rk] = schema.MultiplyK8sQuantityExact(rawQty, count, rk)
		if flvDoc := pi.FlavorsByName[flvName]; flvDoc != nil {
			if topoRef := asString(asMap(flvDoc["spec"])["topologyName"]); topoRef != "" && assignedTASTopology == "" {
				assignedTASTopology = topoRef
			}
		}
	}

	psa := map[string]any{
		"name":          roleHash,
		"count":         count,
		"flavors":       flavorsMap,
		"resourceUsage": resourceUsage,
	}

	usesTAS := false
	if assignedTASTopology != "" {
		if topoDoc, ok := pi.TopologiesByName[assignedTASTopology]; ok {
			var topoLevels []string
			for _, lvItem := range asSlice(asMap(topoDoc["spec"])["levels"]) {
				if lv := asMap(lvItem); lv != nil {
					if nl := asString(lv["nodeLabel"]); nl != "" {
						topoLevels = append(topoLevels, nl)
					}
				}
			}
			var validPlacements []string
			for _, p := range placements {
				ep := p
				if ep == "" {
					ep = firstPlaced
				}
				if ep != "" {
					validPlacements = append(validPlacements, ep)
				}
			}
			if len(validPlacements) == count {
				if ta := schema.BuildTopologyAssignment(validPlacements, topoLevels, pi.NodesByName); ta != nil {
					psa["topologyAssignment"] = ta
					usesTAS = true
				}
			}
		}
	}
	return psa, usesTAS
}

func firstCQFlavorDoc(cqDoc map[string]any, pi *parsedInfra) map[string]any {
	for _, rgItem := range asSlice(asMap(cqDoc["spec"])["resourceGroups"]) {
		for _, flvItem := range asSlice(asMap(rgItem)["flavors"]) {
			if fn := asString(asMap(flvItem)["name"]); fn != "" {
				return pi.FlavorsByName[fn]
			}
		}
	}
	return nil
}

func resolveCandidateFlavorDoc(cqDoc map[string]any, pi *parsedInfra, scrapedPSAs []map[string]any, psName string) map[string]any {
	var matched map[string]any
	if psName != "" {
		for _, p := range scrapedPSAs {
			if asString(p["name"]) == psName {
				matched = p
				break
			}
		}
	}
	if matched == nil && len(scrapedPSAs) == 1 {
		matched = scrapedPSAs[0]
	}
	cands := scrapedPSAs
	if matched != nil {
		cands = []map[string]any{matched}
	}
	for _, p := range cands {
		flvs := asMap(p["flavors"])
		if len(flvs) == 0 {
			continue
		}
		keys := sortedMapKeys(flvs)
		sort.SliceStable(keys, func(i, j int) bool {
			piAcc := keys[i] != "cpu" && keys[i] != "memory" && keys[i] != "pods" && keys[i] != "ephemeral-storage"
			pjAcc := keys[j] != "cpu" && keys[j] != "memory" && keys[j] != "pods" && keys[j] != "ephemeral-storage"
			if piAcc != pjAcc {
				return piAcc
			}
			return keys[i] < keys[j]
		})
		for _, rk := range keys {
			fn := asString(flvs[rk])
			if fn != "" {
				if fDoc, ok := pi.FlavorsByName[fn]; ok {
					return fDoc
				}
			}
		}
	}
	return firstCQFlavorDoc(cqDoc, pi)
}

func pickFittingNodeForPod(
	pi *parsedInfra,
	remNodeAlloc map[string]map[string]float64,
	reqs map[string]string,
	flvDoc map[string]any,
	usedNodes map[string]bool,
	allowedTADomains map[string]map[string]bool,
) string {
	type reqPair struct {
		key string
		val float64
	}
	parsedReqs := make([]reqPair, 0, len(reqs))
	for rk, rv := range reqs {
		parsedReqs = append(parsedReqs, reqPair{key: rk, val: schema.ParseK8sQuantity(rv, rk)})
	}
	allNodesUsed := len(usedNodes) >= len(pi.NodesByName)
	type pass struct {
		requireTA    bool
		preferUnused bool
	}
	passes := []pass{{false, true}, {false, false}}
	if len(allowedTADomains) > 0 {
		passes = []pass{{true, true}, {true, false}, {false, false}}
	}

	nodeNames := pi.NodeOrder
	if len(nodeNames) == 0 {
		nodeNames = sortedMapKeys(pi.NodesByName)
	}
	for _, p := range passes {
		if p.preferUnused && allNodesUsed {
			continue
		}
		for _, nName := range nodeNames {
			nDoc, exists := pi.NodesByName[nName]
			if !exists {
				continue
			}
			if p.preferUnused && usedNodes[nName] {
				continue
			}
			if !nodeMatchesFlavor(nDoc, flvDoc) {
				continue
			}
			if p.requireTA && len(allowedTADomains) > 0 {
				nLbls := asMap(asMap(nDoc["metadata"])["labels"])
				okTA := true
				for lk, allowedVals := range allowedTADomains {
					if !allowedVals[asString(nLbls[lk])] {
						okTA = false
						break
					}
				}
				if !okTA {
					continue
				}
			}
			nodeRem := remNodeAlloc[nName]
			if nodeRem == nil {
				continue
			}
			fits := true
			for _, rq := range parsedReqs {
				if avail, tracked := nodeRem[rq.key]; tracked && avail+1e-6 < rq.val {
					fits = false
					break
				}
			}
			if fits {
				for _, rq := range parsedReqs {
					if _, tracked := nodeRem[rq.key]; tracked {
						nodeRem[rq.key] -= rq.val
					}
				}
				return nName
			}
		}
	}
	for _, nName := range nodeNames {
		if _, exists := pi.NodesByName[nName]; exists {
			return nName
		}
	}
	return ""
}

func resolveT0PodEndEpoch(
	cand *admittedInitialCandidate,
	podDelEp *float64,
	opts initialBuildOptions,
	wfTrueDur, wfMult *float64,
	pastFullFallback string,
	allowAnnotationFallback bool,
) (*float64, error) {
	effDelEp := podDelEp
	ei := cand.ExecInfo
	if ei != nil {
		var preStartAdms []float64
		for _, ep := range ei.AdmittedEpochs {
			if ep <= opts.EffectiveStartEpoch+1e-6 {
				preStartAdms = append(preStartAdms, ep)
			}
		}
		activeAdmEp := opts.T0Epoch
		if len(preStartAdms) > 0 {
			activeAdmEp = preStartAdms[0]
			for _, ep := range preStartAdms[1:] {
				if ep > activeAdmEp {
					activeAdmEp = ep
				}
			}
		} else if len(ei.AdmittedEpochs) > 0 {
			activeAdmEp = ei.AdmittedEpochs[0]
			for _, ep := range ei.AdmittedEpochs[1:] {
				if ep < activeAdmEp {
					activeAdmEp = ep
				}
			}
		}
		hadInterruption := len(ei.PreemptedEpochs) > 0 || len(ei.InterruptedEpochs) > 0
		hadPostStartInt := false
		for _, ep := range ei.PreemptedEpochs {
			if ep > opts.EffectiveStartEpoch+1e-6 {
				hadPostStartInt = true
				break
			}
		}
		if !hadPostStartInt {
			for _, ep := range ei.InterruptedEpochs {
				if ep > opts.EffectiveStartEpoch+1e-6 {
					hadPostStartInt = true
					break
				}
			}
		}

		if ei.FullEndEpoch != nil && *ei.FullEndEpoch > opts.EffectiveStartEpoch && !hadPostStartInt &&
			(effDelEp == nil || (hadInterruption && *ei.FullEndEpoch > *effDelEp)) {
			v := *ei.FullEndEpoch
			effDelEp = &v
		} else if ei.FullDurationSec != nil && *ei.FullDurationSec > 0 && hadInterruption {
			endFromFull := activeAdmEp + *ei.FullDurationSec
			if endFromFull <= opts.EffectiveStartEpoch {
				if pastFullFallback == "full_duration" {
					endFromFull = opts.EffectiveStartEpoch + *ei.FullDurationSec
				} else {
					endFromFull = opts.EffectiveStartEpoch + opts.MinPodDurationSec
				}
			}
			if effDelEp == nil || endFromFull > *effDelEp {
				v := endFromFull
				effDelEp = &v
			}
		} else if effDelEp == nil && ei.FullDurationSec != nil && *ei.FullDurationSec > 0 {
			endFromFull := activeAdmEp + *ei.FullDurationSec
			if endFromFull > opts.EffectiveStartEpoch {
				v := endFromFull
				effDelEp = &v
			}
		} else if ei.IsInterruptedOnly() {
			resolvedTot, err := ei.ResolvedDurationSec(opts.DefaultExecSec, &schema.ResolveDurationOptions{
				InterruptedDurationMultiplier: opts.InterruptedDurationMultiplier,
				InterruptedDurationOverride:   opts.InterruptedDurationOverride,
				WorkflowTrueDurationSec:       wfTrueDur,
				WorkflowMissingMultiplier:     wfMult,
			})
			if err != nil {
				return nil, err
			}
			unintEnd := activeAdmEp + resolvedTot
			if effDelEp == nil || unintEnd > *effDelEp {
				v := unintEnd
				effDelEp = &v
			}
		}
	}
	if allowAnnotationFallback && effDelEp == nil && len(cand.RawObj) > 0 {
		if existingAnnDur, ok := extractExistingPodExecSeconds(cand.RawObj); ok && existingAnnDur > 0 {
			v := opts.EffectiveStartEpoch + existingAnnDur
			effDelEp = &v
		}
	}
	return effDelEp, nil
}

func resolveActivePreStartInterruptionEpoch(ei *schema.WorkloadExecutionInfo, effectiveStartEpoch float64, extraIntEpoch *float64) *float64 {
	var preStartInts []float64
	if ei != nil {
		for _, ep := range ei.PreemptedEpochs {
			if ep <= effectiveStartEpoch+1e-6 {
				preStartInts = append(preStartInts, ep)
			}
		}
		for _, ep := range ei.RequeueableInterruptedEpochs {
			if ep <= effectiveStartEpoch+1e-6 {
				preStartInts = append(preStartInts, ep)
			}
		}
	}
	if extraIntEpoch != nil && *extraIntEpoch <= effectiveStartEpoch+1e-6 {
		preStartInts = append(preStartInts, *extraIntEpoch)
	}
	if len(preStartInts) == 0 {
		return nil
	}
	maxPreInt := preStartInts[0]
	minPreInt := preStartInts[0]
	for _, ep := range preStartInts[1:] {
		if ep > maxPreInt {
			maxPreInt = ep
		}
		if ep < minPreInt {
			minPreInt = ep
		}
	}
	var preStartAdms []float64
	if ei != nil {
		for _, ep := range ei.AdmittedEpochs {
			if ep <= effectiveStartEpoch+1e-6 {
				preStartAdms = append(preStartAdms, ep)
			}
		}
	}
	if len(preStartAdms) > 0 {
		maxAdm := preStartAdms[0]
		for _, ep := range preStartAdms[1:] {
			if ep > maxAdm {
				maxAdm = ep
			}
		}
		if maxAdm > maxPreInt+1e-6 {
			return nil
		}
		hasPrior := false
		var lastAdm float64
		for _, ep := range preStartAdms {
			if ep <= maxPreInt+1e-6 {
				if !hasPrior || ep > lastAdm {
					lastAdm = ep
					hasPrior = true
				}
			}
		}
		if hasPrior {
			hasAfter := false
			var minAfter float64
			for _, ep := range preStartInts {
				if ep >= lastAdm-1e-6 {
					if !hasAfter || ep < minAfter {
						minAfter = ep
						hasAfter = true
					}
				}
			}
			if hasAfter {
				return &minAfter
			}
		}
	}
	return &minPreInt
}

func wasReadmittedAfterPreStartInterruptions(ei *schema.WorkloadExecutionInfo, effectiveStartEpoch float64, extraIntEpoch *float64) bool {
	return resolveActivePreStartInterruptionEpoch(ei, effectiveStartEpoch, extraIntEpoch) == nil
}
