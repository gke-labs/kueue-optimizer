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
	"os"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/chamber"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func resolveCQAndLQForCandidate(
	cand *admittedInitialCandidate,
	pi *parsedInfra,
	manageJobsWithoutQueueName bool,
) (string, string) {
	ns := cand.Namespace
	rawLabels := unstructuredMetaStringMap(cand.RawObj, "labels")
	rawAnns := unstructuredMetaStringMap(cand.RawObj, "annotations")

	tplLQ := ""
	if t0HasObject(cand.RawObj) || len(cand.MemberObjs) > 0 {
		for _, wfTpl := range iterCandidatePodTemplates(cand) {
			if tMeta := schema.AsMap(wfTpl.Template["metadata"]); tMeta != nil {
				tplLQ = firstNonEmpty(
					strings.TrimSpace(schema.FormatScalar(schema.AsMap(tMeta["labels"])["kueue.x-k8s.io/queue-name"])),
					strings.TrimSpace(schema.FormatScalar(schema.AsMap(tMeta["annotations"])["kueue.x-k8s.io/queue-name"])),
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
		rawLabels["kueue.x-k8s.io/queue-name"],
		rawAnns["kueue.x-k8s.io/queue-name"],
		tplLQ,
	)

	hasKueueDomain := t0HasObject(cand.RawObj) && schema.HasKueueQueueOrDomain(cand.RawObj.Object, lqName, false)
	hasKueueSignal := lqName != "" || cqName != "" || cand.ExecInfo != nil || hasKueueDomain
	if cand.FromWorkflowsJSON && !hasKueueSignal {
		if schema.SystemNamespaces[cand.OrigNamespace] || !manageJobsWithoutQueueName {
			return "", ""
		}
	}

	if lqName != "" && cqName == "" {
		if lqDoc, ok := pi.LQsByKey[schema.NamespaceNameKey{Namespace: ns, Name: lqName}]; ok && lqDoc != nil {
			cqName = string(lqDoc.Spec.ClusterQueue)
		}
	}

	sortedLQKeys := sortedNSNameKeys(pi.LQsByKey)

	if lqName == "" && cqName != "" {
		for _, k := range sortedLQKeys {
			if lqDoc := pi.LQsByKey[k]; k.Namespace == ns && lqDoc != nil && string(lqDoc.Spec.ClusterQueue) == cqName {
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
				if lqDoc := pi.LQsByKey[nsLQs[0]]; lqDoc != nil {
					cqName = string(lqDoc.Spec.ClusterQueue)
				}
			}
		}
	}

	if cqName == "" && len(pi.CQs) == 1 {
		cqName = schema.SortedKeys(pi.CQs)[0]
	}

	if cqName != "" {
		if _, hasCQ := pi.CQs[cqName]; hasCQ && lqName == "" {
			synthLQ := schema.SanitizeK8sName(cqName+"-init-lq", MaxK8sNameLen)
			k := schema.NamespaceNameKey{Namespace: ns, Name: synthLQ}
			if _, ok := pi.LQsByKey[k]; !ok {
				pi.LQsByKey[k] = chamber.BuildLocalQueueManifest(synthLQ, ns, cqName)
			}
			lqName = synthLQ
		}
	}

	if cqName != "" {
		if _, hasCQ := pi.CQs[cqName]; !hasCQ {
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
	cqDoc *kueuev1beta2.ClusterQueue,
	pi *parsedInfra,
	scrapedPSAs []kueuev1beta2.PodSetAssignment,
	psHint string,
	groupIndex, totalGroups int,
) (kueuev1beta2.PodSetAssignment, bool) {
	coveredToFlavors, allCQFlavors := extractCQResourceGroupFlavors(cqDoc)

	firstPlaced := ""
	for _, p := range placements {
		if p != "" {
			firstPlaced = p
			break
		}
	}
	var sampleNode *corev1.Node
	if firstPlaced != "" {
		sampleNode = pi.Nodes[firstPlaced]
	}

	targetResources := selectTargetResources(reqs, coveredToFlavors, false)

	validPSAFlavors := func(sPSA kueuev1beta2.PodSetAssignment) map[string]string {
		out := map[string]string{}
		for rk, fnRef := range sPSA.Flavors {
			fn := string(fnRef)
			if _, ok := pi.FlavorsByName[fn]; ok {
				out[string(rk)] = fn
			}
		}
		return out
	}

	psaMatchesNode := func(sPSA kueuev1beta2.PodSetAssignment) bool {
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

	var matchedPSA *kueuev1beta2.PodSetAssignment
	if len(scrapedPSAs) > 0 {
		for i := range scrapedPSAs {
			n := string(scrapedPSAs[i].Name)
			if n != "" && (n == psHint || n == roleHash) {
				matchedPSA = &scrapedPSAs[i]
				break
			}
		}
		if matchedPSA == nil && len(scrapedPSAs) == 1 {
			matchedPSA = &scrapedPSAs[0]
		}
		if matchedPSA == nil {
			var nodeCompat []*kueuev1beta2.PodSetAssignment
			for i := range scrapedPSAs {
				if psaMatchesNode(scrapedPSAs[i]) {
					nodeCompat = append(nodeCompat, &scrapedPSAs[i])
				}
			}
			if len(nodeCompat) == 1 {
				matchedPSA = nodeCompat[0]
			} else if len(nodeCompat) > 1 {
				var countMatches []*kueuev1beta2.PodSetAssignment
				for _, sPSA := range nodeCompat {
					if sPSA.Count != nil && int(*sPSA.Count) == count {
						countMatches = append(countMatches, sPSA)
					}
				}
				if len(countMatches) == 1 {
					matchedPSA = countMatches[0]
				}
			}
		}
		if matchedPSA == nil && len(scrapedPSAs) == totalGroups && groupIndex >= 0 && groupIndex < len(scrapedPSAs) && psaMatchesNode(scrapedPSAs[groupIndex]) {
			matchedPSA = &scrapedPSAs[groupIndex]
		}
	}

	scrapedFlavors := map[string]string{}
	if matchedPSA != nil {
		scrapedFlavors = validPSAFlavors(*matchedPSA)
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

	entry := buildPodSetAssignmentEntry(
		roleHash, count, targetResources, reqs,
		coveredToFlavors, allCQFlavors, pi.FlavorsByName, sampleNode, nil,
		func(rk string, _ []string) string { return scrapedFlavors[rk] },
	)
	psa := entry.PSA
	usesTAS := false
	if entry.TASTopology != "" {
		if topoDoc, ok := pi.Topologies[entry.TASTopology]; ok {
			topoLevels := extractTopologyLevels(topoDoc)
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
				if ta := schema.BuildTopologyAssignment(validPlacements, topoLevels, pi.Nodes); ta != nil {
					psa.TopologyAssignment = ta
					usesTAS = true
				}
			}
		}
	}
	return psa, usesTAS
}

func firstCQFlavorDoc(cqDoc *kueuev1beta2.ClusterQueue, pi *parsedInfra) *kueuev1beta2.ResourceFlavor {
	if _, all := extractCQResourceGroupFlavors(cqDoc); len(all) > 0 {
		return pi.FlavorsByName[all[0]]
	}
	return nil
}

func resolveCandidateFlavorDoc(cqDoc *kueuev1beta2.ClusterQueue, pi *parsedInfra, scrapedPSAs []kueuev1beta2.PodSetAssignment, psName string) *kueuev1beta2.ResourceFlavor {
	var matched *kueuev1beta2.PodSetAssignment
	if psName != "" {
		for i := range scrapedPSAs {
			if string(scrapedPSAs[i].Name) == psName {
				matched = &scrapedPSAs[i]
				break
			}
		}
	}
	if matched == nil && len(scrapedPSAs) == 1 {
		matched = &scrapedPSAs[0]
	}
	cands := scrapedPSAs
	if matched != nil {
		cands = []kueuev1beta2.PodSetAssignment{*matched}
	}
	for _, p := range cands {
		if len(p.Flavors) == 0 {
			continue
		}
		keys := make([]string, 0, len(p.Flavors))
		for rk := range p.Flavors {
			keys = append(keys, string(rk))
		}
		sort.Strings(keys)
		sort.SliceStable(keys, func(i, j int) bool {
			piAcc := keys[i] != "cpu" && keys[i] != "memory" && keys[i] != "pods" && keys[i] != "ephemeral-storage"
			pjAcc := keys[j] != "cpu" && keys[j] != "memory" && keys[j] != "pods" && keys[j] != "ephemeral-storage"
			if piAcc != pjAcc {
				return piAcc
			}
			return keys[i] < keys[j]
		})
		for _, rk := range keys {
			fn := string(p.Flavors[corev1.ResourceName(rk)])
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
	flvDoc *kueuev1beta2.ResourceFlavor,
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
	allNodesUsed := len(usedNodes) >= len(pi.Nodes)
	type pass struct {
		requireTA    bool
		preferUnused bool
	}
	passes := []pass{{false, true}, {false, false}}
	if len(allowedTADomains) > 0 {
		passes = []pass{{true, true}, {true, false}, {false, false}}
	}

	nodeNames := schema.SortedKeys(pi.Nodes)
	for _, p := range passes {
		if p.preferUnused && allNodesUsed {
			continue
		}
		for _, nName := range nodeNames {
			nDoc, exists := pi.Nodes[nName]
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
				var nLbls map[string]string
				if nDoc != nil {
					nLbls = nDoc.Labels
				}
				okTA := true
				for lk, allowedVals := range allowedTADomains {
					if !allowedVals[nLbls[lk]] {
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
	// No node had sufficient remaining allocatable capacity: warn explicitly and choose the
	// least-oversubscribed flavor-matching node (falling back to any node only if no node matches flavor)
	// rather than silently dumping onto nodeNames[0].
	bestNode := ""
	bestDeficit := 0.0
	for _, requireFlavor := range []bool{true, false} {
		for _, nName := range nodeNames {
			nDoc := pi.Nodes[nName]
			if requireFlavor && !nodeMatchesFlavor(nDoc, flvDoc) {
				continue
			}
			deficit := 0.0
			if nodeRem := remNodeAlloc[nName]; nodeRem != nil {
				for _, rq := range parsedReqs {
					if avail, tracked := nodeRem[rq.key]; tracked && avail < rq.val {
						deficit += rq.val - avail
					}
				}
			}
			if bestNode == "" || deficit < bestDeficit {
				bestNode = nName
				bestDeficit = deficit
			}
		}
		if bestNode != "" {
			break
		}
	}
	if bestNode != "" {
		if nodeRem := remNodeAlloc[bestNode]; nodeRem != nil {
			for _, rq := range parsedReqs {
				if _, tracked := nodeRem[rq.key]; tracked {
					nodeRem[rq.key] -= rq.val
				}
			}
		}
		fmt.Fprintf(os.Stderr, "WARNING: synthetic t0 pod requests %v exceed remaining capacity on all matching nodes; oversubscribing node %q\n", reqs, bestNode)
	}
	return bestNode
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
	if allowAnnotationFallback && effDelEp == nil && t0HasObject(cand.RawObj) && !isWorkflowMarkedInfinite(cand.RawObj) {
		if existingAnnDur, ok := schema.ExtractExistingPodExecSeconds(cand.RawObj.Object); ok && existingAnnDur > 0 {
			v := opts.EffectiveStartEpoch + existingAnnDur
			effDelEp = &v
		}
	}
	return effDelEp, nil
}

// isWorkflowMarkedInfinite reports whether obj is explicitly annotated as an unbounded/infinite
// workload (at top-level metadata or across all of its pod templates), so placeholder execution
// durations such as 864000s are not misinterpreted as finite remaining lifetimes.
func isWorkflowMarkedInfinite(obj *unstructured.Unstructured) bool {
	if !t0HasObject(obj) {
		return false
	}
	hasInfAnn := func(rawObj *unstructured.Unstructured) bool {
		anns := schema.MetaAnnotations(rawObj.Object)
		return strings.EqualFold(schema.FormatScalar(anns["kueue-optimizer.gke.io/infinite-duration"]), "true") ||
			strings.EqualFold(schema.FormatScalar(anns["kueue-optimizer.gke.io/long-running-pod"]), "true")
	}
	if hasInfAnn(obj) {
		return true
	}
	tpls := schema.IterWorkflowPodTemplates(obj.Object, "")
	if len(tpls) == 0 {
		return false
	}
	for _, tpl := range tpls {
		if !hasInfAnn(&unstructured.Unstructured{Object: tpl.Template}) {
			return false
		}
	}
	return true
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
