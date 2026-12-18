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
	"errors"
	"fmt"
	"maps"
	"math"
	"sort"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// MaxSynthesizedT0PodsPerWorkload caps synthesized or bootstrapped T0 pods for a single
// workload so malformed scenario JSON fails fast instead of looping or panicking with OOM.
const MaxSynthesizedT0PodsPerWorkload = 100000

func bootstrapInitialDeployment(
	cand *admittedInitialCandidate,
	candPods []schema.ScrapedPodEntry,
	lqName, cqName string,
	pi *parsedInfra,
	remNodeAlloc map[string]map[string]float64,
	opts initialBuildOptions,
) (InitialDeploymentBootstrap, error) {
	desiredReplicas := 1
	if t0HasObject(cand.RawObj) {
		if depSpecRaw := schema.AsMap(cand.RawObj.Object["spec"]); depSpecRaw != nil && depSpecRaw["replicas"] != nil {
			desiredReplicas = max(0, schema.ParseIntOr(depSpecRaw["replicas"], 1))
		}
	}
	var kAdmitted int
	if cand.ReadyReplicas != nil {
		kAdmitted = min(desiredReplicas, max(0, *cand.ReadyReplicas))
		if kAdmitted == 0 && len(candPods) > 0 {
			kAdmitted = min(desiredReplicas, len(candPods))
		}
	} else if len(candPods) > 0 {
		kAdmitted = min(desiredReplicas, len(candPods))
	} else {
		kAdmitted = desiredReplicas
	}
	if kAdmitted > MaxSynthesizedT0PodsPerWorkload {
		return InitialDeploymentBootstrap{}, fmt.Errorf("Deployment %s/%s requires %d admitted T0 pods, exceeding maximum supported %d", cand.Namespace, cand.Name, kAdmitted, MaxSynthesizedT0PodsPerWorkload)
	}

	psGroupsDep := extractWorkflowPodSetTemplates(cand.RawObj, "Deployment")
	if len(psGroupsDep) == 0 && desiredReplicas == 0 && t0HasObject(cand.RawObj) {
		rawDepOne := schema.CloneUnstructured(cand.RawObj)
		schema.EnsureMap(rawDepOne.Object, "spec")["replicas"] = int64(1)
		psGroupsDep = extractWorkflowPodSetTemplates(rawDepOne, "Deployment")
	}
	depPerPodReqs := map[string]string{"cpu": "1", "memory": "1Gi"}
	depIsTAS := false
	if len(psGroupsDep) > 0 {
		depPerPodReqs = copyStringMap(psGroupsDep[0].Reqs)
		depIsTAS = psGroupsDep[0].IsTAS
	}

	cqDocDep := pi.CQs[cqName]
	var scrapedPSAs []kueuev1beta2.PodSetAssignment
	if cand.ExecInfo != nil {
		scrapedPSAs = cand.ExecInfo.PodSetAssignments
	}
	flvDocDep := resolveCandidateFlavorDoc(cqDocDep, pi, scrapedPSAs, "")

	var depPlacements []string
	usedDepNodes := map[string]bool{}
	for i := 0; i < min(kAdmitted, len(candPods)); i++ {
		plc := t0PodPlacement(candPods[i].Payload)
		depPlacements = append(depPlacements, plc)
		if plc != "" {
			usedDepNodes[plc] = true
		}
	}
	for len(depPlacements) < kAdmitted {
		chosenNode := pickFittingNodeForPod(pi, remNodeAlloc, depPerPodReqs, flvDocDep, usedDepNodes, nil)
		if chosenNode != "" {
			usedDepNodes[chosenNode] = true
		}
		depPlacements = append(depPlacements, chosenNode)
	}

	depUnstructured := prepareDeploymentManifest(
		cand.RawObj, lqName, opts.PauseImageOverride, opts.OverrideWorkloadNamespace,
		opts.Speedup, opts.MinPodDurationSec, opts.PreserveMultiKueue,
	)
	depManifest, err := schema.FromUnstructured[appsv1.Deployment](depUnstructured)
	if err != nil {
		return InitialDeploymentBootstrap{}, fmt.Errorf("decode Deployment %s/%s: %w", cand.Namespace, cand.Name, err)
	}
	if depManifest == nil {
		depManifest = &appsv1.Deployment{}
	}
	depManifest.TypeMeta = metav1.TypeMeta{
		APIVersion: "apps/v1",
		Kind:       "Deployment",
	}
	depLabels := copyStringMap(depManifest.Labels)
	appliedDepName := depManifest.Name
	if appliedDepName == "" {
		appliedDepName = cand.Name
	}

	rawAnnsDep := unstructuredMetaStringMap(cand.RawObj, "annotations")
	pcNameDep, prioValDep, err := resolveCandidatePriority(cand, pi, depLabels, rawAnnsDep)
	if err != nil {
		return InitialDeploymentBootstrap{}, err
	}
	origAgeDep := computeInitialAgeSec(cand, opts.EffectiveStartEpoch, opts.Speedup)

	flavorsCopy := make(map[string]*kueuev1beta2.ResourceFlavor, len(pi.FlavorsByName))
	maps.Copy(flavorsCopy, pi.FlavorsByName)
	toposCopy := make(map[string]*kueuev1beta2.Topology, len(pi.Topologies))
	maps.Copy(toposCopy, pi.Topologies)
	nodesCopy := make(map[string]*corev1.Node, len(pi.Nodes))
	maps.Copy(nodesCopy, pi.Nodes)
	var scrapedPSAsCopy []kueuev1beta2.PodSetAssignment
	if len(scrapedPSAs) > 0 {
		scrapedPSAsCopy = make([]kueuev1beta2.PodSetAssignment, len(scrapedPSAs))
		for i := range scrapedPSAs {
			scrapedPSAsCopy[i] = *scrapedPSAs[i].DeepCopy()
		}
	}

	return InitialDeploymentBootstrap{
		Namespace:                cand.Namespace,
		Name:                     cand.Name,
		AppliedName:              appliedDepName,
		LocalQueueName:           lqName,
		ClusterQueueName:         cqName,
		DesiredReplicas:          desiredReplicas,
		AdmittedReplicas:         kAdmitted,
		Paused:                   depManifest.Spec.Paused,
		OriginalAgeSec:           origAgeDep,
		Placements:               depPlacements,
		PerPodRequests:           depPerPodReqs,
		PriorityClassName:        pcNameDep,
		Priority:                 prioValDep,
		IsTAS:                    depIsTAS,
		Manifest:                 depManifest,
		CQDoc:                    cqDocDep,
		FlavorsByName:            flavorsCopy,
		TopologiesByName:         toposCopy,
		NodesByName:              nodesCopy,
		ScrapedPodSetAssignments: scrapedPSAsCopy,
		IncarnationIndex:         cand.IncarnationIndex,
	}, nil
}

func synthesizeMissingT0Pods(
	cand *admittedInitialCandidate,
	candPods []schema.ScrapedPodEntry,
	lqName, cqName string,
	pi *parsedInfra,
	remNodeAlloc map[string]map[string]float64,
	opts initialBuildOptions,
) ([]schema.ScrapedPodEntry, error) {
	outPods := append([]schema.ScrapedPodEntry(nil), candPods...)
	var psGroups []workflowPodSetTemplateGroup

	if cand.FromWorkflowsJSON && lqName != "" && cqName != "" {
		if cand.Kind == "PodGroup" {
			type pgKey struct {
				psName  string
				profile string
			}
			psMap := map[pgKey]int{}
			for _, mObj := range cand.MemberObjs {
				for _, grp := range extractWorkflowPodSetTemplates(mObj, "Pod") {
					gk := pgKey{psName: grp.PodSetName, profile: canonicalResourceProfileKeyStr(grp.Reqs)}
					if idx, exists := psMap[gk]; exists {
						if grp.Count > math.MaxInt-psGroups[idx].Count {
							psGroups[idx].Count = math.MaxInt
						} else {
							psGroups[idx].Count += grp.Count
						}
						psGroups[idx].IsTAS = psGroups[idx].IsTAS || grp.IsTAS
					} else {
						psMap[gk] = len(psGroups)
						psGroups = append(psGroups, grp)
					}
				}
			}
			if len(psGroups) == 1 && len(cand.MemberObjs) > 0 {
				pgTotStr := strings.TrimSpace(getPodMetaAnnotationOrLabel(cand.MemberObjs[0], "kueue.x-k8s.io/pod-group-total-count"))
				if pgTotStr != "" {
					pgTot, err := strconv.Atoi(pgTotStr)
					if errors.Is(err, strconv.ErrRange) && !strings.HasPrefix(pgTotStr, "-") {
						return nil, fmt.Errorf("PodGroup %s/%s specifies out-of-range pod-group-total-count=%q, exceeding maximum supported %d", cand.Namespace, cand.Name, pgTotStr, MaxSynthesizedT0PodsPerWorkload)
					}
					if err == nil && pgTot > psGroups[0].Count {
						psGroups[0].Count = pgTot
					}
				}
			}
		} else if t0HasObject(cand.RawObj) {
			psGroups = extractWorkflowPodSetTemplates(cand.RawObj, cand.Kind)
		}
	}

	expectedTotal := 0
	for _, g := range psGroups {
		if g.Count > MaxSynthesizedT0PodsPerWorkload || g.Count > math.MaxInt-expectedTotal {
			return nil, fmt.Errorf("%s %s/%s requires T0 pod count exceeding maximum supported %d (PodSet %q count=%d)", cand.Kind, cand.Namespace, cand.Name, MaxSynthesizedT0PodsPerWorkload, g.PodSetName, g.Count)
		}
		expectedTotal += g.Count
	}
	if expectedTotal > MaxSynthesizedT0PodsPerWorkload {
		return nil, fmt.Errorf("%s %s/%s expects %d T0 pods, exceeding maximum supported %d", cand.Kind, cand.Namespace, cand.Name, expectedTotal, MaxSynthesizedT0PodsPerWorkload)
	}
	if len(psGroups) == 0 || len(outPods) >= expectedTotal {
		return outPods, nil
	}

	cqDocTmp := pi.CQs[cqName]
	var scrapedPSAs []kueuev1beta2.PodSetAssignment
	if cand.ExecInfo != nil {
		scrapedPSAs = cand.ExecInfo.PodSetAssignments
	}
	flvDocDefault := resolveCandidateFlavorDoc(cqDocTmp, pi, scrapedPSAs, "")

	allowedTADomains := map[string]map[string]bool{}
	addTADomain := func(lvlKey, val string) {
		if allowedTADomains[lvlKey] == nil {
			allowedTADomains[lvlKey] = map[string]bool{}
		}
		allowedTADomains[lvlKey][val] = true
	}
	for _, sPSA := range scrapedPSAs {
		taObj := sPSA.TopologyAssignment
		if taObj == nil {
			continue
		}
		taLevels := taObj.Levels
		for _, slObj := range taObj.Slices {
			for lIdx, lvObj := range slObj.ValuesPerLevel {
				if lIdx >= len(taLevels) {
					break
				}
				lvlKey := taLevels[lIdx]
				if lvObj.Universal != nil {
					addTADomain(lvlKey, *lvObj.Universal)
				}
				if lvObj.Individual != nil {
					pfx := ""
					if lvObj.Individual.Prefix != nil {
						pfx = *lvObj.Individual.Prefix
					}
					sfx := ""
					if lvObj.Individual.Suffix != nil {
						sfx = *lvObj.Individual.Suffix
					}
					for _, rt := range lvObj.Individual.Roots {
						addTADomain(lvlKey, pfx+rt+sfx)
					}
				}
			}
		}
	}

	var wfTrue, wfMult *float64
	if t0HasObject(cand.RawObj) {
		wfTrue, wfMult = schema.ExtractWorkflowTrueDurationAndMultiplier(cand.RawObj.Object)
	}
	synthDelEp, err := resolveT0PodEndEpoch(cand, nil, opts, wfTrue, wfMult, "full_duration", true)
	if err != nil {
		return nil, err
	}

	// Two-pass allocation: exact profile matches first, then unmatched linked pods.
	unmatched := append([]schema.ScrapedPodEntry(nil), outPods...)
	groupHave := make([]int, len(psGroups))
	groupMatchedReqs := make([]map[string]string, len(psGroups))
	podReqMap := func(pl *schema.ScrapedPodPayload) map[string]string {
		if pl == nil {
			return nil
		}
		return pl.ResourceRequest
	}

	for gI, grp := range psGroups {
		profGrp := canonicalResourceProfileKeyStr(grp.Reqs)
		var still []schema.ScrapedPodEntry
		for _, ptEx := range unmatched {
			if groupHave[gI] < grp.Count && canonicalResourceProfileKeyStr(podReqMap(ptEx.Payload)) == profGrp {
				groupHave[gI]++
			} else {
				still = append(still, ptEx)
			}
		}
		unmatched = still
	}
	for gI, grp := range psGroups {
		if len(unmatched) == 0 || groupHave[gI] >= grp.Count {
			continue
		}
		accelGrp := canonicalAccelProfileKeyStr(grp.Reqs)
		sort.SliceStable(unmatched, func(i, j int) bool {
			piMatchPS := unmatched[i].Payload != nil && unmatched[i].Payload.PodSetName == grp.PodSetName
			pjMatchPS := unmatched[j].Payload != nil && unmatched[j].Payload.PodSetName == grp.PodSetName
			if piMatchPS != pjMatchPS {
				return piMatchPS
			}
			if accelGrp != "" {
				piAcc := canonicalAccelProfileKeyStr(podReqMap(unmatched[i].Payload)) == accelGrp
				pjAcc := canonicalAccelProfileKeyStr(podReqMap(unmatched[j].Payload)) == accelGrp
				if piAcc != pjAcc {
					return piAcc
				}
			}
			return false
		})
		takeCnt := min(grp.Count-groupHave[gI], len(unmatched))
		if takeCnt > 0 {
			if sampleReqs := extractPodResourceRequests(unmatched[0].Payload); len(sampleReqs) > 0 {
				groupMatchedReqs[gI] = sampleReqs
			}
			groupHave[gI] += takeCnt
			unmatched = unmatched[takeCnt:]
		}
	}

	synthIdx := len(outPods)
	usedCandNodes := map[string]bool{}
	for _, ptC := range outPods {
		if plc := t0PodPlacement(ptC.Payload); plc != "" {
			usedCandNodes[plc] = true
		}
	}

	for gI, grp := range psGroups {
		missingCnt := max(0, grp.Count-groupHave[gI])
		effReqs := grp.Reqs
		if groupMatchedReqs[gI] != nil {
			effReqs = groupMatchedReqs[gI]
		}
		grpFlvDoc := flvDocDefault
		if len(scrapedPSAs) > 0 {
			grpFlvDoc = resolveCandidateFlavorDoc(cqDocTmp, pi, scrapedPSAs, grp.PodSetName)
		}
		for m := 0; m < missingCnt; m++ {
			chosenNode := pickFittingNodeForPod(pi, remNodeAlloc, effReqs, grpFlvDoc, usedCandNodes, allowedTADomains)
			if chosenNode != "" {
				usedCandNodes[chosenNode] = true
			}
			synthPName := schema.SanitizeK8sName(cand.Name+"-"+grp.PodSetName+"-"+strconv.Itoa(synthIdx), MaxK8sNameLen)
			synthIdx++
			outPods = append(outPods, schema.ScrapedPodEntry{
				Namespace: cand.Namespace,
				PodName:   synthPName,
				EvEpoch:   opts.T0Epoch,
				Payload: &schema.ScrapedPodPayload{
					APIVersion:      "v1",
					Kind:            "Pod",
					Name:            synthPName,
					Namespace:       cand.Namespace,
					Placement:       chosenNode,
					ResourceRequest: schema.FlexStringMap(copyStringMap(effReqs)),
					PodSetName:      grp.PodSetName,
					IsTAS:           grp.IsTAS,
				},
				DeleteEpoch: synthDelEp,
			})
		}
	}
	return outPods, nil
}
