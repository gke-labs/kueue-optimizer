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

package scenarioreadme

import (
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func podsAndRequestsFromShapes(shapes []schema.PodSetShape) (int, map[string]float64, map[string]float64) {
	totalPods := 0
	totalReqs := make(map[string]float64)
	var samplePodReqs map[string]float64
	for _, s := range shapes {
		if len(s.PerPodRequests) > 0 && len(samplePodReqs) == 0 {
			samplePodReqs = maps.Clone(s.PerPodRequests)
		}
		totalPods += s.PodCount
		for rk, rv := range s.PerPodRequests {
			totalReqs[rk] += rv * float64(s.PodCount)
		}
	}
	if totalPods < 1 {
		totalPods = 1
	}
	totalReqs["pods"] = float64(totalPods)
	if samplePodReqs == nil {
		samplePodReqs = make(map[string]float64)
	}
	return totalPods, totalReqs, samplePodReqs
}

func mergePodSetShapes(existing, incoming []schema.PodSetShape) []schema.PodSetShape {
	byKey := make(map[string]int)
	out := make([]schema.PodSetShape, 0, len(existing)+len(incoming))
	for _, shape := range append(slices.Clone(existing), incoming...) {
		if shape.PodCount <= 0 {
			continue
		}
		gk := shape.PodSetName + "\x00" + canonicalProfileKey(canonicalProfileFromReqs(shape.PerPodRequests))
		if idx, exists := byKey[gk]; exists {
			out[idx].PodCount += shape.PodCount
		} else {
			byKey[gk] = len(out)
			out = append(out, schema.PodSetShape{
				PodSetName:     shape.PodSetName,
				PodCount:       shape.PodCount,
				PerPodRequests: maps.Clone(shape.PerPodRequests),
			})
		}
	}
	return out
}

type workflowParseState struct {
	allIncarnations       []*ParsedWorkload
	activeTopWorkflows    map[schema.OwnerKindNameKey]*float64
	activeParsedByKey     map[schema.OwnerKindNameKey]*ParsedWorkload
	incarnationCounts     map[schema.OwnerKindNameKey]int
	podgroupsByKey        map[schema.NamespaceNameKey]*ParsedWorkload
	activePodgroupMembers map[schema.NamespaceNameKey]map[string]bool
	podToPGKey            map[schema.NamespaceNameKey]schema.NamespaceNameKey
}

func newWorkflowParseState() *workflowParseState {
	return &workflowParseState{
		activeTopWorkflows:    make(map[schema.OwnerKindNameKey]*float64),
		activeParsedByKey:     make(map[schema.OwnerKindNameKey]*ParsedWorkload),
		incarnationCounts:     make(map[schema.OwnerKindNameKey]int),
		podgroupsByKey:        make(map[schema.NamespaceNameKey]*ParsedWorkload),
		activePodgroupMembers: make(map[schema.NamespaceNameKey]map[string]bool),
		podToPGKey:            make(map[schema.NamespaceNameKey]schema.NamespaceNameKey),
	}
}

func handleWorkflowDeletedEvent(
	state *workflowParseState,
	wfNS, kind, wfName, pgName string,
	delEp *float64,
) {
	wfKey := schema.OwnerKindNameKey{Namespace: wfNS, Kind: kind, Name: wfName}
	delete(state.activeTopWorkflows, wfKey)

	var pgKeyDel *schema.NamespaceNameKey
	if pgName != "" {
		k := schema.NamespaceNameKey{Namespace: wfNS, Name: pgName}
		pgKeyDel = &k
	} else if kind == "Pod" {
		pk := schema.NamespaceNameKey{Namespace: wfNS, Name: wfName}
		if existingPGKey, ok := state.podToPGKey[pk]; ok {
			delete(state.podToPGKey, pk)
			k := existingPGKey
			pgKeyDel = &k
		}
	}

	if pgKeyDel != nil {
		delete(state.podToPGKey, schema.NamespaceNameKey{Namespace: wfNS, Name: wfName})
		if members, ok := state.activePodgroupMembers[*pgKeyDel]; ok {
			delete(members, wfName)
			if len(members) == 0 {
				delete(state.activePodgroupMembers, *pgKeyDel)
				if delPG, ok := state.podgroupsByKey[*pgKeyDel]; ok {
					delete(state.podgroupsByKey, *pgKeyDel)
					if delEp != nil {
						v := *delEp
						delPG.DeletedEpoch = &v
					}
				}
			}
		}
	} else {
		if delWF, ok := state.activeParsedByKey[wfKey]; ok {
			delete(state.activeParsedByKey, wfKey)
			if delEp != nil {
				v := *delEp
				delWF.DeletedEpoch = &v
			}
		}
	}
}

func extractWorkflowPriority(
	obj, labels, annotations map[string]any,
	priorityValueByName map[string]int,
	kind string,
) (string, int) {
	pcName := strings.TrimSpace(firstTruthyStr(
		labels["kueue.x-k8s.io/priority-class"],
		annotations["kueue.x-k8s.io/priority-class"],
	))
	if pcName == "" {
		for _, tpl := range schema.IterWorkflowPodTemplates(obj, kind) {
			pSpec := asMap(tpl.Template["spec"])
			if isTruthy(pSpec["priorityClassName"]) {
				pcName = strings.TrimSpace(pyStr(pSpec["priorityClassName"]))
				break
			}
		}
	}
	if pcName == "" {
		pcName = "<default>"
	}
	if val, ok := priorityValueByName[pcName]; ok {
		return pcName, val
	}
	if rawPrio, exists := annotations["kueue-optimizer.gke.io/priority"]; exists {
		pcVal := 0
		if f, ok := asFloat(rawPrio); ok {
			pcVal = int(f)
		}
		if pcName != "<default>" {
			if _, exists := priorityValueByName[pcName]; !exists {
				priorityValueByName[pcName] = pcVal
			}
		}
		return pcName, pcVal
	}
	return pcName, 0
}

func extractReplicaCounts(
	obj, pl map[string]any,
	kind string,
	perPodReqs map[string]float64,
) (*int, *int, map[string]float64) {
	var desiredReplicas *int
	if kind == "Deployment" || kind == "StatefulSet" || kind == "ReplicaSet" {
		rawRep := asMap(obj["spec"])["replicas"]
		rep := 1
		if rawRep != nil {
			if n, ok := asInt(rawRep); ok {
				if n < 0 {
					n = 0
				}
				rep = n
			}
		}
		desiredReplicas = &rep
		if len(perPodReqs) == 0 {
			perPodReqs = schema.ExtractPodSpecResources(asMap(asMap(asMap(obj["spec"])["template"])["spec"]), false)
		}
	}
	var readyReplicas *int
	if kind == "Deployment" && pl["readyReplicas"] != nil {
		if n, ok := asInt(pl["readyReplicas"]); ok {
			if n < 0 {
				n = 0
			}
			readyReplicas = &n
		}
	}
	return desiredReplicas, readyReplicas, perPodReqs
}

func extractExistingPodExecSeconds(obj map[string]any) *float64 {
	if obj == nil {
		return nil
	}
	durKeys := []string{
		"kueue-optimizer.gke.io/pod-execution-time-seconds",
		"kueue-optimizer.gke.io/real-duration-sec",
	}
	topAnns := asMap(asMap(obj["metadata"])["annotations"])
	if v, ok := schema.ParsePositiveDurationAnnotation(topAnns, durKeys...); ok {
		return &v
	}
	for _, tpl := range schema.IterWorkflowPodTemplates(obj, "") {
		tplAnns := asMap(asMap(tpl.Template["metadata"])["annotations"])
		if v, ok := schema.ParsePositiveDurationAnnotation(tplAnns, durKeys...); ok {
			return &v
		}
	}
	return nil
}

func extractDurationHints(obj, annotations map[string]any) (*float64, *float64, *float64, float64) {
	annDur := extractExistingPodExecSeconds(obj)
	var wfTrueDur *float64
	if v, ok := schema.ParsePositiveDurationAnnotation(
		annotations,
		"kueue-optimizer.gke.io/true-execution-time-seconds",
		"kueue-optimizer.gke.io/expected-execution-time-seconds",
	); ok {
		wfTrueDur = &v
	}
	var wfMult *float64
	if rawM := annotations["kueue-optimizer.gke.io/missing-duration-multiplier"]; rawM != nil {
		if f, ok := asFloat(rawM); ok && f > 1.0 {
			wfMult = &f
		}
	}
	fallbackDur := 10.0
	if annDur != nil {
		fallbackDur = *annDur
	}
	return annDur, wfTrueDur, wfMult, fallbackDur
}

type buildWorkloadParams struct {
	name             string
	namespace        string
	kind             string
	workloadState    string
	arrivalEpoch     float64
	localQueue       string
	priorityClass    string
	priorityValue    int
	totalPods        int
	totalRequests    map[string]float64
	perPodRequests   map[string]float64
	annotations      map[string]any
	labels           map[string]any
	incarnationIndex int
	podSetShapes     []schema.PodSetShape
	creationEpoch    *float64
	hasKueueSignal   bool
	annDur           *float64
	wfTrueDur        *float64
	wfMult           *float64
	fallbackDur      float64
	parentJobSetName string
	readyReplicas    *int
	desiredReplicas  *int
	pgTotalCount     *int
}

func buildParsedWorkload(execIndex *schema.ExecutionTimeIndex, p buildWorkloadParams) (*ParsedWorkload, error) {
	incIdx := p.incarnationIndex
	lookupOpts := &schema.LookupOptions{
		ParentJobSetName: p.parentJobSetName,
		CreationEpoch:    p.creationEpoch,
		IncarnationIndex: &incIdx,
	}
	execInfo := execIndex.Lookup(p.namespace, p.kind, p.name, lookupOpts)
	durOpts := &schema.ResolveDurationOptions{
		WorkflowTrueDurationSec:   p.wfTrueDur,
		WorkflowMissingMultiplier: p.wfMult,
	}
	durSec, foundInIdx, err := execIndex.ResolveDurationSec(
		p.namespace, p.kind, p.name, p.fallbackDur, lookupOpts, durOpts,
	)
	if err != nil {
		return nil, err
	}
	foundDur := foundInIdx || (p.annDur != nil)
	if p.kind == "Deployment" && !foundDur {
		durSec = 0.0
	}
	return &ParsedWorkload{
		Name:                   p.name,
		Namespace:              p.namespace,
		Kind:                   p.kind,
		WorkloadState:          p.workloadState,
		ArrivalEpoch:           p.arrivalEpoch,
		LocalQueue:             p.localQueue,
		PriorityClass:          p.priorityClass,
		PriorityValue:          p.priorityValue,
		TotalPods:              p.totalPods,
		TotalRequests:          maps.Clone(p.totalRequests),
		PerPodRequests:         maps.Clone(p.perPodRequests),
		DurationSec:            durSec,
		FoundDuration:          foundDur,
		Annotations:            p.annotations,
		Labels:                 p.labels,
		ReadyReplicas:          p.readyReplicas,
		DesiredReplicas:        p.desiredReplicas,
		IncarnationIndex:       p.incarnationIndex,
		PodSetShapes:           slices.Clone(p.podSetShapes),
		CreationEpoch:          p.creationEpoch,
		ExecInfo:               execInfo,
		HasKueueSignal:         p.hasKueueSignal,
		PGTotalCount:           p.pgTotalCount,
		ExplicitAnnDurationSec: p.annDur,
	}, nil
}

func handlePodGroupMemberEvent(
	state *workflowParseState,
	execIndex *schema.ExecutionTimeIndex,
	wfNS, wfName, pgName string,
	wfKey schema.OwnerKindNameKey,
	wlState string,
	arrEp float64,
	evCreationEp *float64,
	lqName, pcName string,
	pcVal, totalPods int,
	totalReqs, perPodReqs map[string]float64,
	podSetShapes []schema.PodSetShape,
	annotations, labels map[string]any,
	annDur, wfTrueDur, wfMult *float64,
	fallbackDur float64,
) error {
	pgKey := schema.NamespaceNameKey{Namespace: wfNS, Name: pgName}
	pgIncKey := schema.OwnerKindNameKey{Namespace: wfNS, Kind: "PodGroup", Name: pgName}
	existingPG := state.podgroupsByKey[pgKey]

	if existingPG != nil && evCreationEp != nil {
		members := state.activePodgroupMembers[pgKey]
		refPGCreation := existingPG.CreationEpoch
		if refPGCreation == nil {
			refPGCreation = state.activeTopWorkflows[wfKey]
		}
		sameMemberRecreated := false
		if members[wfName] {
			memberRef := state.activeTopWorkflows[wfKey]
			if memberRef == nil {
				memberRef = refPGCreation
			}
			if memberRef != nil && *evCreationEp > *memberRef+0.5 {
				sameMemberRecreated = true
			}
		}
		fullGroupRecreated := existingPG.PGTotalCount != nil &&
			len(members) >= *existingPG.PGTotalCount &&
			refPGCreation != nil &&
			*evCreationEp > *refPGCreation+0.5

		if sameMemberRecreated || fullGroupRecreated {
			oldMembers := state.activePodgroupMembers[pgKey]
			delete(state.activePodgroupMembers, pgKey)
			for oldM := range oldMembers {
				delete(state.activeTopWorkflows, schema.OwnerKindNameKey{Namespace: wfNS, Kind: "Pod", Name: oldM})
				delete(state.podToPGKey, schema.NamespaceNameKey{Namespace: wfNS, Name: oldM})
			}
			delete(state.podgroupsByKey, pgKey)
			existingPG = nil
		}
	}

	if existingPG != nil {
		if state.activePodgroupMembers[pgKey][wfName] {
			return nil
		}
		if state.activePodgroupMembers[pgKey] == nil {
			state.activePodgroupMembers[pgKey] = make(map[string]bool)
		}
		state.activePodgroupMembers[pgKey][wfName] = true
		state.podToPGKey[schema.NamespaceNameKey{Namespace: wfNS, Name: wfName}] = pgKey
		state.activeTopWorkflows[wfKey] = evCreationEp

		if evCreationEp != nil && (existingPG.CreationEpoch == nil || *evCreationEp < *existingPG.CreationEpoch) {
			v := *evCreationEp
			existingPG.CreationEpoch = &v
		}
		if existingPG.ExplicitAnnDurationSec == nil && annDur != nil {
			v := *annDur
			existingPG.ExplicitAnnDurationSec = &v
			if !existingPG.FoundDuration {
				existingPG.DurationSec = *annDur
				existingPG.FoundDuration = true
			}
		}
		existingPG.TotalPods += totalPods
		for rk, rv := range totalReqs {
			existingPG.TotalRequests[rk] += rv
		}
		existingPG.PodSetShapes = mergePodSetShapes(existingPG.PodSetShapes, podSetShapes)
		if arrEp < existingPG.ArrivalEpoch {
			existingPG.ArrivalEpoch = arrEp
		}
		if existingPG.LocalQueue == "<none>" && lqName != "<none>" {
			existingPG.LocalQueue = lqName
		}
		return nil
	}

	incIdx := state.incarnationCounts[pgIncKey]
	state.incarnationCounts[pgIncKey] = incIdx + 1
	if state.activePodgroupMembers[pgKey] == nil {
		state.activePodgroupMembers[pgKey] = make(map[string]bool)
	}
	state.activePodgroupMembers[pgKey][wfName] = true
	state.podToPGKey[schema.NamespaceNameKey{Namespace: wfNS, Name: wfName}] = pgKey
	state.activeTopWorkflows[wfKey] = evCreationEp

	pgTotRaw := strings.TrimSpace(firstTruthyStr(
		annotations["kueue.x-k8s.io/pod-group-total-count"],
		labels["kueue.x-k8s.io/pod-group-total-count"],
	))
	var pgTotCnt *int
	if pgTotRaw != "" {
		if n, err := strconv.Atoi(pgTotRaw); err == nil {
			pgTotCnt = &n
		}
	}

	parsedPG, err := buildParsedWorkload(execIndex, buildWorkloadParams{
		name:             pgName,
		namespace:        wfNS,
		kind:             "PodGroup",
		workloadState:    wlState,
		arrivalEpoch:     arrEp,
		localQueue:       lqName,
		priorityClass:    pcName,
		priorityValue:    pcVal,
		totalPods:        totalPods,
		totalRequests:    totalReqs,
		perPodRequests:   perPodReqs,
		annotations:      annotations,
		labels:           labels,
		incarnationIndex: incIdx,
		podSetShapes:     podSetShapes,
		creationEpoch:    evCreationEp,
		hasKueueSignal:   true,
		annDur:           annDur,
		wfTrueDur:        wfTrueDur,
		wfMult:           wfMult,
		fallbackDur:      fallbackDur,
		pgTotalCount:     pgTotCnt,
	})
	if err != nil {
		return err
	}
	state.podgroupsByKey[pgKey] = parsedPG
	state.allIncarnations = append(state.allIncarnations, parsedPG)
	return nil
}
