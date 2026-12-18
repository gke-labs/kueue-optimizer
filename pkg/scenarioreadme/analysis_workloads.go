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
	"cmp"
	"maps"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func isManageJobsWithoutQueueName(kueueConfig map[string]any) bool {
	b, ok := schema.AsBool(kueueConfig["manageJobsWithoutQueueName"])
	return ok && b
}

var defaultUnmanagedNamespaces = schema.Contract.SystemNamespacesWithoutDefault()

func namespaceLabels(ns string, namespacesByName map[string]map[string]any) map[string]string {
	nsObj := namespacesByName[ns]
	rawLabels := schema.AsMap(schema.AsMap(nsObj["metadata"])["labels"])
	nsLabels := make(map[string]string, len(rawLabels)+1)
	for k, v := range rawLabels {
		nsLabels[k] = schema.AnyToString(v)
	}
	if _, ok := nsLabels["kubernetes.io/metadata.name"]; !ok {
		nsLabels["kubernetes.io/metadata.name"] = ns
	}
	return nsLabels
}

func matchesLabelSelector(nsLabels map[string]string, selector map[string]any) bool {
	ls := &metav1.LabelSelector{}
	if matchLabels := schema.AsMap(selector["matchLabels"]); len(matchLabels) > 0 {
		ls.MatchLabels = make(map[string]string, len(matchLabels))
		for k, v := range matchLabels {
			ls.MatchLabels[k] = schema.AnyToString(v)
		}
	}
	if matchExprs := schema.AsSlice(selector["matchExpressions"]); len(matchExprs) > 0 {
		ls.MatchExpressions = make([]metav1.LabelSelectorRequirement, 0, len(matchExprs))
		for _, rawExpr := range matchExprs {
			expr := schema.AsMap(rawExpr)
			if expr == nil {
				continue
			}
			var vals []string
			for _, rv := range schema.AsSlice(expr["values"]) {
				vals = append(vals, schema.AnyToString(rv))
			}
			ls.MatchExpressions = append(ls.MatchExpressions, metav1.LabelSelectorRequirement{
				Key:      schema.AsString(expr["key"]),
				Operator: metav1.LabelSelectorOperator(schema.AsString(expr["operator"])),
				Values:   vals,
			})
		}
	}
	sel, err := metav1.LabelSelectorAsSelector(ls)
	if err != nil {
		return false
	}
	return sel.Matches(labels.Set(nsLabels))
}

func isNamespaceKueueManaged(ns string, namespacesByName map[string]map[string]any, kueueConfig map[string]any) bool {
	labels := namespaceLabels(ns, namespacesByName)
	if kueueConfig != nil {
		if rawSel, exists := kueueConfig["managedJobsNamespaceSelector"]; exists {
			if sel := schema.AsMap(rawSel); sel != nil {
				return matchesLabelSelector(labels, sel)
			}
		}
	}
	if defaultUnmanagedNamespaces[ns] {
		return false
	}
	if labels["kueue.x-k8s.io/exclude"] == "true" {
		return false
	}
	return true
}
func partitionAdmittedVsUnadmitted(
	allIncarnations []*ParsedWorkload,
	t0Epoch *float64,
	manageJobsWithoutQueueName bool,
	namespacesByName map[string]map[string]any,
	kueueConfig map[string]any,
) ([]*ParsedWorkload, []*ParsedWorkload) {
	var admittedAtStart []*ParsedWorkload
	var unadmitted []*ParsedWorkload

	for _, wf := range allIncarnations {
		if t0Epoch != nil && wf.DeletedEpoch != nil && *wf.DeletedEpoch <= *t0Epoch+1e-6 {
			continue
		}
		isKueueManaged := wf.Kind == "PodGroup" ||
			wf.HasKueueSignal ||
			wf.ExecInfo != nil ||
			(manageJobsWithoutQueueName && isNamespaceKueueManaged(wf.Namespace, namespacesByName, kueueConfig))
		if !isKueueManaged {
			continue
		}
		if wf.WorkloadState == "NotAdmitted" {
			unadmitted = append(unadmitted, wf)
			continue
		}
		createdAfterT0 := t0Epoch != nil && wf.CreationEpoch != nil && *wf.CreationEpoch > *t0Epoch+1e-6
		admittedViaExec := false
		if t0Epoch != nil && wf.IncarnationIndex == 0 && wf.ExecInfo != nil && len(wf.ExecInfo.AdmittedEpochs) > 0 {
			if slices.Min(wf.ExecInfo.AdmittedEpochs) <= *t0Epoch+1.0+1e-6 {
				admittedViaExec = true
			}
		}
		admittedByT0 := t0Epoch == nil || (!createdAfterT0 && (wf.ArrivalEpoch <= *t0Epoch+1.0+1e-6 || admittedViaExec))
		if admittedByT0 {
			admittedAtStart = append(admittedAtStart, wf)
		} else if wf.Kind != "PodGroup" {
			if t0Epoch != nil && wf.CreationEpoch != nil && *wf.CreationEpoch >= *t0Epoch {
				wf.ArrivalEpoch = *wf.CreationEpoch
			}
			wf.WorkloadState = "NotAdmitted"
			unadmitted = append(unadmitted, wf)
		}
	}

	slices.SortStableFunc(unadmitted, func(a, b *ParsedWorkload) int {
		return cmp.Or(
			cmp.Compare(a.ArrivalEpoch, b.ArrivalEpoch),
			cmp.Compare(a.Name, b.Name),
			cmp.Compare(a.IncarnationIndex, b.IncarnationIndex),
		)
	})
	return admittedAtStart, unadmitted
}

type pendingDeploymentUpdate struct {
	owner *ParsedWorkload
	event DeploymentUpdateEvent
}

type priorityValueMaps struct {
	wpc               map[string]int
	k8sPC             map[string]int
	combined          map[string]int
	globalDefaultName string
	globalDefaultVal  int
}

func parseWorkflows(
	workflowEvents []map[string]any,
	wpcByName map[string]map[string]any,
	k8sPCByName map[string]map[string]any,
	execIndex *schema.ExecutionTimeIndex,
	t0Epoch *float64,
	kueueConfig map[string]any,
	namespacesByName map[string]map[string]any,
) (priorityValueMaps, []*ParsedWorkload, []*ParsedWorkload, map[string]float64, []DeploymentUpdateEvent, error) {
	prioMaps := priorityValueMaps{
		wpc:      make(map[string]int, len(wpcByName)),
		k8sPC:    make(map[string]int, len(k8sPCByName)),
		combined: make(map[string]int, len(wpcByName)+len(k8sPCByName)),
	}
	k8sPCNames := make([]string, 0, len(k8sPCByName))
	for pcName := range k8sPCByName {
		k8sPCNames = append(k8sPCNames, pcName)
	}
	slices.Sort(k8sPCNames)
	for _, pcName := range k8sPCNames {
		pcObj := k8sPCByName[pcName]
		v := 0
		if n, ok := schema.AsInt(pcObj["value"]); ok {
			v = n
		}
		prioMaps.k8sPC[pcName] = v
		prioMaps.combined[pcName] = v
		if gd, ok := schema.AsBool(pcObj["globalDefault"]); ok && gd {
			// Match Kubernetes Priority admission plugin: when multiple PriorityClasses
			// set globalDefault=true, pick the lowest numeric value (tie-break by name).
			if prioMaps.globalDefaultName == "" || v < prioMaps.globalDefaultVal {
				prioMaps.globalDefaultName = pcName
				prioMaps.globalDefaultVal = v
			}
		}
	}
	for wpcName, wpcObj := range wpcByName {
		v := 0
		if n, ok := schema.AsInt(wpcObj["value"]); ok {
			v = n
		}
		prioMaps.wpc[wpcName] = v
		prioMaps.combined[wpcName] = v
	}

	manageJobsWithoutQueueName := isManageJobsWithoutQueueName(kueueConfig)

	knownParents := schema.CollectKnownParentWorkflows(workflowEvents, "")
	earliestAdmitByNS, err := schema.CollectNotAdmittedWorkflowAdmitEpochs(workflowEvents, knownParents, "", false)
	if err != nil {
		return priorityValueMaps{}, nil, nil, nil, nil, err
	}

	state := newWorkflowParseState()
	var pendingDepUpdates []pendingDeploymentUpdate
	latestDepReplicas := make(map[schema.OwnerKindNameKey]int)

	for _, ev := range workflowEvents {
		evType := schema.AsString(ev["eventType"])
		if evType != "New" && evType != "Update" && evType != "Deleted" && evType != "" {
			continue
		}
		pl := schema.AsMap(ev["payload"])
		obj := schema.AsMap(pl["object"])
		if obj == nil {
			obj = map[string]any{}
		}
		rawWLState := strings.TrimSpace(schema.AsString(ev["workloadState"]))
		wlState := rawWLState
		if wlState == "" {
			if suspend, ok := schema.AsBool(schema.AsMap(obj["spec"])["suspend"]); ok && suspend {
				wlState = "NotAdmitted"
			} else {
				wlState = "Admitted"
			}
		}
		kind := firstNonEmpty(pl["objectKind"], obj["kind"])
		if kind == "" {
			kind = "JobSet"
		}
		meta := schema.AsMap(obj["metadata"])
		wfName := firstNonEmpty(pl["name"], meta["name"])
		wfNS := firstNonEmpty(pl["namespace"], meta["namespace"])
		if wfNS == "" {
			wfNS = "default"
		}
		if wfName == "" {
			continue
		}

		isChild, parentJS := schema.IsChildWorkflowOwnedByTrackedParent(obj, kind, wfNS, knownParents)
		if isChild {
			continue
		}

		labels := maps.Clone(schema.AsMap(meta["labels"]))
		if labels == nil {
			labels = map[string]any{}
		}
		annotations := maps.Clone(schema.AsMap(meta["annotations"]))
		if annotations == nil {
			annotations = map[string]any{}
		}
		pgName := ""
		if kind == "Pod" {
			pgName = strings.TrimSpace(firstNonEmpty(
				annotations["kueue.x-k8s.io/pod-group-name"],
				labels["kueue.x-k8s.io/pod-group-name"],
			))
		}

		wfKey := schema.OwnerKindNameKey{Namespace: wfNS, Kind: kind, Name: wfName}
		if evType == "Update" {
			if kind != "Deployment" {
				continue
			}
			var updTypes []string
			for _, rawU := range schema.AsSlice(pl["updateTypes"]) {
				if us := schema.AsString(rawU); us != "" && us != "StateTransition" {
					updTypes = append(updTypes, us)
				}
			}
			rawNewRep := pl["replicas"]
			if rawNewRep == nil {
				rawNewRep = schema.AsMap(obj["spec"])["replicas"]
			}
			var newRep *int
			if rawNewRep != nil {
				if n, ok := schema.AsInt(rawNewRep); ok {
					if n < 0 {
						n = 0
					}
					newRep = &n
				}
			}
			var prevRep *int
			if pr, ok := latestDepReplicas[wfKey]; ok {
				v := pr
				prevRep = &v
			}
			activeDep := state.activeParsedByKey[wfKey]
			if prevRep == nil && activeDep != nil {
				v := activeDep.TotalPods
				if activeDep.DesiredReplicas != nil {
					v = *activeDep.DesiredReplicas
				}
				prevRep = &v
			}
			if newRep != nil {
				latestDepReplicas[wfKey] = *newRep
				if activeDep != nil {
					curPeak := activeDep.TotalPods
					if activeDep.PeakReplicas != nil {
						curPeak = *activeDep.PeakReplicas
					} else if activeDep.DesiredReplicas != nil {
						curPeak = *activeDep.DesiredReplicas
					}
					if *newRep > curPeak {
						curPeak = *newRep
					}
					v := curPeak
					activeDep.PeakReplicas = &v
				}
			}
			repChanged := newRep != nil && (prevRep == nil || *newRep != *prevRep)
			if len(updTypes) > 0 || repChanged {
				effTypes := updTypes
				if len(effTypes) == 0 {
					effTypes = []string{"Update"}
				}
				pendingDepUpdates = append(pendingDepUpdates, pendingDeploymentUpdate{
					owner: activeDep,
					event: DeploymentUpdateEvent{
						Namespace:    wfNS,
						Name:         wfName,
						Epoch:        parseEpoch(ev["timestamp"]),
						UpdateTypes:  effTypes,
						PrevReplicas: prevRep,
						NewReplicas:  newRep,
					},
				})
			}
			continue
		}

		if evType == "Deleted" {
			delete(latestDepReplicas, wfKey)
			handleWorkflowDeletedEvent(state, wfNS, kind, wfName, pgName, parseEpoch(ev["timestamp"]))
			continue
		}

		if len(obj) == 0 {
			continue
		}

		evCreationEp := parseEpoch(pl["creationTime"])
		if evCreationEp == nil || *evCreationEp == 0 {
			evCreationEp = parseEpoch(meta["creationTimestamp"])
		}
		arrEpPtr := parseEpoch(ev["timestamp"])
		if arrEpPtr == nil || *arrEpPtr == 0 {
			arrEpPtr = evCreationEp
		}
		arrEp := 0.0
		if arrEpPtr != nil && *arrEpPtr != 0 {
			arrEp = *arrEpPtr
		} else if t0Epoch != nil {
			arrEp = *t0Epoch
		}

		lqName := firstNonEmpty(
			pl["localQueueName"],
			labels["kueue.x-k8s.io/queue-name"],
			annotations["kueue.x-k8s.io/queue-name"],
		)
		if lqName == "" {
			lqName = "<none>"
		}
		pcName, pcVal, pcKind, pcExplicit := extractWorkflowPriority(obj, labels, annotations, prioMaps, kind)
		podSetShapes := schema.ExtractWorkflowPodSetShapes(obj, kind)
		totalPods, totalReqs, perPodReqs := schema.SummarizePodSetShapes(podSetShapes)
		desiredReplicas, readyReplicas, perPodReqs := extractReplicaCounts(obj, pl, kind, perPodReqs)
		annDur, wfTrueDur, wfMult, fallbackDur := extractDurationHints(obj)

		if pgName != "" {
			if err := handlePodGroupMemberEvent(
				state, execIndex, wfNS, wfName, pgName, wfKey, wlState, arrEp, evCreationEp,
				lqName, pcName, pcVal, pcKind, pcExplicit, totalPods, totalReqs, perPodReqs, podSetShapes,
				annotations, labels, annDur, wfTrueDur, wfMult, fallbackDur,
			); err != nil {
				return priorityValueMaps{}, nil, nil, nil, nil, err
			}
			continue
		}

		if prevCreationEp, active := state.activeTopWorkflows[wfKey]; active {
			if prevCreationEp != nil && evCreationEp != nil && *evCreationEp > *prevCreationEp+0.5 {
				delete(state.activeTopWorkflows, wfKey)
				delete(state.activeParsedByKey, wfKey)
			} else {
				continue
			}
		}

		incIdx := state.incarnationCounts[wfKey]
		state.incarnationCounts[wfKey] = incIdx + 1
		state.activeTopWorkflows[wfKey] = evCreationEp

		lqCheck := lqName
		if lqCheck == "<none>" {
			lqCheck = ""
		}
		parsedWF, err := buildParsedWorkload(execIndex, buildWorkloadParams{
			name:             wfName,
			namespace:        wfNS,
			kind:             kind,
			workloadState:    wlState,
			arrivalEpoch:     arrEp,
			localQueue:       lqName,
			priorityClass:    pcName,
			priorityValue:    pcVal,
			priorityKind:     pcKind,
			priorityExplicit: pcExplicit,
			totalPods:        totalPods,
			totalRequests:    totalReqs,
			perPodRequests:   perPodReqs,
			annotations:      annotations,
			labels:           labels,
			incarnationIndex: incIdx,
			podSetShapes:     podSetShapes,
			creationEpoch:    evCreationEp,
			hasKueueSignal:   schema.HasKueueQueueOrDomain(obj, lqCheck, true),
			annDur:           annDur,
			wfTrueDur:        wfTrueDur,
			wfMult:           wfMult,
			fallbackDur:      fallbackDur,
			parentJobSetName: parentJS,
			readyReplicas:    readyReplicas,
			desiredReplicas:  desiredReplicas,
		})
		if err != nil {
			return priorityValueMaps{}, nil, nil, nil, nil, err
		}
		state.activeParsedByKey[wfKey] = parsedWF
		if kind == "Deployment" && desiredReplicas != nil {
			latestDepReplicas[wfKey] = *desiredReplicas
		}
		state.allIncarnations = append(state.allIncarnations, parsedWF)
	}

	admittedAtStart, unadmitted := partitionAdmittedVsUnadmitted(
		state.allIncarnations, t0Epoch, manageJobsWithoutQueueName, namespacesByName, kueueConfig,
	)

	surviving := make(map[*ParsedWorkload]bool, len(admittedAtStart)+len(unadmitted))
	for _, wf := range admittedAtStart {
		surviving[wf] = true
	}
	for _, wf := range unadmitted {
		surviving[wf] = true
	}
	var depUpdateEvents []DeploymentUpdateEvent
	for _, p := range pendingDepUpdates {
		if p.owner != nil && surviving[p.owner] {
			depUpdateEvents = append(depUpdateEvents, p.event)
		}
	}

	return prioMaps, admittedAtStart, unadmitted, earliestAdmitByNS, depUpdateEvents, nil
}
