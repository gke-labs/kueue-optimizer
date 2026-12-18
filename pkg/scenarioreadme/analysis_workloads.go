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

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func isManageJobsWithoutQueueName(kueueConfig *unstructured.Unstructured) bool {
	if kueueConfig == nil || kueueConfig.Object == nil {
		return false
	}
	b, ok, _ := unstructured.NestedBool(kueueConfig.Object, "manageJobsWithoutQueueName")
	return ok && b
}

var defaultUnmanagedNamespaces = schema.Contract.SystemNamespacesWithoutDefault()

func namespaceLabels(ns string, namespacesByName map[string]*corev1.Namespace) map[string]string {
	var rawLabels map[string]string
	if nsObj := namespacesByName[ns]; nsObj != nil {
		rawLabels = nsObj.Labels
	}
	nsLabels := make(map[string]string, len(rawLabels)+1)
	maps.Copy(nsLabels, rawLabels)
	if _, ok := nsLabels["kubernetes.io/metadata.name"]; !ok {
		nsLabels["kubernetes.io/metadata.name"] = ns
	}
	return nsLabels
}

type rawLabelSelector struct {
	MatchLabels      schema.FlexStringMap `json:"matchLabels"`
	MatchExpressions []struct {
		Key      string      `json:"key"`
		Operator string      `json:"operator"`
		Values   []rawScalar `json:"values"`
	} `json:"matchExpressions"`
}

func extractManagedJobsNamespaceSelector(kueueConfig *unstructured.Unstructured) (*metav1.LabelSelector, bool) {
	if kueueConfig == nil || kueueConfig.Object == nil {
		return nil, false
	}
	raw, ok, err := unstructured.NestedMap(kueueConfig.Object, "managedJobsNamespaceSelector")
	if err != nil || !ok {
		return nil, false
	}
	if ls, err := schema.MapToTyped[metav1.LabelSelector](raw); err == nil && ls != nil {
		return ls, true
	}
	rls, err := decodeViaJSON[rawLabelSelector](&unstructured.Unstructured{Object: raw})
	if err != nil || rls == nil {
		return &metav1.LabelSelector{}, true
	}
	ls := &metav1.LabelSelector{}
	if len(rls.MatchLabels) > 0 {
		ls.MatchLabels = map[string]string(rls.MatchLabels)
	}
	if len(rls.MatchExpressions) > 0 {
		ls.MatchExpressions = make([]metav1.LabelSelectorRequirement, 0, len(rls.MatchExpressions))
		for _, expr := range rls.MatchExpressions {
			var vals []string
			for _, v := range expr.Values {
				vals = append(vals, string(v))
			}
			ls.MatchExpressions = append(ls.MatchExpressions, metav1.LabelSelectorRequirement{
				Key:      expr.Key,
				Operator: metav1.LabelSelectorOperator(expr.Operator),
				Values:   vals,
			})
		}
	}
	return ls, true
}

func matchesLabelSelector(nsLabels map[string]string, ls *metav1.LabelSelector) bool {
	if ls == nil {
		ls = &metav1.LabelSelector{}
	}
	sel, err := metav1.LabelSelectorAsSelector(ls)
	if err != nil {
		return false
	}
	return sel.Matches(labels.Set(nsLabels))
}

func isNamespaceKueueManaged(ns string, namespacesByName map[string]*corev1.Namespace, kueueConfig *unstructured.Unstructured) bool {
	nsLabels := namespaceLabels(ns, namespacesByName)
	if sel, ok := extractManagedJobsNamespaceSelector(kueueConfig); ok {
		return matchesLabelSelector(nsLabels, sel)
	}
	if defaultUnmanagedNamespaces[ns] {
		return false
	}
	if nsLabels["kueue.x-k8s.io/exclude"] == "true" {
		return false
	}
	return true
}
func partitionAdmittedVsUnadmitted(
	allIncarnations []*ParsedWorkload,
	t0Epoch *float64,
	manageJobsWithoutQueueName bool,
	namespacesByName map[string]*corev1.Namespace,
	kueueConfig *unstructured.Unstructured,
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
	workflowEvents []schema.WorkflowEvent,
	wpcByName map[string]*kueuev1beta2.WorkloadPriorityClass,
	k8sPCByName map[string]*schedulingv1.PriorityClass,
	execIndex *schema.ExecutionTimeIndex,
	t0Epoch *float64,
	kueueConfig *unstructured.Unstructured,
	namespacesByName map[string]*corev1.Namespace,
) (priorityValueMaps, []*ParsedWorkload, []*ParsedWorkload, map[string]float64, []DeploymentUpdateEvent, error) {
	prioMaps := priorityValueMaps{
		wpc:      make(map[string]int, len(wpcByName)),
		k8sPC:    make(map[string]int, len(k8sPCByName)),
		combined: make(map[string]int, len(wpcByName)+len(k8sPCByName)),
	}
	k8sPCNames := slices.Sorted(maps.Keys(k8sPCByName))
	for _, pcName := range k8sPCNames {
		pcObj := k8sPCByName[pcName]
		v := 0
		if pcObj != nil {
			v = int(pcObj.Value)
		}
		prioMaps.k8sPC[pcName] = v
		prioMaps.combined[pcName] = v
		if pcObj != nil && pcObj.GlobalDefault {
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
		if wpcObj != nil {
			v = int(wpcObj.Value)
		}
		prioMaps.wpc[wpcName] = v
		prioMaps.combined[wpcName] = v
	}

	manageJobsWithoutQueueName := isManageJobsWithoutQueueName(kueueConfig)

	knownParents := schema.CollectKnownParentWorkflowsFromEvents(workflowEvents, "")
	earliestAdmitByNS, err := schema.CollectNotAdmittedWorkflowAdmitEpochsFromEvents(workflowEvents, knownParents, "", false)
	if err != nil {
		return priorityValueMaps{}, nil, nil, nil, nil, err
	}

	state := newWorkflowParseState()
	var pendingDepUpdates []pendingDeploymentUpdate
	latestDepReplicas := make(map[schema.OwnerKindNameKey]int)

	for _, ev := range workflowEvents {
		evType := ev.EventType
		if evType != "New" && evType != "Update" && evType != "Deleted" && evType != "" {
			continue
		}
		pl := ev.Payload
		obj := pl.Object
		rawWLState := strings.TrimSpace(ev.WorkloadState)
		wlState := rawWLState
		if wlState == "" {
			if obj != nil {
				if suspend, ok, _ := unstructured.NestedBool(obj.Object, "spec", "suspend"); ok && suspend {
					wlState = "NotAdmitted"
				} else {
					wlState = "Admitted"
				}
			} else {
				wlState = "Admitted"
			}
		}
		objKind, objName, objNS := "", "", ""
		if obj != nil {
			objKind = obj.GetKind()
			objName = obj.GetName()
			objNS = obj.GetNamespace()
		}
		kind := firstNonEmpty(pl.ObjectKind, objKind, "JobSet")
		wfName := firstNonEmpty(pl.Name, objName)
		wfNS := firstNonEmpty(pl.Namespace, objNS, "default")
		if wfName == "" {
			continue
		}

		isChild, parentJS := schema.IsChildWorkflowOwnedByTrackedParentObj(obj, kind, wfNS, knownParents)
		if isChild {
			continue
		}

		wfLabels := nestedScalarMap(obj, "metadata", "labels")
		if wfLabels == nil {
			wfLabels = map[string]string{}
		}
		annotations := nestedScalarMap(obj, "metadata", "annotations")
		if annotations == nil {
			annotations = map[string]string{}
		}
		pgName := ""
		if kind == "Pod" {
			pgName = strings.TrimSpace(firstNonEmpty(
				annotations["kueue.x-k8s.io/pod-group-name"],
				wfLabels["kueue.x-k8s.io/pod-group-name"],
			))
		}

		wfKey := schema.OwnerKindNameKey{Namespace: wfNS, Kind: kind, Name: wfName}
		if evType == "Update" {
			if kind != "Deployment" {
				continue
			}
			var updTypes []string
			for _, us := range pl.UpdateTypes {
				if us != "" && us != "StateTransition" {
					updTypes = append(updTypes, us)
				}
			}
			var newRep *int
			if pl.Replicas != nil {
				n := max(0, int(*pl.Replicas))
				newRep = &n
			} else if n, ok := nestedInt(obj, "spec", "replicas"); ok {
				n = max(0, n)
				newRep = &n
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
						Epoch:        parseEpoch(ev.Timestamp),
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
			handleWorkflowDeletedEvent(state, wfNS, kind, wfName, pgName, parseEpoch(ev.Timestamp))
			continue
		}

		if obj == nil || len(obj.Object) == 0 {
			continue
		}

		evCreationEp := parseEpoch(pl.CreationTime)
		if evCreationEp == nil || *evCreationEp == 0 {
			evCreationEp = parseEpoch(nestedString(obj, "metadata", "creationTimestamp"))
		}
		arrEpPtr := parseEpoch(ev.Timestamp)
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
			pl.LocalQueueName,
			wfLabels["kueue.x-k8s.io/queue-name"],
			annotations["kueue.x-k8s.io/queue-name"],
			"<none>",
		)
		pcName, pcVal, pcKind, pcExplicit := extractWorkflowPriority(obj, wfLabels, annotations, prioMaps, kind)
		podSetShapes := schema.ExtractWorkflowPodSetShapes(obj.Object, kind)
		totalPods, totalReqs, perPodReqs := schema.SummarizePodSetShapes(podSetShapes)
		desiredReplicas, readyReplicas, perPodReqs := extractReplicaCounts(obj, pl, kind, perPodReqs)
		annDur, wfTrueDur, wfMult, fallbackDur := extractDurationHints(obj)

		if pgName != "" {
			if err := handlePodGroupMemberEvent(
				state, execIndex, wfNS, wfName, pgName, wfKey, wlState, arrEp, evCreationEp,
				lqName, pcName, pcVal, pcKind, pcExplicit, totalPods, totalReqs, perPodReqs, podSetShapes,
				annotations, wfLabels, annDur, wfTrueDur, wfMult, fallbackDur,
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
			labels:           wfLabels,
			incarnationIndex: incIdx,
			podSetShapes:     podSetShapes,
			creationEpoch:    evCreationEp,
			hasKueueSignal:   schema.HasKueueQueueOrDomain(obj.Object, lqCheck, true),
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
