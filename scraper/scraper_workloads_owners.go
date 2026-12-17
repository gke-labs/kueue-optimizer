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

package main

import (
	"context"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func parseJobOwnerGVKAnnotation(ownerGVK string) (ownerKind, ownerAPIVersion string) {
	trimmed := strings.TrimSpace(ownerGVK)
	if trimmed == "" {
		return "", ""
	}
	if gv, kindPart, ok := strings.Cut(trimmed, ", Kind="); ok {
		k := strings.TrimSpace(kindPart)
		apiVer := strings.TrimPrefix(strings.TrimSpace(gv), "/")
		return k, apiVer
	}
	parts := strings.SplitN(trimmed, ".", 3)
	ownerKind = strings.TrimSpace(parts[0])
	if len(parts) == 3 && strings.TrimSpace(parts[2]) != "" {
		ownerAPIVersion = strings.TrimSpace(parts[2]) + "/" + strings.TrimSpace(parts[1])
	} else if len(parts) == 2 && strings.TrimSpace(parts[1]) != "" {
		ownerAPIVersion = strings.TrimSpace(parts[1])
	} else {
		ownerAPIVersion = trimmed
	}
	return ownerKind, ownerAPIVersion
}

func resolveWorkloadOwner(wl *kueuev1beta2.Workload, hasher SensitiveDataHasher) (ownerKind, ownerName, ownerAPIVersion string) {
	if wl == nil {
		return "", "", ""
	}
	hasher = effectiveHasher(hasher)
	// 1. Controller OwnerReferences always take precedence.
	for _, ref := range wl.OwnerReferences {
		if ref.Controller != nil && *ref.Controller {
			return ref.Kind, hasher.HashNameForKind(ref.Kind, ref.Name), ref.APIVersion
		}
	}
	// 2. Non-Pod OwnerReferences (e.g. LeaderWorkerSet and StatefulSet) take precedence over PodGroup.
	for _, ref := range wl.OwnerReferences {
		if ref.Kind != "" && ref.Kind != "Pod" {
			return ref.Kind, hasher.HashNameForKind(ref.Kind, ref.Name), ref.APIVersion
		}
	}
	// 3. Explicit Kueue job-owner annotations (set by LWS/StatefulSet/MultiKueue controllers).
	if wl.Annotations != nil {
		annName := wl.Annotations[KueueJobOwnerNameAnnotation]
		annGVK := wl.Annotations[KueueJobOwnerGVKAnnotation]
		if annName != "" || annGVK != "" {
			ownerKind, ownerAPIVersion = parseJobOwnerGVKAnnotation(annGVK)
			if annName != "" {
				ownerName = hasher.HashNameForKind(ownerKind, annName)
			}
			if ownerKind != "" && ownerName != "" {
				return ownerKind, ownerName, ownerAPIVersion
			}
		}
	}
	// 4. Plain PodGroup Workloads.
	if wl.Annotations != nil && wl.Annotations[KueueIsGroupWorkloadAnnotation] == "true" {
		return "PodGroup", hasher.HashName(wl.Name), "v1"
	}
	// 5. Remaining OwnerReference fallback (e.g. single Pod with non-controller Pod OwnerReference).
	if len(wl.OwnerReferences) > 0 {
		ref := wl.OwnerReferences[0]
		return ref.Kind, hasher.HashNameForKind(ref.Kind, ref.Name), ref.APIVersion
	}
	return "", "", ""
}

func extractWorkloadPriorityClassName(wl *kueuev1beta2.Workload) string {
	if wl == nil {
		return ""
	}
	if wl.Spec.PriorityClassRef != nil && wl.Spec.PriorityClassRef.Name != "" {
		return wl.Spec.PriorityClassRef.Name
	}
	if wl.Labels != nil && wl.Labels[KueuePriorityClassLabel] != "" {
		return wl.Labels[KueuePriorityClassLabel]
	}
	return ""
}

func workloadUsesTAS(wl *kueuev1beta2.Workload) bool {
	if wl == nil {
		return false
	}
	for i := range wl.Spec.PodSets {
		tr := wl.Spec.PodSets[i].TopologyRequest
		if tr == nil {
			continue
		}
		if (tr.Required != nil && *tr.Required != "") ||
			(tr.Preferred != nil && *tr.Preferred != "") ||
			(tr.Unconstrained != nil && *tr.Unconstrained) ||
			(tr.PodSetSliceRequiredTopology != nil && *tr.PodSetSliceRequiredTopology != "") ||
			len(tr.PodsetSliceRequiredTopologyConstraints) > 0 {
			return true
		}
	}
	if wl.Status.Admission != nil {
		for i := range wl.Status.Admission.PodSetAssignments {
			if wl.Status.Admission.PodSetAssignments[i].TopologyAssignment != nil {
				return true
			}
		}
	}
	return false
}

func (s *Scraper) recomputeGroupOwnerStateLocked(groupMap map[string]map[string]WorkloadState, ownerKey string) {
	wlMap := groupMap[ownerKey]
	if len(wlMap) == 0 {
		delete(groupMap, ownerKey)
		delete(s.ownerStates, ownerKey)
		return
	}
	var anyInProgress bool
	for _, st := range wlMap {
		if st == WorkloadStateAdmitted {
			s.ownerStates[ownerKey] = WorkloadStateAdmitted
			return
		}
		if st == WorkloadStateAdmissionInProgress {
			anyInProgress = true
		}
	}
	if anyInProgress {
		s.ownerStates[ownerKey] = WorkloadStateAdmissionInProgress
	} else {
		s.ownerStates[ownerKey] = WorkloadStateNotAdmitted
	}
}

func (s *Scraper) recomputeDeploymentOwnerStateLocked(ownerKey string) {
	s.recomputeGroupOwnerStateLocked(s.deploymentWlStates, ownerKey)
}

func (s *Scraper) isStaleDeploymentWorkloadLocked(ownerKey, depUID string, wl *kueuev1beta2.Workload, isOwnerNotFound bool) bool {
	if depUID != "" {
		if s.deletedDeploymentUIDs[depUID] != "" {
			return true
		}
		if activeUID := s.activeDeploymentUID[ownerKey]; activeUID != "" && depUID != activeUID {
			return true
		}
	}
	if isOwnerNotFound && wl != nil {
		if wlMap := s.deploymentWlStates[ownerKey]; wlMap == nil {
			return true
		} else if _, exists := wlMap[wl.Name]; !exists {
			return true
		}
	}
	return false
}

// isStaleLWSWorkloadLocked reports whether a Workload belongs to a deleted or superseded
// LeaderWorkerSet incarnation (by UID) or is a Finished=True (OwnerNotFound) Workload not
// already tracked in lwsWlStates[ownerKey] and must not repopulate ownerStates/ownerToWorkload.
func (s *Scraper) isStaleLWSWorkloadLocked(ownerKey, lwsUID string, wl *kueuev1beta2.Workload, isOwnerNotFound bool) bool {
	if lwsUID != "" {
		if s.deletedLWSUIDs[lwsUID] != "" {
			return true
		}
		if activeUID := s.activeLWSUID[ownerKey]; activeUID != "" && lwsUID != activeUID {
			return true
		}
	}
	if isOwnerNotFound && wl != nil {
		if wlMap := s.lwsWlStates[ownerKey]; wlMap == nil {
			return true
		} else if _, exists := wlMap[wl.Name]; !exists {
			return true
		}
	}
	return false
}

func (s *Scraper) resolveDeploymentOwnerForPodWorkload(ns, rawPodName string, wl *kueuev1beta2.Workload) (string, string) {
	if ns == "" || rawPodName == "" {
		return "", ""
	}
	podKey := ns + "/" + rawPodName
	var jobUID string
	if wl != nil && wl.Labels != nil {
		jobUID = wl.Labels[KueueJobUIDLabel]
	}

	s.mu.Lock()
	// 1. Check authoritative Kueue job-uid label first (distinguishes deleted vs. recreated incarnations).
	if jobUID != "" {
		if delKey := s.deletedDeploymentUIDs[jobUID]; delKey != "" {
			if depNS, depName, ok := strings.Cut(delKey, "/"); ok && depNS == ns && depName != "" {
				s.mu.Unlock()
				return depName, jobUID
			}
		}
		if depKey := s.deploymentUIDToKey[jobUID]; depKey != "" {
			if depNS, depName, ok := strings.Cut(depKey, "/"); ok && depNS == ns && depName != "" {
				s.podToDeployment[podKey] = depName
				s.podToDeploymentUID[podKey] = jobUID
				s.mu.Unlock()
				return depName, jobUID
			}
		}
	}
	if depName := s.podToDeployment[podKey]; depName != "" {
		depUID := s.podToDeploymentUID[podKey]
		if depUID == "" && jobUID != "" {
			depUID = jobUID
		}
		s.mu.Unlock()
		return depName, depUID
	}
	if rsName := s.podToReplicaSet[podKey]; rsName != "" {
		rsKey := ns + "/" + rsName
		if depName := s.replicaSetToDeployment[rsKey]; depName != "" {
			depUID := s.replicaSetToDeploymentUID[rsKey]
			if depUID == "" && jobUID != "" {
				depUID = jobUID
			}
			if depUID == "" || s.deletedDeploymentUIDs[depUID] == "" {
				s.podToDeployment[podKey] = depName
				if depUID != "" {
					s.podToDeploymentUID[podKey] = depUID
				}
			}
			s.mu.Unlock()
			return depName, depUID
		}
		if s.nonDeploymentReplicaSets[rsKey] {
			s.nonDeploymentPods[podKey] = true
			s.mu.Unlock()
			return "", ""
		}
	}
	// 2. O(1) prefix lookup for standard <rsName>-<5char> pod names, falling back to namespace-scoped RS set.
	var matchedDeploy, matchedDeployUID string
	if idx := strings.LastIndexByte(rawPodName, '-'); idx > 0 {
		candRS := rawPodName[:idx]
		rsKey := ns + "/" + candRS
		if depName := s.replicaSetToDeployment[rsKey]; depName != "" {
			matchedDeploy = depName
			matchedDeployUID = s.replicaSetToDeploymentUID[rsKey]
		}
	}
	if matchedDeploy == "" {
		var bestRSLen int
		for rsName := range s.replicaSetsByNS[ns] {
			if strings.HasPrefix(rawPodName, rsName+"-") && len(rawPodName) > len(rsName)+1 && len(rsName) > bestRSLen {
				rsKey := ns + "/" + rsName
				if depName := s.replicaSetToDeployment[rsKey]; depName != "" {
					bestRSLen = len(rsName)
					matchedDeploy = depName
					matchedDeployUID = s.replicaSetToDeploymentUID[rsKey]
				}
			}
		}
	}
	if matchedDeploy != "" {
		if matchedDeployUID == "" && jobUID != "" {
			matchedDeployUID = jobUID
		}
		if matchedDeployUID == "" || s.deletedDeploymentUIDs[matchedDeployUID] == "" {
			s.podToDeployment[podKey] = matchedDeploy
			if matchedDeployUID != "" {
				s.podToDeploymentUID[podKey] = matchedDeployUID
			}
		}
		s.mu.Unlock()
		return matchedDeploy, matchedDeployUID
	}
	alreadyConfirmedStandalone := s.nonDeploymentPods[podKey]
	kubeClient := s.kubeClient
	s.mu.Unlock()

	if kubeClient == nil || alreadyConfirmedStandalone {
		return "", ""
	}

	getCtx, cancel := context.WithTimeout(s.baseCtx(), 2*time.Second)
	defer cancel()
	pod, err := kubeClient.CoreV1().Pods(ns).Get(getCtx, rawPodName, metav1.GetOptions{})
	if err != nil || pod == nil {
		return "", ""
	}
	var rsOwner, depOwner, depOwnerUID string
	for _, ref := range pod.OwnerReferences {
		switch ref.Kind {
		case "Deployment":
			depOwner = ref.Name
			depOwnerUID = string(ref.UID)
		case "ReplicaSet":
			rsOwner = ref.Name
		}
	}
	var rsGetErr error
	rsQueried := false
	rsNegCached := false
	if depOwner == "" && rsOwner != "" {
		rsKey := ns + "/" + rsOwner
		s.mu.Lock()
		depOwner = s.replicaSetToDeployment[rsKey]
		depOwnerUID = s.replicaSetToDeploymentUID[rsKey]
		rsNegCached = s.nonDeploymentReplicaSets[rsKey]
		s.mu.Unlock()
		if depOwner == "" && !rsNegCached {
			rsQueried = true
			var rs *appsv1.ReplicaSet
			rs, rsGetErr = kubeClient.AppsV1().ReplicaSets(ns).Get(getCtx, rsOwner, metav1.GetOptions{})
			if rsGetErr == nil && rs != nil {
				for _, ref := range rs.OwnerReferences {
					if ref.Kind == "Deployment" && ref.Name != "" {
						depOwner = ref.Name
						depOwnerUID = string(ref.UID)
						break
					}
				}
			}
		}
	}

	s.mu.Lock()
	if depOwner == "" && rsOwner != "" && pod.Labels != nil {
		if pth := pod.Labels["pod-template-hash"]; pth != "" && strings.HasSuffix(rsOwner, "-"+pth) {
			candDep := strings.TrimSuffix(rsOwner, "-"+pth)
			wfKey := "Deployment/" + ns + "/" + candDep
			activeUID := s.activeDeploymentUID[wfKey]
			uidConflict := jobUID != "" && (s.deletedDeploymentUIDs[jobUID] != "" || (activeUID != "" && jobUID != activeUID))
			if !uidConflict {
				if _, tracked := s.workflowStates[wfKey]; tracked || s.deploymentWlStates[wfKey] != nil {
					depOwner = candDep
					if jobUID != "" {
						depOwnerUID = jobUID
					} else {
						depOwnerUID = activeUID
					}
				}
			}
		}
	}
	if depOwnerUID == "" && jobUID != "" {
		depOwnerUID = jobUID
	}
	if rsOwner != "" {
		s.setPodReplicaSetLocked(podKey, ns, rsOwner)
	}
	if depOwner != "" {
		if depOwnerUID == "" || s.deletedDeploymentUIDs[depOwnerUID] == "" {
			if rsOwner != "" {
				s.setReplicaSetDeploymentLocked(ns+"/"+rsOwner, ns, rsOwner, depOwner, depOwnerUID)
			}
			s.podToDeployment[podKey] = depOwner
			if depOwnerUID != "" {
				s.podToDeploymentUID[podKey] = depOwnerUID
			}
		}
	} else if rsOwner == "" || rsNegCached || (rsQueried && (rsGetErr == nil || apierrors.IsForbidden(rsGetErr))) {
		if rsOwner != "" && rsQueried && (rsGetErr == nil || apierrors.IsForbidden(rsGetErr)) {
			s.nonDeploymentReplicaSets[ns+"/"+rsOwner] = true
		}
		s.nonDeploymentPods[podKey] = true
	}
	s.mu.Unlock()
	return depOwner, depOwnerUID
}

type workloadConditionSummary struct {
	admittedCond          *metav1.Condition
	quotaReservedCond     *metav1.Condition
	finishedCond          *metav1.Condition
	isAdmitted            bool
	isEvicted             bool
	isPreempted           bool
	isFinished            bool
	isOwnerNotFound       bool
	interruptTime         time.Time
	interruptReason       string
	interruptMsg          string
	interruptionCategory  string
	evictedFromExecution  bool
	hadRevokedReservation bool
}

func classifyWorkloadConditions(wl *kueuev1beta2.Workload) workloadConditionSummary {
	admittedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadAdmitted)
	quotaReservedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadQuotaReserved)
	preemptedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadPreempted)
	evictedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadEvicted)
	finishedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuev1beta2.WorkloadFinished)

	out := workloadConditionSummary{
		admittedCond:      admittedCond,
		quotaReservedCond: quotaReservedCond,
		finishedCond:      finishedCond,
		isAdmitted:        admittedCond != nil && admittedCond.Status == metav1.ConditionTrue,
		isEvicted:         evictedCond != nil && evictedCond.Status == metav1.ConditionTrue,
		isFinished:        finishedCond != nil && finishedCond.Status == metav1.ConditionTrue,
	}
	if out.isFinished {
		out.isOwnerNotFound = finishedCond.Reason == kueuev1beta2.WorkloadFinishedReasonOwnerNotFound
	}

	if preemptedCond != nil && preemptedCond.Status == metav1.ConditionTrue {
		out.isPreempted = true
		out.interruptTime = preemptedCond.LastTransitionTime.Time.UTC()
		out.interruptReason = preemptedCond.Reason
		out.interruptMsg = preemptedCond.Message
		out.interruptionCategory = InterruptionReasonPreempted
	} else if out.isEvicted &&
		(evictedCond.Reason == kueuev1beta2.WorkloadEvictedByPreemption || strings.Contains(evictedCond.Reason, "Preempt")) {
		out.isPreempted = true
		out.interruptTime = evictedCond.LastTransitionTime.Time.UTC()
		out.interruptReason = evictedCond.Reason
		out.interruptMsg = evictedCond.Message
		out.interruptionCategory = InterruptionReasonPreempted
	} else if out.isEvicted {
		out.interruptTime = evictedCond.LastTransitionTime.Time.UTC()
		out.interruptReason = evictedCond.Reason
		out.interruptMsg = evictedCond.Message
		switch {
		case evictedCond.Reason == kueuev1beta2.WorkloadEvictedDueToNodeFailures ||
			strings.Contains(evictedCond.Reason, "NodeFailure") ||
			strings.Contains(evictedCond.Reason, "FailedNode"):
			out.interruptionCategory = InterruptionReasonNodeFailure
		case evictedCond.Reason == kueuev1beta2.WorkloadEvictedByPodsReadyTimeout ||
			strings.Contains(evictedCond.Reason, "PodsReadyTimeout") ||
			strings.Contains(evictedCond.Reason, "RequeuingLimitExceeded"):
			out.interruptionCategory = InterruptionReasonPodsReadyTimeout
		default:
			out.interruptionCategory = InterruptionReasonEvicted
		}
	}

	out.evictedFromExecution = out.isEvicted && (evictedCond.Reason == kueuev1beta2.WorkloadEvictedDueToNodeFailures ||
		evictedCond.Reason == kueuev1beta2.WorkloadEvictedByPodsReadyTimeout ||
		evictedCond.Reason == kueuev1beta2.WorkloadEvictedByPreemption ||
		evictedCond.Reason == kueuev1beta2.WorkloadEvictedOnManagerCluster ||
		strings.Contains(evictedCond.Reason, "NodeFailure") ||
		strings.Contains(evictedCond.Reason, "FailedNode") ||
		strings.Contains(evictedCond.Reason, "PodsReadyTimeout") ||
		strings.Contains(evictedCond.Reason, "Preempt"))
	out.hadRevokedReservation = admittedCond != nil && admittedCond.Reason == kueuev1beta2.WorkloadAdmittedReasonNoReservation
	return out
}

func (s *Scraper) emitSyntheticWorkflowUpdatesLocked(ownerKey, rawOwnerKind, rawOwnerName, ns string, now time.Time) []WorkflowEvent {
	var updates []WorkflowEvent
	emitForKey := func(wfKey string, newWlState WorkloadState, mk workflowLinkMeta) {
		wfSt, tracked := s.workflowStates[wfKey]
		if !tracked || wfSt == nil {
			return
		}
		candLink := cloneWorkflowLinkMeta(mk)
		if candLink.multiKueueOriginUID == "" && wfSt.rawUID != "" &&
			(candLink.assignedClusterName != "" || len(candLink.nominatedClusterNames) > 0 || candLink.managedBy == KueueMultiKueueControllerName) {
			candLink.multiKueueOriginUID = wfSt.rawUID
		}
		mergedLink := mergeWorkflowLinkMeta(candLink, wfSt.linkMeta)
		if wfSt.workloadState == newWlState && workflowLinkMetaEqual(wfSt.linkMeta, mergedLink) {
			return
		}
		wfSt.workloadState = newWlState
		wfSt.linkMeta = cloneWorkflowLinkMeta(mergedLink)
		wfPayload := s.buildWorkflowPayload(wfSt.kind, wfSt.name, wfSt.namespace, wfSt.creationTime, wfSt.localQueueName, wfSt.lastPayload, mergedLink, nil, nil)
		updates = append(updates, WorkflowEvent{
			Timestamp:     now,
			EventType:     EventUpdate,
			ClusterName:   s.cfg.ClusterName,
			WorkloadState: newWlState,
			Payload:       wfPayload,
		})
	}

	mk := s.ownerMultiKueue[ownerKey]
	if rawOwnerKind == "LeaderWorkerSet" {
		if st, ok := s.ownerStates[ownerKey]; ok {
			emitForKey(ownerKey, st, mk)
		}
	} else if rawOwnerKind == "Pod" && (mk.assignedClusterName != "" || len(mk.nominatedClusterNames) > 0 || mk.assignedClusterCleared) {
		if st, ok := s.ownerStates[ownerKey]; ok {
			emitForKey(ownerKey, st, mk)
		}
	} else if rawOwnerKind == "PodGroup" {
		if st, ok := s.ownerStates[ownerKey]; ok {
			if members := s.podGroupToPods[ownerKey]; len(members) > 0 {
				pgPodKeys := make([]string, 0, len(members))
				for k := range members {
					if _, tracked := s.workflowStates[k]; tracked {
						pgPodKeys = append(pgPodKeys, k)
					}
				}
				sort.Strings(pgPodKeys)
				for _, pk := range pgPodKeys {
					podWlState := st
					if st == WorkloadStateAdmitted && mk.assignedClusterName == "" {
						// Local PodGroup member Pod still waiting on gate removal until Pod watch fires.
						podWlState = WorkloadStateAdmissionInProgress
					}
					emitForKey(pk, podWlState, mk)
				}
			}
		}
	}
	return updates
}
