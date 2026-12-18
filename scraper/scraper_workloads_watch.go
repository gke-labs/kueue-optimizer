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
	"slices"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func (s *Scraper) handleWorkloadWatchEvent(eventType watch.EventType, wl *kueuev1beta2.Workload) {
	s.handleWorkloadWatchEventAt(eventType, wl, time.Now().UTC())
}

func (s *Scraper) handleWorkloadWatchEventAt(eventType watch.EventType, wl *kueuev1beta2.Workload, now time.Time) {
	s.handleWorkloadWatchEventWithInitialSyncAt(eventType, wl, now, false)
}

func (s *Scraper) handleWorkloadWatchEventWithInitialSyncAt(eventType watch.EventType, wl *kueuev1beta2.Workload, now time.Time, isInitialSync bool) {
	if wl == nil || !s.namespaceInScope(wl.Namespace) {
		return
	}
	key := wl.Namespace + "/" + wl.Name
	s.mu.Lock()
	if prevUID, skipped := s.preFinishedWorkloads[key]; skipped {
		if eventType == watch.Deleted {
			if wl.UID == "" || prevUID == "" || string(wl.UID) == prevUID {
				delete(s.preFinishedWorkloads, key)
			}
			s.mu.Unlock()
			return
		}
		if string(wl.UID) == prevUID {
			s.mu.Unlock()
			return
		}
		delete(s.preFinishedWorkloads, key)
	}
	if isInitialSync && eventType != watch.Deleted &&
		apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueuev1beta2.WorkloadFinished) {
		if _, tracked := s.workloadStates[key]; !tracked {
			s.preFinishedWorkloads[key] = string(wl.UID)
			s.mu.Unlock()
			return
		}
	}
	s.mu.Unlock()

	if eventType == watch.Deleted {
		var (
			delEv  *ExecutionTimeEvent
			seq    uint64
			hasSeq bool
		)
		s.mu.Lock()
		if st, ok := s.workloadStates[key]; ok && wl.UID != "" && st.rawWorkloadUID != "" && string(wl.UID) != st.rawWorkloadUID {
			// Stale watch.Deleted for an older Workload incarnation must not clobber the replacement.
			s.mu.Unlock()
			return
		}
		delEv = s.handleDeletedWorkloadKeyLocked(key, wl.DeletionTimestamp, now)
		if delEv != nil {
			seq = s.allocExecTimeSeqLocked()
			hasSeq = true
		}
		s.mu.Unlock()
		if hasSeq {
			var batch []ExecutionTimeEvent
			if delEv != nil {
				batch = []ExecutionTimeEvent{*delEv}
			}
			s.commitExecTimeEvents(seq, "deleted workload PartialExecution event", batch)
		}
		return
	}

	multiKueueOrigin := ExtractMultiKueueOrigin(wl)
	prebuiltWl := ExtractPrebuiltWorkloadName(wl)
	originUID := ExtractMultiKueueOriginUID(wl)
	rawOwnerKind, rawOwnerName, rawOwnerAPIVersion := resolveWorkloadOwner(wl, NoopHasher{})
	if rawOwnerKind == "" || rawOwnerName == "" {
		s.mu.Lock()
		if ow, ok := s.prebuiltWorkloadToOwner[key]; ok && ow.kind != "" && ow.name != "" {
			rawOwnerKind = ow.kind
			rawOwnerName = ow.name
			rawOwnerAPIVersion = ow.apiVersion
			if prebuiltWl == "" {
				prebuiltWl = wl.Name
			}
		} else if existing, ok := s.workloadStates[key]; ok && existing.rawOwnerKind != "" && existing.rawOwnerName != "" &&
			(wl.UID == "" || existing.rawWorkloadUID == "" || string(wl.UID) == existing.rawWorkloadUID) {
			rawOwnerKind = existing.rawOwnerKind
			rawOwnerName = existing.rawOwnerName
			rawOwnerAPIVersion = existing.rawOwnerAPIVersion
		}
		s.mu.Unlock()
	}
	if (rawOwnerKind == "" || rawOwnerName == "") && multiKueueOrigin == "" {
		return
	}

	var rawPodOwnerName, rawOwnerUID string
	if rawOwnerKind == "Pod" && rawOwnerName != "" {
		rawPodOwnerName = rawOwnerName
		if depName, depUID := s.resolveDeploymentOwnerForPodWorkload(wl.Namespace, rawOwnerName, wl); depName != "" {
			rawOwnerKind = "Deployment"
			rawOwnerName = depName
			rawOwnerUID = depUID
			rawOwnerAPIVersion = "apps/v1"
		}
	} else if rawOwnerKind == "LeaderWorkerSet" {
		for _, ref := range wl.OwnerReferences {
			if ref.Kind == "LeaderWorkerSet" && ref.Name == rawOwnerName && ref.UID != "" {
				rawOwnerUID = string(ref.UID)
				break
			}
		}
		if rawOwnerUID == "" && wl.Labels != nil {
			rawOwnerUID = wl.Labels[KueueJobUIDLabel]
		}
	}

	var ownerKey string
	if rawOwnerKind != "" && rawOwnerName != "" {
		ownerKey = rawOwnerKind + "/" + wl.Namespace + "/" + rawOwnerName
	}

	localQueueName := string(wl.Spec.QueueName)
	priorityClassName := extractWorkloadPriorityClassName(wl)
	var assignedCluster string
	if wl.Status.ClusterName != nil {
		assignedCluster = *wl.Status.ClusterName
	}
	nominatedClusters := slices.Clone(wl.Status.NominatedClusterNames)
	admissionChecks := sanitizeAdmissionCheckStates(wl.Status.AdmissionChecks)
	var priorityCopy *int32
	if wl.Spec.Priority != nil {
		p := *wl.Spec.Priority
		priorityCopy = &p
	}
	var podSetAssignments []kueuev1beta2.PodSetAssignment
	if wl.Status.Admission != nil && len(wl.Status.Admission.PodSetAssignments) > 0 {
		isPodGroup := rawOwnerKind == "PodGroup" || (wl.Annotations != nil && wl.Annotations[KueueIsGroupWorkloadAnnotation] == "true")
		podSetAssignments = SanitizePodSetAssignmentsForPodGroup(wl.Status.Admission.PodSetAssignments, isPodGroup, s.hasher)
	}
	var unhealthyNodes []string
	if len(wl.Status.UnhealthyNodes) > 0 {
		unhealthyNodes = make([]string, 0, len(wl.Status.UnhealthyNodes))
		for _, un := range wl.Status.UnhealthyNodes {
			if un.Name == "" {
				continue
			}
			// Match Node.metadata.name hashing policy so UnhealthyNodes preserves referential
			// integrity whenever Nodes are kept plain or hashed (via --full-anonymization,
			// --hash-all-labels, or --extra-hash-labels kubernetes.io/hostname).
			unhealthyNodes = append(unhealthyNodes, hashKindName(s.hasher, "Node", un.Name))
		}
	}
	trueDurSec := parsePositiveFloatAnnotation(wl.Annotations, "kueue-optimizer.gke.io/true-execution-time-seconds")
	missingMult := parsePositiveFloatAnnotation(wl.Annotations, "kueue-optimizer.gke.io/missing-duration-multiplier")

	usesTAS := workloadUsesTAS(wl)
	var podSetNames []string
	if len(wl.Spec.PodSets) > 0 {
		podSetNames = make([]string, len(wl.Spec.PodSets))
		for i := range wl.Spec.PodSets {
			podSetNames[i] = string(wl.Spec.PodSets[i].Name)
		}
	}

	conds := classifyWorkloadConditions(wl)

	var (
		events     []ExecutionTimeEvent
		wfUpdates  []WorkflowEvent
		execSeq    uint64
		hasExecSeq bool
		wfSeq      uint64
		hasWfSeq   bool
	)

	isSliceReplaced := conds.isFinished && conds.finishedCond.Reason == kueuev1beta2.WorkloadSliceReplaced
	rawUID := string(wl.UID)

	s.mu.Lock()
	// If a same-name Workload was replaced with a new UID across a 410 watch gap, close out
	// the previous admitted incarnation cleanly (emitting PartialExecution(Deleted) if it was
	// still executing) BEFORE populating ownership maps for the replacement.
	if prevSt, ok := s.workloadStates[key]; ok && rawUID != "" && prevSt.rawWorkloadUID != "" && rawUID != prevSt.rawWorkloadUID {
		if delEv := s.handleDeletedWorkloadKeyLocked(key, nil, now); delEv != nil {
			events = append(events, *delEv)
		}
	}
	staleDeploymentWl := rawOwnerKind == "Deployment" && s.isStaleDeploymentWorkloadLocked(ownerKey, rawOwnerUID, wl, conds.isOwnerNotFound)
	staleLWSWl := rawOwnerKind == "LeaderWorkerSet" && s.isStaleLWSWorkloadLocked(ownerKey, rawOwnerUID, wl, conds.isOwnerNotFound)
	supersededSliceWl := ownerKey != "" && isSliceReplaced && s.ownerToWorkload[ownerKey] != "" && s.ownerToWorkload[ownerKey] != wl.Name
	if ownerKey != "" {
		if !staleDeploymentWl && !staleLWSWl && !supersededSliceWl {
			s.ownerToWorkload[ownerKey] = wl.Name
		}
		s.workloadToOwner[key] = workloadOwnerRef{kind: rawOwnerKind, name: rawOwnerName, apiVersion: rawOwnerAPIVersion, podName: rawPodOwnerName}
	}
	var memberKeys []string
	if !staleDeploymentWl && !staleLWSWl {
		for _, ref := range wl.OwnerReferences {
			if ref.Kind != "" && ref.Name != "" {
				mk := ref.Kind + "/" + wl.Namespace + "/" + ref.Name
				if !(isSliceReplaced && s.ownerToWorkload[mk] != "" && s.ownerToWorkload[mk] != wl.Name) {
					s.ownerToWorkload[mk] = wl.Name
					memberKeys = append(memberKeys, mk)
				}
			}
		}
	}
	if len(memberKeys) > 0 {
		s.workloadOwnerKeys[key] = memberKeys
	}
	s.workloadIsTAS[key] = usesTAS
	if len(podSetNames) > 0 {
		s.workloadPodSets[key] = podSetNames
	}
	if multiKueueOrigin != "" {
		s.workloadOrigin[key] = multiKueueOrigin
	}

	ownerUnsuspended := conds.isAdmitted
	var wfLinkMeta workflowLinkMeta
	if ownerKey != "" {
		if mkPre, ok := s.ownerMultiKueue[ownerKey]; ok {
			wfLinkMeta = cloneWorkflowLinkMeta(mkPre)
		}
		if wfSt, ok := s.workflowStates[ownerKey]; ok {
			wfLinkMeta = mergeWorkflowLinkMeta(wfLinkMeta, wfSt.linkMeta)
			if wfSt.workloadState != WorkloadStateAdmitted {
				ownerUnsuspended = false
			}
			if trueDurSec == nil {
				trueDurSec = extractPositiveFloatAnnotationFromPayload(wfSt.lastPayload, "kueue-optimizer.gke.io/true-execution-time-seconds")
			}
			if missingMult == nil {
				missingMult = extractPositiveFloatAnnotationFromPayload(wfSt.lastPayload, "kueue-optimizer.gke.io/missing-duration-multiplier")
			}
		}
		if hints, ok := s.ownerDurationHints[ownerKey]; ok {
			if trueDurSec == nil && hints.trueDurationSeconds != nil {
				trueDurSec = hints.trueDurationSeconds
			}
			if missingMult == nil && hints.missingDurationMultiplier != nil {
				missingMult = hints.missingDurationMultiplier
			}
		}
	}

	finishedCleanly := conds.isFinished && (conds.finishedCond.Reason == kueuev1beta2.WorkloadFinishedReasonSucceeded ||
		(ownerUnsuspended &&
			conds.finishedCond.Reason != kueuev1beta2.WorkloadFinishedReasonFailed &&
			conds.finishedCond.Reason != kueuev1beta2.WorkloadFinishedReasonOwnerNotFound &&
			conds.finishedCond.Reason != kueuev1beta2.WorkloadFinishedReasonOutOfSync &&
			conds.finishedCond.Reason != kueuev1beta2.WorkloadSliceReplaced))

	var thisWlState WorkloadState
	switch {
	case finishedCleanly:
		thisWlState = WorkloadStateAdmitted
	case conds.isPreempted || conds.isEvicted || (conds.isFinished && !finishedCleanly):
		thisWlState = WorkloadStateNotAdmitted
	case conds.isAdmitted:
		thisWlState = WorkloadStateAdmitted
	case (conds.quotaReservedCond != nil && conds.quotaReservedCond.Status == metav1.ConditionTrue) || wl.Status.Admission != nil:
		thisWlState = WorkloadStateAdmissionInProgress
	default:
		thisWlState = WorkloadStateNotAdmitted
	}
	if ownerKey != "" {
		switch rawOwnerKind {
		case "Deployment":
			if !staleDeploymentWl {
				s.setGroupWorkloadStateLocked(s.deploymentWlStates, ownerKey, wl.Name, thisWlState)
			}
		case "LeaderWorkerSet":
			if !staleLWSWl && !supersededSliceWl {
				s.setGroupWorkloadStateLocked(s.lwsWlStates, ownerKey, wl.Name, thisWlState)
			}
		default:
			if !supersededSliceWl {
				s.ownerStates[ownerKey] = thisWlState
			}
		}
	}

	// Initialize workloadExecState if absent (UID replacement was already closed out above).
	st, ok := s.workloadStates[key]
	if !ok {
		st = &workloadExecState{
			recordedPartialKeys: make(map[string]bool),
		}
		s.workloadStates[key] = st
	}
	st.rawWorkloadName = wl.Name
	if rawUID != "" {
		st.rawWorkloadUID = rawUID
	}
	st.namespace = wl.Namespace
	if rawOwnerKind != "" {
		st.rawOwnerKind = rawOwnerKind
	}
	if rawOwnerName != "" {
		st.rawOwnerName = rawOwnerName
	}
	if rawOwnerAPIVersion != "" {
		st.rawOwnerAPIVersion = rawOwnerAPIVersion
	}
	if localQueueName != "" {
		st.localQueueName = localQueueName
	}
	if assignedCluster != "" {
		st.assignedClusterName = assignedCluster
	}
	if len(nominatedClusters) > 0 {
		st.nominatedClusterNames = nominatedClusters
	}
	if multiKueueOrigin != "" {
		st.multiKueueOrigin = multiKueueOrigin
	}
	if originUID != "" {
		st.rawMultiKueueOriginUID = originUID
	} else if st.rawMultiKueueOriginUID == "" && wfLinkMeta.multiKueueOriginUID != "" {
		st.rawMultiKueueOriginUID = wfLinkMeta.multiKueueOriginUID
	}
	if st.rawMultiKueueOriginUID == "" && ownerKey != "" &&
		(assignedCluster != "" || len(nominatedClusters) > 0 || wfLinkMeta.managedBy == KueueMultiKueueControllerName) {
		if wfSt, ok := s.workflowStates[ownerKey]; ok && wfSt.rawUID != "" {
			st.rawMultiKueueOriginUID = wfSt.rawUID
		} else if rawOwnerObjUID := s.ownerUIDs[ownerKey]; rawOwnerObjUID != "" {
			st.rawMultiKueueOriginUID = rawOwnerObjUID
		} else if rawOwnerKind != "PodGroup" && rawOwnerKind != "Deployment" {
			for _, ref := range wl.OwnerReferences {
				if ref.Kind == rawOwnerKind && ref.Name == rawOwnerName && ref.UID != "" {
					st.rawMultiKueueOriginUID = string(ref.UID)
					break
				}
			}
		}
	}
	if prebuiltWl != "" {
		st.rawPrebuiltWorkloadName = prebuiltWl
	} else if st.rawPrebuiltWorkloadName == "" && wfLinkMeta.prebuiltWorkloadName != "" {
		st.rawPrebuiltWorkloadName = wfLinkMeta.prebuiltWorkloadName
	}
	if len(admissionChecks) > 0 {
		st.admissionChecks = admissionChecks
	}
	if priorityClassName != "" {
		st.priorityClassName = priorityClassName
	}
	if priorityCopy != nil {
		st.priority = priorityCopy
	}
	if len(podSetAssignments) > 0 {
		st.podSetAssignments = podSetAssignments
	}
	if len(unhealthyNodes) > 0 {
		st.unhealthyNodes = unhealthyNodes
	}
	if !wl.CreationTimestamp.IsZero() {
		st.creationTime = wl.CreationTimestamp
	}
	if trueDurSec != nil {
		st.trueDurationSeconds = trueDurSec
	}
	if missingMult != nil {
		st.missingDurationMultiplier = missingMult
	}
	if wl.Status.Admission != nil && wl.Status.Admission.ClusterQueue != "" {
		st.clusterQueueName = string(wl.Status.Admission.ClusterQueue)
	}

	curAccumPast := int32(0)
	if wl.Status.AccumulatedPastExecutionTimeSeconds != nil && *wl.Status.AccumulatedPastExecutionTimeSeconds > 0 {
		curAccumPast = *wl.Status.AccumulatedPastExecutionTimeSeconds
	}
	hasAccumulatedPast := curAccumPast > 0
	wasEverAdmitted := conds.isAdmitted ||
		!st.currentAdmittedTime.IsZero() ||
		!st.lastAdmittedTime.IsZero() ||
		(conds.admittedCond != nil && conds.admittedCond.Status == metav1.ConditionTrue && !conds.admittedCond.LastTransitionTime.IsZero()) ||
		hasAccumulatedPast ||
		conds.isPreempted ||
		conds.evictedFromExecution ||
		conds.hadRevokedReservation

	interruptionCategory := conds.interruptionCategory
	interruptTime := conds.interruptTime
	interruptReason := conds.interruptReason
	interruptMsg := conds.interruptMsg
	isPreempted := conds.isPreempted
	prevEvictionStillActive := st.interruptionCount > 0 &&
		!st.lastInterruptTime.IsZero() &&
		(conds.isEvicted || conds.isPreempted) &&
		!conds.interruptTime.IsZero() &&
		!conds.interruptTime.After(st.lastInterruptTime)
	finishedOverrideApplied := false
	if conds.isFinished && !finishedCleanly && wasEverAdmitted {
		overrideWithFinished := interruptionCategory == ""
		if !overrideWithFinished {
			existingTime := interruptTime
			if existingTime.IsZero() {
				existingTime = now
			}
			existingPartialKey := existingTime.Format(time.RFC3339Nano) + "/" + interruptionCategory + "/" + interruptReason
			reAdmittedAfterInterrupt := !interruptTime.IsZero() &&
				((conds.isAdmitted && conds.admittedCond != nil && !conds.admittedCond.LastTransitionTime.IsZero() && conds.admittedCond.LastTransitionTime.Time.After(interruptTime)) ||
					(!st.currentAdmittedTime.IsZero() && st.currentAdmittedTime.After(interruptTime)) ||
					(!st.lastAdmittedTime.IsZero() && st.lastAdmittedTime.After(interruptTime)))
			if st.recordedPartialKeys[existingPartialKey] ||
				conds.finishedCond.Reason == kueuev1beta2.WorkloadSliceReplaced ||
				reAdmittedAfterInterrupt {
				overrideWithFinished = true
			}
		}
		if overrideWithFinished {
			finishedOverrideApplied = true
			isPreempted = false
			switch conds.finishedCond.Reason {
			case kueuev1beta2.WorkloadFinishedReasonOwnerNotFound:
				interruptionCategory = InterruptionReasonDeleted
			case kueuev1beta2.WorkloadSliceReplaced:
				interruptionCategory = InterruptionReasonSliceReplaced
			default:
				interruptionCategory = InterruptionReasonFailed
			}
			interruptTime = conds.finishedCond.LastTransitionTime.Time.UTC()
			interruptReason = conds.finishedCond.Reason
			interruptMsg = conds.finishedCond.Message
		}
	}

	// 1. Check if Workload is currently Admitted.
	evictionActive := conds.isPreempted || conds.isEvicted || (conds.isFinished && !finishedCleanly)
	if conds.isAdmitted && !evictionActive && !st.recordedFull && !st.recordedTerminalFailure {
		admittedAt := conds.admittedCond.LastTransitionTime.Time.UTC()
		if admittedAt.IsZero() {
			admittedAt = now
		}
		alreadyRecorded := !st.lastRecordedAdmittedTime.IsZero() &&
			admittedAt.Equal(st.lastRecordedAdmittedTime) &&
			st.interruptionCount == st.lastRecordedAdmittedInterruptCount
		staleBeforeInterrupt := st.interruptionCount > 0 && !st.lastInterruptTime.IsZero() && admittedAt.Before(st.lastInterruptTime)
		clusterChanged := assignedCluster != "" && st.lastAdmittedCluster != "" && assignedCluster != st.lastAdmittedCluster
		alreadyConsumedByInterruption := st.interruptionCount > 0 &&
			!st.lastAdmittedTime.IsZero() &&
			admittedAt.Equal(st.lastAdmittedTime) &&
			(staleBeforeInterrupt || (!st.sawNotAdmittedSinceInterrupt && st.currentlyAdmitted && !clusterChanged))
		if !alreadyRecorded && !alreadyConsumedByInterruption {
			st.currentlyAdmitted = true
			st.currentAdmittedTime = admittedAt
			st.lastAdmittedTime = admittedAt
			st.lastRecordedAdmittedTime = admittedAt
			st.lastRecordedAdmittedInterruptCount = st.interruptionCount
			st.sawNotAdmittedSinceInterrupt = false
			st.lastAdmittedCluster = assignedCluster
			// Starting a fresh admission attempt: reset unhealthyNodes / admissionChecks / podSetAssignments
			// to the current event's values so stale fields from QuotaReserved or prior evicted attempts
			// never leak into the new attempt.
			st.unhealthyNodes = unhealthyNodes
			st.admissionChecks = admissionChecks
			st.podSetAssignments = podSetAssignments
			if curAccumPast > st.lastAccumulatedPastSec {
				st.lastAccumulatedPastSec = curAccumPast
			}
			events = append(events, s.buildExecTimeEventLocked(execTimeEventParams{
				now:        now,
				eventType:  ExecutionEventAdmitted,
				wlState:    WorkloadStateAdmitted,
				st:         st,
				admittedAt: admittedAt,
				reason:     conds.admittedCond.Reason,
				message:    s.sanitizeConditionMessage(conds.admittedCond.Message),
			}))
		}
	}

	// 2. Check if Workload execution was interrupted -> record PartialExecution.
	recordedInterruption := false
	if interruptionCategory != "" && wasEverAdmitted && !finishedCleanly && !st.recordedFull && !st.recordedTerminalFailure {
		if interruptTime.IsZero() {
			interruptTime = now
		}
		admittedAt := st.currentAdmittedTime
		observedAdmittedAt := !admittedAt.IsZero()
		gapReAdmitted := false
		if !observedAdmittedAt && conds.isAdmitted && !conds.admittedCond.LastTransitionTime.IsZero() {
			cand := conds.admittedCond.LastTransitionTime.Time.UTC()
			if st.interruptionCount == 0 || !cand.Equal(st.lastAdmittedTime) {
				admittedAt = cand
				observedAdmittedAt = true
				if st.interruptionCount > 0 && !st.lastAdmittedTime.IsZero() && cand.After(st.lastAdmittedTime) {
					gapReAdmitted = true
				}
			}
		}
		if !observedAdmittedAt && st.interruptionCount > 0 && !prevEvictionStillActive {
			// Standard Kueue revocation clears Admitted=False; detect a watch-gap attempt #2+
			// only once attempt #1's prior eviction is no longer active AND either we already
			// observed attempt #1 lose admission or a strictly newer eviction/preemption fired.
			// Never misclassify attempt #1's delayed graceful revocation (Admitted=False after
			// Evicted=True) or subsequent deletion while queued as a phantom attempt #2.
			revBaseline := st.lastInterruptTime
			if st.lastRevocationTime.After(revBaseline) {
				revBaseline = st.lastRevocationTime
			}
			admitTransitionAfterPrev := conds.admittedCond != nil &&
				!conds.admittedCond.LastTransitionTime.IsZero() &&
				!revBaseline.IsZero() &&
				conds.admittedCond.LastTransitionTime.Time.After(revBaseline)
			newEvictionOrPreemption := !finishedOverrideApplied &&
				!interruptTime.IsZero() &&
				!st.lastInterruptTime.IsZero() &&
				interruptTime.After(st.lastInterruptTime)
			if st.sawNotAdmittedSinceInterrupt || newEvictionOrPreemption {
				if admitTransitionAfterPrev || curAccumPast > st.lastAccumulatedPastSec {
					gapReAdmitted = true
					if deltaPast := curAccumPast - st.lastAccumulatedPastSec; deltaPast > 0 {
						admittedAt = interruptTime.Add(-time.Duration(deltaPast) * time.Second)
						observedAdmittedAt = true
					}
				}
			}
		}
		if gapReAdmitted {
			// Watch gap skipped attempt #2's Admitted event before this interruption:
			// reset attempt #1's latched metadata so it does not leak into attempt #2.
			st.unhealthyNodes = unhealthyNodes
			st.admissionChecks = admissionChecks
			st.podSetAssignments = podSetAssignments
			if conds.isAdmitted {
				st.sawNotAdmittedSinceInterrupt = false
			}
		}
		partialKey := interruptTime.Format(time.RFC3339Nano) + "/" + interruptionCategory + "/" + interruptReason
		if st.interruptionCount > 0 && !observedAdmittedAt && !gapReAdmitted && (finishedOverrideApplied || prevEvictionStillActive) {
			if finishedOverrideApplied {
				// Workload was already evicted/interrupted and reached terminal Finished=True without
				// ever being re-admitted; latch terminal failure without emitting a phantom 0s duplicate.
				st.recordedTerminalFailure = true
				st.currentlyAdmitted = false
				st.currentAdmittedTime = time.Time{}
			} else {
				// Same eviction stayed active while queued or terminating (e.g., Evicted=True
				// Reason changed while keeping Status=True and the same LastTransitionTime);
				// record the key without emitting a phantom 0s PartialExecution or incrementing
				// st.interruptionCount.
				st.recordedPartialKeys[partialKey] = true
			}
		} else {
			hasNewAccumulatedPast := hasAccumulatedPast
			if st.interruptionCount > 0 {
				hasNewAccumulatedPast = curAccumPast > st.lastAccumulatedPastSec
			}
			canMeasureInterruption := observedAdmittedAt || hasNewAccumulatedPast || (conds.isFinished && st.interruptionCount == 0) || gapReAdmitted
			if !st.recordedPartialKeys[partialKey] {
				st.recordedPartialKeys[partialKey] = true
				recordedInterruption = true
				if canMeasureInterruption {
					st.interruptionCount++
					st.lastInterruptTime = interruptTime
					if isPreempted {
						st.preemptionCount++
					}
					if finishedOverrideApplied {
						st.recordedTerminalFailure = true
					}
					if observedAdmittedAt && st.currentAdmittedTime.IsZero() {
						st.lastAdmittedTime = admittedAt
					}
					if !observedAdmittedAt {
						if st.interruptionCount == 1 {
							if hasAccumulatedPast {
								admittedAt = interruptTime.Add(-time.Duration(curAccumPast) * time.Second)
							} else if conds.admittedCond != nil && conds.admittedCond.Status == metav1.ConditionTrue && !conds.admittedCond.LastTransitionTime.IsZero() && !conds.admittedCond.LastTransitionTime.Time.After(interruptTime) {
								admittedAt = conds.admittedCond.LastTransitionTime.Time.UTC()
							} else if conds.isFinished && !wl.CreationTimestamp.IsZero() && !wl.CreationTimestamp.Time.After(interruptTime) {
								admittedAt = wl.CreationTimestamp.Time.UTC()
							} else {
								admittedAt = interruptTime
							}
						} else {
							admittedAt = interruptTime
						}
					}

					durSec := interruptTime.Sub(admittedAt).Seconds()
					if durSec < 0 {
						durSec = 0
					}
					if durSec == 0 && !observedAdmittedAt && st.interruptionCount == 1 && hasAccumulatedPast {
						durSec = float64(curAccumPast)
					}
					durStr := time.Duration(durSec * float64(time.Second)).Round(time.Millisecond).String()
					endMetaTime := metav1.NewTime(interruptTime)

					st.currentlyAdmitted = conds.isAdmitted
					st.currentAdmittedTime = time.Time{}
					if conds.isAdmitted {
						st.sawNotAdmittedSinceInterrupt = false
					}
					if curAccumPast > st.lastAccumulatedPastSec {
						st.lastAccumulatedPastSec = curAccumPast
					}

					events = append(events, s.buildExecTimeEventLocked(execTimeEventParams{
						now:             now,
						eventType:       ExecutionEventPartial,
						wlState:         WorkloadStateNotAdmitted,
						execType:        "Partial",
						st:              st,
						admittedAt:      admittedAt,
						endTime:         &endMetaTime,
						durSec:          &durSec,
						durStr:          durStr,
						preempted:       isPreempted,
						interruptReason: interruptionCategory,
						reason:          interruptReason,
						message:         s.sanitizeConditionMessage(interruptMsg),
					}))
				} else {
					st.currentlyAdmitted = conds.isAdmitted
					st.currentAdmittedTime = time.Time{}
					if conds.isAdmitted {
						st.sawNotAdmittedSinceInterrupt = false
					}
				}
			}
		}
	}

	// 3. Check if Workload Finished cleanly -> record FullExecution.
	if conds.isFinished && finishedCleanly && !st.recordedFull {
		finishedAt := conds.finishedCond.LastTransitionTime.Time.UTC()
		if finishedAt.IsZero() {
			finishedAt = now
		}
		admittedAt := st.currentAdmittedTime
		gapNewAttempt := false
		if admittedAt.IsZero() && conds.admittedCond != nil && conds.admittedCond.Status == metav1.ConditionTrue && !conds.admittedCond.LastTransitionTime.IsZero() {
			cand := conds.admittedCond.LastTransitionTime.Time.UTC()
			if st.lastAdmittedTime.IsZero() || cand.After(st.lastAdmittedTime) {
				admittedAt = cand
				if !st.lastAdmittedTime.IsZero() && cand.After(st.lastAdmittedTime) {
					gapNewAttempt = true
				}
			}
		}
		if admittedAt.IsZero() && st.interruptionCount > 0 && !prevEvictionStillActive {
			// Distinguish completion winning a preemption race on the SAME attempt #1
			// (Admitted stayed True with unchanged LastTransitionTime == st.lastAdmittedTime
			// and !st.sawNotAdmittedSinceInterrupt) from a watch-gap attempt #2+ where
			// attempt #1 actually lost admission or Admitted/AccumulatedPastExecutionTimeSeconds advanced.
			revBaseline := st.lastInterruptTime
			if st.lastRevocationTime.After(revBaseline) {
				revBaseline = st.lastRevocationTime
			}
			admitAfterPrev := conds.admittedCond != nil &&
				!conds.admittedCond.LastTransitionTime.IsZero() &&
				!revBaseline.IsZero() &&
				conds.admittedCond.LastTransitionTime.Time.After(revBaseline)
			sameAttemptPreemptRace := conds.isAdmitted &&
				!st.sawNotAdmittedSinceInterrupt &&
				st.currentlyAdmitted &&
				!admitAfterPrev &&
				curAccumPast <= st.lastAccumulatedPastSec
			if !sameAttemptPreemptRace && (admitAfterPrev || curAccumPast > st.lastAccumulatedPastSec || (!conds.isAdmitted && conds.admittedCond == nil && !revBaseline.IsZero() && finishedAt.After(revBaseline))) {
				gapNewAttempt = true
				if deltaPast := curAccumPast - st.lastAccumulatedPastSec; deltaPast > 0 {
					admittedAt = finishedAt.Add(-time.Duration(deltaPast) * time.Second)
				} else {
					admittedAt = finishedAt
				}
			}
		}
		if gapNewAttempt {
			// Watch gap jumped from an earlier evicted attempt directly to a newer
			// re-admitted & finished attempt: clear attempt #1's latched metadata.
			st.unhealthyNodes = unhealthyNodes
			st.admissionChecks = admissionChecks
			st.podSetAssignments = podSetAssignments
		}
		if admittedAt.IsZero() {
			admittedAt = st.lastAdmittedTime
		}
		if admittedAt.IsZero() {
			if conds.admittedCond != nil && !conds.admittedCond.LastTransitionTime.IsZero() {
				admittedAt = conds.admittedCond.LastTransitionTime.Time.UTC()
			} else if !wl.CreationTimestamp.IsZero() {
				admittedAt = wl.CreationTimestamp.Time.UTC()
			} else {
				admittedAt = finishedAt
			}
		}
		if st.lastRecordedAdmittedTime.IsZero() || (gapNewAttempt && admittedAt.After(st.lastRecordedAdmittedTime)) {
			st.lastAdmittedTime = admittedAt
			st.lastRecordedAdmittedTime = admittedAt
			st.lastRecordedAdmittedInterruptCount = st.interruptionCount
			events = append(events, s.buildExecTimeEventLocked(execTimeEventParams{
				now:        now,
				eventType:  ExecutionEventAdmitted,
				wlState:    WorkloadStateAdmitted,
				st:         st,
				admittedAt: admittedAt,
				reason:     "Admitted",
			}))
		}
		if curAccumPast > st.lastAccumulatedPastSec {
			st.lastAccumulatedPastSec = curAccumPast
		}

		durSec := finishedAt.Sub(admittedAt).Seconds()
		if durSec < 0 {
			durSec = 0
		}
		durStr := time.Duration(durSec * float64(time.Second)).Round(time.Millisecond).String()
		endMetaTime := metav1.NewTime(finishedAt)

		st.recordedFull = true
		st.currentlyAdmitted = conds.isAdmitted

		events = append(events, s.buildExecTimeEventLocked(execTimeEventParams{
			now:        now,
			eventType:  ExecutionEventFull,
			wlState:    WorkloadStateAdmitted,
			execType:   "Full",
			st:         st,
			admittedAt: admittedAt,
			endTime:    &endMetaTime,
			durSec:     &durSec,
			durStr:     durStr,
			reason:     conds.finishedCond.Reason,
			message:    s.sanitizeConditionMessage(conds.finishedCond.Message),
		}))
	}

	if !conds.isAdmitted && !st.recordedFull {
		st.currentlyAdmitted = false
		st.currentAdmittedTime = time.Time{}
		if st.interruptionCount > 0 {
			st.sawNotAdmittedSinceInterrupt = true
			if curAccumPast > st.lastAccumulatedPastSec {
				st.lastAccumulatedPastSec = curAccumPast
			}
			if conds.admittedCond != nil && !conds.admittedCond.LastTransitionTime.IsZero() {
				revTime := conds.admittedCond.LastTransitionTime.Time.UTC()
				if revTime.After(st.lastRevocationTime) {
					st.lastRevocationTime = revTime
				}
			}
		}
	}

	// Clear stale assignedClusterName after eviction is recorded and Kueue has cleared
	// Status.ClusterName (covering both immediate eviction and graceful eviction where
	// ClusterName clears in a follow-up event after Evicted=True).
	clearedAssignedCluster := false
	if assignedCluster == "" && !st.recordedFull && (recordedInterruption || evictionActive || !conds.isAdmitted) {
		if st.assignedClusterName != "" {
			st.assignedClusterName = ""
			clearedAssignedCluster = true
		}
		if len(nominatedClusters) == 0 {
			// Kueue withdrew NominatedClusterNames: drop the stale copy kept from an earlier event.
			st.nominatedClusterNames = nil
		}
	}

	if ownerKey != "" {
		mkOwner := s.ownerMultiKueue[ownerKey]
		mkOwner.workloadName = st.rawWorkloadName
		if assignedCluster != "" {
			mkOwner.assignedClusterName = assignedCluster
			mkOwner.assignedClusterCleared = false
		} else if clearedAssignedCluster || (assignedCluster == "" && !conds.isAdmitted && !st.recordedFull && (len(nominatedClusters) > 0 || mkOwner.assignedClusterName != "")) {
			mkOwner.assignedClusterName = ""
			mkOwner.assignedClusterCleared = true
		} else if st.assignedClusterName != "" {
			mkOwner.assignedClusterName = st.assignedClusterName
			mkOwner.assignedClusterCleared = false
		}
		if len(nominatedClusters) > 0 {
			mkOwner.nominatedClusterNames = slices.Clone(nominatedClusters)
		} else if mkOwner.assignedClusterCleared {
			mkOwner.nominatedClusterNames = nil
		} else if len(st.nominatedClusterNames) > 0 {
			mkOwner.nominatedClusterNames = slices.Clone(st.nominatedClusterNames)
		}
		if st.multiKueueOrigin != "" {
			mkOwner.multiKueueOrigin = st.multiKueueOrigin
		}
		if st.rawMultiKueueOriginUID != "" {
			mkOwner.multiKueueOriginUID = st.rawMultiKueueOriginUID
		}
		if st.rawPrebuiltWorkloadName != "" {
			mkOwner.prebuiltWorkloadName = st.rawPrebuiltWorkloadName
		}
		s.ownerMultiKueue[ownerKey] = mkOwner

		// Emit proactive workflow Update for LWS / MultiKueue standalone Pod / PodGroup
		// whose parent object skips status sync on management clusters.
		wfUpdates = s.emitSyntheticWorkflowUpdatesLocked(ownerKey, rawOwnerKind, rawOwnerName, wl.Namespace, now)
	}

	if len(events) > 0 {
		execSeq = s.allocExecTimeSeqLocked()
		hasExecSeq = true
	}
	if len(wfUpdates) > 0 {
		wfSeq = s.allocWorkflowSeqLocked()
		hasWfSeq = true
	}
	s.mu.Unlock()

	if hasExecSeq {
		s.commitExecTimeEvents(execSeq, "Workload execution event", events)
	}
	if hasWfSeq {
		s.commitWorkflowEvents(wfSeq, "synthetic workflow Update event", wfUpdates)
	}
}
