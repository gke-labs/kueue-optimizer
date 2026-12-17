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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

func (s *Scraper) resolvePodWorkloadLinkageLocked(pod *corev1.Pod) PodWorkloadLinkage {
	if pod == nil {
		return PodWorkloadLinkage{}
	}
	ns := pod.Namespace
	var rawWorkloadName, ownerKind, rawOwnerName, podSetName string

	// 1. Direct Kueue Workload annotations/labels on the Pod.
	// Since Kueue v0.18, pod-group-name is read from annotations before labels.
	podGroupName := ExtractPodGroupName(pod)
	if pod.Annotations != nil {
		if wl := pod.Annotations[KueueWorkloadAnnot]; wl != "" {
			rawWorkloadName = wl
		} else if wl := pod.Annotations[KueueWorkloadSliceNameAnnot]; wl != "" {
			rawWorkloadName = wl
		}
		if rh := pod.Annotations[KueueRoleHashAnnotation]; rh != "" {
			podSetName = rh
		}
	}
	if rawWorkloadName == "" {
		if wl := ExtractPrebuiltWorkloadName(pod); wl != "" {
			rawWorkloadName = wl
		}
	}
	if rawWorkloadName == "" && podGroupName != "" {
		rawWorkloadName = podGroupName
	}

	// 2. Resolve top-level workflow owner via Pod labels and OwnerReferences.
	if pod.Labels != nil {
		if jsName := pod.Labels["jobset.sigs.k8s.io/jobset-name"]; jsName != "" {
			ownerKind = "JobSet"
			rawOwnerName = jsName
		} else if lwsName := pod.Labels["leaderworkerset.sigs.k8s.io/name"]; lwsName != "" {
			ownerKind = "LeaderWorkerSet"
			rawOwnerName = lwsName
		} else if rcName := pod.Labels["ray.io/cluster"]; rcName != "" {
			if rjName, ok := s.rayClusterToRayJob[ns+"/"+rcName]; ok && rjName != "" {
				ownerKind = "RayJob"
				rawOwnerName = rjName
			} else {
				ownerKind = "RayCluster"
				rawOwnerName = rcName
			}
		} else {
			jobName := pod.Labels["batch.kubernetes.io/job-name"]
			if jobName == "" {
				jobName = pod.Labels["job-name"]
			}
			if jobName != "" {
				if jsName, ok := s.jobToJobSet[ns+"/"+jobName]; ok && jsName != "" {
					ownerKind = "JobSet"
					rawOwnerName = jsName
				} else {
					ownerKind = "Job"
					rawOwnerName = jobName
				}
			}
		}
		if podSetName == "" {
			if rj := pod.Labels["jobset.sigs.k8s.io/replicatedjob-name"]; rj != "" {
				podSetName = rj
			} else if rg := pod.Labels["ray.io/group"]; rg != "" {
				podSetName = rg
			} else if rgType := pod.Labels["ray.io/node-type"]; rgType == "head" {
				podSetName = "head"
			}
		}
	}

	if ownerKind == "" {
		for _, ref := range pod.OwnerReferences {
			switch ref.Kind {
			case "JobSet":
				ownerKind = "JobSet"
				rawOwnerName = ref.Name
			case "Job":
				if jsName, ok := s.jobToJobSet[ns+"/"+ref.Name]; ok && jsName != "" {
					ownerKind = "JobSet"
					rawOwnerName = jsName
				} else {
					ownerKind = "Job"
					rawOwnerName = ref.Name
				}
			case "LeaderWorkerSet":
				ownerKind = "LeaderWorkerSet"
				rawOwnerName = ref.Name
			case "StatefulSet":
				ownerKind = "StatefulSet"
				rawOwnerName = ref.Name
			case "RayJob":
				ownerKind = "RayJob"
				rawOwnerName = ref.Name
			case "RayCluster":
				if rjName, ok := s.rayClusterToRayJob[ns+"/"+ref.Name]; ok && rjName != "" {
					ownerKind = "RayJob"
					rawOwnerName = rjName
				} else {
					ownerKind = "RayCluster"
					rawOwnerName = ref.Name
				}
			case "ReplicaSet":
				if depName, ok := s.replicaSetToDeployment[ns+"/"+ref.Name]; ok && depName != "" {
					ownerKind = "Deployment"
					rawOwnerName = depName
				} else if pod.Labels != nil {
					if pth := pod.Labels["pod-template-hash"]; pth != "" && strings.HasSuffix(ref.Name, "-"+pth) {
						candDep := strings.TrimSuffix(ref.Name, "-"+pth)
						wfKey := "Deployment/" + ns + "/" + candDep
						if _, tracked := s.workflowStates[wfKey]; tracked || s.deploymentWlStates[wfKey] != nil {
							s.setReplicaSetDeploymentLocked(ns+"/"+ref.Name, ns, ref.Name, candDep, s.activeDeploymentUID[wfKey])
							s.podToDeployment[ns+"/"+pod.Name] = candDep
							ownerKind = "Deployment"
							rawOwnerName = candDep
						}
					}
				}
			case "Deployment":
				if _, tracked := s.workflowStates["Deployment/"+ns+"/"+ref.Name]; tracked {
					ownerKind = "Deployment"
					rawOwnerName = ref.Name
				}
			}
			if ownerKind != "" {
				break
			}
		}
	}

	if ownerKind == "" {
		if depName, ok := s.podToDeployment[ns+"/"+pod.Name]; ok && depName != "" {
			ownerKind = "Deployment"
			rawOwnerName = depName
		}
	}

	if ownerKind == "" && s.isTrackedStandalonePodLocked(pod) {
		if podGroupName != "" {
			ownerKind = "PodGroup"
			rawOwnerName = podGroupName
		} else {
			ownerKind = "Pod"
			rawOwnerName = pod.Name
		}
	}

	// 3. Cross-link between owner and Kueue Workload maps.
	if rawWorkloadName == "" {
		if wl, ok := s.ownerToWorkload["Pod/"+ns+"/"+pod.Name]; ok {
			rawWorkloadName = wl
		}
	}
	if rawWorkloadName == "" && podGroupName != "" {
		if wl, ok := s.ownerToWorkload["PodGroup/"+ns+"/"+podGroupName]; ok {
			rawWorkloadName = wl
		}
	}
	if rawWorkloadName == "" && ownerKind != "" && rawOwnerName != "" {
		if wl, ok := s.ownerToWorkload[ownerKind+"/"+ns+"/"+rawOwnerName]; ok {
			rawWorkloadName = wl
		}
	}
	if rawWorkloadName != "" && (ownerKind == "" || rawOwnerName == "") {
		if ow, ok := s.workloadToOwner[ns+"/"+rawWorkloadName]; ok {
			ownerKind = ow.kind
			rawOwnerName = ow.name
		} else if ow, ok := s.prebuiltWorkloadToOwner[ns+"/"+rawWorkloadName]; ok {
			ownerKind = ow.kind
			rawOwnerName = ow.name
		}
	}

	// Only attach linkage if this Pod actually belongs to a Kueue-managed workflow or Workload.
	if rawWorkloadName == "" && ownerKind != "" && rawOwnerName != "" {
		wfKey := ownerKind + "/" + ns + "/" + rawOwnerName
		_, hasOwnerWl := s.ownerStates[wfKey]
		_, hasDepWl := s.deploymentWlStates[wfKey]
		_, hasLWSWl := s.lwsWlStates[wfKey]
		var hasQueue bool
		if wfSt, ok := s.workflowStates[wfKey]; ok && wfSt.localQueueName != "" {
			hasQueue = true
		}
		if !hasOwnerWl && !hasDepWl && !hasLWSWl && !hasQueue && !IsKueueManagedPod(pod) {
			ownerKind = ""
			rawOwnerName = ""
			podSetName = ""
		}
	}

	if rawWorkloadName == "" && ownerKind == "" {
		return PodWorkloadLinkage{}
	}

	if podSetName == "" && rawWorkloadName != "" {
		if psNames := s.workloadPodSets[ns+"/"+rawWorkloadName]; len(psNames) == 1 {
			podSetName = psNames[0]
		}
	}
	isTAS := IsTASPod(pod) || (rawWorkloadName != "" && s.workloadIsTAS[ns+"/"+rawWorkloadName])
	mkOrigin := ExtractMultiKueueOrigin(pod)
	if mkOrigin == "" && rawWorkloadName != "" {
		mkOrigin = s.workloadOrigin[ns+"/"+rawWorkloadName]
	}
	if mkOrigin == "" && ownerKind != "" && rawOwnerName != "" {
		mkOrigin = s.ownerMultiKueue[ownerKind+"/"+ns+"/"+rawOwnerName].multiKueueOrigin
	}
	if mkOrigin == "" && podGroupName != "" {
		mkOrigin = s.ownerMultiKueue["PodGroup/"+ns+"/"+podGroupName].multiKueueOrigin
	}

	return PodWorkloadLinkage{
		RawWorkloadName:  rawWorkloadName,
		OwnerKind:        ownerKind,
		RawOwnerName:     rawOwnerName,
		PodSetName:       podSetName,
		IsTAS:            isTAS,
		MultiKueueOrigin: mkOrigin,
	}
}

func (s *Scraper) isTrackedStandalonePodLocked(pod *corev1.Pod) bool {
	if pod == nil || hasParentWorkflowOwner(pod) {
		return false
	}
	if IsKueueManagedPod(pod) {
		return true
	}
	wfKey := "Pod/" + pod.Namespace + "/" + pod.Name
	if _, tracked := s.workflowStates[wfKey]; tracked {
		return true
	}
	if _, hasWl := s.ownerToWorkload[wfKey]; hasWl {
		return true
	}
	if _, hasSt := s.ownerStates[wfKey]; hasSt {
		return true
	}
	if len(pod.OwnerReferences) == 0 && s.isNamespaceManagedWithoutQueueLocked(pod.Namespace) {
		return true
	}
	return false
}

func (s *Scraper) clearSimpleWorkflowIncarnationLocked(wfKey string, prevSt *trackedWorkflowState) {
	if prevSt == nil {
		return
	}
	delete(s.ownerStates, wfKey)
	delete(s.ownerToWorkload, wfKey)
	delete(s.ownerMultiKueue, wfKey)
	delete(s.ownerDurationHints, wfKey)
	delete(s.ownerUIDs, wfKey)
	if prevSt.linkMeta.prebuiltWorkloadName != "" {
		delete(s.prebuiltWorkloadToOwner, prevSt.namespace+"/"+prevSt.linkMeta.prebuiltWorkloadName)
	}
}

func (s *Scraper) handleStandalonePodWorkflowEventAt(eventType watch.EventType, pod *corev1.Pod, now time.Time, isInitialSync bool) {
	if pod == nil || hasParentWorkflowOwner(pod) || !s.namespaceInScope(pod.Namespace) {
		return
	}
	var hasAdmissionGate, hasTopologyGate bool
	for _, g := range pod.Spec.SchedulingGates {
		if g.Name == KueueAdmissionGateName {
			hasAdmissionGate = true
		} else if g.Name == KueueTopologyGateName {
			hasTopologyGate = true
		}
	}
	podGroupName := ExtractPodGroupName(pod)
	wfKey := "Pod/" + pod.Namespace + "/" + pod.Name
	rawUID := string(pod.UID)
	isTermOrDel := eventType == watch.Deleted || IsTerminalPod(pod) || (pod.DeletionTimestamp != nil && !pod.DeletionTimestamp.IsZero())

	// Pre-check eligibility under lock before expensive sanitization so non-Kueue pods do zero work.
	s.mu.Lock()
	existingWf, alreadyTracked := s.workflowStates[wfKey]
	if isInitialSync && !alreadyTracked && IsTerminalPod(pod) {
		s.mu.Unlock()
		return
	}
	if isTermOrDel && alreadyTracked && rawUID != "" && existingWf.rawUID != "" && rawUID != existingWf.rawUID {
		// A delayed Deleted, terminal, or deleting event of an older Pod incarnation must not overwrite or
		// delete the live replacement that is tracked under the same name.
		s.mu.Unlock()
		return
	}
	if !s.isTrackedStandalonePodLocked(pod) {
		s.mu.Unlock()
		return
	}
	needSanitize := eventType != watch.Deleted || alreadyTracked
	s.mu.Unlock()

	var (
		payload     any
		displayName string
		digest      string
	)
	if needSanitize {
		payload = SanitizeStandaloneKueuePod(pod, s.cfg.PauseImage, s.hasher)
		if err := SanitizeError(s.hasher); err != nil {
			s.recordIOError(err)
			return
		}
		displayName = s.hasher.HashNameForKind("Pod", pod.Name)
		digest = canonicalDigest(payload)
	}

	var (
		evs    []WorkflowEvent
		seq    uint64
		hasSeq bool
	)
	// Perform all state reads/updates and workflowStates insertion in a single atomic lock hold
	// so concurrent Workload admission/MultiKueue assignment updates can never be missed between locks.
	s.mu.Lock()
	existingWf, alreadyTracked = s.workflowStates[wfKey]
	if isInitialSync && !alreadyTracked && IsTerminalPod(pod) {
		s.mu.Unlock()
		return
	}
	if isTermOrDel && alreadyTracked && rawUID != "" && existingWf.rawUID != "" && rawUID != existingWf.rawUID {
		s.mu.Unlock()
		return
	}
	if !s.isTrackedStandalonePodLocked(pod) {
		s.mu.Unlock()
		return
	}
	if eventType != watch.Deleted && alreadyTracked && rawUID != "" && existingWf.rawUID != "" && rawUID != existingWf.rawUID {
		s.clearSimpleWorkflowIncarnationLocked(wfKey, existingWf)
	}
	var linkMeta workflowLinkMeta
	if podGroupName != "" {
		pgKey := "PodGroup/" + pod.Namespace + "/" + podGroupName
		regEventType := eventType
		if eventType == watch.Deleted {
			delete(s.ownerUIDs, wfKey)
			remaining := s.removePodGroupMemberLocked(pod.Namespace, podGroupName, pod.Name)
			if remaining > 0 {
				// Other member Pods of this PodGroup are still active; preserve PodGroup metadata.
				regEventType = watch.Modified
			}
		} else {
			s.addPodGroupMemberLocked(pod.Namespace, podGroupName, pod.Name)
			if pod.UID != "" {
				s.ownerUIDs[wfKey] = rawUID
			}
		}
		linkMeta = s.registerWorkflowMultiKueueLocked("PodGroup", podGroupName, pod.Namespace, "v1", regEventType, &pod.ObjectMeta, "")
		pgMeta := s.ownerMultiKueue[pgKey]
		if linkMeta.workloadName == "" {
			if pgWl := s.ownerToWorkload[pgKey]; pgWl != "" {
				linkMeta.workloadName = pgWl
			} else if pgMeta.workloadName != "" {
				linkMeta.workloadName = pgMeta.workloadName
			}
		}
		linkMeta = mergeWorkflowLinkMeta(linkMeta, pgMeta)
	} else {
		linkMeta = s.registerWorkflowMultiKueueLocked("Pod", pod.Name, pod.Namespace, "v1", eventType, &pod.ObjectMeta, "")
	}
	wlState := s.determinePodWorkloadStateLocked(pod.Namespace, pod.Name, podGroupName, hasAdmissionGate, hasTopologyGate)
	if payload != nil || alreadyTracked {
		if displayName == "" {
			displayName = s.hasher.HashNameForKind("Pod", pod.Name)
		}
		evs = s.recordWorkflowEventWithParamsLocked(workflowRecordParams{
			watchType:      eventType,
			kind:           "Pod",
			rawName:        pod.Name,
			displayName:    displayName,
			namespace:      pod.Namespace,
			rawUID:         rawUID,
			podGroupName:   podGroupName,
			creationTime:   pod.CreationTimestamp,
			localQueueName: ExtractLocalQueueName(pod),
			workloadState:  wlState,
			payload:        payload,
			digest:         digest,
			linkMeta:       linkMeta,
			now:            now,
		})
		if len(evs) > 0 {
			seq = s.allocWorkflowSeqLocked()
			hasSeq = true
		}
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitWorkflowEvents(seq, "Pod workflow event", evs)
	}
}

func (s *Scraper) handlePodWatchEvent(eventType watch.EventType, pod *corev1.Pod) {
	s.handlePodWatchEventAt(eventType, pod, time.Now().UTC(), false)
}

func (s *Scraper) handlePodWatchEventAt(eventType watch.EventType, pod *corev1.Pod, now time.Time, isInitialSync bool) {
	if pod == nil {
		return
	}
	if !s.namespaceInScope(pod.Namespace) {
		s.observeUnmanagedPod(eventType, pod)
		return
	}

	// 1. Standalone Kueue-managed Pod workflow tracking (workflows.json).
	s.handleStandalonePodWorkflowEventAt(eventType, pod, now, isInitialSync)

	// 2. Track scheduled/running Pod lifecycle and completion/deletion time for infra.json.
	key := pod.Namespace + "/" + pod.Name
	podUID := string(pod.UID)
	podRV := parseResourceVersion(pod.ResourceVersion)
	isScheduled := IsScheduledAndRunningPod(pod)
	isTermOrDeleting := IsTerminalPod(pod) || (pod.DeletionTimestamp != nil && !pod.DeletionTimestamp.IsZero())

	if eventType != watch.Deleted && isScheduled {
		s.ensurePodDeploymentOwnership(s.baseCtx(), pod)
	}

	// Compute Pod resource requests & scheduling time OUTSIDE s.mu.
	var pm precomputedPodMetrics
	if isScheduled || isTermOrDeleting || eventType == watch.Deleted {
		pm = precomputedPodMetrics{
			reqs:      ComputePodResourceRequest(pod),
			schedTime: ExtractPodSchedulingTime(pod),
		}
	}

	var (
		infraEvents []InfraEvent
		seq         uint64
		hasSeq      bool
	)

	s.mu.Lock()
	_, wasUnmanaged := s.unmanagedPods[key]
	if wasUnmanaged {
		delete(s.unmanagedPods, key)
		// Flush the affected node aggregate atomically BEFORE emitting any promoted per-pod event
		// so infra.json never double-counts capacity across unmanaged-pods-<node> and the Pod.
		infraEvents = append(infraEvents, s.collectUnmanagedNodeUsageEventsLocked(now)...)
	}
	if eventType != watch.Deleted {
		s.indexPodDeploymentOwnershipLocked(pod)
	}
	switch eventType {
	case watch.Added, watch.Modified:
		if isScheduled {
			skipDeletedUID := false
			if tomb, wasDeleted := s.deletedPods[key]; wasDeleted {
				if tomb.uid != "" && podUID == tomb.uid {
					skipDeletedUID = true
				} else {
					delete(s.deletedPods, key)
				}
			}
			if !skipDeletedUID {
				if isInitialSync {
					st, ok := s.podStates[key]
					if ok && !st.deleted && st.emittedNew && st.uid != "" && podUID != "" && podUID != st.uid {
						delPayload := st.lastPayload
						t := metav1.NewTime(now.UTC())
						delPayload.DeletionTime = &t
						infraEvents = append(infraEvents, s.newInfraEvent(now, EventDeleted, delPayload))
						s.cleanupPodOwnershipLocked(key)
						s.indexPodDeploymentOwnershipLocked(pod)
						st = &trackedPodState{
							uid:             podUID,
							firstNoticeTime: now,
						}
						s.podStates[key] = st
					} else if !ok || (st.deleted && (st.uid == "" || podUID != st.uid)) {
						st = &trackedPodState{
							uid:             podUID,
							firstNoticeTime: now,
						}
						s.podStates[key] = st
					}
					if !st.deleted {
						if podUID != "" {
							st.uid = podUID
						}
						st.lastEventTime = now
						if podRV > st.lastRV {
							st.lastRV = podRV
						}
						prev := st.lastPayload
						linkage := s.resolvePodWorkloadLinkageLocked(pod)
						st.lastPayload = buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, nil, linkage, s.hasher)
						if prev.SchedulingTime != nil {
							st.lastPayload.SchedulingTime = prev.SchedulingTime
						}
						mergePreservedPodLinkage(&st.lastPayload, prev)
					}
				} else {
					if st, ok := s.podStates[key]; ok && !st.deleted && st.emittedNew && st.uid != "" && podUID != "" && podUID != st.uid {
						delPayload := st.lastPayload
						t := metav1.NewTime(now.UTC())
						delPayload.DeletionTime = &t
						infraEvents = append(infraEvents, s.newInfraEvent(now, EventDeleted, delPayload))
						delete(s.podStates, key)
						s.cleanupPodOwnershipLocked(key)
						s.indexPodDeploymentOwnershipLocked(pod)
					}
					if ev := s.observeScheduledRunningPodLocked(pod, pm, now); ev != nil {
						infraEvents = append(infraEvents, *ev)
					}
				}
			}
		} else if isTermOrDeleting {
			st, ok := s.podStates[key]
			if ok && podUID != "" && st.uid != "" && st.uid != podUID {
				if len(infraEvents) > 0 {
					seq = s.allocInfraSeqLocked()
					hasSeq = true
				}
				s.mu.Unlock()
				if hasSeq {
					s.commitInfraEvents(seq, "Pod watch event", infraEvents)
				}
				return
			}
			if ok && !st.deleted && (st.emittedNew || st.lastPayload.Placement != "") {
				endTime := ExtractPodEndTime(pod, now)
				if endTime.Before(st.firstNoticeTime) {
					endTime = st.firstNoticeTime
				}
				linkage := s.resolvePodWorkloadLinkageLocked(pod)
				if !st.emittedNew {
					newPayload := st.lastPayload
					if newPayload.Name == "" {
						newPayload = buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, nil, linkage, s.hasher)
					}
					st.emittedNew = true
					st.lastPayload = newPayload
					infraEvents = append(infraEvents, s.newInfraEvent(st.firstNoticeTime, EventNew, newPayload))
				}
				delPayload := buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, &endTime, linkage, s.hasher)
				if delPayload.Placement == "" && st.lastPayload.Placement != "" {
					delPayload.Placement = st.lastPayload.Placement
				}
				if delPayload.SchedulingTime == nil && st.lastPayload.SchedulingTime != nil {
					delPayload.SchedulingTime = st.lastPayload.SchedulingTime
				}
				mergePreservedPodLinkage(&delPayload, st.lastPayload)
				if podUID != "" {
					st.uid = podUID
				}
				st.deleted = true
				st.deletedAt = now
				st.lastEventTime = now
				if podRV > st.lastRV {
					st.lastRV = podRV
				}
				st.lastPayload = ScrapedPodPayload{}
				s.cleanupPodOwnershipLocked(key)
				infraEvents = append(infraEvents, s.newInfraEvent(now, EventDeleted, delPayload))
			}
		}
	case watch.Deleted:
		st, ok := s.podStates[key]
		if st != nil && st.uid != "" && podUID != "" && podUID != st.uid {
			// A delayed watch.Deleted for an older Pod incarnation must never clobber a newer
			// active same-name Pod (or an already-newer terminal incarnation) or overwrite
			// s.deletedPods[key].
			if !st.deleted || (podRV > 0 && st.lastRV > 0 && podRV < st.lastRV) {
				delete(s.deletedPodUIDs, podUID)
				break
			}
		}
		alreadyDeleted := false
		if podUID != "" {
			if _, seen := s.deletedPodUIDs[podUID]; seen {
				alreadyDeleted = true
				delete(s.deletedPodUIDs, podUID)
			}
		} else if _, seen := s.deletedPodUIDs[key]; seen {
			alreadyDeleted = true
			delete(s.deletedPodUIDs, key)
		}
		if !alreadyDeleted && !ok {
			if tomb, wasDeleted := s.deletedPods[key]; wasDeleted && tomb.uid != "" && podUID == tomb.uid {
				alreadyDeleted = true
			}
		}
		if !ok && !alreadyDeleted && !wasUnmanaged && pod.Spec.NodeName != "" && !IsTerminalPod(pod) {
			st = &trackedPodState{
				uid:             podUID,
				firstNoticeTime: now,
			}
			s.podStates[key] = st
		}
		effectiveUID := podUID
		effectiveRV := podRV
		if st != nil {
			if effectiveUID == "" {
				effectiveUID = st.uid
			}
			if st.lastRV > effectiveRV {
				effectiveRV = st.lastRV
			}
		}
		if st != nil && !st.deleted && (st.emittedNew || pod.Spec.NodeName != "" || st.lastPayload.Placement != "") {
			delTime := ExtractPodEndTime(pod, now)
			if delTime.Before(st.firstNoticeTime) {
				delTime = st.firstNoticeTime
			}
			linkage := s.resolvePodWorkloadLinkageLocked(pod)
			if !st.emittedNew {
				newPayload := st.lastPayload
				if newPayload.Name == "" {
					newPayload = buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, nil, linkage, s.hasher)
				}
				st.emittedNew = true
				st.lastPayload = newPayload
				infraEvents = append(infraEvents, s.newInfraEvent(st.firstNoticeTime, EventNew, newPayload))
			}

			delPayload := buildScrapedPodPayloadPrecomputed(pod, pm, st.firstNoticeTime, &delTime, linkage, s.hasher)
			if delPayload.Placement == "" && st.lastPayload.Placement != "" {
				delPayload.Placement = st.lastPayload.Placement
			}
			if delPayload.SchedulingTime == nil && st.lastPayload.SchedulingTime != nil {
				delPayload.SchedulingTime = st.lastPayload.SchedulingTime
			}
			mergePreservedPodLinkage(&delPayload, st.lastPayload)
			st.deleted = true
			infraEvents = append(infraEvents, s.newInfraEvent(now, EventDeleted, delPayload))
		}
		s.deletedPods[key] = podDeletionTombstone{
			uid:       effectiveUID,
			deletedAt: now,
			rv:        effectiveRV,
		}
		delete(s.podStates, key)
		s.cleanupPodOwnershipLocked(key)
		s.maybePruneTombstonesLocked(now, len(s.deletedPods))
	}
	if len(infraEvents) > 0 {
		seq = s.allocInfraSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitInfraEvents(seq, "Pod watch event", infraEvents)
	}
}
