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
	"strings"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
)

func (s *Scraper) determinePodWorkloadStateLocked(namespace, rawName, podGroupName string, hasAdmissionGate, hasTopologyGate bool) WorkloadState {
	if !hasAdmissionGate && !hasTopologyGate {
		return WorkloadStateAdmitted
	}
	lookupKeys := make([]string, 0, 2)
	if podGroupName != "" {
		lookupKeys = append(lookupKeys, "PodGroup/"+namespace+"/"+podGroupName)
	}
	lookupKeys = append(lookupKeys, "Pod/"+namespace+"/"+rawName)

	if !hasAdmissionGate && hasTopologyGate {
		return WorkloadStateAdmissionInProgress
	}
	for _, key := range lookupKeys {
		if st, ok := s.ownerStates[key]; ok {
			if st == WorkloadStateAdmitted {
				// On MultiKueue management clusters, standalone Pods and PodGroups retain the
				// kueue.x-k8s.io/admission gate while executing remotely on an assigned worker.
				if s.ownerMultiKueue[key].assignedClusterName != "" {
					return WorkloadStateAdmitted
				}
				return WorkloadStateAdmissionInProgress
			}
			if st == WorkloadStateAdmissionInProgress {
				return WorkloadStateAdmissionInProgress
			}
		}
	}
	return WorkloadStateNotAdmitted
}

func (s *Scraper) determineSuspendableWorkloadStateLocked(kind, namespace, rawName string, suspended bool, parentJobSetName string) WorkloadState {
	if !suspended {
		return WorkloadStateAdmitted
	}
	if st, ok := s.ownerStates[kind+"/"+namespace+"/"+rawName]; ok && (st == WorkloadStateAdmitted || st == WorkloadStateAdmissionInProgress) {
		return WorkloadStateAdmissionInProgress
	}
	if parentJobSetName != "" {
		if st, ok := s.ownerStates["JobSet/"+namespace+"/"+parentJobSetName]; ok && (st == WorkloadStateAdmitted || st == WorkloadStateAdmissionInProgress) {
			return WorkloadStateAdmissionInProgress
		}
		if jsSt, ok := s.workflowStates["JobSet/"+namespace+"/"+parentJobSetName]; ok && (jsSt.workloadState == WorkloadStateAdmitted || jsSt.workloadState == WorkloadStateAdmissionInProgress) {
			return WorkloadStateAdmissionInProgress
		}
	}
	return WorkloadStateNotAdmitted
}

func (s *Scraper) determineGroupWorkloadStateLocked(kind, namespace, rawName string, readyReplicas, totalReplicas int32) WorkloadState {
	if st, ok := s.ownerStates[kind+"/"+namespace+"/"+rawName]; ok && st != "" {
		return st
	}
	if readyReplicas > 0 {
		return WorkloadStateAdmitted
	}
	if totalReplicas > 0 {
		return WorkloadStateAdmissionInProgress
	}
	return WorkloadStateNotAdmitted
}

// registerWorkflowMultiKueueLocked indexes raw MultiKueue metadata and returns RAW workflowLinkMeta.
func (s *Scraper) registerWorkflowMultiKueueLocked(
	kind string,
	rawName string,
	namespace string,
	apiVersion string,
	eventType watch.EventType,
	meta metav1.Object,
	managedBy string,
) workflowLinkMeta {
	wfKey := kind + "/" + namespace + "/" + rawName
	prebuiltWl := ExtractPrebuiltWorkloadName(meta)
	origin := ExtractMultiKueueOrigin(meta)
	originUID := ExtractMultiKueueOriginUID(meta)

	if eventType != watch.Deleted && meta != nil {
		if meta.GetUID() != "" && kind != "PodGroup" {
			s.ownerUIDs[wfKey] = string(meta.GetUID())
		}
		if ann := meta.GetAnnotations(); len(ann) > 0 {
			trueDur := parsePositiveFloatAnnotation(ann, "kueue-optimizer.gke.io/true-execution-time-seconds")
			missingMult := parsePositiveFloatAnnotation(ann, "kueue-optimizer.gke.io/missing-duration-multiplier")
			if trueDur != nil || missingMult != nil {
				h := s.ownerDurationHints[wfKey]
				if trueDur != nil {
					h.trueDurationSeconds = trueDur
				}
				if missingMult != nil {
					h.missingDurationMultiplier = missingMult
				}
				s.ownerDurationHints[wfKey] = h
			}
		}
	}

	if eventType != watch.Deleted && prebuiltWl != "" {
		pbKey := namespace + "/" + prebuiltWl
		s.prebuiltWorkloadToOwner[pbKey] = workloadOwnerRef{
			kind:       kind,
			name:       rawName,
			apiVersion: apiVersion,
		}
		s.ownerToWorkload[wfKey] = prebuiltWl
		if st, ok := s.workloadStates[pbKey]; ok {
			if st.rawOwnerKind == "" || st.rawOwnerName == "" {
				st.rawOwnerKind = kind
				st.rawOwnerName = rawName
				st.rawOwnerAPIVersion = apiVersion
				s.workloadToOwner[pbKey] = workloadOwnerRef{
					kind:       kind,
					name:       rawName,
					apiVersion: apiVersion,
				}
				if _, hasState := s.ownerStates[wfKey]; !hasState && st.currentlyAdmitted {
					s.ownerStates[wfKey] = WorkloadStateAdmitted
				}
			}
			if st.rawPrebuiltWorkloadName == "" {
				st.rawPrebuiltWorkloadName = prebuiltWl
			}
			if originUID != "" && st.rawMultiKueueOriginUID == "" {
				st.rawMultiKueueOriginUID = originUID
			}
			if h, hasHints := s.ownerDurationHints[wfKey]; hasHints {
				if st.trueDurationSeconds == nil && h.trueDurationSeconds != nil {
					st.trueDurationSeconds = h.trueDurationSeconds
				}
				if st.missingDurationMultiplier == nil && h.missingDurationMultiplier != nil {
					st.missingDurationMultiplier = h.missingDurationMultiplier
				}
			}
		}
	}

	rawWl := prebuiltWl
	if rawWl == "" {
		rawWl = s.ownerToWorkload[wfKey]
	}

	mkMeta := s.ownerMultiKueue[wfKey]
	if rawWl != "" {
		if wlSt, ok := s.workloadStates[namespace+"/"+rawWl]; ok {
			if mkMeta.assignedClusterName == "" && !mkMeta.assignedClusterCleared && wlSt.assignedClusterName != "" {
				mkMeta.assignedClusterName = wlSt.assignedClusterName
			}
			if len(mkMeta.nominatedClusterNames) == 0 && len(wlSt.nominatedClusterNames) > 0 {
				mkMeta.nominatedClusterNames = slices.Clone(wlSt.nominatedClusterNames)
			}
			if origin == "" && wlSt.multiKueueOrigin != "" {
				origin = wlSt.multiKueueOrigin
			}
			if originUID == "" && wlSt.rawMultiKueueOriginUID != "" {
				originUID = wlSt.rawMultiKueueOriginUID
			}
		}
		if origin == "" {
			origin = s.workloadOrigin[namespace+"/"+rawWl]
		}
	}
	if origin != "" && rawWl != "" && s.workloadOrigin[namespace+"/"+rawWl] == "" {
		s.workloadOrigin[namespace+"/"+rawWl] = origin
	}

	rawOriginUID := originUID
	if rawOriginUID == "" && mkMeta.multiKueueOriginUID != "" {
		rawOriginUID = mkMeta.multiKueueOriginUID
	}
	if rawOriginUID == "" && meta != nil && meta.GetUID() != "" &&
		(managedBy == KueueMultiKueueControllerName || mkMeta.assignedClusterName != "" || len(mkMeta.nominatedClusterNames) > 0) {
		rawOriginUID = string(meta.GetUID())
	}

	if eventType == watch.Deleted {
		if prebuiltWl != "" {
			delete(s.prebuiltWorkloadToOwner, namespace+"/"+prebuiltWl)
		}
		delete(s.ownerMultiKueue, wfKey)
		delete(s.ownerDurationHints, wfKey)
		if kind != "PodGroup" {
			delete(s.ownerUIDs, wfKey)
		}
	}

	return workflowLinkMeta{
		workloadName:           rawWl,
		prebuiltWorkloadName:   prebuiltWl,
		managedBy:              managedBy,
		assignedClusterName:    mkMeta.assignedClusterName,
		assignedClusterCleared: mkMeta.assignedClusterCleared,
		nominatedClusterNames:  slices.Clone(mkMeta.nominatedClusterNames),
		multiKueueOrigin:       origin,
		multiKueueOriginUID:    rawOriginUID,
	}
}

func (s *Scraper) enrichChildWorkflowMultiKueueLocked(
	childKind string,
	childNS string,
	childName string,
	parentKind string,
	parentName string,
	templateAnnotations map[string]string,
	eventType watch.EventType,
	linkMeta *workflowLinkMeta,
) {
	if linkMeta == nil {
		return
	}
	wfKey := childKind + "/" + childNS + "/" + childName
	parentKey := ""
	if parentKind != "" && parentName != "" {
		parentKey = parentKind + "/" + childNS + "/" + parentName
	}

	rawWl := linkMeta.workloadName
	if rawWl == "" {
		rawWl = s.ownerToWorkload[wfKey]
	}
	if rawWl == "" && parentKey != "" {
		rawWl = s.ownerToWorkload[parentKey]
	}
	if rawWl == "" && templateAnnotations != nil {
		rawWl = strings.TrimSpace(templateAnnotations[KueueWorkloadAnnot])
	}
	if rawWl != "" {
		if linkMeta.workloadName == "" {
			linkMeta.workloadName = rawWl
		}
		if eventType != watch.Deleted && s.ownerToWorkload[wfKey] == "" {
			s.ownerToWorkload[wfKey] = rawWl
		}
		if linkMeta.multiKueueOrigin == "" {
			linkMeta.multiKueueOrigin = s.workloadOrigin[childNS+"/"+rawWl]
		}
		if wlSt, ok := s.workloadStates[childNS+"/"+rawWl]; ok {
			if linkMeta.assignedClusterName == "" && !linkMeta.assignedClusterCleared && wlSt.assignedClusterName != "" {
				linkMeta.assignedClusterName = wlSt.assignedClusterName
			}
			if len(linkMeta.nominatedClusterNames) == 0 && len(wlSt.nominatedClusterNames) > 0 {
				linkMeta.nominatedClusterNames = slices.Clone(wlSt.nominatedClusterNames)
			}
			if linkMeta.multiKueueOrigin == "" && wlSt.multiKueueOrigin != "" {
				linkMeta.multiKueueOrigin = wlSt.multiKueueOrigin
			}
			if linkMeta.prebuiltWorkloadName == "" && wlSt.rawPrebuiltWorkloadName != "" {
				linkMeta.prebuiltWorkloadName = wlSt.rawPrebuiltWorkloadName
			}
			if linkMeta.multiKueueOriginUID == "" && wlSt.rawMultiKueueOriginUID != "" {
				linkMeta.multiKueueOriginUID = wlSt.rawMultiKueueOriginUID
			}
		}
	}
	if parentKey != "" {
		pMeta := s.ownerMultiKueue[parentKey]
		if wfParent, ok := s.workflowStates[parentKey]; ok {
			pMeta = mergeWorkflowLinkMeta(pMeta, wfParent.linkMeta)
		}
		if linkMeta.assignedClusterName == "" && !linkMeta.assignedClusterCleared && pMeta.assignedClusterName != "" {
			linkMeta.assignedClusterName = pMeta.assignedClusterName
		}
		if len(linkMeta.nominatedClusterNames) == 0 && len(pMeta.nominatedClusterNames) > 0 {
			linkMeta.nominatedClusterNames = slices.Clone(pMeta.nominatedClusterNames)
		}
		if linkMeta.multiKueueOrigin == "" && pMeta.multiKueueOrigin != "" {
			linkMeta.multiKueueOrigin = pMeta.multiKueueOrigin
		}
		if linkMeta.prebuiltWorkloadName == "" && pMeta.prebuiltWorkloadName != "" {
			linkMeta.prebuiltWorkloadName = pMeta.prebuiltWorkloadName
		}
		if linkMeta.multiKueueOriginUID == "" && pMeta.multiKueueOriginUID != "" {
			linkMeta.multiKueueOriginUID = pMeta.multiKueueOriginUID
		}
	}
	if eventType == watch.Deleted && parentKey != "" {
		delete(s.ownerToWorkload, wfKey)
	}
}

func (s *Scraper) recordWorkflowEventWithParams(p workflowRecordParams) {
	if p.displayName == "" {
		p.displayName = s.hasher.HashNameForKind(p.kind, p.rawName)
	}
	if p.digest == "" {
		p.digest = canonicalDigest(p.payload)
	}

	var (
		evs    []WorkflowEvent
		seq    uint64
		hasSeq bool
	)
	s.mu.Lock()
	evs = s.recordWorkflowEventWithParamsLocked(p)
	if len(evs) > 0 {
		seq = s.allocWorkflowSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitWorkflowEvents(seq, p.kind+" workflow event", evs)
	}
}

// applyWorkflowLinkMeta serializes RAW workflowLinkMeta into WorkflowPayload, hashing
// workloadName, prebuiltWorkloadName, and multiKueueOriginUID at the serialization boundary.
func (s *Scraper) applyWorkflowLinkMeta(dst *WorkflowPayload, lm workflowLinkMeta) {
	dst.WorkloadName = s.hasher.HashName(lm.workloadName)
	dst.PrebuiltWorkloadName = s.hasher.HashName(lm.prebuiltWorkloadName)
	dst.ManagedBy = lm.managedBy
	dst.AssignedClusterName = lm.assignedClusterName
	dst.NominatedClusterNames = slices.Clone(lm.nominatedClusterNames)
	dst.MultiKueueOrigin = lm.multiKueueOrigin
	dst.MultiKueueOriginUID = s.hasher.HashName(lm.multiKueueOriginUID)
}

func (st *trackedWorkflowState) deployEventMeta() *deploymentEventMeta {
	if st == nil || !st.hasReplicas {
		return nil
	}
	return &deploymentEventMeta{
		replicas:      st.replicas,
		readyReplicas: st.readyReplicas,
		paused:        st.paused,
		templateHash:  st.templateHash,
		strategySig:   st.strategySig,
	}
}

func (s *Scraper) buildWorkflowPayload(
	kind string,
	displayName string,
	namespace string,
	creationTime metav1.Time,
	localQueueName string,
	object any,
	linkMeta workflowLinkMeta,
	deployMeta *deploymentEventMeta,
	updateTypes []string,
) WorkflowPayload {
	wfPayload := WorkflowPayload{
		ObjectKind:     kind,
		Name:           displayName,
		Namespace:      hashKindName(s.hasher, "Namespace", namespace),
		CreationTime:   creationTime,
		LocalQueueName: hashKindName(s.hasher, "LocalQueue", localQueueName),
		Object:         object,
	}
	s.applyWorkflowLinkMeta(&wfPayload, linkMeta)
	if deployMeta != nil {
		r := deployMeta.replicas
		rr := deployMeta.readyReplicas
		ps := deployMeta.paused
		wfPayload.Replicas = &r
		wfPayload.ReadyReplicas = &rr
		wfPayload.Paused = &ps
		wfPayload.TemplateHash = deployMeta.templateHash
		if len(updateTypes) > 0 {
			wfPayload.UpdateTypes = updateTypes
		}
	}
	return wfPayload
}

func (s *Scraper) recordWorkflowEventWithParamsLocked(p workflowRecordParams) []WorkflowEvent {
	key := p.kind + "/" + p.namespace + "/" + p.rawName
	var evs []WorkflowEvent
	st, existed := s.workflowStates[key]
	switch p.watchType {
	case watch.Added, watch.Modified:
		if existed && p.rawUID != "" && st.rawUID != "" && p.rawUID != st.rawUID {
			// Same-name workflow was deleted and recreated with a new UID across a watch gap:
			// emit Deleted for the previous incarnation and start a clean New incarnation so
			// old linkMeta and creationTime never bleed into the replacement.
			oldWlState := st.workloadState
			if oldWlState == "" {
				oldWlState = WorkloadStateNotAdmitted
			}
			oldPayload := s.buildWorkflowPayload(st.kind, st.name, st.namespace, st.creationTime, st.localQueueName, st.lastPayload, st.linkMeta, st.deployEventMeta(), nil)
			evs = append(evs, WorkflowEvent{
				Timestamp:     p.now,
				EventType:     EventDeleted,
				ClusterName:   s.cfg.ClusterName,
				WorkloadState: oldWlState,
				Payload:       oldPayload,
			})
			delete(s.workflowStates, key)
			if st.kind == "Pod" && st.podGroupName != "" && st.podGroupName != p.podGroupName {
				s.removePodGroupMemberLocked(st.namespace, st.podGroupName, st.rawName)
			}
			existed = false
			st = nil
		}
		if !existed {
			clonedLink := cloneWorkflowLinkMeta(p.linkMeta)
			newSt := &trackedWorkflowState{
				kind:           p.kind,
				rawName:        p.rawName,
				name:           p.displayName,
				namespace:      p.namespace,
				rawUID:         p.rawUID,
				podGroupName:   p.podGroupName,
				creationTime:   p.creationTime,
				localQueueName: p.localQueueName,
				workloadState:  p.workloadState,
				lastDigest:     p.digest,
				lastPayload:    p.payload,
				linkMeta:       clonedLink,
			}
			if p.deployMeta != nil {
				newSt.replicas = p.deployMeta.replicas
				newSt.hasReplicas = true
				newSt.readyReplicas = p.deployMeta.readyReplicas
				newSt.paused = p.deployMeta.paused
				newSt.templateHash = p.deployMeta.templateHash
				newSt.strategySig = p.deployMeta.strategySig
			}
			wfPayload := s.buildWorkflowPayload(p.kind, p.displayName, p.namespace, p.creationTime, p.localQueueName, p.payload, clonedLink, p.deployMeta, nil)
			s.workflowStates[key] = newSt
			if p.kind == "Pod" && p.podGroupName != "" {
				s.addPodGroupMemberLocked(p.namespace, p.podGroupName, p.rawName)
			}
			evs = append(evs, WorkflowEvent{
				Timestamp:     p.now,
				EventType:     EventNew,
				ClusterName:   s.cfg.ClusterName,
				WorkloadState: p.workloadState,
				Payload:       wfPayload,
			})
		} else {
			if p.rawUID != "" {
				st.rawUID = p.rawUID
			}
			if p.podGroupName != "" {
				st.podGroupName = p.podGroupName
				if p.kind == "Pod" {
					s.addPodGroupMemberLocked(p.namespace, p.podGroupName, p.rawName)
				}
			}
			mergedLink := mergeWorkflowLinkMeta(p.linkMeta, st.linkMeta)
			if st.lastDigest != p.digest || st.workloadState != p.workloadState || !workflowLinkMetaEqual(st.linkMeta, mergedLink) {
				lq := p.localQueueName
				if lq == "" {
					lq = st.localQueueName
				}
				var updateTypes []string
				if p.deployMeta != nil {
					if st.hasReplicas && p.deployMeta.replicas > st.replicas {
						updateTypes = append(updateTypes, DeploymentUpdateScaleUp)
					} else if st.hasReplicas && p.deployMeta.replicas < st.replicas {
						updateTypes = append(updateTypes, DeploymentUpdateScaleDown)
					}
					if st.templateHash != "" && p.deployMeta.templateHash != "" && p.deployMeta.templateHash != st.templateHash {
						updateTypes = append(updateTypes, DeploymentUpdateUpgrade)
					}
					if !st.paused && p.deployMeta.paused {
						updateTypes = append(updateTypes, DeploymentUpdatePaused)
					} else if st.paused && !p.deployMeta.paused {
						updateTypes = append(updateTypes, DeploymentUpdateResumed)
					}
					if st.strategySig != "" && p.deployMeta.strategySig != "" && p.deployMeta.strategySig != st.strategySig {
						updateTypes = append(updateTypes, DeploymentUpdateStrategyChange)
					}
					if st.workloadState != p.workloadState {
						updateTypes = append(updateTypes, DeploymentUpdateStateTransition)
					}
					st.replicas = p.deployMeta.replicas
					st.hasReplicas = true
					st.readyReplicas = p.deployMeta.readyReplicas
					st.paused = p.deployMeta.paused
					st.templateHash = p.deployMeta.templateHash
					st.strategySig = p.deployMeta.strategySig
				}
				st.lastDigest = p.digest
				st.lastPayload = p.payload
				st.localQueueName = lq
				st.workloadState = p.workloadState
				st.linkMeta = cloneWorkflowLinkMeta(mergedLink)
				wfPayload := s.buildWorkflowPayload(p.kind, p.displayName, p.namespace, p.creationTime, lq, p.payload, mergedLink, p.deployMeta, updateTypes)
				evs = append(evs, WorkflowEvent{
					Timestamp:     p.now,
					EventType:     EventUpdate,
					ClusterName:   s.cfg.ClusterName,
					WorkloadState: p.workloadState,
					Payload:       wfPayload,
				})
			} else if p.deployMeta != nil {
				st.readyReplicas = p.deployMeta.readyReplicas
			}
		}
	case watch.Deleted:
		if !existed {
			// Suppress orphan Deleted events for never-tracked workflows (e.g., pre-t0 terminal Jobs
			// skipped during startup sync that are later garbage-collected).
			return nil
		}
		if p.rawUID != "" && st.rawUID != "" && st.rawUID != p.rawUID {
			return nil
		}
		lq := p.localQueueName
		wlState := p.workloadState
		if lq == "" {
			lq = st.localQueueName
		}
		if wlState == "" {
			wlState = st.workloadState
		}
		mergedLink := mergeWorkflowLinkMeta(p.linkMeta, st.linkMeta)
		delete(s.workflowStates, key)
		if st.kind == "Pod" && st.podGroupName != "" {
			s.removePodGroupMemberLocked(st.namespace, st.podGroupName, st.rawName)
		}
		if wlState == "" {
			wlState = WorkloadStateNotAdmitted
		}
		delDeployMeta := p.deployMeta
		if delDeployMeta == nil {
			delDeployMeta = st.deployEventMeta()
		}
		wfPayload := s.buildWorkflowPayload(p.kind, p.displayName, p.namespace, p.creationTime, lq, p.payload, mergedLink, delDeployMeta, nil)
		evs = append(evs, WorkflowEvent{
			Timestamp:     p.now,
			EventType:     EventDeleted,
			ClusterName:   s.cfg.ClusterName,
			WorkloadState: wlState,
			Payload:       wfPayload,
		})
	}
	return evs
}

func mergeWorkflowLinkMeta(cur, prev workflowLinkMeta) workflowLinkMeta {
	out := cloneWorkflowLinkMeta(cur)
	if out.workloadName == "" {
		out.workloadName = prev.workloadName
	}
	if out.prebuiltWorkloadName == "" {
		out.prebuiltWorkloadName = prev.prebuiltWorkloadName
	}
	if out.managedBy == "" {
		out.managedBy = prev.managedBy
	}
	if out.assignedClusterName == "" {
		if !out.assignedClusterCleared {
			if prev.assignedClusterCleared {
				out.assignedClusterCleared = true
			} else {
				out.assignedClusterName = prev.assignedClusterName
			}
		}
	} else {
		out.assignedClusterCleared = false
	}
	// Inherit prev nominations only when cur does not explicitly report a cleared cluster: an explicit
	// clear without nominations means that Kueue withdrew them.
	if len(out.nominatedClusterNames) == 0 && len(prev.nominatedClusterNames) > 0 && !cur.assignedClusterCleared {
		out.nominatedClusterNames = slices.Clone(prev.nominatedClusterNames)
	}
	if out.multiKueueOrigin == "" {
		out.multiKueueOrigin = prev.multiKueueOrigin
	}
	if out.multiKueueOriginUID == "" {
		out.multiKueueOriginUID = prev.multiKueueOriginUID
	}
	return out
}

func isTerminalBatchJob(job *batchv1.Job) bool {
	if job == nil {
		return false
	}
	for _, c := range job.Status.Conditions {
		if (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func isTerminalJobSet(js *jobsetv1alpha2.JobSet) bool {
	if js == nil {
		return false
	}
	for _, c := range js.Status.Conditions {
		if (c.Type == string(jobsetv1alpha2.JobSetCompleted) || c.Type == string(jobsetv1alpha2.JobSetFailed)) &&
			c.Status == metav1.ConditionTrue {
			return true
		}
	}
	return false
}

func isTerminalRayJob(rj *rayv1.RayJob) bool {
	if rj == nil {
		return false
	}
	return rj.Status.JobDeploymentStatus == rayv1.JobDeploymentStatusComplete ||
		rj.Status.JobDeploymentStatus == rayv1.JobDeploymentStatusFailed
}

func hasKueueDomainEntry(m map[string]string) bool {
	for k := range m {
		if strings.HasPrefix(strings.ToLower(k), "kueue.x-k8s.io/") {
			return true
		}
	}
	return false
}

func (s *Scraper) isKueueManagedWorkflowLocked(
	kind string,
	namespace string,
	rawName string,
	lq string,
	parentManaged bool,
	meta *metav1.ObjectMeta,
	extraMaps ...map[string]string,
) bool {
	if lq != "" || parentManaged {
		return true
	}
	wfKey := kind + "/" + namespace + "/" + rawName
	if _, tracked := s.workflowStates[wfKey]; tracked {
		return true
	}
	if _, hasWl := s.ownerToWorkload[wfKey]; hasWl {
		return true
	}
	if meta != nil {
		if hasKueueDomainEntry(meta.Labels) || hasKueueDomainEntry(meta.Annotations) {
			return true
		}
	}
	for _, em := range extraMaps {
		if hasKueueDomainEntry(em) {
			return true
		}
	}
	if s.isNamespaceManagedWithoutQueueLocked(namespace) {
		return true
	}
	return false
}

func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
