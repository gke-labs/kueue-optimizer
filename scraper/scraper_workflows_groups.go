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
	"log"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	leaderworkersetv1 "sigs.k8s.io/lws/api/leaderworkerset/v1"
)

func (s *Scraper) shouldSkipDeployment(deploy *appsv1.Deployment) bool {
	if IsKueueManagedDeployment(deploy) {
		return false
	}
	wfKey := "Deployment/" + deploy.Namespace + "/" + deploy.Name
	s.mu.Lock()
	_, alreadyTracked := s.workflowStates[wfKey]
	_, hasOwnerState := s.ownerStates[wfKey]
	managedWithoutQueue := s.isNamespaceManagedWithoutQueueLocked(deploy.Namespace)
	s.mu.Unlock()
	if managedWithoutQueue {
		return false
	}
	return !alreadyTracked && !hasOwnerState
}

func (s *Scraper) clearCommonGroupOwnershipLocked(
	oKey, ns, name, deletedUID string,
	wlStates map[string]map[string]WorkloadState,
	activeUIDs, deletedUIDs map[string]string,
) {
	nsName := ns + "/" + name
	if deletedUID != "" {
		recordDeletedUIDLocked(deletedUIDs, deletedUID, nsName)
		if activeUIDs[oKey] == deletedUID {
			delete(activeUIDs, oKey)
		}
	} else {
		if curUID := activeUIDs[oKey]; curUID != "" {
			recordDeletedUIDLocked(deletedUIDs, curUID, nsName)
		}
		delete(activeUIDs, oKey)
	}
	delete(wlStates, oKey)
	delete(s.ownerStates, oKey)
	delete(s.ownerToWorkload, oKey)
	delete(s.ownerMultiKueue, oKey)
	delete(s.ownerDurationHints, oKey)
	delete(s.ownerUIDs, oKey)
}

func (s *Scraper) clearDeploymentOwnershipLocked(oKey, depNS, depName, deletedUID string) {
	depNSName := depNS + "/" + depName
	if deletedUID != "" {
		delete(s.deploymentUIDToKey, deletedUID)
	} else {
		for uid, v := range s.deploymentUIDToKey {
			if v == depNSName {
				s.recordDeletedDeploymentUIDLocked(uid, v)
				delete(s.deploymentUIDToKey, uid)
			}
		}
	}
	s.clearCommonGroupOwnershipLocked(oKey, depNS, depName, deletedUID, s.deploymentWlStates, s.activeDeploymentUID, s.deletedDeploymentUIDs)

	nsPrefix := depNS + "/"
	for rsKey, dn := range s.replicaSetToDeployment {
		if !strings.HasPrefix(rsKey, nsPrefix) || dn != depName {
			continue
		}
		rsUID := s.replicaSetToDeploymentUID[rsKey]
		if deletedUID == "" || rsUID == "" || rsUID == deletedUID {
			s.deleteReplicaSetLocked(rsKey, depNS, rsKey[len(nsPrefix):])
		}
	}
	for podKey, dn := range s.podToDeployment {
		if !strings.HasPrefix(podKey, nsPrefix) || dn != depName {
			continue
		}
		podUID := s.podToDeploymentUID[podKey]
		if deletedUID == "" || podUID == "" || podUID == deletedUID {
			delete(s.podToDeployment, podKey)
			delete(s.podToDeploymentUID, podKey)
		}
	}
}

func extractDeploymentTemplateHashFromPayload(payload map[string]any) string {
	spec, _ := payload["spec"].(map[string]any)
	tpl, _ := spec["template"].(map[string]any)
	meta, _ := tpl["metadata"].(map[string]any)
	ann, _ := meta["annotations"].(map[string]any)
	h, _ := ann[KueueOptimizerTemplateHashAnnot].(string)
	return h
}

type groupWorkflowEventSpec struct {
	watchType      watch.EventType
	kind           string
	apiVersion     string
	meta           *metav1.ObjectMeta
	localQueueName string
	readyReplicas  int32
	totalReplicas  int32
	payload        any
	digest         string
	deployMeta     *deploymentEventMeta
	activeUIDs     map[string]string
	onActivateUID  func(oKey, uid string)
	clearOwnership func(oKey, uid string)
}

func (s *Scraper) determineGroupWorkflowStateWithQueueOverrideLocked(kind, ns, rawName, lq string, readyReplicas, totalReplicas int32) WorkloadState {
	oKey := kind + "/" + ns + "/" + rawName
	wlState := s.determineGroupWorkloadStateLocked(kind, ns, rawName, readyReplicas, totalReplicas)
	queueManaged := lq != "" || s.isNamespaceManagedWithoutQueueLocked(ns)
	if queueManaged && wlState == WorkloadStateAdmissionInProgress && readyReplicas == 0 {
		if _, hasOwnerWl := s.ownerStates[oKey]; !hasOwnerWl {
			wlState = WorkloadStateNotAdmitted
		}
	}
	return wlState
}

func (s *Scraper) ingestGroupWorkflowEvent(spec groupWorkflowEventSpec, now time.Time) {
	if spec.meta == nil {
		return
	}
	ns := spec.meta.Namespace
	rawName := spec.meta.Name
	oKey := spec.kind + "/" + ns + "/" + rawName
	uid := string(spec.meta.UID)
	displayName := s.hasher.HashNameForKind(spec.kind, rawName)

	var (
		evs []WorkflowEvent
		seq uint64
	)
	s.mu.Lock()
	if spec.watchType == watch.Deleted && s.isStaleWorkflowDeleteLocked(oKey, uid) {
		s.mu.Unlock()
		return
	}
	if spec.watchType != watch.Deleted && uid != "" {
		if prevUID := spec.activeUIDs[oKey]; prevUID != "" && prevUID != uid {
			spec.clearOwnership(oKey, prevUID)
		}
		if spec.onActivateUID != nil {
			spec.onActivateUID(oKey, uid)
		}
		spec.activeUIDs[oKey] = uid
	}
	// Read linkMeta BEFORE clearOwnership removes ownerToWorkload on delete.
	linkMeta := s.registerWorkflowMultiKueueLocked(spec.kind, rawName, ns, spec.apiVersion, spec.watchType, spec.meta, "")
	wlState := s.determineGroupWorkflowStateWithQueueOverrideLocked(spec.kind, ns, rawName, spec.localQueueName, spec.readyReplicas, spec.totalReplicas)
	if spec.watchType == watch.Deleted {
		spec.clearOwnership(oKey, uid)
	}
	evs = s.recordWorkflowEventWithParamsLocked(workflowRecordParams{
		watchType:      spec.watchType,
		kind:           spec.kind,
		rawName:        rawName,
		displayName:    displayName,
		namespace:      ns,
		rawUID:         uid,
		creationTime:   spec.meta.CreationTimestamp,
		localQueueName: spec.localQueueName,
		workloadState:  wlState,
		payload:        spec.payload,
		digest:         spec.digest,
		deployMeta:     spec.deployMeta,
		linkMeta:       linkMeta,
		now:            now,
	})
	if len(evs) > 0 {
		seq = s.allocWorkflowSeqLocked()
	}
	s.mu.Unlock()

	if len(evs) > 0 {
		s.commitWorkflowEvents(seq, spec.kind+" workflow event", evs)
	}
}

func (s *Scraper) handleDeploymentWatchEvent(eventType watch.EventType, deploy *appsv1.Deployment) {
	s.handleDeploymentWatchEventAt(eventType, deploy, time.Now().UTC())
}

func (s *Scraper) handleDeploymentWatchEventAt(eventType watch.EventType, deploy *appsv1.Deployment, now time.Time) {
	if deploy == nil || !s.namespaceInScope(deploy.Namespace) || s.shouldSkipDeployment(deploy) {
		return
	}
	lq := ExtractDeploymentLocalQueueName(deploy)
	replicas := int32(1)
	if deploy.Spec.Replicas != nil {
		replicas = *deploy.Spec.Replicas
	}
	payload := SanitizeDeployment(deploy, s.cfg.PauseImage, s.hasher)
	if err := SanitizeError(s.hasher); err != nil {
		s.recordIOError(err)
		return
	}
	tplHash := extractDeploymentTemplateHashFromPayload(payload)
	if tplHash == "" {
		tplHash = ComputePodTemplateRevisionHash(&deploy.Spec.Template, s.hasher)
	}
	meta := &deploymentEventMeta{
		replicas:      replicas,
		readyReplicas: deploy.Status.ReadyReplicas,
		paused:        deploy.Spec.Paused,
		templateHash:  tplHash,
		strategySig:   canonicalDigest(deploy.Spec.Strategy),
	}
	s.ingestGroupWorkflowEvent(groupWorkflowEventSpec{
		watchType:      eventType,
		kind:           "Deployment",
		apiVersion:     "apps/v1",
		meta:           &deploy.ObjectMeta,
		localQueueName: lq,
		readyReplicas:  deploy.Status.ReadyReplicas,
		totalReplicas:  deploy.Status.Replicas,
		payload:        payload,
		digest:         canonicalDigest(payload),
		deployMeta:     meta,
		activeUIDs:     s.activeDeploymentUID,
		onActivateUID: func(_ string, uid string) {
			s.deploymentUIDToKey[uid] = deploy.Namespace + "/" + deploy.Name
		},
		clearOwnership: func(oKey, uid string) {
			s.clearDeploymentOwnershipLocked(oKey, deploy.Namespace, deploy.Name, uid)
		},
	}, now)
}

func (s *Scraper) handleLeaderWorkerSetWatchEvent(eventType watch.EventType, lws *leaderworkersetv1.LeaderWorkerSet) {
	s.handleLeaderWorkerSetWatchEventAt(eventType, lws, time.Now().UTC())
}

func (s *Scraper) clearLWSOwnershipLocked(oKey, lwsNS, lwsName, deletedUID string) {
	s.clearCommonGroupOwnershipLocked(oKey, lwsNS, lwsName, deletedUID, s.lwsWlStates, s.activeLWSUID, s.deletedLWSUIDs)
}

func (s *Scraper) handleLeaderWorkerSetWatchEventAt(eventType watch.EventType, lws *leaderworkersetv1.LeaderWorkerSet, now time.Time) {
	if lws == nil || !s.namespaceInScope(lws.Namespace) {
		return
	}
	lq := ExtractLocalQueueName(lws)
	if lq == "" && lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Labels != nil {
		lq = lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Labels[KueueQueueLabel]
	}
	var extraMaps []map[string]string
	extraMaps = append(extraMaps, lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Labels, lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Annotations)
	if lws.Spec.LeaderWorkerTemplate.LeaderTemplate != nil {
		extraMaps = append(extraMaps, lws.Spec.LeaderWorkerTemplate.LeaderTemplate.Labels, lws.Spec.LeaderWorkerTemplate.LeaderTemplate.Annotations)
	}
	s.mu.Lock()
	managed := s.isKueueManagedWorkflowLocked("LeaderWorkerSet", lws.Namespace, lws.Name, lq, false, &lws.ObjectMeta, extraMaps...)
	s.mu.Unlock()
	if !managed {
		return
	}
	payload := SanitizeLeaderWorkerSet(lws, s.cfg.PauseImage, s.hasher)
	if err := SanitizeError(s.hasher); err != nil {
		s.recordIOError(err)
		return
	}
	s.ingestGroupWorkflowEvent(groupWorkflowEventSpec{
		watchType:      eventType,
		kind:           "LeaderWorkerSet",
		apiVersion:     leaderworkersetv1.GroupVersion.String(),
		meta:           &lws.ObjectMeta,
		localQueueName: lq,
		readyReplicas:  lws.Status.ReadyReplicas,
		totalReplicas:  lws.Status.Replicas,
		payload:        payload,
		digest:         canonicalDigest(payload),
		activeUIDs:     s.activeLWSUID,
		clearOwnership: func(oKey, uid string) {
			s.clearLWSOwnershipLocked(oKey, lws.Namespace, lws.Name, uid)
		},
	}, now)
}

func (s *Scraper) indexPodDeploymentOwnershipLocked(pod *corev1.Pod) {
	if pod == nil || pod.Name == "" {
		return
	}
	podKey := pod.Namespace + "/" + pod.Name
	for _, ref := range pod.OwnerReferences {
		switch ref.Kind {
		case "Deployment":
			if ref.Name != "" {
				depUID := string(ref.UID)
				if depUID != "" && s.deletedDeploymentUIDs[depUID] != "" {
					return
				}
				s.podToDeployment[podKey] = ref.Name
				if depUID != "" {
					s.podToDeploymentUID[podKey] = depUID
				}
				return
			}
		case "ReplicaSet":
			if ref.Name != "" {
				s.setPodReplicaSetLocked(podKey, pod.Namespace, ref.Name)
				rsKey := pod.Namespace + "/" + ref.Name
				if depName, ok := s.replicaSetToDeployment[rsKey]; ok && depName != "" {
					depUID := s.replicaSetToDeploymentUID[rsKey]
					if depUID == "" || s.deletedDeploymentUIDs[depUID] == "" {
						s.podToDeployment[podKey] = depName
						if depUID != "" {
							s.podToDeploymentUID[podKey] = depUID
						}
					}
				}
				return
			}
		}
	}
	if IsStandaloneKueuePod(pod) {
		s.nonDeploymentPods[podKey] = true
	}
}

func (s *Scraper) handleReplicaSetWatchEvent(eventType watch.EventType, rs *appsv1.ReplicaSet) {
	if rs == nil || !s.namespaceInScope(rs.Namespace) {
		return
	}
	var parentDeploy string
	var parentDeployUID string
	for _, ref := range rs.OwnerReferences {
		if ref.Kind == "Deployment" {
			parentDeploy = ref.Name
			parentDeployUID = string(ref.UID)
			break
		}
	}
	key := rs.Namespace + "/" + rs.Name
	s.mu.Lock()
	if eventType == watch.Deleted {
		s.deleteReplicaSetLocked(key, rs.Namespace, rs.Name)
		s.mu.Unlock()
		return
	}
	if parentDeploy == "" {
		s.nonDeploymentReplicaSets[key] = true
		s.mu.Unlock()
		return
	}
	if parentDeployUID == "" || s.deletedDeploymentUIDs[parentDeployUID] == "" {
		s.setReplicaSetDeploymentLocked(key, rs.Namespace, rs.Name, parentDeploy, parentDeployUID)
		// Update pods owned by this RS in O(pods_in_rs) via reverse index instead of scanning all pods.
		for podKey := range s.replicaSetToPods[key] {
			s.podToDeployment[podKey] = parentDeploy
			if parentDeployUID != "" {
				s.podToDeploymentUID[podKey] = parentDeployUID
			}
		}
	}
	s.mu.Unlock()
}

func (s *Scraper) handleLeaderWorkerSetUnstructured(eventType watch.EventType, u *unstructured.Unstructured) {
	s.handleLeaderWorkerSetUnstructuredAt(eventType, u, time.Now().UTC(), false)
}

func (s *Scraper) handleLeaderWorkerSetUnstructuredAt(eventType watch.EventType, u *unstructured.Unstructured, now time.Time, _ bool) {
	if u == nil {
		return
	}
	var lws leaderworkersetv1.LeaderWorkerSet
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &lws); err != nil {
		log.Printf("WARN failed to convert unstructured LeaderWorkerSet %s/%s: %v", u.GetNamespace(), u.GetName(), err)
		return
	}
	s.handleLeaderWorkerSetWatchEventAt(eventType, &lws, now)
}
