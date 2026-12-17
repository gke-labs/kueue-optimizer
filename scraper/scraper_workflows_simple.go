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
	"time"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
)

type simpleWorkflowEventSpec struct {
	watchType       watch.EventType
	kind            string
	apiVersion      string
	meta            *metav1.ObjectMeta
	localQueueName  string
	managedBy       string
	suspended       bool
	isInitialSync   bool
	isTerminal      bool
	extraMaps       []map[string]string
	parentKind      string
	parentName      string
	templateAnnots  map[string]string
	onLocked        func()
	resolveParent   func(lq string) (parentManaged bool, resolvedLQ string)
	adjustState     func(wlState WorkloadState) WorkloadState
	sanitizePayload func() any
	now             time.Time
}

func (s *Scraper) isStaleWorkflowDeleteLocked(wfKey, rawUID string) bool {
	if rawUID == "" {
		return false
	}
	st, ok := s.workflowStates[wfKey]
	return ok && st.rawUID != "" && st.rawUID != rawUID
}

func (s *Scraper) ingestSimpleWorkflowEvent(spec simpleWorkflowEventSpec) {
	if spec.meta == nil {
		return
	}
	ns := spec.meta.Namespace
	name := spec.meta.Name
	lq := spec.localQueueName
	wfKey := spec.kind + "/" + ns + "/" + name
	rawUID := string(spec.meta.UID)

	// Pre-check eligibility under lock before running expensive sanitization outside s.mu.
	s.mu.Lock()
	if spec.watchType == watch.Deleted && s.isStaleWorkflowDeleteLocked(wfKey, rawUID) {
		s.mu.Unlock()
		return
	}
	_, alreadyTracked := s.workflowStates[wfKey]
	if spec.isInitialSync && !alreadyTracked && spec.isTerminal {
		s.mu.Unlock()
		return
	}
	if spec.onLocked != nil {
		spec.onLocked()
	}
	parentManaged := false
	if spec.resolveParent != nil {
		parentManaged, lq = spec.resolveParent(lq)
	}
	if !s.isKueueManagedWorkflowLocked(spec.kind, ns, name, lq, parentManaged, spec.meta, spec.extraMaps...) {
		s.mu.Unlock()
		return
	}
	needSanitize := spec.watchType != watch.Deleted || alreadyTracked
	s.mu.Unlock()

	var (
		payload     any
		displayName string
		digest      string
	)
	if needSanitize {
		payload = spec.sanitizePayload()
		if err := SanitizeError(s.hasher); err != nil {
			s.recordIOError(err)
			return
		}
		displayName = s.hasher.HashNameForKind(spec.kind, name)
		digest = canonicalDigest(payload)
	}

	var (
		evs    []WorkflowEvent
		seq    uint64
		hasSeq bool
	)
	// Perform all state mutations, Workload state reads, and workflowStates updates in one atomic
	// lock hold so concurrent Workload admission/MultiKueue assignment updates cannot be dropped.
	s.mu.Lock()
	if spec.watchType == watch.Deleted && s.isStaleWorkflowDeleteLocked(wfKey, rawUID) {
		s.mu.Unlock()
		return
	}
	existingWf, alreadyTracked := s.workflowStates[wfKey]
	if spec.isInitialSync && !alreadyTracked && spec.isTerminal {
		s.mu.Unlock()
		return
	}
	lq = spec.localQueueName
	parentManaged = false
	if spec.resolveParent != nil {
		parentManaged, lq = spec.resolveParent(lq)
	}
	if !s.isKueueManagedWorkflowLocked(spec.kind, ns, name, lq, parentManaged, spec.meta, spec.extraMaps...) {
		s.mu.Unlock()
		return
	}
	if spec.watchType != watch.Deleted && alreadyTracked && rawUID != "" && existingWf.rawUID != "" && rawUID != existingWf.rawUID {
		s.clearSimpleWorkflowIncarnationLocked(wfKey, existingWf)
	}
	// Register MultiKueue / prebuilt-workload linkage BEFORE determining workloadState.
	linkMeta := s.registerWorkflowMultiKueueLocked(spec.kind, name, ns, spec.apiVersion, spec.watchType, spec.meta, spec.managedBy)
	if (spec.parentKind != "" && spec.parentName != "") || len(spec.templateAnnots) > 0 {
		s.enrichChildWorkflowMultiKueueLocked(spec.kind, ns, name, spec.parentKind, spec.parentName, spec.templateAnnots, spec.watchType, &linkMeta)
	}
	parentJobSet := ""
	if spec.parentKind == "JobSet" {
		parentJobSet = spec.parentName
	}
	wlState := s.determineSuspendableWorkloadStateLocked(spec.kind, ns, name, spec.suspended, parentJobSet)
	if spec.adjustState != nil {
		wlState = spec.adjustState(wlState)
	}
	if payload != nil || alreadyTracked {
		if displayName == "" {
			displayName = s.hasher.HashNameForKind(spec.kind, name)
		}
		evs = s.recordWorkflowEventWithParamsLocked(workflowRecordParams{
			watchType:      spec.watchType,
			kind:           spec.kind,
			rawName:        name,
			displayName:    displayName,
			namespace:      ns,
			rawUID:         rawUID,
			creationTime:   spec.meta.CreationTimestamp,
			localQueueName: lq,
			workloadState:  wlState,
			payload:        payload,
			digest:         digest,
			linkMeta:       linkMeta,
			now:            spec.now,
		})
		if len(evs) > 0 {
			seq = s.allocWorkflowSeqLocked()
			hasSeq = true
		}
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitWorkflowEvents(seq, spec.kind+" workflow event", evs)
	}
}

func (s *Scraper) handleJobWatchEvent(eventType watch.EventType, job *batchv1.Job) {
	s.handleJobWatchEventAt(eventType, job, time.Now().UTC(), false)
}

func (s *Scraper) handleJobWatchEventAt(eventType watch.EventType, job *batchv1.Job, now time.Time, isInitialSync bool) {
	if job == nil || !s.namespaceInScope(job.Namespace) {
		return
	}
	var parentJobSet string
	for _, ref := range job.OwnerReferences {
		if ref.Kind == "JobSet" {
			parentJobSet = ref.Name
			break
		}
	}
	if parentJobSet == "" && job.Labels != nil {
		parentJobSet = job.Labels["jobset.sigs.k8s.io/jobset-name"]
	}
	parentKind := ""
	if parentJobSet != "" {
		parentKind = "JobSet"
	}
	s.ingestSimpleWorkflowEvent(simpleWorkflowEventSpec{
		watchType:      eventType,
		kind:           "Job",
		apiVersion:     "batch/v1",
		meta:           &job.ObjectMeta,
		localQueueName: ExtractLocalQueueName(job),
		managedBy:      derefString(job.Spec.ManagedBy),
		suspended:      job.Spec.Suspend != nil && *job.Spec.Suspend,
		isInitialSync:  isInitialSync,
		isTerminal:     isInitialSync && isTerminalBatchJob(job),
		extraMaps:      []map[string]string{job.Spec.Template.Labels, job.Spec.Template.Annotations},
		parentKind:     parentKind,
		parentName:     parentJobSet,
		templateAnnots: job.Spec.Template.Annotations,
		onLocked: func() {
			if parentJobSet != "" {
				if eventType == watch.Deleted {
					delete(s.jobToJobSet, job.Namespace+"/"+job.Name)
				} else {
					s.jobToJobSet[job.Namespace+"/"+job.Name] = parentJobSet
				}
			}
		},
		resolveParent: func(lq string) (bool, string) {
			if parentJobSet == "" {
				return false, lq
			}
			if q, ok := s.jobSetQueues[job.Namespace+"/"+parentJobSet]; ok {
				if lq == "" {
					lq = q
				}
				return true, lq
			}
			if _, parentTracked := s.workflowStates["JobSet/"+job.Namespace+"/"+parentJobSet]; parentTracked {
				return true, lq
			}
			if _, parentWl := s.ownerToWorkload["JobSet/"+job.Namespace+"/"+parentJobSet]; parentWl {
				return true, lq
			}
			return false, lq
		},
		sanitizePayload: func() any { return SanitizeJob(job, s.cfg.PauseImage, s.hasher) },
		now:             now,
	})
}

func (s *Scraper) handleJobSetWatchEvent(eventType watch.EventType, js *jobsetv1alpha2.JobSet) {
	s.handleJobSetWatchEventAt(eventType, js, time.Now().UTC(), false)
}

func (s *Scraper) handleJobSetWatchEventAt(eventType watch.EventType, js *jobsetv1alpha2.JobSet, now time.Time, isInitialSync bool) {
	if js == nil || !s.namespaceInScope(js.Namespace) {
		return
	}
	lq := ExtractLocalQueueName(js)
	var extraMaps []map[string]string
	for i := range js.Spec.ReplicatedJobs {
		rj := &js.Spec.ReplicatedJobs[i]
		extraMaps = append(extraMaps, rj.Template.Labels, rj.Template.Annotations, rj.Template.Spec.Template.Labels, rj.Template.Spec.Template.Annotations)
	}
	s.ingestSimpleWorkflowEvent(simpleWorkflowEventSpec{
		watchType:      eventType,
		kind:           "JobSet",
		apiVersion:     jobsetv1alpha2.GroupVersion.String(),
		meta:           &js.ObjectMeta,
		localQueueName: lq,
		managedBy:      derefString(js.Spec.ManagedBy),
		suspended:      js.Spec.Suspend != nil && *js.Spec.Suspend,
		isInitialSync:  isInitialSync,
		isTerminal:     isInitialSync && isTerminalJobSet(js),
		extraMaps:      extraMaps,
		onLocked: func() {
			if lq != "" {
				if eventType == watch.Deleted {
					delete(s.jobSetQueues, js.Namespace+"/"+js.Name)
				} else {
					s.jobSetQueues[js.Namespace+"/"+js.Name] = lq
				}
			}
		},
		sanitizePayload: func() any { return SanitizeJobSet(js, s.cfg.PauseImage, s.hasher) },
		now:             now,
	})
}

func (s *Scraper) handleRayJobWatchEvent(eventType watch.EventType, rj *rayv1.RayJob) {
	s.handleRayJobWatchEventAt(eventType, rj, time.Now().UTC(), false)
}

func (s *Scraper) handleRayJobWatchEventAt(eventType watch.EventType, rj *rayv1.RayJob, now time.Time, isInitialSync bool) {
	if rj == nil || !s.namespaceInScope(rj.Namespace) {
		return
	}
	s.ingestSimpleWorkflowEvent(simpleWorkflowEventSpec{
		watchType:       eventType,
		kind:            "RayJob",
		apiVersion:      rayv1.GroupVersion.String(),
		meta:            &rj.ObjectMeta,
		localQueueName:  ExtractLocalQueueName(rj),
		managedBy:       derefString(rj.Spec.ManagedBy),
		suspended:       rj.Spec.Suspend,
		isInitialSync:   isInitialSync,
		isTerminal:      isInitialSync && isTerminalRayJob(rj),
		sanitizePayload: func() any { return SanitizeRayJob(rj, s.cfg.PauseImage, s.hasher) },
		now:             now,
	})
}

func (s *Scraper) handleRayClusterWatchEvent(eventType watch.EventType, rc *rayv1.RayCluster) {
	s.handleRayClusterWatchEventAt(eventType, rc, time.Now().UTC())
}

func (s *Scraper) handleRayClusterWatchEventAt(eventType watch.EventType, rc *rayv1.RayCluster, now time.Time) {
	if rc == nil || !s.namespaceInScope(rc.Namespace) {
		return
	}
	var parentRayJob string
	for _, ref := range rc.OwnerReferences {
		if ref.Kind == "RayJob" {
			parentRayJob = ref.Name
			break
		}
	}
	suspended := rc.Spec.Suspend != nil && *rc.Spec.Suspend
	parentKind := ""
	if parentRayJob != "" {
		parentKind = "RayJob"
	}
	s.ingestSimpleWorkflowEvent(simpleWorkflowEventSpec{
		watchType:      eventType,
		kind:           "RayCluster",
		apiVersion:     rayv1.GroupVersion.String(),
		meta:           &rc.ObjectMeta,
		localQueueName: ExtractLocalQueueName(rc),
		managedBy:      derefString(rc.Spec.ManagedBy),
		suspended:      suspended,
		parentKind:     parentKind,
		parentName:     parentRayJob,
		templateAnnots: rc.Spec.HeadGroupSpec.Template.Annotations,
		onLocked: func() {
			if parentRayJob != "" {
				if eventType == watch.Deleted {
					delete(s.rayClusterToRayJob, rc.Namespace+"/"+rc.Name)
				} else {
					s.rayClusterToRayJob[rc.Namespace+"/"+rc.Name] = parentRayJob
				}
			}
		},
		resolveParent: func(lq string) (bool, string) {
			if parentRayJob == "" {
				return false, lq
			}
			if pSt, pTracked := s.workflowStates["RayJob/"+rc.Namespace+"/"+parentRayJob]; pTracked {
				if lq == "" && pSt.localQueueName != "" {
					lq = pSt.localQueueName
				}
				return true, lq
			}
			if _, pWl := s.ownerToWorkload["RayJob/"+rc.Namespace+"/"+parentRayJob]; pWl {
				return true, lq
			}
			return false, lq
		},
		adjustState: func(wlState WorkloadState) WorkloadState {
			if suspended && wlState == WorkloadStateNotAdmitted && parentRayJob != "" {
				if pSt, ok := s.ownerStates["RayJob/"+rc.Namespace+"/"+parentRayJob]; ok && (pSt == WorkloadStateAdmitted || pSt == WorkloadStateAdmissionInProgress) {
					return WorkloadStateAdmissionInProgress
				}
			}
			return wlState
		},
		sanitizePayload: func() any { return SanitizeRayCluster(rc, s.cfg.PauseImage, s.hasher) },
		now:             now,
	})
}

func (s *Scraper) handleRayJobUnstructuredAt(eventType watch.EventType, u *unstructured.Unstructured, now time.Time, isInitialSync bool) {
	if u == nil {
		return
	}
	var rj rayv1.RayJob
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &rj); err != nil {
		log.Printf("WARN failed to convert unstructured RayJob %s/%s: %v", u.GetNamespace(), u.GetName(), err)
		return
	}
	s.handleRayJobWatchEventAt(eventType, &rj, now, isInitialSync)
}

func (s *Scraper) handleRayClusterUnstructuredAt(eventType watch.EventType, u *unstructured.Unstructured, now time.Time, _ bool) {
	if u == nil {
		return
	}
	var rc rayv1.RayCluster
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &rc); err != nil {
		log.Printf("WARN failed to convert unstructured RayCluster %s/%s: %v", u.GetNamespace(), u.GetName(), err)
		return
	}
	s.handleRayClusterWatchEventAt(eventType, &rc, now)
}
