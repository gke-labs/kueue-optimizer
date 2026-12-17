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
	"log"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func sanitizeAdmissionCheckStates(in []kueuev1beta2.AdmissionCheckState) []ScrapedAdmissionCheckState {
	if len(in) == 0 {
		return nil
	}
	out := make([]ScrapedAdmissionCheckState, 0, len(in))
	for i := range in {
		ac := &in[i]
		entry := ScrapedAdmissionCheckState{
			Name:  string(ac.Name),
			State: string(ac.State),
		}
		if !ac.LastTransitionTime.IsZero() {
			t := metav1.NewTime(ac.LastTransitionTime.Time.UTC())
			entry.LastTransitionTime = &t
		}
		out = append(out, entry)
	}
	return out
}

func (s *Scraper) buildExecTimeEventLocked(p execTimeEventParams) ExecutionTimeEvent {
	st := p.st
	var podSetAssignments []kueuev1beta2.PodSetAssignment
	if len(st.podSetAssignments) > 0 {
		podSetAssignments = st.podSetAssignments
	}
	var unhealthyNodes []string
	if len(st.unhealthyNodes) > 0 {
		unhealthyNodes = slices.Clone(st.unhealthyNodes)
	}
	var nominated []string
	if len(st.nominatedClusterNames) > 0 {
		nominated = slices.Clone(st.nominatedClusterNames)
	}
	var admissionChecks []ScrapedAdmissionCheckState
	if len(st.admissionChecks) > 0 {
		admissionChecks = slices.Clone(st.admissionChecks)
	}
	return ExecutionTimeEvent{
		Timestamp:     p.now,
		EventType:     p.eventType,
		ClusterName:   s.cfg.ClusterName,
		WorkloadState: p.wlState,
		Payload: ExecutionTimePayload{
			ExecutionType:             p.execType,
			WorkloadName:              s.hasher.HashName(st.rawWorkloadName),
			WorkloadUID:               s.hasher.HashName(st.rawWorkloadUID),
			Namespace:                 hashKindName(s.hasher, "Namespace", st.namespace),
			OwnerKind:                 st.rawOwnerKind,
			OwnerName:                 s.hasher.HashNameForKind(st.rawOwnerKind, st.rawOwnerName),
			OwnerAPIVersion:           st.rawOwnerAPIVersion,
			LocalQueueName:            hashKindName(s.hasher, "LocalQueue", st.localQueueName),
			ClusterQueueName:          hashKindName(s.hasher, "ClusterQueue", st.clusterQueueName),
			AssignedClusterName:       st.assignedClusterName,
			NominatedClusterNames:     nominated,
			MultiKueueOrigin:          st.multiKueueOrigin,
			MultiKueueOriginUID:       s.hasher.HashName(st.rawMultiKueueOriginUID),
			PrebuiltWorkloadName:      s.hasher.HashName(st.rawPrebuiltWorkloadName),
			AdmissionChecks:           admissionChecks,
			PriorityClassName:         st.priorityClassName,
			Priority:                  st.priority,
			PodSetAssignments:         podSetAssignments,
			UnhealthyNodes:            unhealthyNodes,
			CreationTime:              st.creationTime,
			AdmittedTime:              metav1.NewTime(p.admittedAt),
			EndTime:                   p.endTime,
			ExecutionDurationSeconds:  p.durSec,
			ExecutionDuration:         p.durStr,
			Preempted:                 p.preempted,
			PreemptionCount:           st.preemptionCount,
			InterruptionReason:        p.interruptReason,
			InterruptionCount:         st.interruptionCount,
			TrueDurationSeconds:       st.trueDurationSeconds,
			MissingDurationMultiplier: st.missingDurationMultiplier,
			Reason:                    p.reason,
			Message:                   p.message,
		},
	}
}

func (s *Scraper) handleDeletedWorkloadKeyLocked(key string, deletionTime *metav1.Time, now time.Time) *ExecutionTimeEvent {
	ownerRef, hasOwnerRef := s.workloadToOwner[key]
	st, hasSt := s.workloadStates[key]
	memberKeys := s.workloadOwnerKeys[key]

	var delEv *ExecutionTimeEvent
	if hasSt && !st.recordedFull && !st.recordedTerminalFailure && st.currentlyAdmitted && !st.currentAdmittedTime.IsZero() {
		admittedAt := st.currentAdmittedTime
		delEnd := now
		if deletionTime != nil && !deletionTime.IsZero() {
			cand := deletionTime.Time.UTC()
			if !cand.Before(admittedAt) && !cand.After(now) {
				delEnd = cand
			}
		}
		durSec := delEnd.Sub(admittedAt).Seconds()
		if durSec < 0 {
			durSec = 0
		}
		durStr := time.Duration(durSec * float64(time.Second)).Round(time.Millisecond).String()
		endMeta := metav1.NewTime(delEnd)
		st.interruptionCount++
		st.currentlyAdmitted = false
		st.currentAdmittedTime = time.Time{}

		ev := s.buildExecTimeEventLocked(execTimeEventParams{
			now:             now,
			eventType:       ExecutionEventPartial,
			wlState:         WorkloadStateNotAdmitted,
			execType:        "Partial",
			st:              st,
			admittedAt:      admittedAt,
			endTime:         &endMeta,
			durSec:          &durSec,
			durStr:          durStr,
			preempted:       false,
			interruptReason: InterruptionReasonDeleted,
			reason:          "WorkloadDeleted",
			message:         "Workload object was deleted while admitted and executing",
		})
		delEv = &ev
	}

	delete(s.workloadStates, key)
	delete(s.workloadToOwner, key)
	delete(s.workloadOwnerKeys, key)
	delete(s.workloadOrigin, key)
	delete(s.workloadIsTAS, key)
	delete(s.workloadPodSets, key)

	ns, rawWlName, hasSlash := strings.Cut(key, "/")
	if hasOwnerRef && hasSlash && ownerRef.kind != "" && ownerRef.name != "" {
		oKey := ownerRef.kind + "/" + ns + "/" + ownerRef.name
		curWl := s.ownerToWorkload[oKey]
		ownerMatchedWl := curWl == "" || curWl == rawWlName
		if ownerRef.podName != "" {
			pKey := ns + "/" + ownerRef.podName
			if s.ownerToWorkload["Pod/"+pKey] == rawWlName {
				delete(s.ownerToWorkload, "Pod/"+pKey)
			}
			s.cleanupPodOwnershipLocked(pKey)
		}
		switch ownerRef.kind {
		case "Deployment":
			if wlMap, ok := s.deploymentWlStates[oKey]; ok {
				delete(wlMap, rawWlName)
				s.recomputeDeploymentOwnerStateLocked(oKey)
			}
			if ownerMatchedWl {
				delete(s.ownerToWorkload, oKey)
				for remWl := range s.deploymentWlStates[oKey] {
					s.ownerToWorkload[oKey] = remWl
					break
				}
			}
			if len(s.deploymentWlStates[oKey]) == 0 {
				delete(s.ownerMultiKueue, oKey)
			}
		case "LeaderWorkerSet":
			if wlMap, ok := s.lwsWlStates[oKey]; ok {
				delete(wlMap, rawWlName)
				s.recomputeGroupOwnerStateLocked(s.lwsWlStates, oKey)
			}
			if ownerMatchedWl {
				delete(s.ownerToWorkload, oKey)
				for remWl := range s.lwsWlStates[oKey] {
					s.ownerToWorkload[oKey] = remWl
					break
				}
			}
			if len(s.lwsWlStates[oKey]) == 0 {
				delete(s.ownerMultiKueue, oKey)
			}
		default:
			if ownerMatchedWl {
				delete(s.ownerToWorkload, oKey)
				delete(s.ownerStates, oKey)
				delete(s.ownerMultiKueue, oKey)
			}
		}
	}
	if hasSlash {
		for _, mk := range memberKeys {
			if s.ownerToWorkload[mk] == rawWlName {
				delete(s.ownerToWorkload, mk)
			}
		}
	}
	return delEv
}

// sanitizeConditionMessage redacts free-form Kubernetes/Kueue condition messages completely
// when --hash-names is enabled and scrubs URLs, IPv4 addresses, and tokens even when disabled.
func (s *Scraper) sanitizeConditionMessage(msg string) string {
	return scrubConditionMessage(msg, s.hasher)
}

// parsePositiveFloat parses a positive, finite float with an optional trailing "s"; it returns nil otherwise.
func parsePositiveFloat(raw string) *float64 {
	raw = strings.TrimSuffix(strings.TrimSpace(raw), "s")
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return nil
	}
	return &v
}

func parsePositiveFloatAnnotation(ann map[string]string, key string) *float64 {
	if len(ann) == 0 {
		return nil
	}
	return parsePositiveFloat(ann[key])
}

func extractPositiveFloatAnnotationFromPayload(payload any, key string) *float64 {
	m, ok := payload.(map[string]any)
	if !ok {
		return nil
	}
	meta, ok := m["metadata"].(map[string]any)
	if !ok {
		return nil
	}
	ann, ok := meta["annotations"].(map[string]any)
	if !ok {
		return nil
	}
	val, ok := ann[key]
	if !ok || val == nil {
		return nil
	}
	strVal, ok := val.(string)
	if !ok {
		return nil
	}
	return parsePositiveFloat(strVal)
}

// flushInFlightWorkloadsAsPartial emits PartialExecution (interruptionReason="ScrapeEnded")
// for any Workload that was Admitted and still running when scraping terminated, so downstream
// replay knows the observed elapsed duration up to scrape cutoff and can scale/override it.
func (s *Scraper) flushInFlightWorkloadsAsPartial(shutdownTime time.Time) {
	if s.execTimeLog == nil {
		return
	}
	now := shutdownTime.UTC()
	var (
		events []ExecutionTimeEvent
		seq    uint64
		hasSeq bool
	)

	s.mu.Lock()
	keys := make([]string, 0, len(s.workloadStates))
	for k := range s.workloadStates {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		st := s.workloadStates[k]
		if st == nil || st.recordedFull || st.recordedTerminalFailure || !st.currentlyAdmitted || st.currentAdmittedTime.IsZero() {
			continue
		}
		partialKey := "ScrapeEnded/" + st.currentAdmittedTime.Format(time.RFC3339Nano)
		if st.recordedPartialKeys[partialKey] {
			continue
		}
		st.recordedPartialKeys[partialKey] = true
		st.interruptionCount++

		if ref, ok := s.workloadToOwner[k]; ok && ref.kind != "" && ref.name != "" {
			ownerKey := ref.kind + "/" + st.namespace + "/" + ref.name
			if wfSt, ok := s.workflowStates[ownerKey]; ok {
				if st.trueDurationSeconds == nil {
					st.trueDurationSeconds = extractPositiveFloatAnnotationFromPayload(wfSt.lastPayload, "kueue-optimizer.gke.io/true-execution-time-seconds")
				}
				if st.missingDurationMultiplier == nil {
					st.missingDurationMultiplier = extractPositiveFloatAnnotationFromPayload(wfSt.lastPayload, "kueue-optimizer.gke.io/missing-duration-multiplier")
				}
			}
		}

		durSec := now.Sub(st.currentAdmittedTime).Seconds()
		if durSec < 0 {
			durSec = 0
		}
		durStr := time.Duration(durSec * float64(time.Second)).Round(time.Millisecond).String()
		endMeta := metav1.NewTime(now)

		events = append(events, s.buildExecTimeEventLocked(execTimeEventParams{
			now:             now,
			eventType:       ExecutionEventPartial,
			wlState:         WorkloadStateAdmitted,
			execType:        "Partial",
			st:              st,
			admittedAt:      st.currentAdmittedTime,
			endTime:         &endMeta,
			durSec:          &durSec,
			durStr:          durStr,
			preempted:       false,
			interruptReason: InterruptionReasonScrapeEnded,
			reason:          InterruptionReasonScrapeEnded,
			message:         "Workload was still admitted and executing when cluster-scraper stopped",
		}))
	}
	if len(events) > 0 {
		seq = s.allocExecTimeSeqLocked()
		hasSeq = true
	}
	s.mu.Unlock()

	if hasSeq {
		s.commitExecTimeEvents(seq, "ScrapeEnded partial execution event", events)
	}
}

func compareMetaOrder(a, b metav1.Object) bool {
	ta := a.GetCreationTimestamp().Time
	tb := b.GetCreationTimestamp().Time
	if !ta.Equal(tb) {
		return ta.Before(tb)
	}
	if a.GetNamespace() != b.GetNamespace() {
		return a.GetNamespace() < b.GetNamespace()
	}
	return a.GetName() < b.GetName()
}

func (s *Scraper) emitInitialWorkloads(items []kueuev1beta2.Workload, now time.Time) {
	for i := range items {
		wl := &items[i]
		if apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueuev1beta2.WorkloadFinished) {
			key := wl.Namespace + "/" + wl.Name
			s.mu.Lock()
			s.preFinishedWorkloads[key] = string(wl.UID)
			s.mu.Unlock()
			continue
		}
		s.handleWorkloadWatchEventAt(watch.Added, wl, now)
	}
}

func (s *Scraper) syncInitialWorkloads(ctx context.Context, now time.Time) string {
	if s.kueueClient == nil || ctx.Err() != nil {
		return ""
	}
	list, err := s.kueueClient.KueueV1beta2().Workloads("").List(ctx, metav1.ListOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			log.Printf("WARN failed to list Kueue Workloads at startup: %v", err)
		}
		return ""
	}
	sort.Slice(list.Items, func(i, j int) bool {
		return compareMetaOrder(&list.Items[i], &list.Items[j])
	})
	s.emitInitialWorkloads(list.Items, now)
	return listRVOrZero(list.ResourceVersion)
}
