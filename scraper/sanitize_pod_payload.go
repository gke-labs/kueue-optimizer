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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	resourcehelper "k8s.io/component-helpers/resource"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

func extractLabelOrAnnotation(obj metav1.Object, key string) string {
	if obj == nil {
		return ""
	}
	if labels := obj.GetLabels(); labels != nil {
		if v := strings.TrimSpace(labels[key]); v != "" {
			return v
		}
	}
	if ann := obj.GetAnnotations(); ann != nil {
		if v := strings.TrimSpace(ann[key]); v != "" {
			return v
		}
	}
	return ""
}

// ExtractLocalQueueName returns the Kueue LocalQueue name from labels or annotations on obj.
func ExtractLocalQueueName(obj metav1.Object) string {
	return extractLabelOrAnnotation(obj, KueueQueueLabel)
}

// ExtractDeploymentLocalQueueName returns the Kueue LocalQueue name from a Deployment's
// metadata or its PodTemplateSpec metadata.
func ExtractDeploymentLocalQueueName(deploy *appsv1.Deployment) string {
	if deploy == nil {
		return ""
	}
	if lq := ExtractLocalQueueName(deploy); lq != "" {
		return lq
	}
	return ExtractLocalQueueName(&deploy.Spec.Template.ObjectMeta)
}

// ExtractPrebuiltWorkloadName returns kueue.x-k8s.io/prebuilt-workload-name from labels or annotations.
func ExtractPrebuiltWorkloadName(obj metav1.Object) string {
	return extractLabelOrAnnotation(obj, KueuePrebuiltWorkloadLabel)
}

// ExtractMultiKueueOrigin returns kueue.x-k8s.io/multikueue-origin from labels or annotations.
func ExtractMultiKueueOrigin(obj metav1.Object) string {
	return extractLabelOrAnnotation(obj, KueueMultiKueueOriginLabel)
}

// ExtractMultiKueueOriginUID returns kueue.x-k8s.io/multikueue-origin-uid from annotations or labels.
func ExtractMultiKueueOriginUID(obj metav1.Object) string {
	if obj == nil {
		return ""
	}
	if ann := obj.GetAnnotations(); ann != nil {
		if v := strings.TrimSpace(ann[KueueMultiKueueOriginUIDAnnotation]); v != "" {
			return v
		}
	}
	if labels := obj.GetLabels(); labels != nil {
		if v := strings.TrimSpace(labels[KueueMultiKueueOriginUIDAnnotation]); v != "" {
			return v
		}
	}
	return ""
}

// ExtractPodGroupName returns kueue.x-k8s.io/pod-group-name from annotations first (Kueue v0.18+) then labels.
func ExtractPodGroupName(obj metav1.Object) string {
	if obj == nil {
		return ""
	}
	if ann := obj.GetAnnotations(); ann != nil {
		if v := strings.TrimSpace(ann[KueuePodGroupNameLabel]); v != "" {
			return v
		}
	}
	if labels := obj.GetLabels(); labels != nil {
		if v := strings.TrimSpace(labels[KueuePodGroupNameLabel]); v != "" {
			return v
		}
	}
	return ""
}

// IsKueueManagedDeployment returns true if the Deployment (or its PodTemplateSpec)
// is marked to be scheduled with Kueue regardless of namespace.
func IsKueueManagedDeployment(deploy *appsv1.Deployment) bool {
	if deploy == nil {
		return false
	}
	if ExtractDeploymentLocalQueueName(deploy) != "" {
		return true
	}
	if (deploy.Labels != nil && deploy.Labels[KueueManagedLabel] == "true") ||
		(deploy.Spec.Template.Labels != nil && deploy.Spec.Template.Labels[KueueManagedLabel] == "true") {
		return true
	}
	return false
}

// IsKueueManagedPod returns true if the Pod is marked to be scheduled with Kueue.
func IsKueueManagedPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if ExtractLocalQueueName(pod) != "" {
		return true
	}
	if pod.Labels != nil && pod.Labels[KueueManagedLabel] == "true" {
		return true
	}
	for _, g := range pod.Spec.SchedulingGates {
		if g.Name == KueueAdmissionGateName || g.Name == KueueTopologyGateName {
			return true
		}
	}
	return false
}

func hasParentWorkflowOwner(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for _, ref := range pod.OwnerReferences {
		if parentWorkflowKinds[ref.Kind] {
			return true
		}
	}
	if pod.Annotations != nil && pod.Annotations[KueueSuspendedByParentAnnot] != "" {
		return true
	}
	if pod.Labels != nil {
		if pod.Labels["job-name"] != "" ||
			pod.Labels["batch.kubernetes.io/job-name"] != "" ||
			pod.Labels["jobset.sigs.k8s.io/jobset-name"] != "" ||
			pod.Labels["leaderworkerset.sigs.k8s.io/name"] != "" ||
			pod.Labels["ray.io/cluster"] != "" {
			return true
		}
	}
	return false
}

// IsStandaloneKueuePod returns true if the Pod is marked to be scheduled with Kueue
// AND does not belong to any of the higher-level workflow APIs (Job, JobSet,
// LeaderWorkerSet, Deployment, RayJob, RayCluster).
func IsStandaloneKueuePod(pod *corev1.Pod) bool {
	if !IsKueueManagedPod(pod) {
		return false
	}
	return !hasParentWorkflowOwner(pod)
}

// IsTerminalPod returns true if the Pod has reached a terminal phase (Succeeded or Failed).
func IsTerminalPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
}

// IsScheduledAndRunningPod returns true if the pod has been bound onto a node and has not
// terminated or begun deletion. Including bound PodPending pods (e.g. ContainerCreating while
// pulling images in vanilla Kubernetes) ensures t0 node occupancy and Kueue quota sync match
// kube-scheduler's actual node allocation.
func IsScheduledAndRunningPod(pod *corev1.Pod) bool {
	if pod == nil || pod.Spec.NodeName == "" {
		return false
	}
	if pod.DeletionTimestamp != nil && !pod.DeletionTimestamp.IsZero() {
		return false
	}
	if IsTerminalPod(pod) {
		return false
	}
	return pod.Status.Phase == corev1.PodRunning || pod.Status.Phase == corev1.PodPending || pod.Status.Phase == ""
}

// ExtractPodEndTime extracts the timestamp when a Pod released its node resources: the latest main
// container Terminated.FinishedAt once all main containers have terminated, falling back to the
// watch/scrape observation time when main containers have not all terminated yet. InitContainerStatuses
// (which finish at pod startup) and DeletionTimestamp (which Kubernetes sets to request time +
// terminationGracePeriodSeconds) are intentionally ignored.
func ExtractPodEndTime(pod *corev1.Pod, fallback time.Time) time.Time {
	if pod == nil || len(pod.Status.ContainerStatuses) == 0 {
		return fallback.UTC()
	}
	var latest time.Time
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Terminated == nil || cs.State.Terminated.FinishedAt.IsZero() {
			return fallback.UTC()
		}
		t := cs.State.Terminated.FinishedAt.Time.UTC()
		if t.After(latest) {
			latest = t
		}
	}
	if !latest.IsZero() {
		return latest
	}
	return fallback.UTC()
}

// ComputePodResourceRequest returns the effective resource requests of the pod spec,
// computed with resource.PodRequests, the helper kube-scheduler uses. Because a sidecar
// (an init container with restartPolicy Always) keeps running once started, it adds to
// the containers and to the init containers listed after it, but not to those before it.
func ComputePodResourceRequest(pod *corev1.Pod) corev1.ResourceList {
	if pod == nil {
		return corev1.ResourceList{}
	}
	reqs := resourcehelper.PodRequests(pod, resourcehelper.PodResourcesOptions{ExcludeOverhead: true})
	if reqs == nil {
		reqs = corev1.ResourceList{}
	}

	// Add the overhead here so zero entries are skipped. reqs may hold the pod's own
	// pod-level quantities, so add to a copy rather than to them.
	for rName, qty := range pod.Spec.Overhead {
		if !qty.IsZero() {
			cur := reqs[rName].DeepCopy()
			cur.Add(qty)
			reqs[rName] = cur
		}
	}
	return reqs
}

// ExtractPodSchedulingTime extracts the timestamp when the Pod was scheduled (from the PodScheduled condition),
// falling back to Status.StartTime or CreationTimestamp if the condition is absent.
func ExtractPodSchedulingTime(pod *corev1.Pod) *metav1.Time {
	if pod == nil {
		return nil
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() {
			t := metav1.NewTime(cond.LastTransitionTime.Time.UTC())
			return &t
		}
	}
	if pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() {
		t := metav1.NewTime(pod.Status.StartTime.Time.UTC())
		return &t
	}
	if !pod.CreationTimestamp.IsZero() {
		t := metav1.NewTime(pod.CreationTimestamp.Time.UTC())
		return &t
	}
	return nil
}

// PodWorkloadLinkage holds raw (unhashed) Kueue workload and workflow owner identifiers
// resolved for a scheduled/running Pod before HMAC-SHA256 name hashing is applied.
type PodWorkloadLinkage struct {
	RawWorkloadName  string
	OwnerKind        string
	RawOwnerName     string
	PodSetName       string
	IsTAS            bool
	MultiKueueOrigin string
}

var tasPodAnnotations = [5]string{
	KueuePodSetRequiredTopologyAnnot,
	KueuePodSetPreferredTopologyAnnot,
	KueuePodSetUnconstrainedTopologyAnnot,
	KueuePodSetSliceRequiredTopologyAnnot,
	KueuePodSetSliceConstraintsAnnot,
}

// IsTASPod returns true if the Pod carries any Kueue Topology-Aware Scheduling annotation or gate.
func IsTASPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if pod.Annotations != nil {
		for _, k := range tasPodAnnotations {
			if pod.Annotations[k] != "" {
				return true
			}
		}
	}
	for _, g := range pod.Spec.SchedulingGates {
		if g.Name == KueueTopologyGateName {
			return true
		}
	}
	return false
}

// SanitizePodSetAssignments returns a deep copy of Kueue PodSetAssignments with user-chosen
// PodSet names hashed via HashPodSetName, denied cloud/cluster topology levels stripped, and
// any sensitive topology domain label values hashed via hasher so node labels, JobSet/Ray specs,
// and topology assignments stay consistent.
func SanitizePodSetAssignments(in []kueuev1beta2.PodSetAssignment, hasher SensitiveDataHasher) []kueuev1beta2.PodSetAssignment {
	return SanitizePodSetAssignmentsForPodGroup(in, false, hasher)
}

// SanitizePodSetAssignmentsForPodGroup sanitizes PodSetAssignments while preserving 8-char hex
// Kueue PodGroup role-hash PodSet names strictly when isPodGroup is true.
func SanitizePodSetAssignmentsForPodGroup(in []kueuev1beta2.PodSetAssignment, isPodGroup bool, hasher SensitiveDataHasher) []kueuev1beta2.PodSetAssignment {
	if len(in) == 0 {
		return nil
	}
	hasher = effectiveHasher(hasher)
	fullAnon := isFullAnonymization(hasher)
	out := make([]kueuev1beta2.PodSetAssignment, len(in))
	for i := range in {
		out[i] = *in[i].DeepCopy()
		rawName := string(out[i].Name)
		if !(isPodGroup && isLowerHex8(rawName)) {
			out[i].Name = kueuev1beta2.PodSetReference(hasher.HashPodSetName(rawName))
		}
		if fullAnon && len(out[i].Flavors) > 0 {
			for resName, flvName := range out[i].Flavors {
				if flvName != "" {
					out[i].Flavors[resName] = kueuev1beta2.ResourceFlavorReference(hashKindName(hasher, "ResourceFlavor", string(flvName)))
				}
			}
		}
		ta := out[i].TopologyAssignment
		if ta == nil {
			continue
		}
		// Strip any denied cloud/cluster topology levels while maintaining len(valuesPerLevel) == len(levels).
		keptIndices := make([]int, 0, len(ta.Levels))
		hasDeniedLevel := false
		for lIdx, lvl := range ta.Levels {
			if deniedNodeLabelKeys[strings.ToLower(lvl)] {
				hasDeniedLevel = true
				continue
			}
			keptIndices = append(keptIndices, lIdx)
		}
		if hasDeniedLevel {
			if len(keptIndices) == 0 {
				out[i].TopologyAssignment = nil
				continue
			}
			newLevels := make([]string, len(keptIndices))
			for ni, oi := range keptIndices {
				newLevels[ni] = ta.Levels[oi]
			}
			ta.Levels = newLevels
			for sIdx := range ta.Slices {
				sl := &ta.Slices[sIdx]
				newVals := make([]kueuev1beta2.TopologyAssignmentSliceLevelValues, 0, len(keptIndices))
				for _, oi := range keptIndices {
					if oi < len(sl.ValuesPerLevel) {
						newVals = append(newVals, sl.ValuesPerLevel[oi])
					}
				}
				sl.ValuesPerLevel = newVals
			}
		}
		for sIdx := range ta.Slices {
			sl := &ta.Slices[sIdx]
			for lIdx := range sl.ValuesPerLevel {
				if lIdx >= len(ta.Levels) {
					continue
				}
				lowerLvl := strings.ToLower(ta.Levels[lIdx])
				lv := &sl.ValuesPerLevel[lIdx]
				if lv.Universal != nil {
					if sanitized := sanitizeInfraKeyValue(hasher, lowerLvl, *lv.Universal, fullAnon); sanitized != *lv.Universal {
						lv.Universal = &sanitized
					}
				}
				if lv.Individual != nil {
					var pfx, sfx string
					if lv.Individual.Prefix != nil {
						pfx = *lv.Individual.Prefix
					}
					if lv.Individual.Suffix != nil {
						sfx = *lv.Individual.Suffix
					}
					keyMatches := hasher.ShouldHashLabel(lowerLvl)
					anyMatched := keyMatches
					if !anyMatched && fullAnon {
						for _, r := range lv.Individual.Roots {
							full := pfx + r + sfx
							if anonVal, handled := sanitizeEntityRefLabelValue(hasher, lowerLvl, full, fullAnon, false); handled && anonVal != full {
								anyMatched = true
								break
							}
							if !isUserAllowPlainLabel(hasher, lowerLvl) && !isProtectedValueMatchingDisabledKey(lowerLvl) && isProtectedValue(hasher, full) {
								anyMatched = true
								break
							}
						}
					}
					if anyMatched {
						hashedRoots := make([]string, len(lv.Individual.Roots))
						for rIdx, r := range lv.Individual.Roots {
							full := pfx + r + sfx
							if fullAnon {
								if anonVal, handled := sanitizeEntityRefLabelValue(hasher, lowerLvl, full, fullAnon, false); handled {
									hashedRoots[rIdx] = anonVal
									continue
								}
							}
							if keyMatches || (!isUserAllowPlainLabel(hasher, lowerLvl) && !isProtectedValueMatchingDisabledKey(lowerLvl) && isProtectedValue(hasher, full)) {
								hashedRoots[rIdx] = hasher.HashName(full)
							} else {
								hashedRoots[rIdx] = full
							}
						}
						lv.Individual.Prefix = nil
						lv.Individual.Suffix = nil
						lv.Individual.Roots = hashedRoots
					}
				}
			}
		}
		for lIdx := range ta.Levels {
			ta.Levels[lIdx] = hashLabelKeyIfNeeded(hasher, ta.Levels[lIdx])
		}
	}
	return out
}

// BuildScrapedPodPayload constructs the strictly-scoped ScrapedPodPayload for infra.json.
func BuildScrapedPodPayload(pod *corev1.Pod, firstNoticeTime time.Time, deletionTime *time.Time, hasher SensitiveDataHasher) ScrapedPodPayload {
	return BuildScrapedPodPayloadWithLinkage(pod, firstNoticeTime, deletionTime, PodWorkloadLinkage{}, hasher)
}

func buildScrapedPodPayloadWithMetrics(
	pod *corev1.Pod,
	reqs corev1.ResourceList,
	schedTime *metav1.Time,
	firstNoticeTime time.Time,
	deletionTime *time.Time,
	linkage PodWorkloadLinkage,
	hasher SensitiveDataHasher,
) ScrapedPodPayload {
	if pod == nil {
		return ScrapedPodPayload{}
	}
	hasher = effectiveHasher(hasher)
	var delTime *metav1.Time
	if deletionTime != nil && !deletionTime.IsZero() {
		t := metav1.NewTime(deletionTime.UTC())
		delTime = &t
	}
	var wlName, ownerName string
	if linkage.RawWorkloadName != "" {
		wlName = hasher.HashName(linkage.RawWorkloadName)
	}
	if linkage.RawOwnerName != "" {
		ownerName = hasher.HashNameForKind(linkage.OwnerKind, linkage.RawOwnerName)
	}
	podSetName := linkage.PodSetName
	if !(linkage.OwnerKind == "PodGroup" && isLowerHex8(podSetName)) {
		podSetName = hasher.HashPodSetName(podSetName)
	}
	return ScrapedPodPayload{
		APIVersion:       "v1",
		Kind:             "Pod",
		Name:             hasher.HashName(pod.Name),
		Namespace:        hashKindName(hasher, "Namespace", pod.Namespace),
		Placement:        hashKindName(hasher, "Node", pod.Spec.NodeName),
		ResourceRequest:  reqs,
		SchedulingTime:   schedTime,
		FirstNoticeTime:  metav1.NewTime(firstNoticeTime.UTC()),
		DeletionTime:     delTime,
		WorkloadName:     wlName,
		OwnerKind:        linkage.OwnerKind,
		OwnerName:        ownerName,
		PodSetName:       podSetName,
		IsTAS:            linkage.IsTAS,
		MultiKueueOrigin: linkage.MultiKueueOrigin,
	}
}

// BuildScrapedPodPayloadWithLinkage constructs ScrapedPodPayload including optional sanitized
// Kueue Workload and top-level workflow owner linkage for t0 pod-to-quota synchronization.
func BuildScrapedPodPayloadWithLinkage(
	pod *corev1.Pod,
	firstNoticeTime time.Time,
	deletionTime *time.Time,
	linkage PodWorkloadLinkage,
	hasher SensitiveDataHasher,
) ScrapedPodPayload {
	if pod == nil {
		return ScrapedPodPayload{}
	}
	return buildScrapedPodPayloadWithMetrics(
		pod,
		ComputePodResourceRequest(pod),
		ExtractPodSchedulingTime(pod),
		firstNoticeTime,
		deletionTime,
		linkage,
		hasher,
	)
}
