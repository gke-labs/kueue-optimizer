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

package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

// ProtectedPrereqInfraKinds are never deleted during replay so delayed arrivals and end-of-run metrics remain readable.
var ProtectedPrereqInfraKinds = map[string]bool{
	"Namespace":             true,
	"PriorityClass":         true,
	"WorkloadPriorityClass": true,
	"RuntimeClass":          true,
	"Topology":              true,
}

// DeferredQueueInfraKinds are deleted only after all workloads depending on them have finished.
var DeferredQueueInfraKinds = map[string]bool{
	"LocalQueue":     true,
	"ClusterQueue":   true,
	"ResourceFlavor": true,
	"Cohort":         true,
}

var nodeResourceAnnotations = []string{
	"kueue-optimizer.gke.io/node-cpu",
	"kueue-optimizer.gke.io/node-memory",
	"kueue-optimizer.gke.io/node-pods",
	"kueue-optimizer.gke.io/node-accel-resource",
	"kueue-optimizer.gke.io/node-accel-count",
	"kueue-optimizer.gke.io/node-extra-resources",
}

// PodToleratesTaint returns true if podSpec's tolerations match taint.
//
// When requireIndefiniteNoExecute is true and taint has effect == "NoExecute", finite
// tolerationSeconds (including Kubernetes's DefaultTolerationSeconds: 300) does NOT grant
// immunity during immediate NoExecute eviction simulation under compressed replay time.
func PodToleratesTaint(podSpec *corev1.PodSpec, taint *corev1.Taint, requireIndefiniteNoExecute bool) bool {
	if podSpec == nil || taint == nil {
		return false
	}
	for i := range podSpec.Tolerations {
		tol := &podSpec.Tolerations[i]
		if tol.Effect != "" && tol.Effect != taint.Effect {
			continue
		}
		var keyValOK bool
		switch tol.Operator {
		case corev1.TolerationOpExists:
			keyValOK = tol.Key == "" || tol.Key == taint.Key
		case "", corev1.TolerationOpEqual:
			keyValOK = tol.Key == taint.Key && tol.Value == taint.Value
		}
		if !keyValOK {
			continue
		}
		if requireIndefiniteNoExecute && taint.Effect == corev1.TaintEffectNoExecute && tol.TolerationSeconds != nil {
			continue
		}
		return true
	}
	return false
}

func podToleratesAllNoExecuteTaints(podSpec *corev1.PodSpec, noExecuteTaints []corev1.Taint) bool {
	for i := range noExecuteTaints {
		if !PodToleratesTaint(podSpec, &noExecuteTaints[i], true) {
			return false
		}
	}
	return true
}

type podStatusFailPatchBody struct {
	Phase             corev1.PodPhase          `json:"phase"`
	Reason            string                   `json:"reason"`
	Message           string                   `json:"message"`
	Conditions        []corev1.PodCondition    `json:"conditions"`
	ContainerStatuses []corev1.ContainerStatus `json:"containerStatuses"`
}

type podStatusFailPatch struct {
	Status podStatusFailPatchBody `json:"status"`
}

// FailPodsBoundToNode transitions active non-terminal Pods bound to nodeName to phase=Failed.
func FailPodsBoundToNode(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	allowedNamespaces map[string]bool,
	nodeName, reason, message string,
	noExecuteTaints []corev1.Taint,
	failedPodKeysOut map[[2]string]bool,
) (int, error) {
	if client == nil || client.Clientset() == nil {
		return 0, fmt.Errorf("List pods bound to Node '%s': chamber client is nil", nodeName)
	}
	reqCtx := ensureContext(ctx)
	podList, err := client.Clientset().CoreV1().Pods(metav1.NamespaceAll).List(reqCtx, metav1.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("spec.nodeName", nodeName).String(),
	})
	if err != nil {
		return 0, fmt.Errorf("List pods bound to Node '%s': %w", nodeName, err)
	}
	if podList == nil || len(podList.Items) == 0 {
		return 0, nil
	}
	nowTime := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	failedCount := 0
	for i := range podList.Items {
		pod := &podList.Items[i]
		ns := pod.Namespace
		if ns == "" {
			ns = schema.DefaultNamespace
		}
		pName := pod.Name
		if pName == "" || (len(allowedNamespaces) > 0 && !allowedNamespaces[ns]) {
			continue
		}
		if pod.DeletionTimestamp != nil {
			continue
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if len(noExecuteTaints) > 0 && podToleratesAllNoExecuteTaints(&pod.Spec, noExecuteTaints) {
			continue
		}
		startTime := nowTime
		if pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() {
			startTime = *pod.Status.StartTime
		}
		cStatuses := make([]corev1.ContainerStatus, 0, len(pod.Spec.Containers))
		for _, c := range pod.Spec.Containers {
			cName := c.Name
			if cName == "" {
				cName = "pause"
			}
			cImg := c.Image
			if cImg == "" {
				cImg = schema.DefaultPauseImage
			}
			cStatuses = append(cStatuses, corev1.ContainerStatus{
				Name:         cName,
				Image:        cImg,
				Ready:        false,
				Started:      ptr.To(false),
				RestartCount: 0,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:   137,
						Reason:     reason,
						Message:    message,
						StartedAt:  startTime,
						FinishedAt: nowTime,
					},
				},
			})
		}
		payload, mErr := json.Marshal(podStatusFailPatch{
			Status: podStatusFailPatchBody{
				Phase:   corev1.PodFailed,
				Reason:  reason,
				Message: message,
				Conditions: []corev1.PodCondition{
					{Type: corev1.PodInitialized, Status: corev1.ConditionTrue, LastTransitionTime: nowTime},
					{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: nowTime},
					{Type: corev1.PodReady, Status: corev1.ConditionFalse, Reason: reason, LastTransitionTime: nowTime},
					{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, Reason: reason, LastTransitionTime: nowTime},
				},
				ContainerStatuses: cStatuses,
			},
		})
		if mErr != nil {
			return failedCount, fmt.Errorf("Fail bound Pod '%s/%s' on Node '%s': %w", ns, pName, nodeName, mErr)
		}
		_, patchErr := client.Clientset().CoreV1().Pods(ns).Patch(reqCtx, pName, types.MergePatchType, payload, metav1.PatchOptions{}, "status")
		if k8sclient.IsStatusNotFound(patchErr) {
			continue
		}
		if patchErr != nil {
			return failedCount, fmt.Errorf("Fail bound Pod '%s/%s' on Node '%s': %w", ns, pName, nodeName, patchErr)
		}
		failedCount++
		if failedPodKeysOut != nil {
			failedPodKeysOut[[2]string{ns, pName}] = true
		}
	}
	return failedCount, nil
}

// NodeStatusResourcePatch carries optional Node /status allocatable, capacity, and nodeInfo fields
// for RFC 7396 JSON merge-patch updates. Nil quantity pointers emit explicit JSON null to remove keys.
type NodeStatusResourcePatch struct {
	Allocatable map[corev1.ResourceName]*resource.Quantity `json:"allocatable,omitempty"`
	Capacity    map[corev1.ResourceName]*resource.Quantity `json:"capacity,omitempty"`
	NodeInfo    *k8sclient.NodeSystemInfoPatch             `json:"nodeInfo,omitempty"`
}

type nodeStatusPatchBody struct {
	Allocatable map[corev1.ResourceName]*resource.Quantity `json:"allocatable,omitempty"`
	Capacity    map[corev1.ResourceName]*resource.Quantity `json:"capacity,omitempty"`
	NodeInfo    *k8sclient.NodeSystemInfoPatch             `json:"nodeInfo,omitempty"`
	Conditions  []corev1.NodeCondition                     `json:"conditions,omitempty"`
	Phase       corev1.NodePhase                           `json:"phase,omitempty"`
}

type nodeStatusPatch struct {
	Status nodeStatusPatchBody `json:"status"`
}

func applyNodeStatusPatch(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	nodeName string,
	body nodeStatusPatchBody,
	extraStatus *NodeStatusResourcePatch,
	ignoreNotFound bool,
	reqContext string,
) (bool, error) {
	if extraStatus != nil {
		if len(extraStatus.Allocatable) > 0 {
			body.Allocatable = extraStatus.Allocatable
		}
		if len(extraStatus.Capacity) > 0 {
			body.Capacity = extraStatus.Capacity
		}
		if extraStatus.NodeInfo != nil {
			body.NodeInfo = extraStatus.NodeInfo
		}
	}
	if len(body.Allocatable) == 0 && len(body.Capacity) == 0 && body.NodeInfo == nil && len(body.Conditions) == 0 && body.Phase == "" {
		return true, nil
	}
	if client == nil || client.Clientset() == nil {
		return false, fmt.Errorf("%s: chamber client is nil", reqContext)
	}
	payload, mErr := json.Marshal(nodeStatusPatch{Status: body})
	if mErr != nil {
		return false, fmt.Errorf("%s: %w", reqContext, mErr)
	}
	_, err := client.Clientset().CoreV1().Nodes().Patch(ensureContext(ctx), nodeName, types.MergePatchType, payload, metav1.PatchOptions{}, "status")
	if ignoreNotFound && k8sclient.IsStatusNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("%s: %w", reqContext, err)
	}
	return true, nil
}

// PatchNodeReadyCondition patches Node /status Ready condition while preserving allocatable/capacity.
// Returns (false, nil) only when ignoreNotFound is true and the Node returned HTTP 404.
func PatchNodeReadyCondition(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	nodeName, readyStatus, reason, message string,
	extraStatus *NodeStatusResourcePatch,
	ignoreNotFound bool,
) (bool, error) {
	nowTime := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	body := nodeStatusPatchBody{
		Conditions: []corev1.NodeCondition{
			{
				Type:               corev1.NodeReady,
				Status:             corev1.ConditionStatus(readyStatus),
				Reason:             reason,
				Message:            message,
				LastHeartbeatTime:  nowTime,
				LastTransitionTime: nowTime,
			},
		},
		Phase: corev1.NodeRunning,
	}
	return applyNodeStatusPatch(ctx, client, nodeName, body, extraStatus, ignoreNotFound, fmt.Sprintf("Patch Node '%s' status", nodeName))
}

// PatchNodeStatusResources patches Node /status allocatable/capacity/nodeInfo fields without modifying Ready.
func PatchNodeStatusResources(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	nodeName string,
	extraStatus *NodeStatusResourcePatch,
	ignoreNotFound bool,
) (bool, error) {
	if extraStatus == nil {
		return true, nil
	}
	return applyNodeStatusPatch(ctx, client, nodeName, nodeStatusPatchBody{}, extraStatus, ignoreNotFound, fmt.Sprintf("Patch Node '%s' status resources", nodeName))
}

// InfraEventDeps carries replay queue-dependency tracking for ExecuteScheduledInfraEvent.
type InfraEventDeps struct {
	EventHeap                []ScheduledWorkflow
	CancelledUnsubmittedKeys map[OwnerKey]bool
	ActiveInitialWLs         []InitialWorkloadPodGroup
	LQToCQ                   map[[2]string]string
	CQToCohort               map[string]string
	CohortParent             map[string]string
	CQToFlavors              map[string]map[string]bool
	SubmittedNonCancelled    [][3]string
	FailedPodKeysOut         map[[2]string]bool
	Out                      io.Writer
}

// IsKueueInfraObjectStillInUse returns (true, reason) if any unsubmitted or incomplete workload still depends on ie.
func IsKueueInfraObjectStillInUse(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	ie ScheduledInfraEvent,
	deps *InfraEventDeps,
) (bool, string) {
	kind := ie.ObjectKind
	targetNS := ie.Namespace
	targetName := ie.Name

	cqUsesTarget := func(cqName string) bool {
		if cqName == "" {
			return false
		}
		switch kind {
		case "ClusterQueue":
			return cqName == targetName
		case "Cohort":
			cur := deps.CQToCohort[cqName]
			var visited map[string]bool
			for cur != "" {
				if cur == targetName {
					return true
				}
				if len(deps.CohortParent) == 0 {
					return false
				}
				if visited == nil {
					visited = map[string]bool{cur: true}
				} else if visited[cur] {
					return false
				} else {
					visited[cur] = true
				}
				cur = deps.CohortParent[cur]
			}
			return false
		case "ResourceFlavor":
			return deps.CQToFlavors[cqName][targetName]
		default:
			return false
		}
	}

	lqUsesTarget := func(nsVal, lqVal string) bool {
		if kind == "LocalQueue" {
			return nsVal == targetNS && lqVal == targetName
		}
		if cqName := deps.LQToCQ[[2]string{nsVal, lqVal}]; cqName != "" {
			return cqUsesTarget(cqName)
		}
		if lqVal == "" && len(deps.CQToFlavors) == 1 {
			for onlyCQ := range deps.CQToFlavors {
				return cqUsesTarget(onlyCQ)
			}
		}
		return false
	}

	// 1. Unsubmitted future workflows in event heap.
	for _, w := range deps.EventHeap {
		cKey := OwnerKey{Namespace: w.Namespace, Kind: w.ObjectKind, Name: w.Name, IncarnationIndex: w.IncarnationIndex}
		if deps.CancelledUnsubmittedKeys[cKey] {
			continue
		}
		if lqUsesTarget(w.Namespace, w.LocalQueueName) {
			return true, fmt.Sprintf("unsubmitted workflow '%s/%s' still queued in replay timeline", w.Namespace, w.Name)
		}
	}

	// 2. Active t0 initial workloads.
	for _, iwl := range deps.ActiveInitialWLs {
		if kind == "LocalQueue" && iwl.Namespace == targetNS && iwl.LocalQueueName == targetName {
			return true, fmt.Sprintf("active t0 Workload '%s/%s'", iwl.Namespace, iwl.WorkloadName)
		}
		if kind != "LocalQueue" && cqUsesTarget(iwl.ClusterQueueName) {
			return true, fmt.Sprintf("active t0 Workload '%s/%s'", iwl.Namespace, iwl.WorkloadName)
		}
	}

	// 3. Live Kueue Workloads in the chamber.
	if client == nil || client.Kueue() == nil {
		return true, "transient workload API check"
	}
	wlList, err := client.Kueue().KueueV1beta2().Workloads(metav1.NamespaceAll).List(ensureContext(ctx), metav1.ListOptions{})
	if err != nil || wlList == nil {
		return true, "transient workload API check"
	}

	seenOwnerNamesByNS := make(map[string]map[string]bool)
	for i := range wlList.Items {
		wl := &wlList.Items[i]
		wNS := wl.Namespace
		if wNS == "" {
			wNS = schema.DefaultNamespace
		}
		wName := wl.Name
		for _, ref := range wl.OwnerReferences {
			if ref.Name == "" {
				continue
			}
			if seenOwnerNamesByNS[wNS] == nil {
				seenOwnerNamesByNS[wNS] = make(map[string]bool)
			}
			seenOwnerNamesByNS[wNS][ref.Name] = true
		}
		if wl.Spec.Active != nil && !*wl.Spec.Active {
			continue
		}
		if schema.HasMetaConditionTrue(wl.Status.Conditions, kueuev1beta2.WorkloadFinished) {
			continue
		}
		wLQ := string(wl.Spec.QueueName)
		admCQ := ""
		if wl.Status.Admission != nil {
			admCQ = string(wl.Status.Admission.ClusterQueue)
		}
		if kind == "LocalQueue" && wNS == targetNS && wLQ == targetName {
			return true, fmt.Sprintf("incomplete Workload '%s/%s'", wNS, wName)
		}
		if kind != "LocalQueue" && (cqUsesTarget(admCQ) || lqUsesTarget(wNS, wLQ)) {
			return true, fmt.Sprintf("incomplete Workload '%s/%s'", wNS, wName)
		}
	}

	for _, sub := range deps.SubmittedNonCancelled {
		subNS, subLQ, subApplied := sub[0], sub[1], sub[2]
		if !seenOwnerNamesByNS[subNS][subApplied] && lqUsesTarget(subNS, subLQ) {
			return true, fmt.Sprintf("newly submitted workflow '%s/%s' awaiting Workload reconciliation", subNS, subApplied)
		}
	}
	return false, ""
}

// PodBelongsToWorkflow reports whether pod belongs strictly to delEv via exact name, owner labels, or ownerReferences.
func PodBelongsToWorkflow(
	pod *corev1.Pod,
	delEv ScheduledWorkflowDeletion,
	ownedJobNames, ownedRSNames map[string]bool,
) bool {
	if pod == nil || pod.Name == "" {
		return false
	}
	target := delEv.AppliedName
	if delEv.ManifestKind == "Pod" && delEv.ObjectKind != "PodGroup" {
		return pod.Name == target
	}
	for _, ref := range pod.OwnerReferences {
		if ref.Name == target && (delEv.ManifestKind == "" || ref.Kind == delEv.ManifestKind || ref.Kind == delEv.ObjectKind) {
			return true
		}
		if ref.Kind == "Job" && ownedJobNames[ref.Name] {
			return true
		}
		if ref.Kind == "ReplicaSet" && ownedRSNames[ref.Name] {
			return true
		}
	}
	plbls := pod.Labels
	panns := pod.Annotations
	switch delEv.ManifestKind {
	case "Job":
		if plbls["batch.kubernetes.io/job-name"] == target || plbls["job-name"] == target {
			return true
		}
	case "JobSet":
		if plbls["jobset.sigs.k8s.io/jobset-name"] == target {
			return true
		}
		if ownedJobNames[plbls["batch.kubernetes.io/job-name"]] || ownedJobNames[plbls["job-name"]] {
			return true
		}
	}
	if delEv.ObjectKind == "PodGroup" && (panns["kueue.x-k8s.io/pod-group-name"] == target || plbls["kueue.x-k8s.io/pod-group-name"] == target) {
		return true
	}
	if delEv.ObjectKind == "LeaderWorkerSet" && plbls["leaderworkerset.sigs.k8s.io/name"] == target {
		return true
	}
	if (delEv.ObjectKind == "RayCluster" || delEv.ObjectKind == "RayJob") && plbls["ray.io/cluster"] == target {
		return true
	}
	return false
}

var deleteWaitGoneTimeout = 5 * time.Second

func isNonEmptyLabelValue(v string) bool {
	return v != "" && isValidK8sLabelValue(v)
}

func podListOptionsForDeletion(delEv ScheduledWorkflowDeletion, depPodSelector string) (metav1.ListOptions, bool) {
	if delEv.ManifestKind == "Pod" && delEv.ObjectKind != "PodGroup" {
		return metav1.ListOptions{}, true
	}
	target := delEv.AppliedName
	switch {
	case delEv.ManifestKind == "JobSet" && isNonEmptyLabelValue(target):
		return metav1.ListOptions{LabelSelector: "jobset.sigs.k8s.io/jobset-name=" + target}, false
	case delEv.ManifestKind == "Job" && isNonEmptyLabelValue(target):
		return metav1.ListOptions{LabelSelector: "batch.kubernetes.io/job-name=" + target}, false
	case delEv.ObjectKind == "LeaderWorkerSet" && isNonEmptyLabelValue(target):
		return metav1.ListOptions{LabelSelector: "leaderworkerset.sigs.k8s.io/name=" + target}, false
	case (delEv.ObjectKind == "RayCluster" || delEv.ObjectKind == "RayJob") && isNonEmptyLabelValue(target):
		return metav1.ListOptions{LabelSelector: "ray.io/cluster=" + target}, false
	case delEv.ObjectKind == "PodGroup" && isNonEmptyLabelValue(target):
		return metav1.ListOptions{LabelSelector: "kueue.x-k8s.io/pod-group-name=" + target}, false
	case delEv.ManifestKind == "Deployment" && depPodSelector != "":
		return metav1.ListOptions{LabelSelector: depPodSelector}, false
	default:
		return metav1.ListOptions{}, false
	}
}

// DeleteWorkflowAndChildren foreground-deletes a workflow, its owned Jobs/ReplicaSets/Pods, and optionally waits for 404.
func DeleteWorkflowAndChildren(ctx context.Context, client *k8sclient.ChamberClient, delEv ScheduledWorkflowDeletion, waitGone bool) error {
	if strings.TrimSpace(delEv.AppliedName) == "" {
		return fmt.Errorf("resource name must be non-empty for kind %q", delEv.ManifestKind)
	}
	if client == nil {
		return fmt.Errorf("Delete %s '%s/%s': chamber client is nil", delEv.ManifestKind, delEv.Namespace, delEv.AppliedName)
	}
	delOpts := metav1.DeleteOptions{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "v1",
			Kind:       "DeleteOptions",
		},
		PropagationPolicy: ptr.To(metav1.DeletePropagationForeground),
	}

	reqCtx := ensureContext(ctx)
	ownedJobNames := make(map[string]bool)
	ownedRSNames := make(map[string]bool)
	depPodSelector := ""
	if delEv.ManifestKind == "JobSet" && client.Clientset() != nil {
		jobListOpts := metav1.ListOptions{}
		if isNonEmptyLabelValue(delEv.AppliedName) {
			jobListOpts.LabelSelector = "jobset.sigs.k8s.io/jobset-name=" + delEv.AppliedName
		}
		jobList, listErr := client.Clientset().BatchV1().Jobs(delEv.Namespace).List(reqCtx, jobListOpts)
		if listErr == nil && jobList != nil {
			for i := range jobList.Items {
				jIt := &jobList.Items[i]
				if jIt.Name == "" {
					continue
				}
				if jIt.Labels["jobset.sigs.k8s.io/jobset-name"] == delEv.AppliedName ||
					hasOwnerRef(jIt.OwnerReferences, "JobSet", delEv.AppliedName) {
					ownedJobNames[jIt.Name] = true
				}
			}
		}
	} else if delEv.ManifestKind == "Deployment" && client.Clientset() != nil {
		rsList, listErr := client.Clientset().AppsV1().ReplicaSets(delEv.Namespace).List(reqCtx, metav1.ListOptions{})
		if listErr == nil && rsList != nil {
			var hashes []string
			hashSet := make(map[string]bool)
			allHaveHash := true
			ownedCount := 0
			for i := range rsList.Items {
				rsIt := &rsList.Items[i]
				if rsIt.Name != "" && hasOwnerRef(rsIt.OwnerReferences, "Deployment", delEv.AppliedName) {
					ownedRSNames[rsIt.Name] = true
					ownedCount++
					if h := rsIt.Labels["pod-template-hash"]; isNonEmptyLabelValue(h) {
						if !hashSet[h] {
							hashSet[h] = true
							hashes = append(hashes, h)
						}
					} else {
						allHaveHash = false
					}
				}
			}
			if ownedCount > 0 && allHaveHash && len(hashes) > 0 {
				if len(hashes) == 1 {
					depPodSelector = "pod-template-hash=" + hashes[0]
				} else {
					depPodSelector = fmt.Sprintf("pod-template-hash in (%s)", strings.Join(hashes, ","))
				}
			}
		}
	}

	if err := client.DeleteObjWithOptions(ctx, delEv.ManifestAPIVersion, delEv.ManifestKind, delEv.Namespace, delEv.AppliedName, delOpts, true); err != nil {
		return fmt.Errorf("Delete %s '%s/%s': %w", delEv.ManifestKind, delEv.Namespace, delEv.AppliedName, err)
	}
	if client.Clientset() != nil {
		jobNames := schema.SortedKeys(ownedJobNames)
		if len(jobNames) > 0 {
			if err := schema.RunBounded(reqCtx, jobNames, min(8, len(jobNames)), func(c context.Context, jn string) error {
				err := client.Clientset().BatchV1().Jobs(delEv.Namespace).Delete(ensureContext(c), jn, delOpts)
				if err != nil && !k8sclient.IsStatusNotFound(err) {
					return fmt.Errorf("Delete owned Job '%s/%s': %w", delEv.Namespace, jn, err)
				}
				return nil
			}); err != nil {
				return err
			}
		}
		rsNames := schema.SortedKeys(ownedRSNames)
		if len(rsNames) > 0 {
			if err := schema.RunBounded(reqCtx, rsNames, min(8, len(rsNames)), func(c context.Context, rsn string) error {
				err := client.Clientset().AppsV1().ReplicaSets(delEv.Namespace).Delete(ensureContext(c), rsn, delOpts)
				if err != nil && !k8sclient.IsStatusNotFound(err) {
					return fmt.Errorf("Delete owned ReplicaSet '%s/%s': %w", delEv.Namespace, rsn, err)
				}
				return nil
			}); err != nil {
				return err
			}
		}

		podListOpts, skipPodList := podListOptionsForDeletion(delEv, depPodSelector)
		if !skipPodList {
			podList, listErr := client.Clientset().CoreV1().Pods(delEv.Namespace).List(reqCtx, podListOpts)
			if listErr == nil && podList != nil {
				collectOwnedPods := func(items []corev1.Pod) []string {
					var matched []string
					for i := range items {
						pIt := &items[i]
						if pIt.Name != "" && PodBelongsToWorkflow(pIt, delEv, ownedJobNames, ownedRSNames) {
							matched = append(matched, pIt.Name)
						}
					}
					return matched
				}
				ownedPods := collectOwnedPods(podList.Items)
				// Under WorkloadIdentifierAnnotations, PodGroup members can carry pod-group-name only as an annotation.
				if len(ownedPods) == 0 && delEv.ObjectKind == "PodGroup" && podListOpts.LabelSelector != "" {
					if fallbackList, fbErr := client.Clientset().CoreV1().Pods(delEv.Namespace).List(reqCtx, metav1.ListOptions{}); fbErr == nil && fallbackList != nil {
						ownedPods = collectOwnedPods(fallbackList.Items)
					}
				}
				if len(ownedPods) > 0 {
					podDelOpts := metav1.DeleteOptions{GracePeriodSeconds: ptr.To[int64](0)}
					if err := schema.RunBounded(reqCtx, ownedPods, min(8, len(ownedPods)), func(c context.Context, pn string) error {
						err := client.Clientset().CoreV1().Pods(delEv.Namespace).Delete(ensureContext(c), pn, podDelOpts)
						if err != nil && !k8sclient.IsStatusNotFound(err) {
							return fmt.Errorf("Delete owned Pod '%s/%s': %w", delEv.Namespace, pn, err)
						}
						return nil
					}); err != nil {
						return err
					}
				}
			}
		}
	}

	if waitGone {
		waitDeadline := time.Now().Add(deleteWaitGoneTimeout)
		waitCtx, waitCancel := context.WithDeadline(reqCtx, waitDeadline)
		defer waitCancel()
		for {
			rem := time.Until(waitDeadline)
			if rem <= 0 {
				break
			}
			chkCtx := k8sclient.WithAttemptTimeout(waitCtx, min(rem, 2*time.Second))
			_, chkErr := client.GetUnstructured(chkCtx, delEv.ManifestAPIVersion, delEv.ManifestKind, delEv.Namespace, delEv.AppliedName)
			if k8sclient.IsStatusNotFound(chkErr) {
				break
			}
			if schema.SleepContext(waitCtx, 100*time.Millisecond) != nil {
				break
			}
		}
	}
	return nil
}
