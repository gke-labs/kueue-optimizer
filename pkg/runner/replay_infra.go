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
	"math"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type nodeMetaMergePatch struct {
	Labels      map[string]*string `json:"labels,omitempty"`
	Annotations map[string]*string `json:"annotations,omitempty"`
}

type nodeSpecMergePatch struct {
	Unschedulable bool           `json:"unschedulable"`
	Taints        []corev1.Taint `json:"taints"`
}

type nodeMergePatch struct {
	Metadata nodeMetaMergePatch `json:"metadata"`
	Spec     nodeSpecMergePatch `json:"spec"`
}

func resourceListToMergePatch(in, live corev1.ResourceList) map[corev1.ResourceName]*resource.Quantity {
	if len(in) == 0 {
		return nil
	}
	out := make(map[corev1.ResourceName]*resource.Quantity, len(in)+len(live))
	for rk, qty := range in {
		qCopy := qty.DeepCopy()
		out[rk] = &qCopy
	}
	for rk := range live {
		if _, exists := out[rk]; !exists {
			out[rk] = nil
		}
	}
	return out
}

func nodeStatusResourcePatchFromNode(node *corev1.Node) *NodeStatusResourcePatch {
	if node == nil {
		return nil
	}
	alloc := resourceListToMergePatch(node.Status.Allocatable, nil)
	capMap := resourceListToMergePatch(node.Status.Capacity, nil)
	nodeInfo := k8sclient.NewNodeSystemInfoPatch(node.Status.NodeInfo)
	if len(alloc) == 0 && len(capMap) == 0 && nodeInfo == nil {
		return nil
	}
	return &NodeStatusResourcePatch{
		Allocatable: alloc,
		Capacity:    capMap,
		NodeInfo:    nodeInfo,
	}
}

func logMissingNodeUpdateSkip(out io.Writer, ie ScheduledInfraEvent, wallElapsed float64) {
	if out != nil {
		fmt.Fprintf(
			out,
			"  ~ [t=%.2fs wall / +%.2fs] Skipping Update for Node '%s': the node does not exist in the chamber\n",
			wallElapsed, ie.RawOffsetSec, ie.Name,
		)
	}
}

// ExecuteScheduledInfraEvent applies a post-t0 Node, Queue/Quota, PriorityClass, RuntimeClass, Namespace, or non-Kueue Pod event.
// Returns (deferred, reason, err). For missing Node Update events, returns (false, "not_found", nil).
func ExecuteScheduledInfraEvent(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	bundle *ScenarioBundle,
	ie ScheduledInfraEvent,
	wallElapsed float64,
	deps *InfraEventDeps,
) (bool, string, error) {
	if deps == nil {
		deps = &InfraEventDeps{}
	}
	out := deps.Out

	if ie.ObjectKind != "Node" {
		targetLabel := ie.Name
		if ie.Namespace != "" {
			targetLabel = ie.Namespace + "/" + ie.Name
		}
		if ie.EventType == "Deleted" {
			if ProtectedPrereqInfraKinds[ie.ObjectKind] {
				return false, "", nil
			}
			if DeferredQueueInfraKinds[ie.ObjectKind] && deps.LQToCQ != nil {
				if inUse, reason := IsKueueInfraObjectStillInUse(ctx, client, ie, deps); inUse {
					return true, reason, nil
				}
			}
			if client == nil {
				return false, "", fmt.Errorf("Delete %s '%s': chamber client is nil", ie.ObjectKind, targetLabel)
			}
			if err := client.DeleteObj(ctx, "", ie.ObjectKind, ie.Namespace, ie.Name, true); err != nil {
				return false, "", fmt.Errorf("Delete %s '%s': %w", ie.ObjectKind, targetLabel, err)
			}
			if ie.ObjectKind == "LocalQueue" && deps.LQToCQ != nil {
				delete(deps.LQToCQ, [2]string{ie.Namespace, ie.Name})
			} else if ie.ObjectKind == "ClusterQueue" {
				if deps.CQToCohort != nil {
					delete(deps.CQToCohort, ie.Name)
				}
				if deps.CQToFlavors != nil {
					delete(deps.CQToFlavors, ie.Name)
				}
			} else if ie.ObjectKind == "Cohort" && deps.CohortParent != nil {
				delete(deps.CohortParent, ie.Name)
			}
			if out != nil {
				fmt.Fprintf(
					out,
					"  - [t=%.2fs wall / +%.2fs (t0+%.2fs)] Deleted %s '%s'\n",
					wallElapsed, ie.RawOffsetSec, ie.RawOffsetFromT0Sec, ie.ObjectKind, targetLabel,
				)
			}
			return false, "", nil
		}
		if ie.Manifest != nil {
			if err := client.SSAApply(ctx, ie.Manifest, ""); err != nil {
				return false, "", err
			}
			if ie.ObjectKind == "LocalQueue" && deps.LQToCQ != nil {
				if cqRef, _, _ := unstructured.NestedString(ie.Manifest.Object, "spec", "clusterQueue"); cqRef != "" {
					deps.LQToCQ[[2]string{ie.Namespace, ie.Name}] = cqRef
				}
			} else if ie.ObjectKind == "ClusterQueue" {
				cRef, flvs := extractCQFlavorsAndCohortFromUnstructured(ie.Manifest)
				if deps.CQToCohort != nil {
					deps.CQToCohort[ie.Name] = cRef
				}
				if deps.CQToFlavors != nil {
					deps.CQToFlavors[ie.Name] = flvs
				}
			} else if ie.ObjectKind == "Cohort" && deps.CohortParent != nil {
				if parent := extractCohortParentFromUnstructured(ie.Manifest); parent != "" {
					deps.CohortParent[ie.Name] = parent
				} else {
					delete(deps.CohortParent, ie.Name)
				}
			}
			if out != nil {
				fmt.Fprintf(
					out,
					"  * [t=%.2fs wall / +%.2fs (t0+%.2fs)] Applied %s %s '%s'\n",
					wallElapsed, ie.RawOffsetSec, ie.RawOffsetFromT0Sec, ie.EventType, ie.ObjectKind, targetLabel,
				)
			}
		}
		return false, "", nil
	}

	allowedNS := make(map[string]bool, len(bundle.WorkloadNamespaces)+1)
	for _, ns := range bundle.WorkloadNamespaces {
		allowedNS[ns] = true
	}
	if bundle.InfraPodsNamespace != "" {
		allowedNS[bundle.InfraPodsNamespace] = true
	}

	if ie.EventType == "Deleted" {
		failedPods, err := FailPodsBoundToNode(
			ctx, client, allowedNS, ie.Name,
			"NodeDeleted",
			fmt.Sprintf("Simulated Node '%s' deleted during scenario replay", ie.Name),
			nil,
			deps.FailedPodKeysOut,
		)
		if err != nil {
			return false, "", err
		}
		err = client.Clientset().CoreV1().Nodes().Delete(ensureContext(ctx), ie.Name, metav1.DeleteOptions{})
		if err != nil && !k8sclient.IsStatusNotFound(err) {
			return false, "", fmt.Errorf("Delete Node '%s': %w", ie.Name, err)
		}
		if out != nil {
			fmt.Fprintf(
				out,
				"  ! [t=%.2fs wall / +%.2fs (t0+%.2fs)] Deleted Node '%s' (failed %d bound pod(s))\n",
				wallElapsed, ie.RawOffsetSec, ie.RawOffsetFromT0Sec, ie.Name, failedPods,
			)
		}
		return false, "", nil
	}

	if ie.EventType == "New" {
		var node *corev1.Node
		if ie.Manifest != nil {
			var decErr error
			node, decErr = schema.FromUnstructured[corev1.Node](ie.Manifest)
			if decErr != nil {
				return false, "", fmt.Errorf("decode new Node %q: %w", ie.Name, decErr)
			}
		}
		var applyObj runtime.Object
		if node != nil {
			nodeCopy := node.DeepCopy()
			if nodeCopy.APIVersion == "" {
				nodeCopy.APIVersion = corev1.SchemeGroupVersion.String()
			}
			if nodeCopy.Kind == "" {
				nodeCopy.Kind = "Node"
			}
			if ie.IsNotReady {
				hasNotReady := false
				for _, t := range nodeCopy.Spec.Taints {
					if t.Key == corev1.TaintNodeNotReady {
						hasNotReady = true
						break
					}
				}
				if !hasNotReady {
					nodeCopy.Spec.Taints = append(nodeCopy.Spec.Taints, corev1.Taint{
						Key:    corev1.TaintNodeNotReady,
						Effect: corev1.TaintEffectNoSchedule,
					})
				}
			}
			applyObj = nodeCopy
		}
		if err := client.SSAApply(ctx, applyObj, ""); err != nil {
			return false, "", err
		}
		extraStatus := nodeStatusResourcePatchFromNode(node)
		if ie.IsNotReady {
			rs := ie.ReadyStatus
			if rs == "" {
				rs = string(corev1.ConditionFalse)
			}
			if _, err := PatchNodeReadyCondition(ctx, client, ie.Name, rs, "KubeletNotReady", "Node added in NotReady state", extraStatus, false); err != nil {
				return false, "", err
			}
		} else {
			if _, err := PatchNodeReadyCondition(ctx, client, ie.Name, string(corev1.ConditionTrue), "KubeletReady", "kubelet is posting ready status", extraStatus, false); err != nil {
				return false, "", err
			}
		}
		readyLabel := "True"
		if ie.IsNotReady {
			readyLabel = "False"
		}
		if out != nil {
			fmt.Fprintf(
				out,
				"  * [t=%.2fs wall / +%.2fs (t0+%.2fs)] Added Node '%s' (Ready=%s)\n",
				wallElapsed, ie.RawOffsetSec, ie.RawOffsetFromT0Sec, ie.Name, readyLabel,
			)
		}
		return false, "", nil
	}

	// ie.EventType == "Update": GET live Node first so RFC 7396 merge-patches can null removed keys.
	if client == nil || client.Clientset() == nil {
		return false, "", fmt.Errorf("Get Node '%s': chamber client is nil", ie.Name)
	}
	reqCtx := ensureContext(ctx)
	liveNode, err := client.Clientset().CoreV1().Nodes().Get(reqCtx, ie.Name, metav1.GetOptions{})
	if k8sclient.IsStatusNotFound(err) {
		logMissingNodeUpdateSkip(out, ie, wallElapsed)
		return false, "not_found", nil
	}
	if err != nil {
		return false, "", fmt.Errorf("Get Node '%s': %w", ie.Name, err)
	}
	if liveNode == nil {
		liveNode = &corev1.Node{}
	}

	inNode := &corev1.Node{}
	if ie.Manifest != nil {
		decoded, decErr := schema.FromUnstructured[corev1.Node](ie.Manifest)
		if decErr != nil {
			return false, "", fmt.Errorf("decode Node update %q: %w", ie.Name, decErr)
		}
		if decoded != nil {
			inNode = decoded
		}
	}

	var extraStatus *NodeStatusResourcePatch
	if ie.HasExplicitCapacity {
		allocPatch := resourceListToMergePatch(inNode.Status.Allocatable, liveNode.Status.Allocatable)
		capPatch := resourceListToMergePatch(inNode.Status.Capacity, liveNode.Status.Capacity)
		nodeInfoPatch := k8sclient.NewNodeSystemInfoPatch(inNode.Status.NodeInfo)
		if len(allocPatch) > 0 || len(capPatch) > 0 || nodeInfoPatch != nil {
			extraStatus = &NodeStatusResourcePatch{
				Allocatable: allocPatch,
				Capacity:    capPatch,
				NodeInfo:    nodeInfoPatch,
			}
		}
	}

	taintsList := make([]corev1.Taint, len(inNode.Spec.Taints))
	copy(taintsList, inNode.Spec.Taints)

	var patchMeta nodeMetaMergePatch
	hasLabelsMap := false
	if ie.HasExplicitLabels && ie.Manifest != nil && ie.Manifest.Object != nil {
		if rawLabels, found, _ := unstructured.NestedFieldNoCopy(ie.Manifest.Object, "metadata", "labels"); found && rawLabels != nil {
			hasLabelsMap = true
		}
	}
	if hasLabelsMap {
		mergedLabels := make(map[string]*string, len(inNode.Labels)+len(liveNode.Labels))
		for lk, lv := range inNode.Labels {
			v := lv
			mergedLabels[lk] = &v
		}
		for lk := range liveNode.Labels {
			if _, exists := mergedLabels[lk]; !exists {
				mergedLabels[lk] = nil
			}
		}
		if len(mergedLabels) > 0 {
			patchMeta.Labels = mergedLabels
		}
	}
	patchAnns := make(map[string]*string, len(inNode.Annotations)+1)
	for ak, av := range inNode.Annotations {
		v := av
		patchAnns[ak] = &v
	}
	if !ie.HasExplicitCapacity {
		for _, resAnn := range nodeResourceAnnotations {
			delete(patchAnns, resAnn)
		}
	} else {
		for _, resAnn := range nodeResourceAnnotations {
			if _, inLive := liveNode.Annotations[resAnn]; inLive {
				if _, inPatch := patchAnns[resAnn]; !inPatch {
					patchAnns[resAnn] = nil
				}
			}
		}
	}

	patchNode := func(patchDoc nodeMergePatch) (bool, error) {
		payload, mErr := json.Marshal(patchDoc)
		if mErr != nil {
			return false, fmt.Errorf("Patch Node '%s': %w", ie.Name, mErr)
		}
		_, patchErr := client.Clientset().CoreV1().Nodes().Patch(reqCtx, ie.Name, types.MergePatchType, payload, metav1.PatchOptions{})
		if k8sclient.IsStatusNotFound(patchErr) {
			logMissingNodeUpdateSkip(out, ie, wallElapsed)
			return true, nil
		}
		if patchErr != nil {
			return false, fmt.Errorf("Patch Node '%s': %w", ie.Name, patchErr)
		}
		return false, nil
	}

	if ie.IsNotReady || ie.HasNoExecuteTaint {
		if ie.IsNotReady {
			hasNotReady := false
			for _, t := range taintsList {
				if t.Key == corev1.TaintNodeNotReady {
					hasNotReady = true
					break
				}
			}
			if !hasNotReady {
				taintsList = append(taintsList, corev1.Taint{
					Key:    corev1.TaintNodeNotReady,
					Effect: corev1.TaintEffectNoSchedule,
				})
			}
		}
		failedVal := "true"
		patchAnns["kueue-optimizer.gke.io/node-failed"] = &failedVal
		patchMeta.Annotations = patchAnns
		unsched := ie.IsNotReady
		if ie.Manifest != nil && ie.Manifest.Object != nil {
			if rawU, found, _ := unstructured.NestedBool(ie.Manifest.Object, "spec", "unschedulable"); found {
				unsched = rawU
			}
		}
		patchDoc := nodeMergePatch{
			Metadata: patchMeta,
			Spec: nodeSpecMergePatch{
				Unschedulable: unsched,
				Taints:        taintsList,
			},
		}
		missing, err := patchNode(patchDoc)
		if err != nil {
			return false, "", err
		}
		if missing {
			return false, "not_found", nil
		}
		if ie.IsNotReady {
			rs := ie.ReadyStatus
			if rs == "" {
				rs = string(corev1.ConditionFalse)
			}
			ok, err := PatchNodeReadyCondition(ctx, client, ie.Name, rs, "KubeletNotReady", "Simulated node failure during scenario replay", extraStatus, true)
			if err != nil {
				return false, "", err
			}
			if !ok {
				logMissingNodeUpdateSkip(out, ie, wallElapsed)
				return false, "not_found", nil
			}
		} else if extraStatus != nil {
			ok, err := PatchNodeStatusResources(ctx, client, ie.Name, extraStatus, true)
			if err != nil {
				return false, "", err
			}
			if !ok {
				logMissingNodeUpdateSkip(out, ie, wallElapsed)
				return false, "not_found", nil
			}
		}
		var noExecFilter []corev1.Taint
		if !ie.IsNotReady && ie.HasNoExecuteTaint {
			for _, t := range taintsList {
				if t.Effect == corev1.TaintEffectNoExecute {
					noExecFilter = append(noExecFilter, t)
				}
			}
		}
		failReason := "TaintManagerEviction"
		failMsg := fmt.Sprintf("Simulated node NoExecute taint eviction on '%s'", ie.Name)
		if ie.IsNotReady {
			failReason = "NodeFailure"
			failMsg = fmt.Sprintf("Simulated node failure on '%s'", ie.Name)
		}
		failedPods, err := FailPodsBoundToNode(ctx, client, allowedNS, ie.Name, failReason, failMsg, noExecFilter, deps.FailedPodKeysOut)
		if err != nil {
			return false, "", err
		}
		if out != nil {
			rsLbl := ie.ReadyStatus
			if rsLbl == "" {
				if ie.IsNotReady {
					rsLbl = "False"
				} else {
					rsLbl = "True"
				}
			}
			fmt.Fprintf(
				out,
				"  ! [t=%.2fs wall / +%.2fs (t0+%.2fs)] Node '%s' marked unhealthy (Ready=%s, noExecuteTaint=%v, failed %d bound pod(s))\n",
				wallElapsed, ie.RawOffsetSec, ie.RawOffsetFromT0Sec, ie.Name, rsLbl, ie.HasNoExecuteTaint, failedPods,
			)
		}
	} else {
		patchAnns["kueue-optimizer.gke.io/node-failed"] = nil
		patchMeta.Annotations = patchAnns
		unsched := inNode.Spec.Unschedulable
		patchDoc := nodeMergePatch{
			Metadata: patchMeta,
			Spec: nodeSpecMergePatch{
				Unschedulable: unsched,
				Taints:        taintsList,
			},
		}
		missing, err := patchNode(patchDoc)
		if err != nil {
			return false, "", err
		}
		if missing {
			return false, "not_found", nil
		}
		ok, err := PatchNodeReadyCondition(ctx, client, ie.Name, string(corev1.ConditionTrue), "KubeletReady", "kubelet is posting ready status", extraStatus, true)
		if err != nil {
			return false, "", err
		}
		if !ok {
			logMissingNodeUpdateSkip(out, ie, wallElapsed)
			return false, "not_found", nil
		}
		if out != nil {
			fmt.Fprintf(
				out,
				"  * [t=%.2fs wall / +%.2fs (t0+%.2fs)] Node '%s' updated/recovered (Ready=True, unschedulable=%v)\n",
				wallElapsed, ie.RawOffsetSec, ie.RawOffsetFromT0Sec, ie.Name, unsched,
			)
		}
	}
	return false, "", nil
}

func (s *singleClusterReplayState) nextDueInfraTS(nowElBound float64) (float64, bool) {
	has := false
	best := 0.0
	if s.infHeap.Len() > 0 && s.infHeap.Peek().TargetWallOffsetSec <= nowElBound+1e-9 {
		best = s.infHeap.Peek().TargetWallOffsetSec
		has = true
	}
	if s.deferredQueueDeletes.Len() > 0 && s.deferredQueueDeletes.Peek().TargetWallOffsetSec <= nowElBound+1e-9 {
		ts := s.deferredQueueDeletes.Peek().TargetWallOffsetSec
		if !has || ts < best {
			best = ts
			has = true
		}
	}
	return best, has
}

func (s *singleClusterReplayState) drainDueInfraEvents(
	ctx context.Context,
	nowElBound float64,
	includeDeferred, forceDeferred bool,
	stopRequested *bool,
) (bool, error) {
	var dueInfra []ScheduledInfraEvent
	for {
		infOK := s.infHeap.Len() > 0 && s.infHeap.Peek().TargetWallOffsetSec <= nowElBound
		defOK := includeDeferred && s.deferredQueueDeletes.Len() > 0 && (forceDeferred || s.deferredQueueDeletes.Peek().TargetWallOffsetSec <= nowElBound)
		if !infOK && !defOK {
			break
		}
		if infOK && (!defOK || lessScheduledInfra(s.infHeap.Peek(), s.deferredQueueDeletes.Peek())) {
			dueInfra = append(dueInfra, s.infHeap.PopItem())
		} else {
			dueInfra = append(dueInfra, s.deferredQueueDeletes.PopItem())
		}
	}
	if len(dueInfra) == 0 {
		return false, nil
	}

	var activeInitWLs []InitialWorkloadPodGroup
	for wlK, iwl := range s.initialWLByKey {
		if !s.resubmittedInitialWLs[wlK] && !s.everFinishedInitWLs[wlK] {
			activeInitWLs = append(activeInitWLs, iwl)
		}
	}
	subNonCancel := make([][3]string, 0, len(s.submittedNonCancelled))
	for _, v := range s.submittedNonCancelled {
		subNonCancel = append(subNonCancel, v)
	}
	deps := &InfraEventDeps{
		EventHeap:                s.evHeap.Items(),
		CancelledUnsubmittedKeys: s.cancelledUnsubmitted,
		ActiveInitialWLs:         activeInitWLs,
		LQToCQ:                   s.lqToCQ,
		CQToCohort:               s.cqToCohort,
		CohortParent:             s.cohortParent,
		CQToFlavors:              s.cqToFlavors,
		SubmittedNonCancelled:    subNonCancel,
		FailedPodKeysOut:         s.nodeFailedPodKeys,
		Out:                      s.out,
	}

	for i := 0; i < len(dueInfra); {
		if stopRequested != nil && *stopRequested {
			break
		}
		// Batch contiguous same-timestamp Node events targeting distinct node names in parallel.
		if dueInfra[i].ObjectKind == "Node" {
			runEnd := i + 1
			seenNodes := map[string]bool{dueInfra[i].Name: true}
			for runEnd < len(dueInfra) {
				cand := dueInfra[runEnd]
				if cand.ObjectKind != "Node" || math.Abs(cand.TargetWallOffsetSec-dueInfra[i].TargetWallOffsetSec) > 1e-6 || seenNodes[cand.Name] {
					break
				}
				seenNodes[cand.Name] = true
				runEnd++
			}
			if runEnd-i > 1 {
				run := dueInfra[i:runEnd]
				type nodeExecResult struct {
					ie         ScheduledInfraEvent
					reason     string
					failedPods map[[2]string]bool
				}
				results := make([]nodeExecResult, len(run))
				syncOut := schema.NewSyncWriter(s.out)
				nowEl := time.Since(s.t0Start).Seconds()
				idxs := make([]int, len(run))
				for k := range run {
					idxs[k] = k
				}
				if err := schema.RunBounded(ctx, idxs, min(16, len(idxs)), func(c context.Context, k int) error {
					ie := run[k]
					localFailed := make(map[[2]string]bool)
					localDeps := &InfraEventDeps{
						FailedPodKeysOut: localFailed,
						Out:              syncOut,
					}
					_, reason, err := ExecuteScheduledInfraEvent(c, s.client, s.bundle, ie, nowEl, localDeps)
					results[k] = nodeExecResult{ie: ie, reason: reason, failedPods: localFailed}
					return err
				}); err != nil {
					return true, err
				}
				capChanged := false
				for _, r := range results {
					for fk := range r.failedPods {
						s.nodeFailedPodKeys[fk] = true
					}
					if applyNodeInfraCapacityUpdate(s.liveNodeAlloc, nil, r.ie, r.reason, true) {
						capChanged = true
					}
				}
				if capChanged {
					s.recordNodeCapacitySnapshot(float64(time.Now().UnixNano()) / 1e9)
				}
				i = runEnd
				continue
			}
		}

		ie := dueInfra[i]
		i++
		nowEl := time.Since(s.t0Start).Seconds()
		deferred, reason, err := ExecuteScheduledInfraEvent(ctx, s.client, s.bundle, ie, nowEl, deps)
		if err != nil {
			return true, err
		}
		if deferred {
			if !s.deferredInfraLogged[ie.Seq] {
				s.deferredInfraLogged[ie.Seq] = true
				targetLbl := ie.Name
				if ie.Namespace != "" {
					targetLbl = ie.Namespace + "/" + ie.Name
				}
				if s.out != nil {
					fmt.Fprintf(s.out, "  ~ [t=%.2fs wall / +%.2fs] Deferring Deleted %s '%s' until workloads finish (%s)\n", nowEl, ie.RawOffsetSec, ie.ObjectKind, targetLbl, reason)
				}
			}
			ie.TargetWallOffsetSec = nowEl + math.Max(1.0, s.pollIntervalSec)
			s.deferredQueueDeletes.PushItem(ie)
		} else if applyNodeInfraCapacityUpdate(s.liveNodeAlloc, nil, ie, reason, true) {
			s.recordNodeCapacitySnapshot(float64(time.Now().UnixNano()) / 1e9)
		}
	}
	return true, nil
}
