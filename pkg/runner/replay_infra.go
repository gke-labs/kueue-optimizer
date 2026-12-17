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
	"container/heap"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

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
			delPath, err := deleteRESTPath("", ie.ObjectKind, ie.Namespace, ie.Name)
			if err != nil {
				return false, "", err
			}
			if _, _, err := CheckedAPIRequest(ctx, client, "DELETE", delPath, nil, "", true, fmt.Sprintf("Delete %s '%s'", ie.ObjectKind, targetLabel)); err != nil {
				return false, "", err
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
			if err := client.SSAApplyDoc(ctx, ie.Manifest, ""); err != nil {
				return false, "", err
			}
			if ie.ObjectKind == "LocalQueue" && deps.LQToCQ != nil {
				if cqRef := asString(asMap(ie.Manifest["spec"])["clusterQueue"]); cqRef != "" {
					deps.LQToCQ[[2]string{ie.Namespace, ie.Name}] = cqRef
				}
			} else if ie.ObjectKind == "ClusterQueue" {
				cRef, flvs := ExtractCQFlavorsAndCohort(ie.Manifest)
				if deps.CQToCohort != nil {
					deps.CQToCohort[ie.Name] = cRef
				}
				if deps.CQToFlavors != nil {
					deps.CQToFlavors[ie.Name] = flvs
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
		if _, _, err := CheckedAPIRequest(
			ctx, client, "DELETE", fmt.Sprintf("/api/v1/nodes/%s", ie.Name),
			nil, "", true, fmt.Sprintf("Delete Node '%s'", ie.Name),
		); err != nil {
			return false, "", err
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
		nodeDoc := ie.Manifest
		if ie.IsNotReady && nodeDoc != nil {
			nodeDoc = copyStringAnyMap(nodeDoc)
			nSpec := copyStringAnyMap(asMap(nodeDoc["spec"]))
			var nTaints []any
			hasNotReady := false
			for _, rawT := range asSlice(nSpec["taints"]) {
				if t := asMap(rawT); t != nil {
					tc := copyStringAnyMap(t)
					if asString(tc["key"]) == "node.kubernetes.io/not-ready" {
						hasNotReady = true
					}
					nTaints = append(nTaints, tc)
				}
			}
			if !hasNotReady {
				nTaints = append(nTaints, map[string]any{"key": "node.kubernetes.io/not-ready", "effect": "NoSchedule"})
			}
			nSpec["taints"] = nTaints
			nodeDoc["spec"] = nSpec
		}
		if err := client.SSAApplyDoc(ctx, nodeDoc, ""); err != nil {
			return false, "", err
		}
		stBlk := asMap(ie.Manifest["status"])
		if ie.IsNotReady {
			rs := ie.ReadyStatus
			if rs == "" {
				rs = "False"
			}
			if _, err := PatchNodeReadyCondition(ctx, client, ie.Name, rs, "KubeletNotReady", "Node added in NotReady state", stBlk, false); err != nil {
				return false, "", err
			}
		} else {
			if _, err := PatchNodeReadyCondition(ctx, client, ie.Name, "True", "KubeletReady", "kubelet is posting ready status", stBlk, false); err != nil {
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
	stGet, rawLive, err := CheckedAPIRequest(
		ctx, client, "GET", fmt.Sprintf("/api/v1/nodes/%s", ie.Name),
		nil, "", true, fmt.Sprintf("Get Node '%s'", ie.Name),
	)
	if err != nil {
		return false, "", err
	}
	if stGet == 404 {
		logMissingNodeUpdateSkip(out, ie, wallElapsed)
		return false, "not_found", nil
	}
	var liveNode map[string]any
	if len(rawLive) > 0 {
		_ = json.Unmarshal(rawLive, &liveNode)
	}
	liveMeta := asMap(liveNode["metadata"])
	liveLabels := asMap(liveMeta["labels"])
	liveAnns := asMap(liveMeta["annotations"])
	liveStatus := asMap(liveNode["status"])

	metaIn := asMap(ie.Manifest["metadata"])
	labelsIn := asMap(metaIn["labels"])
	annsIn := asMap(metaIn["annotations"])
	specIn := copyStringAnyMap(asMap(ie.Manifest["spec"]))
	stIn := asMap(ie.Manifest["status"])

	var extraStatus map[string]any
	if ie.HasExplicitCapacity && stIn != nil &&
		(len(asMap(stIn["allocatable"])) > 0 || len(asMap(stIn["capacity"])) > 0 || len(asMap(stIn["nodeInfo"])) > 0) {
		extraStatus = make(map[string]any)
		for _, field := range []string{"allocatable", "capacity"} {
			inMap := asMap(stIn[field])
			if len(inMap) > 0 {
				mergedRes := copyStringAnyMap(inMap)
				liveMap := asMap(liveStatus[field])
				for rk := range liveMap {
					if _, exists := mergedRes[rk]; !exists {
						mergedRes[rk] = nil
					}
				}
				extraStatus[field] = mergedRes
			}
		}
		if nodeInfo := asMap(stIn["nodeInfo"]); len(nodeInfo) > 0 {
			extraStatus["nodeInfo"] = nodeInfo
		}
	}

	var taintsList []map[string]any
	for _, rawT := range asSlice(specIn["taints"]) {
		if t := asMap(rawT); t != nil {
			taintsList = append(taintsList, copyStringAnyMap(t))
		}
	}
	patchMeta := make(map[string]any)
	if ie.HasExplicitLabels && labelsIn != nil {
		mergedLabels := copyStringAnyMap(labelsIn)
		for lk := range liveLabels {
			if _, exists := mergedLabels[lk]; !exists {
				mergedLabels[lk] = nil
			}
		}
		if len(mergedLabels) > 0 {
			patchMeta["labels"] = mergedLabels
		}
	}
	patchAnns := copyStringAnyMap(annsIn)
	if !ie.HasExplicitCapacity {
		for _, resAnn := range nodeResourceAnnotations {
			delete(patchAnns, resAnn)
		}
	} else {
		for _, resAnn := range nodeResourceAnnotations {
			if _, inLive := liveAnns[resAnn]; inLive {
				if _, inPatch := patchAnns[resAnn]; !inPatch {
					patchAnns[resAnn] = nil
				}
			}
		}
	}

	patchNode := func(patchDoc map[string]any) (bool, error) {
		stPatch, _, patchErr := CheckedAPIRequest(
			ctx, client, "PATCH", fmt.Sprintf("/api/v1/nodes/%s", ie.Name),
			patchDoc, "application/merge-patch+json", true,
			fmt.Sprintf("Patch Node '%s'", ie.Name),
		)
		if patchErr != nil {
			return false, patchErr
		}
		if stPatch == 404 {
			logMissingNodeUpdateSkip(out, ie, wallElapsed)
			return true, nil
		}
		return false, nil
	}

	if ie.IsNotReady || ie.HasNoExecuteTaint {
		if ie.IsNotReady {
			hasNotReady := false
			for _, t := range taintsList {
				if asString(t["key"]) == "node.kubernetes.io/not-ready" {
					hasNotReady = true
					break
				}
			}
			if !hasNotReady {
				taintsList = append(taintsList, map[string]any{"key": "node.kubernetes.io/not-ready", "effect": "NoSchedule"})
			}
		}
		patchAnns["kueue-optimizer.gke.io/node-failed"] = "true"
		patchMeta["annotations"] = patchAnns
		unsched := ie.IsNotReady
		if rawU, ok := specIn["unschedulable"]; ok {
			unsched = asBool(rawU)
		}
		taintsAny := make([]any, len(taintsList))
		for i, t := range taintsList {
			taintsAny[i] = t
		}
		patchDoc := map[string]any{
			"metadata": patchMeta,
			"spec": map[string]any{
				"unschedulable": unsched,
				"taints":        taintsAny,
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
				rs = "False"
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
		var noExecFilter []map[string]any
		if !ie.IsNotReady && ie.HasNoExecuteTaint {
			for _, t := range taintsList {
				if asString(t["effect"]) == "NoExecute" {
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
		patchMeta["annotations"] = patchAnns
		unsched := asBool(specIn["unschedulable"])
		taintsAny := make([]any, len(taintsList))
		for i, t := range taintsList {
			taintsAny[i] = t
		}
		patchDoc := map[string]any{
			"metadata": patchMeta,
			"spec": map[string]any{
				"unschedulable": unsched,
				"taints":        taintsAny,
			},
		}
		missing, err := patchNode(patchDoc)
		if err != nil {
			return false, "", err
		}
		if missing {
			return false, "not_found", nil
		}
		ok, err := PatchNodeReadyCondition(ctx, client, ie.Name, "True", "KubeletReady", "kubelet is posting ready status", extraStatus, true)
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

func (s *singleClusterReplayState) drainDueInfraEvents(
	ctx context.Context,
	nowElBound float64,
	includeDeferred, forceDeferred bool,
	stopRequested *bool,
) (bool, error) {
	var dueInfra []ScheduledInfraEvent
	for len(s.infHeap) > 0 && s.infHeap[0].TargetWallOffsetSec <= nowElBound {
		dueInfra = append(dueInfra, heap.Pop(&s.infHeap).(ScheduledInfraEvent))
	}
	if includeDeferred {
		if forceDeferred {
			for len(s.deferredQueueDeletes) > 0 {
				dueInfra = append(dueInfra, heap.Pop(&s.deferredQueueDeletes).(ScheduledInfraEvent))
			}
		} else {
			for len(s.deferredQueueDeletes) > 0 && s.deferredQueueDeletes[0].TargetWallOffsetSec <= nowElBound {
				dueInfra = append(dueInfra, heap.Pop(&s.deferredQueueDeletes).(ScheduledInfraEvent))
			}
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
		EventHeap:                s.evHeap,
		CancelledUnsubmittedKeys: s.cancelledUnsubmitted,
		ActiveInitialWLs:         activeInitWLs,
		LQToCQ:                   s.lqToCQ,
		CQToCohort:               s.cqToCohort,
		CQToFlavors:              s.cqToFlavors,
		SubmittedNonCancelled:    subNonCancel,
		FailedPodKeysOut:         s.nodeFailedPodKeys,
		Out:                      s.out,
	}

	for _, ie := range dueInfra {
		if stopRequested != nil && *stopRequested {
			break
		}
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
			heap.Push(&s.deferredQueueDeletes, ie)
		} else if ie.ObjectKind == "Node" && ie.Name != "" {
			if reason == "not_found" {
				delete(s.liveNodeAlloc, ie.Name)
			} else if ie.EventType == "Deleted" {
				if _, existed := s.liveNodeAlloc[ie.Name]; existed {
					delete(s.liveNodeAlloc, ie.Name)
					s.recordNodeCapacitySnapshot(float64(time.Now().UnixNano()) / 1e9)
				}
			} else if ie.Manifest != nil {
				_, exists := s.liveNodeAlloc[ie.Name]
				if ie.EventType == "New" || (ie.EventType == "Update" && ie.HasExplicitCapacity && exists) {
					newAlloc := ExtractNodeAlloc(ie.Manifest)
					if len(newAlloc) > 0 && !floatMapEqual(newAlloc, s.liveNodeAlloc[ie.Name]) {
						s.liveNodeAlloc[ie.Name] = newAlloc
						s.recordNodeCapacitySnapshot(float64(time.Now().UnixNano()) / 1e9)
					}
				}
			}
		}
	}
	return true, nil
}

func floatMapEqual(a, b map[string]float64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		if vb, ok := b[k]; !ok || va != vb {
			return false
		}
	}
	return true
}
