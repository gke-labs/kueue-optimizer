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
	"net/url"
	"sort"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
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
func PodToleratesTaint(podSpec, taint map[string]any, requireIndefiniteNoExecute bool) bool {
	if podSpec == nil || taint == nil {
		return false
	}
	tKey := asString(taint["key"])
	tVal := asString(taint["value"])
	tEff := asString(taint["effect"])
	for _, rawTol := range asSlice(podSpec["tolerations"]) {
		tol := asMap(rawTol)
		if tol == nil {
			continue
		}
		tolEff := asString(tol["effect"])
		if tolEff != "" && tolEff != tEff {
			continue
		}
		tolOp := asString(tol["operator"])
		if tolOp == "" {
			tolOp = "Equal"
		}
		tolKey := asString(tol["key"])
		tolVal := asString(tol["value"])
		keyValOK := false
		switch tolOp {
		case "Exists":
			keyValOK = tolKey == "" || tolKey == tKey
		case "Equal":
			keyValOK = tolKey == tKey && tolVal == tVal
		}
		if !keyValOK {
			continue
		}
		if requireIndefiniteNoExecute && tEff == "NoExecute" && tol["tolerationSeconds"] != nil {
			continue
		}
		return true
	}
	return false
}

func podToleratesAllNoExecuteTaints(podSpec map[string]any, noExecuteTaints []map[string]any) bool {
	for _, t := range noExecuteTaints {
		if !PodToleratesTaint(podSpec, t, true) {
			return false
		}
	}
	return true
}

// FailPodsBoundToNode transitions active non-terminal Pods bound to nodeName to phase=Failed.
func FailPodsBoundToNode(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	allowedNamespaces map[string]bool,
	nodeName, reason, message string,
	noExecuteTaints []map[string]any,
	failedPodKeysOut map[[2]string]bool,
) (int, error) {
	qSel := "spec.nodeName=" + url.QueryEscape(nodeName)
	_, raw, err := CheckedAPIRequest(
		ctx, client, "GET",
		"/api/v1/pods?fieldSelector="+qSel,
		nil, "", false,
		fmt.Sprintf("List pods bound to Node '%s'", nodeName),
	)
	if err != nil {
		return 0, err
	}
	if len(raw) == 0 {
		return 0, nil
	}
	var listResp struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(raw, &listResp); err != nil {
		return 0, err
	}
	nowISO := time.Now().UTC().Format(time.RFC3339)
	failedCount := 0
	for _, pod := range listResp.Items {
		meta := asMap(pod["metadata"])
		if meta == nil {
			continue
		}
		ns := asString(meta["namespace"])
		if ns == "" {
			ns = "default"
		}
		pName := asString(meta["name"])
		if pName == "" || (len(allowedNamespaces) > 0 && !allowedNamespaces[ns]) {
			continue
		}
		if meta["deletionTimestamp"] != nil {
			continue
		}
		pStatus := asMap(pod["status"])
		phase := asString(pStatus["phase"])
		if phase == "Succeeded" || phase == "Failed" {
			continue
		}
		pSpec := asMap(pod["spec"])
		if len(noExecuteTaints) > 0 && podToleratesAllNoExecuteTaints(pSpec, noExecuteTaints) {
			continue
		}
		startTime := asString(pStatus["startTime"])
		if startTime == "" {
			startTime = nowISO
		}
		var cStatuses []map[string]any
		for _, cRaw := range asSlice(pSpec["containers"]) {
			c := asMap(cRaw)
			if c == nil {
				continue
			}
			cName := asString(c["name"])
			if cName == "" {
				cName = "pause"
			}
			cImg := asString(c["image"])
			if cImg == "" {
				cImg = "registry.k8s.io/pause:3.10"
			}
			cStatuses = append(cStatuses, map[string]any{
				"name":         cName,
				"image":        cImg,
				"ready":        false,
				"started":      false,
				"restartCount": 0,
				"state": map[string]any{
					"terminated": map[string]any{
						"exitCode":   137,
						"reason":     reason,
						"message":    message,
						"startedAt":  startTime,
						"finishedAt": nowISO,
					},
				},
			})
		}
		statusPatch := map[string]any{
			"status": map[string]any{
				"phase":   "Failed",
				"reason":  reason,
				"message": message,
				"conditions": []map[string]any{
					{"type": "Initialized", "status": "True", "lastTransitionTime": nowISO},
					{"type": "PodScheduled", "status": "True", "lastTransitionTime": nowISO},
					{"type": "Ready", "status": "False", "reason": reason, "lastTransitionTime": nowISO},
					{"type": "ContainersReady", "status": "False", "reason": reason, "lastTransitionTime": nowISO},
				},
				"containerStatuses": cStatuses,
			},
		}
		pStatusCode, _, patchErr := CheckedAPIRequest(
			ctx, client, "PATCH",
			fmt.Sprintf("/api/v1/namespaces/%s/pods/%s/status", ns, pName),
			statusPatch, "application/merge-patch+json", true,
			fmt.Sprintf("Fail bound Pod '%s/%s' on Node '%s'", ns, pName, nodeName),
		)
		if patchErr != nil {
			return failedCount, patchErr
		}
		if pStatusCode >= 200 && pStatusCode < 300 {
			failedCount++
			if failedPodKeysOut != nil {
				failedPodKeysOut[[2]string{ns, pName}] = true
			}
		}
	}
	return failedCount, nil
}

// PatchNodeReadyCondition patches Node /status Ready condition while preserving allocatable/capacity.
// Returns (false, nil) only when ignoreNotFound is true and the Node returned HTTP 404.
func PatchNodeReadyCondition(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	nodeName, readyStatus, reason, message string,
	extraStatus map[string]any,
	ignoreNotFound bool,
) (bool, error) {
	nowISO := time.Now().UTC().Format(time.RFC3339)
	statusBody := map[string]any{
		"conditions": []map[string]any{
			{
				"type":               "Ready",
				"status":             readyStatus,
				"reason":             reason,
				"message":            message,
				"lastHeartbeatTime":  nowISO,
				"lastTransitionTime": nowISO,
			},
		},
		"phase": "Running",
	}
	if extraStatus != nil {
		for _, k := range []string{"allocatable", "capacity", "nodeInfo"} {
			if v, ok := extraStatus[k]; ok && v != nil {
				if m, isMap := v.(map[string]any); !isMap || len(m) > 0 {
					statusBody[k] = v
				}
			}
		}
	}
	stCode, _, err := CheckedAPIRequest(
		ctx, client, "PATCH",
		fmt.Sprintf("/api/v1/nodes/%s/status", nodeName),
		map[string]any{"status": statusBody},
		"application/merge-patch+json",
		ignoreNotFound,
		fmt.Sprintf("Patch Node '%s' status", nodeName),
	)
	if err != nil {
		return false, err
	}
	return stCode != 404, nil
}

// PatchNodeStatusResources patches Node /status allocatable/capacity/nodeInfo fields without modifying Ready.
func PatchNodeStatusResources(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	nodeName string,
	extraStatus map[string]any,
	ignoreNotFound bool,
) (bool, error) {
	if extraStatus == nil {
		return true, nil
	}
	statusBody := make(map[string]any)
	for _, k := range []string{"allocatable", "capacity", "nodeInfo"} {
		if v, ok := extraStatus[k]; ok && v != nil {
			if m, isMap := v.(map[string]any); !isMap || len(m) > 0 {
				statusBody[k] = v
			}
		}
	}
	if len(statusBody) == 0 {
		return true, nil
	}
	stCode, _, err := CheckedAPIRequest(
		ctx, client, "PATCH",
		fmt.Sprintf("/api/v1/nodes/%s/status", nodeName),
		map[string]any{"status": statusBody},
		"application/merge-patch+json",
		ignoreNotFound,
		fmt.Sprintf("Patch Node '%s' status resources", nodeName),
	)
	if err != nil {
		return false, err
	}
	return stCode != 404, nil
}

// InfraEventDeps carries replay queue-dependency tracking for ExecuteScheduledInfraEvent.
type InfraEventDeps struct {
	EventHeap                []ScheduledWorkflow
	CancelledUnsubmittedKeys map[OwnerKey]bool
	ActiveInitialWLs         []InitialWorkloadPodGroup
	LQToCQ                   map[[2]string]string
	CQToCohort               map[string]string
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
			return deps.CQToCohort[cqName] == targetName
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
	stWL, rawWL, err := client.APIRequest(ctx, "GET", "/apis/kueue.x-k8s.io/v1beta2/workloads", nil, "", k8sclient.DefaultRequestOptions())
	if err != nil || stWL != 200 || len(rawWL) == 0 {
		return true, "transient workload API check"
	}
	var wlResp struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(rawWL, &wlResp); err != nil {
		return true, "workload JSON parse retry"
	}

	seenOwnerNamesByNS := make(map[string]map[string]bool)
	for _, wl := range wlResp.Items {
		wMeta := asMap(wl["metadata"])
		wNS := asString(wMeta["namespace"])
		if wNS == "" {
			wNS = "default"
		}
		wName := asString(wMeta["name"])
		for _, rawOref := range asSlice(wMeta["ownerReferences"]) {
			oref := asMap(rawOref)
			if oref != nil && asString(oref["name"]) != "" {
				if seenOwnerNamesByNS[wNS] == nil {
					seenOwnerNamesByNS[wNS] = make(map[string]bool)
				}
				seenOwnerNamesByNS[wNS][asString(oref["name"])] = true
			}
		}
		wSpec := asMap(wl["spec"])
		if active, ok := wSpec["active"].(bool); ok && !active {
			continue
		}
		wStatus := asMap(wl["status"])
		isFinished := false
		for _, rawC := range asSlice(wStatus["conditions"]) {
			c := asMap(rawC)
			if c != nil && asString(c["type"]) == "Finished" && asString(c["status"]) == "True" {
				isFinished = true
				break
			}
		}
		if isFinished {
			continue
		}
		wLQ := asString(wSpec["queueName"])
		admCQ := asString(asMap(wStatus["admission"])["clusterQueue"])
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

// PodBelongsToWorkflow reports whether podDoc belongs strictly to delEv via exact name, owner labels, or ownerReferences.
func PodBelongsToWorkflow(
	podDoc map[string]any,
	delEv ScheduledWorkflowDeletion,
	ownedJobNames, ownedRSNames map[string]bool,
) bool {
	pm := asMap(podDoc["metadata"])
	pn := asString(pm["name"])
	if pn == "" {
		return false
	}
	target := delEv.AppliedName
	if delEv.ManifestKind == "Pod" && delEv.ObjectKind != "PodGroup" {
		return pn == target
	}
	for _, rawRef := range asSlice(pm["ownerReferences"]) {
		ref := asMap(rawRef)
		if ref == nil {
			continue
		}
		rKind := asString(ref["kind"])
		rName := asString(ref["name"])
		if rName == target && (delEv.ManifestKind == "" || rKind == delEv.ManifestKind || rKind == delEv.ObjectKind) {
			return true
		}
		if rKind == "Job" && ownedJobNames[rName] {
			return true
		}
		if rKind == "ReplicaSet" && ownedRSNames[rName] {
			return true
		}
	}
	plbls := asMap(pm["labels"])
	panns := asMap(pm["annotations"])
	switch delEv.ManifestKind {
	case "Job":
		if asString(plbls["batch.kubernetes.io/job-name"]) == target || asString(plbls["job-name"]) == target {
			return true
		}
	case "JobSet":
		if asString(plbls["jobset.sigs.k8s.io/jobset-name"]) == target {
			return true
		}
		if ownedJobNames[asString(plbls["batch.kubernetes.io/job-name"])] || ownedJobNames[asString(plbls["job-name"])] {
			return true
		}
	}
	if delEv.ObjectKind == "PodGroup" && (asString(panns["kueue.x-k8s.io/pod-group-name"]) == target || asString(plbls["kueue.x-k8s.io/pod-group-name"]) == target) {
		return true
	}
	if delEv.ObjectKind == "LeaderWorkerSet" && asString(plbls["leaderworkerset.sigs.k8s.io/name"]) == target {
		return true
	}
	if (delEv.ObjectKind == "RayCluster" || delEv.ObjectKind == "RayJob") && asString(plbls["ray.io/cluster"]) == target {
		return true
	}
	return false
}

// DeleteWorkflowAndChildren foreground-deletes a workflow, its owned Jobs/ReplicaSets/Pods, and optionally waits for 404.
func DeleteWorkflowAndChildren(ctx context.Context, client *k8sclient.ChamberClient, delEv ScheduledWorkflowDeletion, waitGone bool) error {
	delPath, err := deleteRESTPath(delEv.ManifestAPIVersion, delEv.ManifestKind, delEv.Namespace, delEv.AppliedName)
	if err != nil {
		return err
	}
	delOpts := map[string]any{
		"apiVersion":        "meta/v1",
		"kind":              "DeleteOptions",
		"propagationPolicy": "Foreground",
	}

	ownedJobNames := make(map[string]bool)
	ownedRSNames := make(map[string]bool)
	if delEv.ManifestKind == "JobSet" {
		if items, listErr := client.ListItems(ctx, fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs", delEv.Namespace), k8sclient.DefaultRequestOptions()); listErr == nil {
			for _, jIt := range items {
				jm := asMap(jIt["metadata"])
				jn := asString(jm["name"])
				if jn == "" {
					continue
				}
				jlbls := asMap(jm["labels"])
				matched := asString(jlbls["jobset.sigs.k8s.io/jobset-name"]) == delEv.AppliedName
				if !matched {
					for _, rawRef := range asSlice(jm["ownerReferences"]) {
						if ref := asMap(rawRef); ref != nil && asString(ref["kind"]) == "JobSet" && asString(ref["name"]) == delEv.AppliedName {
							matched = true
							break
						}
					}
				}
				if matched {
					ownedJobNames[jn] = true
				}
			}
		}
	} else if delEv.ManifestKind == "Deployment" {
		if items, listErr := client.ListItems(ctx, fmt.Sprintf("/apis/apps/v1/namespaces/%s/replicasets", delEv.Namespace), k8sclient.DefaultRequestOptions()); listErr == nil {
			for _, rsIt := range items {
				rsm := asMap(rsIt["metadata"])
				rsn := asString(rsm["name"])
				if rsn == "" {
					continue
				}
				for _, rawRef := range asSlice(rsm["ownerReferences"]) {
					if ref := asMap(rawRef); ref != nil && asString(ref["kind"]) == "Deployment" && asString(ref["name"]) == delEv.AppliedName {
						ownedRSNames[rsn] = true
						break
					}
				}
			}
		}
	}

	if _, _, err := CheckedAPIRequest(ctx, client, "DELETE", delPath, delOpts, "application/json", true, fmt.Sprintf("Delete %s '%s/%s'", delEv.ManifestKind, delEv.Namespace, delEv.AppliedName)); err != nil {
		return err
	}
	jobNames := make([]string, 0, len(ownedJobNames))
	for jn := range ownedJobNames {
		jobNames = append(jobNames, jn)
	}
	sort.Strings(jobNames)
	for _, jn := range jobNames {
		if _, _, err := CheckedAPIRequest(ctx, client, "DELETE", fmt.Sprintf("/apis/batch/v1/namespaces/%s/jobs/%s", delEv.Namespace, jn), delOpts, "application/json", true, fmt.Sprintf("Delete owned Job '%s/%s'", delEv.Namespace, jn)); err != nil {
			return err
		}
	}
	rsNames := make([]string, 0, len(ownedRSNames))
	for rsn := range ownedRSNames {
		rsNames = append(rsNames, rsn)
	}
	sort.Strings(rsNames)
	for _, rsn := range rsNames {
		if _, _, err := CheckedAPIRequest(ctx, client, "DELETE", fmt.Sprintf("/apis/apps/v1/namespaces/%s/replicasets/%s", delEv.Namespace, rsn), delOpts, "application/json", true, fmt.Sprintf("Delete owned ReplicaSet '%s/%s'", delEv.Namespace, rsn)); err != nil {
			return err
		}
	}

	if pods, listErr := client.ListItems(ctx, fmt.Sprintf("/api/v1/namespaces/%s/pods", delEv.Namespace), k8sclient.DefaultRequestOptions()); listErr == nil {
		for _, pIt := range pods {
			pn := asString(asMap(pIt["metadata"])["name"])
			if pn != "" && PodBelongsToWorkflow(pIt, delEv, ownedJobNames, ownedRSNames) {
				if _, _, err := CheckedAPIRequest(
					ctx, client, "DELETE",
					fmt.Sprintf("/api/v1/namespaces/%s/pods/%s?gracePeriodSeconds=0", delEv.Namespace, pn),
					nil, "", true, fmt.Sprintf("Delete owned Pod '%s/%s'", delEv.Namespace, pn),
				); err != nil {
					return err
				}
			}
		}
	}

	if waitGone {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			stChk, _, _ := client.APIRequest(ctx, "GET", delPath, nil, "", k8sclient.DefaultRequestOptions())
			if stChk == 404 {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	return nil
}
