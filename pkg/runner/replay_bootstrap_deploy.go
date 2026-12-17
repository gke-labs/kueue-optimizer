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
	"fmt"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func buildSinglePodDeploymentWorkloadStatus(idep InitialDeploymentBootstrap, wlDoc map[string]any, placement, wlTS string) map[string]any {
	podSets := asSlice(asMap(wlDoc["spec"])["podSets"])
	psName := "main"
	if len(podSets) > 0 {
		if n := asString(asMap(podSets[0])["name"]); n != "" {
			psName = n
		}
	}

	cqRGs := asSlice(asMap(idep.CQDoc["spec"])["resourceGroups"])
	coveredToFlavors := make(map[string][]string)
	var allCQFlavors []string
	seenFlv := make(map[string]bool)
	for _, rawRG := range cqRGs {
		rg := asMap(rawRG)
		if rg == nil {
			continue
		}
		var flvs []string
		for _, rawF := range asSlice(rg["flavors"]) {
			if fn := asString(asMap(rawF)["name"]); fn != "" {
				flvs = append(flvs, fn)
				if !seenFlv[fn] {
					seenFlv[fn] = true
					allCQFlavors = append(allCQFlavors, fn)
				}
			}
		}
		for _, rawCR := range asSlice(rg["coveredResources"]) {
			if cr := asString(rawCR); cr != "" {
				coveredToFlavors[cr] = flvs
			}
		}
	}

	var nodeDoc map[string]any
	if placement != "" {
		nodeDoc = idep.NodesByName[placement]
	}
	matchesFlv := func(nD, fD map[string]any) bool {
		if nD == nil || fD == nil {
			return true
		}
		reqLbls := asMap(asMap(fD["spec"])["nodeLabels"])
		if len(reqLbls) == 0 {
			return true
		}
		nLbls := asMap(asMap(nD["metadata"])["labels"])
		for k, v := range reqLbls {
			if asString(nLbls[k]) != asString(v) {
				return false
			}
		}
		return true
	}
	pickFlv := func(cands []string) string {
		for _, fn := range cands {
			if matchesFlv(nodeDoc, idep.FlavorsByName[fn]) {
				return fn
			}
		}
		if len(cands) > 0 {
			return cands[0]
		}
		return "default-flavor"
	}

	scrapedFlavorsByRK := make(map[string]map[string]bool)
	for _, sPSA := range idep.ScrapedPodSetAssignments {
		for rk, rawFN := range asMap(sPSA["flavors"]) {
			fn := asString(rawFN)
			if _, ok := idep.FlavorsByName[fn]; ok {
				if scrapedFlavorsByRK[rk] == nil {
					scrapedFlavorsByRK[rk] = make(map[string]bool)
				}
				scrapedFlavorsByRK[rk][fn] = true
			}
		}
	}
	pickScrapedFlv := func(rk string) string {
		cands := scrapedFlavorsByRK[rk]
		if len(cands) == 0 {
			return ""
		}
		sortedCands := sortedMapKeys(cands)
		if nodeDoc != nil {
			for _, fn := range sortedCands {
				if matchesFlv(nodeDoc, idep.FlavorsByName[fn]) {
					return fn
				}
			}
			return ""
		}
		if len(sortedCands) == 1 {
			return sortedCands[0]
		}
		return ""
	}

	var targetResources []string
	for rk := range idep.PerPodRequests {
		if _, ok := coveredToFlavors[rk]; ok {
			targetResources = append(targetResources, rk)
		}
	}
	if len(targetResources) == 0 {
		for rk := range idep.PerPodRequests {
			if rk != "ephemeral-storage" {
				targetResources = append(targetResources, rk)
			}
		}
	}
	sort.Strings(targetResources)

	flavorsMap := make(map[string]any, len(targetResources))
	assignedFlvSet := make(map[string]bool, len(targetResources))
	resourceUsage := make(map[string]any, len(targetResources))
	assignedTASTopo := ""
	for _, rk := range targetResources {
		flvName := pickScrapedFlv(rk)
		if flvName == "" {
			cands := coveredToFlavors[rk]
			if len(cands) == 0 {
				cands = allCQFlavors
			}
			flvName = pickFlv(cands)
		}
		flavorsMap[rk] = flvName
		assignedFlvSet[flvName] = true
		rawReq := idep.PerPodRequests[rk]
		if rawReq == "" {
			rawReq = "0"
		}
		resourceUsage[rk] = schema.MultiplyK8sQuantityExact(rawReq, 1, rk)
		if flvDoc := idep.FlavorsByName[flvName]; flvDoc != nil {
			if topoRef := asString(asMap(flvDoc["spec"])["topologyName"]); topoRef != "" && assignedTASTopo == "" {
				assignedTASTopo = topoRef
			}
		}
	}

	psa := map[string]any{
		"name":          psName,
		"count":         1,
		"flavors":       flavorsMap,
		"resourceUsage": resourceUsage,
	}
	if assignedTASTopo != "" && placement != "" {
		if topoDoc, ok := idep.TopologiesByName[assignedTASTopo]; ok {
			var topoLevels []string
			for _, rawLv := range asSlice(asMap(topoDoc["spec"])["levels"]) {
				if nl := asString(asMap(rawLv)["nodeLabel"]); nl != "" {
					topoLevels = append(topoLevels, nl)
				}
			}
			if ta := schema.BuildTopologyAssignment([]string{placement}, topoLevels, idep.NodesByName); ta != nil {
				psa["topologyAssignment"] = ta
			}
		}
	}

	statusDoc := map[string]any{
		"admission": map[string]any{
			"clusterQueue":      idep.ClusterQueueName,
			"podSetAssignments": []any{psa},
		},
		"conditions": []any{
			map[string]any{
				"type":               "QuotaReserved",
				"status":             "True",
				"reason":             "QuotaReserved",
				"message":            "Pre-admitted initial Deployment replica at scenario start",
				"lastTransitionTime": wlTS,
				"observedGeneration": 1,
			},
			map[string]any{
				"type":               "Admitted",
				"status":             "True",
				"reason":             "Admitted",
				"message":            "Pre-admitted initial Deployment replica at scenario start",
				"lastTransitionTime": wlTS,
				"observedGeneration": 1,
			},
			map[string]any{
				"type":               "PodsReady",
				"status":             "True",
				"reason":             "Started",
				"message":            "All pods reached readiness and the workload is running",
				"lastTransitionTime": wlTS,
				"observedGeneration": 1,
			},
		},
	}
	if applicableChecks := CQApplicableAdmissionChecks(idep.CQDoc, assignedFlvSet); len(applicableChecks) > 0 {
		acList := make([]any, 0, len(applicableChecks))
		for _, acName := range applicableChecks {
			acList = append(acList, map[string]any{
				"name":               acName,
				"state":              "Ready",
				"lastTransitionTime": wlTS,
				"message":            "Pre-admitted at t0",
			})
		}
		statusDoc["admissionChecks"] = acList
	}
	return statusDoc
}

// BootstrapInitialDeployments bootstraps t0 apps/v1 Deployments (including paused unpause->ready->backdate->re-pause).
func BootstrapInitialDeployments(
	ctx context.Context,
	client *k8sclient.ChamberClient,
	initialDeployments []InitialDeploymentBootstrap,
	out io.Writer,
) error {
	if len(initialDeployments) == 0 {
		return nil
	}
	totalAdmitted, totalDesired := 0, 0
	for _, d := range initialDeployments {
		totalAdmitted += d.AdmittedReplicas
		totalDesired += d.DesiredReplicas
	}
	if out != nil {
		fmt.Fprintf(
			out,
			"==> Bootstrapping %d t0 Deployment(s) (%d/%d replica(s) pre-admitted) before queue activation...\n",
			len(initialDeployments), totalAdmitted, totalDesired,
		)
	}

	initialApplyDocs := make([]map[string]any, 0, len(initialDeployments))
	var pausedToRestore []map[string]any
	for _, d := range initialDeployments {
		if d.AdmittedReplicas > 0 && asBool(asMap(d.Manifest["spec"])["paused"]) {
			unpaused := deepCopyMap(d.Manifest)
			ensureMap(unpaused, "spec")["paused"] = false
			initialApplyDocs = append(initialApplyDocs, unpaused)
			pausedToRestore = append(pausedToRestore, d.Manifest)
		} else {
			initialApplyDocs = append(initialApplyDocs, d.Manifest)
		}
	}
	if err := client.ApplyManifestsParallel(ctx, initialApplyDocs, 16, ""); err != nil {
		return err
	}

	if out != nil {
		for i, idep := range initialDeployments {
			if i >= 8 {
				break
			}
			tasTag := ""
			if idep.IsTAS {
				tasTag = " [TAS]"
			}
			fmt.Fprintf(
				out,
				"    [Initial Deployment] %s/%s -> cq=%s lq=%s ready=%d/%d%s\n",
				idep.Namespace, idep.AppliedName, idep.ClusterQueueName, idep.LocalQueueName,
				idep.AdmittedReplicas, idep.DesiredReplicas, tasTag,
			)
		}
		if len(initialDeployments) > 8 {
			fmt.Fprintf(out, "    ... and %d more initial Deployments.\n", len(initialDeployments)-8)
		}
	}

	type activeDep struct {
		idx  int
		idep InitialDeploymentBootstrap
	}
	var activeDeps []activeDep
	nsSet := make(map[string]bool)
	for i, idep := range initialDeployments {
		if idep.AdmittedReplicas > 0 {
			activeDeps = append(activeDeps, activeDep{idx: i, idep: idep})
			nsSet[idep.Namespace] = true
		}
	}
	if len(activeDeps) == 0 {
		return nil
	}

	namespaces := sortedMapKeys(nsSet)
	type podWLPair struct {
		podName string
		wlDoc   map[string]any
	}
	matchedByIdx := make(map[int][]podWLPair)
	waitStart := time.Now()
	waitDeadline := waitStart.Add(30 * time.Second)

	for time.Now().Before(waitDeadline) {
		rsByDep := make(map[[2]string]map[string]bool)
		podsByRS := make(map[[2]string][]string)
		wlByPod := make(map[[2]string]map[string]any)

		for _, nsQ := range namespaces {
			if rsItems, err := client.ListItems(ctx, fmt.Sprintf("/apis/apps/v1/namespaces/%s/replicasets", nsQ), k8sclient.DefaultRequestOptions()); err == nil {
				for _, rsIt := range rsItems {
					rsm := asMap(rsIt["metadata"])
					rsn := asString(rsm["name"])
					if rsn == "" {
						continue
					}
					for _, rawRef := range asSlice(rsm["ownerReferences"]) {
						ref := asMap(rawRef)
						if ref != nil && asString(ref["kind"]) == "Deployment" && asString(ref["name"]) != "" {
							k := [2]string{nsQ, asString(ref["name"])}
							if rsByDep[k] == nil {
								rsByDep[k] = make(map[string]bool)
							}
							rsByDep[k][rsn] = true
						}
					}
				}
			}
			if podItems, err := client.ListItems(ctx, fmt.Sprintf("/api/v1/namespaces/%s/pods", nsQ), k8sclient.DefaultRequestOptions()); err == nil {
				for _, pIt := range podItems {
					pm := asMap(pIt["metadata"])
					pn := asString(pm["name"])
					if pn == "" {
						continue
					}
					for _, rawRef := range asSlice(pm["ownerReferences"]) {
						ref := asMap(rawRef)
						if ref != nil && asString(ref["kind"]) == "ReplicaSet" && asString(ref["name"]) != "" {
							k := [2]string{nsQ, asString(ref["name"])}
							podsByRS[k] = append(podsByRS[k], pn)
						}
					}
				}
			}
			if wlItems, err := client.ListItems(ctx, fmt.Sprintf("/apis/kueue.x-k8s.io/v1beta2/namespaces/%s/workloads", nsQ), k8sclient.DefaultRequestOptions()); err == nil {
				for _, wlIt := range wlItems {
					wm := asMap(wlIt["metadata"])
					for _, rawRef := range asSlice(wm["ownerReferences"]) {
						ref := asMap(rawRef)
						if ref != nil && asString(ref["kind"]) == "Pod" && asString(ref["name"]) != "" {
							wlByPod[[2]string{nsQ, asString(ref["name"])}] = wlIt
							break
						}
					}
				}
			}
		}

		allReady := true
		elapsed := time.Since(waitStart).Seconds()
		for _, ad := range activeDeps {
			if _, ok := matchedByIdx[ad.idx]; ok {
				continue
			}
			var ownedPods []string
			for rsn := range rsByDep[[2]string{ad.idep.Namespace, ad.idep.AppliedName}] {
				ownedPods = append(ownedPods, podsByRS[[2]string{ad.idep.Namespace, rsn}]...)
			}
			sort.Strings(ownedPods)
			var curPairs []podWLPair
			for _, pn := range ownedPods {
				if wlDoc, ok := wlByPod[[2]string{ad.idep.Namespace, pn}]; ok {
					curPairs = append(curPairs, podWLPair{podName: pn, wlDoc: wlDoc})
				}
			}
			allDesired := len(ownedPods) >= ad.idep.DesiredReplicas && len(curPairs) >= ad.idep.DesiredReplicas
			enoughAfterGrace := len(curPairs) >= ad.idep.AdmittedReplicas && elapsed >= 3.0
			if allDesired || enoughAfterGrace {
				matchedByIdx[ad.idx] = curPairs[:ad.idep.AdmittedReplicas]
			} else {
				allReady = false
			}
		}
		if allReady {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}

	for _, ad := range activeDeps {
		if len(matchedByIdx[ad.idx]) < ad.idep.AdmittedReplicas {
			return fmt.Errorf(
				"timed out waiting for Kueue Workloads of t0 Deployment '%s/%s' (got %d/%d)",
				ad.idep.Namespace, ad.idep.AppliedName, len(matchedByIdx[ad.idx]), ad.idep.AdmittedReplicas,
			)
		}
	}

	refNow := time.Now().UTC()
	nowTS := refNow.Format(time.RFC3339)
	rawAges := make([]float64, len(initialDeployments))
	for i, d := range initialDeployments {
		rawAges[i] = d.OriginalAgeSec
	}
	depAgeOffsets := ComputeT0AdmissionAgeOffsets(rawAges)

	type patchTask struct {
		ns     string
		wlName string
		status map[string]any
	}
	var initialTasks []patchTask
	var finalTasks []patchTask
	var admittedPodKeys [][2]string
	for _, ad := range activeDeps {
		wlTS := refNow.Add(-time.Duration(depAgeOffsets[ad.idx] * float64(time.Second))).UTC().Format(time.RFC3339)
		for idxP, pair := range matchedByIdx[ad.idx] {
			wlName := asString(asMap(pair.wlDoc["metadata"])["name"])
			plc := ""
			if idxP < len(ad.idep.Placements) {
				plc = ad.idep.Placements[idxP]
			}
			initialTasks = append(initialTasks, patchTask{
				ns: ad.idep.Namespace, wlName: wlName,
				status: buildSinglePodDeploymentWorkloadStatus(ad.idep, pair.wlDoc, plc, nowTS),
			})
			finalTasks = append(finalTasks, patchTask{
				ns: ad.idep.Namespace, wlName: wlName,
				status: buildSinglePodDeploymentWorkloadStatus(ad.idep, pair.wlDoc, plc, wlTS),
			})
			admittedPodKeys = append(admittedPodKeys, [2]string{ad.idep.Namespace, pair.podName})
		}
	}

	patchBatch := func(tasks []patchTask) error {
		var mu sync.Mutex
		var firstErr error
		runParallel(len(tasks), min(16, len(tasks)), func(i int) {
			t := tasks[i]
			_, _, err := CheckedAPIRequest(
				ctx, client, "PATCH",
				fmt.Sprintf("/apis/kueue.x-k8s.io/v1beta2/namespaces/%s/workloads/%s/status", t.ns, t.wlName),
				map[string]any{"status": t.status}, "application/merge-patch+json", false,
				fmt.Sprintf("Failed to patch t0 Deployment Workload status '%s/%s'", t.ns, t.wlName),
			)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
		})
		return firstErr
	}

	if err := patchBatch(initialTasks); err != nil {
		return err
	}
	if err := client.WaitForPodsRunning(ctx, admittedPodKeys, 120*time.Second, true); err != nil {
		return err
	}
	if err := patchBatch(finalTasks); err != nil {
		return err
	}
	if len(pausedToRestore) > 0 {
		if err := client.ApplyManifestsParallel(ctx, pausedToRestore, 16, ""); err != nil {
			return err
		}
	}
	return nil
}
