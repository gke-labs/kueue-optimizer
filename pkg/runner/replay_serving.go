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
	"sort"
	"strings"
	"time"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func (s *singleClusterReplayState) isKnownStandalonePod(nsVal, podName string) bool {
	return podName != "" && s.knownStandalonePodNamesByNS[nsVal][podName]
}

func (s *singleClusterReplayState) isKnownStandalonePodWLName(nsVal, wlName string) bool {
	if !strings.HasPrefix(wlName, "pod-") {
		return false
	}
	for sp := range s.knownStandalonePodNamesByNS[nsVal] {
		if WorkloadNameMatchesOwner(wlName, "Pod", sp) {
			return true
		}
	}
	return false
}

func isCurrentlyAdmittedServingWL(wlDoc map[string]any) bool {
	stObj := asMap(wlDoc["status"])
	conds := asSlice(stObj["conditions"])
	for _, rawC := range conds {
		c := asMap(rawC)
		if c == nil {
			continue
		}
		ct := asString(c["type"])
		if (ct == "Evicted" || ct == "Preempted") && asString(c["status"]) == "True" {
			return false
		}
	}
	if asString(asMap(stObj["admission"])["clusterQueue"]) != "" {
		return true
	}
	for _, rawC := range conds {
		c := asMap(rawC)
		if c != nil && asString(c["type"]) == "Admitted" && asString(c["status"]) == "True" {
			return true
		}
	}
	return false
}

func ownerPodName(wlDoc map[string]any) string {
	for _, rawO := range asSlice(asMap(wlDoc["metadata"])["ownerReferences"]) {
		o := asMap(rawO)
		if o != nil && asString(o["kind"]) == "Pod" && asString(o["name"]) != "" {
			return asString(o["name"])
		}
	}
	return ""
}

func hasServingMarker(ann map[string]any) bool {
	if ann == nil {
		return false
	}
	return strings.EqualFold(asString(ann["kueue-optimizer.gke.io/long-running-pod"]), "true") ||
		strings.EqualFold(asString(ann["kueue.x-k8s.io/pod-suspending-parent"]), "deployment")
}

func (s *singleClusterReplayState) matchDeployForServingWL(nsVal string, wlDoc map[string]any) string {
	podRef := ownerPodName(wlDoc)
	if podRef == "" {
		return ""
	}
	best := ""
	for candDep := range s.knownDeployNamesByNS[nsVal] {
		if strings.HasPrefix(podRef, candDep+"-") && len(candDep) > len(best) {
			best = candDep
		}
	}
	return best
}

func (s *singleClusterReplayState) classifyServingWorkloadDoc(
	nsVal string,
	wlDoc map[string]any,
	ownerPodAnn map[string]any,
	hasOwnerPodAnn bool,
) (bool, string) {
	wlName := asString(asMap(wlDoc["metadata"])["name"])
	wk := [2]string{nsVal, wlName}
	if cached, ok := s.servingClassByWL[wk]; ok {
		return cached.IsServing, cached.DeploymentName
	}

	wmAnn := asMap(asMap(wlDoc["metadata"])["annotations"])
	srvMarker := hasServingMarker(wmAnn)
	for _, rawPS := range asSlice(asMap(wlDoc["spec"])["podSets"]) {
		if ps := asMap(rawPS); ps != nil {
			psAnn := asMap(asMap(asMap(ps["template"])["metadata"])["annotations"])
			srvMarker = srvMarker || hasServingMarker(psAnn)
		}
	}

	oPod := ownerPodName(wlDoc)
	isKnownStandalone := s.isKnownStandalonePod(nsVal, oPod)
	var result *servingClass
	if hasOwnerPodAnn {
		depAnn := strings.TrimSpace(asString(ownerPodAnn["kueue-optimizer.gke.io/deployment-name"]))
		srvMarker = srvMarker || hasServingMarker(ownerPodAnn)
		hasFinitePodExec := strings.TrimSpace(asString(ownerPodAnn["kueue-optimizer.gke.io/pod-execution-time-seconds"])) != ""
		if depAnn != "" {
			result = &servingClass{IsServing: true, DeploymentName: depAnn}
		} else if (hasFinitePodExec || isKnownStandalone) && !srvMarker {
			result = &servingClass{IsServing: false}
		}
	} else if isKnownStandalone && !srvMarker {
		result = &servingClass{IsServing: false}
	}
	if result == nil {
		if depN := s.matchDeployForServingWL(nsVal, wlDoc); depN != "" {
			result = &servingClass{IsServing: true, DeploymentName: depN}
		} else {
			result = &servingClass{IsServing: srvMarker}
		}
	}
	if (hasOwnerPodAnn || isKnownStandalone) && wlName != "" {
		s.servingClassByWL[wk] = *result
	}
	return result.IsServing, result.DeploymentName
}

func (s *singleClusterReplayState) nonServingFinishedKeys(keys map[[2]string]bool) map[[2]string]bool {
	if len(s.knownDeployNamesByNS) == 0 && len(s.servingWLKeys) == 0 {
		out := make(map[[2]string]bool, len(keys))
		for k := range keys {
			out[k] = true
		}
		return out
	}
	out := make(map[[2]string]bool, len(keys))
	for k := range keys {
		if s.servingWLKeys[k] {
			continue
		}
		if s.nonServingWLKeys[k] {
			out[k] = true
			continue
		}
		if s.isKnownStandalonePodWLName(k[0], k[1]) {
			s.nonServingWLKeys[k] = true
			out[k] = true
			continue
		}
		if strings.HasPrefix(k[1], "pod-") {
			isDepPod := false
			for d := range s.knownDeployNamesByNS[k[0]] {
				if strings.HasPrefix(k[1], "pod-"+d+"-") {
					isDepPod = true
					break
				}
			}
			if isDepPod {
				s.servingWLKeys[k] = true
				continue
			}
		}
		out[k] = true
	}
	return out
}

func (s *singleClusterReplayState) syncServingWorkloads(
	ctx context.Context,
	markDeletedDeploy *[2]string,
	workloadsOverride []map[string]any,
	targetNamespaces []string,
) {
	if len(s.knownDeployNamesByNS) == 0 {
		return
	}
	nowSync := time.Now().UTC()
	nowISO := nowSync.Format(time.RFC3339)
	curWLs := make(map[[2]string]map[string]any)
	curDepTotalCounts := make(map[[2]string]int)
	ownerGoneTS := make(map[[2]string]string)
	nodeFailedWLKeys := make(map[[2]string]bool)
	queryAllOK := true

	var deployNSS []string
	for nsK := range s.knownDeployNamesByNS {
		if nsK != "" && nsK != s.bundle.InfraPodsNamespace {
			deployNSS = append(deployNSS, nsK)
		}
	}
	sort.Strings(deployNSS)

	nsScope := deployNSS
	if targetNamespaces != nil {
		nsScope = nil
		scopeSet := make(map[string]bool)
		for _, nsK := range targetNamespaces {
			if len(s.knownDeployNamesByNS[nsK]) > 0 && nsK != s.bundle.InfraPodsNamespace && !scopeSet[nsK] {
				scopeSet[nsK] = true
				nsScope = append(nsScope, nsK)
			}
		}
		if len(scopeSet) != len(deployNSS) {
			queryAllOK = false
		}
	}

	var wlsByNS map[string][]map[string]any
	if workloadsOverride != nil {
		wlsByNS = make(map[string][]map[string]any, len(nsScope))
		for _, nsQ := range nsScope {
			wlsByNS[nsQ] = nil
		}
		for _, wOv := range workloadsOverride {
			if wOv == nil {
				continue
			}
			wOvNS := asString(asMap(wOv["metadata"])["namespace"])
			if wOvNS == "" {
				wOvNS = "default"
			}
			if _, ok := wlsByNS[wOvNS]; ok {
				wlsByNS[wOvNS] = append(wlsByNS[wOvNS], wOv)
			}
		}
	}

	for _, nsQ := range nsScope {
		var wlItems []map[string]any
		if wlsByNS != nil {
			wlItems = wlsByNS[nsQ]
		} else {
			items, err := s.client.ListItems(ctx, fmt.Sprintf("/apis/kueue.x-k8s.io/v1beta2/namespaces/%s/workloads", nsQ), k8sclient.DefaultRequestOptions())
			if err != nil {
				queryAllOK = false
				continue
			}
			wlItems = items
		}

		needsOwnerPod := func(wDoc map[string]any) bool {
			wMeta := asMap(wDoc["metadata"])
			wNS := asString(wMeta["namespace"])
			if wNS == "" {
				wNS = nsQ
			}
			wKey := [2]string{wNS, asString(wMeta["name"])}
			if ownerPodName(wDoc) == "" {
				return false
			}
			_, classified := s.servingClassByWL[wKey]
			return !classified && !s.ownerPodMissingWLs[wKey]
		}

		var podAnnByName map[string]map[string]any
		needListPods := false
		for _, w := range wlItems {
			if needsOwnerPod(w) {
				needListPods = true
				break
			}
		}
		if needListPods {
			if pods, err := s.client.ListItems(ctx, fmt.Sprintf("/api/v1/namespaces/%s/pods", nsQ), k8sclient.DefaultRequestOptions()); err == nil {
				podAnnByName = make(map[string]map[string]any, len(pods))
				for _, pIt := range pods {
					pMeta := asMap(pIt["metadata"])
					pN := asString(pMeta["name"])
					if pN == "" {
						continue
					}
					podAnnByName[pN] = copyStringAnyMap(asMap(pMeta["annotations"]))
					pReason := asString(asMap(pIt["status"])["reason"])
					if pReason == "NodeFailure" || pReason == "NodeDeleted" || pReason == "TaintManagerEviction" {
						s.nodeFailedPodKeys[[2]string{nsQ, pN}] = true
					}
				}
			}
		}

		for _, wlIt := range wlItems {
			wm := asMap(wlIt["metadata"])
			wn := asString(wm["name"])
			actualNS := asString(wm["namespace"])
			if actualNS == "" {
				actualNS = nsQ
			}
			if wn == "" {
				continue
			}
			wk := [2]string{actualNS, wn}
			oPodN := ownerPodName(wlIt)
			var oPodAnn map[string]any
			hasOPodAnn := false
			if podAnnByName != nil && needsOwnerPod(wlIt) {
				if ann, ok := podAnnByName[oPodN]; ok {
					oPodAnn = ann
					hasOPodAnn = true
				} else {
					s.ownerPodMissingWLs[wk] = true
				}
			}
			isSrv, depN := s.classifyServingWorkloadDoc(actualNS, wlIt, oPodAnn, hasOPodAnn)
			if !isSrv {
				s.nonServingWLKeys[wk] = true
				continue
			}
			s.servingWLKeys[wk] = true
			if _, retired := s.retiredServingWorkloads[wk]; retired {
				continue
			}
			stObj := asMap(wlIt["status"])
			conds := asSlice(stObj["conditions"])
			var finTrueC map[string]any
			for _, rawC := range conds {
				if c := asMap(rawC); c != nil && asString(c["type"]) == "Finished" && asString(c["status"]) == "True" {
					finTrueC = c
					break
				}
			}
			var ownerGoneC, podFailedFinC map[string]any
			if finTrueC != nil {
				reason := asString(finTrueC["reason"])
				if reason == "OwnerNotFound" {
					ownerGoneC = finTrueC
				} else if reason != "" && reason != "Succeeded" {
					podFailedFinC = finTrueC
				}
			}
			if podFailedFinC != nil {
				nodeFailedWLKeys[wk] = true
			}
			wasEvOrPre := false
			isPreemptedTrue := false
			hasAdmittedTrue := false
			for _, rawC := range conds {
				c := asMap(rawC)
				if c == nil || asString(c["status"]) != "True" {
					continue
				}
				ct := asString(c["type"])
				if ct == "Evicted" || ct == "Preempted" {
					wasEvOrPre = true
				}
				if ct == "Preempted" {
					isPreemptedTrue = true
				}
				if ct == "Admitted" {
					hasAdmittedTrue = true
				}
			}
			accumPastSec := 0.0
			if rawAcc := stObj["accumulatedPastExecutionTimeSeconds"]; rawAcc != nil {
				if v, ok := rawAcc.(float64); ok {
					accumPastSec = v
				} else if v, ok := asIntExact(rawAcc); ok {
					accumPastSec = float64(v)
				}
			}
			hasAdmHist := asString(asMap(stObj["admission"])["clusterQueue"]) != "" || accumPastSec > 0 || hasAdmittedTrue

			terminalFinC := ownerGoneC
			if terminalFinC == nil {
				terminalFinC = podFailedFinC
			}
			if terminalFinC != nil {
				retTSStr := asString(terminalFinC["lastTransitionTime"])
				if retTSStr == "" {
					retTSStr = nowISO
				}
				ownerGoneTS[wk] = retTSStr
				if prev, exists := s.liveServingWLs[wk]; exists {
					if wasEvOrPre || podFailedFinC != nil {
						mergedDoc := shallowCopyWorkloadDoc(wlIt)
						prevAdm := asMap(asMap(prev.Doc["status"])["admission"])
						if len(prevAdm) > 0 && len(asMap(asMap(mergedDoc["status"])["admission"])) == 0 {
							ensureMap(mergedDoc, "status")["admission"] = prevAdm
						}
						nextDep := depN
						if nextDep == "" {
							nextDep = prev.DeploymentName
						}
						s.liveServingWLs[wk] = liveServingEntry{DeploymentName: nextDep, Doc: mergedDoc}
					}
				} else if hasAdmHist || isPreemptedTrue {
					seedDoc := shallowCopyWorkloadDoc(wlIt)
					if !wasEvOrPre && accumPastSec > 0 && !hasAdmittedTrue {
						retEp, ok, _ := schema.ParseRFC3339Epoch(retTSStr, false)
						if !ok {
							retEp = float64(nowSync.UnixNano()) / 1e9
						}
						estAdmISO := time.Unix(0, int64((retEp-accumPastSec)*1e9)).UTC().Format(time.RFC3339)
						stM := ensureMap(seedDoc, "status")
						var sConds []any
						for _, rawC := range asSlice(stM["conditions"]) {
							if c := asMap(rawC); c == nil || asString(c["type"]) != "Admitted" {
								sConds = append(sConds, rawC)
							}
						}
						sConds = append(sConds, map[string]any{
							"type":               "Admitted",
							"status":             "True",
							"reason":             "Admitted",
							"lastTransitionTime": estAdmISO,
						})
						stM["conditions"] = sConds
					}
					s.liveServingWLs[wk] = liveServingEntry{DeploymentName: depN, Doc: seedDoc}
				}
				continue
			}

			curWLs[wk] = wlIt
			if depN != "" {
				curDepTotalCounts[[2]string{actualNS, depN}]++
			}
			if prev, exists := s.liveServingWLs[wk]; exists {
				if isCurrentlyAdmittedServingWL(wlIt) || wasEvOrPre {
					mergedDoc := shallowCopyWorkloadDoc(wlIt)
					prevAdm := asMap(asMap(prev.Doc["status"])["admission"])
					if len(prevAdm) > 0 && len(asMap(asMap(mergedDoc["status"])["admission"])) == 0 {
						ensureMap(mergedDoc, "status")["admission"] = prevAdm
					}
					nextDep := depN
					if nextDep == "" {
						nextDep = prev.DeploymentName
					}
					s.liveServingWLs[wk] = liveServingEntry{DeploymentName: nextDep, Doc: mergedDoc}
				}
			} else if hasAdmHist || isPreemptedTrue {
				s.liveServingWLs[wk] = liveServingEntry{DeploymentName: depN, Doc: wlIt}
			}
		}
	}

	var toRetire [][2]string
	for wk, entry := range s.liveServingWLs {
		if markDeletedDeploy != nil && [2]string{wk[0], entry.DeploymentName} == *markDeletedDeploy {
			toRetire = append(toRetire, wk)
		} else if _, ok := ownerGoneTS[wk]; ok {
			toRetire = append(toRetire, wk)
		} else if queryAllOK {
			if _, ok := curWLs[wk]; !ok {
				toRetire = append(toRetire, wk)
			}
		}
	}
	sort.Slice(toRetire, func(i, j int) bool {
		if toRetire[i][0] != toRetire[j][0] {
			return toRetire[i][0] < toRetire[j][0]
		}
		return toRetire[i][1] < toRetire[j][1]
	})

	for _, wk := range toRetire {
		entry, ok := s.liveServingWLs[wk]
		if !ok || entry.Doc == nil {
			continue
		}
		delete(s.liveServingWLs, wk)
		retireISO := ownerGoneTS[wk]
		if retireISO == "" {
			retireISO = nowISO
		}
		docCp := shallowCopyWorkloadDoc(entry.Doc)
		stBlk := ensureMap(docCp, "status")
		conds := asSlice(stBlk["conditions"])
		wasEvOrPre := false
		var existingNonOwnerFin map[string]any
		for _, rawC := range conds {
			c := asMap(rawC)
			if c == nil || asString(c["status"]) != "True" {
				continue
			}
			ct := asString(c["type"])
			if ct == "Evicted" || ct == "Preempted" {
				wasEvOrPre = true
			}
			if ct == "Finished" && existingNonOwnerFin == nil {
				r := asString(c["reason"])
				if r != "" && r != "OwnerNotFound" && r != "Succeeded" {
					existingNonOwnerFin = c
				}
			}
		}
		ownerPodRet := ownerPodName(docCp)
		isNodeFailedRet := nodeFailedWLKeys[wk] || (ownerPodRet != "" && s.nodeFailedPodKeys[[2]string{wk[0], ownerPodRet}]) || existingNonOwnerFin != nil

		depKey := [2]string{wk[0], entry.DeploymentName}
		eligSet := s.retireEligibleWLs[depKey]
		wasEligible := eligSet != nil && eligSet[wk]
		if eligSet != nil {
			delete(eligSet, wk)
		}
		isMarkedDeleted := markDeletedDeploy != nil && *markDeletedDeploy == depKey

		stripFinished := func(cs []any) []any {
			out := make([]any, 0, len(cs)+1)
			for _, rawC := range cs {
				if c := asMap(rawC); c == nil || asString(c["type"]) != "Finished" {
					out = append(out, rawC)
				}
			}
			return out
		}

		if wasEvOrPre {
			stBlk["conditions"] = stripFinished(conds)
			s.retiredServingWorkloads[wk] = docCp
		} else if isMarkedDeleted || (s.expectedCleanRetirements[depKey] > 0 && wasEligible) {
			if !isMarkedDeleted && s.expectedCleanRetirements[depKey] > 0 {
				s.expectedCleanRetirements[depKey]--
			}
			nextC := stripFinished(conds)
			nextC = append(nextC, map[string]any{
				"type":               "Finished",
				"status":             "True",
				"reason":             "Succeeded",
				"message":            "Serving Deployment replica cleanly retired",
				"lastTransitionTime": retireISO,
				"observedGeneration": 1,
			})
			stBlk["conditions"] = nextC
			s.retiredServingWorkloads[wk] = docCp
		} else if isNodeFailedRet {
			if existingNonOwnerFin == nil {
				nextC := stripFinished(conds)
				nextC = append(nextC, map[string]any{
					"type":               "Finished",
					"status":             "True",
					"reason":             "PodFailed",
					"message":            "Serving Deployment replica failed due to node failure or taint eviction",
					"lastTransitionTime": retireISO,
					"observedGeneration": 1,
				})
				stBlk["conditions"] = nextC
			}
			s.retiredServingWorkloads[wk] = docCp
		} else {
			nextC := stripFinished(conds)
			for _, rawC := range nextC {
				if c := asMap(rawC); c != nil && asString(c["type"]) == "Admitted" {
					c["status"] = "False"
					c["reason"] = "Unsuspended"
					c["lastTransitionTime"] = retireISO
				}
			}
			nextC = append(nextC, map[string]any{
				"type":               "Evicted",
				"status":             "True",
				"reason":             "Preempted",
				"message":            "Serving Deployment replica evicted prior to garbage collection",
				"lastTransitionTime": retireISO,
				"observedGeneration": 1,
			})
			stBlk["conditions"] = nextC
			s.retiredServingWorkloads[wk] = docCp
		}
	}

	if queryAllOK {
		for depKey := range s.expectedCleanRetirements {
			remElig := make(map[[2]string]bool)
			for wk := range s.retireEligibleWLs[depKey] {
				if _, alive := s.liveServingWLs[wk]; alive {
					remElig[wk] = true
				}
			}
			s.retireEligibleWLs[depKey] = remElig
			curLiveAdm := 0
			for wkI, eI := range s.liveServingWLs {
				if [2]string{wkI[0], eI.DeploymentName} == depKey && isCurrentlyAdmittedServingWL(eI.Doc) {
					curLiveAdm++
				}
			}
			curTot := curDepTotalCounts[depKey]
			desiredRep := s.activeDeploymentReplicas[depKey]
			scaledownConverged := !s.upgradeActiveDeps[depKey] && curTot <= desiredRep && curLiveAdm <= desiredRep
			if s.expectedCleanRetirements[depKey] <= 0 || len(remElig) == 0 || scaledownConverged {
				delete(s.expectedCleanRetirements, depKey)
				delete(s.retireEligibleWLs, depKey)
				delete(s.upgradeActiveDeps, depKey)
			}
		}
	}
}
