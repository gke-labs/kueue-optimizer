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
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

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

func isCurrentlyAdmittedServingWL(wl *kueuev1beta2.Workload) bool {
	if wl == nil {
		return false
	}
	for i := range wl.Status.Conditions {
		c := &wl.Status.Conditions[i]
		if (c.Type == kueuev1beta2.WorkloadEvicted || c.Type == kueuev1beta2.WorkloadPreempted) && c.Status == metav1.ConditionTrue {
			return false
		}
	}
	if wl.Status.Admission != nil && wl.Status.Admission.ClusterQueue != "" {
		return true
	}
	return schema.HasMetaConditionTrue(wl.Status.Conditions, kueuev1beta2.WorkloadAdmitted)
}

func ownerPodName(wl *kueuev1beta2.Workload) string {
	if wl == nil {
		return ""
	}
	for _, ref := range wl.OwnerReferences {
		if ref.Kind == "Pod" && ref.Name != "" {
			return ref.Name
		}
	}
	return ""
}

func hasServingMarker(ann map[string]string) bool {
	if ann == nil {
		return false
	}
	return strings.EqualFold(ann["kueue-optimizer.gke.io/long-running-pod"], "true") ||
		strings.EqualFold(ann["kueue.x-k8s.io/pod-suspending-parent"], "deployment")
}

func (s *singleClusterReplayState) matchDeployForServingWL(nsVal string, wl *kueuev1beta2.Workload) string {
	podRef := ownerPodName(wl)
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
	wl *kueuev1beta2.Workload,
	ownerPodAnn map[string]string,
	hasOwnerPodAnn bool,
) (bool, string) {
	if wl == nil {
		return false, ""
	}
	wlName := wl.Name
	wk := [2]string{nsVal, wlName}
	if cached, ok := s.servingClassByWL[wk]; ok {
		return cached.IsServing, cached.DeploymentName
	}

	srvMarker := hasServingMarker(wl.Annotations)
	for i := range wl.Spec.PodSets {
		srvMarker = srvMarker || hasServingMarker(wl.Spec.PodSets[i].Template.Annotations)
	}

	oPod := ownerPodName(wl)
	isKnownStandalone := s.isKnownStandalonePod(nsVal, oPod)
	var result *servingClass
	if hasOwnerPodAnn {
		depAnn := strings.TrimSpace(ownerPodAnn["kueue-optimizer.gke.io/deployment-name"])
		srvMarker = srvMarker || hasServingMarker(ownerPodAnn)
		hasFinitePodExec := strings.TrimSpace(ownerPodAnn["kueue-optimizer.gke.io/pod-execution-time-seconds"]) != ""
		if depAnn != "" {
			result = &servingClass{IsServing: true, DeploymentName: depAnn}
		} else if (hasFinitePodExec || isKnownStandalone) && !srvMarker {
			result = &servingClass{IsServing: false}
		}
	} else if isKnownStandalone && !srvMarker {
		result = &servingClass{IsServing: false}
	}
	if result == nil {
		if depN := s.matchDeployForServingWL(nsVal, wl); depN != "" {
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
	workloadsOverride []*kueuev1beta2.Workload,
	targetNamespaces []string,
) {
	if len(s.knownDeployNamesByNS) == 0 {
		return
	}
	nowSync := time.Now().UTC().Truncate(time.Second)
	nowTime := metav1.NewTime(nowSync)
	curWLs := make(map[[2]string]*kueuev1beta2.Workload)
	curDepTotalCounts := make(map[[2]string]int)
	ownerGoneTS := make(map[[2]string]metav1.Time)
	nodeFailedWLKeys := make(map[[2]string]bool)
	queryAllOK := true

	var deployNSS []string
	for nsK := range s.knownDeployNamesByNS {
		if nsK != "" && nsK != s.bundle.InfraPodsNamespace {
			deployNSS = append(deployNSS, nsK)
		}
	}
	slices.Sort(deployNSS)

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

	var wc *k8sclient.ClusterWatchCache
	if s.mgr != nil {
		if cand := s.mgr.WatchCache(); cand != nil && cand.IsHealthy() {
			wc = cand
		}
	}

	var wlsByNS map[string][]*kueuev1beta2.Workload
	if workloadsOverride != nil {
		wlsByNS = make(map[string][]*kueuev1beta2.Workload, len(nsScope))
		for _, nsQ := range nsScope {
			wlsByNS[nsQ] = nil
		}
		for _, wOv := range workloadsOverride {
			if wOv == nil {
				continue
			}
			wOvNS := wOv.Namespace
			if wOvNS == "" {
				wOvNS = schema.DefaultNamespace
			}
			if _, ok := wlsByNS[wOvNS]; ok {
				wlsByNS[wOvNS] = append(wlsByNS[wOvNS], wOv)
			}
		}
	} else if wc != nil {
		// Use the healthy in-memory informer cache instead of live per-namespace LIST calls.
		wlsByNS = make(map[string][]*kueuev1beta2.Workload, len(nsScope))
		cacheOK := true
		for _, nsQ := range nsScope {
			items, err := wc.ListWorkloads(nsQ)
			if err != nil {
				cacheOK = false
				break
			}
			wlsByNS[nsQ] = items
		}
		if !cacheOK {
			wlsByNS = nil
		}
	} else if len(nsScope) > 1 && s.client != nil && s.client.Kueue() != nil {
		// Fallback when watch cache is unavailable across multiple Deployment namespaces:
		// do a single cluster-wide Workload list instead of O(namespaces) sequential calls.
		wlList, err := s.client.Kueue().KueueV1beta2().Workloads(metav1.NamespaceAll).List(ensureContext(ctx), metav1.ListOptions{})
		if err != nil {
			queryAllOK = false
		} else if wlList != nil {
			wlsByNS = make(map[string][]*kueuev1beta2.Workload, len(nsScope))
			for _, nsQ := range nsScope {
				wlsByNS[nsQ] = nil
			}
			for i := range wlList.Items {
				wIt := &wlList.Items[i]
				wNS := wIt.Namespace
				if wNS == "" {
					wNS = schema.DefaultNamespace
				}
				if _, ok := wlsByNS[wNS]; ok {
					wlsByNS[wNS] = append(wlsByNS[wNS], wIt)
				}
			}
		}
	}

	var clusterPodsByNS map[string][]*corev1.Pod
	fetchedClusterPods := false

	for _, nsQ := range nsScope {
		var wlItems []*kueuev1beta2.Workload
		if wlsByNS != nil {
			wlItems = wlsByNS[nsQ]
		} else {
			if s.client == nil || s.client.Kueue() == nil {
				queryAllOK = false
				continue
			}
			wlList, err := s.client.Kueue().KueueV1beta2().Workloads(nsQ).List(ensureContext(ctx), metav1.ListOptions{})
			if err != nil {
				queryAllOK = false
				continue
			}
			if wlList != nil {
				wlItems = make([]*kueuev1beta2.Workload, len(wlList.Items))
				for i := range wlList.Items {
					wlItems[i] = &wlList.Items[i]
				}
			}
		}

		needsOwnerPod := func(w *kueuev1beta2.Workload) bool {
			if w == nil {
				return false
			}
			wNS := w.Namespace
			if wNS == "" {
				wNS = nsQ
			}
			wKey := [2]string{wNS, w.Name}
			if ownerPodName(w) == "" {
				return false
			}
			_, classified := s.servingClassByWL[wKey]
			return !classified && !s.ownerPodMissingWLs[wKey]
		}

		var podAnnByName map[string]map[string]string
		needListPods := false
		for _, w := range wlItems {
			if needsOwnerPod(w) {
				needListPods = true
				break
			}
		}
		if needListPods {
			var podItems []*corev1.Pod
			if wc != nil {
				if cachedPods, err := wc.ListPods(nsQ); err == nil {
					podItems = cachedPods
				}
			}
			if podItems == nil && s.client != nil && s.client.Clientset() != nil {
				if len(nsScope) > 1 {
					if !fetchedClusterPods {
						fetchedClusterPods = true
						if podList, err := s.client.Clientset().CoreV1().Pods(metav1.NamespaceAll).List(ensureContext(ctx), metav1.ListOptions{}); err == nil && podList != nil {
							clusterPodsByNS = make(map[string][]*corev1.Pod, len(nsScope))
							for _, scNS := range nsScope {
								clusterPodsByNS[scNS] = nil
							}
							for i := range podList.Items {
								pIt := &podList.Items[i]
								pNS := pIt.Namespace
								if pNS == "" {
									pNS = schema.DefaultNamespace
								}
								if _, ok := clusterPodsByNS[pNS]; ok {
									clusterPodsByNS[pNS] = append(clusterPodsByNS[pNS], pIt)
								}
							}
						}
					}
					if clusterPodsByNS != nil {
						podItems = clusterPodsByNS[nsQ]
					}
				} else {
					if podList, err := s.client.Clientset().CoreV1().Pods(nsQ).List(ensureContext(ctx), metav1.ListOptions{}); err == nil && podList != nil {
						podItems = make([]*corev1.Pod, len(podList.Items))
						for i := range podList.Items {
							podItems[i] = &podList.Items[i]
						}
					}
				}
			}
			if podItems != nil {
				podAnnByName = make(map[string]map[string]string, len(podItems))
				for _, pIt := range podItems {
					if pIt == nil || pIt.Name == "" {
						continue
					}
					podAnnByName[pIt.Name] = copyStringMap(pIt.Annotations)
					pReason := pIt.Status.Reason
					if pReason == "NodeFailure" || pReason == "NodeDeleted" || pReason == "TaintManagerEviction" {
						s.nodeFailedPodKeys[[2]string{nsQ, pIt.Name}] = true
					}
				}
			}
		}

		for _, wlIt := range wlItems {
			if wlIt == nil {
				continue
			}
			wn := wlIt.Name
			actualNS := wlIt.Namespace
			if actualNS == "" {
				actualNS = nsQ
			}
			if wn == "" {
				continue
			}
			wk := [2]string{actualNS, wn}
			oPodN := ownerPodName(wlIt)
			var oPodAnn map[string]string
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
			var finTrueC *metav1.Condition
			for ci := range wlIt.Status.Conditions {
				c := &wlIt.Status.Conditions[ci]
				if c.Type == kueuev1beta2.WorkloadFinished && c.Status == metav1.ConditionTrue {
					finTrueC = c
					break
				}
			}
			var ownerGoneC, podFailedFinC *metav1.Condition
			if finTrueC != nil {
				if finTrueC.Reason == "OwnerNotFound" {
					ownerGoneC = finTrueC
				} else if finTrueC.Reason != "" && finTrueC.Reason != "Succeeded" {
					podFailedFinC = finTrueC
				}
			}
			if podFailedFinC != nil {
				nodeFailedWLKeys[wk] = true
			}
			wasEvOrPre := false
			isPreemptedTrue := false
			hasAdmittedTrue := false
			for ci := range wlIt.Status.Conditions {
				c := &wlIt.Status.Conditions[ci]
				if c.Status != metav1.ConditionTrue {
					continue
				}
				if c.Type == kueuev1beta2.WorkloadEvicted || c.Type == kueuev1beta2.WorkloadPreempted {
					wasEvOrPre = true
				}
				if c.Type == kueuev1beta2.WorkloadPreempted {
					isPreemptedTrue = true
				}
				if c.Type == kueuev1beta2.WorkloadAdmitted {
					hasAdmittedTrue = true
				}
			}
			var accumPastSec int32
			if wlIt.Status.AccumulatedPastExecutionTimeSeconds != nil {
				accumPastSec = *wlIt.Status.AccumulatedPastExecutionTimeSeconds
			}
			hasAdmHist := (wlIt.Status.Admission != nil && wlIt.Status.Admission.ClusterQueue != "") || accumPastSec > 0 || hasAdmittedTrue

			terminalFinC := ownerGoneC
			if terminalFinC == nil {
				terminalFinC = podFailedFinC
			}
			if terminalFinC != nil {
				retTime := terminalFinC.LastTransitionTime
				if retTime.IsZero() {
					retTime = nowTime
				}
				ownerGoneTS[wk] = retTime
				if prev, exists := s.liveServingWLs[wk]; exists {
					if wasEvOrPre || podFailedFinC != nil {
						mergedDoc := wlIt.DeepCopy()
						if prev.Doc != nil && prev.Doc.Status.Admission != nil && mergedDoc.Status.Admission == nil {
							mergedDoc.Status.Admission = prev.Doc.Status.Admission.DeepCopy()
						}
						nextDep := depN
						if nextDep == "" {
							nextDep = prev.DeploymentName
						}
						s.liveServingWLs[wk] = liveServingEntry{DeploymentName: nextDep, Doc: mergedDoc}
					}
				} else if hasAdmHist || isPreemptedTrue {
					seedDoc := wlIt.DeepCopy()
					if !wasEvOrPre && accumPastSec > 0 && !hasAdmittedTrue {
						estAdm := metav1.NewTime(retTime.Time.Add(-time.Duration(accumPastSec) * time.Second).UTC().Truncate(time.Second))
						sConds := make([]metav1.Condition, 0, len(seedDoc.Status.Conditions)+1)
						for _, c := range seedDoc.Status.Conditions {
							if c.Type != kueuev1beta2.WorkloadAdmitted {
								sConds = append(sConds, c)
							}
						}
						sConds = append(sConds, metav1.Condition{
							Type:               kueuev1beta2.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							Reason:             "Admitted",
							LastTransitionTime: estAdm,
						})
						seedDoc.Status.Conditions = sConds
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
					mergedDoc := wlIt.DeepCopy()
					if prev.Doc != nil && prev.Doc.Status.Admission != nil && mergedDoc.Status.Admission == nil {
						mergedDoc.Status.Admission = prev.Doc.Status.Admission.DeepCopy()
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
		retireTime := ownerGoneTS[wk]
		if retireTime.IsZero() {
			retireTime = nowTime
		}
		docCp := entry.Doc.DeepCopy()
		wasEvOrPre := false
		var existingNonOwnerFin *metav1.Condition
		for ci := range docCp.Status.Conditions {
			c := &docCp.Status.Conditions[ci]
			if c.Status != metav1.ConditionTrue {
				continue
			}
			if c.Type == kueuev1beta2.WorkloadEvicted || c.Type == kueuev1beta2.WorkloadPreempted {
				wasEvOrPre = true
			}
			if c.Type == kueuev1beta2.WorkloadFinished && existingNonOwnerFin == nil {
				if c.Reason != "" && c.Reason != "OwnerNotFound" && c.Reason != "Succeeded" {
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

		stripFinished := func(cs []metav1.Condition) []metav1.Condition {
			out := make([]metav1.Condition, 0, len(cs)+1)
			for _, c := range cs {
				if c.Type != kueuev1beta2.WorkloadFinished {
					out = append(out, c)
				}
			}
			return out
		}

		if wasEvOrPre {
			docCp.Status.Conditions = stripFinished(docCp.Status.Conditions)
			s.retiredServingWorkloads[wk] = *docCp
		} else if isMarkedDeleted || (s.expectedCleanRetirements[depKey] > 0 && wasEligible) {
			if !isMarkedDeleted && s.expectedCleanRetirements[depKey] > 0 {
				s.expectedCleanRetirements[depKey]--
			}
			nextC := stripFinished(docCp.Status.Conditions)
			nextC = append(nextC, metav1.Condition{
				Type:               kueuev1beta2.WorkloadFinished,
				Status:             metav1.ConditionTrue,
				Reason:             "Succeeded",
				Message:            "Serving Deployment replica cleanly retired",
				LastTransitionTime: retireTime,
				ObservedGeneration: 1,
			})
			docCp.Status.Conditions = nextC
			s.retiredServingWorkloads[wk] = *docCp
		} else if isNodeFailedRet {
			if existingNonOwnerFin == nil {
				nextC := stripFinished(docCp.Status.Conditions)
				nextC = append(nextC, metav1.Condition{
					Type:               kueuev1beta2.WorkloadFinished,
					Status:             metav1.ConditionTrue,
					Reason:             "PodFailed",
					Message:            "Serving Deployment replica failed due to node failure or taint eviction",
					LastTransitionTime: retireTime,
					ObservedGeneration: 1,
				})
				docCp.Status.Conditions = nextC
			}
			s.retiredServingWorkloads[wk] = *docCp
		} else {
			// Workload disappeared without a clean retirement or node-failure marker.
			// Record honest GarbageCollected status without fabricating a fake Preempted eviction
			// or rewriting the Admitted condition with a bogus reason.
			nextC := stripFinished(docCp.Status.Conditions)
			nextC = append(nextC, metav1.Condition{
				Type:               kueuev1beta2.WorkloadFinished,
				Status:             metav1.ConditionTrue,
				Reason:             "GarbageCollected",
				Message:            "Serving Deployment replica workload disappeared prior to completion",
				LastTransitionTime: retireTime,
				ObservedGeneration: 1,
			})
			docCp.Status.Conditions = nextC
			s.retiredServingWorkloads[wk] = *docCp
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
