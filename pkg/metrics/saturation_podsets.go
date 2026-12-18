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

package metrics

import (
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func buildTypedJobSetWorkloadNamespaceSet(workloads []kueuev1beta2.Workload) map[NamespacedKey]bool {
	out := make(map[NamespacedKey]bool)
	for i := range workloads {
		wl := &workloads[i]
		ns := defaultNamespace(wl.Namespace)
		for _, ref := range wl.OwnerReferences {
			if ref.Kind == "JobSet" && ref.Name != "" {
				out[NamespacedKey{Namespace: ns, Name: ref.Name}] = true
			}
		}
	}
	return out
}

func isTypedChildJobWorkloadOfTrackedJobSet(wl *kueuev1beta2.Workload, jobSetWLs map[NamespacedKey]bool) bool {
	if wl == nil || len(jobSetWLs) == 0 {
		return false
	}
	for _, ref := range wl.OwnerReferences {
		if ref.Kind == "JobSet" {
			return false
		}
	}
	ns := defaultNamespace(wl.Namespace)
	parentJS := wl.Labels["jobset.sigs.k8s.io/jobset-name"]
	if parentJS == "" {
		for i := range wl.Spec.PodSets {
			if v := wl.Spec.PodSets[i].Template.Labels["jobset.sigs.k8s.io/jobset-name"]; v != "" {
				parentJS = v
				break
			}
		}
	}
	return parentJS != "" && jobSetWLs[NamespacedKey{Namespace: ns, Name: parentJS}]
}

func iterDeduplicatedTypedWorkloads(workloads []kueuev1beta2.Workload) []*kueuev1beta2.Workload {
	jobSetWLs := buildTypedJobSetWorkloadNamespaceSet(workloads)
	out := make([]*kueuev1beta2.Workload, 0, len(workloads))
	for i := range workloads {
		wl := &workloads[i]
		if schema.SatSystemNamespaces[defaultNamespace(wl.Namespace)] {
			continue
		}
		if isTypedChildJobWorkloadOfTrackedJobSet(wl, jobSetWLs) {
			continue
		}
		out = append(out, wl)
	}
	return out
}

// IterDeduplicatedKueueWorkloads returns non-system Kueue Workloads, skipping duplicate child
// Job Workloads owned by a JobSet that already has its own Workload in the same namespace.
func IterDeduplicatedKueueWorkloads(workloads []map[string]any) []map[string]any {
	jobSetWLs := schema.BuildJobSetWorkloadNamespaceSet(workloads)
	out := make([]map[string]any, 0, len(workloads))
	for _, wl := range workloads {
		if wl == nil {
			continue
		}
		if schema.SatSystemNamespaces[defaultNamespace(schema.MetaNamespace(wl))] {
			continue
		}
		if schema.IsChildJobWorkloadOfTrackedJobSet(wl, jobSetWLs) {
			continue
		}
		out = append(out, wl)
	}
	return out
}

func collectTypedPodWorkloadKeys(pod *corev1.Pod) map[string]struct{} {
	candidateSet := make(map[string]struct{})
	addCandidate := func(v string) {
		if v != "" {
			candidateSet[v] = struct{}{}
		}
	}
	pLabels := pod.Labels
	pAnns := pod.Annotations
	addCandidate(pAnns["kueue.x-k8s.io/pod-group-name"])
	addCandidate(pLabels["kueue.x-k8s.io/pod-group-name"])
	addCandidate(pAnns["kueue.x-k8s.io/prebuilt-workload-name"])
	addCandidate(pLabels["kueue.x-k8s.io/prebuilt-workload-name"])
	addCandidate(pAnns["kueue.x-k8s.io/workload"])
	addCandidate(pAnns["kueue.x-k8s.io/workload-slice-name"])
	addCandidate(pLabels["jobset.sigs.k8s.io/jobset-name"])
	addCandidate(pAnns["jobset.sigs.k8s.io/jobset-name"])
	addCandidate(pLabels["batch.kubernetes.io/job-name"])
	addCandidate(pLabels["job-name"])
	addCandidate(pLabels["leaderworkerset.sigs.k8s.io/name"])
	addCandidate(pLabels["ray.io/cluster"])
	addCandidate(pLabels["ray.io/job"])
	addCandidate(pLabels["training.kubeflow.org/job-name"])
	addCandidate(pLabels["kubeflow.org/job-name"])

	for _, oref := range pod.OwnerReferences {
		if podOwnerRefKinds[oref.Kind] {
			addCandidate(oref.Name)
		}
	}
	return candidateSet
}

func partitionAndIndexTypedPods(
	pods []corev1.Pod,
) (map[NamespacedKey][]*corev1.Pod, map[NamespacedKey][]*corev1.Pod, []*corev1.Pod) {
	podsByWLKey := make(map[NamespacedKey][]*corev1.Pod)
	podsByPodName := make(map[NamespacedKey][]*corev1.Pod)
	var infraPods []*corev1.Pod

	for i := range pods {
		pod := &pods[i]
		pNS := defaultNamespace(pod.Namespace)
		if pNS == schema.ChamberInfraNamespace {
			infraPods = append(infraPods, pod)
			continue
		}
		if schema.SatSystemNamespaces[pNS] {
			continue
		}
		if pod.Name != "" {
			k := NamespacedKey{Namespace: pNS, Name: pod.Name}
			podsByPodName[k] = append(podsByPodName[k], pod)
		}
		for kName := range collectTypedPodWorkloadKeys(pod) {
			k := NamespacedKey{Namespace: pNS, Name: kName}
			podsByWLKey[k] = append(podsByWLKey[k], pod)
		}
	}
	return podsByWLKey, podsByPodName, infraPods
}

// PartitionAndIndexPods performs a single-pass pod index returning (podsByWLKey, podsByPodName, infraPods).
func PartitionAndIndexPods(
	pods []map[string]any,
) (map[NamespacedKey][]map[string]any, map[NamespacedKey][]map[string]any, []map[string]any) {
	podsByWLKey := make(map[NamespacedKey][]map[string]any)
	podsByPodName := make(map[NamespacedKey][]map[string]any)
	var infraPods []map[string]any

	for _, rawPod := range pods {
		if rawPod == nil {
			continue
		}
		typedPod := decodeTypedPod(rawPod)
		if typedPod == nil {
			continue
		}
		pNS := defaultNamespace(typedPod.Namespace)
		if pNS == schema.ChamberInfraNamespace {
			infraPods = append(infraPods, rawPod)
			continue
		}
		if schema.SatSystemNamespaces[pNS] {
			continue
		}
		if typedPod.Name != "" {
			k := NamespacedKey{Namespace: pNS, Name: typedPod.Name}
			podsByPodName[k] = append(podsByPodName[k], rawPod)
		}
		for kName := range collectTypedPodWorkloadKeys(typedPod) {
			k := NamespacedKey{Namespace: pNS, Name: kName}
			podsByWLKey[k] = append(podsByWLKey[k], rawPod)
		}
	}
	return podsByWLKey, podsByPodName, infraPods
}

func podSpecHasMissingResourceKeyTyped(spec *corev1.PodSpec, existingTotals map[string]float64) bool {
	if spec == nil {
		return false
	}
	checkList := func(rl corev1.ResourceList) bool {
		for rName := range rl {
			rk := string(rName)
			if rk != string(corev1.ResourceEphemeralStorage) && existingTotals[rk] <= 0.0 {
				return true
			}
		}
		return false
	}
	for i := range spec.Containers {
		if checkList(spec.Containers[i].Resources.Requests) || checkList(spec.Containers[i].Resources.Limits) {
			return true
		}
	}
	for i := range spec.InitContainers {
		if checkList(spec.InitContainers[i].Resources.Requests) || checkList(spec.InitContainers[i].Resources.Limits) {
			return true
		}
	}
	if spec.Resources != nil {
		if checkList(spec.Resources.Requests) || checkList(spec.Resources.Limits) {
			return true
		}
	}
	return checkList(spec.Overhead)
}

func supplementSlicesFromTypedPSA(
	psSlices []PodSetSlice,
	psaList []kueuev1beta2.PodSetAssignment,
	wlDur *float64,
	wlIsInf bool,
) []PodSetSlice {
	psaTotals := make(map[string]float64)
	psaPodCount := 0
	for i := range psaList {
		psa := &psaList[i]
		if psa.Count != nil && *psa.Count > 0 {
			psaPodCount += int(*psa.Count)
		}
		for rk, val := range parseTypedResourceList(psa.ResourceUsage) {
			psaTotals[rk] += val
		}
	}

	if len(psSlices) == 0 {
		if psaPodCount > 0 {
			psaTotals["pods"] = float64(psaPodCount)
		}
		return []PodSetSlice{{
			Name:       "admission",
			PodCount:   psaPodCount,
			Resources:  psaTotals,
			CfgDurSec:  wlDur,
			IsInfinite: wlIsInf,
		}}
	}

	existingTotals := make(map[string]float64)
	totalPodsCur := 0
	for _, s := range psSlices {
		totalPodsCur += s.PodCount
		for rk, rv := range s.Resources {
			existingTotals[rk] += rv
		}
	}
	extraByRK := make(map[string]float64)
	for rk, rv := range psaTotals {
		if rv > existingTotals[rk] {
			extraByRK[rk] = rv - existingTotals[rk]
		}
	}
	if len(extraByRK) == 0 && psaPodCount <= totalPodsCur {
		return psSlices
	}

	updated := make([]PodSetSlice, len(psSlices))
	weightDenom := float64(len(psSlices))
	if totalPodsCur > 0 {
		weightDenom = float64(totalPodsCur)
	}
	for idx, s := range psSlices {
		newRes := maps.Clone(s.Resources)
		if newRes == nil {
			newRes = make(map[string]float64)
		}
		weight := 1.0 / weightDenom
		if totalPodsCur > 0 {
			weight = float64(s.PodCount) / weightDenom
		}
		for rk, delta := range extraByRK {
			newRes[rk] += delta * weight
		}
		newCnt := s.PodCount
		if idx == 0 && psaPodCount > totalPodsCur {
			newCnt += psaPodCount - totalPodsCur
			newRes["pods"] = float64(newCnt)
		}
		updated[idx] = PodSetSlice{
			Name:              s.Name,
			PodCount:          newCnt,
			Resources:         newRes,
			CfgDurSec:         s.CfgDurSec,
			IsInfinite:        s.IsInfinite,
			RequestedPodCount: s.RequestedPodCount,
		}
	}
	return updated
}

func supplementSlicesFromTypedPods(
	psSlices []PodSetSlice,
	validPods []*corev1.Pod,
	wlDur *float64,
	wlIsInf bool,
) []PodSetSlice {
	if len(psSlices) == 0 {
		podResTotals := map[string]float64{"pods": float64(len(validPods))}
		var podDurs []float64
		for _, pod := range validPods {
			if !isTrueStr(pod.Annotations[AnnInfiniteDuration]) {
				if d, ok := parsePositiveDurationAnnotationStr(pod.Annotations, AnnPodExecTime); ok {
					podDurs = append(podDurs, d)
				}
			}
			for rk, rv := range schema.ExtractTypedPodResources(pod, false) {
				if isFiniteFloat(rv) && rv > 0.0 {
					podResTotals[rk] += rv
				}
			}
		}
		cfgDur := wlDur
		if len(podDurs) > 0 {
			maxD := slices.Max(podDurs)
			cfgDur = &maxD
		}
		return []PodSetSlice{{
			Name:       "pods",
			PodCount:   len(validPods),
			Resources:  podResTotals,
			CfgDurSec:  cfgDur,
			IsInfinite: wlIsInf && len(podDurs) == 0,
		}}
	}

	existingTotals := make(map[string]float64)
	totalPods := 0
	for _, s := range psSlices {
		totalPods += s.PodCount
		for rk, rv := range s.Resources {
			existingTotals[rk] += rv
		}
	}

	missingKeyTotals := make(map[string]float64)
	hasMissing := false
	if totalPods > 0 {
		for _, p := range validPods {
			if podSpecHasMissingResourceKeyTyped(&p.Spec, existingTotals) {
				hasMissing = true
				break
			}
		}
	}
	if hasMissing {
		podResList := make([]map[string]float64, len(validPods))
		allPodKeys := make(map[string]struct{})
		for i, p := range validPods {
			pr := schema.ExtractTypedPodResources(p, false)
			podResList[i] = pr
			for rk := range pr {
				allPodKeys[rk] = struct{}{}
			}
		}
		for rk := range allPodKeys {
			if existingTotals[rk] > 0.0 {
				continue
			}
			if len(podResList) == totalPods {
				sum := 0.0
				for _, pr := range podResList {
					sum += pr[rk]
				}
				missingKeyTotals[rk] = sum
			} else {
				maxV := 0.0
				for _, pr := range podResList {
					maxV = max(maxV, pr[rk])
				}
				missingKeyTotals[rk] = maxV * float64(totalPods)
			}
		}
	}

	needDur := false
	var sliceNamesNeedingDur []string
	for _, s := range psSlices {
		if s.CfgDurSec == nil && !s.IsInfinite {
			needDur = true
			sliceNamesNeedingDur = append(sliceNamesNeedingDur, s.Name)
		}
	}
	if len(missingKeyTotals) == 0 && !needDur {
		return psSlices
	}

	var allPodDurs []float64
	anyPodInf := false
	matchedBySlice := make(map[string][]*corev1.Pod)
	if needDur {
		for _, p := range validPods {
			if isTrueStr(p.Annotations[AnnInfiniteDuration]) {
				anyPodInf = true
			} else if d, ok := parsePositiveDurationAnnotationStr(p.Annotations, AnnPodExecTime); ok {
				allPodDurs = append(allPodDurs, d)
			}
			for _, sName := range sliceNamesNeedingDur {
				if podMatchesPodSetTyped(p, sName) {
					matchedBySlice[sName] = append(matchedBySlice[sName], p)
				}
			}
		}
	}

	allUniformPodDur := false
	if len(allPodDurs) > 0 && len(allPodDurs) == len(validPods) {
		allUniformPodDur = true
		for _, d := range allPodDurs[1:] {
			if d != allPodDurs[0] {
				allUniformPodDur = false
				break
			}
		}
	}

	updated := make([]PodSetSlice, len(psSlices))
	for i, s := range psSlices {
		newRes := maps.Clone(s.Resources)
		if newRes == nil {
			newRes = make(map[string]float64)
		}
		if len(missingKeyTotals) > 0 && s.PodCount > 0 && totalPods > 0 {
			weight := float64(s.PodCount) / float64(totalPods)
			for rk, totalV := range missingKeyTotals {
				newRes[rk] = totalV * weight
			}
		}
		newDur := s.CfgDurSec
		newIsInf := s.IsInfinite
		if newDur == nil && !newIsInf {
			matchedPods := matchedBySlice[s.Name]
			if len(matchedPods) > 0 {
				var matchedDurs []float64
				matchedHasInf := false
				for _, p := range matchedPods {
					if isTrueStr(p.Annotations[AnnInfiniteDuration]) {
						matchedHasInf = true
						continue
					}
					if d, ok := parsePositiveDurationAnnotationStr(p.Annotations, AnnPodExecTime); ok {
						matchedDurs = append(matchedDurs, d)
					}
				}
				if len(matchedDurs) > 0 {
					maxD := slices.Max(matchedDurs)
					newDur = &maxD
				} else if matchedHasInf {
					newIsInf = true
				}
			} else if len(psSlices) == 1 {
				if len(allPodDurs) > 0 {
					maxD := slices.Max(allPodDurs)
					newDur = &maxD
				} else if anyPodInf {
					newIsInf = true
				}
			} else if allUniformPodDur {
				d := allPodDurs[0]
				newDur = &d
			}
		}
		updated[i] = PodSetSlice{
			Name:              s.Name,
			PodCount:          s.PodCount,
			Resources:         newRes,
			CfgDurSec:         newDur,
			IsInfinite:        newIsInf,
			RequestedPodCount: s.RequestedPodCount,
		}
	}
	return updated
}

func extractTypedWorkloadPodSetSlices(wl *kueuev1beta2.Workload, assocPods []*corev1.Pod) []PodSetSlice {
	if wl == nil {
		return nil
	}
	validPodSets := wl.Spec.PodSets
	var psaList []kueuev1beta2.PodSetAssignment
	if wl.Status.Admission != nil {
		psaList = wl.Status.Admission.PodSetAssignments
	}

	wlIsInf := isTrueStr(wl.Annotations[AnnInfiniteDuration])
	var wlDur *float64
	if !wlIsInf {
		if d, ok := parsePositiveDurationAnnotationStr(wl.Annotations, AnnPodExecTime); ok {
			wlDur = &d
		}
	}

	psaByName := make(map[string]*kueuev1beta2.PodSetAssignment, len(psaList))
	for i := range psaList {
		if name := string(psaList[i].Name); name != "" {
			psaByName[name] = &psaList[i]
		}
	}
	psNames := make([]string, len(validPodSets))
	allPSInPSA := true
	for i := range validPodSets {
		psNames[i] = string(validPodSets[i].Name)
		if _, ok := psaByName[psNames[i]]; !ok {
			allPSInPSA = false
		}
	}
	is1to1PSA := len(psaList) > 0 && len(psaList) == len(validPodSets) &&
		((len(psaByName) == len(psaList) && allPSInPSA) || len(validPodSets) == 1)

	psSlices := make([]PodSetSlice, 0, len(validPodSets))
	for idx := range validPodSets {
		ps := &validPodSets[idx]
		psName := psNames[idx]
		if psName == "" {
			psName = fmt.Sprintf("podset-%d", idx)
		}
		psSpecCount := max(int(ps.Count), 0)

		var matchedPSA *kueuev1beta2.PodSetAssignment
		if is1to1PSA {
			if m, ok := psaByName[psNames[idx]]; ok {
				matchedPSA = m
			} else {
				matchedPSA = &psaList[idx]
			}
		}

		effCount := psSpecCount
		if matchedPSA != nil && matchedPSA.Count != nil {
			effCount = max(int(*matchedPSA.Count), 0)
		}
		var reqCount *int
		if ps.MinCount != nil && psSpecCount > effCount {
			rc := psSpecCount
			reqCount = &rc
		}

		tplAnns := ps.Template.Annotations
		var tplDur *float64
		if d, ok := parsePositiveDurationAnnotationStr(tplAnns, AnnPodExecTime); ok {
			tplDur = &d
		}
		isPSInf := isTrueStr(tplAnns[AnnInfiniteDuration]) || (wlIsInf && tplDur == nil)
		var psDur *float64
		if !isPSInf {
			if tplDur != nil {
				psDur = tplDur
			} else {
				psDur = wlDur
			}
		}

		psRes := make(map[string]float64)
		if effCount > 0 {
			perPod := schema.ExtractTypedPodResources(&corev1.Pod{
				ObjectMeta: ps.Template.ObjectMeta,
				Spec:       ps.Template.Spec,
			}, false)
			for rk, rv := range perPod {
				if isFiniteFloat(rv) && rv > 0.0 {
					psRes[rk] = rv * float64(effCount)
				}
			}
			if matchedPSA != nil {
				for rName, qty := range matchedPSA.ResourceUsage {
					rk := string(rName)
					if rk == string(corev1.ResourceEphemeralStorage) {
						continue
					}
					parsedV := schema.QuantityToStandardFloat(qty, rk)
					if isFiniteFloat(parsedV) && parsedV >= 0.0 {
						psRes[rk] = parsedV
					}
				}
			}
			psRes["pods"] = float64(effCount)
		}

		psSlices = append(psSlices, PodSetSlice{
			Name:              psName,
			PodCount:          effCount,
			Resources:         psRes,
			CfgDurSec:         psDur,
			IsInfinite:        isPSInf,
			RequestedPodCount: reqCount,
		})
	}

	if len(psaList) > 0 && !is1to1PSA {
		psSlices = supplementSlicesFromTypedPSA(psSlices, psaList, wlDur, wlIsInf)
	}

	validPods := make([]*corev1.Pod, 0, len(assocPods))
	for _, p := range assocPods {
		if p != nil {
			validPods = append(validPods, p)
		}
	}
	if len(validPods) > 0 {
		psSlices = supplementSlicesFromTypedPods(psSlices, validPods, wlDur, wlIsInf)
	}

	return psSlices
}

// ExtractWorkloadPodSetSlices extracts per-PodSet resource footprints and configured durations
// for a Kueue Workload, handling partial admission, zero-count PodSets, per-PodSet durations/infinite,
// non-1:1 podSetAssignments, and supplementation from associated Kubernetes Pods.
func ExtractWorkloadPodSetSlices(wl map[string]any, assocPods []map[string]any) []PodSetSlice {
	return extractTypedWorkloadPodSetSlices(decodeTypedWorkload(wl), decodeTypedPodSlice(assocPods))
}
