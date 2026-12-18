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
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	queueNameLabel             = "kueue.x-k8s.io/queue-name"
	prebuiltWorkloadKey        = "kueue.x-k8s.io/prebuilt-workload-name"
	multiKueueOriginLabel      = "kueue.x-k8s.io/multikueue-origin"
	managedLabel               = "kueue.x-k8s.io/managed"
	multiKueueManagedBy        = "kueue.x-k8s.io/multikueue"
	admissionGate              = "kueue.x-k8s.io/admission"
	legacyPodGate              = "kueue.x-k8s.io/pod"
	workloadAnnotation         = "kueue.x-k8s.io/workload"
	hostnameLabel              = "kubernetes.io/hostname"
	annotationPrefix           = "kueue-optimizer.gke.io/"
	longRunningAnnotation      = annotationPrefix + "long-running-pod"
	infiniteDurationAnnotation = annotationPrefix + "infinite-duration"
)

type clusterResourceCatalog struct {
	NodesByName      map[string]*corev1.Node
	FlavorsByName    map[string]*kueuev1beta2.ResourceFlavor
	TopologiesByName map[string]*kueuev1beta2.Topology
	CQsByName        map[string]*kueuev1beta2.ClusterQueue
	LQToCQ           map[[2]string]string
}

func mkRuntimeObjNameNamespace(obj runtime.Object) (name, namespace string) {
	if schema.IsNilRuntimeObject(obj) {
		return "", ""
	}
	if acc, err := meta.Accessor(obj); err == nil {
		return acc.GetName(), acc.GetNamespace()
	}
	return "", ""
}

func mkDecodeTyped[T any](obj runtime.Object) *T {
	if schema.IsNilRuntimeObject(obj) {
		return nil
	}
	if typed, ok := any(obj).(*T); ok {
		return typed
	}
	if u, ok := obj.(*unstructured.Unstructured); ok {
		if decoded, err := schema.FromUnstructured[T](u); err == nil {
			return decoded
		}
	}
	return nil
}

func mkDocsByName[T any](bundle *ScenarioBundle, kind string) map[string]*T {
	out := make(map[string]*T)
	for _, d := range docsOfKind(bundle, kind) {
		name, _ := mkRuntimeObjNameNamespace(d)
		if name == "" {
			continue
		}
		if typed := mkDecodeTyped[T](d); typed != nil {
			out[name] = typed
		}
	}
	return out
}

func buildClusterResourceCatalog(bundle *ScenarioBundle) *clusterResourceCatalog {
	cat := &clusterResourceCatalog{
		NodesByName:      make(map[string]*corev1.Node),
		FlavorsByName:    mkDocsByName[kueuev1beta2.ResourceFlavor](bundle, "ResourceFlavor"),
		TopologiesByName: mkDocsByName[kueuev1beta2.Topology](bundle, "Topology"),
		CQsByName:        mkDocsByName[kueuev1beta2.ClusterQueue](bundle, "ClusterQueue"),
		LQToCQ:           make(map[[2]string]string),
	}
	if bundle != nil {
		for _, n := range bundle.Nodes {
			if n != nil && n.Name != "" {
				cat.NodesByName[n.Name] = n
			}
		}
		for _, doc := range docsOfKind(bundle, "LocalQueue") {
			lq := mkDecodeTyped[kueuev1beta2.LocalQueue](doc)
			if lq == nil {
				continue
			}
			cqRef := string(lq.Spec.ClusterQueue)
			if lq.Name != "" && cqRef != "" {
				ns := lq.Namespace
				if ns == "" {
					ns = "default"
				}
				cat.LQToCQ[[2]string{ns, lq.Name}] = cqRef
			}
		}
	}
	return cat
}

func docsOfKind(bundle *ScenarioBundle, kinds ...string) []runtime.Object {
	if bundle == nil {
		return nil
	}
	want := make(map[string]bool, len(kinds))
	for _, k := range kinds {
		want[k] = true
	}
	var out []runtime.Object
	for _, d := range bundle.PrereqAndQueueDocs {
		if want[runtimeObjectKind(d)] {
			out = append(out, d)
		}
	}
	return out
}

func matchPodPlacementsForPodSets(podSets []kueuev1beta2.PodSet, placements []string, pods []InitialPodSpec) [][]string {
	if len(pods) == 0 {
		result := make([][]string, 0, len(podSets))
		cursor := 0
		for _, ps := range podSets {
			cnt := podSetCount(ps)
			end := min(len(placements), cursor+cnt)
			var slice []string
			if cursor < end {
				slice = append(slice, placements[cursor:end]...)
			}
			result = append(result, slice)
			cursor += cnt
		}
		return result
	}

	used := make(map[int]bool)
	podHints := make([]map[string]bool, len(pods))
	podProfiles := make([]string, len(pods))
	for i, pod := range pods {
		hints := make(map[string]bool)
		if pod.Manifest != nil {
			for _, v := range []string{
				strings.TrimSpace(pod.Manifest.Annotations["kueue.x-k8s.io/podset"]),
				strings.TrimSpace(pod.Manifest.Annotations["kueue.x-k8s.io/role-hash"]),
				strings.TrimSpace(pod.Manifest.Labels["jobset.sigs.k8s.io/replicatedjob-name"]),
			} {
				if v != "" {
					hints[v] = true
				}
			}
		}
		podHints[i] = hints
		podProfiles[i] = schema.CanonicalResourceProfile(schema.ParseResourceStringMap(pod.ResourceRequest))
	}

	type psInfo struct {
		name string
		cnt  int
		prof string
	}
	psInfos := make([]psInfo, len(podSets))
	for i, ps := range podSets {
		psName := string(ps.Name)
		if psName == "" {
			psName = "main"
		}
		cnt := podSetCount(ps)
		prof := ""
		if cnt > 0 {
			prof = schema.CanonicalResourceProfile(schema.ExtractTypedPodResources(&corev1.Pod{Spec: ps.Template.Spec}, false))
		}
		psInfos[i] = psInfo{name: psName, cnt: cnt, prof: prof}
	}

	chosenByPS := make([][]int, len(psInfos))

	// Pass 1: exact podSet / replicatedJob / role-hash metadata match.
	for psIdx, info := range psInfos {
		if info.cnt == 0 {
			continue
		}
		for idx, hints := range podHints {
			if !used[idx] && hints[info.name] {
				chosenByPS[psIdx] = append(chosenByPS[psIdx], idx)
				used[idx] = true
				if len(chosenByPS[psIdx]) >= info.cnt {
					break
				}
			}
		}
	}

	// Pass 2: exact canonical resource profile match.
	for psIdx, info := range psInfos {
		if len(chosenByPS[psIdx]) >= info.cnt || info.prof == "" {
			continue
		}
		for idx, prof := range podProfiles {
			if !used[idx] && prof == info.prof {
				chosenByPS[psIdx] = append(chosenByPS[psIdx], idx)
				used[idx] = true
				if len(chosenByPS[psIdx]) >= info.cnt {
					break
				}
			}
		}
	}

	// Pass 3: remaining unmatched pods in deterministic order.
	for psIdx, info := range psInfos {
		if len(chosenByPS[psIdx]) >= info.cnt {
			continue
		}
		for idx := range pods {
			if !used[idx] {
				chosenByPS[psIdx] = append(chosenByPS[psIdx], idx)
				used[idx] = true
				if len(chosenByPS[psIdx]) >= info.cnt {
					break
				}
			}
		}
	}

	out := make([][]string, len(chosenByPS))
	for i, chosen := range chosenByPS {
		pl := make([]string, len(chosen))
		for j, idx := range chosen {
			pl[j] = strings.TrimSpace(pods[idx].Placement)
		}
		out[i] = pl
	}
	return out
}

func podSetCount(ps kueuev1beta2.PodSet) int {
	if ps.Count == 0 {
		return 0
	}
	return max(1, int(ps.Count))
}

func hasTopologyRequest(topoReq *kueuev1beta2.PodSetTopologyRequest) bool {
	if topoReq == nil {
		return false
	}
	return (topoReq.Required != nil && *topoReq.Required != "") ||
		(topoReq.Preferred != nil && *topoReq.Preferred != "") ||
		(topoReq.Unconstrained != nil && *topoReq.Unconstrained) ||
		(topoReq.PodSetSliceRequiredTopology != nil && *topoReq.PodSetSliceRequiredTopology != "")
}

type buildPSAOptions struct {
	WLSpec               kueuev1beta2.WorkloadSpec
	CQDoc                *kueuev1beta2.ClusterQueue
	Bundle               *ScenarioBundle
	Placements           []string
	ScrapedPSAs          []kueuev1beta2.PodSetAssignment
	DelayedTopologyReady bool
	OverrideTASByPS      map[string]*kueuev1beta2.TopologyAssignment
	Pods                 []InitialPodSpec
	Catalog              *clusterResourceCatalog
}

func buildPodSetAssignments(opts buildPSAOptions) ([]kueuev1beta2.PodSetAssignment, map[string]*kueuev1beta2.TopologyAssignment) {
	cat := opts.Catalog
	if cat == nil {
		cat = buildClusterResourceCatalog(opts.Bundle)
	}
	coveredToFlavors, allCQFlavors := extractCQResourceGroupFlavors(opts.CQDoc)

	scrapedByName := make(map[string]*kueuev1beta2.PodSetAssignment, len(opts.ScrapedPSAs))
	for i := range opts.ScrapedPSAs {
		if n := string(opts.ScrapedPSAs[i].Name); n != "" {
			scrapedByName[n] = &opts.ScrapedPSAs[i]
		}
	}
	podSets := opts.WLSpec.PodSets
	matchedPlacements := matchPodPlacementsForPodSets(podSets, opts.Placements, opts.Pods)

	outPSAs := make([]kueuev1beta2.PodSetAssignment, 0, len(podSets))
	taByPS := make(map[string]*kueuev1beta2.TopologyAssignment)
	for idx := range podSets {
		ps := podSets[idx]
		psName := string(ps.Name)
		if psName == "" {
			psName = "main"
		}
		cnt := podSetCount(ps)
		var validPlacements []string
		for _, p := range matchedPlacements[idx] {
			if p != "" {
				validPlacements = append(validPlacements, p)
			}
		}
		var sampleNode *corev1.Node
		if len(validPlacements) > 0 {
			sampleNode = cat.NodesByName[validPlacements[0]]
		}

		psPodSpec := &podSets[idx].Template.Spec
		reqs := formatRequestQuantities(schema.ExtractTypedPodResources(&corev1.Pod{Spec: *psPodSpec}, false))
		if _, coveredPods := coveredToFlavors["pods"]; coveredPods {
			if _, hasPods := reqs["pods"]; !hasPods {
				reqs["pods"] = "1"
			}
		}
		targetRes := selectTargetResources(reqs, coveredToFlavors, true)

		sPSA := scrapedByName[psName]
		if sPSA == nil && len(opts.ScrapedPSAs) == 1 {
			sPSA = &opts.ScrapedPSAs[0]
		}
		var rawScrapedFlvs map[corev1.ResourceName]kueuev1beta2.ResourceFlavorReference
		if sPSA != nil {
			rawScrapedFlvs = sPSA.Flavors
		}

		entry := buildPodSetAssignmentEntry(
			psName, cnt, targetRes, reqs,
			coveredToFlavors, allCQFlavors, cat.FlavorsByName, sampleNode, psPodSpec,
			func(res string, cands []string) string {
				scrapedFlv := string(rawScrapedFlvs[corev1.ResourceName(res)])
				if scrapedFlv != "" && (len(cands) == 0 || slices.Contains(cands, scrapedFlv)) && flavorFitsNode(sampleNode, cat.FlavorsByName[scrapedFlv], psPodSpec) {
					return scrapedFlv
				}
				return ""
			},
		)
		psa := entry.PSA
		hasTopoReq := hasTopologyRequest(ps.TopologyRequest)
		var assignment *kueuev1beta2.TopologyAssignment
		fromOverride := false
		computedHere := false
		if ov, ok := opts.OverrideTASByPS[psName]; ok && ov != nil {
			assignment = ov.DeepCopy()
			fromOverride = true
		} else if topoDoc, hasTopo := cat.TopologiesByName[entry.TASTopology]; hasTopo && cnt > 0 && len(validPlacements) == cnt && hasTopoReq {
			allKnown := true
			for _, p := range validPlacements {
				if _, ok := cat.NodesByName[p]; !ok {
					allKnown = false
					break
				}
			}
			if allKnown {
				assignment = schema.BuildTopologyAssignment(validPlacements, extractTopologyLevels(topoDoc), cat.NodesByName)
				computedHere = true
			}
		} else if sPSA != nil && sPSA.TopologyAssignment != nil && hasTopoReq {
			assignment = sPSA.TopologyAssignment.DeepCopy()
		}
		if assignment != nil {
			psa.TopologyAssignment = assignment
			if !fromOverride {
				taByPS[psName] = assignment
			}
		}
		if opts.DelayedTopologyReady && (assignment != nil || (hasTopoReq && !computedHere)) {
			psa.DelayedTopologyRequest = ptr.To(kueuev1beta2.DelayedTopologyRequestStateReady)
		}
		outPSAs = append(outPSAs, psa)
	}
	return outPSAs, taByPS
}
