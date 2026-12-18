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
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type podTemplateHandle struct {
	PodSetName string
	Template   *unstructured.Unstructured
}

func iterParentPodTemplates(parentDoc *unstructured.Unstructured) []podTemplateHandle {
	if parentDoc == nil {
		return nil
	}
	if parentDoc.Object == nil {
		parentDoc.Object = make(map[string]any)
	}
	switch parentDoc.GetKind() {
	case "Pod":
		return []podTemplateHandle{{PodSetName: "main", Template: parentDoc}}
	case "Job":
		return []podTemplateHandle{{
			PodSetName: "main",
			Template:   &unstructured.Unstructured{Object: schema.EnsureMap(schema.EnsureMap(parentDoc.Object, "spec"), "template")},
		}}
	case "JobSet":
		rjs, _, _ := unstructured.NestedSlice(parentDoc.Object, "spec", "replicatedJobs")
		var out []podTemplateHandle
		for idx, rawRJ := range rjs {
			rj, ok := rawRJ.(map[string]any)
			if !ok || rj == nil {
				continue
			}
			rjName, _, _ := unstructured.NestedString(rj, "name")
			if rjName == "" {
				rjName = fmt.Sprintf("ps-%d", idx)
			}
			out = append(out, podTemplateHandle{
				PodSetName: rjName,
				Template:   &unstructured.Unstructured{Object: schema.EnsureMap(schema.EnsureMap(schema.EnsureMap(rj, "template"), "spec"), "template")},
			})
		}
		return out
	}
	return nil
}

func pinNodeSelectorToHosts(req *corev1.NodeSelector, cleanHosts []string) bool {
	if req == nil || len(cleanHosts) == 0 {
		return false
	}
	hostExpr := corev1.NodeSelectorRequirement{
		Key:      hostnameLabel,
		Operator: corev1.NodeSelectorOpIn,
		Values:   slices.Clone(cleanHosts),
	}
	if len(req.NodeSelectorTerms) == 0 {
		req.NodeSelectorTerms = []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{hostExpr}}}
		return true
	}
	changed := false
	for i := range req.NodeSelectorTerms {
		hasHost := false
		for _, e := range req.NodeSelectorTerms[i].MatchExpressions {
			if e.Key == hostnameLabel {
				hasHost = true
				break
			}
		}
		if !hasHost {
			req.NodeSelectorTerms[i].MatchExpressions = append(req.NodeSelectorTerms[i].MatchExpressions, *hostExpr.DeepCopy())
			changed = true
		}
	}
	return changed
}

func pinTemplateToHosts(tpl *unstructured.Unstructured, cleanHosts []string) {
	if tpl == nil || len(cleanHosts) == 0 {
		return
	}
	if tpl.Object == nil {
		tpl.Object = make(map[string]any)
	}
	specObj := schema.EnsureMap(tpl.Object, "spec")
	if len(cleanHosts) == 1 {
		nsMap := schema.EnsureMap(specObj, "nodeSelector")
		if _, exists := nsMap[hostnameLabel]; exists {
			return
		}
		nsMap[hostnameLabel] = cleanHosts[0]
		return
	}
	if nsMap := schema.AsMap(specObj["nodeSelector"]); nsMap != nil && strings.TrimSpace(schema.FormatScalar(nsMap[hostnameLabel])) != "" {
		return
	}
	nodeAff := schema.EnsureMap(schema.EnsureMap(specObj, "affinity"), "nodeAffinity")
	rawReq := schema.AsMap(nodeAff["requiredDuringSchedulingIgnoredDuringExecution"])
	if rawReq == nil {
		req := &corev1.NodeSelector{}
		pinNodeSelectorToHosts(req, cleanHosts)
		if reqMap, err := runtime.DefaultUnstructuredConverter.ToUnstructured(req); err == nil {
			nodeAff["requiredDuringSchedulingIgnoredDuringExecution"] = reqMap
		}
		return
	}
	if req, err := schema.MapToTyped[corev1.NodeSelector](rawReq); err == nil && req != nil {
		if !pinNodeSelectorToHosts(req, cleanHosts) {
			return
		}
		if reqMap, err := runtime.DefaultUnstructuredConverter.ToUnstructured(req); err == nil {
			nodeAff["requiredDuringSchedulingIgnoredDuringExecution"] = reqMap
		}
		return
	}
	valsAny := make([]any, len(cleanHosts))
	for i, h := range cleanHosts {
		valsAny[i] = h
	}
	hostExprMap := map[string]any{
		"key":      hostnameLabel,
		"operator": string(corev1.NodeSelectorOpIn),
		"values":   valsAny,
	}
	terms := schema.AsSlice(rawReq["nodeSelectorTerms"])
	if len(terms) == 0 {
		rawReq["nodeSelectorTerms"] = []any{
			map[string]any{"matchExpressions": []any{hostExprMap}},
		}
		return
	}
	for i, rawTerm := range terms {
		termMap := schema.AsMap(rawTerm)
		if termMap == nil {
			continue
		}
		exprs := schema.AsSlice(termMap["matchExpressions"])
		hasHost := false
		for _, rawExpr := range exprs {
			if schema.FormatScalar(schema.AsMap(rawExpr)["key"]) == hostnameLabel {
				hasHost = true
				break
			}
		}
		if !hasHost {
			termMap["matchExpressions"] = append(exprs, schema.DeepCopyMap(hostExprMap))
			terms[i] = termMap
		}
	}
	rawReq["nodeSelectorTerms"] = terms
}

func normalizeKueuePodGates(gates []corev1.PodSchedulingGate) []corev1.PodSchedulingGate {
	out := make([]corev1.PodSchedulingGate, 0, len(gates)+1)
	seen := make(map[string]bool, len(gates)+1)
	for _, g := range gates {
		name := g.Name
		if name == "" {
			continue
		}
		if name == legacyPodGate {
			name = admissionGate
		}
		if !seen[name] {
			seen[name] = true
			out = append(out, corev1.PodSchedulingGate{Name: name})
		}
	}
	if !seen[admissionGate] {
		out = append(out, corev1.PodSchedulingGate{Name: admissionGate})
	}
	return out
}

func syncPodServiceAccountMounts(workerDoc *unstructured.Unstructured, mgrPod *corev1.Pod) {
	if workerDoc == nil || mgrPod == nil {
		return
	}
	mgrU, err := schema.ToUnstructured(mgrPod)
	if err != nil || mgrU == nil {
		return
	}
	mgrSpec := schema.AsMap(mgrU.Object["spec"])
	if len(mgrSpec) == 0 {
		return
	}
	if workerDoc.Object == nil {
		workerDoc.Object = make(map[string]any)
	}
	specObj := schema.AsMap(workerDoc.Object["spec"])
	setSpecField := func(field string, val any) {
		if specObj == nil {
			specObj = schema.EnsureMap(workerDoc.Object, "spec")
		}
		specObj[field] = val
	}
	mSpec := &mgrPod.Spec
	if mSpec.ServiceAccountName != "" && strings.TrimSpace(schema.FormatScalar(specObj["serviceAccountName"])) == "" {
		setSpecField("serviceAccountName", mSpec.ServiceAccountName)
	}
	if mSpec.DeprecatedServiceAccount != "" && strings.TrimSpace(schema.FormatScalar(specObj["serviceAccount"])) == "" {
		setSpecField("serviceAccount", mSpec.DeprecatedServiceAccount)
	}
	if mSpec.AutomountServiceAccountToken != nil && specObj["automountServiceAccountToken"] == nil {
		setSpecField("automountServiceAccountToken", *mSpec.AutomountServiceAccountToken)
	}
	nameOf := func(item any) string { return schema.FormatScalar(schema.AsMap(item)["name"]) }
	cloneItem := func(item any) any { return schema.DeepCopy(item) }
	if merged, ok := mergeKubeAPIAccessNamedEntries(
		schema.AsSlice(specObj["volumes"]),
		schema.AsSlice(mgrSpec["volumes"]),
		nameOf,
		cloneItem,
	); ok {
		setSpecField("volumes", merged)
	}
	syncContainers := func(field string) {
		dst := schema.AsSlice(specObj[field])
		src := schema.AsSlice(mgrSpec[field])
		if len(dst) == 0 || len(src) == 0 {
			return
		}
		mgrByName := make(map[string]map[string]any, len(src))
		for _, rawC := range src {
			cMap := schema.AsMap(rawC)
			if n := schema.FormatScalar(cMap["name"]); n != "" {
				mgrByName[n] = cMap
			}
		}
		updated := false
		for i, rawC := range dst {
			cMap := schema.AsMap(rawC)
			if cMap == nil {
				continue
			}
			mc := mgrByName[schema.FormatScalar(cMap["name"])]
			if mc == nil {
				continue
			}
			if merged, ok := mergeKubeAPIAccessNamedEntries(
				schema.AsSlice(cMap["volumeMounts"]),
				schema.AsSlice(mc["volumeMounts"]),
				nameOf,
				cloneItem,
			); ok {
				cMap["volumeMounts"] = merged
				dst[i] = cMap
				updated = true
			}
		}
		if updated {
			setSpecField(field, dst)
		}
	}
	syncContainers("containers")
	syncContainers("initContainers")
}

func mergeKubeAPIAccessNamedEntries[T any](dst, src []T, nameOf func(T) string, clone func(T) T) ([]T, bool) {
	if len(src) == 0 {
		return nil, false
	}
	if len(dst) == 0 {
		cp := make([]T, len(src))
		for i, item := range src {
			cp[i] = clone(item)
		}
		return cp, true
	}
	var srcSA []T
	for _, item := range src {
		if strings.HasPrefix(nameOf(item), "kube-api-access-") {
			srcSA = append(srcSA, item)
		}
	}
	if len(srcSA) == 0 {
		return nil, false
	}
	kept := make([]T, 0, len(dst)+len(srcSA))
	for _, item := range dst {
		if !strings.HasPrefix(nameOf(item), "kube-api-access-") {
			kept = append(kept, item)
		}
	}
	for _, item := range srcSA {
		kept = append(kept, clone(item))
	}
	return kept, true
}
