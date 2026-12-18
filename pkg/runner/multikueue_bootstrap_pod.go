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
	"k8s.io/utils/ptr"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

type podTemplateHandle struct {
	PodSetName string
	Template   *unstructured.Unstructured
}

func mkEnsureNestedSubmap(root map[string]any, fields ...string) *unstructured.Unstructured {
	if root == nil {
		return nil
	}
	cur := root
	for _, f := range fields {
		next, ok := cur[f].(map[string]any)
		if !ok || next == nil {
			next = make(map[string]any)
			cur[f] = next
		}
		cur = next
	}
	return &unstructured.Unstructured{Object: cur}
}

func mkSetNestedField(obj map[string]any, val any, fields ...string) {
	if obj == nil || len(fields) == 0 {
		return
	}
	parent := mkEnsureNestedSubmap(obj, fields[:len(fields)-1]...)
	if parent != nil {
		parent.Object[fields[len(fields)-1]] = val
	}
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
		return []podTemplateHandle{{PodSetName: "main", Template: mkEnsureNestedSubmap(parentDoc.Object, "spec", "template")}}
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
				Template:   mkEnsureNestedSubmap(rj, "template", "spec", "template"),
			})
		}
		return out
	}
	return nil
}

func pinPodSpecToHosts(podSpec *corev1.PodSpec, cleanHosts []string) bool {
	if podSpec == nil || len(cleanHosts) == 0 {
		return false
	}
	if len(cleanHosts) == 1 {
		if _, exists := podSpec.NodeSelector[hostnameLabel]; exists {
			return false
		}
		if podSpec.NodeSelector == nil {
			podSpec.NodeSelector = make(map[string]string, 1)
		}
		podSpec.NodeSelector[hostnameLabel] = cleanHosts[0]
		return true
	}
	if podSpec.NodeSelector[hostnameLabel] != "" {
		return false
	}
	hostExpr := corev1.NodeSelectorRequirement{
		Key:      hostnameLabel,
		Operator: corev1.NodeSelectorOpIn,
		Values:   slices.Clone(cleanHosts),
	}
	if podSpec.Affinity == nil {
		podSpec.Affinity = &corev1.Affinity{}
	}
	if podSpec.Affinity.NodeAffinity == nil {
		podSpec.Affinity.NodeAffinity = &corev1.NodeAffinity{}
	}
	if podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{}
	}
	req := podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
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
	specMap, _, _ := unstructured.NestedMap(tpl.Object, "spec")
	spec, err := schema.MapToTyped[corev1.PodSpec](specMap)
	if err != nil || spec == nil {
		spec = &corev1.PodSpec{}
	}
	if !pinPodSpecToHosts(spec, cleanHosts) {
		return
	}
	if len(cleanHosts) == 1 {
		if _, ok, _ := unstructured.NestedMap(tpl.Object, "spec"); !ok {
			delete(tpl.Object, "spec")
		}
		_ = unstructured.SetNestedStringMap(tpl.Object, spec.NodeSelector, "spec", "nodeSelector")
		return
	}
	req := spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	if reqMap, err := runtime.DefaultUnstructuredConverter.ToUnstructured(req); err == nil {
		mkSetNestedField(tpl.Object, reqMap, "spec", "affinity", "nodeAffinity", "requiredDuringSchedulingIgnoredDuringExecution")
	}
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

func syncPodSpecServiceAccountMounts(workerSpec *corev1.PodSpec, mgrPod *corev1.Pod) (changedFields []string) {
	if workerSpec == nil || mgrPod == nil {
		return nil
	}
	mSpec := &mgrPod.Spec
	if mSpec.ServiceAccountName != "" && workerSpec.ServiceAccountName == "" {
		workerSpec.ServiceAccountName = mSpec.ServiceAccountName
		changedFields = append(changedFields, "serviceAccountName")
	}
	if mSpec.DeprecatedServiceAccount != "" && workerSpec.DeprecatedServiceAccount == "" {
		workerSpec.DeprecatedServiceAccount = mSpec.DeprecatedServiceAccount
		changedFields = append(changedFields, "serviceAccount")
	}
	if mSpec.AutomountServiceAccountToken != nil && workerSpec.AutomountServiceAccountToken == nil {
		workerSpec.AutomountServiceAccountToken = ptr.To(*mSpec.AutomountServiceAccountToken)
		changedFields = append(changedFields, "automountServiceAccountToken")
	}
	if merged, ok := mergeKubeAPIAccessNamedEntries(
		workerSpec.Volumes, mSpec.Volumes,
		func(v corev1.Volume) string { return v.Name },
		func(v corev1.Volume) corev1.Volume { return *v.DeepCopy() },
	); ok {
		workerSpec.Volumes = merged
		changedFields = append(changedFields, "volumes")
	}
	syncContainers := func(dst, src []corev1.Container, field string) {
		if len(dst) == 0 || len(src) == 0 {
			return
		}
		mgrByName := make(map[string]*corev1.Container, len(src))
		for i := range src {
			if src[i].Name != "" {
				mgrByName[src[i].Name] = &src[i]
			}
		}
		updated := false
		for i := range dst {
			mc := mgrByName[dst[i].Name]
			if mc == nil {
				continue
			}
			if merged, ok := mergeKubeAPIAccessNamedEntries(
				dst[i].VolumeMounts, mc.VolumeMounts,
				func(vm corev1.VolumeMount) string { return vm.Name },
				func(vm corev1.VolumeMount) corev1.VolumeMount { return *vm.DeepCopy() },
			); ok {
				dst[i].VolumeMounts = merged
				updated = true
			}
		}
		if updated {
			changedFields = append(changedFields, field)
		}
	}
	syncContainers(workerSpec.Containers, mSpec.Containers, "containers")
	syncContainers(workerSpec.InitContainers, mSpec.InitContainers, "initContainers")
	return changedFields
}

func syncPodServiceAccountMounts(workerDoc *unstructured.Unstructured, mgrPod *corev1.Pod) {
	if workerDoc == nil || mgrPod == nil {
		return
	}
	workerPod, err := schema.FromUnstructured[corev1.Pod](workerDoc)
	if err != nil || workerPod == nil {
		workerPod = &corev1.Pod{}
	}
	changed := syncPodSpecServiceAccountMounts(&workerPod.Spec, mgrPod)
	if len(changed) == 0 {
		return
	}
	encoded, err := schema.ToUnstructured(workerPod)
	if err != nil || encoded == nil {
		return
	}
	encSpec, ok, _ := unstructured.NestedMap(encoded.Object, "spec")
	if !ok {
		return
	}
	if workerDoc.Object == nil {
		workerDoc.Object = make(map[string]any)
	}
	for _, field := range changed {
		if val, exists := encSpec[field]; exists {
			mkSetNestedField(workerDoc.Object, val, "spec", field)
		}
	}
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
