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

package scenarioreadme

import (
	"bytes"
	"encoding/json"
	"maps"
	"math"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

func isBlankString(v any) bool {
	s, ok := v.(string)
	return ok && strings.TrimSpace(s) == ""
}

func formatPlainScalar(v any) string {
	switch v.(type) {
	case nil, map[string]any, map[string]string, []any, []map[string]any, []string:
		return ""
	default:
		return schema.FormatScalar(v)
	}
}

func nestedMapFlexible(obj map[string]any, fields ...string) map[string]any {
	cur := obj
	for _, f := range fields {
		if cur == nil {
			return nil
		}
		cur = schema.AsMap(cur[f])
	}
	return cur
}

func plainScalarAt(u *unstructured.Unstructured, fields ...string) string {
	if u == nil || u.Object == nil || len(fields) == 0 {
		return ""
	}
	parent := u.Object
	if len(fields) > 1 {
		parent = nestedMapFlexible(u.Object, fields[:len(fields)-1]...)
	}
	if parent == nil {
		return ""
	}
	return formatPlainScalar(parent[fields[len(fields)-1]])
}

func mapSliceAt(u *unstructured.Unstructured, fields ...string) []map[string]any {
	if u == nil || u.Object == nil || len(fields) == 0 {
		return nil
	}
	parent := u.Object
	if len(fields) > 1 {
		parent = nestedMapFlexible(u.Object, fields[:len(fields)-1]...)
	}
	if parent == nil {
		return nil
	}
	return schema.SliceOfMaps(parent[fields[len(fields)-1]])
}

func normalizeStringMapField(raw any) (map[string]any, bool) {
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, false
	}
	needsNorm := false
	for _, v := range m {
		if _, ok := v.(string); !ok {
			needsNorm = true
			break
		}
	}
	if !needsNorm {
		return nil, false
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = schema.FormatScalar(v)
	}
	return out, true
}

func normalizeMetadataForDecode(u *unstructured.Unstructured) *unstructured.Unstructured {
	if u == nil || u.Object == nil {
		return u
	}
	meta := schema.AsMap(u.Object["metadata"])
	if meta == nil {
		return u
	}
	normLabels, labelsChanged := normalizeStringMapField(meta["labels"])
	normAnns, annsChanged := normalizeStringMapField(meta["annotations"])
	if !labelsChanged && !annsChanged {
		return u
	}
	topCopy := maps.Clone(u.Object)
	metaCopy := maps.Clone(meta)
	if labelsChanged {
		metaCopy["labels"] = normLabels
	}
	if annsChanged {
		metaCopy["annotations"] = normAnns
	}
	topCopy["metadata"] = metaCopy
	return &unstructured.Unstructured{Object: topCopy}
}

func stripBlankFairSharingWeight(obj map[string]any) bool {
	spec, ok := obj["spec"].(map[string]any)
	if !ok || spec == nil {
		return false
	}
	switch fs := spec["fairSharing"].(type) {
	case map[string]any:
		if isBlankString(fs["weight"]) {
			delete(fs, "weight")
			return true
		}
	case map[string]string:
		if s, ok := fs["weight"]; ok && strings.TrimSpace(s) == "" {
			delete(fs, "weight")
			return true
		}
	}
	return false
}

func stripBlankQuantitiesFromResourceItem(item any) bool {
	changed := false
	switch m := item.(type) {
	case map[string]any:
		for _, field := range []string{"borrowingLimit", "lendingLimit", "nominalQuota"} {
			if isBlankString(m[field]) {
				delete(m, field)
				changed = true
			}
		}
	case map[string]string:
		for _, field := range []string{"borrowingLimit", "lendingLimit", "nominalQuota"} {
			if s, ok := m[field]; ok && strings.TrimSpace(s) == "" {
				delete(m, field)
				changed = true
			}
		}
	}
	return changed
}

func stripBlankResourceGroupQuantities(obj map[string]any) bool {
	spec, ok := obj["spec"].(map[string]any)
	if !ok || spec == nil {
		return false
	}
	changed := false
	for _, rg := range schema.SliceOfMaps(spec["resourceGroups"]) {
		for _, flv := range schema.SliceOfMaps(rg["flavors"]) {
			switch items := flv["resources"].(type) {
			case []any:
				for _, item := range items {
					if stripBlankQuantitiesFromResourceItem(item) {
						changed = true
					}
				}
			case []map[string]any:
				for _, item := range items {
					if stripBlankQuantitiesFromResourceItem(item) {
						changed = true
					}
				}
			}
		}
	}
	return changed
}

func prepareInfraObjectForDecode(u *unstructured.Unstructured, proto any) *unstructured.Unstructured {
	if u == nil || u.Object == nil {
		return u
	}
	target := normalizeMetadataForDecode(u)
	switch proto.(type) {
	case *kueuev1beta2.ClusterQueue, *kueuev1beta2.Cohort:
		cloned := schema.DeepCopyMap(target.Object)
		wChanged := stripBlankFairSharingWeight(cloned)
		rgChanged := stripBlankResourceGroupQuantities(cloned)
		if wChanged || rgChanged {
			return &unstructured.Unstructured{Object: cloned}
		}
	case *kueuev1beta2.LocalQueue:
		cloned := schema.DeepCopyMap(target.Object)
		if stripBlankFairSharingWeight(cloned) {
			return &unstructured.Unstructured{Object: cloned}
		}
	case *kueuev1beta2.WorkloadPriorityClass, *schedulingv1.PriorityClass:
		if rawVal, ok := target.Object["value"].(string); ok {
			if n, ok := schema.ParseInt(rawVal); ok && n >= math.MinInt32 && n <= math.MaxInt32 {
				topCopy := maps.Clone(target.Object)
				topCopy["value"] = int64(n)
				return &unstructured.Unstructured{Object: topCopy}
			}
		}
	case *kueuev1beta2.ResourceFlavor:
		if spec := schema.AsMap(target.Object["spec"]); spec != nil {
			if normNL, changed := normalizeStringMapField(spec["nodeLabels"]); changed {
				topCopy := maps.Clone(target.Object)
				specCopy := maps.Clone(spec)
				specCopy["nodeLabels"] = normNL
				topCopy["spec"] = specCopy
				return &unstructured.Unstructured{Object: topCopy}
			}
		}
	}
	return target
}

func fallbackTypeMeta(u *unstructured.Unstructured) metav1.TypeMeta {
	return metav1.TypeMeta{
		APIVersion: plainScalarAt(u, "apiVersion"),
		Kind:       plainScalarAt(u, "kind"),
	}
}

func fallbackObjectMeta(u *unstructured.Unstructured) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:        firstNonEmpty(u.GetName(), plainScalarAt(u, "metadata", "name")),
		Namespace:   firstNonEmpty(u.GetNamespace(), plainScalarAt(u, "metadata", "namespace")),
		Labels:      nestedScalarMap(u, "metadata", "labels"),
		Annotations: nestedScalarMap(u, "metadata", "annotations"),
	}
}

// sanitizedSubsetForDecode extracts only the stable metadata/spec (and optionally Node
// status capacity/allocatable) fields so a malformed sibling field like an unparseable
// metadata.creationTimestamp or status.conditions timestamp does not abort typed decoding.
func sanitizedSubsetForDecode(u *unstructured.Unstructured, includeNodeStatus bool) *unstructured.Unstructured {
	subset := make(map[string]any, 9)
	for _, key := range []string{"apiVersion", "kind", "spec", "value", "description", "globalDefault", "preemptionPolicy"} {
		if v, ok := u.Object[key]; ok {
			subset[key] = v
		}
	}
	om := fallbackObjectMeta(u)
	meta := map[string]any{}
	if om.Name != "" {
		meta["name"] = om.Name
	}
	if om.Namespace != "" {
		meta["namespace"] = om.Namespace
	}
	if len(om.Labels) > 0 {
		meta["labels"] = om.Labels
	}
	if len(om.Annotations) > 0 {
		meta["annotations"] = om.Annotations
	}
	if len(meta) > 0 {
		subset["metadata"] = meta
	}
	if includeNodeStatus {
		stSub := map[string]any{}
		if capMap := nestedScalarMap(u, "status", "capacity"); len(capMap) > 0 {
			stSub["capacity"] = capMap
		}
		if allocMap := nestedScalarMap(u, "status", "allocatable"); len(allocMap) > 0 {
			stSub["allocatable"] = allocMap
		}
		if len(stSub) > 0 {
			subset["status"] = stSub
		}
	}
	return &unstructured.Unstructured{Object: subset}
}

func decodeResourceListFromUnstructured(u *unstructured.Unstructured, fields ...string) corev1.ResourceList {
	rawMap := nestedScalarMap(u, fields...)
	if len(rawMap) == 0 {
		return nil
	}
	var rl corev1.ResourceList
	for k, v := range rawMap {
		s := strings.TrimSpace(v)
		if s == "" {
			continue
		}
		qty, err := resource.ParseQuantity(s)
		if err != nil {
			continue
		}
		if rl == nil {
			rl = make(corev1.ResourceList, len(rawMap))
		}
		rl[corev1.ResourceName(k)] = qty
	}
	return rl
}

func decodeTaintsFromUnstructured(u *unstructured.Unstructured, fields ...string) []corev1.Taint {
	items := mapSliceAt(u, fields...)
	if len(items) == 0 {
		return nil
	}
	taints := make([]corev1.Taint, 0, len(items))
	for _, tm := range items {
		if t, err := schema.MapToTyped[corev1.Taint](tm); err == nil && t != nil {
			taints = append(taints, *t)
			continue
		}
		key := formatPlainScalar(tm["key"])
		val := formatPlainScalar(tm["value"])
		eff := corev1.TaintEffect(formatPlainScalar(tm["effect"]))
		if key != "" || eff != "" {
			taints = append(taints, corev1.Taint{Key: key, Value: val, Effect: eff})
		}
	}
	if len(taints) == 0 {
		return nil
	}
	return taints
}

func decodeTypedOrEmpty[T any](u *unstructured.Unstructured) *T {
	if u == nil || u.Object == nil {
		return new(T)
	}
	if obj, err := schema.FromUnstructured[T](u); err == nil && obj != nil {
		return obj
	}
	var zero T
	target := prepareInfraObjectForDecode(u, &zero)
	if target != u {
		if obj, err := schema.FromUnstructured[T](target); err == nil && obj != nil {
			return obj
		}
	}
	if obj, err := schema.FromUnstructured[T](sanitizedSubsetForDecode(target, false)); err == nil && obj != nil {
		return obj
	}
	out := new(T)
	if rtObj, ok := any(out).(runtime.Object); ok {
		tm := fallbackTypeMeta(target)
		if okObj := rtObj.GetObjectKind(); okObj != nil {
			okObj.SetGroupVersionKind(k8sschema.FromAPIVersionAndKind(tm.APIVersion, tm.Kind))
		}
	}
	if metaObj, ok := any(out).(metav1.Object); ok {
		om := fallbackObjectMeta(target)
		metaObj.SetName(om.Name)
		metaObj.SetNamespace(om.Namespace)
		metaObj.SetLabels(om.Labels)
		metaObj.SetAnnotations(om.Annotations)
	}
	return out
}

func decodeNode(u *unstructured.Unstructured) *corev1.Node {
	if u == nil || u.Object == nil {
		return &corev1.Node{}
	}
	if n, err := schema.FromUnstructured[corev1.Node](u); err == nil && n != nil {
		return n
	}
	target := normalizeMetadataForDecode(u)
	if target != u {
		if n, err := schema.FromUnstructured[corev1.Node](target); err == nil && n != nil {
			return n
		}
	}
	if n, err := schema.FromUnstructured[corev1.Node](sanitizedSubsetForDecode(target, true)); err == nil && n != nil {
		return n
	}
	node := &corev1.Node{
		TypeMeta:   fallbackTypeMeta(u),
		ObjectMeta: fallbackObjectMeta(u),
		Spec: corev1.NodeSpec{
			Taints: decodeTaintsFromUnstructured(u, "spec", "taints"),
		},
		Status: corev1.NodeStatus{
			Capacity:    decodeResourceListFromUnstructured(u, "status", "capacity"),
			Allocatable: decodeResourceListFromUnstructured(u, "status", "allocatable"),
		},
	}
	if unsched, ok, _ := unstructured.NestedBool(u.Object, "spec", "unschedulable"); ok {
		node.Spec.Unschedulable = unsched
	}
	return node
}

func decodeNamespace(u *unstructured.Unstructured) *corev1.Namespace {
	if u == nil || u.Object == nil {
		return &corev1.Namespace{}
	}
	if ns, err := schema.FromUnstructured[corev1.Namespace](u); err == nil && ns != nil {
		return ns
	}
	target := normalizeMetadataForDecode(u)
	if target != u {
		if ns, err := schema.FromUnstructured[corev1.Namespace](target); err == nil && ns != nil {
			return ns
		}
	}
	return &corev1.Namespace{
		TypeMeta:   fallbackTypeMeta(u),
		ObjectMeta: fallbackObjectMeta(u),
	}
}

type rawFairSharing struct {
	Weight *rawScalar `json:"weight"`
}

type rawCohortEnvelope struct {
	Spec struct {
		Parent         *rawScalar         `json:"parent"`
		FairSharing    *rawFairSharing    `json:"fairSharing"`
		ResourceGroups []rawResourceGroup `json:"resourceGroups"`
	} `json:"spec"`
}

type rawClusterQueueEnvelope struct {
	Spec struct {
		Cohort      *rawScalar      `json:"cohort"`
		FairSharing *rawFairSharing `json:"fairSharing"`
		Preemption  *struct {
			BorrowWithinCohort json.RawMessage `json:"borrowWithinCohort"`
		} `json:"preemption"`
		ResourceGroups []rawResourceGroup `json:"resourceGroups"`
	} `json:"spec"`
}

func rawScalarPtrFromMap(m map[string]any, key string) *rawScalar {
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	sc := rawScalar(formatPlainScalar(v))
	return &sc
}

func extractRawResourceGroups(u *unstructured.Unstructured) []rawResourceGroup {
	if u == nil || u.Object == nil {
		return nil
	}
	spec := schema.AsMap(u.Object["spec"])
	if spec == nil {
		return nil
	}
	rawVal, ok := spec["resourceGroups"]
	if !ok || rawVal == nil {
		return nil
	}
	if data, err := json.Marshal(rawVal); err == nil {
		var rgs []rawResourceGroup
		if json.Unmarshal(data, &rgs) == nil {
			return rgs
		}
	}
	rgMaps := schema.SliceOfMaps(rawVal)
	if len(rgMaps) == 0 {
		return nil
	}
	rgs := make([]rawResourceGroup, 0, len(rgMaps))
	for _, rgMap := range rgMaps {
		var rg rawResourceGroup
		for _, flvMap := range schema.SliceOfMaps(rgMap["flavors"]) {
			var flv rawFlavorQuotas
			for _, resMap := range schema.SliceOfMaps(flvMap["resources"]) {
				flv.Resources = append(flv.Resources, rawResourceQuota{
					NominalQuota:   rawScalarPtrFromMap(resMap, "nominalQuota"),
					BorrowingLimit: rawScalarPtrFromMap(resMap, "borrowingLimit"),
					LendingLimit:   rawScalarPtrFromMap(resMap, "lendingLimit"),
				})
			}
			rg.Flavors = append(rg.Flavors, flv)
		}
		rgs = append(rgs, rg)
	}
	return rgs
}

func decodeCohort(u *unstructured.Unstructured) (*kueuev1beta2.Cohort, cohortRawMeta) {
	var meta cohortRawMeta
	if env, err := decodeViaJSON[rawCohortEnvelope](u); err == nil && env != nil {
		meta.legacyParent = env.Spec.Parent.value()
		if env.Spec.FairSharing != nil {
			meta.rawWeight = env.Spec.FairSharing.Weight.value()
		}
		meta.resourceGroups = env.Spec.ResourceGroups
	} else if u != nil && u.Object != nil {
		meta.legacyParent = plainScalarAt(u, "spec", "parent")
		meta.rawWeight = plainScalarAt(u, "spec", "fairSharing", "weight")
		meta.resourceGroups = extractRawResourceGroups(u)
	}
	ch := decodeTypedOrEmpty[kueuev1beta2.Cohort](u)
	if ch.Spec.ParentName == "" && meta.legacyParent != "" {
		ch.Spec.ParentName = kueuev1beta2.CohortReference(meta.legacyParent)
	}
	return ch, meta
}

func decodeClusterQueue(u *unstructured.Unstructured) (*kueuev1beta2.ClusterQueue, cqRawMeta) {
	var meta cqRawMeta
	target := u
	stripBWC := false
	if env, err := decodeViaJSON[rawClusterQueueEnvelope](u); err == nil && env != nil {
		meta.legacyCohort = env.Spec.Cohort.value()
		if env.Spec.FairSharing != nil {
			meta.rawWeight = env.Spec.FairSharing.Weight.value()
		}
		meta.resourceGroups = env.Spec.ResourceGroups
		if env.Spec.Preemption != nil {
			if bwc := bytes.TrimSpace(env.Spec.Preemption.BorrowWithinCohort); len(bwc) > 0 && bwc[0] != '{' && !bytes.Equal(bwc, []byte("null")) {
				var sc rawScalar
				if json.Unmarshal(bwc, &sc) == nil {
					meta.legacyBWC = string(sc)
				}
				stripBWC = true
			}
		}
	} else if u != nil && u.Object != nil {
		meta.legacyCohort = plainScalarAt(u, "spec", "cohort")
		meta.rawWeight = plainScalarAt(u, "spec", "fairSharing", "weight")
		meta.resourceGroups = extractRawResourceGroups(u)
		if pre := nestedMapFlexible(u.Object, "spec", "preemption"); pre != nil {
			if rawBWC, exists := pre["borrowWithinCohort"]; exists && rawBWC != nil && schema.AsMap(rawBWC) == nil {
				meta.legacyBWC = formatPlainScalar(rawBWC)
				stripBWC = true
			}
		}
	}
	if stripBWC {
		cp := &unstructured.Unstructured{Object: schema.DeepCopyMap(u.Object)}
		preMap := schema.EnsureMap(schema.EnsureMap(cp.Object, "spec"), "preemption")
		delete(preMap, "borrowWithinCohort")
		target = cp
	}
	cq := decodeTypedOrEmpty[kueuev1beta2.ClusterQueue](target)
	if cq.Spec.CohortName == "" && meta.legacyCohort != "" {
		cq.Spec.CohortName = kueuev1beta2.CohortReference(meta.legacyCohort)
	}
	return cq, meta
}

func mergeNodeUpdate(existing, update *unstructured.Unstructured) *unstructured.Unstructured {
	if existing == nil || existing.Object == nil {
		if update == nil {
			return &unstructured.Unstructured{}
		}
		return &unstructured.Unstructured{Object: schema.DeepCopyMap(update.Object)}
	}
	merged := schema.DeepCopyMap(existing.Object)
	if update == nil || update.Object == nil {
		return &unstructured.Unstructured{Object: merged}
	}
	for k, v := range update.Object {
		if k != "metadata" && k != "spec" && k != "status" && v != nil {
			merged[k] = schema.DeepCopy(v)
		}
	}

	oldMeta := schema.AsMap(existing.Object["metadata"])
	newMeta := schema.AsMap(update.Object["metadata"])
	if len(oldMeta) > 0 || len(newMeta) > 0 {
		mergedMeta := schema.EnsureMap(merged, "metadata")
		for k, v := range newMeta {
			if k == "labels" || k == "annotations" {
				if mv := schema.AsMap(v); len(mv) > 0 {
					mergedSub := schema.EnsureMap(mergedMeta, k)
					for sk, sv := range mv {
						mergedSub[sk] = schema.DeepCopy(sv)
					}
				}
			} else if v != nil {
				mergedMeta[k] = schema.DeepCopy(v)
			}
		}
	}

	oldSpec := schema.AsMap(existing.Object["spec"])
	newSpec := schema.AsMap(update.Object["spec"])
	if len(oldSpec) > 0 || len(newSpec) > 0 {
		mergedSpec := schema.EnsureMap(merged, "spec")
		for k, v := range newSpec {
			if v != nil {
				mergedSpec[k] = schema.DeepCopy(v)
			}
		}
	}

	oldStatus := schema.AsMap(existing.Object["status"])
	newStatus := schema.AsMap(update.Object["status"])
	if len(oldStatus) > 0 || len(newStatus) > 0 {
		mergedStatus := schema.EnsureMap(merged, "status")
		for k, v := range newStatus {
			if k == "capacity" || k == "allocatable" {
				if stv := schema.AsMap(v); len(stv) > 0 {
					mergedStatus[k] = schema.DeepCopyMap(stv)
				}
			} else if v != nil {
				mergedStatus[k] = schema.DeepCopy(v)
			}
		}
	}

	return &unstructured.Unstructured{Object: merged}
}

func applyInfraMapEvent[K comparable, V any](
	targetMap map[K]V,
	key K,
	hasKey bool,
	evType string,
	inInitialWindow bool,
	decode func() V,
	onSet func(),
	onDelete func(),
) {
	if !hasKey {
		return
	}
	if inInitialWindow {
		if evType == "Deleted" {
			delete(targetMap, key)
			if onDelete != nil {
				onDelete()
			}
		} else if evType == "New" || evType == "Update" || evType == "" {
			targetMap[key] = decode()
			if onSet != nil {
				onSet()
			}
		}
	} else if evType == "New" || evType == "Update" || evType == "" {
		if _, exists := targetMap[key]; !exists {
			targetMap[key] = decode()
			if onSet != nil {
				onSet()
			}
		}
	}
}

type parsedInfra struct {
	nodesByName        map[string]*corev1.Node
	rawNodes           map[*corev1.Node]*unstructured.Unstructured
	nodeOrder          []string
	postT0NodeEvents   []PostT0NodeEvent
	topologiesByName   map[string]*kueuev1beta2.Topology
	rawTopologies      map[string]*unstructured.Unstructured
	flavorsByName      map[string]*kueuev1beta2.ResourceFlavor
	wpcByName          map[string]*kueuev1beta2.WorkloadPriorityClass
	k8sPCByName        map[string]*schedulingv1.PriorityClass
	cohortsByName      map[string]*kueuev1beta2.Cohort
	rawCohorts         map[string]cohortRawMeta
	cqsByName          map[string]*kueuev1beta2.ClusterQueue
	rawCQs             map[string]cqRawMeta
	lqsByKey           map[schema.NamespaceNameKey]*kueuev1beta2.LocalQueue
	namespacesByName   map[string]*corev1.Namespace
	kueueConfiguration *unstructured.Unstructured
	podNewEvents       map[schema.NamespaceNameKey]schema.ScrapedPodEvent
	podDeleteEpochs    map[schema.NamespaceNameKey]float64
	podIncarnations    []schema.ScrapedPodEntry
}

type podIncMut struct {
	ns        string
	name      string
	evEp      float64
	payload   *schema.ScrapedPodPayload
	deleteEp  *float64
	schedTime *float64
}

func parseInfraEvents(
	events []schema.InfraEvent,
	t0Epoch *float64,
	initialWindowSec float64,
) *parsedInfra {
	out := &parsedInfra{
		nodesByName:      make(map[string]*corev1.Node),
		rawNodes:         make(map[*corev1.Node]*unstructured.Unstructured),
		topologiesByName: make(map[string]*kueuev1beta2.Topology),
		rawTopologies:    make(map[string]*unstructured.Unstructured),
		flavorsByName:    make(map[string]*kueuev1beta2.ResourceFlavor),
		wpcByName:        make(map[string]*kueuev1beta2.WorkloadPriorityClass),
		k8sPCByName:      make(map[string]*schedulingv1.PriorityClass),
		cohortsByName:    make(map[string]*kueuev1beta2.Cohort),
		rawCohorts:       make(map[string]cohortRawMeta),
		cqsByName:        make(map[string]*kueuev1beta2.ClusterQueue),
		rawCQs:           make(map[string]cqRawMeta),
		lqsByKey:         make(map[schema.NamespaceNameKey]*kueuev1beta2.LocalQueue),
		namespacesByName: make(map[string]*corev1.Namespace),
		podNewEvents:     make(map[schema.NamespaceNameKey]schema.ScrapedPodEvent),
		podDeleteEpochs:  make(map[schema.NamespaceNameKey]float64),
	}

	var podIncsMut []*podIncMut
	activePodIncByKey := make(map[schema.NamespaceNameKey]*podIncMut)

	for _, ev := range events {
		ep := parseEpoch(ev.Timestamp)
		inInitialWindow := t0Epoch == nil || ep == nil || *ep <= (*t0Epoch+initialWindowSec+1e-6)
		evType := ev.EventType
		pl := ev.Payload
		if pl == nil || pl.Object == nil {
			continue
		}

		kind := firstNonEmpty(pl.GetKind(), nestedString(pl, "objectKind"))
		name := firstNonEmpty(pl.GetName(), nestedString(pl, "name"))

		switch kind {
		case "Node":
			if name == "" {
				continue
			}
			if !inInitialWindow {
				et := stringOr(evType, "Update")
				out.postT0NodeEvents = append(out.postT0NodeEvents, PostT0NodeEvent{
					EventType: et,
					Name:      name,
					Epoch:     ep,
				})
				continue
			}
			if evType == "Deleted" {
				if old, exists := out.nodesByName[name]; exists {
					delete(out.nodesByName, name)
					delete(out.rawNodes, old)
					if idx := slices.Index(out.nodeOrder, name); idx >= 0 {
						out.nodeOrder = slices.Delete(out.nodeOrder, idx, idx+1)
					}
				}
			} else if evType == "Update" {
				if existing, exists := out.nodesByName[name]; exists {
					mergedRaw := mergeNodeUpdate(out.rawNodes[existing], pl)
					delete(out.rawNodes, existing)
					node := decodeNode(mergedRaw)
					out.nodesByName[name] = node
					out.rawNodes[node] = mergedRaw
				} else {
					node := decodeNode(pl)
					out.nodesByName[name] = node
					out.rawNodes[node] = pl
					out.nodeOrder = append(out.nodeOrder, name)
				}
			} else if evType == "New" || evType == "" {
				if old, exists := out.nodesByName[name]; exists {
					delete(out.rawNodes, old)
				} else {
					out.nodeOrder = append(out.nodeOrder, name)
				}
				node := decodeNode(pl)
				out.nodesByName[name] = node
				out.rawNodes[node] = pl
			}
		case "Topology":
			applyInfraMapEvent(out.topologiesByName, name, name != "", evType, inInitialWindow,
				func() *kueuev1beta2.Topology { return decodeTypedOrEmpty[kueuev1beta2.Topology](pl) },
				func() { out.rawTopologies[name] = pl },
				func() { delete(out.rawTopologies, name) },
			)
		case "ResourceFlavor":
			applyInfraMapEvent(out.flavorsByName, name, name != "", evType, inInitialWindow,
				func() *kueuev1beta2.ResourceFlavor { return decodeTypedOrEmpty[kueuev1beta2.ResourceFlavor](pl) },
				nil, nil,
			)
		case "WorkloadPriorityClass":
			applyInfraMapEvent(out.wpcByName, name, name != "", evType, inInitialWindow,
				func() *kueuev1beta2.WorkloadPriorityClass {
					return decodeTypedOrEmpty[kueuev1beta2.WorkloadPriorityClass](pl)
				},
				nil, nil,
			)
		case "PriorityClass":
			applyInfraMapEvent(out.k8sPCByName, name, name != "", evType, inInitialWindow,
				func() *schedulingv1.PriorityClass { return decodeTypedOrEmpty[schedulingv1.PriorityClass](pl) },
				nil, nil,
			)
		case "Cohort":
			var meta cohortRawMeta
			applyInfraMapEvent(out.cohortsByName, name, name != "", evType, inInitialWindow,
				func() *kueuev1beta2.Cohort {
					var ch *kueuev1beta2.Cohort
					ch, meta = decodeCohort(pl)
					return ch
				},
				func() { out.rawCohorts[name] = meta },
				func() { delete(out.rawCohorts, name) },
			)
		case "ClusterQueue":
			var meta cqRawMeta
			applyInfraMapEvent(out.cqsByName, name, name != "", evType, inInitialWindow,
				func() *kueuev1beta2.ClusterQueue {
					var cq *kueuev1beta2.ClusterQueue
					cq, meta = decodeClusterQueue(pl)
					return cq
				},
				func() { out.rawCQs[name] = meta },
				func() { delete(out.rawCQs, name) },
			)
		case "Namespace":
			applyInfraMapEvent(out.namespacesByName, name, name != "", evType, inInitialWindow,
				func() *corev1.Namespace { return decodeNamespace(pl) },
				nil, nil,
			)
		case "LocalQueue":
			ns := firstNonEmpty(pl.GetNamespace(), nestedString(pl, "namespace"), "default")
			applyInfraMapEvent(out.lqsByKey, schema.NamespaceNameKey{Namespace: ns, Name: name}, name != "", evType, inInitialWindow,
				func() *kueuev1beta2.LocalQueue { return decodeTypedOrEmpty[kueuev1beta2.LocalQueue](pl) },
				nil, nil,
			)
		case "Configuration":
			if inInitialWindow {
				if evType == "Deleted" {
					out.kueueConfiguration = nil
				} else if evType == "New" || evType == "Update" || evType == "" {
					out.kueueConfiguration = pl
				}
			} else if (evType == "New" || evType == "Update" || evType == "") && out.kueueConfiguration == nil {
				out.kueueConfiguration = pl
			}
		case "Pod":
			pod, ok := ev.ScrapedPod()
			if !ok {
				pod, _ = schema.FromUnstructured[schema.ScrapedPodPayload](pl)
			}
			if pod == nil {
				continue
			}
			metaName, metaNS := "", ""
			if pod.Metadata != nil {
				metaName = pod.Metadata.Name
				metaNS = pod.Metadata.Namespace
			}
			podName := firstNonEmpty(metaName, name, pod.Name)
			if podName == "" {
				continue
			}
			ns := firstNonEmpty(metaNS, pl.GetNamespace(), pod.Namespace, "default")
			pKey := schema.NamespaceNameKey{Namespace: ns, Name: podName}
			if evType == "New" {
				schedTS := parseEpoch(pod.SchedulingTime)
				evEpVal := 0.0
				if ep != nil {
					evEpVal = *ep
				}
				if _, exists := out.podNewEvents[pKey]; !exists {
					out.podNewEvents[pKey] = schema.ScrapedPodEvent{Epoch: evEpVal, Payload: pod}
				}
				curInc := activePodIncByKey[pKey]
				if curInc != nil && curInc.schedTime != nil && schedTS != nil && *schedTS > *curInc.schedTime+0.5 {
					v := evEpVal
					curInc.deleteEp = &v
					curInc = nil
				}
				if curInc == nil {
					newInc := &podIncMut{
						ns:        ns,
						name:      podName,
						evEp:      evEpVal,
						payload:   pod,
						schedTime: schedTS,
					}
					podIncsMut = append(podIncsMut, newInc)
					activePodIncByKey[pKey] = newInc
				}
			} else if evType == "Deleted" {
				delEp := parseEpoch(pod.DeletionTime)
				if delEp == nil || *delEp == 0 {
					delEp = ep
				}
				if delEp != nil {
					if _, exists := out.podDeleteEpochs[pKey]; !exists {
						out.podDeleteEpochs[pKey] = *delEp
					}
					if curInc, ok := activePodIncByKey[pKey]; ok {
						delete(activePodIncByKey, pKey)
						v := *delEp
						curInc.deleteEp = &v
					}
				}
			}
		}
	}

	out.podIncarnations = make([]schema.ScrapedPodEntry, 0, len(podIncsMut))
	for _, inc := range podIncsMut {
		out.podIncarnations = append(out.podIncarnations, schema.ScrapedPodEntry{
			Namespace:   inc.ns,
			PodName:     inc.name,
			EvEpoch:     inc.evEp,
			Payload:     inc.payload,
			DeleteEpoch: inc.deleteEp,
		})
	}
	return out
}
