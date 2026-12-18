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

package schema

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

func isNilInterface(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

// IsNilRuntimeObject reports whether obj is nil or holds a typed nil value.
func IsNilRuntimeObject(obj runtime.Object) bool {
	return isNilInterface(obj)
}

// MapToTyped decodes an unstructured map into *T using runtime.DefaultUnstructuredConverter
// with an encoding/json round-trip fallback (handling int64, float64, resource.Quantity,
// and json.Number values). Returns (nil, nil) when m is nil.
func MapToTyped[T any](m map[string]any) (*T, error) {
	if m == nil {
		return nil, nil
	}
	var out T
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(m, &out); err == nil {
		return &out, nil
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	var fallback T
	if err := json.Unmarshal(raw, &fallback); err != nil {
		return nil, err
	}
	return &fallback, nil
}

// FromUnstructured decodes u into *T using MapToTyped. Returns (nil, nil) when u or u.Object is nil.
func FromUnstructured[T any](u *unstructured.Unstructured) (*T, error) {
	if u == nil || u.Object == nil {
		return nil, nil
	}
	return MapToTyped[T](u.Object)
}

// CloneUnstructured returns a nil-safe deep copy of u using DeepCopyMap.
// Unlike unstructured.Unstructured.DeepCopy (which delegates to runtime.DeepCopyJSON
// and panics on non-JSON Go types such as int or map[string]string), CloneUnstructured
// safely clones every value produced by decodeNormalizedJSON, ParseYAMLUnstructured,
// and in-memory map builders.
func CloneUnstructured(u *unstructured.Unstructured) *unstructured.Unstructured {
	if u == nil {
		return nil
	}
	return &unstructured.Unstructured{Object: DeepCopyMap(u.Object)}
}

// ToUnstructured converts a Kubernetes runtime.Object into *unstructured.Unstructured.
// Returns (nil, nil) when obj is nil (including typed nil pointers).
// When obj is already an *unstructured.Unstructured, returns a deep copy without mutating obj.
// For typed objects, uses runtime.DefaultUnstructuredConverter.ToUnstructured with a JSON
// fallback and preserves apiVersion/kind from obj's GroupVersionKind when absent.
func ToUnstructured(obj runtime.Object) (*unstructured.Unstructured, error) {
	if IsNilRuntimeObject(obj) {
		return nil, nil
	}
	if u, ok := obj.(*unstructured.Unstructured); ok {
		return CloneUnstructured(u), nil
	}
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		raw, mErr := json.Marshal(obj)
		if mErr != nil {
			return nil, fmt.Errorf("convert %T to unstructured: %w", obj, mErr)
		}
		decoded, dErr := decodeNormalizedJSON(raw)
		if dErr != nil {
			return nil, fmt.Errorf("convert %T to unstructured: %w", obj, dErr)
		}
		dm, ok := decoded.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("convert %T to unstructured: expected JSON object, got %T", obj, decoded)
		}
		m = dm
	} else if m == nil {
		m = map[string]any{}
	}
	if gvk := obj.GetObjectKind().GroupVersionKind(); !gvk.Empty() {
		if gv := gvk.GroupVersion().String(); gv != "" && AsString(m["apiVersion"]) == "" {
			m["apiVersion"] = gv
		}
		if gvk.Kind != "" && AsString(m["kind"]) == "" {
			m["kind"] = gvk.Kind
		}
	}
	return &unstructured.Unstructured{Object: m}, nil
}

func valueStructFieldHasOmitEmpty(obj any, fieldName string) bool {
	t := reflect.TypeOf(obj)
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == nil || t.Kind() != reflect.Struct {
		return false
	}
	f, ok := t.FieldByName(fieldName)
	if !ok || f.Type.Kind() != reflect.Struct {
		return false
	}
	_, opts, hasOpts := strings.Cut(f.Tag.Get("json"), ",")
	if !hasOpts {
		return false
	}
	return slices.ContainsFunc(strings.Split(opts, ","), func(opt string) bool {
		return opt == "omitempty" || opt == "omitzero"
	})
}

// ObjectToUnstructuredForSSA converts obj into *unstructured.Unstructured suitable for
// Server-Side Apply.
//
// When obj is already an *unstructured.Unstructured, a deep copy is returned intact so
// caller-supplied fields (including explicit metadata.creationTimestamp or status) are preserved.
// For typed Go structs, removes metadata.creationTimestamp and spec.template.metadata.creationTimestamp
// when nil or "", removes top-level status when !keepStatus, strips zero-valued status.daemonEndpoints
// and empty-string status.nodeInfo entries (dropping status.nodeInfo if empty) on *corev1.Node when
// keepStatus is true, strips empty spec.strategy on *appsv1.Deployment, and removes an empty top-level
// spec map only when the Go struct's Spec field is a non-pointer struct tagged omitempty/omitzero
// (e.g. corev1.Namespace.Spec or corev1.Node.Spec). Nested empty maps such as
// ClusterQueue.spec.namespaceSelector: {} are never stripped.
func ObjectToUnstructuredForSSA(obj runtime.Object, keepStatus bool) (*unstructured.Unstructured, error) {
	if IsNilRuntimeObject(obj) {
		return nil, nil
	}
	if _, isUnstructured := obj.(*unstructured.Unstructured); isUnstructured {
		return ToUnstructured(obj)
	}
	u, err := ToUnstructured(obj)
	if err != nil || u == nil || u.Object == nil {
		return u, err
	}
	if metaMap, ok := u.Object["metadata"].(map[string]any); ok {
		if ct, exists := metaMap["creationTimestamp"]; exists && (ct == nil || ct == "") {
			delete(metaMap, "creationTimestamp")
		}
	}
	if ct, found, _ := unstructured.NestedFieldNoCopy(u.Object, "spec", "template", "metadata", "creationTimestamp"); found && (ct == nil || ct == "") {
		unstructured.RemoveNestedField(u.Object, "spec", "template", "metadata", "creationTimestamp")
	}
	if !keepStatus {
		delete(u.Object, "status")
	} else if node, ok := obj.(*corev1.Node); ok {
		if node.Status.DaemonEndpoints == (corev1.NodeDaemonEndpoints{}) {
			unstructured.RemoveNestedField(u.Object, "status", "daemonEndpoints")
		}
		if rawInfo, found, _ := unstructured.NestedFieldNoCopy(u.Object, "status", "nodeInfo"); found {
			if info, ok := rawInfo.(map[string]any); ok {
				for k, v := range info {
					if s, ok := v.(string); ok && s == "" {
						delete(info, k)
					}
				}
				if len(info) == 0 {
					unstructured.RemoveNestedField(u.Object, "status", "nodeInfo")
				}
			}
		}
	}
	if _, ok := obj.(*appsv1.Deployment); ok {
		if strat, found, _ := unstructured.NestedFieldNoCopy(u.Object, "spec", "strategy"); found {
			if sm, ok := strat.(map[string]any); ok && len(sm) == 0 {
				unstructured.RemoveNestedField(u.Object, "spec", "strategy")
			}
		}
	}
	if specMap, ok := u.Object["spec"].(map[string]any); ok && len(specMap) == 0 && valueStructFieldHasOmitEmpty(obj, "Spec") {
		delete(u.Object, "spec")
	}
	return u, nil
}

// FindLastMetaCondition returns a pointer to the last condition in conds matching condType,
// or nil when condType is empty or no matching condition exists.
func FindLastMetaCondition(conds []metav1.Condition, condType string) *metav1.Condition {
	if condType == "" {
		return nil
	}
	for i := len(conds) - 1; i >= 0; i-- {
		if conds[i].Type == condType {
			return &conds[i]
		}
	}
	return nil
}

// HasMetaConditionStatus reports whether the last condition in conds matching condType
// has status want. Matches HasConditionTrue's last-wins semantics for duplicate types.
func HasMetaConditionStatus(conds []metav1.Condition, condType string, want metav1.ConditionStatus) bool {
	c := FindLastMetaCondition(conds, condType)
	return c != nil && c.Status == want
}

// HasMetaConditionTrue reports whether the last condition in conds matching condType has status True.
func HasMetaConditionTrue(conds []metav1.Condition, condType string) bool {
	return HasMetaConditionStatus(conds, condType, metav1.ConditionTrue)
}

// SummarizeMetaCondition returns a concise diagnostic string for the last condition matching
// condType ("status=..., reason=...[, message=...]" when present, or
// "<condType> condition not yet reported" when absent). Callers representing a nil parent
// object should check for nil and emit "missing" before calling SummarizeMetaCondition.
func SummarizeMetaCondition(conds []metav1.Condition, condType string) string {
	c := FindLastMetaCondition(conds, condType)
	if c == nil {
		return condType + " condition not yet reported"
	}
	detail := fmt.Sprintf("status=%s, reason=%s", c.Status, c.Reason)
	if c.Message != "" {
		detail += ", message=" + c.Message
	}
	return detail
}

// HasNodeConditionStatus reports whether the last node condition in conds matching condType
// has status want.
func HasNodeConditionStatus(conds []corev1.NodeCondition, condType corev1.NodeConditionType, want corev1.ConditionStatus) bool {
	if condType == "" {
		return false
	}
	for i := len(conds) - 1; i >= 0; i-- {
		if conds[i].Type == condType {
			return conds[i].Status == want
		}
	}
	return false
}

// HasPodConditionTrue reports whether the last pod condition in conds matching condType
// has status True.
func HasPodConditionTrue(conds []corev1.PodCondition, condType corev1.PodConditionType) bool {
	if condType == "" {
		return false
	}
	for i := len(conds) - 1; i >= 0; i-- {
		if conds[i].Type == condType {
			return conds[i].Status == corev1.ConditionTrue
		}
	}
	return false
}

// ParseResourceList converts a typed corev1.ResourceList into standard base numeric units
// via QuantityToStandardFloat (memory/ephemeral-storage -> GiB, cpu -> cores, others -> scalar),
// retaining only strictly positive entries.
func ParseResourceList(rl corev1.ResourceList) map[string]float64 {
	if len(rl) == 0 {
		return map[string]float64{}
	}
	out := make(map[string]float64, len(rl))
	for rk, qty := range rl {
		name := string(rk)
		if q := QuantityToStandardFloat(qty, name); q > 0.0 {
			out[name] = q
		}
	}
	return out
}

// ParseResourceStringMap parses a string-valued Kubernetes resource quantity map into
// standard base numeric units via ParseK8sQuantity, retaining only strictly positive entries.
func ParseResourceStringMap(reqs map[string]string) map[string]float64 {
	if len(reqs) == 0 {
		return map[string]float64{}
	}
	out := make(map[string]float64, len(reqs))
	for rk, rv := range reqs {
		if q := ParseK8sQuantity(rv, rk); q > 0.0 {
			out[rk] = q
		}
	}
	return out
}

// ParseYAMLUnstructured decodes a single- or multi-document YAML stream into normalized,
// deep-copy-safe *unstructured.Unstructured objects. Empty, null, or comment-only documents
// are skipped, and non-mapping documents return an error.
func ParseYAMLUnstructured(yamlText string) ([]*unstructured.Unstructured, error) {
	docs, err := decodeYAMLDocuments(yamlText)
	if err != nil {
		return nil, err
	}
	if len(docs) == 0 {
		return nil, nil
	}
	out := make([]*unstructured.Unstructured, len(docs))
	for i, doc := range docs {
		out[i] = &unstructured.Unstructured{Object: doc}
	}
	return out, nil
}
