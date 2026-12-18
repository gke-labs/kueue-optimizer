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
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

type stubLegacyMeta struct {
	Name              string  `json:"name,omitempty"`
	CreationTimestamp *string `json:"creationTimestamp"`
}

type stubLegacyObject struct {
	metav1.TypeMeta `json:",inline"`
	Metadata        stubLegacyMeta `json:"metadata"`
	Status          map[string]any `json:"status,omitempty"`
}

func (s *stubLegacyObject) DeepCopyObject() runtime.Object {
	if s == nil {
		return nil
	}
	cp := *s
	if s.Metadata.CreationTimestamp != nil {
		v := *s.Metadata.CreationTimestamp
		cp.Metadata.CreationTimestamp = &v
	}
	cp.Status = DeepCopyMap(s.Status)
	return &cp
}

func TestFormatScalarAndNumericParsers(t *testing.T) {
	scalarCases := []struct {
		in   any
		want string
	}{
		{nil, ""},
		{"", ""},
		{"hello", "hello"},
		{int(-7), "-7"},
		{int8(-8), "-8"},
		{int16(-16), "-16"},
		{int32(32), "32"},
		{int64(9007199254740993), "9007199254740993"},
		{uint(5), "5"},
		{uint8(8), "8"},
		{uint16(16), "16"},
		{uint32(32), "32"},
		{uint64(math.MaxUint64), "18446744073709551615"},
		{float32(3.0), "3"},
		{float32(1.1), "1.1"},
		{float64(42.0), "42"},
		{math.Copysign(0, -1), "0"},
		{float64(2.5), "2.5"},
		{float64(1e14), "100000000000000"},
		{float64(1e15), "1000000000000000"},
		{float64(1e20), "100000000000000000000"},
		{math.NaN(), "NaN"},
		{math.Inf(1), "+Inf"},
		{math.Inf(-1), "-Inf"},
		{true, "true"},
		{false, "false"},
		{json.Number("12345678901234567890"), "12345678901234567890"},
		{json.Number("3.50"), "3.50"},
		{[]int{1, 2}, "[1 2]"},
	}
	for _, tc := range scalarCases {
		if got := FormatScalar(tc.in); got != tc.want {
			t.Errorf("FormatScalar(%T(%v)) = %q, want %q", tc.in, tc.in, got, tc.want)
		}
	}

	// ParseInt / ParseIntOr
	parseIntValid := []struct {
		in   any
		want int
	}{
		{7, 7},
		{int64(-12), -12},
		{float64(2.9), 2},
		{json.Number("18"), 18},
		{"42", 42},
		{"  -99\t", -99},
	}
	for _, tc := range parseIntValid {
		if got, ok := ParseInt(tc.in); !ok || got != tc.want {
			t.Errorf("ParseInt(%T(%v)) = (%d, %v), want (%d, true)", tc.in, tc.in, got, ok, tc.want)
		}
		if got := ParseIntOr(tc.in, 777); got != tc.want {
			t.Errorf("ParseIntOr(%T(%v), 777) = %d, want %d", tc.in, tc.in, got, tc.want)
		}
	}
	for _, bad := range []any{nil, true, false, "", " ", "2.9", "abc", math.NaN(), math.Inf(1), uint64(math.MaxUint64), float64(1e30)} {
		if _, ok := ParseInt(bad); ok {
			t.Errorf("ParseInt(%T(%v)) expected false", bad, bad)
		}
		if got := ParseIntOr(bad, 777); got != 777 {
			t.Errorf("ParseIntOr(%T(%v), 777) = %d, want 777", bad, bad, got)
		}
	}

	// AsIntExact
	exactValid := []struct {
		in   any
		want int
	}{
		{int(4), 4},
		{int8(-1), -1},
		{int16(10), 10},
		{int32(32), 32},
		{int64(64), 64},
		{uint(3), 3},
		{uint8(8), 8},
		{uint16(16), 16},
		{uint32(32), 32},
		{uint64(math.MaxInt), math.MaxInt},
		{float32(5.0), 5},
		{float64(9.0), 9},
		{math.Copysign(0, -1), 0},
		{float64(math.MinInt), math.MinInt},
		{json.Number("9223372036854775807"), math.MaxInt},
		{json.Number("-9223372036854775808"), math.MinInt},
		{json.Number("12.0"), 12},
		{json.Number("1e3"), 1000},
	}
	for _, tc := range exactValid {
		if got, ok := AsIntExact(tc.in); !ok || got != tc.want {
			t.Errorf("AsIntExact(%T(%v)) = (%d, %v), want (%d, true)", tc.in, tc.in, got, ok, tc.want)
		}
	}
	exactInvalid := []any{
		nil, true, false, "42", " 42 ",
		float32(2.5), float32(math.NaN()), float32(math.Inf(1)), float32(1e20),
		float64(2.5), float64(-0.1), math.NaN(), math.Inf(1), math.Inf(-1),
		float64(math.MaxInt64), float64(1e30),
		uint64(math.MaxInt64) + 1,
		json.Number("12.5"), json.Number("9223372036854775808"), json.Number("-9223372036854775809"),
		json.Number("1e30"), json.Number("NaN"), json.Number("bad"),
	}
	for _, bad := range exactInvalid {
		if got, ok := AsIntExact(bad); ok {
			t.Errorf("AsIntExact(%T(%v)) = (%d, true), want false", bad, bad, got)
		}
	}

	// ParseFloat64
	floatValid := []struct {
		in   any
		want float64
	}{
		{int(3), 3.0},
		{float64(1.25), 1.25},
		{json.Number("4.5"), 4.5},
		{"3.75", 3.75},
		{"  -2.5 ", -2.5},
	}
	for _, tc := range floatValid {
		if got, ok := ParseFloat64(tc.in); !ok || got != tc.want {
			t.Errorf("ParseFloat64(%T(%v)) = (%v, %v), want (%v, true)", tc.in, tc.in, got, ok, tc.want)
		}
	}
	for _, bad := range []any{nil, true, false, "", " ", "NaN", "Inf", "-Inf", "abc", math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, ok := ParseFloat64(bad); ok {
			t.Errorf("ParseFloat64(%T(%v)) expected false", bad, bad)
		}
	}
}

func TestUnstructuredConversionsAndSSA(t *testing.T) {
	if got, err := MapToTyped[corev1.Node](nil); err != nil || got != nil {
		t.Fatalf("MapToTyped(nil) = (%v, %v), want (nil, nil)", got, err)
	}
	if got, err := FromUnstructured[corev1.Node](nil); err != nil || got != nil {
		t.Fatalf("FromUnstructured(nil) = (%v, %v), want (nil, nil)", got, err)
	}
	if got, err := FromUnstructured[corev1.Node](&unstructured.Unstructured{}); err != nil || got != nil {
		t.Fatalf("FromUnstructured(empty) = (%v, %v), want (nil, nil)", got, err)
	}
	var nilNode *corev1.Node
	var nilUnstructured *unstructured.Unstructured
	if !IsNilRuntimeObject(nil) || !IsNilRuntimeObject(nilNode) || !IsNilRuntimeObject(nilUnstructured) {
		t.Fatalf("IsNilRuntimeObject expected true for untyped and typed nil objects")
	}
	if IsNilRuntimeObject(&corev1.Node{}) {
		t.Fatalf("IsNilRuntimeObject expected false for non-nil Node")
	}
	if got, err := ToUnstructured(nil); err != nil || got != nil {
		t.Fatalf("ToUnstructured(nil) = (%v, %v), want (nil, nil)", got, err)
	}
	if got, err := ToUnstructured(nilNode); err != nil || got != nil {
		t.Fatalf("ToUnstructured(typed nil) = (%v, %v), want (nil, nil)", got, err)
	}
	if got, err := ObjectToUnstructuredForSSA(nilNode, false); err != nil || got != nil {
		t.Fatalf("ObjectToUnstructuredForSSA(typed nil) = (%v, %v), want (nil, nil)", got, err)
	}

	// MapToTyped handles int64, float64, Quantity, and json.Number (via JSON fallback when needed).
	rawNode := map[string]any{
		"apiVersion": "v1",
		"kind":       "Node",
		"metadata":   map[string]any{"name": "n1"},
		"status": map[string]any{
			"capacity": map[string]any{
				"cpu":    json.Number("8"),
				"memory": "32Gi",
				"pods":   int64(110),
			},
		},
	}
	node, err := MapToTyped[corev1.Node](rawNode)
	if err != nil {
		t.Fatalf("MapToTyped(Node): %v", err)
	}
	if node.Name != "n1" || node.Status.Capacity.Cpu().Value() != 8 || node.Status.Capacity.Pods().Value() != 110 {
		t.Fatalf("MapToTyped(Node) mismatch: %+v", node)
	}

	rawDep := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": "d1"},
		"spec":       map[string]any{"replicas": float64(3)},
	}
	dep, err := FromUnstructured[appsv1.Deployment](&unstructured.Unstructured{Object: rawDep})
	if err != nil || dep == nil || dep.Spec.Replicas == nil || *dep.Spec.Replicas != 3 {
		t.Fatalf("FromUnstructured(Deployment) = (%+v, %v)", dep, err)
	}

	if _, err := MapToTyped[appsv1.Deployment](map[string]any{"spec": map[string]any{"replicas": "not-a-number"}}); err == nil {
		t.Errorf("MapToTyped expected error for invalid replicas")
	}

	// ToUnstructured deep-copies *unstructured.Unstructured without aliasing.
	origU := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": "cm1", "creationTimestamp": nil},
		"status":     map[string]any{"phase": "KeepMe"},
	}}
	copiedU, err := ToUnstructured(origU)
	if err != nil {
		t.Fatalf("ToUnstructured(unstructured): %v", err)
	}
	copiedU.SetName("mutated")
	if origU.GetName() != "cm1" {
		t.Fatalf("ToUnstructured mutated original unstructured object")
	}

	// ObjectToUnstructuredForSSA leaves *unstructured.Unstructured intact.
	ssaU, err := ObjectToUnstructuredForSSA(origU, false)
	if err != nil {
		t.Fatalf("ObjectToUnstructuredForSSA(unstructured): %v", err)
	}
	if _, hasCT := AsMap(ssaU.Object["metadata"])["creationTimestamp"]; !hasCT {
		t.Errorf("expected *unstructured.Unstructured metadata.creationTimestamp to stay intact")
	}
	if _, hasStatus := ssaU.Object["status"]; !hasStatus {
		t.Errorf("expected *unstructured.Unstructured status to stay intact")
	}

	// Typed Node: zero creationTimestamp, status, and empty spec stripped when !keepStatus.
	typedNode := &corev1.Node{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
		ObjectMeta: metav1.ObjectMeta{Name: "kwok-node-0"},
	}
	ssaNode, err := ObjectToUnstructuredForSSA(typedNode, false)
	if err != nil {
		t.Fatalf("ObjectToUnstructuredForSSA(Node): %v", err)
	}
	if ssaNode.GetAPIVersion() != "v1" || ssaNode.GetKind() != "Node" || ssaNode.GetName() != "kwok-node-0" {
		t.Fatalf("ssaNode identity mismatch: %+v", ssaNode.Object)
	}
	if _, hasCT := AsMap(ssaNode.Object["metadata"])["creationTimestamp"]; hasCT {
		t.Errorf("expected zero creationTimestamp stripped from typed Node: %+v", ssaNode.Object)
	}
	if _, hasStatus := ssaNode.Object["status"]; hasStatus {
		t.Errorf("expected status stripped from typed Node when keepStatus=false: %+v", ssaNode.Object)
	}
	if _, hasSpec := ssaNode.Object["spec"]; hasSpec {
		t.Errorf("expected empty spec stripped from typed Node: %+v", ssaNode.Object)
	}
	_ = ssaNode.DeepCopy()

	// Typed Node with status and keepStatus=true retains status and explicit creationTimestamp.
	ts := metav1.NewTime(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC))
	typedNodeStatus := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "kwok-node-1", CreationTimestamp: ts},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
		},
	}
	typedNodeStatus.SetGroupVersionKind(k8sschema.GroupVersionKind{Version: "v1", Kind: "Node"})
	ssaNodeKeep, err := ObjectToUnstructuredForSSA(typedNodeStatus, true)
	if err != nil {
		t.Fatalf("ObjectToUnstructuredForSSA(Node, keepStatus=true): %v", err)
	}
	if _, hasStatus := ssaNodeKeep.Object["status"]; !hasStatus {
		t.Errorf("expected status retained when keepStatus=true")
	}
	if ct := AsString(AsMap(ssaNodeKeep.Object["metadata"])["creationTimestamp"]); ct == "" {
		t.Errorf("expected explicit creationTimestamp retained")
	}

	// Typed stub object emitting explicit null and empty-string creationTimestamp.
	for _, ctVal := range []*string{nil, new("")} {
		stub := &stubLegacyObject{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Custom"},
			Metadata: stubLegacyMeta{Name: "x", CreationTimestamp: ctVal},
			Status:   map[string]any{"ok": true},
		}
		got, err := ObjectToUnstructuredForSSA(stub, false)
		if err != nil {
			t.Fatalf("ObjectToUnstructuredForSSA(stub): %v", err)
		}
		if _, hasCT := AsMap(got.Object["metadata"])["creationTimestamp"]; hasCT {
			t.Errorf("expected nil/empty creationTimestamp stripped, got %+v", got.Object)
		}
		if _, hasStatus := got.Object["status"]; hasStatus {
			t.Errorf("expected status stripped when keepStatus=false")
		}
	}

	// Typed Namespace omits empty spec and status; non-empty spec is preserved.
	nsEmpty := &corev1.Namespace{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
		ObjectMeta: metav1.ObjectMeta{Name: "team-a"},
	}
	ssaNS, err := ObjectToUnstructuredForSSA(nsEmpty, false)
	if err != nil {
		t.Fatalf("ObjectToUnstructuredForSSA(Namespace): %v", err)
	}
	if _, hasSpec := ssaNS.Object["spec"]; hasSpec {
		t.Errorf("expected empty Namespace.spec stripped, got %+v", ssaNS.Object)
	}
	nsWithFin := &corev1.Namespace{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
		ObjectMeta: metav1.ObjectMeta{Name: "team-b"},
		Spec:       corev1.NamespaceSpec{Finalizers: []corev1.FinalizerName{"kubernetes"}},
	}
	ssaNSFin, err := ObjectToUnstructuredForSSA(nsWithFin, false)
	if err != nil {
		t.Fatalf("ObjectToUnstructuredForSSA(Namespace with finalizer): %v", err)
	}
	if _, hasSpec := ssaNSFin.Object["spec"]; !hasSpec {
		t.Errorf("expected non-empty Namespace.spec preserved, got %+v", ssaNSFin.Object)
	}

	// Cohort.Spec is tagged json:"spec" without omitempty, so empty spec is preserved.
	cohort := &kueuev1beta2.Cohort{
		TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "Cohort"},
		ObjectMeta: metav1.ObjectMeta{Name: "c1"},
	}
	ssaCohort, err := ObjectToUnstructuredForSSA(cohort, false)
	if err != nil {
		t.Fatalf("ObjectToUnstructuredForSSA(Cohort): %v", err)
	}
	if _, hasSpec := ssaCohort.Object["spec"]; !hasSpec {
		t.Errorf("expected Cohort.spec (no omitempty tag) preserved, got %+v", ssaCohort.Object)
	}

	// ClusterQueue with empty NamespaceSelector (&metav1.LabelSelector{}) MUST keep namespaceSelector: {}.
	cq := &kueuev1beta2.ClusterQueue{
		TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "ClusterQueue"},
		ObjectMeta: metav1.ObjectMeta{Name: "cq1"},
		Spec: kueuev1beta2.ClusterQueueSpec{
			NamespaceSelector: &metav1.LabelSelector{},
		},
	}
	ssaCQ, err := ObjectToUnstructuredForSSA(cq, false)
	if err != nil {
		t.Fatalf("ObjectToUnstructuredForSSA(ClusterQueue): %v", err)
	}
	cqSpec := AsMap(ssaCQ.Object["spec"])
	nsSel, hasSel := cqSpec["namespaceSelector"]
	if !hasSel {
		t.Fatalf("expected ClusterQueue.spec.namespaceSelector to be preserved, got %+v", ssaCQ.Object)
	}
	if selMap, ok := nsSel.(map[string]any); !ok || len(selMap) != 0 {
		t.Errorf("expected ClusterQueue.spec.namespaceSelector == {}, got %#v", nsSel)
	}

	// ClusterQueue with nil NamespaceSelector omits namespaceSelector.
	cqNil := &kueuev1beta2.ClusterQueue{
		TypeMeta:   metav1.TypeMeta{APIVersion: "kueue.x-k8s.io/v1beta2", Kind: "ClusterQueue"},
		ObjectMeta: metav1.ObjectMeta{Name: "cq-nil"},
	}
	ssaCQNil, err := ObjectToUnstructuredForSSA(cqNil, false)
	if err != nil {
		t.Fatalf("ObjectToUnstructuredForSSA(ClusterQueue nil): %v", err)
	}
	if _, hasSel := AsMap(ssaCQNil.Object["spec"])["namespaceSelector"]; hasSel {
		t.Errorf("expected nil ClusterQueue.spec.namespaceSelector to be omitted, got %+v", ssaCQNil.Object)
	}
}

func TestObjectToUnstructuredForSSANodeAndDeployment(t *testing.T) {
	// Node with keepStatus=true: zero daemonEndpoints and empty nodeInfo are stripped completely.
	nodeEmptyInfo := &corev1.Node{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
		ObjectMeta: metav1.ObjectMeta{Name: "node-empty-info"},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
		},
	}
	uEmpty, err := ObjectToUnstructuredForSSA(nodeEmptyInfo, true)
	if err != nil {
		t.Fatalf("ObjectToUnstructuredForSSA(Node empty nodeInfo): %v", err)
	}
	stEmpty := AsMap(uEmpty.Object["status"])
	if _, hasDE := stEmpty["daemonEndpoints"]; hasDE {
		t.Errorf("expected zero status.daemonEndpoints stripped, got %+v", stEmpty)
	}
	if _, hasNI := stEmpty["nodeInfo"]; hasNI {
		t.Errorf("expected all-empty status.nodeInfo deleted, got %+v", stEmpty)
	}
	if AsString(AsMap(stEmpty["allocatable"])["cpu"]) != "8" {
		t.Errorf("expected status.allocatable preserved, got %+v", stEmpty)
	}

	// Node with keepStatus=true: populated nodeInfo fields and non-zero daemonEndpoints are preserved,
	// while empty string entries inside status.nodeInfo are stripped.
	nodePopulated := &corev1.Node{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
		ObjectMeta: metav1.ObjectMeta{Name: "node-pop"},
		Status: corev1.NodeStatus{
			DaemonEndpoints: corev1.NodeDaemonEndpoints{
				KubeletEndpoint: corev1.DaemonEndpoint{Port: 10250},
			},
			NodeInfo: corev1.NodeSystemInfo{
				KubeletVersion:  "v1.34.0",
				OperatingSystem: "linux",
				Architecture:    "amd64",
			},
		},
	}
	uPop, err := ObjectToUnstructuredForSSA(nodePopulated, true)
	if err != nil {
		t.Fatalf("ObjectToUnstructuredForSSA(Node populated): %v", err)
	}
	stPop := AsMap(uPop.Object["status"])
	deMap := AsMap(stPop["daemonEndpoints"])
	if port, ok := AsInt(AsMap(deMap["kubeletEndpoint"])["Port"]); !ok || port != 10250 {
		t.Errorf("expected non-zero status.daemonEndpoints.kubeletEndpoint.Port=10250 preserved, got %+v", deMap)
	}
	niMap := AsMap(stPop["nodeInfo"])
	if len(niMap) != 3 || AsString(niMap["kubeletVersion"]) != "v1.34.0" ||
		AsString(niMap["operatingSystem"]) != "linux" || AsString(niMap["architecture"]) != "amd64" {
		t.Errorf("expected only populated status.nodeInfo fields retained, got %+v", niMap)
	}

	// Deployment: empty spec.strategy and zero spec.template.metadata.creationTimestamp are stripped.
	depDefault := &appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: "dep-default", Namespace: "ns1"},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
			},
		},
	}
	uDepDefault, err := ObjectToUnstructuredForSSA(depDefault, false)
	if err != nil {
		t.Fatalf("ObjectToUnstructuredForSSA(Deployment default): %v", err)
	}
	depSpec := AsMap(uDepDefault.Object["spec"])
	if _, hasStrategy := depSpec["strategy"]; hasStrategy {
		t.Errorf("expected empty Deployment spec.strategy stripped, got %+v", depSpec)
	}
	tplMeta := AsMap(AsMap(depSpec["template"])["metadata"])
	if _, hasCT := tplMeta["creationTimestamp"]; hasCT {
		t.Errorf("expected zero spec.template.metadata.creationTimestamp stripped, got %+v", tplMeta)
	}

	// Deployment with explicit spec.strategy.type and explicit template creationTimestamp preserves both.
	ts := metav1.NewTime(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC))
	depExplicit := &appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: "dep-recreate", Namespace: "ns1"},
		Spec: appsv1.DeploymentSpec{
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{CreationTimestamp: ts, Labels: map[string]string{"app": "web"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
			},
		},
	}
	uDepExplicit, err := ObjectToUnstructuredForSSA(depExplicit, false)
	if err != nil {
		t.Fatalf("ObjectToUnstructuredForSSA(Deployment explicit): %v", err)
	}
	expSpec := AsMap(uDepExplicit.Object["spec"])
	if gotType := AsString(AsMap(expSpec["strategy"])["type"]); gotType != string(appsv1.RecreateDeploymentStrategyType) {
		t.Errorf("expected explicit spec.strategy.type=%q preserved, got %+v", appsv1.RecreateDeploymentStrategyType, expSpec["strategy"])
	}
	expTplMeta := AsMap(AsMap(expSpec["template"])["metadata"])
	if gotCT := AsString(expTplMeta["creationTimestamp"]); gotCT == "" {
		t.Errorf("expected explicit spec.template.metadata.creationTimestamp preserved, got %+v", expTplMeta)
	}
}

func TestFindLastMetaCondition(t *testing.T) {
	if got := FindLastMetaCondition(nil, "Admitted"); got != nil {
		t.Fatalf("FindLastMetaCondition(nil, Admitted) = %+v, want nil", got)
	}
	conds := []metav1.Condition{
		{Type: "Admitted", Status: metav1.ConditionFalse, Reason: "Pending"},
		{Type: "QuotaReserved", Status: metav1.ConditionTrue, Reason: "QuotaReserved"},
		{Type: "Admitted", Status: metav1.ConditionTrue, Reason: "Admitted", Message: "ready"},
	}
	got := FindLastMetaCondition(conds, "Admitted")
	if got == nil || got.Status != metav1.ConditionTrue || got.Reason != "Admitted" || got.Message != "ready" {
		t.Fatalf("FindLastMetaCondition(Admitted) = %+v, want last duplicate", got)
	}
	if got := FindLastMetaCondition(conds, "Missing"); got != nil {
		t.Errorf("FindLastMetaCondition(Missing) = %+v, want nil", got)
	}
	if got := FindLastMetaCondition(conds, ""); got != nil {
		t.Errorf("FindLastMetaCondition(empty) = %+v, want nil", got)
	}
}

func TestTypedConditionResourceAndYAMLHelpers(t *testing.T) {
	conds := []metav1.Condition{
		{Type: "Active", Status: metav1.ConditionFalse, Reason: "Init"},
		{Type: "Active", Status: metav1.ConditionTrue, Reason: "Ready", Message: "all good"},
		{Type: "Degraded", Status: metav1.ConditionFalse, Reason: "OK"},
	}
	if !HasMetaConditionTrue(conds, "Active") || HasMetaConditionStatus(conds, "Active", metav1.ConditionFalse) {
		t.Errorf("HasMetaConditionTrue/Status must apply last-wins semantics")
	}
	if HasMetaConditionTrue(conds, "") || HasMetaConditionTrue(conds, "Missing") {
		t.Errorf("HasMetaConditionTrue should return false for empty/missing type")
	}
	if got := SummarizeMetaCondition(conds, "Active"); got != "status=True, reason=Ready, message=all good" {
		t.Errorf("SummarizeMetaCondition(Active) = %q", got)
	}
	if got := SummarizeMetaCondition(conds, "Degraded"); got != "status=False, reason=OK" {
		t.Errorf("SummarizeMetaCondition(Degraded) = %q", got)
	}
	if got := SummarizeMetaCondition(conds, "Ready"); got != "Ready condition not yet reported" {
		t.Errorf("SummarizeMetaCondition(absent) = %q", got)
	}

	nodeConds := []corev1.NodeCondition{
		{Type: corev1.NodeReady, Status: corev1.ConditionFalse},
		{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
	}
	if !HasNodeConditionStatus(nodeConds, corev1.NodeReady, corev1.ConditionTrue) ||
		HasNodeConditionStatus(nodeConds, corev1.NodeReady, corev1.ConditionFalse) ||
		HasNodeConditionStatus(nodeConds, "", corev1.ConditionTrue) {
		t.Errorf("HasNodeConditionStatus mismatch")
	}

	podConds := []corev1.PodCondition{
		{Type: corev1.PodReady, Status: corev1.ConditionTrue},
		{Type: corev1.PodReady, Status: corev1.ConditionFalse},
	}
	if HasPodConditionTrue(podConds, corev1.PodReady) || HasPodConditionTrue(podConds, "") {
		t.Errorf("HasPodConditionTrue must apply last-wins semantics")
	}
	podConds = append(podConds, corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionTrue})
	if !HasPodConditionTrue(podConds, corev1.PodScheduled) {
		t.Errorf("HasPodConditionTrue(PodScheduled) expected true")
	}

	// Resource helpers
	rl := corev1.ResourceList{
		corev1.ResourceCPU:              resource.MustParse("500m"),
		corev1.ResourceMemory:           resource.MustParse("16Gi"),
		corev1.ResourceEphemeralStorage: resource.MustParse("2048Mi"),
		"nvidia.com/gpu":                resource.MustParse("4"),
		"zero":                          resource.MustParse("0"),
	}
	parsedRL := ParseResourceList(rl)
	if parsedRL["cpu"] != 0.5 || parsedRL["memory"] != 16.0 || parsedRL["ephemeral-storage"] != 2.0 || parsedRL["nvidia.com/gpu"] != 4.0 {
		t.Errorf("ParseResourceList = %+v", parsedRL)
	}
	if _, hasZero := parsedRL["zero"]; hasZero {
		t.Errorf("ParseResourceList should omit zero quantities")
	}
	parsedStr := ParseResourceStringMap(map[string]string{
		"cpu":    "2",
		"memory": "8Gi",
		"zero":   "0",
	})
	if parsedStr["cpu"] != 2.0 || parsedStr["memory"] != 8.0 || len(parsedStr) != 2 {
		t.Errorf("ParseResourceStringMap = %+v", parsedStr)
	}
	if len(ParseResourceList(nil)) != 0 || len(ParseResourceStringMap(nil)) != 0 {
		t.Errorf("empty resource maps should return empty non-nil maps")
	}

	// ParseYAMLUnstructured
	yamlStream := `
# leading comment
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm1
  creationTimestamp: 2026-05-01T12:00:00Z
data:
  count: 42
---
{}
---
# empty doc
---
apiVersion: v1
kind: Namespace
metadata:
  name: ns1
`
	objs, err := ParseYAMLUnstructured(yamlStream)
	if err != nil {
		t.Fatalf("ParseYAMLUnstructured: %v", err)
	}
	if len(objs) != 2 || objs[0].GetName() != "cm1" || objs[1].GetName() != "ns1" {
		t.Fatalf("ParseYAMLUnstructured mismatch: %+v", objs)
	}
	if ct := AsString(AsMap(objs[0].Object["metadata"])["creationTimestamp"]); ct != "2026-05-01T12:00:00Z" {
		t.Errorf("creationTimestamp = %q, want RFC3339 string", ct)
	}
	if cnt, ok := AsMap(objs[0].Object["data"])["count"].(int64); !ok || cnt != 42 {
		t.Errorf("count = %#v, want int64(42)", AsMap(objs[0].Object["data"])["count"])
	}
	_ = objs[0].DeepCopy()

	if _, err := ParseYAMLUnstructured("- not-a-mapping\n"); err == nil {
		t.Errorf("ParseYAMLUnstructured expected error for sequence root")
	}
}

func TestLoadInfraAndWorkflowEventsAndTypedInitialPods(t *testing.T) {
	// FlexStringMap JSON decoding (strings, numbers, floats, bool, null, and rejection of nested objects).
	var fm FlexStringMap
	if err := json.Unmarshal([]byte(`{"cpu":4,"gpu":1.0,"mem":"16Gi","frac":0.5,"flag":true,"empty":null}`), &fm); err != nil {
		t.Fatalf("FlexStringMap.UnmarshalJSON: %v", err)
	}
	if fm["cpu"] != "4" || fm["gpu"] != "1" || fm["mem"] != "16Gi" || fm["frac"] != "0.5" || fm["flag"] != "true" || fm["empty"] != "" {
		t.Errorf("FlexStringMap mismatch: %+v", fm)
	}
	if err := json.Unmarshal([]byte(`{"cpu":{"nested":1}}`), &fm); err == nil {
		t.Errorf("FlexStringMap expected error for nested object")
	}

	tmpDir := t.TempDir()
	infraPath := filepath.Join(tmpDir, "infra.json")
	infraLines := []string{
		`{"timestamp":"2026-10-30T12:00:00Z","eventType":"New","clusterName":"c1","payload":{"apiVersion":"v1","kind":"Node","metadata":{"name":"n1"}}}`,
		`{"timestamp":"2026-10-30T12:00:01Z","eventType":"New","payload":{"apiVersion":"v1","kind":"Pod","name":"p1","namespace":"ai","placement":"n1","resourceRequest":{"cpu":4,"memory":"16Gi","gpu":2.0},"schedulingTime":"2026-10-30T11:59:59Z","firstNoticeTime":"2026-10-30T12:00:00Z","workloadName":"wl-1","ownerKind":"Job","ownerName":"j1","podSetName":"main","isTAS":true,"multiKueueOrigin":"mk","aggregatedPodCount":3,"labels":{"leaderworkerset.sigs.k8s.io/group-index":"0"}}}`,
		`{"timestamp":"2026-10-30T12:00:02Z","eventType":"New","payload":{"apiVersion":"v1","kind":"Pod","name":"p-spec","namespace":"ai","metadata":{"name":"p-spec-meta","namespace":"ai"},"spec":{"nodeName":"n1","containers":[{"name":"c","resources":{"requests":{"cpu":"2","memory":"8Gi"}}}]}}}`,
		`{"timestamp":"2026-10-30T12:00:03Z","eventType":"New","payload":"not-an-object"}`,
	}
	if err := os.WriteFile(infraPath, []byte(joinLines(infraLines)), 0o600); err != nil {
		t.Fatal(err)
	}
	infraEvs, err := LoadInfraEvents(infraPath, false)
	if err != nil || len(infraEvs) != 4 {
		t.Fatalf("LoadInfraEvents = (%d, %v)", len(infraEvs), err)
	}
	if infraEvs[0].ClusterName != "c1" || infraEvs[0].Payload == nil || infraEvs[0].Payload.GetName() != "n1" {
		t.Fatalf("infraEvs[0] mismatch: %+v", infraEvs[0])
	}
	if _, ok := infraEvs[0].ScrapedPod(); ok {
		t.Errorf("Node event must not decode as ScrapedPod")
	}
	pod, ok := infraEvs[1].ScrapedPod()
	if !ok || pod == nil {
		t.Fatalf("infraEvs[1].ScrapedPod() returned false")
	}
	if pod.Name != "p1" || pod.Namespace != "ai" || pod.Placement != "n1" ||
		pod.WorkloadName != "wl-1" || pod.OwnerKind != "Job" || pod.OwnerName != "j1" ||
		pod.PodSetName != "main" || !pod.IsTAS || pod.MultiKueueOrigin != "mk" ||
		pod.AggregatedPodCount != 3 || pod.Labels["leaderworkerset.sigs.k8s.io/group-index"] != "0" {
		t.Errorf("ScrapedPod fields mismatch: %+v", pod)
	}
	if pod.ResourceRequest["cpu"] != "4" || pod.ResourceRequest["memory"] != "16Gi" || pod.ResourceRequest["gpu"] != "2" {
		t.Errorf("ScrapedPod ResourceRequest mismatch: %+v", pod.ResourceRequest)
	}
	parsedPodReqs := ParseResourceStringMap(pod.ResourceRequest)
	if parsedPodReqs["cpu"] != 4 || parsedPodReqs["memory"] != 16 || parsedPodReqs["gpu"] != 2 {
		t.Errorf("ParseResourceStringMap(pod.ResourceRequest) = %+v", parsedPodReqs)
	}
	podSpec, ok := infraEvs[2].ScrapedPod()
	if !ok || podSpec.Metadata == nil || podSpec.Metadata.Name != "p-spec-meta" || podSpec.Spec == nil || podSpec.Spec.NodeName != "n1" {
		t.Errorf("ScrapedPod legacy metadata/spec mismatch: %+v", podSpec)
	}
	if infraEvs[3].Payload != nil {
		t.Errorf("non-object infra payload should decode as nil, got %+v", infraEvs[3].Payload)
	}

	// Workflows
	wfPath := filepath.Join(tmpDir, "workflows.json")
	wfLines := []string{
		`{"timestamp":"2026-10-30T12:00:00Z","eventType":"New","clusterName":"mgr","workloadState":"NotAdmitted","payload":{"objectKind":"JobSet","name":"js1","namespace":"ns1","creationTime":"2026-10-30T11:59:59Z","localQueueName":"lq1","workloadName":"wl-js1","prebuiltWorkloadName":"pb-js1","managedBy":"kueue","assignedClusterName":"w1","nominatedClusterNames":["w1","w2"],"multiKueueOrigin":"mk","multiKueueOriginUID":"uid-1","replicas":3,"readyReplicas":"2","paused":true,"templateHash":"abc","updateTypes":["ScaleUp","Upgrade"],"object":{"apiVersion":"jobset.x-k8s.io/v1alpha2","kind":"JobSet","metadata":{"name":"js1","namespace":"ns1"}}}}`,
		`{"timestamp":"2026-10-30T12:00:10Z","eventType":"Update","workloadState":"Admitted","payload":{"objectKind":"JobSet","name":"js1","namespace":"ns1","object":{"apiVersion":"jobset.x-k8s.io/v1alpha2","kind":"JobSet","metadata":{"name":"js1","namespace":"ns1"}}}}`,
		`{"timestamp":"2026-10-30T12:00:11Z","eventType":"Deleted","payload":{"objectKind":"Job","name":"j-del","namespace":"ns1","object":null}}`,
		`{"timestamp":"2026-10-30T12:00:12Z","eventType":"Deleted","payload":{"objectKind":"Job","name":"j-bad","namespace":"ns1","object":"bad"}}`,
		`{"timestamp":"2026-10-30T12:00:13Z","eventType":"New","payload":null}`,
	}
	if err := os.WriteFile(wfPath, []byte(joinLines(wfLines)), 0o600); err != nil {
		t.Fatal(err)
	}
	wfEvs, err := LoadWorkflowEvents(wfPath, false)
	if err != nil || len(wfEvs) != 5 {
		t.Fatalf("LoadWorkflowEvents = (%d, %v)", len(wfEvs), err)
	}
	p0 := wfEvs[0].Payload
	if !wfEvs[0].HasPayload || p0.ObjectKind != "JobSet" || p0.ManagedBy != "kueue" ||
		!slices.Equal(p0.NominatedClusterNames, []string{"w1", "w2"}) ||
		p0.Replicas == nil || *p0.Replicas != 3 ||
		p0.ReadyReplicas == nil || *p0.ReadyReplicas != 2 ||
		p0.Paused == nil || !*p0.Paused ||
		p0.TemplateHash != "abc" || !slices.Equal(p0.UpdateTypes, []string{"ScaleUp", "Upgrade"}) ||
		p0.Object == nil || p0.Object.GetName() != "js1" {
		t.Fatalf("WorkflowPayload mismatch: %+v", wfEvs[0])
	}
	if wfEvs[2].Payload.Object != nil || wfEvs[2].Payload.HasInvalidObject {
		t.Errorf("Deleted event with null object should have Object=nil, HasInvalidObject=false")
	}
	if wfEvs[3].Payload.Object != nil || !wfEvs[3].Payload.HasInvalidObject {
		t.Errorf("Deleted event with non-object object should have HasInvalidObject=true")
	}
	if wfEvs[4].HasPayload {
		t.Errorf("event with null payload should have HasPayload=false")
	}

	// Typed parent/child/admit-epoch helpers.
	parents := CollectKnownParentWorkflowsFromEvents(wfEvs, "")
	if !parents[OwnerKindNameKey{Namespace: "ns1", Kind: "JobSet", Name: "js1"}] {
		t.Fatalf("CollectKnownParentWorkflowsFromEvents missing js1: %+v", parents)
	}
	childU := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{
			"name":      "js1-worker-0",
			"namespace": "ns1",
			"labels":    map[string]any{"jobset.sigs.k8s.io/jobset-name": "js1"},
		},
	}}
	if isChild, js := IsChildWorkflowOwnedByTrackedParentObj(childU, "Job", "ns1", parents); !isChild || js != "js1" {
		t.Errorf("IsChildWorkflowOwnedByTrackedParentObj = (%v, %q), want (true, js1)", isChild, js)
	}
	var nilU *unstructured.Unstructured
	if isChild, _ := IsChildWorkflowOwnedByTrackedParentObj(nilU, "Job", "ns1", parents); isChild {
		t.Errorf("IsChildWorkflowOwnedByTrackedParentObj(nil) expected false")
	}
	admitByNS, err := CollectNotAdmittedWorkflowAdmitEpochsFromEvents(wfEvs, parents, "", true)
	if err != nil {
		t.Fatalf("CollectNotAdmittedWorkflowAdmitEpochsFromEvents: %v", err)
	}
	wantAdmit, _, _ := ParseRFC3339Epoch("2026-10-30T12:00:10Z", true)
	if math.Abs(admitByNS["ns1"]-wantAdmit) > 1e-6 {
		t.Errorf("admitByNS[ns1] = %v, want %v", admitByNS["ns1"], wantAdmit)
	}

	// FilterInitialScrapedPods
	t0, _, _ := ParseRFC3339Epoch("2026-10-30T12:00:00Z", true)
	kept, expired, err := FilterInitialScrapedPods(
		map[NamespaceNameKey]ScrapedPodEvent{
			{Namespace: "ns1", Name: "keep"}: {Epoch: t0, Payload: &ScrapedPodPayload{OwnerName: "ok"}},
			{Namespace: "ns1", Name: "drop"}: {Epoch: t0, Payload: &ScrapedPodPayload{WorkloadName: "wl-na"}},
			{Namespace: "ns1", Name: "exp"}:  {Epoch: t0, Payload: nil},
		},
		map[NamespaceNameKey]float64{
			{Namespace: "ns1", Name: "exp"}: t0 + 1.0,
		},
		FilterInitialScrapedPodsOptions{
			T0Epoch:                  t0,
			EffectiveStartEpoch:      t0 + 2.0,
			NotAdmittedWorkflowNames: []NamespaceNameKey{{Namespace: "ns1", Name: "wl-na"}},
			StrictTimestamps:         true,
		},
	)
	if err != nil || expired != 1 || len(kept) != 1 || kept[0].PodName != "keep" {
		t.Fatalf("FilterInitialScrapedPods = (%+v, expired=%d, err=%v)", kept, expired, err)
	}

	// MissingOK for LoadInfraEvents / LoadWorkflowEvents.
	if emptyInf, err := LoadInfraEvents(filepath.Join(tmpDir, "missing-infra.json"), true); err != nil || emptyInf == nil || len(emptyInf) != 0 {
		t.Errorf("LoadInfraEvents(missingOK) = (%v, %v)", emptyInf, err)
	}
	if emptyWF, err := LoadWorkflowEvents(filepath.Join(tmpDir, "missing-wf.json"), true); err != nil || emptyWF == nil || len(emptyWF) != 0 {
		t.Errorf("LoadWorkflowEvents(missingOK) = (%v, %v)", emptyWF, err)
	}
}

func TestExecutionTimeEventDecodingEdgeCases(t *testing.T) {
	tmpDir := t.TempDir()
	etPath := filepath.Join(tmpDir, "execution-time.json")
	lines := []string{
		`{"timestamp":"2026-10-30T12:00:00Z","eventType":"FullExecution","payload":{"workloadName":"wl-num","namespace":"ai","priority":"50","executionDuration":75,"podSetAssignments":[{"name":"main","count":2}]}}`,
		`{"timestamp":"2026-10-30T12:00:01Z","eventType":"FullExecution","payload":{"workloadName":"wl-strsec","namespace":"ai","executionDurationSeconds":"12.5"}}`,
		`{"timestamp":"2026-10-30T12:00:02Z","eventType":"FullExecution","payload":{"workloadName":"wl-bad","namespace":"ai","executionDuration":"not-a-dur","executionDurationSeconds":"oops"}}`,
		`{"timestamp":"2026-10-30T12:00:03Z","eventType":"PartialExecution","payload":{"workloadName":"wl-p","namespace":"ai","executionDuration":false,"preempted":1,"unhealthyNodes":["n1","n1","n2"]}}`,
	}
	if err := os.WriteFile(etPath, []byte(joinLines(lines)), 0o600); err != nil {
		t.Fatal(err)
	}
	idx, err := IndexExecutionTimes(etPath, false, true)
	if err != nil {
		t.Fatalf("IndexExecutionTimes: %v", err)
	}
	wNum := idx.Lookup("ai", "", "wl-num", nil)
	if wNum == nil || wNum.Priority == nil || *wNum.Priority != 50 || wNum.FullDurationSec == nil || *wNum.FullDurationSec != 75 || len(wNum.PodSetAssignments) != 1 {
		t.Fatalf("wl-num mismatch: %+v", wNum)
	}
	wStr := idx.Lookup("ai", "", "wl-strsec", nil)
	if wStr == nil || wStr.FullDurationSec == nil || *wStr.FullDurationSec != 12.5 {
		t.Fatalf("wl-strsec mismatch: %+v", wStr)
	}
	wBad := idx.Lookup("ai", "", "wl-bad", nil)
	if wBad == nil || wBad.FullDurationSec != nil {
		t.Fatalf("wl-bad should ignore malformed durations: %+v", wBad)
	}
	wP := idx.Lookup("ai", "", "wl-p", nil)
	if wP == nil || len(wP.PartialDurationsSec) != 0 || len(wP.PreemptedEpochs) != 1 || !slices.Equal(wP.UnhealthyNodes, []string{"n1", "n2"}) {
		t.Fatalf("wl-p mismatch: %+v", wP)
	}
}

func TestExecutionTimeMalformedPodSetAssignmentsDoesNotClobberAdmitted(t *testing.T) {
	tmpDir := t.TempDir()
	etPath := filepath.Join(tmpDir, "execution-time.json")
	lines := []string{
		`{"timestamp":"2026-10-30T12:00:00Z","eventType":"Admitted","payload":{"workloadName":"wl-keep","namespace":"ai","podSetAssignments":[{"name":"main","count":4}]}}`,
		`{"timestamp":"2026-10-30T12:01:00Z","eventType":"FullExecution","payload":{"workloadName":"wl-keep","namespace":"ai","executionDurationSeconds":60,"podSetAssignments":["not-a-map",{"name":"bad","count":"not-an-int"}]}}`,
		`{"timestamp":"2026-10-30T12:02:00Z","eventType":"Admitted","payload":{"workloadName":"wl-update","namespace":"ai","podSetAssignments":[{"name":"main","count":2}]}}`,
		`{"timestamp":"2026-10-30T12:03:00Z","eventType":"Admitted","payload":{"workloadName":"wl-update","namespace":"ai","podSetAssignments":[{"name":"main","count":8}]}}`,
	}
	if err := os.WriteFile(etPath, []byte(joinLines(lines)), 0o600); err != nil {
		t.Fatal(err)
	}
	idx, err := IndexExecutionTimes(etPath, false, true)
	if err != nil {
		t.Fatalf("IndexExecutionTimes: %v", err)
	}
	wKeep := idx.Lookup("ai", "", "wl-keep", nil)
	if wKeep == nil || len(wKeep.PodSetAssignments) != 1 || string(wKeep.PodSetAssignments[0].Name) != "main" ||
		wKeep.PodSetAssignments[0].Count == nil || *wKeep.PodSetAssignments[0].Count != 4 {
		t.Fatalf("expected valid Admitted PodSetAssignments preserved despite later malformed entries, got %+v", wKeep)
	}
	wUpd := idx.Lookup("ai", "", "wl-update", nil)
	if wUpd == nil || len(wUpd.PodSetAssignments) != 1 || wUpd.PodSetAssignments[0].Count == nil || *wUpd.PodSetAssignments[0].Count != 8 {
		t.Fatalf("expected later valid PodSetAssignments to update earlier assignment, got %+v", wUpd)
	}
}

func TestDecodeScrapedPodPayloadMetadataAndSpecResilience(t *testing.T) {
	// Non-string scalar labels/annotations under metadata (plus skipped nested object) and
	// malformed sibling field under spec must preserve metadata and spec placement/resources.
	origLabels := map[string]any{
		"tier":   int64(1),
		"active": true,
		"app":    "train",
		"nested": map[string]any{"skip": "me"},
	}
	raw := map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"labels": map[string]any{
			"top":    json.Number("2.0"),
			"badArr": []any{"a", "b"},
		},
		"metadata": map[string]any{
			"name":      "pod-nonstring-meta",
			"namespace": "team-a",
			"labels":    origLabels,
			"annotations": map[string]any{
				"retry": int64(3),
			},
		},
		"spec": map[string]any{
			"nodeName":                      "node-42",
			"terminationGracePeriodSeconds": "not-an-int",
			"containers": []any{
				map[string]any{
					"name": "worker",
					"resources": map[string]any{
						"requests": map[string]any{"cpu": "4", "memory": "16Gi", "nvidia.com/gpu": int64(2)},
					},
				},
			},
		},
	}
	pod := decodeScrapedPodPayload(raw)
	if pod == nil {
		t.Fatalf("decodeScrapedPodPayload returned nil")
	}
	// Top-level FlexStringMap normalizes json.Number and skips non-scalar slice entries.
	if pod.Labels["top"] != "2" || len(pod.Labels) != 1 {
		t.Errorf("top-level Labels mismatch: %+v", pod.Labels)
	}
	// Original input map must not be mutated.
	if _, isInt := origLabels["tier"].(int64); !isInt {
		t.Errorf("decodeScrapedPodPayload mutated caller's metadata.labels map: %#v", origLabels)
	}
	if pod.Metadata == nil || pod.Metadata.Name != "pod-nonstring-meta" || pod.Metadata.Namespace != "team-a" {
		t.Fatalf("Metadata identity mismatch: %+v", pod.Metadata)
	}
	if pod.Metadata.Labels["tier"] != "1" || pod.Metadata.Labels["active"] != "true" ||
		pod.Metadata.Labels["app"] != "train" || len(pod.Metadata.Labels) != 3 {
		t.Errorf("Metadata.Labels mismatch: %+v", pod.Metadata.Labels)
	}
	if pod.Metadata.Annotations["retry"] != "3" {
		t.Errorf("Metadata.Annotations mismatch: %+v", pod.Metadata.Annotations)
	}
	if pod.Spec == nil || pod.Spec.NodeName != "node-42" || len(pod.Spec.Containers) != 1 {
		t.Fatalf("Spec fallback mismatch: %+v", pod.Spec)
	}
	reqs := ExtractTypedPodResources(&corev1.Pod{Spec: *pod.Spec}, false)
	if reqs["cpu"] != 4.0 || reqs["memory"] != 16.0 || reqs["nvidia.com/gpu"] != 2.0 {
		t.Errorf("ExtractTypedPodResources on fallback Spec = %+v, want cpu=4 memory=16 gpu=2", reqs)
	}

	// Metadata with malformed sibling field (invalid creationTimestamp) still falls back cleanly
	// preserving name, namespace, labels, annotations, and ownerReferences; container with a
	// malformed sibling field also preserves valid requests.
	rawFallback := map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]any{
			"name":              "pod-bad-ts",
			"namespace":         "team-b",
			"creationTimestamp": "not-a-timestamp",
			"labels":            map[string]any{"job": "j1", "index": int64(0)},
			"annotations":       map[string]any{"note": true},
			"ownerReferences": []any{
				map[string]any{"apiVersion": "batch/v1", "kind": "Job", "name": "j1", "uid": "uid-1", "controller": true},
			},
		},
		"spec": map[string]any{
			"nodeName": "node-99",
			"priority": "bad-priority",
			"containers": []any{
				map[string]any{
					"name":  "app",
					"ports": "not-a-slice",
					"resources": map[string]any{
						"requests": map[string]any{"cpu": "2", "memory": "8Gi", "broken": "???"},
					},
				},
			},
		},
	}
	podFB := decodeScrapedPodPayload(rawFallback)
	if podFB.Metadata == nil || podFB.Metadata.Name != "pod-bad-ts" || podFB.Metadata.Namespace != "team-b" {
		t.Fatalf("fallback Metadata identity mismatch: %+v", podFB.Metadata)
	}
	if podFB.Metadata.Labels["job"] != "j1" || podFB.Metadata.Labels["index"] != "0" || podFB.Metadata.Annotations["note"] != "true" {
		t.Errorf("fallback Metadata labels/annotations mismatch: %+v", podFB.Metadata)
	}
	if len(podFB.Metadata.OwnerReferences) != 1 || podFB.Metadata.OwnerReferences[0].Kind != "Job" ||
		podFB.Metadata.OwnerReferences[0].Name != "j1" || podFB.Metadata.OwnerReferences[0].Controller == nil || !*podFB.Metadata.OwnerReferences[0].Controller {
		t.Errorf("fallback Metadata.OwnerReferences mismatch: %+v", podFB.Metadata.OwnerReferences)
	}
	if podFB.Spec == nil || podFB.Spec.NodeName != "node-99" || len(podFB.Spec.Containers) != 1 {
		t.Fatalf("fallback Spec mismatch: %+v", podFB.Spec)
	}
	fbReqs := ExtractTypedPodResources(&corev1.Pod{Spec: *podFB.Spec}, false)
	if fbReqs["cpu"] != 2.0 || fbReqs["memory"] != 8.0 {
		t.Errorf("ExtractTypedPodResources on container fallback = %+v, want cpu=2 memory=8", fbReqs)
	}
}

func TestCloneUnstructured(t *testing.T) {
	if CloneUnstructured(nil) != nil {
		t.Fatalf("CloneUnstructured(nil) expected nil")
	}
	empty := CloneUnstructured(&unstructured.Unstructured{})
	if empty == nil || empty.Object != nil {
		t.Fatalf("CloneUnstructured(empty) = %#v, want non-nil with nil Object", empty)
	}

	orig := &unstructured.Unstructured{
		Object: map[string]any{
			"kind":     "ConfigMap",
			"metadata": map[string]any{"name": "cm1", "labels": map[string]any{"a": "1"}},
			"data":     map[string]any{"huge": json.Number("12345678901234567890"), "items": []any{"x"}},
		},
	}
	cp := CloneUnstructured(orig)
	if cp == orig {
		t.Fatalf("CloneUnstructured returned same pointer")
	}
	AsMap(AsMap(cp.Object["metadata"])["labels"])["a"] = "2"
	AsSlice(AsMap(cp.Object["data"])["items"])[0] = "y"
	if got := AsString(AsMap(AsMap(orig.Object["metadata"])["labels"])["a"]); got != "1" {
		t.Fatalf("CloneUnstructured leaked map mutation: orig label = %q", got)
	}
	if got := AsString(AsSlice(AsMap(orig.Object["data"])["items"])[0]); got != "x" {
		t.Fatalf("CloneUnstructured leaked slice mutation: orig item = %q", got)
	}
	if num, ok := AsMap(cp.Object["data"])["huge"].(json.Number); !ok || num.String() != "12345678901234567890" {
		t.Fatalf("CloneUnstructured altered json.Number: %#v", AsMap(cp.Object["data"])["huge"])
	}
}
