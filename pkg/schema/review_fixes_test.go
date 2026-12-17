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
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestManagerSnapshotKeyConstant(t *testing.T) {
	if ManagerSnapshotKey != "__manager__" {
		t.Fatalf("ManagerSnapshotKey = %q, want %q", ManagerSnapshotKey, "__manager__")
	}
}

func TestGetConditionLastWinsOnDuplicateTypes(t *testing.T) {
	wlTrueLast := map[string]any{
		"status": map[string]any{
			"conditions": []any{
				map[string]any{"type": "Admitted", "status": "False", "reason": "Pending"},
				map[string]any{"type": "QuotaReserved", "status": "True"},
				map[string]any{"type": "Admitted", "status": "True", "reason": "Admitted"},
			},
		},
	}
	cond := GetCondition(wlTrueLast, "Admitted")
	if cond == nil || AsString(cond["status"]) != "True" || AsString(cond["reason"]) != "Admitted" {
		t.Fatalf("GetCondition duplicate (True last) = %+v, want status=True", cond)
	}
	if !HasConditionTrue(wlTrueLast, "Admitted") {
		t.Fatalf("HasConditionTrue should reflect last duplicate condition")
	}

	wlFalseLast := map[string]any{
		"status": map[string]any{
			"conditions": []any{
				map[string]any{"type": "Admitted", "status": "True", "reason": "Admitted"},
				map[string]any{"type": "Admitted", "status": "False", "reason": "Evicted"},
			},
		},
	}
	cond = GetCondition(wlFalseLast, "Admitted")
	if cond == nil || AsString(cond["status"]) != "False" || AsString(cond["reason"]) != "Evicted" {
		t.Fatalf("GetCondition duplicate (False last) = %+v, want status=False", cond)
	}
	if HasConditionTrue(wlFalseLast, "Admitted") {
		t.Fatalf("HasConditionTrue should be false when last duplicate condition is False")
	}
}

func TestJSONNumberInt64OverflowGuardAndFormatting(t *testing.T) {
	raw := []byte(`{"pods":12345678901234567890,"neg":-12345678901234567890,"max64":9223372036854775807,"min64":-9223372036854775808,"hugeFloat":1e500,"dup":1,"dup":2}`)
	decodedAny, err := DecodeOrderedJSON(raw)
	if err != nil {
		t.Fatalf("DecodeOrderedJSON: %v", err)
	}
	obj := decodedAny.(OrderedObj)

	podsVal, _ := obj.Get("pods")
	if num, ok := podsVal.(json.Number); !ok || num.String() != "12345678901234567890" {
		t.Fatalf("huge positive integer = %T(%v), want json.Number(12345678901234567890)", podsVal, podsVal)
	}
	negVal, _ := obj.Get("neg")
	if num, ok := negVal.(json.Number); !ok || num.String() != "-12345678901234567890" {
		t.Fatalf("huge negative integer = %T(%v), want json.Number(-12345678901234567890)", negVal, negVal)
	}
	max64Val, _ := obj.Get("max64")
	if n, ok := max64Val.(int64); !ok || n != math.MaxInt64 {
		t.Fatalf("max64 = %T(%v), want int64(MaxInt64)", max64Val, max64Val)
	}
	min64Val, _ := obj.Get("min64")
	if n, ok := min64Val.(int64); !ok || n != math.MinInt64 {
		t.Fatalf("min64 = %T(%v), want int64(MinInt64)", min64Val, min64Val)
	}
	hugeFloatVal, _ := obj.Get("hugeFloat")
	if num, ok := hugeFloatVal.(json.Number); !ok || num.String() != "1e500" {
		t.Fatalf("hugeFloat = %T(%v), want json.Number(1e500)", hugeFloatVal, hugeFloatVal)
	}
	// Duplicate key update preserves first-seen key order and updates value in place.
	dupVal, _ := obj.Get("dup")
	if n, ok := dupVal.(int64); !ok || n != 2 {
		t.Fatalf("duplicate key value = %T(%v), want int64(2)", dupVal, dupVal)
	}
	if len(obj) != 6 {
		t.Fatalf("expected 6 deduplicated keys, got %d (%+v)", len(obj), obj)
	}

	// AsInt64 must reject out-of-range json.Number values.
	if _, ok := AsInt64(podsVal); ok {
		t.Errorf("AsInt64 must return false for > MaxInt64 json.Number")
	}
	if _, ok := AsInt64(negVal); ok {
		t.Errorf("AsInt64 must return false for < MinInt64 json.Number")
	}

	// YAML dump must preserve exact decimal digits for huge integers.
	rendered := ToCleanYAML(obj)
	if !strings.Contains(rendered, "pods: 12345678901234567890") {
		t.Errorf("ToCleanYAML lost huge integer precision:\n%s", rendered)
	}
	if !strings.Contains(rendered, "neg: -12345678901234567890") {
		t.Errorf("ToCleanYAML lost huge negative integer precision:\n%s", rendered)
	}

	// FormatResourceQuantity must not overflow int64 for huge quantities.
	parsedPods := ParseK8sQuantity(podsVal, "pods")
	formattedPods := FormatResourceQuantity(parsedPods, "pods", true)
	if strings.HasPrefix(formattedPods, "-") || formattedPods != "12,345,678,901,234,567,168" {
		t.Errorf("FormatResourceQuantity(12345678901234567890) = %q, want 12,345,678,901,234,567,168", formattedPods)
	}
	if got := FormatCommaFloat(math.NaN(), 0); got != "NaN" {
		t.Errorf("FormatCommaFloat(NaN) = %q, want NaN", got)
	}
	if got := FormatCommaFloat(math.Inf(1), 0); got != "+Inf" {
		t.Errorf("FormatCommaFloat(+Inf) = %q, want +Inf", got)
	}
}

func TestObjToPrettyYAMLAndToCleanYAMLOnGoStructs(t *testing.T) {
	type customSpec struct {
		Name    string `json:"name"`
		Workers int    `json:"workers"`
	}

	// Typed *corev1.Secret renders as valid YAML (not Go struct fmt.Sprint syntax).
	sec := &corev1.Secret{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
		ObjectMeta: metav1.ObjectMeta{Name: "my-sec", Namespace: "ns1"},
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{"token": []byte("abc")},
		StringData: map[string]string{"note": "hello"},
	}
	prettyPtr := ObjToPrettyYAML(sec)
	if strings.Contains(prettyPtr, "&Secret{") || strings.Contains(prettyPtr, "ObjectMeta:") {
		t.Fatalf("ObjToPrettyYAML(*corev1.Secret) fell back to fmt.Sprint:\n%s", prettyPtr)
	}
	var decoded map[string]any
	if err := yaml.Unmarshal([]byte(prettyPtr), &decoded); err != nil {
		t.Fatalf("ObjToPrettyYAML(*corev1.Secret) produced invalid YAML:\n%s\nerr=%v", prettyPtr, err)
	}
	if AsString(decoded["kind"]) != "Secret" || MetaName(decoded) != "my-sec" {
		t.Fatalf("decoded *corev1.Secret YAML mismatch: %+v", decoded)
	}

	// Value corev1.Secret and nil pointer *corev1.Secret.
	prettyVal := ObjToPrettyYAML(*sec)
	if strings.Contains(prettyVal, "ObjectMeta:") || !strings.Contains(prettyVal, "name: my-sec") {
		t.Fatalf("ObjToPrettyYAML(corev1.Secret) mismatch:\n%s", prettyVal)
	}
	var nilSec *corev1.Secret
	if got := ObjToPrettyYAML(nilSec); got != "" {
		t.Fatalf("ObjToPrettyYAML(nil *corev1.Secret) = %q, want empty", got)
	}

	// Arbitrary Go struct (top-level and nested inside map/slice).
	cfg := customSpec{Name: "sim", Workers: 4}
	cleanTop := ToCleanYAML(cfg)
	if !strings.Contains(cleanTop, "name: sim") || !strings.Contains(cleanTop, "workers: 4") {
		t.Fatalf("ToCleanYAML(struct) = %q", cleanTop)
	}
	cleanNested := ToCleanYAML(map[string]any{
		"single": &cfg,
		"list":   []any{cfg},
	})
	if strings.Contains(cleanNested, "{sim 4}") || !strings.Contains(cleanNested, "workers: 4") {
		t.Fatalf("ToCleanYAML(nested struct) = %q", cleanNested)
	}

	// Slice of structs in ObjToPrettyYAML renders multi-doc YAML.
	pods := []corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "ns1"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "p2", Namespace: "ns1"}},
	}
	prettySlice := ObjToPrettyYAML(pods)
	if !strings.Contains(prettySlice, "name: p1") || !strings.Contains(prettySlice, "\n---\n") || !strings.Contains(prettySlice, "name: p2") {
		t.Fatalf("ObjToPrettyYAML([]corev1.Pod) mismatch:\n%s", prettySlice)
	}

	// DescribeK8sObjHeader handles typed runtime.Object structs.
	if hdr := DescribeK8sObjHeader(sec); hdr != "Secret ns1/my-sec" {
		t.Fatalf("DescribeK8sObjHeader(*corev1.Secret) = %q, want Secret ns1/my-sec", hdr)
	}
}

func TestIsWorkloadDeactivated(t *testing.T) {
	mkWL := func(active *bool, admitted, evicted bool, evReason, clusterName string, checkStates ...string) map[string]any {
		spec := map[string]any{}
		if active != nil {
			spec["active"] = *active
		}
		var conds []any
		if admitted {
			conds = append(conds, map[string]any{"type": "Admitted", "status": "True", "reason": "Admitted"})
		} else {
			conds = append(conds, map[string]any{"type": "Admitted", "status": "False", "reason": "Evicted"})
		}
		if evicted {
			conds = append(conds, map[string]any{"type": "Evicted", "status": "True", "reason": evReason})
		}
		status := map[string]any{"conditions": conds}
		if clusterName != "" {
			status["clusterName"] = clusterName
		}
		if len(checkStates) > 0 {
			checks := make([]any, 0, len(checkStates))
			for i, st := range checkStates {
				checks = append(checks, map[string]any{"name": "ac-" + string(rune('a'+i)), "state": st})
			}
			status["admissionChecks"] = checks
		}
		return map[string]any{"spec": spec, "status": status}
	}
	tVal, fVal := true, false
	cases := []struct {
		name string
		wl   map[string]any
		want bool
	}{
		{name: "nil workload", wl: nil, want: false},
		{name: "active true", wl: mkWL(&tVal, false, false, "", ""), want: false},
		{name: "active omitted", wl: mkWL(nil, false, false, "", ""), want: false},
		{name: "standard single-cluster deactivated", wl: mkWL(&fVal, false, true, "DeactivatedDueToRequeuingLimitExceeded", ""), want: true},
		{name: "admitted not yet evicted", wl: mkWL(&fVal, true, false, "", "", "Pending"), want: false},
		{name: "multikueue latched admitted terminal deactivated", wl: mkWL(&fVal, true, true, "DeactivatedDueToRequeuingLimitExceeded", "", "Pending"), want: true},
		{name: "multikueue deactivated still assigned to worker", wl: mkWL(&fVal, true, true, "DeactivatedDueToRequeuingLimitExceeded", "worker-02", "Pending"), want: false},
		{name: "multikueue deactivated admission check still Ready", wl: mkWL(&fVal, true, true, "DeactivatedDueToRequeuingLimitExceeded", "", "Ready"), want: false},
		{name: "single-cluster no admissionChecks still Admitted", wl: mkWL(&fVal, true, true, "DeactivatedDueToRequeuingLimitExceeded", ""), want: false},
		{name: "non-deactivated eviction with latched Admitted", wl: mkWL(&fVal, true, true, "Preempted", "", "Pending"), want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsWorkloadDeactivated(tc.wl); got != tc.want {
				t.Fatalf("IsWorkloadDeactivated(%s) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}
