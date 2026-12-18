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
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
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
	decodedAny, err := decodeNormalizedJSON(raw)
	if err != nil {
		t.Fatalf("decodeNormalizedJSON: %v", err)
	}
	obj := decodedAny.(map[string]any)

	podsVal := obj["pods"]
	if num, ok := podsVal.(json.Number); !ok || num.String() != "12345678901234567890" {
		t.Fatalf("huge positive integer = %T(%v), want json.Number(12345678901234567890)", podsVal, podsVal)
	}
	negVal := obj["neg"]
	if num, ok := negVal.(json.Number); !ok || num.String() != "-12345678901234567890" {
		t.Fatalf("huge negative integer = %T(%v), want json.Number(-12345678901234567890)", negVal, negVal)
	}
	max64Val := obj["max64"]
	if n, ok := max64Val.(int64); !ok || n != math.MaxInt64 {
		t.Fatalf("max64 = %T(%v), want int64(MaxInt64)", max64Val, max64Val)
	}
	min64Val := obj["min64"]
	if n, ok := min64Val.(int64); !ok || n != math.MinInt64 {
		t.Fatalf("min64 = %T(%v), want int64(MinInt64)", min64Val, min64Val)
	}
	hugeFloatVal := obj["hugeFloat"]
	if num, ok := hugeFloatVal.(json.Number); !ok || num.String() != "1e500" {
		t.Fatalf("hugeFloat = %T(%v), want json.Number(1e500)", hugeFloatVal, hugeFloatVal)
	}
	dupVal := obj["dup"]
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
	if !strings.Contains(rendered, "12345678901234567890") {
		t.Errorf("ToCleanYAML lost huge integer precision:\n%s", rendered)
	}
	if !strings.Contains(rendered, "-12345678901234567890") {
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

func TestPass7SchemaFixes(t *testing.T) {
	// FilterInitialRunningPods excludes by workloadName even when ownerName is non-empty.
	pods := []InitialPodEntry{
		{
			Namespace: "ns1",
			PodName:   "job-a-0",
			EvEpoch:   0,
			Payload: map[string]any{
				"ownerName":      "job-a",
				"workloadName":   "wl-not-admitted",
				"schedulingTime": "2026-01-01T00:00:00Z",
			},
		},
	}
	qual, _, err := FilterInitialRunningPods(nil, nil, FilterInitialRunningPodsOptions{
		T0Epoch:             1767225600,
		EffectiveStartEpoch: 1767225600,
		NotAdmittedWorkflowNames: []NamespaceNameKey{
			{Namespace: "ns1", Name: "wl-not-admitted"},
		},
		StrictTimestamps: true,
		PodIncarnations:  pods,
	})
	if err != nil {
		t.Fatalf("FilterInitialRunningPods: %v", err)
	}
	if len(qual) != 0 {
		t.Fatalf("expected pod excluded via workloadName despite non-empty ownerName, got %+v", qual)
	}

	// FormatPodExecutionSeconds must never render positive sub-millisecond minSeconds as "0".
	if got := FormatPodExecutionSeconds(0.0001, 0.0001); got != "0.001" {
		t.Fatalf("FormatPodExecutionSeconds(0.0001, 0.0001) = %q, want 0.001", got)
	}
	if got := FormatPodExecutionSeconds(0.0004, 0.0002); got != "0.001" {
		t.Fatalf("FormatPodExecutionSeconds(0.0004, 0.0002) = %q, want 0.001", got)
	}

	// NewSyncWriter: nil-safe, idempotent, and race-free under concurrent writes.
	if NewSyncWriter(nil) != nil {
		t.Fatalf("NewSyncWriter(nil) != nil")
	}
	var buf bytes.Buffer
	sw := NewSyncWriter(&buf)
	if NewSyncWriter(sw) != sw {
		t.Fatalf("NewSyncWriter must return existing syncWriter unchanged")
	}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 20 {
				_, _ = fmt.Fprintf(sw, "g%d-%d\n", id, j)
			}
		}(i)
	}
	wg.Wait()
	if lines := strings.Count(buf.String(), "\n"); lines != 320 {
		t.Fatalf("NewSyncWriter lost writes: got %d lines, want 320", lines)
	}
}

type uncomparableSliceWriter []byte

func (uncomparableSliceWriter) Write(p []byte) (int, error) { return len(p), nil }

type ifaceWrappedWriter struct {
	inner any
}

func (ifaceWrappedWriter) Write(p []byte) (int, error) { return len(p), nil }

type arrayWrappedWriter [1]io.Writer

func (a arrayWrappedWriter) Write(p []byte) (int, error) { return a[0].Write(p) }

func TestNewSyncWriterPair(t *testing.T) {
	// (a) Aliased *bytes.Buffer shares a single wrapper and survives concurrent writes under -race.
	var shared bytes.Buffer
	a, b := NewSyncWriterPair(&shared, &shared)
	if a == nil || a != b {
		t.Fatalf("expected aliased buffer to share a single syncWriter, got a=%p b=%p", a, b)
	}
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(2)
		go func(id int) {
			defer wg.Done()
			for j := range 25 {
				_, _ = fmt.Fprintf(a, "a-%d-%d\n", id, j)
			}
		}(i)
		go func(id int) {
			defer wg.Done()
			for j := range 25 {
				_, _ = fmt.Fprintf(b, "b-%d-%d\n", id, j)
			}
		}(i)
	}
	wg.Wait()
	if lines := strings.Count(shared.String(), "\n"); lines != 400 {
		t.Fatalf("NewSyncWriterPair lost writes: got %d lines, want 400", lines)
	}

	// (b) Existing *syncWriter paired with raw aliased buffer (either order) or a second wrapper.
	var buf bytes.Buffer
	sw := NewSyncWriter(&buf)
	if x, y := NewSyncWriterPair(sw, &buf); x != sw || y != sw {
		t.Fatalf("expected (NewSyncWriter(&buf), &buf) to reuse sw")
	}
	if x, y := NewSyncWriterPair(&buf, sw); x != sw || y != sw {
		t.Fatalf("expected (&buf, NewSyncWriter(&buf)) to reuse sw")
	}
	sw2 := &syncWriter{w: &buf}
	if x, y := NewSyncWriterPair(sw, sw2); x != sw || y != sw {
		t.Fatalf("expected separately wrapped aliased buffers to share a single syncWriter")
	}

	// (c) Distinct buffers stay distinct.
	var buf1, buf2 bytes.Buffer
	if x, y := NewSyncWriterPair(&buf1, &buf2); x == nil || y == nil || x == y {
		t.Fatalf("expected distinct buffers to get distinct wrappers")
	}

	// (d) Uncomparable io.Writer values (including structs/arrays wrapping interfaces holding
	// uncomparable dynamic values) must not panic.
	u1, u2 := uncomparableSliceWriter{}, uncomparableSliceWriter{}
	if x, y := NewSyncWriterPair(u1, u2); x == nil || y == nil {
		t.Fatalf("expected non-nil wrappers for uncomparable writers")
	}
	iw1, iw2 := ifaceWrappedWriter{inner: []byte{1}}, ifaceWrappedWriter{inner: []byte{1}}
	if x, y := NewSyncWriterPair(iw1, iw2); x == nil || y == nil {
		t.Fatalf("expected non-nil wrappers for struct-wrapped uncomparable interface writers")
	}
	if x, y := NewSyncWriterPair(ifaceWrappedWriter{inner: nil}, iw2); x == nil || y == nil {
		t.Fatalf("expected non-nil wrappers when one wrapped interface is nil and the other uncomparable")
	}
	aw1, aw2 := arrayWrappedWriter{u1}, arrayWrappedWriter{u2}
	if x, y := NewSyncWriterPair(aw1, aw2); x == nil || y == nil {
		t.Fatalf("expected non-nil wrappers for array-wrapped uncomparable writers")
	}
	cw := ifaceWrappedWriter{inner: &buf1}
	if x, y := NewSyncWriterPair(cw, cw); x == nil || x != y {
		t.Fatalf("expected identical comparable struct-wrapped writers to share a single syncWriter")
	}

	// (e) Nil inputs remain nil.
	if x, y := NewSyncWriterPair(nil, nil); x != nil || y != nil {
		t.Fatalf("expected (nil, nil), got (%v, %v)", x, y)
	}
	if x, y := NewSyncWriterPair(nil, &buf1); x != nil || y == nil {
		t.Fatalf("expected (nil, non-nil), got (%v, %v)", x, y)
	}
	if x, y := NewSyncWriterPair(&buf1, nil); x == nil || y != nil {
		t.Fatalf("expected (non-nil, nil), got (%v, %v)", x, y)
	}
}

func TestPass8FilterInitialRunningPodsExcludedKeys(t *testing.T) {
	t0 := 1767225600.0
	// Unenriched pods: excluded owners/workloads match only exact names, never "<name>-" prefixes.
	unenriched := []InitialPodEntry{
		{Namespace: "ns1", PodName: "train", EvEpoch: 0, Payload: map[string]any{}},
		{Namespace: "ns1", PodName: "train-2-abc", EvEpoch: 0, Payload: map[string]any{}},
		{Namespace: "ns1", PodName: "train-helper", EvEpoch: 0, Payload: map[string]any{}},
		{Namespace: "ns1", PodName: "unlinked-2-abc", EvEpoch: 0, Payload: map[string]any{}},
		{Namespace: "ns1", PodName: "pending-0", EvEpoch: 0, Payload: map[string]any{}},
	}
	qual, _, err := FilterInitialRunningPods(nil, nil, FilterInitialRunningPodsOptions{
		T0Epoch:                       t0,
		EffectiveStartEpoch:           t0,
		NotAdmittedWorkflowNames:      []NamespaceNameKey{{Namespace: "ns1", Name: "pending"}},
		ExcludedOwnerNames:            []NamespaceNameKey{{Namespace: "ns1", Name: "train"}},
		ExcludedOwnerNamesAnyWorkload: []NamespaceNameKey{{Namespace: "ns1", Name: "unlinked"}},
		PodIncarnations:               unenriched,
	})
	if err != nil {
		t.Fatalf("FilterInitialRunningPods(unenriched): %v", err)
	}
	gotNames := make([]string, 0, len(qual))
	for _, p := range qual {
		gotNames = append(gotNames, p.PodName)
	}
	want := "train-2-abc,train-helper,unlinked-2-abc"
	if got := strings.Join(gotNames, ","); got != want {
		t.Fatalf("unenriched qualifying pods = %q, want %q", got, want)
	}

	// Enriched pods: distinct workloadName survives ExcludedOwnerNames, is dropped by ExcludedWorkloadNames
	// or ExcludedOwnerNamesAnyWorkload, and bare PodName collisions never drop pods with explicit pWL or pOwner.
	enriched := []InitialPodEntry{
		{Namespace: "ns1", PodName: "foo-old-0", EvEpoch: 0, Payload: map[string]any{"ownerName": "foo", "workloadName": "job-foo-old"}},
		{Namespace: "ns1", PodName: "foo-new-0", EvEpoch: 0, Payload: map[string]any{"ownerName": "foo", "workloadName": "job-foo-new"}},
		{Namespace: "ns1", PodName: "foo-nowl-0", EvEpoch: 0, Payload: map[string]any{"ownerName": "foo"}},
		{Namespace: "ns1", PodName: "unlinked-0", EvEpoch: 0, Payload: map[string]any{"ownerName": "unlinked", "workloadName": "job-unlinked-1"}},
		{Namespace: "ns1", PodName: "unlinked", EvEpoch: 0, Payload: map[string]any{"ownerName": "other", "workloadName": "job-other-1"}},
		{Namespace: "ns1", PodName: "foo", EvEpoch: 0, Payload: map[string]any{"ownerName": "other"}},
		{Namespace: "ns1", PodName: "pending", EvEpoch: 0, Payload: map[string]any{"ownerName": "other", "workloadName": "job-other-2"}},
		{Namespace: "ns1", PodName: "job-foo-old", EvEpoch: 0, Payload: map[string]any{"ownerName": "other"}},
	}
	qualEnr, _, err := FilterInitialRunningPods(nil, nil, FilterInitialRunningPodsOptions{
		T0Epoch:                       t0,
		EffectiveStartEpoch:           t0,
		NotAdmittedWorkflowNames:      []NamespaceNameKey{{Namespace: "ns1", Name: "pending"}},
		ExcludedWorkloadNames:         []NamespaceNameKey{{Namespace: "ns1", Name: "job-foo-old"}},
		ExcludedOwnerNames:            []NamespaceNameKey{{Namespace: "ns1", Name: "foo"}},
		ExcludedOwnerNamesAnyWorkload: []NamespaceNameKey{{Namespace: "ns1", Name: "unlinked"}},
		PodIncarnations:               enriched,
	})
	if err != nil {
		t.Fatalf("FilterInitialRunningPods(enriched): %v", err)
	}
	gotEnrNames := make([]string, 0, len(qualEnr))
	for _, p := range qualEnr {
		gotEnrNames = append(gotEnrNames, p.PodName)
	}
	wantEnr := "foo,foo-new-0,job-foo-old,pending,unlinked"
	if got := strings.Join(gotEnrNames, ","); got != wantEnr {
		t.Fatalf("enriched qualifying pods = %q, want %q", got, wantEnr)
	}
}

func TestPass9IterWorkflowPodTemplatesMulOverflow(t *testing.T) {
	huge := math.MaxInt/2 + 2
	cases := []struct {
		name   string
		kind   string
		obj    map[string]any
		podSet string
	}{
		{
			name:   "JobSet",
			kind:   "JobSet",
			podSet: "rj",
			obj: map[string]any{
				"spec": map[string]any{
					"replicatedJobs": []any{
						map[string]any{
							"name":     "rj",
							"replicas": huge,
							"template": map[string]any{"spec": map[string]any{"parallelism": 4}},
						},
					},
				},
			},
		},
		{
			name:   "LWSWorkerOnly",
			kind:   "LeaderWorkerSet",
			podSet: "main",
			obj: map[string]any{
				"spec": map[string]any{
					"replicas":             huge,
					"leaderWorkerTemplate": map[string]any{"size": 4},
				},
			},
		},
		{
			name:   "LWSWithLeader",
			kind:   "LeaderWorkerSet",
			podSet: "worker",
			obj: map[string]any{
				"spec": map[string]any{
					"replicas": huge,
					"leaderWorkerTemplate": map[string]any{
						"size":           4,
						"leaderTemplate": map[string]any{"spec": map[string]any{}},
					},
				},
			},
		},
		{
			name:   "RayCluster",
			kind:   "RayCluster",
			podSet: "wg",
			obj: map[string]any{
				"spec": map[string]any{
					"workerGroupSpecs": []any{
						map[string]any{"groupName": "wg", "replicas": huge, "numOfHosts": 4},
					},
				},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			found := false
			for _, tpl := range IterWorkflowPodTemplates(tc.obj, tc.kind) {
				if tpl.PodSetName == tc.podSet {
					found = true
					if tpl.Replicas != math.MaxInt {
						t.Fatalf("%s/%s Replicas = %d, want math.MaxInt (%d)", tc.name, tc.podSet, tpl.Replicas, math.MaxInt)
					}
				}
			}
			if !found {
				t.Fatalf("podSet %q not found for %s", tc.podSet, tc.name)
			}
		})
	}
}
