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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMapSliceAndScalarAccessors(t *testing.T) {
	// AsMap
	srcMap := map[string]any{"a": 1}
	if got := AsMap(srcMap); got["a"] != 1 {
		t.Errorf("AsMap(map[string]any) = %v", got)
	}
	if got := AsMap(map[string]string{"k": "v"}); !reflect.DeepEqual(got, map[string]any{"k": "v"}) {
		t.Errorf("AsMap(map[string]string) = %v", got)
	}
	if got := AsMap(map[string]string(nil)); got != nil {
		t.Errorf("AsMap(nil map[string]string) = %v, want nil", got)
	}
	ord := Obj(K("x", 10), K("y", "z"))
	if got := AsMap(*ord); !reflect.DeepEqual(got, map[string]any{"x": 10, "y": "z"}) {
		t.Errorf("AsMap(OrderedObj) = %v", got)
	}
	if got := AsMap(ord); !reflect.DeepEqual(got, map[string]any{"x": 10, "y": "z"}) {
		t.Errorf("AsMap(*OrderedObj) = %v", got)
	}
	if got := AsMap((*OrderedObj)(nil)); got != nil {
		t.Errorf("AsMap(nil *OrderedObj) = %v, want nil", got)
	}
	if got := AsMap("nope"); got != nil {
		t.Errorf("AsMap(string) = %v, want nil", got)
	}

	// AsSlice
	if got := AsSlice([]any{"a", 2}); len(got) != 2 || got[0] != "a" {
		t.Errorf("AsSlice([]any) = %v", got)
	}
	if got := AsSlice([]map[string]any{{"a": 1}}); len(got) != 1 {
		t.Errorf("AsSlice([]map[string]any) = %v", got)
	}
	if got := AsSlice([]string{"x", "y"}); !reflect.DeepEqual(got, []any{"x", "y"}) {
		t.Errorf("AsSlice([]string) = %v", got)
	}
	if got := AsSlice([]string(nil)); got != nil {
		t.Errorf("AsSlice(nil []string) = %v, want nil", got)
	}
	if got := AsSlice(42); got != nil {
		t.Errorf("AsSlice(int) = %v, want nil", got)
	}

	// AsString (strictly string-only) vs AnyToString
	if AsString("hello") != "hello" || AsString(123) != "" || AsString(true) != "" || AsString(nil) != "" {
		t.Errorf("AsString failed string-only semantics")
	}
	if AnyToString("hello") != "hello" || AnyToString(123) != "123" || AnyToString(nil) != "" {
		t.Errorf("AnyToString failed")
	}

	// AsInt / AsInt64
	intValid := []struct {
		in   any
		want int64
	}{
		{int(7), 7},
		{int8(-2), -2},
		{int16(16), 16},
		{int32(32), 32},
		{int64(64), 64},
		{uint(5), 5},
		{uint8(8), 8},
		{uint16(16), 16},
		{uint32(32), 32},
		{uint64(99), 99},
		{float32(3.0), 3},
		{float64(42.0), 42},
		{PyFloat(15), 15},
		{json.Number("1234"), 1234},
		{json.Number("12.0"), 12},
	}
	for _, tc := range intValid {
		got64, ok64 := AsInt64(tc.in)
		got, ok := AsInt(tc.in)
		if !ok64 || got64 != tc.want || !ok || int64(got) != tc.want {
			t.Errorf("AsInt/AsInt64(%T %v) = (%d,%v)/(%d,%v), want %d", tc.in, tc.in, got, ok, got64, ok64, tc.want)
		}
	}
	intInvalid := []any{nil, true, false, "42", math.NaN(), math.Inf(1), math.Inf(-1), uint64(math.MaxUint64), float64(1e30), json.Number("bad")}
	for _, in := range intInvalid {
		if _, ok := AsInt64(in); ok {
			t.Errorf("AsInt64(%T %v) expected false", in, in)
		}
		if _, ok := AsInt(in); ok {
			t.Errorf("AsInt(%T %v) expected false", in, in)
		}
	}

	// AsFloat64 / AsFloat64Finite
	if f, ok := AsFloat64(json.Number("3.25")); !ok || f != 3.25 {
		t.Errorf("AsFloat64(json.Number) = (%v, %v)", f, ok)
	}
	if f, ok := AsFloat64Finite(uint32(8)); !ok || f != 8.0 {
		t.Errorf("AsFloat64Finite(uint32) = (%v, %v)", f, ok)
	}
	for _, bad := range []any{nil, true, false, "3.14", math.NaN(), math.Inf(1), math.Inf(-1), json.Number("NaN")} {
		if _, ok := AsFloat64(bad); ok {
			t.Errorf("AsFloat64(%T %v) expected false", bad, bad)
		}
		if _, ok := AsFloat64Finite(bad); ok {
			t.Errorf("AsFloat64Finite(%T %v) expected false", bad, bad)
		}
	}

	// AsBool
	if b, ok := AsBool(true); !ok || !b {
		t.Errorf("AsBool(true) = (%v, %v)", b, ok)
	}
	if _, ok := AsBool("true"); ok {
		t.Errorf("AsBool(string) expected false")
	}

	// SliceOfMaps
	som1 := SliceOfMaps([]any{map[string]any{"k": 1}, "skip", nil, map[string]string{"k": "2"}})
	if len(som1) != 2 || som1[0]["k"] != 1 || som1[1]["k"] != "2" {
		t.Errorf("SliceOfMaps([]any) = %+v", som1)
	}
	som2 := SliceOfMaps([]map[string]any{{"a": 1}, nil, {"b": 2}})
	if len(som2) != 2 || som2[1]["b"] != 2 {
		t.Errorf("SliceOfMaps([]map) = %+v", som2)
	}
	if SliceOfMaps("nope") != nil {
		t.Errorf("SliceOfMaps(string) expected nil")
	}

	// StringMap
	origSM := map[string]string{"a": "1"}
	clonedSM := StringMap(origSM)
	clonedSM["a"] = "mutated"
	if origSM["a"] != "1" {
		t.Errorf("StringMap aliased input map[string]string")
	}
	fromAny := StringMap(map[string]any{"s": "val", "n": 42, "nil": nil, "empty": ""})
	wantSM := map[string]string{"s": "val", "n": "42", "empty": ""}
	if !reflect.DeepEqual(fromAny, wantSM) {
		t.Errorf("StringMap(map[string]any) = %+v, want %+v", fromAny, wantSM)
	}
	if StringMap(nil) != nil || StringMap(123) != nil {
		t.Errorf("StringMap invalid inputs expected nil")
	}

	// EnsureMap + Meta helpers
	root := map[string]any{}
	meta := EnsureMap(root, "metadata")
	meta["name"] = "wl-1"
	meta["namespace"] = "team-a"
	EnsureMap(meta, "labels")["app"] = "train"
	EnsureMap(meta, "annotations")["note"] = "ok"
	if MetaName(root) != "wl-1" || MetaNamespace(root) != "team-a" ||
		AsString(MetaLabels(root)["app"]) != "train" || AsString(MetaAnnotations(root)["note"]) != "ok" {
		t.Errorf("Meta helpers returned unexpected values on %+v", root)
	}
	if MetaName(nil) != "" || MetaNamespace(nil) != "" || MetaLabels(nil) != nil || MetaAnnotations(nil) != nil {
		t.Errorf("Meta helpers on nil should return zero values")
	}

	// SortedKeys
	if got := SortedKeys(map[string]int{"c": 3, "a": 1, "b": 2}); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("SortedKeys = %v", got)
	}
}

func TestDeepCopyAndComputeMedian(t *testing.T) {
	if DeepCopyMap(nil) != nil || DeepCopySlice(nil) != nil || DeepCopy(nil) != nil {
		t.Fatalf("DeepCopy should preserve nil")
	}
	orig := map[string]any{
		"nested": map[string]any{"arr": []any{map[string]any{"k": "v"}}},
		"strMap": map[string]string{"a": "b"},
		"strs":   []string{"x", "y"},
		"ord":    *Obj(K("inner", []any{"p"})),
	}
	cp := DeepCopyMap(orig)
	cp["nested"].(map[string]any)["arr"].([]any)[0].(map[string]any)["k"] = "changed"
	cp["strMap"].(map[string]string)["a"] = "changed"
	cp["strs"].([]string)[0] = "changed"
	ordCp := cp["ord"].(OrderedObj)
	v, _ := ordCp.Get("inner")
	v.([]any)[0] = "changed"

	if orig["nested"].(map[string]any)["arr"].([]any)[0].(map[string]any)["k"] != "v" ||
		orig["strMap"].(map[string]string)["a"] != "b" ||
		orig["strs"].([]string)[0] != "x" {
		t.Fatalf("DeepCopyMap did not isolate nested mutations")
	}
	origOrdV, _ := orig["ord"].(OrderedObj).Get("inner")
	if origOrdV.([]any)[0] != "p" {
		t.Fatalf("DeepCopyMap did not isolate nested OrderedObj mutations")
	}

	// ComputeMedian
	if ComputeMedian(nil) != 0 {
		t.Errorf("ComputeMedian(nil) expected 0")
	}
	if ComputeMedian([]float64{9}) != 9 {
		t.Errorf("ComputeMedian(single) expected 9")
	}
	in := []float64{30, 10, 20}
	if got := ComputeMedian(in); got != 20 {
		t.Errorf("ComputeMedian(odd) = %v, want 20", got)
	}
	if !slices.Equal(in, []float64{30, 10, 20}) {
		t.Errorf("ComputeMedian mutated input slice: %v", in)
	}
	if got := ComputeMedian([]float64{40, 10, 30, 20}); got != 25 {
		t.Errorf("ComputeMedian(even) = %v, want 25", got)
	}
}

func TestRunBoundedAndSleepContext(t *testing.T) {
	ctx := context.Background()

	// Empty and single-item paths.
	if err := RunBounded(ctx, []int{}, 4, func(context.Context, int) error {
		t.Fatal("should not invoke fn on empty slice")
		return nil
	}); err != nil {
		t.Fatalf("empty RunBounded: %v", err)
	}

	// Concurrency ceiling on healthy items.
	items := []int{0, 1, 2, 3, 4, 5, 6, 7}
	var inFlight, maxInFlight atomic.Int32
	if err := RunBounded(ctx, items, 3, func(_ context.Context, _ int) error {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
		inFlight.Add(-1)
		return nil
	}); err != nil {
		t.Fatalf("healthy RunBounded returned error: %v", err)
	}
	if maxInFlight.Load() > 3 {
		t.Errorf("max concurrency = %d, exceeded maxWorkers=3", maxInFlight.Load())
	}

	// Sequential fail-fast stops on first failure.
	var seqCalls atomic.Int32
	seqErr := RunBounded(ctx, []int{0, 1, 2, 3}, 1, func(_ context.Context, n int) error {
		seqCalls.Add(1)
		if n == 1 {
			return fmt.Errorf("seq-err-%d", n)
		}
		return nil
	})
	if seqErr == nil || seqErr.Error() != "seq-err-1" || seqCalls.Load() != 2 {
		t.Fatalf("sequential fail-fast: err=%v calls=%d, want seq-err-1 and 2 calls", seqErr, seqCalls.Load())
	}

	// Concurrent fail-fast cancels in-flight context and skips remaining items.
	var concCalls atomic.Int32
	failFastErr := RunBounded(ctx, make([]int, 100), 2, func(runCtx context.Context, _ int) error {
		n := concCalls.Add(1)
		if n == 1 {
			return errors.New("boom-first")
		}
		<-runCtx.Done()
		return runCtx.Err()
	})
	if failFastErr == nil || !strings.Contains(failFastErr.Error(), "boom-first") {
		t.Fatalf("concurrent fail-fast err = %v, want boom-first", failFastErr)
	}
	if strings.Contains(failFastErr.Error(), context.Canceled.Error()) {
		t.Errorf("secondary context.Canceled from internal fail-fast should be filtered out, got: %v", failFastErr)
	}
	if concCalls.Load() >= 10 {
		t.Errorf("fail-fast ran too many items: %d", concCalls.Load())
	}

	// Deterministic error order + cap at maxBoundedJoinedErrors when >5 workers fail simultaneously.
	const simultaneous = 8
	readyCh := make(chan struct{})
	var arrived atomic.Int32
	capErr := RunBounded(ctx, []int{0, 1, 2, 3, 4, 5, 6, 7}, simultaneous, func(_ context.Context, n int) error {
		if arrived.Add(1) == simultaneous {
			close(readyCh)
		}
		<-readyCh
		return fmt.Errorf("err-%d", n)
	})
	if capErr == nil {
		t.Fatal("expected capped error from RunBounded")
	}
	errStr := capErr.Error()
	idx0, idx4 := strings.Index(errStr, "err-0"), strings.Index(errStr, "err-4")
	if idx0 < 0 || idx4 < 0 || idx0 >= idx4 {
		t.Errorf("expected deterministic ordering err-0 before err-4, got: %q", errStr)
	}
	if !strings.Contains(errStr, "... and 3 more error(s)") {
		t.Errorf("expected capped error suffix '... and 3 more error(s)', got: %q", errStr)
	}
	if strings.Contains(errStr, "err-7") {
		t.Errorf("expected err-7 to be omitted by cap, got: %q", errStr)
	}

	// Context cancellation in RunBounded.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	cancelErr := RunBounded(cancelCtx, []int{1, 2, 3}, 2, func(context.Context, int) error {
		return nil
	})
	if !errors.Is(cancelErr, context.Canceled) {
		t.Errorf("expected context.Canceled from RunBounded, got %v", cancelErr)
	}

	// SleepContext.
	if err := SleepContext(ctx, 0); err != nil {
		t.Errorf("SleepContext(0) = %v", err)
	}
	if err := SleepContext(ctx, time.Millisecond); err != nil {
		t.Errorf("SleepContext(1ms) = %v", err)
	}
	if err := SleepContext(cancelCtx, time.Second); !errors.Is(err, context.Canceled) {
		t.Errorf("SleepContext(cancelled) = %v, want context.Canceled", err)
	}
}

func TestIsFailedFinishCondition(t *testing.T) {
	failedCases := []struct {
		reason string
		msg    string
	}{
		{"Failed", ""},
		{"BackoffLimitExceeded", "Job reached backoff limit"},
		{"OwnerNotFound", ""},
		{"OutOfSync", ""},
		{"DeadlineExceeded", ""},
		{"PodFailurePolicy", ""},
		{"", "Pod failed due to OOM"},
		{"", "3 pods failed, 1 succeeded"},
		{"", "execution timed out: timeout"},
		{"", "request aborted by controller"},
		{"", "job cancelled by user"},
		{"", "unexpected error occurred"},
		{"", "pods succeeded: 0/4"},
		{"Succeeded", "Job finished; pods succeeded: 0/2"},
	}
	for _, tc := range failedCases {
		if !IsFailedFinishCondition(tc.reason, tc.msg) {
			t.Errorf("IsFailedFinishCondition(%q, %q) = false, want true", tc.reason, tc.msg)
		}
	}

	okCases := []struct {
		reason string
		msg    string
	}{
		{"Succeeded", "Job finished successfully"},
		{"Succeeded", "4 pods succeeded, 0 failed"},
		{"JobFinished", "Completed with 0 failed pods"},
		{"JobFinished", "Summary: failed=0, succeeded=8"},
		{"JobFinished", "Summary: failed: 0, succeeded: 8"},
		{"", ""},
	}
	for _, tc := range okCases {
		if IsFailedFinishCondition(tc.reason, tc.msg) {
			t.Errorf("IsFailedFinishCondition(%q, %q) = true, want false", tc.reason, tc.msg)
		}
	}
}

func TestK8sConditionOrderOwnerAndJobSetDedupHelpers(t *testing.T) {
	cq := map[string]any{
		"kind":     "ClusterQueue",
		"metadata": map[string]any{"name": "cq1"},
		"status": map[string]any{
			"conditions": []any{
				map[string]any{"type": "Active", "status": "False", "reason": "FlavorNotFound", "message": "missing rf1"},
			},
		},
	}
	if GetCondition(cq, "Active") == nil || GetCondition(cq, "Missing") != nil {
		t.Fatalf("GetCondition mismatch")
	}
	if HasConditionTrue(cq, "Active") || !HasConditionStatus(cq, "Active", "False") {
		t.Fatalf("HasConditionTrue/HasConditionStatus mismatch")
	}
	if got := SummarizeObjectCondition(cq, "Active"); got != "status=False, reason=FlavorNotFound, message=missing rf1" {
		t.Errorf("SummarizeObjectCondition = %q", got)
	}
	if got := SummarizeObjectCondition(cq, "Ready"); got != "Ready condition not yet reported" {
		t.Errorf("SummarizeObjectCondition(absent) = %q", got)
	}
	if got := SummarizeObjectCondition(nil, "Active"); got != "missing" {
		t.Errorf("SummarizeObjectCondition(nil) = %q", got)
	}

	// OrderNamespacesFirst
	docs := []map[string]any{
		{"kind": "ConfigMap", "metadata": map[string]any{"name": "cm1"}},
		{"kind": "Namespace", "metadata": map[string]any{"name": "ns1"}},
		{"kind": "Pod", "metadata": map[string]any{"name": "p1"}},
		{"kind": "Namespace", "metadata": map[string]any{"name": "ns2"}},
	}
	ordered := OrderNamespacesFirst(docs)
	gotNames := []string{MetaName(ordered[0]), MetaName(ordered[1]), MetaName(ordered[2]), MetaName(ordered[3])}
	if !slices.Equal(gotNames, []string{"ns1", "ns2", "cm1", "p1"}) {
		t.Errorf("OrderNamespacesFirst = %v", gotNames)
	}

	// OwnerRefNames & JobSet Workload deduplication
	jsWL := map[string]any{
		"metadata": map[string]any{
			"name":      "jobset-js1-abc",
			"namespace": "ai",
			"ownerReferences": []any{
				map[string]any{"kind": "JobSet", "name": "js1"},
			},
		},
	}
	childByMeta := map[string]any{
		"metadata": map[string]any{
			"name":      "job-js1-worker-0",
			"namespace": "ai",
			"labels":    map[string]any{"jobset.sigs.k8s.io/jobset-name": "js1"},
			"ownerReferences": []any{
				map[string]any{"kind": "Job", "name": "js1-worker-0"},
			},
		},
	}
	childByPodSetTpl := map[string]any{
		"metadata": map[string]any{
			"name":      "job-js1-worker-1",
			"namespace": "ai",
			"ownerReferences": []any{
				map[string]any{"kind": "Job", "name": "js1-worker-1"},
			},
		},
		"spec": map[string]any{
			"podSets": []any{
				map[string]any{
					"name": "main",
					"template": map[string]any{
						"metadata": map[string]any{
							"labels": map[string]any{"jobset.sigs.k8s.io/jobset-name": "js1"},
						},
					},
				},
			},
		},
	}
	otherNSChild := map[string]any{
		"metadata": map[string]any{
			"name":      "job-js1-other-ns",
			"namespace": "other",
			"labels":    map[string]any{"jobset.sigs.k8s.io/jobset-name": "js1"},
		},
	}

	if got := OwnerRefNames(jsWL, "JobSet"); !slices.Equal(got, []string{"js1"}) {
		t.Errorf("OwnerRefNames(JobSet) = %v", got)
	}
	if len(OwnerRefNames(jsWL, "Job")) != 0 || !HasOwnerRefKind(jsWL, "JobSet") || HasOwnerRefKind(jsWL, "Job") {
		t.Errorf("OwnerRef helpers failed")
	}

	jsSet := BuildJobSetWorkloadNamespaceSet([]map[string]any{jsWL, childByMeta, childByPodSetTpl, otherNSChild})
	if !jsSet[NamespaceNameKey{Namespace: "ai", Name: "js1"}] || len(jsSet) != 1 {
		t.Fatalf("BuildJobSetWorkloadNamespaceSet = %+v", jsSet)
	}
	if IsChildJobWorkloadOfTrackedJobSet(jsWL, jsSet) {
		t.Errorf("parent JobSet Workload must not be treated as child")
	}
	if !IsChildJobWorkloadOfTrackedJobSet(childByMeta, jsSet) {
		t.Errorf("child Workload with metadata.labels should be detected")
	}
	if !IsChildJobWorkloadOfTrackedJobSet(childByPodSetTpl, jsSet) {
		t.Errorf("child Workload with podSet template label should be detected")
	}
	if IsChildJobWorkloadOfTrackedJobSet(otherNSChild, jsSet) {
		t.Errorf("Workload in different namespace must not match")
	}
}
