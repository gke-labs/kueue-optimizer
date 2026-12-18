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

package common

import (
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestFmtTSOffsetEdgeCases(t *testing.T) {
	base := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	nonUTC := time.Date(2026, 9, 1, 2, 0, 0, 0, time.FixedZone("UTC+2", 2*3600))

	cases := []struct {
		name   string
		base   time.Time
		offset float64
		want   string
	}{
		{"zero", base, 0.0, "2026-09-01T00:00:00Z"},
		{"non_utc_converted", nonUTC, 1.25, "2026-09-01T00:00:01.25Z"},
		{"positive_fractional", base, 36.042, "2026-09-01T00:00:36.042Z"},
		{"negative_integer", base, -10.0, "2026-08-31T23:59:50Z"},
		{"negative_quarter_sec", base, -0.25, "2026-08-31T23:59:59.75Z"},
		{"negative_one_and_half", base, -1.5, "2026-08-31T23:59:58.5Z"},
		{"carry_positive_second", base, 0.9999999999, "2026-09-01T00:00:01Z"},
		{"carry_negative_second", base, -0.9999999999, "2026-08-31T23:59:59Z"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := FmtTSOffset(tc.base, tc.offset); got != tc.want {
				t.Fatalf("FmtTSOffset(%v, %.17g) = %q, want %q", tc.base, tc.offset, got, tc.want)
			}
		})
	}
	if got, want := FmtTS(base, -5.0), "2026-09-01T00:00:00Z"; got != want {
		t.Fatalf("FmtTS(-5) = %q, want %q", got, want)
	}
}

func TestJSONObjMethodsAndDeepClone(t *testing.T) {
	var zero JSONObj
	if zero.Has("a") || zero.GetString("a") != "" {
		t.Fatalf("zero JSONObj should be empty")
	}
	if _, ok := zero.GetInt("a"); ok {
		t.Fatalf("zero JSONObj.GetInt should return false")
	}
	if zero.Delete("a") {
		t.Fatalf("zero JSONObj.Delete should return false")
	}
	zero.Set("x", 42)
	if v, ok := zero.GetInt("x"); !ok || v != 42 {
		t.Fatalf("Set/GetInt on nil JSONObj = (%d, %v), want (42, true)", v, ok)
	}

	o := Obj(
		K("b", 1),
		K("a", 10.0),
		K("c", "x<y>&z"),
		K("nested", Obj(K("k", "v"))),
		K("items", []JSONObj{Obj(K("id", 1))}),
	)
	o.Set("b", 2)
	o.Merge(Obj(K("d", 2.5), K("a", 300.0)))

	if got := o.GetString("c"); got != "x<y>&z" {
		t.Fatalf("GetString(c) = %q, want %q", got, "x<y>&z")
	}
	if n, ok := o.GetObj("nested"); !ok || n.GetString("k") != "v" {
		t.Fatalf("GetObj(nested) = (%v, %v)", n, ok)
	}

	cloned := o.DeepClone()
	if !EqualOrderedObj(o, cloned) {
		t.Fatalf("EqualOrderedObj(o, cloned) = false, want true")
	}
	cloned.Delete("c")
	clonedNested, _ := cloned.GetObj("nested")
	clonedNested.Set("k", "mutated")
	clonedItems := cloned["items"].([]JSONObj)
	clonedItems[0].Set("id", 99)

	if !o.Has("c") || cloned.Has("c") {
		t.Fatalf("DeepClone/Delete mutated original")
	}
	origNested, _ := o.GetObj("nested")
	if origNested.GetString("k") != "v" {
		t.Fatalf("DeepClone mutated original nested map: %v", origNested)
	}
	origItems := o["items"].([]JSONObj)
	if id, _ := origItems[0].GetInt("id"); id != 1 {
		t.Fatalf("DeepClone mutated original slice item: %v", origItems)
	}
	if EqualOrderedObj(o, cloned) {
		t.Fatalf("EqualOrderedObj should be false after mutation")
	}

	plain := o.ToPlainMap()
	wantPlain := map[string]any{
		"a":      300.0,
		"b":      2,
		"c":      "x<y>&z",
		"d":      2.5,
		"nested": map[string]any{"k": "v"},
		"items":  []any{map[string]any{"id": 1}},
	}
	if !reflect.DeepEqual(plain, wantPlain) {
		t.Fatalf("ToPlainMap() =\n  %#v\nwant\n  %#v", plain, wantPlain)
	}
}

func TestFormatJSONLValueTypes(t *testing.T) {
	empty, err := FormatJSONL(nil)
	if err != nil || empty != "" {
		t.Fatalf("empty FormatJSONL = (%q, %v), want (\"\", nil)", empty, err)
	}

	var nilObj *JSONObj
	var nilStrs []string
	var nilObjs []JSONObj
	var nilAny []any
	sub := Obj(K("nested", true))

	rec := Obj(
		K("nilVal", nil),
		K("nilObj", nilObj),
		K("ptrObj", &sub),
		K("boolFalse", false),
		K("html", "a<b&c>d"),
		K("i", int(-3)),
		K("i32", int32(7)),
		K("i64", int64(42)),
		K("u", uint(9)),
		K("u64", uint64(100)),
		K("f64Int", float64(5.0)),
		K("f64Frac", float64(2.5)),
		K("nilStrs", nilStrs),
		K("strs", []string{"x", "😀"}),
		K("nilObjs", nilObjs),
		K("objs", []JSONObj{Obj(K("k", 1))}),
		K("nilAny", nilAny),
		K("anySlice", []any{nil, "s", 3}),
	)

	got, err := FormatJSONL([]JSONObj{rec})
	if err != nil {
		t.Fatalf("FormatJSONL: %v", err)
	}
	want := `{"anySlice":[null,"s",3],"boolFalse":false,"f64Frac":2.5,"f64Int":5,"html":"a<b&c>d","i":-3,"i32":7,"i64":42,"nilAny":null,"nilObj":null,"nilObjs":null,"nilStrs":null,"nilVal":null,"objs":[{"k":1}],"ptrObj":{"nested":true},"strs":["x","😀"],"u":9,"u64":100}` + "\n"
	if got != want {
		t.Fatalf("FormatJSONL =\n  %s\nwant\n  %s", got, want)
	}

	if _, err := FormatJSONL([]JSONObj{Obj(K("bad", math.NaN()))}); err == nil {
		t.Fatalf("expected error marshaling NaN float64")
	}
}

func TestBuildersDetUIDAndKueueConfig(t *testing.T) {
	if got, want := DetUID("sample-scrape:node:tpu-node-000"), "828d9667-a19b-37d4-20e6-d674f28cb475"; got != want {
		t.Fatalf("DetUID = %q, want %q", got, want)
	}

	cfg := MakeKueueConfiguration(KueueConfigOptions{
		FairSharingStrategies: []string{"LessThanOrEqualToFinalShare"},
		FeatureGates:          Obj(K("TASFailedNodeReplacement", true)),
	})
	got, err := FormatJSONL([]JSONObj{cfg})
	if err != nil {
		t.Fatalf("FormatJSONL cfg: %v", err)
	}
	wantCfg := `{"apiVersion":"config.kueue.x-k8s.io/v1beta2","fairSharing":{"preemptionStrategies":["LessThanOrEqualToFinalShare"]},"featureGates":{"TASFailedNodeReplacement":true},"kind":"Configuration"}` + "\n"
	if got != wantCfg {
		t.Fatalf("MakeKueueConfiguration =\n  %s\nwant\n  %s", got, wantCfg)
	}
}

func TestWriteTextIfChangedAtomicAndCleanup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested")
	target := filepath.Join(dir, "trace.json")

	written, err := WriteTextIfChanged(target, "line1\n")
	if err != nil || !written {
		t.Fatalf("first WriteTextIfChanged = (%v, %v), want (true, nil)", written, err)
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatalf("Stat(%s): %v", target, err)
	}
	if perm := info.Mode().Perm(); perm != 0o644 {
		t.Fatalf("file mode = %04o, want 0644", perm)
	}

	// Idempotent rewrite should be a no-op.
	written, err = WriteTextIfChanged(target, "line1\n")
	if err != nil || written {
		t.Fatalf("unchanged WriteTextIfChanged = (%v, %v), want (false, nil)", written, err)
	}

	// Updating content replaces atomically and leaves no temp files behind.
	written, err = WriteTextIfChanged(target, "line1\nline2\n")
	if err != nil || !written {
		t.Fatalf("update WriteTextIfChanged = (%v, %v), want (true, nil)", written, err)
	}
	raw, err := os.ReadFile(target)
	if err != nil || string(raw) != "line1\nline2\n" {
		t.Fatalf("ReadFile = (%q, %v), want (%q, nil)", string(raw), err, "line1\nline2\n")
	}
	assertNoTempFiles(t, dir)

	// Error path (target is an existing directory) must fail and remove the temp file.
	dirTarget := filepath.Join(dir, "existing-dir")
	if err := os.MkdirAll(dirTarget, 0o755); err != nil {
		t.Fatal(err)
	}
	written, err = WriteTextIfChanged(dirTarget, "cannot-overwrite-dir")
	if err == nil || written {
		t.Fatalf("WriteTextIfChanged on dir = (%v, %v), want (false, non-nil err)", written, err)
	}
	assertNoTempFiles(t, dir)
}

func TestWriteFilesSorted(t *testing.T) {
	base := t.TempDir()
	files := map[string]string{
		"b/file2.txt": "two\n",
		"a/file1.txt": "one\n",
		"root.txt":    "root\n",
	}
	n, err := WriteFilesSorted(base, files)
	if err != nil || n != 3 {
		t.Fatalf("WriteFilesSorted(1) = (%d, %v), want (3, nil)", n, err)
	}
	n, err = WriteFilesSorted(base, files)
	if err != nil || n != 0 {
		t.Fatalf("WriteFilesSorted(2) = (%d, %v), want (0, nil)", n, err)
	}
	files["b/file2.txt"] = "two-updated\n"
	n, err = WriteFilesSorted(base, files)
	if err != nil || n != 1 {
		t.Fatalf("WriteFilesSorted(3) = (%d, %v), want (1, nil)", n, err)
	}
	got, err := os.ReadFile(filepath.Join(base, "b", "file2.txt"))
	if err != nil || string(got) != "two-updated\n" {
		t.Fatalf("ReadFile updated = (%q, %v), want (%q, nil)", string(got), err, "two-updated\n")
	}
}

func assertNoTempFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".tmp-") {
			t.Fatalf("leftover temporary file %q in %s", e.Name(), dir)
		}
	}
}

func TestMakeClusterQueueNeverDropsFieldsAcrossSpecOrders(t *testing.T) {
	for _, order := range []ClusterQueueSpecOrder{
		CQOrderDefault,
		CQOrderCohortBeforeResources,
		CQOrderAdmissionScopeBeforeResources,
		CQOrderCohortBeforePreemption,
	} {
		cq := MakeClusterQueue(ClusterQueueOptions{
			Name:              "cq-test",
			CohortName:        "coh-a",
			FairSharingWeight: "2",
			AdmissionChecks:   []string{"ac-1"},
			AdmissionMode:     "UsageBasedAdmissionFairSharing",
			SpecOrder:         order,
		})
		spec, _ := cq["spec"].(JSONObj)
		if spec["cohortName"] != "coh-a" {
			t.Errorf("order=%v dropped cohortName: %+v", order, spec)
		}
		if spec["fairSharing"] == nil {
			t.Errorf("order=%v dropped fairSharing: %+v", order, spec)
		}
		if spec["admissionChecksStrategy"] == nil {
			t.Errorf("order=%v dropped admissionChecksStrategy: %+v", order, spec)
		}
		if spec["admissionScope"] == nil {
			t.Errorf("order=%v dropped admissionScope: %+v", order, spec)
		}
	}
}
