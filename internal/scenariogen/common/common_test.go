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
	"bytes"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPyFormatG(t *testing.T) {
	cases := []struct {
		in   float64
		want string
	}{
		{0.0, "0"},
		{1.0, "1"},
		{12.0, "12"},
		{12.5, "12.5"},
		{12.3456789, "12.3457"},
		{-12.3456789, "-12.3457"},
		{123456.0, "123456"},
		{1234567.0, "1.23457e+06"},
		{0.0001, "0.0001"},
		{0.00001, "1e-05"},
		{864000.0, "864000"},
	}
	for _, tc := range cases {
		if got := PyFormatG(tc.in); got != tc.want {
			t.Errorf("PyFormatG(%.17g) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestRoundDecimal(t *testing.T) {
	cases := []struct {
		in     float64
		digits int
		want   float64
	}{
		{0.5, 0, 0.0},
		{1.5, 0, 2.0},
		{2.5, 0, 2.0},
		{3.5, 0, 4.0},
		{-0.5, 0, 0.0},
		{-1.5, 0, -2.0},
		{-2.5, 0, -2.0},
		{1.2344, 3, 1.234},
		{1.2346, 3, 1.235},
		{1.25, 1, 1.2},
		{1.75, 1, 1.8},
		{2.25, 1, 2.2},
		{2.75, 1, 2.8},
		{0.0, 3, 0.0},
	}
	for _, tc := range cases {
		if got := RoundDecimal(tc.in, tc.digits); got != tc.want {
			t.Errorf("RoundDecimal(%.17g, %d) = %.17g, want %.17g", tc.in, tc.digits, got, tc.want)
		}
	}
}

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
		{"non_utc_converted", nonUTC, 1.25, "2026-09-01T00:00:01.250000Z"},
		{"positive_fractional", base, 36.042, "2026-09-01T00:00:36.042000Z"},
		{"negative_integer", base, -10.0, "2026-08-31T23:59:50Z"},
		{"negative_quarter_sec", base, -0.25, "2026-08-31T23:59:59.750000Z"},
		{"negative_one_and_half", base, -1.5, "2026-08-31T23:59:58.500000Z"},
		{"half_us_tie_even_zero", base, 0.5 / 1_000_000, "2026-09-01T00:00:00Z"},
		{"half_us_tie_odd_to_two", base, 1.5 / 1_000_000, "2026-09-01T00:00:00.000002Z"},
		{"half_us_tie_even_two", base, 2.5 / 1_000_000, "2026-09-01T00:00:00.000002Z"},
		{"negative_half_us_tie_zero", base, -0.5 / 1_000_000, "2026-09-01T00:00:00Z"},
		{"negative_half_us_tie_two", base, -1.5 / 1_000_000, "2026-08-31T23:59:59.999998Z"},
		{"carry_positive_second", base, 0.9999999, "2026-09-01T00:00:01Z"},
		{"carry_negative_second", base, -0.9999999, "2026-08-31T23:59:59Z"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := FmtTSOffset(tc.base, tc.offset); got != tc.want {
				t.Fatalf("FmtTSOffset(%v, %.17g) = %q, want %q", tc.base, tc.offset, got, tc.want)
			}
		})
	}
}

func TestAppendPyJSONString(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"plain_ascii_and_html", "a<b&c>d", `"a<b&c>d"`},
		{"quotes_and_backslash", `say "hi" \ bye`, `"say \"hi\" \\ bye"`},
		{"named_control_escapes", "\b\f\n\r\t", `"\b\f\n\r\t"`},
		{"low_control_chars", "\x00\x01\x1f", `"\u0000\u0001\u001f"`},
		{"bmp_non_ascii", "café—中", `"caf\u00e9\u2014\u4e2d"`},
		{"non_bmp_surrogates", "😀𝄞", `"\ud83d\ude00\ud834\udd1e"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			appendPyJSONString(&buf, tc.in)
			if got := buf.String(); got != tc.want {
				t.Fatalf("appendPyJSONString(%q) = %s, want %s", tc.in, got, tc.want)
			}
		})
	}
}

func TestFormatJSONLValueTypes(t *testing.T) {
	var nilObj *OrderedObj
	var nilStrs []string
	var nilObjs []OrderedObj
	var nilAny []any
	sub := Obj(K("nested", true))

	rec := Obj(
		K("nilVal", nil),
		K("nilObj", nilObj),
		K("ptrObj", &sub),
		K("boolFalse", false),
		K("i", int(-3)),
		K("i32", int32(7)),
		K("i64", int64(42)),
		K("u", uint(9)),
		K("u64", uint64(100)),
		K("f64", float64(5.0)),
		K("pyf", PyFloat(2.5)),
		K("nilStrs", nilStrs),
		K("strs", []string{"x", "😀"}),
		K("nilObjs", nilObjs),
		K("objs", []OrderedObj{Obj(K("k", 1))}),
		K("nilAny", nilAny),
		K("anySlice", []any{nil, "s", 3}),
	)

	got, err := FormatJSONL([]OrderedObj{rec})
	if err != nil {
		t.Fatalf("FormatJSONL: %v", err)
	}
	want := `{"nilVal":null,"nilObj":null,"ptrObj":{"nested":true},"boolFalse":false,"i":-3,"i32":7,"i64":42,"u":9,"u64":100,"f64":5.0,"pyf":2.5,"nilStrs":null,"strs":["x","\ud83d\ude00"],"nilObjs":null,"objs":[{"k":1}],"nilAny":null,"anySlice":[null,"s",3]}` + "\n"
	if got != want {
		t.Fatalf("FormatJSONL =\n  %s\nwant\n  %s", got, want)
	}

	if _, err := FormatJSONL([]OrderedObj{Obj(K("bad", PyFloat(math.NaN())))}); err == nil {
		t.Fatalf("expected error marshaling NaN PyFloat")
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
