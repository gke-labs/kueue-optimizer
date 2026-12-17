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
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestPyRandGoldenCPython313(t *testing.T) {
	r := NewPyRand(20261203)
	wantU32 := []uint32{3781886026, 539230937, 192042622, 3846563055, 751014178}
	for i, want := range wantU32 {
		if got := r.Uint32(); got != want {
			t.Fatalf("Uint32()[%d] = %d, want %d", i, got, want)
		}
	}

	r = NewPyRand(20261203)
	wantRand := []float64{
		0.8805389562662652,
		0.044713406977040626,
		0.17485911630308304,
		0.27103182903922163,
		0.0855910371502413,
	}
	for i, want := range wantRand {
		if got := r.Random(); got != want {
			t.Fatalf("Random()[%d] = %.17g, want %.17g", i, got, want)
		}
	}

	ns := []int{1, 2, 3, 17, 36, 1000}
	wantRB := []int{0, 0, 0, 13, 28, 706}
	for i, n := range ns {
		if got := r.RandBelow(n); got != wantRB[i] {
			t.Fatalf("RandBelow(%d) = %d, want %d", n, got, wantRB[i])
		}
	}

	s := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}
	Shuffle(r, s)
	wantShuffle := []int{8, 0, 5, 3, 9, 7, 1, 4, 6, 2}
	if !reflect.DeepEqual(s, wantShuffle) {
		t.Fatalf("Shuffle = %v, want %v", s, wantShuffle)
	}

	if got, want := r.Uniform(180.0, 19800.0), 12761.541831405477; got != want {
		t.Fatalf("Uniform = %.17g, want %.17g", got, want)
	}
	if got, want := r.NormalVariate(0.0, 1.0), -0.1460539786167035; got != want {
		t.Fatalf("NormalVariate = %.17g, want %.17g", got, want)
	}
	// math.Exp / math.Log may differ by 1 ULP between Go's pure-Go math and glibc libm.
	gotLogNorm := r.LognormVariate(math.Log(2350), 0.52)
	wantLogNorm := 3335.4776112981053
	if ulpDiff := int64(math.Float64bits(gotLogNorm)) - int64(math.Float64bits(wantLogNorm)); ulpDiff < -1 || ulpDiff > 1 {
		t.Fatalf("LognormVariate = %.17g, want %.17g (ULP diff=%d)", gotLogNorm, wantLogNorm, ulpDiff)
	}

	pop := []string{"a", "b", "c", "d"}
	weights := []float64{0.15, 0.20, 0.25, 0.40}
	wantChoices := []string{"d", "d", "c", "a", "c", "a"}
	for i, want := range wantChoices {
		if got := ChoicesOne(r, pop, weights); got != want {
			t.Fatalf("ChoicesOne[%d] = %q, want %q", i, got, want)
		}
	}
}

func TestOrderedObjSemanticsAndJSONL(t *testing.T) {
	o := Obj(K("b", 1), K("a", PyFloat(10.0)), K("c", "x<y>&z"))
	o.Set("b", 2)
	o.Merge(Obj(K("d", PyFloat(2.5)), K("a", PyFloat(300.0))))
	got, err := FormatJSONL([]OrderedObj{o})
	if err != nil {
		t.Fatalf("FormatJSONL: %v", err)
	}
	want := "{\"b\":2,\"a\":300.0,\"c\":\"x<y>&z\",\"d\":2.5}\n"
	if got != want {
		t.Fatalf("FormatJSONL = %q, want %q", got, want)
	}

	empty, err := FormatJSONL(nil)
	if err != nil || empty != "" {
		t.Fatalf("empty FormatJSONL = (%q, %v), want (\"\", nil)", empty, err)
	}

	cloned := o.DeepClone()
	cloned.Delete("c")
	if !o.Has("c") || cloned.Has("c") {
		t.Fatalf("DeepClone/Delete mutated original")
	}
}

func TestBuildersDetUIDTimestampsAndNode(t *testing.T) {
	if got, want := DetUID("sample-scrape:node:tpu-node-000"), "828d9667-a19b-37d4-20e6-d674f28cb475"; got != want {
		t.Fatalf("DetUID = %q, want %q", got, want)
	}

	base := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	if got, want := FmtTS(base, 0), "2026-09-01T00:00:00Z"; got != want {
		t.Fatalf("FmtTS(0) = %q, want %q", got, want)
	}
	if got, want := FmtTS(base, 36.042), "2026-09-01T00:00:36.042000Z"; got != want {
		t.Fatalf("FmtTS(36.042) = %q, want %q", got, want)
	}
	if got, want := FmtTS(base, -5.0), "2026-09-01T00:00:00Z"; got != want {
		t.Fatalf("FmtTS(-5) = %q, want %q", got, want)
	}
	if got, want := FmtTSOffset(base, -10.0), "2026-08-31T23:59:50Z"; got != want {
		t.Fatalf("FmtTSOffset(-10) = %q, want %q", got, want)
	}

	cfg := MakeKueueConfiguration(KueueConfigOptions{
		FairSharingStrategies: []string{"LessThanOrEqualToFinalShare"},
		FeatureGates:          Obj(K("TASFailedNodeReplacement", true)),
	})
	cfgJSON, err := cfg.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON cfg: %v", err)
	}
	wantCfg := `{"apiVersion":"config.kueue.x-k8s.io/v1beta2","kind":"Configuration","fairSharing":{"preemptionStrategies":["LessThanOrEqualToFinalShare"]},"featureGates":{"TASFailedNodeReplacement":true}}`
	if string(cfgJSON) != wantCfg {
		t.Fatalf("MakeKueueConfiguration = %s, want %s", cfgJSON, wantCfg)
	}

	tmp := filepath.Join(t.TempDir(), "sub", "out.txt")
	written, err := WriteTextIfChanged(tmp, "hello\n")
	if err != nil || !written {
		t.Fatalf("WriteTextIfChanged(1) = (%v, %v), want (true, nil)", written, err)
	}
	written, err = WriteTextIfChanged(tmp, "hello\n")
	if err != nil || written {
		t.Fatalf("WriteTextIfChanged(2) = (%v, %v), want (false, nil)", written, err)
	}
}
