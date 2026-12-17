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
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestContractParityWithScraper(t *testing.T) {
	scraperContract, err := os.ReadFile(filepath.Join("..", "..", "scraper", "contract.json"))
	if err != nil {
		t.Fatalf("failed to read ../../scraper/contract.json: %v", err)
	}
	if !bytes.Equal(ContractJSON, scraperContract) {
		t.Fatalf("pkg/schema/contract.json differs from ../../scraper/contract.json")
	}

	if ChamberInfraNamespace != "infra-pods" || DefaultNamespace != "default" {
		t.Fatalf("unexpected contract namespaces: infra=%q default=%q", ChamberInfraNamespace, DefaultNamespace)
	}
	if !SystemNamespaces["default"] || !SystemNamespaces["kube-system"] || SystemNamespaces["infra-pods"] {
		t.Fatalf("unexpected SystemNamespaces: %v", SystemNamespaces)
	}
	if !SatSystemNamespaces["infra-pods"] || !SatSystemNamespaces["kueue-system"] || SatSystemNamespaces["default"] {
		t.Fatalf("unexpected SatSystemNamespaces: %v", SatSystemNamespaces)
	}
	if len(ContractEventTypes) != 3 || !ContractEventTypes["New"] || !ContractEventTypes["Update"] || !ContractEventTypes["Deleted"] {
		t.Fatalf("unexpected ContractEventTypes: %v", ContractEventTypes)
	}
	if len(ContractExecutionEventTypes) != 3 || !ContractExecutionEventTypes["Admitted"] || !ContractExecutionEventTypes["PartialExecution"] || !ContractExecutionEventTypes["FullExecution"] {
		t.Fatalf("unexpected ContractExecutionEventTypes: %v", ContractExecutionEventTypes)
	}
	if len(ContractWorkloadStates) != 3 || len(ContractInterruptionReasons) != 8 || len(LeakedRuntimeAnnotations) != 11 {
		t.Fatalf("unexpected contract set sizes: states=%d reasons=%d annots=%d",
			len(ContractWorkloadStates), len(ContractInterruptionReasons), len(LeakedRuntimeAnnotations))
	}
	if len(Contract.PreservedSystemNamespaces()) != 7 {
		t.Fatalf("expected 7 preserved system namespaces, got %d", len(Contract.PreservedSystemNamespaces()))
	}
	if len(Contract.SystemNamespacesWithoutDefault()) != 6 {
		t.Fatalf("expected 6 system namespaces without default, got %d", len(Contract.SystemNamespacesWithoutDefault()))
	}
	if len(Contract.LeakedRuntimeAnnotationKeys()) != 11 {
		t.Fatalf("expected 11 leaked runtime annotation keys, got %d", len(Contract.LeakedRuntimeAnnotationKeys()))
	}
	if _, err := LoadSchemaContract([]byte("{bad-json")); err == nil {
		t.Fatalf("expected error on malformed contract JSON")
	}
}

func TestEnvAndValidationHelpers(t *testing.T) {
	t.Setenv("TEST_SCHEMA_STR", "  hello  ")
	t.Setenv("TEST_SCHEMA_BLANK", "   ")
	t.Setenv("TEST_SCHEMA_INT", " 42 ")
	t.Setenv("TEST_SCHEMA_BADINT", "abc")
	t.Setenv("TEST_SCHEMA_BOOL_T", "YES")
	t.Setenv("TEST_SCHEMA_BOOL_F", "off")

	if got := EnvStr("TEST_SCHEMA_STR", "def"); got != "hello" {
		t.Errorf("EnvStr = %q, want hello", got)
	}
	if got := EnvStr("TEST_SCHEMA_BLANK", "def"); got != "def" {
		t.Errorf("EnvStr blank = %q, want def", got)
	}
	if got := EnvStr("TEST_SCHEMA_UNSET", "def"); got != "def" {
		t.Errorf("EnvStr unset = %q, want def", got)
	}
	if got, err := EnvInt("TEST_SCHEMA_INT", 7); err != nil || got != 42 {
		t.Errorf("EnvInt = (%d, %v), want (42, nil)", got, err)
	}
	if got, err := EnvInt("TEST_SCHEMA_BLANK", 7); err != nil || got != 7 {
		t.Errorf("EnvInt blank = (%d, %v), want (7, nil)", got, err)
	}
	if _, err := EnvInt("TEST_SCHEMA_BADINT", 7); err == nil {
		t.Errorf("EnvInt expected error for non-integer")
	}
	if !EnvBool("TEST_SCHEMA_BOOL_T", false) || EnvBool("TEST_SCHEMA_BOOL_F", true) || !EnvBool("TEST_SCHEMA_BLANK", true) {
		t.Errorf("EnvBool returned unexpected values")
	}
	if got := SplitCSVArg(" a, , b ,c "); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("SplitCSVArg = %v", got)
	}
	if got := SplitCSVArg(" , "); got != nil {
		t.Errorf("SplitCSVArg blank = %v, want nil", got)
	}

	if got, err := ValidateDNSLabel("my-chamber-01", "namespace"); err != nil || got != "my-chamber-01" {
		t.Errorf("ValidateDNSLabel valid = (%q, %v)", got, err)
	}
	for _, bad := range []string{"", "Upper", "-lead", "trail-", "a.b", strings.Repeat("a", 64)} {
		if _, err := ValidateDNSLabel(bad, "label"); err == nil {
			t.Errorf("ValidateDNSLabel(%q) expected error", bad)
		}
	}
	if got, err := ValidateDNSSubdomain("worker-01.cluster.local", "cluster"); err != nil || got != "worker-01.cluster.local" {
		t.Errorf("ValidateDNSSubdomain valid = (%q, %v)", got, err)
	}
	for _, bad := range []string{"", "bad..dot", "-bad.a", "a.b-", "UPPER.a", strings.Repeat("a", 254)} {
		if _, err := ValidateDNSSubdomain(bad, "subdomain"); err == nil {
			t.Errorf("ValidateDNSSubdomain(%q) expected error", bad)
		}
	}
	if p, err := ValidateTCPPort(16443, "api"); err != nil || p != 16443 {
		t.Errorf("ValidateTCPPort valid = (%d, %v)", p, err)
	}
	for _, bad := range []int{0, -1, 65536} {
		if _, err := ValidateTCPPort(bad, "api"); err == nil {
			t.Errorf("ValidateTCPPort(%d) expected error", bad)
		}
	}
	if got := SanitizeK8sName("  My_Weird.Job!! ", 52); got != "my-weird-job" {
		t.Errorf("SanitizeK8sName = %q", got)
	}
	if got := SanitizeK8sName("___", 52); got != "job" {
		t.Errorf("SanitizeK8sName empty = %q", got)
	}
	if got := NormalizeScrapeInterval("15"); got != "15s" {
		t.Errorf("NormalizeScrapeInterval(15) = %q", got)
	}
	if got := NormalizeScrapeInterval(" "); got != DefaultScrapeInterval {
		t.Errorf("NormalizeScrapeInterval(blank) = %q", got)
	}
	if got, err := NormalizeQueueingStrategy("best-effort"); err != nil || got != "BestEffortFIFO" {
		t.Errorf("NormalizeQueueingStrategy = (%q, %v)", got, err)
	}
	if got, err := NormalizeResourceProfile(" SMALL "); err != nil || got != "small" {
		t.Errorf("NormalizeResourceProfile = (%q, %v)", got, err)
	}
	if _, err := NormalizeResourceProfile("tiny"); err == nil {
		t.Errorf("NormalizeResourceProfile(tiny) expected error")
	}

	bFalse, bTrue := false, true
	if got, err := ResolveFairSharingSetting(nil, false, &bFalse); err != nil || got {
		t.Errorf("ResolveFairSharingSetting(scenario=false) = (%v, %v)", got, err)
	}
	if _, err := ResolveFairSharingSetting(&bTrue, true, nil); err == nil {
		t.Errorf("ResolveFairSharingSetting(cli + skipDeploy) expected error")
	}
	t.Setenv("FAIR_SHARING", "false")
	if got, err := ResolveFairSharingSetting(nil, false, &bTrue); err != nil || got {
		t.Errorf("ResolveFairSharingSetting(env=false) = (%v, %v)", got, err)
	}
	if _, err := ResolveFairSharingSetting(nil, true, nil); err == nil {
		t.Errorf("ResolveFairSharingSetting(env + skipDeploy) expected error")
	}
}

func TestParseDurationSecondsAndRFC3339(t *testing.T) {
	valid := []struct {
		raw  any
		want float64
	}{
		{"300", 300.0},
		{"0", 0.0},
		{"0s", 0.0},
		{"1.5", 1.5},
		{".5s", 0.5},
		{"5.", 5.0},
		{"1m30s", 90.0},
		{"1h2m3.5s", 3723.5},
		{"500ms", 0.5},
		{"100us", 0.0001},
		{"100\u00b5s", 0.0001},
		{"100\u03bcs", 0.0001},
		{"500ns", 5e-7},
		{"2d12h", 216000.0},
		{"1m 30s", 90.0},
		{"2D", 172800.0},
		{"30sec", 30.0},
		{"2mins", 120.0},
		{"+1m30s", 90.0},
		{0, 0.0},
		{42, 42.0},
		{2.5, 2.5},
		{json.Number("12.5"), 12.5},
	}
	for _, tc := range valid {
		got, ok, err := ParseDurationSeconds(tc.raw)
		if err != nil || !ok || math.Abs(got-tc.want) > 1e-9 {
			t.Errorf("ParseDurationSeconds(%#v) = (%v, %v, %v), want (%v, true, nil)", tc.raw, got, ok, err, tc.want)
		}
	}
	for _, empty := range []any{nil, "", "   "} {
		if _, ok, err := ParseDurationSeconds(empty); err != nil || ok {
			t.Errorf("ParseDurationSeconds(%#v) expected (0, false, nil), got ok=%v err=%v", empty, ok, err)
		}
	}
	for _, bad := range []any{"-5s", -3, -0.1, math.NaN(), math.Inf(1), math.Inf(-1), true, false, "abc", "PT5M", "1w", "1m30", "1e3", strings.Repeat("9", 400), strings.Repeat("9", 400) + "s", "1" + strings.Repeat("0", 308) + "d", "+", "+-5s"} {
		if _, _, err := ParseDurationSeconds(bad); err == nil {
			t.Errorf("ParseDurationSeconds(%#v) expected error", bad)
		}
	}

	ep, ok, err := ParseRFC3339Epoch("2026-11-27T00:01:40.250000Z", true)
	if err != nil || !ok || math.Abs(ep-1795737700.25) > 1e-6 {
		t.Errorf("ParseRFC3339Epoch = (%v, %v, %v)", ep, ok, err)
	}
	if _, ok, err := ParseRFC3339Epoch("not-a-time", false); err != nil || ok {
		t.Errorf("non-strict ParseRFC3339Epoch expected (0, false, nil), got (%v, %v)", ok, err)
	}
	if _, _, err := ParseRFC3339Epoch("not-a-time", true); err == nil {
		t.Errorf("strict ParseRFC3339Epoch expected error")
	}
	if got := FormatEpochISO(&ep, false); got != "2026-11-27T00:01:40.250Z" {
		t.Errorf("FormatEpochISO(ms) = %q", got)
	}
	if got := FormatEpochISO(&ep, true); got != "2026-11-27T00:01:40.250000Z" {
		t.Errorf("FormatEpochISO(us) = %q", got)
	}
	if got := FormatEpochISO(nil, false); got != "n/a" {
		t.Errorf("FormatEpochISO(nil) = %q", got)
	}
	if got, ok := ParsePositiveDurationAnnotation(map[string]any{"a": "0s", "b": "1m30s"}, "a", "b"); !ok || got != 90.0 {
		t.Errorf("ParsePositiveDurationAnnotation = (%v, %v)", got, ok)
	}
	if got := FormatPodExecutionSeconds(10.0, 0.1); got != "10" {
		t.Errorf("FormatPodExecutionSeconds(10.0) = %q", got)
	}
	if got := FormatPodExecutionSeconds(0.02, 0.1); got != "0.1" {
		t.Errorf("FormatPodExecutionSeconds(0.02) = %q", got)
	}
	if got := FormatDurationHuman(3600.0); got != "3,600.0s (1.00h / 01:00:00)" {
		t.Errorf("FormatDurationHuman(3600) = %q", got)
	}
}

func TestQuantitiesImageRefPortsAndStats(t *testing.T) {
	if got := ParseK8sQuantity("16Gi", "memory"); math.Abs(got-16.0) > 1e-9 {
		t.Errorf("ParseK8sQuantity(16Gi, memory) = %v", got)
	}
	if got := ParseK8sQuantity("2Gi", "hugepages-2Mi"); math.Abs(got-float64(2*(1<<30))) > 1e-3 {
		t.Errorf("ParseK8sQuantity(2Gi, hugepages-2Mi) = %v", got)
	}
	if got := ParseK8sQuantity("500m", "cpu"); math.Abs(got-0.5) > 1e-9 {
		t.Errorf("ParseK8sQuantity(500m, cpu) = %v", got)
	}
	for _, bad := range []any{nil, true, "inf", "nan", math.Inf(1)} {
		if got := ParseK8sQuantity(bad, "cpu"); got != 0.0 {
			t.Errorf("ParseK8sQuantity(%#v, cpu) = %v, want 0", bad, got)
		}
	}

	mulCases := []struct {
		raw   any
		count int
		res   string
		want  string
	}{
		{"500m", 4, "cpu", "2"},
		{"333.3m", 3, "cpu", "1002m"},
		{"1.5", 3, "cpu", "4500m"},
		{"1.5n", 1, "cpu", "1m"},
		{"512Mi", 4, "memory", "2Gi"},
		{"256Ki", 4, "memory", "1Mi"},
		{"2Gi", 3, "hugepages-2Mi", "6Gi"},
		{"2K", 3, "", "6000"},
		{"4", 0, "cpu", "0"},
		{"100m", 3, "memory", "3"},
	}
	for _, tc := range mulCases {
		if got := MultiplyK8sQuantityExact(tc.raw, tc.count, tc.res); got != tc.want {
			t.Errorf("MultiplyK8sQuantityExact(%#v, %d, %q) = %q, want %q", tc.raw, tc.count, tc.res, got, tc.want)
		}
	}

	imgCases := []struct {
		ref  string
		host string
		repo string
		qual string
	}{
		{"localhost:30500/kueue:dev", "localhost:30500", "kueue", "dev"},
		{"my-kueue:v1", "", "my-kueue", "v1"},
		{"kueue-dev", "", "kueue-dev", "latest"},
		{"us-central1-docker.pkg.dev/proj/repo/kueue:main", "us-central1-docker.pkg.dev", "proj/repo/kueue", "main"},
		{"registry.k8s.io/pause:3.10@sha256:deadbeef", "registry.k8s.io", "pause", "sha256:deadbeef"},
	}
	for _, tc := range imgCases {
		h, r, q, err := ParseImageRef(tc.ref)
		if err != nil || h != tc.host || r != tc.repo || q != tc.qual {
			t.Errorf("ParseImageRef(%q) = (%q,%q,%q,%v), want (%q,%q,%q,nil)", tc.ref, h, r, q, err, tc.host, tc.repo, tc.qual)
		}
	}
	if _, _, _, err := ParseImageRef("   "); err == nil {
		t.Errorf("ParseImageRef(blank) expected error")
	}

	if p, err := ComputePrometheusPort(16444, nil); err != nil || p != 19091 {
		t.Errorf("ComputePrometheusPort(16444) = (%d, %v), want 19091", p, err)
	}
	if p, err := ComputeRegistryPort(16444, nil); err != nil || p != 30501 {
		t.Errorf("ComputeRegistryPort(16444) = (%d, %v), want 30501", p, err)
	}
	if p, err := ComputeRegistryPort(10000, nil); err != nil || p < NodePortMin || p > NodePortMax {
		t.Errorf("ComputeRegistryPort(10000) wrap = (%d, %v)", p, err)
	}
	badPort := 29999
	if _, err := ComputeRegistryPort(16443, &badPort); err == nil {
		t.Errorf("ComputeRegistryPort(29999) expected error")
	}

	if got := DerivePerChamberKubeconfigPath("/tmp/kwok.kubeconfig", "ch-01"); got != "/tmp/kwok-ch-01.kubeconfig" {
		t.Errorf("DerivePerChamberKubeconfigPath = %q", got)
	}
	if got := DerivePerChamberKubeconfigPath("/tmp/kwok-ch-01.kubeconfig", "ch-01"); got != "/tmp/kwok-ch-01.kubeconfig" {
		t.Errorf("DerivePerChamberKubeconfigPath already scoped = %q", got)
	}
	if got := DerivePerChamberKubeconfigPath("/tmp/.kubeconfig", "ch-01"); got != "/tmp/.kubeconfig-ch-01" {
		t.Errorf("DerivePerChamberKubeconfigPath dotfile = %q", got)
	}

	st := CalcSummaryStats([]float64{10, 20, 30, 40, math.NaN(), math.Inf(1)})
	if st.Count != 4 || st.Min != 10 || st.Max != 40 || st.P50 != 25 || st.Avg != 25 || st.Sum != 100 {
		t.Errorf("CalcSummaryStats = %+v", st)
	}
	if got := FormatResourceQuantity(10240.0, "memory", true); got != "10,240 GiB (10.0 TiB)" {
		t.Errorf("FormatResourceQuantity(10TiB paren) = %q", got)
	}
	if got := FormatResourceQuantity(10240.0, "memory", false); got != "10.0 TiB" {
		t.Errorf("FormatResourceQuantity(10TiB) = %q", got)
	}
	if got := FormatNum(2*1024*1024, "", true); got != "2.00Mi" {
		t.Errorf("FormatNum bytes = %q", got)
	}
	if got := FormatPct(12.345); got != "12.35%" {
		t.Errorf("FormatPct = %q", got)
	}
}

func TestToCleanYAMLQuotingOrderingAndRoundTrip(t *testing.T) {
	trickyScalars := []string{
		"y", "Y", "n", "N", "yes", "No", "on", "OFF", "true", "false", "NULL", "~", "",
		"0x10", "0_x1", "0__x1", "0x_1", "+0_x1", "0o17", "0_o7", "0b101", "0_b1",
		"1e3", "1_e_+2", "1e+_2", "1e_+2", "010", "1_000", "1_", "1_0_", "1__0",
		"1.0", "1.0_", "1_.0", "1._0", "1.2__3", "1_000.0_", "0.0_", ".5", ".5_",
		"0.", "+1", "-1", "+1_e2", "1_0e+1_", "-1_0e-1_", "1_.0e+2_",
		".inf", ".NaN", "-.inf", "inf", "nan",
		"2024-01-01", "2001-12-14t21:59:43.10-05:00", "1:30", "190:20:30",
		"a: b", "a #b", "#x", "multi\nline", " lead", "trail ", "=", "<<",
		"!!str", "-", "---", "...", "a\tb", "@x", "%x", "`x`", "é", "\U0001F600",
	}
	for _, val := range trickyScalars {
		rendered := ToCleanYAML(map[string]any{"k": val})
		var decoded map[string]any
		if err := yaml.Unmarshal([]byte(rendered), &decoded); err != nil {
			t.Fatalf("yaml.v3 failed to unmarshal %q (%s): %v", val, rendered, err)
		}
		got, ok := decoded["k"].(string)
		if !ok || got != val {
			t.Errorf("round-trip failed for %q (rendered %s): got %T %#v", val, rendered, decoded["k"], decoded["k"])
		}
	}

	emojiYAML := ToCleanYAML(map[string]any{"k": "\U0001F600"})
	if !strings.Contains(emojiYAML, `\U0001f600`) {
		t.Errorf("expected 8-hex non-BMP escape, got %q", emojiYAML)
	}
	if got := ToCleanYAML(map[string]any{"zone": "us-central1-a"}); got != "zone: us-central1-a" {
		t.Errorf("safe identifier should stay unquoted, got %q", got)
	}
	if got := ToCleanYAML(map[string]any{"ver": "1.30.5-gke.1014001"}); got != "ver: 1.30.5-gke.1014001" {
		t.Errorf("version string should stay unquoted, got %q", got)
	}
	if got := ToCleanYAML(map[string]any{"big": 1e16}); got != "big: 1.0e+16" {
		t.Errorf("1e16 yaml = %q, want big: 1.0e+16", got)
	}
	if got := ToCleanYAML(map[string]any{"small": 1e-7}); got != "small: 1.0e-07" {
		t.Errorf("1e-7 yaml = %q, want small: 1.0e-07", got)
	}
	if got := ToCleanYAML(map[string]any{"inf": math.Inf(1), "nan": math.NaN()}); got != "\"inf\": .inf\n\"nan\": .nan" {
		t.Errorf("inf/nan keys yaml = %q", got)
	}

	// K8s top-level and metadata ordering + empty containers inside lists.
	doc := OrderedObj{
		{Key: "status", Value: map[string]any{"phase": "Running"}},
		{Key: "spec", Value: OrderedObj{
			{Key: "items", Value: []any{
				OrderedObj{
					{Key: "emptyMap", Value: map[string]any{}},
					{Key: "emptyList", Value: []any{}},
					{Key: "nested", Value: map[string]any{"k": "v"}},
					{Key: "arr", Value: []string{"a", "b"}},
				},
				map[string]any{},
			}},
		}},
		{Key: "metadata", Value: map[string]any{"namespace": "ns1", "name": "p1", "labels": map[string]string{"a": "b"}}},
		{Key: "kind", Value: "Pod"},
		{Key: "apiVersion", Value: "v1"},
	}
	rendered := ToCleanYAML(doc)
	wantPrefix := strings.Join([]string{
		"apiVersion: v1",
		"kind: Pod",
		"metadata:",
		"  name: p1",
		"  namespace: ns1",
		"  labels:",
		"    a: b",
		"spec:",
		"  items:",
		"  - emptyMap: {}",
		"    emptyList: []",
		"    nested:",
		"      k: v",
		"    arr:",
		"    - a",
		"    - b",
		"  - {}",
		"status:",
		"  phase: Running",
	}, "\n")
	if rendered != wantPrefix {
		t.Errorf("ToCleanYAML ordering mismatch:\ngot:\n%s\nwant:\n%s", rendered, wantPrefix)
	}
	if hdr := DescribeK8sObjHeader(map[string]any{"kind": "JobSet", "metadata": map[string]any{"namespace": "ai", "name": "j1"}}); hdr != "JobSet ai/j1" {
		t.Errorf("DescribeK8sObjHeader = %q", hdr)
	}
	if y := ObjToPrettyYAML([]byte(`{"apiVersion":"v1","kind":"Pod","spec":{"replicas":3}}`)); !strings.Contains(y, "replicas: 3\n") {
		t.Errorf("ObjToPrettyYAML(JSON bytes) = %q", y)
	}
	if y := ObjToPrettyYAML("apiVersion: v1\nkind: Node\n"); !strings.Contains(y, "kind: Node") {
		t.Errorf("ObjToPrettyYAML(YAML string) = %q", y)
	}
	if y := ObjToPrettyYAML(nil); y != "" {
		t.Errorf("ObjToPrettyYAML(nil) = %q", y)
	}
}

func TestOrderedObjPyFloatAndLoadJSONL(t *testing.T) {
	var o OrderedObj
	o.Set("z", PyFloat(10))
	o.Set("a", PyFloat(300))
	o.Set("m", PyFloat(1.5))
	o.Set("label", "<none>")
	o.Set("z", PyFloat(10)) // update in place preserves order
	o.Set("drop", 99)
	if !o.Delete("drop") || o.Delete("missing") {
		t.Fatalf("OrderedObj.Delete returned unexpected result")
	}
	if v, ok := o.Get("a"); !ok || v != PyFloat(300) {
		t.Fatalf("OrderedObj.Get(a) = (%v, %v)", v, ok)
	}
	raw, err := MarshalJSONNoEscape(o)
	if err != nil {
		t.Fatalf("MarshalJSONNoEscape error: %v", err)
	}
	want := `{"z":10.0,"a":300.0,"m":1.5,"label":"<none>"}`
	if string(raw) != want {
		t.Errorf("OrderedObj JSON = %s, want %s", string(raw), want)
	}

	var decoded OrderedObj
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("OrderedObj.UnmarshalJSON error: %v", err)
	}
	if len(decoded) != 4 || decoded[0].Key != "z" || decoded[1].Key != "a" || decoded[2].Key != "m" || decoded[3].Key != "label" {
		t.Errorf("OrderedObj round-trip keys = %+v", decoded)
	}

	// PyFloat edge cases matching Python json.dumps.
	pyFloatCases := []struct {
		v    PyFloat
		want string
	}{
		{PyFloat(0), "0.0"},
		{PyFloat(math.Copysign(0, -1)), "-0.0"},
		{PyFloat(10), "10.0"},
		{PyFloat(300), "300.0"},
		{PyFloat(1.5), "1.5"},
		{PyFloat(1e-4), "0.0001"},
		{PyFloat(1e-5), "1e-05"},
		{PyFloat(1e15), "1000000000000000.0"},
		{PyFloat(1e16), "1e+16"},
	}
	for _, tc := range pyFloatCases {
		b, err := json.Marshal(tc.v)
		if err != nil || string(b) != tc.want {
			t.Errorf("PyFloat(%v) = (%q, %v), want %q", tc.v, string(b), err, tc.want)
		}
	}
	if _, err := json.Marshal(PyFloat(math.NaN())); err == nil {
		t.Errorf("PyFloat(NaN) expected marshal error")
	}

	// LoadJSONLEvents: NDJSON (with a >64KiB line) + legacy JSON array + missingOK.
	tmpDir := t.TempDir()
	ndjsonPath := filepath.Join(tmpDir, "events.jsonl")
	bigPad := strings.Repeat("x", 80*1024)
	ndjsonContent := `{"replicas":3,"dur":10.0,"big":"` + bigPad + `"}` + "\n\n" + `{"replicas":0}` + "\n"
	if err := os.WriteFile(ndjsonPath, []byte(ndjsonContent), 0o600); err != nil {
		t.Fatal(err)
	}
	evs, err := LoadJSONLEvents(ndjsonPath, false)
	if err != nil || len(evs) != 2 {
		t.Fatalf("LoadJSONLEvents(NDJSON) = (%d, %v)", len(evs), err)
	}
	if !reflect.DeepEqual(evs[0]["replicas"], int64(3)) || !reflect.DeepEqual(evs[0]["dur"], float64(10.0)) {
		t.Errorf("number types not preserved: replicas=%T(%v) dur=%T(%v)", evs[0]["replicas"], evs[0]["replicas"], evs[0]["dur"], evs[0]["dur"])
	}

	arrPath := filepath.Join(tmpDir, "legacy.json")
	if err := os.WriteFile(arrPath, []byte(`[{"k":1},{"k":2}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	arrEvs, err := LoadJSONLEvents(arrPath, false)
	if err != nil || len(arrEvs) != 2 || arrEvs[1]["k"] != int64(2) {
		t.Fatalf("LoadJSONLEvents(array) = (%+v, %v)", arrEvs, err)
	}
	if missingEvs, err := LoadJSONLEvents(filepath.Join(tmpDir, "absent.json"), true); err != nil || len(missingEvs) != 0 {
		t.Errorf("LoadJSONLEvents(missingOK=true) = (%v, %v)", missingEvs, err)
	}
	if _, err := LoadJSONLEvents(filepath.Join(tmpDir, "absent.json"), false); err == nil {
		t.Errorf("LoadJSONLEvents(missingOK=false) expected error")
	}
}
