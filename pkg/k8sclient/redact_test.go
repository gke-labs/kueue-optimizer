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

package k8sclient

import (
	"encoding/base64"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestRedactTypedSecretsAndSecretLists(t *testing.T) {
	rawToken := "SUPERSECRET_TOKEN_123"
	b64Token := base64.StdEncoding.EncodeToString([]byte(rawToken))
	plainPass := "PLAINSECRET_PASS_456"

	// Typed *corev1.Secret with empty TypeMeta (as returned by client-go Get/List).
	typedSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kwok-pki",
			Namespace: "ch1",
			Annotations: map[string]string{
				lastAppliedAnnotation: `{"data":{"token":"` + b64Token + `"}}`,
				"keep":                "ok",
			},
		},
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{"token": []byte(rawToken)},
		StringData: map[string]string{"p": plainPass},
	}

	cases := []struct {
		name string
		obj  any
	}{
		{"ptr Secret", typedSec},
		{"val Secret", *typedSec},
		{"ptr SecretList", &corev1.SecretList{Items: []corev1.Secret{*typedSec}}},
		{"val SecretList", corev1.SecretList{Items: []corev1.Secret{*typedSec}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			redacted := RedactObjForLogging(tc.obj, "", false)
			rendered := FormatObjAsYAML(redacted)
			for _, leaked := range []string{rawToken, b64Token, plainPass} {
				if strings.Contains(rendered, leaked) {
					t.Fatalf("%s leaked %q:\n%s", tc.name, leaked, rendered)
				}
			}
			if !strings.Contains(rendered, "<REDACTED>") {
				t.Fatalf("%s missing <REDACTED>:\n%s", tc.name, rendered)
			}
			if !strings.Contains(rendered, "keep: ok") {
				t.Fatalf("%s lost non-secret annotation:\n%s", tc.name, rendered)
			}
		})
	}

	// Direct FormatObjAsYAML on typed *corev1.Secret also redacts defensively and outputs YAML.
	directYAML := FormatObjAsYAML(typedSec)
	if strings.Contains(directYAML, rawToken) || strings.Contains(directYAML, b64Token) || strings.Contains(directYAML, plainPass) {
		t.Fatalf("FormatObjAsYAML(*corev1.Secret) leaked secret material:\n%s", directYAML)
	}
	if strings.Contains(directYAML, "&Secret{") || !strings.Contains(directYAML, "<REDACTED>") {
		t.Fatalf("FormatObjAsYAML(*corev1.Secret) expected redacted YAML, got:\n%s", directYAML)
	}

	// Typed nil pointers must not panic.
	var nilSec *corev1.Secret
	var nilSecList *corev1.SecretList
	if RedactObjForLogging(nilSec, "", false) != nil || RedactObjForLogging(nilSecList, "", false) != nil {
		t.Fatalf("expected nil for typed nil Secret / SecretList pointers")
	}

	// Kindless Secret-shaped maps (data+type or stringData) are redacted defensively;
	// kindless ConfigMap-shaped maps (data only, no type) are preserved.
	secretShaped := map[string]any{
		"metadata": map[string]any{"name": "s-no-kind"},
		"type":     "Opaque",
		"data":     map[string]any{"k": b64Token},
	}
	if out := FormatObjAsYAML(RedactObjForLogging(secretShaped, "", false)); strings.Contains(out, b64Token) || !strings.Contains(out, "<REDACTED>") {
		t.Fatalf("kindless Secret-shaped map leaked:\n%s", out)
	}
	configMapShaped := map[string]any{
		"metadata": map[string]any{"name": "cm-no-kind"},
		"data":     map[string]any{"public": "visible-value"},
	}
	if out := FormatObjAsYAML(RedactObjForLogging(configMapShaped, "", false)); !strings.Contains(out, "visible-value") {
		t.Fatalf("kindless ConfigMap-shaped map should not be redacted:\n%s", out)
	}
}

func TestRedactQuotedYAMLKindAndUnparseableSecretText(t *testing.T) {
	const leak = "VERY_SECRET_VALUE_987"

	cases := []struct {
		name string
		raw  string
	}{
		{
			name: "double-quoted kind unparseable flow map",
			raw:  "kind: \"Secret\"\ndata: {token: " + leak + "\n",
		},
		{
			name: "single-quoted kind unparseable YAML",
			raw:  "kind: 'Secret'\ndata:\n  token: [" + leak + "\n",
		},
		{
			name: "double-quoted kind valid YAML",
			raw:  "apiVersion: v1\nkind: \"Secret\"\nmetadata:\n  name: s1\ndata:\n  token: " + leak + "\n",
		},
		{
			name: "single-quoted kind valid YAML",
			raw:  "apiVersion: v1\nkind: 'Secret'\nmetadata:\n  name: s2\nstringData:\n  pw: " + leak + "\n",
		},
		{
			name: "unparseable kindless stringData block",
			raw:  "metadata:\n  name: [broken\nstringData:\n  password: " + leak + "\n",
		},
		{
			name: "unparseable kindless type+data block",
			raw:  "type: Opaque\ndata:\n  tls.key: " + leak + "\n  broken: [unclosed\n",
		},
		{
			name: "unparseable kindless type+inline flow data",
			raw:  "type: Opaque\ndata: {token: " + leak + "\n",
		},
		{
			name: "unparseable truncated JSON with stringData",
			raw:  `{"stringData": {"pw": "` + leak + `"`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := RedactRawTextForLogging(tc.raw, "", false)
			if strings.Contains(out, leak) {
				t.Fatalf("%s leaked secret:\n%s", tc.name, out)
			}
			if !strings.Contains(out, "<REDACTED") {
				t.Fatalf("%s missing redaction marker:\n%s", tc.name, out)
			}
		})
	}

	// Unparseable non-Secret (ConfigMap) text must not be falsely redacted.
	cmBroken := "kind: ConfigMap\ndata:\n  k: [unclosed-public-val\n"
	if out := RedactRawTextForLogging(cmBroken, "", false); !strings.Contains(out, "unclosed-public-val") {
		t.Fatalf("unparseable ConfigMap was unexpectedly redacted:\n%s", out)
	}

	// FormatObjAsYAML on raw string inputs must also scrub Secret payloads instead of returning verbatim.
	for _, tc := range cases {
		t.Run("FormatObjAsYAML/"+tc.name, func(t *testing.T) {
			out := FormatObjAsYAML(tc.raw)
			if strings.Contains(out, leak) {
				t.Fatalf("FormatObjAsYAML(string) leaked secret for %s:\n%s", tc.name, out)
			}
			if !strings.Contains(out, "<REDACTED") {
				t.Fatalf("FormatObjAsYAML(string) missing redaction marker for %s:\n%s", tc.name, out)
			}
		})
	}
	multiDoc := "apiVersion: v1\nkind: ConfigMap\ndata:\n  pub: ok\n---\napiVersion: v1\nkind: Secret\nstringData:\n  k: " + leak + "\n"
	multiOut := FormatObjAsYAML(multiDoc)
	if strings.Contains(multiOut, leak) || !strings.Contains(multiOut, "<REDACTED>") || !strings.Contains(multiOut, "pub: ok") {
		t.Fatalf("FormatObjAsYAML(multi-doc YAML) unexpected output:\n%s", multiOut)
	}
}

func TestPass8RedactMalformedJSONAndYAMLFlowSecretFields(t *testing.T) {
	cases := []struct {
		name     string
		raw      string
		mustHide []string
	}{
		{
			name:     "multiline kindless JSON unclosed stringData",
			raw:      "{\n  \"metadata\": {\"name\": \"pub-meta\"},\n  \"stringData\": {\n    \"token\": \"SUPER_SECRET_1\",\n    \"pw\": \"SUPER_SECRET_2\"\n",
			mustHide: []string{"SUPER_SECRET_1", "SUPER_SECRET_2"},
		},
		{
			name:     "multiline kindless JSON unclosed type+data",
			raw:      "{\n  \"type\": \"Opaque\",\n  \"data\": {\n    \"tls.key\": \"B64_SECRET_KEY\"\n",
			mustHide: []string{"B64_SECRET_KEY"},
		},
		{
			name:     "multiline JSON newline before opening brace",
			raw:      "{\n  \"stringData\":\n  {\n    \"token\": \"NL_SECRET\"\n  },\n  \"note\": \"keep-nl\",\n  broken",
			mustHide: []string{"NL_SECRET"},
		},
		{
			name:     "single-line JSON brace inside quoted value",
			raw:      `{"stringData": {"a": "sec}ret", "b": "also-secret"}, broken`,
			mustHide: []string{"sec}ret", "also-secret"},
		},
		{
			name:     "escaped quote before brace stays inside string",
			raw:      `{"stringData": {"a": "sec\"}ret", "b": "also-secret"}, "note": "public-ok", broken`,
			mustHide: []string{`sec\"}ret`, "also-secret"},
		},
		{
			name:     "escaped backslash before closing quote",
			raw:      `{"stringData": {"a": "end\\"}, "note": "public-ok", broken`,
			mustHide: []string{`end\\`},
		},
		{
			name:     "triple backslash before quote",
			raw:      `{"stringData": {"a": "sec\\\"}ret", "b": "also-secret"}, "note": "public-ok", broken`,
			mustHide: []string{`sec\\\"}ret`, "also-secret"},
		},
		{
			name:     "secrets and last-applied-configuration fields scrubbed",
			raw:      `{"stringData": {"a": "s1"}, "secrets": {"b": "s}2"}, "kubectl.kubernetes.io/last-applied-configuration": "{\"data\":{\"k\":\"s3\"}}", "note": "public-ok", broken`,
			mustHide: []string{"s1", "s}2", "s3"},
		},
		{
			name:     "mismatched delimiter fails closed",
			raw:      `{"stringData": {"a": "first-secret", "b": [1}, "c": "second-secret"}`,
			mustHide: []string{"first-secret", "second-secret"},
		},
		{
			name:     "raw newline inside quoted string fails closed",
			raw:      "{\"stringData\": {\"a\": \"first-secret\n  \"b\": \"second-secret\"}, \"tail\": \"gone\"",
			mustHide: []string{"first-secret", "second-secret"},
		},
		{
			name:     "multiline YAML flow mapping closed with brace in quotes",
			raw:      "type: Opaque\ndata: {\n  token: \"sec}ret\",\n  other: \"also-secret\"\n}\nnote: public-yaml\nbroken: [\n",
			mustHide: []string{"sec}ret", "also-secret"},
		},
		{
			name:     "multiline YAML flow mapping unclosed fails closed",
			raw:      "type: Opaque\ndata: {\n  token: \"yaml-unclosed-secret\"\n  next: \"yaml-second-secret\"\n",
			mustHide: []string{"yaml-unclosed-secret", "yaml-second-secret"},
		},
		{
			name:     "quoted stringData key with YAML block value",
			raw:      "name: [broken\n\"stringData\":\n  password: SECRET_QUOTED_SD\n",
			mustHide: []string{"SECRET_QUOTED_SD"},
		},
		{
			name:     "quoted data key with single-quoted brace in flow map",
			raw:      "type: Opaque\n\"data\": {pw: 'x}y', token: SECRET_FLOW_SQ}\nbroken: [\n",
			mustHide: []string{"x}y", "SECRET_FLOW_SQ"},
		},
		{
			name:     "YAML anchor on data",
			raw:      "type: Opaque\ndata: &a\n  pw: SECRET_ANCHOR\nbroken: [\n",
			mustHide: []string{"SECRET_ANCHOR"},
		},
		{
			name:     "YAML tag on stringData",
			raw:      "stringData: !!map\n  pw: SECRET_TAG\nbroken: [\n",
			mustHide: []string{"SECRET_TAG"},
		},
		{
			name:     "YAML block scalar on stringData",
			raw:      "stringData: |\n  pw: SECRET_SCALAR\nbroken: [\n",
			mustHide: []string{"SECRET_SCALAR"},
		},
		{
			name:     "empty data followed by sequence item data",
			raw:      "type: Opaque\ndata: {}\n- data:\n    pw: SECRET_SEQ_DATA\nbroken: [\n",
			mustHide: []string{"SECRET_SEQ_DATA"},
		},
		{
			name:     "space before colon on stringData",
			raw:      "stringData :\n  pw: SECRET_SPACE_COLON\nbroken: [\n",
			mustHide: []string{"SECRET_SPACE_COLON"},
		},
		{
			name:     "escaped double-quoted stringData in JSON string",
			raw:      `{"msg": "{\"stringData\": {\"pw\": \"SECRET_ESCAPED_SD\"`,
			mustHide: []string{"SECRET_ESCAPED_SD"},
		},
		{
			name:     "block scalar line containing colon",
			raw:      "type: Opaque\ndata:\n  creds: |\n    SECRET_COLON:tail\nbroken: [\n",
			mustHide: []string{"SECRET_COLON", "tail"},
		},
		{
			name:     "multi-doc ConfigMap followed by kindless type+data",
			raw:      "kind: ConfigMap\n---\ntype: Opaque\ndata:\n  pw: SECRET_MULTIDOC\nbroken: [\n",
			mustHide: []string{"SECRET_MULTIDOC"},
		},
		{
			name:     "multi-doc ConfigMap terminated by dots followed by kindless type+data",
			raw:      "kind: ConfigMap\n...\ntype: Opaque\ndata:\n  pw: SECRET_MULTIDOC_DOTS\nbroken: [\n",
			mustHide: []string{"SECRET_MULTIDOC_DOTS"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := RedactRawTextForLogging(tc.raw, "", false)
			for _, secret := range tc.mustHide {
				if strings.Contains(out, secret) {
					t.Fatalf("leaked %q in output:\n%s", secret, out)
				}
			}
			if out != redactedSecretPayload {
				t.Fatalf("got %q, want %q", out, redactedSecretPayload)
			}
		})
	}

	if !isUnparseableSecretText("kind: ConfigMap\n---\ntype: Opaque\ndata:\n  pw: SECRET\nbroken: [") {
		t.Fatal("expected multi-doc ConfigMap + kindless type/data to be flagged as secret text")
	}
	if isUnparseableSecretText("kind: ConfigMap\ndata:\n  k: v\ntype: foo") {
		t.Fatal("expected single-doc ConfigMap with data and type to not be flagged as secret text")
	}

	// FormatAPIError on a non-/secrets path also scrubs multi-line malformed kindless JSON.
	apiErr := FormatAPIError("POST", "/api/v1/namespaces/default/items", 400, []byte("{\n  \"stringData\": {\n    \"token\": \"API_ERR_SECRET\"\n"), nil, nil)
	if strings.Contains(apiErr, "API_ERR_SECRET") || !strings.Contains(apiErr, redactedSecretPayload) {
		t.Fatalf("FormatAPIError leaked secret:\n%s", apiErr)
	}
}

func TestPass9RedactAnnotationsAndFormatAPIErrorGaps(t *testing.T) {
	const leak = "PASS9_SECRET_VAL_777"

	// map[string]string annotations on a Secret map must be redacted without mutating caller input.
	origAnns := map[string]string{
		lastAppliedAnnotation: `{"data":{"pw":"` + leak + `"}}`,
		"keep":                "visible",
	}
	sec := map[string]any{
		"kind": "Secret",
		"metadata": map[string]any{
			"name":        "s-str-anns",
			"annotations": origAnns,
		},
	}
	redacted := RedactObjForLogging(sec, "", false).(map[string]any)
	if !strings.Contains(origAnns[lastAppliedAnnotation], leak) {
		t.Fatal("RedactObjForLogging mutated caller map[string]string annotations")
	}
	outYAML := FormatObjAsYAML(redacted)
	if strings.Contains(outYAML, leak) || !strings.Contains(outYAML, redactedPlaceholder) || !strings.Contains(outYAML, "keep: visible") {
		t.Fatalf("unexpected map[string]string annotation redaction:\n%s", outYAML)
	}

	// FormatAPIError with kind: List containing a Secret redacts the Secret and keeps ConfigMap data.
	listBody := []byte(`{"kind":"List","items":[{"kind":"ConfigMap","data":{"pub":"ok"}},{"kind":"Secret","data":{"k":"` + leak + `"}}]}`)
	listErr := FormatAPIError("POST", "/api/v1/namespaces/default/items", 400, listBody, nil, nil)
	if strings.Contains(listErr, leak) || !strings.Contains(listErr, redactedPlaceholder) || !strings.Contains(listErr, "pub: ok") {
		t.Fatalf("FormatAPIError List body leaked or dropped public data:\n%s", listErr)
	}

	// FormatAPIError with kind: Status on /secrets keeps Reason and scrubs embedded secret payloads
	// in message, causes, and raw displayErr.
	statusBody := []byte(`{"kind":"Status","reason":"Invalid","message":"bad: {\"kind\":\"Secret\",\"data\":{\"k\":\"` + leak + `\"}}","details":{"causes":[{"field":"stringData","reason":"FieldValueInvalid","message":"stringData:\n  pw: ` + leak + `_CAUSE\nbroken: ["}]}}`)
	statusErr := FormatAPIError("POST", "/api/v1/namespaces/default/secrets", 422, statusBody, nil, nil)
	if strings.Contains(statusErr, leak) || !strings.Contains(statusErr, "Reason : Invalid") || !strings.Contains(statusErr, redactedSecretPayload) {
		t.Fatalf("FormatAPIError /secrets Status unexpected output:\n%s", statusErr)
	}

	// FormatAPIError preserves benign Reason/Message on /secrets (including colon-containing prose
	// without reformatting it as YAML) while redacting kindless submitted objects on /secrets paths.
	alreadyExists := []byte(`{"kind":"Status","reason":"AlreadyExists","message":"secrets \"s1\": already exists"}`)
	kindlessObj := map[string]any{"data": map[string]any{"k": leak}}
	aeErr := FormatAPIError("POST", "/api/v1/namespaces/default/secrets", 409, alreadyExists, kindlessObj, nil)
	if strings.Contains(aeErr, leak) || !strings.Contains(aeErr, "Reason : AlreadyExists") || !strings.Contains(aeErr, `Message: secrets "s1": already exists`) {
		t.Fatalf("FormatAPIError /secrets AlreadyExists unexpected output:\n%s", aeErr)
	}

	// Prefix-wrapped JSON Secret text (valid YAML mapping "bad: {...}") must also fail closed.
	if out := RedactRawTextForLogging(`bad: {"kind":"Secret","data":{"k":"`+leak+`"}}`, "", false); out != redactedSecretPayload {
		t.Fatalf("prefix-wrapped Secret text = %q, want %q", out, redactedSecretPayload)
	}
}

func TestRedactSliceTypedObjectsAndKindlessStatusAPIError(t *testing.T) {
	const (
		typedSecretVal = "SLICE_TYPED_SECRET_AAA"
		unstrSecretVal = "SLICE_UNSTR_SECRET_BBB"
		nestedSecVal   = "SLICE_NESTED_SECRET_CCC"
		statusSecVal   = "KINDLESS_STATUS_SECRET_DDD"
	)

	typedSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "s-typed", Namespace: "ns1"},
		Data:       map[string][]byte{"k": []byte(typedSecretVal)},
		StringData: map[string]string{"pw": typedSecretVal + "_STR"},
	}
	unstrSec := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Secret",
			"metadata":   map[string]any{"name": "s-unstr", "namespace": "ns1"},
			"data":       map[string]any{"k": unstrSecretVal},
		},
	}
	nestedSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "s-nested", Namespace: "ns1"},
		StringData: map[string]string{"tok": nestedSecVal},
	}
	publicCM := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata":   map[string]any{"name": "cm-pub", "namespace": "ns1"},
			"data":       map[string]any{"pub": "visible-ok"},
		},
	}

	mixed := []any{
		typedSec,
		unstrSec,
		map[string]any{"kind": "Secret", "data": map[string]any{"m": "MAP_SECRET_EEE"}},
		[]any{nestedSec},
		publicCM,
	}
	redacted := RedactObjForLogging(mixed, "", false)
	rendered := FormatObjAsYAML(redacted)
	for _, secret := range []string{typedSecretVal, base64.StdEncoding.EncodeToString([]byte(typedSecretVal)), unstrSecretVal, nestedSecVal, "MAP_SECRET_EEE"} {
		if strings.Contains(rendered, secret) {
			t.Fatalf("RedactObjForLogging([]any) leaked %q:\n%s", secret, rendered)
		}
	}
	if !strings.Contains(rendered, redactedPlaceholder) || !strings.Contains(rendered, "pub: visible-ok") {
		t.Fatalf("RedactObjForLogging([]any) unexpected output:\n%s", rendered)
	}
	// Verify caller inputs were not mutated.
	if string(typedSec.Data["k"]) != typedSecretVal || unstrSec.Object["data"].(map[string]any)["k"] != unstrSecretVal {
		t.Fatal("RedactObjForLogging([]any) mutated caller Secret objects")
	}

	// FormatAPIError handles Kubernetes Status payloads with empty kind when status=="Failure" and message!="".
	kindlessSecretStatus := []byte(`{"status":"Failure","reason":"Invalid","message":"bad: {\"kind\":\"Secret\",\"data\":{\"k\":\"` + statusSecVal + `\"}}","details":{"causes":[{"field":"stringData","reason":"FieldValueInvalid","message":"stringData:\n  pw: ` + statusSecVal + `_CAUSE\nbroken: ["}]}}`)
	formattedSec := FormatAPIError("SSA PATCH", "/api/v1/namespaces/default/secrets/s1", 422, kindlessSecretStatus, nil, nil)
	if strings.Contains(formattedSec, statusSecVal) {
		t.Fatalf("FormatAPIError kindless Status leaked secret:\n%s", formattedSec)
	}
	for _, want := range []string{"Reason : Invalid", "Message: " + redactedSecretPayload, "[stringData] FieldValueInvalid: " + redactedSecretPayload} {
		if !strings.Contains(formattedSec, want) {
			t.Fatalf("FormatAPIError kindless Status missing %q in:\n%s", want, formattedSec)
		}
	}

	kindlessBenignStatus := []byte(`{"status":"Failure","reason":"Forbidden","message":"pods \"p1\" is forbidden"}`)
	formattedBenign := FormatAPIError("GET", "/api/v1/namespaces/default/pods/p1", 403, kindlessBenignStatus, nil, nil)
	for _, want := range []string{"Reason : Forbidden", `Message: pods "p1" is forbidden`} {
		if !strings.Contains(formattedBenign, want) {
			t.Fatalf("FormatAPIError benign kindless Status missing %q in:\n%s", want, formattedBenign)
		}
	}
}

func TestPass12RedactSecretSliceWrapperAndNestedJSON(t *testing.T) {
	const (
		ptrSliceSecret  = "PTR_SLICE_SECRET_111"
		valSliceSecret  = "VAL_SLICE_SECRET_222"
		yamlStrSecret   = "ANY_YAML_STR_SECRET_333"
		jsonStrSecret   = "ANY_JSON_STR_SECRET_444"
		bytesSecret     = "ANY_BYTES_SECRET_555"
		unstrValSecret  = "ANY_UNSTR_VAL_SECRET_666"
		wrapFieldSecret = "WRAP_FIELD_SECRET_777"
		wrapPtrSecret   = "WRAP_PTR_SECRET_888"
		embedSecret     = "EMBED_SECRET_999"
		nestedArrSecret = "NESTED_ARR_SECRET_000"
		deepArrSecret   = "DEEP_ARR_SECRET_AAA"
	)

	// 1. Typed []*corev1.Secret and []corev1.Secret with empty TypeMeta and empty Type.
	emptyMetaSecPtr := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "s-empty-meta-ptr",
			Namespace: "ns1",
			Annotations: map[string]string{
				lastAppliedAnnotation: `{"data":{"k":"` + ptrSliceSecret + `_LA"}}`,
				"keep":                "ok-ptr",
			},
		},
		Data:       map[string][]byte{"k": []byte(ptrSliceSecret)},
		StringData: map[string]string{"pw": ptrSliceSecret + "_STR"},
	}
	emptyMetaSecVal := corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "s-empty-meta-val", Namespace: "ns1"},
		Data:       map[string][]byte{"k": []byte(valSliceSecret)},
	}

	ptrSlice := []*corev1.Secret{nil, emptyMetaSecPtr}
	redPtrSlice := RedactObjForLogging(ptrSlice, "", false)
	ptrSliceYAML := FormatObjAsYAML(redPtrSlice)
	for _, leak := range []string{ptrSliceSecret, base64.StdEncoding.EncodeToString([]byte(ptrSliceSecret))} {
		if strings.Contains(ptrSliceYAML, leak) {
			t.Fatalf("RedactObjForLogging([]*corev1.Secret) leaked %q:\n%s", leak, ptrSliceYAML)
		}
	}
	if !strings.Contains(ptrSliceYAML, redactedPlaceholder) || !strings.Contains(ptrSliceYAML, "keep: ok-ptr") {
		t.Fatalf("RedactObjForLogging([]*corev1.Secret) unexpected output:\n%s", ptrSliceYAML)
	}
	if items, ok := redPtrSlice.([]any); !ok || len(items) != 2 || items[0] != nil {
		t.Fatalf("RedactObjForLogging([]*corev1.Secret) expected [nil, map], got %#v", redPtrSlice)
	}
	if emptyMetaSecPtr.Kind != "" || string(emptyMetaSecPtr.Data["k"]) != ptrSliceSecret {
		t.Fatalf("RedactObjForLogging([]*corev1.Secret) mutated caller Secret")
	}

	valSlice := []corev1.Secret{emptyMetaSecVal}
	valSliceYAML := FormatObjAsYAML(RedactObjForLogging(valSlice, "", false))
	for _, leak := range []string{valSliceSecret, base64.StdEncoding.EncodeToString([]byte(valSliceSecret))} {
		if strings.Contains(valSliceYAML, leak) {
			t.Fatalf("RedactObjForLogging([]corev1.Secret) leaked %q:\n%s", leak, valSliceYAML)
		}
	}
	if !strings.Contains(valSliceYAML, redactedPlaceholder) {
		t.Fatalf("RedactObjForLogging([]corev1.Secret) missing redaction marker:\n%s", valSliceYAML)
	}
	if valSlice[0].Kind != "" || string(valSlice[0].Data["k"]) != valSliceSecret {
		t.Fatalf("RedactObjForLogging([]corev1.Secret) mutated caller Secret")
	}

	var nilPtrSlice []*corev1.Secret
	var nilValSlice []corev1.Secret
	if RedactObjForLogging(nilPtrSlice, "", false) != nil || RedactObjForLogging(nilValSlice, "", false) != nil {
		t.Fatalf("expected nil for nil typed Secret slices")
	}

	// 2. Value unstructured.Unstructured directly and inside []any.
	unstrValSec := unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Secret",
			"metadata":   map[string]any{"name": "s-unstr-val"},
			"data":       map[string]any{"k": unstrValSecret},
		},
	}
	if out := FormatObjAsYAML(RedactObjForLogging(unstrValSec, "", false)); strings.Contains(out, unstrValSecret) || !strings.Contains(out, redactedPlaceholder) {
		t.Fatalf("RedactObjForLogging(unstructured.Unstructured) failed:\n%s", out)
	}
	if unstrValSec.Object["data"].(map[string]any)["k"] != unstrValSecret {
		t.Fatal("RedactObjForLogging(unstructured.Unstructured) mutated caller map")
	}

	// 3. []any containing raw Secret YAML/JSON string, []byte, value unstructured.Unstructured,
	// []*corev1.Secret, and custom structs wrapping corev1.Secret (with empty TypeMeta & empty Type).
	type customSecretWrapper struct {
		Label  string         `json:"label"`
		Secret corev1.Secret  `json:"secret"`
		PtrSec *corev1.Secret `json:"ptrSec"`
	}
	type embeddedSecret struct {
		corev1.Secret
	}
	wrapper := customSecretWrapper{
		Label: "visible-wrapper-label",
		Secret: corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "wrapped-val"},
			Data:       map[string][]byte{"k": []byte(wrapFieldSecret)},
		},
		PtrSec: &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "wrapped-ptr"},
			Data:       map[string][]byte{"k": []byte(wrapPtrSecret)},
		},
	}
	embedded := embeddedSecret{
		Secret: corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "embedded-sec"},
			Data:       map[string][]byte{"k": []byte(embedSecret)},
		},
	}

	mixed := []any{
		nil,
		42,
		true,
		"plain-public-note",
		"apiVersion: v1\nkind: Secret\nmetadata:\n  name: s-yaml-str\ndata:\n  k: " + yamlStrSecret + "\n",
		`{"kind":"Secret","stringData":{"pw":"` + jsonStrSecret + `"}}`,
		[]byte(`{"kind":"Secret","data":{"k":"` + bytesSecret + `"}}`),
		unstrValSec,
		[]*corev1.Secret{emptyMetaSecPtr},
		wrapper,
		embedded,
	}
	mixedOut := FormatObjAsYAML(RedactObjForLogging(mixed, "", false))
	for _, leak := range []string{
		yamlStrSecret,
		jsonStrSecret,
		bytesSecret,
		unstrValSecret,
		ptrSliceSecret,
		base64.StdEncoding.EncodeToString([]byte(ptrSliceSecret)),
		wrapFieldSecret,
		base64.StdEncoding.EncodeToString([]byte(wrapFieldSecret)),
		wrapPtrSecret,
		base64.StdEncoding.EncodeToString([]byte(wrapPtrSecret)),
		embedSecret,
		base64.StdEncoding.EncodeToString([]byte(embedSecret)),
	} {
		if strings.Contains(mixedOut, leak) {
			t.Fatalf("RedactObjForLogging([]any) leaked %q:\n%s", leak, mixedOut)
		}
	}
	for _, keep := range []string{"plain-public-note", "visible-wrapper-label", redactedPlaceholder} {
		if !strings.Contains(mixedOut, keep) {
			t.Fatalf("RedactObjForLogging([]any) missing %q:\n%s", keep, mixedOut)
		}
	}
	if wrapper.Secret.Kind != "" || wrapper.PtrSec.Kind != "" || embedded.Kind != "" {
		t.Fatalf("RedactObjForLogging([]any) mutated caller wrapper Kind")
	}

	// 4. Nested JSON arrays in redactTextToStructuredOrString.
	nestedJSON := `[[{"kind":"Secret","data":{"k":"` + nestedArrSecret + `"}}]]`
	for _, out := range []string{
		RedactRawTextForLogging(nestedJSON, "", false),
		FormatObjAsYAML(RedactObjForLogging(nestedJSON, "", false)),
		FormatObjAsYAML(RedactObjForLogging([]byte(nestedJSON), "", false)),
	} {
		if strings.Contains(out, nestedArrSecret) || !strings.Contains(out, redactedPlaceholder) {
			t.Fatalf("nested JSON array redaction failed:\n%s", out)
		}
	}

	deepJSON := `[[[{"kind":"Secret","stringData":{"pw":"` + deepArrSecret + `"}},{"kind":"ConfigMap","data":{"pub":"keep-pub"}},"hello"]]]`
	deepOut := RedactRawTextForLogging(deepJSON, "", false)
	if strings.Contains(deepOut, deepArrSecret) || !strings.Contains(deepOut, redactedPlaceholder) ||
		!strings.Contains(deepOut, "pub: keep-pub") || !strings.Contains(deepOut, "hello") {
		t.Fatalf("deep nested JSON array redaction unexpected output:\n%s", deepOut)
	}

	// On a /secrets path, scalar strings in a JSON array stay intact while kindless Secret maps are scrubbed.
	secPathArr := `["hello", {"data":{"k":"PATH_ARR_SECRET"}}]`
	secPathOut := RedactRawTextForLogging(secPathArr, "/api/v1/namespaces/default/secrets", false)
	if strings.Contains(secPathOut, "PATH_ARR_SECRET") || !strings.Contains(secPathOut, redactedPlaceholder) || !strings.Contains(secPathOut, "hello") {
		t.Fatalf("secret-path JSON array redaction unexpected output:\n%s", secPathOut)
	}
}
