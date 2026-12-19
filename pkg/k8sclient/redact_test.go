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

func TestIsSecretPath(t *testing.T) {
	for _, path := range []string{
		"/api/v1/secrets",
		"/api/v1/namespaces/default/secrets",
		"/api/v1/namespaces/ns1/secrets/s1",
		"/api/v1/namespaces/ns1/secrets/s1?force=true",
		"/api/v1/namespaces/NS1/SECRETS/s1",
	} {
		if !IsSecretPath(path) {
			t.Errorf("IsSecretPath(%q) = false, want true", path)
		}
	}
	for _, path := range []string{
		"",
		"/api/v1/namespaces/default/configmaps/cm1",
		"/api/v1/namespaces/default/mysecrets/s1",
		"/api/v1/namespaces/default/pods?labelSelector=secrets",
	} {
		if IsSecretPath(path) {
			t.Errorf("IsSecretPath(%q) = true, want false", path)
		}
	}
}

func TestRedactTypedSecretsAndSecretLists(t *testing.T) {
	rawToken := "SUPERSECRET_TOKEN_123"
	b64Token := base64.StdEncoding.EncodeToString([]byte(rawToken))
	plainPass := "PLAINSECRET_PASS_456"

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

	var (
		nilSec      *corev1.Secret
		nilSecList  *corev1.SecretList
		nilPtrSlice []*corev1.Secret
		nilValSlice []corev1.Secret
	)

	cases := []struct {
		name string
		obj  any
	}{
		{"ptr Secret", typedSec},
		{"val Secret", *typedSec},
		{"ptr SecretList", &corev1.SecretList{Items: []corev1.Secret{*typedSec}}},
		{"val SecretList", corev1.SecretList{Items: []corev1.Secret{*typedSec}}},
		{"ptr slice", []*corev1.Secret{nil, typedSec}},
		{"val slice", []corev1.Secret{*typedSec}},
		{"nil ptr Secret", nilSec},
		{"nil ptr SecretList", nilSecList},
		{"nil ptr slice", nilPtrSlice},
		{"nil val slice", nilValSlice},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			safe := RedactObjForLogging(tc.obj, "", false)
			if safe != redactedSecretPayload {
				t.Fatalf("%s: got %#v, want %q", tc.name, safe, redactedSecretPayload)
			}
			rendered := formatRedactedObjAsYAML(safe)
			if rendered != redactedSecretPayload {
				t.Fatalf("%s: rendered = %q, want %q", tc.name, rendered, redactedSecretPayload)
			}
			for _, leaked := range []string{rawToken, b64Token, plainPass} {
				if strings.Contains(rendered, leaked) {
					t.Fatalf("%s leaked %q:\n%s", tc.name, leaked, rendered)
				}
			}
		})
	}
	if string(typedSec.Data["token"]) != rawToken || typedSec.StringData["p"] != plainPass {
		t.Fatal("RedactObjForLogging mutated caller Secret")
	}
}

func TestRedactMapsListsAndLastAppliedAnnotation(t *testing.T) {
	const leak = "MAP_SECRET_VAL_777"

	// Secret map, SecretList map, unstructured Secret (ptr and value), and kindless Secret shapes all fail closed.
	unstrSec := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Secret",
			"metadata":   map[string]any{"name": "s-unstr", "namespace": "ns1"},
			"data":       map[string]any{"k": leak},
		},
	}
	secretObjs := []struct {
		name  string
		obj   any
		path  string
		force bool
	}{
		{"map Secret", map[string]any{"kind": "Secret", "data": map[string]any{"k": leak}}, "", false},
		{"map SecretList", map[string]any{"kind": "SecretList", "items": []any{map[string]any{"data": map[string]any{"k": leak}}}}, "", false},
		{"ptr Unstructured Secret", unstrSec, "", false},
		{"val Unstructured Secret", *unstrSec, "", false},
		{"kindless stringData", map[string]any{"metadata": map[string]any{"name": "s"}, "stringData": map[string]any{"pw": leak}}, "", false},
		{"kindless data+type", map[string]any{"metadata": map[string]any{"name": "s"}, "type": "Opaque", "data": map[string]any{"k": leak}}, "", false},
		{"forceSecret", map[string]any{"kind": "ConfigMap", "data": map[string]any{"k": leak}}, "", true},
		{"secret path", map[string]any{"data": map[string]any{"k": leak}}, "/api/v1/namespaces/ns1/secrets/s1?force=true", false},
	}
	for _, tc := range secretObjs {
		t.Run(tc.name, func(t *testing.T) {
			if got := RedactObjForLogging(tc.obj, tc.path, tc.force); got != redactedSecretPayload {
				t.Fatalf("%s = %#v, want %q", tc.name, got, redactedSecretPayload)
			}
		})
	}
	if unstrSec.Object["data"].(map[string]any)["k"] != leak {
		t.Fatal("RedactObjForLogging mutated caller Unstructured map")
	}

	// Nil inputs return nil cleanly.
	var nilUnstr *unstructured.Unstructured
	if RedactObjForLogging(nil, "", false) != nil || RedactObjForLogging(nilUnstr, "", false) != nil {
		t.Fatal("expected nil for nil inputs")
	}

	// Kindless ConfigMap-shaped map (data only, no type) is preserved.
	cmShaped := map[string]any{"metadata": map[string]any{"name": "cm"}, "data": map[string]any{"pub": "visible-value"}}
	if out := formatRedactedObjAsYAML(RedactObjForLogging(cmShaped, "", false)); !strings.Contains(out, "visible-value") {
		t.Fatalf("kindless ConfigMap-shaped map unexpectedly redacted:\n%s", out)
	}

	// Non-Secret objects strip last-applied-configuration for both map[string]any and map[string]string
	// annotations (and typed K8s structs via JSON round-trip) without mutating caller inputs.
	origAnyAnns := map[string]any{
		lastAppliedAnnotation: `{"data":{"pw":"` + leak + `"}}`,
		"keep":                "visible-any",
	}
	cmAny := map[string]any{
		"kind":     "ConfigMap",
		"metadata": map[string]any{"name": "cm-any", "annotations": origAnyAnns},
		"data":     map[string]any{"pub": "ok-any"},
	}
	redAnyYAML := formatRedactedObjAsYAML(RedactObjForLogging(cmAny, "", false))
	if strings.Contains(redAnyYAML, leak) || !strings.Contains(redAnyYAML, redactedAnnotationValue) || !strings.Contains(redAnyYAML, "keep: visible-any") {
		t.Fatalf("map[string]any annotation redaction failed:\n%s", redAnyYAML)
	}
	if !strings.Contains(origAnyAnns[lastAppliedAnnotation].(string), leak) {
		t.Fatal("RedactObjForLogging mutated caller map[string]any annotations")
	}

	origStrAnns := map[string]string{
		lastAppliedAnnotation: `{"data":{"pw":"` + leak + `"}}`,
		"keep":                "visible-str",
	}
	cmStr := map[string]any{
		"kind":     "ConfigMap",
		"metadata": map[string]any{"name": "cm-str", "annotations": origStrAnns},
	}
	redStrYAML := formatRedactedObjAsYAML(RedactObjForLogging(cmStr, "", false))
	if strings.Contains(redStrYAML, leak) || !strings.Contains(redStrYAML, redactedAnnotationValue) || !strings.Contains(redStrYAML, "keep: visible-str") {
		t.Fatalf("map[string]string annotation redaction failed:\n%s", redStrYAML)
	}
	if !strings.Contains(origStrAnns[lastAppliedAnnotation], leak) {
		t.Fatal("RedactObjForLogging mutated caller map[string]string annotations")
	}

	typedCM := &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cm-typed",
			Namespace: "ns1",
			Annotations: map[string]string{
				lastAppliedAnnotation: `{"data":{"pw":"` + leak + `"}}`,
				"keep":                "visible-typed",
			},
		},
		Data: map[string]string{"pub": "ok-typed"},
	}
	redTypedYAML := formatRedactedObjAsYAML(RedactObjForLogging(typedCM, "", false))
	if strings.Contains(redTypedYAML, leak) || !strings.Contains(redTypedYAML, redactedAnnotationValue) ||
		!strings.Contains(redTypedYAML, "keep: visible-typed") || !strings.Contains(redTypedYAML, "pub: ok-typed") {
		t.Fatalf("typed ConfigMap redaction failed:\n%s", redTypedYAML)
	}
	if !strings.Contains(typedCM.Annotations[lastAppliedAnnotation], leak) {
		t.Fatal("RedactObjForLogging mutated caller typed ConfigMap")
	}

	// Mixed List and []any keep public items and replace Secret items with redactedSecretPayload.
	typedSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "s-typed", Namespace: "ns1"},
		Data:       map[string][]byte{"k": []byte(leak + "_TYPED")},
	}
	mixed := []any{
		typedSec,
		unstrSec,
		map[string]any{"kind": "Secret", "data": map[string]any{"m": leak + "_MAP"}},
		"apiVersion: v1\nkind: Secret\ndata:\n  k: " + leak + "_YAML\n",
		[]byte(`{"kind":"Secret","data":{"k":"` + leak + `_BYTES"}}`),
		map[string]any{"kind": "ConfigMap", "metadata": map[string]any{"name": "cm-pub"}, "data": map[string]any{"pub": "visible-ok"}},
	}
	mixedYAML := formatRedactedObjAsYAML(RedactObjForLogging(mixed, "", false))
	for _, secret := range []string{leak, base64.StdEncoding.EncodeToString([]byte(leak + "_TYPED"))} {
		if strings.Contains(mixedYAML, secret) {
			t.Fatalf("RedactObjForLogging([]any) leaked %q:\n%s", secret, mixedYAML)
		}
	}
	if !strings.Contains(mixedYAML, redactedSecretPayload) || !strings.Contains(mixedYAML, "pub: visible-ok") {
		t.Fatalf("RedactObjForLogging([]any) unexpected output:\n%s", mixedYAML)
	}
}

func TestRedactRawTextForLoggingFailClosed(t *testing.T) {
	const leak = "VERY_SECRET_VALUE_987"

	if got := RedactRawTextForLogging("   \n\t ", "", false); got != "" {
		t.Fatalf("whitespace raw text = %q, want empty", got)
	}
	if got := RedactRawTextForLogging("plain text", "/api/v1/namespaces/ns/secrets/s1", false); got != redactedSecretPayload {
		t.Fatalf("secret path raw text = %q, want %q", got, redactedSecretPayload)
	}
	if got := RedactRawTextForLogging("plain text", "", true); got != redactedSecretPayload {
		t.Fatalf("forceSecret raw text = %q, want %q", got, redactedSecretPayload)
	}

	mustRedact := []struct {
		name string
		raw  string
	}{
		{"double-quoted kind unparseable", "kind: \"Secret\"\ndata: {token: " + leak + "\n"},
		{"single-quoted kind unparseable", "kind: 'Secret'\ndata:\n  token: [" + leak + "\n"},
		{"double-quoted kind YAML", "apiVersion: v1\nkind: \"Secret\"\nmetadata:\n  name: s1\ndata:\n  token: " + leak + "\n"},
		{"single-quoted kind YAML", "apiVersion: v1\nkind: 'Secret'\nmetadata:\n  name: s2\nstringData:\n  pw: " + leak + "\n"},
		{"SecretList JSON", `{"kind":"SecretList","items":[{"data":{"k":"` + leak + `"}}]}`},
		{"unparseable kindless stringData", "metadata:\n  name: [broken\nstringData:\n  password: " + leak + "\n"},
		{"unparseable kindless type+data", "type: Opaque\ndata:\n  tls.key: " + leak + "\n  broken: [unclosed\n"},
		{"truncated JSON stringData", `{"stringData": {"pw": "` + leak + `"`},
		{"prefix-wrapped Secret JSON", `bad: {"kind":"Secret","data":{"k":"` + leak + `"}}`},
		{"multi-doc ConfigMap then kindless type+data", "kind: ConfigMap\n---\ntype: Opaque\ndata:\n  pw: " + leak + "\n"},
		{"multi-doc dots then kindless type+data", "kind: ConfigMap\n...\ntype: Opaque\ndata:\n  pw: " + leak + "\n"},
		{"escaped JSON Secret", `{"msg": "{\"kind\":\"Secret\",\"data\":{\"pw\":\"` + leak + `\"}}"}`},
	}

	for _, tc := range mustRedact {
		t.Run(tc.name, func(t *testing.T) {
			out := RedactRawTextForLogging(tc.raw, "", false)
			if strings.Contains(out, leak) {
				t.Fatalf("%s leaked secret:\n%s", tc.name, out)
			}
			if out != redactedSecretPayload {
				t.Fatalf("%s = %q, want %q", tc.name, out, redactedSecretPayload)
			}
		})
	}

	// Non-Secret text is preserved unchanged.
	for _, keep := range []string{
		"kind: ConfigMap\ndata:\n  k: [unclosed-public-val\n",
		"kind: ConfigMap\ndata:\n  k: v\ntype: foo\n",
		"kustomize error: missing resource foo.yaml",
	} {
		if got := RedactRawTextForLogging(keep, "", false); got != keep {
			t.Fatalf("non-secret text unexpectedly altered: got %q, want %q", got, keep)
		}
	}
}

func TestFormatAPIErrorRedaction(t *testing.T) {
	const leak = "API_ERR_SECRET_999"

	// 1. Status on /secrets keeps Reason and scrubs embedded Secret payloads in message, causes, and raw body.
	statusBody := []byte(`{"kind":"Status","reason":"Invalid","message":"bad: {\"kind\":\"Secret\",\"data\":{\"k\":\"` + leak + `\"}}","details":{"causes":[{"field":"stringData","reason":"FieldValueInvalid","message":"stringData:\n  pw: ` + leak + `_CAUSE\nbroken: ["}]}}`)
	typedSec := &corev1.Secret{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
		ObjectMeta: metav1.ObjectMeta{Name: "s1", Namespace: "default"},
		Data:       map[string][]byte{"k": []byte(leak + "_OBJ")},
	}
	statusErr := FormatAPIError("POST", "/api/v1/namespaces/default/secrets", 422, statusBody, typedSec)
	if strings.Contains(statusErr, leak) || strings.Contains(statusErr, base64.StdEncoding.EncodeToString([]byte(leak+"_OBJ"))) {
		t.Fatalf("FormatAPIError /secrets Status leaked secret:\n%s", statusErr)
	}
	for _, want := range []string{
		"Reason : Invalid",
		"Message: " + redactedSecretPayload,
		"[stringData] FieldValueInvalid: " + redactedSecretPayload,
		"Object YAML that caused the issue (Secret default/s1)",
	} {
		if !strings.Contains(statusErr, want) {
			t.Fatalf("FormatAPIError /secrets Status missing %q:\n%s", want, statusErr)
		}
	}

	// 2. Kindless Status (status=="Failure" && message!="") is parsed and redacted properly.
	kindlessSecretStatus := []byte(`{"status":"Failure","reason":"Invalid","message":"bad: {\"kind\":\"Secret\",\"data\":{\"k\":\"` + leak + `\"}}"}`)
	kindlessErr := FormatAPIError("SSA PATCH", "/api/v1/namespaces/default/secrets/s1", 422, kindlessSecretStatus, nil)
	if strings.Contains(kindlessErr, leak) || !strings.Contains(kindlessErr, "Reason : Invalid") || !strings.Contains(kindlessErr, "Message: "+redactedSecretPayload) {
		t.Fatalf("FormatAPIError kindless Status unexpected output:\n%s", kindlessErr)
	}

	// 3. Benign Status on /secrets preserves Reason and benign Message while redacting kindless submitted object.
	alreadyExists := []byte(`{"kind":"Status","reason":"AlreadyExists","message":"secrets \"s1\": already exists"}`)
	kindlessObj := map[string]any{"data": map[string]any{"k": leak}}
	aeErr := FormatAPIError("POST", "/api/v1/namespaces/default/secrets", 409, alreadyExists, kindlessObj)
	if strings.Contains(aeErr, leak) || !strings.Contains(aeErr, "Reason : AlreadyExists") || !strings.Contains(aeErr, `Message: secrets "s1": already exists`) {
		t.Fatalf("FormatAPIError /secrets AlreadyExists unexpected output:\n%s", aeErr)
	}

	// 4. Non-Status Secret-containing error bodies (List JSON or truncated JSON) fail closed.
	for _, body := range [][]byte{
		[]byte(`{"kind":"List","items":[{"kind":"ConfigMap","data":{"pub":"ok"}},{"kind":"Secret","data":{"k":"` + leak + `"}}]}`),
		[]byte("{\n  \"stringData\": {\n    \"token\": \"" + leak + "\"\n"),
	} {
		apiErr := FormatAPIError("POST", "/api/v1/namespaces/default/items", 400, body, nil)
		if strings.Contains(apiErr, leak) || !strings.Contains(apiErr, redactedSecretPayload) {
			t.Fatalf("FormatAPIError non-Status secret body leaked:\n%s", apiErr)
		}
	}

	// 5. Benign kindless Status on non-secret path with ConfigMap strips last-applied-configuration and keeps data.
	benignStatus := []byte(`{"status":"Failure","reason":"Forbidden","message":"configmaps \"cm1\" is forbidden"}`)
	cmObj := &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        "cm1",
			Namespace:   "default",
			Annotations: map[string]string{lastAppliedAnnotation: `{"secret":"` + leak + `"}`},
		},
		Data: map[string]string{"pub": "visible"},
	}
	benignErr := FormatAPIError("SSA PATCH", "/api/v1/namespaces/default/configmaps/cm1", 403, benignStatus, cmObj)
	if strings.Contains(benignErr, leak) {
		t.Fatalf("FormatAPIError benign ConfigMap leaked last-applied-configuration:\n%s", benignErr)
	}
	for _, want := range []string{
		"Reason : Forbidden",
		`Message: configmaps "cm1" is forbidden`,
		"Object YAML that caused the issue (ConfigMap default/cm1)",
		"pub: visible",
		redactedAnnotationValue,
	} {
		if !strings.Contains(benignErr, want) {
			t.Fatalf("FormatAPIError benign ConfigMap missing %q:\n%s", want, benignErr)
		}
	}
}
