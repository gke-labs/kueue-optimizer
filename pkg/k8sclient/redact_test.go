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
		mustKeep []string
	}{
		{
			name:     "multiline kindless JSON unclosed stringData",
			raw:      "{\n  \"metadata\": {\"name\": \"pub-meta\"},\n  \"stringData\": {\n    \"token\": \"SUPER_SECRET_1\",\n    \"pw\": \"SUPER_SECRET_2\"\n",
			mustHide: []string{"SUPER_SECRET_1", "SUPER_SECRET_2"},
			mustKeep: []string{"pub-meta"},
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
			mustKeep: []string{"keep-nl"},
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
			mustKeep: []string{"public-ok"},
		},
		{
			name:     "escaped backslash before closing quote closes block",
			raw:      `{"stringData": {"a": "end\\"}, "note": "public-ok", broken`,
			mustHide: []string{`end\\`},
			mustKeep: []string{"public-ok"},
		},
		{
			name:     "triple backslash before quote stays inside string",
			raw:      `{"stringData": {"a": "sec\\\"}ret", "b": "also-secret"}, "note": "public-ok", broken`,
			mustHide: []string{`sec\\\"}ret`, "also-secret"},
			mustKeep: []string{"public-ok"},
		},
		{
			name:     "secrets and last-applied-configuration fields scrubbed",
			raw:      `{"stringData": {"a": "s1"}, "secrets": {"b": "s}2"}, "kubectl.kubernetes.io/last-applied-configuration": "{\"data\":{\"k\":\"s3\"}}", "note": "public-ok", broken`,
			mustHide: []string{"s1", "s}2", "s3"},
			mustKeep: []string{"public-ok"},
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
			mustKeep: []string{"public-yaml"},
		},
		{
			name:     "multiline YAML flow mapping unclosed fails closed",
			raw:      "type: Opaque\ndata: {\n  token: \"yaml-unclosed-secret\"\n  next: \"yaml-second-secret\"\n",
			mustHide: []string{"yaml-unclosed-secret", "yaml-second-secret"},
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
			if !strings.Contains(out, "<REDACTED") {
				t.Fatalf("missing redaction marker in output:\n%s", out)
			}
			for _, keep := range tc.mustKeep {
				if !strings.Contains(out, keep) {
					t.Fatalf("expected non-secret %q to be preserved in output:\n%s", keep, out)
				}
			}
		})
	}

	// FormatAPIError on a non-/secrets path also scrubs multi-line malformed kindless JSON.
	apiErr := FormatAPIError("POST", "/api/v1/namespaces/default/items", 400, []byte("{\n  \"stringData\": {\n    \"token\": \"API_ERR_SECRET\"\n"), nil, nil)
	if strings.Contains(apiErr, "API_ERR_SECRET") || !strings.Contains(apiErr, "<REDACTED") {
		t.Fatalf("FormatAPIError leaked secret:\n%s", apiErr)
	}
}
