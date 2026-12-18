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
