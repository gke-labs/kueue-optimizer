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
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"strings"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	redactedSecretPayload   = "<REDACTED Secret payload>"
	redactedAnnotationValue = "[REDACTED]"
	lastAppliedAnnotation   = "kubectl.kubernetes.io/last-applied-configuration"
)

var (
	secretKindPattern    = regexp.MustCompile(`(?:\\?"kind\\?"\s*:\s*\\?"Secret(?:List)?\\?"|\bkind\s*:\s*(?:"Secret(?:List)?"|'Secret(?:List)?'|Secret(?:List)?\b))`)
	explicitKindPattern  = regexp.MustCompile(`(?:"kind"\s*:\s*"([^"]+)"|\bkind\s*:\s*(?:"([^"]+)"|'([^']+)'|([A-Za-z0-9_.-]+)))`)
	rawStringDataPattern = regexp.MustCompile(`(?:\\?["']stringData\\?["']\s*:|\bstringData\s*:)`)
	rawDataFieldPattern  = regexp.MustCompile(`(?:\\?["']data\\?["']\s*:|\bdata\s*:)`)
	rawTypeFieldPattern  = regexp.MustCompile(`(?:\\?["']type\\?["']\s*:|\btype\s*:)`)
)

// IsSecretPath returns true if a Kubernetes REST API path targets Secrets.
func IsSecretPath(path string) bool {
	clean := strings.ToLower(strings.SplitN(path, "?", 2)[0])
	return strings.HasSuffix(clean, "/secrets") || strings.Contains(clean, "/secrets/")
}

func isSecretShapedMap(m map[string]any) bool {
	if m == nil {
		return false
	}
	kind := schema.AsString(m["kind"])
	if kind == "Secret" || kind == "SecretList" {
		return true
	}
	if _, hasStringData := m["stringData"]; hasStringData {
		return true
	}
	if kind != "" {
		return false
	}
	_, hasData := m["data"]
	_, hasType := m["type"]
	return hasData && hasType
}

func looksLikeSecretText(raw string) bool {
	if secretKindPattern.MatchString(raw) || rawStringDataPattern.MatchString(raw) {
		return true
	}
	if !rawDataFieldPattern.MatchString(raw) || !rawTypeFieldPattern.MatchString(raw) {
		return false
	}
	if strings.Contains(raw, "\n---") || strings.Contains(raw, "\n...") {
		return true
	}
	m := explicitKindPattern.FindStringSubmatch(raw)
	if len(m) == 0 {
		return true
	}
	kind := m[1] + m[2] + m[3] + m[4]
	return kind == "" || kind == "Secret" || kind == "SecretList" || kind == "List"
}

func redactMap(m map[string]any) any {
	if m == nil {
		return nil
	}
	if isSecretShapedMap(m) {
		return redactedSecretPayload
	}
	out := m
	cloned := false
	clone := func() {
		if !cloned {
			out = maps.Clone(m)
			cloned = true
		}
	}

	kind := schema.AsString(m["kind"])
	if kind == "" || kind == "List" || strings.HasSuffix(kind, "List") {
		if items := schema.AsSlice(m["items"]); items != nil {
			clone()
			redactedItems := make([]any, len(items))
			for i, item := range items {
				redactedItems[i] = RedactObjForLogging(item, "", false)
			}
			out["items"] = redactedItems
		}
	}

	if meta, ok := out["metadata"].(map[string]any); ok {
		switch anns := meta["annotations"].(type) {
		case map[string]any:
			if _, ok := anns[lastAppliedAnnotation]; ok {
				clone()
				newMeta, newAnns := maps.Clone(meta), maps.Clone(anns)
				newAnns[lastAppliedAnnotation] = redactedAnnotationValue
				newMeta["annotations"] = newAnns
				out["metadata"] = newMeta
			}
		case map[string]string:
			if _, ok := anns[lastAppliedAnnotation]; ok {
				clone()
				newMeta, newAnns := maps.Clone(meta), maps.Clone(anns)
				newAnns[lastAppliedAnnotation] = redactedAnnotationValue
				newMeta["annotations"] = newAnns
				out["metadata"] = newMeta
			}
		}
	}
	return out
}

// RedactObjForLogging redacts Secret/SecretList payloads fail-closed and strips
// kubectl last-applied-configuration annotations without mutating obj.
func RedactObjForLogging(obj any, path string, forceSecret bool) any {
	if obj == nil {
		return nil
	}
	if forceSecret || IsSecretPath(path) {
		return redactedSecretPayload
	}
	switch tv := obj.(type) {
	case *corev1.Secret, corev1.Secret, *corev1.SecretList, corev1.SecretList, []*corev1.Secret, []corev1.Secret:
		return redactedSecretPayload
	case map[string]any:
		return redactMap(tv)
	case *unstructured.Unstructured:
		if tv == nil {
			return nil
		}
		return redactMap(tv.Object)
	case unstructured.Unstructured:
		return redactMap(tv.Object)
	case []map[string]any:
		if tv == nil {
			return nil
		}
		out := make([]any, len(tv))
		for i, item := range tv {
			out[i] = RedactObjForLogging(item, path, false)
		}
		return out
	case []any:
		if tv == nil {
			return nil
		}
		out := make([]any, len(tv))
		for i, item := range tv {
			out[i] = RedactObjForLogging(item, path, false)
		}
		return out
	case string:
		return RedactRawTextForLogging(tv, path, false)
	case []byte:
		return RedactRawTextForLogging(string(tv), path, false)
	default:
		raw, err := json.Marshal(tv)
		if err != nil {
			return tv
		}
		var decoded any
		if json.Unmarshal(raw, &decoded) != nil {
			return tv
		}
		switch d := decoded.(type) {
		case map[string]any, []any:
			return RedactObjForLogging(d, path, false)
		}
		return tv
	}
}

// RedactRawTextForLogging redacts Secret payloads fail-closed in raw JSON, YAML, or plain text.
func RedactRawTextForLogging(raw, path string, forceSecret bool) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	if forceSecret || IsSecretPath(path) || looksLikeSecretText(raw) {
		return redactedSecretPayload
	}
	return raw
}

func formatRedactedObjAsYAML(safeObj any) string {
	if safeObj == nil {
		return ""
	}
	if s, ok := safeObj.(string); ok {
		return s
	}
	return strings.TrimRight(schema.ObjToPrettyYAML(safeObj), "\n")
}

// FormatAPIError builds a Kubernetes API error message containing parsed Status
// details and Secret-redacted YAML of the submitted object.
func FormatAPIError(operation, path string, status int, data []byte, obj any) string {
	rawErr := strings.TrimSpace(string(data))
	displayErr := RedactRawTextForLogging(rawErr, path, false)

	var statusLines []string
	var errJSON map[string]any
	if rawErr != "" && json.Unmarshal([]byte(rawErr), &errJSON) == nil {
		kind := schema.AsString(errJSON["kind"])
		if kind == "Status" || (kind == "" && schema.AsString(errJSON["status"]) == "Failure" && schema.AsString(errJSON["message"]) != "") {
			msg, reason := schema.AsString(errJSON["message"]), schema.AsString(errJSON["reason"])
			scrub := IsSecretPath(path) || looksLikeSecretText(rawErr)
			if scrub && looksLikeSecretText(msg) {
				msg = redactedSecretPayload
			}
			if msg != "" || reason != "" {
				if reason == "" {
					reason = "Unknown"
				}
				statusLines = append(statusLines, "  Reason : "+reason, "  Message: "+msg)
			}
			if details := schema.AsMap(errJSON["details"]); details != nil {
				for _, cm := range schema.SliceOfMaps(details["causes"]) {
					cField, cReason, cMsg := schema.AsString(cm["field"]), schema.AsString(cm["reason"]), schema.AsString(cm["message"])
					if scrub && looksLikeSecretText(cMsg) {
						cMsg = redactedSecretPayload
					}
					if cField != "" {
						cReason = "[" + cField + "] " + cReason
					}
					statusLines = append(statusLines, fmt.Sprintf("  Cause  : %s: %s", cReason, cMsg))
				}
			}
		}
	}

	lines := []string{fmt.Sprintf("%s %s failed with HTTP %d: %s", operation, path, status, displayErr)}
	lines = append(lines, statusLines...)
	if obj != nil {
		hdr := schema.DescribeK8sObjHeader(obj)
		safe := RedactObjForLogging(obj, path, false)
		lines = append(lines,
			fmt.Sprintf("\n--- Object YAML that caused the issue (%s) ---", hdr),
			formatRedactedObjAsYAML(safe),
			"---",
		)
	}
	return strings.Join(lines, "\n")
}
