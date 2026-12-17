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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"sort"
	"strings"

	"go.yaml.in/yaml/v3"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	redactedPlaceholder   = "<REDACTED>"
	redactedSecretPayload = "<REDACTED Secret payload>"
	lastAppliedAnnotation = "kubectl.kubernetes.io/last-applied-configuration"
)

var (
	secretKindPattern = regexp.MustCompile(`(?:"kind"\s*:\s*"Secret"|\bkind\s*:\s*Secret\b)`)
	k8sTopKeyOrder    = map[string]int{
		"apiVersion": 0,
		"kind":       1,
		"metadata":   2,
		"value":      3,
		"spec":       4,
		"status":     5,
	}
	k8sMetaKeyOrder = map[string]int{
		"name":              0,
		"namespace":         1,
		"uid":               2,
		"creationTimestamp": 3,
		"labels":            4,
		"annotations":       5,
	}
)

// IsSecretPath returns true if a Kubernetes REST API path targets Secrets.
func IsSecretPath(path string) bool {
	clean := strings.ToLower(strings.SplitN(path, "?", 2)[0])
	return strings.HasSuffix(clean, "/secrets") || strings.Contains(clean, "/secrets/")
}

func redactSecretMap(doc map[string]any, forceSecret bool) map[string]any {
	if doc == nil {
		return nil
	}
	kind := stringFromAny(doc["kind"])
	if kind == "List" || strings.HasSuffix(kind, "List") {
		if items, ok := asAnySlice(doc["items"]); ok {
			itemForceSecret := forceSecret || kind == "SecretList"
			out := maps.Clone(doc)
			redactedItems := make([]any, len(items))
			for i, item := range items {
				if m, ok := item.(map[string]any); ok {
					redactedItems[i] = redactSecretMap(m, itemForceSecret)
				} else {
					redactedItems[i] = item
				}
			}
			out["items"] = redactedItems
			return out
		}
	}
	if !forceSecret && kind != "Secret" {
		return doc
	}

	redacted := maps.Clone(doc)
	for _, secretField := range []string{"data", "stringData"} {
		val, exists := redacted[secretField]
		if !exists {
			continue
		}
		switch tv := val.(type) {
		case map[string]any:
			scrubbed := make(map[string]any, len(tv))
			for k := range tv {
				scrubbed[k] = redactedPlaceholder
			}
			redacted[secretField] = scrubbed
		case map[string]string:
			scrubbed := make(map[string]any, len(tv))
			for k := range tv {
				scrubbed[k] = redactedPlaceholder
			}
			redacted[secretField] = scrubbed
		case map[string][]byte:
			scrubbed := make(map[string]any, len(tv))
			for k := range tv {
				scrubbed[k] = redactedPlaceholder
			}
			redacted[secretField] = scrubbed
		case nil:
			// leave nil intact
		default:
			redacted[secretField] = redactedPlaceholder
		}
	}

	if meta, ok := redacted["metadata"].(map[string]any); ok {
		if anns, ok := meta["annotations"].(map[string]any); ok {
			if _, hasLastApplied := anns[lastAppliedAnnotation]; hasLastApplied {
				newMeta := maps.Clone(meta)
				newAnns := maps.Clone(anns)
				newAnns[lastAppliedAnnotation] = redactedPlaceholder
				newMeta["annotations"] = newAnns
				redacted["metadata"] = newMeta
			}
		}
	}
	return redacted
}

// RedactObjForLogging scrubs Secret data, stringData, and last-applied-configuration
// annotations before formatting objects into logs or error messages. It never mutates obj.
func RedactObjForLogging(obj any, path string, forceSecret bool) any {
	isSecPath := forceSecret || IsSecretPath(path)
	if obj == nil {
		return nil
	}

	switch tv := obj.(type) {
	case map[string]any:
		return redactSecretMap(tv, isSecPath)
	case *unstructured.Unstructured:
		if tv == nil {
			return nil
		}
		return redactSecretMap(tv.Object, isSecPath)
	case []map[string]any:
		out := make([]any, len(tv))
		for i, item := range tv {
			out[i] = redactSecretMap(item, isSecPath)
		}
		return out
	case []any:
		out := make([]any, len(tv))
		for i, item := range tv {
			if m, ok := item.(map[string]any); ok {
				out[i] = redactSecretMap(m, isSecPath)
			} else {
				out[i] = item
			}
		}
		return out
	case []byte:
		return redactTextToStructuredOrString(string(tv), isSecPath)
	case string:
		return redactTextToStructuredOrString(tv, isSecPath)
	default:
		raw, err := json.Marshal(tv)
		if err == nil {
			var decoded any
			if json.Unmarshal(raw, &decoded) == nil {
				switch d := decoded.(type) {
				case map[string]any:
					return redactSecretMap(d, isSecPath)
				case []any:
					return RedactObjForLogging(d, path, isSecPath)
				}
			}
		}
		if isSecPath {
			return redactedSecretPayload
		}
		return obj
	}
}

func redactTextToStructuredOrString(text string, isSecPath bool) any {
	stripped := strings.TrimSpace(text)
	if stripped == "" {
		return stripped
	}

	var parsedJSON any
	if err := json.Unmarshal([]byte(stripped), &parsedJSON); err == nil {
		switch pj := parsedJSON.(type) {
		case map[string]any:
			return redactSecretMap(pj, isSecPath)
		case []any:
			out := make([]any, len(pj))
			for i, item := range pj {
				if m, ok := item.(map[string]any); ok {
					out[i] = redactSecretMap(m, isSecPath)
				} else {
					out[i] = item
				}
			}
			return out
		}
	}

	if docs, ok := tryParseYAMLMaps(stripped); ok && len(docs) > 0 {
		redacted := make([]any, len(docs))
		for i, d := range docs {
			redacted[i] = redactSecretMap(d, isSecPath)
		}
		if len(redacted) == 1 {
			return redacted[0]
		}
		return redacted
	}

	if isSecPath || secretKindPattern.MatchString(stripped) {
		return redactedSecretPayload
	}
	return text
}

func tryParseYAMLMaps(text string) ([]map[string]any, bool) {
	dec := yaml.NewDecoder(strings.NewReader(text))
	var docs []map[string]any
	for {
		var node yaml.Node
		err := dec.Decode(&node)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, false
		}
		if node.Kind == 0 {
			continue
		}
		var raw any
		if err := node.Decode(&raw); err != nil {
			return nil, false
		}
		if raw == nil {
			continue
		}
		norm := normalizeYAMLValue(raw)
		m, ok := norm.(map[string]any)
		if !ok {
			return nil, false
		}
		docs = append(docs, m)
	}
	return docs, len(docs) > 0
}

// RedactRawTextForLogging redacts Secret payloads in raw JSON, YAML, or plain text
// before emitting them to logs or error strings.
func RedactRawTextForLogging(raw, path string, forceSecret bool) string {
	isSecPath := forceSecret || IsSecretPath(path)
	stripped := strings.TrimSpace(raw)
	if stripped == "" {
		return ""
	}
	redacted := redactTextToStructuredOrString(raw, isSecPath)
	switch v := redacted.(type) {
	case string:
		return v
	default:
		return strings.TrimRight(FormatObjAsYAML(v), "\n")
	}
}

// DescribeK8sObjHeader returns a short "<Kind> <ns>/<name>" or "<Kind> <name>" header.
func DescribeK8sObjHeader(obj any) string {
	m, ok := obj.(map[string]any)
	if !ok || m == nil {
		return "Object"
	}
	kind := stringFromAny(m["kind"])
	if kind == "" {
		kind = "Object"
	}
	meta, _ := m["metadata"].(map[string]any)
	name := stringFromAny(meta["name"])
	ns := stringFromAny(meta["namespace"])
	switch {
	case ns != "" && name != "":
		return fmt.Sprintf("%s %s/%s", kind, ns, name)
	case name != "":
		return fmt.Sprintf("%s %s", kind, name)
	default:
		return kind
	}
}

// FormatObjAsYAML renders an arbitrary Go object as clean, Kubernetes-key-ordered YAML.
func FormatObjAsYAML(obj any) string {
	if obj == nil {
		return ""
	}
	if s, ok := obj.(string); ok {
		return s
	}
	if docs, ok := obj.([]any); ok && len(docs) > 1 {
		allMaps := true
		for _, d := range docs {
			if _, isMap := d.(map[string]any); !isMap {
				allMaps = false
				break
			}
		}
		if allMaps {
			parts := make([]string, 0, len(docs))
			for _, d := range docs {
				parts = append(parts, strings.TrimRight(FormatObjAsYAML(d), "\n"))
			}
			return strings.Join(parts, "\n---\n")
		}
	}

	node, err := toOrderedYAMLNode(obj, 0, "")
	if err != nil {
		b, mErr := yaml.Marshal(obj)
		if mErr != nil {
			return fmt.Sprint(obj)
		}
		return strings.TrimRight(string(b), "\n")
	}
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(node); err != nil {
		return fmt.Sprint(obj)
	}
	_ = enc.Close()
	return strings.TrimRight(buf.String(), "\n")
}

func toOrderedYAMLNode(v any, depth int, parentKey string) (*yaml.Node, error) {
	switch tv := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(tv))
		for k := range tv {
			keys = append(keys, k)
		}
		sortK8sKeys(keys, depth, parentKey)
		n := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		for _, k := range keys {
			var kn yaml.Node
			if err := kn.Encode(k); err != nil {
				return nil, err
			}
			vn, err := toOrderedYAMLNode(tv[k], depth+1, k)
			if err != nil {
				return nil, err
			}
			n.Content = append(n.Content, &kn, vn)
		}
		return n, nil
	case []any:
		n := &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
		for _, item := range tv {
			in, err := toOrderedYAMLNode(item, depth+1, "")
			if err != nil {
				return nil, err
			}
			n.Content = append(n.Content, in)
		}
		return n, nil
	default:
		var n yaml.Node
		if err := n.Encode(v); err != nil {
			return nil, err
		}
		return &n, nil
	}
}

func sortK8sKeys(keys []string, depth int, parentKey string) {
	var order map[string]int
	if depth == 0 {
		order = k8sTopKeyOrder
	} else if parentKey == "metadata" {
		order = k8sMetaKeyOrder
	}
	sort.Slice(keys, func(i, j int) bool {
		if order != nil {
			pi, oki := order[keys[i]]
			pj, okj := order[keys[j]]
			if !oki {
				pi = 99
			}
			if !okj {
				pj = 99
			}
			if pi != pj {
				return pi < pj
			}
		}
		return keys[i] < keys[j]
	})
}

// FormatAPIError builds a detailed Kubernetes API error message containing parsed Status
// details and Secret-redacted YAML of the submitted object and optional existing server object.
func FormatAPIError(operation, path string, status int, data []byte, obj, serverObj any) string {
	rawErr := strings.TrimSpace(string(data))
	displayErr := rawErr

	var statusLines []string
	var errJSON map[string]any
	if rawErr != "" && json.Unmarshal([]byte(rawErr), &errJSON) == nil {
		if stringFromAny(errJSON["kind"]) == "Status" {
			msg := stringFromAny(errJSON["message"])
			reason := stringFromAny(errJSON["reason"])
			if msg != "" || reason != "" {
				if reason == "" {
					reason = "Unknown"
				}
				statusLines = append(statusLines,
					"  Reason : "+reason,
					"  Message: "+msg,
				)
			}
			if details, ok := errJSON["details"].(map[string]any); ok {
				if causes, ok := asAnySlice(details["causes"]); ok {
					for _, c := range causes {
						cm, ok := c.(map[string]any)
						if !ok {
							continue
						}
						cField := stringFromAny(cm["field"])
						cReason := stringFromAny(cm["reason"])
						cMsg := stringFromAny(cm["message"])
						fieldPrefix := ""
						if cField != "" {
							fieldPrefix = fmt.Sprintf("[%s] ", cField)
						}
						statusLines = append(statusLines, fmt.Sprintf("  Cause  : %s%s: %s", fieldPrefix, cReason, cMsg))
					}
				}
			}
		} else if IsSecretPath(path) || stringFromAny(errJSON["kind"]) == "Secret" || stringFromAny(errJSON["kind"]) == "SecretList" {
			displayErr = RedactRawTextForLogging(rawErr, path, false)
		}
	} else if rawErr != "" && (IsSecretPath(path) || secretKindPattern.MatchString(rawErr)) {
		displayErr = RedactRawTextForLogging(rawErr, path, false)
	}

	lines := []string{fmt.Sprintf("%s %s failed with HTTP %d: %s", operation, path, status, displayErr)}
	lines = append(lines, statusLines...)

	if obj != nil {
		safeObj := RedactObjForLogging(obj, path, false)
		hdr := DescribeK8sObjHeader(safeObj)
		yamlStr := strings.TrimRight(FormatObjAsYAML(safeObj), "\n")
		lines = append(lines,
			fmt.Sprintf("\n--- Object YAML that caused the issue (%s) ---", hdr),
			yamlStr,
			"---",
		)
		if serverObj != nil {
			safeSrv := RedactObjForLogging(serverObj, path, false)
			srvHdr := DescribeK8sObjHeader(safeSrv)
			srvYAML := strings.TrimRight(FormatObjAsYAML(safeSrv), "\n")
			lines = append(lines,
				fmt.Sprintf("--- Existing Object YAML on API Server (%s) ---", srvHdr),
				srvYAML,
				"---",
			)
		}
	} else if serverObj != nil {
		safeSrv := RedactObjForLogging(serverObj, path, false)
		hdr := DescribeK8sObjHeader(safeSrv)
		yamlStr := strings.TrimRight(FormatObjAsYAML(safeSrv), "\n")
		lines = append(lines,
			fmt.Sprintf("\n--- Object YAML that caused the issue (%s) ---", hdr),
			yamlStr,
			"---",
		)
	}

	return strings.Join(lines, "\n")
}

func stringFromAny(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func asAnySlice(v any) ([]any, bool) {
	switch tv := v.(type) {
	case []any:
		return tv, true
	case []map[string]any:
		out := make([]any, len(tv))
		for i, m := range tv {
			out[i] = m
		}
		return out, true
	default:
		return nil, false
	}
}
