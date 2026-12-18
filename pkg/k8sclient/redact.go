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
	redactedPlaceholder   = "<REDACTED>"
	redactedSecretPayload = "<REDACTED Secret payload>"
	lastAppliedAnnotation = "kubectl.kubernetes.io/last-applied-configuration"
)

var (
	secretKindPattern = regexp.MustCompile(
		`(?:"kind"\s*:\s*"Secret(?:List)?"|\bkind\s*:\s*(?:"Secret(?:List)?"|'Secret(?:List)?'|Secret(?:List)?\b))`,
	)
	explicitKindPattern  = regexp.MustCompile(`(?:"kind"\s*:\s*"([^"]+)"|\bkind\s*:\s*(?:"([^"]+)"|'([^']+)'|([A-Za-z0-9_.-]+)))`)
	rawStringDataPattern = regexp.MustCompile(`(?m)(?:"stringData"\s*:|\bstringData\s*:)`)
	rawDataFieldPattern  = regexp.MustCompile(`(?m)(?:"data"\s*:|\bdata\s*:)`)
	rawTypeFieldPattern  = regexp.MustCompile(`(?m)(?:"type"\s*:|\btype\s*:)`)
	jsonSecretKeys       = []string{"data", "stringData", "secrets", lastAppliedAnnotation}
)

// IsSecretPath returns true if a Kubernetes REST API path targets Secrets.
func IsSecretPath(path string) bool {
	clean := strings.ToLower(strings.SplitN(path, "?", 2)[0])
	return strings.HasSuffix(clean, "/secrets") || strings.Contains(clean, "/secrets/")
}

func isSecretShapedMap(doc map[string]any) bool {
	if doc == nil {
		return false
	}
	kind := schema.AsString(doc["kind"])
	if kind == "Secret" {
		return true
	}
	if kind != "" {
		return false
	}
	if _, hasStringData := doc["stringData"]; hasStringData {
		return true
	}
	_, hasData := doc["data"]
	_, hasType := doc["type"]
	return hasData && hasType
}

func redactSecretMap(doc map[string]any, forceSecret bool) map[string]any {
	if doc == nil {
		return nil
	}
	kind := schema.AsString(doc["kind"])
	if kind == "" || kind == "List" || strings.HasSuffix(kind, "List") {
		if items := schema.AsSlice(doc["items"]); items != nil {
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
	if !forceSecret && !isSecretShapedMap(doc) {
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
	case *corev1.Secret:
		if tv == nil {
			return nil
		}
		return redactMarshaledObject(tv, path, true)
	case corev1.Secret:
		return redactMarshaledObject(tv, path, true)
	case *corev1.SecretList:
		if tv == nil {
			return nil
		}
		return redactMarshaledObject(tv, path, true)
	case corev1.SecretList:
		return redactMarshaledObject(tv, path, true)
	case []byte:
		return redactTextToStructuredOrString(string(tv), isSecPath)
	case string:
		return redactTextToStructuredOrString(tv, isSecPath)
	default:
		return redactMarshaledObject(tv, path, isSecPath)
	}
}

func redactMarshaledObject(obj any, path string, isSecPath bool) any {
	raw, err := json.Marshal(obj)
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

func hasExplicitNonSecretKind(text string) bool {
	matches := explicitKindPattern.FindAllStringSubmatch(text, -1)
	if len(matches) == 0 {
		return false
	}
	for _, m := range matches {
		k := m[1]
		if k == "" {
			k = m[2]
		}
		if k == "" {
			k = m[3]
		}
		if k == "" {
			k = m[4]
		}
		if k == "Secret" || k == "SecretList" {
			return false
		}
	}
	return true
}

func isUnparseableSecretText(text string) bool {
	if secretKindPattern.MatchString(text) {
		return true
	}
	if rawStringDataPattern.MatchString(text) {
		return true
	}
	if !hasExplicitNonSecretKind(text) && rawDataFieldPattern.MatchString(text) && rawTypeFieldPattern.MatchString(text) {
		return true
	}
	return false
}

func isJSONWhitespace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

func precededByOddBackslashes(s string, idx int) bool {
	count := 0
	for p := idx - 1; p >= 0 && s[p] == '\\'; p-- {
		count++
	}
	return count%2 == 1
}

// matchJSONSecretKeyAt checks whether text[start:] begins with a double-quoted secret field
// key followed by optional whitespace and ':'. It returns the index of ':' on match.
func matchJSONSecretKeyAt(text string, start int) (colonIdx int, ok bool) {
	if start >= len(text) || text[start] != '"' || precededByOddBackslashes(text, start) {
		return 0, false
	}
	for _, key := range jsonSecretKeys {
		endQuote := start + 1 + len(key)
		if endQuote >= len(text) || text[endQuote] != '"' || text[start+1:endQuote] != key {
			continue
		}
		p := endQuote + 1
		for p < len(text) && isJSONWhitespace(text[p]) {
			p++
		}
		if p < len(text) && text[p] == ':' {
			return p, true
		}
	}
	return 0, false
}

// scanJSONStringEnd returns the index immediately after the closing quote of a JSON string
// starting at start. If the string is unclosed or contains a raw CR/LF, it fails closed by
// returning len(text).
func scanJSONStringEnd(text string, start int) int {
	escaped := false
	for p := start + 1; p < len(text); p++ {
		ch := text[p]
		if ch == '\n' || ch == '\r' {
			return len(text)
		}
		if escaped {
			escaped = false
			continue
		}
		if ch == '\\' {
			escaped = true
			continue
		}
		if ch == '"' {
			return p + 1
		}
	}
	return len(text)
}

// scanJSONBalancedEnd returns the index immediately after the matching '}' or ']' for the
// JSON container starting at start, tracking quoted strings and backslash escapes across lines.
// Unclosed containers, mismatched delimiters, or raw CR/LF inside strings fail closed to len(text).
func scanJSONBalancedEnd(text string, start int) int {
	var stack []byte
	inString := false
	escaped := false
	for p := start; p < len(text); p++ {
		ch := text[p]
		if inString {
			if ch == '\n' || ch == '\r' {
				return len(text)
			}
			if escaped {
				escaped = false
			} else if ch == '\\' {
				escaped = true
			} else if ch == '"' {
				inString = false
			}
			continue
		}
		switch ch {
		case '"':
			inString = true
		case '{':
			stack = append(stack, '}')
		case '[':
			stack = append(stack, ']')
		case '}', ']':
			if len(stack) == 0 || stack[len(stack)-1] != ch {
				return len(text)
			}
			stack = stack[:len(stack)-1]
			if len(stack) == 0 {
				return p + 1
			}
		}
	}
	return len(text)
}

// redactJSONSecretFields scans text for JSON-style secret fields (single- or multi-line)
// using brace/quote/escape-aware scanning and replaces their values with redactedPlaceholder,
// failing closed to EOF whenever a value is unclosed or structurally malformed.
func redactJSONSecretFields(text string) (string, bool) {
	var b strings.Builder
	redactedAny := false
	lastEmit := 0
	for i := 0; i < len(text); {
		colonIdx, ok := matchJSONSecretKeyAt(text, i)
		if !ok {
			i++
			continue
		}
		afterColon := colonIdx + 1
		for afterColon < len(text) && (text[afterColon] == ' ' || text[afterColon] == '\t') {
			afterColon++
		}
		valStart := afterColon
		for valStart < len(text) && isJSONWhitespace(text[valStart]) {
			valStart++
		}
		var valEnd int
		if valStart >= len(text) {
			valEnd = len(text)
		} else {
			switch text[valStart] {
			case '{', '[':
				valEnd = scanJSONBalancedEnd(text, valStart)
			case '"':
				valEnd = scanJSONStringEnd(text, valStart)
			default:
				valEnd = valStart
				for valEnd < len(text) && !isJSONWhitespace(text[valEnd]) && text[valEnd] != ',' && text[valEnd] != '}' && text[valEnd] != ']' {
					valEnd++
				}
			}
		}
		b.WriteString(text[lastEmit:afterColon])
		if afterColon == colonIdx+1 && valStart > afterColon {
			b.WriteByte(' ')
		}
		b.WriteString(redactedPlaceholder)
		redactedAny = true
		lastEmit = valEnd
		i = valEnd
	}
	if !redactedAny {
		return text, false
	}
	b.WriteString(text[lastEmit:])
	return b.String(), true
}

// advanceYAMLFlowStack tracks brace/bracket nesting across a line of a YAML flow collection.
// Returns ok=false on mismatched closers or unclosed quoted strings so callers fail closed.
func advanceYAMLFlowStack(line string, stack []byte) ([]byte, bool) {
	var quote byte
	escaped := false
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if quote == '"' {
			if escaped {
				escaped = false
			} else if ch == '\\' {
				escaped = true
			} else if ch == '"' {
				quote = 0
			}
			continue
		}
		if quote == '\'' {
			if ch == '\'' {
				if i+1 < len(line) && line[i+1] == '\'' {
					i++
				} else {
					quote = 0
				}
			}
			continue
		}
		switch ch {
		case '"', '\'':
			quote = ch
		case '#':
			if i == 0 || line[i-1] == ' ' || line[i-1] == '\t' {
				return stack, true
			}
		case '{':
			stack = append(stack, '}')
		case '[':
			stack = append(stack, ']')
		case '}', ']':
			if len(stack) == 0 || stack[len(stack)-1] != ch {
				return nil, false
			}
			stack = stack[:len(stack)-1]
		}
	}
	if quote != 0 {
		return nil, false
	}
	return stack, true
}

// redactUnparseableSecretFields scrubs data:/stringData: values in raw malformed
// YAML or JSON-like Secret text so partial payloads never leak credentials.
func redactUnparseableSecretFields(text string) (string, bool) {
	if !isUnparseableSecretText(text) {
		return text, false
	}
	scrubbed, redactedAny := redactJSONSecretFields(text)
	lines := strings.Split(scrubbed, "\n")
	out := make([]string, len(lines))
	inSecretBlock := false
	blockIndent := 0
	var flowStack []byte
	flowFailClosed := false

	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		indent := len(line) - len(strings.TrimLeft(line, " \t"))

		if flowFailClosed {
			out[i] = line[:indent] + redactedPlaceholder
			redactedAny = true
			continue
		}
		if len(flowStack) > 0 {
			nextStack, ok := advanceYAMLFlowStack(line, flowStack)
			if !ok {
				flowStack = nil
				flowFailClosed = true
			} else {
				flowStack = nextStack
			}
			out[i] = line[:indent] + redactedPlaceholder
			redactedAny = true
			continue
		}

		if inSecretBlock {
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				out[i] = line
				continue
			}
			if indent > blockIndent {
				prefix := line[:indent]
				if colonIdx := strings.IndexByte(trimmed, ':'); colonIdx > 0 {
					out[i] = prefix + trimmed[:colonIdx+1] + " " + redactedPlaceholder
				} else {
					out[i] = prefix + redactedPlaceholder
				}
				redactedAny = true
				continue
			}
			inSecretBlock = false
		}

		// Handle YAML-style data: / stringData: keys (block or inline/multi-line flow value).
		if strings.HasPrefix(trimmed, "data:") || strings.HasPrefix(trimmed, "stringData:") ||
			strings.HasPrefix(trimmed, "'data':") || strings.HasPrefix(trimmed, "'stringData':") {
			colonIdx := strings.IndexByte(line, ':')
			rest := strings.TrimSpace(line[colonIdx+1:])
			if rest == "" || strings.HasPrefix(rest, "#") {
				out[i] = line
				inSecretBlock = true
				blockIndent = indent
			} else {
				if strings.HasPrefix(rest, "{") || strings.HasPrefix(rest, "[") {
					nextStack, ok := advanceYAMLFlowStack(rest, nil)
					if !ok {
						flowFailClosed = true
					} else if len(nextStack) > 0 {
						flowStack = nextStack
					}
				}
				out[i] = line[:colonIdx+1] + " " + redactedPlaceholder
				redactedAny = true
			}
			continue
		}

		out[i] = line
	}

	if !redactedAny {
		return redactedSecretPayload, true
	}
	return strings.Join(out, "\n"), true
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

	if docs, err := ParseYAMLDocuments(stripped); err == nil && len(docs) > 0 {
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
	if scrubbed, ok := redactUnparseableSecretFields(text); ok {
		return scrubbed
	}
	return text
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
	return schema.DescribeK8sObjHeader(obj)
}

// FormatObjAsYAML renders an arbitrary Go object as clean, Kubernetes-key-ordered YAML,
// defensively scrubbing Secret data before formatting.
func FormatObjAsYAML(obj any) string {
	if obj == nil {
		return ""
	}
	safe := RedactObjForLogging(obj, "", false)
	if s, ok := safe.(string); ok {
		return s
	}
	return strings.TrimRight(schema.ObjToPrettyYAML(safe), "\n")
}

// FormatAPIError builds a detailed Kubernetes API error message containing parsed Status
// details and Secret-redacted YAML of the submitted object and optional existing server object.
func FormatAPIError(operation, path string, status int, data []byte, obj, serverObj any) string {
	rawErr := strings.TrimSpace(string(data))
	displayErr := rawErr

	var statusLines []string
	var errJSON map[string]any
	if rawErr != "" && json.Unmarshal([]byte(rawErr), &errJSON) == nil {
		if schema.AsString(errJSON["kind"]) == "Status" {
			msg := schema.AsString(errJSON["message"])
			reason := schema.AsString(errJSON["reason"])
			if msg != "" || reason != "" {
				if reason == "" {
					reason = "Unknown"
				}
				statusLines = append(statusLines,
					"  Reason : "+reason,
					"  Message: "+msg,
				)
			}
			if details := schema.AsMap(errJSON["details"]); details != nil {
				for _, cm := range schema.SliceOfMaps(details["causes"]) {
					cField := schema.AsString(cm["field"])
					cReason := schema.AsString(cm["reason"])
					cMsg := schema.AsString(cm["message"])
					fieldPrefix := ""
					if cField != "" {
						fieldPrefix = fmt.Sprintf("[%s] ", cField)
					}
					statusLines = append(statusLines, fmt.Sprintf("  Cause  : %s%s: %s", fieldPrefix, cReason, cMsg))
				}
			}
		} else if IsSecretPath(path) || isSecretShapedMap(errJSON) || schema.AsString(errJSON["kind"]) == "SecretList" {
			displayErr = RedactRawTextForLogging(rawErr, path, false)
		}
	} else if rawErr != "" && (IsSecretPath(path) || isUnparseableSecretText(rawErr)) {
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
