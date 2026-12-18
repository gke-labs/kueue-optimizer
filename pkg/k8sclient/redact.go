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
	"reflect"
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
		`(?:\\?"kind\\?"\s*:\s*\\?"Secret(?:List)?\\?"|\bkind\s*:\s*(?:"Secret(?:List)?"|'Secret(?:List)?'|Secret(?:List)?\b))`,
	)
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
	out, _ := redactSecretMapWithChanged(doc, forceSecret)
	return out
}

func redactSecretMapWithChanged(doc map[string]any, forceSecret bool) (map[string]any, bool) {
	if doc == nil {
		return nil, false
	}
	kind := schema.AsString(doc["kind"])
	var out map[string]any
	handledItems := false
	if kind == "" || kind == "List" || strings.HasSuffix(kind, "List") {
		if items := schema.AsSlice(doc["items"]); items != nil {
			handledItems = true
			itemForceSecret := forceSecret || kind == "SecretList"
			out = maps.Clone(doc)
			redactedItems := make([]any, len(items))
			for i, item := range items {
				redactedItems[i] = redactSliceItem(item, "", itemForceSecret)
			}
			out["items"] = redactedItems
		}
	}
	if !forceSecret && !isSecretShapedMap(doc) {
		for k, v := range doc {
			if handledItems && k == "items" {
				continue
			}
			rv, changed := redactNestedMapValue(v)
			if !changed {
				continue
			}
			if out == nil {
				out = maps.Clone(doc)
			}
			out[k] = rv
		}
		if out != nil {
			return out, true
		}
		return doc, false
	}

	redacted := out
	if redacted == nil {
		redacted = maps.Clone(doc)
	}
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
		switch anns := meta["annotations"].(type) {
		case map[string]any:
			if _, ok := anns[lastAppliedAnnotation]; ok {
				newMeta := maps.Clone(meta)
				newAnns := maps.Clone(anns)
				newAnns[lastAppliedAnnotation] = redactedPlaceholder
				newMeta["annotations"] = newAnns
				redacted["metadata"] = newMeta
			}
		case map[string]string:
			if _, ok := anns[lastAppliedAnnotation]; ok {
				newMeta := maps.Clone(meta)
				newAnns := maps.Clone(anns)
				newAnns[lastAppliedAnnotation] = redactedPlaceholder
				newMeta["annotations"] = newAnns
				redacted["metadata"] = newMeta
			}
		}
	}
	return redacted, true
}

func redactNestedMapValue(v any) (any, bool) {
	switch tv := v.(type) {
	case nil, string, bool,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, uintptr,
		float32, float64, json.Number:
		return v, false
	case map[string]any:
		return redactSecretMapWithChanged(tv, false)
	case []any:
		var out []any
		for i, item := range tv {
			rv, changed := redactNestedMapValue(item)
			if !changed {
				continue
			}
			if out == nil {
				out = make([]any, len(tv))
				copy(out, tv)
			}
			out[i] = rv
		}
		if out != nil {
			return out, true
		}
		return v, false
	default:
		return RedactObjForLogging(v, "", false), true
	}
}

func redactSliceItem(item any, path string, forceSecret bool) any {
	switch item.(type) {
	case nil, bool,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, uintptr,
		float32, float64, json.Number:
		return item
	default:
		return RedactObjForLogging(item, path, forceSecret)
	}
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
	case unstructured.Unstructured:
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
			out[i] = redactSliceItem(item, path, forceSecret)
		}
		return out
	case []*corev1.Secret:
		if tv == nil {
			return nil
		}
		out := make([]any, len(tv))
		for i, item := range tv {
			if item == nil {
				out[i] = nil
				continue
			}
			out[i] = RedactObjForLogging(item, path, true)
		}
		return out
	case []corev1.Secret:
		if tv == nil {
			return nil
		}
		out := make([]any, len(tv))
		for i := range tv {
			out[i] = RedactObjForLogging(&tv[i], path, true)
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

var (
	secretStructType     = reflect.TypeFor[corev1.Secret]()
	secretListStructType = reflect.TypeFor[corev1.SecretList]()
)

type visitPtrKey struct {
	typ reflect.Type
	ptr uintptr
}

// ensureTypedSecretKinds clones only the path to any nested corev1.Secret or
// corev1.SecretList whose Kind is not explicitly set, stamping Kind before JSON
// marshaling so empty TypeMeta/Type Secrets embedded in custom structs are always
// recognized and scrubbed without mutating caller inputs.
func ensureTypedSecretKinds(v reflect.Value, seen map[visitPtrKey]bool) (reflect.Value, bool) {
	if !v.IsValid() {
		return v, false
	}
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return v, false
		}
		key := visitPtrKey{typ: v.Type(), ptr: v.Pointer()}
		if seen[key] {
			return v, false
		}
		seen[key] = true
		defer delete(seen, key)
		elem, changed := ensureTypedSecretKinds(v.Elem(), seen)
		if !changed {
			return v, false
		}
		cp := reflect.New(v.Type().Elem())
		cp.Elem().Set(elem)
		return cp, true
	case reflect.Interface:
		if v.IsNil() {
			return v, false
		}
		elem, changed := ensureTypedSecretKinds(v.Elem(), seen)
		if !changed {
			return v, false
		}
		return elem, true
	case reflect.Struct:
		switch v.Type() {
		case secretStructType:
			if !v.CanInterface() {
				return v, false
			}
			sec := v.Interface().(corev1.Secret)
			if sec.Kind == "Secret" {
				return v, false
			}
			sec.Kind = "Secret"
			return reflect.ValueOf(sec), true
		case secretListStructType:
			if !v.CanInterface() {
				return v, false
			}
			sl := v.Interface().(corev1.SecretList)
			if sl.Kind == "SecretList" {
				return v, false
			}
			sl.Kind = "SecretList"
			return reflect.ValueOf(sl), true
		}
		t := v.Type()
		var cp reflect.Value
		for i := range v.NumField() {
			if !t.Field(i).IsExported() {
				continue
			}
			fv, changed := ensureTypedSecretKinds(v.Field(i), seen)
			if !changed {
				continue
			}
			if !cp.IsValid() {
				cp = reflect.New(t).Elem()
				cp.Set(v)
			}
			cp.Field(i).Set(fv)
		}
		if cp.IsValid() {
			return cp, true
		}
		return v, false
	case reflect.Slice:
		if v.IsNil() || v.Len() == 0 || v.Type().Elem().Kind() == reflect.Uint8 {
			return v, false
		}
		var cp reflect.Value
		for i := range v.Len() {
			ev, changed := ensureTypedSecretKinds(v.Index(i), seen)
			if !changed {
				continue
			}
			if !cp.IsValid() {
				cp = reflect.MakeSlice(v.Type(), v.Len(), v.Len())
				reflect.Copy(cp, v)
			}
			cp.Index(i).Set(ev)
		}
		if cp.IsValid() {
			return cp, true
		}
		return v, false
	case reflect.Array:
		if v.Len() == 0 || v.Type().Elem().Kind() == reflect.Uint8 {
			return v, false
		}
		var cp reflect.Value
		for i := range v.Len() {
			ev, changed := ensureTypedSecretKinds(v.Index(i), seen)
			if !changed {
				continue
			}
			if !cp.IsValid() {
				cp = reflect.New(v.Type()).Elem()
				cp.Set(v)
			}
			cp.Index(i).Set(ev)
		}
		if cp.IsValid() {
			return cp, true
		}
		return v, false
	case reflect.Map:
		if v.IsNil() || v.Len() == 0 {
			return v, false
		}
		var cp reflect.Value
		iter := v.MapRange()
		for iter.Next() {
			mv, changed := ensureTypedSecretKinds(iter.Value(), seen)
			if !changed {
				continue
			}
			if !cp.IsValid() {
				cp = reflect.MakeMapWithSize(v.Type(), v.Len())
				copyIter := v.MapRange()
				for copyIter.Next() {
					cp.SetMapIndex(copyIter.Key(), copyIter.Value())
				}
			}
			cp.SetMapIndex(iter.Key(), mv)
		}
		if cp.IsValid() {
			return cp, true
		}
		return v, false
	default:
		return v, false
	}
}

func redactMarshaledObject(obj any, path string, isSecPath bool) any {
	if obj != nil {
		if v, changed := ensureTypedSecretKinds(reflect.ValueOf(obj), make(map[visitPtrKey]bool)); changed && v.IsValid() && v.CanInterface() {
			obj = v.Interface()
		}
	}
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

func hasExplicitNonSecretKind(doc string) bool {
	matches := explicitKindPattern.FindAllStringSubmatch(doc, -1)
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
		if k == "Secret" || k == "SecretList" || k == "List" {
			return false
		}
	}
	return true
}

func isUnparseableSecretText(text string) bool {
	if secretKindPattern.MatchString(text) || rawStringDataPattern.MatchString(text) {
		return true
	}
	var doc strings.Builder
	checkDoc := func() bool {
		if doc.Len() == 0 {
			return false
		}
		seg := doc.String()
		doc.Reset()
		return !hasExplicitNonSecretKind(seg) && rawDataFieldPattern.MatchString(seg) && rawTypeFieldPattern.MatchString(seg)
	}
	for line := range strings.SplitSeq(text, "\n") {
		if trimmed := strings.TrimSpace(line); trimmed == "---" || trimmed == "..." {
			if checkDoc() {
				return true
			}
			continue
		}
		doc.WriteString(line)
		doc.WriteByte('\n')
	}
	return checkDoc()
}

func redactJSONContainer(v any, isSecPath bool) any {
	switch tv := v.(type) {
	case map[string]any:
		return redactSecretMap(tv, isSecPath)
	case []any:
		out := make([]any, len(tv))
		for i, item := range tv {
			out[i] = redactJSONContainer(item, isSecPath)
		}
		return out
	case string:
		if isUnparseableSecretText(tv) {
			return redactTextToStructuredOrString(tv, isSecPath)
		}
		return tv
	default:
		return v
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
		case map[string]any, []any:
			return redactJSONContainer(pj, isSecPath)
		}
	}

	if docs, err := ParseYAMLDocuments(stripped); err == nil && len(docs) > 0 {
		redacted := make([]any, 0, len(docs))
		for _, u := range docs {
			if u == nil || u.Object == nil {
				continue
			}
			d := u.Object
			if !isSecPath && !isSecretShapedMap(d) && u.GetKind() == "" && d["items"] == nil && isUnparseableSecretText(stripped) {
				return redactedSecretPayload
			}
			redacted = append(redacted, redactSecretMap(d, isSecPath))
		}
		if len(redacted) == 1 {
			return redacted[0]
		}
		if len(redacted) > 1 {
			return redacted
		}
	}

	if isSecPath || isUnparseableSecretText(stripped) {
		return redactedSecretPayload
	}
	return text
}

// RedactRawTextForLogging redacts Secret payloads in raw JSON, YAML, or plain text
// before emitting them to logs or error strings.
func RedactRawTextForLogging(raw, path string, forceSecret bool) string {
	isSecPath := forceSecret || IsSecretPath(path)
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	return formatRedactedObjAsYAML(redactTextToStructuredOrString(raw, isSecPath))
}

// DescribeK8sObjHeader returns a short "<Kind> <ns>/<name>" or "<Kind> <name>" header.
func DescribeK8sObjHeader(obj any) string {
	return schema.DescribeK8sObjHeader(obj)
}

func formatRedactedObjAsYAML(safe any) string {
	if safe == nil {
		return ""
	}
	if s, ok := safe.(string); ok {
		return s
	}
	return strings.TrimRight(schema.ObjToPrettyYAML(safe), "\n")
}

// FormatObjAsYAML renders an arbitrary Go object as clean, Kubernetes-key-ordered YAML,
// defensively scrubbing Secret data before formatting.
func FormatObjAsYAML(obj any) string {
	return formatRedactedObjAsYAML(RedactObjForLogging(obj, "", false))
}

// FormatAPIError builds a detailed Kubernetes API error message containing parsed Status
// details and Secret-redacted YAML of the submitted object and optional existing server object.
func FormatAPIError(operation, path string, status int, data []byte, obj, serverObj any) string {
	rawErr := strings.TrimSpace(string(data))
	displayErr := rawErr
	isSecPath := IsSecretPath(path)

	var statusLines []string
	var errJSON map[string]any
	if rawErr != "" && json.Unmarshal([]byte(rawErr), &errJSON) == nil {
		kind := schema.AsString(errJSON["kind"])
		isStatusPayload := kind == "Status" ||
			(kind == "" && schema.AsString(errJSON["status"]) == "Failure" && schema.AsString(errJSON["message"]) != "")
		if isStatusPayload {
			msg := schema.AsString(errJSON["message"])
			reason := schema.AsString(errJSON["reason"])
			scrubStatus := isSecPath || isUnparseableSecretText(rawErr)
			if scrubStatus {
				if isUnparseableSecretText(msg) {
					msg = redactedSecretPayload
				}
				displayErr = redactedSecretPayload
			}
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
					if scrubStatus && isUnparseableSecretText(cMsg) {
						cMsg = redactedSecretPayload
					}
					fieldPrefix := ""
					if cField != "" {
						fieldPrefix = fmt.Sprintf("[%s] ", cField)
					}
					statusLines = append(statusLines, fmt.Sprintf("  Cause  : %s%s: %s", fieldPrefix, cReason, cMsg))
				}
			}
		} else if isSecPath || isSecretShapedMap(errJSON) || kind == "List" || strings.HasSuffix(kind, "List") || (kind == "" && errJSON["items"] != nil) {
			displayErr = formatRedactedObjAsYAML(redactSecretMap(errJSON, isSecPath))
		}
	} else if rawErr != "" && (isSecPath || isUnparseableSecretText(rawErr)) {
		displayErr = RedactRawTextForLogging(rawErr, path, false)
	}

	lines := []string{fmt.Sprintf("%s %s failed with HTTP %d: %s", operation, path, status, displayErr)}
	lines = append(lines, statusLines...)

	appendObj := func(heading string, target any) {
		safe := RedactObjForLogging(target, path, false)
		lines = append(lines,
			fmt.Sprintf(heading, DescribeK8sObjHeader(safe)),
			formatRedactedObjAsYAML(safe),
			"---",
		)
	}
	if obj != nil {
		appendObj("\n--- Object YAML that caused the issue (%s) ---", obj)
		if serverObj != nil {
			appendObj("--- Existing Object YAML on API Server (%s) ---", serverObj)
		}
	} else if serverObj != nil {
		appendObj("\n--- Object YAML that caused the issue (%s) ---", serverObj)
	}

	return strings.Join(lines, "\n")
}
