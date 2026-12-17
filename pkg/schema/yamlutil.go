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
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
)

// YAMLSpecialStrings contains case-folded YAML 1.1/1.2 reserved scalars that must always be quoted.
var YAMLSpecialStrings = map[string]bool{
	"y": true, "n": true, "yes": true, "no": true, "on": true, "off": true,
	"true": true, "false": true, "null": true, "~": true, "": true,
	".inf": true, "+.inf": true, "-.inf": true, ".nan": true,
	"---": true, "...": true, "=": true, "<<": true,
}

// K8sTopKeyOrder defines canonical top-level key ordering for Kubernetes objects.
var K8sTopKeyOrder = []string{"apiVersion", "kind", "metadata", "value", "spec", "status"}

// K8sMetaKeyOrder defines canonical metadata key ordering for Kubernetes objects.
var K8sMetaKeyOrder = []string{"name", "namespace", "uid", "creationTimestamp", "labels", "annotations"}

var (
	yamlSafeUnquotedRe = regexp.MustCompile(`^[A-Za-z0-9_./-]+$`)
	yamlNumericRe      = regexp.MustCompile(
		`^[+-]?(?:` +
			`0[xX][0-9a-fA-F]+` +
			`|0[oO][0-7]+` +
			`|0[bB][01]+` +
			`|[0-9]+` +
			`|(?:[0-9]+\.[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?` +
			`|[0-9]+[eE][+-]?[0-9]+` +
			`|[0-9]+(?::[0-5]?[0-9])+(?:\.[0-9]*)?` +
			`)$`,
	)
	yamlTimestampRe = regexp.MustCompile(`^\d{4}-\d{1,2}-\d{1,2}(?:$|[Tt\s].*)`)

	k8sTopKeyPriority  = indexMap(K8sTopKeyOrder)
	k8sMetaKeyPriority = indexMap(K8sMetaKeyOrder)
)

func indexMap(keys []string) map[string]int {
	m := make(map[string]int, len(keys))
	for i, k := range keys {
		m[k] = i
	}
	return m
}

func yamlDoubleQuote(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\x00':
			b.WriteString(`\0`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 || (r >= 0x7F && r <= 0xFFFF) {
				fmt.Fprintf(&b, `\u%04x`, r)
			} else if r > 0xFFFF {
				fmt.Fprintf(&b, `\U%08x`, r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

func yamlString(s string) string {
	if s == "" {
		return `""`
	}
	if YAMLSpecialStrings[strings.ToLower(s)] {
		return yamlDoubleQuote(s)
	}
	if strings.HasPrefix(s, "-") || strings.HasPrefix(s, ".") {
		return yamlDoubleQuote(s)
	}
	switch s[0] {
	case '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '+', '-', '.':
		if yamlNumericRe.MatchString(strings.ReplaceAll(s, "_", "")) || yamlTimestampRe.MatchString(s) {
			return yamlDoubleQuote(s)
		}
	}
	lower := strings.ToLower(s)
	if !((strings.HasPrefix(lower, "0x") || strings.HasPrefix(lower, "+0x") || strings.HasPrefix(lower, "-0x")) && strings.ContainsRune(lower, 'p')) {
		if _, err := strconv.ParseFloat(s, 64); err == nil || errors.Is(err, strconv.ErrRange) {
			return yamlDoubleQuote(s)
		}
	}
	if yamlSafeUnquotedRe.MatchString(s) {
		return s
	}
	return yamlDoubleQuote(s)
}

func yamlFloatScalar(v float64) string {
	if math.IsNaN(v) {
		return ".nan"
	}
	if math.IsInf(v, 0) {
		if v > 0 {
			return ".inf"
		}
		return "-.inf"
	}
	sNum := formatPythonFloat(v)
	if strings.ContainsAny(sNum, "eE") && !strings.Contains(sNum, ".") {
		if idx := strings.IndexAny(sNum, "eE"); idx >= 0 {
			sNum = sNum[:idx] + ".0" + sNum[idx:]
		}
	}
	return sNum
}

func yamlKey(k any) string {
	switch v := k.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, PyFloat, json.Number:
		return yamlScalar(v)
	default:
		return yamlString(fmt.Sprint(k))
	}
}

func yamlScalar(val any) string {
	if val == nil {
		return "null"
	}
	switch v := val.(type) {
	case bool:
		if v {
			return "true"
		}
		return "false"
	case int:
		return strconv.Itoa(v)
	case int8:
		return strconv.FormatInt(int64(v), 10)
	case int16:
		return strconv.FormatInt(int64(v), 10)
	case int32:
		return strconv.FormatInt(int64(v), 10)
	case int64:
		return strconv.FormatInt(v, 10)
	case uint:
		return strconv.FormatUint(uint64(v), 10)
	case uint8:
		return strconv.FormatUint(uint64(v), 10)
	case uint16:
		return strconv.FormatUint(uint64(v), 10)
	case uint32:
		return strconv.FormatUint(uint64(v), 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	case float32:
		return yamlFloatScalar(float64(v))
	case float64:
		return yamlFloatScalar(v)
	case PyFloat:
		return yamlFloatScalar(float64(v))
	case json.Number:
		s := v.String()
		if !strings.ContainsAny(s, ".eE") {
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				return strconv.FormatInt(n, 10)
			}
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return yamlFloatScalar(f)
		}
		return yamlString(s)
	case string:
		return yamlString(v)
	default:
		return yamlString(fmt.Sprint(val))
	}
}

type yamlMapEntry struct {
	key   any
	value any
}

func asYAMLMapEntries(obj any) (entries []yamlMapEntry, ordered bool, isMap bool) {
	if obj == nil {
		return nil, false, false
	}
	switch m := obj.(type) {
	case OrderedObj:
		out := make([]yamlMapEntry, len(m))
		for i, kv := range m {
			out[i] = yamlMapEntry{key: kv.Key, value: kv.Value}
		}
		return out, true, true
	case *OrderedObj:
		if m == nil {
			return nil, false, false
		}
		out := make([]yamlMapEntry, len(*m))
		for i, kv := range *m {
			out[i] = yamlMapEntry{key: kv.Key, value: kv.Value}
		}
		return out, true, true
	case map[string]any:
		out := make([]yamlMapEntry, 0, len(m))
		for k, v := range m {
			out = append(out, yamlMapEntry{key: k, value: v})
		}
		return out, false, true
	case map[string]string:
		out := make([]yamlMapEntry, 0, len(m))
		for k, v := range m {
			out = append(out, yamlMapEntry{key: k, value: v})
		}
		return out, false, true
	case map[any]any:
		out := make([]yamlMapEntry, 0, len(m))
		for k, v := range m {
			out = append(out, yamlMapEntry{key: k, value: v})
		}
		return out, false, true
	}
	rv := reflect.ValueOf(obj)
	if rv.Kind() == reflect.Map {
		out := make([]yamlMapEntry, 0, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			out = append(out, yamlMapEntry{key: iter.Key().Interface(), value: iter.Value().Interface()})
		}
		return out, false, true
	}
	return nil, false, false
}

func asYAMLSlice(obj any) ([]any, bool) {
	if obj == nil {
		return nil, false
	}
	switch s := obj.(type) {
	case []any:
		return s, true
	case []map[string]any:
		out := make([]any, len(s))
		for i, item := range s {
			out[i] = item
		}
		return out, true
	case []string:
		out := make([]any, len(s))
		for i, item := range s {
			out[i] = item
		}
		return out, true
	case OrderedObj, *OrderedObj, []byte:
		return nil, false
	}
	rv := reflect.ValueOf(obj)
	if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
		out := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out[i] = rv.Index(i).Interface()
		}
		return out, true
	}
	return nil, false
}

func orderedMapEntries(entries []yamlMapEntry, preserveOrder bool, level int, parentKey string) []yamlMapEntry {
	if level == 0 || parentKey == "metadata" {
		prio := k8sTopKeyPriority
		if level != 0 {
			prio = k8sMetaKeyPriority
		}
		sorted := make([]yamlMapEntry, len(entries))
		copy(sorted, entries)
		sort.SliceStable(sorted, func(i, j int) bool {
			ki, kj := sorted[i].key, sorted[j].key
			pi, pj := 99, 99
			if ks, ok := ki.(string); ok {
				if p, exists := prio[ks]; exists {
					pi = p
				}
			}
			if ks, ok := kj.(string); ok {
				if p, exists := prio[ks]; exists {
					pj = p
				}
			}
			if pi != pj {
				return pi < pj
			}
			si, sj := fmt.Sprint(ki), fmt.Sprint(kj)
			if si != sj {
				return si < sj
			}
			if !preserveOrder {
				return yamlKey(ki) < yamlKey(kj)
			}
			return false
		})
		return sorted
	}
	if preserveOrder {
		return entries
	}
	sorted := make([]yamlMapEntry, len(entries))
	copy(sorted, entries)
	sort.Slice(sorted, func(i, j int) bool {
		si, sj := fmt.Sprint(sorted[i].key), fmt.Sprint(sorted[j].key)
		if si != sj {
			return si < sj
		}
		return yamlKey(sorted[i].key) < yamlKey(sorted[j].key)
	})
	return sorted
}

func formatYAMLKV(prefix string, key, value any, childIndent int) []string {
	keyStr := yamlKey(key)
	if entries, _, isMap := asYAMLMapEntries(value); isMap {
		if len(entries) == 0 {
			return []string{fmt.Sprintf("%s%s: {}", prefix, keyStr)}
		}
		return []string{
			fmt.Sprintf("%s%s:", prefix, keyStr),
			ToCleanYAMLIndent(value, childIndent+1, fmt.Sprint(key)),
		}
	}
	if items, isSlice := asYAMLSlice(value); isSlice {
		if len(items) == 0 {
			return []string{fmt.Sprintf("%s%s: []", prefix, keyStr)}
		}
		return []string{
			fmt.Sprintf("%s%s:", prefix, keyStr),
			ToCleanYAMLIndent(value, childIndent, fmt.Sprint(key)),
		}
	}
	return []string{fmt.Sprintf("%s%s: %s", prefix, keyStr, yamlScalar(value))}
}

// ToCleanYAML serializes a Go map/OrderedObj/slice/scalar into clean, deterministic Kubernetes YAML.
func ToCleanYAML(obj any) string {
	return ToCleanYAMLIndent(obj, 0, "")
}

// ToCleanYAMLIndent serializes obj starting at the specified 2-space indent level and parentKey context.
func ToCleanYAMLIndent(obj any, indent int, parentKey string) string {
	pad := strings.Repeat("  ", indent)
	if entries, ordered, isMap := asYAMLMapEntries(obj); isMap {
		if len(entries) == 0 {
			if indent > 0 {
				return pad + "{}"
			}
			return "{}"
		}
		orderedEntries := orderedMapEntries(entries, ordered, indent, parentKey)
		lines := make([]string, 0, len(orderedEntries))
		for _, e := range orderedEntries {
			lines = append(lines, formatYAMLKV(pad, e.key, e.value, indent)...)
		}
		return strings.Join(lines, "\n")
	}
	if items, isSlice := asYAMLSlice(obj); isSlice {
		if len(items) == 0 {
			if indent > 0 {
				return pad + "[]"
			}
			return "[]"
		}
		lines := make([]string, 0, len(items))
		for _, item := range items {
			if entries, ordered, isMap := asYAMLMapEntries(item); isMap {
				if len(entries) == 0 {
					lines = append(lines, pad+"- {}")
					continue
				}
				for idx, e := range orderedMapEntries(entries, ordered, indent+1, "") {
					prefix := pad + "  "
					if idx == 0 {
						prefix = pad + "- "
					}
					lines = append(lines, formatYAMLKV(prefix, e.key, e.value, indent+1)...)
				}
			} else if subItems, isSubSlice := asYAMLSlice(item); isSubSlice {
				if len(subItems) == 0 {
					lines = append(lines, pad+"- []")
				} else {
					lines = append(lines, pad+"-", ToCleanYAMLIndent(item, indent+1, ""))
				}
			} else {
				lines = append(lines, fmt.Sprintf("%s- %s", pad, yamlScalar(item)))
			}
		}
		return strings.Join(lines, "\n")
	}
	return pad + yamlScalar(obj)
}

// DocsToPrettyYAML formats a slice of Kubernetes manifest maps as multi-document YAML.
func DocsToPrettyYAML(docs []map[string]any) string {
	if len(docs) == 0 {
		return ""
	}
	parts := make([]string, len(docs))
	for i, doc := range docs {
		parts[i] = ToCleanYAML(doc)
	}
	return strings.Join(parts, "\n---\n") + "\n"
}

// ObjToPrettyYAML pretty-prints a Kubernetes object (map, slice of maps, or JSON/YAML string/bytes) as YAML.
func ObjToPrettyYAML(obj any) string {
	if obj == nil {
		return ""
	}
	if b, ok := obj.([]byte); ok {
		obj = string(b)
	}
	if s, ok := obj.(string); ok {
		stripped := strings.TrimSpace(s)
		if stripped == "" {
			return ""
		}
		if parsed, err := decodeNormalizedJSON([]byte(stripped)); err == nil {
			switch v := parsed.(type) {
			case map[string]any:
				return DocsToPrettyYAML([]map[string]any{v})
			case []any:
				var docs []map[string]any
				for _, item := range v {
					if m, ok := item.(map[string]any); ok {
						docs = append(docs, m)
					}
				}
				return DocsToPrettyYAML(docs)
			}
		}
		dec := yaml.NewDecoder(strings.NewReader(stripped))
		var loaded []any
		for {
			var doc any
			err := dec.Decode(&doc)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				loaded = nil
				break
			}
			if doc != nil {
				loaded = append(loaded, doc)
			}
		}
		if len(loaded) > 0 {
			var buf bytes.Buffer
			enc := yaml.NewEncoder(&buf)
			enc.SetIndent(2)
			ok := true
			for _, doc := range loaded {
				if err := enc.Encode(doc); err != nil {
					ok = false
					break
				}
			}
			_ = enc.Close()
			if ok {
				return buf.String()
			}
		}
		if strings.HasSuffix(stripped, "\n") {
			return stripped
		}
		return stripped + "\n"
	}
	switch v := obj.(type) {
	case map[string]any:
		return DocsToPrettyYAML([]map[string]any{v})
	case OrderedObj:
		return ToCleanYAML(v) + "\n"
	case *OrderedObj:
		if v == nil {
			return ""
		}
		return ToCleanYAML(*v) + "\n"
	case []map[string]any:
		if len(v) > 0 {
			return DocsToPrettyYAML(v)
		}
	case []any:
		var docs []map[string]any
		for _, item := range v {
			if m, ok := item.(map[string]any); ok {
				docs = append(docs, m)
			}
		}
		if len(docs) > 0 {
			return DocsToPrettyYAML(docs)
		}
	}
	return fmt.Sprint(obj) + "\n"
}

// DescribeK8sObjHeader returns a concise "Kind namespace/name" or "Kind name" label for a Kubernetes manifest.
func DescribeK8sObjHeader(obj any) string {
	m, ok := obj.(map[string]any)
	if !ok || m == nil {
		return "Object"
	}
	kind := asString(m["kind"])
	if kind == "" {
		kind = "Object"
	}
	meta := AsMap(m["metadata"])
	name := asString(meta["name"])
	ns := asString(meta["namespace"])
	if ns != "" && name != "" {
		return fmt.Sprintf("%s %s/%s", kind, ns, name)
	}
	if name != "" {
		return fmt.Sprintf("%s %s", kind, name)
	}
	return kind
}
