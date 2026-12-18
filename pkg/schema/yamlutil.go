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
	"slices"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

var (
	// K8sTopKeyOrder defines the canonical top-level key ordering for Kubernetes YAML manifests.
	K8sTopKeyOrder = []string{
		"apiVersion", "kind", "metadata", "spec", "data", "stringData",
		"binaryData", "rules", "roleRef", "subjects", "webhooks", "status",
	}
	// K8sMetaKeyOrder defines the canonical key ordering under metadata:.
	K8sMetaKeyOrder = []string{
		"name", "generateName", "namespace", "uid", "resourceVersion", "generation",
		"creationTimestamp", "deletionTimestamp", "labels", "annotations",
		"ownerReferences", "finalizers",
	}
)

func normalizeStructForYAML(val any) (any, bool, error) {
	if val == nil {
		return nil, false, nil
	}
	switch val.(type) {
	case string, bool, int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, float32, float64,
		json.Number, []byte, map[string]any, map[string]string, []any, []map[string]any, []string:
		return val, false, nil
	}
	rv := reflect.ValueOf(val)
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil, true, nil
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return val, false, nil
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return nil, false, err
	}
	decoded, err := decodeNormalizedJSON(raw)
	if err != nil {
		return nil, false, err
	}
	return decoded, true, nil
}

func orderMapKeys(keys []string, preferred []string) []string {
	if len(preferred) == 0 {
		slices.Sort(keys)
		return keys
	}
	rank := make(map[string]int, len(preferred))
	for i, k := range preferred {
		rank[k] = i
	}
	slices.SortFunc(keys, func(a, b string) int {
		ra, oa := rank[a]
		rb, ob := rank[b]
		switch {
		case oa && ob:
			return ra - rb
		case oa:
			return -1
		case ob:
			return 1
		default:
			return strings.Compare(a, b)
		}
	})
	return keys
}

func buildYAMLNode(val any, depth int, parentKey string) (*yaml.Node, error) {
	if conv, converted, err := normalizeStructForYAML(val); err != nil {
		return nil, err
	} else if converted {
		val = conv
	}
	if val == nil {
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!null", Value: "null"}, nil
	}
	switch v := val.(type) {
	case string:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: v}, nil
	case bool:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: strconv.FormatBool(v)}, nil
	case int:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.Itoa(v)}, nil
	case int8:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.FormatInt(int64(v), 10)}, nil
	case int16:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.FormatInt(int64(v), 10)}, nil
	case int32:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.FormatInt(int64(v), 10)}, nil
	case int64:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.FormatInt(v, 10)}, nil
	case uint:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.FormatUint(uint64(v), 10)}, nil
	case uint8:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.FormatUint(uint64(v), 10)}, nil
	case uint16:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.FormatUint(uint64(v), 10)}, nil
	case uint32:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.FormatUint(uint64(v), 10)}, nil
	case uint64:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.FormatUint(v, 10)}, nil
	case float32:
		return floatYAMLNode(float64(v)), nil
	case float64:
		return floatYAMLNode(v), nil
	case json.Number:
		s := v.String()
		tag := "!!float"
		if isDecimalIntString(s) {
			tag = "!!int"
		}
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: tag, Value: s}, nil
	case map[string]any:
		return mapYAMLNode(v, depth, parentKey)
	case map[string]string:
		m := make(map[string]any, len(v))
		for k, s := range v {
			m[k] = s
		}
		return mapYAMLNode(m, depth, parentKey)
	case []any:
		return sliceYAMLNode(v, depth)
	case []map[string]any:
		items := make([]any, len(v))
		for i, item := range v {
			items[i] = item
		}
		return sliceYAMLNode(items, depth)
	case []string:
		items := make([]any, len(v))
		for i, item := range v {
			items[i] = item
		}
		return sliceYAMLNode(items, depth)
	}

	rv := reflect.ValueOf(val)
	if rv.Kind() == reflect.Map && rv.Type().Key().Kind() == reflect.String {
		m := make(map[string]any, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			m[iter.Key().String()] = iter.Value().Interface()
		}
		return mapYAMLNode(m, depth, parentKey)
	}
	if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
		items := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			items[i] = rv.Index(i).Interface()
		}
		return sliceYAMLNode(items, depth)
	}

	var n yaml.Node
	if err := n.Encode(val); err != nil {
		return nil, err
	}
	return &n, nil
}

func floatYAMLNode(v float64) *yaml.Node {
	switch {
	case math.IsNaN(v):
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!float", Value: ".nan"}
	case math.IsInf(v, 1):
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!float", Value: ".inf"}
	case math.IsInf(v, -1):
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!float", Value: "-.inf"}
	default:
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!float", Value: strconv.FormatFloat(v, 'g', -1, 64)}
	}
}

func mapYAMLNode(m map[string]any, depth int, parentKey string) (*yaml.Node, error) {
	node := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	if len(m) == 0 {
		node.Style = yaml.FlowStyle
		return node, nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	var preferred []string
	if depth == 0 {
		preferred = K8sTopKeyOrder
	} else if parentKey == "metadata" {
		preferred = K8sMetaKeyOrder
	}
	keys = orderMapKeys(keys, preferred)
	node.Content = make([]*yaml.Node, 0, len(keys)*2)
	for _, k := range keys {
		valNode, err := buildYAMLNode(m[k], depth+1, k)
		if err != nil {
			return nil, fmt.Errorf("encode YAML key %q: %w", k, err)
		}
		node.Content = append(node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: k},
			valNode,
		)
	}
	return node, nil
}

func sliceYAMLNode(items []any, depth int) (*yaml.Node, error) {
	node := &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
	if len(items) == 0 {
		node.Style = yaml.FlowStyle
		return node, nil
	}
	node.Content = make([]*yaml.Node, 0, len(items))
	for i, item := range items {
		elemNode, err := buildYAMLNode(item, depth+1, "")
		if err != nil {
			return nil, fmt.Errorf("encode YAML element [%d]: %w", i, err)
		}
		node.Content = append(node.Content, elemNode)
	}
	return node, nil
}

func encodeYAMLNode(node *yaml.Node) (string, error) {
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(node); err != nil {
		_ = enc.Close()
		return "", err
	}
	if err := enc.Close(); err != nil {
		return "", err
	}
	return strings.TrimRight(buf.String(), "\n"), nil
}

// ToCleanYAML renders a Kubernetes manifest or nested Go value to clean YAML using yaml.v3,
// preserving canonical Kubernetes top-level and metadata key ordering.
func ToCleanYAML(val any) string {
	node, err := buildYAMLNode(val, 0, "")
	if err != nil {
		return ""
	}
	out, err := encodeYAMLNode(node)
	if err != nil {
		return ""
	}
	return out
}

// docsToPrettyYAML renders a slice of Kubernetes manifest maps as a multi-document YAML stream.
func docsToPrettyYAML(docs []map[string]any) string {
	if len(docs) == 0 {
		return ""
	}
	parts := make([]string, len(docs))
	for i, doc := range docs {
		parts[i] = ToCleanYAML(doc)
	}
	return strings.Join(parts, "\n---\n") + "\n"
}

func normalizeDocsSlice(items []any) ([]map[string]any, bool) {
	if len(items) == 0 {
		return nil, false
	}
	docs := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if conv, ok, err := normalizeStructForYAML(item); err == nil && ok {
			item = conv
		}
		m, ok := item.(map[string]any)
		if !ok {
			return nil, false
		}
		docs = append(docs, m)
	}
	return docs, true
}

// ObjToPrettyYAML pretty-prints a Kubernetes object (map, struct, slice, or JSON/YAML string/bytes) as YAML.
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
				return docsToPrettyYAML([]map[string]any{v})
			case []any:
				if docs, ok := normalizeDocsSlice(v); ok {
					return docsToPrettyYAML(docs)
				}
			}
		}
		dec := yaml.NewDecoder(strings.NewReader(stripped))
		var docs []map[string]any
		var anyDocs []any
		allMaps := true
		for {
			var doc any
			err := dec.Decode(&doc)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				anyDocs = nil
				break
			}
			if doc != nil {
				anyDocs = append(anyDocs, doc)
				if m, ok := doc.(map[string]any); ok {
					docs = append(docs, m)
				} else {
					allMaps = false
				}
			}
		}
		if len(anyDocs) > 0 {
			if allMaps {
				return docsToPrettyYAML(docs)
			}
			parts := make([]string, len(anyDocs))
			for i, d := range anyDocs {
				parts[i] = ToCleanYAML(d)
			}
			return strings.Join(parts, "\n---\n") + "\n"
		}
		return stripped + "\n"
	}
	if conv, ok, err := normalizeStructForYAML(obj); err != nil {
		return ""
	} else if ok {
		if conv == nil {
			return ""
		}
		obj = conv
	}
	switch v := obj.(type) {
	case map[string]any:
		return docsToPrettyYAML([]map[string]any{v})
	case []map[string]any:
		if len(v) > 0 {
			return docsToPrettyYAML(v)
		}
		return "[]\n"
	case []any:
		if docs, ok := normalizeDocsSlice(v); ok {
			return docsToPrettyYAML(docs)
		}
		return ToCleanYAML(v) + "\n"
	}
	rv := reflect.ValueOf(obj)
	if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
		items := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			items[i] = rv.Index(i).Interface()
		}
		if docs, ok := normalizeDocsSlice(items); ok {
			return docsToPrettyYAML(docs)
		}
	}
	return ToCleanYAML(obj) + "\n"
}

// DescribeK8sObjHeader returns a concise "Kind namespace/name" or "Kind name" label for a Kubernetes manifest.
func DescribeK8sObjHeader(obj any) string {
	if conv, ok, err := normalizeStructForYAML(obj); err == nil && ok {
		obj = conv
	}
	m, ok := obj.(map[string]any)
	if !ok || m == nil {
		return "Object"
	}
	kind := AsString(m["kind"])
	if kind == "" {
		kind = "Object"
	}
	meta := AsMap(m["metadata"])
	name := AsString(meta["name"])
	ns := AsString(meta["namespace"])
	if ns != "" && name != "" {
		return fmt.Sprintf("%s %s/%s", kind, ns, name)
	}
	if name != "" {
		return fmt.Sprintf("%s %s", kind, name)
	}
	return kind
}

// decodeYAMLDocuments decodes a single- or multi-document YAML stream into normalized
// JSON-compatible object maps (safe for unstructured.Unstructured and json.Marshal).
// Empty, null, or comment-only documents are skipped.
func decodeYAMLDocuments(yamlText string) ([]map[string]any, error) {
	dec := yaml.NewDecoder(strings.NewReader(yamlText))
	var docs []map[string]any
	for {
		var node yaml.Node
		err := dec.Decode(&node)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("parse YAML document: %w", err)
		}
		if node.Kind == 0 {
			continue
		}
		var raw any
		if err := node.Decode(&raw); err != nil {
			return nil, fmt.Errorf("decode YAML document: %w", err)
		}
		if raw == nil {
			continue
		}
		normalized := normalizeYAMLValue(raw)
		m, ok := normalized.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("YAML document must be a mapping, got %T", raw)
		}
		if len(m) == 0 {
			continue
		}
		docs = append(docs, m)
	}
	return docs, nil
}

// normalizeYAMLValue recursively converts yaml.v3 decoded values into types accepted by
// k8s.io/apimachinery/pkg/apis/meta/v1/unstructured and encoding/json.
func normalizeYAMLValue(v any) any {
	switch tv := v.(type) {
	case nil, bool, string, float64, int64:
		return tv
	case int:
		return int64(tv)
	case int8:
		return int64(tv)
	case int16:
		return int64(tv)
	case int32:
		return int64(tv)
	case uint:
		if uint64(tv) <= math.MaxInt64 {
			return int64(tv)
		}
		return float64(tv)
	case uint8:
		return int64(tv)
	case uint16:
		return int64(tv)
	case uint32:
		return int64(tv)
	case uint64:
		if tv <= math.MaxInt64 {
			return int64(tv)
		}
		return float64(tv)
	case float32:
		return float64(tv)
	case time.Time:
		if tv.Nanosecond() != 0 {
			return tv.UTC().Format(time.RFC3339Nano)
		}
		return tv.UTC().Format(time.RFC3339)
	case map[string]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			out[k] = normalizeYAMLValue(val)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			out[fmt.Sprint(k)] = normalizeYAMLValue(val)
		}
		return out
	case []any:
		out := make([]any, len(tv))
		for i, elem := range tv {
			out[i] = normalizeYAMLValue(elem)
		}
		return out
	default:
		return tv
	}
}
