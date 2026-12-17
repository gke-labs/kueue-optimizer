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

// Package chamber implements chamber PKI generation, Kueue/JobSet/KWOK manifest
// rendering and patching, ChamberExtension loading and wiring, per-chamber OCI
// registry management, chamber lifecycle/health orchestration, and MultiKueue
// federation management.
package chamber

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
)

// ApacheYAMLHeader is the standard Apache 2.0 YAML comment header emitted onto generated manifests.
const ApacheYAMLHeader = "# Copyright 2026 Google LLC\n" +
	"#\n" +
	"# Licensed under the Apache License, Version 2.0 (the \"License\");\n" +
	"# you may not use this file except in compliance with the License.\n" +
	"# You may obtain a copy of the License at\n" +
	"#\n" +
	"#     http://www.apache.org/licenses/LICENSE-2.0\n" +
	"#\n" +
	"# Unless required by applicable law or agreed to in writing, software\n" +
	"# distributed under the License is distributed on an \"AS IS\" BASIS,\n" +
	"# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.\n" +
	"# See the License for the specific language governing permissions and\n" +
	"# limitations under the License.\n\n"

// LeadingYAMLHeader returns leading comment and blank lines before the first YAML content line.
func LeadingYAMLHeader(rawText string) string {
	var b strings.Builder
	rest := rawText
	for len(rest) > 0 {
		var line string
		if idx := strings.IndexByte(rest, '\n'); idx >= 0 {
			line = rest[:idx+1]
			rest = rest[idx+1:]
		} else {
			line = rest
			rest = ""
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			b.WriteString(line)
		} else {
			break
		}
	}
	return b.String()
}

// decodeYAMLNodeDocs decodes all non-empty YAML documents into *yaml.Node trees preserving key order.
func decodeYAMLNodeDocs(rawText string) ([]*yaml.Node, error) {
	dec := yaml.NewDecoder(strings.NewReader(rawText))
	var docs []*yaml.Node
	for {
		var doc yaml.Node
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("parse YAML: %w", err)
		}
		if doc.Kind == 0 {
			continue
		}
		root := unwrapDocNode(&doc)
		if root == nil || (root.Kind == yaml.ScalarNode && root.Tag == "!!null" && root.Value == "") {
			continue
		}
		// Detach leading/trailing comments from root so header preservation does not duplicate them.
		doc.HeadComment = ""
		root.HeadComment = ""
		docs = append(docs, &doc)
	}
	return docs, nil
}

func unwrapDocNode(n *yaml.Node) *yaml.Node {
	if n == nil {
		return nil
	}
	if n.Kind == yaml.DocumentNode {
		if len(n.Content) == 0 {
			return nil
		}
		return n.Content[0]
	}
	return n
}

func applyLiteralStyleToMultilineStrings(n *yaml.Node) {
	if n == nil {
		return
	}
	if n.Kind == yaml.ScalarNode && n.Tag == "!!str" && strings.Contains(n.Value, "\n") {
		n.Style = yaml.LiteralStyle
	}
	for _, ch := range n.Content {
		applyLiteralStyleToMultilineStrings(ch)
	}
}

// encodeYAMLNodeDocs encodes yaml.Node documents with 2-space indent and literal block scalars.
func encodeYAMLNodeDocs(docs []*yaml.Node) (string, error) {
	if len(docs) == 0 {
		return "", nil
	}
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	for _, doc := range docs {
		applyLiteralStyleToMultilineStrings(doc)
		if err := enc.Encode(doc); err != nil {
			_ = enc.Close()
			return "", fmt.Errorf("encode YAML: %w", err)
		}
	}
	if err := enc.Close(); err != nil {
		return "", fmt.Errorf("close YAML encoder: %w", err)
	}
	return buf.String(), nil
}

// DumpYAMLDocs serializes Go map/slice documents to YAML using 2-space indent and literal block scalars.
func DumpYAMLDocs(docs []map[string]any) (string, error) {
	if len(docs) == 0 {
		return "", nil
	}
	nodes := make([]*yaml.Node, 0, len(docs))
	for _, d := range docs {
		var n yaml.Node
		if err := n.Encode(d); err != nil {
			return "", fmt.Errorf("encode YAML document: %w", err)
		}
		nodes = append(nodes, &n)
	}
	return encodeYAMLNodeDocs(nodes)
}

func mappingGet(m *yaml.Node, key string) (*yaml.Node, int) {
	if m == nil || m.Kind != yaml.MappingNode {
		return nil, -1
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1], i
		}
	}
	return nil, -1
}

func mappingSet(m *yaml.Node, key string, val *yaml.Node) {
	if m == nil || m.Kind != yaml.MappingNode {
		return
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			m.Content[i+1] = val
			return
		}
	}
	m.Content = append(m.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key},
		val,
	)
}

func mappingDelete(m *yaml.Node, key string) (*yaml.Node, bool) {
	if m == nil || m.Kind != yaml.MappingNode {
		return nil, false
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			old := m.Content[i+1]
			m.Content = append(m.Content[:i], m.Content[i+2:]...)
			return old, true
		}
	}
	return nil, false
}

func mappingEnsureMap(m *yaml.Node, key string) *yaml.Node {
	if cur, idx := mappingGet(m, key); idx >= 0 && cur.Kind == yaml.MappingNode {
		return cur
	}
	child := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	mappingSet(m, key, child)
	return child
}

func mappingEnsureSeq(m *yaml.Node, key string) *yaml.Node {
	if cur, idx := mappingGet(m, key); idx >= 0 && cur.Kind == yaml.SequenceNode {
		return cur
	}
	child := &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
	mappingSet(m, key, child)
	return child
}

func scalarStrNode(v string) *yaml.Node {
	n := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: v}
	if strings.Contains(v, "\n") {
		n.Style = yaml.LiteralStyle
	}
	return n
}

func scalarIntNode(v int) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: fmt.Sprintf("%d", v)}
}

func encodeValueToNode(v any) (*yaml.Node, error) {
	var n yaml.Node
	if err := n.Encode(v); err != nil {
		return nil, err
	}
	applyLiteralStyleToMultilineStrings(&n)
	return &n, nil
}

func deepCopyMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return maps.Clone(m)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return maps.Clone(m)
	}
	return out
}

func copyDirRecursive(src, dst string) error {
	return filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			info, statErr := d.Info()
			perm := os.FileMode(0o755)
			if statErr == nil {
				perm = info.Mode().Perm()
			}
			return os.MkdirAll(target, perm)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		info, statErr := d.Info()
		perm := os.FileMode(0o644)
		if statErr == nil {
			perm = info.Mode().Perm()
		}
		return os.WriteFile(target, data, perm)
	})
}

func parseYAMLDocsStrict(rawText string) ([]map[string]any, error) {
	return k8sclient.ParseYAMLDocuments(rawText)
}

func strVal(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func mapVal(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func sliceVal(v any) []any {
	switch tv := v.(type) {
	case []any:
		return tv
	case []map[string]any:
		out := make([]any, len(tv))
		for i, m := range tv {
			out[i] = m
		}
		return out
	case []string:
		out := make([]any, len(tv))
		for i, s := range tv {
			out[i] = s
		}
		return out
	default:
		return nil
	}
}

func intVal(v any) (int, bool) {
	switch tv := v.(type) {
	case int:
		return tv, true
	case int32:
		return int(tv), true
	case int64:
		return int(tv), true
	case float64:
		if float64(int(tv)) == tv {
			return int(tv), true
		}
		return 0, false
	case json.Number:
		i, err := tv.Int64()
		if err != nil {
			return 0, false
		}
		return int(i), true
	default:
		return 0, false
	}
}

func boolVal(v any) (bool, bool) {
	b, ok := v.(bool)
	return b, ok
}
