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
	"math"
	"os"
	"strings"

	"go.yaml.in/yaml/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/kueue-optimizer/pkg/k8sclient"
	"github.com/gke-labs/kueue-optimizer/pkg/schema"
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

// DumpYAMLDocs serializes unstructured Kubernetes manifest documents to YAML using 2-space indent
// and literal block scalars.
func DumpYAMLDocs(docs []*unstructured.Unstructured) (string, error) {
	if len(docs) == 0 {
		return "", nil
	}
	nodes := make([]*yaml.Node, 0, len(docs))
	for _, d := range docs {
		var val any
		if d != nil {
			val = d.Object
		}
		var n yaml.Node
		if err := n.Encode(val); err != nil {
			return "", fmt.Errorf("encode YAML document: %w", err)
		}
		nodes = append(nodes, &n)
	}
	return encodeYAMLNodeDocs(nodes)
}

func unstructuredDocsToPrettyYAML(docs []*unstructured.Unstructured) string {
	if len(docs) == 0 {
		return ""
	}
	parts := make([]string, len(docs))
	for i, d := range docs {
		if d != nil {
			parts[i] = schema.ToCleanYAML(d.Object)
		} else {
			parts[i] = schema.ToCleanYAML(nil)
		}
	}
	return strings.Join(parts, "\n---\n") + "\n"
}

func nodeToPrettyUnstructured(node *corev1.Node) (*unstructured.Unstructured, error) {
	u, err := schema.ObjectToUnstructuredForSSA(node, true)
	if err != nil || u == nil || u.Object == nil {
		return u, err
	}
	if node != nil && node.Status.DaemonEndpoints == (corev1.NodeDaemonEndpoints{}) {
		unstructured.RemoveNestedField(u.Object, "status", "daemonEndpoints")
	}
	if rawInfo, found, _ := unstructured.NestedFieldNoCopy(u.Object, "status", "nodeInfo"); found {
		if info := schema.AsMap(rawInfo); info != nil {
			for k, v := range info {
				if s, ok := v.(string); ok && s == "" {
					delete(info, k)
				}
			}
			if len(info) == 0 {
				unstructured.RemoveNestedField(u.Object, "status", "nodeInfo")
			}
		}
	}
	return u, nil
}

func nodesToPrettyYAML(nodes []*corev1.Node) (string, error) {
	if len(nodes) == 0 {
		return "", nil
	}
	docs := make([]*unstructured.Unstructured, 0, len(nodes))
	for _, n := range nodes {
		u, err := nodeToPrettyUnstructured(n)
		if err != nil {
			return "", err
		}
		docs = append(docs, u)
	}
	return unstructuredDocsToPrettyYAML(docs), nil
}

func deploymentToUnstructured(dep *appsv1.Deployment) (*unstructured.Unstructured, error) {
	u, err := schema.ObjectToUnstructuredForSSA(dep, false)
	if err != nil || u == nil || u.Object == nil {
		return u, err
	}
	if ct, found, _ := unstructured.NestedFieldNoCopy(u.Object, "spec", "template", "metadata", "creationTimestamp"); found && (ct == nil || ct == "") {
		unstructured.RemoveNestedField(u.Object, "spec", "template", "metadata", "creationTimestamp")
	}
	if strat, found, _ := unstructured.NestedFieldNoCopy(u.Object, "spec", "strategy"); found {
		if sm := schema.AsMap(strat); sm != nil && len(sm) == 0 {
			unstructured.RemoveNestedField(u.Object, "spec", "strategy")
		}
	}
	return u, nil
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

func transformYAMLFile(
	path string,
	missingOK bool,
	headerOverride string,
	writeFile bool,
	mutate func(docs []*yaml.Node) (outDocs []*yaml.Node, changed bool, err error),
) (string, error) {
	rawBytes, err := os.ReadFile(path)
	if err != nil {
		if missingOK && os.IsNotExist(err) {
			return "", nil
		}
		return "", fmt.Errorf("read %q: %w", path, err)
	}
	rawText := string(rawBytes)
	header := headerOverride
	if header == "" {
		header = LeadingYAMLHeader(rawText)
	}
	docs, err := decodeYAMLNodeDocs(rawText)
	if err != nil {
		return "", fmt.Errorf("parse %q: %w", path, err)
	}
	outDocs, changed, err := mutate(docs)
	if err != nil {
		return "", err
	}
	if !changed {
		return rawText, nil
	}
	body, err := encodeYAMLNodeDocs(outDocs)
	if err != nil {
		return "", fmt.Errorf("encode %q: %w", path, err)
	}
	rendered := header + body
	if writeFile {
		if err := os.WriteFile(path, []byte(rendered), 0o644); err != nil {
			return "", fmt.Errorf("write %q: %w", path, err)
		}
	}
	return rendered, nil
}

// mutateYAMLFile reads path, decodes YAML node documents, invokes mutate(docs), and
// when changed is true encodes and writes the result with header (preserving LeadingYAMLHeader
// when headerOverride is empty). When missingOK is true, os.ErrNotExist returns ("", nil).
func mutateYAMLFile(
	path string,
	missingOK bool,
	headerOverride string,
	mutate func(docs []*yaml.Node) (outDocs []*yaml.Node, changed bool, err error),
) (string, error) {
	return transformYAMLFile(path, missingOK, headerOverride, true, mutate)
}

// mutateYAMLMappingFile is a convenience wrapper around mutateYAMLFile for single-mapping YAML files.
func mutateYAMLMappingFile(
	path string,
	headerOverride string,
	mutate func(root *yaml.Node) error,
) error {
	_, err := mutateYAMLFile(path, false, headerOverride, func(docs []*yaml.Node) ([]*yaml.Node, bool, error) {
		if len(docs) == 0 {
			return nil, false, fmt.Errorf("expected YAML mapping in %s, got empty file", path)
		}
		root := unwrapDocNode(docs[0])
		if root == nil || root.Kind != yaml.MappingNode {
			return nil, false, fmt.Errorf("expected YAML mapping in %s", path)
		}
		if err := mutate(root); err != nil {
			return nil, false, err
		}
		return docs, true, nil
	})
	return err
}

func scalarIntNode(v int) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: fmt.Sprintf("%d", v)}
}

func scalarBoolNode(v bool) *yaml.Node {
	val := "false"
	if v {
		val = "true"
	}
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: val}
}

func encodeValueToNode(v any) (*yaml.Node, error) {
	var n yaml.Node
	if err := n.Encode(v); err != nil {
		return nil, err
	}
	applyLiteralStyleToMultilineStrings(&n)
	return &n, nil
}

func copyDirRecursive(src, dst string) error {
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	return os.CopyFS(dst, os.DirFS(src))
}

func parseYAMLDocsStrict(rawText string) ([]*unstructured.Unstructured, error) {
	return k8sclient.ParseYAMLDocuments(rawText)
}

// exactInt extracts an integral int via schema.AsInt while rejecting fractional floats and json.Number.
func exactInt(v any) (int, bool) {
	switch tv := v.(type) {
	case float64:
		if math.Trunc(tv) != tv {
			return 0, false
		}
	case float32:
		if math.Trunc(float64(tv)) != float64(tv) {
			return 0, false
		}
	case json.Number:
		i, err := tv.Int64()
		if err != nil || i < math.MinInt || i > math.MaxInt {
			return 0, false
		}
		return int(i), true
	}
	return schema.AsInt(v)
}
