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

package chamber

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/gke-labs/kueue-optimizer/pkg/schema"
)

const (
	nodeFailedSelectorKey = `.metadata.annotations["kueue-optimizer.gke.io/node-failed"]`
	initialPodLabelKey    = "kueue-optimizer.gke.io/initial-pod"
)

var yamlDocSepLineRe = regexp.MustCompile(`(?m)^---[ \t]*(?:\r?\n|$)`)

// StripDescriptions recursively removes OpenAPI string "description" annotations from CRD
// schema objects (while preserving schema fields literally named "description" inside
// "properties" maps, such as WorkloadPriorityClass.description) so CRD ConfigMaps stay
// well under Kubernetes size limits.
func StripDescriptions(obj any) {
	stripDescriptions(obj, false)
}

func stripDescriptions(obj any, inProperties bool) {
	switch tv := obj.(type) {
	case map[string]any:
		if !inProperties {
			if _, isStr := tv["description"].(string); isStr {
				delete(tv, "description")
			}
		}
		for k, v := range tv {
			stripDescriptions(v, k == "properties" && !inProperties)
		}
	case []any:
		for _, item := range tv {
			stripDescriptions(item, false)
		}
	case []map[string]any:
		for _, item := range tv {
			stripDescriptions(item, false)
		}
	}
}

// RewriteWebhookClientConfig sets caBundle and service.port inside a webhook clientConfig.
func RewriteWebhookClientConfig(whCfg map[string]any, caBundle string, port int) {
	if port <= 0 {
		port = 9443
	}
	whCfg["caBundle"] = caBundle
	schema.EnsureMap(whCfg, "service")["port"] = port
}

// RewriteExternalNameService converts a cluster-internal Service into an ExternalName Service.
func RewriteExternalNameService(doc map[string]any, externalName string) {
	spec := schema.EnsureMap(doc, "spec")
	delete(spec, "ports")
	delete(spec, "selector")
	spec["type"] = "ExternalName"
	spec["externalName"] = externalName
}

// SetNamespace updates the target namespace across Kustomize manifests and optional Prometheus scrape interval.
func SetNamespace(deployDir, namespace, scrapeInterval string) error {
	ns, err := schema.ValidateDNSLabel(namespace, "namespace")
	if err != nil {
		return err
	}
	if err := PatchNamespaceManifest(filepath.Join(deployDir, "base", "namespace.yaml"), ns); err != nil {
		return err
	}
	relKusts := []string{
		filepath.Join("base", "kustomization.yaml"),
		filepath.Join("overlays", "with-sample-queues", "kustomization.yaml"),
		"kustomization.yaml",
	}
	for _, rel := range relKusts {
		if err := PatchKustomizationNamespace(filepath.Join(deployDir, rel), ns); err != nil {
			return err
		}
	}
	if strings.TrimSpace(scrapeInterval) != "" {
		if err := PatchPrometheusScrapeInterval(filepath.Join(deployDir, "base", "config", "prometheus.yaml"), scrapeInterval); err != nil {
			return err
		}
	}
	return nil
}

// PatchKWOKConfig applies high-throughput KWOK controller parallelism settings in place
// and prepends ApacheYAMLHeader.
func PatchKWOKConfig(configPath string) error {
	return mutateYAMLMappingFile(configPath, ApacheYAMLHeader, func(root *yaml.Node) error {
		opts := mappingEnsureMap(root, "options")
		mappingSet(opts, "nodeLeaseParallelism", scalarIntNode(32))
		mappingSet(opts, "podPlayStageParallelism", scalarIntNode(64))
		mappingSet(opts, "nodePlayStageParallelism", scalarIntNode(32))
		return nil
	})
}

// RenderKWOKNodes renders 0..256 simulated KWOK Node YAML manifests with ApacheYAMLHeader.
func RenderKWOKNodes(nodeCount, nodeCPU, nodeMemoryGB int) (string, error) {
	if nodeCount < 0 || nodeCount > 256 {
		return "", fmt.Errorf("node_count must be between 0 and 256 (got %d)", nodeCount)
	}
	if nodeCPU <= 0 {
		return "", fmt.Errorf("node_cpu must be > 0 (got %d)", nodeCPU)
	}
	if nodeMemoryGB <= 0 {
		return "", fmt.Errorf("node_memory_gb must be > 0 (got %d)", nodeMemoryGB)
	}
	if nodeCount == 0 {
		return ApacheYAMLHeader, nil
	}

	docs := make([]map[string]any, 0, nodeCount)
	for i := 0; i < nodeCount; i++ {
		name := fmt.Sprintf("kwok-node-%d", i)
		cidr := fmt.Sprintf("10.244.%d.0/24", i)
		resources := map[string]any{
			"cpu":    strconv.Itoa(nodeCPU),
			"memory": fmt.Sprintf("%dGi", nodeMemoryGB),
			"pods":   "110",
		}
		docs = append(docs, map[string]any{
			"apiVersion": "v1",
			"kind":       "Node",
			"metadata": map[string]any{
				"annotations": map[string]any{
					"kwok.x-k8s.io/node":           "fake",
					"node.alpha.kubernetes.io/ttl": "0",
				},
				"labels": map[string]any{
					"beta.kubernetes.io/arch":       "amd64",
					"beta.kubernetes.io/os":         "linux",
					"kubernetes.io/arch":            "amd64",
					"kubernetes.io/hostname":        name,
					"kubernetes.io/os":              "linux",
					"kubernetes.io/role":            "agent",
					"node-role.kubernetes.io/agent": "",
					"type":                          "kwok",
				},
				"name": name,
			},
			"spec": map[string]any{
				"podCIDR":  cidr,
				"podCIDRs": []any{cidr},
			},
			"status": map[string]any{
				"allocatable": maps.Clone(resources),
				"capacity":    maps.Clone(resources),
				"nodeInfo": map[string]any{
					"architecture":     "amd64",
					"kubeProxyVersion": "fake",
					"kubeletVersion":   "fake",
					"operatingSystem":  "linux",
				},
			},
		})
	}
	return ApacheYAMLHeader + schema.DocsToPrettyYAML(docs), nil
}

func isHeartbeatStageDoc(doc map[string]any) bool {
	if doc == nil {
		return false
	}
	return schema.AsString(doc["kind"]) == "Stage" && schema.MetaName(doc) == "node-heartbeat-with-lease"
}

// PatchKWOKHeartbeatStageDocs parses upstream KWOK heartbeat Stage YAML and injects
// NotIn ["true"] selector on .metadata.annotations["kueue-optimizer.gke.io/node-failed"].
func PatchKWOKHeartbeatStageDocs(rawYAML string) ([]*yaml.Node, bool, error) {
	docs, err := decodeYAMLNodeDocs(rawYAML)
	if err != nil {
		return nil, false, err
	}
	foundHB := false
	for _, doc := range docs {
		root := unwrapDocNode(doc)
		if root == nil || root.Kind != yaml.MappingNode {
			continue
		}
		kNode, kIdx := mappingGet(root, "kind")
		metaNode, mIdx := mappingGet(root, "metadata")
		if kIdx < 0 || kNode.Value != "Stage" || mIdx < 0 || metaNode.Kind != yaml.MappingNode {
			continue
		}
		nNode, nIdx := mappingGet(metaNode, "name")
		if nIdx < 0 || nNode.Value != "node-heartbeat-with-lease" {
			continue
		}
		foundHB = true
		specNode := mappingEnsureMap(root, "spec")
		selNode := mappingEnsureMap(specNode, "selector")
		exprsNode := mappingEnsureSeq(selNode, "matchExpressions")
		alreadyPresent := false
		for _, item := range exprsNode.Content {
			if item.Kind != yaml.MappingNode {
				continue
			}
			ek, ekIdx := mappingGet(item, "key")
			eo, eoIdx := mappingGet(item, "operator")
			ev, evIdx := mappingGet(item, "values")
			if ekIdx >= 0 && ek.Value == nodeFailedSelectorKey && eoIdx >= 0 && eo.Value == "NotIn" && evIdx >= 0 && ev.Kind == yaml.SequenceNode {
				for _, valItem := range ev.Content {
					if valItem.Value == "true" {
						alreadyPresent = true
						break
					}
				}
			}
		}
		if !alreadyPresent {
			entry, encErr := encodeValueToNode(map[string]any{
				"key":      nodeFailedSelectorKey,
				"operator": "NotIn",
				"values":   []any{"true"},
			})
			if encErr != nil {
				return nil, false, encErr
			}
			exprsNode.Content = append(exprsNode.Content, entry)
		}
	}
	return docs, foundHB, nil
}

// UpdateKWOKHeartbeat replaces only Stage/node-heartbeat-with-lease in kwok-stages.yaml,
// preserving all custom stages and comments, and renders multiline strings with literal '|' scalars.
func UpdateKWOKHeartbeat(stagesPath, upstreamHeartbeatYAML string) error {
	hbDocs, foundHB, err := PatchKWOKHeartbeatStageDocs(upstreamHeartbeatYAML)
	if err != nil {
		return fmt.Errorf("parse upstream heartbeat YAML: %w", err)
	}
	if !foundHB {
		return fmt.Errorf("no Stage/node-heartbeat-with-lease document found in upstream heartbeat YAML")
	}

	renderedHBChunks := make([]string, 0, len(hbDocs))
	for _, d := range hbDocs {
		s, eErr := encodeYAMLNodeDocs([]*yaml.Node{d})
		if eErr != nil {
			return fmt.Errorf("encode heartbeat stage: %w", eErr)
		}
		renderedHBChunks = append(renderedHBChunks, strings.TrimRight(s, "\n"))
	}

	rawBytes, err := os.ReadFile(stagesPath)
	if err != nil {
		return fmt.Errorf("read %q: %w", stagesPath, err)
	}
	rawChunks := yamlDocSepLineRe.Split(string(rawBytes), -1)

	var outChunks []string
	replaced := false
	for idx, chunk := range rawChunks {
		docs, _ := parseYAMLDocsStrict(chunk)
		if len(docs) == 1 && isHeartbeatStageDoc(docs[0]) {
			if !replaced {
				prefix := LeadingYAMLHeader(chunk)
				first := renderedHBChunks[0]
				if prefix != "" {
					first = prefix + first
				}
				outChunks = append(outChunks, first)
				outChunks = append(outChunks, renderedHBChunks[1:]...)
				replaced = true
			}
			continue
		}
		stripped := strings.Trim(chunk, "\r\n")
		if stripped == "" && idx == 0 && len(rawChunks) > 1 {
			continue
		}
		if stripped != "" {
			outChunks = append(outChunks, strings.TrimRight(chunk, "\r\n"))
		}
	}

	if !replaced {
		insertIdx := len(outChunks)
		for i, chunk := range outChunks {
			docs, _ := parseYAMLDocsStrict(chunk)
			if len(docs) == 1 && schema.AsString(docs[0]["kind"]) == "Stage" && schema.MetaName(docs[0]) == "node-initialize" {
				insertIdx = i + 1
				break
			}
		}
		head := append([]string(nil), outChunks[:insertIdx]...)
		tail := outChunks[insertIdx:]
		outChunks = append(head, renderedHBChunks...)
		outChunks = append(outChunks, tail...)
	}

	return os.WriteFile(stagesPath, []byte(strings.Join(outChunks, "\n---\n")+"\n"), 0o644)
}
